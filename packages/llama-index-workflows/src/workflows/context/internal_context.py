"""Internal context - for step execution within workflows."""

from __future__ import annotations

import asyncio
import contextvars
import json
import logging
import threading
import time
from collections import Counter, defaultdict, deque
from datetime import datetime, timezone
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Coroutine,
    Generic,
    TypeVar,
    cast,
)

from workflows.context.context_types import MODEL_T
from workflows.context.state_store import StateStore
from workflows.errors import WorkflowRuntimeError
from workflows.retry_policy import RetryInfo
from workflows.runtime.types.results import (
    AddCollectedEvent,
    AddWaiter,
    DeleteCollectedEvent,
    DeleteWaiter,
    EmissionKey,
    StepWorkerContext,
    StepWorkerStateContextVar,
    WaitingForEvent,
)
from workflows.runtime.types.step_id import StepId
from workflows.runtime.types.ticks import TickAddEvent

if TYPE_CHECKING:
    from workflows.events import Event
    from workflows.runtime.types.plugin import InternalRunAdapter
    from workflows.workflow import Workflow

T = TypeVar("T", bound="Event")

logger = logging.getLogger(__name__)


class InternalContext(Generic[MODEL_T]):
    """Context for code running inside workflow step functions.

    Provides access to state store, event collection, waiting for events,
    and publishing to the event stream.
    """

    _internal_adapter: InternalRunAdapter
    _workflow: Workflow
    _workers: list[asyncio.Task[Any]]
    _pending: deque[tuple[Coroutine[Any, Any, Any], contextvars.Context | None]]
    _workers_lock: threading.Lock
    _drain_scheduled: bool
    _draining: bool
    _loop: asyncio.AbstractEventLoop | None
    _cancelled: bool
    _finalized: bool

    def __init__(
        self,
        internal_adapter: InternalRunAdapter,
        workflow: Workflow,
    ) -> None:
        self._internal_adapter = internal_adapter
        self._workflow = workflow
        self._workers = []
        self._pending = deque()
        self._workers_lock = threading.Lock()
        self._drain_scheduled = False
        self._draining = False
        self._cancelled = False
        self._finalized = False
        try:
            self._loop = asyncio.get_running_loop()
        except RuntimeError:
            self._loop = None

    def _on_task_done(self, task: asyncio.Task[Any]) -> None:
        with self._workers_lock:
            try:
                self._workers.remove(task)
            except ValueError:
                # Task was already cleared during shutdown or cleanup.
                pass
        # Log exceptions from fire-and-forget tasks (cancelled is not an error)
        if not task.cancelled():
            exc = task.exception()
            if exc is not None:
                logger.error(
                    "Background task failed with exception",
                    exc_info=(type(exc), exc, exc.__traceback__),
                )

    async def _run_if_not_cancelled(
        self, call: Callable[[], Coroutine[Any, Any, Any]]
    ) -> Any:
        if self._cancelled:
            return None
        return await call()

    def _start_one(
        self,
        coro: Coroutine[Any, Any, Any],
        ctx: contextvars.Context | None,
    ) -> None:
        if self._cancelled:
            coro.close()
            return
        try:
            task = (
                ctx.run(asyncio.create_task, coro)
                if ctx is not None
                else asyncio.create_task(coro)
            )
        except Exception:
            coro.close()
            raise
        with self._workers_lock:
            if self._cancelled:
                cancel_now = True
            else:
                cancel_now = False
                self._workers.append(task)
        if cancel_now:
            task.cancel()
            return
        task.add_done_callback(self._on_task_done)

    def _drain_pending(self) -> None:
        """Start all queued background coroutines on the workflow event loop in FIFO order.

        Re-entrant calls (for example under ``asyncio.eager_task_factory`` when a
        started coroutine immediately invokes ``send_event``) return while the
        outer loop finishes draining in strict FIFO order without holding
        ``_workers_lock`` across ``asyncio.create_task``.
        """
        with self._workers_lock:
            self._drain_scheduled = False
            if self._draining:
                return
            self._draining = True
        try:
            while True:
                cancelled_coros: list[Coroutine[Any, Any, Any]] | None = None
                next_item: (
                    tuple[Coroutine[Any, Any, Any], contextvars.Context | None] | None
                ) = None
                with self._workers_lock:
                    if not self._pending:
                        self._draining = False
                        return
                    if self._cancelled:
                        cancelled_coros = [c for c, _ in self._pending]
                        self._pending.clear()
                        self._draining = False
                    else:
                        next_item = self._pending.popleft()
                if cancelled_coros is not None:
                    for c in cancelled_coros:
                        c.close()
                    return
                if next_item is not None:
                    self._start_one(next_item[0], next_item[1])
        except BaseException:
            with self._workers_lock:
                self._draining = False
            raise

    def _schedule_task(
        self, build_coro: Callable[[], Coroutine[Any, Any, Any]]
    ) -> None:
        """Build and enqueue a tracked background coroutine onto the workflow loop.

        Building the coroutine and appending to ``_pending`` occur under the same
        ``_workers_lock`` acquisition so callers such as ``send_event`` assign
        emission keys in strict FIFO order across both loop-thread and
        worker-thread callers. Tasks are created outside ``_workers_lock`` via
        ``_drain_pending`` to keep on-loop 1-hop scheduling and avoid re-entrant
        deadlocks under ``asyncio.eager_task_factory``.
        """
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None

        on_workflow_loop = running_loop is not None and (
            self._loop is None or running_loop is self._loop
        )

        with self._workers_lock:
            if self._cancelled or self._finalized:
                return
            if on_workflow_loop:
                coro = build_coro()
                self._pending.append((coro, None))
            elif self._loop is not None and self._loop.is_running():
                coro = build_coro()
                ctx = contextvars.copy_context()
                self._pending.append((coro, ctx))
                if not self._drain_scheduled:
                    self._drain_scheduled = True
                    try:
                        self._loop.call_soon_threadsafe(self._drain_pending)
                    except Exception:
                        self._drain_scheduled = False
                        self._pending.pop()
                        coro.close()
                        raise
            else:
                raise RuntimeError("no running event loop")

        if on_workflow_loop:
            self._drain_pending()

    def cancel_background_tasks(self) -> None:
        """Cancel all tracked background tasks and suppress subsequent scheduling."""
        with self._workers_lock:
            self._cancelled = True
            pending = list(self._pending)
            self._pending.clear()
            workers = self._workers[:]
            self._workers.clear()
        for coro, _ in pending:
            coro.close()
        for task in workers:
            task.cancel()

    async def _finalize_step(self) -> None:
        """Await all background tasks and finalize the step.

        Called after a step function completes to ensure all fire-and-forget
        operations (e.g., write_event_to_stream, send_event) complete before
        returning control to the control loop. This prevents non-deterministic
        ordering of durable operations on replay.
        """
        try:
            while True:
                self._drain_pending()
                with self._workers_lock:
                    if self._pending:
                        continue
                    workers = [t for t in self._workers if not t.done()]
                    if not workers:
                        self._finalized = True
                        break
                await asyncio.gather(*workers, return_exceptions=True)
        except BaseException:
            self.cancel_background_tasks()
            raise
        await self._internal_adapter.finalize_step()

    @staticmethod
    def _get_step_ctx(fn: str) -> StepWorkerContext:
        """Get the current step worker context. Raises if not in a step."""
        try:
            return StepWorkerStateContextVar.get()
        except LookupError:
            raise WorkflowRuntimeError(
                f"{fn} may only be called from within a step function"
            )

    @classmethod
    def _stable_requirements_str(cls, requirements: dict[str, Any]) -> str:
        """Return a deterministic representation for waiter requirements."""

        def normalize(value: Any) -> Any:
            if isinstance(value, dict):
                return {
                    str(k): normalize(v)
                    for k, v in sorted(value.items(), key=lambda item: repr(item[0]))
                }
            if isinstance(value, (list, tuple)):
                return [normalize(v) for v in value]
            if isinstance(value, set):
                return sorted((normalize(v) for v in value), key=repr)
            if hasattr(value, "model_dump"):
                try:
                    return normalize(value.model_dump())
                except Exception:
                    pass
            return value

        try:
            return json.dumps(
                normalize(requirements),
                sort_keys=True,
                separators=(",", ":"),
                default=repr,
            )
        except Exception:
            return repr(requirements)

    @property
    def store(self) -> StateStore[MODEL_T]:
        """Access workflow state store."""
        state_store = self._internal_adapter.get_state_store(())
        if state_store is None:
            raise RuntimeError("State store not available from adapter")
        return state_store  # type: ignore[return-value]

    def collect_events(
        self,
        ev: Event,
        expected: list[type[Event]],
        buffer_id: str | None = None,
    ) -> list[Event] | None:
        """Collect events until all expected types are received."""
        step_ctx = self._get_step_ctx(fn="collect_events")

        # If no events are expected, return an empty list immediately
        if not expected:
            return []

        buffer_id = buffer_id or "default"
        collected_events = step_ctx.state.collected_events.get(buffer_id, [])

        remaining_event_types = Counter(expected) - Counter(
            [type(e) for e in collected_events]
        )

        if remaining_event_types != Counter([type(ev)]):
            if type(ev) in remaining_event_types:
                step_ctx.returns.return_values.append(
                    AddCollectedEvent(event_id=buffer_id, event=ev)
                )
            return None

        total = []
        by_type: dict[type[Event], list[Event]] = defaultdict(list)
        for e in collected_events + [ev]:
            by_type[type(e)].append(e)
        # order by expected type
        for e_type in expected:
            total.append(by_type[e_type].pop(0))
        # Clear the collected events when the step is complete
        step_ctx.returns.return_values.append(DeleteCollectedEvent(event_id=buffer_id))
        return total

    def send_event(self, message: Event, step: str | None = None) -> None:
        """Send an event to trigger another step."""
        if step is not None:
            self._workflow._validate_valid_step_message(step, message)

        step_id = StepId.root(step) if step is not None else None
        try:
            step_ctx: StepWorkerContext | None = StepWorkerStateContextVar.get()
            recovery_counts = dict(step_ctx.retry.recovery_counts)
        except LookupError:
            step_ctx = None
            recovery_counts = {}

        def _build_coro() -> Coroutine[Any, Any, Any]:
            emission: EmissionKey | None = None
            if step_ctx is not None:
                # Include the send in the step result so resume can recover a lost tick.
                emission = step_ctx.record_send(message, step_id, recovery_counts)
            tick = TickAddEvent(
                event=message,
                step_id=step_id,
                recovery_counts=recovery_counts,
                emission=emission,
            )
            return self._run_if_not_cancelled(
                lambda: self._internal_adapter.send_event(tick)
            )

        self._schedule_task(_build_coro)

    async def wait_for_event(
        self,
        event_type: type[T],
        waiter_event: Event | None = None,
        waiter_id: str | None = None,
        requirements: dict[str, Any] | None = None,
        timeout: float | None = 2000,
    ) -> T:
        """Wait for an event of the specified type."""
        step_ctx = self._get_step_ctx(fn="wait_for_event")

        collected_waiters = step_ctx.state.collected_waiters
        requirements = requirements or {}

        # Generate a unique key for the waiter
        event_str = f"{event_type.__module__}.{event_type.__name__}"
        if waiter_id is None:
            requirements_str = self._stable_requirements_str(requirements)
            legacy_waiter_id = f"waiter_{event_str}_{str(requirements)}"
            base_waiter_id = f"waiter_{event_str}_{requirements_str}"
            work_item_id = step_ctx.state.work_item_id
            work_item_waiter_id = (
                f"{base_waiter_id}_{work_item_id}"
                if work_item_id is not None
                else base_waiter_id
            )
            existing_waiter_ids = {w.waiter_id for w in collected_waiters}
            if legacy_waiter_id in existing_waiter_ids:
                waiter_id = legacy_waiter_id
            elif base_waiter_id in existing_waiter_ids:
                waiter_id = base_waiter_id
            else:
                waiter_id = work_item_waiter_id

        waiter = next((w for w in collected_waiters if w.waiter_id == waiter_id), None)
        if waiter is not None and waiter.timed_out:
            step_ctx.returns.return_values.append(DeleteWaiter(waiter_id=waiter_id))
            raise asyncio.TimeoutError(f"Timed out waiting for {event_type.__name__}")
        if waiter is None or waiter.resolved_event is None:
            raise WaitingForEvent(
                AddWaiter(
                    waiter_id=waiter_id,
                    requirements=requirements,
                    timeout=timeout,
                    event_type=event_type,
                    waiter_event=waiter_event,
                )
            )
        else:
            step_ctx.returns.return_values.append(DeleteWaiter(waiter_id=waiter_id))
            return cast(T, waiter.resolved_event)

    def write_event_to_stream(self, ev: Event | None) -> None:
        """Write an event to the published event stream."""
        if ev is not None:
            self._schedule_task(
                lambda: self._run_if_not_cancelled(
                    lambda: self._internal_adapter.write_to_event_stream(ev)
                )
            )

    def retry_info(self) -> RetryInfo:
        """Snapshot of the currently-executing step's retry state.

        Returns a `RetryInfo(retry_number=0, elapsed_seconds=0.0,
        last_exception=None, last_failed_at=None)` on the first attempt. After a
        retry it reflects the current retry number, seconds since the first
        attempt, and the most recent failure.

        Raises:
            WorkflowRuntimeError: If called outside of a step function.
        """
        step_ctx = self._get_step_ctx(fn="retry_info")
        retry = step_ctx.retry
        if retry.retry_number <= 0 or not retry.first_attempt_at:
            elapsed = 0.0
        else:
            elapsed = max(0.0, time.time() - retry.first_attempt_at)
        last_failed_at: datetime | None = (
            datetime.fromtimestamp(retry.last_failed_at, tz=timezone.utc)
            if retry.last_failed_at is not None
            else None
        )
        return RetryInfo(
            retry_number=retry.retry_number,
            elapsed_seconds=elapsed,
            last_exception=retry.last_exception,
            last_failed_at=last_failed_at,
        )
