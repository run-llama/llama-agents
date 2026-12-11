"""Internal context - for step execution within workflows."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections import Counter, defaultdict, deque
from datetime import datetime, timezone
from itertools import chain
from typing import TYPE_CHECKING, Any, Coroutine, Generic, TypeVar, cast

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

    def __init__(
        self,
        internal_adapter: InternalRunAdapter,
        workflow: Workflow,
    ) -> None:
        self._internal_adapter = internal_adapter
        self._workflow = workflow
        self._workers = []

    def _execute_task(self, coro: Coroutine[Any, Any, Any]) -> asyncio.Task[Any]:
        """Execute a coroutine as a tracked background task."""
        task = asyncio.create_task(coro)
        self._workers.append(task)

        def _on_done(t: asyncio.Task[Any]) -> None:
            try:
                self._workers.remove(t)
            except ValueError:
                # Task was already cleared during shutdown or cleanup.
                pass
            # Log exceptions from fire-and-forget tasks (cancelled is not an error)
            if not t.cancelled():
                exc = t.exception()
                if exc is not None:
                    logger.error(
                        "Background task failed with exception",
                        exc_info=(type(exc), exc, exc.__traceback__),
                    )

        task.add_done_callback(_on_done)
        return task

    def cancel_background_tasks(self) -> None:
        """Cancel all tracked background tasks."""
        for worker in self._workers:
            worker.cancel()
        self._workers.clear()

    async def _finalize_step(self) -> None:
        """Await all background tasks and finalize the step.

        Called after a step function completes to ensure all fire-and-forget
        operations (e.g., write_event_to_stream, send_event) complete before
        returning control to the control loop. This prevents non-deterministic
        ordering of durable operations on replay.
        """
        workers = self._workers[:]
        if workers:
            await asyncio.gather(*workers, return_exceptions=True)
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

        needed = Counter(expected)
        if type(ev) not in needed:
            return None

        call_index = step_ctx.returns.collect_call_counts.get(buffer_id, 0)
        step_ctx.returns.collect_call_counts[buffer_id] = call_index + 1
        prior = step_ctx.state.prior_collect_calls
        if prior is None:
            # Old snapshots have no call identities. Re-enter with the old
            # per-type quota for this delivery, as the old collector would.
            if (
                sum(type(event) is type(ev) for event in collected_events)
                >= needed[type(ev)]
            ):
                return None
        elif (buffer_id, call_index) in prior:
            return None

        by_type: dict[type[Event], deque[Event]] = defaultdict(deque)
        consumed: list[int] = []
        for index, pending in enumerate(chain(collected_events, (ev,))):
            event_type = type(pending)
            if needed[event_type]:
                needed[event_type] -= 1
                by_type[event_type].append(pending)
                consumed.append(index)
                if len(consumed) == len(expected):
                    break

        if len(consumed) < len(expected):
            step_ctx.returns.return_values.append(
                AddCollectedEvent(event_id=buffer_id, event=ev, call_index=call_index)
            )
            return None

        # The arriving event is not yet in the worker's buffer. A change in
        # expected types can fill this group entirely from earlier arrivals.
        unconsumed_event = ev
        if consumed[-1] == len(collected_events):
            consumed.pop()
            unconsumed_event = None
        step_ctx.returns.return_values.append(
            DeleteCollectedEvent(
                event_id=buffer_id,
                consumed_indices=consumed
                if len(consumed) < len(collected_events)
                else None,
                unconsumed_event=unconsumed_event,
            )
        )
        return [by_type[event_type].popleft() for event_type in expected]

    def send_event(self, message: Event, step: str | None = None) -> None:
        """Send an event to trigger another step."""
        if step is not None:
            self._workflow._validate_valid_step_message(step, message)

        step_id = StepId.root(step) if step is not None else None
        recovery_counts: dict[str, int] = {}
        emission: EmissionKey | None = None
        try:
            step_ctx = StepWorkerStateContextVar.get()
            recovery_counts = dict(step_ctx.retry.recovery_counts)
            # Include the send in the step result so resume can recover a lost tick.
            emission = step_ctx.record_send(message, step_id, recovery_counts)
        except LookupError:
            pass

        self._execute_task(
            self._internal_adapter.send_event(
                TickAddEvent(
                    event=message,
                    step_id=step_id,
                    recovery_counts=recovery_counts,
                    emission=emission,
                )
            )
        )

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
            self._execute_task(self._internal_adapter.write_to_event_stream(ev))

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
