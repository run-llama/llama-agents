# SPDX-License-Identifier: MIT
# Copyright (c) 2026 LlamaIndex Inc.

from __future__ import annotations

import asyncio
import heapq
import logging
from typing import TYPE_CHECKING

from workflows.errors import (
    WorkflowRuntimeError,
)
from workflows.events import (
    Event,
    StopEvent,
)
from workflows.runtime.types.commands import (
    CommandCompleteRun,
    CommandFailWorkflow,
    CommandHalt,
    CommandPublishEvent,
    CommandQueueEvent,
    CommandRunWorker,
    CommandScheduleIdleCheck,
    CommandScheduleTimeout,
    CommandScheduleWaiterTimeout,
    CommandScheduleWakeup,
    WorkflowCommand,
)
from workflows.runtime.types.internal_state import (
    BrokerState,
    InProgressState,
)
from workflows.runtime.types.named_task import (
    PendingPull,
    PendingStart,
    PendingWorker,
    PullTask,
    WorkerTask,
)
from workflows.runtime.types.plugin import (
    InternalRunAdapter,
    WaitResultTick,
    consume_current_run,
)
from workflows.runtime.types.results import (
    RetryAttempt,
    RetryDecision,
    SentEvent,
    StepFunctionResult,
    StepWorkerFailed,
    StepWorkerResult,
)
from workflows.runtime.types.step_id import StepId
from workflows.runtime.types.ticks import (
    STAMPED_TICK_TYPES,
    TickAddEvent,
    TickIdleCheck,
    TickSessionStart,
    TickStepResult,
    TickTimeout,
    TickWaiterTimeout,
    TickWakeup,
    WorkflowTick,
)
from workflows.workflow import Workflow

if TYPE_CHECKING:
    from workflows.context.context import Context
    from workflows.runtime.types.step_function import StepWorkerFunction

from workflows.runtime.control_loop.reduce import (
    _decide_retry_delay,
    _reduce_tick,
)

logger = logging.getLogger("workflows.runtime.control_loop")


def _stamp_tick(tick: WorkflowTick, now: float) -> WorkflowTick:
    """Stamp a tick's journaled timestamp with the live-run clock, if it has one.

    Ticks that carry a ``stamped_at`` field record ``now`` before journaling so a
    later replay makes the same time-based decisions as the live run instead of
    reading the replay clock. Ticks without the field (cancel, publish, etc.) and
    already-stamped ticks pass through unchanged.
    """
    if isinstance(tick, STAMPED_TICK_TYPES) and tick.stamped_at is None:
        return tick.model_copy(update={"stamped_at": now})
    return tick


def _is_shutdown_error(e: BaseException) -> bool:
    if isinstance(e, (asyncio.CancelledError, KeyboardInterrupt)):
        return True
    msg = str(e)
    return (
        "cannot schedule new futures after shutdown" in msg
        or "Event loop is closed" in msg
    )


async def _single_pull(adapter: InternalRunAdapter) -> WorkflowTick | None:
    """Single-iteration pull: calls wait_receive once and returns the tick.

    Returns None if timeout (shouldn't happen with unbounded wait).
    """
    wait_result = await adapter.wait_receive(None)
    if isinstance(wait_result, WaitResultTick):
        return wait_result.tick
    return None


class _ControlLoopRunner:
    """
    Private class to encapsulate the async control loop runtime state and behavior.
    Keeps the pure transformation functions at module level for testability.

    This control loop uses a sequential, deterministic design:
    - Scheduled wakeups are tracked in a heap (for timeouts/delays)
    - External events come via wait_receive
    - No concurrent timeout tasks, ensuring deterministic ordering for replay
    """

    def __init__(
        self,
        workflow: Workflow,
        adapter: InternalRunAdapter,
        context: Context,
        step_workers: dict[str, StepWorkerFunction],
        init_state: BrokerState,
    ):
        self.workflow = workflow
        self.adapter = adapter
        self.context = context
        self.step_workers = step_workers
        self.state = init_state
        self.worker_tasks: set[asyncio.Task[TickStepResult]] = set()
        # Transient tick buffer - drained synchronously at start of each loop iteration
        self.tick_buffer: list[WorkflowTick] = []
        # Pending items to be processed (from rehydration or delayed ticks)
        for tick in self.state.rehydrate_with_ticks():
            self.tick_buffer.append(tick)
        # Scheduled wakeups: heap of (wakeup_time, sequence, tick) tuples
        # The sequence counter ensures deterministic ordering when timestamps are equal,
        # avoiding TypeError from comparing WorkflowTick objects that don't implement __lt__
        self.scheduled_wakeups: list[tuple[float, int, WorkflowTick]] = []
        self._wakeup_sequence = 0
        # Pull task sequence counter for deterministic journaling
        self._pull_sequence = 0
        # Map from worker task to (step_id, invocation_namespace, worker_id) key
        self._task_keys: dict[
            asyncio.Task[TickStepResult], tuple[StepId, tuple[str, ...], int]
        ] = {}
        # Whether a TickIdleCheck is currently in tick_buffer
        self._idle_check_pending = False
        # Pending worker coroutines not yet started (started by adapter in wait_for_next_task)
        self._pending_workers: list[PendingStart] = []

    def _broker_for_namespace(self, namespace: tuple[str, ...]) -> BrokerState | None:
        broker = self.state
        for seg in namespace:
            child = broker.children.get(seg)
            if child is None:
                return None
            broker = child
        return broker

    def schedule_tick(self, tick: WorkflowTick, at_time: float) -> None:
        """Schedule a tick to be processed at a specific time."""
        seq = self._wakeup_sequence
        self._wakeup_sequence += 1
        heapq.heappush(self.scheduled_wakeups, (at_time, seq, tick))

    def next_wakeup_timeout(self, now: float) -> float | None:
        """Calculate timeout until next scheduled wakeup.

        Returns None if no scheduled wakeups, otherwise returns
        the number of seconds until the next scheduled tick is due.
        """
        if not self.scheduled_wakeups:
            return None
        next_time, _, _ = self.scheduled_wakeups[0]
        return max(0, next_time - now)

    def pop_due_ticks(self, now: float) -> list[WorkflowTick]:
        """Pop all ticks that are due (scheduled time <= now)."""
        due = []
        while self.scheduled_wakeups and self.scheduled_wakeups[0][0] <= now:
            _, _, tick = heapq.heappop(self.scheduled_wakeups)
            due.append(tick)
        return due

    def run_worker(self, command: CommandRunWorker) -> None:
        """Queue a worker for a step function.

        Workers are stored as pending coroutines and started by the adapter
        in wait_for_next_task, which allows the adapter to control startup
        ordering for deterministic execution.
        """

        async def _run_worker() -> TickStepResult:
            worker: InProgressState | None = None
            step_name = str(command.step_id)
            try:
                broker = self._broker_for_namespace(command.invocation_namespace)
                if broker is None:
                    raise WorkflowRuntimeError(
                        f"Broker {command.invocation_namespace} not found. This should not happen."
                    )
                worker = next(
                    (
                        w
                        for w in broker.workers[command.step_id].in_progress
                        if w.invocation_id == command.invocation_id
                    ),
                    None,
                )
                if worker is None:
                    raise WorkflowRuntimeError(
                        f"Worker {command.id} not found in in_progress. This should not happen."
                    )
                snapshot = worker.shared_state
                step_fn: StepWorkerFunction = self.step_workers[step_name]

                output = await step_fn(
                    state=snapshot,
                    step_name=step_name,
                    event=command.event,
                    workflow=self.workflow,
                    bound_events=command.bound_events,
                    retry=RetryAttempt(
                        retry_number=worker.attempts,
                        first_attempt_at=worker.first_attempt_at,
                        last_exception=worker.last_exception,
                        last_failed_at=worker.last_failed_at,
                        recovery_counts=dict(worker.recovery_counts),
                    ),
                )
                result: list[StepFunctionResult] = []
                sends: list[SentEvent] = []
                for item in output:
                    if isinstance(item, SentEvent):
                        sends.append(item)
                    else:
                        result.append(item)
                # Return result for main loop to process
                return TickStepResult(
                    step_id=command.step_id,
                    worker_id=command.id,
                    invocation_namespace=command.invocation_namespace,
                    event=command.event,
                    result=self._stamp_retry_decisions(
                        command.step_id,
                        command.invocation_namespace,
                        worker,
                        result,
                    ),
                    invocation_id=command.invocation_id,
                    sends=sends,
                )
            except Exception as e:
                if _is_shutdown_error(e):
                    logger.debug("step worker interrupted by shutdown: %s", e)
                else:
                    logger.error(
                        "error running step worker function: %s", e, exc_info=True
                    )
                failed = StepWorkerFailed(
                    exception=e, failed_at=await self.adapter.get_now()
                )
                return TickStepResult(
                    step_id=command.step_id,
                    worker_id=command.id,
                    invocation_namespace=command.invocation_namespace,
                    event=command.event,
                    result=self._stamp_retry_decisions(
                        command.step_id,
                        command.invocation_namespace,
                        worker,
                        [failed],
                    ),
                    invocation_id=command.invocation_id,
                )

        self._pending_workers.append(
            PendingWorker(
                command.step_id,
                command.id,
                _run_worker(),
                invocation_namespace=command.invocation_namespace,
            )
        )

    def _stamp_retry_decisions(
        self,
        step_id: StepId,
        invocation_namespace: tuple[str, ...],
        worker: InProgressState | None,
        results: list[StepFunctionResult],
    ) -> list[StepFunctionResult]:
        """Record the retry policy's verdict and dispatch time inside failures.

        Runs at tick creation, before the tick is journaled, so both become
        replayable data: re-reducing the journaled tick reads the verdict
        instead of re-invoking policy code (which may have changed between
        the live run and a later replay), and restores the true
        first_attempt_at instead of the rebuild-time stamp.
        """
        if worker is None:
            return results
        step_name = str(step_id)
        broker = self._broker_for_namespace(invocation_namespace)
        if broker is None:
            return results
        policy = broker.workers[step_id].config.retry_policy
        out: list[StepFunctionResult] = []
        for result in results:
            if isinstance(result, StepWorkerFailed) and result.retry_decision is None:
                try:
                    delay = _decide_retry_delay(
                        policy,
                        elapsed_time=result.failed_at - worker.first_attempt_at,
                        failures=worker.attempts + 1,
                        exception=result.exception,
                        run_id=self.adapter.run_id,
                        step_name=step_name,
                    )
                except Exception as policy_error:
                    # A policy that raises cannot decide. Journal a stop
                    # decision carrying the policy's own error so the tick is
                    # written and the run fails the way an exhausted policy
                    # fails it, instead of the worker task dying unobserved
                    # and the step staying in progress until the timeout.
                    policy_error.__cause__ = result.exception
                    result = result.model_copy(
                        update={
                            "retry_decision": RetryDecision(delay=None),
                            "first_attempt_at": worker.first_attempt_at,
                            "exception": policy_error,
                        }
                    )
                else:
                    result = result.model_copy(
                        update={
                            "retry_decision": RetryDecision(delay=delay),
                            "first_attempt_at": worker.first_attempt_at,
                        }
                    )
            out.append(result)
        return out

    async def process_command(self, command: WorkflowCommand) -> None | StopEvent:
        """Process a single command returned from tick reduction."""
        if isinstance(command, CommandQueueEvent):
            self.tick_buffer.append(
                TickAddEvent(
                    event=command.event,
                    step_id=command.step_id,
                    origin_namespace=command.origin_namespace,
                    recovery_counts=dict(command.recovery_counts),
                    scope_path=command.scope_path,
                    emission=command.emission,
                )
            )
            return None
        elif isinstance(command, CommandRunWorker):
            self.run_worker(command)
            return None
        elif isinstance(command, CommandHalt):
            await self.cleanup_tasks()
            if command.exception is not None:
                raise command.exception
        elif isinstance(command, CommandCompleteRun):
            await self.cleanup_tasks()
            return command.result
        elif isinstance(command, CommandPublishEvent):
            await self.adapter.write_to_event_stream(command.event)
            return None
        elif isinstance(command, CommandFailWorkflow):
            await self.cleanup_tasks()
            raise command.exception
        elif isinstance(command, CommandScheduleIdleCheck):
            if not self._idle_check_pending:
                self.tick_buffer.append(TickIdleCheck())
                self._idle_check_pending = True
            return None
        elif isinstance(command, CommandScheduleWaiterTimeout):
            now = await self.adapter.get_now()
            self.schedule_tick(
                TickWaiterTimeout(
                    step_id=command.step_id,
                    waiter_id=command.waiter_id,
                    invocation_namespace=command.invocation_namespace,
                ),
                at_time=now + command.timeout,
            )
            return None
        elif isinstance(command, CommandScheduleTimeout):
            self.schedule_tick(
                TickTimeout(timeout=command.timeout), at_time=command.at_time
            )
            return None
        elif isinstance(command, CommandScheduleWakeup):
            self.schedule_tick(TickWakeup(due=command.at_time), at_time=command.at_time)
            return None
        else:
            raise ValueError(f"Unknown command type: {type(command)}")

    async def cleanup_tasks(self) -> None:
        """Cancel and cleanup all running worker tasks and pending coroutines."""
        # Close pending coroutines that were never started
        for p in self._pending_workers:
            p.coro.close()
        self._pending_workers.clear()

        # Signal adapter to stop waiting
        try:
            await self.adapter.close()
        except Exception:
            pass

        # Cancel worker tasks
        for task in self.worker_tasks:
            task.cancel()

        try:
            if self.worker_tasks:
                await asyncio.wait_for(
                    asyncio.gather(*self.worker_tasks, return_exceptions=True),
                    timeout=0.5,
                )
        except Exception:
            pass

        self.worker_tasks.clear()
        self._task_keys.clear()

    async def run(
        self, start_event: Event | None = None, start_with_timeout: bool = True
    ) -> StopEvent:
        """
        Run the control loop until completion.

        This uses a sequential, deterministic design that combines timeout
        handling with event waiting in a single operation, ensuring
        deterministic ordering for replay.

        Args:
            start_event: Optional initial event to process
            start_with_timeout: Whether to start the timeout timer

        Returns:
            The final StopEvent from the workflow
        """

        start = await self.adapter.get_now()
        # Journal a session-start marker at every run()/resume. It marks the
        # alive-session boundary so downtime never accrues, and the reducer
        # rewinds in-progress work from the previous session when it sees it. It
        # leads the journal so replay sees the boundary before any work of this
        # session.
        self.tick_buffer.insert(0, TickSessionStart(stamped_at=start))

        # Queue initial event
        if start_event is not None:
            self.tick_buffer.append(TickAddEvent(event=start_event))

        # Schedule the root timeout on its remaining alive-time budget. Across a
        # resume the root keeps the alive time it already spent (elapsed_alive),
        # instead of the old fresh-budget-per-resume reset; downtime is forgiven
        # by the session-start marker. A fresh run has elapsed_alive == 0, so
        # this is the full timeout.
        if start_with_timeout and self.workflow._timeout is not None:
            remaining = max(0.0, self.workflow._timeout - self.state.elapsed_alive)
            timeout_tick = TickTimeout(timeout=self.workflow._timeout)
            if remaining <= 0:
                self.tick_buffer.insert(1, timeout_tick)
            else:
                self.schedule_tick(timeout_tick, at_time=start + remaining)

        # Initialize pull task (single-iteration)
        pull_task: asyncio.Task[list[WorkflowTick]] | None = None

        # Main event loop
        try:
            while True:
                # Yield to let fire-and-forget tasks run (e.g., ctx.send_event)
                await asyncio.sleep(0)

                # Get current time
                now = await self.adapter.get_now()

                # A completed worker or pull task must not starve scheduled work.
                # Append due ticks after anything already buffered so the buffer's
                # existing processing order remains stable.
                for due_tick in self.pop_due_ticks(now):
                    self.tick_buffer.append(due_tick)

                # optimization, only reload "now" if any work was done
                was_buffered = bool(self.tick_buffer)
                deferred_idle_check = False
                # Drain and process buffered ticks first (from rehydration, queue_tick, etc.)
                while self.tick_buffer:
                    tick = self.tick_buffer.pop(0)
                    if isinstance(tick, TickIdleCheck):
                        if self.tick_buffer:
                            self.tick_buffer.append(tick)
                            continue
                        if pull_task is None and self.adapter.supports_early_pulls:
                            # No pull is in flight, so an external tick
                            # already queued in the adapter is invisible
                            # here: harvesting the previous pull (e.g. a
                            # duplicate reply) cleared it, and a valid
                            # tick queued right behind it would still be
                            # outside the journal if idle were published
                            # now, so a snapshot at this idle point would
                            # lose it. Defer the idle check by one cycle
                            # and start the next pull through
                            # wait_for_next_task with a zero timeout below,
                            # so a queued tick is fetched and reduced
                            # first. Polling wait_receive(0) directly is
                            # not an option: durable adapters may clamp a
                            # zero receive timeout to a long durable wait.
                            # This starts the same pull, with the same
                            # sequence, that the next cycle would start
                            # anyway; it only moves it ahead of the idle
                            # tick. Early pulls are limited to adapters
                            # that opt in (the in-memory adapter): for
                            # durable adapters the pull start/selection
                            # order is replay-visible, so they keep the
                            # previous idle behavior until both replay
                            # directions are verified to preserve the
                            # recorded tick order.
                            self.tick_buffer.append(tick)
                            deferred_idle_check = True
                            break
                        # Broker state alone cannot see an external tick
                        # the pull task has already fetched: workers
                        # outrank the pull, so a fetched tick can sit
                        # uncollected across several iterations while the
                        # broker drains to quiescent. Publishing idle then
                        # would let a snapshot taken at the idle point
                        # lose that tick (it is not journaled yet), and a
                        # restore from the snapshot would never see the
                        # event. Let the completed pull reduce before the
                        # idle check runs -- but leave it for
                        # wait_for_next_task to select rather than reading
                        # pull_task.result() here: durable adapters advance
                        # their replay cursor when they select a completed
                        # pull, so harvesting it directly would reduce the
                        # tick while the cursor still points at that pull
                        # and desync replay.
                        #
                        # Like the early pull above, this in-flight check
                        # is limited to adapters that opt in. For other
                        # adapters it changes the idle/tick order versus
                        # the previous behavior (a queued external tick
                        # can reduce before idle is published, depending
                        # on receive timing), which is replay-visible;
                        # they keep the previous idle-first order until
                        # both replay directions are verified.
                        if self.adapter.supports_early_pulls:
                            if pull_task is not None and not pull_task.done():
                                # Give a pull whose tick is already queued
                                # a turn to fetch it before declaring idle.
                                await asyncio.sleep(0)
                            if pull_task is not None and pull_task.done():
                                self.tick_buffer.append(tick)
                                deferred_idle_check = True
                                break
                        self._idle_check_pending = False
                    result = await self._process_tick(tick)
                    if result is not None:
                        return result

                # optimization
                if was_buffered:
                    now = await self.adapter.get_now()

                # Calculate timeout for next scheduled wakeup. A deferred
                # idle check probes with a zero timeout instead: starting
                # the pull is the point, not waiting on it.
                timeout = 0.0 if deferred_idle_check else self.next_wakeup_timeout(now)

                # Build pending list: new workers + pull if needed
                pending: list[PendingStart] = list(self._pending_workers)
                self._pending_workers.clear()

                if pull_task is None:
                    pull_sequence = self._pull_sequence
                    self._pull_sequence += 1
                    pending.append(
                        PendingPull(pull_sequence, _single_pull(self.adapter))
                    )
                else:
                    pull_sequence = self._pull_sequence - 1

                # Build running list from existing tasks
                running: list[WorkerTask | PullTask] = [
                    WorkerTask(
                        key[0],
                        key[2],
                        task,
                        invocation_namespace=key[1],
                    )
                    for task in self.worker_tasks
                    for key in [self._task_keys.get(task)]
                    if key is not None
                ]
                if pull_task is not None:
                    running.append(PullTask(pull_sequence, pull_task))

                result = await self.adapter.wait_for_next_task(
                    running, pending, timeout
                )

                if len(result.started) != len(pending):
                    raise RuntimeError(
                        f"Adapter started {len(result.started)} tasks but "
                        f"{len(pending)} were pending. Every pending coroutine "
                        f"must be started."
                    )

                # Merge started tasks into tracking
                for nt in result.started:
                    if isinstance(nt, PullTask):
                        pull_task = nt.task
                    elif isinstance(nt, WorkerTask):
                        self.worker_tasks.add(nt.task)
                        self._task_keys[nt.task] = (
                            nt.step_id,
                            nt.invocation_namespace,
                            nt.worker_id,
                        )

                completed_task = result.completed

                if completed_task is None:
                    # Timeout - process scheduled ticks
                    now = await self.adapter.get_now()
                    for due_tick in self.pop_due_ticks(now):
                        self.tick_buffer.append(due_tick)
                    continue

                # Process the single completed task
                if completed_task is pull_task:
                    # Pull task completed
                    try:
                        pull_tick = completed_task.result()
                    except asyncio.CancelledError:
                        pull_task = None
                    except Exception:
                        logger.exception("Pull task failed", exc_info=True)
                        pull_task = None
                    else:
                        pull_task = None
                        if pull_tick is not None:
                            self.tick_buffer.append(pull_tick)
                else:
                    # Worker task completed
                    self.worker_tasks.discard(completed_task)
                    self._task_keys.pop(completed_task, None)
                    try:
                        tick_result = completed_task.result()
                    except asyncio.CancelledError:
                        pass
                    except Exception:
                        logger.exception(
                            "Worker task failed unexpectedly", exc_info=True
                        )
                    else:
                        # Check if this worker returned a StopEvent - if so,
                        # cancel other workers immediately to prevent them from
                        # writing to the event stream after workflow completion
                        for res in tick_result.result:
                            if isinstance(res, StepWorkerResult) and isinstance(
                                res.result, StopEvent
                            ):
                                await self.cleanup_tasks()
                                break
                        self.tick_buffer.append(tick_result)

        finally:
            # Cancel pull task if running
            if pull_task is not None:
                pull_task.cancel()
                try:
                    await pull_task
                except (asyncio.CancelledError, Exception):
                    pass
            await self.cleanup_tasks()

    async def _process_tick(self, tick: WorkflowTick) -> StopEvent | None:
        """Process a single tick and return StopEvent if workflow completes."""
        try:
            start = await self.adapter.get_now()
            # Stamp the live-run time before journaling so replay reads the same
            # clock the live run used.
            tick = _stamp_tick(tick, start)
            self.state, commands = _reduce_tick(
                tick, self.state, start, run_id=self.adapter.run_id
            )
        except Exception:
            await self.cleanup_tasks()
            logger.error(
                "Unexpected error in internal control loop of workflow. This shouldn't happen. ",
                exc_info=True,
            )
            raise

        await self.adapter.on_tick(tick)

        for command in commands:
            try:
                result = await self.process_command(command)
            except Exception:
                await self.cleanup_tasks()
                raise

            if result is not None:
                return result

        await self.adapter.after_tick(tick)
        return None


async def control_loop(
    start_event: Event | None,
    init_state: BrokerState | None,
    run_id: str,
) -> StopEvent:
    """
    The main async control loop for a workflow run.
    """
    # Consume the RunContext immediately so the container's strong reference
    # to the workflow graph is dropped before any step gets a chance to schedule
    # an asyncio handle whose Context snapshot would otherwise pin it.
    run = consume_current_run()
    state = init_state or BrokerState.from_workflow(run.workflow)
    runner = _ControlLoopRunner(
        run.workflow, run.run_adapter, run.context, run.steps, state
    )
    return await runner.run(start_event=start_event)
