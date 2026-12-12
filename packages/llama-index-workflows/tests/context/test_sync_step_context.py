# SPDX-License-Identifier: MIT
# Copyright (c) 2026 LlamaIndex Inc.

from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
import logging
import sys
import threading
import warnings
from collections.abc import Callable

import pytest
from workflows.context import Context
from workflows.context.internal_context import InternalContext
from workflows.decorators import step
from workflows.events import Event, StartEvent, StopEvent, WorkflowCancelledEvent
from workflows.plugins.basic import BasicRuntime
from workflows.runtime.runtime_decorators import (
    BaseInternalRunAdapterDecorator,
    BaseRuntimeDecorator,
)
from workflows.runtime.types.plugin import (
    InternalRunAdapter,
    WaitResult,
    WaitResultTimeout,
)
from workflows.runtime.types.results import (
    Returns,
    StepWorkerContext,
    StepWorkerState,
    StepWorkerStateContextVar,
)
from workflows.runtime.types.ticks import TickAddEvent, WorkflowTick
from workflows.workflow import Workflow


class WorkItemEvent(Event):
    value: int


class ProgressEvent(Event):
    message: str


class TargetedEvent(Event):
    label: str


class _MinimalWorkflow(Workflow):
    @step
    async def start(self, ev: StartEvent) -> StopEvent:
        return StopEvent(result="ok")


class _RecordingAdapter(InternalRunAdapter):
    """Minimal real InternalRunAdapter that records loops and supports delays/errors/hooks."""

    def __init__(
        self,
        *,
        delay: float = 0.0,
        fail_on_stream: bool = False,
        started_event: asyncio.Event | None = None,
        release_event: asyncio.Event | None = None,
        on_stream: Callable[[Event], None] | None = None,
        on_send: Callable[[WorkflowTick], None] | None = None,
    ) -> None:
        self._delay = delay
        self._fail_on_stream = fail_on_stream
        self._started_event = started_event
        self._release_event = release_event
        self._on_stream = on_stream
        self._on_send = on_send
        self.streamed: list[tuple[Event, asyncio.AbstractEventLoop]] = []
        self.sent: list[tuple[WorkflowTick, asyncio.AbstractEventLoop]] = []

    @property
    def run_id(self) -> str:
        return "test-run-id"

    async def write_to_event_stream(self, event: Event) -> None:
        loop = asyncio.get_running_loop()
        if self._started_event is not None:
            self._started_event.set()
        if self._release_event is not None:
            await self._release_event.wait()
        if self._delay > 0:
            await asyncio.sleep(self._delay)
        if self._fail_on_stream:
            raise ValueError("stream write failed")
        if self._on_stream is not None:
            self._on_stream(event)
        self.streamed.append((event, loop))

    async def get_now(self) -> float:
        return 0.0

    async def send_event(self, tick: WorkflowTick) -> None:
        loop = asyncio.get_running_loop()
        if self._delay > 0:
            await asyncio.sleep(self._delay)
        if self._on_send is not None:
            self._on_send(tick)
        self.sent.append((tick, loop))

    async def wait_receive(self, timeout_seconds: float | None = None) -> WaitResult:
        return WaitResultTimeout()


@pytest.mark.asyncio
async def test_sync_step_send_event_dispatches_to_downstream_steps() -> None:
    """Synchronous @step can fan out and target events via ctx.send_event()."""

    class SyncFanOutWorkflow(Workflow):
        @step
        def produce(
            self, ctx: Context, ev: StartEvent
        ) -> WorkItemEvent | TargetedEvent | None:
            for i in range(3):
                ctx.send_event(WorkItemEvent(value=i))
            ctx.send_event(TargetedEvent(label="direct"), step="receive_targeted")
            return None

        @step
        async def receive_targeted(
            self, ctx: Context, ev: TargetedEvent
        ) -> WorkItemEvent:
            await ctx.store.set("targeted", ev.label)
            return WorkItemEvent(value=99)

        @step
        async def collect(self, ctx: Context, ev: WorkItemEvent) -> StopEvent | None:
            events = ctx.collect_events(ev, [WorkItemEvent] * 4)
            if events is None:
                return None
            targeted = await ctx.store.get("targeted")
            values = sorted(e.value for e in events if isinstance(e, WorkItemEvent))
            return StopEvent(result={"values": values, "targeted": targeted})

    wf = SyncFanOutWorkflow(timeout=5)
    result = await wf.run()
    assert result == {"values": [0, 1, 2, 99], "targeted": "direct"}


@pytest.mark.asyncio
async def test_sync_step_write_event_to_stream_streams_in_real_time() -> None:
    """Synchronous @step streams events immediately while still running in the executor."""
    consumer_saw_first = threading.Event()

    class SyncStreamingWorkflow(Workflow):
        @step
        def work(self, ctx: Context, ev: StartEvent) -> StopEvent:
            ctx.write_event_to_stream(ProgressEvent(message="first"))
            # Proves the event was flushed to the event loop while this sync step is still running
            assert consumer_saw_first.wait(timeout=4.0), (
                "first event did not stream before sync step returned"
            )
            ctx.write_event_to_stream(ProgressEvent(message="second"))
            return StopEvent(result="done")

    wf = SyncStreamingWorkflow(timeout=5)
    handler = wf.run()
    seen: list[str] = []
    async for ev in handler.stream_events():
        if isinstance(ev, ProgressEvent):
            seen.append(ev.message)
            if ev.message == "first":
                consumer_saw_first.set()

    result = await handler
    assert result == "done"
    assert seen == ["first", "second"]


@pytest.mark.asyncio
async def test_sync_step_get_step_context_send_and_stream() -> None:
    """Context.get_step_context() supports send_event and write_event_to_stream in sync steps."""

    class SyncImplicitCtxWorkflow(Workflow):
        @step
        def produce(self, ev: StartEvent) -> WorkItemEvent | None:
            ctx = Context.get_step_context()
            ctx.write_event_to_stream(ProgressEvent(message="from-implicit-ctx"))
            ctx.send_event(WorkItemEvent(value=7))
            return None

        @step
        async def finish(self, ev: WorkItemEvent) -> StopEvent:
            return StopEvent(result=ev.value)

    wf = SyncImplicitCtxWorkflow(timeout=5)
    handler = wf.run()
    streamed: list[str] = []
    async for ev in handler.stream_events():
        if isinstance(ev, ProgressEvent):
            streamed.append(ev.message)

    assert await handler == 7
    assert streamed == ["from-implicit-ctx"]


@pytest.mark.asyncio
async def test_async_step_to_thread_can_send_and_stream() -> None:
    """Worker threads spawned via asyncio.to_thread inside an async step can emit events."""

    class ToThreadWorkflow(Workflow):
        @step
        async def start(self, ctx: Context, ev: StartEvent) -> WorkItemEvent | None:
            def blocking_helper() -> None:
                ctx.write_event_to_stream(ProgressEvent(message="from-thread"))
                ctx.send_event(WorkItemEvent(value=42))

            await asyncio.to_thread(blocking_helper)
            return None

        @step
        async def finish(self, ev: WorkItemEvent) -> StopEvent:
            return StopEvent(result=ev.value)

    wf = ToThreadWorkflow(timeout=5)
    handler = wf.run()
    streamed: list[str] = []
    async for ev in handler.stream_events():
        if isinstance(ev, ProgressEvent):
            streamed.append(ev.message)

    assert await handler == 42
    assert streamed == ["from-thread"]


@pytest.mark.asyncio
async def test_nested_event_loop_in_worker_thread_routes_to_workflow_loop() -> None:
    """Calling send_event/write_event_to_stream from asyncio.run() in a worker thread uses the workflow loop."""
    wf = _MinimalWorkflow()
    workflow_loop = asyncio.get_running_loop()
    adapter = _RecordingAdapter()
    internal_ctx = InternalContext(internal_adapter=adapter, workflow=wf)

    inner_loop_holder: list[asyncio.AbstractEventLoop] = []

    def run_with_nested_loop() -> None:
        async def nested() -> None:
            inner_loop_holder.append(asyncio.get_running_loop())
            internal_ctx.write_event_to_stream(ProgressEvent(message="nested"))
            internal_ctx.send_event(WorkItemEvent(value=1))

        asyncio.run(nested())

    await asyncio.to_thread(run_with_nested_loop)
    await internal_ctx._finalize_step()

    assert len(inner_loop_holder) == 1
    assert inner_loop_holder[0] is not workflow_loop
    assert len(adapter.streamed) == 1
    assert adapter.streamed[0][1] is workflow_loop
    assert len(adapter.sent) == 1
    assert adapter.sent[0][1] is workflow_loop


@pytest.mark.asyncio
async def test_finalize_step_awaits_slow_threadsafe_tasks_and_logs_errors(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """_finalize_step waits for cross-thread tasks to finish and logs task exceptions."""
    wf = _MinimalWorkflow()
    slow_adapter = _RecordingAdapter(delay=0.05)
    slow_ctx = InternalContext(internal_adapter=slow_adapter, workflow=wf)

    await asyncio.to_thread(
        lambda: slow_ctx.write_event_to_stream(ProgressEvent(message="slow"))
    )
    await slow_ctx._finalize_step()
    assert len(slow_adapter.streamed) == 1
    assert isinstance(slow_adapter.streamed[0][0], ProgressEvent)
    assert slow_adapter.streamed[0][0].message == "slow"

    failing_adapter = _RecordingAdapter(delay=0.02, fail_on_stream=True)
    failing_ctx = InternalContext(internal_adapter=failing_adapter, workflow=wf)
    with caplog.at_level(logging.ERROR, logger="workflows.context.internal_context"):
        await asyncio.to_thread(
            lambda: failing_ctx.write_event_to_stream(ProgressEvent(message="boom"))
        )
        await failing_ctx._finalize_step()

    assert any(
        "Background task failed with exception" in rec.message for rec in caplog.records
    )


@pytest.mark.asyncio
async def test_finalize_step_drains_workers_submitted_during_finalization() -> None:
    """_finalize_step loops until tasks submitted mid-finalization also complete."""
    wf = _MinimalWorkflow()
    submitted_followup = False
    followup_thread: threading.Thread | None = None

    def _on_stream(ev: Event) -> None:
        nonlocal submitted_followup, followup_thread
        if (
            not submitted_followup
            and isinstance(ev, ProgressEvent)
            and ev.message == "first"
        ):
            submitted_followup = True
            # Submit one task directly on the loop and one from a worker thread
            # while _finalize_step() is awaiting the first task.
            internal_ctx.write_event_to_stream(ProgressEvent(message="second-loop"))
            thread_done = threading.Event()

            def _submit_from_thread() -> None:
                internal_ctx.write_event_to_stream(
                    ProgressEvent(message="third-thread")
                )
                thread_done.set()

            followup_thread = threading.Thread(target=_submit_from_thread)
            followup_thread.start()
            assert thread_done.wait(timeout=2.0)

    adapter = _RecordingAdapter(delay=0.03, on_stream=_on_stream)
    internal_ctx = InternalContext(internal_adapter=adapter, workflow=wf)

    await asyncio.to_thread(
        lambda: internal_ctx.write_event_to_stream(ProgressEvent(message="first"))
    )
    await internal_ctx._finalize_step()
    if followup_thread is not None:
        followup_thread.join(timeout=2.0)

    messages = [
        ev.message for ev, _ in adapter.streamed if isinstance(ev, ProgressEvent)
    ]
    assert messages == ["first", "second-loop", "third-thread"]


@pytest.mark.asyncio
async def test_cancel_background_tasks_cancels_threadsafe_tasks() -> None:
    """cancel_background_tasks cancels pending cross-thread tasks without deadlocking."""
    wf = _MinimalWorkflow()
    started = asyncio.Event()
    release = asyncio.Event()
    adapter = _RecordingAdapter(started_event=started, release_event=release)
    internal_ctx = InternalContext(internal_adapter=adapter, workflow=wf)

    await asyncio.to_thread(
        lambda: internal_ctx.write_event_to_stream(ProgressEvent(message="blocked"))
    )
    await asyncio.wait_for(started.wait(), timeout=2.0)

    internal_ctx.cancel_background_tasks()
    release.set()
    await asyncio.sleep(0)
    await internal_ctx._finalize_step()
    assert adapter.streamed == []


@pytest.mark.asyncio
async def test_post_cancellation_suppresses_new_and_queued_events() -> None:
    """Events queued right before cancel or submitted after cancel never invoke the adapter."""
    wf = _MinimalWorkflow()
    adapter = _RecordingAdapter()
    internal_ctx = InternalContext(internal_adapter=adapter, workflow=wf)

    step_ctx = StepWorkerContext(
        event=StartEvent(),
        state=StepWorkerState(
            step_name="start",
            collected_events={},
            collected_waiters=[],
            invocation_id="inv-cancel",
        ),
        returns=Returns(return_values=[]),
    )
    token = StepWorkerStateContextVar.set(step_ctx)
    try:
        # Queue cross-thread calls while blocking the loop thread so their
        # call_soon_threadsafe callbacks have not executed yet when cancel runs.
        queued = threading.Event()
        ctx_copy = contextvars.copy_context()

        def _enqueue_before_cancel() -> None:
            internal_ctx.write_event_to_stream(ProgressEvent(message="queued"))
            internal_ctx.send_event(WorkItemEvent(value=1))
            queued.set()

        t = threading.Thread(target=ctx_copy.run, args=(_enqueue_before_cancel,))
        t.start()
        assert queued.wait(timeout=2.0)
        t.join(timeout=2.0)

        internal_ctx.cancel_background_tasks()
        sends_before_post_cancel = len(step_ctx.sends.entries)

        # Calls submitted after cancellation are dropped immediately without
        # touching step_ctx.sends or the adapter.
        await asyncio.to_thread(
            lambda: (
                internal_ctx.write_event_to_stream(ProgressEvent(message="after")),
                internal_ctx.send_event(WorkItemEvent(value=2)),
            )
        )
        await asyncio.sleep(0)
        await internal_ctx._finalize_step()
    finally:
        StepWorkerStateContextVar.reset(token)

    assert adapter.streamed == []
    assert adapter.sent == []
    assert len(step_ctx.sends.entries) == sends_before_post_cancel


def test_execute_task_without_event_loop_closes_coroutine() -> None:
    """Calling write_event_to_stream without any event loop raises RuntimeError without leaking a coroutine."""
    wf = _MinimalWorkflow()
    adapter = _RecordingAdapter()
    internal_ctx = InternalContext(internal_adapter=adapter, workflow=wf)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", RuntimeWarning)
        with pytest.raises(RuntimeError, match="no running event loop"):
            internal_ctx.write_event_to_stream(ProgressEvent(message="orphan"))

    unawaited = [w for w in caught if "was never awaited" in str(w.message)]
    assert unawaited == []


@pytest.mark.asyncio
async def test_sync_step_concurrent_threads_preserve_send_and_delivery_order() -> None:
    """Concurrent worker threads assign contiguous emission indices and deliver in matching order."""
    wf = _MinimalWorkflow()
    adapter = _RecordingAdapter()
    internal_ctx = InternalContext(internal_adapter=adapter, workflow=wf)

    step_ctx = StepWorkerContext(
        event=StartEvent(),
        state=StepWorkerState(
            step_name="scatter",
            collected_events={},
            collected_waiters=[],
            invocation_id="inv-concurrent",
        ),
        returns=Returns(return_values=[]),
    )

    num_threads = 16
    per_thread = 32
    total_items = num_threads * per_thread
    barrier = threading.Barrier(num_threads)

    token = StepWorkerStateContextVar.set(step_ctx)
    old_switch_interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:

        def _worker(worker_idx: int) -> None:
            barrier.wait(timeout=5.0)
            base = worker_idx * per_thread
            for offset in range(per_thread):
                internal_ctx.send_event(WorkItemEvent(value=base + offset))

        def _run_pool() -> None:
            with concurrent.futures.ThreadPoolExecutor(max_workers=num_threads) as pool:
                futures = [
                    pool.submit(contextvars.copy_context().run, _worker, idx)
                    for idx in range(num_threads)
                ]
                for fut in futures:
                    fut.result()

        await asyncio.to_thread(_run_pool)
        await internal_ctx._finalize_step()
    finally:
        sys.setswitchinterval(old_switch_interval)
        StepWorkerStateContextVar.reset(token)

    recorded = step_ctx.sends.entries
    assert len(recorded) == total_items
    assert [entry.index for entry in recorded] == list(range(total_items))

    delivered_ticks = [
        tick for tick, _ in adapter.sent if isinstance(tick, TickAddEvent)
    ]
    assert len(delivered_ticks) == total_items
    assert [
        tick.emission.index for tick in delivered_ticks if tick.emission is not None
    ] == list(range(total_items))
    assert [
        tick.event.value
        for tick in delivered_ticks
        if isinstance(tick.event, WorkItemEvent)
    ] == [
        entry.event.value
        for entry in recorded
        if isinstance(entry.event, WorkItemEvent)
    ]


@pytest.mark.asyncio
async def test_sync_step_concurrent_threads_send_event_end_to_end() -> None:
    """End-to-end sync @step scattering events across threads delivers all items downstream."""
    num_threads = 8
    per_thread = 8
    total_items = num_threads * per_thread
    barrier = threading.Barrier(num_threads)

    class ConcurrentThreadsWorkflow(Workflow):
        @step
        def scatter(self, ctx: Context, ev: StartEvent) -> WorkItemEvent | None:
            def _worker(worker_idx: int) -> None:
                barrier.wait(timeout=5.0)
                base = worker_idx * per_thread
                for offset in range(per_thread):
                    ctx.send_event(WorkItemEvent(value=base + offset))

            with concurrent.futures.ThreadPoolExecutor(max_workers=num_threads) as pool:
                futures = [
                    pool.submit(contextvars.copy_context().run, _worker, idx)
                    for idx in range(num_threads)
                ]
                for fut in futures:
                    fut.result()
            return None

        @step
        async def gather(self, ctx: Context, ev: WorkItemEvent) -> StopEvent | None:
            events = ctx.collect_events(ev, [WorkItemEvent] * total_items)
            if events is None:
                return None
            return StopEvent(
                result=sorted(e.value for e in events if isinstance(e, WorkItemEvent))
            )

    wf = ConcurrentThreadsWorkflow(timeout=5)
    result = await wf.run()
    assert result == list(range(total_items))


@pytest.mark.asyncio
async def test_eager_task_factory_no_deadlock_on_reentrant_send() -> None:
    """Re-entrant send_event under asyncio.eager_task_factory does not deadlock."""
    if sys.version_info < (3, 12):
        pytest.skip("asyncio.eager_task_factory requires Python 3.12+")
    wf = _MinimalWorkflow()
    loop = asyncio.get_running_loop()
    orig_factory = loop.get_task_factory()
    loop.set_task_factory(asyncio.eager_task_factory)

    step_ctx = StepWorkerContext(
        event=StartEvent(),
        state=StepWorkerState(
            step_name="start",
            collected_events={},
            collected_waiters=[],
            invocation_id="inv-eager",
        ),
        returns=Returns(return_values=[]),
    )

    reentered = False

    def _on_send(tick: WorkflowTick) -> None:
        nonlocal reentered
        if (
            not reentered
            and isinstance(tick, TickAddEvent)
            and isinstance(tick.event, WorkItemEvent)
            and tick.event.value == 1
        ):
            reentered = True
            internal_ctx.send_event(WorkItemEvent(value=2))

    adapter = _RecordingAdapter(on_send=_on_send)
    internal_ctx = InternalContext(internal_adapter=adapter, workflow=wf)

    token = StepWorkerStateContextVar.set(step_ctx)
    try:
        internal_ctx.send_event(WorkItemEvent(value=1))
        await asyncio.wait_for(internal_ctx._finalize_step(), timeout=2.0)
    finally:
        StepWorkerStateContextVar.reset(token)
        loop.set_task_factory(orig_factory)

    delivered_ticks = [
        tick for tick, _ in adapter.sent if isinstance(tick, TickAddEvent)
    ]
    assert [
        tick.event.value
        for tick in delivered_ticks
        if isinstance(tick.event, WorkItemEvent)
    ] == [1, 2]
    assert [
        tick.emission.index for tick in delivered_ticks if tick.emission is not None
    ] == [0, 1]


@pytest.mark.asyncio
async def test_mixed_worker_thread_and_loop_thread_preserve_fifo_order() -> None:
    """Interleaved worker-thread and loop-thread sends preserve exact FIFO delivery order."""
    wf = _MinimalWorkflow()
    adapter = _RecordingAdapter()
    internal_ctx = InternalContext(internal_adapter=adapter, workflow=wf)

    step_ctx = StepWorkerContext(
        event=StartEvent(),
        state=StepWorkerState(
            step_name="start",
            collected_events={},
            collected_waiters=[],
            invocation_id="inv-mixed",
        ),
        returns=Returns(return_values=[]),
    )

    token = StepWorkerStateContextVar.set(step_ctx)
    try:
        sent_first = threading.Event()
        send_third = threading.Event()
        sent_third = threading.Event()
        ctx_copy = contextvars.copy_context()

        def _thread_sender() -> None:
            internal_ctx.send_event(WorkItemEvent(value=0))
            sent_first.set()
            assert send_third.wait(timeout=2.0)
            internal_ctx.send_event(WorkItemEvent(value=2))
            sent_third.set()

        t = threading.Thread(target=ctx_copy.run, args=(_thread_sender,))
        t.start()
        # Keep the event loop thread busy so all three sends enqueue before
        # any scheduled callback runs.
        assert sent_first.wait(timeout=2.0)
        internal_ctx.send_event(WorkItemEvent(value=1))
        send_third.set()
        assert sent_third.wait(timeout=2.0)
        t.join(timeout=2.0)

        await internal_ctx._finalize_step()
    finally:
        StepWorkerStateContextVar.reset(token)

    assert [entry.index for entry in step_ctx.sends.entries] == [0, 1, 2]
    delivered_ticks = [
        tick for tick, _ in adapter.sent if isinstance(tick, TickAddEvent)
    ]
    assert [
        tick.emission.index for tick in delivered_ticks if tick.emission is not None
    ] == [0, 1, 2]
    assert [
        tick.event.value
        for tick in delivered_ticks
        if isinstance(tick.event, WorkItemEvent)
    ] == [0, 1, 2]


@pytest.mark.asyncio
async def test_handler_cancel_run_suppresses_late_sync_step_events() -> None:
    """Cancelling a workflow via handler.cancel_run() suppresses late events from a sync step thread."""
    step_started = threading.Event()
    allow_finish = threading.Event()
    step_finished = threading.Event()
    recorded_stream: list[Event] = []
    recorded_sends: list[WorkflowTick] = []

    class _SpyInternalAdapter(BaseInternalRunAdapterDecorator):
        async def write_to_event_stream(self, event: Event) -> None:
            recorded_stream.append(event)
            await super().write_to_event_stream(event)

        async def send_event(self, tick: WorkflowTick) -> None:
            recorded_sends.append(tick)
            await super().send_event(tick)

    class _SpyRuntime(BaseRuntimeDecorator):
        def get_internal_adapter(self, workflow: Workflow) -> InternalRunAdapter:
            return _SpyInternalAdapter(super().get_internal_adapter(workflow))

    class CancellableSyncWorkflow(Workflow):
        @step
        def slow_sync(self, ctx: Context, ev: StartEvent) -> WorkItemEvent | StopEvent:
            step_started.set()
            allow_finish.wait(timeout=4.0)
            ctx.write_event_to_stream(ProgressEvent(message="late"))
            ctx.send_event(WorkItemEvent(value=1))
            step_finished.set()
            return StopEvent(result="unreachable")

        @step
        async def finish(self, ev: WorkItemEvent) -> StopEvent:
            return StopEvent(result=ev.value)

    wf = CancellableSyncWorkflow(timeout=5, runtime=_SpyRuntime(BasicRuntime()))
    handler = wf.run()

    assert await asyncio.to_thread(step_started.wait, 4.0)
    await handler.cancel_run()
    allow_finish.set()
    assert await asyncio.to_thread(step_finished.wait, 4.0)
    await asyncio.sleep(0.02)

    assert any(isinstance(ev, WorkflowCancelledEvent) for ev in recorded_stream)
    assert not any(
        isinstance(ev, ProgressEvent) and ev.message == "late" for ev in recorded_stream
    )
    assert not any(
        isinstance(tick, TickAddEvent) and isinstance(tick.event, WorkItemEvent)
        for tick in recorded_sends
    )


@pytest.mark.asyncio
async def test_finalize_step_closes_submission_boundary() -> None:
    """Calls to send_event / write_event_to_stream after _finalize_step() are suppressed."""
    wf = _MinimalWorkflow()
    adapter = _RecordingAdapter()
    internal_ctx = InternalContext(internal_adapter=adapter, workflow=wf)

    step_ctx = StepWorkerContext(
        event=StartEvent(),
        state=StepWorkerState(
            step_name="start",
            collected_events={},
            collected_waiters=[],
            invocation_id="inv-finalized",
        ),
        returns=Returns(return_values=[]),
    )

    token = StepWorkerStateContextVar.set(step_ctx)
    try:
        await internal_ctx._finalize_step()

        internal_ctx.write_event_to_stream(ProgressEvent(message="after-loop"))
        internal_ctx.send_event(WorkItemEvent(value=1))
        await asyncio.to_thread(
            lambda: (
                internal_ctx.write_event_to_stream(
                    ProgressEvent(message="after-thread")
                ),
                internal_ctx.send_event(WorkItemEvent(value=2)),
            )
        )
        await asyncio.sleep(0)
    finally:
        StepWorkerStateContextVar.reset(token)

    assert adapter.streamed == []
    assert adapter.sent == []
    assert step_ctx.sends.entries == []
