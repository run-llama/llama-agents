# SPDX-License-Identifier: MIT
# Copyright (c) 2026 LlamaIndex Inc.
"""Regression test: restoring at an idle point must not lose a sent event.

A run saved with ``ctx.to_dict()`` and restored with ``Context.from_dict()``
at every idle point lost a ``Reply`` that had already been sent: the idle
event was published while the reply's tick was still waiting to be reduced,
so the snapshot never contained it and cancelling the old run discarded it.
The nested fan-out below then never completed its inner join, the outer
join never received ``LeftDone``, and the restored run hung.

See https://github.com/run-llama/llama_index/issues/23515
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import pytest
from workflows import Context, Workflow, step
from workflows.events import (
    Event,
    HumanResponseEvent,
    InputRequiredEvent,
    StartEvent,
    StopEvent,
    WorkflowIdleEvent,
)


class Left(Event):
    pass


class Right(Event):
    n: int = 0


class A(Event):
    pass


class B(Event):
    pass


class ADone(Event):
    pass


class BDone(Event):
    pass


class LeftDone(Event):
    pass


class RightDone(Event):
    pass


class Ask(InputRequiredEvent):
    waiter: str


class Reply(HumanResponseEvent):
    waiter: str


async def _wait(ctx: Context, waiter: str) -> None:
    await ctx.wait_for_event(
        Reply,
        waiter_event=Ask(waiter=waiter),
        waiter_id=waiter,
        requirements={"waiter": waiter},
        timeout=None,
    )


class NestedFanOut(Workflow):
    @step
    async def start(self, ev: StartEvent) -> list[Left | Right]:
        return [Left(), Right()]

    @step
    async def left(self, ev: Left) -> list[A | B]:
        # A fan-out nested in the first member.
        return [A(), B()]

    @step
    async def a(self, ctx: Context, ev: A) -> ADone:
        await _wait(ctx, "a")
        return ADone()

    @step
    async def b(self, ctx: Context, ev: B) -> BDone:
        await _wait(ctx, "b")
        return BDone()

    @step
    async def inner(self, events: list[ADone | BDone]) -> LeftDone:
        return LeftDone()

    @step
    async def right(self, ctx: Context, ev: Right) -> Right | RightDone:
        await _wait(ctx, f"r{ev.n}")
        # The other member asks twice.
        return Right(n=1) if ev.n == 0 else RightDone()

    @step
    async def outer(self, events: list[LeftDone | RightDone]) -> StopEvent:
        return StopEvent(result=sorted(type(item).__name__ for item in events))


async def _run(restore: bool) -> object:
    workflow = NestedFanOut(timeout=None)
    handler = workflow.run()
    stream = handler.stream_events(expose_internal=True)
    while True:
        asks: list[str] = []
        async for item in stream:
            # Until the run is idle, waiting on its requests.
            if isinstance(item, Ask):
                asks.append(item.waiter)
            elif isinstance(item, WorkflowIdleEvent) and asks:
                break
        if not asks:
            return await handler
        if restore:
            # As after a restart: save the idle run and restore it into a
            # fresh workflow.
            saved = handler.ctx.to_dict()
            await handler.cancel_run()
            try:
                await handler
            except BaseException:
                pass
            workflow = NestedFanOut(timeout=None)
            handler = workflow.run(ctx=Context.from_dict(workflow, saved))
            stream = handler.stream_events(expose_internal=True)
            async for item in stream:
                if isinstance(item, WorkflowIdleEvent):
                    # Restored and waiting again.
                    break
        for waiter in asks:
            handler.ctx.send_event(Reply(waiter=waiter))


@pytest.mark.asyncio
async def test_nested_fanout_in_place_and_restored_at_every_idle() -> None:
    for restore in (False, True):
        result = await asyncio.wait_for(_run(restore), timeout=10)
        assert result == ["LeftDone", "RightDone"]


class ThreeWaiters(Workflow):
    @step
    async def start(self, ev: StartEvent) -> list[A | B | Right]:
        return [A(), B(), Right()]

    @step
    async def a(self, ctx: Context, ev: A) -> ADone:
        await _wait(ctx, "a")
        return ADone()

    @step
    async def b(self, ctx: Context, ev: B) -> BDone:
        await _wait(ctx, "b")
        return BDone()

    @step
    async def c(self, ctx: Context, ev: Right) -> RightDone:
        await _wait(ctx, "c")
        return RightDone()

    @step
    async def join(self, events: list[ADone | BDone | RightDone]) -> StopEvent:
        return StopEvent(result=sorted(type(item).__name__ for item in events))


async def _until_idle(stream: AsyncIterator[Event]) -> None:
    async for item in stream:
        if isinstance(item, WorkflowIdleEvent):
            return
    raise AssertionError("workflow ended before the expected idle point")


@pytest.mark.parametrize("duplicates", [1, 3])
async def test_duplicate_reply_before_valid_reply_survives_restore_at_idle(
    duplicates: int,
) -> None:
    # A duplicate reply for a completed waiter, immediately followed by a
    # valid reply for another waiter: harvesting the duplicate must not let
    # idle publish before the valid reply is journaled, or a snapshot taken
    # at that idle point loses it.
    workflow = ThreeWaiters(timeout=None)
    handler = workflow.run()
    await _until_idle(handler.stream_events(expose_internal=True))
    handler.ctx.send_event(Reply(waiter="a"))
    await _until_idle(handler.stream_events(expose_internal=True))
    for _ in range(duplicates):
        handler.ctx.send_event(Reply(waiter="a"))
    handler.ctx.send_event(Reply(waiter="b"))
    await _until_idle(handler.stream_events(expose_internal=True))

    saved = handler.ctx.to_dict()
    await handler.cancel_run()
    try:
        await handler
    except BaseException:
        pass
    workflow = ThreeWaiters(timeout=None)
    handler = workflow.run(ctx=Context.from_dict(workflow, saved))
    await _until_idle(handler.stream_events(expose_internal=True))
    handler.ctx.send_event(Reply(waiter="c"))
    result = await asyncio.wait_for(handler, timeout=10)
    assert result == ["ADone", "BDone", "RightDone"]


async def test_completed_pull_is_selected_through_adapter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Durable adapters advance their replay cursor when wait_for_next_task
    # selects a completed pull. The runner must not harvest a completed
    # pull directly during the idle check, or the cursor stays behind the
    # tick that was reduced and replay desyncs.
    from workflows.plugins.basic import InternalAsyncioAdapter
    from workflows.runtime.types.named_task import NamedTask, PendingStart, PullTask
    from workflows.runtime.types.plugin import WaitForNextTaskResult

    started_pulls: list[asyncio.Task[object]] = []
    selected: list[asyncio.Task[object]] = []
    original = InternalAsyncioAdapter.wait_for_next_task

    suppressed = False

    async def tracking_wait(
        self: InternalAsyncioAdapter,
        running: list[NamedTask],
        pending: list[PendingStart],
        timeout: float | None = None,
    ) -> WaitForNextTaskResult:
        nonlocal suppressed
        result = await original(self, running, pending, timeout)
        if timeout == 0 and not suppressed and result.completed is not None:
            # A durable adapter may report a timeout before observing the
            # pull completion; selection (and its cursor advance) then
            # happens on a later wait_for_next_task call.
            suppressed = True
            result = WaitForNextTaskResult(None, result.started)
        started_pulls.extend(
            named.task for named in result.started if isinstance(named, PullTask)
        )
        if result.completed is not None:
            selected.append(result.completed)
        return result

    monkeypatch.setattr(InternalAsyncioAdapter, "wait_for_next_task", tracking_wait)

    workflow = ThreeWaiters(timeout=None)
    handler = workflow.run()
    await _until_idle(handler.stream_events(expose_internal=True))
    handler.ctx.send_event(Reply(waiter="a"))
    await _until_idle(handler.stream_events(expose_internal=True))
    handler.ctx.send_event(Reply(waiter="a"))  # duplicate for completed waiter
    handler.ctx.send_event(Reply(waiter="b"))
    await _until_idle(handler.stream_events(expose_internal=True))
    handler.ctx.send_event(Reply(waiter="c"))
    result = await asyncio.wait_for(handler, timeout=10)
    assert result == ["ADone", "BDone", "RightDone"]

    completed_pulls = [
        task for task in started_pulls if task.done() and not task.cancelled()
    ]
    assert completed_pulls
    assert all(task in selected for task in completed_pulls)


async def test_early_pulls_limited_to_opted_in_adapters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Early pulls (starting the next pull ahead of an idle check) are
    # limited to adapters that opt in -- the in-memory adapter. Durable
    # adapters keep the previous idle behavior until replay in both
    # directions is verified to preserve the recorded tick order, while
    # completed pulls are still selected through wait_for_next_task.
    from workflows.plugins.basic import InternalAsyncioAdapter
    from workflows.runtime.runtime_decorators import (
        BaseInternalRunAdapterDecorator,
    )
    from workflows.runtime.types.named_task import NamedTask, PendingPull, PendingStart
    from workflows.runtime.types.plugin import InternalRunAdapter, WaitForNextTaskResult

    assert InternalAsyncioAdapter.supports_early_pulls is True
    assert InternalRunAdapter.supports_early_pulls is False

    class _Decorator(BaseInternalRunAdapterDecorator):
        pass

    queues_adapter = InternalAsyncioAdapter.__new__(InternalAsyncioAdapter)
    assert _Decorator(queues_adapter).supports_early_pulls is True

    original = InternalAsyncioAdapter.wait_for_next_task

    async def run_scenario(early_pulls: bool) -> list[tuple[float | None, bool]]:
        calls: list[tuple[float | None, bool]] = []

        async def tracking_wait(
            self: InternalAsyncioAdapter,
            running: list[NamedTask],
            pending: list[PendingStart],
            timeout: float | None = None,
        ) -> WaitForNextTaskResult:
            calls.append((timeout, any(isinstance(p, PendingPull) for p in pending)))
            return await original(self, running, pending, timeout)

        monkeypatch.setattr(InternalAsyncioAdapter, "wait_for_next_task", tracking_wait)
        monkeypatch.setattr(InternalAsyncioAdapter, "supports_early_pulls", early_pulls)
        workflow = ThreeWaiters(timeout=None)
        handler = workflow.run()
        await _until_idle(handler.stream_events(expose_internal=True))
        handler.ctx.send_event(Reply(waiter="a"))
        await _until_idle(handler.stream_events(expose_internal=True))
        handler.ctx.send_event(Reply(waiter="a"))  # duplicate for completed waiter
        handler.ctx.send_event(Reply(waiter="b"))
        await _until_idle(handler.stream_events(expose_internal=True))
        handler.ctx.send_event(Reply(waiter="c"))
        result = await asyncio.wait_for(handler, timeout=10)
        assert result == ["ADone", "BDone", "RightDone"]
        return calls

    # A zero-timeout wait that starts a pull is the early-pull probe.
    opted_in = await run_scenario(True)
    assert any(timeout == 0 and starts_pull for timeout, starts_pull in opted_in)
    opted_out = await run_scenario(False)
    assert not any(timeout == 0 and starts_pull for timeout, starts_pull in opted_out)
