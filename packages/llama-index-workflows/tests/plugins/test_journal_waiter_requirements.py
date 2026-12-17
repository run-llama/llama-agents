# SPDX-License-Identifier: MIT
# Copyright (c) 2026 LlamaIndex Inc.

from __future__ import annotations

import asyncio
from typing import Any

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
from workflows.plugins.basic import BasicRuntime, JournalRecord


class Answer(HumanResponseEvent):
    name: str
    value: int


class GoA(Event):
    pass


class GoB(Event):
    pass


class Got(Event):
    name: str
    value: int


class TwoWaiters(Workflow):
    """Two steps wait for the same event type, each with its own requirements."""

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)

    @step
    async def start(self, ctx: Context, ev: StartEvent) -> GoA | GoB:
        ctx.send_event(GoA())
        return GoB()

    @step
    async def a(self, ctx: Context, ev: GoA) -> Got:
        answer = await ctx.wait_for_event(
            Answer,
            waiter_event=InputRequiredEvent(),
            waiter_id="a",
            requirements={"name": "a"},
            timeout=None,
        )
        return Got(name="a", value=answer.value)

    @step
    async def b(self, ctx: Context, ev: GoB) -> Got:
        answer = await ctx.wait_for_event(
            Answer,
            waiter_event=InputRequiredEvent(),
            waiter_id="b",
            requirements={"name": "b"},
            timeout=None,
        )
        return Got(name="b", value=answer.value)

    @step
    async def join(self, ctx: Context, ev: Got) -> StopEvent | None:
        events = ctx.collect_events(ev, [Got, Got])
        if events is None:
            return None
        return StopEvent(result=sorted((item.name, item.value) for item in events))


@pytest.fixture
def runtime() -> BasicRuntime:
    return BasicRuntime()


async def _pause_two_waiters(
    runtime: BasicRuntime,
) -> tuple[dict[str, Any], list[JournalRecord]]:
    workflow = TwoWaiters(runtime=runtime, timeout=None)
    handler = workflow.run()
    reader = asyncio.create_task(_collect(runtime, handler.run_id))
    await asyncio.sleep(0)
    async for event in handler.stream_events(expose_internal=True):
        if isinstance(event, WorkflowIdleEvent):
            break
    snapshot = handler.ctx.to_dict()
    await handler.cancel_run()
    return snapshot, await reader


async def _collect(runtime: BasicRuntime, run_id: str) -> list[JournalRecord]:
    return [record async for record in runtime.journal(run_id)]




async def test_journal_restore_keeps_waiter_requirements(
    runtime: BasicRuntime,
) -> None:
    snapshot, records = await _pause_two_waiters(runtime)

    # Resume from the snapshot: each waiter keeps its own requirements.
    workflow = TwoWaiters(runtime=runtime, timeout=None)
    handler = workflow.run(ctx=Context.from_dict(workflow, snapshot))
    await handler.send_event(Answer(name="b", value=2))
    await handler.send_event(Answer(name="a", value=1))
    snapshot_events = [
        type(event).__name__
        async for event in handler.stream_events(expose_internal=True)
    ]
    snapshot_result = await handler

    # Resume from the journal: it has to behave the same way.
    workflow = TwoWaiters(runtime=runtime, timeout=None)
    handler = workflow.run(ctx=runtime.restore(workflow, None, records))
    await handler.send_event(Answer(name="b", value=2))
    await handler.send_event(Answer(name="a", value=1))
    journal_events = [
        type(event).__name__
        async for event in handler.stream_events(expose_internal=True)
    ]
    journal_result = await handler

    assert snapshot_result == [("a", 1), ("b", 2)]
    assert "WorkflowIdleEvent" in snapshot_events
    assert journal_result == snapshot_result
    assert "WorkflowIdleEvent" in journal_events
