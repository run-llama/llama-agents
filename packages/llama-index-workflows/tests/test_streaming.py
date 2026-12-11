# SPDX-License-Identifier: MIT
# Copyright (c) 2026 LlamaIndex Inc.

from __future__ import annotations

import asyncio
import json
from contextlib import aclosing
from typing import AsyncGenerator

import pytest
from workflows.context import Context
from workflows.decorators import step
from workflows.errors import WorkflowRuntimeError
from workflows.events import Event, StartEvent, StopEvent
from workflows.testing import WorkflowTestRunner
from workflows.workflow import Workflow


class StreamingWorkflow(Workflow):
    @step
    async def chat(self, ctx: Context, ev: StartEvent) -> StopEvent:
        async def stream_messages() -> AsyncGenerator[str, None]:
            resp = "Paul Graham is a British-American computer scientist, entrepreneur, vc, and writer."
            for word in resp.split():
                yield word

        async for w in stream_messages():
            ctx.write_event_to_stream(Event(msg=w))

        return StopEvent(result=None)


@pytest.mark.asyncio
async def test_multiple_sequential_streams() -> None:
    test_runner = WorkflowTestRunner(StreamingWorkflow())
    # stream 1
    await test_runner.run(StartEvent())
    # stream 2 -- should not raise an error
    await test_runner.run(StartEvent())


@pytest.mark.asyncio
async def test_consume_only_once() -> None:
    wf = StreamingWorkflow()
    handler = wf.run()

    async for _ in handler.stream_events():
        pass

    with pytest.raises(
        WorkflowRuntimeError,
        match="All the streamed events have already been consumed.",
    ):
        async for _ in handler.stream_events():
            pass

    await handler


@pytest.mark.asyncio
async def test_stream_is_consumed_when_stop_event_is_delivered() -> None:
    handler = StreamingWorkflow().run()

    async with aclosing(handler.stream_events()) as stream:
        async for event in stream:
            if isinstance(event, StopEvent):
                break
        else:
            pytest.fail("The workflow did not stream a StopEvent")

        async with aclosing(handler.stream_events()) as second_stream:
            with pytest.raises(
                WorkflowRuntimeError,
                match="All the streamed events have already been consumed.",
            ):
                await asyncio.wait_for(anext(second_stream), timeout=1)

    await handler


@pytest.mark.asyncio
async def test_multiple_ongoing_streams() -> None:
    wf = StreamingWorkflow()
    stream_1 = wf.run()
    stream_2 = wf.run()

    async for ev in stream_1.stream_events():
        if not isinstance(ev, StopEvent):
            assert "msg" in ev

    async for ev in stream_2.stream_events():
        if not isinstance(ev, StopEvent):
            assert "msg" in ev

    await asyncio.gather(stream_1, stream_2)


@pytest.mark.asyncio
async def test_resume_streams() -> None:
    class CounterWorkflow(Workflow):
        @step
        async def count(self, ctx: Context, ev: StartEvent) -> StopEvent:
            ctx.write_event_to_stream(Event(msg="hello!"))

            cur_count = await ctx.store.get("cur_count", default=0)
            await ctx.store.set("cur_count", cur_count + 1)
            return StopEvent(result="done")

    wf = CounterWorkflow()
    result = await WorkflowTestRunner(wf).run()
    ctx1 = result.ctx
    assert ctx1

    result2 = await WorkflowTestRunner(wf).run(ctx=ctx1)

    ctx2 = result2.ctx

    assert ctx2
    ctx_dict = ctx2.to_dict()
    # State is serialized as JSON strings under state_data._data for DictState
    assert json.loads(ctx_dict["state"]["state_data"]["_data"]["cur_count"]) == 2
