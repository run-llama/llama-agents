import asyncio

import pytest
from workflows import Workflow, step
from workflows.events import (
    Event,
    StartEvent,
    StopEvent,
    WorkflowCancelledEvent,
    WorkflowFailedEvent,
    WorkflowTimedOutEvent,
)
from workflows.handler import WorkflowHandler


class SlowStep(Workflow):
    @step
    async def s(self, ev: StartEvent) -> StopEvent:
        await asyncio.sleep(1.0)
        return StopEvent(result="ok")


class Failing(Workflow):
    @step
    async def s(self, ev: StartEvent) -> StopEvent:
        raise ValueError("step boom")


class Ok(Workflow):
    @step
    async def s(self, ev: StartEvent) -> StopEvent:
        return StopEvent(result="ok")


async def _drain(handler: WorkflowHandler) -> Event | None:
    last = None
    try:
        async for ev in handler.stream_events():
            last = ev
    except Exception:
        pass
    return last


@pytest.mark.asyncio
async def test_get_stop_event_after_timeout() -> None:
    handler = SlowStep(timeout=0.05).run()
    with pytest.raises(Exception):
        await handler
    stop = handler.get_stop_event()
    assert isinstance(stop, WorkflowTimedOutEvent)


@pytest.mark.asyncio
async def test_get_stop_event_after_step_failure() -> None:
    handler = Failing().run()
    with pytest.raises(ValueError, match="step boom"):
        await handler
    stop = handler.get_stop_event()
    assert isinstance(stop, WorkflowFailedEvent)
    assert stop.step_name == "s"


@pytest.mark.asyncio
async def test_get_stop_event_after_success() -> None:
    handler = Ok().run()
    assert await handler == "ok"
    stop = handler.get_stop_event()
    assert isinstance(stop, StopEvent)
    assert stop.result == "ok"


@pytest.mark.asyncio
async def test_get_stop_event_after_cancel() -> None:
    handler = SlowStep().run()
    await asyncio.sleep(0.05)
    await handler.cancel_run()
    with pytest.raises(Exception):
        await handler
    assert isinstance(handler.get_stop_event(), WorkflowCancelledEvent)
