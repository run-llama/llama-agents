# SPDX-License-Identifier: MIT
# Copyright (c) 2026 LlamaIndex Inc.

import asyncio
from unittest import mock

import pytest
from workflows import Workflow, step
from workflows.errors import WorkflowRuntimeError, WorkflowTimeoutError
from workflows.events import (
    StartEvent,
    StopEvent,
    WorkflowCancelledEvent,
    WorkflowFailedEvent,
    WorkflowTimedOutEvent,
)
from workflows.handler import WorkflowHandler
from workflows.runtime.runtime_decorators import BaseExternalRunAdapterDecorator

from tests.runtime.conftest import MockRunAdapter


def _create_mock_handler() -> WorkflowHandler:
    """Create a WorkflowHandler with MockRunAdapter."""
    workflow = mock.MagicMock(spec=Workflow)
    workflow.workflow_name = "TestWorkflow"
    adapter = MockRunAdapter(run_id="test-run-id")
    return WorkflowHandler(workflow=workflow, external_adapter=adapter)


@pytest.mark.asyncio
async def test_str() -> None:
    h = _create_mock_handler()
    # The str representation shows workflow name, run_id, and result
    assert "TestWorkflow" in str(h)
    assert "test-run-id" in str(h)


@pytest.mark.asyncio
async def test_stream_events_consume_only_once() -> None:
    h = _create_mock_handler()
    h._all_events_consumed = True

    with pytest.raises(
        WorkflowRuntimeError,
        match="All the streamed events have already been consumed.",
    ):
        async for _ in h.stream_events():
            pass


@pytest.mark.asyncio
async def test_get_stop_event_after_timeout() -> None:
    class SlowWorkflow(Workflow):
        @step
        async def slow(self, ev: StartEvent) -> StopEvent:
            await asyncio.sleep(1.0)
            return StopEvent(result="ok")

    handler = SlowWorkflow(timeout=0.05).run()
    with pytest.raises(WorkflowTimeoutError):
        await handler

    assert handler.is_done()
    stop_event = handler.get_stop_event()
    assert isinstance(stop_event, WorkflowTimedOutEvent)


@pytest.mark.asyncio
async def test_get_stop_event_after_step_failure() -> None:
    class FailingWorkflow(Workflow):
        @step
        async def fail(self, ev: StartEvent) -> StopEvent:
            raise ValueError("step boom")

    handler = FailingWorkflow().run()
    with pytest.raises(ValueError, match="step boom"):
        await handler

    assert handler.is_done()
    stop_event = handler.get_stop_event()
    assert isinstance(stop_event, WorkflowFailedEvent)
    assert stop_event.step_name == "fail"
    assert isinstance(stop_event.exception, ValueError)


@pytest.mark.asyncio
async def test_get_stop_event_after_streaming_failure() -> None:
    class FailingWorkflow(Workflow):
        @step
        async def fail(self, ev: StartEvent) -> StopEvent:
            raise RuntimeError("boom")

    handler = FailingWorkflow().run()
    streamed = []
    async for ev in handler.stream_events():
        streamed.append(ev)

    with pytest.raises(RuntimeError, match="boom"):
        await handler

    assert isinstance(streamed[-1], WorkflowFailedEvent)
    assert handler.get_stop_event() is streamed[-1]


@pytest.mark.asyncio
async def test_get_stop_event_after_cancel() -> None:
    class SlowWorkflow(Workflow):
        @step
        async def slow(self, ev: StartEvent) -> StopEvent:
            await asyncio.sleep(5.0)
            return StopEvent(result="ok")

    handler = SlowWorkflow(timeout=10.0).run()
    await asyncio.sleep(0.02)
    await handler.cancel_run()

    assert handler.is_done()
    assert isinstance(handler.get_stop_event(), WorkflowCancelledEvent)


def test_external_adapter_decorator_forwards_get_stop_event() -> None:
    stop = WorkflowFailedEvent(step_name="s", exception=ValueError("err"))
    inner = MockRunAdapter(run_id="r1")
    inner.get_stop_event = lambda: stop  # type: ignore[method-assign]
    dec = BaseExternalRunAdapterDecorator(inner)
    assert dec.get_stop_event() is stop
