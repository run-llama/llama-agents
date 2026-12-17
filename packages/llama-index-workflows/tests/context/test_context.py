# SPDX-License-Identifier: MIT
# Copyright (c) 2026 LlamaIndex Inc.

from __future__ import annotations

import asyncio
import base64
import gc
import json
import pickle
import weakref
from typing import cast

import pytest
from pydantic import BaseModel
from workflows.context import Context
from workflows.context.context import (
    _warn_cancel_before_start,
    _warn_cancel_in_step,
    _warn_get_result,
    _warn_is_running_in_step,
)
from workflows.context.context_types import CURRENT_SERIALIZED_VERSION
from workflows.context.external_context import ExternalContext
from workflows.context.internal_context import InternalContext
from workflows.context.serializers import JsonSerializer, PickleSerializer
from workflows.context.state_store import (
    DictState,
    InMemoryStateStore,
    decode_state,
    deserialize_state_from_dict,
    encode_state,
)
from workflows.decorators import step
from workflows.errors import ContextSerdeError, ContextStateError, WorkflowRuntimeError
from workflows.events import (
    Event,
    HumanResponseEvent,
    InputRequiredEvent,
    StartEvent,
    StopEvent,
)
from workflows.plugins.basic import (
    AsyncioAdapterQueues,
    BasicRuntime,
    setting_run_id,
)
from workflows.retry_policy import retry_policy, stop_after_attempt, wait_fixed
from workflows.runtime.types.internal_state import BrokerState
from workflows.runtime.types.ticks import TickAddEvent
from workflows.testing import WorkflowTestRunner
from workflows.workflow import Workflow

from ..conftest import (  # type: ignore[import]
    AnotherTestEvent,
    LastEvent,
    OneTestEvent,
)


@pytest.fixture()
def internal_ctx(workflow: Workflow) -> Context:
    """Create a context directly in internal face for testing store operations."""
    # Set up a runtime with state store for this workflow
    runtime = BasicRuntime()
    run_id = "test-run"
    init_state = BrokerState.from_workflow(workflow)
    # Create queues with state store so get_internal_adapter() returns adapter with store
    queues = AsyncioAdapterQueues(
        run_id=run_id,
        init_state=init_state,
        state_store=InMemoryStateStore(DictState()),
    )
    runtime._queues[run_id] = queues
    workflow._runtime = runtime
    with setting_run_id(run_id):
        return Context._create_internal(workflow=workflow)


@pytest.mark.asyncio
async def test_collect_events() -> None:
    ev1 = OneTestEvent()
    ev2 = AnotherTestEvent()

    class TestWorkflow(Workflow):
        @step
        async def step1(self, _: StartEvent) -> OneTestEvent:
            return ev1

        @step
        async def step2(self, _: StartEvent) -> AnotherTestEvent:
            return ev2

        @step
        async def step3(
            self, ctx: Context, ev: OneTestEvent | AnotherTestEvent
        ) -> StopEvent | None:
            events = ctx.collect_events(ev, [OneTestEvent, AnotherTestEvent])
            if events is None:
                return None
            return StopEvent(result=events)

    r = await WorkflowTestRunner(TestWorkflow()).run()
    assert r.result == [ev1, ev2]


class BatchBoundary(Event):
    done: bool


class Advance(InputRequiredEvent):
    label: str


class CollectionProgress(Event):
    label: str
    matched: bool


@pytest.mark.asyncio
@pytest.mark.parametrize("restore", [False, True], ids=["live", "restored"])
async def test_collect_events_keeps_surplus_for_the_next_batch(restore: bool) -> None:
    class BufferedWorkflow(Workflow):
        @step
        async def begin(
            self, ctx: Context, ev: StartEvent
        ) -> OneTestEvent | AnotherTestEvent | BatchBoundary | None:
            for label in ("a1", "a2", "a1", "a4"):
                ctx.send_event(OneTestEvent(test_param=label))
            ctx.send_event(BatchBoundary(done=False))
            return None

        @step(num_workers=1)
        async def collect(
            self, ctx: Context, ev: OneTestEvent | AnotherTestEvent | BatchBoundary
        ) -> StopEvent | None:
            if isinstance(ev, BatchBoundary):
                if ev.done:
                    return StopEvent(result=await ctx.store.get("groups", default=[]))
                ctx.write_event_to_stream(ev)
                return None
            group = ctx.collect_events(
                ev, [OneTestEvent, AnotherTestEvent, OneTestEvent]
            )
            if group is not None:
                first, middle, last = group
                groups = await ctx.store.get("groups", default=[])
                groups.append(
                    [first.test_param, middle.another_test_param, last.test_param]
                )
                await ctx.store.set("groups", groups)
            return None

    workflow = BufferedWorkflow(timeout=5)
    handler = workflow.run()
    async for event in handler.stream_events():
        if isinstance(event, BatchBoundary):
            break
    assert handler.ctx is not None
    if restore:
        snapshot = json.loads(json.dumps(handler.ctx.to_dict()))
        await handler.cancel_run()
        handler = workflow.run(ctx=Context.from_dict(workflow, snapshot))
    assert handler.ctx is not None
    for label in ("b1", "b2"):
        handler.ctx.send_event(AnotherTestEvent(another_test_param=label))
    handler.ctx.send_event(BatchBoundary(done=True))
    assert await handler == [["a1", "b1", "a2"], ["a1", "b2", "a4"]]


@pytest.mark.asyncio
async def test_collect_events_rechecks_a_delayed_event_after_batches_are_consumed() -> (
    None
):
    release = asyncio.Event()
    delayed = asyncio.Event()
    delayed_results: list[bool] = []

    class OverlapWorkflow(Workflow):
        @step
        async def begin(
            self, ev: StartEvent
        ) -> OneTestEvent | AnotherTestEvent | LastEvent:
            return OneTestEvent(test_param="a1")

        @step(num_workers=2)
        async def collect(
            self, ctx: Context, ev: OneTestEvent | AnotherTestEvent | LastEvent
        ) -> CollectionProgress | StopEvent:
            if isinstance(ev, LastEvent):
                return StopEvent(result=await ctx.store.get("pairs", default=[]))
            label = (
                ev.test_param if isinstance(ev, OneTestEvent) else ev.another_test_param
            )
            if label == "a3":
                delayed.set()
                await release.wait()
            pair = ctx.collect_events(ev, [OneTestEvent, AnotherTestEvent])
            if pair is not None:
                pairs = await ctx.store.get("pairs", default=[])
                pairs.append([pair[0].test_param, pair[1].another_test_param])
                await ctx.store.set("pairs", pairs)
            return CollectionProgress(label=label, matched=pair is not None)

        @step(num_workers=1)
        async def observe(self, ev: CollectionProgress) -> Advance | None:
            if ev.label == "a3":
                delayed_results.append(ev.matched)
                if not ev.matched:
                    return None
            return Advance(label=ev.label)

    handler = OverlapWorkflow(timeout=5).run()
    assert handler.ctx is not None
    async for event in handler.stream_events():
        if not isinstance(event, Advance):
            continue
        if event.label == "a1":
            handler.ctx.send_event(OneTestEvent(test_param="a2"))
        elif event.label == "a2":
            handler.ctx.send_event(OneTestEvent(test_param="a3"))
            await asyncio.wait_for(delayed.wait(), timeout=5)
            handler.ctx.send_event(AnotherTestEvent(another_test_param="b1"))
        elif event.label == "b1":
            handler.ctx.send_event(AnotherTestEvent(another_test_param="b2"))
        elif event.label == "b2":
            handler.ctx.send_event(AnotherTestEvent(another_test_param="b3"))
        elif event.label == "b3":
            release.set()
        elif event.label == "a3":
            handler.ctx.send_event(LastEvent())
            break
    assert await handler == [["a1", "b1"], ["a2", "b2"], ["a3", "b3"]]
    assert delayed_results == [True]


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["retry", "wait", "wait_for_pair", "legacy_wait"])
async def test_collect_events_buffers_a_redelivered_input_once(mode: str) -> None:
    attempts = 0
    pairs = []

    class RetryWorkflow(Workflow):
        @step
        async def begin(
            self, ev: StartEvent
        ) -> OneTestEvent | AnotherTestEvent | LastEvent:
            return OneTestEvent(test_param="a1")

        @step(
            num_workers=1,
            retry_policy=retry_policy(stop=stop_after_attempt(2), wait=wait_fixed(0)),
        )
        async def collect(
            self, ctx: Context, ev: OneTestEvent | AnotherTestEvent | LastEvent
        ) -> Advance | StopEvent | None:
            nonlocal attempts
            if isinstance(ev, LastEvent):
                return StopEvent(result=pairs)
            pair = ctx.collect_events(ev, [OneTestEvent, AnotherTestEvent])
            if isinstance(ev, OneTestEvent):
                attempts += 1
                if mode != "retry":
                    await ctx.wait_for_event(
                        HumanResponseEvent,
                        waiter_id="approval",
                        waiter_event=Advance(label="waiting"),
                    )
                elif attempts == 1:
                    raise ValueError("transient failure after collecting")
                return Advance(label="a1")
            if pair is not None:
                pairs.append([pair[0].test_param, pair[1].another_test_param])
                if mode == "wait_for_pair" and ev.another_test_param == "b1":
                    ctx.send_event(HumanResponseEvent())
            return None

    workflow = RetryWorkflow(timeout=5)
    handler = workflow.run()
    if mode == "legacy_wait":
        async for event in handler.stream_events():
            if isinstance(event, Advance) and event.label == "waiting":
                break
        assert handler.ctx is not None
        snapshot = json.loads(json.dumps(handler.ctx.to_dict()))
        worker = snapshot["workers"]["collect"]
        del worker["collect_receipts"]
        del worker["collected_waiters"][0]["work_item_id"]
        await handler.cancel_run()
        handler = workflow.run(ctx=Context.from_dict(workflow, snapshot))
        assert handler.ctx is not None
        handler.ctx.send_event(HumanResponseEvent())

    async for event in handler.stream_events():
        if isinstance(event, Advance):
            assert handler.ctx is not None
            if event.label == "waiting":
                if mode == "wait_for_pair":
                    handler.ctx.send_event(AnotherTestEvent(another_test_param="b1"))
                else:
                    handler.ctx.send_event(HumanResponseEvent())
                continue
            if mode != "wait_for_pair":
                handler.ctx.send_event(AnotherTestEvent(another_test_param="b1"))
            handler.ctx.send_event(AnotherTestEvent(another_test_param="b2"))
            handler.ctx.send_event(LastEvent())
            break
    assert await handler == [["a1", "b1"]]
    assert attempts == 2


@pytest.mark.asyncio
async def test_collect_events_empty_expected_list() -> None:
    """
    Test that collect_events returns an empty list (not None) when the
    expected list is empty. This edge case should immediately return []
    since there are no events to collect.
    """

    class TestWorkflow(Workflow):
        @step
        async def start_step(self, ctx: Context, ev: StartEvent) -> StopEvent:
            # Pass an empty list of expected events
            events = ctx.collect_events(ev, [])
            # Should return an empty list, not None
            return StopEvent(result=events)

    r = await WorkflowTestRunner(TestWorkflow()).run()
    assert r.result == []


@pytest.mark.asyncio
async def test_collect_events_with_extra_event_type() -> None:
    """
    Test that collect_events properly handles when an event of a different type
    arrives first, before the expected events.

    This validates that when collect_events is called with an event that's NOT
    in the expected types list, it returns None and waits for matching events.
    """

    class TestWorkflow(Workflow):
        @step
        async def start_step(
            self, ctx: Context, ev: StartEvent
        ) -> OneTestEvent | AnotherTestEvent | LastEvent:
            await ctx.store.set("num_to_collect", 2)
            await ctx.store.set("calls", 0)
            # Send a LastEvent first (not in the expected collection types)
            ctx.send_event(LastEvent())
            # Then send the events we want to collect
            ctx.send_event(OneTestEvent(test_param="first"))
            ctx.send_event(AnotherTestEvent(another_test_param="second"))
            return None  # type: ignore

        @step
        async def collector(
            self, ctx: Context, ev: OneTestEvent | AnotherTestEvent | LastEvent
        ) -> StopEvent | None:
            # Track how many times this step is called
            calls = await ctx.store.get("calls")
            await ctx.store.set("calls", calls + 1)

            # Try to collect OneTestEvent and AnotherTestEvent
            # LastEvent is NOT in this list
            events = ctx.collect_events(ev, [OneTestEvent, AnotherTestEvent])
            if events is None:
                # This happens when we receive LastEvent or haven't received all events yet
                return None

            # Verify we got the right events
            assert len(events) == 2
            assert isinstance(events[0], OneTestEvent)
            assert isinstance(events[1], AnotherTestEvent)
            assert events[0].test_param == "first"
            assert events[1].another_test_param == "second"

            return StopEvent(result="collected")

    r = await WorkflowTestRunner(TestWorkflow()).run()
    assert r.result == "collected"

    # Verify the collector was called multiple times (once for each event)
    ctx = r.ctx
    assert ctx is not None
    ctx_dict = ctx.to_dict()
    # State is serialized as JSON strings under state_data._data
    calls = json.loads(ctx_dict["state"]["state_data"]["_data"]["calls"])
    # Should be called at least 3 times: once for LastEvent (returns None),
    # once for OneTestEvent (returns None), once for AnotherTestEvent (returns result)
    assert calls >= 3


@pytest.mark.asyncio
async def test_get_default(internal_ctx: Context) -> None:
    assert await internal_ctx.store.get("test_key", default=42) == 42


@pytest.mark.asyncio
async def test_get(internal_ctx: Context) -> None:
    await internal_ctx.store.set("foo", 42)
    assert await internal_ctx.store.get("foo") == 42


@pytest.mark.asyncio
async def test_get_not_found(internal_ctx: Context) -> None:
    with pytest.raises(ValueError):
        await internal_ctx.store.get("foo")


@pytest.mark.asyncio
async def test_send_event_step_is_none() -> None:
    """Test that external events create TickAddEvent with step_id=None.

    Uses a workflow that waits for the external event so we can verify
    the tick is logged before the workflow completes.
    """
    ev = Event(foo="bar")

    class WaitingWorkflow(Workflow):
        @step
        async def wait_for_external(self, ctx: Context, ev: StartEvent) -> StopEvent:
            # Wait for an external Event to arrive
            result = await ctx.wait_for_event(Event, requirements={"foo": "bar"})
            return StopEvent(result=result.foo)

    wf = WaitingWorkflow()
    handler = wf.run()
    try:
        # Send the external event
        handler.ctx.send_event(ev)
        external_face = handler.ctx._face
        assert isinstance(external_face, ExternalContext)
        ext = external_face  # narrowed for use inside the closure below

        # Wait for event to appear in tick log (up to 1 second). stamped_at is
        # the journaled live-run clock; normalize it away for the comparison.
        expected_tick = TickAddEvent(event=ev, step_id=None)

        def _add_events() -> list[TickAddEvent]:
            return [
                t.model_copy(update={"stamped_at": None})
                for t in ext._tick_log
                if isinstance(t, TickAddEvent)
            ]

        for _ in range(100):
            if expected_tick in _add_events():
                break
            await asyncio.sleep(0.01)

        assert expected_tick in _add_events()

        # Let workflow complete
        result = await handler
        assert result == "bar"
    finally:
        external_face = handler.ctx._face
        assert isinstance(external_face, ExternalContext)
        await external_face.shutdown()


@pytest.mark.asyncio
async def test_send_event_to_non_existent_step(ctx: Context) -> None:
    with pytest.raises(
        WorkflowRuntimeError, match="Step does_not_exist does not exist"
    ):
        ctx.send_event(Event(), "does_not_exist")


@pytest.mark.asyncio
async def test_send_event_to_wrong_step(ctx: Context) -> None:
    with pytest.raises(
        WorkflowRuntimeError,
        match="Step middle_step does not accept event of type <class 'workflows.events.Event'>",
    ):
        ctx.send_event(Event(), "middle_step")


@pytest.mark.asyncio
async def test_empty_inprogress_when_workflow_done(workflow: Workflow) -> None:
    result = await WorkflowTestRunner(workflow).run()
    ctx = result.ctx

    # there shouldn't be any in progress events
    assert ctx is not None
    assert isinstance(ctx._face, ExternalContext)
    # After workflow completion, in_progress should be empty for all steps
    state = ctx._face._state
    for step_name, worker_state in state.workers.items():
        assert len(worker_state.in_progress) == 0, (
            f"Step {step_name} has {len(worker_state.in_progress)} in-progress events"
        )


@pytest.mark.asyncio
async def test_wait_for_event_in_workflow() -> None:
    class TestWorkflow(Workflow):
        @step
        async def step1(self, ctx: Context, ev: StartEvent) -> StopEvent:
            result = await ctx.wait_for_event(
                Event,
                waiter_event=Event(msg="foo"),
                waiter_id="test_id",
            )
            return StopEvent(result=result.msg)

    workflow = TestWorkflow()
    handler = workflow.run()
    assert handler.ctx
    async for ev in handler.stream_events():
        if isinstance(ev, Event) and ev.msg == "foo":
            handler.ctx.send_event(Event(msg="bar"))
            break

    result = await handler
    assert result == "bar"


class CustomState(BaseModel):
    pass


@pytest.mark.asyncio
async def test_wait_for_event_in_workflow_serialization() -> None:
    """Ensure hitl works with serialization and custom state."""

    class TestWorkflow(Workflow):
        @step
        async def step1(self, ctx: Context[CustomState], ev: StartEvent) -> StopEvent:
            result = await ctx.wait_for_event(
                Event,
                waiter_event=Event(msg="foo"),
                waiter_id="test_id",
            )
            return StopEvent(result=result.msg)

    workflow = TestWorkflow(serializer=JsonSerializer(allowed_types=[Event]))
    handler = workflow.run()
    ctx_dict = None

    assert handler.ctx
    async for ev in handler.stream_events():
        if isinstance(ev, Event) and ev.msg == "foo":
            ctx_dict = handler.ctx.to_dict()
            # Check that at least one worker has waiters
            assert ctx_dict["version"] == CURRENT_SERIALIZED_VERSION
            total_waiters = sum(
                len(worker_data["collected_waiters"])
                for worker_data in ctx_dict["workers"].values()
            )
            assert total_waiters == 1
            await handler.cancel_run()
            break

    # Roundtrip the context
    assert ctx_dict is not None
    # verify creating a new context has the correct state
    new_ctx = Context.from_dict(workflow, ctx_dict)
    new_handler = workflow.run(ctx=new_ctx)
    assert isinstance(new_handler.ctx._face, ExternalContext)
    # Check that the waiters are properly restored
    state = new_handler.ctx._face._state
    total_waiters = sum(
        len(worker.collected_waiters) for worker in state.workers.values()
    )
    assert total_waiters == 1

    # Continue the workflow
    assert new_handler.ctx
    new_handler.ctx.send_event(Event(msg="bar"))
    result = await new_handler
    assert result == "bar"
    assert isinstance(new_handler.ctx._face, ExternalContext)
    # After workflow completion, there should be no more waiters
    state = new_handler.ctx._face._state
    total_waiters = sum(
        len(worker.collected_waiters) for worker in state.workers.values()
    )
    assert total_waiters == 0


@pytest.mark.asyncio
async def test_wait_for_framework_event_serialization() -> None:
    class TestWorkflow(Workflow):
        @step
        async def step1(self, ctx: Context, ev: StartEvent) -> StopEvent:
            result = await ctx.wait_for_event(
                HumanResponseEvent,
                waiter_event=InputRequiredEvent.model_validate({"prefix": "Continue?"}),
            )
            return StopEvent(result=result.response)

    workflow = TestWorkflow()
    handler = workflow.run()
    ctx_dict = None

    async for event in handler.stream_events():
        if isinstance(event, InputRequiredEvent):
            ctx_dict = handler.ctx.to_dict()
            await handler.cancel_run()
            break

    assert ctx_dict is not None
    restored = Context.from_dict(workflow, ctx_dict)
    resumed = workflow.run(ctx=restored)
    resumed.ctx.send_event(HumanResponseEvent.model_validate({"response": "yes"}))

    assert await resumed == "yes"


def test_context_from_dict_rejects_future_version_as_context_serde_error(
    workflow: Workflow,
) -> None:
    payload = {
        "version": CURRENT_SERIALIZED_VERSION + 1,
        "state": {},
        "is_running": False,
        "workers": {},
    }

    with pytest.raises(ContextSerdeError, match="newer version"):
        Context.from_dict(workflow, payload)


class TwoStepHITLWorkflow(Workflow):
    """The documented two-step HITL shape: emit InputRequiredEvent, consume HumanResponseEvent."""

    @step
    async def ask(self, ctx: Context, ev: StartEvent) -> InputRequiredEvent:
        return InputRequiredEvent()

    @step
    async def answer(self, ctx: Context, ev: HumanResponseEvent) -> StopEvent:
        return StopEvent(result=ev.response)


@pytest.mark.asyncio
async def test_to_dict_after_stream_events_break() -> None:
    """Regression for #668: to_dict() must not hang when called after breaking
    out of the stream_events() loop instead of inside it."""
    workflow = TwoStepHITLWorkflow()
    handler = workflow.run()

    async for ev in handler.stream_events():
        if isinstance(ev, InputRequiredEvent):
            break

    ctx_dict = handler.ctx.to_dict()
    assert ctx_dict["is_running"] is True
    assert ctx_dict["workers"]
    await handler.cancel_run()


class NamedResponseEvent(HumanResponseEvent):
    response: str


@pytest.mark.asyncio
async def test_to_dict_after_stream_events_break_resumes() -> None:
    """Regression for #668: a snapshot taken after breaking out of
    stream_events() (no cancel first) restores and resumes correctly."""

    class WaiterWorkflow(Workflow):
        @step
        async def ask(self, ctx: Context, ev: StartEvent) -> StopEvent:
            response = await ctx.wait_for_event(
                NamedResponseEvent,
                waiter_event=InputRequiredEvent(),
            )
            return StopEvent(result=response.response)

    workflow = WaiterWorkflow(
        timeout=1.0,
        serializer=JsonSerializer(allowed_types=[NamedResponseEvent]),
    )
    handler = workflow.run()

    async for ev in handler.stream_events():
        if isinstance(ev, InputRequiredEvent):
            break

    ctx_dict = handler.ctx.to_dict()
    total_waiters = sum(
        len(worker_data["collected_waiters"])
        for worker_data in ctx_dict["workers"].values()
    )
    assert total_waiters == 1
    waiters = [
        waiter
        for worker_data in ctx_dict["workers"].values()
        for waiter in worker_data["collected_waiters"]
    ]
    work_item_id = waiters[0]["work_item_id"]
    assert work_item_id
    assert waiters[0]["waiter_id"].endswith(f"_{work_item_id}")
    await handler.cancel_run()

    new_ctx = Context.from_dict(workflow, ctx_dict)
    new_handler = workflow.run(ctx=new_ctx)
    new_handler.ctx.send_event(NamedResponseEvent(response="bob"))
    result = await new_handler
    assert result == "bob"


@pytest.mark.asyncio
async def test_legacy_implicit_waiter_id_survives_serialization_resume() -> None:
    """Implicit waiters serialized before work item IDs should still resume."""

    class WaiterWorkflow(Workflow):
        @step
        async def ask(self, ctx: Context, ev: StartEvent) -> StopEvent:
            response = await ctx.wait_for_event(
                NamedResponseEvent,
                waiter_event=InputRequiredEvent(),
            )
            return StopEvent(result=response.response)

    workflow = WaiterWorkflow(
        timeout=1.0,
        serializer=JsonSerializer(allowed_types=[NamedResponseEvent]),
    )
    handler = workflow.run()

    async for ev in handler.stream_events():
        if isinstance(ev, InputRequiredEvent):
            break

    ctx_dict = handler.ctx.to_dict()
    legacy_waiter_id = (
        f"waiter_{NamedResponseEvent.__module__}.{NamedResponseEvent.__name__}_"
        f"{str({})}"
    )
    for worker_data in ctx_dict["workers"].values():
        for waiter in worker_data["collected_waiters"]:
            waiter["waiter_id"] = legacy_waiter_id
            waiter.pop("work_item_id", None)
    ctx_dict.pop("work_item_seq", None)
    await handler.cancel_run()

    new_ctx = Context.from_dict(workflow, ctx_dict)
    new_handler = workflow.run(ctx=new_ctx)
    new_handler.ctx.send_event(NamedResponseEvent(response="legacy"))
    result = await new_handler
    assert result == "legacy"


class Waiter1(Event):
    msg: str


class Waiter2(Event):
    msg: str


class ResultEvent(Event):
    result: str


class WaitingWorkflow(Workflow):
    @step
    async def spawn_waiters(self, ctx: Context, ev: StartEvent) -> Waiter1 | Waiter2:
        ctx.send_event(Waiter1(msg="foo"))
        ctx.send_event(Waiter2(msg="bar"))
        return None  # type: ignore

    @step
    async def waiter_one(self, ctx: Context, ev: Waiter1) -> ResultEvent:
        ctx.write_event_to_stream(InputRequiredEvent(prefix="waiter_one"))  # type: ignore

        new_ev: HumanResponseEvent = await ctx.wait_for_event(
            HumanResponseEvent,
            requirements={"waiter_id": "waiter_one"},
        )
        return ResultEvent(result=new_ev.response)

    @step
    async def waiter_two(self, ctx: Context, ev: Waiter2) -> ResultEvent:
        ctx.write_event_to_stream(InputRequiredEvent(prefix="waiter_two"))  # type: ignore

        new_ev: HumanResponseEvent = await ctx.wait_for_event(
            HumanResponseEvent,
            requirements={"waiter_id": "waiter_two"},
        )
        return ResultEvent(result=new_ev.response)

    @step
    async def collect_waiters(self, ctx: Context, ev: ResultEvent) -> StopEvent:
        events: list[ResultEvent] | None = ctx.collect_events(  # type: ignore
            ev, [ResultEvent, ResultEvent]
        )
        if events is None:
            return None  # type: ignore

        return StopEvent(result=[e.result for e in events])


@pytest.mark.asyncio
async def test_wait_for_multiple_events_in_workflow() -> None:
    workflow = WaitingWorkflow()
    handler = workflow.run()
    assert handler.ctx

    async for ev in handler.stream_events():
        if isinstance(ev, InputRequiredEvent) and ev.prefix == "waiter_one":
            handler.ctx.send_event(
                HumanResponseEvent(response="foo", waiter_id="waiter_one")  # type: ignore
            )
        elif isinstance(ev, InputRequiredEvent) and ev.prefix == "waiter_two":
            handler.ctx.send_event(
                HumanResponseEvent(response="bar", waiter_id="waiter_two")  # type: ignore
            )

    result = await handler
    # Order is non-deterministic since waiters run concurrently
    assert sorted(result) == ["bar", "foo"]
    assert not handler.ctx.is_running

    # serialize and resume
    ctx_dict = handler.ctx.to_dict()
    ctx = Context.from_dict(workflow, ctx_dict)
    handler = workflow.run(ctx=ctx)
    assert handler.ctx

    async for ev in handler.stream_events():
        if isinstance(ev, InputRequiredEvent) and ev.prefix == "waiter_one":
            handler.ctx.send_event(
                HumanResponseEvent(response="fizz", waiter_id="waiter_one")  # type: ignore
            )
        elif isinstance(ev, InputRequiredEvent) and ev.prefix == "waiter_two":
            handler.ctx.send_event(
                HumanResponseEvent(response="buzz", waiter_id="waiter_two")  # type: ignore
            )

    result = await handler
    # Order is non-deterministic since waiters run concurrently
    assert sorted(result) == ["buzz", "fizz"]


class ParallelWaitEvent(Event):
    branch: str


class ParallelWaitDone(Event):
    branch: str
    response: str


class ParallelImplicitWaiterWorkflow(Workflow):
    @step
    async def dispatch(self, ctx: Context, ev: StartEvent) -> ParallelWaitEvent:
        for branch in ("a", "b", "c"):
            ctx.send_event(ParallelWaitEvent(branch=branch))
        return None  # type: ignore

    @step(num_workers=3)
    async def wait_branch(
        self, ctx: Context, ev: ParallelWaitEvent
    ) -> ParallelWaitDone:
        response = await ctx.wait_for_event(
            HumanResponseEvent,
            waiter_event=InputRequiredEvent(prefix=f"approve {ev.branch}"),  # type: ignore
        )
        return ParallelWaitDone(branch=ev.branch, response=response.response)

    @step
    async def collect(self, ctx: Context, ev: ParallelWaitDone) -> StopEvent:
        events: list[ParallelWaitDone] | None = ctx.collect_events(  # type: ignore
            ev, [ParallelWaitDone, ParallelWaitDone, ParallelWaitDone]
        )
        if events is None:
            return None  # type: ignore

        return StopEvent(result=sorted((e.branch, e.response) for e in events))


@pytest.mark.asyncio
async def test_parallel_implicit_waiters_are_not_collapsed() -> None:
    workflow = ParallelImplicitWaiterWorkflow(timeout=1.0)
    handler = workflow.run()
    prefixes: set[str] = set()

    async for ev in handler.stream_events():
        if isinstance(ev, InputRequiredEvent):
            prefixes.add(ev.prefix)
            if len(prefixes) == 3:
                handler.ctx.send_event(HumanResponseEvent(response="approved"))  # type: ignore
                break

    assert prefixes == {"approve a", "approve b", "approve c"}
    result = await handler
    assert result == [
        ("a", "approved"),
        ("b", "approved"),
        ("c", "approved"),
    ]


class IdenticalWaitEvent(Event):
    pass


class IdenticalWaitDone(Event):
    response: str


class IdenticalImplicitWaiterWorkflow(Workflow):
    @step
    async def dispatch(self, ctx: Context, ev: StartEvent) -> IdenticalWaitEvent:
        for _ in range(3):
            ctx.send_event(IdenticalWaitEvent())
        return None  # type: ignore

    @step(num_workers=3)
    async def wait_branch(
        self, ctx: Context, ev: IdenticalWaitEvent
    ) -> IdenticalWaitDone:
        response = await ctx.wait_for_event(
            HumanResponseEvent,
            waiter_event=InputRequiredEvent(prefix="approve"),  # type: ignore
        )
        return IdenticalWaitDone(response=response.response)

    @step
    async def collect(self, ctx: Context, ev: IdenticalWaitDone) -> StopEvent:
        events: list[IdenticalWaitDone] | None = ctx.collect_events(  # type: ignore
            ev, [IdenticalWaitDone, IdenticalWaitDone, IdenticalWaitDone]
        )
        if events is None:
            return None  # type: ignore

        return StopEvent(result=[e.response for e in events])


@pytest.mark.asyncio
async def test_parallel_identical_implicit_waiters_are_not_collapsed() -> None:
    workflow = IdenticalImplicitWaiterWorkflow(timeout=1.0)
    handler = workflow.run()
    input_required_count = 0

    async for ev in handler.stream_events():
        if isinstance(ev, InputRequiredEvent):
            input_required_count += 1
            if input_required_count == 3:
                handler.ctx.send_event(HumanResponseEvent(response="approved"))  # type: ignore
                break

    assert input_required_count == 3
    result = await handler
    assert result == ["approved", "approved", "approved"]


@pytest.mark.asyncio
async def test_parallel_implicit_waiters_survive_snapshot_resume() -> None:
    """The per-invocation waiter ids must round-trip: snapshot three suspended
    fan-out branches, restore, and every branch still resolves."""
    workflow = ParallelImplicitWaiterWorkflow(
        timeout=5.0,
        serializer=JsonSerializer(allowed_types=[HumanResponseEvent]),
    )
    handler = workflow.run()
    prefixes: set[str] = set()

    async for ev in handler.stream_events():
        if isinstance(ev, InputRequiredEvent):
            prefixes.add(ev.prefix)
            if len(prefixes) == 3:
                break

    assert prefixes == {"approve a", "approve b", "approve c"}
    ctx_dict = handler.ctx.to_dict()
    total_waiters = sum(
        len(worker_data["collected_waiters"])
        for worker_data in ctx_dict["workers"].values()
    )
    assert total_waiters == 3
    await handler.cancel_run()

    resumed = workflow.run(ctx=Context.from_dict(workflow, ctx_dict))
    resumed.ctx.send_event(HumanResponseEvent(response="approved"))  # type: ignore
    result = await resumed
    assert result == [
        ("a", "approved"),
        ("b", "approved"),
        ("c", "approved"),
    ]


@pytest.mark.asyncio
async def test_implicit_waiter_survives_retry() -> None:
    """A retry is the same invocation, a new attempt. After a step acquires its
    waiter response then fails once, the replay must re-acquire the same resolved
    waiter (it survives until the step completes) instead of re-prompting."""
    attempts = 0

    class RetryWaiterWorkflow(Workflow):
        @step(retry_policy=retry_policy(wait=wait_fixed(0), stop=stop_after_attempt(3)))
        async def ask(self, ctx: Context, ev: StartEvent) -> StopEvent:
            nonlocal attempts
            response = await ctx.wait_for_event(
                HumanResponseEvent, waiter_event=InputRequiredEvent()
            )
            attempts += 1
            if attempts == 1:
                raise RuntimeError("transient failure after acquiring the waiter")
            return StopEvent(result=response.response)

    workflow = RetryWaiterWorkflow(timeout=5.0)
    handler = workflow.run()
    prompts = 0
    answered = False
    async for ev in handler.stream_events():
        if isinstance(ev, InputRequiredEvent):
            prompts += 1
            if not answered:
                handler.ctx.send_event(HumanResponseEvent(response="once"))  # type: ignore
                answered = True

    result = await handler
    assert result == "once"
    assert attempts == 2  # one failure, then one success — same invocation
    assert prompts == 1  # the human is asked exactly once across the retry


@pytest.mark.asyncio
async def test_requirements_waiter_survives_snapshot_resume() -> None:
    """A waiter created with requirements is re-pinged on resume (via
    rehydrate_with_ticks). The invocation id must ride along on that re-ping so
    the replayed step regenerates the same waiter id and resolves once."""

    class ReqWaiterWorkflow(Workflow):
        @step
        async def ask(self, ctx: Context, ev: StartEvent) -> StopEvent:
            response = await ctx.wait_for_event(
                HumanResponseEvent,
                waiter_event=InputRequiredEvent(),
                requirements={"response": "go"},
            )
            return StopEvent(result=response.response)

    workflow = ReqWaiterWorkflow(
        timeout=5.0,
        serializer=JsonSerializer(allowed_types=[HumanResponseEvent]),
    )
    handler = workflow.run()
    async for ev in handler.stream_events():
        if isinstance(ev, InputRequiredEvent):
            break

    ctx_dict = handler.ctx.to_dict()
    await handler.cancel_run()

    resumed = workflow.run(ctx=Context.from_dict(workflow, ctx_dict))
    # The mismatched response is ignored by the requirement; the matching one
    # resolves the re-pinged waiter.
    resumed.ctx.send_event(HumanResponseEvent(response="nope"))  # type: ignore
    resumed.ctx.send_event(HumanResponseEvent(response="go"))  # type: ignore
    result = await resumed
    assert result == "go"


@pytest.mark.asyncio
async def test_clear(internal_ctx: Context) -> None:
    await internal_ctx.store.set("test_key", 42)
    await internal_ctx.store.clear()
    res = await internal_ctx.store.get("test_key", default=None)
    assert res is None


class ParentClearState(BaseModel):
    a: int = 0


class ChildClearState(ParentClearState):
    b: int = 0


@pytest.mark.asyncio
async def test_clear_resets_subclass_fields() -> None:
    """Clear is a reset to the current state's type, not a merge."""
    store = InMemoryStateStore(ParentClearState())
    await store.set_state(ChildClearState(a=1, b=7))

    await store.clear()

    state = await store.get_state()
    assert isinstance(state, ChildClearState)
    assert state.a == 0
    assert state.b == 0


@pytest.mark.asyncio
async def test_running_steps_before_run_raises(workflow: Workflow) -> None:
    """Calling running_steps() before workflow.run() should raise ContextStateError."""
    ctx = Context(workflow)
    with pytest.raises(ContextStateError, match="requires a running workflow"):
        await ctx.running_steps()


@pytest.mark.asyncio
async def test_store_access_outside_step_works() -> None:
    """Accessing ctx.store from handler code (outside step) should work."""

    class SimpleWorkflow(Workflow):
        @step
        async def only(self, ev: StartEvent) -> StopEvent:
            return StopEvent(result="done")

    wf = SimpleWorkflow()
    handler = wf.run()

    # Access store from external context (handler code) should work
    store = handler.ctx.store
    assert isinstance(store, InMemoryStateStore)

    # Verify reads and writes work
    await store.set("key", "value")
    assert await store.get("key") == "value"

    await handler


@pytest.mark.asyncio
async def test_store_access_before_run_works() -> None:
    """Accessing ctx.store before workflow.run() should return a staging store."""

    class SimpleWorkflow(Workflow):
        @step
        async def only(self, ev: StartEvent) -> StopEvent:
            return StopEvent(result="done")

    wf = SimpleWorkflow()
    ctx = Context(wf)

    store = ctx.store
    assert isinstance(store, InMemoryStateStore)
    await store.set("key", "value")
    assert await store.get("key") == "value"


@pytest.mark.asyncio
async def test_store_seed_before_run_visible_in_step() -> None:
    """State seeded via ctx.store before run should be visible inside steps."""

    class SeededWorkflow(Workflow):
        @step
        async def read_seed(self, ctx: Context, ev: StartEvent) -> StopEvent:
            val = await ctx.store.get("seeded_key")
            return StopEvent(result=val)

    wf = SeededWorkflow()
    ctx = Context(wf)
    await ctx.store.set("seeded_key", "hello")

    result = await wf.run(ctx=ctx)
    assert result == "hello"


@pytest.mark.asyncio
async def test_store_seed_on_deserialized_context() -> None:
    """Seeding state on a deserialized context should merge with existing state."""

    class StatefulWorkflow(Workflow):
        @step
        async def first_step(self, ctx: Context, ev: StartEvent) -> StopEvent:
            # Just pass through; state is set externally
            return StopEvent(result="done")

    class ReadWorkflow(Workflow):
        @step
        async def check(self, ctx: Context, ev: StartEvent) -> StopEvent:
            old = await ctx.store.get("existing")
            new = await ctx.store.get("added")
            return StopEvent(result=f"{old}-{new}")

    wf = StatefulWorkflow()

    # First run to create some state
    ctx = Context(wf)
    await ctx.store.set("existing", "orig")
    handler = wf.run(ctx=ctx)
    await handler

    # Serialize and restore (use ReadWorkflow for second run)
    ctx_dict = ctx.to_dict()
    read_wf = ReadWorkflow()
    restored_ctx = Context.from_dict(read_wf, ctx_dict)

    # Seed additional state before next run
    await restored_ctx.store.set("added", "new")

    result = await read_wf.run(ctx=restored_ctx)
    assert result == "orig-new"


@pytest.mark.asyncio
async def test_store_continuation_with_pre_run_seeding() -> None:
    """Continuation runs with pre-run seeding should carry state through."""

    class CountWorkflow(Workflow):
        @step
        async def increment(self, ctx: Context, ev: StartEvent) -> StopEvent:
            count = await ctx.store.get("count", default=0)
            count += 1
            await ctx.store.set("count", count)
            return StopEvent(result=count)

    wf = CountWorkflow()
    ctx = Context(wf)

    # Seed initial count
    await ctx.store.set("count", 10)

    # First run: 10 + 1 = 11
    result = await wf.run(ctx=ctx)
    assert result == 11

    # Second run (continuation): 11 + 1 = 12
    result = await wf.run(ctx=ctx)
    assert result == 12


@pytest.mark.asyncio
async def test_to_dict_before_run_returns_start_snapshot(workflow: Workflow) -> None:
    data = Context(workflow).to_dict()
    assert data["journal_seq"] == 0
    assert data["is_running"] is False
    assert Context.from_dict(workflow, data).to_dict() == data


@pytest.mark.asyncio
async def test_stream_events_before_run_raises(workflow: Workflow) -> None:
    """Calling stream_events() before workflow.run() should raise ContextStateError."""
    ctx = Context(workflow)
    with pytest.raises(ContextStateError, match="requires a running workflow"):
        ctx.stream_events()


# ============================================================================
# Warning Tests
# ============================================================================


@pytest.mark.asyncio
async def test_cancel_before_start_warns(workflow: Workflow) -> None:
    """Calling cancel before run() should emit warning."""
    # Clear the lru_cache to ensure warning fires
    _warn_cancel_before_start.cache_clear()

    ctx = Context(workflow)
    with pytest.warns(UserWarning, match="cancel.*called before workflow started"):
        ctx._workflow_cancel_run()


@pytest.mark.asyncio
async def test_send_event_before_start_raises(workflow: Workflow) -> None:
    """Sending event before run() should raise ContextStateError."""
    ctx = Context(workflow)
    with pytest.raises(
        ContextStateError, match="send_event.*called before workflow started"
    ):
        ctx.send_event(Event())


@pytest.mark.asyncio
async def test_is_running_in_step_warns() -> None:
    """Calling is_running from within a step should emit deprecation warning."""
    # Clear the lru_cache to ensure warning fires
    _warn_is_running_in_step.cache_clear()

    is_running_value = None

    class TestWorkflow(Workflow):
        @step
        async def check_running(self, ctx: Context, ev: StartEvent) -> StopEvent:
            nonlocal is_running_value
            is_running_value = ctx.is_running
            return StopEvent(result="done")

    wf = TestWorkflow()
    with pytest.warns(DeprecationWarning, match="is_running called from within a step"):
        await wf.run()

    # Should still return True despite the warning
    assert is_running_value is True


@pytest.mark.asyncio
async def test_cancel_in_step_warns() -> None:
    """Calling cancel from within a step should emit warning."""
    # Clear the lru_cache to ensure warning fires
    _warn_cancel_in_step.cache_clear()

    class TestWorkflow(Workflow):
        @step
        async def cancel_self(self, ctx: Context, ev: StartEvent) -> StopEvent:
            ctx._workflow_cancel_run()
            return StopEvent(result="done")

    wf = TestWorkflow()
    with pytest.warns(UserWarning, match="cancel.*called from within a step"):
        await wf.run()


@pytest.mark.asyncio
async def test_get_result_before_complete_raises() -> None:
    """Calling get_result() while workflow still running should raise WorkflowRuntimeError."""
    # Clear the lru_cache to ensure deprecation warning fires
    _warn_get_result.cache_clear()

    step_started = asyncio.Event()
    step_continue = asyncio.Event()

    class SlowWorkflow(Workflow):
        @step
        async def slow(self, ev: StartEvent) -> StopEvent:
            step_started.set()
            await step_continue.wait()
            return StopEvent(result="done")

    wf = SlowWorkflow()
    handler = wf.run()

    # Wait for step to start
    await step_started.wait()

    # Try to get result before workflow completes - should raise
    with pytest.warns(DeprecationWarning):  # get_result is deprecated
        with pytest.raises(WorkflowRuntimeError, match="is not complete"):
            handler.ctx.get_result()

    # Let workflow complete
    step_continue.set()
    await handler


@pytest.mark.asyncio
async def test_get_result_pre_context_raises(workflow: Workflow) -> None:
    """Calling get_result() before run() should raise ContextStateError."""
    # Clear the lru_cache to ensure deprecation warning fires
    _warn_get_result.cache_clear()

    ctx = Context(workflow)

    with pytest.warns(DeprecationWarning):  # get_result is deprecated
        with pytest.raises(ContextStateError, match="requires a running workflow"):
            ctx.get_result()


# ============================================================================
# deserialize_state_from_dict Tests
# ============================================================================


class TypedTestState(BaseModel):
    """Typed state for deserialize_state_from_dict testing."""

    counter: int = 0
    name: str = "default"


class CustomDictState(DictState):
    """DictState subclass for codec dispatch testing."""


def test_encode_decode_state_handles_dict_state() -> None:
    serializer = JsonSerializer()
    state = DictState(answer=42, name="dict")

    state_data, _, _ = encode_state(state, serializer)
    result = decode_state(state_data, serializer)

    assert isinstance(result, DictState)
    assert result["answer"] == 42
    assert result["name"] == "dict"


def test_encode_decode_state_handles_dict_state_subclass() -> None:
    serializer = JsonSerializer()
    state = CustomDictState()
    state["answer"] = 42
    state["name"] = "subclass"

    state_data, _, _ = encode_state(state, serializer)
    result = decode_state(state_data, serializer)

    assert isinstance(result, DictState)
    assert result["answer"] == 42
    assert result["name"] == "subclass"


def test_encode_decode_state_handles_typed_state() -> None:
    serializer = JsonSerializer()
    state = TypedTestState(counter=7, name="typed")

    state_data, _, _ = encode_state(state, serializer)
    result = decode_state(state_data, serializer)

    assert isinstance(result, TypedTestState)
    assert result.counter == 7
    assert result.name == "typed"


def test_decode_state_respects_json_serializer_allowed_types() -> None:
    serializer = JsonSerializer()
    state = TypedTestState(counter=7, name="typed")
    state_data, _, _ = encode_state(state, serializer)
    restricted_serializer = JsonSerializer(allowed_types=[DictState])

    with pytest.raises(ValueError, match="not in the serializer's allowed types"):
        decode_state(state_data, restricted_serializer)


def test_decode_state_allows_dict_state_under_restricted_allowlist() -> None:
    """A restricted allowlist must not reject the default DictState container."""
    serializer = JsonSerializer()
    state = DictState()
    state["inner"] = TypedTestState(counter=3, name="allowed")
    state["plain"] = 42
    state_data, _, _ = encode_state(state, serializer)
    restricted_serializer = JsonSerializer(allowed_types=[TypedTestState])

    result = decode_state(state_data, restricted_serializer)

    assert isinstance(result, DictState)
    assert isinstance(result["inner"], TypedTestState)
    assert result["inner"].counter == 3
    assert result["plain"] == 42


def test_decode_state_typed_payload_with_unimportable_type_raises() -> None:
    serializer = JsonSerializer()
    state_data = json.dumps(
        {
            "__is_pydantic": True,
            "value": {"counter": 1, "name": "gone"},
            "qualified_name": "missing.module.MovedState",
        }
    )

    with pytest.raises(Exception):
        decode_state(state_data, serializer)


def test_decode_state_dict_wrapper_decodes_to_dict_state() -> None:
    serializer = JsonSerializer()
    state_data = {"_data": {"answer": serializer.serialize(42)}}

    result = decode_state(state_data, serializer)

    assert isinstance(result, DictState)
    assert result["answer"] == 42


def test_decode_state_dict_wrapper_string_decodes_to_dict_state() -> None:
    """Durable rows persist the DictState wrapper as a JSON string."""
    serializer = JsonSerializer()
    state_data = json.dumps({"_data": {"answer": serializer.serialize(42)}})

    result = decode_state(state_data, serializer)

    assert isinstance(result, DictState)
    assert result["answer"] == 42


def test_decode_state_returns_live_model_unchanged() -> None:
    serializer = JsonSerializer()
    state = TypedTestState(counter=9, name="live")

    assert decode_state(state, serializer) is state


def test_decode_state_pickle_serializer_typed_payload_round_trips() -> None:
    """PickleSerializer encodes JSON-incapable typed state as a base64 string."""
    serializer = PickleSerializer()
    state = TypedTestState(counter=5, name="pickled")
    state_data = base64.b64encode(pickle.dumps(state)).decode("utf-8")

    result = decode_state(state_data, serializer)

    assert isinstance(result, TypedTestState)
    assert result.counter == 5
    assert result.name == "pickled"


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(json.dumps([1, 2, 3]), id="json-list-string"),
        pytest.param(json.dumps("just a string"), id="json-scalar-string"),
        pytest.param({"foo": 1}, id="dict-without-data-wrapper"),
        pytest.param([1, 2, 3], id="list"),
    ],
)
def test_decode_state_unrecognized_payload_raises(payload: object) -> None:
    with pytest.raises(ValueError, match="state payload"):
        decode_state(payload, JsonSerializer())


def test_decode_state_none_yields_default_empty_state() -> None:
    """Blank-store handoffs serialize as state_data=None and must stay valid."""
    serializer = JsonSerializer()

    result = decode_state(None, serializer)

    assert isinstance(result, DictState)
    assert len(list(result.items())) == 0


def test_deserialize_state_from_dict_accepts_deprecated_state_type_kwarg() -> None:
    """Released llama-agents-dbos 0.3.x still passes state_type=; it must be ignored, not a TypeError."""
    serializer = JsonSerializer()
    store = InMemoryStateStore(TypedTestState(counter=3, name="kwarg"))
    payload = store.to_dict(serializer)

    with_kwarg = deserialize_state_from_dict(payload, serializer, state_type=DictState)
    without_kwarg = deserialize_state_from_dict(payload, serializer)

    assert isinstance(with_kwarg, TypedTestState)
    assert with_kwarg == without_kwarg


@pytest.mark.asyncio
async def test_deserialize_state_from_dict_with_dict_state() -> None:
    """Test deserializing DictState from to_dict() format."""
    serializer = JsonSerializer()

    # Create state and serialize it
    store = InMemoryStateStore(DictState())
    await store.set("counter", 42)
    await store.set("name", "test-value")
    serialized = store.to_dict(serializer)

    # Deserialize
    result = deserialize_state_from_dict(serialized, serializer)

    assert isinstance(result, DictState)
    assert result["counter"] == 42
    assert result["name"] == "test-value"


@pytest.mark.asyncio
async def test_in_memory_get_preserves_mutable_value_identity() -> None:
    store = InMemoryStateStore(DictState())
    await store.set("state", {"items": []})

    state = await store.get("state")
    state["items"].append("persisted")

    assert await store.get("state.items") == ["persisted"]


def test_deserialize_state_from_dict_with_typed_state() -> None:
    """Test deserializing typed Pydantic model from to_dict() format."""
    serializer = JsonSerializer()

    # Create typed state and serialize it
    initial = TypedTestState(counter=100, name="typed-test")
    store = InMemoryStateStore(initial)
    serialized = store.to_dict(serializer)

    # Deserialize
    result = deserialize_state_from_dict(serialized, serializer)

    assert isinstance(result, TypedTestState)
    assert result.counter == 100
    assert result.name == "typed-test"


def test_deserialize_state_from_dict_empty_dict_state() -> None:
    """Test deserializing empty DictState."""
    serializer = JsonSerializer()

    serialized = {
        "state_data": {"_data": {}},
        "state_type": "DictState",
        "state_module": "workflows.context.state_store",
    }

    result = deserialize_state_from_dict(serialized, serializer)

    assert isinstance(result, DictState)
    assert len(list(result.items())) == 0


# ============================================================================
# Context.get_step_context() Tests
# ============================================================================


@pytest.mark.asyncio
async def test_get_step_context_outside_step_raises() -> None:
    """Calling Context.get_step_context() outside a step should raise WorkflowRuntimeError."""
    with pytest.raises(WorkflowRuntimeError, match="may only be called from within"):
        Context.get_step_context()


@pytest.mark.asyncio
async def test_get_step_context_inside_step() -> None:
    """Context.get_step_context() should return the step's context inside a step."""
    captured_ctx = None

    class TestWorkflow(Workflow):
        @step
        async def my_step(self, ev: StartEvent) -> StopEvent:
            nonlocal captured_ctx
            captured_ctx = Context.get_step_context()
            return StopEvent(result="done")

    wf = TestWorkflow()
    result = await wf.run()
    assert result == "done"
    assert captured_ctx is not None
    # The returned context should be in internal face state
    assert isinstance(captured_ctx._face, InternalContext)


@pytest.mark.asyncio
async def test_get_step_context_matches_ctx_parameter() -> None:
    """Context.get_step_context() should return the same Context as the ctx parameter."""
    ctx_from_param = None
    ctx_from_get_step_context = None

    class TestWorkflow(Workflow):
        @step
        async def my_step(self, ctx: Context, ev: StartEvent) -> StopEvent:
            nonlocal ctx_from_param, ctx_from_get_step_context
            ctx_from_param = ctx
            ctx_from_get_step_context = Context.get_step_context()
            return StopEvent(result="done")

    wf = TestWorkflow()
    await wf.run()
    assert ctx_from_param is ctx_from_get_step_context


@pytest.mark.asyncio
async def test_get_step_context_supports_wait_for_event() -> None:
    """Context.get_step_context() should return a context that supports wait_for_event."""

    class ResumeEvent(Event):
        value: str = "resumed"

    class TestWorkflow(Workflow):
        @step
        async def waiting_step(self, ev: StartEvent) -> StopEvent:
            ctx = Context.get_step_context()
            result = await ctx.wait_for_event(
                ResumeEvent,
                waiter_event=InputRequiredEvent(),
            )
            return StopEvent(result=result.value)

    wf = TestWorkflow()
    handler = wf.run()

    async for ev in handler.stream_events():
        if isinstance(ev, InputRequiredEvent):
            handler.ctx.send_event(ResumeEvent(value="hello"))

    result = await handler
    assert result == "hello"


@pytest.mark.asyncio
async def test_get_step_context_does_not_pin_workflow() -> None:
    """InternalContextVar should not pin the Workflow via timer handle context snapshots."""
    handles: list[asyncio.TimerHandle] = []

    class TinyWorkflow(Workflow):
        @step
        async def only(self, ev: StartEvent) -> StopEvent:
            ctx = Context.get_step_context()
            assert ctx is not None
            # Schedule a long-lived timer that snapshots the current ContextVars
            handles.append(asyncio.get_running_loop().call_later(3600, lambda: None))
            return StopEvent(result="done")

    refs: list[weakref.ReferenceType[Workflow]] = []
    try:
        for _ in range(5):
            wf = TinyWorkflow()
            refs.append(cast(weakref.ReferenceType[Workflow], weakref.ref(wf)))
            await WorkflowTestRunner(wf).run()
            del wf

        for _ in range(3):
            gc.collect()

        assert all(r() is None for r in refs), (
            f"{sum(r() is not None for r in refs)} workflows pinned by "
            "InternalContextVar in TimerHandle context"
        )
    finally:
        for h in handles:
            h.cancel()


def test_deserialize_state_from_dict_defaults_to_dict_state() -> None:
    """Test that missing state_type defaults to DictState."""
    serializer = JsonSerializer()

    serialized = {"state_data": {"_data": {}}}

    result = deserialize_state_from_dict(serialized, serializer)

    assert isinstance(result, DictState)


# ============================================================================
# Serialized State Format Tests (parse_in_memory_state)
# ============================================================================


def test_parse_in_memory_state_old_format_no_store_type() -> None:
    """Test that old format (no store_type) parses as InMemorySerializedState."""
    from workflows.context.state_store import (
        InMemorySerializedState,
        parse_in_memory_state,
    )

    # Old format without store_type field
    old_format = {
        "state_type": "DictState",
        "state_module": "workflows.context.state_store",
        "state_data": {"_data": {"counter": 42}},
    }

    result = parse_in_memory_state(old_format)

    assert isinstance(result, InMemorySerializedState)
    assert result.store_type == "in_memory"
    assert result.state_type == "DictState"
    assert result.state_module == "workflows.context.state_store"
    assert result.state_data == {"_data": {"counter": 42}}


def test_parse_in_memory_state_explicit_in_memory() -> None:
    """Test that explicit store_type='in_memory' parses as InMemorySerializedState."""
    from workflows.context.state_store import (
        InMemorySerializedState,
        parse_in_memory_state,
    )

    serialized = {
        "store_type": "in_memory",
        "state_type": "CustomState",
        "state_module": "myapp.models",
        "state_data": {"name": "test", "value": 123},
    }

    result = parse_in_memory_state(serialized)

    assert isinstance(result, InMemorySerializedState)
    assert result.store_type == "in_memory"
    assert result.state_type == "CustomState"
    assert result.state_module == "myapp.models"
    assert result.state_data == {"name": "test", "value": 123}


def test_parse_in_memory_state_rejects_sql_store_type() -> None:
    """Test that store_type='sql' raises ValueError."""
    from workflows.context.state_store import parse_in_memory_state

    serialized = {
        "store_type": "sql",
        "run_id": "run-12345",
        "state_type": "WorkflowState",
        "state_module": "myapp.states",
        "schema": "public",
    }

    with pytest.raises(ValueError, match="Cannot parse store_type 'sql'"):
        parse_in_memory_state(serialized)


def test_parse_in_memory_state_unknown_store_type_raises() -> None:
    """Test that unknown store_type raises ValueError."""
    from workflows.context.state_store import parse_in_memory_state

    serialized = {
        "store_type": "redis",  # Unknown store type
        "state_type": "SomeState",
        "state_module": "some.module",
    }

    with pytest.raises(ValueError, match="Cannot parse store_type 'redis'"):
        parse_in_memory_state(serialized)


# ============================================================================
# InMemoryStateStore Serialization Tests
# ============================================================================


def test_in_memory_state_store_to_dict_includes_store_type() -> None:
    """Test that to_dict() includes store_type='in_memory'."""
    store = InMemoryStateStore(DictState())
    serializer = JsonSerializer()

    result = store.to_dict(serializer)

    assert result["store_type"] == "in_memory"
    assert "state_type" in result
    assert "state_module" in result
    assert "state_data" in result


def test_in_memory_state_store_from_dict_rejects_sql_format() -> None:
    """Test that from_dict() rejects SQL format with clear error."""
    sql_format = {
        "store_type": "sql",
        "run_id": "run-12345",
        "state_type": "DictState",
        "state_module": "workflows.context.state_store",
    }
    serializer = JsonSerializer()

    with pytest.raises(ValueError, match="Cannot parse store_type 'sql'"):
        InMemoryStateStore.from_dict(sql_format, serializer)


def test_pre_run_store_access_rejects_durable_state_handle(workflow: Workflow) -> None:
    ctx = Context.from_dict(
        workflow,
        {"version": 1, "state": {"store_type": "sqlite", "run_id": "run-1"}},
    )

    with pytest.raises(ContextSerdeError, match="durable state store 'sqlite'"):
        _ = ctx.store


def test_basic_runtime_rejects_durable_state_handle(workflow: Workflow) -> None:
    runtime = BasicRuntime()

    with pytest.raises(
        WorkflowRuntimeError,
        match="BasicRuntime cannot restore durable state store 'postgres'",
    ):
        runtime.run_workflow(
            "run-durable",
            workflow,
            BrokerState.from_workflow(workflow),
            serialized_state={"store_type": "postgres", "run_id": "run-1"},
            serializer=JsonSerializer(),
        )
