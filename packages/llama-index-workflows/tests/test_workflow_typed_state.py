import asyncio
import json
from typing import Any

import pytest
from pydantic import BaseModel, Field
from workflows import Context, Workflow
from workflows.context.serializers import JsonSerializer
from workflows.context.state_store import (
    DictState,
    decode_state_tree,
    encode_state_tree,
)
from workflows.decorators import step
from workflows.events import Event, StartEvent, StopEvent
from workflows.testing import WorkflowTestRunner


class MyState(BaseModel):
    name: str = Field(default="Jane")
    age: int = Field(default=25)


class MyWorkflow(Workflow):
    @step
    async def step(self, ctx: Context[MyState], ev: StartEvent) -> StopEvent:
        # Modify state attributes
        await ctx.store.set("name", "John")
        await ctx.store.set("age", 30)

        # Get and update entire state
        state = await ctx.store.get_state()
        state.age += 1
        await ctx.store.set_state(state)

        return StopEvent()


@pytest.mark.asyncio
async def test_typed_state() -> None:
    test_runner = WorkflowTestRunner(MyWorkflow())

    result = await test_runner.run()

    # Check final state via to_dict()
    ctx = result.ctx
    assert ctx is not None
    ctx_dict = ctx.to_dict()
    # For typed Pydantic models, state_data is a JSON string with {"__is_pydantic": True, "value": {...}}
    state_data = json.loads(ctx_dict["state"]["state_data"])
    assert state_data["__is_pydantic"] is True
    assert state_data["value"]["name"] == "John"
    assert state_data["value"]["age"] == 31


class SomeState(BaseModel):
    val: int = Field(default=0)


class WorkerEvent(Event):
    pass


class ResultEvent(Event):
    pass


class GatherEvent(Event):
    pass


class ParallelWorkflow(Workflow):
    @step
    async def init(
        self, ctx: Context[SomeState], ev: StartEvent
    ) -> WorkerEvent | GatherEvent:
        for _ in range(10):
            ctx.send_event(WorkerEvent())

        return GatherEvent()

    @step
    async def worker(self, ctx: Context[SomeState], ev: WorkerEvent) -> ResultEvent:
        async with ctx.store.edit_state() as state:
            state.val += 1
            await asyncio.sleep(0.01)
            if state.val % 2 == 0:
                state.val -= 1

        return ResultEvent()

    @step
    async def gather(
        self, ctx: Context[SomeState], ev: GatherEvent | ResultEvent
    ) -> StopEvent | None:
        results = ctx.collect_events(ev, [ResultEvent] * 10)
        if not results:
            return None

        state = await ctx.store.get_state()
        return StopEvent(result=state.val)


@pytest.mark.asyncio
async def test_typed_state_with_context_manager() -> None:
    test_runner = WorkflowTestRunner(ParallelWorkflow())

    result = await test_runner.run()

    # Should only be 1 since the context manager locks the state
    assert result.result == 1


class SessionDictState(DictState):
    turns: int = 0
    notes: dict[str, Any] = Field(default_factory=dict)


class SessionDictWorkflow(Workflow):
    @step
    async def turn(self, ctx: Context[SessionDictState], ev: StartEvent) -> StopEvent:
        async with ctx.store.edit_state() as state:
            state.turns += 1
            state.notes["last"] = "hello"
            state["extra"] = "kept"
        return StopEvent(result=(await ctx.store.get_state()).turns)


@pytest.mark.asyncio
async def test_dict_state_subclass_round_trip() -> None:
    workflow = SessionDictWorkflow()
    handler = workflow.run()
    assert await handler == 1
    assert handler.ctx is not None

    restored = Context.from_dict(workflow, handler.ctx.to_dict())
    restored_state = await restored.store.get_state()
    assert type(restored_state) is SessionDictState
    assert restored_state.turns == 1
    assert restored_state.notes == {"last": "hello"}
    assert dict(restored_state.items()) == {"extra": "kept"}

    second_result = await workflow.run(ctx=handler.ctx)
    assert second_result == 2

    serializer = JsonSerializer()
    tree = encode_state_tree(restored_state, serializer)
    decoded_tree = decode_state_tree(tree, serializer)
    assert type(decoded_tree) is SessionDictState
    assert decoded_tree.turns == 1
    assert dict(decoded_tree.items()) == {"extra": "kept"}
