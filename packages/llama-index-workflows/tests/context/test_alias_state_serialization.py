# SPDX-License-Identifier: MIT
# Copyright (c) 2026 LlamaIndex Inc.

from __future__ import annotations

import json

import pytest
from pydantic import BaseModel, ConfigDict, Field
from workflows import Context, Workflow, step
from workflows.context.serializers import JsonSerializer
from workflows.events import StartEvent, StopEvent


class AliasedState(BaseModel):
    document_id: str = Field(default="unset", alias="documentId")
    num_runs: int = 0


class RequiredAliasedState(BaseModel):
    document_id: str = Field(alias="documentId")


class NestedAliasedState(BaseModel):
    document: RequiredAliasedState


class ValidationAliasedState(BaseModel):
    document_id: str = Field(validation_alias="documentId")


class AliasSerializedState(BaseModel):
    model_config = ConfigDict(serialize_by_alias=True)
    document_id: str = Field(alias="documentId")


@pytest.mark.parametrize(
    "value",
    [
        AliasedState.model_validate({"documentId": "doc-42"}),
        RequiredAliasedState.model_validate({"documentId": "doc-42"}),
        NestedAliasedState.model_validate({"document": {"documentId": "doc-42"}}),
        ValidationAliasedState.model_validate({"documentId": "doc-42"}),
        AliasSerializedState.model_validate({"documentId": "doc-42"}),
    ],
    ids=["default", "required", "nested", "validation-alias", "serialized-alias"],
)
def test_aliased_model_round_trip(value: BaseModel) -> None:
    serializer = JsonSerializer(allowed_types=[type(value)])

    restored = serializer.deserialize(serializer.serialize(value))

    assert type(restored) is type(value)
    assert restored == value


class DocumentWorkflow(Workflow):
    @step
    async def process(self, ctx: Context[AliasedState], ev: StartEvent) -> StopEvent:
        async with ctx.store.edit_state() as state:
            if state.num_runs == 0:
                state.document_id = "doc-42"
            state.num_runs += 1
            return StopEvent(result=state.model_dump())


@pytest.mark.parametrize("restore_context", [False, True], ids=["reuse", "restore"])
async def test_aliased_state_survives_workflow_runs(restore_context: bool) -> None:
    workflow = DocumentWorkflow()
    context = Context(workflow)

    assert await workflow.run(ctx=context) == {"document_id": "doc-42", "num_runs": 1}
    if restore_context:
        snapshot = json.loads(json.dumps(context.to_dict()))
        context = Context.from_dict(workflow, snapshot)

    assert await workflow.run(ctx=context) == {"document_id": "doc-42", "num_runs": 2}
