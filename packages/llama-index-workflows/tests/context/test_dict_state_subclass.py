# SPDX-License-Identifier: MIT
# Copyright (c) 2026 LlamaIndex Inc.

from __future__ import annotations

import json
from typing import Any

import pytest
from pydantic import BaseModel, computed_field
from workflows.context.serializers import JsonSerializer, PickleSerializer
from workflows.context.state_store import (
    DictState,
    StateCheckpoint,
    UnserializableKeyWarning,
    apply_state_patch,
    decode_state,
    decode_state_tree,
    encode_state,
    encode_state_tree,
    string_record_from_state,
)


class SessionState(DictState):
    turns: int = 0


class Note(BaseModel):
    text: str


class ComputedSession(SessionState):
    @computed_field
    @property
    def total(self) -> int:
        return self.turns + self["extra"]


class ExtraData:
    def __init__(self, text: str) -> None:
        self.text = text


class PickledSession(SessionState):
    model_config = {"arbitrary_types_allowed": True}
    extra_data: ExtraData


@pytest.mark.parametrize("dynamic", [False, True])
def test_subclass_checkpoint_patch_preserves_all_changes(dynamic: bool) -> None:
    serializer = JsonSerializer()
    before_state = SessionState(turns=1)
    before_state["extra"] = "before"
    after_state = SessionState(turns=2)
    after_state["extra"] = "after" if dynamic else "before"
    before = StateCheckpoint(before_state, serializer)
    after = StateCheckpoint(after_state, serializer)
    patch = json.loads(json.dumps(after.diff(before)))
    assert apply_state_patch(before.to_dict(), patch) == after.to_dict()


@pytest.mark.parametrize("tree", [False, True])
def test_subclass_round_trip_keeps_dynamic_model_types(tree: bool) -> None:
    serializer = JsonSerializer()
    state = SessionState(turns=1)
    state["notes"] = {"items": [Note(text="hello")]}
    if tree:
        restored = decode_state_tree(
            json.loads(json.dumps(encode_state_tree(state, serializer))), serializer
        )
    else:
        restored = decode_state(encode_state(state, serializer)[0], serializer)
    assert isinstance(restored, SessionState)
    assert restored.turns == 1
    assert restored["notes"] == state["notes"]
    assert isinstance(restored["notes"]["items"][0], Note)


@pytest.mark.parametrize("tree", [False, True])
def test_subclass_skips_known_unserializable_memory(tree: bool) -> None:
    serializer = JsonSerializer()
    state = SessionState(turns=1)
    state["memory"] = object()
    state["extra"] = "keep"
    with pytest.warns(UnserializableKeyWarning, match="memory"):
        encoded: Any = (
            encode_state_tree(state, serializer)
            if tree
            else encode_state(state, serializer)[0]
        )
    restored = (
        decode_state_tree(encoded, serializer)
        if tree
        else decode_state(encoded, serializer)
    )
    assert isinstance(restored, SessionState)
    assert restored.turns == 1
    assert dict(restored.items()) == {"extra": "keep"}


@pytest.mark.parametrize("serializer", [JsonSerializer(), PickleSerializer()])
def test_subclass_string_record_keeps_dynamic_models(
    serializer: JsonSerializer,
) -> None:
    state = SessionState(turns=1)
    state["note"] = Note(text="hello")
    record = string_record_from_state(state, serializer)
    restored = decode_state(record.data, serializer)
    assert isinstance(restored, SessionState)
    assert restored.turns == 1
    assert restored["note"] == state["note"]


@pytest.mark.parametrize("tree", [False, True])
def test_computed_field_can_read_dynamic_values(tree: bool) -> None:
    serializer = JsonSerializer()
    state = ComputedSession(turns=2)
    state["extra"] = 3
    encoded = (
        encode_state_tree(state, serializer)
        if tree
        else encode_state(state, serializer)[0]
    )
    restored = (
        decode_state_tree(encoded, serializer)
        if tree
        else decode_state(encoded, serializer)
    )
    assert isinstance(restored, ComputedSession)
    assert restored.total == 5
    assert serializer.serialize_value(state)["value"]["_data"] == {"extra": 3}


def test_pickle_fallback_keeps_fields_and_skips_unserializable_memory() -> None:
    serializer = PickleSerializer()
    state = PickledSession(extra_data=ExtraData("keep"))
    state["memory"] = lambda: None
    with pytest.warns(UnserializableKeyWarning, match="memory"):
        encoded = encode_state(state, serializer)[0]
    restored = decode_state(encoded, serializer)
    assert isinstance(restored, PickledSession)
    assert restored.extra_data.text == "keep"
    assert dict(restored.items()) == {}


def test_incomplete_dict_tree_is_rejected() -> None:
    with pytest.raises(KeyError, match="_data"):
        decode_state({"_tree": "dict"}, JsonSerializer())


def test_subclass_payload_respects_allowed_types() -> None:
    serializer = JsonSerializer(allowed_types=[])
    encoded = encode_state(SessionState(turns=1), serializer)[0]
    with pytest.raises(ValueError, match="allowed types"):
        decode_state(encoded, serializer)


def test_dict_state_payload_rejects_another_model() -> None:
    serializer = JsonSerializer()
    encoded = {"_data": {}, "_model": serializer.serialize(Note(text="hello"))}
    with pytest.raises(ValueError, match="non-DictState"):
        decode_state(encoded, serializer)
