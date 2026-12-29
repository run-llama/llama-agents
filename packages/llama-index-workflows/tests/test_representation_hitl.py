# SPDX-License-Identifier: MIT
# Copyright (c) 2026 LlamaIndex Inc.

from __future__ import annotations

from workflows import Workflow, step
from workflows.events import (
    HumanResponseEvent,
    InputRequiredEvent,
    StartEvent,
    StopEvent,
)
from workflows.representation import get_workflow_representation


def test_representation_deduplicates_shared_human_input_edges() -> None:
    class ReviewWorkflow(Workflow):
        @step
        async def ask(self, ev: StartEvent) -> InputRequiredEvent:
            return InputRequiredEvent()

        @step
        async def clarify(self, ev: HumanResponseEvent) -> InputRequiredEvent | None:
            return InputRequiredEvent() if not ev.response else None

        @step
        async def finish(self, ev: HumanResponseEvent) -> StopEvent | None:
            return StopEvent(result=ev.response) if ev.response else None

    graph = get_workflow_representation(ReviewWorkflow())
    edges = [(edge.source, edge.target) for edge in graph.edges]

    assert edges.count(("InputRequiredEvent", "external_step")) == 1
    assert edges.count(("external_step", "HumanResponseEvent")) == 1
    assert ("ask", "InputRequiredEvent") in edges
    assert ("clarify", "InputRequiredEvent") in edges
    assert ("HumanResponseEvent", "clarify") in edges
    assert ("HumanResponseEvent", "finish") in edges
