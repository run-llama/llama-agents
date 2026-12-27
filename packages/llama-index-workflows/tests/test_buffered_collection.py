# SPDX-License-Identifier: MIT
# Copyright (c) 2026 LlamaIndex Inc.
"""Repeated releases from a single collection binding."""

from __future__ import annotations

import asyncio
from typing import Annotated, Any

import pytest
from workflows import Context, Workflow, step
from workflows.collect import Buffer, Collect
from workflows.errors import WorkflowCancelledByUser
from workflows.events import (
    Event,
    HumanResponseEvent,
    InputRequiredEvent,
    StartEvent,
    StopEvent,
)
from workflows.retry_policy import retry_policy, stop_after_attempt, wait_fixed


class Group(Event):
    offset: int
    count: int


class Item(Event):
    n: int


class Summary(Event):
    numbers: list[int]


@pytest.mark.parametrize("bad", [0, -2, 1.5, True, "2"])
def test_buffer_rejects_invalid_sizes(bad: Any) -> None:
    with pytest.raises(ValueError, match="positive integer"):
        Buffer(bad)


class Grouped(Workflow):
    @step
    async def start(self, ev: StartEvent) -> list[Group]:
        return [Group(offset=i * 10, count=n) for i, n in enumerate(ev.counts)]

    @step
    async def fan_out(self, ev: Group) -> list[Item]:
        return [Item(n=ev.offset + i) for i in range(ev.count)]

    @step
    async def finish(self, events: list[Summary]) -> StopEvent:
        return StopEvent(result=sorted(e.numbers for e in events))


class Pairs(Grouped):
    @step
    async def summarize(
        self, events: Annotated[list[Item], Collect(Buffer(size=2))]
    ) -> Summary:
        return Summary(numbers=[e.n for e in events])


@pytest.mark.parametrize(
    ("counts", "expected"),
    [
        ([0], [[]]),
        ([1], [[0]]),
        ([2], [[0, 1]]),
        ([4], [[0, 1], [2, 3]]),
        ([5], [[0, 1], [2, 3], [4]]),
        ([3, 0, 2], [[], [0, 1], [2], [20, 21]]),
    ],
)
async def test_buffer_flushes_one_tail_per_stream(
    counts: list[int], expected: list[list[int]]
) -> None:
    assert await Pairs(timeout=5).run(counts=counts) == expected


class Pending(Event):
    n: int


async def test_first_batch_can_complete_while_more_members_are_pending() -> None:
    # The parent join must wait for future batches even if this one emits nothing.
    consumed = asyncio.Event()
    observed = []

    class WF(Workflow):
        @step
        async def start(self, ev: StartEvent) -> list[Group]:
            return [Group(offset=0, count=4)]

        @step
        async def split(self, ev: Group) -> list[Pending]:
            return [Pending(n=i) for i in range(ev.count)]

        @step(num_workers=1)
        async def member(self, ev: Pending) -> Item:
            if ev.n == 2:
                await consumed.wait()
            return Item(n=ev.n)

        @step
        async def summarize(
            self, events: Annotated[list[Item], Collect(Buffer(2))]
        ) -> Summary | None:
            observed.append([e.n for e in events])
            if len(observed) == 1:
                consumed.set()
                return None
            return Summary(numbers=observed[-1])

        @step
        async def finish(self, events: list[Summary]) -> StopEvent:
            return StopEvent(result=[e.numbers for e in events])

    assert await WF(timeout=5).run() == [[2, 3]]
    assert observed == [[0, 1], [2, 3]]


async def test_multiple_batches_keep_independent_waiters() -> None:
    class WF(Grouped):
        @step(num_workers=2)
        async def summarize(
            self, ctx: Context, events: Annotated[list[Item], Collect(Buffer(2))]
        ) -> Summary:
            await ctx.wait_for_event(
                HumanResponseEvent, waiter_event=InputRequiredEvent()
            )
            return Summary(numbers=[e.n for e in events])

    handler = WF(timeout=5).run(counts=[4])
    prompts = 0
    async for ev in handler.stream_events():
        if isinstance(ev, InputRequiredEvent):
            prompts += 1
            if prompts == 2:
                assert handler.ctx is not None
                handler.ctx.send_event(HumanResponseEvent())
                break
    assert prompts == 2
    assert await handler == [[0, 1], [2, 3]]


async def test_retry_reuses_the_same_batch() -> None:
    calls = []

    class WF(Grouped):
        @step(
            num_workers=1,
            retry_policy=retry_policy(
                wait=wait_fixed(0.01), stop=stop_after_attempt(2)
            ),
        )
        async def summarize(
            self, events: Annotated[list[Item], Collect(Buffer(2))]
        ) -> Summary:
            values = [e.n for e in events]
            calls.append(values)
            if len(calls) == 1:
                raise RuntimeError("retry first pair")
            return Summary(numbers=values)

    assert await WF(timeout=5).run(counts=[5]) == [[0, 1], [2, 3], [4]]
    assert sorted(calls) == [[0, 1], [0, 1], [2, 3], [4]]


async def test_restore_with_queued_running_and_partial_batches() -> None:
    started = asyncio.Event()
    paused = asyncio.Event()
    gate = asyncio.Event()

    class WF(Workflow):
        @step
        async def start(self, ev: StartEvent) -> list[Group]:
            return [Group(offset=0, count=6)]

        @step
        async def split(self, ev: Group) -> list[Pending]:
            return [Pending(n=i) for i in range(ev.count)]

        @step(num_workers=1)
        async def member(self, ev: Pending) -> Item:
            if ev.n == 5:
                paused.set()
                await gate.wait()
            return Item(n=ev.n)

        @step(num_workers=1)
        async def summarize(
            self, events: Annotated[list[Item], Collect(Buffer(2))]
        ) -> Summary:
            started.set()
            await gate.wait()
            return Summary(numbers=[e.n for e in events])

        @step
        async def finish(self, events: list[Summary]) -> StopEvent:
            return StopEvent(result=sorted(e.numbers for e in events))

    wf = WF(timeout=10)
    handler = wf.run()
    await asyncio.wait_for(asyncio.gather(started.wait(), paused.wait()), timeout=5)
    assert handler.ctx is not None
    snapshot = handler.ctx.to_dict()
    # Two pairs are already dispatched. Only one member is buffered.
    (release,) = snapshot["collection_release_states"].values()
    assert release["batches_sent"] == 2
    assert len(release["buffer"]) == 1
    await handler.cancel_run()
    with pytest.raises((WorkflowCancelledByUser, asyncio.CancelledError)):
        await asyncio.wait_for(handler, timeout=3)
    gate.set()
    resumed = WF(timeout=10)
    restored = Context.from_dict(resumed, snapshot)
    assert await asyncio.wait_for(resumed.run(ctx=restored), timeout=5) == [
        [0, 1],
        [2, 3],
        [4, 5],
    ]


async def test_each_consumer_has_its_own_batch_size() -> None:
    class WF(Grouped):
        @step
        async def pairs(
            self, events: Annotated[list[Item], Collect(Buffer(2))]
        ) -> Summary:
            return Summary(numbers=[2, *[e.n for e in events]])

        @step
        async def triples(
            self, events: Annotated[list[Item], Collect(Buffer(3))]
        ) -> Summary:
            return Summary(numbers=[3, *[e.n for e in events]])

    assert await WF(timeout=5).run(counts=[4]) == [
        [2, 0, 1],
        [2, 2, 3],
        [3, 0, 1, 2],
        [3, 3],
    ]


def test_tick_round_trip_keeps_batch_identity() -> None:
    from pydantic import TypeAdapter
    from workflows.runtime.types.results import (
        CollectionReleasePayload,
        SerializableCollectionReleasePayload,
    )

    adapter: TypeAdapter[CollectionReleasePayload | None] = TypeAdapter(
        SerializableCollectionReleasePayload
    )
    first = CollectionReleasePayload("join", "stream", [Item(n=0)], ())
    second = CollectionReleasePayload("join", "stream", [Item(n=1)], (), batch_index=1)
    legacy = adapter.dump_python(first)
    assert "batch_index" not in legacy
    for batch in [first, second]:
        restored = adapter.validate_json(adapter.dump_json(batch))
        assert restored is not None
        assert restored.work_item_id() == batch.work_item_id()
    assert first.work_item_id() != second.work_item_id()
