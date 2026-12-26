# SPDX-License-Identifier: MIT
# Copyright (c) 2026 LlamaIndex Inc.

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest
import time_machine
from workflows import Context, Workflow, step
from workflows.events import Event, StartEvent, StopEvent
from workflows.plugins.basic import BasicRuntime, JournalRecord
from workflows.retry_policy import retry_policy, stop_after_attempt, wait_fixed


class GatherEvent(Event):
    n: int


class MidEvent(Event):
    total: int


class JournalWorkflow(Workflow):
    """Collect two events and pause before finishing."""

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.gate = asyncio.Event()
        self.slow_started = asyncio.Event()

    @step
    async def start(self, ctx: Context, ev: StartEvent) -> GatherEvent:
        await ctx.store.set("started", True)
        ctx.send_event(GatherEvent(n=1))
        return GatherEvent(n=2)

    @step
    async def gather(self, ctx: Context, ev: GatherEvent) -> MidEvent | None:
        events = ctx.collect_events(ev, [GatherEvent, GatherEvent])
        if events is None:
            return None
        return MidEvent(total=sum(e.n for e in events))  # type: ignore[attr-defined]

    @step
    async def slow(self, ev: MidEvent) -> StopEvent:
        self.slow_started.set()
        await self.gate.wait()
        return StopEvent(result=ev.total)


@pytest.fixture
def runtime() -> BasicRuntime:
    return BasicRuntime()


async def _collect(runtime: BasicRuntime, run_id: str) -> list[JournalRecord]:
    return [record async for record in runtime.journal(run_id)]


async def test_journal_started_after_run_sees_every_record(
    runtime: BasicRuntime,
) -> None:
    wf = JournalWorkflow(runtime=runtime)
    wf.gate.set()
    handler = wf.run()
    await asyncio.sleep(0)
    reader = asyncio.create_task(_collect(runtime, handler.run_id))
    assert await handler == 3
    records = await asyncio.wait_for(reader, timeout=5)

    assert [r.seq for r in records] == list(range(len(records)))
    assert handler.ctx is not None
    assert handler.ctx.to_dict()["journal_seq"] == len(records)


async def test_journal_after_completion_ends(runtime: BasicRuntime) -> None:
    wf = JournalWorkflow(runtime=runtime)
    wf.gate.set()
    handler = wf.run()
    await handler
    records = await asyncio.wait_for(_collect(runtime, handler.run_id), timeout=5)
    assert records[0].seq == 0
    assert len(records) > 0


async def _record_resumed_run(
    runtime: BasicRuntime,
) -> tuple[JournalWorkflow, list[JournalRecord]]:
    """Snapshot during the slow step and record the resumed run."""
    wf = JournalWorkflow(runtime=runtime)
    handler = wf.run()
    reader = asyncio.create_task(_collect(runtime, handler.run_id))
    await asyncio.wait_for(wf.slow_started.wait(), timeout=5)
    assert handler.ctx is not None
    snapshot = handler.ctx.to_dict()
    assert any(w["in_progress"] for w in snapshot["workers"].values())
    await handler.cancel_run()
    first = await asyncio.wait_for(reader, timeout=5)

    wf.gate.set()
    resumed = wf.run(ctx=Context.from_dict(wf, snapshot))
    reader = asyncio.create_task(_collect(runtime, resumed.run_id))
    assert await resumed == 3
    second = await asyncio.wait_for(reader, timeout=5)

    # Resume from the snapshot position. Discard later ticks from the old session.
    assert second[0].seq == snapshot["journal_seq"]
    return wf, [r for r in first if r.seq < snapshot["journal_seq"]] + second


async def test_restore_from_any_cut_point_matches_full_fold(
    runtime: BasicRuntime,
) -> None:
    wf, records = await _record_resumed_run(runtime)
    assert [r.seq for r in records] == list(range(len(records)))

    folds = [
        runtime.restore(wf, None, records[:m]).to_dict()
        for m in range(len(records) + 1)
    ]
    assert [f["journal_seq"] for f in folds] == list(range(len(records) + 1))
    # Compare every prefix because completion clears evidence of active work.
    for k, head in enumerate(folds):
        for m in range(k, len(records) + 1):
            resumed = runtime.restore(wf, head, records[k:m]).to_dict()
            assert resumed == folds[m], (k, m)


async def test_restore_skips_covered_records_and_rejects_gaps(
    runtime: BasicRuntime,
) -> None:
    wf, records = await _record_resumed_run(runtime)
    head = runtime.restore(wf, None, records[:4]).to_dict()

    overlapping = runtime.restore(wf, head, records).to_dict()
    assert overlapping == runtime.restore(wf, None, records).to_dict()

    with pytest.raises(ValueError, match="Journal gap"):
        runtime.restore(wf, head, records[5:])


async def test_restored_context_runs_to_completion(runtime: BasicRuntime) -> None:
    wf, records = await _record_resumed_run(runtime)
    mid = runtime.restore(wf, None, records[: len(records) // 2])
    assert await wf.run(ctx=mid) == 3


async def test_restore_partial_join_with_delayed_retry(runtime: BasicRuntime) -> None:
    """A journal suffix must preserve buffered, running and delayed siblings."""
    started = asyncio.Event()
    release = asyncio.Event()
    finish_busy = asyncio.Event()
    calls: list[tuple[int, int]] = []

    class Batch(Workflow):
        @step
        async def split(self, ev: StartEvent) -> list[GatherEvent]:
            started.set()
            await release.wait()
            return [GatherEvent(n=i) for i in range(3)]

        @step(
            num_workers=3,
            retry_policy=retry_policy(wait=wait_fixed(10), stop=stop_after_attempt(2)),
        )
        async def work(self, ctx: Context, ev: GatherEvent) -> MidEvent:
            attempt = ctx.retry_info().retry_number
            calls.append((ev.n, attempt))
            if ev.n == 1 and attempt == 0:
                raise ValueError("retry once")
            if ev.n == 2:
                await finish_busy.wait()
            return MidEvent(total=ev.n)

        @step
        async def join(self, events: list[MidEvent]) -> StopEvent:
            return StopEvent(result=[e.total for e in events])

    wf = Batch(runtime=runtime)
    with time_machine.travel("2026-01-01T00:00:00Z", tick=False) as clock:
        handler = wf.run()
        try:
            await asyncio.wait_for(started.wait(), timeout=5)
            head = handler.ctx.to_dict()
            release.set()
            # Wait for one buffered result and one delayed sibling without polling.
            async with asyncio.timeout(5):
                async for _ in runtime.journal(handler.run_id):
                    full = handler.ctx.to_dict()
                    worker = full["workers"]["work"]
                    states = full["collection_release_states"].values()
                    if (
                        worker["queue"]
                        and worker["queue"][0]["not_before"] is not None
                        and any(s["buffer"] for s in states)
                    ):
                        break
                else:
                    pytest.fail("Run ended before reaching the partial join")
            assert len(worker["in_progress"]) == 1
        finally:
            await handler.cancel_run()

        # Exclude cancellation and replay only ticks after the split snapshot.
        records = await _collect(runtime, handler.run_id)
        suffix = records[head["journal_seq"] : full["journal_seq"]]
        restored = runtime.restore(wf, head, suffix)
        pending = restored.to_dict()["workers"]["work"]["queue"]
        assert pending[0]["not_before"] == worker["queue"][0]["not_before"]

        # Both continuations start after the stored deadline.
        clock.shift(11)
        finish_busy.set()
        for ctx in (Context.from_dict(wf, full), restored):
            calls.clear()
            result = await asyncio.wait_for(wf.run(ctx=ctx), timeout=5)
            assert sorted(calls) == [(1, 1), (2, 0)]
            assert result[0] == 0
            assert sorted(result[1:]) == [1, 2]


def _settled(snapshot: dict[str, Any]) -> dict[str, Any]:
    """Select finished state that can be compared across resumes.

    Exclude store state because the journal does not record store writes.
    Exclude buffer counters because reruns can append and clear again.
    """
    return {
        "is_running": snapshot["is_running"],
        "workers": {
            name: {k: v for k, v in worker.items() if k != "collect_generations"}
            for name, worker in snapshot["workers"].items()
        },
        "deliveries": snapshot["deliveries"],
    }


def _record_type(records: list[JournalRecord]) -> str:
    if not records:
        return "<empty>"
    return json.loads(records[-1].data)["value"]["type"]


async def test_every_journal_cut_runs_to_the_uninterrupted_result(
    runtime: BasicRuntime,
) -> None:
    wf, records = await _record_resumed_run(runtime)
    # The open gate lets the slow step finish on each rerun.
    baseline = wf.run()
    expected_result = await asyncio.wait_for(baseline, timeout=5)
    assert baseline.ctx is not None
    expected = _settled(baseline.ctx.to_dict())

    failures: list[str] = []
    for k in range(len(records) + 1):
        where = f"k={k} after {_record_type(records[:k])}"
        handler = wf.run(ctx=runtime.restore(wf, None, records[:k]))
        try:
            result = await asyncio.wait_for(handler, timeout=2)
        except asyncio.TimeoutError:
            failures.append(f"{where}: stalled")
            continue
        assert handler.ctx is not None
        if result != expected_result:
            failures.append(f"{where}: result {result!r}")
        elif _settled(handler.ctx.to_dict()) != expected:
            failures.append(f"{where}: final context differs")
    assert failures == [], f"{len(records) + 1} cuts restored, failures: {failures}"


async def test_to_dict_without_state_leaves_state_empty(
    runtime: BasicRuntime,
) -> None:
    wf = JournalWorkflow(runtime=runtime)
    handler = wf.run()
    await asyncio.wait_for(wf.slow_started.wait(), timeout=5)
    assert handler.ctx is not None
    snapshot = handler.ctx.to_dict(include_state=False)
    assert snapshot["state"] == {}
    assert handler.ctx.to_dict()["state"] != {}
    await handler.cancel_run()

    wf.gate.set()
    ctx = Context.from_dict(wf, snapshot)
    assert await wf.run(ctx=ctx) == 3
    assert await ctx.store.get("started", default=None) is None


async def test_journal_reads_through_a_verbose_wrapper(runtime: BasicRuntime) -> None:
    """verbose=True wraps wf.runtime, but the held BasicRuntime still owns the run."""
    wf = JournalWorkflow(runtime=runtime, verbose=True)
    wf.gate.set()
    handler = wf.run()
    assert await handler == 3
    records = await asyncio.wait_for(_collect(runtime, handler.run_id), timeout=5)
    assert records[0].seq == 0
    assert runtime.restore(wf, None, records).to_dict()["journal_seq"] == len(records)
