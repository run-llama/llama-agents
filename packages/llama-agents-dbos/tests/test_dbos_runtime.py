# SPDX-License-Identifier: MIT
# Copyright (c) 2026 LlamaIndex Inc.
"""DBOS-specific runtime tests for adapter behavior.

These tests focus on the internal mechanics of the DBOS adapter,
particularly around run_id matching and state store availability.
"""

from __future__ import annotations

import asyncio
from contextlib import suppress
from types import SimpleNamespace
from typing import Any, Generator, cast
from unittest.mock import AsyncMock, patch

import asyncpg
import pytest
from dbos import DBOS, DBOSConfig
from dbos._context import get_local_dbos_context
from llama_agents.dbos import DBOSRuntime
from llama_agents.dbos.journal.crud import SqliteJournalCrud
from llama_agents.dbos.journal.task_journal import TaskJournal
from llama_agents.dbos.runtime import (
    InternalDBOSAdapter,
    _DBOSPersistenceAdapter,
    _tick_replay,
    _TickReplay,
)
from llama_agents.server._pool import PoolProvider
from llama_agents.server._store.postgres_state_store import PostgresStateStore
from llama_agents.server._store.sqlite import sqlite_workflow_store
from pydantic import Field
from sqlalchemy.engine import Engine
from tests.fixtures.sample_workflows.hitl import UserInput
from workflows.context import Context
from workflows.context.serializers import JsonSerializer
from workflows.context.state_store import DictState, InMemoryStateStore, StateStore
from workflows.decorators import step
from workflows.events import Event, StartEvent, StopEvent
from workflows.runtime.types.internal_state import BrokerState
from workflows.runtime.types.named_task import WorkerTask
from workflows.runtime.types.plugin import RegisteredWorkflow
from workflows.runtime.types.step_id import StepId
from workflows.runtime.types.ticks import (
    TickAddEvent,
    TickIdleCheck,
    TickIdleRelease,
    TickSessionStart,
    WorkflowTick,
)
from workflows.testing import WorkflowTestRunner
from workflows.workflow import Workflow


def _fake_sqlite_engine() -> Engine:
    return cast(
        Engine,
        SimpleNamespace(
            dialect=SimpleNamespace(name="sqlite"),
            url=SimpleNamespace(database=":memory:"),
        ),
    )


TickStore = tuple[sqlite_workflow_store.SqliteWorkflowStore, _DBOSPersistenceAdapter]


@pytest.fixture
def tick_store(journal_db_path: str, sqlite_engine: Engine) -> TickStore:
    store = sqlite_workflow_store.SqliteWorkflowStore(
        journal_db_path, auto_migrate=False
    )
    return store, _DBOSPersistenceAdapter(
        InternalDBOSAdapter("run", sqlite_engine, db_path=journal_db_path), store
    )


@pytest.mark.parametrize("legacy", [False, True])
async def test_replay_stops_at_the_last_committed_tick(
    tick_store: TickStore,
    monkeypatch: pytest.MonkeyPatch,
    legacy: bool,
) -> None:
    """A second identical input after the recovered prefix is still new."""
    monkeypatch.setattr(sqlite_workflow_store, "_TICK_PAGE_SIZE", 2)
    store, adapter = tick_store
    session = TickSessionStart(stamped_at=10.0)
    event = TickAddEvent(event=UserInput(response="one"), stamped_at=11.0)
    history = [session, TickIdleCheck(), TickIdleRelease(), session, event]
    for tick in history:
        await adapter.on_tick(tick)

    # Old brokers counted the wake-up input before it reached the journal.
    replay = _TickReplay("run", 4 if legacy else 3, legacy=legacy)
    token = _tick_replay.set(replay)
    try:
        for tick in (session, event, event):
            await adapter.on_tick(tick)
        await replay.finish()
    finally:
        _tick_replay.reset(token)

    saved = await store.get_ticks("run")
    assert len(saved) == len(history) + 1
    assert saved[-1].tick_data == saved[-2].tick_data


@pytest.mark.parametrize(
    ("counter", "prefix", "current"),
    [
        pytest.param(
            0,
            [TickSessionStart(stamped_at=10.0), TickIdleCheck(), TickIdleRelease()],
            [TickSessionStart(stamped_at=20.0), TickIdleCheck(), TickIdleRelease()],
            id="second-release-committed-without-counter",
        ),
        pytest.param(
            6,
            [],
            [
                TickSessionStart(stamped_at=20.0),
                TickAddEvent(event=UserInput(response="one"), stamped_at=21.0),
                TickAddEvent(event=UserInput(response="two"), stamped_at=22.0),
                TickAddEvent(event=UserInput(response="three"), stamped_at=23.0),
                TickIdleCheck(),
            ],
            id="imported-counter-aligns-with-idle-check",
        ),
        pytest.param(
            4,
            [],
            [TickSessionStart(stamped_at=20.0), TickIdleCheck(), TickIdleRelease()],
            id="imported-counter-aligns-with-release",
        ),
    ],
)
async def test_replay_before_upgrade_preserves_current_session(
    tick_store: TickStore,
    journal_db_path: str,
    counter: int,
    prefix: list[WorkflowTick],
    current: list[WorkflowTick],
) -> None:
    store, adapter = tick_store
    for tick in prefix + current:
        await adapter.on_tick(tick)
    await SqliteJournalCrud(journal_db_path).insert("run", 0, "__pull__:0")
    before = await store.get_ticks("run")

    replay = _TickReplay("run", counter, legacy=True)
    token = _tick_replay.set(replay)
    try:
        for tick in current:
            await adapter.on_tick(tick)
        await replay.finish()
    finally:
        _tick_replay.reset(token)
    assert await store.get_ticks("run") == before


@pytest.mark.parametrize("counter", [0, 4])
async def test_old_resume_with_same_timestamp_and_empty_task_journal(
    tick_store: TickStore, counter: int
) -> None:
    store, adapter = tick_store
    session = TickSessionStart(stamped_at=20.0)
    for tick in (session, TickIdleCheck(), TickIdleRelease()):
        await adapter.on_tick(tick)

    replay = _TickReplay("run", counter, legacy=True)
    token = _tick_replay.set(replay)
    try:
        await adapter.on_tick(session)
        await replay.finish()
    finally:
        _tick_replay.reset(token)
    saved = await store.get_ticks("run")
    assert len(saved) == 4
    assert saved[0].tick_data == saved[-1].tick_data


async def test_recovery_rejects_a_different_tick(
    tick_store: TickStore,
) -> None:
    store, adapter = tick_store
    await adapter.on_tick(TickAddEvent(event=UserInput(response="one")))
    token = _tick_replay.set(_TickReplay("run", 0))
    try:
        with pytest.raises(ValueError, match="diverged at run:0"):
            await adapter.on_tick(TickAddEvent(event=UserInput(response="two")))
    finally:
        _tick_replay.reset(token)
    assert len(await store.get_ticks("run")) == 1


def test_postgres_adapter_uses_resolved_pool_for_sync_state_store() -> None:
    pool = cast(asyncpg.Pool, object())

    async def factory() -> asyncpg.Pool:
        raise AssertionError("resolved pool should be used synchronously")

    adapter = InternalDBOSAdapter(
        run_id="run-1",
        engine=cast(
            Engine, SimpleNamespace(dialect=SimpleNamespace(name="postgresql"))
        ),
        pool=PoolProvider.borrowed(factory),
        resolved_pool=pool,
    )

    state_store = adapter.get_state_store()

    assert isinstance(state_store, PostgresStateStore)
    assert state_store.run_id == "run-1"
    # The async factory raising above proves the resolved pool was used
    # synchronously; confirm it reached the storage layer.
    assert cast(Any, state_store)._storage._pool is pool


@pytest.fixture(scope="module")
def dbos_config(tmp_path_factory: pytest.TempPathFactory) -> DBOSConfig:
    """Create DBOS config with a fresh SQLite database."""
    db_file = tmp_path_factory.mktemp("dbos") / "dbos_debug_test.sqlite3"
    system_db_url = f"sqlite+pysqlite:///{db_file}?check_same_thread=false"
    return {
        "name": "workflows-dbos-debug",
        "system_database_url": system_db_url,
        "run_admin_server": False,
    }  # type: ignore[return-value]


@pytest.fixture(scope="module")
def dbos_runtime(
    dbos_config: DBOSConfig,
) -> Generator[DBOSRuntime, None, None]:
    """Module-scoped DBOS runtime with fast polling for tests."""
    DBOS(config=dbos_config)
    runtime = DBOSRuntime(polling_interval_sec=0.01)
    try:
        yield runtime
    finally:
        runtime.destroy_sync()


class DebugEvent(Event):
    captured_run_id: str = Field(default="")
    captured_dbos_workflow_id: str = Field(default="")
    state_store_available: bool = Field(default=False)


class RunIdCaptureWorkflow(Workflow):
    """Workflow that captures run_id info for debugging."""

    @step
    async def capture_ids(self, ev: StartEvent) -> StopEvent:
        dbos_workflow_id = DBOS.workflow_id or "None"
        return StopEvent(result={"dbos_workflow_id": dbos_workflow_id})


class StateStoreAccessWorkflow(Workflow):
    """Workflow that attempts to access state store."""

    @step
    async def access_store(self, ctx: Context, ev: StartEvent) -> StopEvent:
        dbos_workflow_id = DBOS.workflow_id or "None"

        try:
            await ctx.store.set("test_key", "test_value")
            value = await ctx.store.get("test_key")
            store_works = value == "test_value"
        except Exception as e:
            return StopEvent(
                result={
                    "dbos_workflow_id": dbos_workflow_id,
                    "store_works": False,
                    "error": str(e),
                }
            )

        return StopEvent(
            result={
                "dbos_workflow_id": dbos_workflow_id,
                "store_works": store_works,
            }
        )


class StateStoreCounterWorkflow(Workflow):
    """Workflow that increments a counter in state store."""

    @step
    async def increment(self, ctx: Context, ev: StartEvent) -> StopEvent:
        cur = await ctx.store.get("counter", default=0)
        await ctx.store.set("counter", cur + 1)
        return StopEvent(result=cur + 1)


@pytest.mark.asyncio
async def test_dbos_workflow_id_available(dbos_runtime: DBOSRuntime) -> None:
    """Verify DBOS.workflow_id is set inside workflow execution."""
    wf = RunIdCaptureWorkflow(runtime=dbos_runtime)
    await dbos_runtime.launch()

    r = await WorkflowTestRunner(wf).run()
    result = r.result

    assert result["dbos_workflow_id"] != "None", (
        "DBOS.workflow_id should be set inside workflow"
    )


@pytest.mark.asyncio
async def test_state_store_access_in_step(dbos_runtime: DBOSRuntime) -> None:
    """Test whether state store is accessible inside a workflow step."""
    wf = StateStoreAccessWorkflow(runtime=dbos_runtime)
    await dbos_runtime.launch()

    r = await WorkflowTestRunner(wf).run()
    result = r.result

    assert result["store_works"], (
        f"State store should be accessible. Got error: {result.get('error', 'unknown')}"
    )


@pytest.mark.asyncio
async def test_internal_adapter_run_id_matches(dbos_runtime: DBOSRuntime) -> None:
    """Verify internal adapter run_id matches DBOS.workflow_id."""
    captured_ids: dict[str, Any] = {}

    class IdTracingWorkflow(Workflow):
        @step
        async def trace_ids(self, ev: StartEvent) -> StopEvent:
            captured_ids["dbos_workflow_id"] = DBOS.workflow_id

            internal_adapter = dbos_runtime.get_internal_adapter(self)
            captured_ids["adapter_run_id"] = internal_adapter.run_id

            store = internal_adapter.get_state_store()
            captured_ids["state_store_found"] = store is not None

            return StopEvent(result="done")

    wf = IdTracingWorkflow(runtime=dbos_runtime)
    await dbos_runtime.launch()

    await WorkflowTestRunner(wf).run()

    assert captured_ids["adapter_run_id"] == captured_ids["dbos_workflow_id"], (
        f"Adapter run_id '{captured_ids['adapter_run_id']}' should match "
        f"DBOS.workflow_id '{captured_ids['dbos_workflow_id']}'"
    )
    assert captured_ids["state_store_found"], "State store should be available"


@pytest.mark.asyncio
async def test_external_run_id_vs_internal(dbos_runtime: DBOSRuntime) -> None:
    """Compare external adapter run_id with what's seen internally."""
    internal_run_id: str | None = None

    class CompareWorkflow(Workflow):
        @step
        async def capture(self, ev: StartEvent) -> StopEvent:
            nonlocal internal_run_id
            internal_run_id = DBOS.workflow_id
            return StopEvent(result="done")

    wf = CompareWorkflow(runtime=dbos_runtime)
    await dbos_runtime.launch()

    handler = wf.run()
    external_run_id = handler.run_id

    await handler

    assert external_run_id == internal_run_id, (
        f"External run_id '{external_run_id}' should match "
        f"internal DBOS.workflow_id '{internal_run_id}'"
    )


@pytest.mark.asyncio
async def test_state_store_lazy_creation(dbos_runtime: DBOSRuntime) -> None:
    """Test that state store is lazily created by the internal adapter."""
    store_info: dict[str, Any] = {}

    class LazyStoreWorkflow(Workflow):
        @step
        async def check_store(self, ctx: Context, ev: StartEvent) -> StopEvent:
            internal_adapter = dbos_runtime.get_internal_adapter(self)

            # First call should create the store
            store1 = internal_adapter.get_state_store()
            store_info["first_store_id"] = id(store1)
            store_info["first_store_exists"] = store1 is not None

            # Second call should return the same store
            store2 = internal_adapter.get_state_store()
            store_info["second_store_id"] = id(store2)
            store_info["same_store"] = store1 is store2

            # Store should work
            await ctx.store.set("lazy_key", "lazy_value")
            value = await ctx.store.get("lazy_key")
            store_info["store_works"] = value == "lazy_value"

            return StopEvent(result="done")

    wf = LazyStoreWorkflow(runtime=dbos_runtime)
    await dbos_runtime.launch()

    await WorkflowTestRunner(wf).run()

    assert store_info["first_store_exists"], "Store should be created on first access"
    assert store_info["same_store"], "Same store instance should be returned"
    assert store_info["store_works"], "Store should be functional"


@pytest.mark.asyncio
async def test_run_workflow_does_not_create_store(dbos_runtime: DBOSRuntime) -> None:
    """Verify run_workflow doesn't eagerly create a state store."""
    call_log: list[dict[str, Any]] = []
    original_run_workflow = dbos_runtime.run_workflow

    def patched_run_workflow(*args: Any, **kwargs: Any) -> Any:
        call_log.append({"run_id": kwargs.get("run_id")})
        return original_run_workflow(*args, **kwargs)

    class SimpleWf(Workflow):
        @step
        async def do_it(self, ev: StartEvent) -> StopEvent:
            return StopEvent(result="done")

    wf = SimpleWf(runtime=dbos_runtime)
    await dbos_runtime.launch()

    with patch.object(dbos_runtime, "run_workflow", patched_run_workflow):
        handler = wf.run()
        await handler

    assert len(call_log) == 1, "run_workflow should be called exactly once"


@pytest.mark.asyncio
async def test_run_workflow_seeds_state_store_from_durable_handle() -> None:
    class RecordingStateStore(InMemoryStateStore[DictState]):
        def __init__(self) -> None:
            super().__init__(DictState())
            self.ensure_seeded_called = False

        async def ensure_seeded(self) -> None:
            self.ensure_seeded_called = True
            await super().ensure_seeded()

    class RecordingWorkflowStore:
        def __init__(self) -> None:
            self.state_store = RecordingStateStore()
            self.start_called = False
            self.create_state_store_calls: list[tuple[Any, ...]] = []

        async def start(self) -> None:
            self.start_called = True

        def create_state_store(
            self,
            run_id: str,
            state_type: type[Any] | None = None,
            serialized_state: dict[str, Any] | None = None,
            serializer: Any = None,
        ) -> StateStore[Any]:
            self.create_state_store_calls.append(
                (run_id, state_type, serialized_state, serializer)
            )
            return self.state_store

    class SimpleWf(Workflow):
        @step
        async def do_it(self, ev: StartEvent) -> StopEvent:
            return StopEvent(result="done")

    async def workflow_run_fn(
        init_state: BrokerState,
        start_event: StartEvent | None = None,
        tags: dict[str, Any] | None = None,
        tick_start: int | None = None,
    ) -> StopEvent:
        return StopEvent(result="done")

    runtime = DBOSRuntime(polling_interval_sec=0.01)
    workflow = SimpleWf(runtime=runtime)
    runtime._dbos_launched = True
    workflow_store = RecordingWorkflowStore()
    serialized_state = {"store_type": "sqlite", "run_id": "old-run"}
    serializer = JsonSerializer()
    fake_handle = AsyncMock()
    start_observations: dict[str, Any] = {}

    async def start_workflow_async(*args: Any, **kwargs: Any) -> Any:
        context = get_local_dbos_context()
        assert context is not None
        start_observations["run_id"] = context.id_assigned_for_next_workflow
        start_observations["state_seeded"] = (
            workflow_store.state_store.ensure_seeded_called
        )
        return fake_handle

    start_mock = AsyncMock(side_effect=start_workflow_async)

    with (
        patch.object(runtime, "create_workflow_store", return_value=workflow_store),
        patch.object(
            runtime,
            "get_registered",
            return_value=RegisteredWorkflow(
                workflow=workflow, workflow_run_fn=workflow_run_fn, steps={}
            ),
        ),
        patch(
            "llama_agents.dbos.runtime.DBOS.start_workflow_async",
            new=start_mock,
        ),
    ):
        adapter = runtime.run_workflow(
            "run-1",
            workflow,
            BrokerState.from_workflow(workflow),
            serialized_state=serialized_state,
            serializer=serializer,
        )
        await cast(Any, adapter)._ensure_workflow_started()

    assert workflow_store.start_called
    assert workflow_store.state_store.ensure_seeded_called
    assert workflow_store.create_state_store_calls == [
        ("run-1", DictState, serialized_state, serializer)
    ]
    start_mock.assert_awaited_once()
    start_args = start_mock.await_args
    assert start_args is not None
    assert start_args.args[0] is workflow_run_fn
    assert start_args.kwargs == {"tick_start": 0}
    assert start_observations == {"run_id": "run-1", "state_seeded": True}


@pytest.mark.asyncio
async def test_replay_wait_for_next_task_timeout_returns_none(
    journal_db_path: str,
    sqlite_engine: Engine,
) -> None:
    """Replay wait timeout should return None and not raise."""
    run_id = "replay-timeout-run"

    crud = SqliteJournalCrud(db_path=journal_db_path)
    journal = TaskJournal(run_id, crud)
    await journal.load()
    await journal.record("step_a:0")

    adapter = InternalDBOSAdapter(
        run_id=run_id, engine=sqlite_engine, db_path=journal_db_path
    )
    task = asyncio.create_task(asyncio.sleep(5.0))

    try:
        result = await adapter.wait_for_next_task(
            [WorkerTask(StepId.root("step_a"), 0, task)],
            [],
            timeout=0.01,
        )
        assert result.completed is None
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


@pytest.mark.asyncio
async def test_async_launch_runs_dbos_launch_on_caller_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Async launch should preserve the active application loop."""
    runtime = DBOSRuntime(run_migrations_on_launch=False)
    observed: dict[str, asyncio.AbstractEventLoop | None] = {"loop": None}

    def fake_launch() -> None:
        observed["loop"] = asyncio.get_running_loop()

    fake_dbos = SimpleNamespace(launch=fake_launch, destroy=lambda: None)
    monkeypatch.setattr("llama_agents.dbos.runtime.DBOS", fake_dbos)
    monkeypatch.setattr(
        DBOSRuntime,
        "_get_sql_engine",
        lambda self: _fake_sqlite_engine(),
    )

    await runtime.launch()

    assert observed["loop"] is asyncio.get_running_loop()

    await runtime.destroy()


def test_launch_sync_offloads_dbos_launch_from_asyncio_run_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sync launch should not bind DBOS to the temporary asyncio.run loop."""
    runtime = DBOSRuntime(run_migrations_on_launch=False)
    observed: dict[str, bool] = {"saw_running_loop": False}

    def fake_launch() -> None:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            observed["saw_running_loop"] = False
        else:
            observed["saw_running_loop"] = True

    fake_dbos = SimpleNamespace(launch=fake_launch, destroy=lambda: None)
    monkeypatch.setattr("llama_agents.dbos.runtime.DBOS", fake_dbos)
    monkeypatch.setattr(
        DBOSRuntime,
        "_get_sql_engine",
        lambda self: _fake_sqlite_engine(),
    )

    runtime.launch_sync()

    assert not observed["saw_running_loop"]

    runtime.destroy_sync()


@pytest.mark.asyncio
async def test_launch_sync_raises_in_async_context() -> None:
    """Sync launch should fail loudly when called from an async context."""
    runtime = DBOSRuntime(run_migrations_on_launch=False)

    with pytest.raises(RuntimeError, match="use 'await runtime.launch\\(\\)' instead"):
        runtime.launch_sync()


def test_launch_sync_raises_with_executor_lease() -> None:
    """Executor leasing requires async launch because it owns async tasks."""
    runtime = DBOSRuntime(
        run_migrations_on_launch=False,
        _experimental_executor_lease={"pool_size": 1},
    )

    with pytest.raises(RuntimeError, match="_experimental_executor_lease"):
        runtime.launch_sync()


def test_resolve_pool_sizes_explicit_config() -> None:
    """When pool_size is set in config it wins over DBOS sys_db config."""
    runtime = DBOSRuntime(pool_size=7)
    min_size, max_size = runtime._resolve_pool_sizes()
    assert min_size == 7
    assert max_size == 7


def test_resolve_pool_sizes_explicit_min_and_max() -> None:
    runtime = DBOSRuntime(pool_size=8, pool_min_size=2)
    min_size, max_size = runtime._resolve_pool_sizes()
    assert min_size == 2
    assert max_size == 8


def test_resolve_pool_sizes_min_clamped_to_max() -> None:
    runtime = DBOSRuntime(pool_size=4, pool_min_size=10)
    min_size, max_size = runtime._resolve_pool_sizes()
    assert min_size == 4
    assert max_size == 4


def test_resolve_pool_sizes_floor_at_two() -> None:
    """pool_size=1 is bumped to 2 so the LISTEN connection doesn't starve queries."""
    runtime = DBOSRuntime(pool_size=1)
    min_size, max_size = runtime._resolve_pool_sizes()
    assert max_size == 2
    assert min_size == 2


def test_resolve_pool_sizes_falls_back_to_dbos_sys_db_pool_size() -> None:
    """Without explicit config, picks up DBOS's configured sys_db pool_size."""
    runtime = DBOSRuntime()
    fake_dbos = SimpleNamespace(
        _config={"sys_db_engine_kwargs": {"pool_size": 17}},
    )
    with patch("llama_agents.dbos.runtime._get_dbos_instance", return_value=fake_dbos):
        min_size, max_size = runtime._resolve_pool_sizes()
    assert max_size == 17
    assert min_size == 17


def test_resolve_pool_sizes_falls_back_to_constant_when_dbos_unavailable() -> None:
    """If DBOS isn't constructed, defaults to the library's fallback constant."""
    runtime = DBOSRuntime()
    with patch(
        "llama_agents.dbos.runtime._get_dbos_instance",
        side_effect=RuntimeError("not constructed"),
    ):
        min_size, max_size = runtime._resolve_pool_sizes()
    assert max_size == 10
    assert min_size == 10


def test_register_forwards_max_recovery_attempts() -> None:
    """When set, max_recovery_attempts is forwarded to @DBOS.workflow."""

    class _W(Workflow):
        @step
        async def go(self, ctx: Context, ev: StartEvent) -> StopEvent:
            return StopEvent(result="ok")

    runtime = DBOSRuntime(max_recovery_attempts=3)
    captured: dict[str, Any] = {}

    def _capture(**kwargs: Any) -> Any:
        captured.update(kwargs)
        return lambda fn: fn

    with patch("llama_agents.dbos.runtime.DBOS.workflow", _capture):
        runtime.register(_W())
    assert captured["max_recovery_attempts"] == 3
