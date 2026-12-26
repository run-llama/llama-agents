"""Unit tests for BackupService."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Callable, Coroutine, Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from llama_agents.control_plane.backup.archive import (
    BackupContents,
    create_backup_archive,
    read_backup_archive,
)
from llama_agents.control_plane.backup.storage import BackupInfo
from llama_agents.control_plane.manage_api.backup_service import (
    _SECRET_READ_CONCURRENCY,
    BackupService,
)
from llama_agents.core.schema.backups import BackupResponse, RestoreRequest

from .conftest import make_deployment, make_raw_crd

K8S = "llama_agents.control_plane.manage_api.backup_service.k8s_client"
SETTINGS = "llama_agents.control_plane.manage_api.backup_service.settings"
CREATE_ARCHIVE = (
    "llama_agents.control_plane.manage_api.backup_service.create_backup_archive"
)
READ_ARCHIVE = (
    "llama_agents.control_plane.manage_api.backup_service.read_backup_archive"
)
ITERATIONS = "llama_agents.control_plane.backup.encryption.PBKDF2_ITERATIONS"


@pytest.fixture
def mock_k8s() -> MagicMock:
    """Return a mock of the k8s_client module with sensible defaults."""
    m = MagicMock()
    m.get_all_deployment_crds = AsyncMock(return_value=[])
    m.get_secret_data = AsyncMock(return_value=None)
    m.get_deployment_crd_raw = AsyncMock(return_value=None)
    m.apply_deployment_crd = AsyncMock()
    m.apply_secret = AsyncMock()
    m.delete_deployment_crd = AsyncMock()
    m.get_namespace.return_value = "default"
    return m


@pytest.fixture
def mock_settings() -> MagicMock:
    m = MagicMock()
    m.backup_encryption_password = None
    return m


# ---------------------------------------------------------------------------
# create_backup
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_create_backup_success(
    mock_storage: AsyncMock,
    backup_service: BackupService,
    mock_k8s: MagicMock,
    mock_settings: MagicMock,
) -> None:
    crds = [make_raw_crd("app1", generation=2), make_raw_crd("app2", generation=1)]
    mock_k8s.get_all_deployment_crds = AsyncMock(return_value=crds)

    with patch(K8S, mock_k8s), patch(SETTINGS, mock_settings):
        resp = await backup_service.create_backup()

    assert resp.status == "completed"
    assert resp.deployment_count == 2
    assert resp.size_bytes is not None and resp.size_bytes > 0
    mock_storage.upload.assert_awaited_once()


@pytest.mark.asyncio
async def test_create_backup_with_secrets(
    mock_storage: AsyncMock,
    backup_service: BackupService,
    mock_k8s: MagicMock,
    mock_settings: MagicMock,
) -> None:
    mock_k8s.get_all_deployment_crds = AsyncMock(return_value=[make_raw_crd("app1")])
    mock_k8s.get_secret_data = AsyncMock(return_value={"API_KEY": "secret"})

    with patch(K8S, mock_k8s), patch(SETTINGS, mock_settings):
        resp = await backup_service.create_backup()

    assert resp.status == "completed"
    mock_storage.upload.assert_awaited_once()


@pytest.mark.asyncio
async def test_create_backup_failure(
    mock_storage: AsyncMock,
    backup_service: BackupService,
    mock_k8s: MagicMock,
    mock_settings: MagicMock,
) -> None:
    mock_k8s.get_all_deployment_crds = AsyncMock(side_effect=RuntimeError("k8s down"))

    with patch(K8S, mock_k8s), patch(SETTINGS, mock_settings):
        resp = await backup_service.create_backup()

    assert resp.status == "failed"
    assert resp.error is not None and "k8s down" in resp.error


async def _run_and_time_longest_step(
    work: Coroutine[Any, Any, BackupResponse],
) -> tuple[BackupResponse, float]:
    """Await *work* and return the longest time it held the event loop, in seconds.

    Counts CPU time of the loop's own thread, so a busy test machine does not add to it.
    """
    task = asyncio.create_task(work)
    longest = 0.0
    last = time.thread_time()
    while not task.done():
        await asyncio.sleep(0.001)
        now = time.thread_time()
        longest = max(longest, now - last)
        last = now
    return await task, longest


@pytest.mark.asyncio
async def test_create_backup_keeps_event_loop_responsive(
    backup_service: BackupService,
    mock_k8s: MagicMock,
    mock_settings: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def get_secret_data(secret_name: str) -> dict[str, str]:
        return {"API_KEY": secret_name}

    # One key per deployment at the real iteration count would take minutes.
    monkeypatch.setattr(ITERATIONS, 1_000)
    mock_settings.backup_encryption_password = "pw"
    mock_k8s.get_secret_data = get_secret_data
    mock_k8s.get_all_deployment_crds = AsyncMock(
        return_value=[make_raw_crd(f"app{i}") for i in range(1_500)]
    )

    with patch(K8S, mock_k8s), patch(SETTINGS, mock_settings):
        resp, longest_step = await _run_and_time_longest_step(
            backup_service.create_backup()
        )

    assert resp.status == "completed"
    assert resp.deployment_count == 1_500
    assert longest_step < 0.05


@contextmanager
def _archive_work_overlaps() -> Iterator[None]:
    """Hold the next two archive operations until both run, which takes a thread for each."""
    barrier = threading.Barrier(2, timeout=5)

    def overlapping(work: Callable[..., Any]) -> Callable[..., Any]:
        def run(*args: Any, **kwargs: Any) -> Any:
            barrier.wait()
            return work(*args, **kwargs)

        return run

    with (
        patch(CREATE_ARCHIVE, overlapping(create_backup_archive)),
        patch(READ_ARCHIVE, overlapping(read_backup_archive)),
    ):
        yield


def _secrets_by_deployment(archive: bytes) -> dict[str, dict[str, str] | None]:
    contents = read_backup_archive(archive, encryption_password="pw")
    return {entry.name: entry.secret for entry in contents.entries}


@pytest.mark.asyncio
async def test_two_backups_at_once_are_complete_and_share_the_secret_read_limit(
    mock_storage: AsyncMock,
    backup_service: BackupService,
    mock_k8s: MagicMock,
    mock_settings: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ITERATIONS, 1_000)
    mock_settings.backup_encryption_password = "pw"
    names = [f"app{i}" for i in range(50)]
    mock_k8s.get_all_deployment_crds = AsyncMock(
        side_effect=lambda: [make_raw_crd(name) for name in names]
    )
    running = 0
    most_running = 0

    async def get_secret_data(secret_name: str) -> dict[str, str]:
        nonlocal running, most_running
        running += 1
        most_running = max(most_running, running)
        await asyncio.sleep(0)
        running -= 1
        return {"API_KEY": secret_name}

    mock_k8s.get_secret_data = get_secret_data

    with (
        patch(K8S, mock_k8s),
        patch(SETTINGS, mock_settings),
        _archive_work_overlaps(),
    ):
        responses = await asyncio.gather(
            backup_service.create_backup(), backup_service.create_backup()
        )

    assert [resp.status for resp in responses] == ["completed", "completed"]
    assert most_running == _SECRET_READ_CONCURRENCY
    expected = {name: {"API_KEY": f"{name}-secrets"} for name in names}
    archives = [call.args[1] for call in mock_storage.upload.await_args_list]
    assert [_secrets_by_deployment(archive) for archive in archives] == [expected] * 2


# ---------------------------------------------------------------------------
# list_backups / get_backup
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_list_backups(
    mock_storage: AsyncMock,
    backup_service: BackupService,
) -> None:
    mock_storage.list_backups.return_value = [
        BackupInfo(
            backup_id="b1",
            timestamp=datetime(2025, 1, 1, tzinfo=timezone.utc),
            size_bytes=100,
        ),
    ]
    resp = await backup_service.list_backups()
    assert len(resp.backups) == 1
    assert resp.backups[0].backup_id == "b1"


@pytest.mark.asyncio
async def test_get_backup_exists(
    mock_storage: AsyncMock,
    backup_service: BackupService,
) -> None:
    mock_storage.get_info.return_value = BackupInfo(
        backup_id="b1",
        timestamp=datetime(2025, 1, 1, tzinfo=timezone.utc),
        size_bytes=200,
    )
    resp = await backup_service.get_backup("b1")
    assert resp.status == "completed"
    assert resp.size_bytes == 200


@pytest.mark.asyncio
async def test_get_backup_not_found(
    mock_storage: AsyncMock,
    backup_service: BackupService,
) -> None:
    mock_storage.get_info.return_value = None
    resp = await backup_service.get_backup("nonexistent")
    assert resp.status == "failed"
    assert resp.error is not None and "not found" in resp.error.lower()


# ---------------------------------------------------------------------------
# delete_backup
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_delete_backup_exists(
    mock_storage: AsyncMock,
    backup_service: BackupService,
) -> None:
    mock_storage.get_info.return_value = BackupInfo(
        backup_id="b1",
        timestamp=datetime(2025, 1, 1, tzinfo=timezone.utc),
        size_bytes=100,
    )
    resp = await backup_service.delete_backup("b1")
    assert resp.status == "deleted"
    mock_storage.delete.assert_awaited_once_with("b1")


@pytest.mark.asyncio
async def test_delete_backup_not_found(
    mock_storage: AsyncMock,
    backup_service: BackupService,
) -> None:
    mock_storage.get_info.return_value = None
    resp = await backup_service.delete_backup("no-such")
    assert resp.status == "failed"
    assert resp.error is not None
    mock_storage.delete.assert_not_awaited()


# ---------------------------------------------------------------------------
# restore_backup
# ---------------------------------------------------------------------------


def _make_archive_bytes(
    entries: list[dict],
    secrets: dict | None = None,
    generations: dict | None = None,
) -> bytes:
    """Build a real archive for restore tests."""
    return create_backup_archive(
        deployments=entries,
        secrets=secrets or {},
        namespace="default",
        timestamp="2025-01-01T00:00:00Z",
        generations=generations,
        allow_plaintext_secrets=True,
    )


@pytest.mark.asyncio
async def test_restore_skip_existing(
    mock_storage: AsyncMock,
    backup_service: BackupService,
    mock_k8s: MagicMock,
    mock_settings: MagicMock,
) -> None:
    dep = make_deployment("app1")
    mock_storage.download.return_value = _make_archive_bytes([dep])
    mock_k8s.get_deployment_crd_raw = AsyncMock(return_value=make_raw_crd("app1"))

    req = RestoreRequest(backup_id="b1", conflict_mode="skip")
    with patch(K8S, mock_k8s), patch(SETTINGS, mock_settings):
        resp = await backup_service.restore_backup(req)

    assert resp.status == "completed"
    assert resp.results is not None
    assert resp.results[0].action == "skipped"
    mock_k8s.apply_deployment_crd.assert_not_awaited()


@pytest.mark.asyncio
async def test_restore_overwrite_always(
    mock_storage: AsyncMock,
    backup_service: BackupService,
    mock_k8s: MagicMock,
    mock_settings: MagicMock,
) -> None:
    dep = make_deployment("app1")
    mock_storage.download.return_value = _make_archive_bytes([dep])
    mock_k8s.get_deployment_crd_raw = AsyncMock(return_value=make_raw_crd("app1"))

    req = RestoreRequest(backup_id="b1", conflict_mode="overwrite-always")
    with patch(K8S, mock_k8s), patch(SETTINGS, mock_settings):
        resp = await backup_service.restore_backup(req)

    assert resp.status == "completed"
    assert resp.results is not None
    assert resp.results[0].action == "updated"
    mock_k8s.apply_deployment_crd.assert_awaited_once()


@pytest.mark.asyncio
async def test_restore_overwrite_if_newer_skips_when_cluster_newer(
    mock_storage: AsyncMock,
    backup_service: BackupService,
    mock_k8s: MagicMock,
    mock_settings: MagicMock,
) -> None:
    dep = make_deployment("app1")
    # Backup has generation 2, cluster has generation 5 (newer)
    mock_storage.download.return_value = _make_archive_bytes(
        [dep], generations={"app1": 2}
    )
    mock_k8s.get_deployment_crd_raw = AsyncMock(
        return_value=make_raw_crd("app1", generation=5)
    )

    req = RestoreRequest(backup_id="b1", conflict_mode="overwrite-if-newer")
    with patch(K8S, mock_k8s), patch(SETTINGS, mock_settings):
        resp = await backup_service.restore_backup(req)

    assert resp.status == "completed"
    assert resp.results is not None
    assert resp.results[0].action == "skipped"
    mock_k8s.apply_deployment_crd.assert_not_awaited()


@pytest.mark.asyncio
async def test_restore_overwrite_if_newer_overwrites_when_backup_newer(
    mock_storage: AsyncMock,
    backup_service: BackupService,
    mock_k8s: MagicMock,
    mock_settings: MagicMock,
) -> None:
    dep = make_deployment("app1")
    # Backup has generation 5, cluster has generation 2 (older)
    mock_storage.download.return_value = _make_archive_bytes(
        [dep], generations={"app1": 5}
    )
    mock_k8s.get_deployment_crd_raw = AsyncMock(
        return_value=make_raw_crd("app1", generation=2)
    )

    req = RestoreRequest(backup_id="b1", conflict_mode="overwrite-if-newer")
    with patch(K8S, mock_k8s), patch(SETTINGS, mock_settings):
        resp = await backup_service.restore_backup(req)

    assert resp.status == "completed"
    assert resp.results is not None
    assert resp.results[0].action == "updated"
    mock_k8s.apply_deployment_crd.assert_awaited_once()


@pytest.mark.asyncio
async def test_restore_project_mismatch(
    mock_storage: AsyncMock,
    backup_service: BackupService,
    mock_k8s: MagicMock,
    mock_settings: MagicMock,
) -> None:
    dep = make_deployment("app1", project_id="proj-A")
    mock_storage.download.return_value = _make_archive_bytes([dep])
    mock_k8s.get_deployment_crd_raw = AsyncMock(
        return_value=make_raw_crd("app1", project_id="proj-B")
    )

    req = RestoreRequest(backup_id="b1", conflict_mode="overwrite-always")
    with patch(K8S, mock_k8s), patch(SETTINGS, mock_settings):
        resp = await backup_service.restore_backup(req)

    assert resp.status == "completed"
    assert resp.results is not None
    assert resp.results[0].action == "failed"
    assert "Project mismatch" in (resp.results[0].error or "")


@pytest.mark.asyncio
async def test_restore_create_new(
    mock_storage: AsyncMock,
    backup_service: BackupService,
    mock_k8s: MagicMock,
    mock_settings: MagicMock,
) -> None:
    dep = make_deployment("app1")
    mock_storage.download.return_value = _make_archive_bytes([dep])
    mock_k8s.get_deployment_crd_raw = AsyncMock(return_value=None)

    req = RestoreRequest(backup_id="b1")
    with patch(K8S, mock_k8s), patch(SETTINGS, mock_settings):
        resp = await backup_service.restore_backup(req)

    assert resp.status == "completed"
    assert resp.results is not None
    assert resp.results[0].action == "created"
    mock_k8s.apply_deployment_crd.assert_awaited_once()


@pytest.mark.asyncio
async def test_restore_with_secrets(
    mock_storage: AsyncMock,
    backup_service: BackupService,
    mock_k8s: MagicMock,
    mock_settings: MagicMock,
) -> None:
    dep = make_deployment("app1")
    mock_storage.download.return_value = _make_archive_bytes(
        [dep], secrets={"app1": {"KEY": "val"}}
    )
    mock_k8s.get_deployment_crd_raw = AsyncMock(return_value=None)

    req = RestoreRequest(backup_id="b1")
    with patch(K8S, mock_k8s), patch(SETTINGS, mock_settings):
        resp = await backup_service.restore_backup(req)

    assert resp.status == "completed"
    mock_k8s.apply_secret.assert_awaited_once()
    mock_k8s.apply_deployment_crd.assert_awaited_once()


@pytest.mark.asyncio
async def test_restore_reads_archive_off_the_event_loop(
    mock_storage: AsyncMock,
    backup_service: BackupService,
    mock_k8s: MagicMock,
    mock_settings: MagicMock,
) -> None:
    mock_storage.download.return_value = _make_archive_bytes([make_deployment("app1")])
    reader_threads: list[threading.Thread] = []

    def read(data: bytes, encryption_password: str | None) -> BackupContents:
        reader_threads.append(threading.current_thread())
        return read_backup_archive(data, encryption_password)

    with (
        patch(K8S, mock_k8s),
        patch(SETTINGS, mock_settings),
        patch(READ_ARCHIVE, read),
    ):
        resp = await backup_service.restore_backup(RestoreRequest(backup_id="b1"))

    assert resp.status == "completed"
    assert len(reader_threads) == 1
    assert reader_threads[0] is not threading.current_thread()


@pytest.mark.asyncio
async def test_restore_during_a_backup(
    mock_storage: AsyncMock,
    backup_service: BackupService,
    mock_k8s: MagicMock,
    mock_settings: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ITERATIONS, 1_000)
    mock_settings.backup_encryption_password = "pw"
    mock_storage.download.return_value = create_backup_archive(
        deployments=[make_deployment("restored")],
        secrets={"restored": {"API_KEY": "from-backup"}},
        namespace="default",
        timestamp="2025-01-01T00:00:00Z",
        encryption_password="pw",
    )
    mock_k8s.get_all_deployment_crds = AsyncMock(return_value=[make_raw_crd("live")])
    mock_k8s.get_secret_data = AsyncMock(return_value={"API_KEY": "from-cluster"})

    with (
        patch(K8S, mock_k8s),
        patch(SETTINGS, mock_settings),
        _archive_work_overlaps(),
    ):
        backup, restore = await asyncio.gather(
            backup_service.create_backup(),
            backup_service.restore_backup(RestoreRequest(backup_id="b1")),
        )

    assert (backup.status, restore.status) == ("completed", "completed")
    mock_k8s.apply_secret.assert_awaited_once_with(
        "restored-secrets", {"API_KEY": "from-backup"}
    )
    mock_k8s.apply_deployment_crd.assert_awaited_once_with(make_deployment("restored"))
    assert _secrets_by_deployment(mock_storage.upload.await_args.args[1]) == {
        "live": {"API_KEY": "from-cluster"}
    }


@pytest.mark.asyncio
async def test_restore_with_deletions(
    mock_storage: AsyncMock,
    backup_service: BackupService,
    mock_k8s: MagicMock,
    mock_settings: MagicMock,
) -> None:
    dep = make_deployment("app1")
    mock_storage.download.return_value = _make_archive_bytes([dep])
    mock_k8s.get_deployment_crd_raw = AsyncMock(return_value=None)
    # Cluster has app1 + app2, backup only has app1
    mock_k8s.get_all_deployment_crds = AsyncMock(
        return_value=[make_raw_crd("app1"), make_raw_crd("app2")]
    )

    req = RestoreRequest(backup_id="b1", include_deletions=True)
    with patch(K8S, mock_k8s), patch(SETTINGS, mock_settings):
        resp = await backup_service.restore_backup(req)

    assert resp.status == "completed"
    assert resp.results is not None
    actions = {r.name: r.action for r in resp.results}
    assert actions["app1"] == "created"
    assert actions["app2"] == "deleted"


@pytest.mark.asyncio
async def test_restore_empty_backup_with_deletions_refused(
    mock_storage: AsyncMock,
    backup_service: BackupService,
    mock_k8s: MagicMock,
    mock_settings: MagicMock,
) -> None:
    mock_storage.download.return_value = _make_archive_bytes([])

    req = RestoreRequest(backup_id="b1", include_deletions=True)
    with patch(K8S, mock_k8s), patch(SETTINGS, mock_settings):
        resp = await backup_service.restore_backup(req)

    assert resp.status == "failed"
    assert resp.error is not None and "zero entries" in resp.error.lower()
