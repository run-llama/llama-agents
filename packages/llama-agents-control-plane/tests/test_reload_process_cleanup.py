from __future__ import annotations

import asyncio
import importlib
import os
import signal
import subprocess
import sys
import time

import pytest

cp_main = importlib.import_module("llama_agents.control_plane.main")

pytestmark = pytest.mark.skipif(
    sys.platform == "win32", reason="process groups are POSIX-only"
)

# A stand-in for `uvicorn --reload`: a supervisor that spawns a worker and
# ignores SIGTERM itself only if asked. The worker sleeps.
SUPERVISOR = """
import signal, subprocess, sys, time
worker = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(300)"])
print(worker.pid, flush=True)
time.sleep(300)
"""


def _spawn_supervisor() -> tuple[subprocess.Popen, int]:
    proc = subprocess.Popen(
        [sys.executable, "-c", SUPERVISOR],
        stdout=subprocess.PIPE,
        start_new_session=True,
        text=True,
    )
    assert proc.stdout is not None
    worker_pid = int(proc.stdout.readline().strip())
    return proc, worker_pid


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    # Zombie processes are dead for our purposes.
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().split(")")[-1].split()[0] != "Z"
    except FileNotFoundError:
        return False


def _wait_dead(pid: int, timeout: float = 5.0) -> bool:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if not _alive(pid):
            return True
        time.sleep(0.05)
    return not _alive(pid)


def test_stop_process_trees_kills_supervisor_and_worker() -> None:
    proc, worker_pid = _spawn_supervisor()
    try:
        asyncio.run(cp_main._stop_process_trees([proc], grace_period=5.0))
        assert proc.poll() is not None
        assert _wait_dead(worker_pid)
    finally:
        for pid in (proc.pid, worker_pid):
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


def test_reload_cancellation_stops_both_servers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spawned: list[tuple[subprocess.Popen, int]] = []

    def fake_spawn(**kwargs: object) -> subprocess.Popen:
        proc, worker_pid = _spawn_supervisor()
        spawned.append((proc, worker_pid))
        return proc

    monkeypatch.setattr(cp_main, "run_server_subprocess", fake_spawn)

    async def scenario() -> None:
        task = asyncio.create_task(cp_main.run_servers(reload=True))
        while len(spawned) < 2:
            await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    try:
        asyncio.run(scenario())
        assert len(spawned) == 2
        for proc, worker_pid in spawned:
            assert proc.poll() is not None
            assert _wait_dead(worker_pid)
    finally:
        for proc, worker_pid in spawned:
            for pid in (proc.pid, worker_pid):
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass


def test_reload_stops_other_server_when_one_exits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spawned: list[tuple[subprocess.Popen, int]] = []

    def fake_spawn(**kwargs: object) -> subprocess.Popen:
        proc, worker_pid = _spawn_supervisor()
        spawned.append((proc, worker_pid))
        return proc

    monkeypatch.setattr(cp_main, "run_server_subprocess", fake_spawn)

    async def scenario() -> None:
        task = asyncio.create_task(cp_main.run_servers(reload=True))
        while len(spawned) < 2:
            await asyncio.sleep(0.05)
        # Simulate the build API crashing.
        os.killpg(spawned[1][0].pid, signal.SIGKILL)
        await asyncio.wait_for(task, timeout=15)

    try:
        asyncio.run(scenario())
        for proc, worker_pid in spawned:
            assert proc.poll() is not None
            assert _wait_dead(worker_pid)
    finally:
        for proc, worker_pid in spawned:
            for pid in (proc.pid, worker_pid):
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
