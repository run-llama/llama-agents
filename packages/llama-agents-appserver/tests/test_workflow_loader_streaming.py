# SPDX-License-Identifier: MIT
# Copyright (c) 2026 LlamaIndex Inc.
from __future__ import annotations

import io
import subprocess
import time
from pathlib import Path

import pytest
from llama_agents.appserver.process_utils import (
    _use_color,
    run_process,
    spawn_process,
)
from llama_agents.appserver.workflow_loader import (
    inject_appserver_into_target,
)
from llama_agents.core.deployment_config import DeploymentConfig


@pytest.fixture(autouse=True)
def _no_color(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FORCE_COLOR", raising=False)
    _use_color.cache_clear()


class _FakePopen:
    def __init__(
        self,
        text: str,
        ret: int = 0,
        *,
        interrupt_wait: bool = False,
        terminate_exits: bool = True,
    ) -> None:
        self.stdout = io.StringIO(text)
        self.stderr = io.StringIO("")
        self._ret = ret
        self._running = True
        self._interrupt_wait = interrupt_wait
        self._terminate_exits = terminate_exits
        self.terminated = False
        self.killed = False
        self.wait_timeouts: list[float | None] = []

    def poll(self) -> int | None:
        return None if self._running else self._ret

    def terminate(self) -> None:
        self.terminated = True
        if self._terminate_exits:
            self._running = False
            self._ret = -15

    def kill(self) -> None:
        self.killed = True
        self._running = False
        self._ret = -9

    def wait(self, timeout: float | None = None) -> int:
        self.wait_timeouts.append(timeout)
        if self._interrupt_wait and timeout is None:
            self._interrupt_wait = False
            raise KeyboardInterrupt
        if self._running and timeout is not None:
            raise subprocess.TimeoutExpired("cmd", timeout)
        self._running = False
        return self._ret


class _JoinAfterExit:
    def __init__(self, process: _FakePopen, *, fail_start: bool = False) -> None:
        self.process = process
        self.fail_start = fail_start
        self.joined = False

    def start(self) -> None:
        if self.fail_start:
            raise RuntimeError("thread start failed")

    def join(self) -> None:
        assert self.process.poll() is not None
        self.joined = True


def test_run_process_stops_and_reaps_child_if_command_logging_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    process = _FakePopen("", terminate_exits=False)

    def fake_popen(*args: object, **kwargs: object) -> _FakePopen:
        return process

    monkeypatch.setattr("subprocess.Popen", fake_popen)

    def fail_logging(*args: object, **kwargs: object) -> None:
        raise RuntimeError("logging failed")

    monkeypatch.setattr(
        "llama_agents.appserver.process_utils._log_command", fail_logging
    )

    with pytest.raises(RuntimeError, match="logging failed"):
        run_process(["echo"], use_tty=False)

    assert process.terminated
    assert process.killed
    assert process.poll() is not None
    assert process.wait_timeouts == [1.0, None]
    assert process.stdout.closed
    assert process.stderr.closed


def test_run_process_stops_child_before_joining_stream_threads_on_interrupt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    process = _FakePopen("", interrupt_wait=True)
    thread = _JoinAfterExit(process)

    def fake_popen(*args: object, **kwargs: object) -> _FakePopen:
        return process

    def fake_start_stream_threads(
        sources: object,
        transform: object,
        *,
        threads: list[_JoinAfterExit] | None = None,
    ) -> list[_JoinAfterExit]:
        if threads is None:
            return [thread]
        threads.append(thread)
        return threads

    monkeypatch.setattr("subprocess.Popen", fake_popen)
    monkeypatch.setattr(
        "llama_agents.appserver.process_utils._start_stream_threads",
        fake_start_stream_threads,
    )

    with pytest.raises(KeyboardInterrupt):
        run_process(["echo"], use_tty=False)

    assert process.terminated
    assert not process.killed
    assert process.poll() is not None
    assert thread.joined
    assert process.wait_timeouts == [None, 1.0]


def test_run_process_stops_child_before_joining_partially_started_stream_threads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    process = _FakePopen("")
    first_thread = _JoinAfterExit(process)
    failing_thread = _JoinAfterExit(process, fail_start=True)
    threads = iter((first_thread, failing_thread))

    def fake_popen(*args: object, **kwargs: object) -> _FakePopen:
        return process

    def fake_thread(*args: object, **kwargs: object) -> _JoinAfterExit:
        return next(threads)

    monkeypatch.setattr("subprocess.Popen", fake_popen)
    monkeypatch.setattr(
        "llama_agents.appserver.process_utils.threading.Thread", fake_thread
    )

    with pytest.raises(RuntimeError, match="thread start failed"):
        run_process(["echo"], use_tty=False)

    assert process.terminated
    assert first_thread.joined
    assert not process.stdout.closed
    assert not process.stderr.closed


def test_run_process_success_and_failure(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # success path
    monkeypatch.setattr(
        "subprocess.Popen",
        lambda *a, **k: _FakePopen("line1\nline2\n", ret=0),
    )
    run_process(["echo"], prefix="[x]")
    out = capsys.readouterr().out
    assert "[x] line1" in out and "[x] line2" in out

    # failure path raises
    monkeypatch.setattr(
        "subprocess.Popen",
        lambda *a, **k: _FakePopen("oops\n", ret=5),
    )
    with pytest.raises(subprocess.CalledProcessError):
        run_process(["false"], prefix="[x]")


def test_spawn_process_streams_in_background(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # Provide a short output that will be consumed by the background thread
    monkeypatch.setattr(
        "subprocess.Popen",
        lambda *a, **k: _FakePopen("a\nb\n", ret=0),
    )
    spawn_process(["cmd"], prefix="[p]", color_code="35")
    # Give the background thread a moment to flush
    time.sleep(0.05)
    out = capsys.readouterr().out
    assert "[p] a" in out and "[p] b" in out


def test_install_python_dependencies_calls_when_target_found(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    calls: dict[str, int] = {"ensure": 0, "install": 0}
    monkeypatch.setattr(
        "llama_agents.appserver.workflow_loader._ensure_uv_available",
        lambda: calls.__setitem__("ensure", calls["ensure"] + 1),
    )
    monkeypatch.setattr(
        "llama_agents.appserver.workflow_loader._install_and_add_appserver_if_missing",
        lambda *a, **k: calls.__setitem__("install", calls["install"] + 1),
    )

    cfg = DeploymentConfig(name="n", workflows={})
    inject_appserver_into_target(cfg, tmp_path)
    assert calls == {"ensure": 1, "install": 1}
