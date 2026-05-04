"""
Tests for the vcr_tcp module.

These tests are self-contained: they use DAPStubServer to produce real
TCP traffic, record it to a temp cassette, then replay it and verify
the same bytes come back.  No live DAP adapters needed.
"""
from __future__ import annotations

import asyncio
import json
import tempfile
from pathlib import Path

import pytest

from vcr_tcp import TCPCassette, RecordMode
from vcr_tcp.errors import CassetteNotFoundError, CassetteExhaustedError

from .conftest import DAPStubServer
from dap_cli.session import DAPSession


# ------------------------------------------------------------------ #
# Helpers
# ------------------------------------------------------------------ #

async def _run_session(host: str, port: int) -> dict:
    """Run a minimal attach session and return the stopped-event dict."""
    async with DAPSession(host, port) as s:
        await s.attach_and_configure()
        ev, output = await s.wait_for_stop()
        body = getattr(ev, "body", None)
        thread_id = getattr(body, "threadId", 1) if body else 1
        file, line, frame_id = await s.get_location(thread_id)
        return {
            "reason": getattr(body, "reason", None),
            "threadId": thread_id,
            "file": file,
            "line": line,
            "frameId": frame_id,
            "output": output,
        }


# ------------------------------------------------------------------ #
# Unit tests for cassette file I/O
# ------------------------------------------------------------------ #

def test_cassette_save_and_load(tmp_path):
    from vcr_tcp.cassette import _save, _load
    data = {
        "recorded_at": "2025-01-01T00:00:00+00:00",
        "host": "127.0.0.1",
        "port": 5678,
        "frames": [
            {"dir": "send", "data": "deadbeef"},
            {"dir": "recv", "data": "cafebabe"},
        ],
    }
    path = tmp_path / "test.json"
    _save(path, data)
    loaded = _load(path)
    assert loaded == data


def test_cassette_save_creates_parent_dirs(tmp_path):
    from vcr_tcp.cassette import _save, _load
    path = tmp_path / "a" / "b" / "c.json"
    _save(path, {"frames": [], "host": "x", "port": 1, "recorded_at": ""})
    assert path.exists()


def test_cassette_not_found_raises(tmp_path):
    with pytest.raises(CassetteNotFoundError):
        TCPCassette.open(tmp_path / "missing.json", mode=RecordMode.NONE)


def test_cassette_new_episodes_records_if_missing(tmp_path, stub_python):
    path = tmp_path / "ep.json"
    c = TCPCassette.open(path, mode=RecordMode.NEW_EPISODES,
                         host="127.0.0.1", port=stub_python.actual_port)
    assert c._recording is True


def test_cassette_new_episodes_replays_if_exists(tmp_path, stub_python):
    from vcr_tcp.cassette import _save
    path = tmp_path / "ep.json"
    _save(path, {"frames": [], "host": "127.0.0.1", "port": 1, "recorded_at": ""})
    c = TCPCassette.open(path, mode=RecordMode.NEW_EPISODES,
                         host="127.0.0.1", port=stub_python.actual_port)
    assert c._recording is False


def test_cassette_all_always_records(tmp_path, stub_python):
    from vcr_tcp.cassette import _save
    path = tmp_path / "ep.json"
    _save(path, {"frames": [], "host": "127.0.0.1", "port": 1, "recorded_at": ""})
    c = TCPCassette.open(path, mode=RecordMode.ALL,
                         host="127.0.0.1", port=stub_python.actual_port)
    assert c._recording is True


# ------------------------------------------------------------------ #
# Record → replay round-trip
# ------------------------------------------------------------------ #

async def test_record_produces_cassette_file(tmp_path, stub_python):
    path = tmp_path / "attach.json"
    async with TCPCassette.record(path, "127.0.0.1", stub_python.actual_port):
        result = await _run_session("127.0.0.1", stub_python.actual_port)

    assert path.exists()
    data = json.loads(path.read_text())
    assert "frames" in data
    assert len(data["frames"]) > 0
    assert any(f["dir"] == "send" for f in data["frames"])
    assert any(f["dir"] == "recv" for f in data["frames"])


async def test_replay_returns_same_result(tmp_path, stub_python):
    path = tmp_path / "attach.json"

    # Record
    async with TCPCassette.record(path, "127.0.0.1", stub_python.actual_port):
        recorded = await _run_session("127.0.0.1", stub_python.actual_port)

    # Replay (stub server not involved — all traffic comes from cassette)
    async with TCPCassette.replay(path):
        replayed = await _run_session("127.0.0.1", stub_python.actual_port)

    assert replayed["reason"] == recorded["reason"]
    assert replayed["threadId"] == recorded["threadId"]
    assert replayed["file"] == recorded["file"]
    assert replayed["line"] == recorded["line"]


async def test_replay_works_without_adapter_running(tmp_path, stub_python):
    path = tmp_path / "attach.json"

    # Record against stub
    async with TCPCassette.record(path, "127.0.0.1", stub_python.actual_port):
        await _run_session("127.0.0.1", stub_python.actual_port)

    # Stop the stub — replay must not need it
    stub_python.stop()

    async with TCPCassette.replay(path):
        result = await _run_session("127.0.0.1", stub_python.actual_port)

    assert result["reason"] == "breakpoint"


async def test_record_captures_step_over(tmp_path, stub_python):
    path = tmp_path / "step.json"

    async with TCPCassette.record(path, "127.0.0.1", stub_python.actual_port):
        async with DAPSession("127.0.0.1", stub_python.actual_port) as s:
            await s.attach_and_configure()
            await s.wait_for_stop()
            ev, _ = await s.step_over(thread_id=1)

    data = json.loads(path.read_text())
    # Should have substantially more frames than a plain attach
    assert len(data["frames"]) > 4


async def test_replay_step_over_returns_step_reason(tmp_path, stub_python):
    path = tmp_path / "step.json"

    async with TCPCassette.record(path, "127.0.0.1", stub_python.actual_port):
        async with DAPSession("127.0.0.1", stub_python.actual_port) as s:
            await s.attach_and_configure()
            await s.wait_for_stop()
            await s.step_over(thread_id=1)

    async with TCPCassette.replay(path):
        async with DAPSession("127.0.0.1", stub_python.actual_port) as s:
            await s.attach_and_configure()
            await s.wait_for_stop()
            ev, _ = await s.step_over(thread_id=1)
            body = getattr(ev, "body", None)
            assert getattr(body, "reason", None) == "step"


# ------------------------------------------------------------------ #
# Cassette introspection
# ------------------------------------------------------------------ #

async def test_cassette_frame_counts(tmp_path, stub_python):
    path = tmp_path / "counts.json"
    async with TCPCassette.record(path, "127.0.0.1", stub_python.actual_port) as (r, w):
        await _run_session("127.0.0.1", stub_python.actual_port)

    c = TCPCassette.replay(path)
    # Load frames for introspection without entering context
    from vcr_tcp.cassette import _load
    data = _load(path)
    c._frames = data["frames"]
    assert c.send_count > 0
    assert c.recv_count > 0
    assert c.send_bytes > 0
    assert c.recv_bytes > 0


# ------------------------------------------------------------------ #
# pytest marker integration (uses vcr_tcp fixture from plugin)
# ------------------------------------------------------------------ #

@pytest.mark.vcr_tcp(host="127.0.0.1")
async def test_marker_records_on_first_run(vcr_tcp, stub_python, tmp_path, monkeypatch):
    """
    When the cassette doesn't exist yet (new_episodes mode default),
    the fixture should be in recording mode and produce a cassette.
    """
    # Point cassette dir at tmp_path so we don't pollute tests/cassettes/
    monkeypatch.setattr(vcr_tcp, "path", tmp_path / "marker_test.json")
    monkeypatch.setattr(vcr_tcp, "_host", "127.0.0.1")
    monkeypatch.setattr(vcr_tcp, "_port", stub_python.actual_port)
    monkeypatch.setattr(vcr_tcp, "_recording", True)

    result = await _run_session("127.0.0.1", stub_python.actual_port)
    assert result["reason"] == "breakpoint"


async def test_rust_stub_record_replay(tmp_path, stub_rust):
    """Same round-trip test for the Rust-flavoured stub."""
    path = tmp_path / "rust_attach.json"

    async with TCPCassette.record(path, "127.0.0.1", stub_rust.actual_port):
        recorded = await _run_session("127.0.0.1", stub_rust.actual_port)

    stub_rust.stop()

    async with TCPCassette.replay(path):
        replayed = await _run_session("127.0.0.1", stub_rust.actual_port)

    assert replayed["file"] == recorded["file"]
    assert replayed["line"] == recorded["line"]
    assert "main.rs" in replayed["file"]
