"""
Tests for dap-cli against a Python/debugpy-style DAP adapter.

Structure:
- Tests marked @pytest.mark.live require a real debugpy process.
  Run with: pytest -m live --vcr-record=all
- All other tests use the DAPStubServer and run offline.

VCR cassette directory: tests/cassettes/python/
When --vcr-record=all is used against a live debugpy, cassettes are
written and subsequent runs replay without a live process.
"""
from __future__ import annotations

import json
import asyncio
from pathlib import Path

import pytest

from dap_cli.session import DAPSession
from dap_cli.cli import cli
from click.testing import CliRunner

from .conftest import DAPStubServer

FIXTURES = Path(__file__).parent / "fixtures"


# ------------------------------------------------------------------ #
# Session-level tests (asyncio, stub)
# ------------------------------------------------------------------ #

async def test_attach_gets_stopped_event(stub_python: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_python.actual_port) as s:
        await s.attach_and_configure()
        ev, output = await s.wait_for_stop()
        body = getattr(ev, "body", None)
        assert body is not None
        assert (body.get("reason") if isinstance(body, dict) else getattr(body, "reason", None)) == "breakpoint"
        assert (body.get("threadId") if isinstance(body, dict) else getattr(body, "threadId", None)) == 1


async def test_attach_with_breakpoint(stub_python: DAPStubServer):
    bps = [(str(FIXTURES / "target.py"), 11)]
    async with DAPSession("127.0.0.1", stub_python.actual_port) as s:
        await s.attach_and_configure(bps)
        ev, _ = await s.wait_for_stop()
        body = getattr(ev, "body", None)
        assert (body.get("reason") if isinstance(body, dict) else getattr(body, "reason", None)) == "breakpoint"


async def test_get_location(stub_python: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_python.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        file, line, frame_id = await s.get_location(thread_id=1)
        assert file == "/fake/target.py"
        assert line == 11
        assert isinstance(frame_id, int)


async def test_get_threads(stub_python: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_python.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        threads = await s.get_threads()
        assert len(threads) >= 1
        assert threads[0]["id"] == 1
        assert "name" in threads[0]


async def test_get_stack(stub_python: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_python.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        frames = await s.get_stack(thread_id=1)
        assert len(frames) >= 1
        top = frames[0]
        assert "id" in top
        assert "name" in top
        assert "file" in top
        assert "line" in top


async def test_get_variables(stub_python: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_python.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        _, _, frame_id = await s.get_location(1)
        variables = await s.get_variables(frame_id)
        assert isinstance(variables, list)
        names = [v["name"] for v in variables]
        assert "x" in names
        assert "y" in names


async def test_evaluate(stub_python: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_python.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        _, _, frame_id = await s.get_location(1)
        result = await s.evaluate("x + y", frame_id)
        assert result is not None


async def test_step_over(stub_python: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_python.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        ev, _ = await s.step_over(thread_id=1)
        body = getattr(ev, "body", None)
        assert (body.get("reason") if isinstance(body, dict) else getattr(body, "reason", None)) == "step"


async def test_step_in(stub_python: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_python.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        ev, _ = await s.step_in(thread_id=1)
        body = getattr(ev, "body", None)
        assert (body.get("reason") if isinstance(body, dict) else getattr(body, "reason", None)) == "step"


async def test_step_out(stub_python: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_python.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        ev, _ = await s.step_out(thread_id=1)
        body = getattr(ev, "body", None)
        assert (body.get("reason") if isinstance(body, dict) else getattr(body, "reason", None)) == "step"


async def test_continue(stub_python: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_python.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        ev, output = await s.continue_execution(thread_id=1)
        # stub hits another breakpoint
        body = getattr(ev, "body", None)
        assert (body.get("reason") if isinstance(body, dict) else getattr(body, "reason", None)) in ("breakpoint", "step")


async def test_location_advances_after_step(stub_python: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_python.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        _, line0, _ = await s.get_location(1)
        await s.step_over(thread_id=1)
        _, line1, _ = await s.get_location(1)
        assert line1 > line0


# ------------------------------------------------------------------ #
# CLI tests (Click runner, stub)
# ------------------------------------------------------------------ #

def test_cli_attach_json(stub_python: DAPStubServer, daemon):
    runner = CliRunner()
    result = runner.invoke(cli, [
        "attach",
        "--host", "127.0.0.1",
        "--port", str(stub_python.actual_port),
    ])
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert data["stopped"] is True
    assert "threadId" in data
    assert "file" in data
    assert "line" in data
    assert "frameId" in data


def test_cli_variables(stub_python: DAPStubServer, daemon):
    runner = CliRunner()
    # First attach to get thread/frame
    r = runner.invoke(cli, [
        "attach", "--host", "127.0.0.1", "--port", str(stub_python.actual_port),
    ])
    assert r.exit_code == 0, r.output
    first = json.loads(r.output)
    thread_id = first["threadId"]
    frame_id = first["frameId"]

    # Use the same stub for variables call (daemon caches sessions)
    r2 = runner.invoke(cli, [
        "variables",
        "--host", "127.0.0.1",
        "--port", str(stub_python.actual_port),
        "--thread", str(thread_id),
        "--frame", str(frame_id),
    ])
    assert r2.exit_code == 0, r2.output
    data2 = json.loads(r2.output)
    assert "variables" in data2
    names = [v["name"] for v in data2["variables"]]
    assert "x" in names


def test_cli_step_over(stub_python: DAPStubServer, daemon):
    runner = CliRunner()
    # First attach to initialize the session
    runner.invoke(cli, [
        "attach",
        "--host", "127.0.0.1",
        "--port", str(stub_python.actual_port),
    ])
    # Now step-over on the same session
    result = runner.invoke(cli, [
        "step-over",
        "--host", "127.0.0.1",
        "--port", str(stub_python.actual_port),
        "--thread", "1",
    ])
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert data["stopped"] is True
    assert data["reason"] == "step"


def test_cli_evaluate(stub_python: DAPStubServer, daemon):
    runner = CliRunner()
    result = runner.invoke(cli, [
        "evaluate",
        "--host", "127.0.0.1",
        "--port", str(stub_python.actual_port),
        "--thread", "1",
        "--frame", "100",
        "x + y",
    ])
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert "result" in data
    assert data["expression"] == "x + y"


def test_cli_threads(stub_python: DAPStubServer, daemon):
    runner = CliRunner()
    result = runner.invoke(cli, [
        "threads",
        "--host", "127.0.0.1",
        "--port", str(stub_python.actual_port),
    ])
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert "threads" in data
    assert len(data["threads"]) >= 1


def test_cli_stack(stub_python: DAPStubServer, daemon):
    runner = CliRunner()
    result = runner.invoke(cli, [
        "stack",
        "--host", "127.0.0.1",
        "--port", str(stub_python.actual_port),
        "--thread", "1",
    ])
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert "stack" in data
    assert len(data["stack"]) >= 1


def test_cli_connection_refused():
    runner = CliRunner()
    result = runner.invoke(cli, [
        "attach",
        "--host", "127.0.0.1",
        "--port", "19999",  # nothing listening
    ])
    assert result.exit_code != 0
    # The last line is the JSON error; daemon start warning may precede it
    json_line = result.output.strip().splitlines()[-1]
    data = json.loads(json_line)
    assert "error" in data


# ------------------------------------------------------------------ #
# Live tests (require debugpy running, used to record VCR cassettes)
# ------------------------------------------------------------------ #

@pytest.mark.live_debugpy
async def test_live_python_attach_and_step(debugpy_server: int):
    """
    Requires a live debugpy instance, which is started automatically by the
    ``debugpy_server`` fixture on a random free port running
    ``tests/fixtures/target.py``.

    Run with:
        pytest -m live_debugpy tests/test_python.py::test_live_python_attach_and_step
    """
    port = debugpy_server
    async with DAPSession("127.0.0.1", port, timeout=15) as s:
        await s.attach_and_configure(
            breakpoints=[(str(FIXTURES / "target.py"), 11)]
        )
        ev, output = await s.wait_for_stop()
        body = getattr(ev, "body", None) or {}
        assert (body.get("reason") if isinstance(body, dict) else body.reason) == "breakpoint"
        thread_id = body.get("threadId") if isinstance(body, dict) else body.threadId
        file, line, frame_id = await s.get_location(thread_id)
        assert "target.py" in file
        assert line == 11

        variables = await s.get_variables(frame_id)
        names = [v["name"] for v in variables]
        assert "x" in names

        ev2, _ = await s.step_over(thread_id)
        body2 = getattr(ev2, "body", None) or {}
        thread_id2 = body2.get("threadId") if isinstance(body2, dict) else body2.threadId
        _, line2, _ = await s.get_location(thread_id2)
        assert line2 == 12
