"""
Tests for dap-cli against a Rust/codelldb-style DAP adapter.

codelldb exposes a DAP server on a TCP port (--port flag).
The stub simulates codelldb's response patterns, which differ slightly
from debugpy:
- Uses "launch" rather than "attach" for local binaries
- source paths are absolute paths to .rs files
- variable names are Rust identifiers

Live tests require:
    codelldb --port 5680
    # then in a second terminal, the binary must be launched via DAP launch request
    # or: rust-lldb with the DAP server flag

To record cassettes:
    pytest -m live_rust --vcr-record=all tests/test_rust.py
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from dap_cli.session import DAPSession
from dap_cli.cli import cli
from click.testing import CliRunner

from .conftest import DAPStubServer

FIXTURES = Path(__file__).parent / "fixtures"
RUST_BINARY = FIXTURES / "rust_target" / "target" / "debug" / "rust_target"


# ------------------------------------------------------------------ #
# Session-level tests (stub, Rust-flavoured responses)
# ------------------------------------------------------------------ #

async def test_rust_attach_gets_stopped(stub_rust: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_rust.actual_port) as s:
        await s.attach_and_configure()
        ev, _ = await s.wait_for_stop()
        body = getattr(ev, "body", None)
        assert (body.get("reason") if isinstance(body, dict) else getattr(body, "reason", None)) == "breakpoint"
        assert (body.get("threadId") if isinstance(body, dict) else getattr(body, "threadId", None)) == 1


async def test_rust_location(stub_rust: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_rust.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        file, line, frame_id = await s.get_location(1)
        assert "main.rs" in file
        assert line == 13
        assert isinstance(frame_id, int)


async def test_rust_variables(stub_rust: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_rust.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        _, _, frame_id = await s.get_location(1)
        variables = await s.get_variables(frame_id)
        assert isinstance(variables, list)
        names = [v["name"] for v in variables]
        assert "x" in names
        assert "y" in names


async def test_rust_step_over(stub_rust: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_rust.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        ev, _ = await s.step_over(thread_id=1)
        body = getattr(ev, "body", None)
        assert (body.get("reason") if isinstance(body, dict) else getattr(body, "reason", None)) == "step"


async def test_rust_step_in(stub_rust: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_rust.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        ev, _ = await s.step_in(thread_id=1)
        body = getattr(ev, "body", None)
        assert (body.get("reason") if isinstance(body, dict) else getattr(body, "reason", None)) == "step"


async def test_rust_evaluate(stub_rust: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_rust.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        _, _, frame_id = await s.get_location(1)
        result = await s.evaluate("x + y", frame_id)
        assert result is not None


async def test_rust_stack(stub_rust: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_rust.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        frames = await s.get_stack(1)
        assert len(frames) >= 1
        assert "main.rs" in frames[0]["file"]


async def test_rust_location_advances_after_step(stub_rust: DAPStubServer):
    async with DAPSession("127.0.0.1", stub_rust.actual_port) as s:
        await s.attach_and_configure()
        await s.wait_for_stop()
        _, line0, _ = await s.get_location(1)
        await s.step_over(thread_id=1)
        _, line1, _ = await s.get_location(1)
        assert line1 > line0


# ------------------------------------------------------------------ #
# CLI tests (Rust flavour)
# ------------------------------------------------------------------ #

def test_cli_rust_attach(stub_rust: DAPStubServer, daemon):
    runner = CliRunner()
    result = runner.invoke(cli, [
        "attach",
        "--host", "127.0.0.1",
        "--port", str(stub_rust.actual_port),
    ])
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert data["stopped"] is True
    assert "main.rs" in data["file"]
    assert data["line"] == 13


def test_cli_rust_step_over(stub_rust: DAPStubServer, daemon):
    runner = CliRunner()
    result = runner.invoke(cli, [
        "step-over",
        "--host", "127.0.0.1",
        "--port", str(stub_rust.actual_port),
        "--thread", "1",
    ])
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert data["stopped"] is True
    assert data["reason"] == "step"
    assert data["line"] == 14  # stub advances by 1


def test_cli_rust_evaluate(stub_rust: DAPStubServer, daemon):
    runner = CliRunner()
    result = runner.invoke(cli, [
        "evaluate",
        "--host", "127.0.0.1",
        "--port", str(stub_rust.actual_port),
        "--thread", "1",
        "--frame", "100",
        "x + y",
    ])
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert "result" in data


def test_cli_rust_variables(stub_rust: DAPStubServer, daemon):
    runner = CliRunner()
    result = runner.invoke(cli, [
        "variables",
        "--host", "127.0.0.1",
        "--port", str(stub_rust.actual_port),
        "--thread", "1",
        "--frame", "100",
    ])
    assert result.exit_code == 0, result.output
    data = json.loads(result.output)
    assert "variables" in data
    names = [v["name"] for v in data["variables"]]
    assert "x" in names


# ------------------------------------------------------------------ #
# Live tests (require codelldb running)
# ------------------------------------------------------------------ #

@pytest.mark.live_rust
async def test_live_rust_attach_and_step():
    """
    Requires a live codelldb instance on port 5680.

    Start codelldb manually:
        codelldb --port 5680

    Then run:
        pytest -m live_rust tests/test_rust.py::test_live_rust_attach_and_step
    """
    async with DAPSession("127.0.0.1", 5680, timeout=15) as s:
        await s.attach_and_configure(
            breakpoints=[(str(FIXTURES / "rust_target" / "src" / "main.rs"), 13)]
        )
        ev, output = await s.wait_for_stop()
        body = getattr(ev, "body", None) or {}
        assert (body.get("reason") if isinstance(body, dict) else body.reason) == "breakpoint"
        thread_id = body.get("threadId") if isinstance(body, dict) else body.threadId
        file, line, frame_id = await s.get_location(thread_id)
        assert "main.rs" in file
        assert line == 13

        variables = await s.get_variables(frame_id)
        names = [v["name"] for v in variables]
        assert "x" in names

        ev2, _ = await s.step_over(thread_id)
        body2 = getattr(ev2, "body", None) or {}
        thread_id2 = body2.get("threadId") if isinstance(body2, dict) else body2.threadId
        _, line2, _ = await s.get_location(thread_id2)
        assert line2 == 14
