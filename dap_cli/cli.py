"""
dap-cli — stateless DAP client for agentic step-debugging.

Each invocation:
  1. Opens TCP connection to the DAP adapter
  2. Performs the requested operation
  3. Prints JSON to stdout
  4. Closes connection

Exit codes: 0 = ok, 1 = error, 2 = timeout

Global options (all commands):
  --host / --port        adapter address
  --timeout              seconds to wait for events
  --thread               thread ID (from a previous stopped event)
  --frame                frame ID  (from a previous stopped event)
"""
from __future__ import annotations

import asyncio
import json
import os
import sys
from pathlib import Path
from typing import Optional

import click
import logging
from logging import getLogger

from .session import DAPSession


logger = getLogger(__name__)
logger.setLevel('DEBUG')
logging.basicConfig()


def _out(data: dict) -> None:
    click.echo(json.dumps(data, ensure_ascii=False))


def _err(msg: str, code: int = 1) -> None:
    click.echo(json.dumps({"error": msg}), err=False)
    sys.exit(code)


def _run(coro):
    try:
        return asyncio.run(coro)
    except TimeoutError as e:
        _err(f"timeout: {e}", code=2)
    except ConnectionRefusedError as e:
        _err(f"connection refused: {e}")
    except Exception as e:
        _err(str(e))


def _stopped_to_dict(ev, output: list[str], file: str, line: int, frame_id: int) -> dict:
    body = getattr(ev, "body", None) or {}
    reason = body.get("reason", "unknown") if isinstance(body, dict) else getattr(body, "reason", "unknown")
    thread_id = body.get("threadId", None) if isinstance(body, dict) else getattr(body, "threadId", None)
    return {
        "stopped": True,
        "reason": reason,
        "threadId": thread_id,
        "file": file,
        "line": line,
        "frameId": frame_id,
        "output": output,
    }


# ------------------------------------------------------------------ #
# Shared options decorator
# ------------------------------------------------------------------ #

_global_opts = [
    click.option("--host", default="127.0.0.1", show_default=True),
    click.option("--port", default=5678, show_default=True, type=int),
    click.option("--timeout", default=30.0, show_default=True, type=float),
]


def global_opts(f):
    for opt in reversed(_global_opts):
        f = opt(f)
    return f


# ------------------------------------------------------------------ #
# CLI group
# ------------------------------------------------------------------ #

@click.group()
def cli():
    """Stateless DAP client for agentic step-debugging."""


# ------------------------------------------------------------------ #
# attach — connect + set breakpoints + wait for first stop
# ------------------------------------------------------------------ #

@cli.command()
@global_opts
@click.option(
    "--breakpoint", "breakpoints",
    multiple=True,
    metavar="FILE:LINE",
    help="Set a breakpoint, e.g. src/main.py:42. Repeatable.",
)
def attach(host, port, timeout, breakpoints):
    """
    Attach to a running DAP adapter and wait for the first stop.

    Prints JSON with: stopped, reason, threadId, file, line, frameId, output.
    """
    logger.info('Starting to attach')
    parsed: list[tuple[str, int]] = []
    for bp in breakpoints:
        try:
            logger.info('Setting breakpoint: %s', bp)
            f, ln = bp.rsplit(":", 1)
            resolved_path = Path(f).resolve()
            logger.debug('resolved_path=%s', resolved_path)
            parsed.append((str(resolved_path), int(ln)))
        except ValueError:
            _err(f"invalid breakpoint format '{bp}', expected FILE:LINE")

    async def _run_attach():
        async with DAPSession(host, port, timeout) as s:
            logger.info('Attarching')
            await s.attach_and_configure(parsed)
            ev, output = await s.wait_for_stop()
            logger.info('Attached')
            body = getattr(ev, "body", None) or {}
            thread_id = body.get("threadId", 1) if isinstance(body, dict) else getattr(body, "threadId", 1)
            file, line, frame_id = await s.get_location(thread_id)
            return _stopped_to_dict(ev, output, file, line, frame_id)

    _out(_run(_run_attach()))


# ------------------------------------------------------------------ #
# step-over
# ------------------------------------------------------------------ #

@cli.command("step-over")
@global_opts
@click.option("--thread", "thread_id", required=True, type=int)
@click.option("--frame", "frame_id", required=False, type=int, default=None)
def step_over(host, port, timeout, thread_id, frame_id):
    """Step over (next). Requires --thread from previous stopped event."""

    async def _go():
        async with DAPSession(host, port, timeout) as s:
            await s.attach_and_configure()
            await s.wait_for_stop()  # consume initial stopped state
            ev, output = await s.step_over(thread_id)
            body = getattr(ev, "body", None) or {}
            tid = body.get("threadId", thread_id) if isinstance(body, dict) else getattr(body, "threadId", thread_id)
            file, line, fid = await s.get_location(tid)
            return _stopped_to_dict(ev, output, file, line, fid)

    _out(_run(_go()))


# ------------------------------------------------------------------ #
# step-in
# ------------------------------------------------------------------ #

@cli.command("step-in")
@global_opts
@click.option("--thread", "thread_id", required=True, type=int)
def step_in(host, port, timeout, thread_id):
    """Step into the next function call."""

    async def _go():
        async with DAPSession(host, port, timeout) as s:
            await s.attach_and_configure()
            await s.wait_for_stop()  # consume initial stopped state
            ev, output = await s.step_in(thread_id)
            body = getattr(ev, "body", None) or {}
            tid = body.get("threadId", thread_id) if isinstance(body, dict) else getattr(body, "threadId", thread_id)
            file, line, fid = await s.get_location(tid)
            return _stopped_to_dict(ev, output, file, line, fid)

    _out(_run(_go()))


# ------------------------------------------------------------------ #
# step-out
# ------------------------------------------------------------------ #

@cli.command("step-out")
@global_opts
@click.option("--thread", "thread_id", required=True, type=int)
def step_out(host, port, timeout, thread_id):
    """Step out of the current function."""

    async def _go():
        async with DAPSession(host, port, timeout) as s:
            await s.attach_and_configure()
            await s.wait_for_stop()  # consume initial stopped state
            ev, output = await s.step_out(thread_id)
            body = getattr(ev, "body", None) or {}
            tid = body.get("threadId", thread_id) if isinstance(body, dict) else getattr(body, "threadId", thread_id)
            file, line, fid = await s.get_location(tid)
            return _stopped_to_dict(ev, output, file, line, fid)

    _out(_run(_go()))


# ------------------------------------------------------------------ #
# continue
# ------------------------------------------------------------------ #

@cli.command("continue")
@global_opts
@click.option("--thread", "thread_id", required=True, type=int)
def continue_cmd(host, port, timeout, thread_id):
    """Continue execution until next breakpoint or termination."""

    async def _go():
        async with DAPSession(host, port, timeout) as s:
            await s.attach_and_configure()
            await s.wait_for_stop()  # consume initial stopped state
            ev, output = await s.continue_execution(thread_id)
            body = getattr(ev, "body", None) or {}
            ev_name = getattr(ev, "event", None)
            if ev_name in ("terminated", "exited"):
                code = body.get("exitCode", None) if isinstance(body, dict) else getattr(body, "exitCode", None)
                return {"stopped": False, "terminated": True, "exitCode": code, "output": output}
            tid = body.get("threadId", thread_id) if isinstance(body, dict) else getattr(body, "threadId", thread_id)
            file, line, fid = await s.get_location(tid)
            return _stopped_to_dict(ev, output, file, line, fid)

    _out(_run(_go()))


# ------------------------------------------------------------------ #
# variables
# ------------------------------------------------------------------ #

@cli.command()
@global_opts
@click.option("--thread", "thread_id", required=True, type=int)
@click.option("--frame", "frame_id", required=True, type=int)
def variables(host, port, timeout, thread_id, frame_id):
    """Get local variables for a frame. Requires --thread and --frame."""

    async def _go():
        async with DAPSession(host, port, timeout) as s:
            await s.attach_and_configure()
            vars_ = await s.get_variables(frame_id)
            return {"variables": vars_}

    _out(_run(_go()))


# ------------------------------------------------------------------ #
# evaluate
# ------------------------------------------------------------------ #

@cli.command()
@global_opts
@click.option("--thread", "thread_id", required=True, type=int)
@click.option("--frame", "frame_id", required=True, type=int)
@click.argument("expression")
def evaluate(host, port, timeout, thread_id, frame_id, expression):
    """Evaluate an expression in the context of a frame."""

    async def _go():
        async with DAPSession(host, port, timeout) as s:
            await s.attach_and_configure()
            result = await s.evaluate(expression, frame_id)
            return {"expression": expression, "result": result}

    _out(_run(_go()))


# ------------------------------------------------------------------ #
# stack
# ------------------------------------------------------------------ #

@cli.command()
@global_opts
@click.option("--thread", "thread_id", required=True, type=int)
@click.option("--levels", default=10, show_default=True, type=int)
def stack(host, port, timeout, thread_id, levels):
    """Get the call stack for a thread."""

    async def _go():
        async with DAPSession(host, port, timeout) as s:
            await s.attach_and_configure()
            frames = await s.get_stack(thread_id, levels)
            return {"stack": frames}

    _out(_run(_go()))


# ------------------------------------------------------------------ #
# threads
# ------------------------------------------------------------------ #

@cli.command()
@global_opts
def threads(host, port, timeout):
    """List active threads."""

    async def _go():
        async with DAPSession(host, port, timeout) as s:
            await s.attach_and_configure()
            ts = await s.get_threads()
            return {"threads": ts}

    _out(_run(_go()))


if __name__ == "__main__":
    cli()
