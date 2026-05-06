"""
dap-cli — Daemon-based DAP client for agentic step-debugging.

Architecture:
  - A persistent daemon maintains connections to debug adapters
  - Each CLI invocation communicates with the daemon via Unix socket
  - This allows multi-step debugging sessions across independent CLI calls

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
import subprocess
from pathlib import Path
from typing import Optional

import click
import logging
from logging import getLogger

from .daemon import DAPDaemon
from .daemon_client import DaemonClient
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
    except RuntimeError as e:
        _err(str(e))
    except Exception as e:
        _err(str(e))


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
    """Daemon-based DAP client for agentic step-debugging."""


# ------------------------------------------------------------------ #
# daemon — manage daemon process
# ------------------------------------------------------------------ #

@cli.group("daemon")
def daemon_group():
    """Manage the dap-cli daemon."""


@daemon_group.command("start")
@click.option("--host", default="127.0.0.1", show_default=True)
@click.option("--port", default=5678, show_default=True, type=int)
def daemon_start(host, port):
    """Start the daemon for a specific adapter."""
    if DAPDaemon.is_running(host, port):
        click.echo(f"Daemon already running for {host}:{port}")
        return

    async def _start():
        daemon = DAPDaemon(host, port)
        try:
            await daemon.start()
        except KeyboardInterrupt:
            await daemon.stop()

    try:
        _run(_start())
    except KeyboardInterrupt:
        click.echo("Daemon stopped")


@daemon_group.command("stop")
@click.option("--host", default="127.0.0.1", show_default=True)
@click.option("--port", default=5678, show_default=True, type=int)
def daemon_stop(host, port):
    """Stop the daemon for a specific adapter."""
    lock_file = DAPDaemon.get_lock_file(host, port)
    if not lock_file.exists():
        click.echo(f"No daemon running for {host}:{port}")
        return

    try:
        pid = int(lock_file.read_text().strip())
        os.kill(pid, 15)  # SIGTERM
        click.echo(f"Sent SIGTERM to daemon (PID {pid})")
    except (ValueError, ProcessLookupError) as e:
        click.echo(f"Error stopping daemon: {e}")
        if lock_file.exists():
            lock_file.unlink()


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
        client = DaemonClient(host, port)
        logger.info('Attaching via daemon')
        result = await client.attach(breakpoints=parsed)
        logger.info('Attached')
        return result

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
        client = DaemonClient(host, port)
        return await client.step_over(thread_id)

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
        client = DaemonClient(host, port)
        return await client.step_in(thread_id)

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
        client = DaemonClient(host, port)
        return await client.step_out(thread_id)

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
        client = DaemonClient(host, port)
        return await client.continue_execution(thread_id)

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
        client = DaemonClient(host, port)
        return await client.get_variables(frame_id)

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
        client = DaemonClient(host, port)
        return await client.evaluate(expression, frame_id)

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
        client = DaemonClient(host, port)
        return await client.get_stack(thread_id, levels)

    _out(_run(_go()))


# ------------------------------------------------------------------ #
# threads
# ------------------------------------------------------------------ #

@cli.command()
@global_opts
def threads(host, port, timeout):
    """List active threads."""

    async def _go():
        client = DaemonClient(host, port)
        return await client.get_threads()

    _out(_run(_go()))


if __name__ == "__main__":
    cli()
