"""
pytest conftest for dap-cli tests.

Offline tests use DAPStubServer (no real adapters needed).
Live tests use @pytest.mark.vcr_tcp to record/replay real TCP traffic.

To record against live adapters:
    pytest --vcr-tcp-record=all -m live tests/test_python.py
    pytest --vcr-tcp-record=all -m live_rust tests/test_rust.py

To replay (default, cassettes must exist):
    pytest tests/
"""
from __future__ import annotations

import asyncio
import json
import os
import socket
import struct
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Generator
from unittest.mock import AsyncMock, MagicMock, patch
import logging
from logging import getLogger

import pytest

from dap_cli.daemon import DAPDaemon


logger = getLogger(__name__)

# ------------------------------------------------------------------ #
# DAP TCP stub server
#
# For tests that DON'T use live adapters, we spin up a tiny TCP server
# that replays a scripted sequence of DAP messages.  This lets the
# tests run without debugpy or codelldb installed.
# ------------------------------------------------------------------ #

def _dap_frame(obj: dict) -> bytes:
    """Encode a dict as a DAP framed message."""
    body = json.dumps(obj).encode()
    header = f"Content-Length: {len(body)}\r\n\r\n".encode()
    return header + body


class DAPStubServer:
    """
    Minimal TCP server that speaks DAP.
    Responds to initialize / attach / configurationDone / setBreakpoints
    with canned responses, then emits a stopped event and responds to
    subsequent requests (stackTrace, scopes, variables, next, stepIn,
    stepOut, continue, threads, evaluate, disconnect).
    """

    def __init__(self, host: str = "127.0.0.1", port: int = 0):
        self.host = host
        self.port = port  # 0 = OS assigns
        self._server: socket.socket | None = None
        self._thread: threading.Thread | None = None
        self.actual_port: int = 0
        # State
        self._seq = 0
        self._stopped = False
        self._thread_id = 1
        self._frame_id = 100
        self._file = "/fake/target.py"
        self._line = 11

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _response(self, req_seq: int, command: str, body: dict | None = None) -> dict:
        return {
            "seq": self._next_seq(),
            "type": "response",
            "request_seq": req_seq,
            "success": True,
            "command": command,
            "body": body or {},
        }

    def _event(self, event: str, body: dict | None = None) -> dict:
        return {
            "seq": self._next_seq(),
            "type": "event",
            "event": event,
            "body": body or {},
        }

    def _parse_messages(self, buf: bytes) -> list[dict]:
        messages = []
        while b"Content-Length:" in buf:
            try:
                header_end = buf.index(b"\r\n\r\n")
            except ValueError:
                break
            header = buf[:header_end].decode()
            length = int(header.split("Content-Length:")[1].strip())
            start = header_end + 4
            end = start + length
            if len(buf) < end:
                break
            body = buf[start:end].decode()
            messages.append(json.loads(body))
            buf = buf[end:]
        return messages

    def _handle_client(self, conn: socket.socket) -> None:
        buf = b""
        sent_initialized = False

        def send(*msgs):
            for m in msgs:
                conn.sendall(_dap_frame(m))

        try:
            while True:
                chunk = conn.recv(4096)
                if not chunk:
                    break
                buf += chunk
                msgs = self._parse_messages(buf)
                # re-buffer unparsed remainder
                # (simple: just clear — we process all complete messages)
                buf = b""

                for msg in msgs:
                    cmd = msg.get("command", "")
                    seq = msg.get("seq", 0)

                    if cmd == "initialize":
                        send(
                            self._response(seq, "initialize", {
                                "supportsConfigurationDoneRequest": True,
                                "supportsEvaluateForHovers": True,
                            }),
                        )

                    elif cmd == "attach":
                        # Per DAP spec (and matching real debugpy behaviour),
                        # the 'initialized' event is sent after attach is processed,
                        # not after initialize.  The client must wait for it before
                        # sending breakpoints / configurationDone.
                        send(
                            self._response(seq, "attach"),
                            self._event("initialized"),
                        )

                    elif cmd == "launch":
                        send(self._response(seq, "launch"))

                    elif cmd == "setBreakpoints":
                        src = msg.get("arguments", {}).get("source", {})
                        bps = msg.get("arguments", {}).get("breakpoints", [])
                        send(self._response(seq, "setBreakpoints", {
                            "breakpoints": [{"verified": True, "line": b["line"]} for b in bps]
                        }))

                    elif cmd == "configurationDone":
                        send(self._response(seq, "configurationDone"))
                        # Emit stopped after config is done
                        send(self._event("stopped", {
                            "reason": "breakpoint",
                            "threadId": self._thread_id,
                            "allThreadsStopped": True,
                        }))

                    elif cmd == "threads":
                        send(self._response(seq, "threads", {
                            "threads": [{"id": self._thread_id, "name": "MainThread"}]
                        }))

                    elif cmd == "stackTrace":
                        send(self._response(seq, "stackTrace", {
                            "stackFrames": [{
                                "id": self._frame_id,
                                "name": "main",
                                "source": {"path": self._file},
                                "line": self._line,
                                "column": 0,
                            }],
                            "totalFrames": 1,
                        }))

                    elif cmd == "scopes":
                        send(self._response(seq, "scopes", {
                            "scopes": [{
                                "name": "Locals",
                                "variablesReference": 200,
                                "expensive": False,
                            }]
                        }))

                    elif cmd == "variables":
                        send(self._response(seq, "variables", {
                            "variables": [
                                {"name": "x", "value": "10", "type": "int", "variablesReference": 0},
                                {"name": "y", "value": "20", "type": "int", "variablesReference": 0},
                            ]
                        }))

                    elif cmd == "evaluate":
                        expr = msg.get("arguments", {}).get("expression", "")
                        send(self._response(seq, "evaluate", {
                            "result": f"<eval:{expr}>",
                            "variablesReference": 0,
                        }))

                    elif cmd in ("next", "stepIn", "stepOut"):
                        send(self._response(seq, cmd))
                        # Advance line
                        self._line += 1
                        self._frame_id += 1
                        send(self._event("stopped", {
                            "reason": "step",
                            "threadId": self._thread_id,
                            "allThreadsStopped": True,
                        }))

                    elif cmd == "continue":
                        send(self._response(seq, "continue", {"allThreadsContinued": True}))
                        # Simulate hitting another breakpoint
                        self._line += 2
                        send(self._event("stopped", {
                            "reason": "breakpoint",
                            "threadId": self._thread_id,
                            "allThreadsStopped": True,
                        }))

                    elif cmd == "disconnect":
                        send(self._response(seq, "disconnect"))
                        return

        except (ConnectionResetError, BrokenPipeError, OSError):
            pass
        finally:
            conn.close()

    def start(self) -> "DAPStubServer":
        self._server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server.bind((self.host, self.port))
        self._server.listen(1)
        self.actual_port = self._server.getsockname()[1]
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()
        return self

    def _serve(self):
        while True:
            try:
                conn, _ = self._server.accept()
                t = threading.Thread(target=self._handle_client, args=(conn,), daemon=True)
                t.start()
            except OSError:
                break

    def stop(self):
        if self._server:
            self._server.close()


# ------------------------------------------------------------------ #
# Fixtures
# ------------------------------------------------------------------ #

# ------------------------------------------------------------------ #
# Live debugpy fixture
# ------------------------------------------------------------------ #

_FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def debugpy_server() -> Generator[int, None, None]:
    """
    Start a real debugpy process on a random free port and yield the port number.

    The process runs ``tests/fixtures/target.py`` with ``--wait-for-client``,
    so it will pause and wait for the DAP client to connect before executing.
    The fixture waits until debugpy is actually accepting TCP connections before
    yielding, ensuring the port is ready.
    """
    # Pick a free port by binding briefly then releasing
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        logger.info('Starting debugpy on port %s', port)

    proc = subprocess.Popen(
        [
            sys.executable,
            "-Xfrozen_modules=off",
            "-m", "debugpy",
            "--listen", f"127.0.0.1:{port}",
            "--wait-for-client",
            str(_FIXTURES / "target.py"),
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    logger.info('Process debugpy pid=%s', proc.pid)

    # Wait up to 10 s for debugpy to start listening.
    # We check /proc/net/tcp to avoid connecting to the port (which would
    # disrupt debugpy's --wait-for-client state).
    def _port_is_listening(p: int) -> bool:
        hex_port = format(p, "04X")
        try:
            with open("/proc/net/tcp") as f:
                for line in f:
                    cols = line.split()
                    # cols[1] = local_addr (HEX_IP:HEX_PORT), cols[3] = state
                    # state 0A = TCP_LISTEN
                    if len(cols) > 3 and cols[1].endswith(f":{hex_port}") and cols[3] == "0A":
                        logger.debug('Checking port open: %s OPEN', p)
                        return True
        except OSError:
            pass
        logger.debug('Checking port open: %s CLOSED', p)
        return False

    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if _port_is_listening(port):
            break
        if proc.poll() is not None:
            raise RuntimeError(f"debugpy exited early (code={proc.returncode})")
        time.sleep(0.05)
    else:
        proc.terminate()
        proc.wait(timeout=3)
        raise RuntimeError(f"debugpy did not start on port {port}")

    logger.info('Debugpy ready on port: %s', port)
    yield port

    logger.info('Debugpy should terminate: pid=%s', proc.pid)
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        logger.info('Debugpy should be KILLed: pid=%s', proc.pid)
        proc.kill()
        proc.wait()
    logger.info('Debugpy should be dead: pid=%s', proc.pid)


@pytest.fixture
def stub_python() -> Generator[DAPStubServer, None, None]:
    """Stub DAP server simulating a debugpy adapter (Python)."""
    srv = DAPStubServer()
    srv._file = "/fake/target.py"
    srv._line = 11
    srv.start()
    yield srv
    srv.stop()


@pytest.fixture
def stub_rust() -> Generator[DAPStubServer, None, None]:
    """Stub DAP server simulating a codelldb adapter (Rust)."""
    srv = DAPStubServer()
    srv._file = "/fake/rust_target/src/main.rs"
    srv._line = 13
    srv.start()
    yield srv
    srv.stop()


@pytest.fixture
def daemon() -> Generator[None, None, None]:
    """Start the dap-cli daemon before the test and stop it after."""
    # Check if daemon is already running and clean it up first
    if DAPDaemon.is_running():
        logger.info("Daemon already running, stopping it first")
        try:
            lock_file = DAPDaemon.LOCK_PATH
            if lock_file.exists():
                pid = int(lock_file.read_text().strip())
                os.kill(pid, 9)  # SIGKILL
                time.sleep(0.2)
                # Clean up socket
                if DAPDaemon.SOCKET_PATH.exists():
                    DAPDaemon.SOCKET_PATH.unlink()
        except Exception as e:
            logger.warning(f"Could not stop existing daemon: {e}")

    # Start daemon in background using threading
    logger.info("Starting daemon for tests")

    # Make sure socket doesn't exist
    if DAPDaemon.SOCKET_PATH.exists():
        DAPDaemon.SOCKET_PATH.unlink()

    # Create a new event loop in a thread
    async def _run_daemon():
        daemon = DAPDaemon()
        await daemon.start()

    loop = asyncio.new_event_loop()

    def _daemon_thread():
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(_run_daemon())
        except Exception as e:
            logger.exception(f"Daemon error: {e}")

    thread = threading.Thread(target=_daemon_thread, daemon=True)
    thread.start()

    # Wait for socket to be created (up to 5 seconds)
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if DAPDaemon.SOCKET_PATH.exists():
            logger.info("Daemon socket created")
            break
        time.sleep(0.1)
    else:
        pytest.skip("Daemon socket not created after 5 seconds")

    logger.info("Daemon started")

    yield

    # Cleanup: stop daemon
    logger.info("Stopping daemon")
    try:
        loop.call_soon_threadsafe(loop.stop)
        thread.join(timeout=2)
    except Exception as e:
        logger.exception(f"Error stopping daemon: {e}")

    # Clean up socket and lock file
    try:
        if DAPDaemon.SOCKET_PATH.exists():
            DAPDaemon.SOCKET_PATH.unlink()
        if DAPDaemon.LOCK_PATH.exists():
            DAPDaemon.LOCK_PATH.unlink()
    except Exception as e:
        logger.warning(f"Could not clean up daemon files: {e}")
