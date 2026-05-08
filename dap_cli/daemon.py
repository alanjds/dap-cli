"""
DAP daemon process that multiplexes multiple debug adapter connections.

A single daemon manages connections to multiple DAP servers, allowing
stateless CLI invocations to maintain debugging state across calls.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path
from typing import Any

from .config import get_daemon_socket_path, get_daemon_lock_path
from .session import DAPSession

log = logging.getLogger(__name__)


class DAPDaemon:
    """Daemon that multiplexes multiple DAP connections via Unix socket."""

    SOCKET_PATH = get_daemon_socket_path()
    LOCK_PATH = get_daemon_lock_path()

    def __init__(self):
        self.sessions: dict[tuple[str, int], DAPSession] = {}
        self.server = None
        self._ensure_dirs()

    @classmethod
    def _ensure_dirs(cls):
        """Create necessary directories."""
        cls.SOCKET_PATH.parent.mkdir(parents=True, exist_ok=True)

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        """Handle a client connection."""
        try:
            while True:
                # Read command line by line (JSON messages)
                line = await reader.readline()
                if not line:
                    break

                try:
                    command = json.loads(line)
                    log.debug(f"Daemon received command: {command}")
                    # Try global (session-independent) commands first
                    response = await self._execute_global_command(command)
                    if response is None:
                        response = await self._execute_command(command)
                    writer.write((json.dumps(response) + "\n").encode())
                    await writer.drain()
                except json.JSONDecodeError as e:
                    log.error(f"Invalid JSON from client: {e}")
                    writer.write(json.dumps({"error": "Invalid JSON"}).encode() + b"\n")
                    await writer.drain()
                except Exception as e:
                    log.error(f"Error executing command: {e}")
                    writer.write(json.dumps({"error": str(e)}).encode() + b"\n")
                    await writer.drain()
        except asyncio.CancelledError:
            pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _get_or_create_session(self, host: str, port: int) -> DAPSession:
        """Get or create a session for a host:port."""
        key = (host, port)
        if key not in self.sessions:
            log.info(f"Creating new session for {host}:{port}")
            session = DAPSession(host, port)
            await session.__aenter__()
            self.sessions[key] = session
        return self.sessions[key]

    async def _remove_session(self, host: str, port: int) -> None:
        """Close and remove a stale session from the cache."""
        key = (host, port)
        session = self.sessions.pop(key, None)
        if session:
            try:
                await session.__aexit__(None, None, None)
            except Exception:
                pass

    async def _execute_command(self, command: dict) -> dict:
        """Execute a command in the appropriate session."""
        cmd_name = command.get("command")
        args = command.get("args", {})
        host = args.get("host", "127.0.0.1")
        port = args.get("port", 5678)

        try:
            session = await self._get_or_create_session(host, port)

            if cmd_name == "attach":
                breakpoints = args.get("breakpoints", [])
                await session.attach_and_configure(breakpoints)
                ev, output = await session.wait_for_stop()
                body = getattr(ev, "body", None) or {}
                ev_name = getattr(ev, "event", None)
                if ev_name in ("terminated", "exited"):
                    # Debuggee ran to completion before hitting a breakpoint.
                    # Clean up the stale session so the next attach reconnects.
                    await self._remove_session(host, port)
                    code = body.get("exitCode", None) if isinstance(body, dict) else getattr(body, "exitCode", None)
                    return {"stopped": False, "terminated": True, "exitCode": code, "output": output}
                thread_id = body.get("threadId", 1) if isinstance(body, dict) else getattr(body, "threadId", 1)
                file, line, frame_id = await session.get_location(thread_id)
                return {
                    "stopped": True,
                    "reason": body.get("reason", "unknown") if isinstance(body, dict) else getattr(body, "reason", "unknown"),
                    "threadId": thread_id,
                    "file": file,
                    "line": line,
                    "frameId": frame_id,
                    "output": output,
                }
            elif cmd_name == "step-over":
                thread_id = args.get("thread_id")
                ev, output = await session.step_over(thread_id)
                body = getattr(ev, "body", None) or {}
                ev_name = getattr(ev, "event", None)
                if ev_name in ("terminated", "exited"):
                    await self._remove_session(host, port)
                    code = body.get("exitCode", None) if isinstance(body, dict) else getattr(body, "exitCode", None)
                    return {"stopped": False, "terminated": True, "exitCode": code, "output": output}
                tid = body.get("threadId", thread_id) if isinstance(body, dict) else getattr(body, "threadId", thread_id)
                file, line, fid = await session.get_location(tid)
                return {
                    "stopped": True,
                    "reason": body.get("reason") if isinstance(body, dict) else getattr(body, "reason", "step"),
                    "threadId": tid,
                    "file": file,
                    "line": line,
                    "frameId": fid,
                    "output": output,
                }
            elif cmd_name == "step-in":
                thread_id = args.get("thread_id")
                ev, output = await session.step_in(thread_id)
                body = getattr(ev, "body", None) or {}
                ev_name = getattr(ev, "event", None)
                if ev_name in ("terminated", "exited"):
                    await self._remove_session(host, port)
                    code = body.get("exitCode", None) if isinstance(body, dict) else getattr(body, "exitCode", None)
                    return {"stopped": False, "terminated": True, "exitCode": code, "output": output}
                tid = body.get("threadId", thread_id) if isinstance(body, dict) else getattr(body, "threadId", thread_id)
                file, line, fid = await session.get_location(tid)
                return {
                    "stopped": True,
                    "reason": body.get("reason") if isinstance(body, dict) else getattr(body, "reason", "step"),
                    "threadId": tid,
                    "file": file,
                    "line": line,
                    "frameId": fid,
                    "output": output,
                }
            elif cmd_name == "step-out":
                thread_id = args.get("thread_id")
                ev, output = await session.step_out(thread_id)
                body = getattr(ev, "body", None) or {}
                ev_name = getattr(ev, "event", None)
                if ev_name in ("terminated", "exited"):
                    await self._remove_session(host, port)
                    code = body.get("exitCode", None) if isinstance(body, dict) else getattr(body, "exitCode", None)
                    return {"stopped": False, "terminated": True, "exitCode": code, "output": output}
                tid = body.get("threadId", thread_id) if isinstance(body, dict) else getattr(body, "threadId", thread_id)
                file, line, fid = await session.get_location(tid)
                return {
                    "stopped": True,
                    "reason": body.get("reason") if isinstance(body, dict) else getattr(body, "reason", "step"),
                    "threadId": tid,
                    "file": file,
                    "line": line,
                    "frameId": fid,
                    "output": output,
                }
            elif cmd_name == "continue":
                thread_id = args.get("thread_id")
                ev, output = await session.continue_execution(thread_id)
                body = getattr(ev, "body", None) or {}
                ev_name = getattr(ev, "event", None)
                if ev_name in ("terminated", "exited"):
                    code = body.get("exitCode", None) if isinstance(body, dict) else getattr(body, "exitCode", None)
                    return {"stopped": False, "terminated": True, "exitCode": code, "output": output}
                tid = body.get("threadId", thread_id) if isinstance(body, dict) else getattr(body, "threadId", thread_id)
                file, line, fid = await session.get_location(tid)
                return {
                    "stopped": True,
                    "reason": body.get("reason") if isinstance(body, dict) else getattr(body, "reason"),
                    "threadId": tid,
                    "file": file,
                    "line": line,
                    "frameId": fid,
                    "output": output,
                }
            elif cmd_name == "variables":
                frame_id = args.get("frame_id")
                vars_ = await session.get_variables(frame_id)
                return {"variables": vars_}
            elif cmd_name == "evaluate":
                expr = args.get("expression")
                frame_id = args.get("frame_id")
                result = await session.evaluate(expr, frame_id)
                return {"expression": expr, "result": result}
            elif cmd_name == "stack":
                thread_id = args.get("thread_id")
                levels = args.get("levels", 10)
                frames = await session.get_stack(thread_id, levels)
                return {"stack": frames}
            elif cmd_name == "threads":
                ts = await session.get_threads()
                return {"threads": ts}
            else:
                return {"error": f"Unknown command: {cmd_name}"}
        except Exception as e:
            log.exception(f"Error executing command {cmd_name}")
            return {"error": str(e)}

    def _session_list(self) -> list[dict]:
        """Return a serialisable list of currently-known sessions."""
        return [{"host": h, "port": p} for (h, p) in self.sessions]

    async def _execute_global_command(self, command: dict) -> dict | None:
        """
        Handle daemon-wide commands that don't target a specific session.
        Returns a response dict, or None if the command is not global.
        """
        cmd_name = command.get("command")
        args = command.get("args", {})

        if cmd_name == "sessions":
            return {"sessions": self._session_list()}

        if cmd_name == "detach":
            host = args.get("host", "127.0.0.1")
            port = args.get("port", 5678)
            key = (host, port)
            if key not in self.sessions:
                return {"error": f"No session for {host}:{port}", "sessions": self._session_list()}
            await self._remove_session(host, port)
            remaining = self._session_list()
            log.info(f"Detached session {host}:{port}. Remaining sessions: {len(remaining)}")
            if not remaining:
                log.info("Last session detached — stopping daemon")
                asyncio.get_running_loop().call_soon(self._schedule_stop)
            return {"detached": {"host": host, "port": port}, "sessions": remaining}

        return None

    def _schedule_stop(self):
        """Schedule daemon shutdown on the event loop."""
        asyncio.ensure_future(self._stop_soon())

    async def _stop_soon(self):
        """Cleanly stop the server after a brief delay so the response is sent first."""
        await asyncio.sleep(0.2)
        await self.stop()

    async def start(self) -> None:
        """Start the daemon and listen for client connections."""
        log.info("Starting daemon")

        # Write lock file with PID
        self.LOCK_PATH.write_text(f"{os.getpid()}\n")
        log.info(f"Wrote lock file: {self.LOCK_PATH}")

        # Remove old socket if it exists
        if self.SOCKET_PATH.exists():
            self.SOCKET_PATH.unlink()

        # Start Unix socket server
        server = await asyncio.start_unix_server(
            self._handle_client,
            path=str(self.SOCKET_PATH)
        )
        self.server = server
        log.info(f"Daemon listening on {self.SOCKET_PATH}")

        # Run indefinitely
        async with server:
            await server.serve_forever()

    async def stop(self) -> None:
        """Stop the daemon."""
        log.info("Stopping daemon")
        if self.server:
            self.server.close()
            await self.server.wait_closed()
        for (host, port), session in self.sessions.items():
            try:
                await session.__aexit__(None, None, None)
            except Exception as e:
                log.exception(f"Error closing session for {host}:{port}: {e}")
        if self.LOCK_PATH.exists():
            self.LOCK_PATH.unlink()
        log.info("Daemon stopped")

    @staticmethod
    def is_running() -> bool:
        """Check if daemon is running."""
        lock_file = DAPDaemon.LOCK_PATH
        if not lock_file.exists():
            return False
        try:
            pid = int(lock_file.read_text().strip())
            # Check if process with this PID exists
            os.kill(pid, 0)
            return True
        except (ValueError, OSError):
            return False
