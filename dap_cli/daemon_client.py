"""
Client for communicating with dap-cli daemon via Unix socket.
"""
from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
from typing import Any

from .config import get_daemon_socket_path

log = logging.getLogger(__name__)


class DaemonClient:
    """Client that connects to daemon via Unix socket."""

    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.socket_path = get_daemon_socket_path()

    async def send_command(self, command_name: str, **kwargs) -> dict:
        """Send a command to the daemon and receive response."""
        command = {
            "command": command_name,
            "args": {**kwargs, "host": self.host, "port": self.port}
        }

        log.debug(f"Sending command to daemon: {command}")

        try:
            reader, writer = await asyncio.open_unix_connection(str(self.socket_path))
        except FileNotFoundError:
            raise RuntimeError(f"Daemon not running. Start with: dap-cli --daemon start --host {self.host} --port {self.port}")
        except ConnectionRefusedError:
            raise RuntimeError(f"Failed to connect to daemon at {self.socket_path}")

        try:
            # Send command as JSON line
            writer.write((json.dumps(command) + "\n").encode())
            await writer.drain()

            # Read response as JSON line
            response_line = await reader.readline()
            if not response_line:
                raise RuntimeError("Daemon disconnected without response")

            response = json.loads(response_line)
            log.debug(f"Daemon response: {response}")

            # Check for errors
            if "error" in response:
                raise RuntimeError(response["error"])

            return response
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def attach(self, breakpoints: list[tuple[str, int]] | None = None) -> dict:
        """Attach and set breakpoints."""
        return await self.send_command("attach", breakpoints=breakpoints)

    async def step_over(self, thread_id: int) -> dict:
        """Step over."""
        return await self.send_command("step-over", thread_id=thread_id)

    async def step_in(self, thread_id: int) -> dict:
        """Step in."""
        return await self.send_command("step-in", thread_id=thread_id)

    async def step_out(self, thread_id: int) -> dict:
        """Step out."""
        return await self.send_command("step-out", thread_id=thread_id)

    async def continue_execution(self, thread_id: int) -> dict:
        """Continue execution."""
        return await self.send_command("continue", thread_id=thread_id)

    async def get_variables(self, frame_id: int) -> dict:
        """Get variables for a frame."""
        return await self.send_command("variables", frame_id=frame_id)

    async def evaluate(self, expression: str, frame_id: int) -> dict:
        """Evaluate an expression."""
        return await self.send_command("evaluate", expression=expression, frame_id=frame_id)

    async def get_stack(self, thread_id: int, levels: int = 10) -> dict:
        """Get stack trace."""
        return await self.send_command("stack", thread_id=thread_id, levels=levels)

    async def get_threads(self) -> dict:
        """Get threads."""
        return await self.send_command("threads")

    async def sessions(self) -> dict:
        """List all active sessions known to the daemon."""
        return await self.send_command("sessions")

    async def detach(self) -> dict:
        """Detach from the current host:port session."""
        return await self.send_command("detach")
