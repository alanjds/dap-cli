"""
Asyncio TCP transport for dap-python DAPClient.

One Session = one CLI invocation. Opens connection, runs the requested
operation, collects all events until stopped/terminated, closes.

Deliberately avoids importing specific response/event classes by name
(the dap-python public surface for those is not fully documented).
Instead we match on msg.type + msg.event / msg.command using duck typing.
"""
from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from typing import Any

from dap.client import DAPClient

logger = logging.getLogger(__name__)

READ_SIZE = 4096
DEFAULT_TIMEOUT = 30.0


def _get(obj, *attrs, default=None):
    """Safe nested attribute/key access for both objects and dicts."""
    for attr in attrs:
        if obj is None:
            return default
        if isinstance(obj, dict):
            obj = obj.get(attr)
        else:
            obj = getattr(obj, attr, None)
    return obj if obj is not None else default


def _is_event(msg, name: str) -> bool:
    return getattr(msg, "type", None) == "event" and getattr(msg, "event", None) == name


def _is_response(msg, command: str) -> bool:
    # DAPClient wraps server responses as synthetic events with event="response"
    # and the original command/body inside msg.body.
    body = getattr(msg, "body", None) or {}
    cmd = body.get("command") if isinstance(body, dict) else getattr(body, "command", None)
    return (
        getattr(msg, "type", None) == "event"
        and getattr(msg, "event", None) == "response"
        and cmd == command
    )


def _is_stopped(msg) -> bool:
    return _is_event(msg, "stopped")


def _is_terminated(msg) -> bool:
    return _is_event(msg, "terminated") or _is_event(msg, "exited")


class DAPSession:
    """
    Single-use DAP session over asyncio TCP.

    Usage:
        async with DAPSession("localhost", 5678) as s:
            await s.attach_and_configure(breakpoints=[("main.py", 42)])
            ev, output = await s.wait_for_stop()
    """

    def __init__(self, host: str, port: int, timeout: float = DEFAULT_TIMEOUT):
        self.host = host
        self.port = port
        self.timeout = timeout
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._client: DAPClient | None = None

    async def __aenter__(self) -> "DAPSession":
        self._reader, self._writer = await asyncio.wait_for(
            asyncio.open_connection(self.host, self.port),
            timeout=self.timeout,
        )
        self._client = DAPClient(
            clientID="dap-cli",
            clientName="dap-cli",
            locale="en-US",
            pathFormat="path",
        )
        return self

    async def __aexit__(self, *_):
        # For stateless CLI model, explicitly disconnect with terminateDebuggee: false
        # This tells the debugger adapter to stop the debugging session but keep the
        # debuggee suspended (not running), allowing subsequent CLI invocations to
        # continue debugging the same process.
        if self._client and self._writer:
            try:
                self._client.disconnect()
                data = self._client.send()
                if data:
                    self._writer.write(data)
                    await self._writer.drain()
            except Exception:
                pass
        # Close the connection after disconnecting
        if self._writer:
            try:
                self._writer.close()
                await self._writer.wait_closed()
            except Exception:
                pass

    # ------------------------------------------------------------------ #
    # Low-level transport
    # ------------------------------------------------------------------ #

    async def _send(self, data: bytes) -> None:
        if data and self._writer:
            self._writer.write(data)
            await self._writer.drain()

    async def _recv_messages(self) -> list:
        logger.debug("_recv_messages: reading (timeout=%ss)…", self.timeout)
        try:
            data = await asyncio.wait_for(
                self._reader.read(READ_SIZE), timeout=self.timeout
            )
        except asyncio.TimeoutError:
            logger.debug("_recv_messages: timed out")
            return []
        if not data:
            raise EOFError("DAP adapter closed the connection")
        messages = list(self._client.recv(data))
        logger.debug("_recv_messages: %d message(s): %s", len(messages),
                  [getattr(m, "event", getattr(m, "command", "?")) for m in messages])
        return messages

    async def _wait_for(self, predicate, collect_output=True) -> tuple[Any, list[str]]:
        """
        Drive recv loop until predicate(msg) returns True.
        Returns (matched_msg, output_lines).
        """
        output: list[str] = []
        while True:
            messages = await self._recv_messages()
            for msg in messages:
                if collect_output and _is_event(msg, "output"):
                    text = _get(msg, "body", "output", default="")
                    if text:
                        output.append(text.rstrip("\n"))
                if predicate(msg):
                    logger.debug("_wait_for: predicate matched on %s", getattr(msg, "event", "?"))
                    return msg, output
            # flush any bytes the client queued in response to received messages
            pending = self._client.send()
            if pending:
                logger.debug("_wait_for: flushing %d pending byte(s)", len(pending))
                await self._send(pending)

    # ------------------------------------------------------------------ #
    # DAP handshake
    # ------------------------------------------------------------------ #

    async def _initialize(self) -> None:
        """Send initialize request and wait for initialized event."""
        logger.info("_initialize: sending initialize, waiting for initialized")
        data = self._client.send()  # queues the initialize request
        await self._send(data)
        await self._wait_for(lambda m: _is_event(m, "initialized"))
        logger.info("_initialize: done")

    async def _attach(self) -> None:
        logger.info("_attach: sending attach, waiting for initialized event from adapter")
        self._client.attach(arguments={})
        data = self._client.send()
        await self._send(data)
        # Per DAP spec, the adapter sends the 'initialized' event after processing
        # attach (not after initialize).  We must wait for it before setting
        # breakpoints, otherwise configurationDone arrives too early.
        await self._wait_for(lambda m: _is_event(m, "initialized"))
        logger.info("_attach: done")

    async def _set_breakpoints(self, breakpoints: list[tuple[str, int]]) -> None:
        logger.info("_set_breakpoints: setting %d breakpoint(s): %s", len(breakpoints), breakpoints)
        by_file: dict[str, list[int]] = {}
        for f, line in breakpoints:
            by_file.setdefault(f, []).append(line)
        for filepath, lines in by_file.items():
            logger.debug("_set_breakpoints: %s lines=%s", filepath, lines)
            self._client.set_breakpoints(
                source={"path": filepath},
                breakpoints=[{"line": ln} for ln in lines],
            )
            data = self._client.send()
            await self._send(data)
            # Wait for setBreakpoints response
            await self._wait_for(lambda m: _is_response(m, "setBreakpoints"), collect_output=False)
        logger.info("_set_breakpoints: done")

    async def _configuration_done(self) -> None:
        logger.info("_configuration_done: sending configurationDone")
        self._client.configuration_done()
        data = self._client.send()
        await self._send(data)
        logger.info("_configuration_done: done")

    # ------------------------------------------------------------------ #
    # Public high-level operations
    # ------------------------------------------------------------------ #

    async def attach_and_configure(
        self,
        breakpoints: list[tuple[str, int]] | None = None,
    ) -> None:
        """
        Full handshake: initialize -> attach -> [set breakpoints] -> configurationDone.
        """
        logger.info("attach_and_configure: start (breakpoints=%s)", breakpoints)
        await self._initialize()
        await self._attach()
        if breakpoints:
            await self._set_breakpoints(breakpoints)
        await self._configuration_done()
        logger.info("attach_and_configure: done")

    async def wait_for_stop(self) -> tuple[Any, list[str]]:
        """Block until stopped, terminated, or exited event."""
        logger.info("wait_for_stop: waiting for stopped/terminated event")
        ev, output = await self._wait_for(lambda m: _is_stopped(m) or _is_terminated(m))
        logger.info("wait_for_stop: got event=%s", getattr(ev, "event", "?"))
        return ev, output

    async def get_location(self, thread_id: int) -> tuple[str, int, int]:
        """Returns (file, line, frame_id) for the top frame of thread_id."""
        logger.info("get_location: thread_id=%s", thread_id)
        self._client.stack_trace(threadId=thread_id, startFrame=0, levels=1)
        data = self._client.send()
        await self._send(data)
        msg, _ = await self._wait_for(lambda m: _is_response(m, "stackTrace"))
        frames = _get(msg, "body", "body", "stackFrames", default=[])
        if not frames:
            return ("", 0, 0)
        top = frames[0]
        filepath = _get(top, "source", "path", default="")
        return (
            filepath or "",
            _get(top, "line", default=0),
            _get(top, "id", default=0),
        )

    async def get_stack(self, thread_id: int, levels: int = 10) -> list[dict]:
        self._client.stack_trace(threadId=thread_id, startFrame=0, levels=levels)
        data = self._client.send()
        await self._send(data)
        msg, _ = await self._wait_for(lambda m: _is_response(m, "stackTrace"))
        frames = _get(msg, "body", "body", "stackFrames", default=[])
        result = []
        for f in frames:
            result.append({
                "id": _get(f, "id", default=0),
                "name": _get(f, "name", default=""),
                "file": _get(f, "source", "path", default=""),
                "line": _get(f, "line", default=0),
            })
        return result

    async def get_variables(self, frame_id: int) -> list[dict]:
        self._client.scopes(frameId=frame_id)
        data = self._client.send()
        await self._send(data)
        msg, _ = await self._wait_for(lambda m: _is_response(m, "scopes"))
        scopes = _get(msg, "body", "body", "scopes", default=[])
        if not scopes:
            return []
        ref = _get(scopes[0], "variablesReference", default=0)
        if not ref:
            return []
        self._client.variables(variablesReference=ref)
        data = self._client.send()
        await self._send(data)
        msg, _ = await self._wait_for(lambda m: _is_response(m, "variables"))
        variables = _get(msg, "body", "body", "variables", default=[])
        return [
            {
                "name": _get(v, "name", default=""),
                "value": _get(v, "value", default=""),
                "type": _get(v, "type", default=None),
            }
            for v in variables
        ]

    async def evaluate(self, expression: str, frame_id: int) -> Any:
        self._client.evaluate(
            expression=expression, frameId=frame_id, context="repl"
        )
        data = self._client.send()
        await self._send(data)
        msg, _ = await self._wait_for(lambda m: _is_response(m, "evaluate"))
        return _get(msg, "body", "body", "result", default=None)

    async def get_threads(self) -> list[dict]:
        self._client.threads()
        data = self._client.send()
        await self._send(data)
        msg, _ = await self._wait_for(lambda m: _is_response(m, "threads"))
        threads = _get(msg, "body", "body", "threads", default=[])
        return [
            {"id": _get(t, "id", default=0), "name": _get(t, "name", default="")}
            for t in threads
        ]

    async def step_over(self, thread_id: int) -> tuple[Any, list[str]]:
        self._client.next(threadId=thread_id)
        data = self._client.send()
        await self._send(data)
        return await self.wait_for_stop()

    async def step_in(self, thread_id: int) -> tuple[Any, list[str]]:
        self._client.step_in(threadId=thread_id)
        data = self._client.send()
        await self._send(data)
        return await self.wait_for_stop()

    async def step_out(self, thread_id: int) -> tuple[Any, list[str]]:
        self._client.step_out(threadId=thread_id)
        data = self._client.send()
        await self._send(data)
        return await self.wait_for_stop()

    async def continue_execution(self, thread_id: int) -> tuple[Any, list[str]]:
        self._client.continue_execution(threadId=thread_id)
        data = self._client.send()
        await self._send(data)
        return await self.wait_for_stop()
