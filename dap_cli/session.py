"""
Asyncio TCP transport for dap-python DAPClient.

One Session = one CLI invocation. Opens connection, runs the requested
operation, collects all events until stopped/terminated, closes.
"""
from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from typing import Any

from dap.client import DAPClient
from dap.events import (
    InitializedEvent,
    StoppedEvent,
    OutputEvent,
    TerminatedEvent,
    ExitedEvent,
)
from dap.responses import (
    AttachResponse,
    ConfigurationDoneResponse,
    SetBreakpointsResponse,
    ContinueResponse,
    NextResponse,
    StepInResponse,
    StepOutResponse,
    StackTraceResponse,
    ScopesResponse,
    VariablesResponse,
    EvaluateResponse,
    ThreadsResponse,
    DisconnectResponse,
)

READ_SIZE = 4096
DEFAULT_TIMEOUT = 30.0


@dataclass
class StopLocation:
    reason: str
    thread_id: int
    file: str
    line: int
    frame_id: int


@dataclass
class SessionResult:
    stop: StopLocation | None = None
    output: list[str] = field(default_factory=list)
    variables: list[dict] = field(default_factory=list)
    evaluate: Any = None
    stack: list[dict] = field(default_factory=list)
    threads: list[dict] = field(default_factory=list)
    error: str | None = None


class DAPSession:
    """
    Single-use DAP session over asyncio TCP.

    Usage:
        async with DAPSession("localhost", 5678) as s:
            result = await s.attach_and_wait(...)
    """

    def __init__(self, host: str, port: int, timeout: float = DEFAULT_TIMEOUT):
        self.host = host
        self.port = port
        self.timeout = timeout
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._client: DAPClient | None = None
        self._seq = 0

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
        if self._writer:
            try:
                self._send_raw(self._client.disconnect())
                await self._flush()
            except Exception:
                pass
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except Exception:
                pass

    # ------------------------------------------------------------------ #
    # Low-level transport
    # ------------------------------------------------------------------ #

    def _send_raw(self, data: bytes) -> None:
        if data and self._writer:
            self._writer.write(data)

    async def _flush(self) -> None:
        if self._writer:
            await self._writer.drain()

    async def _recv_messages(self) -> list:
        """Read whatever is available and parse into message objects."""
        try:
            data = await asyncio.wait_for(
                self._reader.read(READ_SIZE), timeout=self.timeout
            )
        except asyncio.TimeoutError:
            return []
        if not data:
            return []
        return list(self._client.recv(data))

    async def _wait_for(self, *event_types, collect_output=True) -> tuple[Any, list[str]]:
        """
        Drive the recv loop until one of the expected event types arrives.
        Returns (matched_event, output_lines).
        """
        output: list[str] = []
        while True:
            messages = await self._recv_messages()
            for msg in messages:
                if collect_output and isinstance(msg, OutputEvent):
                    body = getattr(msg, "body", None)
                    if body:
                        text = getattr(body, "output", "") or ""
                        if text:
                            output.append(text.rstrip("\n"))
                for et in event_types:
                    if isinstance(msg, et):
                        return msg, output
                # flush any queued sends after processing messages
                pending = self._client.send()
                if pending:
                    self._send_raw(pending)
                    await self._flush()

    # ------------------------------------------------------------------ #
    # DAP handshake
    # ------------------------------------------------------------------ #

    async def _initialize(self) -> None:
        self._send_raw(self._client.send())  # sends Initialize request
        await self._flush()
        await self._wait_for(InitializedEvent)

    async def _attach(self) -> None:
        self._send_raw(self._client.attach())
        await self._flush()
        # some adapters send AttachResponse, others go straight to initialized
        # we already got InitializedEvent; just drain any pending response
        await asyncio.sleep(0.05)
        data = b""
        try:
            data = await asyncio.wait_for(self._reader.read(READ_SIZE), timeout=1.0)
        except asyncio.TimeoutError:
            pass
        if data:
            list(self._client.recv(data))

    async def _configuration_done(self) -> None:
        self._send_raw(self._client.configuration_done())
        await self._flush()

    # ------------------------------------------------------------------ #
    # Public high-level operations
    # ------------------------------------------------------------------ #

    async def attach_and_configure(
        self,
        breakpoints: list[tuple[str, int]] | None = None,
    ) -> None:
        """
        Full handshake: initialize → attach → set breakpoints → configurationDone.
        Waits for the adapter to signal ready.
        """
        await self._initialize()
        await self._attach()

        if breakpoints:
            # Group by file
            by_file: dict[str, list[int]] = {}
            for f, line in breakpoints:
                by_file.setdefault(f, []).append(line)
            for filepath, lines in by_file.items():
                bp_args = [{"line": ln} for ln in lines]
                self._send_raw(
                    self._client.set_breakpoints(
                        source={"path": filepath},
                        breakpoints=bp_args,
                    )
                )
            await self._flush()

        await self._configuration_done()

    async def wait_for_stop(self) -> tuple[StoppedEvent, list[str]]:
        """Block until the debuggee hits a breakpoint / step / pause."""
        ev, output = await self._wait_for(StoppedEvent, TerminatedEvent, ExitedEvent)
        return ev, output

    async def get_location(self, thread_id: int) -> tuple[str, int, int]:
        """
        Returns (file, line, frame_id) for the top frame of thread_id.
        """
        self._send_raw(self._client.stack_trace(threadId=thread_id, startFrame=0, levels=1))
        await self._flush()
        resp, _ = await self._wait_for(StackTraceResponse)
        frames = resp.body.stackFrames
        if not frames:
            return ("", 0, 0)
        top = frames[0]
        src = top.source
        filepath = src.path if (src and src.path) else ""
        return filepath, top.line, top.id

    async def get_stack(self, thread_id: int, levels: int = 10) -> list[dict]:
        self._send_raw(self._client.stack_trace(threadId=thread_id, startFrame=0, levels=levels))
        await self._flush()
        resp, _ = await self._wait_for(StackTraceResponse)
        frames = []
        for f in resp.body.stackFrames:
            src = f.source
            frames.append({
                "id": f.id,
                "name": f.name,
                "file": src.path if (src and src.path) else "",
                "line": f.line,
            })
        return frames

    async def get_variables(self, frame_id: int) -> list[dict]:
        # scopes → variables for first scope (locals)
        self._send_raw(self._client.scopes(frameId=frame_id))
        await self._flush()
        scopes_resp, _ = await self._wait_for(ScopesResponse)
        if not scopes_resp.body.scopes:
            return []
        ref = scopes_resp.body.scopes[0].variablesReference
        self._send_raw(self._client.variables(variablesReference=ref))
        await self._flush()
        vars_resp, _ = await self._wait_for(VariablesResponse)
        return [
            {
                "name": v.name,
                "value": v.value,
                "type": getattr(v, "type", None),
            }
            for v in vars_resp.body.variables
        ]

    async def evaluate(self, expression: str, frame_id: int) -> Any:
        self._send_raw(
            self._client.evaluate(expression=expression, frameId=frame_id, context="repl")
        )
        await self._flush()
        resp, _ = await self._wait_for(EvaluateResponse)
        return resp.body.result

    async def get_threads(self) -> list[dict]:
        self._send_raw(self._client.threads())
        await self._flush()
        resp, _ = await self._wait_for(ThreadsResponse)
        return [{"id": t.id, "name": t.name} for t in resp.body.threads]

    async def step_over(self, thread_id: int) -> tuple[StoppedEvent, list[str]]:
        self._send_raw(self._client.next(threadId=thread_id))
        await self._flush()
        return await self.wait_for_stop()

    async def step_in(self, thread_id: int) -> tuple[StoppedEvent, list[str]]:
        self._send_raw(self._client.step_in(threadId=thread_id))
        await self._flush()
        return await self.wait_for_stop()

    async def step_out(self, thread_id: int) -> tuple[StoppedEvent, list[str]]:
        self._send_raw(self._client.step_out(threadId=thread_id))
        await self._flush()
        return await self.wait_for_stop()

    async def continue_execution(self, thread_id: int) -> tuple[Any, list[str]]:
        self._send_raw(self._client.continue_execution(threadId=thread_id))
        await self._flush()
        return await self.wait_for_stop()
