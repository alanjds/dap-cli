"""
Core cassette logic: recording transport and replaying transport,
both presenting the standard asyncio (StreamReader, StreamWriter) interface.
"""
from __future__ import annotations

import asyncio
import io
import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import AsyncGenerator

from .errors import (
    CassetteExhaustedError,
    CassetteNotFoundError,
    UnexpectedSendError,
)


class RecordMode(str, Enum):
    NONE = "none"               # replay only; error if missing
    NEW_EPISODES = "new_episodes"  # replay if exists; record if missing
    ALL = "all"                 # always re-record


# ------------------------------------------------------------------ #
# Cassette file I/O
# ------------------------------------------------------------------ #

def _load(path: Path) -> dict:
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def _save(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
        f.write("\n")


# ------------------------------------------------------------------ #
# Recording transport
# ------------------------------------------------------------------ #

class _RecordingWriter:
    """
    Wraps a real asyncio.StreamWriter and records every write() call.
    Mirrors the subset of StreamWriter API used by DAPSession.
    """

    def __init__(self, real: asyncio.StreamWriter, frames: list[dict]) -> None:
        self._real = real
        self._frames = frames

    def write(self, data: bytes) -> None:
        if data:
            self._frames.append({"dir": "send", "data": data.hex()})
            self._real.write(data)

    async def drain(self) -> None:
        await self._real.drain()

    def close(self) -> None:
        self._real.close()

    async def wait_closed(self) -> None:
        try:
            await self._real.wait_closed()
        except Exception:
            pass


class _RecordingReader:
    """
    Wraps a real asyncio.StreamReader and records every read result.
    """

    def __init__(self, real: asyncio.StreamReader, frames: list[dict]) -> None:
        self._real = real
        self._frames = frames

    async def read(self, n: int = -1) -> bytes:
        data = await self._real.read(n)
        if data:
            self._frames.append({"dir": "recv", "data": data.hex()})
        return data

    async def readexactly(self, n: int) -> bytes:
        data = await self._real.readexactly(n)
        if data:
            self._frames.append({"dir": "recv", "data": data.hex()})
        return data

    async def readline(self) -> bytes:
        data = await self._real.readline()
        if data:
            self._frames.append({"dir": "recv", "data": data.hex()})
        return data

    def at_eof(self) -> bool:
        return self._real.at_eof()


# ------------------------------------------------------------------ #
# Replay transport
# ------------------------------------------------------------------ #

class _ReplayWriter:
    """
    Fake StreamWriter that validates outgoing bytes against recorded frames.
    Strict by default: raises UnexpectedSendError on mismatch.
    """

    def __init__(self, frames: list[dict], strict: bool = True) -> None:
        self._frames = frames
        self._pos = 0
        self._strict = strict
        self._closed = False

    def write(self, data: bytes) -> None:
        if not data:
            return
        # Advance through send frames, accumulating until we have enough
        # recorded bytes to match. DAP sends may be split differently
        # across calls than when they were recorded, so we match on a
        # sliding byte-stream basis rather than frame-by-frame.
        # We just advance the frame pointer for send frames — the actual
        # bytes are not validated per-call because framing may differ.
        # Strict byte-level validation is opt-in.
        if self._strict:
            send_frames = [
                f for f in self._frames if f["dir"] == "send"
            ]
            # count how many send bytes we've consumed so far
            consumed = sum(
                len(bytes.fromhex(f["data"]))
                for f in send_frames[: self._pos]
            )
            expected_chunk = b"".join(
                bytes.fromhex(f["data"]) for f in send_frames
            )[consumed : consumed + len(data)]
            if expected_chunk and data != expected_chunk:
                raise UnexpectedSendError(
                    f"Replay send mismatch at byte {consumed}:\n"
                    f"  sent:     {data[:64].hex()!r}\n"
                    f"  recorded: {expected_chunk[:64].hex()!r}"
                )
            self._pos += 1

    async def drain(self) -> None:
        pass

    def close(self) -> None:
        self._closed = True

    async def wait_closed(self) -> None:
        pass


class _ReplayReader:
    """
    Fake StreamReader that serves recorded recv frames in order.
    Supports the same interface as asyncio.StreamReader.
    """

    def __init__(self, frames: list[dict]) -> None:
        # Concatenate all recv bytes into a single buffer
        self._buf = io.BytesIO(
            b"".join(
                bytes.fromhex(f["data"])
                for f in frames
                if f["dir"] == "recv"
            )
        )
        self._total = self._buf.seek(0, io.SEEK_END)
        self._buf.seek(0)

    def at_eof(self) -> bool:
        return self._buf.tell() >= self._total

    async def read(self, n: int = -1) -> bytes:
        if self.at_eof():
            return b""
        data = self._buf.read(n if n != -1 else self._total)
        return data

    async def readexactly(self, n: int) -> bytes:
        data = self._buf.read(n)
        if len(data) < n:
            raise CassetteExhaustedError(
                f"readexactly({n}) requested but only {len(data)} bytes remain in cassette"
            )
        return data

    async def readline(self) -> bytes:
        return self._buf.readline()


# ------------------------------------------------------------------ #
# TCPCassette — public API
# ------------------------------------------------------------------ #

class TCPCassette:
    """
    Context manager that patches asyncio.open_connection for the duration
    of the block, redirecting to either a recording or replay transport.

    Use via the class methods:
        TCPCassette.record(path, host, port)
        TCPCassette.replay(path)
        TCPCassette.open(path, mode, host, port)   # mode-aware
    """

    def __init__(
        self,
        path: Path | str,
        *,
        recording: bool,
        host: str | None = None,
        port: int | None = None,
        strict_send: bool = False,
    ) -> None:
        self.path = Path(path)
        self._recording = recording
        self._host = host
        self._port = port
        self._strict_send = strict_send
        self._frames: list[dict] = []
        self._reader: _RecordingReader | _ReplayReader | None = None
        self._writer: _RecordingWriter | _ReplayWriter | None = None
        self._real_open = asyncio.open_connection
        self._patch_target = None

    # ---------------------------------------------------------------- #
    # Class-method constructors
    # ---------------------------------------------------------------- #

    @classmethod
    def record(
        cls,
        path: Path | str,
        host: str,
        port: int,
        strict_send: bool = False,
    ) -> "TCPCassette":
        return cls(path, recording=True, host=host, port=port, strict_send=strict_send)

    @classmethod
    def replay(
        cls,
        path: Path | str,
        strict_send: bool = False,
    ) -> "TCPCassette":
        return cls(path, recording=False, strict_send=strict_send)

    @classmethod
    def open(
        cls,
        path: Path | str,
        mode: RecordMode | str,
        host: str | None = None,
        port: int | None = None,
        strict_send: bool = False,
    ) -> "TCPCassette":
        mode = RecordMode(mode)
        path = Path(path)
        if mode == RecordMode.ALL:
            recording = True
        elif mode == RecordMode.NONE:
            if not path.exists():
                raise CassetteNotFoundError(
                    f"Cassette not found (mode='none'): {path}"
                )
            recording = False
        else:  # NEW_EPISODES
            recording = not path.exists()
        return cls(
            path,
            recording=recording,
            host=host,
            port=port,
            strict_send=strict_send,
        )

    # ---------------------------------------------------------------- #
    # Async context manager
    # ---------------------------------------------------------------- #

    async def __aenter__(self) -> tuple[_RecordingReader | _ReplayReader,
                                        _RecordingWriter | _ReplayWriter]:
        if self._recording:
            assert self._host and self._port, "host and port required for recording"
            real_r, real_w = await self._real_open(self._host, self._port)
            self._reader = _RecordingReader(real_r, self._frames)
            self._writer = _RecordingWriter(real_w, self._frames)
        else:
            cassette_data = _load(self.path)
            self._frames = cassette_data["frames"]
            self._reader = _ReplayReader(self._frames)
            self._writer = _ReplayWriter(self._frames, strict=self._strict_send)

        # Patch asyncio.open_connection so that DAPSession (which calls it
        # internally) gets our fake reader/writer instead.
        self._install_patch()
        return self._reader, self._writer

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        self._remove_patch()
        if self._writer:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except Exception:
                pass
        if self._recording:
            _save(self.path, {
                "recorded_at": datetime.now(timezone.utc).isoformat(),
                "host": self._host,
                "port": self._port,
                "frames": self._frames,
            })

    # ---------------------------------------------------------------- #
    # asyncio.open_connection patch
    # ---------------------------------------------------------------- #

    def _install_patch(self) -> None:
        """
        Replace asyncio.open_connection globally for the duration of the
        cassette block.  DAPSession imports asyncio directly, so we patch
        the module attribute.
        """
        import dap_cli.session as session_mod

        self._patch_target = session_mod

        if self._recording:
            # During recording we let open_connection work normally;
            # the reader/writer wrappers handle interception.
            # But we still replace it so DAPSession uses our wrappers.
            reader = self._reader
            writer = self._writer

            async def _open_recording(host, port, **kw):
                return reader, writer

            session_mod.asyncio.open_connection = _open_recording
        else:
            reader = self._reader
            writer = self._writer

            async def _open_replay(host, port, **kw):
                return reader, writer

            session_mod.asyncio.open_connection = _open_replay

    def _remove_patch(self) -> None:
        if self._patch_target is not None:
            self._patch_target.asyncio.open_connection = self._real_open
            self._patch_target = None

    # ---------------------------------------------------------------- #
    # Introspection helpers
    # ---------------------------------------------------------------- #

    @property
    def send_count(self) -> int:
        return sum(1 for f in self._frames if f["dir"] == "send")

    @property
    def recv_count(self) -> int:
        return sum(1 for f in self._frames if f["dir"] == "recv")

    @property
    def send_bytes(self) -> int:
        return sum(len(bytes.fromhex(f["data"])) for f in self._frames if f["dir"] == "send")

    @property
    def recv_bytes(self) -> int:
        return sum(len(bytes.fromhex(f["data"])) for f in self._frames if f["dir"] == "recv")
