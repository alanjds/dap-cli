"""
vcr_tcp — record/replay for raw asyncio TCP connections.

Reusable module, no dependency on vcrpy or pytest.
Can be used standalone or via the included pytest plugin.

Cassette format (JSON):
    {
      "recorded_at": "<ISO-8601>",
      "host": "127.0.0.1",
      "port": 5678,
      "frames": [
        {"dir": "send", "data": "436f6e74656e74..."},
        {"dir": "recv", "data": "436f6e74656e74..."},
        ...
      ]
    }

Record modes (same semantics as vcrpy):
    "none"         — replay only; error if cassette missing
    "new_episodes" — replay existing; record if cassette missing
    "all"          — always record (overwrites cassette)

Usage (standalone):
    from vcr_tcp import TCPCassette

    async with TCPCassette.record("cassette.json", host, port) as (r, w):
        w.write(b"hello")
        data = await r.read(1024)

    async with TCPCassette.replay("cassette.json") as (r, w):
        w.write(b"hello")          # no-op, just advances frame pointer
        data = await r.read(1024)  # returns recorded bytes

Usage (pytest):  see pytest_plugin.py
"""
from .cassette import TCPCassette, RecordMode
from .errors import CassetteNotFoundError, UnexpectedSendError, CassetteExhaustedError

__all__ = [
    "TCPCassette",
    "RecordMode",
    "CassetteNotFoundError",
    "UnexpectedSendError",
    "CassetteExhaustedError",
]
