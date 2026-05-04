"""
pytest plugin for vcr_tcp.

Registers the @pytest.mark.vcr_tcp marker and provides:

  - vcr_tcp_record_mode fixture  (session-scoped, driven by --vcr-tcp-record CLI option)
  - vcr_tcp_cassette_dir fixture (override per module/test)
  - vcr_tcp fixture              (the active TCPCassette for the current test)

Marker usage:
    @pytest.mark.vcr_tcp
    async def test_something():
        async with DAPSession(...) as s:
            ...

    # Custom cassette path:
    @pytest.mark.vcr_tcp(cassette="my_cassette.json")
    async def test_something():
        ...

    # Override record mode for one test:
    @pytest.mark.vcr_tcp(record_mode="all")
    async def test_something():
        ...

CLI option:
    pytest --vcr-tcp-record=all    # re-record everything
    pytest --vcr-tcp-record=none   # replay only, fail if missing
    pytest                         # default: new_episodes

Cassette path resolution (in order of precedence):
    1. marker kwarg:  @pytest.mark.vcr_tcp(cassette="path/to/file.json")
    2. vcr_tcp_cassette_dir fixture  (default: tests/cassettes/<module_stem>/)
    3. filename: <test_function_name>.json
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

from .cassette import RecordMode, TCPCassette


# ------------------------------------------------------------------ #
# Plugin registration helpers
# ------------------------------------------------------------------ #

def pytest_addoption(parser):
    parser.addoption(
        "--vcr-tcp-record",
        action="store",
        default="new_episodes",
        choices=["none", "new_episodes", "all"],
        help="vcr_tcp record mode: none | new_episodes (default) | all",
    )


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "vcr_tcp: record/replay raw TCP traffic for this test. "
        "Args: cassette=<path>, record_mode=<mode>, host=<str>, port=<int>, strict_send=<bool>",
    )


# ------------------------------------------------------------------ #
# Fixtures
# ------------------------------------------------------------------ #

@pytest.fixture(scope="session")
def vcr_tcp_record_mode(request) -> RecordMode:
    """Session-scoped record mode, driven by --vcr-tcp-record CLI option."""
    return RecordMode(request.config.getoption("--vcr-tcp-record"))


@pytest.fixture
def vcr_tcp_cassette_dir(request) -> Path:
    """
    Default cassette directory: tests/cassettes/<module_stem>/
    Override in conftest.py or per-module:

        @pytest.fixture
        def vcr_tcp_cassette_dir():
            return Path("my/cassettes")
    """
    module_path = Path(request.fspath)
    # Strip leading 'test_' from module stem for cleaner directory names
    stem = re.sub(r"^test_", "", module_path.stem)
    return module_path.parent / "cassettes" / stem


@pytest.fixture
def vcr_tcp(request, vcr_tcp_record_mode, vcr_tcp_cassette_dir) -> TCPCassette | None:
    """
    Active TCPCassette for the current test, or None if the test is not
    marked with @pytest.mark.vcr_tcp.

    The cassette is opened before the test and closed (saving if recording)
    after.  The DAPSession transport is patched for the duration of the test.

    This fixture is synchronous because pytest fixture teardown runs outside
    the asyncio loop.  The cassette save is done synchronously via __exit__
    (a sync wrapper is used internally).
    """
    marker = request.node.get_closest_marker("vcr_tcp")
    if marker is None:
        yield None
        return

    # ---- resolve marker kwargs ----
    marker_kwargs = marker.kwargs if marker.kwargs else {}
    cassette_path_override = marker_kwargs.get("cassette")
    mode_override = marker_kwargs.get("record_mode")
    host = marker_kwargs.get("host")
    port = marker_kwargs.get("port")
    strict_send = marker_kwargs.get("strict_send", False)

    mode = RecordMode(mode_override) if mode_override else vcr_tcp_record_mode

    # ---- resolve cassette path ----
    if cassette_path_override:
        cassette_path = Path(cassette_path_override)
    else:
        test_name = re.sub(r"\[.*\]$", "", request.node.name)  # strip parametrize suffix
        cassette_path = vcr_tcp_cassette_dir / f"{test_name}.json"

    cassette = TCPCassette.open(
        cassette_path,
        mode=mode,
        host=host,
        port=port,
        strict_send=strict_send,
    )

    # Install the asyncio patch synchronously (the patch itself is sync).
    # The actual connection (real or fake) happens inside the test when
    # DAPSession.__aenter__ calls asyncio.open_connection.
    cassette._install_patch()

    yield cassette

    cassette._remove_patch()
    if cassette._writer:
        cassette._writer.close()
    if cassette._recording:
        from .cassette import _save
        _save(cassette.path, {
            "recorded_at": __import__("datetime").datetime.now(
                __import__("datetime").timezone.utc
            ).isoformat(),
            "host": cassette._host,
            "port": cassette._port,
            "frames": cassette._frames,
        })
