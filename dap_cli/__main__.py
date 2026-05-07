"""Entry point for running the daemon via `python -m dap_cli.daemon`."""
import asyncio
import sys
from .daemon import DAPDaemon


async def main():
    daemon = DAPDaemon()
    try:
        await daemon.start()
    except KeyboardInterrupt:
        await daemon.stop()


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "daemon":
        asyncio.run(main())
    else:
        # If running as module, assume daemon mode
        asyncio.run(main())
