"""Configuration utilities for dap-cli, including cross-platform paths."""
from pathlib import Path

from platformdirs import user_config_dir


def get_daemon_socket_path() -> Path:
    """Get cross-platform daemon socket path.

    Returns:
        Path to daemon socket file, respecting platform conventions:
        - Linux: $XDG_CONFIG_HOME/dap-cli/daemon.sock (default ~/.config/dap-cli/daemon.sock)
        - macOS: ~/Library/Application Support/dap-cli/daemon.sock
        - Windows: %APPDATA%/dap-cli/daemon.sock
    """
    config_dir = Path(user_config_dir("dap-cli", ensure_exists=True))
    return config_dir / "daemon.sock"


def get_daemon_lock_path() -> Path:
    """Get cross-platform daemon lock file path.

    Returns:
        Path to daemon lock file, respecting platform conventions:
        - Linux: $XDG_CONFIG_HOME/dap-cli/daemon.lock (default ~/.config/dap-cli/daemon.lock)
        - macOS: ~/Library/Application Support/dap-cli/daemon.lock
        - Windows: %APPDATA%/dap-cli/daemon.lock
    """
    config_dir = Path(user_config_dir("dap-cli", ensure_exists=True))
    return config_dir / "daemon.lock"
