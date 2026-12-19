"""Systemd sd_notify integration: protocol notifications and async watchdog."""

import importlib.metadata

from sd_notify.systemd import AsyncWatchdog, SystemdManager

__all__ = ["AsyncWatchdog", "SystemdManager"]

__version__ = importlib.metadata.version("sd-notify")
