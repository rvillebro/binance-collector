"""Systemd sd_notify integration: protocol notifications and async watchdog."""

__version__ = "0.1.0"

from sd_notify.systemd import AsyncWatchdog, SystemdManager

__all__ = ["AsyncWatchdog", "SystemdManager"]
