"""Abrir junto com o computador. Windows: lista de programas que iniciam com o usuário (registro, sem pedir administrador).
Mac: item em ~/Library/LaunchAgents. Os dois valem só para o usuário que instalou."""
from __future__ import annotations

import plistlib
import subprocess
import sys
from pathlib import Path

from scanner_agent import config

NAME = "SiSFarm Scanner"
LABEL = "br.com.sisfarm.scanner"
_RUN_KEY = r"Software\Microsoft\Windows\CurrentVersion\Run"


def command() -> list[str]:
    """Como abrir o agente: o programa instalado ou, em desenvolvimento, o Python com o módulo."""
    if getattr(sys, "frozen", False):
        return [sys.executable]
    return [sys.executable, "-m", "scanner_agent"]


def _plist_path(home: Path | None = None) -> Path:
    return (home or Path.home()) / "Library" / "LaunchAgents" / f"{LABEL}.plist"


def is_enabled(home: Path | None = None) -> bool:
    if config.system() == "windows":
        import winreg

        try:
            with winreg.OpenKey(winreg.HKEY_CURRENT_USER, _RUN_KEY) as key:
                winreg.QueryValueEx(key, NAME)
            return True
        except OSError:
            return False
    if config.system() == "mac":
        return _plist_path(home).exists()
    return False


def enable(home: Path | None = None, cmd: list[str] | None = None) -> None:
    cmd = cmd or command()
    if config.system() == "windows":
        import winreg

        line = " ".join(f'"{part}"' for part in cmd)
        with winreg.OpenKey(winreg.HKEY_CURRENT_USER, _RUN_KEY, 0, winreg.KEY_SET_VALUE) as key:
            winreg.SetValueEx(key, NAME, 0, winreg.REG_SZ, line)
    elif config.system() == "mac":
        path = _plist_path(home)
        path.parent.mkdir(parents=True, exist_ok=True)
        data = {"Label": LABEL, "ProgramArguments": cmd, "RunAtLoad": True, "ProcessType": "Interactive",
                "LimitLoadToSessionType": "Aqua"}
        path.write_bytes(plistlib.dumps(data))


def disable(home: Path | None = None) -> None:
    if config.system() == "windows":
        import winreg

        try:
            with winreg.OpenKey(winreg.HKEY_CURRENT_USER, _RUN_KEY, 0, winreg.KEY_SET_VALUE) as key:
                winreg.DeleteValue(key, NAME)
        except OSError:
            pass
    elif config.system() == "mac":
        path = _plist_path(home)
        if path.exists():
            subprocess.run(["launchctl", "bootout", f"gui/{_uid()}", str(path)], capture_output=True)
            path.unlink(missing_ok=True)


def _uid() -> int:
    import os

    return os.getuid()


def first_run_default(marker: Path | None = None) -> None:
    """Mac: na primeira vez que o programa instalado abre, liga o "abrir junto com o computador" (a pessoa desliga no menu).
    No Windows quem decide é a caixinha do instalador."""
    if not getattr(sys, "frozen", False) or config.system() != "mac":
        return
    marker = marker or config.data_dir() / "primeira-vez.ok"
    if marker.exists():
        return
    try:
        enable()
    finally:
        marker.write_text("1", encoding="utf-8")
