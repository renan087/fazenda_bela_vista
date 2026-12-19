"""Lista de USB do sistema: acha o scanner ligado mesmo sem driver (aí a tela mostra onde baixar o driver).

Só sai da máquina o que é de fabricante de scanner (config.SCANNER_USB_VENDORS)."""
from __future__ import annotations

import json
import re
import subprocess

from scanner_agent import config
from scanner_agent.backends import device

_WIN_ID = re.compile(r"USB\\VID_([0-9A-F]{4})&PID_([0-9A-F]{4})", re.IGNORECASE)
_HEX = re.compile(r"0x([0-9a-f]{1,4})", re.IGNORECASE)
_NO_WINDOW = 0x08000000  # CREATE_NO_WINDOW: sem piscar janela preta no Windows


def _run(cmd: list[str], timeout: float = 15) -> str:
    kwargs = {"creationflags": _NO_WINDOW} if config.system() == "windows" else {}
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, **kwargs)
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return out.stdout if out.returncode == 0 else ""


def _hex4(raw: str) -> str:
    m = _HEX.search(raw or "")
    return m.group(1).lower().zfill(4) if m else ""


def parse_mac(data: dict) -> list[dict[str, str]]:
    """system_profiler: SPUSBHostDataType (macOS 15+) ou SPUSBDataType (antigos), com aparelhos aninhados em _items."""
    out = []

    def walk(items):
        for item in items or []:
            vendor = _hex4(item.get("USBDeviceKeyVendorID") or item.get("vendor_id") or "")
            product = _hex4(item.get("USBDeviceKeyProductID") or item.get("product_id") or "")
            if vendor:
                out.append(device("usb", item.get("_name", ""), usb_vendor_id=vendor, usb_product_id=product,
                                  manufacturer=item.get("USBDeviceKeyVendorName") or item.get("manufacturer") or "",
                                  address=item.get("USBKeyLocationID") or item.get("location_id") or ""))
            walk(item.get("_items"))

    for key in ("SPUSBHostDataType", "SPUSBDataType"):
        walk(data.get(key))
    return out


def parse_windows(data) -> list[dict[str, str]]:
    rows = data if isinstance(data, list) else [data] if isinstance(data, dict) else []
    out = []
    for row in rows:
        m = _WIN_ID.search(str(row.get("DeviceID") or ""))
        if m:
            out.append(device("usb", str(row.get("Name") or ""), manufacturer=str(row.get("Manufacturer") or ""),
                              usb_vendor_id=m.group(1).lower(), usb_product_id=m.group(2).lower(),
                              address=str(row.get("DeviceID") or "")))
    return out


def _only_scanners(devices: list[dict[str, str]]) -> list[dict[str, str]]:
    seen, out = set(), []
    for dev in devices:
        key = (dev["usb_vendor_id"], dev["usb_product_id"])
        if dev["usb_vendor_id"] in config.SCANNER_USB_VENDORS and key not in seen:
            seen.add(key)  # o Windows lista cada interface (MI_00, MI_01...) do mesmo aparelho
            out.append(dev)
    return out


def discover() -> list[dict[str, str]]:
    system = config.system()
    if system == "mac":
        devices = []
        for kind in ("SPUSBHostDataType", "SPUSBDataType"):
            raw = _run(["system_profiler", kind, "-json"])
            if raw:
                devices += parse_mac(json.loads(raw))
        return _only_scanners(devices)
    if system == "windows":
        script = ("Get-CimInstance Win32_PnPEntity | Where-Object { $_.DeviceID -like 'USB\\VID_*' } | "
                  "Select-Object Name,Manufacturer,DeviceID | ConvertTo-Json -Compress")
        raw = _run(["powershell", "-NoProfile", "-NonInteractive", "-Command", script], timeout=30)
        return _only_scanners(parse_windows(json.loads(raw))) if raw.strip() else []
    return []
