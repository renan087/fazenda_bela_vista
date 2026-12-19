"""Conferir e abrir o instalador do driver que a pessoa baixou do site do fabricante (Windows e Mac).

Não baixamos nem guardamos driver (decisão de 18/12/2026). A pessoa escolhe o arquivo numa janela do sistema; aqui
conferimos se ele tem assinatura digital válida de quem fabrica aquela marca e só então abrimos o instalador, que pede
a autorização do sistema (administrador no Windows, senha no Mac). Arquivo sem assinatura ou de outra empresa: recusado.
"""
from __future__ import annotations

import json
import os
import plistlib
import re
import subprocess
import unicodedata
from dataclasses import dataclass
from pathlib import Path

from scanner_agent import config

WINDOWS_EXT = {".exe", ".msi"}
MAC_EXT = {".pkg", ".mpkg", ".dmg", ".app"}


@dataclass
class Check:
    ok: bool
    message: str
    signer: str = ""
    path: str = ""  # o que vai ser aberto (no Mac, o instalador dentro do .dmg)


def _fold(text: str) -> str:
    text = unicodedata.normalize("NFKD", text or "").encode("ascii", "ignore").decode().lower()
    return re.sub(r"[^a-z0-9]+", " ", text).strip()


def signer_matches(brand_id: str, signer: str) -> bool:
    """O nome inteiro da empresa aparece no certificado (Canon não casa com Canonical)."""
    haystack = f" {_fold(signer)} "
    return any(f" {_fold(name)} " in haystack for name in config.DRIVER_SIGNERS.get(brand_id, ()))


def _run(cmd: list[str], timeout: int = 120) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)


# ---------------------------------------------------------------- Windows: Authenticode
def _windows_signature(path: str) -> tuple[bool, str]:
    script = ("$s = Get-AuthenticodeSignature -LiteralPath $env:SISFARM_ARQ; "
              "@{status = $s.Status.ToString(); signer = [string]$s.SignerCertificate.Subject} | ConvertTo-Json -Compress")
    env = {**os.environ, "SISFARM_ARQ": path}
    proc = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-Command", script],
                          capture_output=True, text=True, timeout=120, env=env)
    data = json.loads(proc.stdout or "{}")
    return data.get("status") == "Valid", data.get("signer") or ""


# ---------------------------------------------------------------- Mac: Gatekeeper (Developer ID + notarização)
def _mac_assess(path: str) -> tuple[bool, str]:
    kind = "execute" if path.endswith(".app") else "install"
    proc = _run(["spctl", "--assess", "--type", kind, "-vv", path])
    out = (proc.stderr or "") + (proc.stdout or "")
    origin = re.search(r"origin=(.+)", out)
    return proc.returncode == 0 and "accepted" in out, origin.group(1).strip() if origin else ""


def _mount_dmg(path: str) -> Path | None:
    proc = _run(["hdiutil", "attach", "-nobrowse", "-readonly", "-plist", path])
    if proc.returncode != 0:
        return None
    for entity in plistlib.loads(proc.stdout.encode()).get("system-entities", []):
        if entity.get("mount-point"):
            return Path(entity["mount-point"])
    return None


def _inside_dmg(path: str) -> Path | None:
    mount = _mount_dmg(path)
    if not mount:
        return None
    items = sorted(mount.iterdir(), key=lambda p: (p.suffix not in {".pkg", ".mpkg"}, p.name))
    return next((p for p in items if p.suffix in {".pkg", ".mpkg", ".app"}), None)


def verify(path: str, brand_id: str, system: str | None = None) -> Check:
    system = system or config.system()
    if brand_id not in config.DRIVER_SIGNERS:
        return Check(False, "Marca do scanner não reconhecida.")
    p = Path(path)
    ext = p.suffix.lower()
    if ext == ".zip":
        return Check(False, "O arquivo está compactado (.zip). Abra-o, e escolha o instalador que está dentro.")
    allowed = WINDOWS_EXT if system == "windows" else MAC_EXT
    if ext not in allowed:
        return Check(False, f"Este arquivo não é um instalador para {'Windows' if system == 'windows' else 'Mac'} "
                            f"(esperado: {', '.join(sorted(allowed))}).")
    if not p.exists():
        return Check(False, "Arquivo não encontrado.")
    target = str(p)
    check = _verify(p, ext, brand_id, system)
    if not check.ok and ext == ".dmg" and check.path:
        _run(["hdiutil", "detach", "-quiet", str(Path(check.path).parent)])  # recusado: desmonta
    return check


def _verify(p: Path, ext: str, brand_id: str, system: str) -> Check:
    target = str(p)
    try:
        if system == "windows":
            valid, signer = _windows_signature(target)
        else:
            if ext == ".dmg":
                inner = _inside_dmg(target)
                if inner is None:
                    return Check(False, "Não achamos o instalador dentro deste arquivo .dmg.")
                target = str(inner)
            valid, signer = _mac_assess(target)
    except Exception:
        return Check(False, "Não conseguimos conferir a assinatura deste arquivo. Tente de novo.")
    if not valid:
        return Check(False, "Este arquivo não tem assinatura digital válida. Por segurança, não vamos abrir. "
                            "Baixe o driver de novo, só pelo site oficial do fabricante.", signer, target)
    if not signer_matches(brand_id, signer):
        return Check(False, f"Este instalador é assinado por “{signer}”, que não é o fabricante deste scanner. "
                            "Por segurança, não vamos abrir.", signer, target)
    return Check(True, "Arquivo conferido: assinado pelo fabricante.", signer, target)


def choose_file(system: str | None = None) -> str | None:
    """Janela do sistema para a pessoa escolher o arquivo baixado. None = cancelou."""
    system = system or config.system()
    if system == "windows":
        script = ("Add-Type -AssemblyName System.Windows.Forms; $d = New-Object System.Windows.Forms.OpenFileDialog; "
                  "$d.Title = 'Escolha o driver do scanner que você baixou'; "
                  "$d.Filter = 'Instalador (*.exe;*.msi)|*.exe;*.msi'; "
                  "$d.InitialDirectory = [Environment]::GetFolderPath('UserProfile') + '\\Downloads'; "
                  "if ($d.ShowDialog() -eq 'OK') { $d.FileName }")
        proc = _run(["powershell", "-STA", "-NoProfile", "-Command", script], timeout=600)
    else:
        script = ('POSIX path of (choose file with prompt "Escolha o driver do scanner que você baixou" '
                  'default location (path to downloads folder))')
        proc = _run(["osascript", "-e", script], timeout=600)
    chosen = (proc.stdout or "").strip()
    return chosen.rstrip("/") or None


def open_installer(path: str, system: str | None = None) -> None:
    if (system or config.system()) == "windows":
        os.startfile(path)  # type: ignore[attr-defined]  # o próprio instalador pede a autorização do Windows
    else:
        subprocess.Popen(["open", path])
