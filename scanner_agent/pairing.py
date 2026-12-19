"""Autorização de cada site: na primeira vez a pessoa diz "Permitir" numa janela do próprio sistema e o site recebe uma
chave. O agente guarda só o resumo (SHA-256) da chave; sem ela, nenhum site lista nem usa o scanner."""
from __future__ import annotations

import hashlib
import hmac
import json
import secrets
import subprocess
import threading
from collections.abc import Callable
from pathlib import Path

from scanner_agent import config

Ask = Callable[[str], bool]


def _digest(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def ask_native(question: str) -> bool:
    """Pergunta Sim/Não numa janela do sistema, à frente das outras. Sem resposta em 2 minutos vale Não."""
    if config.system() == "windows":
        import ctypes

        MB_YESNO, MB_ICONQUESTION, MB_TOPMOST, MB_SETFOREGROUND, IDYES = 0x4, 0x20, 0x40000, 0x10000, 6
        flags = MB_YESNO | MB_ICONQUESTION | MB_TOPMOST | MB_SETFOREGROUND
        return ctypes.windll.user32.MessageBoxW(None, question, "SiSFarm Scanner", flags) == IDYES
    if config.system() == "mac":
        text = question.replace("\\", "\\\\").replace('"', '\\"')
        script = (f'display dialog "{text}" with title "SiSFarm Scanner" buttons {{"Não permitir", "Permitir"}} '
                  'default button "Permitir" cancel button "Não permitir" with icon note giving up after 120')
        try:
            out = subprocess.run(["osascript", "-e", script], capture_output=True, text=True, timeout=130)
        except (OSError, subprocess.TimeoutExpired):
            return False
        return out.returncode == 0 and "Permitir" in out.stdout and "gave up:true" not in out.stdout
    return False


class Pairing:
    def __init__(self, path: Path | None = None, ask: Ask = ask_native):
        self.path = path or config.data_dir() / "sites.json"
        self.ask = ask
        self._lock = threading.Lock()  # uma janela de autorização por vez

    def _load(self) -> dict[str, str]:
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            return {str(k): str(v) for k, v in data.items()} if isinstance(data, dict) else {}
        except (OSError, ValueError):
            return {}

    def _save(self, data: dict[str, str]) -> None:
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, indent=1), encoding="utf-8")
        tmp.replace(self.path)

    def is_paired(self, origin: str) -> bool:
        return origin in self._load()

    def check(self, origin: str, token: str) -> bool:
        stored = self._load().get(origin)
        return bool(stored and token) and hmac.compare_digest(stored, _digest(token))

    def pair(self, origin: str) -> str | None:
        """Nova chave para o site, se a pessoa permitir; a chave antiga (se havia) deixa de valer."""
        if not self._lock.acquire(blocking=False):
            return None
        try:
            host = origin.split("://", 1)[-1]
            if not self.ask(f"O site {host} quer usar o scanner deste computador para digitalizar documentos.\n\nPermitir?"):
                return None
            token = secrets.token_urlsafe(32)
            data = self._load()
            data[origin] = _digest(token)
            self._save(data)
            return token
        finally:
            self._lock.release()

    def forget(self, origin: str) -> None:
        data = self._load()
        if data.pop(origin, None) is not None:
            self._save(data)
