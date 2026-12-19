"""Driver do scanner: só o site oficial do fabricante. Não guardamos nem repassamos driver (decisão de 18/12/2026).

O servidor diz qual é a página oficial, se ela está respondendo e como achar o driver certo. Quem baixa é a pessoa;
o SiSFarm Scanner (agente local) confere na máquina dela se o instalador é assinado pelo fabricante antes de abrir.
"""
from __future__ import annotations

import threading
import time
import urllib.error
import urllib.request
from typing import Any

from app.services import scanner_catalog as sc

CHECK_TTL = 600  # site do fabricante: consulta no máximo a cada 10 minutos
_cache: dict[str, tuple[float, bool]] = {}
_lock = threading.Lock()
_SYSTEM_NAME = {"windows": "Windows", "mac": "Mac"}


def _probe(url: str) -> bool:
    """O site respondeu? Qualquer resposta abaixo de 500 conta (403 de proteção contra robôs = site no ar)."""
    for method in ("HEAD", "GET"):
        req = urllib.request.Request(url, method=method, headers={"User-Agent": "Mozilla/5.0 (SiSFarm)"})
        try:
            with urllib.request.urlopen(req, timeout=6) as resp:
                return resp.status < 500
        except urllib.error.HTTPError as exc:
            if exc.code < 500 and exc.code != 405:
                return True
        except Exception:
            return False
    return False


def site_online(url: str) -> bool:
    now = time.monotonic()
    with _lock:
        hit = _cache.get(url)
        if hit and now - hit[0] < CHECK_TTL:
            return hit[1]
    online = _probe(url)
    with _lock:
        _cache[url] = (now, online)
    return online


def how_to_find(brand: sc.Brand, model: sc.Model, system: str) -> list[str]:
    name = f"{brand.name.split(' (')[0]} {model.name}" if not model.generic else brand.name.split(" (")[0]
    return [
        f"Pesquise na internet: “{name} driver {_SYSTEM_NAME[system]}”.",
        "Abra só o resultado do site oficial da marca (o endereço tem o nome do fabricante). Evite sites de “drivers grátis”.",
        f"Na página de suporte, escolha o modelo e o sistema {_SYSTEM_NAME[system]} e baixe o pacote do driver do scanner (TWAIN ou ‘driver básico’)."
        if system == "windows" else
        f"Na página de suporte, escolha o modelo e o sistema macOS e baixe o driver do scanner (ICA ou TWAIN).",
        "Volte aqui e clique em “Instalar o driver baixado”: o SiSFarm Scanner confere se o arquivo é mesmo do fabricante antes de abrir.",
    ]


def driver_help(model_id: str, system: str | None, check_site: bool = True) -> dict[str, Any] | None:
    found = sc.find_model(model_id)
    if not found:
        return None
    brand, model = found
    info = sc.model_info(brand, model, system or "windows")
    system = "mac" if (system or "").lower().startswith("mac") else "windows"
    url = info["driver_page"]
    online = site_online(url) if (url and check_site) else None
    if not url:
        message = "Não temos a página oficial deste fabricante. Siga o passo a passo abaixo para achar o driver."
    elif online is False:
        message = ("O site do fabricante não está respondendo agora. Tente de novo mais tarde "
                   "ou siga o passo a passo abaixo para achar o driver por outro caminho do próprio fabricante.")
    else:
        message = "Baixe o driver no site oficial do fabricante."
    return {
        "model": info["label"], "brand_id": brand.id, "system": system, "supported": info["supported"],
        "warnings": info["warnings"], "official": {"url": url, "online": online},
        "message": message, "how_to": how_to_find(brand, model, system),
        "signers": list(brand.driver_signers),
    }
