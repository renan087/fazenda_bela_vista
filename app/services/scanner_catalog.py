"""Catálogo de scanners e reconhecimento dos aparelhos que o agente local (SiSFarm Scanner) encontrou.

O servidor não enxerga o scanner: quem procura é o agente, na máquina da pessoa (TWAIN/WIA no Windows, ICA/SANE no Mac,
eSCL na rede e a lista de USB). Ele manda o que achou e aqui cada aparelho ganha marca, modelo, protocolos e o link do
driver oficial. Achou algum que escaneia → detecção automática; não achou → a tela mostra a lista do catálogo para escolher.
"""
from __future__ import annotations

import json
import re
import unicodedata
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

CATALOG_PATH = Path(__file__).resolve().parent.parent / "data" / "scanners.json"
SYSTEMS = ("windows", "mac")
PROTOCOLS = {"twain", "wia", "isis", "ica", "sane", "escl"}
# protocolo preferido quando o mesmo aparelho aparece por mais de um caminho
_PREFERENCE = {"windows": ("twain", "wia", "escl", "isis"), "mac": ("ica", "escl", "twain", "sane")}
_SOURCES = PROTOCOLS | {"usb"}  # "usb" = só apareceu na lista de USB (sem driver)
_SYSTEM_NAME = {"windows": "Windows", "mac": "Mac"}


class ScannerCatalogError(ValueError):
    pass


def fold(text: str) -> str:
    """minúsculas, sem acento, só letras e números separados por espaço: "HP Smart-Tank 510 Series" → "hp smart tank 510 series"."""
    text = unicodedata.normalize("NFKD", str(text or "")).encode("ascii", "ignore").decode().lower()
    return " ".join(re.findall(r"[a-z0-9]+", text))


def _has(haystack: str, needle: str) -> bool:
    return bool(needle) and f" {needle} " in f" {haystack} "


def _hex(value: Any) -> str:
    raw = str(value or "").strip().lower().removeprefix("0x")
    if isinstance(value, int):
        raw = f"{value:04x}"
    return raw.zfill(4) if re.fullmatch(r"[0-9a-f]{1,4}", raw) else ""


@dataclass(frozen=True)
class Model:
    id: str
    brand_id: str
    name: str
    aliases: tuple[str, ...]
    kind: str
    adf: bool
    duplex: bool
    connections: tuple[str, ...]
    dpi: int
    protocols: dict[str, tuple[str, ...]]
    usb_product_ids: tuple[str, ...]
    generic: bool = False
    note: str = ""
    mac_alternative: str = ""


@dataclass(frozen=True)
class Brand:
    id: str
    name: str
    aliases: tuple[str, ...]
    usb_vendor_ids: tuple[str, ...]
    driver_page: dict[str, str]
    models: tuple[Model, ...]
    driver_signers: tuple[str, ...] = ()  # quem assina o instalador do driver (Windows: certificado; Mac: Developer ID)


@lru_cache(maxsize=1)
def brands() -> tuple[Brand, ...]:
    data = json.loads(CATALOG_PATH.read_text(encoding="utf-8"))
    out = []
    for b in data["brands"]:
        models = tuple(
            Model(
                id=m["id"], brand_id=b["id"], name=m["name"], aliases=tuple(fold(a) for a in m.get("aliases", [])),
                kind=m.get("kind", ""), adf=bool(m.get("adf")), duplex=bool(m.get("duplex")),
                connections=tuple(m.get("connections", [])), dpi=int(m.get("dpi") or 300),
                protocols={s: tuple(m.get("protocols", {}).get(s, [])) for s in SYSTEMS},
                usb_product_ids=tuple(_hex(p) for p in m.get("usb_product_ids", [])),
                generic=bool(m.get("generic")), note=m.get("note", ""), mac_alternative=m.get("mac_alternative", ""),
            )
            for m in b["models"]
        )
        out.append(Brand(id=b["id"], name=b["name"], aliases=tuple(fold(a) for a in b.get("aliases", [])),
                         usb_vendor_ids=tuple(_hex(v) for v in b.get("usb_vendor_ids", [])),
                         driver_page=dict(b.get("driver_page", {})), models=models,
                         driver_signers=tuple(b.get("driver_signers", []))))
    return tuple(out)


def find_model(model_id: str) -> tuple[Brand, Model] | None:
    for brand in brands():
        for model in brand.models:
            if model.id == model_id:
                return brand, model
    return None


def _system(system: str | None) -> str:
    value = (system or "windows").strip().lower()
    if value in {"win", "windows"}:
        return "windows"
    if value in {"mac", "macos", "darwin", "osx"}:
        return "mac"
    raise ScannerCatalogError("Sistema não reconhecido: use windows ou mac.")


def model_info(brand: Brand, model: Model, system: str) -> dict[str, Any]:
    """O que a tela e o agente precisam de um modelo, já no sistema da pessoa."""
    system = _system(system)
    protocols = list(model.protocols.get(system, ()))
    warnings = []
    if model.note:
        warnings.append(model.note)
    if not protocols and not model.note:
        alt = find_model(model.mac_alternative) if model.mac_alternative else None
        tip = f" Para {_SYSTEM_NAME[system]}, o modelo certo é o {alt[1].name}." if alt else ""
        warnings.append(f"Este modelo não tem driver para {_SYSTEM_NAME[system]}.{tip}")
    return {
        "id": model.id, "brand": brand.name, "brand_id": brand.id, "name": model.name, "label": f"{brand.name} {model.name}",
        "kind": model.kind, "adf": model.adf, "duplex": model.duplex, "connections": list(model.connections), "dpi": model.dpi,
        "protocols": protocols, "supported": bool(protocols), "generic": model.generic,
        "driver_page": brand.driver_page.get(system, ""), "warnings": warnings,
    }


def catalog(system: str | None = None, query: str = "") -> dict[str, Any]:
    """Lista para a pessoa escolher, por marca; `query` filtra por marca ou modelo."""
    system = _system(system)
    q = fold(query)
    out = []
    for brand in brands():
        brand_hit = not q or q in fold(brand.name) or any(q in a for a in brand.aliases)
        models = [model_info(brand, m, system) for m in brand.models
                  if brand_hit or q in fold(m.name) or any(q in a for a in m.aliases)]
        models.sort(key=lambda m: (m["generic"], not m["supported"]))  # "Outro scanner…" e sem driver no fim
        if models:
            out.append({"id": brand.id, "name": brand.name, "driver_page": brand.driver_page.get(system, ""), "models": models})
    return {"system": system, "brands": out}


# --------------------------------------------------------------------------- reconhecimento

def _match_brand(text: str, vendor_id: str) -> Brand | None:
    for brand in brands():
        if vendor_id and vendor_id in brand.usb_vendor_ids:
            return brand
    hits = [(len(a), b) for b in brands() for a in b.aliases if _has(text, a)]
    return max(hits, key=lambda h: h[0])[1] if hits else None


def _match_model(text: str, brand: Brand | None, product_id: str) -> tuple[Model | None, float]:
    """Modelo e confiança: código USB 1,0; nome do modelo 0,9; só a família ("Outro scanner HP") 0,6."""
    pool = brand.models if brand else tuple(m for b in brands() for m in b.models)
    if product_id and brand:
        for model in pool:
            if product_id in model.usb_product_ids:
                return model, 1.0
    best: tuple[tuple[bool, int], Model] | None = None  # modelo certo ganha da família; depois, o nome mais longo
    for model in pool:
        if model.generic and not brand:
            continue  # "dcp", "fi", "mx"... só valem com a marca certa
        for alias in model.aliases:
            if not brand and not re.search(r"\d", alias):
                continue  # sem marca, só nome com número de modelo
            rank = (not model.generic, len(alias))
            if _has(text, alias) and (best is None or rank > best[0]):
                best = (rank, model)
    if best:
        return best[1], 0.6 if best[1].generic else 0.9
    if brand:
        generic = next((m for m in brand.models if m.generic), None)
        return generic, 0.4
    return None, 0.0


def _clean_device(raw: dict[str, Any]) -> dict[str, Any]:
    source = str(raw.get("source") or "").strip().lower()
    if source not in _SOURCES:
        raise ScannerCatalogError(f"Origem do aparelho não reconhecida: {source or 'vazia'}.")
    return {
        "source": source,
        "name": str(raw.get("name") or "").strip()[:200],
        "manufacturer": str(raw.get("manufacturer") or "").strip()[:120],
        "model": str(raw.get("model") or "").strip()[:120],
        "usb_vendor_id": _hex(raw.get("usb_vendor_id")),
        "usb_product_id": _hex(raw.get("usb_product_id")),
        "address": str(raw.get("address") or "").strip()[:200],  # id do driver, porta USB ou endereço na rede
    }


def identify(devices: list[dict[str, Any]], system: str | None = None) -> dict[str, Any]:
    """Junta o que o agente achou (o mesmo aparelho pode vir por TWAIN e WIA), reconhece cada um e diz se dá para escanear."""
    system = _system(system)
    if not isinstance(devices, list):
        raise ScannerCatalogError("Lista de aparelhos inválida.")
    grouped: dict[str, dict[str, Any]] = {}
    for raw in devices[:50]:
        if not isinstance(raw, dict):
            continue
        dev = _clean_device(raw)
        text = fold(" ".join((dev["manufacturer"], dev["model"], dev["name"])))
        brand = _match_brand(text, dev["usb_vendor_id"])
        model, confidence = _match_model(text, brand, dev["usb_product_id"])
        if model and not brand:
            brand = next(b for b in brands() if b.id == model.brand_id)
        key = model.id if model and not model.generic else (dev["address"] or text or dev["usb_vendor_id"] + dev["usb_product_id"])
        usable = dev["source"] != "usb" and (dev["source"] == "escl" or dev["source"] in {"twain", "wia", "isis"} and system == "windows"
                                             or dev["source"] in {"ica", "sane", "twain"} and system == "mac")
        item = grouped.setdefault(key, {"name": dev["name"] or dev["model"] or (model.name if model else "Scanner"),
                                        "routes": [], "model": None, "confidence": 0.0, "brand": brand})
        if confidence > item["confidence"]:
            item.update(model=model, confidence=confidence, brand=brand)
        item["routes"].append({"source": dev["source"], "address": dev["address"], "usable": usable})

    found = []
    for item in grouped.values():
        brand, model = item["brand"], item["model"]
        routes = sorted((r for r in item["routes"] if r["usable"]),
                        key=lambda r: _PREFERENCE[system].index(r["source"]) if r["source"] in _PREFERENCE[system] else 9)
        info = model_info(brand, model, system) if brand and model else None
        warnings = list(info["warnings"]) if info else []
        needs_driver = not routes
        if needs_driver:
            where = f" Instale o driver em {info['driver_page']} e procure de novo." if info and info["driver_page"] else ""
            warnings.append(f"O scanner está ligado, mas falta o driver no {_SYSTEM_NAME[system]}.{where}")
        found.append({
            "name": item["name"], "model": info, "confidence": round(item["confidence"], 2),
            "usable": bool(routes), "needs_driver": needs_driver,
            "route": routes[0] if routes else None, "routes": routes, "warnings": warnings,
        })
    found.sort(key=lambda d: (not d["usable"], -d["confidence"]))
    usable = [d for d in found if d["usable"]]
    return {
        "system": system,
        "devices": found,
        "selected": usable[0] if len(usable) == 1 else None,  # um só: já escolhido; vários: a pessoa escolhe entre eles
        "choose_from_list": not usable,  # nenhum que escaneie: mostrar o catálogo
    }
