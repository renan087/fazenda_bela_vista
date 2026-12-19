"""Digitalizar (SiSGeo): o que o documento lido pode levar para o cadastro do imóvel, campo a campo.

Nada muda sozinho: a tela mostra "ficha hoje → lido no documento" e a pessoa marca o que vai. Campo vazio na ficha vem
marcado; igual aparece como "já está assim"; o que substitui um valor já preenchido vem desmarcado.
"""
from __future__ import annotations

import re
from typing import Any, Callable

from app.models.area_record import AreaProperty
from app.services.area_records import digits

Reading = dict[str, Any]


def _extra(key: str) -> Callable[[Reading], str]:
    return lambda r: str((r.get("extra") or {}).get(key) or "").strip()


def _number(r: Reading) -> str:
    return str(r.get("number") or "").strip()


def _area(value: Any) -> str:
    """"42,3456 ha" / "42.3456" → "42,35"; vazio se não for número."""
    raw = str(value or "").strip()
    m = re.search(r"\d[\d.]*(?:,\d+)?|\d+(?:\.\d+)?", raw)
    if not m:
        return ""
    txt = m.group(0)
    num = float(txt.replace(".", "").replace(",", ".")) if "," in txt else float(txt) if txt.count(".") <= 1 else float(txt.replace(".", ""))
    return f"{num:.2f}".replace(".", ",") if num > 0 else ""


# kind lido → [(campo do imóvel, rótulo, como tirar do que foi lido, como comparar)]
_CODE = digits
_TEXT = lambda v: re.sub(r"\s+", " ", str(v or "")).strip().upper()  # noqa: E731
FIELDS: dict[str, list[tuple[str, str, Callable[[Reading], str], Callable[[Any], str]]]] = {
    "ccir": [("ccir_number", "Código do imóvel (CCIR)", _number, _CODE)],
    "cnd_itr": [("itr_number", "CIB / NIRF (número na Receita)", _extra("cib"), _CODE)],
    "ditr": [("itr_number", "CIB / NIRF (número na Receita)", _extra("cib"), _CODE)],
    "car_recibo": [("car_number", "Número do CAR", _number, _TEXT)],
    "car_demonstrativo": [("car_number", "Número do CAR", _number, _TEXT)],
    "matricula": [("registration", "Matrícula", _number, _CODE), ("registry_office", "Cartório de registro", _extra("office"), _TEXT)],
    "escritura": [("registration", "Matrícula", _extra("matricula"), _CODE),
                  ("declared_area_ha", "Área total (ha)", lambda r: _area((r.get("extra") or {}).get("area_ha")), lambda v: _area(v))],
}


def _shown(key: str, value: Any) -> str:
    if value in (None, ""):
        return ""
    return _area(value) if key == "declared_area_ha" else str(value)


def changes(prop: AreaProperty, reading: Reading | None) -> list[dict[str, Any]]:
    """Campos do imóvel que o documento lido traz: antes, lido e a situação (igual, vazio na ficha ou substitui)."""
    r = reading or {}
    out = []
    for key, label, take, same in FIELDS.get(str(r.get("kind") or ""), []):
        after = take(r)
        if not after:
            continue
        before = _shown(key, getattr(prop, key, None))
        state = "igual" if before and same(before) == same(after) else "vazio" if not before else "substitui"
        out.append({"key": key, "label": label, "before": before, "after": after, "state": state})
    return out


def apply(prop: AreaProperty, reading: Reading | None, keys: list[str]) -> int:
    """Leva para o imóvel só os campos marcados; devolve quantos mudaram."""
    chosen = {str(k) for k in keys or []}
    count = 0
    for item in changes(prop, reading):
        if item["key"] not in chosen or item["state"] == "igual":
            continue
        value: Any = item["after"]
        if item["key"] == "declared_area_ha":
            value = float(value.replace(",", "."))
        else:
            value = value[:180 if item["key"] == "registry_office" else 120 if item["key"] == "registration" else 80]
        setattr(prop, item["key"], value)
        count += 1
    return count
