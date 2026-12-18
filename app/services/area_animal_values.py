"""Valor dos animais (Configurações do SiSGeo): o valor por animal de cada categoria, por espécie, com valor próprio por raça.

A relação de semoventes usa este valor para preencher o "Valor por animal" quando a pessoa escolhe a categoria (e a raça);
ela pode trocar o valor só para aquele grupo. Vale para todos os clientes da empresa. Fica na linha da empresa de
area_pasture_setups (property_id nulo), chave "valores": {espécie: {categoria: {"v": 4200.0, "racas": {"Nelore": 4500.0}}}}.
Desenho aprovado no canvas 6MCdE7… (SisgeoCfgValores) em 18/12/2026.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy.orm import Session

from app.services.area_livestock import EXTRA_CATEGORIES, SPECIES
from app.services.area_records import AreaRecordError

MAX_VALUE = 10_000_000.0


def _num(v: Any) -> float | None:
    if isinstance(v, bool) or v in (None, ""):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    try:
        return float(str(v).strip().replace("R$", "").replace(" ", "").replace(".", "").replace(",", "."))
    except ValueError:
        return None


def _categories(species: str) -> list[tuple[str, str]]:
    f, m, _ = SPECIES[species]
    return [(c, "Fêmeas") for c in f] + [(c, "Machos") for c in m] + [(c, "") for c in EXTRA_CATEGORIES.get(species, [])]


def _stored(db: Session, scope: Any) -> dict:
    from app.services import area_pasture

    row = area_pasture._row(db, scope, None)
    return dict((row.data if row else None) or {})


def table(db: Session, scope: Any) -> dict:
    """Os valores gravados, só das espécies e categorias da lista: {espécie: {categoria: {"v", "racas"}}}."""
    raw = _stored(db, scope).get("valores") or {}
    out: dict[str, dict] = {}
    for sp in SPECIES:
        cats = raw.get(sp) if isinstance(raw.get(sp), dict) else {}
        for cat, _ in _categories(sp):
            c = cats.get(cat) if isinstance(cats.get(cat), dict) else {}
            v = _num(c.get("v"))
            racas = {str(r): float(x) for r, x in (c.get("racas") or {}).items() if _num(x)}
            if v or racas:
                out.setdefault(sp, {})[cat] = {"v": v or 0.0, "racas": racas}
    return out


def page_data(db: Session, scope: Any) -> dict:
    stored = _stored(db, scope)
    t = table(db, scope)
    species = []
    for sp, (_, _, breeds) in SPECIES.items():
        cats = [{"t": cat, "s": sex, "v": (t.get(sp, {}).get(cat) or {}).get("v", 0.0),
                 "racas": [{"r": r, "v": v} for r, v in ((t.get(sp, {}).get(cat) or {}).get("racas") or {}).items()]} for cat, sex in _categories(sp)]
        species.append({"k": sp, "categorias": cats, "racas": breeds, "n": sum(1 for c in cats if c["v"] or c["racas"])})
    return {"especies": species, "em": stored.get("valores_em", ""), "por": stored.get("valores_por", "")}


def save(db: Session, scope: Any, data: Any, user_email: str = "") -> None:
    """Grava a tabela inteira: {espécie: {categoria: {"v": "4.200,00", "racas": [{"r": "Nelore", "v": "4.500,00"}]}}}.
    Categoria sem valor e sem raça sai da tabela."""
    from app.services import area_pasture

    if not isinstance(data, dict):
        raise AreaRecordError("Não entendi os valores. Atualize a página.")
    out: dict[str, dict] = {}
    for sp, cats in data.items():
        if sp not in SPECIES or not isinstance(cats, dict):
            continue
        valid = dict(_categories(sp))
        for cat, c in cats.items():
            if cat not in valid or not isinstance(c, dict):
                continue
            v = _num(c.get("v"))
            if v is not None and not 0 <= v <= MAX_VALUE:
                raise AreaRecordError(f"{cat} ({sp.lower()}): informe um valor por animal até R$ 10.000.000,00.")
            racas: dict[str, float] = {}
            for item in c.get("racas") or []:
                if not isinstance(item, dict):
                    continue
                r = " ".join(str(item.get("r") or "").split())[:40]
                x = _num(item.get("v"))
                if not r and not x:
                    continue
                if not r:
                    raise AreaRecordError(f"{cat} ({sp.lower()}): escolha a raça do valor próprio.")
                if not x or not 0 < x <= MAX_VALUE:
                    raise AreaRecordError(f"{cat} ({sp.lower()}): informe o valor de {r}.")
                if r.lower() in (k.lower() for k in racas):
                    raise AreaRecordError(f"{cat} ({sp.lower()}): a raça {r} aparece duas vezes.")
                racas[r] = round(x, 2)
            if v or racas:
                out.setdefault(sp, {})[cat] = {"v": round(v or 0.0, 2), "racas": racas}
    setup = _stored(db, scope)
    setup["valores"] = out
    setup["valores_em"] = datetime.now().strftime("%d/%m/%Y")
    setup["valores_por"] = (user_email or "")[:120]
    area_pasture._put(db, scope, None, setup, user_email)
