"""Tabelas da empresa (ASTEC) para a pecuária do SiSGeo: apascentamento e plantel mínimo.

Apascentamento: para cada forma de exploração, a UA por cabeça (o rebanho que acompanha cada unidade) e a UA/ha que o
pasto sustenta em cada sistema (extensivo, semi-intensivo, intensivo). A ha por cabeça sai da conta UA ÷ UA/ha,
arredondada para cima de 0,05 em 0,05. A Capacidade dos pastos usa esta tabela quando o imóvel está no método
"Tabela da empresa".

Plantel mínimo: quanto de cada grupo de idade a produção pede por unidade e se é obrigatório, obrigatório só para quem
não é cliente tradicional (com histórico de operações rurais) ou só recomendado. A Produção confere o cadastro com ela.

Os valores começam com os das tabelas que a empresa usa; o que não estava nelas é padrão do SiSGeo (origem "s"), para
o técnico conferir. Guardado em area_pasture_setups (linha da empresa, property_id nulo), chaves "apasc" e "plantel".
Desenho aprovado no canvas NGZAWZS6… em 17/12/2026.
"""

from __future__ import annotations

import math
from typing import Any

from sqlalchemy.orm import Session

from app.services.area_records import AreaRecordError

SYSTEMS = {"ext": "Extensivo", "semi": "Semi-intensivo", "int": "Intensivo"}
SYSTEM_KEYS = tuple(SYSTEMS)
DEFAULT_SYSTEM = "ext"
GROUP_KEYS = ("fa", "ma", "fb", "mb")
REQS = {"S": "Obrigatório", "T": "Obrigatório, menos para cliente tradicional", "R": "Recomendado", "N": "Não pede"}
# forma: (UA por cabeça, origem); UA/ha igual para todas as formas, por sistema
APASC_UA = {"cria": (1.18, "e"), "cr": (1.55, "s"), "cc": (1.83, "e"), "ccv": (1.83, "s"), "rec": (0.85, "s"), "re": (1.25, "e"),
            "ref": (0.95, "e"), "eng": (1.10, "s"), "engf": (1.00, "s"), "leite": (1.10, "e"), "repr": (1.83, "s")}
APASC_UAHA = {"ext": 1.5, "semi": 2.5, "int": 3.0}
# forma: ({grupo: (por unidade, exigência)}, origem)
PLANTEL = {
    "cria": ({"fa": (1.0, "S")}, "e"),
    "cr": ({"fa": (1.0, "S"), "ma": (0.35, "S"), "fb": (0.35, "R")}, "e"),
    "cc": ({"fa": (1.0, "S"), "ma": (0.35, "R"), "fb": (0.35, "R"), "mb": (0.35, "S")}, "e"),
    "ccv": ({"fa": (1.35, "S"), "ma": (0.35, "R"), "fb": (0.35, "R")}, "e"),
    "rec": ({"ma": (1.0, "T")}, "e"),
    "re": ({"ma": (1.0, "R"), "mb": (1.0, "S")}, "e"),
    "ref": ({"fa": (1.0, "S"), "fb": (1.0, "R")}, "e"),
    "eng": ({"mb": (1.0, "T")}, "e"),
    "engf": ({"fa": (1.0, "T")}, "e"),
    "conf": ({"mb": (1.0, "T")}, "s"),
    "leite": ({"fa": (1.0, "S"), "fb": (0.35, "R")}, "e"),
    "repr": ({"fa": (1.0, "S"), "ma": (0.35, "R"), "fb": (0.35, "R"), "mb": (0.35, "S")}, "s"),
}


def ha_per_head(ua_head: float, uaha: float) -> float:
    """Hectares por cabeça: UA ÷ UA/ha, para cima de 0,05 em 0,05."""
    if not ua_head or not uaha:
        return 0.0
    return math.ceil(round(ua_head / uaha * 20, 6)) / 20


def _stored(db: Session, scope: Any) -> dict:
    from app.services import area_pasture

    row = area_pasture._row(db, scope, None)
    return dict((row.data if row else None) or {})


def _num(v: Any) -> float | None:
    if isinstance(v, bool) or v in (None, ""):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    try:
        return float(str(v).strip().replace(".", "").replace(",", "."))
    except ValueError:
        return None


def apasc(db: Session, scope: Any) -> dict:
    """{forma: {"ua": UA por cabeça, "uaha": {sistema: UA/ha}, "o": "e"|"s"}} com o que a empresa gravou por cima do padrão."""
    saved = _stored(db, scope).get("apasc") or {}
    out = {}
    for k, (ua_head, origin) in APASC_UA.items():
        s = saved.get(k) if isinstance(saved.get(k), dict) else {}
        ua_v = _num(s.get("ua"))
        uaha = {sk: (_num((s.get("uaha") or {}).get(sk)) or APASC_UAHA[sk]) for sk in SYSTEM_KEYS}
        out[k] = {"ua": ua_v if ua_v and ua_v > 0 else ua_head, "uaha": uaha, "o": "e" if s else origin}
    return out


def plantel(db: Session, scope: Any) -> dict:
    """{forma: {"g": {grupo: {"p": por unidade, "r": exigência}}, "o": origem}}."""
    saved = _stored(db, scope).get("plantel") or {}
    out = {}
    for k, (groups, origin) in PLANTEL.items():
        s = saved.get(k) if isinstance(saved.get(k), dict) else None
        g = {}
        for gk in GROUP_KEYS:
            base = groups.get(gk, (0.0, "N"))
            cell = (s or {}).get(gk) if s else None
            if isinstance(cell, dict):
                p = _num(cell.get("p"))
                r = cell.get("r") if cell.get("r") in REQS else base[1]
                g[gk] = {"p": p if p is not None and p >= 0 else base[0], "r": r}
            else:
                g[gk] = {"p": base[0], "r": base[1]}
        out[k] = {"g": g, "o": "e" if s else origin}
    return out


def clean_system(value: Any, form_key: str = "") -> str:
    if form_key == "conf":
        return "int"
    return value if value in SYSTEMS else DEFAULT_SYSTEM


def lookup(db: Session, scope: Any, form_key: str, system: str, table: dict | None = None) -> dict | None:
    """UA por cabeça, UA/ha e ha por cabeça de uma forma num sistema; None para confinamento (fora do pasto)."""
    t = (table or apasc(db, scope)).get(form_key)
    if not t:
        return None
    sis = clean_system(system, form_key)
    uaha = t["uaha"][sis]
    return {"ua": t["ua"], "uaha": uaha, "ha": ha_per_head(t["ua"], uaha), "sis": sis, "sistema": SYSTEMS[sis]}


def minimum(db: Session, scope: Any, form_key: str, n: int, traditional: bool = False, table: dict | None = None) -> list[dict]:
    """Plantel mínimo de uma produção: por grupo, quantas cabeças pede e se trava (obrigatório) ou só avisa."""
    t = (table or plantel(db, scope)).get(form_key)
    if not t:
        return []
    out = []
    for gk in GROUP_KEYS:
        c = t["g"][gk]
        if c["r"] == "N" or c["p"] <= 0:
            continue
        must = c["r"] == "S" or (c["r"] == "T" and not traditional)
        out.append({"k": gk, "pede": math.ceil(round(c["p"] * n, 6)), "por": c["p"], "obrigatorio": must, "r": c["r"], "dispensado": c["r"] == "T" and traditional})
    return out


# --------------------------------------------------------------------------- tela de Configurações
def page_data(db: Session, scope: Any) -> dict:
    from app.services.area_production import FORMS, GROUPS

    a, p = apasc(db, scope), plantel(db, scope)
    forms = []
    for f in FORMS:
        row = {"k": f.key, "t": f.title, "up": f"{f.unit.capitalize()} → {f.product.lower()}", "fora": f.place == "conf"}
        if f.key in a:
            row["a"] = {"ua": a[f.key]["ua"], "uaha": a[f.key]["uaha"], "o": a[f.key]["o"],
                        "padrao": {"ua": APASC_UA[f.key][0], "uaha": dict(APASC_UAHA)}}
        if f.key in p:
            row["p"] = p[f.key]
            row["p_padrao"] = {gk: {"p": PLANTEL[f.key][0].get(gk, (0.0, "N"))[0], "r": PLANTEL[f.key][0].get(gk, (0.0, "N"))[1]} for gk in GROUP_KEYS}
        forms.append(row)
    return {"formas": forms, "sistemas": [{"k": k, "t": t} for k, t in SYSTEMS.items()],
            "grupos": [{"k": k, "t": GROUPS[k]} for k in GROUP_KEYS], "exigencias": [{"k": k, "t": t} for k, t in REQS.items()]}


def save(db: Session, scope: Any, data: dict, user_email: str = "") -> None:
    """Grava as formas que o técnico mexeu (passam a ser valor da empresa); as outras seguem como estavam.
    "padrao": lista de formas que voltam ao padrão do SiSGeo em cada tabela ({"apasc": [...], "plantel": [...]})."""
    from app.services import area_pasture
    from app.services.area_production import FORM_BY_KEY

    data = data if isinstance(data, dict) else {}
    stored = _stored(db, scope)
    new_a = {}
    for k, v in (data.get("apasc") or {}).items():
        if k not in APASC_UA or not isinstance(v, dict):
            continue
        ua_v = _num(v.get("ua"))
        if ua_v is None or not 0.1 <= ua_v <= 5:
            raise AreaRecordError(f"Informe a UA por cabeça de {FORM_BY_KEY[k].title.lower()} entre 0,10 e 5,00.")
        uaha = {}
        for sk in SYSTEM_KEYS:
            x = _num((v.get("uaha") or {}).get(sk))
            if x is None or not 0.1 <= x <= 20:
                raise AreaRecordError(f"Informe a UA/ha de {FORM_BY_KEY[k].title.lower()} no {SYSTEMS[sk].lower()}, entre 0,1 e 20.")
            uaha[sk] = round(x, 2)
        if not uaha["ext"] <= uaha["semi"] <= uaha["int"]:
            raise AreaRecordError(f"Em {FORM_BY_KEY[k].title.lower()}, o extensivo não pode sustentar mais que o semi-intensivo, nem este mais que o intensivo.")
        new_a[k] = {"ua": round(ua_v, 2), "uaha": uaha}
    new_p = {}
    for k, v in (data.get("plantel") or {}).items():
        if k not in PLANTEL or not isinstance(v, dict):
            continue
        g = {}
        for gk in GROUP_KEYS:
            c = v.get(gk) if isinstance(v.get(gk), dict) else {}
            p = _num(c.get("p"))
            r = c.get("r")
            if p is None or not 0 <= p <= 10 or r not in REQS:
                raise AreaRecordError(f"Confira o plantel mínimo de {FORM_BY_KEY[k].title.lower()}: número entre 0 e 10 e o que a produção pede.")
            g[gk] = {"p": round(p, 2), "r": "N" if p == 0 else r}
        if not any(c["r"] != "N" for c in g.values()):
            raise AreaRecordError(f"O plantel mínimo de {FORM_BY_KEY[k].title.lower()} precisa pedir ao menos um grupo.")
        new_p[k] = g
    reset = data.get("padrao") if isinstance(data.get("padrao"), dict) else {}
    for key, new in (("apasc", new_a), ("plantel", new_p)):
        cur = dict(stored.get(key) or {})
        for k in reset.get(key) or []:
            cur.pop(k, None)
        cur.update(new)
        stored[key] = cur
    area_pasture._put(db, scope, None, stored, user_email)
