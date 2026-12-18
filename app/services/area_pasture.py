"""Capacidade de apascentamento no SiSGeo: quantas UA o pasto (e a forragem de apoio da avaliação) de cada imóvel sustenta no ano.

Método da forragem (Embrapa): CS = P × EP ÷ (consumo de 1 UA no ano). P é a produção do capim em matéria seca,
ajustada à chuva do imóvel, ao estado do pasto e à adubação; EP é a parte que o gado aproveita. O teto por sistema de
produção é da empresa (ASTEC) e vale para a região. Os pastos e a área vêm da análise de uso do solo; o capim é escolha
do técnico (o SiSGeo só sugere). Resultado é estimativa, conferida pelo responsável técnico.
Desenho aprovado no canvas NGZAWZS6… em 17/12/2026.
"""

from __future__ import annotations

import math
import re
from datetime import date
from typing import Any

from sqlalchemy.orm import Session

from app.models.area_livestock import AreaLivestockGroup
from app.models.area_production import AreaPastureSetup
from app.models.area_record import AreaClient, AreaProperty
from app.services.area_records import AreaRecordError, _org, _org_filter, get_client, get_property, list_properties
from app.services.property_names import name_key

UA_KG = 450.0
SILAGE_DM = 0.33  # silagem de milho: 33% de matéria seca
DEFAULT_DRY_DAYS = 215
CAATINGA_HA_PER_UA = 15.0  # IN INCRA 11/2003, tabela 6
# chave: (nome, kg de matéria seca por ha no ano sem adubo, chuva que pede em mm, proteína, nota de qualidade 1-4, exige solo fértil)
CAPINS: dict[str, tuple[str, float, float, str, int, bool]] = {
    "bri": ("Braquiária brizantha (Marandu)", 8000, 800, "7 a 11%", 3, False),
    "dec": ("Braquiária decumbens", 6000, 800, "6 a 9%", 2, False),
    "hum": ("Braquiária humidícola", 6700, 1000, "5 a 7%", 1, False),
    "mom": ("Mombaça ou Tanzânia", 15000, 1000, "10 a 13%", 4, True),
    "tif": ("Tifton 85", 12000, 1200, "12 a 16%", 4, True),
    "buf": ("Capim-buffel", 4000, 400, "7 a 10%", 3, False),
    "and": ("Andropogon", 6000, 700, "6 a 9%", 2, False),
    "nat": ("Pasto nativo (caatinga ou campo)", 0, 0, "6 a 12%", 2, False),
}
QUALITY = ["", "baixa", "regular", "boa", "ótima"]
STATES = {"bom": ("bom", "Capim fechado, pouca falha e pouco mato", 1.0), "medio": ("médio", "Algumas falhas e mato aparecendo", 0.75),
          "deg": ("degradado", "Muito chão aberto, cupim ou mato tomando", 0.45)}
FERT = {"nao": ("Sem adubação", "O capim vive só do solo", 1.0), "ano": ("Adubado todo ano", "Adubação de manutenção nas águas", 1.5),
        "irr": ("Irrigado e adubado", "Água o ano todo: a seca pesa pouco", 2.0)}
SCENARIOS = {"emb": {"t": "Embrapa conservador", "ep": 0.5, "pc": 0.025, "pa": 0.75},
             "tot": {"t": "Aproveitamento total", "ep": 1.0, "pc": 0.02, "pa": 0.8}}
# sistema: (nome, suplemento nas águas e na seca em fração do peso, chave do teto)
SYSTEMS = {"ext": ("Extensivo", 0.0, 0.0), "semi": ("Semi-intensivo", 0.002, 0.005), "int": ("Intensivo", 0.002, 0.005)}
DEFAULT_CEILING = {"ext": 1.5, "semi": 2.0, "int": 3.0}
PASTURE_CLASSES = {"pastagem": "Pastagem", "campo_nativo": "Campo nativo"}
# Usos do solo da avaliação do imóvel que também alimentam o gado (aba Áreas de alimento).
# Forragem de apoio: toneladas de matéria seca por hectare no ano; entra na seca, quando falta capim.
# "outra": forragem fora da lista; só entra com a UA por ha do técnico.
FORRAGENS = {"cana": ("Cana-de-açúcar", 25.0), "milho": ("Milho para silagem", 15.0), "sorgo": ("Sorgo para silagem", 12.0),
             "palma": ("Palma forrageira", 8.0), "capineira": ("Capineira", 25.0), "milheto": ("Milheto", 8.0),
             "girassol": ("Girassol para silagem", 7.0), "capiacu": ("Capim-elefante BRS Capiaçu", 30.0), "leucena": ("Leucena", 6.0),
             "gliricidia": ("Gliricídia", 5.0), "guandu": ("Guandu", 5.0), "mandioca": ("Rama de mandioca", 4.0), "aveia": ("Aveia", 5.0),
             "outra": ("Outra forragem", 0.0)}
FORAGE_USE = 0.8  # parte da forragem de apoio que o gado aproveita (perdas no corte, silo e cocho)
FOOD_MODES = {"pasto": "O gado pasta no lugar", "apoio": "Forragem de apoio"}
NOT_FOOD = {"reserva": "Não alimenta o gado", "app": "Não alimenta o gado", "sede": "Sede, estradas e outras: não alimenta o gado"}
AV_PREFIX = "av_"  # pasto que veio da avaliação do imóvel
# peso médio de referência de cada categoria do cadastro (kg). UA da categoria = peso ÷ 450, cortando nas duas casas.
REF_KG = {
    ("bovino", "matrizes"): 330, ("bovino", "novilhas"): 240, ("bovino", "garrotas"): 240, ("bovino", "bezerras"): 195,
    ("bovino", "touros"): 750, ("bovino", "bois"): 450, ("bovino", "novilhos"): 300, ("bovino", "garrotes"): 300, ("bovino", "bezerros"): 180,
    ("bubalino", "bufalas"): 450, ("bubalino", "bufalos"): 600, ("bubalino", "novilhas"): 300, ("bubalino", "novilhos"): 330, ("bubalino", "bezerras"): 150, ("bubalino", "bezerros"): 160,
    ("equino", "eguas"): 400, ("equino", "potras"): 250, ("equino", "cavalos"): 430, ("equino", "garanhoes"): 450, ("equino", "potros"): 250,
    ("muar", "mulas"): 350, ("muar", "burros"): 350,
    ("ovino", "ovelhas"): 45, ("ovino", "borregas"): 30, ("ovino", "cordeiras"): 18, ("ovino", "carneiros"): 60, ("ovino", "borregos"): 32, ("ovino", "cordeiros"): 18,
    ("caprino", "cabras"): 40, ("caprino", "cabritas"): 18, ("caprino", "bodes"): 55, ("caprino", "cabritos"): 18,
}
GRAZERS = {"bovino", "bubalino", "equino", "muar", "ovino", "caprino"}
CALF = [("Matriz", 1, 330), ("Touro", 0.03, 750), ("Novilha de reposição", 0.22, 240), ("Bezerro", 0.40, 180), ("Bezerra", 0.40, 195)]
# formas de exploração para "Quanto ainda cabe": (título, o que vende, unidade, plural, o que informar, composição [(categoria, por unidade, kg)], fora do pasto)
GROWTH = [
    ("Cria", "bezerro desmamado", "matriz", "matrizes", "matrizes, fêmeas acima de 24 meses", CALF, False),
    ("Recria", "boi magro", "bezerro", "bezerros", "machos ou fêmeas de 0 a 12 meses", [("Bezerro em recria, peso médio", 1, 285)], False),
    ("Engorda", "boi gordo", "animal", "animais", "machos ou fêmeas acima de 13 meses", [("Boi em engorda, peso médio", 1, 450)], False),
    ("Cria e recria", "garrote e novilha", "matriz", "matrizes", "matrizes, fêmeas acima de 24 meses", CALF + [("Garrote", 0.39, 300), ("Novilha de recria", 0.18, 240)], False),
    ("Recria e engorda", "boi gordo", "bezerro", "bezerros", "machos ou fêmeas de 0 a 12 meses", [("Bezerro", 1, 180), ("Boi magro", 0.99, 390)], False),
    ("Cria, recria e engorda", "boi gordo e vaca de descarte", "matriz", "matrizes", "matrizes, fêmeas acima de 24 meses",
     [("Matriz", 1, 330), ("Novilha magra", 0.22, 240), ("Touro", 0.03, 750), ("Bezerro", 0.40, 180), ("Bezerra", 0.40, 195), ("Boi magro", 0.39, 390), ("Novilho", 0.39, 300)], False),
    ("Engorda em confinamento", "boi gordo em 6 meses", "animal", "animais", "machos ou fêmeas acima de 13 meses", [("Boi no cocho, fora do pasto", 1, 0)], True),
    ("Leite", "leite e bezerros", "vaca", "vacas", "vacas", [("Vaca em lactação", 1, 450), ("Vaca seca", 0.25, 450), ("Touro", 0.03, 750), ("Novilha de reposição", 0.25, 300), ("Bezerra", 0.40, 160)], False),
    ("Produção de reprodutores", "touros e matrizes", "matriz", "matrizes", "matrizes, fêmeas acima de 24 meses",
     [("Matriz", 1, 330), ("Touro", 0.05, 750), ("Novilha de reposição", 0.22, 240), ("Bezerro", 0.40, 180), ("Bezerra", 0.40, 195), ("Tourinho em prova", 0.30, 450), ("Novilha para venda", 0.18, 300)], False),
]
REFERENCES = [
    "[1] Barioni, L. G.; Tonato, F. Planejamento alimentar em sistemas de produção pastoris. Embrapa Cerrados.",
    "[2] Embrapa Gado de Corte. Como se calcula a capacidade de suporte de uma pastagem. 2016.",
    "[3] SENAR. Pastagens: ajuste de lotação e métodos de pastejo. Curso Bovinocultura de corte, aula 17.",
    "[4] Embrapa. Cultivares de forrageiras tropicais: produção de matéria seca de referência.",
    "[5] Embrapa Semiárido. Capim-buffel: produção e manejo no Semiárido.",
    "[6] INCRA. Instrução Normativa nº 11/2003, tabela 6 (lotação da vegetação nativa).",
]


def ua_of(kg: float) -> float:
    """UA de uma categoria: peso ÷ 450 kg, cortando nas duas casas (195 kg → 0,43)."""
    return math.floor(kg / UA_KG * 100 + 1e-9) / 100


def nf(v: float, d: int = 0) -> str:
    s = f"{v:,.{d}f}"
    return s.replace(",", "X").replace(".", ",").replace("X", ".")


# --------------------------------------------------------------------------- dados guardados

def _row(db: Session, scope: Any, property_id: int | None) -> AreaPastureSetup | None:
    q = db.query(AreaPastureSetup)
    org = _org(scope)
    q = q.filter(AreaPastureSetup.organization_id.is_(None) if org is None else AreaPastureSetup.organization_id == org)
    q = q.filter(AreaPastureSetup.property_id.is_(None) if property_id is None else AreaPastureSetup.property_id == property_id)
    return q.order_by(AreaPastureSetup.id).first()


def _put(db: Session, scope: Any, property_id: int | None, data: dict, user_email: str) -> None:
    row = _row(db, scope, property_id)
    if row is None:
        row = AreaPastureSetup(organization_id=_org(scope), property_id=property_id, data={})
        db.add(row)
    row.data = data
    row.updated_by = (user_email or "")[:255]
    db.flush()


def ceilings(db: Session, scope: Any) -> dict:
    stored = (_row(db, scope, None) or AreaPastureSetup(data={})).data or {}
    out = dict(DEFAULT_CEILING)
    for k, v in (stored.get("tetos") or {}).items():
        if k in out and isinstance(v, (int, float)) and 0 < v <= 20:
            out[k] = float(v)
    return {"tetos": out, "regiao": str(stored.get("regiao") or "")[:80], "editado": bool(stored.get("tetos"))}


def _climate(db: Session, scope: Any, prop: AreaProperty) -> dict:
    """Chuva do ano e meses secos da análise de clima guardada do imóvel (TerraClimate, média de 1991 a 2020)."""
    from app.services import sisgeo_saved

    if not prop.geometry:
        return {"tem": False}
    try:
        clima = (sisgeo_saved.load(db, scope, prop.geometry).get("partes") or {}).get("clima") or {}
    except Exception:
        return {"tem": False}
    s = clima.get("summary") or {}
    rain = s.get("rain_year")
    if not isinstance(rain, (int, float)) or rain <= 0:
        return {"tem": False}
    dry = int((clima.get("dry") or {}).get("months") or 0)
    dry_days = max(60, min(300, round(dry * 30.4))) if dry else DEFAULT_DRY_DAYS
    return {"tem": True, "chuva": float(rain), "meses_secos": dry, "seca_dias": dry_days, "aguas_dias": 365 - dry_days,
            "seca_rotulo": (clima.get("dry") or {}).get("label") or "", "periodo": clima.get("period") or "1991 a 2020"}


def _pastures(db: Session, scope: Any, prop: AreaProperty) -> tuple[list[dict], dict]:
    """Áreas de pasto da análise de uso do solo guardada do imóvel."""
    from app.services import area_records

    try:
        summary = area_records.analysis_summary(db, scope, prop.id)
    except Exception:
        summary = {"tem": False}
    if not summary.get("tem"):
        return [], summary
    out = []
    for c in summary.get("classes") or []:
        if c.get("key") in PASTURE_CLASSES and c.get("area", 0) > 0:
            out.append({"key": c["key"], "ha": round(float(c["area"]), 2), "padrao": PASTURE_CLASSES[c["key"]]})
    return out, summary


# --------------------------------------------------------------------------- a conta

def context(setup: dict, ceil: dict, climate: dict) -> dict:
    """Parâmetros que valem para todos os pastos do imóvel."""
    cen = setup.get("cen") if setup.get("cen") in SCENARIOS else "emb"
    sis = setup.get("sis") if setup.get("sis") in SYSTEMS else "ext"
    sc, sy = SCENARIOS[cen], SYSTEMS[sis]
    dry = climate.get("seca_dias") or DEFAULT_DRY_DAYS
    return {"cen": cen, "sis": sis, "ep": sc["ep"], "pc": sc["pc"], "pa": sc["pa"],
            "c_ag": UA_KG * sc["pc"] - UA_KG * sy[1] * 0.9, "c_se": UA_KG * sc["pc"] - UA_KG * sy[2] * 0.9,
            "teto": ceil["tetos"][sis], "chuva": climate.get("chuva"), "seca": dry, "aguas": 365 - dry}


def calc(p: dict, ctx: dict) -> dict:
    """Capacidade de um pasto em UA/ha: no ano, nas águas e na seca. Número do técnico, quando há, substitui o do ano."""
    k = CAPINS[p["cap"]]
    irr, nat = p["ad"] == "irr", p["cap"] == "nat"
    rain = ctx.get("chuva")
    fc = 1.0 if (irr or nat or not rain or not k[2]) else min(1.0, rain / k[2])
    ff = 0.5 if (k[5] and p["ad"] == "nao") else 1.0
    pa = 0.6 if irr else ctx["pa"]
    prod = 0.0
    if nat:
        c = STATES[p["est"]][2] / CAATINGA_HA_PER_UA
        ag = se = c
    else:
        prod = k[1] * fc * ff * STATES[p["est"]][2] * FERT[p["ad"]][2]
        used = prod * ctx["ep"]
        c = used / (ctx["c_ag"] * ctx["aguas"] + ctx["c_se"] * ctx["seca"])
        ag = used * pa / (ctx["c_ag"] * ctx["aguas"])
        se = used * (1 - pa) / (ctx["c_se"] * ctx["seca"])
    lim = c > ctx["teto"]
    if lim:
        q = ctx["teto"] / c
        c, ag, se = c * q, ag * q, se * q
    tec = bool(p.get("tec")) and (p.get("tv") or 0) > 0
    year = float(p["tv"]) if tec else c
    r = (year / c) if c > 0 else 1.0
    return {"fc": fc, "ff": ff, "prod": prod, "aproveitado": prod * ctx["ep"], "lim": lim, "calc": c, "ano": year, "ag": ag * r, "se": se * r, "tec": tec,
            "ua": year * p["ha"], "ua_ag": ag * r * p["ha"], "ua_se": se * r * p["ha"]}


def catalog(p: dict, ctx: dict) -> list[dict]:
    """Capins do que mais sustenta gado neste pasto para o que menos; empate (menos de 10%) vence o de mais proteína."""
    keys = [k for k in CAPINS if k != "nat" or p.get("cap") == "nat" or p.get("key") == "campo_nativo"]
    vals = [(k, calc({**p, "cap": k, "tec": False}, ctx)["calc"]) for k in keys]

    def cmp_key(item):
        return -item[1]

    vals.sort(key=cmp_key)
    # empate: o de mais proteína primeiro (ordenação estável em pares vizinhos)
    changed = True
    while changed:
        changed = False
        for i in range(len(vals) - 1):
            a, b = vals[i], vals[i + 1]
            top = max(a[1], b[1]) or 1
            if abs(a[1] - b[1]) / top < 0.1 and CAPINS[b[0]][4] > CAPINS[a[0]][4]:
                vals[i], vals[i + 1] = b, a
                changed = True
    out = []
    for i, (k, v) in enumerate(vals):
        c = CAPINS[k]
        weak = c[5] and p.get("ad") == "nao"
        dry = c[2] > (ctx.get("chuva") or 0) and p.get("ad") != "irr" and k != "nat" and bool(ctx.get("chuva"))
        out.append({"k": k, "t": c[0], "ua": round(v, 2), "melhor": i == 0, "aviso": "Sem adubo não se mantém" if weak else ("Pede mais chuva" if dry else ""),
                    "pb": c[3], "q": QUALITY[c[4]], "ch": "pouca" if k == "nat" else nf(c[2]) + " mm"})
    return out


def _pasture_settings(raw: dict, area: dict, ctx: dict) -> dict:
    p = {"key": area["key"], "ha": area["ha"], "nome": str(raw.get("nome") or area["padrao"])[:60],
         "cap": raw.get("cap") if raw.get("cap") in CAPINS else None, "est": raw.get("est") if raw.get("est") in STATES else "bom",
         "ad": raw.get("ad") if raw.get("ad") in FERT else "nao", "tec": bool(raw.get("tec")), "tv": float(raw.get("tv") or 0), "sug": False}
    if p["cap"] is None:  # sugestão do SiSGeo: o capim que mais sustenta gado neste pasto
        p["cap"] = "nat" if area["key"] == "campo_nativo" else catalog({**p, "cap": "bri"}, ctx)[0]["k"]
        p["sug"] = True
    return p


def _herd(db: Session, scope: Any, client: AreaClient | None, prop: AreaProperty) -> list[dict]:
    q = _org_filter(db.query(AreaLivestockGroup), AreaLivestockGroup, _org(scope)).filter(AreaLivestockGroup.property_id == prop.id)
    if client is not None:
        q = q.filter(AreaLivestockGroup.client_id == client.id)
    rows: dict[tuple, dict] = {}
    for g in q.all():
        sp = name_key(g.species).lower()
        if sp not in GRAZERS:
            continue
        cat = name_key(g.category).lower()
        kg = REF_KG.get((sp, cat))
        if kg is None:
            continue
        key = (sp, cat)
        label = g.category if sp == "bovino" else f"{g.category} ({g.species.lower()})"
        r = rows.setdefault(key, {"t": label, "kg": kg, "q": 0})
        r["q"] += int(g.quantity or 0)
    out = []
    for r in rows.values():
        u = ua_of(r["kg"])
        out.append({**r, "ua": u, "tot": round(r["q"] * u, 2)})
    out.sort(key=lambda r: -r["tot"])
    return out


# forma de exploração da Produção agropecuária para cada linha de "Quanto ainda cabe"
GROWTH_FORM = {"Cria": "cria", "Recria": "rec", "Engorda": "eng", "Cria e recria": "cr", "Recria e engorda": "re",
               "Cria, recria e engorda": "cc", "Engorda em confinamento": "conf", "Leite": "leite", "Produção de reprodutores": "repr"}


def _growth(free_year: float, free_dry: float) -> list[dict]:
    """Quanto ainda cabe por forma. A UA por unidade vem da evolução do rebanho da Produção (a mesma régua nas duas telas)."""
    from app.services import area_production as ap

    out = []
    for t, sells, unit, units, inform, comp, conf in GROWTH:
        key = GROWTH_FORM[t]
        rows = [(n, q, kg) for n, q, kg in comp]
        if not conf and key in ap.FORM_BY_KEY:
            ev = ap.evolve(key, 100)
            rows = [(c["t"], c["q"] / 100, c["kg"]) for c in ev["cats"] if c["q"] > 0]
        per = max(sum(q * ua_of(kg) for _, q, kg in rows), 0.01)
        out.append({"t": t, "forma": key, "vende": sells, "u": unit, "us": units, "informar": inform, "fora": conf,
                    "ua": 0.0 if conf else round(per, 2), "comp": [{"t": n, "q": q, "ua": ua_of(kg), "tot": round(q * ua_of(kg), 2)} for n, q, kg in rows],
                    "ano": 0 if conf else max(0, math.floor(free_year / per + 1e-9)), "seca": 0 if conf else max(0, math.floor(free_dry / per + 1e-9))})
    return out


def _productions(db: Session, scope: Any, client: AreaClient, prop: AreaProperty, year: int) -> list[dict]:
    """As produções do ano que usam o pasto deste imóvel, com a parte que fica aqui (área e UA gravadas na produção)."""
    from app.models.area_production import AreaProduction
    from app.services import area_production as ap

    sheet = ap.sheet_data(db, scope)
    rows = (_org_filter(db.query(AreaProduction), AreaProduction, _org(scope))
            .filter(AreaProduction.client_id == client.id, AreaProduction.year == year).order_by(AreaProduction.id).all())
    out = []
    for p in rows:
        form = ap.FORM_BY_KEY.get(p.form)
        place = next((x for x in p.places or [] if str(x.get("id")) == str(prop.id)), None)
        if form is None or form.place == "conf" or place is None:
            continue
        model, mo = ap.prod_model(p, sheet)
        ev = ap.evolve(p.form, p.quantity, model)
        total = sum(ap._n(x.get("ua")) for x in p.places or []) or 1.0
        here = ap._n(place.get("ua"))
        out.append({"id": p.id, "t": form.title, "forma": p.form, "sis": ap.prod_system(p), "planilha": ap.model_short(model, mo), "qtd": p.quantity, "un": form.unit, "uns": form.units,
                    "cab": round(ev["heads"] * here / total), "ha": ap._n(place.get("ha")), "ua": here, "parte": here / total if p.places and len(p.places) > 1 else 1.0,
                    "outros": [x.get("name") or "outro imóvel" for x in p.places or [] if str(x.get("id")) != str(prop.id)]})
    return out


def _production_years(db: Session, scope: Any, client: AreaClient) -> list[int]:
    from app.models.area_production import AreaProduction

    years = {y for (y,) in _org_filter(db.query(AreaProduction.year), AreaProduction, _org(scope)).filter(AreaProduction.client_id == client.id).distinct()}
    years.add(date.today().year)
    return sorted(years, reverse=True)


def valuation_uses(db: Session, scope: Any, prop: AreaProperty, has_pasture: bool = True) -> list[dict] | None:
    """Usos do solo da avaliação do imóvel (terra nua), com o que pode alimentar o gado. Sem avaliação: None."""
    from app.services import area_valuation

    try:
        v = area_valuation.current(db, scope, prop)
    except Exception:
        return None
    if v is None:
        return None
    out = []
    for c in (v.data or {}).get("classes") or []:
        key, ha = str(c.get("key") or ""), float(c.get("area") or 0)
        if not key or ha <= 0:
            continue
        motivo = NOT_FOOD.get(key, "")
        if key == "pastagem" and has_pasture:
            motivo = "Já está na capacidade, pela análise de uso do solo"
        out.append({"key": key, "nome": str(c.get("name") or "Uso do solo")[:80], "ha": round(ha, 4), "classe": str(c.get("classe") or ""), "pode": not motivo, "motivo": motivo})
    return out


def _food(setup: dict, uses: list[dict] | None) -> list[dict]:
    """Usos da avaliação escolhidos para alimentar o gado. Uso que saiu da avaliação sai daqui; a área não passa da avaliação."""
    if not uses:
        return []
    by_key = {u["key"]: u for u in uses if u["pode"]}
    out = []
    for key, raw in (setup.get("alimento") or {}).items():
        u = by_key.get(key)
        if u is None or not isinstance(raw, dict) or raw.get("modo") not in FOOD_MODES:
            continue
        forr = raw.get("forr") if raw.get("forr") in FORRAGENS else "cana"
        ha = min(float(raw.get("ha") or 0), u["ha"])
        if ha <= 0:
            continue
        tv = float(raw.get("tv") or 0)
        tec = bool(raw.get("tec")) and tv > 0
        out.append({"key": key, "nome": u["nome"], "ha": round(ha, 4), "ha_uso": u["ha"], "classe": u["classe"], "modo": raw["modo"], "forr": forr,
                    "tec": tec, "tv": round(tv, 2) if tec else 0.0, "seca": raw.get("seca") is not False})
    return out


def compute(db: Session, scope: Any, prop: AreaProperty, client: AreaClient | None = None, year: int | None = None) -> dict:
    """Tudo da capacidade de um imóvel: pastos, totais, rebanho declarado e quanto ainda cabe."""
    row = _row(db, scope, prop.id)
    setup = (row.data if row else None) or {}
    ceil = ceilings(db, scope)
    climate = _climate(db, scope, prop)
    ctx = context(setup, ceil, climate)
    areas, summary = _pastures(db, scope, prop)
    uses = valuation_uses(db, scope, prop, bool(areas))
    food = _food(setup, uses)
    areas = areas + [{"key": AV_PREFIX + f["key"], "ha": f["ha"], "padrao": f["nome"], "av": True} for f in food if f["modo"] == "pasto"]
    stored = setup.get("pastos") or {}
    pastos = []
    for a in areas:
        p = _pasture_settings(stored.get(a["key"]) or {}, a, ctx)
        r = calc(p, ctx)
        pastos.append({**p, "av": bool(a.get("av")), **{f"r_{k}": v for k, v in r.items()}, "est_nome": STATES[p["est"]][0], "est_desc": STATES[p["est"]][1],
                       "ad_nome": FERT[p["ad"]][0], "ad_desc": FERT[p["ad"]][1]})
    area = sum(p["ha"] for p in pastos)
    ua_pasto = sum(p["r_ua"] for p in pastos)
    apoio = []
    for f in food:
        if f["modo"] != "apoio":
            continue
        den_ano, den_se = ctx["c_ag"] * ctx["aguas"] + ctx["c_se"] * ctx["seca"], ctx["c_se"] * ctx["seca"]
        t_ha = FORRAGENS[f["forr"]][1]
        # a pessoa escolhe: "só na seca" (a comida toda vai para os dias de seca e não soma na capacidade do ano) ou
        # "o ano todo" (complemento dividido pelos 365 dias: o mesmo tanto de animais nas águas e na seca). Desenho SisgeoCapUsoSeca, 18/12.
        den = den_se if f["seca"] else den_ano
        calc_ha = t_ha * 1000 * FORAGE_USE / den  # UA por ha pela forragem, na seca ou o ano todo
        if f["forr"] == "outra" and not f["tec"]:
            continue  # outra forragem sem o número do técnico não tem como entrar na conta
        uaha = f["tv"] if f["tec"] else calc_ha  # número do técnico na mesma unidade da chave
        dm = f["ha"] * uaha * den  # kg de matéria seca aproveitada no ano
        ua_f = dm / den
        apoio.append({**f, "forr_nome": FORRAGENS[f["forr"]][0], "t_ha": t_ha, "dm": dm, "uaha_calc": calc_ha, "uaha": uaha,
                      "ua_se": ua_f, "ua": 0.0 if f["seca"] else ua_f})
    ua_apoio = sum(a["ua"] for a in apoio)
    ua_year = ua_pasto + ua_apoio
    ua_wet = sum(p["r_ua_ag"] for p in pastos)
    ua_dry = sum(p["r_ua_se"] for p in pastos) + sum(a["ua_se"] for a in apoio)
    herd = _herd(db, scope, client, prop)
    herd_ua = round(sum(h["tot"] for h in herd), 2)
    heads = sum(h["q"] for h in herd)
    # quem ocupa o pasto: as produções do ano; sem produção, o cadastro de semoventes
    year = year or date.today().year
    prods = _productions(db, scope, client, prop, year) if client is not None else []
    prod_ua = round(sum(p["ua"] for p in prods), 2)
    used = prod_ua if prods else herd_ua
    spare = ua_year - used
    short = used - ua_dry
    silage = round(max(0.0, short) * ctx["seca"] * UA_KG * ctx["pc"] / SILAGE_DM / 1000 / 10) * 10
    met = setup.get("met") if setup.get("met") in METHODS else "for"
    return {
        "metodo": met, "tabela": _table_view(db, scope, prods, area, (ua_apoio / (ua_pasto / area)) if ua_apoio and area and ua_pasto else 0.0),
        "imovel": {"id": prop.id, "nome": prop.name, "mun": prop.location or "", "cliente_id": prop.client_id},
        "tem": bool(pastos or apoio), "analise": {"tem": bool(summary.get("tem")), "data": summary.get("data") or "", "perimetro": bool(summary.get("perimetro", prop.geometry)),
                                          "vencida": bool(summary.get("vencida"))},
        "clima": climate, "ctx": ctx, "tetos": ceil, "pastos": pastos, "apoio": apoio, "usos": uses, "tem_avaliacao": uses is not None,
        "total": {"area": area, "ano": ua_year, "ag": ua_wet, "se": ua_dry, "uaha": (ua_pasto / area) if area else 0.0, "pasto": ua_pasto,
                  "apoio": ua_apoio, "apoio_se": sum(a["ua_se"] for a in apoio), "apoio_ha": sum(a["ha"] for a in apoio)},
        "rebanho": {"linhas": herd, "ua": herd_ua, "cabecas": heads}, "folga": spare,
        "producoes": {"ano": year, "linhas": prods, "ua": prod_ua, "cabecas": sum(p["cab"] for p in prods), "ha": sum(p["ha"] for p in prods)},
        "ocupa": "producoes" if prods else "cadastro", "ocupado": used, "falta_seca": short, "silagem_t": silage,
        "cabe": _growth(spare, ua_dry - used),
    }


METHODS = {"tab": "Tabela da empresa", "for": "Cálculo pela forragem"}


def property_method(db: Session, scope: Any, prop_id: int) -> str:
    row = _row(db, scope, prop_id)
    met = ((row.data if row else None) or {}).get("met")
    return met if met in METHODS else "for"


def _table_view(db: Session, scope: Any, prods: list[dict], pasture: float, extra: float = 0.0) -> dict:
    """Método Tabela da empresa: quanto pasto cada produção do ano ocupa (n × ha por cabeça) e quanto ainda está livre."""
    from app.services import area_herd_tables as ht

    table = ht.apasc(db, scope)
    # forragem de apoio da avaliação: entra como os hectares de pasto que ela substitui (UA no ano ÷ UA/ha do pasto do imóvel)
    area = pasture + extra
    rows = []
    for p in prods:
        lk = ht.lookup(db, scope, p["forma"], p["sis"], table)
        if not lk:
            continue
        n_here = p["qtd"] * p.get("parte", 1.0)  # produção dividida entre imóveis: a parte das cabeças que fica aqui
        rows.append({"id": p["id"], "forma": p["forma"], "sis": lk["sis"] if "sis" in lk else p["sis"], "uahas": dict(table[p["forma"]]["uaha"]), "t": p["t"], "qtd": round(n_here), "un": p["un"], "uns": p["uns"], "sistema": lk["sistema"], "ua": lk["ua"],
                     "uaha": lk["uaha"], "ha_cab": lk["ha"], "precisa": round(p["qtd"] * lk["ha"], 2), "ha": round(n_here * lk["ha"], 1), "outros": p["outros"]})
    used = sum(r["ha"] for r in rows)
    cria = ht.lookup(db, scope, "cria", "ext", table) or {}
    return {"linhas": rows, "ha": used, "area": area, "pasto": pasture, "apoio_ha": extra, "livre": max(0.0, area - used), "falta": max(0.0, used - area),
            "pct": (used / area * 100) if area else 0.0, "cria_ha": cria.get("ha") or 0.0}


def property_capacity(db: Session, scope: Any, prop_id: int) -> tuple[float | None, float]:
    """(hectares de pasto, UA no ano) do imóvel, para a Produção agropecuária. Sem análise: (None, 0)."""
    prop = get_property(db, scope, prop_id)
    if prop is None:
        return None, 0.0
    try:
        c = compute(db, scope, prop)
    except Exception:
        return None, 0.0
    if not c["tem"]:
        return None, 0.0
    return round(c["total"]["area"], 1), c["total"]["ano"]


def property_profile(db: Session, scope: Any, prop_id: int) -> dict | None:
    """Como o técnico marcou o pasto do imóvel: o sistema (extensivo, semi, intensivo) e se algum pasto é adubado ou irrigado."""
    prop = get_property(db, scope, prop_id)
    if prop is None:
        return None
    row = _row(db, scope, prop.id)
    setup = (row.data if row else None) or {}
    try:
        areas, _ = _pastures(db, scope, prop)
    except Exception:
        return None
    if not areas:
        return None
    ctx = context(setup, ceilings(db, scope), _climate(db, scope, prop))
    stored = setup.get("pastos") or {}
    fert = any(_pasture_settings(stored.get(a["key"]) or {}, a, ctx)["ad"] != "nao" for a in areas)
    return {"sis": ctx["sis"], "adubado": fert}


# --------------------------------------------------------------------------- gravação

def _prop_of_client(db: Session, scope: Any, client_id: Any, prop_id: Any) -> tuple[AreaClient, AreaProperty]:
    from app.services.area_cessions import usable_property_ids

    client = get_client(db, scope, client_id)
    if client is None:
        raise AreaRecordError("Não achei esse cliente. Atualize a página.")
    prop = get_property(db, scope, prop_id)
    if prop is None or prop.id not in usable_property_ids(db, scope, client.id):
        raise AreaRecordError("Não achei esse imóvel do cliente. Atualize a página.")
    return client, prop


def _num(value: Any) -> float | None:
    if isinstance(value, (int, float)):
        return float(value)
    s = str(value or "").strip()
    if not s:
        return None
    s = s.replace(".", "").replace(",", ".") if "," in s else s
    try:
        return float(s)
    except ValueError:
        return None


def save_pasture(db: Session, scope: Any, client_id: Any, prop_id: Any, data: dict, user_email: str = "") -> None:
    _, prop = _prop_of_client(db, scope, client_id, prop_id)
    if not isinstance(data, dict):
        raise AreaRecordError("Não entendi o pasto. Atualize a página.")
    key = data.get("key")
    row0 = _row(db, scope, prop.id)
    food = (((row0.data if row0 else None) or {}).get("alimento") or {})
    av_key = str(key or "")[len(AV_PREFIX):] if str(key or "").startswith(AV_PREFIX) else None
    if key not in PASTURE_CLASSES and not (av_key and (food.get(av_key) or {}).get("modo") == "pasto"):
        raise AreaRecordError("Não achei esse pasto. Atualize a página.")
    cap, est, ad = data.get("cap"), data.get("est"), data.get("ad")
    if cap not in CAPINS or est not in STATES or ad not in FERT:
        raise AreaRecordError("Escolha o capim, o estado do pasto e a adubação.")
    name = re.sub(r"\s+", " ", str(data.get("nome") or "")).strip()[:60] or PASTURE_CLASSES.get(key, "Pasto")
    tec = bool(data.get("tec"))
    tv = _num(data.get("tv")) if tec else 0.0
    if tec and (tv is None or tv <= 0 or tv > 20):
        raise AreaRecordError("Informe a UA por hectare do técnico, entre 0,01 e 20.")
    row = _row(db, scope, prop.id)
    setup = dict((row.data if row else None) or {})
    pastos = dict(setup.get("pastos") or {})
    pastos[key] = {"nome": name, "cap": cap, "est": est, "ad": ad, "tec": tec, "tv": round(tv or 0, 2)}
    setup["pastos"] = pastos
    _put(db, scope, prop.id, setup, user_email)


def confirm_pasture(db: Session, scope: Any, client_id: Any, prop_id: Any, key: Any, user_email: str = "") -> None:
    client, prop = _prop_of_client(db, scope, client_id, prop_id)
    c = compute(db, scope, prop, client)
    p = next((x for x in c["pastos"] if x["key"] == key), None)
    if p is None:
        raise AreaRecordError("Não achei esse pasto. Atualize a página.")
    save_pasture(db, scope, client_id, prop_id, {k: p[k] for k in ("key", "nome", "cap", "est", "ad", "tec", "tv")}, user_email)


def save_food(db: Session, scope: Any, client_id: Any, prop_id: Any, items: Any, user_email: str = "") -> None:
    """Grava quais usos da avaliação alimentam o gado (a lista inteira da janela Incluir uso do solo)."""
    _, prop = _prop_of_client(db, scope, client_id, prop_id)
    if not isinstance(items, list):
        raise AreaRecordError("Não entendi os usos do solo. Atualize a página.")
    areas, _ = _pastures(db, scope, prop)
    uses = valuation_uses(db, scope, prop, bool(areas))
    if uses is None:
        raise AreaRecordError("Este imóvel ainda não tem avaliação. Informe os usos do solo na avaliação do imóvel.")
    by_key = {u["key"]: u for u in uses}
    out = {}
    for it in items[:40]:
        if not isinstance(it, dict):
            continue
        u = by_key.get(str(it.get("key") or ""))
        if u is None:
            raise AreaRecordError("Esse uso do solo não está mais na avaliação. Atualize a página.")
        if not u["pode"]:
            raise AreaRecordError(f"{u['nome']}: {u['motivo'].lower()}.")
        modo, forr = it.get("modo"), it.get("forr")
        if modo not in FOOD_MODES:
            raise AreaRecordError(f"{u['nome']}: diga como o uso alimenta o gado.")
        if modo == "apoio" and forr not in FORRAGENS:
            raise AreaRecordError(f"{u['nome']}: escolha a forragem.")
        tec = modo == "apoio" and (bool(it.get("tec")) or forr == "outra")
        tv = _num(it.get("tv")) if tec else 0.0
        if tec and (tv is None or tv <= 0 or tv > 20):
            raise AreaRecordError(f"{u['nome']}: informe a UA por hectare do técnico, entre 0,01 e 20.")
        ha = _num(it.get("ha"))
        if ha is None or ha <= 0 or ha > u["ha"] + 1e-6:
            raise AreaRecordError(f"{u['nome']}: a área usada para o gado vai de 0,0001 a {nf(u['ha'], 4)} ha.")
        out[u["key"]] = {"modo": modo, "forr": forr if modo == "apoio" else "", "ha": round(ha, 4), "tec": tec, "tv": round(tv or 0, 2),
                         "seca": it.get("seca") is not False}
    row = _row(db, scope, prop.id)
    setup = dict((row.data if row else None) or {})
    setup["alimento"] = out
    pastos = dict(setup.get("pastos") or {})
    for k in [k for k in pastos if k.startswith(AV_PREFIX) and (out.get(k[len(AV_PREFIX):]) or {}).get("modo") != "pasto"]:
        pastos.pop(k)  # pasto da avaliação que saiu: some o capim escolhido
    setup["pastos"] = pastos
    _put(db, scope, prop.id, setup, user_email)


def save_settings(db: Session, scope: Any, client_id: Any, prop_id: Any, data: dict, user_email: str = "") -> None:
    _, prop = _prop_of_client(db, scope, client_id, prop_id)
    cen, sis, met = (data or {}).get("cen"), (data or {}).get("sis"), (data or {}).get("met")
    if cen not in SCENARIOS or sis not in SYSTEMS:
        raise AreaRecordError("Escolha o cenário e o sistema de produção.")
    row = _row(db, scope, prop.id)
    setup = dict((row.data if row else None) or {})
    setup.update({"cen": cen, "sis": sis})
    if met in METHODS:
        setup["met"] = met
    _put(db, scope, prop.id, setup, user_email)


def save_ceilings(db: Session, scope: Any, data: dict, user_email: str = "") -> None:
    tetos = {}
    for k in DEFAULT_CEILING:
        v = _num((data or {}).get(k))
        if v is None or v <= 0 or v > 20:
            raise AreaRecordError(f"Informe o teto do sistema {SYSTEMS[k][0].lower()}, entre 0,1 e 20 UA/ha.")
        tetos[k] = round(v, 2)
    if not tetos["ext"] <= tetos["semi"] <= tetos["int"]:
        raise AreaRecordError("O teto do extensivo não pode passar o do semi-intensivo, nem este o do intensivo.")
    row = _row(db, scope, None)
    stored = dict((row.data if row else None) or {})
    stored["tetos"] = tetos
    stored["regiao"] = re.sub(r"\s+", " ", str((data or {}).get("regiao") or "")).strip()[:80]
    _put(db, scope, None, stored, user_email)


def fetch_climate(db: Session, scope: Any, client_id: Any, prop_id: Any) -> None:
    """Busca o clima do imóvel (TerraClimate) e guarda junto da análise."""
    from app.services import area_climate, sisgeo_saved

    _, prop = _prop_of_client(db, scope, client_id, prop_id)
    if not prop.geometry:
        raise AreaRecordError("O imóvel ainda não tem o perímetro no mapa.")
    data = area_climate.analyze_climate(prop.geometry)
    sisgeo_saved.keep(db, scope, prop.geometry, "clima", data)


# --------------------------------------------------------------------------- tela

def page_data(db: Session, scope: Any, client_id: Any, prop_id: Any = None, year: Any = None) -> dict:
    from app.services.area_cessions import usable_property_ids

    client = get_client(db, scope, client_id)
    if client is None:
        raise AreaRecordError("Não achei esse cliente. Atualize a página.")
    ids = usable_property_ids(db, scope, client.id)
    props = [p for p in list_properties(db, scope) if p.id in ids]
    base = {"client": {"id": client.id, "name": client.name}, "imoveis": [{"id": p.id, "nome": p.name, "mun": p.location or ""} for p in props],
            "capins": {k: {"t": v[0], "kg": v[1], "mm": v[2], "pb": v[3], "q": QUALITY[v[4]], "nota": v[4], "fert": v[5]} for k, v in CAPINS.items()},
            "est_f": {k: v[2] for k, v in STATES.items()}, "ad_f": {k: v[2] for k, v in FERT.items()},
            "estados": [{"k": k, "t": v[0], "s": v[1]} for k, v in STATES.items()],
            "adubos": [{"k": k, "t": v[0], "s": v[1]} for k, v in FERT.items()],
            "cenarios": [{"k": k, "t": v["t"]} for k, v in SCENARIOS.items()],
            "sistemas": [{"k": k, "t": v[0]} for k, v in SYSTEMS.items()],
            "metodos": [{"k": k, "t": v} for k, v in METHODS.items()],
            "forragens": [{"k": k, "t": v[0], "tms": v[1]} for k, v in FORRAGENS.items()], "aproveita": FORAGE_USE}
    if not props:
        return {**base, "imovel": None}
    pick = next((p for p in props if str(p.id) == str(prop_id)), None) or props[0]
    years = _production_years(db, scope, client)
    try:
        pick_year = int(year)
    except (TypeError, ValueError):
        pick_year = date.today().year
    if pick_year not in years:
        pick_year = date.today().year
    from app.services import area_report_settings

    return {**base, "imovel": pick.id, "anos": years, "ano": pick_year, "cap": compute(db, scope, pick, client, pick_year),
            "modelo": area_report_settings.model(db, scope, "capacidade")["partes"]}


# --------------------------------------------------------------------------- laudo em PDF (3 páginas)

def report_pdf(db: Session, scope: Any, client_id: Any, prop_id: Any, technician: int = 0, productions: bool = False, year: Any = None) -> tuple[bytes, str]:
    """Laudo em PDF. Com productions, entra o quadro das produções do ano que usam o imóvel (escolha do usuário na tela)."""
    from app.services import area_company, area_pasture_pdf
    from app.services.area_records import fmt_document

    client, prop = _prop_of_client(db, scope, client_id, prop_id)
    try:
        year = int(year) if year else date.today().year
    except (TypeError, ValueError):
        year = date.today().year
    c = compute(db, scope, prop, client, year)
    if not c["tem"]:
        raise AreaRecordError("Faça a análise de uso do solo do imóvel antes de gerar o laudo.")
    docs = area_company.for_documents(db, scope)
    company = area_company.get(db, scope)
    techs = docs.get("technicians") or []
    tech = techs[technician] if 0 <= technician < len(techs) else (techs[0] if techs else {})
    data = {
        "cap": c, "issued": date.today(), "client": {"name": client.name, "document": fmt_document(client.document) if getattr(client, "document", None) else ""},
        "property": {"name": prop.name, "location": prop.location or "", "registration": prop.registration or "", "car": prop.car_number or ""},
        "company": {"name": docs.get("company") or "", "document": f"CNPJ {fmt_document(company.document)}" if company and getattr(company, "document", None) else "",
                    "city": " - ".join(x for x in (getattr(company, "city", "") or "", getattr(company, "state", "") or "") if x) if company else ""},
        "logo": company.logo if company and getattr(company, "has_logo", False) else None,
        "technician": {"name": tech.get("name", ""), "title": tech.get("role", ""), "council": area_company.registry_label(tech.get("registry", ""))},
        "geometry": prop.geometry, "uso": _uso_map(db, scope, prop),
        "producoes": productions and bool(c["producoes"]["linhas"]),
    }
    from app.services import area_report_settings as ars

    modelo = ars.model(db, scope, "capacidade")
    data.update(number=ars.take_number(db, scope, "capacidade", f"{client.id}:{prop.id}:{year}"), contact=ars.footer_line(db, scope), partes=modelo["partes"],
                texto_final=ars.fill(modelo["texto"], {"imóvel": prop.name, "município": prop.location or "", "cliente": client.name,
                                                       "técnico": data["technician"]["name"], "data": date.today().strftime("%d/%m/%Y")}))
    pdf = area_pasture_pdf.build(data)
    slug = re.sub(r"[^a-z0-9]+", "_", name_key(prop.name or "imovel").lower()).strip("_")[:40] or "imovel"
    return pdf, f"capacidade_apascentamento_{slug}.pdf"


def _uso_map(db: Session, scope: Any, prop: AreaProperty) -> dict | None:
    from app.services import sisgeo_saved

    if not prop.geometry:
        return None
    try:
        return (sisgeo_saved.load(db, scope, prop.geometry).get("partes") or {}).get("uso")
    except Exception:
        return None
