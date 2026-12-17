"""Produção agropecuária do cliente no SiSGeo (pecuária). Desenho aprovado no canvas LFkNmnay… em 17/12/2026.

Cada produção é de UM ano, escolhido pelo usuário: ano passado = produção obtida (ciclo fechado); ano atual ou futuro = prevista.
A partir da forma de exploração e da quantidade da unidade (vacas, bezerros, bois magros…), o sistema monta o rebanho que a
produção forma (evolução do rebanho com índices padrão), confere o cadastro de semoventes nos 4 grupos (fêmeas com 18 meses ou
mais, fêmeas com menos de 18, machos com menos de 16 e machos com 16 ou mais), confere os pastos dos imóveis e calcula a receita
SOZINHO pelas planilhas de custo e receita (só o custo operacional e o Funrural). Produções do mesmo ano dividem animais e pastos.
Tudo é estimativa: quem confirma é o técnico.
"""

from __future__ import annotations

import copy
import json
import math
from datetime import date, datetime
from typing import Any
from zoneinfo import ZoneInfo

from sqlalchemy.orm import Session

from app.models.area_livestock import AreaLivestockGroup
from app.models.area_production import AreaProduction, AreaProductionSheet
from app.models.area_record import AreaClient
from app.services.area_records import AreaRecordError, _org, _org_filter, get_client, list_properties
from app.services.property_names import name_key

MODELS = (AreaProduction,)
MAX_QUANTITY = 100_000
UA_KG = 450
# Lotação usada enquanto a Capacidade dos pastos não está pronta: UA por hectare de pastagem (cenário conservador).
FUNRURAL = 0.015

# Índices padrão do rebanho (editáveis no futuro): natalidade, mortes, descarte, vacas por touro, descarte de touros,
# seleção de reprodutores, vacas em lactação e litros por vaca por dia.
IX = {"nat": 0.70, "mD": 0.06, "mP": 0.03, "mA": 0.02, "desc": 0.20, "vt": 25, "dT": 0.25, "sel": 0.30, "lac": 0.80, "L": 8}
IX_LABELS = [("Natalidade", "70%"), ("Morte até a desmama", "6%"), ("Morte depois da desmama", "3% ao ano"),
             ("Descarte de vacas", "20% ao ano"), ("Vacas por touro", "25"), ("Primeira cria", "36 meses")]

GROUPS = {"fa": "Fêmeas com 18 meses ou mais", "fb": "Fêmeas com menos de 18 meses",
          "ma": "Machos com menos de 16 meses", "mb": "Machos com 16 meses ou mais"}


class Form:
    __slots__ = ("key", "title", "unit", "units", "inform", "product", "group", "required", "recommended", "system", "activity", "phases", "sex", "place")

    def __init__(self, key, title, unit, units, inform, product, group, required, recommended, system, activity, phases="", sex="m", place="pasto"):
        self.key, self.title, self.unit, self.units, self.inform, self.product = key, title, unit, units, inform, product
        self.group, self.required, self.recommended, self.system = group, required, recommended, system
        self.activity, self.phases, self.sex, self.place = activity, phases, sex, place


FORMS = [
    Form("cria", "Cria", "vaca", "vacas", "fêmeas com 18 meses ou mais", "Bezerro", "fa", ["fa"], [], "Extensivo", "corte", "c"),
    Form("cr", "Cria e recria", "vaca", "vacas", "fêmeas com 18 meses ou mais", "Boi magro ou tourinho", "fa", ["fa", "ma"], ["fb"], "Extensivo", "corte", "cr"),
    Form("cc", "Cria, recria e engorda", "vaca", "vacas", "fêmeas com 18 meses ou mais", "Boi gordo", "fa", ["fa", "mb"], ["ma", "fb"], "Extensivo", "corte", "cre"),
    Form("rec", "Recria", "bezerro", "bezerros", "machos com menos de 16 meses", "Boi magro", "ma", ["ma"], [], "Extensivo", "corte", "r"),
    Form("re", "Recria e engorda", "bezerro", "bezerros", "machos com menos de 16 meses", "Boi gordo", "ma", ["ma", "mb"], [], "Extensivo", "corte", "re"),
    Form("ref", "Recria e engorda de fêmeas", "bezerra", "bezerras", "fêmeas com menos de 18 meses", "Novilha gorda", "fb", ["fb", "fa"], [], "Extensivo", "corte", "re", "f"),
    Form("eng", "Engorda", "boi magro", "bois magros", "machos com 16 meses ou mais", "Boi gordo", "mb", ["mb"], [], "Extensivo", "corte", "e"),
    Form("engf", "Engorda de fêmeas", "novilha ou vaca magra", "novilhas ou vacas magras", "fêmeas magras com 18 meses ou mais", "Novilha ou vaca gorda", "fa", ["fa"], [], "Extensivo", "corte", "e", "f"),
    Form("conf", "Engorda em confinamento", "boi magro", "bois magros", "machos com 16 meses ou mais", "Boi gordo, 2 giros no ano", "mb", ["mb"], [], "Intensivo", "corte", "e", "m", "conf"),
    Form("leite", "Leite", "vaca", "vacas", "fêmeas com 18 meses ou mais", "Leite", "fa", ["fa"], ["fb"], "Semi-intensivo", "leite"),
    Form("repr", "Produção de reprodutores", "vaca", "vacas", "fêmeas com 18 meses ou mais", "Touros e matrizes", "fa", ["fa", "mb"], ["ma", "fb"], "Extensivo", "repr"),
]
FORM_BY_KEY = {f.key: f for f in FORMS}
# Recria só de machos ou só de fêmeas: a recria pura é de machos.
DEFAULT_QTY = {"cria": 80, "cr": 80, "cc": 80, "rec": 40, "re": 30, "ref": 30, "eng": 40, "engf": 40, "conf": 100, "leite": 40, "repr": 60}

# --------------------------------------------------------------------------- planilhas: preços e quantidades padrão
REGION = "Sudoeste da Bahia"
PRICE_LABELS = {
    "boi": ("Boi gordo", "R$/@"), "vaca": ("Vaca gorda", "R$/@"), "bez": ("Bezerro desmamado", "R$/cabeça"), "bza": ("Bezerra desmamada", "R$/cabeça"),
    "mag": ("Boi magro", "R$/cabeça"), "nvm": ("Novilha ou vaca magra", "R$/cabeça"), "leite": ("Leite", "R$/litro"), "tjo": ("Touro jovem", "R$/cabeça"),
    "nma": ("Novilha para matriz", "R$/cabeça"), "dc": ("Diária no confinamento", "R$/cabeça/dia"), "coeL": ("Custo operacional do leite", "R$/litro"),
    "sal": ("Sal mineral", "R$/kg"), "rai": ("Vacina contra raiva", "R$/dose"), "clo": ("Vacina contra clostridioses", "R$/dose"), "ver": ("Vermífugo", "R$/mL"),
    "car": ("Carrapaticida", "R$/mL"), "med": ("Medicamentos e mata-bicheira", "R$/mL"), "ara": ("Arame para cercas", "R$/m"), "est": ("Estacas", "R$/unidade"),
    "die": ("Diesel", "R$/L"), "dia": ("Diária de serviço", "R$/diária"),
}
DEFAULT_SHEET = {
    "regiao": REGION,
    "anos": {
        "2026": {"ref": "nov/2026", "boi": 401, "vaca": 361, "sal": 7.76, "rai": 1.47, "clo": 1.52, "ver": 0.28, "car": 0.15, "med": 0.94, "ara": 1.76, "est": 38.33,
                 "die": 7.19, "dia": 74.6, "bez": 3795.05, "leite": 2.8943, "mag": 4604.17, "dc": 14.44, "tjo": 21000, "nma": 11664, "bza": 3225.79, "nvm": 3375.35, "coeL": 1.55},
        "2025": {"ref": "dez/2025", "boi": 330, "vaca": 297, "sal": 6.9, "rai": 1.4, "clo": 1.45, "ver": 0.27, "car": 0.14, "med": 0.9, "ara": 1.68, "est": 36.5,
                 "die": 6.08, "dia": 68.0, "bez": 3056.54, "leite": 2.47, "mag": 4287.5, "dc": 15.17, "tjo": None, "nma": None, "bza": 2598.06, "nvm": 2776.95, "coeL": None},
    },
    # [nome, quantidade por cabeça no ano, unidade, casas decimais, preço]
    "ins": [["Sal mineral", 16, "kg", 0, "sal"], ["Vacina contra raiva", 1, "dose", 0, "rai"], ["Vacina contra clostridioses", 1, "dose", 0, "clo"],
            ["Vermífugo", 17, "mL", 0, "ver"], ["Carrapaticida", 15, "mL", 0, "car"], ["Medicamentos e mata-bicheira", 3, "mL", 0, "med"],
            ["Arame para cercas", 7, "m", 0, "ara"], ["Estacas", 0.9, "un", 1, "est"], ["Diesel", 2.6, "L", 1, "die"]],
    "srv": [["Vaqueiro: sal, vacinas, rodízio e vistoria", 1.0, "diária", 1, "dia"], ["Temporário: roçada, aceiros, cercas e aguadas", 1.1, "diária", 1, "dia"]],
}
# Venda de cada produto: [arrobas ou unidades por cabeça, preço]
SALE = {"Bois gordos": [16, "boi"], "Novilhas": [10, "vaca"], "Vacas de descarte": [13, "vaca"], "Touros de descarte": [20, "vaca"],
        "Bezerros desmamados": [1, "bez"], "Bezerras desmamadas": [1, "bza"], "Bois magros": [1, "mag"], "Novilhas gordas": [10, "vaca"],
        "Novilhas e vacas gordas": [12, "vaca"], "Leite, litros": [1, "leite"], "Touros jovens": [1, "tjo"], "Novilhas para matriz": [1, "nma"],
        "Garrotes não selecionados": [1, "mag"], "Bezerras excedentes": [1, "bza"]}
BUY = {"rec": "bez", "re": "bez", "eng": "mag", "engf": "nvm", "ref": "bza"}  # compra da unidade no começo do ciclo
CONF_ARROBAS = 17.5
CONF_DAYS = 100


def today() -> date:
    return datetime.now(ZoneInfo("America/Bahia")).date()


def _n(value: Any) -> float:
    try:
        v = float(value)
    except (TypeError, ValueError):
        return 0.0
    return v if math.isfinite(v) else 0.0


def ua(kg: float) -> float:
    """UA da categoria: peso ÷ 450 kg, truncado em 2 casas."""
    return math.floor(kg / UA_KG * 100 + 1e-9) / 100


def nf(value: float, places: int = 0) -> str:
    text = f"{value:,.{places}f}"
    return text.replace(",", "X").replace(".", ",").replace("X", ".")


def brl(value: float, places: int = 0) -> str:
    return ("−" if value < 0 else "") + "R$ " + nf(abs(value), places)


# --------------------------------------------------------------------------- evolução do rebanho

def evolve(form_key: str, n: int) -> dict:
    """Rebanho que a produção forma (categorias com peso) e o que ela vende no ano."""
    f = FORM_BY_KEY[form_key].key
    cats: list[dict] = []
    sales: list[dict] = []

    def put(t, q, kg, g):
        cats.append({"t": t, "q": q, "kg": kg, "g": g})

    def sell(t, q, main):
        sales.append({"t": t, "q": q, "main": main})

    if f in ("cria", "cr", "cc", "leite", "repr"):
        desm = n * IX["nat"] * (1 - IX["mD"])
        m0 = f0 = desm / 2
        rep = n * (IX["desc"] + IX["mA"])
        f1 = f0 * (1 - IX["mP"])
        exc = max(0.0, f1 - rep)
        touros = n / IX["vt"]
        m1 = m0 * (1 - IX["mP"])
        m2 = m1 * (1 - IX["mP"])
        milk = f == "leite"
        put("Vacas de leite" if milk else "Vacas", n, 450 if milk else 330, {"fa": 1})
        put("Touros", touros, 750, {"mb": 1})
        put("Bezerros até 12 meses", m0, 180, {"ma": 1})
        put("Bezerras até 12 meses", f0, 160 if milk else 195, {"fb": 1})
        if f not in ("cria", "leite"):
            put("Garrotes de 13 a 24 meses", m1, 300, {"ma": 0.25, "mb": 0.75})
        put("Novilhas de reposição de 1 a 2 anos", rep, 240, {"fb": 0.5, "fa": 0.5})
        put("Novilhas de reposição de 2 a 3 anos", rep * (1 - IX["mP"]), 300, {"fa": 1})
        if f not in ("cria", "leite"):
            put("Novilhas para venda", exc, 240, {"fb": 0.5, "fa": 0.5})
        if f == "cc":
            put("Bois de 2 a 3 anos", m2, 450, {"mb": 1})
        if f == "cria":
            sell("Bezerros desmamados", m0, True)
            sell("Bezerras desmamadas", max(0.0, f0 - rep / (1 - IX["mP"])), False)
        if f == "cr":
            sell("Bois magros", m1, True)
            sell("Novilhas", exc, False)
        if f == "cc":
            sell("Bois gordos", m2 * (1 - IX["mP"]), True)
            sell("Novilhas", exc, False)
        if f == "repr":
            sell("Touros jovens", m1 * IX["sel"], True)
            sell("Novilhas para matriz", exc, True)
            sell("Garrotes não selecionados", m1 * (1 - IX["sel"]), False)
        if milk:
            sell("Leite, litros", n * IX["lac"] * IX["L"] * 305, True)
            sell("Bezerros desmamados", m0, False)
            sell("Bezerras excedentes", max(0.0, f0 - rep / (1 - IX["mP"])), False)
        sell("Vacas de descarte", n * IX["desc"], False)
        sell("Touros de descarte", touros * IX["dT"], False)
    elif f == "rec":
        put("Bezerros em recria", n, 285, {"ma": 1})
        sell("Bois magros", n * (1 - IX["mP"]), True)
    elif f == "re":
        put("Bezerros até 16 meses", n, 180, {"ma": 1})
        put("Bois magros de 16 a 30 meses", n * (1 - IX["mP"]), 390, {"mb": 1})
        sell("Bois gordos", n * (1 - IX["mP"]) ** 2, True)
    elif f == "ref":
        put("Bezerras até 18 meses", n, 195, {"fb": 1})
        put("Novilhas de 18 a 30 meses", n * (1 - IX["mP"]), 330, {"fa": 1})
        sell("Novilhas gordas", n * (1 - IX["mP"]) ** 2, True)
    elif f == "eng":
        put("Bois em engorda", n, 450, {"mb": 1})
        sell("Bois gordos", n * (1 - IX["mA"]), True)
    elif f == "engf":
        put("Novilhas e vacas em engorda", n, 400, {"fa": 1})
        sell("Novilhas e vacas gordas", n * (1 - IX["mA"]), True)
    else:  # confinamento: o gado come no cocho e não usa o pasto
        put("Bois no cocho, fora do pasto", n, 0, {"mb": 1})
        sell("Bois gordos", 2 * n * 0.99, True)

    ua_total = sum(c["q"] * ua(c["kg"]) for c in cats)
    heads = sum(c["q"] for c in cats)
    groups = {"fa": 0.0, "fb": 0.0, "ma": 0.0, "mb": 0.0}
    for c in cats:
        for k, share in c["g"].items():
            groups[k] += c["q"] * share
    groups[FORM_BY_KEY[f].group] = n  # o grupo da unidade pede exatamente a quantidade informada
    return {"cats": cats, "sales": sales, "ua": ua_total, "heads": heads, "groups": {k: round(v) for k, v in groups.items()}}


# --------------------------------------------------------------------------- planilhas de custo e receita

def _sheet_row(db: Session, scope: Any) -> AreaProductionSheet | None:
    return _org_filter(db.query(AreaProductionSheet), AreaProductionSheet, scope).first()


def sheet_data(db: Session, scope: Any) -> dict:
    """Planilhas da empresa; sem nada gravado, as padrão do SiSGeo."""
    row = _sheet_row(db, scope)
    data = copy.deepcopy(DEFAULT_SHEET)
    if row and isinstance(row.data, dict):
        for key in ("regiao", "ins", "srv"):
            if row.data.get(key):
                data[key] = row.data[key]
        for year, prices in (row.data.get("anos") or {}).items():
            data["anos"][str(year)] = {**data["anos"].get(str(year), {}), **prices}
    return data


def prices_for(sheet: dict, year: int) -> tuple[str, dict]:
    """Preços do ano da produção; ano sem preços usa o ano mais perto que tem."""
    years = sorted(int(y) for y in sheet["anos"])
    if str(year) in sheet["anos"]:
        return str(year), sheet["anos"][str(year)]
    before = [y for y in years if y <= year]
    pick = before[-1] if before else years[0]
    return str(pick), sheet["anos"][str(pick)]


def _price_name(key: str) -> str:
    return PRICE_LABELS.get(key, (key, ""))[0].lower()


def calculate(form_key: str, n: int, sheet: dict, year: int, ev: dict | None = None) -> dict:
    """Receita bruta, custo operacional e receita líquida da produção, linha a linha. Preço faltando vira aviso, não chute."""
    form = FORM_BY_KEY[form_key]
    ev = ev or evolve(form_key, n)
    used_year, P = prices_for(sheet, year)
    missing: list[str] = []

    def price(key):
        v = P.get(key)
        if v is None or v == "":
            name = _price_name(key)
            if name not in missing:
                missing.append(name)
            return None
        return _n(v)

    revenue = []
    for s in ev["sales"]:
        m = SALE.get(s["t"])
        if not m:
            continue
        per, key = m
        if form.key == "conf" and s["t"] == "Bois gordos":
            per = CONF_ARROBAS
        heads = round(s["q"])
        milk = s["t"].startswith("Leite")
        qty = s["q"] if milk else heads * per
        p = price(key)
        unit = "L" if milk else ("@" if key in ("boi", "vaca") else "cab")
        revenue.append({"t": "Leite" if milk else s["t"], "heads": 0 if milk else heads, "qty": qty, "unit": unit, "price": p,
                        "total": (qty * p) if p is not None else 0.0, "main": s["main"]})
    gross = sum(r["total"] for r in revenue)

    herd = ev["heads"]
    costs: list[dict] = []

    def add(group, t, qty_label, p, total):
        costs.append({"group": group, "t": t, "q": qty_label, "price": p, "total": total})

    if form.key == "conf":
        mag = price("mag")
        dc = price("dc")
        add("Compra de animais", "Bois magros, 2 giros", nf(2 * n) + " cab", mag, 2 * n * (mag or 0))
        add("Confinamento", f"Diárias no cocho, {CONF_DAYS} dias por giro", nf(2 * n * CONF_DAYS) + " diárias", dc, 2 * n * CONF_DAYS * (dc or 0))
    elif form.key == "leite":
        liters = next((r["qty"] for r in revenue if r["unit"] == "L"), 0.0)
        c = price("coeL")
        add("Custo do leite", "Concentrado, ordenha e manejo das vacas", nf(liters) + " L", c, liters * (c or 0))
    else:
        for group, rows in (("Insumos", sheet["ins"]), ("Serviços", sheet["srv"])):
            for name, per_head, unit, places, key in rows:
                p = price(key)
                q = _n(per_head) * herd
                add(group, name, nf(_n(per_head), int(places or 0)) + " " + unit + " por cabeça", p, q * (p or 0))
        if form.key in BUY:
            p = price(BUY[form.key])
            add("Compra de animais", form.units.capitalize(), nf(n) + " cab", p, n * (p or 0))
    add("Impostos sobre a venda", "Funrural sobre a venda", "1,5% da receita", None, gross * FUNRURAL)
    cost = sum(c["total"] for c in costs)
    groups = []
    for c in costs:
        g = next((x for x in groups if x["t"] == c["group"]), None)
        if g is None:
            g = {"t": c["group"], "rows": [], "total": 0.0}
            groups.append(g)
        g["rows"].append(c)
        g["total"] += c["total"]
    return {"year": used_year, "ref": P.get("ref") or used_year, "revenue": revenue, "gross": gross, "costs": groups, "cost": cost,
            "net": gross - cost, "missing": missing, "ok": not missing, "herd": herd}


def per_unit(form_key: str, sheet: dict, year: int) -> dict:
    """Planilha de uma forma: receita, custo e líquida por unidade (por vaca, por bezerro…), calculadas sobre 100 unidades."""
    calc = calculate(form_key, 100, sheet, year)
    return {"gross": calc["gross"] / 100, "cost": calc["cost"] / 100, "net": calc["net"] / 100, "missing": calc["missing"], "calc": calc}


# --------------------------------------------------------------------------- cadastro de semoventes e pastos

_DEFAULT_AGE = {"matrizes": 48, "vacas": 48, "novilhas": 24, "garrotas": 15, "bezerras": 6,
                "touros": 48, "bois": 36, "novilhos": 24, "garrotes": 14, "bezerros": 6}
_FEMALE = {"matrizes", "vacas", "novilhas", "garrotas", "bezerras"}
_MALE = {"touros", "bois", "novilhos", "garrotes", "bezerros"}


def herd_group(category: str, age_months: int | None) -> str | None:
    """Em qual dos 4 grupos do cadastro o animal entra. Sem idade informada, vale a idade típica da categoria."""
    key = name_key(category).lower()
    if key in _FEMALE:
        sex = "f"
    elif key in _MALE:
        sex = "m"
    else:
        return None
    age = age_months if age_months is not None else _DEFAULT_AGE.get(key, 24)
    if sex == "f":
        return "fa" if age >= 18 else "fb"
    return "mb" if age >= 16 else "ma"


def _client(db: Session, scope: Any, client_id: Any) -> AreaClient:
    client = get_client(db, scope, client_id)
    if client is None:
        raise AreaRecordError("Não achei esse cliente. Atualize a página.")
    return client


def _herd_by_property(db: Session, scope: Any, client: AreaClient) -> dict[int | None, dict]:
    """Bovinos do cadastro de semoventes, por imóvel, nos 4 grupos."""
    rows = _org_filter(db.query(AreaLivestockGroup), AreaLivestockGroup, _org(scope)).filter(AreaLivestockGroup.client_id == client.id).all()
    out: dict[int | None, dict] = {}
    for g in rows:
        if name_key(g.species).lower() != "bovino":
            continue
        grp = herd_group(g.category, g.age_months)
        if not grp:
            continue
        d = out.setdefault(g.property_id, {"fa": 0, "fb": 0, "ma": 0, "mb": 0, "total": 0})
        d[grp] += int(g.quantity or 0)
        d["total"] += int(g.quantity or 0)
    return out


def _pasture(db: Session, scope: Any, prop_id: int) -> tuple[float | None, float]:
    """(hectares de pasto, UA que o pasto sustenta no ano) do módulo Capacidade dos pastos; (None, 0) quando não há análise."""
    from app.services import area_pasture

    return area_pasture.property_capacity(db, scope, prop_id)


def _client_properties(db: Session, scope: Any, client: AreaClient) -> list:
    from app.services.area_cessions import usable_property_ids

    ids = usable_property_ids(db, scope, client.id)
    return [p for p in list_properties(db, scope) if p.id in ids]


def _same_year(db: Session, scope: Any, client: AreaClient, year: int, skip_id: int | None) -> list[AreaProduction]:
    q = _org_filter(db.query(AreaProduction), AreaProduction, scope).filter(AreaProduction.client_id == client.id, AreaProduction.year == year)
    return [p for p in q.order_by(AreaProduction.id).all() if p.id != skip_id]


# --------------------------------------------------------------------------- simulação (assistente) e gravação

def _clean_year(value: Any) -> int:
    try:
        year = int(value)
    except (TypeError, ValueError):
        raise AreaRecordError("Escolha o ano da produção.")
    if not 2000 <= year <= today().year + 5:
        raise AreaRecordError("Escolha um ano entre 2000 e " + str(today().year + 5) + ".")
    return year


def _clean_date(value: Any, fallback: date) -> date:
    text = str(value or "").strip()
    for fmt in ("%Y-%m-%d", "%d/%m/%Y"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    return fallback


def simulate(db: Session, scope: Any, client_id: Any, data: dict, production_id: int | None = None) -> dict:
    """Tudo que o assistente mostra a cada informação: situação, rebanho, cadastro, imóveis sugeridos, pastos e receita."""
    client = _client(db, scope, client_id)
    data = data if isinstance(data, dict) else {}
    year = _clean_year(data.get("ano") or today().year)
    form_key = str(data.get("forma") or "")
    form = FORM_BY_KEY.get(form_key)
    n = int(_n(data.get("quantidade")))
    n = max(0, min(n, MAX_QUANTITY))
    closed = year < today().year
    start = _clean_date(data.get("inicio"), date(year, 1, 1))
    end = _clean_date(data.get("fim"), date(year, 12, 31))
    out: dict = {"ano": year, "obtida": closed, "inicio": start.strftime("%d/%m/%Y"), "fim": end.strftime("%d/%m/%Y"),
                 "situacao": "Obtida" if closed else "Prevista",
                 "situacao_texto": (f"Produção obtida: o ciclo fechou em {end.strftime('%d/%m/%Y')}. A receita sai com os preços de {year}." if closed
                                    else f"Produção prevista: o ciclo vai até {end.strftime('%d/%m/%Y')} e ainda não fechou. A receita é uma previsão."),
                 "forma": None, "quantidade": n}

    others = _same_year(db, scope, client, year, production_id)
    herd = _herd_by_property(db, scope, client)
    props = _client_properties(db, scope, client)
    other_ua: dict[int, float] = {}
    other_groups = {"fa": 0, "fb": 0, "ma": 0, "mb": 0}
    for o in others:
        for pl in o.places or []:
            pid = pl.get("id")
            if pid:
                other_ua[pid] = other_ua.get(pid, 0.0) + _n(pl.get("ua"))
        if o.form in FORM_BY_KEY:
            for k, v in evolve(o.form, o.quantity)["groups"].items():
                other_groups[k] += v
    out["outras"] = [{"id": o.id, "t": FORM_BY_KEY[o.form].title if o.form in FORM_BY_KEY else o.form, "n": o.quantity,
                      "un": FORM_BY_KEY[o.form].units if o.form in FORM_BY_KEY else ""} for o in others]

    if not form:
        out["imoveis"] = []
        return out
    ev = evolve(form.key, n) if n > 0 else None
    cad_total = {k: sum(h.get(k, 0) for h in herd.values()) for k in GROUPS}
    cad_free = {k: max(0, cad_total[k] - other_groups[k]) for k in GROUPS}
    out["forma"] = {"key": form.key, "t": form.title, "unit": form.unit, "units": form.units, "inform": form.inform, "product": form.product,
                    "activity": form.activity, "phases": form.phases, "sex": form.sex, "place": form.place, "system": form.system}
    out["cadastro_unidade"] = {"total": cad_total[form.group], "livres": cad_free[form.group], "usadas": cad_total[form.group] - cad_free[form.group]}

    # imóveis: capacidade livre e sugestão de área
    conf = form.place == "conf"
    rows = []
    for p in props:
        pasture, cap = _pasture(db, scope, p.id)
        used = min(cap, other_ua.get(p.id, 0.0))
        h = herd.get(p.id, {})
        rows.append({"id": p.id, "t": p.name, "mun": p.location or "", "pasto": pasture, "cap": cap, "outras": used, "livre": max(0.0, cap - used),
                     "unidade": h.get(form.group, 0), "animais": h.get("total", 0)})
    chosen = data.get("imoveis")
    if isinstance(chosen, list):
        picked = {}
        for item in chosen:
            if isinstance(item, dict) and item.get("id") is not None:
                try:
                    picked[int(item["id"])] = item.get("ha")
                except (TypeError, ValueError):
                    continue
        suggested = False
    else:
        picked = {r["id"]: None for r in rows if r["animais"] > 0} or ({rows[0]["id"]: None} if len(rows) == 1 else {})
        suggested = True
    need = 0.0 if (conf or not ev) else ev["ua"]
    sel = [r for r in rows if r["id"] in picked]
    # área digitada vale; o resto é dividido pelos animais da unidade e transborda para quem tem espaço
    alloc = {r["id"]: 0.0 for r in sel}
    typed = {}
    for r in sel:
        v = picked.get(r["id"])
        if v not in (None, "") and r["pasto"]:
            ha = max(0.0, min(_n(str(v).replace(".", "").replace(",", ".") if isinstance(v, str) else v), r["pasto"]))
            typed[r["id"]] = ha
            alloc[r["id"]] = min(r["livre"], ha * r["cap"] / r["pasto"]) if r["pasto"] else 0.0
    rest = max(0.0, need - sum(alloc.values()))
    free_rows = [r for r in sel if r["id"] not in typed and r["livre"] > 0]
    weight = sum(max(r["unidade"], 0) for r in free_rows)
    for r in free_rows:
        share = (r["unidade"] / weight) if weight else 1 / len(free_rows)
        alloc[r["id"]] = min(r["livre"], rest * share)
    rest = max(0.0, need - sum(alloc.values()))
    for r in free_rows:
        if rest <= 0:
            break
        add = min(r["livre"] - alloc[r["id"]], rest)
        alloc[r["id"]] += add
        rest -= add
    imoveis = []
    for r in rows:
        on = r["id"] in picked
        a = alloc.get(r["id"], 0.0) if on else 0.0
        ha_per_ua = (r["pasto"] / r["cap"]) if r["cap"] else 0.0
        ha = typed.get(r["id"], a * ha_per_ua) if on else 0.0
        imoveis.append({"id": r["id"], "t": r["t"], "mun": r["mun"], "on": on, "sugerido": on and suggested and r["animais"] > 0,
                        "animais": r["animais"], "unidade": r["unidade"], "sem_analise": r["pasto"] is None,
                        "pasto": r["pasto"] or 0.0, "cap": r["cap"], "outras_ua": r["outras"], "outras_ha": r["outras"] * ha_per_ua,
                        "livre_ha": max(0.0, (r["pasto"] or 0) - r["outras"] * ha_per_ua), "livre_ua": r["livre"],
                        "ha": ha, "ua": a, "sobra_ha": max(0.0, (r["pasto"] or 0) - (r["outras"] + a) * ha_per_ua)})
    out["imoveis"] = imoveis
    on_rows = [i for i in imoveis if i["on"]]
    ha_total = sum(i["ha"] for i in on_rows)
    free_total = sum(i["livre_ua"] for i in on_rows)
    free_ha = sum(i["livre_ha"] for i in on_rows)
    # lotação média do pasto (UA/ha) dos imóveis marcados; sem marcado, a de todos os imóveis com análise
    base = [i for i in on_rows if i["cap"] and i["pasto"]] or [i for i in imoveis if i["cap"] and i["pasto"]]
    uaha = (sum(i["cap"] for i in base) / sum(i["pasto"] for i in base)) if base else 0.0
    short_ua = max(0.0, need - free_total)
    out["imoveis_resumo"] = {"n": len(on_rows), "ha": ha_total, "livre_ua": free_total, "livre_ha": free_ha, "nomes": [i["t"] for i in on_rows],
                             "uaha": uaha, "precisa_ha": (need / uaha) if uaha else None, "falta_ua": short_ua,
                             "falta_ha": (short_ua / uaha) if uaha else None, "sobra_ua": max(0.0, free_total - need),
                             "sobra_ha": max(0.0, free_ha - need / uaha) if uaha else 0.0,
                             "max_n": int(n * free_total / need + 1e-9) if need > 0 else None}
    for i in imoveis:
        i["cheio"] = i["on"] and short_ua > 0.01 and i["livre_ua"] > 0 and i["ua"] >= i["livre_ua"] - 0.01

    if not ev:
        return out
    cad = []
    for k in ["fa", "mb", "fb", "ma"]:
        if k in form.required or k in form.recommended:
            q = ev["groups"][k]
            have = cad_free[k]
            cad.append({"k": k, "t": GROUPS[k], "pede": q, "tem": have, "obrigatorio": k in form.required, "ok": have >= q})
    missing_unit = max(0, n - cad_free[form.group])
    fits = conf or (ev["ua"] <= free_total + 1e-6 and bool(on_rows))
    out["rebanho"] = {"cats": [{"t": c["t"], "q": round(c["q"]), "ua": c["q"] * ua(c["kg"])} for c in ev["cats"]], "cabecas": round(ev["heads"]), "ua": 0.0 if conf else ev["ua"]}
    out["cadastro"] = cad
    out["falta_unidade"] = missing_unit
    out["cabe"] = fits
    out["fora_do_pasto"] = conf
    sheet = sheet_data(db, scope)
    calc = calculate(form.key, n, sheet, year, ev)
    out["receita"] = _calc_dict(calc)
    main = next((s for s in ev["sales"] if s["main"]), None)
    if main:
        out["principal"] = (nf(main["q"]) + " litros de leite por ano") if main["t"].startswith("Leite") else f"{round(main['q'])} {main['t'].lower()} por ano"
    return out


def _calc_dict(calc: dict) -> dict:
    return {"ano": calc["year"], "ref": calc["ref"], "bruta": calc["gross"], "custo": calc["cost"], "liquida": calc["net"], "faltam": calc["missing"],
            "rebanho": round(calc["herd"]),
            "linhas": [{"t": r["t"], "cab": r["heads"], "qtd": r["qty"], "un": r["unit"], "preco": r["price"], "total": r["total"], "principal": r["main"]} for r in calc["revenue"]],
            "custos": [{"t": g["t"], "total": g["total"], "linhas": [{"t": c["t"], "q": c["q"], "preco": c["price"], "total": c["total"]} for c in g["rows"]]} for g in calc["costs"]]}


def save(db: Session, scope: Any, client_id: Any, data: dict, user_email: str = "", production_id: int | None = None) -> AreaProduction:
    client = _client(db, scope, client_id)
    data = data if isinstance(data, dict) else {}
    if production_id:
        prod = get(db, scope, client.id, production_id)
    else:
        prod = None
    form_key = str(data.get("forma") or "")
    if form_key not in FORM_BY_KEY:
        raise AreaRecordError("Marque ao menos uma fase da exploração.")
    n = int(_n(data.get("quantidade")))
    if n < 1:
        raise AreaRecordError("Informe a quantidade de " + FORM_BY_KEY[form_key].units + ".")
    if n > MAX_QUANTITY:
        raise AreaRecordError("Quantidade muito alta. Confira o número.")
    sim = simulate(db, scope, client.id, data, production_id)
    places = [{"id": i["id"], "name": i["t"], "ha": round(i["ha"], 2), "ua": round(i["ua"], 2)} for i in sim["imoveis"] if i["on"]]
    if not places:
        raise AreaRecordError("Escolha ao menos um imóvel onde a produção acontece.")
    year = sim["ano"]
    if prod is None:
        prod = AreaProduction(organization_id=_org(scope), client_id=client.id, created_by=user_email)
        db.add(prod)
    prod.year = year
    prod.form = form_key
    prod.quantity = n
    prod.cycle_start = _clean_date(data.get("inicio"), date(year, 1, 1))
    prod.cycle_end = _clean_date(data.get("fim"), date(year, 12, 31))
    if prod.cycle_end < prod.cycle_start:
        raise AreaRecordError("O fim do ciclo não pode vir antes do início.")
    prod.places = places
    db.flush()
    return prod


def get(db: Session, scope: Any, client_id: int, production_id: Any) -> AreaProduction:
    try:
        pid = int(production_id)
    except (TypeError, ValueError):
        pid = 0
    prod = _org_filter(db.query(AreaProduction), AreaProduction, scope).filter(AreaProduction.client_id == client_id, AreaProduction.id == pid).first()
    if prod is None:
        raise AreaRecordError("Não achei essa produção. Atualize a página.")
    return prod


def delete(db: Session, scope: Any, client_id: Any, production_id: Any) -> None:
    client = _client(db, scope, client_id)
    db.delete(get(db, scope, client.id, production_id))


def delete_for_client(db: Session, client_id: int) -> None:
    db.query(AreaProduction).filter(AreaProduction.client_id == client_id).delete(synchronize_session=False)


def wizard_data(prod: AreaProduction | None) -> dict:
    """Estado inicial do assistente: em branco ou o da produção que vai ser editada."""
    base = {"forms": [{"key": f.key, "t": f.title, "unit": f.unit, "units": f.units, "inform": f.inform, "product": f.product, "activity": f.activity,
                       "phases": f.phases, "sex": f.sex, "place": f.place, "qtd": DEFAULT_QTY[f.key]} for f in FORMS],
            "anos": [today().year - 2, today().year - 1, today().year, today().year + 1], "ano_atual": today().year, "indices": IX_LABELS}
    if prod:
        base["producao"] = {"id": prod.id, "ano": prod.year, "forma": prod.form, "quantidade": prod.quantity, "inicio": prod.cycle_start.strftime("%d/%m/%Y"),
                            "fim": prod.cycle_end.strftime("%d/%m/%Y"), "imoveis": [{"id": p.get("id"), "ha": p.get("ha")} for p in prod.places or [] if p.get("id")]}
        if prod.year not in base["anos"]:
            base["anos"] = sorted(set(base["anos"]) | {prod.year})
    return base


def _summary(db: Session, scope: Any, client: AreaClient, prod: AreaProduction, sheet: dict, herd: dict) -> dict:
    form = FORM_BY_KEY.get(prod.form)
    ev = evolve(prod.form, prod.quantity)
    calc = calculate(prod.form, prod.quantity, sheet, prod.year, ev)
    closed = prod.year < today().year
    places = prod.places or []
    main = next((s for s in ev["sales"] if s["main"]), None)
    main_txt = ""
    if main:
        main_txt = (nf(main["q"]) + " litros de leite por ano") if main["t"].startswith("Leite") else f"{round(main['q'])} {main['t'].lower()} por ano"
    return {"id": prod.id, "ano": prod.year, "forma": form.title if form else prod.form, "forma_key": prod.form, "quantidade": prod.quantity,
            "unidades": form.units if form else "", "unidade": form.unit if form else "", "obtida": closed, "situacao": "Obtida" if closed else "Prevista",
            "inicio": prod.cycle_start.strftime("%d/%m/%Y"), "fim": prod.cycle_end.strftime("%d/%m/%Y"),
            "imoveis": [{"id": p.get("id"), "t": p.get("name") or "Imóvel", "ha": _n(p.get("ha")), "ua": _n(p.get("ua"))} for p in places],
            "ha": sum(_n(p.get("ha")) for p in places), "ua": 0.0 if (form and form.place == "conf") else ev["ua"],
            "principal": main_txt, "receita": calc["gross"], "custo": calc["cost"], "liquida": calc["net"], "faltam": calc["missing"]}


def overview(db: Session, scope: Any, client_id: Any) -> dict:
    """Lista de produções do cliente (mais novas primeiro), com o resumo do ano atual."""
    client = _client(db, scope, client_id)
    sheet = sheet_data(db, scope)
    herd = _herd_by_property(db, scope, client)
    rows = _org_filter(db.query(AreaProduction), AreaProduction, scope).filter(AreaProduction.client_id == client.id).order_by(AreaProduction.year.desc(), AreaProduction.id).all()
    items = []
    by_year: dict[int, list] = {}
    for p in rows:
        if p.form not in FORM_BY_KEY:
            continue
        s = _summary(db, scope, client, p, sheet, herd)
        by_year.setdefault(p.year, []).append((p, s))
        items.append(s)
    # avisos de cada produção: pastos e cadastro, olhando as outras do mesmo ano
    cad_total = {k: sum(h.get(k, 0) for h in herd.values()) for k in GROUPS}
    for year, lst in by_year.items():
        used = {"fa": 0, "fb": 0, "ma": 0, "mb": 0}
        for p, s in lst:
            form = FORM_BY_KEY[p.form]
            ev = evolve(p.form, p.quantity)
            free = max(0, cad_total[form.group] - used[form.group])
            s["falta_unidade"] = max(0, p.quantity - free)
            for k, v in ev["groups"].items():
                used[k] += v
            s["sem_pasto"] = form.place != "conf" and not any(_n(pl.get("ua")) > 0 for pl in p.places or [])
            s["fora_do_pasto"] = form.place == "conf"
    year_now = today().year
    now_items = [s for s in items if s["ano"] == year_now]
    props = _client_properties(db, scope, client)
    cap = 0.0
    for p in props:
        cap += _pasture(db, scope, p.id)[1]
    use = sum(s["ua"] for s in now_items)
    return {"client": {"id": client.id, "name": client.name}, "items": items, "ano_atual": year_now,
            "resumo": {"cap": cap, "uso": use, "n_ano": len(now_items), "liquida_ano": sum(s["liquida"] for s in now_items),
                       "avisos": sum(1 for s in now_items if s.get("falta_unidade") or s.get("sem_pasto"))},
            "cadastro_bovinos": sum(cad_total.values())}


def page_data(db: Session, scope: Any, client_id: Any, production_id: Any) -> dict:
    """A página de uma produção: resumo, rebanho, cadastro e a receita calculada linha a linha."""
    client = _client(db, scope, client_id)
    prod = get(db, scope, client.id, production_id)
    if prod.form not in FORM_BY_KEY:
        raise AreaRecordError("Essa produção usa uma forma de exploração que não existe mais.")
    sheet = sheet_data(db, scope)
    herd = _herd_by_property(db, scope, client)
    s = _summary(db, scope, client, prod, sheet, herd)
    sim = simulate(db, scope, client.id, {"ano": prod.year, "forma": prod.form, "quantidade": prod.quantity,
                                          "inicio": s["inicio"], "fim": s["fim"], "imoveis": [{"id": p.get("id"), "ha": p.get("ha")} for p in prod.places or [] if p.get("id")]}, prod.id)
    form = FORM_BY_KEY[prod.form]
    return {"client": {"id": client.id, "name": client.name}, "producao": s, "sim": sim, "sistema": form.system, "regiao": sheet.get("regiao") or REGION,
            "planilha": planilha(sheet, prod.form, prod.year), "wizard": wizard_data(prod)}


# --------------------------------------------------------------------------- planilhas: tela e gravação

def planilha(sheet: dict, form_key: str, year: int) -> dict:
    """Uma planilha aberta: o que entra por unidade e os preços usados."""
    form = FORM_BY_KEY[form_key]
    pu = per_unit(form_key, sheet, year)
    calc = pu["calc"]
    used_year, P = prices_for(sheet, year)
    keys = []
    for r in SALE.values():
        keys.append(r[1])
    keys += [r[4] for r in sheet["ins"] + sheet["srv"]] + list(BUY.values()) + ["dc", "coeL"]
    seen = []
    for k in keys:
        if k not in seen and k in PRICE_LABELS:
            seen.append(k)
    return {"key": form.key, "t": form.title, "unit": form.unit, "system": form.system, "ano": used_year, "ref": P.get("ref") or used_year,
            "receita": pu["gross"], "custo": pu["cost"], "liquida": pu["net"], "faltam": pu["missing"],
            "linhas": [{"t": r["t"], "q": r["qty"] / 100, "un": r["unit"], "preco": r["price"], "total": r["total"] / 100} for r in calc["revenue"]],
            "custos": [{"t": g["t"], "total": g["total"] / 100, "linhas": [{"t": c["t"], "q": c["q"], "preco": c["price"], "total": c["total"] / 100} for c in g["rows"]]} for g in calc["costs"]]}


def sheets_overview(db: Session, scope: Any, year: Any = None) -> dict:
    sheet = sheet_data(db, scope)
    years = sorted(sheet["anos"], key=int)
    pick = str(year) if str(year) in sheet["anos"] else (str(today().year) if str(today().year) in sheet["anos"] else years[-1])
    row = _sheet_row(db, scope)
    forms = []
    for f in FORMS:
        pu = per_unit(f.key, sheet, int(pick))
        forms.append({"key": f.key, "t": f.title, "unit": f.unit, "system": f.system, "receita": pu["gross"], "custo": pu["cost"], "liquida": pu["net"], "faltam": pu["missing"]})
    prices = [{"k": k, "t": PRICE_LABELS[k][0], "un": PRICE_LABELS[k][1], "v": sheet["anos"][pick].get(k)} for k in PRICE_LABELS]
    return {"anos": years, "ano": pick, "ref": sheet["anos"][pick].get("ref") or pick, "regiao": sheet.get("regiao") or REGION, "forms": forms, "precos": prices,
            "ins": sheet["ins"], "srv": sheet["srv"], "planilhas": {f.key: planilha(sheet, f.key, int(pick)) for f in FORMS},
            "editado": bool(row and row.data), "editado_por": (row.updated_by if row else "") or ""}


def save_prices(db: Session, scope: Any, data: dict, user_email: str = "") -> None:
    """Grava os preços de um ano e as quantidades por cabeça. Vale para todas as planilhas e todas as produções."""
    if not isinstance(data, dict):
        raise AreaRecordError("Não entendi os valores. Atualize a página.")
    year = str(_clean_year(data.get("ano")))
    raw = data.get("precos") if isinstance(data.get("precos"), dict) else {}
    prices = {}
    for k in PRICE_LABELS:
        if k not in raw:
            continue
        v = raw[k]
        if v in (None, ""):
            prices[k] = None
            continue
        value = _n(str(v).replace(".", "").replace(",", ".") if isinstance(v, str) else v)
        if value < 0 or value > 10_000_000:
            raise AreaRecordError("Confira o preço de " + PRICE_LABELS[k][0].lower() + ".")
        prices[k] = round(value, 4)
    ref = str(data.get("ref") or "").strip()[:20]
    row = _sheet_row(db, scope)
    if row is None:
        row = AreaProductionSheet(organization_id=_org(scope), data={}, created_by=user_email)
        db.add(row)
    stored = copy.deepcopy(row.data or {})
    anos = stored.setdefault("anos", {})
    anos[year] = {**anos.get(year, {}), **prices, **({"ref": ref} if ref else {})}
    for key in ("ins", "srv"):
        rows = data.get(key)
        if isinstance(rows, list) and rows:
            base = {r[0]: r for r in DEFAULT_SHEET[key]}
            clean = []
            for r in rows:
                if not isinstance(r, (list, tuple)) or len(r) < 2 or r[0] not in base:
                    continue
                q = _n(str(r[1]).replace(",", ".") if isinstance(r[1], str) else r[1])
                if q < 0 or q > 10_000:
                    raise AreaRecordError("Confira a quantidade de " + str(r[0]).lower() + ".")
                b = base[r[0]]
                clean.append([b[0], round(q, 3), b[2], b[3], b[4]])
            if clean:
                stored[key] = clean
    row.data = json.loads(json.dumps(stored))
    row.updated_by = user_email
    db.flush()


def copy_year(db: Session, scope: Any, year: Any, user_email: str = "") -> str:
    """Abre os preços de um ano novo a partir do último ano que tem preços."""
    target = _clean_year(year)
    sheet = sheet_data(db, scope)
    if str(target) in sheet["anos"]:
        raise AreaRecordError(f"{target} já tem preços.")
    _, last = prices_for(sheet, target)
    save_prices(db, scope, {"ano": target, "precos": {k: v for k, v in last.items() if k in PRICE_LABELS}, "ref": "a atualizar"}, user_email)
    return str(target)
