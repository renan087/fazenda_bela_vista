"""Laudo da produção agropecuária (pecuária de corte e leite). Desenho aprovado no canvas LFkNmnay… em 17/12/2026.

O laudo cumpre os campos do modelo de cadastro da produção usado pelas instituições (seções 1 a 8) e soma estudos técnicos da
empresa (resumo, rebanho, receita e custos, imóveis e pastos, cadastro de semoventes, método), escolhidos pelo técnico.
O que já existe no SiSGeo vem preenchido; o técnico completa o resto numa janela de 3 abas e o que ele informa fica gravado na
produção (coluna ``report``). O laudo é da empresa de assistência técnica: não cita banco, agente financeiro nem sistema de terceiros.
"""

from __future__ import annotations

import re
from datetime import date
from typing import Any

from sqlalchemy.orm import Session

from app.models.area_cession import AreaCession
from app.models.area_production import AreaProduction
from app.models.area_record import AreaClient, AreaProperty
from app.services import area_production as ap
from app.services.area_records import AreaRecordError, _org_filter, digits, fmt_document

# nível da planilha -> nomes de tecnologia do modelo que combinam com ele (o primeiro é o padrão)
TECH = {"b": ["Baixa", "Média-baixa"], "m": ["Média", "Média-baixa", "Média-alta"], "a": ["Alta", "Média-alta", "Ponta"]}
TECH_ORDER = ["Baixa", "Média-baixa", "Média", "Média-alta", "Alta", "Ponta"]
CHAIN = {"ind": "Independente", "par": "Integração parcial", "tot": "Integração total"}
CHAIN_SHORT = {"ind": "Independente", "par": "Parcial", "tot": "Total"}
ORIGINS = {"proprio": "Próprio", "arrendado": "Arrendado", "cedido": "Cedido", "parceria": "Parceria"}
KIND_ORIGIN = {"comodato": "cedido", "arrendamento": "arrendado", "parceria": "parceria"}
SECTIONS = [("resumo", "Resumo técnico", "Conclusão, receita, custo e margem da produção"),
            ("mapa", "Mapa dos imóveis", "Perímetros e pastos da análise de uso do solo"),
            ("rebanho", "Evolução do rebanho", "Categorias do ano, índices e vendas da planilha"),
            ("receita", "Receita e custos", "Quadro da planilha, item por item"),
            ("capacidade", "Capacidade de apascentamento", "UA da produção × o que o pasto sustenta no ano"),
            ("cadastro", "Conferência com o cadastro", "Semoventes do cliente nos 4 grupos de idade")]
SECTION_KEYS = [k for k, _, _ in SECTIONS]
# custeio = insumos + serviços (o que o modelo chama de valor de referência de custeio)
CUSTEIO_GROUPS = {"Insumos", "Serviços", "Alimentação e ordenha", "Confinamento", "Compra de animais"}
# ganho de peso (recria e engorda): peso de entrada em kg e dias da fase, por forma de exploração
GAIN = {"rec": (180, 365, 390), "re": (180, 630, None), "ref": (195, 540, None), "eng": (390, 180, None), "engf": (330, 150, None), "conf": (390, 100, 525)}
COW_FORMS = ("cria", "cr", "cc", "ccv", "repr")


def _client_prod(db: Session, scope: Any, client_id: Any, production_id: Any) -> tuple[AreaClient, AreaProduction]:
    client = ap._client(db, scope, client_id)
    prod = ap.get(db, scope, client.id, production_id)
    if prod.form not in ap.FORM_BY_KEY:
        raise AreaRecordError("Essa produção usa uma forma de exploração que não existe mais.")
    return client, prod


def _split_place(location: str) -> tuple[str, str]:
    """'Piatã, BA' ou 'Piatã - BA' -> ('Piatã', 'BA')."""
    text = (location or "").strip()
    m = re.match(r"^(.*?)[\s,/-]+([A-Za-z]{2})$", text)
    return (m.group(1).strip(" ,-/"), m.group(2).upper()) if m else (text, "")


def _cpf(value: Any) -> str:
    d = digits(value)[:14]
    return fmt_document(d) if len(d) in (11, 14) else ""


def _money(value: Any) -> float:
    v = ap._n(str(value).replace(".", "").replace(",", ".") if isinstance(value, str) else value)
    return max(0.0, min(v, 1e9))


def _pct(value: Any) -> float:
    v = ap._n(str(value).replace(".", "").replace(",", ".") if isinstance(value, str) else value)
    return max(0.0, min(v, 100.0))


def _origins(db: Session, scope: Any, client: AreaClient, prop_ids: list[int]) -> dict[int, dict]:
    """Origem de cada imóvel para o cliente: próprio, ou pelo contrato de cessão em vigor (cedido, arrendado, parceria) com os cedentes."""
    from app.services import area_cessions

    out: dict[int, dict] = {}
    for pid in prop_ids:
        prop = db.get(AreaProperty, pid)
        if prop is None:
            continue
        own = area_cessions.owners(db, scope, prop)
        if any(o.get("client_id") == client.id for o in own):
            out[pid] = {"origem": "proprio", "cedente": "", "cpf": "", "contrato": ""}
            continue
        ces = [c for c in area_cessions.list_cessions(db, scope, pid) if c.lessee_id == client.id and area_cessions.in_force(c)]
        if ces:
            c: AreaCession = ces[0]
            names, docs = [], []
            for g in c.grantors or []:
                person = db.get(AreaClient, g.get("client_id")) if g.get("client_id") else None
                names.append((person.name if person else g.get("name")) or "")
                if person and person.document:
                    docs.append(fmt_document(person.document))
            when = area_cessions.fmt_date(c.sign_date or c.start_date)
            out[pid] = {"origem": KIND_ORIGIN.get(c.kind, "cedido"), "cedente": " e ".join(n for n in names if n), "cpf": ", ".join(docs),
                        "contrato": f"contrato de {area_cessions.KINDS.get(c.kind, ('cessão',))[0].lower()} de {when}" if when else "contrato de cessão"}
        else:
            out[pid] = {"origem": "proprio" if prop.client_id == client.id else "cedido", "cedente": "", "cpf": "", "contrato": ""}
    return out


def _known_cpfs(db: Session, scope: Any) -> dict[str, str]:
    """CPF de cada responsável técnico, guardado nos laudos já feitos (o cadastro da empresa não guarda CPF)."""
    out: dict[str, str] = {}
    rows = _org_filter(db.query(AreaProduction), AreaProduction, scope).order_by(AreaProduction.updated_at).all()
    for r in rows:
        rep = r.report if isinstance(r.report, dict) else {}
        if rep.get("rt") and rep.get("rt_cpf"):
            out[rep["rt"]] = rep["rt_cpf"]
    return out


def _main_sale(calc: dict) -> dict | None:
    return next((r for r in calc["revenue"] if r["main"]), None)


def productivity(form_key: str, n: int, model: dict, ev: dict) -> tuple[str, float, str]:
    """Produtividade na unidade do modelo: cabeça por matriz (cria), kg por dia (recria e engorda) ou litros por matriz por dia (leite)."""
    if form_key == "leite":
        main = next((s for s in ev["sales"] if s["t"].startswith("Leite")), None)
        v = (main["q"] / n / 365) if (main and n) else 0.0
        return "litros por matriz/dia", v, "Produtividade = litros do ano ÷ matrizes ÷ 365."
    if form_key in COW_FORMS:
        nat = ap._n(model.get("nat")) or ap.IX["nat"]
        return "cabeça por matriz", nat / 2, f"Produtividade = machos nascidos ÷ matrizes (natalidade de {ap.nf(nat * 100)}%)."
    start, days, end = GAIN.get(form_key, (180, 365, None))
    if end is None:
        key = {"re": "boi", "eng": "boi", "ref": "nov", "engf": "vaca"}.get(form_key, "boi")
        end = ap._n(model.get(key) or 16) * 30  # arroba de carcaça com 50% de rendimento = 30 kg de peso vivo
    gain = (end - start) / days if days else 0.0
    return "kg de peso vivo por dia", gain, f"Ganho diário = ({ap.nf(end)} kg − {ap.nf(start)} kg) ÷ {ap.nf(days)} dias."


def _price_unit(unit: str) -> str:
    return {"@": "por arroba", "L": "por litro", "cab": "por cabeça"}.get(unit, "")


def _defaults(db: Session, scope: Any, client: AreaClient, prod: AreaProduction) -> dict:
    from app.services import area_company

    form = ap.FORM_BY_KEY[prod.form]
    model, _ = ap.prod_model(prod, ap.sheet_data(db, scope))
    ids = [int(p["id"]) for p in prod.places or [] if p.get("id")]
    org = _origins(db, scope, client, ids)
    company = area_company.get(db, scope)
    first = db.get(AreaProperty, ids[0]) if ids else None
    p_city, p_state = _split_place(first.location if first else "")
    if company and company.city:
        city, state = company.city, company.state or ""
    elif client.city:
        city, state = client.city, client.state or ""
    else:
        city, state = p_city, p_state
    from app.services import area_report_settings as ars

    modelo = ars.model(db, scope, "producao")
    signer = ((area_company.for_documents(db, scope).get("technicians") or [{}])[0]).get("name", "")
    texto = ars.fill(modelo["texto"], {"cliente": client.name, "município": " - ".join(x for x in (p_city, p_state) if x), "técnico": signer,
                                       "data": date.today().strftime("%d/%m/%Y")})
    notes = []
    for p in prod.places or []:
        o = org.get(p.get("id"))
        if o and o["origem"] != "proprio" and o["cedente"]:
            notes.append(f"O imóvel {p.get('name')} é {ORIGINS[o['origem']].lower()} por {o['cedente']}, conforme {o['contrato'] or 'contrato'}.")
    return {"tec": TECH[model["nv"]][0], "cadeia": "ind", "part": 100.0, "conf": prod.cycle_start.strftime("%m/%Y") if form.place == "conf" else "",
            "imoveis": {str(pid): {"origem": o["origem"], "cpf": o["cpf"]} for pid, o in org.items()},
            "arr_terra": 0.0, "arr_agua": 0.0, "maq": 0.0, "rt": signer, "rt_cpf": "", "local": " - ".join(x for x in (city, state) if x),
            "data": date.today().strftime("%d/%m/%Y"), "obs": " ".join(x for x in (*notes, texto) if x), "secoes": {k: modelo["partes"].get(k, True) for k in SECTION_KEYS}}


def form_data(db: Session, scope: Any, client_id: Any, production_id: Any) -> dict:
    """O que a janela do laudo mostra: o que já vem da produção e o que o técnico completa (gravado antes ou sugerido)."""
    from app.services import area_company

    client, prod = _client_prod(db, scope, client_id, production_id)
    form = ap.FORM_BY_KEY[prod.form]
    sheet = ap.sheet_data(db, scope)
    model, mo = ap.prod_model(prod, sheet)
    ev = ap.evolve(prod.form, prod.quantity, model)
    calc = ap.calculate(prod.form, prod.quantity, sheet, prod.year, ev, model, mo)
    saved = prod.report if isinstance(prod.report, dict) else {}
    base = _defaults(db, scope, client, prod)
    data = {**base, **{k: v for k, v in saved.items() if k in base}}
    data["secoes"] = {k: bool((saved.get("secoes") or {}).get(k, base["secoes"][k])) for k in SECTION_KEYS}
    ims = dict(base["imoveis"])
    for pid, v in (saved.get("imoveis") or {}).items():
        if pid in ims and isinstance(v, dict):
            ims[pid] = {"origem": v.get("origem") if v.get("origem") in ORIGINS else ims[pid]["origem"], "cpf": v.get("cpf") or ims[pid]["cpf"]}
    data["imoveis"] = ims
    techs = area_company.for_documents(db, scope).get("technicians") or []
    cpfs = _known_cpfs(db, scope)
    if not data.get("rt") and techs:
        data["rt"] = techs[0]["name"]
    if data.get("rt") and not data.get("rt_cpf"):
        data["rt_cpf"] = cpfs.get(data["rt"], "")
    custeio, direto = unit_costs(calc, prod.quantity, data)
    props = {p.id: p for p in ap._client_properties(db, scope, client)}
    rows = []
    for pl in prod.places or []:
        pid = pl.get("id")
        p = props.get(pid) or (db.get(AreaProperty, pid) if pid else None)
        o = _origins(db, scope, client, [pid]).get(pid, {}) if pid else {}
        rows.append({"id": pid, "t": pl.get("name") or (p.name if p else "Imóvel"), "mun": (p.location if p else "") or "", "ha": ap._n(pl.get("ha")),
                     "mat": (p.registration if p else "") or "", "car": (p.car_number if p else "") or "", "cedente": o.get("cedente", ""), "contrato": o.get("contrato", "")})
    return {"dados": data, "tecs": sorted(TECH[model["nv"]], key=TECH_ORDER.index), "corte": form.activity != "leite", "confinamento": form.place == "conf",
            "unidade": form.unit, "unidades": form.units, "custeio": custeio, "direto": direto, "imoveis": rows,
            "rts": [{"name": t["name"], "label": " · ".join(x for x in (t["name"], area_company.registry_label(t.get("registry", ""))) if x), "cpf": cpfs.get(t["name"], "")} for t in techs],
            "secoes": [{"k": k, "t": t, "s": s} for k, t, s in SECTIONS], "origens": [{"k": k, "t": t} for k, t in ORIGINS.items()],
            "cadeias": [{"k": k, "t": t} for k, t in CHAIN_SHORT.items()],
            "vem": {"cliente": client.name, "doc": fmt_document(client.document or ""), "mun": data["local"], "ano": f"{prod.year} · {'obtida' if prod.year < ap.today().year else 'prevista'}",
                    "atividade": activity(form), "forma": form.title, "produto": form.product, "sistema": ap.area_herd_tables.SYSTEMS[ap.prod_system(prod)],
                    "qtd": f"{ap.nf(prod.quantity)} {form.unit if prod.quantity == 1 else form.units}",
                    "area": f"{ap.nf(sum(ap._n(p.get('ha')) for p in prod.places or []), 1)} ha · {len(prod.places or [])} {'imóvel' if len(prod.places or []) == 1 else 'imóveis'}",
                    "mo": ap.MO_NAMES[mo].capitalize(), "planilha": model["t"]}}


def activity(form: ap.Form) -> str:
    return "Pecuária leiteira" if form.activity == "leite" else "Pecuária de corte"


def unit_costs(calc: dict, n: int, data: dict) -> tuple[float, float]:
    """Custeio por unidade (insumos + serviços) e custo direto por unidade (todo o custo operacional + arrendamentos)."""
    if not n:
        return 0.0, 0.0
    custeio = sum(g["total"] for g in calc["costs"] if g["t"] in CUSTEIO_GROUPS)
    direto = calc["cost"] + _money(data.get("arr_terra")) + _money(data.get("arr_agua"))
    return custeio / n, direto / n


def save(db: Session, scope: Any, client_id: Any, production_id: Any, data: dict) -> AreaProduction:
    """Grava o que o técnico completou na janela do laudo."""
    client, prod = _client_prod(db, scope, client_id, production_id)
    form = ap.FORM_BY_KEY[prod.form]
    data = data if isinstance(data, dict) else {}
    model, _ = ap.prod_model(prod, ap.sheet_data(db, scope))
    tec = data.get("tec") if data.get("tec") in TECH[model["nv"]] else TECH[model["nv"]][0]
    ids = {str(p["id"]) for p in prod.places or [] if p.get("id")}
    ims = {}
    for pid, v in (data.get("imoveis") or {}).items():
        if str(pid) in ids and isinstance(v, dict):
            ims[str(pid)] = {"origem": v.get("origem") if v.get("origem") in ORIGINS else "proprio", "cpf": ", ".join(c for c in (_cpf(x) for x in str(v.get("cpf") or "").split(",")) if c)}
    conf = str(data.get("conf") or "").strip()
    if conf and not re.match(r"^(0[1-9]|1[0-2])/\d{4}$", conf):
        raise AreaRecordError("Informe o início do confinamento como mês/ano, por exemplo 03/2026.")
    rt_cpf = str(data.get("rt_cpf") or "").strip()
    if rt_cpf and len(digits(rt_cpf)) != 11:
        raise AreaRecordError("O CPF do responsável técnico precisa ter 11 números.")
    when = str(data.get("data") or "").strip()
    if when and not re.match(r"^\d{2}/\d{2}/\d{4}$", when):
        raise AreaRecordError("Informe a data como dia/mês/ano, por exemplo 17/12/2026.")
    prod.report = {
        "tec": tec, "cadeia": data.get("cadeia") if data.get("cadeia") in CHAIN else "ind", "part": _pct(data.get("part") if data.get("part") not in (None, "") else 100),
        "conf": conf if form.place == "conf" else "", "imoveis": ims, "arr_terra": _money(data.get("arr_terra")), "arr_agua": _money(data.get("arr_agua")),
        "maq": _pct(data.get("maq")), "rt": str(data.get("rt") or "")[:160], "rt_cpf": _cpf(rt_cpf) if rt_cpf else "",
        "local": str(data.get("local") or "")[:120], "data": when, "obs": str(data.get("obs") or "")[:2000],
        "secoes": {k: bool((data.get("secoes") or {}).get(k, True)) for k in SECTION_KEYS},
    }
    db.flush()
    return prod


def report_pdf(db: Session, scope: Any, client_id: Any, production_id: Any) -> tuple[bytes, str]:
    from app.services import area_company, area_production_pdf
    from app.services.area_pasture import _uso_map
    from app.services.area_valuation_pdf import fmt_car

    client, prod = _client_prod(db, scope, client_id, production_id)
    fd = form_data(db, scope, client_id, production_id)
    d = fd["dados"]
    form = ap.FORM_BY_KEY[prod.form]
    page = ap.page_data(db, scope, client.id, prod.id)
    sim = page["sim"]
    sheet = ap.sheet_data(db, scope)
    model, mo = ap.prod_model(prod, sheet)
    ev = ap.evolve(prod.form, prod.quantity, model)
    calc = ap.calculate(prod.form, prod.quantity, sheet, prod.year, ev, model, mo)
    closed = prod.year < ap.today().year
    main = _main_sale(calc)
    p_label, p_value, p_note = productivity(prod.form, prod.quantity, model, ev)
    price = f"R$ {ap.nf(main['price'], 2)} {_price_unit(main['unit'])}" if main and main["price"] is not None else "Sem preço na planilha"
    prodv = f"{ap.nf(p_value, 2)} {p_label}"
    company = area_company.get(db, scope)
    docs = area_company.for_documents(db, scope)
    tech = next((t for t in docs.get("technicians") or [] if t["name"] == d.get("rt")), None) or {}
    reg = area_company.registry_label(tech.get("registry", ""))
    m = re.match(r"(?i)^\s*(crea|cfta)[\s-]*([a-z]{2})?\s*[-/ ]?\s*(.*)$", reg)
    council = (f"{m.group(1).upper()}{('-' + m.group(2).upper()) if m.group(2) else ''}") if m else ""
    number = (m.group(3).strip() if m else reg)
    mun, uf = _split_place(client.city and f"{client.city} - {client.state or ''}" or (fd["imoveis"][0]["mun"] if fd["imoveis"] else ""))
    props = []
    for r in fd["imoveis"]:
        o = d["imoveis"].get(str(r["id"]), {})
        pm, pu = _split_place(r["mun"])
        prop = db.get(AreaProperty, r["id"]) if r["id"] else None
        props.append({**r, "origem": ORIGINS.get(o.get("origem"), "Próprio"), "origem_k": o.get("origem", "proprio"), "cpf": o.get("cpf", ""),
                      "car": fmt_car(r["car"]), "mun_uf": "/".join(x for x in (pm, pu) if x), "geometry": prop.geometry if prop else None,
                      "uso": _uso_map(db, scope, prop) if (prop and d["secoes"].get("mapa")) else None})
    origin_set = sorted({p["origem"].lower() for p in props}, key=lambda x: list(o.lower() for o in ORIGINS.values()).index(x))
    origin_txt = ("Imóvel " if len(props) == 1 else "Imóveis ") + " e ".join(origin_set) if origin_set else ""
    if len(props) > 1 and len(origin_set) == 1:
        origin_txt = "Imóveis " + {"próprio": "próprios", "arrendado": "arrendados", "cedido": "cedidos", "parceria": "em parceria"}[origin_set[0]]
    addr = ""
    if company:
        addr = ", ".join(x for x in (" ".join(x for x in (company.street or "", company.number or "") if x), company.district or "",
                                     " - ".join(x for x in (company.city or "", company.state or "") if x)) if x)
    data = {
        "issued": date.today(), "closed": closed, "year": prod.year, "form": form, "model": model, "mo": ap.MO_NAMES[mo], "n": prod.quantity,
        "client": {"name": client.name, "document": fmt_document(client.document or ""), "mun": mun, "uf": uf},
        "logo": company.logo if company and getattr(company, "has_logo", False) else None,
        "company": {"name": docs.get("company") or "", "legal": (company.legal_name if company else "") or docs.get("company") or "",
                    "document": fmt_document(company.document) if company and company.document else "", "address": addr,
                    "complement": " · ".join(x for x in ((company.complement or "") if company else "", (company.reference or "") if company else "") if x),
                    "city": " - ".join(x for x in ((company.city or "") if company else "", (company.state or "") if company else "") if x)},
        "rt": {"name": d.get("rt") or "", "cpf": d.get("rt_cpf") or "", "role": tech.get("role", ""), "council": council, "number": number, "label": reg},
        "d": d, "activity": activity(form), "tech": d["tec"], "sis_t": ap.area_herd_tables.SYSTEMS[ap.prod_system(prod)], "chain": CHAIN.get(d["cadeia"], "Independente"), "origin": origin_txt,
        "price": price, "prod": prodv, "prod_note": p_note, "props": props, "calc": calc, "ev": ev, "sim": sim,
        "custeio": fd["custeio"], "direto": fd["direto"], "unit": form.unit, "units": form.units,
    }
    from app.services import area_report_settings as ars

    data.update(number=ars.take_number(db, scope, "producao", str(prod.id)), contact=ars.footer_line(db, scope))
    pdf = area_production_pdf.build(data)
    slug = re.sub(r"[^a-z0-9]+", "_", form.title.lower().encode("ascii", "ignore").decode()).strip("_")
    return pdf, f"laudo_producao_{slug}_{prod.year}.pdf"
