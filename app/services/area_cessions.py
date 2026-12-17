"""Proprietários do imóvel e cessões de uso no SiSGeo.

O imóvel fica no nome de quem é proprietário (uma pessoa, uma empresa ou várias em condomínio). A cessão diz quem usa
(comodatário, arrendatário ou parceiro-outorgado), quanto do imóvel, por quanto tempo e com que contrato. O contrato sai
pelo SiSGeo, volta assinado e fica guardado; quando a cessão acaba, ela continua no histórico.
"""

from __future__ import annotations

import re
from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy.orm import Session

from app.models.area_cession import AreaCession, AreaPropertyOwner
from app.services import area_cession_clauses
from app.models.area_record import AreaClient, AreaProperty
from app.services.area_records import (
    AreaRecordError, _clean, _org, _org_filter, digits, fmt_document, fmt_ha, get_client, get_property, list_clients, list_properties, parse_ha,
)

# tipo: (nome, quem cede no plural, quem recebe, quem cede no singular)
KINDS = {
    "comodato": ("Comodato", "Comodantes", "Comodatário", "Comodante"),
    "arrendamento": ("Arrendamento", "Arrendadores", "Arrendatário", "Arrendador"),
    "parceria": ("Parceria", "Parceiros-outorgantes", "Parceiro-outorgado", "Parceiro-outorgante"),
}
MARITAL = ["Solteiro", "Solteira", "Casado", "Casada", "União estável", "Divorciado", "Divorciada", "Viúvo", "Viúva", "Separado judicialmente", "Separada judicialmente"]
USES = ["Agricultura", "Pecuária", "Silvicultura", "Extrativismo"]
IMPROVEMENTS = ["Casas", "Curral", "Bebedouro", "Cisterna", "Cercas", "Rede elétrica", "Galpão", "Poço artesiano"]
MAX_SIGNED_BYTES = 15 * 1024 * 1024
SOON_DAYS = 60


# --------------------------------------------------------------------------- utilidades

def parse_date(value: Any, label: str) -> date | None:
    text = str(value or "").strip()
    if not text:
        return None
    m = re.fullmatch(r"(\d{1,2})/(\d{1,2})/(\d{4})", text) or re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", text)
    if not m:
        raise AreaRecordError(f"Confira a data de {label}: use dia/mês/ano.")
    a, b, c = (int(x) for x in m.groups())
    try:
        return date(a, b, c) if len(m.group(1)) == 4 else date(c, b, a)
    except ValueError:
        raise AreaRecordError(f"A data de {label} não existe. Confira o dia e o mês.") from None


def fmt_date(d: date | None) -> str:
    return d.strftime("%d/%m/%Y") if d else ""


def fmt_pct(value: float) -> str:
    return f"{value:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".").rstrip("0").rstrip(",") + "%"


def _share(value: Any) -> float:
    text = str(value if value is not None else "").strip().replace("%", "").replace(".", "").replace(",", ".") if isinstance(value, str) else value
    try:
        number = round(float(text), 2)
    except (TypeError, ValueError):
        raise AreaRecordError("Confira a parte de cada proprietário, em %.") from None
    if not 0 < number <= 100:
        raise AreaRecordError("A parte de cada proprietário fica entre 0 e 100%.")
    return number


def harvests(start: date | None, end: date | None) -> list[str]:
    """Safras da cláusula de garantia: da que começa no ano do início até a do ano do fim."""
    if not start or not end or end < start:
        return []
    return [f"{y}/{y + 1}" for y in range(start.year, end.year + 1)]


def _scope_rows(db: Session, scope: Any, model):
    q = _org_filter(db.query(model), model, scope)
    return q


def total_area(prop: AreaProperty) -> float | None:
    return prop.declared_area_ha or prop.area_ha


def _person(c: AreaClient | None) -> dict:
    if c is None:
        return {}
    from app.services.area_records import address_label

    rg = c.id_doc_rg or (c.id_doc_number if c.id_doc_type == "rg" else "")
    issuer = "/".join(x for x in (c.id_doc_issuer or "", c.id_doc_issuer_state or "") if x)
    return {
        "id": c.id, "name": c.name, "document": c.document or "", "document_label": fmt_document(c.document or ""),
        "company": len(digits(c.document)) == 14, "marital_status": c.marital_status or "", "spouse_name": c.spouse_name or "",
        "identity": " ".join(x for x in (rg, issuer) if x), "address": address_label(c),
        "street": " ".join(x for x in (c.street or "", c.number or "") if x).strip(), "district": c.district or "",
        "city": " - ".join(x for x in (c.city or "", c.state or "") if x), "postal_code": c.postal_code or "",
    }


# --------------------------------------------------------------------------- proprietários

def owners(db: Session, scope: Any, prop: AreaProperty, clients: dict[int, AreaClient] | None = None) -> list[dict]:
    """Proprietários do imóvel com a parte de cada um. Sem cadastro próprio, é o cliente do imóvel com 100%."""
    rows = _scope_rows(db, scope, AreaPropertyOwner).filter(AreaPropertyOwner.property_id == prop.id).order_by(AreaPropertyOwner.position, AreaPropertyOwner.id).all()
    get = (lambda cid: (clients or {}).get(cid)) if clients is not None else (lambda cid: db.get(AreaClient, cid))
    if not rows:
        c = get(prop.client_id) if prop.client_id else None
        return [{"client_id": c.id, "name": c.name, "document_label": fmt_document(c.document or ""), "share": 100.0, "share_label": "100%",
                 "marital_status": c.marital_status or ""}] if c else []
    out = []
    for r in rows:
        c = get(r.client_id)
        if c:
            out.append({"client_id": c.id, "name": c.name, "document_label": fmt_document(c.document or ""), "share": r.share, "share_label": fmt_pct(r.share),
                        "marital_status": c.marital_status or ""})
    return out


def save_owners(db: Session, scope: Any, prop_id: Any, items: list[dict], user_email: str = "") -> AreaProperty:
    prop = get_property(db, scope, prop_id)
    if prop is None:
        raise AreaRecordError("Não achei esse imóvel. Atualize a página e tente de novo.")
    clean: list[tuple[AreaClient, float]] = []
    for item in items or []:
        client = get_client(db, scope, item.get("client_id"))
        if client is None:
            raise AreaRecordError("Um dos proprietários não está mais cadastrado. Atualize a página.")
        if any(c.id == client.id for c, _ in clean):
            raise AreaRecordError(f"{client.name} aparece duas vezes. Deixe cada proprietário uma vez só.")
        clean.append((client, _share(item.get("share"))))
    if not clean:
        raise AreaRecordError("Informe pelo menos um proprietário.")
    total = round(sum(s for _, s in clean), 2)
    if abs(total - 100) > 0.05:
        raise AreaRecordError(f"As partes somam {fmt_pct(total)}. Ajuste para somar 100%.")
    _scope_rows(db, scope, AreaPropertyOwner).filter(AreaPropertyOwner.property_id == prop.id).delete(synchronize_session=False)
    if len(clean) > 1 or clean[0][1] != 100:
        for i, (client, share) in enumerate(clean):
            db.add(AreaPropertyOwner(organization_id=_org(scope), property_id=prop.id, client_id=client.id, share=share, position=i, created_by=user_email))
    prop.client_id = clean[0][0].id  # o primeiro continua sendo o cliente do imóvel nas listas e no laudo
    db.flush()
    return prop


def owner_names(db: Session, scope: Any, prop: AreaProperty) -> str:
    """Para o campo Proprietário do laudo: um nome, dois com "e", ou o primeiro "e outros N"."""
    names = [o["name"] for o in owners(db, scope, prop)]
    if len(names) <= 2:
        return " e ".join(names)
    return f"{names[0]} e outros {len(names) - 1}"


# --------------------------------------------------------------------------- cessões

def state(c: AreaCession, today: date | None = None) -> tuple[str, str]:
    """(código, selo): encerrada, vencida, futura, vence (em até 60 dias) ou vigor."""
    today = today or date.today()
    if c.ended_on:
        return "encerrada", f"Encerrada em {fmt_date(c.ended_on)}"
    if c.end_date and c.end_date < today:
        return "vencida", f"Venceu em {fmt_date(c.end_date)}"
    if c.start_date and c.start_date > today:
        return "futura", f"Começa em {fmt_date(c.start_date)}"
    if c.end_date and (c.end_date - today).days <= SOON_DAYS:
        days = (c.end_date - today).days
        return "vence", "Vence hoje" if days == 0 else f"Vence em {days} dias"
    return "vigor", "Em vigor"


def in_force(c: AreaCession, today: date | None = None) -> bool:
    return state(c, today)[0] in ("vigor", "vence")


STATUS_LABEL = {"rascunho": "Rascunho", "emitido": "Aguardando assinatura", "assinado": "Assinado"}


def cession_dict(c: AreaCession, clients: dict[int, AreaClient] | None = None, prop: AreaProperty | None = None) -> dict:
    kind = KINDS.get(c.kind, KINDS["comodato"])
    lessee = (clients or {}).get(c.lessee_id) if c.lessee_id else None
    code, label = state(c)
    total = total_area(prop) if prop else None
    return {
        "id": c.id, "property_id": c.property_id, "kind": c.kind, "kind_label": kind[0], "grantor_role": kind[1], "lessee_role": kind[2],
        "lessee_id": c.lessee_id if lessee else None, "lessee_name": lessee.name if lessee else c.lessee_name, "lessee_document": fmt_document(lessee.document or "") if lessee else "",
        "grantors": [{**g, "share_label": fmt_pct(float(g.get("share") or 0)) if g.get("share") else ""} for g in (c.grantors or [])],
        "whole": c.whole, "area_ha": c.area_ha, "area_label": fmt_ha(c.area_ha, 4), "pct": round(100 * c.area_ha / total, 1) if total else None,
        "start": fmt_date(c.start_date), "end": fmt_date(c.end_date), "years": _years(c.start_date, c.end_date),
        "harvests": harvests(c.start_date, c.end_date), "uses": c.uses or [], "improvements": c.improvements or [],
        "price": c.price or {}, "witnesses": c.witnesses or [], "sign_place": c.sign_place or "", "sign_date": fmt_date(c.sign_date),
        "status": c.status, "status_label": STATUS_LABEL.get(c.status, c.status), "state": code, "state_label": label, "in_force": code in ("vigor", "vence"),
        "has_signed": bool(c.signed_at), "signed_name": c.signed_name or "", "ended_on": fmt_date(c.ended_on),
        "clauses_custom": bool(c.clauses), "clauses_mine": sum(1 for x in (c.clauses or []) if x.get("mine")),
        "clauses_count": len(c.clauses) if c.clauses else len(area_cession_clauses.model_keys(c.kind)),
    }


def _years(start: date | None, end: date | None) -> str:
    if not start or not end or end <= start:
        return ""
    months = (end.year - start.year) * 12 + end.month - start.month - (1 if end.day < start.day else 0)
    years, rest = divmod(months, 12)
    parts = ([f"{years} ano" + ("s" if years > 1 else "")] if years else []) + ([f"{rest} mes" + ("es" if rest > 1 else "")] if rest else [])
    return " e ".join(parts) or "menos de 1 mês"


def list_cessions(db: Session, scope: Any, prop_id: int | None = None) -> list[AreaCession]:
    q = _scope_rows(db, scope, AreaCession)
    if prop_id is not None:
        q = q.filter(AreaCession.property_id == prop_id)
    return q.order_by(AreaCession.start_date.desc().nullslast(), AreaCession.id.desc()).all()


def get_cession(db: Session, scope: Any, cession_id: Any) -> AreaCession:
    try:
        cid = int(cession_id)
    except (TypeError, ValueError):
        cid = 0
    c = _scope_rows(db, scope, AreaCession).filter(AreaCession.id == cid).first() if cid else None
    if c is None:
        raise AreaRecordError("Não achei essa cessão. Atualize a página e tente de novo.")
    return c


def _strings(values: Any, limit: int, size: int) -> list[str]:
    if isinstance(values, str):
        values = [v for v in re.split(r"[\n;]", values)]
    out: list[str] = []
    for v in values or []:
        text = _clean(v, size)
        if text and text.lower() not in (x.lower() for x in out):
            out.append(text[:1].upper() + text[1:])
    return out[:limit]


def save_cession(db: Session, scope: Any, prop_id: Any, data: dict, user_email: str = "", cession_id: Any = None) -> AreaCession:
    prop = get_property(db, scope, prop_id)
    if prop is None:
        raise AreaRecordError("Não achei esse imóvel. Atualize a página e tente de novo.")
    if cession_id:
        c = get_cession(db, scope, cession_id)
        if c.property_id != prop.id:
            raise AreaRecordError("Essa cessão é de outro imóvel. Atualize a página.")
        if c.status == "assinado":
            raise AreaRecordError("Este contrato já está assinado. Para mudar, renove ou encerre e faça outro.")
    else:
        c = AreaCession(organization_id=_org(scope), property_id=prop.id, created_by=user_email)
    kind = str(data.get("kind") or "comodato")
    if kind not in KINDS:
        raise AreaRecordError("Escolha comodato, arrendamento ou parceria.")
    kind_changed = c.id is not None and c.kind != kind
    lessee = get_client(db, scope, data.get("lessee_id"))
    if lessee is None:
        raise AreaRecordError(f"Escolha o {KINDS[kind][2].lower()}: o cliente que vai usar o imóvel.")
    by_owner = {o["client_id"]: o["share"] for o in owners(db, scope, prop)}
    grantors = []
    for gid in data.get("grantors") or []:
        g = get_client(db, scope, gid)
        if g is None:
            raise AreaRecordError("Um dos cedentes não está mais cadastrado. Atualize a página.")
        if g.id == lessee.id:
            raise AreaRecordError(f"{g.name} não pode ceder o imóvel para si mesmo.")
        if all(x["client_id"] != g.id for x in grantors):
            grantors.append({"client_id": g.id, "name": g.name, "share": by_owner.get(g.id)})
    if not grantors:
        raise AreaRecordError(f"Marque pelo menos um dos {KINDS[kind][1].lower()}.")
    total = total_area(prop)
    whole = str(data.get("whole", "1")).lower() not in ("0", "false", "nao", "não", "")
    if whole:
        if not total:
            raise AreaRecordError("O imóvel está sem a área total. Informe a área no cadastro do imóvel ou ceda uma parte em hectares.")
        area = round(total, 2)
    else:
        area = parse_ha(data.get("area_ha"), "área cedida") or 0
        if area <= 0:
            raise AreaRecordError("Informe a área cedida, em hectares.")
        if total and area > total + 0.005:
            raise AreaRecordError(f"A área cedida passa da área do imóvel ({fmt_ha(total, 4)}).")
    start = parse_date(data.get("start"), "início")
    end = parse_date(data.get("end"), "fim")
    if not start or not end:
        raise AreaRecordError("Informe quando o contrato começa e quando termina.")
    if end <= start:
        raise AreaRecordError("O fim do contrato precisa ser depois do início.")
    if total:
        others = [x for x in list_cessions(db, scope, prop.id) if x.id != c.id and not x.ended_on and x.start_date and x.end_date and x.start_date < end and x.end_date > start]
        used = sum(x.area_ha for x in others)
        if used + area > total + 0.005:
            raise AreaRecordError(f"No mesmo período já há {fmt_ha(used, 4)} cedidos. Sobram {fmt_ha(max(total - used, 0), 4)} deste imóvel.")
    price: dict[str, str] = {}
    if kind == "arrendamento":
        price = {k: _clean(data.get(f"price_{k}"), 200 if k == "value" else 120) for k in ("value", "payment", "readjust", "due", "place")}
        # o que a tela usa para reabrir o formulário (valor, período e vencimento separados)
        price |= {k: _clean(data.get(f"price_{k}"), 20) for k in ("amount", "per", "due_day", "due_month") if data.get(f"price_{k}")}
        if not price["value"]:
            raise AreaRecordError("Informe o valor do arrendamento.")
    elif kind == "parceria":
        price = {k: _clean(data.get(f"price_{k}"), 120) for k in ("share", "delivery")}
        price["share"] = price["share"].rstrip("% ").strip()
        if not price["share"]:
            raise AreaRecordError("Informe a parte dos proprietários na produção, em %.")
    witnesses = []
    if str(data.get("blank_witnesses", "")).lower() not in ("1", "true", "sim"):
        for i in (1, 2):
            name = _clean(data.get(f"witness{i}_name"), 160)
            doc = digits(data.get(f"witness{i}_document"))
            if doc and len(doc) != 11:
                raise AreaRecordError(f"Confira o CPF da testemunha {i}.")
            if name:
                witnesses.append({"name": name, "document": doc})
    c.kind, c.lessee_id, c.lessee_name, c.grantors = kind, lessee.id, lessee.name, grantors
    c.whole, c.area_ha, c.start_date, c.end_date = whole, area, start, end
    c.uses = _strings(data.get("uses"), 8, 40)
    c.improvements = _strings(data.get("improvements"), 30, 60)
    c.price, c.witnesses = price, witnesses
    c.sign_place = _clean(data.get("sign_place"), 120) or (prop.location or "")
    c.sign_date = parse_date(data.get("sign_date"), "assinatura") or start
    c.notes = str(data.get("notes") or "").strip()[:1500]
    if c.status == "emitido":
        c.status = "rascunho"  # mudou depois de emitido: precisa emitir de novo
    if c.id is None or c.template_id is None or kind_changed:
        from app.services import area_contract_templates

        c.template_id = area_contract_templates.ensure(db, scope, kind).id if c.clauses is None else c.template_id
    if c.id is None:
        db.add(c)
    db.flush()
    return c


def checks(db: Session, scope: Any, c: AreaCession) -> list[dict]:
    """O que conferir antes de emitir. `block` impede a emissão; `fix` diz o que dá para completar ali mesmo."""
    prop = db.get(AreaProperty, c.property_id)
    kind = KINDS.get(c.kind, KINDS["comodato"])
    total = total_area(prop) if prop else None
    out: list[dict] = []

    def add(ok: bool, title: str, detail: str, block: bool = False, fix: dict | None = None) -> None:
        out.append({"ok": ok, "title": title, "detail": detail, "block": block and not ok, "fix": fix if not ok else None})

    add(not total or c.area_ha <= total + 0.005, "A área cedida cabe no imóvel",
        f"{fmt_ha(c.area_ha, 4).replace(' ha', '')} de {fmt_ha(total, 4)}" + (" · o imóvel inteiro" if c.whole else "") if total else fmt_ha(c.area_ha, 4), block=True)
    shares = [float(g.get("share") or 0) for g in c.grantors or []]
    soma = round(sum(shares), 2)
    names = ", ".join(g["name"] for g in c.grantors or [])
    add(soma >= 99.95 or not any(shares), f"{len(c.grantors or [])} {kind[1].lower() if len(c.grantors or []) > 1 else kind[3].lower()} " + (f"somam {fmt_pct(soma)} do imóvel" if any(shares) else "no contrato"),
        names if soma >= 99.95 or not any(shares) else f"{names}. Os outros proprietários não vão assinar.")
    people = [(get_client(db, scope, g["client_id"]), kind[3]) for g in c.grantors or []] + [(get_client(db, scope, c.lessee_id), kind[2])]
    missing_doc = [p.name for p, _ in people if p and len(digits(p.document)) not in (11, 14)]
    add(not missing_doc, "CPF ou CNPJ de todos", ", ".join(missing_doc) if missing_doc else "Todas as partes", block=True)
    for p, role in people:
        if p is None or len(digits(p.document)) == 14:
            continue
        add(bool(p.marital_status), f"Estado civil de {p.name}" + (f": {p.marital_status}" if p.marital_status else ""),
            "Guardado na ficha" if p.marital_status else f"O contrato pede o estado civil de cada {role.lower()}", block=True,
            fix={"kind": "marital", "client_id": p.id, "name": p.name})
    no_id = [p.name for p, _ in people if p and len(digits(p.document)) == 11 and not _person(p)["identity"]]
    no_addr = [p.name for p, _ in people if p and not (p.street or p.city)]
    add(not no_id and not no_addr, "Identidade e endereço de todos",
        "Todas as partes" if not (no_id or no_addr) else "Sai em branco para preencher à mão: " + "; ".join(
            x for x in ([f"identidade de {', '.join(no_id)}"] if no_id else []) + ([f"endereço de {', '.join(no_addr)}"] if no_addr else [])))
    parcels = [x for x in (prop.parcels or []) if x.get("registration")] if prop else []
    has_reg = bool(parcels or (prop and prop.registration))
    add(has_reg, f"{len(parcels)} matrículas, com o cartório" if len(parcels) > 1 else "A matrícula, com o cartório",
        (" · ".join(x.get("name") or f"Parcela {i + 1}" for i, x in enumerate(parcels)) or (prop.registration if prop else "")) + (f" · {prop.registry_office}" if prop and prop.registry_office else "")
        if has_reg else "Informe a matrícula no cadastro do imóvel", block=True)
    hv = harvests(c.start_date, c.end_date)
    add(bool(hv), f"{len(hv)} safras na cláusula de garantia" if len(hv) != 1 else "1 safra na cláusula de garantia", f"De {hv[0]} a {hv[-1]}" if hv else "Confira as datas")
    w = len(c.witnesses or [])
    add(True, "Linhas de assinatura", f"{len(c.grantors or [])} {kind[1].lower() if len(c.grantors or []) > 1 else kind[3].lower()}, o {kind[2].lower()} e 2 testemunhas" + ("" if w == 2 else " (em branco)"))
    return out


def set_marital(db: Session, scope: Any, client_id: Any, value: Any, spouse: Any = None) -> AreaClient:
    client = get_client(db, scope, client_id)
    if client is None:
        raise AreaRecordError("Não achei esse cliente. Atualize a página.")
    text = _clean(value, 30)
    if text and text not in MARITAL:
        raise AreaRecordError("Escolha o estado civil na lista.")
    client.marital_status = text or None
    if spouse is not None:
        client.spouse_name = _clean(spouse, 160) or None
    db.flush()
    return client


def contract_data(db: Session, scope: Any, c: AreaCession) -> dict:
    """Tudo o que o PDF do contrato precisa, já em texto."""
    from app.services import area_company

    prop = db.get(AreaProperty, c.property_id)
    parcels = [x for x in (prop.parcels or []) if x.get("registration")] if prop else []
    if not parcels and prop and prop.registration:
        parcels = [{"name": "", "registration": prop.registration, "book": "", "sheet": "", "date": "", "office": prop.registry_office or ""}]
    from app.services import area_contract_templates

    docs = area_company.for_documents(db, scope)
    company = area_company.get(db, scope)
    tpl = area_contract_templates.for_cession(db, scope, c)
    return {
        "kind": c.kind, "labels": KINDS[c.kind],
        "grantors": [_person(get_client(db, scope, g["client_id"])) or {"name": g["name"]} for g in c.grantors or []],
        "lessee": _person(get_client(db, scope, c.lessee_id)) or {"name": c.lessee_name},
        "property": {"name": prop.name if prop else "", "location": prop.location if prop else "", "access": (prop.access_route or "") if prop else "",
                     "total": total_area(prop) if prop else None, "parcels": parcels},
        "area_ha": c.area_ha, "uses": c.uses or [], "improvements": c.improvements or [], "start": c.start_date, "end": c.end_date,
        "harvests": harvests(c.start_date, c.end_date), "price": c.price or {}, "witnesses": c.witnesses or [],
        "sign_place": c.sign_place or (prop.location if prop else ""), "sign_date": c.sign_date or c.start_date,
        "company": {"name": docs.get("company") or "", "document": fmt_document(company.document or "") if company and getattr(company, "document", None) else "",
                    "city": " - ".join(x for x in (getattr(company, "city", "") or "", getattr(company, "state", "") or "") if x) if company else "",
                    "technician": (docs.get("technicians") or [None])[0]},
        "logo": company.logo if company and company.has_logo else None,
        "clauses": c.clauses, "template": tpl.clauses if tpl else None, "template_label": area_contract_templates.label(tpl),
    }


def issue(db: Session, scope: Any, c: AreaCession) -> tuple[str, bytes]:
    from app.services import area_cession_pdf

    if c.status != "assinado":
        blocking = [x for x in checks(db, scope, c) if x["block"]]
        if blocking:
            raise AreaRecordError(f"Antes de emitir: {blocking[0]['detail'] or blocking[0]['title']}.")
    pdf = area_cession_pdf.build(contract_data(db, scope, c))
    if c.status == "rascunho":
        c.status = "emitido"
        c.issued_at = datetime.now(UTC).replace(tzinfo=None)
        db.flush()
    return file_name(db, c), pdf


def file_name(db: Session, c: AreaCession) -> str:
    prop = db.get(AreaProperty, c.property_id)
    base = f"Contrato de {KINDS[c.kind][0].lower()} - {prop.name if prop else 'imovel'}"
    return re.sub(r"[^\w\s.-]", "", base, flags=re.UNICODE).strip() + ".pdf"


def attach_signed(db: Session, scope: Any, c: AreaCession, name: str, content: bytes) -> None:
    if not content:
        raise AreaRecordError("Escolha o PDF do contrato assinado.")
    if len(content) > MAX_SIGNED_BYTES:
        raise AreaRecordError("O arquivo passa de 15 MB. Digitalize com menos qualidade e tente de novo.")
    if not content.startswith(b"%PDF"):
        raise AreaRecordError("O contrato assinado precisa estar em PDF.")
    c.signed_pdf, c.signed_name, c.signed_at, c.status = content, _clean(name, 200) or "contrato-assinado.pdf", datetime.now(UTC).replace(tzinfo=None), "assinado"
    db.flush()


def end_cession(db: Session, scope: Any, c: AreaCession, on: Any) -> None:
    when = parse_date(on, "encerramento") or date.today()
    if c.start_date and when < c.start_date:
        raise AreaRecordError("O encerramento não pode ser antes do início do contrato.")
    c.ended_on = when
    db.flush()


def renew(db: Session, scope: Any, c: AreaCession, user_email: str = "") -> AreaCession:
    """Nova cessão em rascunho, com os mesmos dados, começando quando a anterior termina e com o mesmo prazo."""
    start = c.end_date or date.today()
    end = None
    if c.start_date and c.end_date:
        try:
            end = start.replace(year=start.year + (c.end_date.year - c.start_date.year))
        except ValueError:  # 29 de fevereiro
            end = start.replace(year=start.year + (c.end_date.year - c.start_date.year), day=28)
    new = AreaCession(organization_id=c.organization_id, property_id=c.property_id, kind=c.kind, lessee_id=c.lessee_id, lessee_name=c.lessee_name,
                      grantors=list(c.grantors or []), whole=c.whole, area_ha=c.area_ha, start_date=start, end_date=end, uses=list(c.uses or []),
                      improvements=list(c.improvements or []), price=dict(c.price or {}), witnesses=list(c.witnesses or []), sign_place=c.sign_place,
                      sign_date=start, status="rascunho", clauses=list(c.clauses) if c.clauses else None, template_id=c.template_id if c.clauses else None,
                      created_by=user_email)
    db.add(new)
    db.flush()
    return new


def links(db: Session, scope: Any, c: AreaCession) -> list[str]:
    """O que depende deste contrato: semoventes e glebas de quem usa o imóvel. Com algo aqui, não dá para excluir."""
    from app.models.area_livestock import AreaLivestockGroup
    from app.models.area_record import AreaGleba

    out = []
    if c.lessee_id:
        n = sum(g.quantity or 0 for g in _scope_rows(db, scope, AreaLivestockGroup).filter(
            AreaLivestockGroup.client_id == c.lessee_id, AreaLivestockGroup.property_id == c.property_id).all())
        if n:
            out.append(f"{n} {'semovente' if n == 1 else 'semoventes'}")
        lessee = db.get(AreaClient, c.lessee_id)
        doc = digits(lessee.document or "") if lessee else ""
        if doc:
            g = sum(1 for x in _scope_rows(db, scope, AreaGleba).filter(AreaGleba.property_id == c.property_id).all() if digits(x.beneficiary_document or "") == doc)
            if g:
                out.append(f"{g} {'gleba' if g == 1 else 'glebas'}")
    return out


def delete_cession(db: Session, scope: Any, c: AreaCession) -> None:
    tied = links(db, scope, c)
    if tied:
        raise AreaRecordError(f"Este contrato tem {' e '.join(tied)} vinculados. Tire esse vínculo antes de excluir, ou encerre o contrato.")
    db.delete(c)
    db.flush()


# --------------------------------------------------------------------------- o que as outras telas usam

def by_property(db: Session, scope: Any, clients: dict[int, AreaClient]) -> dict[int, dict]:
    """Para a lista de imóveis: proprietários e cessões de cada imóvel."""
    props = {p.id: p for p in list_properties(db, scope)}
    own_rows: dict[int, list[AreaPropertyOwner]] = {}
    for r in _scope_rows(db, scope, AreaPropertyOwner).order_by(AreaPropertyOwner.position, AreaPropertyOwner.id).all():
        own_rows.setdefault(r.property_id, []).append(r)
    ces: dict[int, list[AreaCession]] = {}
    for c in list_cessions(db, scope):
        ces.setdefault(c.property_id, []).append(c)
    out = {}
    for pid, p in props.items():
        rows = own_rows.get(pid)
        if rows:
            own = [{"client_id": r.client_id, "name": clients[r.client_id].name, "document_label": fmt_document(clients[r.client_id].document or ""),
                    "share": r.share, "share_label": fmt_pct(r.share), "marital_status": clients[r.client_id].marital_status or ""} for r in rows if r.client_id in clients]
        elif p.client_id in clients:
            c0 = clients[p.client_id]
            own = [{"client_id": c0.id, "name": c0.name, "document_label": fmt_document(c0.document or ""), "share": 100.0, "share_label": "100%", "marital_status": c0.marital_status or ""}]
        else:
            own = []
        items = [{**cession_dict(c, clients, p), "links": links(db, scope, c)} for c in ces.get(pid, [])]
        names = [o["name"] for o in own]
        out[pid] = {"owners": own, "cessions": items, "owner_ids": [o["client_id"] for o in own],
                    "owners_label": " e ".join(names) if len(names) <= 2 else f"{names[0]} e outros {len(names) - 1}",
                    "lessee_ids": sorted({x["lessee_id"] for x in items if x["in_force"] and x["lessee_id"]})}
    return out


def usable_property_ids(db: Session, scope: Any, client_id: int) -> set[int]:
    """Imóveis que o cliente pode usar: dele, em condomínio com ele, ou cedidos a ele por contrato em vigor."""
    ids = {p.id for p in list_properties(db, scope) if p.client_id == client_id}
    ids |= {r.property_id for r in _scope_rows(db, scope, AreaPropertyOwner).filter(AreaPropertyOwner.client_id == client_id).all()}
    ids |= {c.property_id for c in _scope_rows(db, scope, AreaCession).filter(AreaCession.lessee_id == client_id).all() if in_force(c)}
    return ids


def active_lessee(db: Session, scope: Any, prop: AreaProperty) -> AreaClient | None:
    """Quem usa o imóvel por contrato em vigor, quando é uma pessoa só: vira o beneficiário padrão das glebas."""
    ids = {c.lessee_id for c in list_cessions(db, scope, prop.id) if in_force(c) and c.lessee_id}
    return db.get(AreaClient, next(iter(ids))) if len(ids) == 1 else None


def overview(db: Session, scope: Any, prop_id: Any) -> dict:
    """Tudo da janela de ceder: imóvel, proprietários, clientes para escolher e as listas prontas."""
    prop = get_property(db, scope, prop_id)
    if prop is None:
        raise AreaRecordError("Não achei esse imóvel. Atualize a página e tente de novo.")
    clients = {c.id: c for c in list_clients(db, scope)}
    return {
        "property": {"id": prop.id, "name": prop.name, "location": prop.location or "", "total_area_ha": total_area(prop), "total_label": fmt_ha(total_area(prop), 4)},
        "owners": owners(db, scope, prop, clients), "cessions": [cession_dict(c, clients, prop) for c in list_cessions(db, scope, prop.id)],
        "clients": [{"id": c.id, "name": c.name, "document_label": fmt_document(c.document or ""), "marital_status": c.marital_status or ""} for c in clients.values()],
        "kinds": {k: {"name": v[0], "grantors": v[1], "lessee": v[2], "grantor": v[3]} for k, v in KINDS.items()},
        "uses": USES, "improvements": _improvements(db, scope, prop), "marital": MARITAL,
    }


def _improvements(db: Session, scope: Any, prop: AreaProperty) -> list[str]:
    """Benfeitorias da avaliação do imóvel (as marcadas para a cessão) antes da lista pronta."""
    from app.services.area_valuation import for_cession
    feitas = for_cession(db, scope, prop)
    return feitas + [x for x in IMPROVEMENTS if x not in feitas]
