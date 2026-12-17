"""Contrato padrão da empresa no SiSGeo: uma versão em uso por tipo de cessão, um rascunho e o histórico.

Cada tipo (comodato, arrendamento, parceria) começa com a versão 1, que é o modelo do SiSGeo. Editar cria um rascunho;
ao aprovar, ele vira o padrão em uso e o anterior vai para o histórico. Sempre há uma versão em uso: a única de um tipo
não pode ser excluída. Cada contrato guarda a versão em que se baseia (``AreaCession.template_id``); contratos em
rascunho que não tiveram as cláusulas mudadas acompanham o padrão novo, os outros ficam como estão.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy.orm import Session

from app.models.area_cession import AreaCession, AreaContractTemplate
from app.services import area_cession_clauses as cl
from app.services.area_records import AreaRecordError, _clean, _org, _org_filter

KIND_KEYS = ("comodato", "arrendamento", "parceria")
STATUS_LABEL = {"ativo": "Padrão em uso", "rascunho": "Rascunho", "anterior": "Anterior"}


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def _kind(kind: Any) -> str:
    kind = str(kind or "").strip().lower()
    if kind not in KIND_KEYS:
        raise AreaRecordError("Escolha comodato, arrendamento ou parceria.")
    return kind


def _rows(db: Session, scope: Any, kind: str | None = None):
    q = _org_filter(db.query(AreaContractTemplate), AreaContractTemplate, scope)
    return q.filter(AreaContractTemplate.kind == kind) if kind else q


def versions(db: Session, scope: Any, kind: str) -> list[AreaContractTemplate]:
    return _rows(db, scope, kind).order_by(AreaContractTemplate.number.desc()).all()


def ensure(db: Session, scope: Any, kind: str, user_email: str = "") -> AreaContractTemplate:
    """A versão em uso do tipo; na primeira vez, cria a versão 1 com o modelo do SiSGeo."""
    kind = _kind(kind)
    row = _rows(db, scope, kind).filter(AreaContractTemplate.status == "ativo").first()
    if row is None:
        last = _rows(db, scope, kind).order_by(AreaContractTemplate.number.desc()).first()
        row = AreaContractTemplate(organization_id=_org(scope), kind=kind, number=(last.number + 1) if last else 1, status="ativo", clauses=None,
                                   source="sisgeo", note="Texto original do SiSGeo.", approved_by="SiSGeo", approved_at=_now(),
                                   created_by=getattr(scope, "owner", "") or user_email)
        db.add(row)
        db.flush()
    return row


def active(db: Session, scope: Any, kind: str) -> AreaContractTemplate | None:
    return _rows(db, scope, kind).filter(AreaContractTemplate.status == "ativo").first()


def draft(db: Session, scope: Any, kind: str) -> AreaContractTemplate | None:
    return _rows(db, scope, kind).filter(AreaContractTemplate.status == "rascunho").first()


def get(db: Session, scope: Any, template_id: Any) -> AreaContractTemplate:
    try:
        tid = int(template_id)
    except (TypeError, ValueError):
        tid = 0
    row = _rows(db, scope).filter(AreaContractTemplate.id == tid).first() if tid else None
    if row is None:
        raise AreaRecordError("Não achei essa versão do contrato padrão. Atualize a página e tente de novo.")
    return row


def label(row: AreaContractTemplate | None) -> str:
    return f"Contrato padrão · versão {row.number}" if row else ""


def for_cession(db: Session, scope: Any, c: AreaCession) -> AreaContractTemplate | None:
    """A versão em que o contrato se baseia. Contrato antigo, sem versão: o rascunho segue o padrão em uso; o emitido fica no modelo do SiSGeo."""
    if c.template_id:
        row = _rows(db, scope).filter(AreaContractTemplate.id == c.template_id).first()
        if row is not None:
            return row
    return active(db, scope, c.kind) if c.status == "rascunho" else None


# --------------------------------------------------------------------------- dados de exemplo


def example_data(db: Session, scope: Any, kind: str, clauses: list | None) -> dict:
    """Um contrato de mentira para mostrar o contrato padrão: os trechos em verde viram estes dados."""
    from app.services import area_cessions, area_company

    kind = _kind(kind)
    person = lambda name, doc, civil: {"name": name, "document_label": doc, "marital_status": civil, "identity": "1234567 SSP/BA",  # noqa: E731
                                       "address": "Rua das Flores, 10 · Centro · Piatã, BA"}
    start, end = date(date.today().year, 1, 1), date(date.today().year + 5, 1, 1)
    docs = area_company.for_documents(db, scope)
    price = {"arrendamento": {"value": "R$ 12.000,00 por ano", "payment": "Em dinheiro, por transferência", "due": "todo dia 30 de junho",
                              "place": "Piatã, BA", "readjust": "Pelo IPCA, a cada ano"},
             "parceria": {"share": "30", "delivery": "na colheita de cada safra"}}.get(kind, {})
    return {
        "kind": kind, "labels": area_cessions.KINDS[kind],
        "grantors": [person("João da Silva", "123.456.789-09", "Casado"), person("Maria da Silva", "987.654.321-00", "Casada")],
        "lessee": person("Pedro Souza", "111.222.333-44", "Solteiro"),
        "property": {"name": "Fazenda Água Limpa", "location": "Piatã, BA", "access": "", "total": 120.0,
                     "parcels": [{"registration": "1.234", "office": "Cartório de Registro de Imóveis de Piatã"}]},
        "area_ha": 100.0, "uses": ["Agricultura", "Pecuária"], "improvements": ["Casas", "Curral"], "start": start, "end": end,
        "harvests": area_cessions.harvests(start, end), "price": price, "witnesses": [], "sign_place": "Piatã, BA", "sign_date": start,
        "company": {"name": docs.get("company") or "", "document": "", "city": "", "technician": (docs.get("technicians") or [None])[0]},
        "logo": None, "template": None, "clauses": clauses,
    }


def pdf(db: Session, scope: Any, row: AreaContractTemplate, clauses: Any = "keep") -> bytes:
    from app.services import area_cession_pdf

    data = example_data(db, scope, row.kind, row.clauses)
    if clauses != "keep":
        data["clauses"] = cl.clean(data, clauses)
    return area_cession_pdf.build(data)


# --------------------------------------------------------------------------- rascunho, aprovar, voltar e excluir


def start_draft(db: Session, scope: Any, kind: str, user_email: str = "", from_id: Any = None) -> AreaContractTemplate:
    """O rascunho do tipo. Sem rascunho, cria um a partir do padrão em uso (ou da versão escolhida); com from_id, troca o conteúdo dele."""
    kind = _kind(kind)
    base = ensure(db, scope, kind, user_email)
    if from_id:
        base = get(db, scope, from_id)
        if base.kind != kind:
            raise AreaRecordError("Essa versão é de outro tipo de contrato.")
    row = draft(db, scope, kind)
    if row is None:
        last = _rows(db, scope, kind).order_by(AreaContractTemplate.number.desc()).first()
        row = AreaContractTemplate(organization_id=_org(scope), kind=kind, number=last.number + 1, status="rascunho", created_by=user_email)
        db.add(row)
    elif not from_id:
        return row
    row.clauses = [dict(x) for x in base.clauses] if base.clauses else None
    row.created_by = user_email or row.created_by
    db.flush()
    return row


def save_draft(db: Session, scope: Any, kind: str, items: Any, user_email: str = "") -> AreaContractTemplate:
    row = draft(db, scope, _kind(kind))
    if row is None:
        raise AreaRecordError("Esse rascunho não existe mais. Volte às Configurações e comece outro.")
    row.clauses = cl.clean(example_data(db, scope, kind, None), items)
    row.updated_at = _now()
    db.flush()
    return row


def _make_active(db: Session, scope: Any, row: AreaContractTemplate) -> None:
    """Põe a versão em uso. Contratos em rascunho que seguiam o padrão anterior sem mudar cláusulas passam a seguir esta."""
    old = active(db, scope, row.kind)
    if old is not None and old.id != row.id:
        old.status = "anterior"
    row.status = "ativo"
    q = db.query(AreaCession).filter(AreaCession.kind == row.kind, AreaCession.status == "rascunho", AreaCession.clauses.is_(None))
    q = q.filter(AreaCession.organization_id.is_(None) if _org(scope) is None else AreaCession.organization_id == _org(scope))
    for c in q.all():
        if c.template_id is None or (old is not None and c.template_id == old.id):
            c.template_id = row.id
    db.flush()


def approve(db: Session, scope: Any, kind: str, user_email: str = "", note: Any = "") -> AreaContractTemplate:
    row = draft(db, scope, _kind(kind))
    if row is None:
        raise AreaRecordError("Não há rascunho para aprovar.")
    row.note = _clean(note, 300)
    row.approved_by, row.approved_at = user_email, _now()
    _make_active(db, scope, row)
    return row


def use(db: Session, scope: Any, template_id: Any) -> AreaContractTemplate:
    """Volta a usar uma versão do histórico."""
    row = get(db, scope, template_id)
    if row.status == "rascunho":
        raise AreaRecordError("Um rascunho precisa ser aprovado antes de valer.")
    if row.status != "ativo":
        _make_active(db, scope, row)
    return row


def delete(db: Session, scope: Any, template_id: Any, replacement_id: Any = None) -> None:
    """Exclui uma versão. A em uso só sai se outra entrar no lugar; a única de um tipo não sai."""
    from app.services import area_cessions

    row = get(db, scope, template_id)
    if row.status == "ativo":
        others = [v for v in versions(db, scope, row.kind) if v.status == "anterior"]
        if not others:
            raise AreaRecordError(f"É o único contrato padrão de {area_cessions.KINDS[row.kind][0].lower()}, por isso não pode ser excluído.")
        repl = next((v for v in others if str(v.id) == str(replacement_id)), None) if replacement_id else others[0]
        if repl is None:
            raise AreaRecordError("Escolha qual versão passa a valer no lugar desta.")
        _make_active(db, scope, repl)
    # contratos feitos com esta versão guardam o texto e não mudam
    q = db.query(AreaCession).filter(AreaCession.template_id == row.id)
    for c in q.all():
        if c.status == "rascunho" and c.clauses is None:
            c.template_id = (active(db, scope, row.kind) or ensure(db, scope, row.kind)).id
            continue
        data = area_cessions.contract_data(db, scope, c)
        c.clauses, c.template_id = cl.freeze(data), None
    db.flush()
    db.delete(row)
    db.flush()


# --------------------------------------------------------------------------- página


def _names(db: Session, emails: set[str]) -> dict[str, str]:
    from app.models.user import User

    emails = {e.lower() for e in emails if e and "@" in e}
    if not emails:
        return {}
    from sqlalchemy import func

    return {u.email.lower(): u.name for u in db.query(User).filter(func.lower(User.email).in_(emails)).all() if u.email}


def _fmt(d: datetime | None) -> str:
    return d.strftime("%d/%m/%Y") if d else ""


def _clauses_of(db: Session, scope: Any, row: AreaContractTemplate) -> list[dict]:
    return cl.current(example_data(db, scope, row.kind, row.clauses))


def _origin(o: tuple[str, int] | None) -> str:
    if not o:
        return ""
    return {"sisgeo": "Do modelo do SiSGeo", "nova": f"Incluída na versão {o[1]}", "alterada": f"Alterada na versão {o[1]}"}[o[0]]


def overview(db: Session, scope: Any, user_email: str = "") -> dict:
    """Os três tipos, cada um com a versão em uso, o rascunho e o histórico."""
    from app.services import area_cessions

    for k in KIND_KEYS:
        ensure(db, scope, k, user_email)
    rows = _rows(db, scope).all()
    names = _names(db, {r.approved_by for r in rows} | {r.created_by for r in rows})
    who = lambda e: "SiSGeo" if e == "SiSGeo" else (names.get((e or "").lower()) or (e or "").split("@")[0] or "Alguém")  # noqa: E731
    cq = db.query(AreaCession)
    cq = cq.filter(AreaCession.organization_id.is_(None) if _org(scope) is None else AreaCession.organization_id == _org(scope))
    cessions = cq.all()
    used: dict[int, int] = {}
    for c in cessions:
        if c.template_id:
            used[c.template_id] = used.get(c.template_id, 0) + 1
    out = []
    for k in KIND_KEYS:
        vs = sorted((r for r in rows if r.kind == k), key=lambda r: r.number)
        texts = {r.id: _clauses_of(db, scope, r) for r in vs}
        origin: dict[str, tuple[str, int]] = {}  # chave: ("nova"|"alterada", versão)
        prev: dict[str, tuple] = {}
        items = []
        for r in vs:
            now = {c["key"]: (c["title"], tuple(c["paras"])) for c in texts[r.id]}
            added = [x for x in now if x not in prev]
            removed = [x for x in prev if x not in now]
            changed = [x for x in now if x in prev and now[x] != prev[x]]
            first = r.source == "sisgeo" and not prev
            if r.status != "rascunho":
                for x in added:
                    origin.setdefault(x, ("sisgeo" if first else "nova", r.number))
                for x in changed:
                    origin[x] = ("alterada", r.number)
            items.append({
                "id": r.id, "number": r.number, "status": r.status, "status_label": STATUS_LABEL.get(r.status, r.status), "sisgeo": r.source == "sisgeo",
                "note": r.note or "", "by": who(r.approved_by if r.status != "rascunho" else r.created_by),
                "when": ("criada sozinha em " if r.source == "sisgeo" else "aprovada em ") + _fmt(r.approved_at) if r.status != "rascunho"
                else "em edição · " + (_fmt(r.updated_at) if (r.updated_at and r.updated_at.date() < _now().date()) else "hoje"),
                "count": len(now), "used": used.get(r.id, 0),
                "diff": {"added": 0 if first else len(added), "changed": len(changed), "removed": len(removed)},
                "clauses": [{"title": c["title"], "origin": _origin(origin.get(c["key"])) if r.status != "rascunho" else ""} for c in texts[r.id]],
            })
            if r.status != "rascunho":
                prev = now
        items.sort(key=lambda x: -x["number"])
        act = next((x for x in items if x["status"] == "ativo"), None)
        out.append({"kind": k, "label": area_cessions.KINDS[k][0], "versions": items, "active": act,
                    "draft": next((x for x in items if x["status"] == "rascunho"), None),
                    "contracts": sum(1 for c in cessions if c.kind == k), "with_active": used.get(act["id"], 0) if act else 0})
    return {"kinds": out}


def editor(db: Session, scope: Any, row: AreaContractTemplate) -> dict:
    """A página de cláusulas no modo contrato padrão, com dados de exemplo."""
    from app.services import area_cessions

    data = example_data(db, scope, row.kind, row.clauses)
    labels = area_cessions.KINDS[row.kind]
    cession = {"id": row.id, "kind": row.kind, "kind_label": labels[0], "labels": list(labels), "status": "rascunho", "has_signed": False,
               "property": "Fazenda Água Limpa", "lessee": "Pedro Souza", "number": row.number,
               "back": f"/sisgeo/configuracoes/contratos?tipo={row.kind}", "subtitle": "Configurações · Contrato padrão",
               "title": f"{labels[0]} · versão {row.number}", "doc_title": f"Contrato de {labels[0].lower()} rural"}
    base = f"/sisgeo/configuracoes/contratos/{row.kind}"
    urls = {"save": f"{base}/rascunho", "preview": f"{base}/previa", "approve": f"{base}/aprovar"}
    return cl.payload(db, scope, data, cession, urls, mode="template")
