"""Quem fez: pessoas da equipe ligadas a operações, adubações, agendamentos e rondas.

O campo de texto ``responsible_name`` continua existindo nos registros (o app e os relatórios
usam); aqui ele é montado a partir das pessoas escolhidas. A ligação fica em ``team_work_links``.
Registros antigos, com o nome só escrito, podem ser ligados depois (sem lançar dias nem valores).
"""

from __future__ import annotations

import re
import unicodedata
from collections import defaultdict
from datetime import date

from sqlalchemy.orm import Session

from app.core.timezone import app_now
from app.models import Plot
from app.models.agricultural_operation import AgriculturalOperation
from app.models.fertilization import FertilizationRecord
from app.models.fertilization_schedule import FertilizationSchedule
from app.models.pesticide import PestRound
from app.models.team import LaborService, TeamCrew, TeamWorker, TeamWorkLink
from app.services.team import allocation as alloc
from app.services.team import entries
from app.services.team.access import TeamAccess, require

RECORD_TYPES = {"operacao", "adubacao", "agenda", "ronda"}
KIND_LABELS = {"fixo": "Fixo", "diarista": "Diarista", "producao": "Por produção", "empreiteiro": "Empreiteiro"}
MAX_PICK = 60
TEXT_MAX = 160


def norm(text: str | None) -> str:
    raw = unicodedata.normalize("NFD", text or "")
    raw = "".join(ch for ch in raw if unicodedata.category(ch) != "Mn").lower()
    return re.sub(r"[^a-z0-9]+", " ", raw).strip()


def initials(name: str) -> str:
    parts = [p for p in re.split(r"\s+", (name or "").strip()) if p]
    if not parts:
        return "?"
    if len(parts) == 1:
        return parts[0][:2].upper()
    return (parts[0][0] + parts[-1][0]).upper()


def short_name(worker: TeamWorker) -> str:
    return (worker.nickname or worker.name or "").strip()


def picker_data(db: Session, organization_id: int | None, access: TeamAccess | None = None) -> dict:
    """Pessoas e turmas ativas para o campo Quem fez (sem dados pessoais nem valores)."""
    if not organization_id:
        return {"people": [], "crews": [], "can_launch": False}
    workers = (
        db.query(TeamWorker)
        .filter(TeamWorker.organization_id == organization_id, TeamWorker.is_active.is_(True))
        .order_by(TeamWorker.name)
        .all()
    )
    crews = (
        db.query(TeamCrew)
        .filter(TeamCrew.organization_id == organization_id, TeamCrew.is_active.is_(True))
        .order_by(TeamCrew.name)
        .all()
    )
    names = {c.id: c.name for c in crews}
    members: dict[int, list[int]] = defaultdict(list)
    for w in workers:
        if w.crew_id in names:
            members[w.crew_id].append(w.id)
    return {
        "people": [
            {"id": w.id, "name": w.name, "nick": w.nickname or "", "kind": w.kind, "kind_label": KIND_LABELS.get(w.kind, w.kind),
             "crew": names.get(w.crew_id, ""), "ini": initials(w.name)}
            for w in workers
        ],
        "crews": [{"id": c.id, "name": c.name, "members": members[c.id]} for c in crews if members[c.id]],
        "can_launch": bool(access and access.write),
    }


def parse_form(form) -> tuple[list[int], str]:
    """(ids das pessoas, nome de fora) enviados pelo campo Quem fez."""
    ids: list[int] = []
    for raw in form.getlist("qf_worker"):
        try:
            value = int(str(raw))
        except (TypeError, ValueError):
            continue
        if value > 0 and value not in ids:
            ids.append(value)
    other = re.sub(r"\s+", " ", str(form.get("qf_other") or "")).strip()[:TEXT_MAX]
    return ids[:MAX_PICK], other


def has_field(form) -> bool:
    return form.get("qf_present") == "1"


def resolve(db: Session, organization_id: int | None, ids: list[int], other: str = "") -> tuple[list[TeamWorker], str]:
    """Pessoas da organização (na ordem escolhida) e o texto do responsável."""
    workers: list[TeamWorker] = []
    if ids and organization_id:
        found = {
            w.id: w for w in db.query(TeamWorker).filter(TeamWorker.id.in_(ids), TeamWorker.organization_id == organization_id).all()
        }
        if len(found) != len(set(ids)):
            raise ValueError("Uma das pessoas escolhidas em “Quem fez” não foi encontrada. Atualize a página.")
        workers = [found[i] for i in ids]
    parts = [short_name(w) for w in workers] + ([other] if other else [])
    text = ", ".join(p for p in parts if p)
    if len(text) > TEXT_MAX:
        text = text[: TEXT_MAX - 1].rstrip(", ") + "…"
    return workers, text


def set_links(db: Session, organization_id: int, record_type: str, record_ids, worker_ids, *, legacy: bool = False) -> None:
    if record_type not in RECORD_TYPES:
        raise ValueError("Tipo de registro inválido.")
    record_ids = [int(r) for r in record_ids if r]
    if not record_ids:
        return
    db.query(TeamWorkLink).filter(TeamWorkLink.record_type == record_type, TeamWorkLink.record_id.in_(record_ids)).delete(
        synchronize_session=False
    )
    now = app_now()
    for rid in record_ids:
        for wid in dict.fromkeys(int(w) for w in worker_ids):
            db.add(TeamWorkLink(organization_id=organization_id, record_type=record_type, record_id=rid, worker_id=wid,
                                legacy=legacy, created_at=now))
    db.flush()


def save_from_form(db: Session, organization_id: int | None, record_type: str, record_ids, form) -> None:
    """Grava a ligação quando o formulário tem o campo Quem fez (sem ele, não mexe)."""
    if not organization_id or not has_field(form):
        return
    ids, _ = parse_form(form)
    set_links(db, organization_id, record_type, record_ids, ids)


def links_map(db: Session, record_type: str, record_ids) -> dict[int, list[TeamWorker]]:
    record_ids = [int(r) for r in record_ids if r]
    if not record_ids:
        return {}
    out: dict[int, list[TeamWorker]] = defaultdict(list)
    rows = (
        db.query(TeamWorkLink)
        .filter(TeamWorkLink.record_type == record_type, TeamWorkLink.record_id.in_(record_ids))
        .order_by(TeamWorkLink.id)
        .all()
    )
    for link in rows:
        out[link.record_id].append(link.worker)
    return dict(out)


def link_ids(db: Session, record_type: str, record_id: int | None) -> list[int]:
    if not record_id:
        return []
    return [w.id for w in links_map(db, record_type, [record_id]).get(int(record_id), [])]


def badge(workers: list[TeamWorker]) -> dict:
    """Dados para mostrar quem fez numa lista (iniciais + nomes curtos)."""
    return {
        "people": [{"id": w.id, "ini": initials(w.name), "name": w.name, "short": short_name(w)} for w in workers],
        "text": ", ".join(short_name(w) for w in workers),
    }


# ---------------------------------------------------------------- lançar o dia em Equipe e diárias

def launch_plan(workers: list[TeamWorker], half: set[int]) -> tuple[list[entries.Person], list[str]]:
    people: list[entries.Person] = []
    skipped: list[str] = []
    for w in workers:
        qty = 0.5 if w.id in half else 1
        if w.kind == "empreiteiro":
            skipped.append(f"{short_name(w)} entra pela medição da empreita")
        elif w.kind == "producao":
            skipped.append(f"{short_name(w)} entra pela produção")
        elif w.kind == "fixo":
            if not w.monthly_salary:
                skipped.append(f"{short_name(w)} é fixo sem salário cadastrado")
                continue
            people.append(entries.Person(w.id, "fixo", qty))
        else:
            people.append(entries.Person(w.id, "meia" if w.id in half else "diaria", qty))
    return people, skipped


def _service_for(db: Session, organization_id: int, label: str) -> int | None:
    key = norm(label)
    for svc in db.query(LaborService).filter(LaborService.organization_id == organization_id, LaborService.is_active.is_(True)).all():
        if norm(svc.name) == key and svc.unit == "diaria":
            return svc.id
    return None


def launch_day(
    db: Session, access: TeamAccess, organization_id: int, farm_id: int, day: date,
    operations: list[AgriculturalOperation], workers: list[TeamWorker], half: set[int], *, user_id: int | None = None,
) -> tuple[int, list[str]]:
    """Aponta o dia de quem fez a operação, rateado entre os talhões pela área. (apontamentos, avisos)"""
    require(access, "write")
    people, skipped = launch_plan(workers, half)
    if not people or not operations:
        return 0, skipped
    plots = [op.plot for op in operations if op.plot is not None]
    targets = [alloc.Target(p.id, area=float(p.area_hectares or 0)) for p in plots] or [alloc.Target(None)]
    method = None
    if len(targets) > 1:
        method = "area" if all(t.area > 0 for t in targets) else "igual"
    draft = entries.DayDraft(
        farm_id=farm_id, day=day, service_id=_service_for(db, organization_id, operations[0].operation_type),
        targets=targets, people=people, method=method, operation_id=operations[0].id,
        notes=operations[0].operation_type,
    )
    saved = entries.confirm_day(db, access, organization_id, draft, user_id=user_id)
    return len(saved), skipped


# ---------------------------------------------------------------- registros antigos

def _farm_plot_ids(db: Session, farm_id: int) -> list[int]:
    return [pid for (pid,) in db.query(Plot.id).filter(Plot.farm_id == farm_id).all()]


def _legacy_records(db: Session, farm_id: int) -> list[tuple[str, int, str]]:
    """(tipo, id, nome escrito) dos registros da fazenda sem ninguém ligado."""
    plot_ids = _farm_plot_ids(db, farm_id)
    rows: list[tuple[str, int, str]] = []
    if plot_ids:
        for rid, name in db.query(AgriculturalOperation.id, AgriculturalOperation.responsible_name).filter(
            AgriculturalOperation.plot_id.in_(plot_ids)
        ):
            rows.append(("operacao", rid, name))
        for rid, name in db.query(FertilizationRecord.id, FertilizationRecord.responsible_name).filter(
            FertilizationRecord.plot_id.in_(plot_ids)
        ):
            rows.append(("adubacao", rid, name))
        for rid, name in db.query(FertilizationSchedule.id, FertilizationSchedule.responsible_name).filter(
            FertilizationSchedule.plot_id.in_(plot_ids)
        ):
            rows.append(("agenda", rid, name))
    for rid, name in db.query(PestRound.id, PestRound.responsible_name).filter(PestRound.farm_id == farm_id):
        rows.append(("ronda", rid, name))
    rows = [(t, r, (n or "").strip()) for t, r, n in rows if (n or "").strip()]
    if not rows:
        return []
    linked: set[tuple[str, int]] = set()
    by_type: dict[str, list[int]] = defaultdict(list)
    for t, r, _ in rows:
        by_type[t].append(r)
    for t, ids in by_type.items():
        for (rid,) in db.query(TeamWorkLink.record_id).filter(TeamWorkLink.record_type == t, TeamWorkLink.record_id.in_(ids)).distinct():
            linked.add((t, rid))
    return [row for row in rows if (row[0], row[1]) not in linked]


WHERE = {"operacao": "Operações", "adubacao": "Adubação", "agenda": "Agendamentos de adubação", "ronda": "Rondas de pragas"}


def suggest(text: str, people: list[dict], crews: list[dict]) -> str:
    """Sugestão para um nome escrito: 'c<id>' (turma), '<id>' (pessoa) ou '' (sem certeza)."""
    t = norm(text)
    if not t:
        return ""
    for c in crews:
        if norm(c["name"]) == t:
            return f"c{c['id']}"
    scores: dict[int, int] = {}
    words = t.split()
    for p in people:
        name, nick = norm(p["name"]), norm(p["nick"])
        score = 0
        if t in (name, nick):
            score = 3
        elif nick and (words[0] == nick or t.startswith(nick + " ")):
            score = 2
        elif len(words) >= 2 and name.startswith(" ".join(words[:2])):
            score = 2
        elif words[0] == name.split()[0] if name else False:
            score = 1
        if score:
            scores[p["id"]] = score
    if not scores:
        return ""
    best = max(scores.values())
    top = [pid for pid, s in scores.items() if s == best]
    return str(top[0]) if len(top) == 1 else ""


def legacy_groups(db: Session, organization_id: int, farm_id: int) -> dict:
    rows = _legacy_records(db, farm_id)
    data = picker_data(db, organization_id)
    groups: dict[str, dict] = {}
    for t, rid, name in rows:
        key = norm(name)
        g = groups.setdefault(key, {"key": key, "text": name, "count": 0, "where": defaultdict(int)})
        g["count"] += 1
        g["where"][t] += 1
    out = []
    for g in sorted(groups.values(), key=lambda x: (-x["count"], x["text"].lower())):
        out.append({
            "key": g["key"], "text": g["text"], "count": g["count"],
            "where": " · ".join(f"{n} em {WHERE[t]}" for t, n in sorted(g["where"].items(), key=lambda x: -x[1])),
            "suggest": suggest(g["text"], data["people"], data["crews"]),
        })
    return {"groups": out, "records": len(rows), "people": data["people"], "crews": data["crews"]}


def legacy_count(db: Session, farm_id: int | None) -> int:
    if not farm_id:
        return 0
    return len(_legacy_records(db, farm_id))


def link_legacy(db: Session, organization_id: int, farm_id: int, mapping: dict[str, str]) -> int:
    """Liga os registros antigos: {nome normalizado: '<id pessoa>' | 'c<id turma>'}. Devolve quantos."""
    data = picker_data(db, organization_id)
    people = {p["id"] for p in data["people"]}
    crews = {c["id"]: c["members"] for c in data["crews"]}
    chosen: dict[str, list[int]] = {}
    for key, value in mapping.items():
        value = str(value or "").strip()
        if not value:
            continue
        if value.startswith("c") and value[1:].isdigit() and int(value[1:]) in crews:
            chosen[key] = crews[int(value[1:])]
        elif value.isdigit() and int(value) in people:
            chosen[key] = [int(value)]
        else:
            raise ValueError("Uma das pessoas escolhidas não foi encontrada. Atualize a página.")
    if not chosen:
        raise ValueError("Escolha a pessoa de pelo menos um nome.")
    count = 0
    for t, rid, name in _legacy_records(db, farm_id):
        ids = chosen.get(norm(name))
        if ids:
            set_links(db, organization_id, t, [rid], ids, legacy=True)
            count += 1
    return count
