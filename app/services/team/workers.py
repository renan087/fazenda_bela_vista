"""Cadastro de pessoas, equipes e serviços. Só o nome é obrigatório."""

from __future__ import annotations

import re
from dataclasses import dataclass

from sqlalchemy.orm import Session

from app.core.timezone import app_now
from app.models.team import (
    LaborAdvance, LaborContract, LaborEntry, LaborService, LaborSettlementItem, TeamCrew, TeamWorker, TeamWorkerFarm,
)
from app.services.team.access import TeamAccess, money_or_none, require

WORKER_KINDS = {"fixo": "Fixo", "diarista": "Diarista", "producao": "Por produção", "empreiteiro": "Empreiteiro"}
SERVICE_UNITS = {"diaria": "Diária", "hora": "Hora", "producao": "Produção", "empreita": "Empreita"}


@dataclass
class WorkerData:
    name: str
    nickname: str = ""
    kind: str = "diarista"
    role_title: str = ""
    crew_id: int | None = None
    monthly_salary: float | None = None
    cpf: str = ""
    phone: str = ""
    email: str = ""
    pix_key: str = ""
    notes: str = ""
    farm_ids: tuple[int, ...] = ()


def cpf_is_valid(raw: str | None) -> bool:
    """Mesma conferência dos dígitos usada pela Assinatura de documentos."""
    from app.services.document_signing.electronic import validate_cpf

    try:
        validate_cpf(raw)
    except ValueError:
        return False
    return True


def _clean(v: str, size: int) -> str | None:
    v = (v or "").strip()
    return v[:size] or None


def save_worker(
    db: Session, access: TeamAccess, organization_id: int, data: WorkerData, worker_id: int | None = None,
) -> TeamWorker:
    require(access, "write")
    if not (data.name or "").strip():
        raise ValueError("Escreva o nome da pessoa.")
    if data.kind not in WORKER_KINDS:
        raise ValueError("Escolha o tipo de trabalho.")
    if worker_id:
        w = db.get(TeamWorker, worker_id)
        if not w or w.organization_id != organization_id:
            raise ValueError("Pessoa não encontrada.")
    else:
        w = TeamWorker(organization_id=organization_id, created_at=app_now())
        db.add(w)
    if data.crew_id:
        crew = db.get(TeamCrew, data.crew_id)
        if not crew or crew.organization_id != organization_id:
            raise ValueError("Equipe não encontrada.")
    w.name = data.name.strip()[:160]
    w.nickname = _clean(data.nickname, 80)
    w.kind = data.kind
    w.role_title = _clean(data.role_title, 80)
    w.crew_id = data.crew_id
    # Salário e dados pessoais só mudam com a permissão certa; sem ela ficam como estavam.
    if access.values:
        salary = float(data.monthly_salary) if data.monthly_salary not in (None, "") else None
        if salary is not None and not 0 < salary <= 1_000_000:
            raise ValueError("Confira o salário.")
        w.monthly_salary = salary
    if access.personal:
        digits = re.sub(r"\D", "", data.cpf or "")
        if digits and not cpf_is_valid(digits):
            raise ValueError("CPF inválido. Confira os 11 números ou deixe em branco.")
        phone_digits = re.sub(r"\D", "", data.phone or "")
        if phone_digits and not 10 <= len(phone_digits) <= 13:
            raise ValueError("Confira o telefone: DDD e número.")
        email = (data.email or "").strip()
        if email and not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email):
            raise ValueError("Confira o e-mail.")
        w.cpf = f"{digits[:3]}.{digits[3:6]}.{digits[6:9]}-{digits[9:]}" if digits else None
        w.phone = _clean(data.phone, 30)
        w.email = _clean(data.email, 160)
        w.pix_key = _clean(data.pix_key, 140)
    w.notes = _clean(data.notes, 2000)
    w.updated_at = app_now()
    db.flush()
    for farm_id in data.farm_ids:
        if not db.query(TeamWorkerFarm).filter_by(worker_id=w.id, farm_id=farm_id).first():
            db.add(TeamWorkerFarm(worker_id=w.id, farm_id=farm_id))
    db.flush()
    return w


def set_active(db: Session, access: TeamAccess, organization_id: int, worker_id: int, active: bool) -> TeamWorker:
    require(access, "write")
    w = db.get(TeamWorker, worker_id)
    if not w or w.organization_id != organization_id:
        raise ValueError("Pessoa não encontrada.")
    w.is_active = bool(active)
    w.updated_at = app_now()
    db.flush()
    return w


RECORD_LABELS = (
    ("entries", "dias de trabalho registrados"),
    ("advances", "vales"),
    ("settlements", "acertos"),
    ("contracts", "empreitas"),
)


def records_by_worker(db: Session, organization_id: int, worker_ids=None) -> dict[int, list[str]]:
    """Que tipo de lançamento cada pessoa já tem (mesmo cancelado: o histórico fica). Sem nada = pode excluir."""
    found: dict[int, set[str]] = {}
    queries = {
        "entries": db.query(LaborEntry.worker_id).filter(LaborEntry.organization_id == organization_id),
        "advances": db.query(LaborAdvance.worker_id).filter(LaborAdvance.organization_id == organization_id),
        "settlements": db.query(LaborSettlementItem.worker_id).join(TeamWorker, TeamWorker.id == LaborSettlementItem.worker_id)
        .filter(TeamWorker.organization_id == organization_id),
        "contracts": db.query(LaborContract.contractor_worker_id).filter(
            LaborContract.organization_id == organization_id, LaborContract.contractor_worker_id.isnot(None)),
    }
    for key, q in queries.items():
        col = q.column_descriptions[0]["expr"]
        if worker_ids is not None:
            q = q.filter(col.in_(list(worker_ids)))
        for (wid,) in q.distinct():
            found.setdefault(wid, set()).add(key)
    return {wid: [label for key, label in RECORD_LABELS if key in keys] for wid, keys in found.items()}


def delete_block_reason(name: str, kinds: list[str]) -> str | None:
    if not kinds:
        return None
    what = kinds[0] if len(kinds) == 1 else ", ".join(kinds[:-1]) + " e " + kinds[-1]
    return f"{name} já tem {what}. Excluir apagaria esse histórico. Use Inativar para tirar da lista e manter tudo guardado."


def delete_worker(db: Session, access: TeamAccess, organization_id: int, worker_id: int) -> str:
    """Exclui de vez só quem não tem nenhum lançamento; quem tem, só pode ser inativado."""
    require(access, "delete")
    w = db.get(TeamWorker, worker_id)
    if not w or w.organization_id != organization_id:
        raise ValueError("Pessoa não encontrada.")
    reason = delete_block_reason(w.display_name, records_by_worker(db, organization_id, [w.id]).get(w.id, []))
    if reason:
        raise ValueError("Não dá para excluir. " + reason)
    name = w.display_name
    db.query(TeamWorkerFarm).filter(TeamWorkerFarm.worker_id == w.id).delete(synchronize_session=False)
    db.delete(w)
    db.flush()
    return name


def worker_dict(w: TeamWorker, access: TeamAccess) -> dict:
    out = {
        "id": w.id, "uuid": str(w.uuid), "name": w.name, "nickname": w.nickname, "display_name": w.display_name,
        "kind": w.kind, "role_title": w.role_title, "crew_id": w.crew_id, "is_active": w.is_active,
        "monthly_salary": money_or_none(access, w.monthly_salary),
    }
    if access.personal:
        out.update(cpf=w.cpf, phone=w.phone, email=w.email, pix_key=w.pix_key)
    return out


def list_workers(db: Session, access: TeamAccess, organization_id: int, *, farm_id: int | None = None, active: bool | None = True):
    require(access, "view")
    q = db.query(TeamWorker).filter(TeamWorker.organization_id == organization_id)
    if active is not None:
        q = q.filter(TeamWorker.is_active.is_(active))
    if farm_id:
        q = q.join(TeamWorkerFarm, TeamWorkerFarm.worker_id == TeamWorker.id).filter(TeamWorkerFarm.farm_id == farm_id)
    return q.order_by(TeamWorker.name).all()


def save_crew(db: Session, access: TeamAccess, organization_id: int, name: str, leader_name: str = "", crew_id: int | None = None) -> TeamCrew:
    require(access, "write")
    if not (name or "").strip():
        raise ValueError("Dê um nome à equipe.")
    crew = db.get(TeamCrew, crew_id) if crew_id else TeamCrew(organization_id=organization_id, created_at=app_now())
    if not crew or crew.organization_id != organization_id:
        raise ValueError("Equipe não encontrada.")
    crew.name = name.strip()[:120]
    crew.leader_name = _clean(leader_name, 120)
    crew.updated_at = app_now()
    db.add(crew)
    db.flush()
    return crew


def save_service(
    db: Session, access: TeamAccess, organization_id: int, name: str, unit: str = "diaria", unit_label: str = "",
    is_harvest: bool = False, service_id: int | None = None,
) -> LaborService:
    require(access, "write")
    if not (name or "").strip():
        raise ValueError("Dê um nome ao serviço.")
    if unit not in SERVICE_UNITS:
        raise ValueError("Escolha como o serviço é pago.")
    if unit == "producao" and not (unit_label or "").strip():
        raise ValueError("Diga a medida da produção (litro, lata, balaio, saco...).")
    svc = db.get(LaborService, service_id) if service_id else LaborService(organization_id=organization_id)
    if not svc or svc.organization_id != organization_id:
        raise ValueError("Serviço não encontrado.")
    svc.name = name.strip()[:120]
    svc.unit = unit
    svc.unit_label = _clean(unit_label, 40)
    svc.is_harvest = bool(is_harvest)
    db.add(svc)
    db.flush()
    return svc
