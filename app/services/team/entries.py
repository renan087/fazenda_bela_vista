"""Apontamento do dia: quem trabalhou, onde e quanto. Prévia → conferir → confirmar.

O valor unitário é buscado na tabela com vigência (ou no custo do dia do fixo) e fica gravado no
apontamento. Quem não tem a permissão de valores aponta normalmente, mas não informa nem recebe
nenhum número em R$.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

from sqlalchemy.orm import Session

from app.core.timezone import app_now
from app.models import CropSeason, Farm, Plot
from app.models.agricultural_operation import AgriculturalOperation
from app.models.team import LaborAllocation, LaborContract, LaborEntry, LaborService, TeamSettings, TeamWorker, TeamWorkerFarm
from app.services.team import allocation as alloc
from app.services.team.access import TeamAccess, money_or_none, require
from app.services.team.fixed_cost import day_cost, rule_for
from app.services.team.rates import resolve_rate

KINDS = {
    "diaria": "Diária",
    "meia": "Meia diária",
    "hora": "Por hora",
    "producao": "Produção",
    "empreita": "Empreita",
    "fixo": "Fixo (custo do dia)",
}
DAY_FRACTION_KINDS = {"diaria", "meia", "fixo", "hora"}
COMBINED = "combinado"  # valor acertado só com a pessoa
COMBINED_LABEL = "Valor combinado"
EXTRA = "extra"  # outro serviço no mesmo dia, pelo preço da tabela (não ocupa o dia)
MAX_EXTRAS = 10
# formas de trabalho aceitas para cada unidade do serviço (o fixo vale para qualquer serviço)
KINDS_BY_UNIT = {"diaria": {"diaria", "meia"}, "hora": {"hora"}, "producao": {"producao"}, "empreita": {"empreita"}}
UNIT_WORDS = {"diaria": "diária", "hora": "hora", "producao": "produção", "empreita": "empreita"}
MAX_PEOPLE = 300


@dataclass
class Extra:
    """Outro serviço da pessoa no mesmo dia: pela tabela (service_id) ou com valor combinado (value)."""
    what: str = ""
    service_id: int | None = None
    value: float | None = None


@dataclass
class Person:
    worker_id: int
    kind: str = "diaria"
    quantity: float = 1
    unit_value: float | None = None  # só com permissão de valores (valor combinado ou medição da empreita)
    extras: list[Extra] = field(default_factory=list)


@dataclass
class DayDraft:
    farm_id: int
    day: date
    service_id: int | None
    targets: list[alloc.Target]
    people: list[Person]
    method: str | None = None
    manual: dict | None = None  # total do dia em cada setor (rateio manual)
    operation_id: int | None = None
    contract_id: int | None = None
    notes: str = ""


@dataclass
class Line:
    worker: TeamWorker
    kind: str
    quantity: float
    unit_label: str | None
    unit_value: float
    amount: float
    split: list[tuple[int | None, float]] = field(default_factory=list)
    warning: str = ""
    key: str = ""
    what: str | None = None
    service_id: int | None = None
    custom: bool = False


@dataclass
class DayPreview:
    draft: DayDraft
    method: str
    lines: list[Line]
    total: float
    per_plot: dict
    warnings: list[str]

    def as_dict(self, access: TeamAccess) -> dict:
        return {
            "method": self.method,
            "people": len(self.lines),
            "total": money_or_none(access, self.total),
            "per_plot": [{"plot_id": k, "amount": money_or_none(access, v)} for k, v in self.per_plot.items()],
            "lines": [
                {
                    "worker_id": ln.worker.id, "name": ln.worker.display_name, "kind": ln.kind, "quantity": ln.quantity,
                    "unit_label": ln.unit_label, "unit_value": money_or_none(access, ln.unit_value),
                    "amount": money_or_none(access, ln.amount), "warning": ln.warning,
                    "key": ln.key, "what": ln.what, "custom": ln.custom,
                }
                for ln in self.lines
            ],
            "warnings": self.warnings,
        }


def default_method(db: Session, organization_id: int) -> str:
    row = db.get(TeamSettings, organization_id)
    return (row.last_allocation_method if row and row.last_allocation_method in alloc.METHODS else None) or alloc.DEFAULT_METHOD


def _remember_method(db: Session, organization_id: int, method: str) -> None:
    row = db.get(TeamSettings, organization_id)
    if not row:
        row = TeamSettings(organization_id=organization_id)
        db.add(row)
    row.last_allocation_method = method
    row.updated_at = app_now()


def _farm(db: Session, organization_id: int, farm_id: int) -> Farm:
    farm = db.get(Farm, farm_id)
    if not farm or farm.organization_id != organization_id:
        raise ValueError("Fazenda não encontrada.")
    return farm


def season_for(db: Session, farm_id: int, day: date) -> int | None:
    row = (
        db.query(CropSeason)
        .filter(CropSeason.farm_id == farm_id, CropSeason.start_date <= day, CropSeason.end_date >= day)
        .order_by(CropSeason.start_date.desc())
        .first()
    )
    return row.id if row else None


def _day_fraction(kind: str, quantity: float) -> float:
    if kind == "hora":
        return float(quantity) / 8
    return float(quantity) if kind in DAY_FRACTION_KINDS else 0


def _already(db: Session, worker_id: int, day: date) -> float:
    rows = (
        db.query(LaborEntry.kind, LaborEntry.quantity)
        .filter(LaborEntry.worker_id == worker_id, LaborEntry.work_date == day, LaborEntry.status != "cancelado")
        .all()
    )
    return sum(_day_fraction(k, float(q)) for k, q in rows)


def _validate(db: Session, organization_id: int, draft: DayDraft) -> tuple[LaborService | None, dict[int, TeamWorker]]:
    _farm(db, organization_id, draft.farm_id)
    if not draft.people:
        raise ValueError("Marque quem trabalhou.")
    if len(draft.people) > MAX_PEOPLE:
        raise ValueError(f"Registre até {MAX_PEOPLE} pessoas de uma vez.")
    if len({p.worker_id for p in draft.people}) != len(draft.people):
        raise ValueError("A mesma pessoa foi marcada duas vezes.")
    service = None
    if draft.service_id:
        service = db.get(LaborService, draft.service_id)
        if not service or service.organization_id != organization_id:
            raise ValueError("Serviço não encontrado.")
    plot_ids = [t.plot_id for t in draft.targets if t.plot_id is not None]
    if plot_ids:
        found = {p.id for p in db.query(Plot.id).filter(Plot.id.in_(plot_ids), Plot.farm_id == draft.farm_id).all()}
        if found != set(plot_ids):
            raise ValueError("Um dos setores não é desta fazenda.")
    workers = {
        w.id: w for w in db.query(TeamWorker).filter(
            TeamWorker.id.in_([p.worker_id for p in draft.people]), TeamWorker.organization_id == organization_id
        ).all()
    }
    if len(workers) != len(draft.people):
        raise ValueError("Uma das pessoas não foi encontrada. Atualize a página.")
    inactive = [w.display_name for w in workers.values() if not w.is_active]
    if inactive:
        raise ValueError(f"{inactive[0]} está inativo. Reative a pessoa antes de registrar o trabalho.")
    for p in draft.people:
        if p.kind not in KINDS:
            raise ValueError("Escolha como cada pessoa trabalhou.")
        if not 0 < float(p.quantity) <= 100_000:
            raise ValueError(f"Confira a quantidade de {workers[p.worker_id].display_name}.")
        if len(p.extras) > MAX_EXTRAS:
            raise ValueError(f"Lance até {MAX_EXTRAS} serviços a mais por pessoa.")
        if service and p.kind != "fixo" and p.kind not in KINDS_BY_UNIT.get(service.unit, KINDS_BY_UNIT["diaria"]):
            raise ValueError(
                f"{service.name} é pago por {UNIT_WORDS.get(service.unit, 'diária')}: confira como {workers[p.worker_id].display_name} trabalhou."
            )
        if p.kind == "fixo" and not workers[p.worker_id].monthly_salary:
            raise ValueError(f"{workers[p.worker_id].display_name} não tem salário cadastrado para calcular o custo do dia.")
    if draft.operation_id:
        op = db.get(AgriculturalOperation, draft.operation_id)
        if not op or (op.plot_id and op.plot_id not in plot_ids and plot_ids):
            raise ValueError("A operação escolhida não é destes setores.")
    if draft.contract_id:
        c = db.get(LaborContract, draft.contract_id)
        if not c or c.organization_id != organization_id or c.farm_id != draft.farm_id:
            raise ValueError("Empreita não encontrada nesta fazenda.")
    return service, workers


def _unit_value(db: Session, organization_id: int, draft: DayDraft, service, worker: TeamWorker, p: Person, access: TeamAccess):
    """(valor unitário, rótulo da unidade, aviso)."""
    if p.unit_value is not None:
        require(access, "values")
        if not 0 <= float(p.unit_value) <= 1_000_000:
            raise ValueError("Confira o valor informado.")
        return float(p.unit_value), (service.unit_label if service else None), ""
    if p.kind == "fixo":
        return day_cost(float(worker.monthly_salary), rule_for(db, organization_id, draft.day), draft.day), "dia", ""
    if p.kind == "empreita":
        contract = db.get(LaborContract, draft.contract_id) if draft.contract_id else None
        if contract and contract.mode == "global":
            return 0.0, None, ""  # presença: o valor vai para o empreiteiro, não para cada pessoa
        return 0.0, None, "Empreita sem medição: informe o valor no acerto."
    unit = {"diaria": "diaria", "meia": "diaria", "hora": "hora", "producao": "producao"}[p.kind]
    plot = draft.targets[0].plot_id if len(draft.targets) == 1 else None
    rate = resolve_rate(
        db, organization_id=organization_id, unit=unit, day=draft.day, service_id=draft.service_id, worker_id=worker.id, plot_id=plot,
    )
    label = (service.unit_label if service and p.kind == "producao" else None) or {"hora": "hora", "producao": "unidade"}.get(p.kind, "dia")
    if not rate:
        return 0.0, label, "Sem valor cadastrado para este serviço: o custo fica zerado até definir o valor."
    return float(rate.amount), label, ""


def _extra_value(db: Session, organization_id: int, draft: DayDraft, worker: TeamWorker, ex: Extra, access: TeamAccess):
    """(kind, valor, rótulo, service_id, descrição) de um serviço a mais no dia."""
    what = (ex.what or "").strip()
    svc = None
    if ex.service_id:
        svc = db.get(LaborService, ex.service_id)
        if not svc or svc.organization_id != organization_id:
            raise ValueError("Serviço não encontrado. Atualize a página.")
        what = what or svc.name
    if not what:
        raise ValueError(f"Escreva o que {worker.display_name} fez a mais.")
    if len(what) > 120:
        raise ValueError("Descrição muito longa: use até 120 letras.")
    if ex.value is not None:
        require(access, "values")
        if not 0 < float(ex.value) <= 1_000_000:
            raise ValueError(f"Informe o valor combinado de “{what}” para {worker.display_name}.")
        if not svc:
            svc = (
                db.query(LaborService)
                .filter(LaborService.organization_id == organization_id, LaborService.is_active.is_(True))
                .all()
            )
            svc = next((x for x in svc if x.name.strip().lower() == what.lower()), None)
        return COMBINED, float(ex.value), None, (svc.id if svc else None), what
    if not svc:
        raise ValueError(f"“{what}” não está na tabela. Use valor combinado.")
    unit = svc.unit if svc.unit in ("diaria", "hora", "producao") else "diaria"
    plot = draft.targets[0].plot_id if len(draft.targets) == 1 else None
    rate = resolve_rate(db, organization_id=organization_id, unit=unit, day=draft.day, service_id=svc.id, worker_id=worker.id, plot_id=plot)
    if not rate:
        raise ValueError(f"“{svc.name}” não tem preço na tabela. Use valor combinado.")
    label = svc.unit_label if unit == "producao" else {"hora": "hora"}.get(unit, "dia")
    return EXTRA, float(rate.amount), label, svc.id, svc.name


def preview_day(db: Session, access: TeamAccess, organization_id: int, draft: DayDraft) -> DayPreview:
    require(access, "write")
    service, workers = _validate(db, organization_id, draft)
    method = draft.method or default_method(db, organization_id)
    if method == "manual":
        require(access, "values")  # rateio manual é feito em R$
    if method == "producao" and not (service and service.unit == "producao"):
        raise ValueError("Pela produção só vale para serviço pago por medida.")
    lines: list[Line] = []
    warnings: list[str] = []
    for p in draft.people:
        w = workers[p.worker_id]
        if p.kind in DAY_FRACTION_KINDS and _already(db, w.id, draft.day) + _day_fraction(p.kind, p.quantity) > 1.0001:
            raise ValueError(f"{w.display_name} já tem trabalho registrado em {draft.day:%d/%m/%Y}. Confira antes de lançar de novo.")
        unit_value, label, warn = _unit_value(db, organization_id, draft, service, w, p, access)
        qty = float(p.quantity)
        amount = round(unit_value * qty, 2)
        lines.append(Line(w, p.kind, qty, label, unit_value, amount, warning=warn, key=f"{w.id}:0",
                          custom=p.unit_value is not None and p.kind != "empreita"))
        if warn and warn not in warnings:
            warnings.append(warn)
        for k, ex in enumerate(p.extras, start=1):
            kind, value, xlabel, sid, what = _extra_value(db, organization_id, draft, w, ex, access)
            lines.append(Line(w, kind, 1, xlabel, value, round(value, 2), key=f"{w.id}:{k}", what=what, service_id=sid,
                              custom=kind == COMBINED))
    total = round(sum(ln.amount for ln in lines), 2)
    weights_targets = draft.targets
    if method == "manual" and len(draft.targets) > 1:
        manual = {k: float(v) for k, v in (draft.manual or {}).items()}
        alloc.split(total, draft.targets, "manual", manual)  # confere se fecha no total
        weights_targets = [alloc.Target(t.plot_id, quantity=manual.get(t.plot_id, 0)) for t in draft.targets]
    per_plot: dict = {t.plot_id: 0.0 for t in draft.targets}
    for ln in lines:
        how = "producao" if method == "manual" else method
        ln.split = alloc.split(ln.amount, weights_targets, how) if ln.amount else [(t.plot_id, 0.0) for t in draft.targets][:1]
        for plot_id, value in ln.split:
            per_plot[plot_id] = round(per_plot[plot_id] + value, 2)
    return DayPreview(draft, method, lines, total, per_plot, warnings)


def confirm_day(
    db: Session, access: TeamAccess, organization_id: int, draft: DayDraft, *, user_id: int | None = None,
    expected_total: float | None = None,
) -> list[LaborEntry]:
    preview = preview_day(db, access, organization_id, draft)
    if expected_total is not None and access.values and abs(preview.total - float(expected_total)) >= 0.005:
        raise ValueError("Os valores mudaram enquanto a tela estava aberta. Confira de novo.")
    season_id = season_for(db, draft.farm_id, draft.day)
    now = app_now()
    entries = []
    for ln in preview.lines:
        if not db.query(TeamWorkerFarm).filter_by(worker_id=ln.worker.id, farm_id=draft.farm_id).first():
            db.add(TeamWorkerFarm(worker_id=ln.worker.id, farm_id=draft.farm_id))
        entry = LaborEntry(
            organization_id=organization_id, farm_id=draft.farm_id, season_id=season_id, work_date=draft.day,
            worker_id=ln.worker.id, service_id=ln.service_id if ln.what else draft.service_id, kind=ln.kind,
            quantity=ln.quantity, unit_label=ln.unit_label,
            unit_value=round(ln.unit_value, 4), amount=ln.amount, allocation_method=preview.method if len(draft.targets) > 1 else None,
            status="apontado", contract_id=draft.contract_id, agricultural_operation_id=draft.operation_id,
            notes=ln.what or (draft.notes or "").strip() or None, created_by_user_id=user_id, created_at=now, updated_at=now,
        )
        entry.allocations = [LaborAllocation(plot_id=pid, amount=v) for pid, v in ln.split]
        db.add(entry)
        entries.append(entry)
    if len(draft.targets) > 1:
        _remember_method(db, organization_id, preview.method)
    db.flush()
    return entries


def cancel_entry(db: Session, access: TeamAccess, organization_id: int, entry_id: int) -> LaborEntry:
    require(access, "write")
    entry = db.get(LaborEntry, entry_id)
    if not entry or entry.organization_id != organization_id:
        raise ValueError("Registro não encontrado.")
    if entry.status == "acertado":
        raise ValueError("Este dia já entrou num acerto. Cancele o acerto antes de mudar este dia.")
    entry.status = "cancelado"
    entry.updated_at = app_now()
    db.flush()
    return entry


def labor_cost_by_plot(
    db: Session, farm_id: int, *, season_id: int | None = None, start: date | None = None, end: date | None = None,
) -> dict[int | None, float]:
    """Custo apurado de mão de obra por setor (None = geral). Lido dos apontamentos, não do Financeiro."""
    q = (
        db.query(LaborAllocation.plot_id, LaborAllocation.amount)
        .join(LaborEntry, LaborEntry.id == LaborAllocation.entry_id)
        .filter(LaborEntry.farm_id == farm_id, LaborEntry.status != "cancelado")
    )
    if season_id is not None:
        q = q.filter(LaborEntry.season_id == season_id)
    if start:
        q = q.filter(LaborEntry.work_date >= start)
    if end:
        q = q.filter(LaborEntry.work_date <= end)
    out: dict[int | None, float] = {}
    for plot_id, amount in q.all():
        out[plot_id] = round(out.get(plot_id, 0.0) + float(amount), 2)
    return out


def labor_cost_rows(db: Session, farm_id: int | None) -> list[dict]:
    """Partes de custo de mão de obra por setor, para Custos por setor, Lavoura e Início.
    Lidas dos apontamentos (custo apurado); o lançamento do acerto no Financeiro fica de fora."""
    if not farm_id:
        return []
    rows = (
        db.query(LaborAllocation.plot_id, LaborAllocation.amount, LaborEntry.work_date, LaborEntry.season_id, LaborEntry.kind,
                 LaborService.name, LaborService.is_harvest, LaborEntry.notes)
        .join(LaborEntry, LaborEntry.id == LaborAllocation.entry_id)
        .outerjoin(LaborService, LaborService.id == LaborEntry.service_id)
        .filter(LaborEntry.farm_id == farm_id, LaborEntry.status != "cancelado")
        .all()
    )
    label = {"fixo": "Fixos (custo do dia)", "ajuste_fixo": "Ajuste do salário dos fixos"}
    return [
        {"plot_id": p, "amount": float(a), "date": d, "season_id": s,
         "description": (nt if k == COMBINED and nt else n) or label.get(k, "Mão de obra"),
         "sub": "salarios" if k in label else ("colheita" if h else "diarias")}
        for p, a, d, s, k, n, h, nt in rows
    ]


# ---------------------------------------------------------------- títulos


def entry_title(entry: LaborEntry) -> str:
    """Nome do que foi feito, para listas, exportação e custos."""
    if entry.kind == COMBINED:
        return (entry.notes or "").strip() or (entry.service.name if entry.service else COMBINED_LABEL)
    if entry.service:
        return entry.service.name
    return "Ajuste do fixo" if entry.kind == "ajuste_fixo" else "Fixo"
