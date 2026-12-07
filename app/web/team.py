"""Equipe e diárias (web): página /equipe e ações em JSON. As regras e as permissões ficam em app/services/team."""

from __future__ import annotations

from datetime import date, timedelta

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from sqlalchemy import func, select
from sqlalchemy.orm import Session
from starlette.concurrency import run_in_threadpool

from app.core.csrf import ensure_csrf_token, validate_csrf
from app.core.deps import get_current_user_web
from app.core.timezone import today_in_app_timezone
from app.db.session import get_db
from app.models import Farm, FinanceAccount, FinanceTransaction, Plot, User
from app.models.signed_document import SigningExternalSigner
from app.models.team import LaborAdvance, LaborAllocation, LaborEntry, LaborService, LaborSettlement, TeamCrew, TeamWorker
from app.services import finance_payables
from app.services.rbac_service import permission_codes_for_user
from app.services.team import FINANCE_SOURCE, advances, allocation, contracts, entries, fixed_cost, rates, settlements, workers
from app.services.team.access import TeamAccess, TeamPermissionError, money_or_none, require
from app.services.team.ledger import balance
from app.web.routes import _base_context, _repository, templates

router = APIRouter()
PRIVATE = {"Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff"}


def _json(data, status=200):
    return JSONResponse(data, status_code=status, headers=PRIVATE)


def _farm(request: Request, db: Session, user: User) -> Farm | None:
    farm_id = request.session.get("active_farm_id") or user.active_farm_id
    if not isinstance(farm_id, int) or user.organization_id is None:
        return None
    return db.scalar(select(Farm).filter_by(id=farm_id, organization_id=user.organization_id))


def _ctx(request: Request, db: Session, user: User):
    access = TeamAccess.from_codes(permission_codes_for_user(db, user))
    require(access, "view")
    farm = _farm(request, db, user)
    if farm is None:
        raise ValueError("Selecione uma fazenda para usar Equipe e diárias.")
    return access, farm


def _day(value, label="a data") -> date:
    try:
        return date.fromisoformat(str(value))
    except (TypeError, ValueError):
        raise ValueError(f"Confira {label}.") from None


def _num(value, default=None):
    if value in (None, ""):
        return default
    try:
        return float(str(value).replace(".", "").replace(",", ".") if isinstance(value, str) and "," in value else value)
    except ValueError:
        raise ValueError("Confira os números digitados.") from None


async def _action(request: Request, db: Session, user: User, fn, *, threaded: bool = False):
    """Confere CSRF, roda a regra e devolve JSON com mensagem clara (nada fica gravado se der erro)."""
    try:
        validate_csrf(request, request.headers.get("X-CSRF-Token"))
        payload = await request.json()
        access, farm = _ctx(request, db, user)
        result = await run_in_threadpool(fn, payload or {}, access, farm) if threaded else fn(payload or {}, access, farm)
        db.commit()
        return _json({"ok": True, **(result or {})})
    except advances.OverBalance as exc:
        db.rollback()
        return _json({"ok": False, "over_balance": True, "error": str(exc), "balance": exc.balance_now,
                      "amount": exc.amount, "debt": exc.debt}, 409)
    except TeamPermissionError as exc:
        db.rollback()
        return _json({"ok": False, "error": str(exc)}, 403)
    except contracts.OverPlan as exc:
        db.rollback()
        return _json({"ok": False, "over_plan": True, "error": str(exc), "after": exc.after}, 409)
    except ValueError as exc:
        db.rollback()
        return _json({"ok": False, "error": str(exc)}, 400)


# ---------------------------------------------------------------- estado da tela


def _last_plots(db: Session, farm_id: int) -> dict | None:
    """Setores do último dia registrado, para o atalho “Os mesmos do último dia”."""
    last = (
        db.query(func.max(LaborEntry.work_date))
        .filter(LaborEntry.farm_id == farm_id, LaborEntry.status != "cancelado", LaborEntry.kind != "ajuste_fixo")
        .scalar()
    )
    if not last:
        return None
    ids = {
        pid for (pid,) in db.query(LaborAllocation.plot_id).join(LaborEntry, LaborEntry.id == LaborAllocation.entry_id)
        .filter(LaborEntry.farm_id == farm_id, LaborEntry.work_date == last, LaborEntry.status != "cancelado").distinct()
    }
    return {"date": last.isoformat(), "plot_ids": sorted((i for i in ids if i is not None)) + (["geral"] if None in ids else [])}


def build_state(db: Session, access: TeamAccess, farm: Farm, today: date, day: date | None = None) -> dict:
    org = farm.organization_id
    m = lambda v: money_or_none(access, v)  # noqa: E731
    plots = db.query(Plot).filter(Plot.farm_id == farm.id).order_by(Plot.name).all()
    plot_names = {p.id: p.name for p in plots}
    all_workers = workers.list_workers(db, access, org, active=None)
    records = workers.records_by_worker(db, org) if access.write else {}
    crews = db.query(TeamCrew).filter(TeamCrew.organization_id == org, TeamCrew.is_active.is_(True)).order_by(TeamCrew.name).all()
    services = db.query(LaborService).filter(LaborService.organization_id == org, LaborService.is_active.is_(True)).order_by(LaborService.name).all()
    day = day or today
    week_start = today - timedelta(days=today.weekday())

    def worker_row(w: TeamWorker) -> dict:
        row = workers.worker_dict(w, access)
        row["crew"] = w.crew.name if w.crew else None
        row["delete_block"] = workers.delete_block_reason(w.display_name, records.get(w.id, [])) if access.write else None
        if access.values:
            bal = balance(db, org, w.id)
            row.update(worked_open=bal.worked_open, advances_open=bal.advances_open, to_receive=bal.to_receive, debt=bal.debt)
        last = db.query(func.max(LaborEntry.work_date)).filter(LaborEntry.worker_id == w.id, LaborEntry.status != "cancelado").scalar()
        row["last_day"] = last.isoformat() if last else None
        return row

    def entry_row(e: LaborEntry) -> dict:
        return {
            "id": e.id, "date": e.work_date.isoformat(), "worker_id": e.worker_id, "name": e.worker.display_name if e.worker else "",
            "service": entries.entry_title(e),
            "kind": e.kind, "quantity": float(e.quantity), "unit_label": e.unit_label, "status": e.status,
            "unit_value": m(e.unit_value), "amount": m(e.amount),
            "plots": [plot_names.get(a.plot_id, "Geral da fazenda") for a in e.allocations],
            "method": e.allocation_method,
        }

    day_entries = (
        db.query(LaborEntry)
        .filter(LaborEntry.farm_id == farm.id, LaborEntry.work_date == day, LaborEntry.status != "cancelado", LaborEntry.kind != "ajuste_fixo")
        .order_by(LaborEntry.id)
        .all()
    )
    recent = (
        db.query(LaborEntry.work_date, func.count(LaborEntry.id), func.coalesce(func.sum(LaborEntry.amount), 0))
        .filter(LaborEntry.farm_id == farm.id, LaborEntry.status != "cancelado", LaborEntry.kind != "ajuste_fixo",
                LaborEntry.work_date >= today - timedelta(days=30))
        .group_by(LaborEntry.work_date)
        .order_by(LaborEntry.work_date.desc())
        .all()
    )
    week_cost = sum(float(t) for d, _, t in recent if d >= week_start)
    open_total = (
        db.query(func.coalesce(func.sum(LaborEntry.amount), 0))
        .filter(LaborEntry.farm_id == farm.id, LaborEntry.status == "apontado", LaborEntry.settlement_id.is_(None))
        .scalar()
    )
    open_since = (
        db.query(func.min(LaborEntry.work_date))
        .filter(LaborEntry.farm_id == farm.id, LaborEntry.status == "apontado", LaborEntry.settlement_id.is_(None))
        .scalar()
    )
    state = {
        "today": today.isoformat(), "day": day.isoformat(), "week_start": week_start.isoformat(),
        "farm": {"id": farm.id, "name": farm.name},
        "access": {k: getattr(access, k) for k in ("view", "write", "values", "personal", "advances", "settle", "pay", "delete")},
        "plots": [{"id": p.id, "name": p.name, "area": float(p.area_hectares or 0)} for p in plots],
        "services": [{"id": s.id, "name": s.name, "unit": s.unit, "unit_label": s.unit_label, "is_harvest": s.is_harvest} for s in services],
        "crews": [{"id": c.id, "name": c.name, "leader": c.leader_name} for c in crews],
        "workers": [worker_row(w) for w in all_workers],
        "kinds": {**entries.KINDS, entries.COMBINED: entries.COMBINED_LABEL, entries.EXTRA: "Serviço a mais"}, "worker_kinds": workers.WORKER_KINDS, "service_units": workers.SERVICE_UNITS,
        "methods": allocation.METHODS, "default_method": entries.default_method(db, org),
        "day_entries": [entry_row(e) for e in day_entries],
        "last_plots": _last_plots(db, farm.id),
        "recent_days": [{"date": d.isoformat(), "people": n, "total": m(t)} for d, n, t in recent],
        "summary": {
            "today_people": len({e.worker_id for e in day_entries}) if day == today else None,
            "week_cost": m(week_cost), "open_total": m(open_total),
            "open_since": open_since.isoformat() if open_since else None,
            "active_people": sum(1 for w in all_workers if w.is_active),
        },
    }
    state["contracts"] = contracts.contracts_state(db, access, farm.id)
    state["contract_units"] = {k: {"name": v[0], "one": v[1], "many": v[2]} for k, v in contracts.UNITS.items()}
    if access.values:
        rule = fixed_cost.rule_for(db, org, today)
        state["fixed_rule"] = {
            "criterion": rule.criterion, "divisor": rule.divisor,
            "valid_from": rule.valid_from.isoformat() if rule.valid_from else None,
            "business_days": fixed_cost.business_days(today.year, today.month), "criteria": fixed_cost.CRITERIA,
        }
        nxt = fixed_cost.next_rule(db, org, today)
        if nxt:
            state["fixed_rule"]["next"] = {"criterion": nxt.criterion, "divisor": nxt.divisor, "valid_from": nxt.valid_from.isoformat()}
        state["rates"] = [
            {"id": r.id, "service_id": r.service_id, "worker_id": r.worker_id, "plot_id": r.plot_id, "unit": r.unit,
             "amount": float(r.amount), "valid_from": r.valid_from.isoformat(),
             "valid_until": r.valid_until.isoformat() if r.valid_until else None}
            for r in rates.rate_history(db, organization_id=org, service_id=None, worker_id=None)
        ]
        state["advances"] = [
            {"id": a.id, "date": a.advance_date.isoformat(), "worker_id": a.worker_id, "amount": float(a.amount),
             "method": a.method, "over_balance": a.over_balance, "balance_before": float(a.balance_before), "status": a.status}
            for a in db.query(LaborAdvance).filter(LaborAdvance.farm_id == farm.id).order_by(LaborAdvance.advance_date.desc(), LaborAdvance.id.desc()).limit(200)
        ]
        paid_tx = {
            tx.id: (not finance_payables.settles_later(tx) or all(finance_payables.is_paid(i) for i in tx.installments)) and not tx.is_reversed
            for tx in db.query(FinanceTransaction).filter(FinanceTransaction.farm_id == farm.id, FinanceTransaction.source == FINANCE_SOURCE)
        }
        rows = db.query(LaborSettlement).filter(LaborSettlement.farm_id == farm.id).order_by(
            LaborSettlement.period_end.desc(), LaborSettlement.id.desc()).limit(60).all()
        doc_ids = {i.signing_document_id for r in rows for i in r.items if i.signing_document_id}
        # só conta como enviado o documento que ainda existe e tem quem assinar
        sent_docs = {d for (d,) in db.query(SigningExternalSigner.document_id).filter(
            SigningExternalSigner.document_id.in_(doc_ids)).distinct()} if doc_ids else set()
        state["settlements"] = [
            {"id": s.id, "start": s.period_start.isoformat(), "end": s.period_end.isoformat(), "status": s.status,
             "payment_when": s.payment_when, "due_date": s.due_date.isoformat() if s.due_date else None,
             "total": float(s.total_net), "people": len(s.items),
             "items": [{"worker_id": i.worker_id, "name": i.worker.display_name if i.worker else "", "days": float(i.days),
                        "worked": float(i.worked_amount), "adjust": float(i.fixed_adjustment),
                        "deducted": float(i.advances_deducted), "net": float(i.net_amount),
                        "paid": paid_tx.get(i.finance_transaction_id, True), "signing_document_id": i.signing_document_id if i.signing_document_id in sent_docs else None,
                        "phone": bool(i.worker and i.worker.phone), "email": bool(i.worker and i.worker.email)} for i in s.items]}
            for s in rows
        ]
        state["accounts"] = [
            {"id": a.id, "name": a.account_name}
            for a in db.query(FinanceAccount).filter(FinanceAccount.farm_id == farm.id).order_by(FinanceAccount.is_default.desc(), FinanceAccount.id)
        ]
    return state


@router.get("/equipe")
def team_page(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    access = TeamAccess.from_codes(permission_codes_for_user(db, user))
    farm = _farm(request, db, user)
    today = today_in_app_timezone()
    state = build_state(db, access, farm, today) if farm and access.view else None
    return templates.TemplateResponse(request, "team.html", _base_context(
        request, user, ensure_csrf_token(request), "team", _repo=_repository(db), title="Equipe e diárias",
        team_state=state,
    ), headers=PRIVATE)


@router.get("/equipe/dados")
def team_state(request: Request, dia: str | None = None, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    try:
        access, farm = _ctx(request, db, user)
        day = _day(dia) if dia else None
        return _json(build_state(db, access, farm, today_in_app_timezone(), day))
    except TeamPermissionError as exc:
        return _json({"ok": False, "error": str(exc)}, 403)
    except ValueError as exc:
        return _json({"ok": False, "error": str(exc)}, 400)


# ---------------------------------------------------------------- cadastros


@router.post("/equipe/pessoas")
async def save_worker(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, access, farm):
        data = workers.WorkerData(
            name=p.get("name", ""), nickname=p.get("nickname", ""), kind=p.get("kind", "diarista"),
            role_title=p.get("role_title", ""), crew_id=int(p["crew_id"]) if p.get("crew_id") else None,
            monthly_salary=_num(p.get("monthly_salary")), cpf=p.get("cpf", ""), phone=p.get("phone", ""),
            email=p.get("email", ""), pix_key=p.get("pix_key", ""), notes=p.get("notes", ""), farm_ids=(farm.id,),
        )
        w = workers.save_worker(db, access, farm.organization_id, data, int(p["id"]) if p.get("id") else None)
        return {"worker_id": w.id}
    return await _action(request, db, user, run)


@router.post("/equipe/pessoas/situacao")
async def worker_active(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, access, farm: (
        workers.set_active(db, access, farm.organization_id, int(p.get("id") or 0), bool(p.get("active"))) and None))


@router.post("/equipe/pessoas/excluir")
async def worker_delete(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, access, farm: {
        "name": workers.delete_worker(db, access, farm.organization_id, int(p.get("id") or 0))})


@router.post("/equipe/equipes")
async def save_crew(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, access, farm):
        c = workers.save_crew(db, access, farm.organization_id, p.get("name", ""), p.get("leader", ""), int(p["id"]) if p.get("id") else None)
        return {"crew_id": c.id}
    return await _action(request, db, user, run)


@router.post("/equipe/servicos")
async def save_service(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, access, farm):
        s = workers.save_service(db, access, farm.organization_id, p.get("name", ""), p.get("unit", "diaria"),
                                 p.get("unit_label", ""), bool(p.get("is_harvest")), int(p["id"]) if p.get("id") else None)
        return {"service_id": s.id}
    return await _action(request, db, user, run)


@router.post("/equipe/valores")
async def save_rate(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, access, farm):
        r = rates.set_rate(
            db, access, organization_id=farm.organization_id, unit=p.get("unit", "diaria"), amount=_num(p.get("amount"), 0),
            valid_from=_day(p.get("valid_from"), "a data de início"),
            service_id=int(p["service_id"]) if p.get("service_id") else None,
            worker_id=int(p["worker_id"]) if p.get("worker_id") else None,
            plot_id=int(p["plot_id"]) if p.get("plot_id") else None, user_id=user.id,
        )
        return {"rate_id": r.id}
    return await _action(request, db, user, run)


@router.post("/equipe/custo-fixo")
async def save_fixed_rule(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, access, farm):
        fixed_cost.set_rule(db, access, organization_id=farm.organization_id, criterion=p.get("criterion", ""),
                            valid_from=_day(p.get("valid_from"), "a data de início"), divisor=_num(p.get("divisor")), user_id=user.id,
                            today=today_in_app_timezone())
    return await _action(request, db, user, run)


@router.post("/equipe/custo-fixo/desfazer")
async def cancel_fixed_rule(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, access, farm):
        fixed_cost.cancel_scheduled(db, access, organization_id=farm.organization_id, today=today_in_app_timezone())
    return await _action(request, db, user, run)


# ---------------------------------------------------------------- apontamento


def _draft(p: dict, farm: Farm) -> entries.DayDraft:
    raw = p.get("plots") or []
    if isinstance(raw, dict):  # a tela manda {id: {...}}
        raw = list(raw.values())
    plots = {pl.get("id"): pl for pl in raw if isinstance(pl, dict)}
    targets = [
        allocation.Target(
            int(pid) if pid not in (None, "", "geral") else None,
            area=_num(pl.get("area"), 0), hours=_num(pl.get("hours"), 0), quantity=_num(pl.get("quantity"), 0),
        )
        for pid, pl in plots.items()
    ] or [allocation.Target(None)]
    manual = {(int(k) if k not in ("", "geral", "None") else None): _num(v, 0) for k, v in (p.get("manual") or {}).items()}
    people = [
        entries.Person(
            int(x["worker_id"]), x.get("kind") or "diaria", _num(x.get("quantity"), 1), _num(x.get("unit_value")),
            extras=[
                entries.Extra(str(e.get("what") or ""), int(e["service_id"]) if e.get("service_id") else None, _num(e.get("value")))
                for e in (x.get("extras") or []) if isinstance(e, dict)
            ],
        )
        for x in (p.get("people") or [])
    ]
    return entries.DayDraft(
        farm_id=farm.id, day=_day(p.get("day")), service_id=int(p["service_id"]) if p.get("service_id") else None,
        targets=targets, people=people, method=p.get("method") or None, manual=manual or None,
        contract_id=int(p["contract_id"]) if p.get("contract_id") else None, notes=p.get("notes", ""),
    )


@router.post("/equipe/apontar/previa")
async def day_preview(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, access, farm):
        pv = entries.preview_day(db, access, farm.organization_id, _draft(p, farm))
        return {"preview": pv.as_dict(access)}
    return await _action(request, db, user, run)


@router.post("/equipe/apontar")
async def day_confirm(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, access, farm):
        saved = entries.confirm_day(db, access, farm.organization_id, _draft(p, farm), user_id=user.id,
                                    expected_total=_num(p.get("expected_total")))
        return {"saved": len(saved)}
    return await _action(request, db, user, run)


@router.post("/equipe/apontamentos/cancelar")
async def entry_cancel(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, access, farm: (
        entries.cancel_entry(db, access, farm.organization_id, int(p.get("id") or 0)) and None))


# ---------------------------------------------------------------- vales


@router.post("/equipe/vales")
async def advance_create(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, access, farm):
        today = today_in_app_timezone()
        adv = advances.create_advance(
            db, access, organization_id=farm.organization_id, farm_id=farm.id, worker_id=int(p.get("worker_id") or 0),
            amount=_num(p.get("amount"), 0), day=_day(p.get("day") or today.isoformat()), today=today,
            method=p.get("method") or "PIX", account_id=int(p["account_id"]) if p.get("account_id") else None,
            confirm_over_balance=bool(p.get("confirm_over_balance")), notes=p.get("notes", ""), user_id=user.id,
        )
        return {"advance_id": adv.id, "over_balance": adv.over_balance}
    return await _action(request, db, user, run)


@router.post("/equipe/vales/cancelar")
async def advance_cancel(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, access, farm: (
        advances.cancel_advance(db, access, farm.organization_id, int(p.get("id") or 0)) and None))


# ---------------------------------------------------------------- acertos


def _deductions(p: dict) -> dict[int, float] | None:
    raw = p.get("deductions") or {}
    return {int(k): _num(v, 0) for k, v in raw.items()} or None


@router.post("/equipe/acertos/previa")
async def settlement_preview(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, access, farm):
        pv = settlements.preview(
            db, access, organization_id=farm.organization_id, farm_id=farm.id, start=_day(p.get("start"), "o início"),
            end=_day(p.get("end"), "o fim"), worker_ids=[int(x) for x in p.get("worker_ids") or []] or None,
            deductions=_deductions(p),
        )
        return {"preview": pv.as_dict(access)}
    return await _action(request, db, user, run)


@router.post("/equipe/acertos")
async def settlement_confirm(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, access, farm):
        s = settlements.confirm(
            db, access, organization_id=farm.organization_id, farm_id=farm.id, start=_day(p.get("start"), "o início"),
            end=_day(p.get("end"), "o fim"), today=today_in_app_timezone(), expected_total=_num(p.get("expected_total"), -1),
            payment_when=p.get("payment_when") or "due", due_date=_day(p["due_date"], "o vencimento") if p.get("due_date") else None,
            account_id=int(p["account_id"]) if p.get("account_id") else None,
            worker_ids=[int(x) for x in p.get("worker_ids") or []] or None, deductions=_deductions(p),
            notes=p.get("notes", ""), user_id=user.id,
        )
        return {"settlement_id": s.id}
    return await _action(request, db, user, run)


@router.post("/equipe/acertos/cancelar")
async def settlement_cancel(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, access, farm: (
        settlements.cancel(db, access, farm.organization_id, int(p.get("id") or 0)) and None))


@router.post("/equipe/acertos/pagar")
async def settlement_pay(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, access, farm):
        today = today_in_app_timezone()
        n = settlements.pay(
            db, access, organization_id=farm.organization_id, settlement_id=int(p.get("id") or 0),
            paid_on=_day(p.get("paid_on") or today.isoformat()), today=today,
            account_id=int(p["account_id"]) if p.get("account_id") else None,
            worker_ids=[int(x) for x in p.get("worker_ids") or []] or None,
        )
        return {"paid": n}
    return await _action(request, db, user, run)


# ---------------------------------------------------------------- recibos


@router.get("/equipe/acertos/{settlement_id}/recibo/{worker_id}")
def settlement_receipt(settlement_id: int, worker_id: int, request: Request, db: Session = Depends(get_db),
                       user: User = Depends(get_current_user_web)):
    from fastapi.responses import Response

    from app.services.team import receipts

    try:
        access, farm = _ctx(request, db, user)
        require(access, "values")
        s, item = receipts.find_item(db, farm.organization_id, settlement_id, worker_id)
        if s.farm_id != farm.id:
            raise ValueError("Acerto não encontrado nesta fazenda.")
        pdf = receipts.build_receipt_pdf(farm, s, item, db.get(TeamWorker, worker_id))
    except TeamPermissionError as exc:
        return _json({"ok": False, "error": str(exc)}, 403)
    except ValueError as exc:
        return _json({"ok": False, "error": str(exc)}, 404)
    return Response(pdf, media_type="application/pdf", headers={
        **PRIVATE, "Content-Disposition": f'inline; filename="recibo-{settlement_id}-{worker_id}.pdf"'})


@router.post("/equipe/acertos/assinatura")
async def settlement_sign(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    from app.services.entitlements import compute_entitlements
    from app.services.team import receipts
    from app.web.digital_documents import _public_base_url

    def run(p, access, farm):
        if not compute_entitlements(db, farm.organization_id, today_in_app_timezone()).module_allowed("plan.documents"):
            raise ValueError("Seu plano não inclui Assinatura de documentos. Baixe o recibo em PDF para assinar no papel.")
        channel = "whatsapp" if p.get("channel") == "whatsapp" else "email"
        return receipts.send_for_signature(
            db, access, user=user, farm=farm, settlement_id=int(p.get("id") or 0), worker_id=int(p.get("worker_id") or 0),
            channel=channel, base_url=_public_base_url(request),
        )
    return await _action(request, db, user, run, threaded=True)


@router.get("/equipe/exportar.{fmt}")
def team_export(fmt: str, request: Request, de: str | None = None, ate: str | None = None, db: Session = Depends(get_db),
                user: User = Depends(get_current_user_web)):
    from fastapi.responses import Response

    from app.services.team import export

    if fmt not in ("pdf", "xlsx"):
        return _json({"ok": False, "error": "Formato inválido."}, 404)
    try:
        access, farm = _ctx(request, db, user)
        today = today_in_app_timezone()
        start = _day(de, "a data inicial") if de else today.replace(day=1)
        end = _day(ate, "a data final") if ate else today
        data = export.collect(db, access, farm, start, end)
        content = export.build_pdf(data) if fmt == "pdf" else export.build_xlsx(data)
    except TeamPermissionError as exc:
        return _json({"ok": False, "error": str(exc)}, 403)
    except ValueError as exc:
        return _json({"ok": False, "error": str(exc)}, 400)
    media = "application/pdf" if fmt == "pdf" else "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    name = f"equipe-{start:%Y%m%d}-{end:%Y%m%d}.{fmt}"
    return Response(content, media_type=media, headers={**PRIVATE, "Content-Disposition": f'attachment; filename="{name}"'})


# ---------------------------------------------------------------- empreitas


def _contract_data(p: dict) -> contracts.ContractData:
    start = p.get("start_date")
    return contracts.ContractData(
        name=str(p.get("name") or ""), service_id=int(p["service_id"]) if p.get("service_id") else None,
        receiver=str(p.get("receiver") or ""),
        contractor_worker_id=int(p["contractor_worker_id"]) if p.get("contractor_worker_id") else None,
        worker_ids=[int(x) for x in (p.get("worker_ids") or []) if str(x).isdigit()],
        plot_ids=[int(x) for x in (p.get("plot_ids") or []) if str(x).isdigit()],
        pay_mode=str(p.get("pay_mode") or ""), unit=p.get("unit") or None,
        unit_price=_num(p.get("unit_price")), planned_quantity=_num(p.get("planned_quantity")),
        total_amount=_num(p.get("total_amount")), start_date=_day(start, "a data de início") if start else None,
        notes=str(p.get("notes") or ""),
    )


@router.post("/equipe/empreitas/previa")
async def contract_preview(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, access, farm):
        return {"preview": contracts.preview_contract(db, access, farm.organization_id, farm.id, _contract_data(p))}
    return await _action(request, db, user, run)


@router.post("/equipe/empreitas")
async def contract_save(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, access, farm):
        c = contracts.save_contract(db, access, farm.organization_id, farm.id, _contract_data(p),
                                    contract_id=int(p["id"]) if p.get("id") else None, user_id=user.id)
        return {"id": c.id}
    return await _action(request, db, user, run)


@router.post("/equipe/empreitas/situacao")
async def contract_status(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, access, farm):
        contracts.set_status(db, access, farm.organization_id, int(p.get("id") or 0), str(p.get("status") or ""))
    return await _action(request, db, user, run)


def _measure(db, user, p, access, farm, *, preview: bool):
    per = p.get("per_person") or {}
    return contracts.measure(
        db, access, farm.organization_id, farm.id, int(p.get("id") or 0), day=_day(p.get("day"), "a data da medição"),
        quantity=_num(p.get("quantity")), per_person={k: _num(v, 0) for k, v in per.items()} if isinstance(per, dict) else None,
        measured_by=str(p.get("measured_by") or ""), notes=str(p.get("notes") or ""),
        confirm_over=bool(p.get("confirm_over")), user_id=user.id, preview=preview,
    )


@router.post("/equipe/empreitas/medicao/previa")
async def measurement_preview(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, access, farm: {"preview": _measure(db, user, p, access, farm, preview=True)})


@router.post("/equipe/empreitas/medicao")
async def measurement_save(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return await _action(request, db, user, lambda p, access, farm: {"saved": _measure(db, user, p, access, farm, preview=False)})


@router.post("/equipe/empreitas/medicao/desfazer")
async def measurement_cancel(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    def run(p, access, farm):
        contracts.cancel_measurement(db, access, farm.organization_id, int(p.get("id") or 0))
    return await _action(request, db, user, run)
