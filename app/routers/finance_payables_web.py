"""Rotas web de Contas a pagar e receber (/gestao-financeira/contas)."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date
from typing import Any

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from starlette.concurrency import run_in_threadpool

from app.core.csrf import validate_csrf
from app.core.deps import get_csrf_token, get_current_user_web
from app.core.timezone import app_now, today_in_app_timezone
from app.db.session import get_db
from app.models import FinanceAccount, FinanceCreditCard, FinanceCustomBank, FinanceTransaction, Plot, User
from app.models.equipment_asset import EquipmentAsset
from app.models.purchased_input import PurchasedInput
from app.services import finance_payables as fp
from app.services.finance_payables_report import (
    MODELS,
    build_report,
    count_pdf_pages,
    report_pdf,
    report_preview,
    report_xlsx,
)
from app.services.finance_payables_state import build_payables_state
from app.services.finance_ready_accounts import ready_accounts

router = APIRouter(tags=["contas-web"])

BASE_URL = "/gestao-financeira/contas"
BANK_SHORT = {
    "000": "Dinheiro em caixa", "001": "Banco do Brasil", "237": "Bradesco", "341": "Itaú", "104": "Caixa", "033": "Santander",
    "756": "Sicoob", "748": "Sicredi", "077": "Inter", "260": "Nubank", "336": "C6 Bank", "422": "Safra",
}


def _web():
    from app.web import routes as web_routes

    return web_routes


def _state(db: Session, farm_id: int) -> dict[str, Any]:
    return build_payables_state(db, farm_id, _web()._finance_builtin_bank_codes())


def _day(raw: Any) -> date | None:
    try:
        return date.fromisoformat(str(raw or "").strip())
    except ValueError:
        return None


def _cents(raw: Any) -> float:
    """A tela manda valores em centavos, sem ponto nem vírgula: não há como ler errado."""
    text = str(raw or "").strip()
    digits = text.removeprefix("-")
    if not digits.isdecimal() or len(digits) > 16:
        raise ValueError("Confira o valor.")
    return int(text) / 100


def _int(raw: Any) -> int | None:
    try:
        return int(str(raw or "").strip())
    except ValueError:
        return None


class _Action:
    """Fazenda ativa e campos enviados por uma ação da tela."""

    def __init__(self, request: Request, db: Session, form: Any):
        web = _web()
        self.web, self.request, self.db, self.form = web, request, db, form
        self.repo = web._repository(db)
        self.scope = web._global_scope_context(request, self.repo)
        self.today = today_in_app_timezone()
        farm = self.scope.get("active_farm")
        if not farm:
            raise ValueError("Escolha uma fazenda no topo da página.")
        if str(form.get("farm_id") or "") != str(farm.id):
            raise ValueError("A fazenda ativa mudou em outra aba. Atualize a página e confira.")
        self.farm_id: int = farm.id

    def text(self, key: str, limit: int = 0) -> str:
        value = str(self.form.get(key) or "").strip()
        return value[:limit] if limit else value

    def flag(self, key: str) -> bool:
        return self.text(key) == "1"

    def ids(self, key: str) -> list[int]:
        found = [_int(v) for v in self.form.getlist(key)]
        if None in found:
            raise ValueError("Atualize a página e tente de novo.")
        return found  # type: ignore[return-value]


@contextmanager
def _guard(db: Session):
    try:
        yield
    except IntegrityError:
        db.rollback()
        raise ValueError("Outra pessoa mudou isto agora mesmo. Atualize a página e confira.") from None
    except Exception:
        db.rollback()
        raise


async def _run(request: Request, db: Session, action) -> JSONResponse:
    """Confere a sessão, executa e devolve os dados atualizados da tela."""
    form = await request.form()
    validate_csrf(request, str(form.get("csrf_token") or ""))

    def work() -> JSONResponse:
        try:
            with _guard(db):
                act = _Action(request, db, form)
                result = action(act)
                message, extra = result if isinstance(result, tuple) else (result, {})
                return JSONResponse({"ok": True, "message": message, "state": _state(db, act.farm_id), **extra})
        except ValueError as exc:
            return JSONResponse({"ok": False, "error": str(exc)}, status_code=422)

    return await run_in_threadpool(work)


# ---------------------------------------------------------------- página


def _boot(request: Request) -> dict[str, Any]:
    """Atalhos de outras telas: aba, atrasadas, um lançamento ou o cadastro já aberto."""
    q = request.query_params
    tab = {"payables": "out", "receivables": "in", "transactions": "lan", "cards": "cad", "accounts": "cad"}.get(
        q.get("finance_tab") or "", "out"
    )
    status = q.get("receivables_status" if tab == "in" else "payables_status") or ""
    boot: dict[str, Any] = {"tab": tab, "st": {"overdue": "late", "paid": "paid", "all": "all"}.get(status, "open")}
    target = _int(q.get("transaction_edit_id") or q.get("payables_transaction_id") or q.get("receivables_transaction_id"))
    if target:
        boot["tx"] = target
    if any((q.get(key) or "").strip() not in {"", "0"} for key in ("launch", "transaction_launch")):
        boot["new"] = "in" if tab == "in" or q.get("operation_type") == "receita" else "out"
    if (q.get("card_launch") or "").strip() not in {"", "0"}:
        boot.update(tab="cad", card=True)
    return boot


@router.get(BASE_URL)
def finance_payables_page(
    request: Request,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user_web),
    csrf_token: str = Depends(get_csrf_token),
):
    web = _web()
    repo = web._repository(db)
    scope = web._global_scope_context(request, repo)
    farm, season, data = scope.get("active_farm"), scope.get("active_season"), None
    if farm:
        today = today_in_app_timezone()
        web._roll_finance_recurrences(db, farm.id)
        plots = web._season_launch_plots(repo.list_plots(farm_ids=[farm.id]), scope)
        data = {
            **_state(db, farm.id),
            "today": today.isoformat(),
            "farm": farm.name,
            "farmId": farm.id,
            "season": season.name if season else "",
            "banks": [{"id": b["code"], "n": BANK_SHORT.get(b["code"], b["name"])} for b in web.FINANCE_BANK_OPTIONS]
            + [{"id": "x", "n": "Outro banco"}],
            "logos": {b["code"]: f"/static/{b['logo']}" for b in web.FINANCE_BANK_OPTIONS if b.get("logo")},
            "outc": web.FINANCE_TRANSACTION_EXPENSE_CATEGORIES,
            "inc": web.FINANCE_TRANSACTION_REVENUE_CATEGORIES,
            "oper": sorted(web.FINANCE_TRANSACTION_OPERATIONAL_EXPENSE_CATEGORIES),
            "issuers": web.FINANCE_CREDIT_CARD_ISSUER_OPTIONS,
            "brands": web.FINANCE_CREDIT_CARD_BRAND_OPTIONS,
            "plots": sorted(({"id": p.id, "n": p.name} for p in plots), key=lambda p: p["n"] or ""),
            "ready": ready_accounts(farm.location),
            "boot": _boot(request),
        }
    return web.templates.TemplateResponse(
        "finance_accounts.html",
        web._base_context(request, user, csrf_token, "finance_accounts", title="Contas a pagar e receber", _repo=repo, cp_data=data),
    )


@router.get(BASE_URL + "/lancamentos/{transaction_id}/origem")
def finance_entry_origin(
    request: Request, transaction_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)
):
    del user
    web = _web()
    farm = web._global_scope_context(request, web._repository(db)).get("active_farm")
    tx = db.get(FinanceTransaction, transaction_id)
    if not farm or not tx or tx.farm_id != farm.id:
        web._flash(request, "error", "Lançamento não encontrado nesta fazenda.")
        return web._redirect(BASE_URL)
    url = web._finance_transaction_origin_edit_url(tx)
    if not url:
        web._flash(request, "error", "Não achamos o cadastro que gerou este lançamento. Ele pode ter sido excluído.")
    return web._redirect(url or f"{BASE_URL}?payables_transaction_id={tx.id}")


# ---------------------------------------------------------------- lançamentos


def _entry_data(act: _Action) -> fp.EntryData:
    plot_id = _int(act.text("plot_id"))
    if plot_id:
        plot = act.db.query(Plot).filter(Plot.id == plot_id, Plot.farm_id == act.farm_id).first()
        current = _int(act.text("id"))
        kept = current and fp.get_entry(act.db, act.farm_id, current).plot_id == plot_id
        if not plot or not (kept or act.web._plot_allowed_for_season_launch(plot, act.scope)):
            raise ValueError("Escolha um setor da safra ativa.")
    uploads = [u for u in act.form.getlist("attachments") if getattr(u, "filename", None)]
    return fp.EntryData(
        kind=act.text("kind"),
        title=act.text("title"),
        amount=_cents(act.text("amount")),
        category=act.text("category"),
        when=act.text("when"),
        launch_date=_day(act.text("date")),
        first_date=_day(act.text("first")),
        plan=act.text("plan") or "one",
        times=_int(act.text("times")) or 1,
        yearly=act.flag("yearly"),
        limited=act.flag("limited"),
        account_id=_int(act.text("account_id")),
        card_id=_int(act.text("card_id")),
        method=act.text("method"),
        counterparty=act.text("counterparty"),
        document=act.text("document"),
        notes=act.text("notes"),
        plot_id=plot_id or None,
        attachments=act.web._read_attachments(uploads),
    )


@router.post(BASE_URL + "/lancamentos/salvar")
async def save_entry_action(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    del user

    def action(act: _Action):
        web, season = act.web, act.scope.get("active_season")
        data = _entry_data(act)
        options = {
            "categories": web._finance_transaction_category_options("receita" if data.kind == "in" else "despesa"),
            "operational": {fp.category_label(c) for c in web.FINANCE_TRANSACTION_OPERATIONAL_EXPENSE_CATEGORIES},
            "season_id": season.id if season else None,
            "today": act.today,
        }
        current = _int(act.text("id"))
        if current:
            tx = fp.update_entry(db, act.farm_id, current, data, remove_attachments=act.ids("remove_attachment"), **options)
        else:
            tx = fp.create_entry(db, act.farm_id, data, **options)
        return "Alteração salva." if current else "Lançado.", {"id": tx.id}

    return await _run(request, db, action)


@router.post(BASE_URL + "/lancamentos/{transaction_id}/excluir")
async def delete_entry_action(
    request: Request, transaction_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)
):
    del user

    def action(act: _Action):
        fp.delete_entry(db, act.farm_id, transaction_id, aware=act.flag("aware"))
        return "Lançamento excluído."

    return await _run(request, db, action)


@router.post(BASE_URL + "/lancamentos/{transaction_id}/recorrencia")
async def recurrence_action(
    request: Request, transaction_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)
):
    del user

    def action(act: _Action):
        kind, row = act.text("action"), _int(act.text("row_id")) or 0
        if kind == "recv":
            fp.change_amount(db, act.farm_id, transaction_id, row, _cents(act.text("amount")), only_this=act.flag("only_this"))
            return "Valor atualizado. Os já pagos não mudaram."
        if kind == "recx":
            fp.end_recurrence(db, act.farm_id, transaction_id, row, act.today)
            return "Recorrência encerrada."
        if kind == "recr":
            fp.resume_recurrence(db, act.farm_id, transaction_id, act.today)
            return "Recorrência retomada."
        raise ValueError("Atualize a página e tente de novo.")

    return await _run(request, db, action)


# ---------------------------------------------------------------- pagar e desfazer


@router.post(BASE_URL + "/pagar")
async def pay_action(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    del user

    def action(act: _Action):
        rows = fp.pay(
            db, act.farm_id, act.ids("row_id"), paid_on=_day(act.text("date")), account_id=_int(act.text("account_id")),
            amount=_cents(act.text("amount")), expected=_cents(act.text("expected")), reason=act.text("reason"),
            notes=act.text("notes"), today=act.today,
        )
        word = "Recebimento registrado" if fp.is_income(rows[0].transaction) else "Pagamento registrado"
        return f"{word}. Saldo e Extrato atualizados."

    return await _run(request, db, action)


@router.post(BASE_URL + "/desfazer")
async def undo_action(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    del user

    def action(act: _Action):
        fp.undo(db, act.farm_id, _int(act.text("row_id")) or 0)
        return "Desfeito. Voltou para em aberto."

    return await _run(request, db, action)


@router.post(BASE_URL + "/faturas/desfazer")
async def undo_invoice_action(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    del user

    def action(act: _Action):
        fp.undo_invoice(db, act.farm_id, _int(act.text("card_id")) or 0, _day(act.text("due")))
        return "Pagamento desfeito. Saldo e Extrato atualizados."

    return await _run(request, db, action)


# ---------------------------------------------------------------- contas bancárias e cartões


def _own(act: _Action, model: Any, item_id: int) -> Any:
    item = act.db.query(model).filter(model.id == item_id, model.farm_id == act.farm_id).first()
    if not item:
        raise ValueError("Não encontrado nesta fazenda. Atualize a página.")
    return item


def _siblings(act: _Action, model: Any) -> list[Any]:
    return act.db.query(model).filter(model.farm_id == act.farm_id).order_by(model.display_order, model.id).all()


@router.post(BASE_URL + "/bancos/salvar")
async def save_account_action(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    del user

    def action(act: _Action):
        web, code = act.web, act.text("bank")
        day = _day(act.text("date"))
        if not day or day > act.today:
            raise ValueError("Escolha o dia do saldo inicial, até hoje.")
        account = _own(act, FinanceAccount, _int(act.text("id")) or 0) if act.text("id") else None
        payload = web._finance_accounts_parse_form(
            act.text("name", 180), day.isoformat(), str(_cents(act.text("amount"))), "__other__" if code == "x" else code, "",
            act.text("bank_code", 12), act.text("bank_name", 180), act.text("branch", 30), act.text("number", 60), act.flag("default"), act.repo,
        )
        web._validate_finance_account_uniqueness(
            act.repo, farm_id=act.farm_id, branch_number=payload["branch_number"], account_number=payload["account_number"],
            ignore_id=account.id if account else None,
        )
        custom = payload.pop("custom_bank")
        if isinstance(custom, dict):
            custom = FinanceCustomBank(**custom, created_at=app_now())
            db.add(custom)
            db.flush()
        others = [a for a in _siblings(act, FinanceAccount) if account is None or a.id != account.id]
        wanted = payload.pop("is_default") or not others
        old_bank = account.custom_bank_id if account else None
        if account is None:
            account = FinanceAccount(
                farm_id=act.farm_id, created_at=app_now(), is_default=False,
                display_order=max((int(a.display_order or 0) for a in others), default=-1) + 1,
            )
            db.add(account)
        for key, value in payload.items():
            setattr(account, key, value)
        account.custom_bank_id = custom.id if custom else None
        if wanted:
            for other in others:
                other.is_default = False
            account.is_default = True
        db.commit()
        if old_bank and old_bank != account.custom_bank_id:
            web._cleanup_custom_bank_if_unused(act.repo, old_bank)
        return "Conta salva.", {"id": account.id}

    return await _run(request, db, action)


@router.post(BASE_URL + "/bancos/{account_id}/excluir")
async def delete_account_action(
    request: Request, account_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)
):
    del user

    def action(act: _Action):
        account = _own(act, FinanceAccount, account_id)
        linked = act.repo.count_finance_transactions_for_account(account.id) or any(
            db.query(model.id).filter(model.finance_account_id == account.id).first() for model in (PurchasedInput, EquipmentAsset)
        )
        if linked or db.query(FinanceCreditCard.id).filter(FinanceCreditCard.payment_account_id == account.id).first():
            raise ValueError("Não dá para excluir: a conta tem lançamentos ou cartão.")
        if account.is_default and len(_siblings(act, FinanceAccount)) > 1:
            raise ValueError("Escolha outra conta principal antes.")
        bank = account.custom_bank_id
        db.delete(account)
        db.commit()
        act.web._cleanup_custom_bank_if_unused(act.repo, bank)
        return "Conta excluída."

    return await _run(request, db, action)


@router.post(BASE_URL + "/cartoes/salvar")
async def save_card_action(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    del user

    def action(act: _Action):
        card = _own(act, FinanceCreditCard, _int(act.text("id")) or 0) if act.text("id") else None
        payload = act.web._finance_credit_cards_parse_form(
            repo=act.repo, active_farm=act.scope["active_farm"], card_name=act.text("name", 180), issuer=act.text("issuer"),
            brand=act.text("brand"), closing_day=act.text("close"), due_day=act.text("due"),
            credit_limit=str(_cents(act.text("limit"))), payment_account_id=act.text("account_id"),
            is_default=act.flag("default"), is_active=act.flag("active"), notes=act.text("notes", 240),
        )
        if payload["is_default"] and not payload["is_active"]:
            raise ValueError("O cartão principal precisa estar ativo.")
        others = [c for c in _siblings(act, FinanceCreditCard) if card is None or c.id != card.id]
        if card is None:
            card = FinanceCreditCard(
                farm_id=act.farm_id, created_at=app_now(), display_order=max((int(c.display_order or 0) for c in others), default=-1) + 1
            )
            db.add(card)
        for key, value in payload.items():
            setattr(card, key, value)
        if card.is_default:
            for other in others:
                other.is_default = False
        db.commit()
        return "Cartão salvo.", {"id": card.id}

    return await _run(request, db, action)


@router.post(BASE_URL + "/cartoes/{card_id}/excluir")
async def delete_card_action(
    request: Request, card_id: int, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)
):
    del user

    def action(act: _Action):
        card = _own(act, FinanceCreditCard, card_id)
        if any(db.query(model.id).filter(model.credit_card_id == card.id).first() for model in (FinanceTransaction, PurchasedInput, EquipmentAsset)):
            raise ValueError("Não dá para excluir: o cartão tem compras. Você pode desativar.")
        db.delete(card)
        db.commit()
        return "Cartão excluído."

    return await _run(request, db, action)


@router.post(BASE_URL + "/cadastros/ajustar")
async def adjust_registry_action(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    """Subir na lista, tornar principal, ativar ou desativar."""
    del user

    def action(act: _Action):
        model = FinanceCreditCard if act.text("list") == "cards" else FinanceAccount
        item, kind = _own(act, model, _int(act.text("id")) or 0), act.text("action")
        items = _siblings(act, model)
        if kind == "up":
            at = items.index(item)
            if at:
                items.insert(at - 1, items.pop(at))
            for order, other in enumerate(items):
                other.display_order = order
            message = "Ordem salva."
        elif kind == "default":
            if model is FinanceCreditCard and not item.is_active:
                raise ValueError("O cartão principal precisa estar ativo.")
            for other in items:
                other.is_default = other is item
            message = f"{item.card_name if model is FinanceCreditCard else item.account_name} agora é o principal."
        elif kind in {"on", "off"} and model is FinanceCreditCard:
            if kind == "off" and item.is_default:
                raise ValueError("Escolha outro cartão principal antes.")
            item.is_active = kind == "on"
            message = "Cartão ativado." if item.is_active else "Cartão desativado. As faturas continuam."
        else:
            raise ValueError("Atualize a página e tente de novo.")
        db.commit()
        return message

    return await _run(request, db, action)


# ---------------------------------------------------------------- relatórios


def _report(request: Request, db: Session, user: User):
    web = _web()
    scope = web._global_scope_context(request, web._repository(db))
    farm, season = scope.get("active_farm"), scope.get("active_season")
    if not farm:
        raise ValueError("Escolha uma fazenda no topo da página.")
    now, by = app_now(), user.display_name or user.name or user.email
    doc = build_report(
        _state(db, farm.id), dict(request.query_params), farm_name=farm.name, season_name=season.name if season else "",
        today=today_in_app_timezone(), issued_at=now, issued_by=by,
    )
    return doc, now, by


@router.get(BASE_URL + "/relatorio/previa")
def report_preview_action(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    try:
        doc, now, by = _report(request, db, user)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)})
    pages = count_pdf_pages(report_pdf(doc, issued_at=now, issued_by=by))
    return JSONResponse(report_preview(doc, pages), headers={"Cache-Control": "no-store"})


def _report_file(request: Request, db: Session, user: User, kind: str):
    try:
        doc, now, by = _report(request, db, user)
    except ValueError as exc:
        web = _web()
        web._flash(request, "error", str(exc))
        return web._redirect(BASE_URL)
    if kind == "pdf":
        content, media, disposition = report_pdf(doc, issued_at=now, issued_by=by), "application/pdf", "inline"
    else:
        content, disposition = report_xlsx(doc), "attachment"
        media = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    name = f"{MODELS[doc['model']][0]}-{now:%Y-%m-%d}.{kind}"
    return Response(
        content=content, media_type=media,
        headers={"Content-Disposition": f'{disposition}; filename="{name}"', "Cache-Control": "no-store"},
    )


@router.get(BASE_URL + "/relatorio.pdf")
def report_pdf_action(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return _report_file(request, db, user, "pdf")


@router.get(BASE_URL + "/relatorio.xlsx")
def report_xlsx_action(request: Request, db: Session = Depends(get_db), user: User = Depends(get_current_user_web)):
    return _report_file(request, db, user, "xlsx")
