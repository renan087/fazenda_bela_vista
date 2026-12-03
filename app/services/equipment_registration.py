"""Cadastro de máquinas e bens em 4 etapas (Nota · Bens · Pagamento · Conferir).

Uma nota pode ter vários bens: cada um vira um EquipmentAsset com seus planos preventivos, e o
pagamento da nota vira um lançamento no Financeiro ligado a todos eles (financiamento com entrada
separada e parcelas com juros). Nada é gravado sem passar pelo "Confirmar cadastro".
"""

from __future__ import annotations

from datetime import date, timedelta

from app.core.timezone import app_now, today_in_app_timezone
from app.models.equipment_asset import EquipmentAsset
from app.models.equipment_maintenance_plan import EquipmentMaintenancePlan
from app.models.finance_transaction import FinanceTransaction
from app.services import equipment_portfolio as _ep
from app.services import inputs_hub as _ih
from app.services.forms import _build_installments, _replace_installments

MODES = {"vista", "parc", "cartao", "fin", "nenhum"}
MAX_INSTALLMENTS = 360
CODE_PREFIX = {"maq": "TR", "impl": "IM", "vei": "VE", "equip": "EQ", "irr": "IR", "inst": "BF"}


def _num(value) -> float | None:
    if value in (None, ""):
        return None
    text = str(value).strip().replace("R$", "").replace("\xa0", "").replace(" ", "")
    if "," in text:
        text = text.replace(".", "").replace(",", ".")
    try:
        return float(text)
    except ValueError:
        raise ValueError("Confira os valores informados.") from None


def _int(value, *, field: str, low: int = 1, high: int = MAX_INSTALLMENTS) -> int:
    try:
        number = int(str(value).strip())
    except (TypeError, ValueError):
        raise ValueError(f"Informe {field}.") from None
    if not low <= number <= high:
        raise ValueError(f"{field.capitalize()} deve ficar entre {low} e {high}.")
    return number


def _date(value, field: str) -> date:
    try:
        return date.fromisoformat(str(value))
    except (TypeError, ValueError):
        raise ValueError(f"Informe {field}.") from None


def monthly_payment(principal: float, annual_rate_pct: float, months: int) -> float:
    """Parcela fixa (Price) a partir da taxa anual efetiva."""
    if months <= 0:
        return 0.0
    if not annual_rate_pct:
        return round(principal / months, 2)
    rate = (1 + annual_rate_pct / 100) ** (1 / 12) - 1
    return round(principal * rate / (1 - (1 + rate) ** -months), 2)


def next_codes(assets) -> dict[str, int]:
    """Próximo número de código interno por tipo (TR-03, IM-05...)."""
    used: dict[str, int] = {}
    for asset in assets:
        code = (asset.asset_code or "").upper()
        prefix, _, number = code.partition("-")
        if prefix and number.isdigit():
            used[prefix] = max(used.get(prefix, 0), int(number))
    return {kind: used.get(prefix, 0) + 1 for kind, prefix in CODE_PREFIX.items()}


def _clean(value, size: int) -> str | None:
    text = " ".join(str(value or "").split())[:size]
    return text or None


def validate_assets(raw_assets: list, profiles: dict) -> list[dict]:
    assets = []
    for index, raw in enumerate(raw_assets or [], start=1):
        if not isinstance(raw, dict):
            continue
        name = _clean(raw.get("name"), 180)
        if not name:
            raise ValueError(f"Dê um nome ao bem {index}.")
        category = raw.get("category")
        profile = profiles.get(category)
        if not profile:
            raise ValueError(f"Escolha o tipo de “{name}”.")
        subtypes = {item.get("value") for item in profile.get("subtypes", [])}
        subtype = raw.get("subtype") if raw.get("subtype") in subtypes else None
        value = _num(raw.get("value"))
        if value is None or value < 0:
            raise ValueError(f"Informe o valor de “{name}”.")
        year = raw.get("year")
        year = int(year) if str(year or "").isdigit() and 1950 <= int(year) <= today_in_app_timezone().year + 1 else None
        life = int(raw.get("life")) if str(raw.get("life") or "").isdigit() and 1 <= int(raw.get("life")) <= 80 else _ep.default_life_years(category, subtype)
        residual = _num(raw.get("residual"))
        if residual is not None and residual > value:
            raise ValueError(f"O valor residual de “{name}” não pode passar do valor do bem.")
        plans = []
        for plan in raw.get("plans") or []:
            if not isinstance(plan, dict) or not plan.get("on"):
                continue
            days = plan.get("interval_days")
            hours = plan.get("interval_hours")
            description = _clean(plan.get("description"), 220)
            if description and (days or hours):
                plans.append({"description": description,
                              "interval_days": int(days) if str(days or "").isdigit() else None,
                              "interval_hours": float(hours) if hours not in (None, "") else None})
        assets.append({
            "name": name, "category": category, "subtype": subtype, "kind": raw.get("kind") or "",
            "manufacturer": _clean(raw.get("manufacturer"), 180), "brand_model": _clean(raw.get("brand_model"), 180),
            "manufacture_year": year, "serial_number": _clean(raw.get("serial"), 120), "plate": _clean(raw.get("plate"), 20),
            "asset_code": _clean(raw.get("code"), 120), "initial_meter": _num(raw.get("meter")),
            "useful_life_years": life, "residual_value": residual, "value": round(value, 2),
            "towed_by": raw.get("towed_by"), "plans": plans,
            "uses_fuel": bool(raw.get("uses_fuel")) if isinstance(raw.get("uses_fuel"), bool) else _ih.default_uses_fuel(category, subtype),
        })
    if not assets:
        raise ValueError("Marque pelo menos um item da nota como máquina ou bem, ou cadastre um bem à mão.")
    return assets


def payment_lock(db, asset) -> str | None:
    """Motivo para não trocar o pagamento pela ficha do bem (ou None quando pode trocar)."""
    from app.models.finance_transaction_installment import FinanceTransactionInstallment

    if not asset.finance_transaction_id:
        return None
    shared = db.query(EquipmentAsset).filter(EquipmentAsset.finance_transaction_id == asset.finance_transaction_id,
                                             EquipmentAsset.id != asset.id).count()
    if shared:
        return "Esta compra inclui outros bens da mesma nota. Para mudar o pagamento, altere o lançamento no Financeiro."
    paid = db.query(FinanceTransactionInstallment).filter(
        FinanceTransactionInstallment.finance_transaction_id == asset.finance_transaction_id,
        FinanceTransactionInstallment.status == "pago").count()
    if paid:
        return "Esta compra já tem parcelas pagas. Para mudar o pagamento, altere o lançamento no Financeiro."
    return None


def apply_payment(repo, db, *, farm, payment: dict, total: float, purchase_date: date, label: str, description: str,
                  category: str, main_tx: FinanceTransaction | None = None, down_tx: FinanceTransaction | None = None) -> dict:
    """Cria (ou atualiza, na edição) o lançamento da compra e a entrada do financiamento.

    Na edição o lançamento principal é reaproveitado, nunca apagado: no Financeiro, apagar o
    lançamento apagaria junto os bens ligados a ele.
    """
    mode = payment.get("mode") or "vista"
    if mode not in MODES:
        raise ValueError("Escolha como foi pago.")
    account = credit_card = None
    if mode in {"vista", "parc", "fin"} and payment.get("account_id"):
        account = repo.get_finance_account(int(payment["account_id"]))
        if not account or account.farm_id != farm.id:
            raise ValueError("Escolha uma conta desta fazenda.")
    if mode in {"parc", "fin"} and not account:
        raise ValueError("Escolha a conta que paga as parcelas.")
    if mode == "vista" and not account and main_tx is not None:
        raise ValueError("Escolha a conta que pagou. Para tirar a compra do Financeiro, exclua o lançamento por lá.")
    if mode == "cartao":
        card_id = payment.get("card_id")
        credit_card = repo.get_finance_credit_card(int(card_id)) if str(card_id or "").isdigit() else None
        if not credit_card or credit_card.farm_id != farm.id:
            raise ValueError("Escolha o cartão de crédito.")
        # O Financeiro exige uma conta: a que paga a fatura do cartão, ou a conta padrão da fazenda.
        if credit_card.payment_account_id:
            account = repo.get_finance_account(credit_card.payment_account_id)
        if account is None:
            farm_accounts = repo.list_finance_accounts(farm_id=farm.id)
            account = next((a for a in farm_accounts if a.is_default), None) or (farm_accounts[0] if farm_accounts else None)
        if account is None:
            raise ValueError("Cadastre ou vincule uma conta bancária ao cartão antes de lançar a compra no cartão.")

    def put_tx(tx, amount, *, condition, count=1, first_due=None, method=None, card=None, acc=None, product=label):
        if tx is None:
            tx = FinanceTransaction(farm_id=farm.id, operation_type="despesa", source="Patrimônio", created_at=app_now())
            db.add(tx)
        tx.finance_account_id = acc.id if acc else None
        tx.credit_card_id = card.id if card else None
        tx.launch_date = purchase_date
        tx.amount = round(amount, 2)
        tx.category = category
        tx.product_service = product[:180]
        tx.description = description
        tx.payment_condition = condition
        tx.payment_method = method
        tx.installment_count = count
        tx.installment_frequency = "mensal" if condition == "a_prazo" else None
        tx.first_installment_date = first_due
        db.flush()
        _replace_installments(repo, tx, _build_installments(
            amount=round(amount, 2), payment_condition=condition, payment_method=method, credit_card=card,
            reference_date=purchase_date, installment_count=count, installment_frequency="mensal", first_installment_date=first_due,
        ), commit=False)
        return tx

    fin_meta = {"financing_bank": None, "financing_line": None, "interest_rate": None, "down_payment": None}
    new_down = None
    if mode == "vista" and account and total:
        main_tx = put_tx(main_tx, total, condition="a_vista", method=_clean(payment.get("method"), 80), acc=account)
    elif mode == "parc":
        count = _int(payment.get("count"), field="o número de parcelas")
        first_due = _date(payment.get("first_due"), "o primeiro vencimento")
        main_tx = put_tx(main_tx, total, condition="a_prazo" if count > 1 else "a_vista", count=count, first_due=first_due if count > 1 else None,
                         method=_clean(payment.get("method"), 80) or "Boleto", acc=account)
    elif mode == "cartao":
        count = _int(payment.get("count"), field="o número de parcelas no cartão")
        main_tx = put_tx(main_tx, total, condition="a_prazo" if count > 1 else "a_vista", count=count, method="Cartão de crédito",
                         card=credit_card, acc=account)
    elif mode == "fin":
        count = _int(payment.get("count"), field="o número de parcelas do financiamento")
        first_due = _date(payment.get("first_due"), "a data da 1ª parcela")
        rate = _num(payment.get("rate")) or 0.0
        if not 0 <= rate <= 100:
            raise ValueError("Confira a taxa de juros.")
        down = _num(payment.get("down")) or 0.0
        if down < 0 or down >= total:
            raise ValueError("A entrada precisa ser menor que o valor dos bens.")
        if down:
            new_down = put_tx(down_tx, down, condition="a_vista", method=_clean(payment.get("method"), 80), acc=account,
                              product=f"Entrada · {label}"[:220])
        parcel = monthly_payment(total - down, rate, count)
        main_tx = put_tx(main_tx, parcel * count, condition="a_prazo", count=count, first_due=first_due, method="Financiamento",
                         acc=account, product=f"Financiamento · {label}"[:220])
        fin_meta = {"financing_bank": _clean(payment.get("bank"), 120), "financing_line": _clean(payment.get("line"), 120),
                    "interest_rate": rate, "down_payment": down or None}
    if down_tx is not None and new_down is None:
        db.delete(down_tx)  # a entrada não tem bens ligados: pode sair
    return {"main_tx": main_tx, "down_tx": new_down, "account": account, "card": credit_card, "fin_meta": fin_meta}


def register_assets(repo, db, *, farm, payload: dict, profiles: dict, finance_category) -> list[EquipmentAsset]:
    """Grava bens, planos e Financeiro numa só transação. Devolve os bens criados (ainda sem anexos)."""
    note = payload.get("note") or {}
    payment = payload.get("payment") or {}
    assets_data = validate_assets(payload.get("assets"), profiles)
    today = today_in_app_timezone()
    purchase_date = _date(note.get("date") or today.isoformat(), "a data da compra")
    if purchase_date > today:
        raise ValueError("A data da compra não pode ser no futuro.")
    total = round(sum(a["value"] for a in assets_data), 2)
    access_key = "".join(ch for ch in str(note.get("access_key") or "") if ch.isdigit())[:44] or None
    supplier = _clean(note.get("supplier"), 160)
    invoice = _clean(note.get("invoice"), 40)

    # --- Financeiro
    names = ", ".join(a["name"] for a in assets_data)
    description = " · ".join(p for p in (f"Nota fiscal {invoice}" if invoice else None, supplier) if p)
    pay = apply_payment(repo, db, farm=farm, payment=payment, total=total, purchase_date=purchase_date,
                        label=f"Aquisição de {names}"[:220], description=description,
                        category=finance_category(assets_data[0]["category"]))
    main_tx, account, credit_card, fin_meta = pay["main_tx"], pay["account"], pay["card"], pay["fin_meta"]

    # --- Bens e planos
    created: list[EquipmentAsset] = []
    for data in assets_data:
        asset = EquipmentAsset(
            farm_id=farm.id, name=data["name"], category=data["category"], subtype=data["subtype"],
            manufacturer=data["manufacturer"], brand_model=data["brand_model"], manufacture_year=data["manufacture_year"],
            asset_code=data["asset_code"], serial_number=data["serial_number"], plate=data["plate"],
            acquisition_date=purchase_date, acquisition_value=data["value"], status="ativo",
            useful_life_years=data["useful_life_years"], residual_value=data["residual_value"], initial_meter=data["initial_meter"],
            uses_fuel=data["uses_fuel"],
            source_access_key=access_key, notes=description or None, supplier_name=supplier, invoice_number=invoice,
            down_payment_transaction_id=pay["down_tx"].id if pay["down_tx"] else None,
            finance_account_id=account.id if account else None, credit_card_id=credit_card.id if credit_card else None,
            finance_transaction_id=main_tx.id if main_tx else None,
            payment_condition="a_prazo" if main_tx is not None and main_tx.payment_condition == "a_prazo" else "a_vista",
            payment_method=main_tx.payment_method if main_tx else None,
            installment_count=main_tx.installment_count if main_tx else 1,
            installment_frequency=main_tx.installment_frequency if main_tx else None,
            first_installment_date=main_tx.first_installment_date if main_tx else None,
            **{k: v for k, v in fin_meta.items() if v is not None},
        )
        db.add(asset)
        db.flush()
        for plan in data["plans"]:
            meter = data["initial_meter"] or 0
            db.add(EquipmentMaintenancePlan(
                asset_id=asset.id, maintenance_type="preventiva", description=plan["description"],
                interval_days=plan["interval_days"], interval_hours=plan["interval_hours"],
                next_due_date=purchase_date + timedelta(days=plan["interval_days"]) if plan["interval_days"] else None,
                next_due_hours=meter + plan["interval_hours"] if plan["interval_hours"] else None, is_active=True,
            ))
        created.append(asset)
    # Implemento puxado por: um bem existente (id) ou outro bem desta mesma nota ("novo:2")
    existing_ids = {a.id for a in repo.list_equipment_assets(farm_id=farm.id)}
    for data, asset in zip(assets_data, created):
        ref = str(data.get("towed_by") or "")
        if ref.startswith("novo:") and ref[5:].isdigit() and int(ref[5:]) < len(created):
            asset.towed_by_asset_id = created[int(ref[5:])].id
        elif ref.isdigit() and int(ref) in existing_ids:
            asset.towed_by_asset_id = int(ref)
    return created


def delete_plan(db, asset) -> dict:
    """O que sai ao excluir o bem (para a confirmação) e se a exclusão é permitida."""
    from app.models.equipment_fueling import EquipmentFueling
    from app.models.equipment_maintenance import EquipmentMaintenance
    from app.models.finance_transaction_installment import FinanceTransactionInstallment

    tx = db.get(FinanceTransaction, asset.finance_transaction_id) if asset.finance_transaction_id else None
    others = db.query(EquipmentAsset).filter(EquipmentAsset.finance_transaction_id == asset.finance_transaction_id,
                                             EquipmentAsset.id != asset.id).all() if tx else []
    paid = db.query(FinanceTransactionInstallment).filter(
        FinanceTransactionInstallment.finance_transaction_id == tx.id, FinanceTransactionInstallment.status == "pago").count() if tx else 0
    block = None
    if paid:
        block = "Esta compra já tem parcelas pagas no Financeiro. Estorne os pagamentos lá antes de excluir o bem."
    items = []
    fuel = db.query(EquipmentFueling).filter(EquipmentFueling.asset_id == asset.id).count()
    maint = db.query(EquipmentMaintenance).filter(EquipmentMaintenance.asset_id == asset.id).count()
    plans = len(asset.maintenance_plans or [])
    docs = len(asset.documents or []) + len(asset.attachments or [])
    if tx is not None and not others:
        items.append(f"O lançamento da compra no Financeiro ({_brl(tx.amount)})")
    elif tx is not None:
        remaining = sum(float(o.acquisition_value or 0) for o in others)
        items.append(f"A compra no Financeiro passa a valer {_brl(remaining)} (os outros bens da nota continuam)")
    for count, one, many in ((fuel, "abastecimento", "abastecimentos"), (maint, "manutenção", "manutenções"),
                             (plans, "plano preventivo", "planos preventivos"), (docs, "documento ou anexo", "documentos e anexos")):
        if count:
            items.append(f"{count} {one if count == 1 else many}")
    return {"block": block, "items": items, "tx": tx, "others": others}


def _brl(value) -> str:
    text = f"{float(value or 0):,.2f}".replace(",", "§").replace(".", ",").replace("§", ".")
    return f"R$ {text}"


def delete_asset(repo, db, asset) -> None:
    """Exclui o bem cadastrado por engano sem levar junto os outros bens da mesma nota."""
    plan = delete_plan(db, asset)
    if plan["block"]:
        raise ValueError(plan["block"])
    tx, others = plan["tx"], plan["others"]
    down = db.get(FinanceTransaction, asset.down_payment_transaction_id) if asset.down_payment_transaction_id else None
    sale = db.get(FinanceTransaction, asset.disposal_transaction_id) if asset.disposal_transaction_id else None
    if tx is not None and others:
        # Lançamento compartilhado: desliga este bem e ajusta valor e parcelas para os bens que ficam.
        asset.finance_transaction_id = None
        db.flush()
        remaining = round(sum(float(o.acquisition_value or 0) for o in others), 2)
        if tx.payment_method == "Financiamento" and float(tx.amount or 0) and float(asset.acquisition_value or 0):
            total_before = remaining + float(asset.acquisition_value or 0)
            remaining = round(float(tx.amount) * remaining / total_before, 2)
        tx.amount = remaining
        card = repo.get_finance_credit_card(tx.credit_card_id) if tx.credit_card_id else None
        _replace_installments(repo, tx, _build_installments(
            amount=remaining, payment_condition=tx.payment_condition or "a_vista", payment_method=tx.payment_method, credit_card=card,
            reference_date=tx.launch_date, installment_count=tx.installment_count or 1, installment_frequency=tx.installment_frequency,
            first_installment_date=tx.first_installment_date,
        ), commit=False)
        if asset.name and asset.name in (tx.product_service or ""):
            # O nome do bem excluído sai também do título da compra.
            prefix = "Financiamento · " if tx.product_service.startswith("Financiamento · ") else ""
            tx.product_service = f"{prefix}Aquisição de {', '.join(o.name for o in others)}"[:180]
        tx = None
    db.delete(asset)  # planos, manutenções, abastecimentos, documentos e anexos saem junto
    db.flush()
    for leftover in (tx, down, sale):
        if leftover is not None:
            db.delete(leftover)  # já sem bens ligados
    db.commit()
