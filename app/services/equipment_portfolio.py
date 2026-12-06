"""Dados da página Máquinas e bens: patrimônio, custo por hora, depreciação, alertas e histórico.

Depreciação é linear e só de gestão: entra no custo da safra e no custo por hora, nunca vira
lançamento no Financeiro. O custo por hora soma combustível + manutenção + depreciação da safra
e divide pelas horas trabalhadas nas operações de campo (ou pelo avanço do horímetro).
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date

from app.models.agricultural_operation import AgriculturalOperation
from app.models.equipment_asset_document import EquipmentAssetDocument
from app.models.equipment_meter_reading import EquipmentMeterReading
from app.models.finance_transaction_installment import FinanceTransactionInstallment
from app.services import inputs_hub as _ih

# Grupos da lista (filtros da página)
GROUP_LABELS = {"maq": "Máquinas", "impl": "Implementos", "vei": "Veículos", "inst": "Instalações"}
IMPLEMENT_SUBTYPES = _ih.IMPLEMENT_SUBTYPES
DOC_SOON_DAYS = 30
DISPOSAL_REASONS = {
    "venda": "Vendido", "troca": "Dado na troca", "sinistro": "Sinistro ou perda", "sucata": "Sucata ou descarte",
}
DOC_KINDS = {
    "seguro": "Seguro", "garantia": "Garantia", "crlv": "CRLV / licenciamento", "ipva": "IPVA",
    "outorga": "Outorga de água", "manual": "Manual", "outro": "Outro documento",
}

# Tipos do cadastro (blocos clicáveis) → categoria/subtipo do cadastro existente
KINDS = [
    {"key": "maq", "label": "Máquina", "category": "Máquina", "subtype": "trator"},
    {"key": "impl", "label": "Implemento", "category": "Máquina", "subtype": "pulverizador"},
    {"key": "vei", "label": "Veículo", "category": "Veículo", "subtype": "caminhonete"},
    {"key": "equip", "label": "Equipamento", "category": "Equipamento", "subtype": "outro_equipamento"},
    {"key": "irr", "label": "Irrigação", "category": "Pivô", "subtype": "pivo_central"},
    {"key": "inst", "label": "Instalação", "category": "Benfeitoria", "subtype": "galpao"},
]


def _f(value) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def group_of(asset) -> str:
    if asset.category == "Veículo":
        return "vei"
    if asset.category == "Máquina":
        return "impl" if (asset.subtype or "") in IMPLEMENT_SUBTYPES else "maq"
    return "inst"


def kind_of(asset) -> str:
    if asset.category == "Máquina":
        return "impl" if (asset.subtype or "") in IMPLEMENT_SUBTYPES else "maq"
    return {"Veículo": "vei", "Equipamento": "equip", "Pivô": "irr"}.get(asset.category, "inst")


def default_life_years(category: str | None, subtype: str | None) -> int:
    subtype = subtype or ""
    if category == "Máquina":
        if subtype == "colheitadeira":
            return 15
        return 8 if subtype in IMPLEMENT_SUBTYPES else 10
    return {"Veículo": 10, "Equipamento": 10, "Pivô": 20, "Silo": 25, "Benfeitoria": 25}.get(category or "", 10)


def default_residual_pct(category: str | None, subtype: str | None) -> float:
    if category == "Máquina":
        return 10.0 if (subtype or "") in IMPLEMENT_SUBTYPES else 20.0
    return {"Veículo": 20.0, "Equipamento": 10.0, "Pivô": 10.0}.get(category or "", 0.0)


def suggested_plans(category: str | None, subtype: str | None) -> list[dict]:
    """Planos preventivos sugeridos no cadastro (a pessoa liga ou desliga cada um)."""
    subtype = subtype or ""
    if category == "Máquina" and subtype not in IMPLEMENT_SUBTYPES:
        if subtype == "colheitadeira":
            return [{"description": "Revisão pré-colheita", "interval_days": 365, "interval_hours": None},
                    {"description": "Troca de óleo e filtros", "interval_days": None, "interval_hours": 250}]
        return [{"description": "Troca de óleo e filtros", "interval_days": None, "interval_hours": 250},
                {"description": "Revisão geral", "interval_days": 365, "interval_hours": 1000}]
    if category == "Máquina":
        return [{"description": "Graxa e rolamentos", "interval_days": 90, "interval_hours": 300}]
    if category == "Veículo":
        return [{"description": "Revisão e troca de óleo", "interval_days": 180, "interval_hours": 10000}]
    if category == "Pivô":
        return [{"description": "Revisão das torres", "interval_days": 180, "interval_hours": None}]
    if category == "Equipamento":
        return [{"description": "Revisão preventiva", "interval_days": 180, "interval_hours": None}]
    return []


def _months_between(start: date, end: date) -> int:
    return max(0, (end.year - start.year) * 12 + end.month - start.month)


def depreciation(asset, on: date) -> dict:
    value = _f(asset.acquisition_value)
    life_years = asset.useful_life_years or default_life_years(asset.category, asset.subtype)
    residual = _f(asset.residual_value) if asset.residual_value is not None else round(
        value * default_residual_pct(asset.category, asset.subtype) / 100, 2)
    life_months = max(1, int(life_years) * 12)
    monthly = max(0.0, (value - residual) / life_months) if value else 0.0
    end = min(on, asset.disposed_at) if asset.disposed_at else on
    used = min(life_months, _months_between(asset.acquisition_date, end)) if asset.acquisition_date else 0
    accumulated = round(monthly * used, 2)
    return {
        "monthly": round(monthly, 2), "accumulated": accumulated, "book_value": round(max(residual, value - accumulated), 2),
        "residual": residual, "life_years": int(life_years), "life_months": life_months, "months_used": used,
        "pct_used": round(used / life_months * 100) if life_months else 0,
    }


def season_depreciation(asset, since: date | None, today: date) -> float:
    dep = depreciation(asset, today)
    if not asset.acquisition_date or not dep["monthly"]:
        return 0.0
    start = max(asset.acquisition_date, since) if since else asset.acquisition_date
    end = min(today, asset.disposed_at) if asset.disposed_at else today
    months = min(_months_between(start, end), max(0, dep["life_months"] - _months_between(asset.acquisition_date, start)))
    return round(dep["monthly"] * months, 2)


def _age_label(months: int) -> str:
    years, rest = divmod(months, 12)
    parts = []
    if years:
        parts.append(f"{years} {'ano' if years == 1 else 'anos'}")
    if rest:
        parts.append(f"{rest} {'mês' if rest == 1 else 'meses'}")
    return " e ".join(parts) or "menos de 1 mês"


def _money_short(value: float) -> str:
    if value >= 1_000_000:
        return f"R$ {_ih.br_number(value / 1_000_000, 2)} mi"
    if value >= 100_000:
        return f"R$ {_ih.br_number(value / 1000, 0)} mil"
    if value >= 10_000:
        return f"R$ {_ih.br_number(value / 1000, 1)} mil"
    return _ih.br_money(value)


def _financing(db, asset, today: date) -> dict:
    """Situação da compra no Financeiro (parcelas pagas, saldo e próxima)."""
    if not asset.finance_transaction_id:
        return {"title": "Sem lançamento no Financeiro", "main": _ih.br_money(_f(asset.acquisition_value)) if asset.acquisition_value else "—",
                "pct": 0, "sub": "Compra cadastrada sem conta ou cartão", "rows": []}
    installments = (db.query(FinanceTransactionInstallment)
                    .filter(FinanceTransactionInstallment.finance_transaction_id == asset.finance_transaction_id)
                    .order_by(FinanceTransactionInstallment.installment_number).all())
    total = len(installments)
    paid = [i for i in installments if (i.status or "").lower() in {"pago", "paga", "quitado", "quitada"}]
    pending = [i for i in installments if i not in paid]
    due = sum(_f(i.amount) for i in pending)
    nxt = min(pending, key=lambda i: i.due_date) if pending else None
    if asset.financing_bank or asset.financing_line:
        title = f"Financiado · {' · '.join(p for p in (asset.financing_bank, asset.financing_line) if p)}"
    elif asset.credit_card_id:
        title = "No cartão de crédito"
    elif total > 1:
        title = "Parcelado"
    else:
        title = "Pago à vista" if not pending else "À vista · a pagar"
    rows = [{"k": "Valor da compra", "v": _ih.br_money(_f(asset.acquisition_value))}]
    if asset.down_payment:
        rows.append({"k": "Entrada", "v": _ih.br_money(_f(asset.down_payment))})
    if asset.interest_rate:
        rows.append({"k": "Taxa", "v": f"{_ih.br_number(_f(asset.interest_rate), 2)}% ao ano"})
    if asset.finance_account:
        rows.append({"k": "Conta", "v": asset.finance_account.account_name})
    return {
        "title": title,
        "main": f"{_ih.br_money(due)} a pagar" if pending else "Quitado",
        "pct": round(len(paid) / total * 100) if total else 100,
        "sub": (f"{len(paid)} de {total} parcelas pagas" + (f" · próxima {_ih.br_money(_f(nxt.amount))} em {nxt.due_date.strftime('%d/%m/%Y')}" if nxt else ""))
        if total > 1 else ("Pago" if not pending else f"Vence em {nxt.due_date.strftime('%d/%m/%Y')}"),
        "rows": rows,
        "href": f"/gestao-financeira/contas?payables_transaction_id={asset.finance_transaction_id}",
    }


def build_portfolio(repo, db, *, farm_id, farm_ids, season, today: date, plot_names: dict[int, str] | None = None) -> dict:
    since = getattr(season, "start_date", None)
    assets = repo.list_equipment_assets(farm_id=farm_id, farm_ids=None if farm_id else farm_ids)
    asset_ids = {a.id for a in assets}
    maintenances = [m for m in repo.list_equipment_maintenances() if m.asset_id in asset_ids]
    plans = [p for p in repo.list_equipment_maintenance_plans() if p.asset_id in asset_ids]
    cards = {c["id"]: c for c in _ih.build_machines(db, assets, maintenances, plans, today, since)}
    fuelings = _ih.list_fuelings(db, asset_ids)
    ops = (db.query(AgriculturalOperation)
           .filter(AgriculturalOperation.equipment_asset_id.in_(list(asset_ids or [0])))
           .order_by(AgriculturalOperation.operation_date.desc()).all()) if asset_ids else []
    docs = (db.query(EquipmentAssetDocument).filter(EquipmentAssetDocument.asset_id.in_(list(asset_ids)))
            .order_by(EquipmentAssetDocument.expires_on.is_(None), EquipmentAssetDocument.expires_on).all()) if asset_ids else []
    readings = (db.query(EquipmentMeterReading).filter(EquipmentMeterReading.asset_id.in_(list(asset_ids)))
                .order_by(EquipmentMeterReading.read_on.desc(), EquipmentMeterReading.id.desc()).all()) if asset_ids else []
    by_asset = lambda rows, attr: _group(rows, attr)  # noqa: E731
    readings_by = _group(readings, "asset_id")
    fuel_by, maint_by, ops_by, docs_by = by_asset(fuelings, "asset_id"), by_asset(maintenances, "asset_id"), by_asset(ops, "equipment_asset_id"), by_asset(docs, "asset_id")
    names = {a.id: a.name for a in assets}
    plot_names = plot_names or {}

    rows, total_value, total_bought, cost_fuel, cost_maint, cost_dep, total_hours, alerts = [], 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0
    for asset in assets:
        card = cards.get(asset.id, {})
        disposed = bool(asset.disposed_at) or asset.status == "baixado"
        dep = depreciation(asset, today)
        dep_season = 0.0 if disposed else season_depreciation(asset, since, today)
        fuel = 0.0 if disposed else card.get("fuel_cost", 0.0)
        maint = 0.0 if disposed else card.get("maint_cost", 0.0)
        in_season = lambda d: d and (since is None or d >= since)  # noqa: E731
        season_ops = [o for o in ops_by.get(asset.id, []) if in_season(o.operation_date)]
        hours = sum(_f(o.equipment_hours) for o in season_ops)
        unit = card.get("meter_unit") or "h"
        if not hours:
            readings = sorted(_f(f.meter_reading) for f in fuel_by.get(asset.id, []) if f.meter_reading is not None and in_season(f.fueling_date))
            hours = readings[-1] - readings[0] if len(readings) > 1 else 0.0
        season_cost = round(fuel + maint + dep_season, 2)
        per_unit = round(season_cost / hours, 2) if hours > 0 else None
        group = group_of(asset)

        # alertas: manutenção vencida/próxima e documentos vencendo
        nxt = card.get("next")
        doc_rows, doc_alert = [], None
        for d in docs_by.get(asset.id, []):
            days = (d.expires_on - today).days if d.expires_on else None
            tone = "mut" if days is None else ("red" if days < 0 else ("am" if days <= DOC_SOON_DAYS else "ok"))
            when = "sem vencimento" if days is None else (f"venceu há {abs(days)} dias" if days < 0 else ("vence hoje" if days == 0 else (f"vence em {days} dias" if days <= DOC_SOON_DAYS else f"até {d.expires_on.strftime('%m/%Y')}")))
            doc_rows.append({"id": d.id, "title": d.title, "detail": DOC_KINDS.get(d.kind, "Documento"), "when": when, "tone": tone})
            if tone in {"red", "am"} and doc_alert is None:
                doc_alert = {"description": d.title, "when": when, "tone": tone, "pct": 100 if tone == "red" else 85}
        for a in asset.attachments or []:
            doc_rows.append({"id": None, "title": a.filename, "detail": "Anexo", "when": "Anexado", "tone": "ok", "attachment_id": a.id})
        plan_tone = None
        if nxt:
            plan_tone = "red" if nxt.get("overdue") else ("am" if nxt.get("soon") else "ok")
        attention = not disposed and (plan_tone in {"red", "am"} or doc_alert is not None)
        alerts += 1 if attention else 0
        if doc_alert and (not nxt or plan_tone == "ok" or (doc_alert["tone"] == "red" and plan_tone != "red")):
            next_view = doc_alert
        elif nxt:
            next_view = {"description": nxt["description"], "when": nxt["when"], "tone": plan_tone, "pct": nxt.get("pct", 0)}
        else:
            next_view = None

        # onde trabalhou (horas por talhão nesta safra)
        plot_hours = defaultdict(float)
        for o in season_ops:
            plot_hours[o.plot_id] += _f(o.equipment_hours)
        top = sorted(plot_hours.items(), key=lambda kv: -kv[1])[:4]
        max_h = top[0][1] if top else 0
        plots = [{"name": plot_names.get(pid, f"Talhão {pid}"), "hours": f"{_ih.br_number(h)} {unit}", "pct": round(h / max_h * 100) if max_h else 0}
                 for pid, h in top if h > 0]

        # histórico (mais recentes primeiro)
        history = []
        for f in fuel_by.get(asset.id, [])[:6]:
            history.append({"kind": "fuel", "date": f.fueling_date, "title": "Abastecimento",
                            "detail": f"{_ih.br_number(_f(f.liters))} L" + (f" · {_ih.br_number(_f(f.meter_reading))} {unit}" if f.meter_reading else ""),
                            "value": _ih.br_money(_f(f.total_cost)) if f.total_cost else ""})
        for r in readings_by.get(asset.id, [])[:4]:
            history.append({"kind": "meter", "date": r.read_on, "title": "Horímetro atualizado" if unit == "h" else "Hodômetro atualizado",
                            "detail": f"{_ih.br_number(_f(r.reading))} {unit}", "value": ""})
        for m in sorted(maint_by.get(asset.id, []), key=lambda m: m.maintenance_date, reverse=True)[:6]:
            history.append({"kind": "maint", "date": m.maintenance_date, "title": f"Manutenção {m.maintenance_type or ''}".strip(),
                            "detail": m.description, "value": _ih.br_money(_f(m.service_cost) + _f(m.parts_cost)) if (m.service_cost or m.parts_cost) else ""})
        for o in ops_by.get(asset.id, [])[:6]:
            history.append({"kind": "op", "date": o.operation_date, "title": "Operação de campo",
                            "detail": f"{o.operation_type} · {plot_names.get(o.plot_id, 'talhão')}", "value": f"{_ih.br_number(_f(o.equipment_hours))} {unit}" if o.equipment_hours else ""})
        if asset.acquisition_date:
            history.append({"kind": "buy", "date": asset.acquisition_date, "title": "Compra",
                            "detail": f"Nota {asset.source_access_key[25:34].lstrip('0')}" if asset.source_access_key else "Cadastro do bem",
                            "value": _ih.br_money(_f(asset.acquisition_value)) if asset.acquisition_value else ""})
        if asset.disposed_at:
            history.append({"kind": "sale", "date": asset.disposed_at, "title": DISPOSAL_REASONS.get(asset.disposal_reason or "", "Baixa"),
                            "detail": asset.disposal_buyer or "", "value": _ih.br_money(_f(asset.disposal_value)) if asset.disposal_value else ""})
        history.sort(key=lambda h: h["date"] or date.min, reverse=True)
        for h in history:
            h["date"] = h["date"].strftime("%d/%m/%Y") if h["date"] else ""

        value_now = 0.0 if disposed else dep["book_value"]
        if not disposed:
            total_value += value_now
            total_bought += _f(asset.acquisition_value)
            cost_fuel += fuel
            cost_maint += maint
            cost_dep += dep_season
            if group != "impl" and unit == "h":
                total_hours += hours
        meter = card.get("meter") or 0
        sale_gain = (_f(asset.disposal_value) - dep["book_value"]) if disposed and asset.disposal_value is not None else None
        rows.append({
            "id": asset.id, "name": asset.name, "group": "baixa" if disposed else group, "kind": kind_of(asset),
            "meta": " · ".join(str(p) for p in (
                {"maq": "Máquina", "impl": "Implemento", "vei": "Veículo"}.get(group, asset.category),
                asset.manufacturer, asset.plate or asset.manufacture_year) if p),
            "model": " · ".join(str(p) for p in (" ".join(x for x in (asset.manufacturer, asset.brand_model) if x), asset.manufacture_year,
                                                  f"Série {asset.serial_number}" if asset.serial_number else None) if p) or asset.category,
            "code": asset.asset_code or "",
            "status": "Vendido" if asset.disposal_reason == "venda" else ("Baixado" if disposed else card.get("status_label", "Em uso")),
            "status_tone": "mut" if disposed else {"man": "am", "obra": "blue"}.get(card.get("status_key"), "ok"),
            "stopped": not disposed and asset.status == "em_manutencao",
            "is_machine": bool(card.get("is_machine")),
            "uses_fuel": bool(card.get("uses_fuel")),
            "use": f"{_ih.br_number(meter)} {unit}" if meter else "—",
            "use_sub": ("última leitura" if disposed else (f"+{_ih.br_number(hours)} {unit} na safra" if hours else "sem uso na safra")) if meter or hours
            else ("sem leitura" if group in {"maq", "impl", "vei"} else "sem medidor"),
            "meter_label": {"km": "Hodômetro"}.get(unit, "Horímetro" if group == "maq" else "Horas de uso"),
            "next": next_view,
            "per_unit": f"{_ih.br_money(per_unit)}/{unit}" if per_unit else "—",
            "per_unit_hint": f"{_ih.br_number(hours)} {unit} na safra" if hours else "sem horas na safra",
            "mix": _mix(fuel, maint, dep_season),
            "mix_text": " · ".join(f"{label} {_ih.br_money(v)}" for label, v in (("Combustível", fuel), ("Manutenção", maint), ("Depreciação", dep_season)) if v) or "Sem custo na safra",
            "value": _money_short(_f(asset.disposal_value)) if disposed and asset.disposal_value else (_money_short(value_now) if asset.acquisition_value else "—"),
            "value_sub": (f"venda · {'ganho' if sale_gain >= 0 else 'perda'} {_money_short(abs(sale_gain))}" if sale_gain is not None
                          else (f"compra {_money_short(_f(asset.acquisition_value))}" if asset.acquisition_value else "sem valor de compra")),
            "bought": _ih.br_money(_f(asset.acquisition_value)) if asset.acquisition_value else "—",
            "book": _ih.br_money(value_now),
            "book_raw": dep["book_value"],
            "unit": unit,
            "dep_pct_left": 100 - dep["pct_used"],
            "dep_text": (f"{_age_label(dep['months_used'])} de {dep['life_years']} anos · perde {_ih.br_money(dep['monthly'])} por mês"
                         if asset.acquisition_date and asset.acquisition_value else "Informe data e valor de compra para calcular"),
            "plots": plots,
            "history": history[:10],
            "docs": doc_rows,
            "fin": _financing(db, asset, today),
            "towed_by": names.get(asset.towed_by_asset_id) if asset.towed_by_asset_id else None,
            "attention": attention,
            "search": " ".join(str(p) for p in (asset.name, asset.category, asset.manufacturer, asset.brand_model, asset.asset_code,
                                                 asset.plate, asset.serial_number) if p).lower(),
            "disposed": disposed,
            "delete": _delete_info(db, asset),
        })
    active = [r for r in rows if not r["disposed"]]
    rows.sort(key=lambda r: (r["disposed"], {"maq": 0, "impl": 1, "vei": 2, "inst": 3}.get(r["group"], 4), not r["attention"], r["name"].lower()))
    season_cost = cost_fuel + cost_maint + cost_dep
    return {
        "rows": rows,
        "summary": {
            "count": len(active), "value": _money_short(total_value), "bought": _money_short(total_bought),
            "season_cost": _money_short(season_cost),
            "per_hour": f"{_ih.br_money(round(season_cost / total_hours, 2))}/h" if total_hours else "—",
            "alerts": alerts,
            "mix": _mix(cost_fuel, cost_maint, cost_dep),
            "parts": [
                {"label": "Combustível", "value": _money_short(cost_fuel), "pct": _pct(cost_fuel, season_cost), "color": "#446A36"},
                {"label": "Manutenção", "value": _money_short(cost_maint), "pct": _pct(cost_maint, season_cost), "color": "#D18A00"},
                {"label": "Depreciação", "value": _money_short(cost_dep), "pct": _pct(cost_dep, season_cost), "color": "#9BB3C9"},
            ],
        },
        "filters": [
            {"key": "todos", "label": "Todos", "count": len(active)},
            *[{"key": k, "label": v, "count": sum(1 for r in active if r["group"] == k)} for k, v in GROUP_LABELS.items()],
            {"key": "aten", "label": "Precisam de atenção", "count": alerts},
            {"key": "baixa", "label": "Vendidos e baixados", "count": len(rows) - len(active)},
        ],
    }


def _pct(part: float, total: float) -> int:
    return round(part / total * 100) if total else 0


def _mix(fuel: float, maint: float, dep: float) -> list[int]:
    total = fuel + maint + dep
    return [_pct(fuel, total), _pct(maint, total), _pct(dep, total)] if total else [0, 0, 0]


def _group(rows, attr) -> dict:
    out = defaultdict(list)
    for row in rows:
        out[getattr(row, attr)].append(row)
    return out


def _delete_info(db, asset) -> dict:
    from app.services.equipment_registration import delete_plan

    plan = delete_plan(db, asset)
    return {"block": plan["block"], "items": plan["items"]}
