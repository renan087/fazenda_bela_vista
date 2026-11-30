"""Monta os dados dos relatórios de Estoque em PDF a partir do que está registrado no sistema.

Usa os mesmos cálculos da aba Saldo (`inputs_hub.build_stock_items`) para que o PDF
mostre exatamente a situação que o usuário vê na tela.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta

from app.services import inputs_hub as ih
from app.services.stock_report_pdf import MONTHS, Movement, StockItem, StockReportData

ITEM_FILTERS = {
    "todos": None,
    "insumos": {"def", "fert", "outros"},
    "combustivel": {"comb"},
}
PERIODS = ("mes", "passado", "90", "safra", "datas")


def resolve_period(key: str | None, today: date, season=None, start: str | None = None,
                   end: str | None = None) -> tuple[date, date]:
    """Período do relatório: este mês, mês passado, últimos 90 dias, safra ou datas escolhidas."""
    if key == "mes":
        return today.replace(day=1), today
    if key == "passado":
        last = today.replace(day=1) - timedelta(days=1)
        return last.replace(day=1), last
    if key == "safra" and getattr(season, "start_date", None):
        return season.start_date, today
    if key == "datas":
        try:
            first = date.fromisoformat(start) if start else None
            last = date.fromisoformat(end) if end else None
        except ValueError:
            first = last = None
        if first and last and first > last:
            first, last = last, first
        last = min(last or today, today)  # nada depois de hoje
        first = min(first or (last - timedelta(days=89)), last)
        return first, last
    return today - timedelta(days=89), today


def _f(value) -> float:
    try:
        return float(value or 0)
    except (TypeError, ValueError):
        return 0.0


def _unit_cost(entry) -> float:
    qty = _f(entry.total_quantity)
    return _f(entry.total_cost) / qty if qty > 0 else 0.0


def load_stock_report_data(repo, *, farm_id: int | None, today: date, now: datetime, start: date, end: date,
                           issued_by: str, item_filter: str = "todos") -> StockReportData:
    farm = repo.get_farm(farm_id) if farm_id else None
    groups = ITEM_FILTERS.get(item_filter)
    rows = [r for r in ih.build_stock_items(repo, farm_id, today) if groups is None or r["group"] in groups]

    entries = [e for e in repo.list_purchased_inputs(include_stock_adjustments=True)
               if e.input_id and ih._in_farm(e, farm_id)]
    last_cost: dict[int, tuple] = {}
    for e in entries:
        key = (e.purchase_date or date.min, e.id or 0)
        if e.entry_origin != "stock_adjustment_entry" and _unit_cost(e) > 0 and key > last_cost.get(e.input_id, ((date.min, 0), 0))[0]:
            last_cost[e.input_id] = (key, _unit_cost(e))

    items: dict[int, StockItem] = {}
    for r in rows:
        expiries = [lot["days_to_expire"] for lot in r["lots"] if lot.get("days_to_expire") is not None]
        available = _f(r["available"])
        avg = _f(r["value"]) / available if available > 0 else last_cost.get(r["id"], (None, 0.0))[1]
        items[r["id"]] = StockItem(
            name=r["name"], category=r["group_label"], unit=r["unit"] or "un", available=available,
            minimum=_f(r["minimum"]), avg_cost=avg, days_left=r["days_left"],
            next_expiry=(today + timedelta(days=min(expiries))) if expiries else None,
            status_override=r["status"],
        )

    movements: list[Movement] = []
    month_in: dict[tuple[int, int], float] = {}
    month_out: dict[tuple[int, int], float] = {}
    history_start = today.replace(day=1)
    for _ in range(5):  # seis meses, contando o atual
        history_start = (history_start - timedelta(days=1)).replace(day=1)
    for e in entries:
        item = items.get(e.input_id)
        day = e.purchase_date
        if not item or not day:
            continue
        adjustment = e.entry_origin == "stock_adjustment_entry"
        amount = 0.0 if adjustment else _f(e.total_cost)
        if day >= history_start and not adjustment:
            month_in[(day.year, day.month)] = month_in.get((day.year, day.month), 0.0) + amount
        if start <= day <= end:
            marker = next((p.strip() for p in (e.notes or "").split("·") if p.strip().startswith("Nota fiscal")), "")
            movements.append(Movement(
                day, "in", item, _f(e.total_quantity),
                (e.notes or e.adjustment_reason or "Ajuste de saldo")[:60] if adjustment else (e.supplier_name or "Fornecedor não informado"),
                "Ajuste de contagem" if adjustment else (marker or "Compra"),
                amount=amount, unit=e.package_unit,
            ))
    for o in repo.list_stock_outputs():
        item = items.get(o.input_id)
        day = o.movement_date
        if not item or not day or not ih._in_farm(o, farm_id):
            continue
        consumption = ih._is_consumption(o)
        amount = _f(o.total_cost) if o.total_cost is not None else _f(o.quantity) * item.avg_cost
        if day >= history_start and consumption:
            month_out[(day.year, day.month)] = month_out.get((day.year, day.month), 0.0) + amount
        if start <= day <= end:
            if o.reference_type == ih.FUELING_REFERENCE:
                reference = "Abastecimento"
            elif not consumption:
                reference = "Ajuste de contagem"
            else:
                reference = "Uso"
            place = o.plot.name if getattr(o, "plot", None) else (o.notes or "Sem setor")
            movements.append(Movement(day, "out", item, _f(o.quantity), place[:60], reference,
                                      amount=amount, unit=o.unit))

    history = []
    cursor = history_start
    for _ in range(6):
        key = (cursor.year, cursor.month)
        history.append((MONTHS[cursor.month - 1][:3], month_in.get(key, 0.0), month_out.get(key, 0.0)))
        cursor = (cursor.replace(day=28) + timedelta(days=4)).replace(day=1)

    detail = ""
    if farm:
        area = _f(farm.total_area)
        detail = " · ".join(p for p in (farm.location, f"{ih.br_number(area, 1 if area % 1 else 0)} ha" if area else "") if p)
    return StockReportData(
        property_name=farm.name if farm else "Todas as fazendas", property_detail=detail,
        responsible=issued_by, responsible_role="", issued_by=issued_by, issued_at=now,
        start=start, end=end, code=f"EST-{now:%y%m%d-%H%M}",
        items=list(items.values()), movements=movements, history=history,
    )
