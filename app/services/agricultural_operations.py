"""Operações agrícolas (pulverização, controle de mato, tratos culturais): regra única do web e do app.

- ``create_operations``: grava a operação em um ou mais setores, rateando calda, horas e insumos pela
  área. Realizada já dá baixa no estoque (FIFO); planejada só guarda o que foi programado.
- ``conclude_operation``: marca a planejada como feita e dá baixa do produto programado (ou do que
  foi aplicado de verdade, quando informado).
- Carência: ``release_date`` (por aplicação) e ``operations_pests_views.active_withdrawals_by_plot`` (por setor).

Problema de estoque sai como ``ValueError`` (a mensagem do web); quem chama decide o que fazer.
"""

from __future__ import annotations

import unicodedata
from collections.abc import Callable, Iterable
from datetime import date, timedelta
from typing import Any

from app.models import AgriculturalOperation, EquipmentAsset, Plot
from app.repositories.farm import FarmRepository
from app.services.forms import create_manual_stock_output

SPRAY_OPERATION_TYPES = (
    ("pulverizacao", "Pulverização fitossanitária", "Outros Defensivos"),
    ("manejo_mato", "Controle de mato / Herbicida", "Herbicida"),
)
CULTURAL_TREATMENT_TYPES = (
    ("poda", "Poda", "Serviços Terceirizados"),
    ("rocagem", "Roçagem", "Serviços Terceirizados"),
    ("arruacao", "Arruação / Esquiamento", "Serviços Terceirizados"),
    ("preparo_solo", "Preparo do solo", "Preparo do Solo"),
)
SPRAY_OPERATION_LABELS = {label for _, label, _ in SPRAY_OPERATION_TYPES} | {"Pulverização", "Pulverizacao", "Manejo de mato", "Herbicida"}
CULTURAL_TREATMENT_LABELS = {label for _, label, _ in CULTURAL_TREATMENT_TYPES}

AGRICULTURAL_OPERATION_TYPES = (
    *SPRAY_OPERATION_TYPES,
    *CULTURAL_TREATMENT_TYPES,
    ("calagem_gessagem", "Calagem / Gessagem", "Corretivos de Solo"),
    ("colheita", "Apoio à colheita (serviço)", "Serviços Terceirizados"),
    ("servico_terceirizado", "Serviço terceirizado", "Serviços Terceirizados"),
    ("outro", "Outra operação", "Outros Itens"),
)
OPERATION_LABELS = {key: label for key, label, _ in AGRICULTURAL_OPERATION_TYPES}
STOCK_ORIGIN = "Operações Agrícolas"
HOUR_UNITS = {"h", "hora", "horas", "hr", "hrs", ""}


def _plain(value: object) -> str:
    return unicodedata.normalize("NFD", str(value or "")).encode("ascii", "ignore").decode("ascii").lower()


def operation_key(label: str | None) -> str:
    return next((k for k, lbl, _ in AGRICULTURAL_OPERATION_TYPES if lbl == label), "outro")


def is_spray_operation(op: AgriculturalOperation) -> bool:
    label = (getattr(op, "operation_type", None) or "").strip()
    low = _plain(label)
    return label in SPRAY_OPERATION_LABELS or "pulveriz" in low or "herbicid" in low or "mato" in low


def is_weed_control(op: AgriculturalOperation) -> bool:
    low = _plain(getattr(op, "operation_type", None))
    return "herbicid" in low or "mato" in low


def release_date(op: AgriculturalOperation) -> date | None:
    """Primeiro dia em que a colheita do setor fica liberada depois desta aplicação."""
    if not op.withdrawal_days or op.withdrawal_days <= 0 or not op.operation_date:
        return None
    return op.operation_date + timedelta(days=int(op.withdrawal_days))


def sync_operation_side_effects(repo: FarmRepository, *, farm_id: int | None, operation: AgriculturalOperation, op_key: str) -> None:
    """Atualiza horímetro de máquina, status da ocorrência fitossanitária e histórico agronômico."""
    if (operation.status or "realizada") != "realizada":
        return
    # 1. Horímetro de máquina (se mede em horas)
    if operation.equipment_asset_id and operation.equipment_hours and float(operation.equipment_hours) > 0:
        eq = repo.db.get(EquipmentAsset, operation.equipment_asset_id)
        if eq and (eq.measurement_unit or "").strip().lower() in HOUR_UNITS:
            eq.measurement_value = round(float(eq.measurement_value or 0) + float(operation.equipment_hours), 2)
            repo.db.add(eq)
    # 2. Ocorrência fitossanitária -> em_tratamento
    if operation.pest_incident_id:
        inc = repo.get_pest_incident(operation.pest_incident_id)
        if inc and (inc.status or "ativa") != "controlada":
            inc.status = "em_tratamento"
            treat_txt = f"{operation.operation_type} em {operation.operation_date.strftime('%d/%m/%Y')}"
            if operation.target_pest:
                treat_txt += f" ({operation.target_pest})"
            inc.treatment = treat_txt[:180]
            repo.db.add(inc)
    # 3. Histórico agronômico (calagem/gessagem e poda)
    if farm_id:
        prof = repo.get_agronomic_profile_by_farm(farm_id)
        if prof:
            low_notes = _plain(f"{operation.operation_type} {operation.notes or ''}")
            if op_key == "calagem_gessagem" or "calcario" in low_notes or "calagem" in low_notes:
                if not prof.last_liming_date or operation.operation_date > prof.last_liming_date:
                    prof.last_liming_date = operation.operation_date
                    repo.db.add(prof)
            if "gesso" in low_notes or "gessagem" in low_notes:
                if not prof.last_gypsum_date or operation.operation_date > prof.last_gypsum_date:
                    prof.last_gypsum_date = operation.operation_date
                    repo.db.add(prof)
            if op_key == "poda":
                entry = f"{operation.operation_date.strftime('%d/%m/%Y')}: {operation.pruning_subtype or 'Poda'} — {operation.plot.name if operation.plot else ''}".strip(" —")
                if not prof.pruning_history or entry not in prof.pruning_history:
                    prof.pruning_history = f"{prof.pruning_history}\n{entry}".strip() if prof.pruning_history else entry
                    repo.db.add(prof)


def _stock_out(repo: FarmRepository, operation: AgriculturalOperation, *, input_id: int, quantity: float,
               farm_id: int | None, season_id: int | None) -> float:
    out = create_manual_stock_output(
        repo,
        {
            "input_id": input_id,
            "quantity": quantity,
            "farm_id": farm_id,
            "plot_id": operation.plot_id,
            "season_id": season_id,
            "movement_date": operation.operation_date.isoformat(),
            "notes": f"{operation.operation_type} ({operation.target_pest})" if operation.target_pest else operation.operation_type,
        },
        commit=False,
    )
    out.origin = STOCK_ORIGIN
    out.reference_type = "agricultural_operation"
    out.reference_id = operation.id
    repo.db.add(out)
    return float(out.total_cost or 0)


def create_operations(
    repo: FarmRepository,
    *,
    plots: list[Plot],
    op_key: str,
    operation_date: date,
    status: str,
    responsible_name: str,
    farm_id: int | None,
    season_id: int | None,
    items: Iterable[tuple[int, float]] = (),
    notes: str | None = None,
    equipment_asset_id: int | None = None,
    equipment_hours: float | None = None,
    pest_incident_id: int | None = None,
    spray_volume_liters: float | None = None,
    withdrawal_days: int | None = None,
    target_pest: str | None = None,
    pruning_subtype: str | None = None,
    transaction_for: Callable[[Plot, float], Any] | None = None,
) -> list[AgriculturalOperation]:
    """Uma operação por setor, com calda, horas e insumos (quantidade total) rateados pela área."""
    label = OPERATION_LABELS[op_key]
    items = [(iid, qty) for iid, qty in items if iid and qty and qty > 0]
    incident = repo.get_pest_incident(pest_incident_id) if pest_incident_id else None
    total_area = sum(max(float(p.area_hectares or 0), 0.01) for p in plots)
    created: list[AgriculturalOperation] = []
    for idx, plot in enumerate(plots):
        share = max(float(plot.area_hectares or 0), 0.01) / total_area if total_area > 0 else 1.0 / len(plots)
        transaction = transaction_for(plot, share) if transaction_for else None
        # O foco é de um setor: vai na operação desse setor (ou na primeira, como no web).
        linked = pest_incident_id if (idx == 0 or (incident and incident.plot_id == plot.id)) else None
        operation = AgriculturalOperation(
            plot_id=plot.id,
            season_id=season_id,
            finance_transaction_id=transaction.id if transaction else None,
            equipment_asset_id=equipment_asset_id,
            pest_incident_id=linked,
            operation_date=operation_date,
            operation_type=label,
            status=status,
            responsible_name=responsible_name,
            equipment_hours=round(equipment_hours * share, 2) if equipment_hours else None,
            spray_volume_liters=round(spray_volume_liters * share, 2) if spray_volume_liters else None,
            withdrawal_days=withdrawal_days,
            target_pest=target_pest,
            pruning_subtype=pruning_subtype if op_key == "poda" else None,
            inputs_cost=0.0,
            notes=notes,
        )
        repo.db.add(operation)
        repo.db.flush()
        if status == "realizada" and items:
            cost = 0.0
            for iid, total_qty in items:
                plot_qty = round(total_qty * share, 2)
                if plot_qty > 0:
                    cost += _stock_out(repo, operation, input_id=iid, quantity=plot_qty, farm_id=farm_id, season_id=season_id)
            operation.inputs_cost = round(cost, 2)
            repo.db.add(operation)
        elif status == "planejada" and len(items) == 1:
            # Planejada com um produto: guarda o programado para a baixa ao concluir.
            operation.planned_input_id = items[0][0]
            operation.planned_input_qty = round(items[0][1] * share, 2)
            repo.db.add(operation)
        sync_operation_side_effects(repo, farm_id=farm_id, operation=operation, op_key=op_key)
        created.append(operation)
    return created


def conclude_operation(
    repo: FarmRepository,
    operation: AgriculturalOperation,
    *,
    farm_id: int | None,
    season_id: int | None,
    operation_date: date | None = None,
    items_override: Iterable[tuple[int, float]] | None = None,
    equipment_hours: float | None = None,
    spray_volume_liters: float | None = None,
    responsible_name: str | None = None,
    notes: str | None = None,
) -> AgriculturalOperation:
    """Planejada → realizada. Sem ``items_override``, baixa o produto programado."""
    was_planned = (operation.status or "realizada") == "planejada"
    operation.status = "realizada"
    if operation_date:
        operation.operation_date = operation_date
    if equipment_hours is not None:
        operation.equipment_hours = equipment_hours
    if spray_volume_liters is not None:
        operation.spray_volume_liters = spray_volume_liters
    if responsible_name:
        operation.responsible_name = responsible_name[:160]
    if notes:
        operation.notes = f"{operation.notes}\n{notes}" if operation.notes else notes
    repo.db.add(operation)
    if was_planned:
        if items_override is not None:
            items = [(iid, qty) for iid, qty in items_override if iid and qty and qty > 0]
        elif operation.planned_input_id and operation.planned_input_qty and float(operation.planned_input_qty) > 0:
            items = [(int(operation.planned_input_id), float(operation.planned_input_qty))]
        else:
            items = []
        cost = 0.0
        for iid, qty in items:
            cost += _stock_out(repo, operation, input_id=iid, quantity=round(qty, 2), farm_id=farm_id,
                               season_id=operation.season_id or season_id)
        if items:
            operation.inputs_cost = round(cost, 2)
    sync_operation_side_effects(repo, farm_id=farm_id, operation=operation, op_key=operation_key(operation.operation_type))
    return operation
