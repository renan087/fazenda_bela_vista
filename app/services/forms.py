import json
import math
import unicodedata
import xml.etree.ElementTree as ET
from datetime import date, timedelta
from decimal import Decimal

from sqlalchemy import update

from app.core.admin_access import is_super_admin_email
from app.core.security import get_password_hash
from app.core.timezone import today_in_app_timezone, app_now
from app.models import (
    AgronomicProfile,
    CoffeeVariety,
    CropSeason,
    EquipmentAsset,
    Farm,
    FertilizationSchedule,
    FertilizationScheduleItem,
    FertilizationStockAllocation,
    FertilizationItem,
    FertilizationRecord,
    FinanceTransaction,
    FinanceTransactionInstallment,
    HarvestRecord,
    InputCatalog,
    InputRecommendation,
    InputRecommendationItem,
    IrrigationRecord,
    CoffeeCommercializationRecord,
    PestIncident,
    Plot,
    PlotPlanting,
    PurchasedInput,
    RainfallRecord,
    SoilAnalysis,
    StockOutput,
    StockInventoryItem,
    StockInventorySession,
    User,
)
from app.repositories.farm import FarmRepository
from app.services.harvest_lots import next_lot_code
from app.services.stock_lock import lock_stock

MANUAL_STOCK_OUTPUT_REFERENCE = "manual_stock_output"
MANUAL_STOCK_OUTPUT_ALLOCATION = "manual_stock_output_allocation"
STOCK_ADJUSTMENT_ENTRY_REFERENCE = "stock_adjustment_entry"
STOCK_ADJUSTMENT_OUTPUT_REFERENCE = "stock_adjustment_output"
STOCK_ADJUSTMENT_REASONS = {
    "inventario",
    "perda",
    "avaria",
    "vencimento",
    "correcao_cadastral",
    "outro",
}

FERTILIZATION_METHOD_FERTIRRIGACAO = "fertirrigacao"
FERTILIZATION_METHOD_ADUBACAO_SOLIDA = "adubacao_solida"
FERTILIZATION_METHOD_FOLIAR = "fertilizacao_foliar"


def _int_or_none(value: str | int | None) -> int | None:
    if value in (None, ""):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _date_or_none(value: str | date | None) -> date | None:
    if value in (None, ""):
        return None
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(value)
    except (TypeError, ValueError):
        return None


def _lot_tracking_fields(form: dict) -> dict:
    manufacture_date = _date_or_none(form.get("manufacture_date"))
    expiration_date = _date_or_none(form.get("expiration_date"))
    if manufacture_date and expiration_date and manufacture_date > expiration_date:
        raise ValueError("A data de fabricação não pode ser posterior à data de validade.")
    return {
        "supplier_name": (form.get("supplier_name") or "").strip() or None,
        "batch_number": (form.get("batch_number") or "").strip() or None,
        "manufacture_date": manufacture_date,
        "expiration_date": expiration_date,
    }


def _finance_add_months(base_date: date, months: int) -> date:
    month = base_date.month - 1 + months
    year = base_date.year + month // 12
    month = month % 12 + 1
    day = min(base_date.day, [31, 29 if (year % 4 == 0 and year % 100 != 0) or year % 400 == 0 else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][month - 1])
    return date(year, month, day)


def _finance_add_years(base_date: date, years: int) -> date:
    target_year = base_date.year + years
    day = min(base_date.day, [31, 29 if (target_year % 4 == 0 and target_year % 100 != 0) or target_year % 400 == 0 else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][base_date.month - 1])
    return date(target_year, base_date.month, day)


def _normalize_payment_method(value: str | None) -> str:
    return (
        unicodedata.normalize("NFD", str(value or ""))
        .encode("ascii", "ignore")
        .decode("ascii")
        .strip()
        .lower()
    )


def _is_credit_card_payment_method(value: str | None) -> bool:
    return _normalize_payment_method(value) == "cartao de credito"


def _date_with_clamped_day(year: int, month: int, day: int) -> date:
    max_day = [31, 29 if (year % 4 == 0 and year % 100 != 0) or year % 400 == 0 else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][month - 1]
    return date(year, month, min(max(day, 1), max_day))


def _finance_credit_card_due_date(reference_date: date, *, closing_day: int, due_day: int) -> date:
    closing_this_month = _date_with_clamped_day(reference_date.year, reference_date.month, closing_day)
    if reference_date <= closing_this_month:
        cycle_closing = closing_this_month
    else:
        next_month_reference = _finance_add_months(reference_date.replace(day=1), 1)
        cycle_closing = _date_with_clamped_day(next_month_reference.year, next_month_reference.month, closing_day)
    due_month_offset = 0 if due_day > cycle_closing.day else 1
    due_reference = _finance_add_months(cycle_closing.replace(day=1), due_month_offset)
    return _date_with_clamped_day(due_reference.year, due_reference.month, due_day)


def _build_installments(
    *,
    amount: float,
    payment_condition: str,
    payment_method: str | None = None,
    credit_card=None,
    reference_date: date | None = None,
    installment_count: int,
    installment_frequency: str | None,
    first_installment_date: date | None,
) -> list[dict]:
    is_credit_card_purchase = bool(credit_card) and _is_credit_card_payment_method(payment_method)
    if installment_count < 1:
        return []
    if payment_condition != "a_prazo" and not is_credit_card_purchase:
        return []
    effective_first_due = first_installment_date
    effective_frequency = installment_frequency or "mensal"
    effective_count = installment_count
    if is_credit_card_purchase:
        effective_first_due = effective_first_due or _finance_credit_card_due_date(
            reference_date or today_in_app_timezone(),
            closing_day=int(credit_card.closing_day or 1),
            due_day=int(credit_card.due_day or 1),
        )
        if payment_condition != "a_prazo":
            effective_count = 1
            effective_frequency = "mensal"
    if not effective_first_due:
        return []
    total_cents = int((Decimal(str(amount)) * 100).quantize(Decimal("1")))
    base_cents = total_cents // effective_count
    remainder = total_cents % effective_count
    installments: list[dict] = []
    for index in range(effective_count):
        current_cents = base_cents + (1 if index < remainder else 0)
        if effective_frequency == "anual":
            due_date = _finance_add_years(effective_first_due, index)
        else:
            step_months = {"trimestral": 3, "semestral": 6}.get(effective_frequency, 1)
            due_date = _finance_add_months(effective_first_due, index * step_months)
        installments.append(
            {
                "installment_number": index + 1,
                "due_date": due_date,
                "amount": round(current_cents / 100, 2),
                "status": "pendente",
            }
        )
    return installments


def commercialization_quantity_to_sacks(quantity: float, unit: str | None) -> float:
    normalized = (unit or "sc_60").strip().lower()
    qty = float(quantity or 0)
    if normalized == "kg":
        return round(qty / 60.0, 4)
    if normalized in {"ton", "tonelada"}:
        return round((qty * 1000.0) / 60.0, 4)
    return round(qty, 4)


def _normalize_finance_schedule_fields(form: dict) -> tuple[str, str | None, int, str | None, date | None]:
    payment_condition = (str(form.get("payment_condition") or "a_vista")).strip().lower()
    if payment_condition not in {"a_vista", "a_prazo"}:
        raise ValueError("Selecione uma condição de pagamento válida.")

    payment_method = (str(form.get("payment_method") or "")).strip() or None
    installment_count = _int_or_none(form.get("installment_count")) or 1
    installment_frequency = (str(form.get("installment_frequency") or "mensal")).strip().lower()
    first_installment_date = _date_or_none(form.get("first_installment_date"))
    using_credit_card = bool(form.get("credit_card_id")) and _is_credit_card_payment_method(payment_method)

    if payment_condition == "a_prazo":
        if not form.get("finance_account_id") and not using_credit_card:
            raise ValueError("Selecione a conta bancária para acompanhar o pagamento a prazo.")
        if installment_count < 1:
            raise ValueError("Informe ao menos 1 parcela para pagamento a prazo.")
        if installment_frequency not in {"mensal", "trimestral", "semestral", "anual"}:
            raise ValueError("Selecione a periodicidade das parcelas.")
        if not first_installment_date:
            raise ValueError("Informe a data da primeira parcela.")
        return payment_condition, payment_method, installment_count, installment_frequency, first_installment_date

    return "a_vista", payment_method, 1, None, None


def _replace_installments(
    repo: FarmRepository,
    transaction: FinanceTransaction,
    installment_rows: list[dict],
    *,
    commit: bool = True,
) -> None:
    """Com ``commit=False`` nada é confirmado aqui: o lançamento só vale junto com o cadastro que o gerou."""
    paid_snapshot = {
        installment.installment_number: {
            "status": installment.status,
            "paid_at": installment.paid_at,
            "payment_notes": installment.payment_notes,
        }
        for installment in (transaction.installments or [])
        if (installment.status or "").strip().lower() == "pago"
    }
    if paid_snapshot:
        new_installment_numbers = {row["installment_number"] for row in installment_rows}
        missing_paid = sorted(number for number in paid_snapshot if number not in new_installment_numbers)
        if missing_paid:
            raise ValueError(
                "A edição removeria parcelas já pagas. Estorne os pagamentos antes de alterar o parcelamento."
            )
        for row in installment_rows:
            paid_state = paid_snapshot.get(row["installment_number"])
            if not paid_state:
                continue
            row["status"] = paid_state["status"]
            row["paid_at"] = paid_state["paid_at"]
            row["payment_notes"] = paid_state["payment_notes"]

    for installment in list(transaction.installments or []):
        repo.db.delete(installment)
    repo.db.flush()
    for row in installment_rows:
        repo.db.add(
            FinanceTransactionInstallment(
                finance_transaction_id=transaction.id,
                installment_number=row["installment_number"],
                due_date=row["due_date"],
                amount=row["amount"],
                status=row["status"],
                paid_at=row.get("paid_at"),
                payment_notes=row.get("payment_notes"),
            )
        )
    repo.db.flush()
    repo.db.expire(transaction, ["installments"])
    if commit:
        repo.db.commit()


def _resolve_credit_card(repository: FarmRepository, form: dict):
    card_id = _int_or_none(form.get("credit_card_id"))
    if not card_id:
        return None
    return repository.get_finance_credit_card(card_id)


def _normalize_fertilization_application_method(raw: str | None) -> str:
    v = (raw or "").strip().lower().replace(" ", "_")
    if v == FERTILIZATION_METHOD_ADUBACAO_SOLIDA:
        return FERTILIZATION_METHOD_ADUBACAO_SOLIDA
    if v == FERTILIZATION_METHOD_FOLIAR:
        return FERTILIZATION_METHOD_FOLIAR
    return FERTILIZATION_METHOD_FERTIRRIGACAO


def fertilization_application_method_label(code: str | None) -> str:
    if (code or "") == FERTILIZATION_METHOD_ADUBACAO_SOLIDA:
        return "Adubação sólida"
    if (code or "") == FERTILIZATION_METHOD_FOLIAR:
        return "Fertilização Foliar"
    return "Fertirrigação"


def _resolve_fertilization_duration_minutes(application_method: str, raw_duration) -> int | None:
    if application_method == FERTILIZATION_METHOD_FERTIRRIGACAO:
        duration = _int_or_none(raw_duration)
        if not duration or duration < 1:
            raise ValueError("Informe a duracao da fertilizacao em minutos (modo Fertirrigacao).")
        return duration
    return None


def _suggest_crop_season_name(start_date_value: str | date | None, end_date_value: str | date | None) -> str:
    if not start_date_value or not end_date_value:
        return ""
    start = date.fromisoformat(start_date_value) if isinstance(start_date_value, str) else start_date_value
    end = date.fromisoformat(end_date_value) if isinstance(end_date_value, str) else end_date_value
    return f"Safra {start.year}/{end.year}"


def create_farm(repository: FarmRepository, form: dict) -> Farm:
    return repository.create(
        Farm(
            name=form["name"],
            location=form["location"],
            total_area=form["total_area"],
            car_registration_number=form.get("car_registration_number"),
            ccir_number=form.get("ccir_number"),
            itr_registration_number=form.get("itr_registration_number"),
            property_registration_number=form.get("property_registration_number"),
            registry_office=form.get("registry_office"),
            boundary_geojson=form.get("boundary_geojson"),
            notes=form.get("notes"),
            organization_id=form.get("organization_id"),
        )
    )


def build_plot(form: dict) -> Plot:
    """Monta o setor com o plantio ativo, sem gravar (o app grava dentro da transação do envio)."""
    plot = Plot(
        name=form["name"],
        area_hectares=form["area_hectares"],
        location=form.get("location"),
        planting_date=date.fromisoformat(form["planting_date"]) if form.get("planting_date") else None,
        plant_count=form["plant_count"],
        spacing_row_meters=form.get("spacing_row_meters"),
        spacing_plant_meters=form.get("spacing_plant_meters"),
        estimated_yield_sacks=form.get("estimated_yield_sacks"),
        centroid_lat=form.get("centroid_lat"),
        centroid_lng=form.get("centroid_lng"),
        boundary_geojson=form.get("boundary_geojson"),
        irrigation_type=form.get("irrigation_type") or "none",
        irrigation_line_count=form.get("irrigation_line_count"),
        irrigation_line_length_meters=form.get("irrigation_line_length_meters"),
        drip_spacing_meters=form.get("drip_spacing_meters"),
        drip_liters_per_hour=form.get("drip_liters_per_hour"),
        sprinkler_count=form.get("sprinkler_count"),
        sprinkler_liters_per_hour=form.get("sprinkler_liters_per_hour"),
        notes=form.get("notes"),
        farm_id=form.get("farm_id"),
        variety_id=form.get("variety_id"),
    )
    plot.plantings.append(PlotPlanting(culture="Café", **_planting_values(plot)))
    return plot


def create_plot(repository: FarmRepository, form: dict) -> Plot:
    return repository.create(build_plot(form))


PLANTING_FIELDS = ("variety_id", "planting_date", "plant_count", "spacing_row_meters", "spacing_plant_meters", "estimated_yield_sacks")


def _planting_values(plot: Plot) -> dict:
    return {field: getattr(plot, field) for field in PLANTING_FIELDS}


def sync_active_planting(plot: Plot) -> PlotPlanting:
    """Os campos de plantio do setor espelham o plantio ativo; editar o setor corrige o plantio ativo."""
    planting = plot.active_planting
    if planting is None:
        planting = PlotPlanting(culture="Café")
        plot.plantings.append(planting)
    for field, value in _planting_values(plot).items():
        setattr(planting, field, value)
    return planting


def update_plot(repository: FarmRepository, plot: Plot, form: dict) -> Plot:
    plot = repository.update(
        plot,
        {
            "name": form["name"],
            "area_hectares": form["area_hectares"],
            "location": form.get("location"),
            "planting_date": date.fromisoformat(form["planting_date"]) if form.get("planting_date") else None,
            "plant_count": form["plant_count"],
            "spacing_row_meters": form.get("spacing_row_meters"),
            "spacing_plant_meters": form.get("spacing_plant_meters"),
            "estimated_yield_sacks": form.get("estimated_yield_sacks"),
            "centroid_lat": form.get("centroid_lat"),
            "centroid_lng": form.get("centroid_lng"),
            "boundary_geojson": form.get("boundary_geojson"),
            "irrigation_type": form.get("irrigation_type") or "none",
            "irrigation_line_count": form.get("irrigation_line_count"),
            "irrigation_line_length_meters": form.get("irrigation_line_length_meters"),
            "drip_spacing_meters": form.get("drip_spacing_meters"),
            "drip_liters_per_hour": form.get("drip_liters_per_hour"),
            "sprinkler_count": form.get("sprinkler_count"),
            "sprinkler_liters_per_hour": form.get("sprinkler_liters_per_hour"),
            "notes": form.get("notes"),
            "farm_id": form.get("farm_id"),
            "variety_id": form.get("variety_id"),
        },
    )
    sync_active_planting(plot)
    repository.db.commit()
    return plot


PLANTING_END_REASONS = {
    "renovacao": "Renovação",
    "erradicacao": "Erradicação",
    "troca_cultura": "Troca de cultura",
    "perda": "Perda da lavoura",
    "outro": "Outro",
}


class PlantingRenewalError(ValueError):
    pass


def renew_planting(repository: FarmRepository, plot: Plot, *, ended_on: date, end_reason: str, new: dict) -> PlotPlanting:
    """Encerra o plantio ativo (vira historico) e abre um novo plantio ativo no mesmo setor."""
    if end_reason not in PLANTING_END_REASONS:
        raise PlantingRenewalError("Informe o motivo do encerramento do plantio atual.")
    current = sync_active_planting(plot) if plot.active_planting is None else plot.active_planting
    if current.planting_date and ended_on < current.planting_date:
        raise PlantingRenewalError("O encerramento não pode ser antes da data de plantio atual.")
    planting_date = new.get("planting_date")
    if planting_date and planting_date < ended_on:
        raise PlantingRenewalError("O novo plantio não pode começar antes do encerramento do anterior.")
    if not new.get("plant_count") or new["plant_count"] <= 0:
        raise PlantingRenewalError("Informe o número de plantas do novo plantio.")
    current.ended_on = ended_on
    current.end_reason = end_reason
    planting = PlotPlanting(
        culture=(new.get("culture") or "Café").strip()[:80],
        variety_id=new.get("variety_id"),
        planting_date=planting_date,
        plant_count=new["plant_count"],
        spacing_row_meters=new.get("spacing_row_meters"),
        spacing_plant_meters=new.get("spacing_plant_meters"),
        estimated_yield_sacks=new.get("estimated_yield_sacks"),
        notes=(new.get("notes") or "").strip() or None,
    )
    plot.plantings.append(planting)
    for field in PLANTING_FIELDS:
        setattr(plot, field, getattr(planting, field))
    repository.db.commit()
    repository.db.refresh(plot)
    return planting


def update_farm(repository: FarmRepository, farm: Farm, form: dict) -> Farm:
    return repository.update(
        farm,
        {
            "name": form["name"],
            "location": form["location"],
            "total_area": form["total_area"],
            "car_registration_number": form.get("car_registration_number"),
            "ccir_number": form.get("ccir_number"),
            "itr_registration_number": form.get("itr_registration_number"),
            "property_registration_number": form.get("property_registration_number"),
            "registry_office": form.get("registry_office"),
            "boundary_geojson": form.get("boundary_geojson"),
            "notes": form.get("notes"),
        },
    )


def create_variety(repository: FarmRepository, form: dict) -> CoffeeVariety:
    return repository.create(
        CoffeeVariety(
            organization_id=form.get("organization_id"),
            name=form["name"],
            species=form["species"],
            maturation_cycle=form["maturation_cycle"],
            flavor_profile=form.get("flavor_profile"),
            notes=form.get("notes"),
            plant_height=form.get("plant_height"),
            rust_resistance=form.get("rust_resistance"),
            map_color=form.get("map_color"),
        )
    )


def update_variety(repository: FarmRepository, variety: CoffeeVariety, form: dict) -> CoffeeVariety:
    return repository.update(
        variety,
        {
            "name": form["name"],
            "species": form["species"],
            "maturation_cycle": form["maturation_cycle"],
            "flavor_profile": form.get("flavor_profile"),
            "notes": form.get("notes"),
            "plant_height": form.get("plant_height"),
            "rust_resistance": form.get("rust_resistance"),
            "map_color": form.get("map_color"),
        },
    )


def assign_variety_to_plots(repository: FarmRepository, variety: CoffeeVariety, plots: list[Plot]) -> list[Plot]:
    """Passa os setores para a variedade (cadastro do setor e plantio ativo). Colheitas antigas não mudam."""
    changed = []
    for plot in plots:
        planting = plot.active_planting
        if plot.variety_id == variety.id and (planting is None or planting.variety_id == variety.id):
            continue
        plot.variety_id = variety.id
        if planting is not None:
            planting.variety_id = variety.id
        changed.append(plot)
    if changed:
        repository.db.commit()
    return changed


def planting_for_season(plot: Plot, start, end):
    """Plantio do setor que valia no periodo da safra; sem correspondencia, usa o plantio ativo."""
    candidates = [
        planting for planting in plot.plantings
        if (planting.planting_date is None or planting.planting_date <= end) and (planting.ended_on is None or planting.ended_on >= start)
    ]
    candidates.sort(key=lambda planting: (planting.planting_date or date.min, planting.id or 0), reverse=True)
    return candidates[0] if candidates else plot.active_planting


def link_season_plantings(repository: FarmRepository, season: CropSeason) -> None:
    from app.models.crop_season import crop_season_plots

    for plot in season.plots:
        planting = planting_for_season(plot, season.start_date, season.end_date)
        repository.db.execute(
            crop_season_plots.update()
            .where(crop_season_plots.c.season_id == season.id, crop_season_plots.c.plot_id == plot.id)
            .values(planting_id=planting.id if planting else None)
        )
    repository.db.commit()
    repository.db.expire(season, ["plantings"])


def create_crop_season(repository: FarmRepository, form: dict) -> CropSeason:
    season = repository.create(
        CropSeason(
            farm_id=form["farm_id"],
            variety_id=form.get("variety_id"),
            name=(form.get("name") or "").strip() or _suggest_crop_season_name(form.get("start_date"), form.get("end_date")),
            start_date=date.fromisoformat(form["start_date"]),
            end_date=date.fromisoformat(form["end_date"]),
            culture=form["culture"],
            cultivated_area=form["cultivated_area"],
            area_unit=form.get("area_unit") or "ha",
            notes=form.get("notes"),
            status=form.get("status") or "planejada",
            plots=form.get("plots", []),
        )
    )
    link_season_plantings(repository, season)
    return season


def update_crop_season(repository: FarmRepository, crop_season: CropSeason, form: dict) -> CropSeason:
    season = repository.update(
        crop_season,
        {
            "farm_id": form["farm_id"],
            "variety_id": form.get("variety_id"),
            "name": (form.get("name") or "").strip() or _suggest_crop_season_name(form.get("start_date"), form.get("end_date")),
            "start_date": date.fromisoformat(form["start_date"]),
            "end_date": date.fromisoformat(form["end_date"]),
            "culture": form["culture"],
            "cultivated_area": form["cultivated_area"],
            "area_unit": form.get("area_unit") or "ha",
            "notes": form.get("notes"),
            "status": form.get("status") or "planejada",
            "plots": form.get("plots", []),
        },
    )
    link_season_plantings(repository, season)
    return season


def create_irrigation(repository: FarmRepository, form: dict) -> IrrigationRecord:
    return repository.create(
        IrrigationRecord(
            plot_id=form["plot_id"],
            irrigation_date=date.fromisoformat(form["irrigation_date"]),
            volume_liters=form["volume_liters"],
            duration_minutes=form["duration_minutes"],
            origin=form.get("origin") or "manual",
            reference_type=form.get("reference_type"),
            reference_id=form.get("reference_id"),
            notes=form.get("notes"),
        )
    )


def update_irrigation(repository: FarmRepository, irrigation: IrrigationRecord, form: dict) -> IrrigationRecord:
    return repository.update(
        irrigation,
        {
            "plot_id": form["plot_id"],
            "irrigation_date": date.fromisoformat(form["irrigation_date"]),
            "volume_liters": form["volume_liters"],
            "duration_minutes": form["duration_minutes"],
            "origin": form.get("origin") or irrigation.origin or "manual",
            "reference_type": form.get("reference_type") if "reference_type" in form else irrigation.reference_type,
            "reference_id": form.get("reference_id") if "reference_id" in form else irrigation.reference_id,
            "notes": form.get("notes"),
        },
    )


def create_rainfall(repository: FarmRepository, form: dict) -> RainfallRecord:
    return repository.create(
        RainfallRecord(
            farm_id=form["farm_id"],
            plot_id=form.get("plot_id"),
            rainfall_date=date.fromisoformat(form["rainfall_date"]),
            millimeters=form["millimeters"],
            source=form.get("source"),
            notes=form.get("notes"),
        )
    )


def update_rainfall(repository: FarmRepository, rainfall: RainfallRecord, form: dict) -> RainfallRecord:
    return repository.update(
        rainfall,
        {
            "farm_id": form["farm_id"],
            "plot_id": form.get("plot_id"),
            "rainfall_date": date.fromisoformat(form["rainfall_date"]),
            "millimeters": form["millimeters"],
            "source": form.get("source"),
            "notes": form.get("notes"),
        },
    )


def create_user(repository: FarmRepository, form: dict) -> User:
    normalized_email = form["email"].strip().lower()
    is_admin = bool(form.get("is_admin", False))
    is_two_factor_enabled = bool(form.get("is_two_factor_enabled", False))
    is_active = bool(form.get("is_active", True))
    allow_super_admin_two_factor_disable = bool(form.get("allow_super_admin_two_factor_disable", False))
    if is_super_admin_email(normalized_email):
        is_active = True
    if is_super_admin_email(normalized_email) and not allow_super_admin_two_factor_disable:
        is_two_factor_enabled = True
    return repository.create(
        User(
            name=form["name"],
            email=normalized_email,
            hashed_password=get_password_hash(form["password"]),
            is_active=is_active,
            is_admin=is_admin,
            is_two_factor_enabled=is_two_factor_enabled,
            organization_id=form.get("organization_id"),
        )
    )


def update_user(repository: FarmRepository, user: User, form: dict) -> User:
    normalized_email = form["email"].strip().lower()
    is_admin = bool(form.get("is_admin", False))
    is_two_factor_enabled = bool(form.get("is_two_factor_enabled", user.is_two_factor_enabled))
    is_active = bool(form.get("is_active", True))
    allow_super_admin_two_factor_disable = bool(form.get("allow_super_admin_two_factor_disable", False))
    if is_super_admin_email(normalized_email):
        is_active = True
    if (
        is_super_admin_email(normalized_email)
        and not allow_super_admin_two_factor_disable
        and bool(user.is_two_factor_enabled)
        and not is_two_factor_enabled
    ):
        is_two_factor_enabled = True
    payload = {
        "name": form["name"],
        "email": normalized_email,
        "is_active": is_active,
        "is_admin": is_admin,
        "is_two_factor_enabled": is_two_factor_enabled,
    }
    password = (form.get("password") or "").strip()
    if password and password != "********":
        payload["hashed_password"] = get_password_hash(password)
    return repository.update(user, payload)


def _normalize_input_name(value: str | None) -> str:
    normalized = unicodedata.normalize("NFKD", (value or "").strip())
    normalized = "".join(char for char in normalized if not unicodedata.combining(char))
    normalized = " ".join(normalized.split())
    return normalized.lower()


def propagate_input_catalog_primary_unit(session, *, catalog_id: int, new_unit: str) -> None:
    """Atualiza a unidade primária do catálogo em todos os lançamentos vinculados ao mesmo insumo (identidade do produto)."""
    nu = (new_unit or "").strip() or "kg"
    session.execute(update(PurchasedInput).where(PurchasedInput.input_id == catalog_id).values(package_unit=nu))
    session.execute(update(StockOutput).where(StockOutput.input_id == catalog_id).values(unit=nu))
    session.execute(update(FertilizationItem).where(FertilizationItem.input_id == catalog_id).values(unit=nu))
    session.execute(update(FertilizationScheduleItem).where(FertilizationScheduleItem.input_id == catalog_id).values(unit=nu))
    session.execute(update(InputRecommendationItem).where(InputRecommendationItem.input_id == catalog_id).values(unit=nu))


def _resolve_organization_id_for_farm(
    repository: FarmRepository,
    farm_id: int | None,
    organization_id: int | None = None,
) -> int | None:
    if organization_id is not None:
        return organization_id
    if not farm_id:
        return None
    farm = repository.get_farm(farm_id)
    return farm.organization_id if farm else None


def _resolve_input_catalog(
    repository: FarmRepository,
    name: str,
    default_unit: str,
    item_type: str = "insumo_agricola",
    category: str | None = None,
    low_stock_threshold: float | None = None,
    *,
    override_primary_unit: bool = False,
    organization_id: int | None = None,
) -> InputCatalog:
    normalized_name = _normalize_input_name(name)
    proposed = (default_unit or "").strip() or "kg"
    existing = repository.get_input_catalog_by_normalized_name(
        normalized_name,
        organization_id=organization_id,
    )
    if existing:
        if not existing.is_active:
            # Item arquivado ("não uso mais") que voltou a ser comprado: volta para a lista do estoque.
            existing.is_active = True
        # Identidade do produto: tipo de insumo e categoria são definidos
        # no cadastro primário e não devem mudar por causa de uma nova compra.
        if not (existing.item_type or "").strip():
            existing.item_type = item_type or "insumo_agricola"
        if not (existing.category or "").strip():
            existing.category = (category or "Geral").strip() or "Geral"
        if low_stock_threshold is not None and low_stock_threshold > 0:
            existing.low_stock_threshold = low_stock_threshold
        if override_primary_unit and proposed != (existing.default_unit or "").strip():
            propagate_input_catalog_primary_unit(repository.db, catalog_id=existing.id, new_unit=proposed)
            existing.default_unit = proposed
        elif proposed and proposed != (existing.default_unit or "").strip():
            # Reparo de dados antigos: o fluxo da rota já envia a unidade
            # primária resolvida pelo catálogo/primeira compra, não a unidade
            # arbitrária digitada no formulário.
            existing.default_unit = proposed
        repository.db.add(existing)
        repository.db.flush()
        return existing
    catalog = InputCatalog(
        organization_id=organization_id,
        name=" ".join((name or "").strip().split()),
        normalized_name=normalized_name,
        item_type=item_type or "insumo_agricola",
        category=(category or "Geral").strip() or "Geral",
        default_unit=proposed,
        low_stock_threshold=low_stock_threshold if low_stock_threshold is not None else None,
        is_active=True,
    )
    repository.db.add(catalog)
    repository.db.flush()
    return catalog


def _catalog_available_stock_from_entries(
    entries,
    input_id: int | None,
    farm_id: int | None = None,
    unit: str | None = None,
) -> float:
    if not input_id:
        return 0.0
    total = 0.0
    for entry in entries:
        if entry.input_id != input_id:
            continue
        if farm_id is not None and entry.farm_id not in (None, farm_id):
            continue
        if unit and entry.package_unit != unit:
            continue
        total += float(entry.available_quantity or 0)
    return round(total, 2)


def _catalog_available_stock(repository: FarmRepository, input_id: int | None, farm_id: int | None = None, unit: str | None = None) -> float:
    return _catalog_available_stock_from_entries(
        repository.list_purchased_inputs(include_stock_adjustments=True),
        input_id,
        farm_id,
        unit,
    )


def create_purchased_input(repository: FarmRepository, form: dict) -> PurchasedInput:
    quantity_purchased = float(form["quantity_purchased"])
    package_size = float(form["package_size"])
    unit_price = float(form["unit_price"])
    total_quantity = round(quantity_purchased * package_size, 2)
    low_stock_threshold = float(form.get("low_stock_threshold") or 0)
    item_type = form.get("item_type") or "insumo_agricola"
    override_primary = str(form.get("package_unit_override") or "").strip().lower() in ("1", "true", "on", "yes")
    org_id = _resolve_organization_id_for_farm(repository, form.get("farm_id"), form.get("organization_id"))
    catalog = _resolve_input_catalog(
        repository,
        form["name"],
        form["package_unit"],
        item_type,
        form.get("category"),
        low_stock_threshold if low_stock_threshold > 0 else None,
        override_primary_unit=override_primary,
        organization_id=org_id,
    )
    lot_tracking = _lot_tracking_fields(form)

    payment_condition, payment_method, installment_count, installment_frequency, first_installment_date = _normalize_finance_schedule_fields(form)
    credit_card = _resolve_credit_card(repository, form)
    should_create_financial_transaction = bool(form.get("finance_account_id") or credit_card)

    item = PurchasedInput(
        input_id=catalog.id,
        farm_id=form.get("farm_id"),
        finance_account_id=form.get("finance_account_id"),
        credit_card_id=form.get("credit_card_id"),
        name=catalog.name,
        normalized_name=catalog.normalized_name,
        quantity_purchased=quantity_purchased,
        package_size=package_size,
        package_unit=catalog.default_unit,
        unit_price=unit_price,
        purchase_date=date.fromisoformat(form["purchase_date"]) if form.get("purchase_date") else today_in_app_timezone(),
        **lot_tracking,
        total_quantity=total_quantity,
        available_quantity=total_quantity,
        total_cost=round(quantity_purchased * unit_price, 2),
        low_stock_threshold=low_stock_threshold,
        notes=form.get("notes"),
        payment_condition=payment_condition,
        payment_method=payment_method,
        installment_count=installment_count,
        installment_frequency=installment_frequency,
        first_installment_date=first_installment_date,
    )
    if should_create_financial_transaction:
        source_value = "Insumos" if item_type == "insumo_agricola" else "Suprimentos"
        tx = FinanceTransaction(
            farm_id=form.get("farm_id"),
            finance_account_id=form.get("finance_account_id"),
            credit_card_id=form.get("credit_card_id"),
            operation_type="despesa",
            launch_date=item.purchase_date,
            amount=item.total_cost,
            category=form.get("category") or ("Insumos" if item_type == "insumo_agricola" else "Suprimentos"),
            product_service=f"Compra de {catalog.name}",
            description=form.get("notes") or "",
            payment_condition=payment_condition,
            payment_method=payment_method,
            installment_count=installment_count,
            installment_frequency=installment_frequency,
            first_installment_date=first_installment_date,
            source=source_value,
            created_at=app_now(),
        )
        repository.db.add(tx)
        repository.db.flush()
        item.finance_transaction_id = tx.id
        _replace_installments(
            repository,
            tx,
            _build_installments(
                amount=item.total_cost,
                payment_condition=payment_condition,
                payment_method=payment_method,
                credit_card=credit_card,
                reference_date=item.purchase_date,
                installment_count=installment_count,
                installment_frequency=installment_frequency,
                first_installment_date=first_installment_date,
            ),
            commit=False,
        )

    repository.db.add(item)
    repository.db.commit()
    repository.db.refresh(item)
    return item


def update_purchased_input(repository: FarmRepository, item: PurchasedInput, form: dict) -> PurchasedInput:
    lock_stock(repository.db, [item.input_id])
    quantity_purchased = float(form["quantity_purchased"])
    package_size = float(form["package_size"])
    unit_price = float(form["unit_price"])
    total_quantity = round(quantity_purchased * package_size, 2)
    consumed_quantity = max(float(item.total_quantity or 0) - float(item.available_quantity or 0), 0)
    available_quantity = max(round(total_quantity - consumed_quantity, 2), 0)
    low_stock_threshold = float(form.get("low_stock_threshold") or 0)
    item_type = form.get("item_type") or "insumo_agricola"
    payment_condition, payment_method, installment_count, installment_frequency, first_installment_date = _normalize_finance_schedule_fields(form)
    credit_card = _resolve_credit_card(repository, form)
    should_create_financial_transaction = bool(form.get("finance_account_id") or credit_card)
    override_primary = str(form.get("package_unit_override") or "").strip().lower() in ("1", "true", "on", "yes")
    org_id = _resolve_organization_id_for_farm(repository, form.get("farm_id"), form.get("organization_id"))
    catalog = _resolve_input_catalog(
        repository,
        form["name"],
        form["package_unit"],
        item_type,
        form.get("category"),
        low_stock_threshold if low_stock_threshold > 0 else None,
        override_primary_unit=override_primary,
        organization_id=org_id,
    )
    lot_tracking = _lot_tracking_fields(form)

    updated_item = repository.update(
        item,
        {
            "input_id": catalog.id,
            "farm_id": form.get("farm_id"),
            "finance_account_id": form.get("finance_account_id"),
            "credit_card_id": form.get("credit_card_id"),
            "name": catalog.name,
            "normalized_name": catalog.normalized_name,
            "quantity_purchased": quantity_purchased,
            "package_size": package_size,
            "package_unit": catalog.default_unit,
            "unit_price": unit_price,
            "purchase_date": date.fromisoformat(form["purchase_date"]) if form.get("purchase_date") else item.purchase_date,
            **lot_tracking,
            "total_quantity": total_quantity,
            "available_quantity": available_quantity,
            "total_cost": round(quantity_purchased * unit_price, 2),
            "low_stock_threshold": low_stock_threshold,
            "notes": form.get("notes"),
            "payment_condition": payment_condition,
            "payment_method": payment_method,
            "installment_count": installment_count,
            "installment_frequency": installment_frequency,
            "first_installment_date": first_installment_date,
        },
    )
    shared_tx = repository.get_finance_transaction(updated_item.finance_transaction_id) if updated_item.finance_transaction_id else None
    if shared_tx is not None and len(shared_tx.purchased_inputs or []) > 1:
        # Item de uma nota com vários itens: o pagamento é da nota inteira.
        # Só recalcula o total e as parcelas; nunca apaga o lançamento compartilhado.
        refresh_shared_purchase_transaction(repository, shared_tx)
        return updated_item
    if should_create_financial_transaction:
        source_value = "Insumos" if item_type == "insumo_agricola" else "Suprimentos"
        if updated_item.finance_transaction_id:
            tx = repository.get_finance_transaction(updated_item.finance_transaction_id)
            if tx:
                tx.finance_account_id = form.get("finance_account_id")
                tx.credit_card_id = form.get("credit_card_id")
                tx.launch_date = updated_item.purchase_date
                tx.amount = updated_item.total_cost
                tx.product_service = f"Compra de {catalog.name}"
                tx.description = form.get("notes") or ""
                tx.category = form.get("category") or ("Insumos" if item_type == "insumo_agricola" else "Suprimentos")
                tx.payment_condition = payment_condition
                tx.payment_method = payment_method
                tx.installment_count = installment_count
                tx.installment_frequency = installment_frequency
                tx.first_installment_date = first_installment_date
                tx.source = source_value
                repository.db.add(tx)
                repository.db.commit()
                _replace_installments(
                    repository,
                    tx,
                    _build_installments(
                        amount=updated_item.total_cost,
                        payment_condition=payment_condition,
                        payment_method=payment_method,
                        credit_card=credit_card,
                        reference_date=updated_item.purchase_date,
                        installment_count=installment_count,
                        installment_frequency=installment_frequency,
                        first_installment_date=first_installment_date,
                    ),
                )
        else:
            tx = FinanceTransaction(
                farm_id=form.get("farm_id"),
                finance_account_id=form.get("finance_account_id"),
                credit_card_id=form.get("credit_card_id"),
                operation_type="despesa",
                launch_date=updated_item.purchase_date,
                amount=updated_item.total_cost,
                category=form.get("category") or ("Insumos" if item_type == "insumo_agricola" else "Suprimentos"),
                product_service=f"Compra de {catalog.name}",
                description=form.get("notes") or "",
                payment_condition=payment_condition,
                payment_method=payment_method,
                installment_count=installment_count,
                installment_frequency=installment_frequency,
                first_installment_date=first_installment_date,
                source=source_value,
                created_at=app_now(),
            )
            repository.db.add(tx)
            repository.db.flush()
            updated_item.finance_transaction_id = tx.id
            repository.db.commit()
            _replace_installments(
                repository,
                tx,
                _build_installments(
                    amount=updated_item.total_cost,
                    payment_condition=payment_condition,
                    payment_method=payment_method,
                    credit_card=credit_card,
                    reference_date=updated_item.purchase_date,
                    installment_count=installment_count,
                    installment_frequency=installment_frequency,
                    first_installment_date=first_installment_date,
                ),
            )
    elif updated_item.finance_transaction_id:
        tx = repository.get_finance_transaction(updated_item.finance_transaction_id)
        if tx:
            repository.db.delete(tx)
            repository.db.commit()
        updated_item.finance_transaction_id = None
    return updated_item


def refresh_shared_purchase_transaction(repository: FarmRepository, tx: FinanceTransaction) -> FinanceTransaction | None:
    """Recalcula o lançamento de uma nota com vários itens depois de editar ou excluir um item.

    Sem itens restantes, o lançamento é removido. As parcelas são refeitas com o
    mesmo plano de pagamento (parcelas já pagas são preservadas).
    """
    repository.db.refresh(tx)
    items = list(tx.purchased_inputs or [])
    if not items:
        repository.db.delete(tx)
        repository.db.commit()
        return None
    tx.amount = round(sum(float(item.total_cost or 0) for item in items), 2)
    credit_card = repository.get_finance_credit_card(tx.credit_card_id) if tx.credit_card_id else None
    _replace_installments(
        repository,
        tx,
        _build_installments(
            amount=float(tx.amount),
            payment_condition=tx.payment_condition or "a_vista",
            payment_method=tx.payment_method,
            credit_card=credit_card,
            reference_date=tx.launch_date,
            installment_count=int(tx.installment_count or 1),
            installment_frequency=tx.installment_frequency,
            first_installment_date=tx.first_installment_date,
        ),
        commit=False,
    )
    repository.db.add(tx)
    repository.db.commit()
    return tx


def create_equipment_asset(repository: FarmRepository, form: dict) -> EquipmentAsset:
    payment_condition, payment_method, installment_count, installment_frequency, first_installment_date = _normalize_finance_schedule_fields(form)
    finance_category = form.get("finance_category") or "Máquinas e Equipamentos"
    credit_card = _resolve_credit_card(repository, form)
    should_create_financial_transaction = bool(form.get("finance_account_id") or credit_card)

    asset = EquipmentAsset(
        farm_id=form.get("farm_id"),
        finance_account_id=form.get("finance_account_id"),
        credit_card_id=form.get("credit_card_id"),
        name=form["name"],
        category=form["category"],
        subtype=form.get("subtype"),
        manufacturer=form.get("manufacturer"),
        manufacture_year=form.get("manufacture_year"),
        brand_model=form.get("brand_model"),
        asset_code=form.get("asset_code"),
        measurement_label=form.get("measurement_label"),
        measurement_value=form.get("measurement_value"),
        measurement_unit=form.get("measurement_unit"),
        acquisition_date=date.fromisoformat(form["acquisition_date"]) if form.get("acquisition_date") else None,
        acquisition_value=form.get("acquisition_value"),
        status=form.get("status") or "ativo",
        notes=form.get("notes"),
        payment_condition=payment_condition,
        payment_method=payment_method,
        installment_count=installment_count,
        installment_frequency=installment_frequency,
        first_installment_date=first_installment_date,
    )
    if should_create_financial_transaction and form.get("acquisition_value"):
        tx = FinanceTransaction(
            farm_id=form.get("farm_id"),
            finance_account_id=form.get("finance_account_id"),
            credit_card_id=form.get("credit_card_id"),
            operation_type="despesa",
            launch_date=asset.acquisition_date or today_in_app_timezone(),
            amount=asset.acquisition_value,
            category=finance_category,
            product_service=f"Aquisição de {asset.name}",
            description=form.get("notes") or "",
            payment_condition=payment_condition,
            payment_method=payment_method,
            installment_count=installment_count,
            installment_frequency=installment_frequency,
            first_installment_date=first_installment_date,
            source="Patrimônio",
            created_at=app_now(),
        )
        repository.db.add(tx)
        repository.db.flush()
        asset.finance_transaction_id = tx.id
        _replace_installments(
            repository,
            tx,
            _build_installments(
                amount=asset.acquisition_value,
                payment_condition=payment_condition,
                payment_method=payment_method,
                credit_card=credit_card,
                reference_date=asset.acquisition_date or today_in_app_timezone(),
                installment_count=installment_count,
                installment_frequency=installment_frequency,
                first_installment_date=first_installment_date,
            ),
            commit=False,
        )
    return repository.create(asset)


def update_equipment_asset(repository: FarmRepository, asset: EquipmentAsset, form: dict) -> EquipmentAsset:
    payment_condition, payment_method, installment_count, installment_frequency, first_installment_date = _normalize_finance_schedule_fields(form)
    finance_category = form.get("finance_category") or "Máquinas e Equipamentos"
    credit_card = _resolve_credit_card(repository, form)
    should_create_financial_transaction = bool(form.get("finance_account_id") or credit_card)

    updated_asset = repository.update(
        asset,
        {
            "farm_id": form.get("farm_id"),
            "finance_account_id": form.get("finance_account_id"),
            "credit_card_id": form.get("credit_card_id"),
            "name": form["name"],
            "category": form["category"],
            "subtype": form.get("subtype"),
            "manufacturer": form.get("manufacturer"),
            "manufacture_year": form.get("manufacture_year"),
            "brand_model": form.get("brand_model"),
            "asset_code": form.get("asset_code"),
            "measurement_label": form.get("measurement_label"),
            "measurement_value": form.get("measurement_value"),
            "measurement_unit": form.get("measurement_unit"),
            "acquisition_date": date.fromisoformat(form["acquisition_date"]) if form.get("acquisition_date") else None,
            "acquisition_value": form.get("acquisition_value"),
            "status": form.get("status") or "ativo",
            "notes": form.get("notes"),
            "payment_condition": payment_condition,
            "payment_method": payment_method,
            "installment_count": installment_count,
            "installment_frequency": installment_frequency,
            "first_installment_date": first_installment_date,
        },
    )
    if should_create_financial_transaction and form.get("acquisition_value"):
        if updated_asset.finance_transaction_id:
            tx = repository.get_finance_transaction(updated_asset.finance_transaction_id)
            if tx:
                tx.finance_account_id = form.get("finance_account_id")
                tx.credit_card_id = form.get("credit_card_id")
                tx.launch_date = updated_asset.acquisition_date or today_in_app_timezone()
                tx.amount = updated_asset.acquisition_value
                tx.category = finance_category
                tx.product_service = f"Aquisição de {updated_asset.name}"
                tx.description = form.get("notes") or ""
                tx.payment_condition = payment_condition
                tx.payment_method = payment_method
                tx.installment_count = installment_count
                tx.installment_frequency = installment_frequency
                tx.first_installment_date = first_installment_date
                tx.source = "Patrimônio"
                repository.db.add(tx)
                repository.db.commit()
                _replace_installments(
                    repository,
                    tx,
                    _build_installments(
                        amount=updated_asset.acquisition_value,
                        payment_condition=payment_condition,
                        payment_method=payment_method,
                        credit_card=credit_card,
                        reference_date=updated_asset.acquisition_date or today_in_app_timezone(),
                        installment_count=installment_count,
                        installment_frequency=installment_frequency,
                        first_installment_date=first_installment_date,
                    ),
                )
        else:
            tx = FinanceTransaction(
                farm_id=form.get("farm_id"),
                finance_account_id=form.get("finance_account_id"),
                credit_card_id=form.get("credit_card_id"),
                operation_type="despesa",
                launch_date=updated_asset.acquisition_date or today_in_app_timezone(),
                amount=updated_asset.acquisition_value,
                category=finance_category,
                product_service=f"Aquisição de {updated_asset.name}",
                description=form.get("notes") or "",
                payment_condition=payment_condition,
                payment_method=payment_method,
                installment_count=installment_count,
                installment_frequency=installment_frequency,
                first_installment_date=first_installment_date,
                source="Patrimônio",
                created_at=app_now(),
            )
            repository.db.add(tx)
            repository.db.flush()
            updated_asset.finance_transaction_id = tx.id
            repository.db.commit()
            _replace_installments(
                repository,
                tx,
                _build_installments(
                    amount=updated_asset.acquisition_value,
                    payment_condition=payment_condition,
                    payment_method=payment_method,
                    credit_card=credit_card,
                    reference_date=updated_asset.acquisition_date or today_in_app_timezone(),
                    installment_count=installment_count,
                    installment_frequency=installment_frequency,
                    first_installment_date=first_installment_date,
                ),
            )
    elif updated_asset.finance_transaction_id:
        tx = repository.get_finance_transaction(updated_asset.finance_transaction_id)
        if tx:
            repository.db.delete(tx)
            repository.db.commit()
        updated_asset.finance_transaction_id = None
    return updated_asset


def create_coffee_commercialization(
    repository: FarmRepository,
    form: dict,
    *,
    harvest: HarvestRecord,
    available_sacks: float,
) -> CoffeeCommercializationRecord:
    quantity_sold = float(form["quantity_sold"])
    unit_price = float(form["unit_price"])
    equivalent_sacks = commercialization_quantity_to_sacks(quantity_sold, form.get("sale_unit"))
    if equivalent_sacks <= 0:
        raise ValueError("Informe uma quantidade comercializada válida.")
    if equivalent_sacks > round(float(available_sacks or 0), 4) + 0.0001:
        raise ValueError("A quantidade comercializada ultrapassa o saldo disponível do lote.")

    payment_condition, payment_method, installment_count, installment_frequency, first_installment_date = _normalize_finance_schedule_fields(form)
    total_value = round(quantity_sold * unit_price, 2)
    plot = harvest.plot
    variety_name = plot.variety.name if plot and plot.variety else None
    plot_name = plot.name if plot else None
    lot_label = form.get("lot_label") or f"{plot_name or 'Setor removido'} • {harvest.harvest_date.strftime('%d/%m/%Y') if harvest.harvest_date else '-'}"
    from app.services.coffee_sales import next_sale_code

    record = CoffeeCommercializationRecord(
        sale_code=form.get("sale_code") or next_sale_code(repository.db, form["farm_id"]),
        discount_value=0,
        net_value=total_value,
        farm_id=form["farm_id"],
        harvest_id=harvest.id,
        finance_account_id=form.get("finance_account_id"),
        sale_date=date.fromisoformat(form["sale_date"]) if form.get("sale_date") else today_in_app_timezone(),
        buyer_name=form["buyer_name"],
        buyer_id=form.get("buyer_id"),
        lot_label=lot_label,
        plot_name=plot_name,
        variety_name=variety_name,
        harvest_date_snapshot=harvest.harvest_date,
        coffee_type=form.get("coffee_type"),
        sale_unit=form.get("sale_unit") or "sc_60",
        quantity_sold=quantity_sold,
        equivalent_sacks=equivalent_sacks,
        unit_price=unit_price,
        total_value=total_value,
        status=form.get("status") or "negociado",
        payment_method=payment_method,
        payment_condition=payment_condition,
        installment_count=installment_count,
        installment_frequency=installment_frequency,
        first_installment_date=first_installment_date,
        notes=form.get("notes"),
    )
    if form.get("finance_account_id"):
        tx = FinanceTransaction(
            farm_id=form["farm_id"],
            finance_account_id=form.get("finance_account_id"),
            operation_type="receita",
            launch_date=record.sale_date,
            amount=record.total_value,
            category="Venda Agrícola",
            product_service=f"Comercialização de café — {record.lot_label}",
            description=form.get("notes") or "",
            counterparty_name=record.buyer_name,
            payment_condition=payment_condition,
            payment_method=payment_method,
            installment_count=installment_count,
            installment_frequency=installment_frequency,
            first_installment_date=first_installment_date,
            source="Comercialização",
            created_at=app_now(),
        )
        repository.db.add(tx)
        repository.db.flush()
        record.finance_transaction_id = tx.id
        _replace_installments(
            repository,
            tx,
            _build_installments(
                amount=record.total_value,
                payment_condition=payment_condition,
                installment_count=installment_count,
                installment_frequency=installment_frequency,
                first_installment_date=first_installment_date,
            ),
            commit=False,
        )
    return repository.create(record)


def update_coffee_commercialization(
    repository: FarmRepository,
    commercialization: CoffeeCommercializationRecord,
    form: dict,
    *,
    harvest: HarvestRecord,
    available_sacks: float,
) -> CoffeeCommercializationRecord:
    quantity_sold = float(form["quantity_sold"])
    unit_price = float(form["unit_price"])
    equivalent_sacks = commercialization_quantity_to_sacks(quantity_sold, form.get("sale_unit"))
    if equivalent_sacks <= 0:
        raise ValueError("Informe uma quantidade comercializada válida.")
    if equivalent_sacks > round(float(available_sacks or 0), 4) + 0.0001:
        raise ValueError("A quantidade comercializada ultrapassa o saldo disponível do lote.")

    payment_condition, payment_method, installment_count, installment_frequency, first_installment_date = _normalize_finance_schedule_fields(form)
    total_value = round(quantity_sold * unit_price, 2)
    plot = harvest.plot
    variety_name = plot.variety.name if plot and plot.variety else None
    plot_name = plot.name if plot else None
    lot_label = form.get("lot_label") or f"{plot_name or 'Setor removido'} • {harvest.harvest_date.strftime('%d/%m/%Y') if harvest.harvest_date else '-'}"

    updated = repository.update(
        commercialization,
        {
            "farm_id": form["farm_id"],
            "harvest_id": harvest.id,
            "finance_account_id": form.get("finance_account_id"),
            "sale_date": date.fromisoformat(form["sale_date"]) if form.get("sale_date") else commercialization.sale_date,
            "buyer_name": form["buyer_name"],
            "buyer_id": form.get("buyer_id"),
            "lot_label": lot_label,
            "plot_name": plot_name,
            "variety_name": variety_name,
            "harvest_date_snapshot": harvest.harvest_date,
            "coffee_type": form.get("coffee_type"),
            "sale_unit": form.get("sale_unit") or "sc_60",
            "quantity_sold": quantity_sold,
            "equivalent_sacks": equivalent_sacks,
            "unit_price": unit_price,
            "total_value": total_value,
            "discount_value": 0,
            "net_value": total_value,
            "status": form.get("status") or "negociado",
            "payment_method": payment_method,
            "payment_condition": payment_condition,
            "installment_count": installment_count,
            "installment_frequency": installment_frequency,
            "first_installment_date": first_installment_date,
            "notes": form.get("notes"),
        },
    )
    if form.get("finance_account_id"):
        if updated.finance_transaction_id:
            tx = repository.get_finance_transaction(updated.finance_transaction_id)
            if tx:
                tx.finance_account_id = form.get("finance_account_id")
                tx.launch_date = updated.sale_date
                tx.amount = updated.total_value
                tx.category = "Venda Agrícola"
                tx.product_service = f"Comercialização de café — {updated.lot_label}"
                tx.description = form.get("notes") or ""
                tx.counterparty_name = updated.buyer_name
                tx.payment_condition = payment_condition
                tx.payment_method = payment_method
                tx.installment_count = installment_count
                tx.installment_frequency = installment_frequency
                tx.first_installment_date = first_installment_date
                tx.source = "Comercialização"
                repository.db.add(tx)
                repository.db.commit()
                _replace_installments(
                    repository,
                    tx,
                    _build_installments(
                        amount=updated.total_value,
                        payment_condition=payment_condition,
                        installment_count=installment_count,
                        installment_frequency=installment_frequency,
                        first_installment_date=first_installment_date,
                    ),
                )
        else:
            tx = FinanceTransaction(
                farm_id=form["farm_id"],
                finance_account_id=form.get("finance_account_id"),
                operation_type="receita",
                launch_date=updated.sale_date,
                amount=updated.total_value,
                category="Venda Agrícola",
                product_service=f"Comercialização de café — {updated.lot_label}",
                description=form.get("notes") or "",
                counterparty_name=updated.buyer_name,
                payment_condition=payment_condition,
                payment_method=payment_method,
                installment_count=installment_count,
                installment_frequency=installment_frequency,
                first_installment_date=first_installment_date,
                source="Comercialização",
                created_at=app_now(),
            )
            repository.db.add(tx)
            repository.db.flush()
            updated.finance_transaction_id = tx.id
            repository.db.commit()
            _replace_installments(
                repository,
                tx,
                _build_installments(
                    amount=updated.total_value,
                    payment_condition=payment_condition,
                    installment_count=installment_count,
                    installment_frequency=installment_frequency,
                    first_installment_date=first_installment_date,
                ),
            )
    elif updated.finance_transaction_id:
        tx = repository.get_finance_transaction(updated.finance_transaction_id)
        if tx:
            repository.db.delete(tx)
            repository.db.commit()
        updated.finance_transaction_id = None
    return updated


def _manual_stock_output_allocations(repository: FarmRepository, output_id: int) -> list[StockOutput]:
    return (
        repository.db.query(StockOutput)
        .filter(
            StockOutput.reference_type == MANUAL_STOCK_OUTPUT_ALLOCATION,
            StockOutput.reference_id == output_id,
        )
        .order_by(StockOutput.id.asc())
        .all()
    )


def create_manual_stock_output(repository: FarmRepository, form: dict, *, commit: bool = True, farm_stock_only: bool = False) -> StockOutput:
    input_id = int(form["input_id"])
    quantity = float(form["quantity"])
    if quantity <= 0:
        raise ValueError("Informe uma quantidade valida para a saida manual.")

    lock_stock(repository.db, [input_id])
    input_catalog = repository.get_input_catalog(input_id)
    if not input_catalog:
        raise ValueError("Insumo nao encontrado para a saida manual.")
    if not input_catalog.is_active:
        raise ValueError("Este insumo nao esta mais disponivel para lancamentos.")

    unit = (form.get("unit") or input_catalog.default_unit or "kg").strip()
    farm_id = form.get("farm_id")
    plot_id = form.get("plot_id")
    movement_date = date.fromisoformat(form["movement_date"]) if form.get("movement_date") else today_in_app_timezone()
    season_id = _resolve_season_for_farm(repository, farm_id, movement_date, form.get("season_id"))

    candidate_lots = _find_candidate_lots(repository, input_catalog.id, None, input_catalog.name, unit, farm_id)
    if farm_stock_only:
        candidate_lots = [lot for lot in candidate_lots if lot.farm_id == farm_id]
    candidate_lots = sorted(candidate_lots, key=lambda item: (item.expiration_date or date.max, item.purchase_date or date.max, item.id))
    available = round(sum(_available_stock_for_input(lot) for lot in candidate_lots), 2)
    if quantity > available:
        missing = round(quantity - available, 2)
        raise ValueError(f"Estoque insuficiente. Necessario comprar {missing} {unit} de {input_catalog.name}.")

    output_origin = (form.get("origin") or "manual").strip() or "manual"
    output_reference_type = (form.get("reference_type") or MANUAL_STOCK_OUTPUT_REFERENCE).strip()
    adjustment_reason = (form.get("adjustment_reason") or "").strip() or None
    output = StockOutput(
        input_id=input_catalog.id,
        purchased_input_id=None,
        farm_id=farm_id,
        plot_id=plot_id,
        season_id=season_id,
        movement_date=movement_date,
        quantity=round(quantity, 2),
        unit=unit,
        origin=output_origin,
        reference_type=output_reference_type,
        reference_id=None,
        unit_cost=0,
        total_cost=0,
        notes=form.get("notes"),
        adjustment_reason=adjustment_reason,
    )
    repository.db.add(output)
    repository.db.flush()

    remaining = quantity
    total_cost = 0.0
    for lot in candidate_lots:
        if remaining <= 0:
            break
        lot_available = _available_stock_for_input(lot)
        consumed = min(lot_available, remaining)
        lot_qty = float(lot.total_quantity or 0)
        unit_cost = float(lot.total_cost or 0) / lot_qty if lot_qty > 0 else 0.0
        lot.available_quantity = round(lot_available - consumed, 2)
        allocation = StockOutput(
            input_id=input_catalog.id,
            purchased_input_id=lot.id,
            farm_id=farm_id,
            plot_id=plot_id,
            season_id=season_id,
            movement_date=movement_date,
            quantity=consumed,
            unit=unit,
            origin=output_origin,
            reference_type=MANUAL_STOCK_OUTPUT_ALLOCATION,
            reference_id=output.id,
            unit_cost=round(unit_cost, 4),
            total_cost=round(consumed * unit_cost, 2),
            notes=form.get("notes"),
            adjustment_reason=adjustment_reason,
        )
        repository.db.add(allocation)
        total_cost = round(total_cost + float(allocation.total_cost or 0), 2)
        remaining = round(remaining - consumed, 2)

    # Ajustes apenas corrigem o saldo físico. O custo das alocações fica interno
    # para preservar a baixa dos lotes, sem transformar o ajuste em movimentação financeira.
    if output_reference_type == STOCK_ADJUSTMENT_OUTPUT_REFERENCE:
        output.total_cost = None
        output.unit_cost = None
    else:
        output.total_cost = round(total_cost, 2)
        output.unit_cost = round(total_cost / quantity, 4) if quantity else 0
    repository.db.add(output)
    if commit:
        repository.db.commit()
        repository.db.refresh(output)
    else:
        repository.db.flush()
    return output


def create_stock_adjustment(
    repository: FarmRepository,
    form: dict,
    *,
    commit: bool = True,
) -> tuple[str, PurchasedInput | StockOutput]:
    direction = (form.get("direction") or "").strip().lower()
    reason = (form.get("reason") or "").strip().lower()
    if direction not in {"entrada", "saida"}:
        raise ValueError("Selecione se o ajuste aumenta ou reduz o estoque.")
    if reason not in STOCK_ADJUSTMENT_REASONS:
        raise ValueError("Selecione um motivo válido para o ajuste.")

    input_id = _int_or_none(form.get("input_id"))
    quantity = float(form.get("quantity") or 0)
    if not input_id or quantity <= 0:
        raise ValueError("Informe um insumo e uma quantidade maior que zero.")
    input_catalog = repository.get_input_catalog(input_id)
    if not input_catalog or not input_catalog.is_active:
        raise ValueError("Selecione um insumo ativo para o ajuste.")

    unit = (form.get("unit") or input_catalog.default_unit or "kg").strip()
    if unit != (input_catalog.default_unit or unit).strip():
        raise ValueError("A unidade do ajuste deve seguir a unidade padrão do insumo.")
    farm_id = _int_or_none(form.get("farm_id"))
    movement_date = _date_or_none(form.get("movement_date")) or today_in_app_timezone()
    notes = (form.get("notes") or "").strip() or None

    if direction == "entrada":
        entry = PurchasedInput(
            input_id=input_catalog.id,
            farm_id=farm_id,
            name=input_catalog.name,
            normalized_name=_normalize_input_name(input_catalog.name),
            quantity_purchased=1,
            package_size=round(quantity, 2),
            package_unit=unit,
            unit_price=0,
            purchase_date=movement_date,
            total_quantity=round(quantity, 2),
            available_quantity=round(quantity, 2),
            total_cost=0,
            low_stock_threshold=input_catalog.low_stock_threshold,
            notes=notes,
            payment_condition="a_vista",
            installment_count=1,
            entry_origin=STOCK_ADJUSTMENT_ENTRY_REFERENCE,
            adjustment_reason=reason,
        )
        repository.db.add(entry)
        if commit:
            repository.db.commit()
            repository.db.refresh(entry)
        else:
            repository.db.flush()
        return direction, entry

    output = create_manual_stock_output(
        repository,
        {
            "input_id": input_catalog.id,
            "farm_id": farm_id,
            "movement_date": movement_date.isoformat(),
            "quantity": quantity,
            "unit": unit,
            "notes": notes,
            "origin": "Ajuste de estoque",
            "reference_type": STOCK_ADJUSTMENT_OUTPUT_REFERENCE,
            "adjustment_reason": reason,
        },
        commit=commit,
    )
    return direction, output


def register_stock_inventory(repository: FarmRepository, form: dict, *, commit: bool = True) -> tuple[StockInventorySession, int]:
    farm_id = _int_or_none(form.get("farm_id"))
    if not farm_id:
        raise ValueError("Selecione uma fazenda ativa para iniciar o inventário.")
    inventory_date = _date_or_none(form.get("inventory_date")) or today_in_app_timezone()
    counted_items = form.get("items") or []
    if not counted_items:
        raise ValueError("Informe ao menos uma contagem para concluir o inventário.")

    session = StockInventorySession(
        farm_id=farm_id,
        inventory_date=inventory_date,
        status="completed",
        responsible_name=(form.get("responsible_name") or "").strip() or None,
        notes=(form.get("notes") or "").strip() or None,
    )
    repository.db.add(session)
    repository.db.flush()
    lock_stock(repository.db, [_int_or_none(item.get("input_id")) for item in counted_items])
    adjustments = 0
    processed_input_ids: set[int] = set()

    for item in counted_items:
        input_id = _int_or_none(item.get("input_id"))
        try:
            counted_quantity = round(float(item.get("counted_quantity")), 2)
        except (TypeError, ValueError):
            continue
        if not input_id or counted_quantity < 0:
            raise ValueError("Informe uma contagem válida, maior ou igual a zero.")
        if input_id in processed_input_ids:
            raise ValueError("Cada insumo pode ser contado apenas uma vez por inventário.")
        processed_input_ids.add(input_id)
        catalog = repository.get_input_catalog(input_id)
        if not catalog or not catalog.is_active:
            raise ValueError("O inventário contém um insumo inválido ou inativo.")

        unit = (catalog.default_unit or "kg").strip()
        system_quantity = _catalog_available_stock(repository, catalog.id, farm_id, unit)
        difference = round(counted_quantity - system_quantity, 2)
        inventory_item = StockInventoryItem(
            session_id=session.id,
            input_id=catalog.id,
            system_quantity=system_quantity,
            counted_quantity=counted_quantity,
            difference_quantity=difference,
            unit=unit,
        )
        repository.db.add(inventory_item)
        if not difference:
            continue

        direction, adjustment = create_stock_adjustment(
            repository,
            {
                "direction": "entrada" if difference > 0 else "saida",
                "reason": "inventario",
                "farm_id": farm_id,
                "input_id": catalog.id,
                "movement_date": inventory_date.isoformat(),
                "quantity": abs(difference),
                "unit": unit,
                "notes": (
                    f"Inventário físico #{session.id}: sistema {system_quantity:g} {unit}; "
                    f"contado {counted_quantity:g} {unit}."
                    + (f" {session.notes}" if session.notes else "")
                ),
            },
            commit=False,
        )
        if direction == "entrada":
            inventory_item.adjustment_entry_id = adjustment.id
        else:
            inventory_item.adjustment_output_id = adjustment.id
        adjustments += 1

    if commit:
        repository.db.commit()
        repository.db.refresh(session)
    else:
        repository.db.flush()
    return session, adjustments


def update_manual_stock_output(repository: FarmRepository, output: StockOutput, form: dict) -> StockOutput:
    if output.reference_type != MANUAL_STOCK_OUTPUT_REFERENCE:
        raise ValueError("Este lancamento nao pode ser editado por aqui.")

    new_quantity = float(form["quantity"])
    if new_quantity <= 0:
        raise ValueError("Informe uma quantidade valida para a saida manual.")

    movement_date = date.fromisoformat(form["movement_date"]) if form.get("movement_date") else today_in_app_timezone()
    input_catalog = repository.get_input_catalog(int(output.input_id)) if output.input_id else None
    if not input_catalog or not input_catalog.is_active:
        raise ValueError("Selecione um item válido para a saída manual.")

    target_unit = (form.get("unit") or output.unit or input_catalog.default_unit or "kg").strip()
    target_plot_id = form.get("plot_id")
    target_plot = repository.get_plot(int(target_plot_id)) if target_plot_id else None
    target_farm_id_raw = form.get("farm_id")
    target_farm_id = int(target_farm_id_raw) if target_farm_id_raw not in (None, "", 0, "0") else None
    if target_plot and target_plot.farm_id:
        target_farm_id = target_plot.farm_id

    lock_stock(repository.db, [output.input_id])
    allocations = _manual_stock_output_allocations(repository, output.id)
    if allocations:
        for allocation in allocations:
            if allocation.purchased_input:
                allocation.purchased_input.available_quantity = round(
                    float(allocation.purchased_input.available_quantity or 0) + float(allocation.quantity or 0),
                    2,
                )
                repository.db.add(allocation.purchased_input)
            repository.db.delete(allocation)
        repository.db.flush()
    elif output.purchased_input:
        current_available = float(output.purchased_input.available_quantity or 0)
        output.purchased_input.available_quantity = round(current_available + float(output.quantity or 0), 2)
        repository.db.add(output.purchased_input)
    else:
        raise ValueError("Nao foi possivel localizar os lotes vinculados a esta saida manual.")

    candidate_lots = sorted(
        _find_candidate_lots(repository, input_catalog.id, None, input_catalog.name, target_unit, target_farm_id),
        key=lambda item: (item.expiration_date or date.max, item.purchase_date or date.max, item.id),
    )
    available = round(sum(_available_stock_for_input(lot) for lot in candidate_lots), 2)
    if new_quantity > available:
        missing = round(new_quantity - available, 2)
        raise ValueError(
            f"Estoque insuficiente. Necessario comprar {missing} {target_unit} de {input_catalog.name}."
        )

    remaining = new_quantity
    total_cost = 0.0
    first_lot = None
    for lot in candidate_lots:
        if remaining <= 0:
            break
        lot_available = _available_stock_for_input(lot)
        consumed = min(lot_available, remaining)
        if consumed <= 0:
            continue
        if first_lot is None:
            first_lot = lot
        unit_cost = float(lot.total_cost or 0) / max(float(lot.total_quantity or 0), 1)
        lot.available_quantity = round(lot_available - consumed, 2)
        allocation = StockOutput(
            input_id=input_catalog.id,
            purchased_input_id=lot.id,
            farm_id=target_farm_id,
            plot_id=target_plot.id if target_plot else None,
            season_id=_resolve_season_for_farm(repository, target_farm_id, movement_date, output.season_id),
            movement_date=movement_date,
            quantity=round(consumed, 2),
            unit=target_unit,
            origin="manual",
            reference_type=MANUAL_STOCK_OUTPUT_ALLOCATION,
            reference_id=output.id,
            unit_cost=round(unit_cost, 4),
            total_cost=round(consumed * unit_cost, 2),
            notes=form.get("notes"),
        )
        repository.db.add(lot)
        repository.db.add(allocation)
        total_cost = round(total_cost + float(allocation.total_cost or 0), 2)
        remaining = round(remaining - consumed, 2)

    if first_lot is None:
        available = _catalog_available_stock(repository, input_catalog.id, target_farm_id, target_unit)
        missing = round(new_quantity - available, 2)
        raise ValueError(
            f"Estoque insuficiente. Necessario comprar {missing} {target_unit} de {input_catalog.name}."
        )

    output.input_id = input_catalog.id
    output.purchased_input_id = None
    output.farm_id = target_farm_id
    output.plot_id = target_plot.id if target_plot else None
    output.movement_date = movement_date
    output.season_id = _resolve_season_for_farm(repository, target_farm_id, movement_date, output.season_id)
    output.quantity = round(new_quantity, 2)
    output.unit = target_unit
    output.unit_cost = round(total_cost / new_quantity, 4)
    output.total_cost = round(total_cost, 2)
    output.notes = form.get("notes")
    repository.db.add(output)
    repository.db.commit()
    repository.db.refresh(output)
    return output


def delete_manual_stock_output(repository: FarmRepository, output: StockOutput) -> None:
    if output.reference_type != MANUAL_STOCK_OUTPUT_REFERENCE:
        raise ValueError("Este lancamento esta vinculado a outro modulo e nao pode ser excluido por aqui.")
    lock_stock(repository.db, [output.input_id])
    allocations = _manual_stock_output_allocations(repository, output.id)
    if allocations:
        for allocation in allocations:
            if allocation.purchased_input:
                allocation.purchased_input.available_quantity = round(
                    float(allocation.purchased_input.available_quantity or 0) + float(allocation.quantity or 0),
                    2,
                )
                repository.db.add(allocation.purchased_input)
            repository.db.delete(allocation)
    elif output.purchased_input:
        output.purchased_input.available_quantity = round(
            float(output.purchased_input.available_quantity or 0) + float(output.quantity or 0),
            2,
        )
        repository.db.add(output.purchased_input)
    repository.db.delete(output)
    repository.db.commit()


def _normalize_recipe_dose_mode(value: str | None) -> str:
    mode = (value or "per_ha").strip().lower()
    return mode if mode in {"per_ha", "per_plant", "fixed_plot"} else "per_ha"


def _normalize_recipe_method(value: str | None) -> str:
    method = (value or "fertirrigacao").strip().lower()
    return method if method in {"fertirrigacao", "adubacao_solida", "fertilizacao_foliar"} else "fertirrigacao"


def create_input_recommendation(repository: FarmRepository, form: dict) -> InputRecommendation:
    recommendation = InputRecommendation(
        farm_id=form.get("farm_id"),
        plot_id=form.get("plot_id"),
        application_name=form["application_name"],
        dose_mode=_normalize_recipe_dose_mode(form.get("dose_mode")),
        application_method=_normalize_recipe_method(form.get("application_method")),
        notes=form.get("notes"),
    )
    repository.db.add(recommendation)
    repository.db.flush()
    for item in form.get("items", []):
        input_catalog = repository.get_input_catalog(item["input_id"])
        if not input_catalog or input_catalog.item_type != "insumo_agricola" or not input_catalog.is_active:
            continue
        recommendation.items.append(
            InputRecommendationItem(
                input_id=input_catalog.id,
                unit=item.get("unit") or input_catalog.default_unit,
                quantity=item["quantity"],
            )
        )
    if recommendation.items:
        first_item = recommendation.items[0]
        recommendation.purchased_input_id = None
        recommendation.unit = first_item.unit
        recommendation.quantity_per_hectare = first_item.quantity
    repository.db.add(recommendation)
    repository.db.commit()
    repository.db.refresh(recommendation)
    return recommendation


def update_input_recommendation(repository: FarmRepository, recommendation: InputRecommendation, form: dict) -> InputRecommendation:
    recommendation.farm_id = form.get("farm_id")
    recommendation.plot_id = form.get("plot_id")
    recommendation.application_name = form["application_name"]
    if "dose_mode" in form and form.get("dose_mode"):
        recommendation.dose_mode = _normalize_recipe_dose_mode(form.get("dose_mode"))
    if "application_method" in form and form.get("application_method"):
        recommendation.application_method = _normalize_recipe_method(form.get("application_method"))
    recommendation.notes = form.get("notes")
    recommendation.items.clear()
    repository.db.flush()
    for item in form.get("items", []):
        input_catalog = repository.get_input_catalog(item["input_id"])
        if not input_catalog or input_catalog.item_type != "insumo_agricola" or not input_catalog.is_active:
            continue
        recommendation.items.append(
            InputRecommendationItem(
                input_id=input_catalog.id,
                unit=item.get("unit") or input_catalog.default_unit,
                quantity=item["quantity"],
            )
        )
    first_item = recommendation.items[0] if recommendation.items else None
    recommendation.purchased_input_id = None
    recommendation.unit = first_item.unit if first_item else None
    recommendation.quantity_per_hectare = first_item.quantity if first_item else None
    repository.db.add(recommendation)
    repository.db.commit()
    repository.db.refresh(recommendation)
    return recommendation


def update_fertilization(repository: FarmRepository, fertilization: FertilizationRecord, form: dict) -> FertilizationRecord:
    repository.db.query(IrrigationRecord).filter(
        IrrigationRecord.reference_type == "fertilization_record",
        IrrigationRecord.reference_id == fertilization.id,
        IrrigationRecord.origin == "fertilizacao",
    ).delete(synchronize_session=False)
    _restore_fertilization_stock(repository, fertilization)
    repository.db.flush()
    return _save_fertilization(repository, fertilization, form)


def create_fertilization_schedule(repository: FarmRepository, form: dict) -> FertilizationSchedule:
    plot = repository.get_plot(form["plot_id"])
    scheduled_date = date.fromisoformat(form["scheduled_date"])
    application_method = _normalize_fertilization_application_method(form.get("application_method"))
    duration_minutes = _resolve_fertilization_duration_minutes(application_method, form.get("duration_minutes"))
    schedule = FertilizationSchedule(
        plot_id=form["plot_id"],
        season_id=_resolve_season_for_plot(repository, plot, scheduled_date, form.get("season_id")),
        scheduled_date=scheduled_date,
        status=form.get("status") or "scheduled",
        duration_minutes=duration_minutes,
        application_method=application_method,
        responsible_name=(str(form.get("responsible_name") or "").strip() or None),
        recipe_name=(str(form.get("recipe_name") or "").strip() or None),
        notes=form.get("notes"),
    )
    repository.db.add(schedule)
    repository.db.flush()
    for item in form.get("items", []):
        input_catalog = repository.get_input_catalog(item["input_id"])
        if not input_catalog or input_catalog.item_type != "insumo_agricola" or not input_catalog.is_active:
            continue
        schedule.items.append(
            FertilizationScheduleItem(
                input_id=input_catalog.id,
                purchased_input_id=None,
                name=input_catalog.name,
                unit=item.get("unit") or input_catalog.default_unit,
                quantity=item["quantity"],
            )
        )
    repository.db.add(schedule)
    repository.db.commit()
    repository.db.refresh(schedule)
    return schedule


def update_fertilization_schedule(repository: FarmRepository, schedule: FertilizationSchedule, form: dict) -> FertilizationSchedule:
    previous_record_id = schedule.fertilization_record_id
    next_status = form.get("status") or schedule.status

    if previous_record_id and next_status != "completed":
        existing_record = repository.get_fertilization(previous_record_id)
        if existing_record:
            delete_fertilization(repository, existing_record)
        schedule.fertilization_record_id = None

    plot = repository.get_plot(form["plot_id"])
    scheduled_date = date.fromisoformat(form["scheduled_date"])
    schedule.plot_id = form["plot_id"]
    schedule.season_id = _resolve_season_for_plot(repository, plot, scheduled_date, form.get("season_id"))
    schedule.scheduled_date = scheduled_date
    schedule.status = next_status
    application_method = _normalize_fertilization_application_method(form.get("application_method"))
    schedule.application_method = application_method
    schedule.duration_minutes = _resolve_fertilization_duration_minutes(application_method, form.get("duration_minutes"))
    if "responsible_name" in form:
        schedule.responsible_name = str(form.get("responsible_name") or "").strip() or None
    if "recipe_name" in form:
        schedule.recipe_name = str(form.get("recipe_name") or "").strip() or None
    schedule.notes = form.get("notes")
    schedule.items.clear()
    repository.db.flush()
    for item in form.get("items", []):
        input_catalog = repository.get_input_catalog(item["input_id"])
        if not input_catalog or input_catalog.item_type != "insumo_agricola" or not input_catalog.is_active:
            continue
        schedule.items.append(
            FertilizationScheduleItem(
                input_id=input_catalog.id,
                purchased_input_id=None,
                name=input_catalog.name,
                unit=item.get("unit") or input_catalog.default_unit,
                quantity=item["quantity"],
            )
        )
    repository.db.add(schedule)
    repository.db.commit()
    repository.db.refresh(schedule)

    if previous_record_id and next_status == "completed":
        existing_record = repository.get_fertilization(previous_record_id)
        if existing_record:
            update_fertilization(
                repository,
                existing_record,
                {
                    "plot_id": schedule.plot_id,
                    "application_date": schedule.scheduled_date.isoformat(),
                    "season_id": schedule.season_id,
                    "notes": schedule.notes,
                    "duration_minutes": schedule.duration_minutes,
                    "application_method": schedule.application_method,
                    "responsible_name": schedule.responsible_name,
                    "recipe_name": schedule.recipe_name,
                    "items": [
                        {
                            "input_id": item.input_id,
                            "purchased_input_id": None,
                            "name": item.name or (item.input_catalog.name if item.input_catalog else ""),
                            "unit": item.unit or (item.input_catalog.default_unit if item.input_catalog else ""),
                            "quantity": float(item.quantity or 0),
                        }
                        for item in schedule.items
                    ],
                },
            )
            repository.db.refresh(schedule)
    return schedule


def validate_schedule_stock(
    repository: FarmRepository,
    schedule: FertilizationSchedule,
    *,
    purchased_inputs_cache: list | None = None,
) -> dict:
    entries = (
        purchased_inputs_cache
        if purchased_inputs_cache is not None
        else repository.list_purchased_inputs(include_stock_adjustments=True)
    )
    farm_id = schedule.plot.farm_id if schedule.plot else None
    shortages = []
    for item in schedule.items:
        available = _catalog_available_stock_from_entries(entries, item.input_id, farm_id, item.unit)
        required = float(item.quantity or 0)
        if required > available:
            shortages.append(
                {
                    "name": item.name,
                    "required": round(required, 2),
                    "available": round(available, 2),
                    "missing": round(required - available, 2),
                    "unit": item.unit,
                }
            )
    return {"ok": not shortages, "shortages": shortages}


def conclude_fertilization_schedule(
    repository: FarmRepository,
    schedule: FertilizationSchedule,
    application_date: str | None = None,
    *,
    duration_minutes: int | str | None = None,
    responsible_name: str | None = None,
    notes: str | None = None,
    items_override: list[dict] | None = None,
    commit: bool = True,
) -> FertilizationRecord:
    """Conclui o agendamento: aplicação + baixa do estoque + irrigação (fertirrigação) + restante na agenda.

    ``commit=False`` (app mobile): só ``flush``, para a operação inteira caber na transação de quem chama.
    """
    locked_schedule = repository.lock_fertilization_schedule(schedule.id)
    if not locked_schedule:
        raise ValueError("Agendamento nao encontrado.")
    schedule = locked_schedule
    repository.db.expire(schedule, ["items", "plot", "fertilization_record"])
    if schedule.status == "completed" and schedule.fertilization_record_id:
        existing = repository.get_fertilization(schedule.fertilization_record_id)
        if existing:
            return existing
    if items_override is not None:
        schedule_items = []
        for raw_item in items_override:
            input_id = _int_or_none(raw_item.get("input_id"))
            input_catalog = repository.get_input_catalog(input_id) if input_id else None
            name = (str(raw_item.get("name") or "").strip() or (input_catalog.name if input_catalog else ""))
            unit = (str(raw_item.get("unit") or "").strip() or (input_catalog.default_unit if input_catalog else ""))
            qty = float(raw_item.get("quantity") or 0)
            if name and unit and qty > 0:
                schedule_items.append(
                    {
                        "input_id": input_id,
                        "purchased_input_id": _int_or_none(raw_item.get("purchased_input_id")),
                        "name": name,
                        "unit": unit,
                        "quantity": round(qty, 2),
                    }
                )
    else:
        if not schedule.items:
            raise ValueError("Adicione ao menos um insumo no agendamento.")
        schedule_items = [
            {
                "input_id": item.input_id,
                "purchased_input_id": item.purchased_input_id,
                "name": item.name or (item.input_catalog.name if item.input_catalog else ""),
                "unit": item.unit or (item.input_catalog.default_unit if item.input_catalog else ""),
                "quantity": float(item.quantity or 0),
            }
            for item in schedule.items
            if (item.name or (item.input_catalog.name if item.input_catalog else "")).strip()
            and (item.unit or (item.input_catalog.default_unit if item.input_catalog else "")).strip()
            and float(item.quantity or 0) > 0
        ]
    if not schedule_items:
        raise ValueError("Adicione ao menos um insumo valido no agendamento antes de concluir.")
    app_method = _normalize_fertilization_application_method(schedule.application_method)
    effective_duration = duration_minutes if duration_minutes not in (None, "") else schedule.duration_minutes
    if app_method == FERTILIZATION_METHOD_FERTIRRIGACAO:
        parsed_duration = _int_or_none(effective_duration)
        if not parsed_duration or parsed_duration < 1:
            raise ValueError("Informe a duracao do agendamento (modo Fertirrigacao) antes de concluir.")
        effective_duration = parsed_duration
    else:
        effective_duration = None
    effective_responsible = (
        str(responsible_name).strip() or None
        if responsible_name is not None
        else schedule.responsible_name
    )
    effective_notes = notes if notes is not None else schedule.notes
    record = _save_fertilization(
        repository,
        None,
        {
            "plot_id": schedule.plot_id,
            "application_date": application_date or schedule.scheduled_date.isoformat(),
            "season_id": schedule.season_id,
            "notes": effective_notes,
            "duration_minutes": effective_duration,
            "application_method": schedule.application_method,
            "responsible_name": effective_responsible,
            "recipe_name": schedule.recipe_name,
            "items": schedule_items,
        },
        commit=False,
    )
    leftover = _schedule_leftover_items(schedule, schedule_items) if items_override is not None else []
    schedule.status = "completed"
    schedule.fertilization_record_id = record.id
    if effective_responsible is not None:
        schedule.responsible_name = effective_responsible
    repository.db.add(schedule)
    leftover_schedule = None
    if leftover:
        # O que não foi aplicado continua na agenda, na mesma data planejada, para não sumir do programa.
        applied_on = date.fromisoformat(application_date) if application_date else schedule.scheduled_date
        leftover_schedule = FertilizationSchedule(
            plot_id=schedule.plot_id,
            season_id=schedule.season_id,
            scheduled_date=max(schedule.scheduled_date, applied_on),
            status="scheduled",
            duration_minutes=schedule.duration_minutes,
            application_method=schedule.application_method,
            responsible_name=schedule.responsible_name,
            recipe_name=schedule.recipe_name,
            notes=f"Restante da aplicação de {applied_on.strftime('%d/%m/%Y')}: o que ainda não foi aplicado.",
            items=[FertilizationScheduleItem(**item) for item in leftover],
        )
        repository.db.add(leftover_schedule)
    if commit:
        repository.db.commit()
        repository.db.refresh(schedule)
        repository.db.refresh(record)
    else:
        repository.db.flush()
    record.leftover_schedule = leftover_schedule
    return record


def _schedule_leftover_items(schedule: FertilizationSchedule, applied_items: list[dict]) -> list[dict]:
    """Insumos planejados que ficaram de fora (zerados) numa execução com quantidades reais.

    Dose ajustada em campo (ex.: 90 kg em vez de 100) é decisão do produtor e não vira pendência;
    só o insumo que não foi aplicado continua na agenda, com a quantidade planejada.
    """
    def key(input_id, name):
        return ("id", input_id) if input_id else ("nome", (name or "").strip().lower())

    applied = {key(item.get("input_id"), item.get("name")) for item in applied_items if float(item.get("quantity") or 0) > 0}
    leftover = []
    for item in schedule.items:
        name = item.name or (item.input_catalog.name if item.input_catalog else "")
        planned = round(float(item.quantity or 0), 2)
        if planned > 0 and key(item.input_id, name) not in applied:
            leftover.append({
                "input_id": item.input_id,
                "purchased_input_id": None,
                "name": name,
                "unit": item.unit or (item.input_catalog.default_unit if item.input_catalog else ""),
                "quantity": planned,
            })
    return leftover


def duplicate_fertilization_schedule(
    repository: FarmRepository,
    schedule: FertilizationSchedule,
    target_date: date | None = None,
) -> FertilizationSchedule:
    next_date = target_date or (schedule.scheduled_date + timedelta(days=7))
    return create_fertilization_schedule(
        repository,
        {
            "plot_id": schedule.plot_id,
            "scheduled_date": next_date.isoformat(),
            "season_id": schedule.season_id,
            "status": "scheduled",
            "duration_minutes": schedule.duration_minutes,
            "application_method": schedule.application_method,
            "responsible_name": schedule.responsible_name,
            "recipe_name": schedule.recipe_name,
            "notes": schedule.notes,
            "items": [
                {
                    "input_id": item.input_id,
                    "unit": item.unit,
                    "quantity": float(item.quantity or 0),
                }
                for item in schedule.items
                if item.input_id and float(item.quantity or 0) > 0
            ],
        },
    )


def delete_fertilization(repository: FarmRepository, fertilization: FertilizationRecord) -> None:
    linked_schedules = (
        repository.db.query(FertilizationSchedule)
        .filter(FertilizationSchedule.fertilization_record_id == fertilization.id)
        .all()
    )
    for linked in linked_schedules:
        linked.status = "scheduled"
        linked.fertilization_record_id = None
        repository.db.add(linked)
    repository.db.query(IrrigationRecord).filter(
        IrrigationRecord.reference_type == "fertilization_record",
        IrrigationRecord.reference_id == fertilization.id,
        IrrigationRecord.origin == "fertilizacao",
    ).delete(synchronize_session=False)
    _restore_fertilization_stock(repository, fertilization)
    repository.db.delete(fertilization)
    repository.db.commit()


def delete_fertilization_schedule(repository: FarmRepository, schedule: FertilizationSchedule) -> None:
    if schedule.fertilization_record_id:
        existing_record = repository.get_fertilization(schedule.fertilization_record_id)
        if existing_record:
            delete_fertilization(repository, existing_record)
    repository.db.delete(schedule)
    repository.db.commit()


def create_harvest(repository: FarmRepository, form: dict, area_hectares: float, *, commit: bool = True) -> HarvestRecord:
    harvest_date_value = date.fromisoformat(form["harvest_date"])
    sacks = float(form["sacks_produced"])
    productivity = sacks / area_hectares if area_hectares else 0
    lot_code = str(form.get("lot_code") or "").strip() or next_lot_code(repository.db, form["plot_id"], harvest_date_value.year)
    harvest = HarvestRecord(
        plot_id=form["plot_id"],
        season_id=form.get("season_id"),
        harvest_date=harvest_date_value,
        lot_code=lot_code,
        sacks_produced=sacks,
        productivity_per_hectare=round(productivity, 2),
        harvest_type=form.get("harvest_type"),
        coffee_stage=form.get("coffee_stage"),
        initial_destination=form.get("initial_destination"),
        responsible_name=form.get("responsible_name"),
        work_shift=form.get("work_shift"),
        maturation_percentage=form.get("maturation_percentage"),
        impurity_percentage=form.get("impurity_percentage"),
        input_moisture_percentage=form.get("input_moisture_percentage"),
        volume_count=form.get("volume_count"),
        notes=form.get("notes"),
        measure_unit=form.get("measure_unit"),
        measured_quantity=form.get("measured_quantity"),
        yield_factor=form.get("yield_factor"),
        sacks_estimated=bool(form.get("sacks_estimated")),
        lot_stage=form.get("lot_stage") or "beneficiado",
    )
    if form.get("uuid"):
        harvest.uuid = form["uuid"]  # registro feito no app
    if commit:
        return repository.create(harvest)
    repository.db.add(harvest)
    repository.db.flush()
    return harvest


def _harvest_submission_unchanged(harvest: HarvestRecord, form: dict) -> bool:
    """True se o POST reflete exatamente o registro atual (para colheita travada por comercialização)."""
    harvest_date_value = date.fromisoformat(form["harvest_date"])
    if int(form["plot_id"]) != harvest.plot_id:
        return False
    if harvest_date_value != harvest.harvest_date:
        return False
    new_lot = (
        str(form.get("lot_code") or "").strip()
        or harvest.lot_code
        or f"{harvest_date_value.year}-L{harvest.id:03d}"
    ) or ""
    if new_lot != (harvest.lot_code or ""):
        return False
    if round(float(form["sacks_produced"]), 2) != round(float(harvest.sacks_produced or 0), 2):
        return False
    for key in ("harvest_type", "coffee_stage", "initial_destination"):
        if (str(form.get(key) or "").strip()) != (str(getattr(harvest, key) or "").strip()):
            return False

    def _opt_str(v: object | None) -> str | None:
        if v is None:
            return None
        s = str(v).strip()
        return s if s else None

    if _opt_str(form.get("responsible_name")) != _opt_str(harvest.responsible_name):
        return False
    if _opt_str(form.get("work_shift")) != _opt_str(harvest.work_shift):
        return False

    def _opt_pct(form_v: object | None, harvest_v: object | None) -> bool:
        fv = round(float(form_v), 2) if form_v is not None else None
        hv = round(float(harvest_v), 2) if harvest_v is not None else None
        return fv == hv

    if not _opt_pct(form.get("maturation_percentage"), harvest.maturation_percentage):
        return False
    if not _opt_pct(form.get("impurity_percentage"), harvest.impurity_percentage):
        return False
    if not _opt_pct(form.get("input_moisture_percentage"), harvest.input_moisture_percentage):
        return False

    f_vol = form.get("volume_count")
    h_vol = harvest.volume_count
    f_i = None if f_vol is None else int(f_vol)
    h_i = None if h_vol is None else int(h_vol)
    if f_i != h_i:
        return False

    if (str(form.get("notes") or "").strip()) != (str(harvest.notes or "").strip()):
        return False
    return True


def update_harvest(
    repository: FarmRepository,
    harvest: HarvestRecord,
    form: dict,
    area_hectares: float,
) -> HarvestRecord:
    if repository.harvest_has_commercializations(harvest.id):
        if not _harvest_submission_unchanged(harvest, form):
            raise ValueError(
                "Este lote possui comercializacao vinculada. Nenhum dado da colheita pode ser alterado."
            )
        return harvest
    harvest_date_value = date.fromisoformat(form["harvest_date"])
    new_sacks = float(form["sacks_produced"])
    sacks = new_sacks
    productivity = sacks / area_hectares if area_hectares else 0
    return repository.update(
        harvest,
        {
            "plot_id": form["plot_id"],
            "harvest_date": harvest_date_value,
            "lot_code": (str(form.get("lot_code") or "").strip() or harvest.lot_code or f"{harvest_date_value.year}-L{harvest.id:03d}"),
            "sacks_produced": sacks,
            "productivity_per_hectare": round(productivity, 2),
            "harvest_type": form.get("harvest_type"),
            "coffee_stage": form.get("coffee_stage"),
            "initial_destination": form.get("initial_destination"),
            "responsible_name": form.get("responsible_name"),
            "work_shift": form.get("work_shift"),
            "maturation_percentage": form.get("maturation_percentage"),
            "impurity_percentage": form.get("impurity_percentage"),
            "input_moisture_percentage": form.get("input_moisture_percentage"),
            "volume_count": form.get("volume_count"),
            "notes": form.get("notes"),
            **{key: form[key] for key in ("measure_unit", "measured_quantity", "yield_factor", "sacks_estimated", "lot_stage")
               if key in form},
        },
    )


def create_pest_incident(repository: FarmRepository, form: dict) -> PestIncident:
    status_val = (form.get("status") or "ativa").strip().lower()
    if status_val not in {"ativa", "em_tratamento", "monitoramento", "controlada"}:
        status_val = "ativa"
    occ_date = date.fromisoformat(form["occurrence_date"])
    resolved_date = form.get("resolved_date")
    if status_val == "controlada" and not resolved_date:
        resolved_date = occ_date
    return repository.create(
        PestIncident(
            plot_id=form["plot_id"],
            occurrence_date=occ_date,
            category=form["category"],
            name=form["name"],
            severity=form["severity"],
            status=status_val,
            incidence_pct=form.get("incidence_pct"),
            reinspection_date=form.get("reinspection_date"),
            resolved_date=resolved_date,
            treatment=form.get("treatment"),
            notes=form.get("notes"),
            photo_filename=form.get("photo_filename"),
            photo_content_type=form.get("photo_content_type"),
            photo_data=form.get("photo_data"),
        )
    )


def update_pest_incident(repository: FarmRepository, incident: PestIncident, form: dict) -> PestIncident:
    status_val = (form.get("status") or incident.status or "ativa").strip().lower()
    if status_val not in {"ativa", "em_tratamento", "monitoramento", "controlada"}:
        status_val = "ativa"
    payload = {
        "plot_id": form["plot_id"],
        "occurrence_date": date.fromisoformat(form["occurrence_date"]),
        "category": form["category"],
        "name": form["name"],
        "severity": form["severity"],
        "status": status_val,
        "incidence_pct": form.get("incidence_pct"),
        "treatment": form.get("treatment"),
        "notes": form.get("notes"),
    }
    if status_val == "controlada" and not incident.resolved_date:
        payload["resolved_date"] = form.get("resolved_date") or date.today()
    elif status_val != "controlada":
        payload["resolved_date"] = None
    if form.get("photo_data") is not None:
        payload["photo_filename"] = form.get("photo_filename")
        payload["photo_content_type"] = form.get("photo_content_type")
        payload["photo_data"] = form.get("photo_data")
    return repository.update(incident, payload)


def create_agronomic_profile(repository: FarmRepository, form: dict) -> AgronomicProfile:
    return repository.create(
        AgronomicProfile(
            farm_id=form["farm_id"],
            culture=form["culture"],
            region=form["region"],
            climate=form.get("climate"),
            soil_type=form.get("soil_type"),
            irrigation_system=form.get("irrigation_system"),
            plant_spacing=form.get("plant_spacing"),
            drip_spacing=form.get("drip_spacing"),
            fertilizers_used=form.get("fertilizers_used"),
            crop_stage=form.get("crop_stage"),
            common_pests=form.get("common_pests"),
            cultivar=form.get("cultivar"),
            production_system=form.get("production_system"),
            altitude_meters=form.get("altitude_meters"),
            terrain_slope=form.get("terrain_slope"),
            sun_exposure=form.get("sun_exposure"),
            target_productivity_sacks_per_ha=form.get("target_productivity_sacks_per_ha"),
            last_liming_date=form.get("last_liming_date"),
            last_gypsum_date=form.get("last_gypsum_date"),
            last_organic_matter_date=form.get("last_organic_matter_date"),
            pruning_history=form.get("pruning_history"),
            current_limitations=form.get("current_limitations"),
        )
    )


def update_agronomic_profile(repository: FarmRepository, profile: AgronomicProfile, form: dict) -> AgronomicProfile:
    return repository.update(
        profile,
        {
            "farm_id": form["farm_id"],
            "culture": form["culture"],
            "region": form["region"],
            "climate": form.get("climate"),
            "soil_type": form.get("soil_type"),
            "irrigation_system": form.get("irrigation_system"),
            "plant_spacing": form.get("plant_spacing"),
            "drip_spacing": form.get("drip_spacing"),
            "fertilizers_used": form.get("fertilizers_used"),
            "crop_stage": form.get("crop_stage"),
            "common_pests": form.get("common_pests"),
            "cultivar": form.get("cultivar"),
            "production_system": form.get("production_system"),
            "altitude_meters": form.get("altitude_meters"),
            "terrain_slope": form.get("terrain_slope"),
            "sun_exposure": form.get("sun_exposure"),
            "target_productivity_sacks_per_ha": form.get("target_productivity_sacks_per_ha"),
            "last_liming_date": form.get("last_liming_date"),
            "last_gypsum_date": form.get("last_gypsum_date"),
            "last_organic_matter_date": form.get("last_organic_matter_date"),
            "pruning_history": form.get("pruning_history"),
            "current_limitations": form.get("current_limitations"),
        },
    )


def _available_stock_for_input(purchased_input: PurchasedInput | None) -> float:
    return float(purchased_input.available_quantity if purchased_input and purchased_input.available_quantity is not None else 0)


def _resolve_season_for_plot(
    repository: FarmRepository,
    plot: Plot | None,
    movement_date: date,
    season_id: int | None = None,
) -> int | None:
    if not plot or not plot.farm_id:
        return None
    if season_id:
        season = repository.get_crop_season(season_id)
        if (
            season
            and season.farm_id == plot.farm_id
            and season.start_date <= movement_date <= season.end_date
            and (season.variety_id is None or season.variety_id == plot.variety_id)
        ):
            return season.id
    for season in repository.list_crop_seasons(farm_id=plot.farm_id):
        if season.start_date <= movement_date <= season.end_date:
            if season.variety_id is not None and season.variety_id != plot.variety_id:
                continue
            return season.id
    return None


def _resolve_season_for_farm(
    repository: FarmRepository,
    farm_id: int | None,
    movement_date: date,
    season_id: int | None = None,
) -> int | None:
    if not farm_id:
        return None
    if season_id:
        season = repository.get_crop_season(season_id)
        if season and season.farm_id == farm_id and season.start_date <= movement_date <= season.end_date:
            return season.id
    for season in repository.list_crop_seasons(farm_id=farm_id):
        if season.start_date <= movement_date <= season.end_date:
            return season.id
    return None


def _current_average_cost(repository: FarmRepository, farm_id: int | None, input_name: str, unit: str) -> float:
    input_id = None
    normalized_name = _normalize_input_name(input_name)
    org_id = _resolve_organization_id_for_farm(repository, farm_id)
    if normalized_name:
        catalog = repository.get_input_catalog_by_normalized_name(normalized_name, organization_id=org_id)
        input_id = catalog.id if catalog else None
    lots = [
        item for item in repository.list_purchased_inputs(include_stock_adjustments=True)
        if item.input_id == input_id
        and item.package_unit == unit
        and (farm_id is None or item.farm_id in (None, farm_id))
        and (not item.expiration_date or item.expiration_date >= today_in_app_timezone())
        and _available_stock_for_input(item) > 0
    ]
    total_quantity = sum(_available_stock_for_input(item) for item in lots)
    total_value = sum(_available_stock_for_input(item) * (float(item.total_cost or 0) / max(float(item.total_quantity or 0), 1)) for item in lots)
    return round(total_value / total_quantity, 4) if total_quantity else 0


def _find_candidate_lots(repository: FarmRepository, input_id: int | None, purchased_input_id: int | None, name: str | None, unit: str, farm_id: int | None) -> list[PurchasedInput]:
    today = today_in_app_timezone()
    purchased_inputs = [
        item
        for item in repository.list_purchased_inputs(include_stock_adjustments=True)
        if not item.expiration_date or item.expiration_date >= today
    ]
    target_input_id = input_id
    if target_input_id is None and purchased_input_id:
        direct = next((item for item in purchased_inputs if item.id == purchased_input_id), None)
        target_input_id = direct.input_id if direct else None
    if target_input_id is None and name:
        org_id = _resolve_organization_id_for_farm(repository, farm_id)
        catalog = repository.get_input_catalog_by_normalized_name(_normalize_input_name(name), organization_id=org_id)
        target_input_id = catalog.id if catalog else None
    return [
        item for item in purchased_inputs
        if item.input_id == target_input_id and item.package_unit == unit and (farm_id is None or item.farm_id in (None, farm_id)) and _available_stock_for_input(item) > 0
    ]


def _deduct_stock(repository: FarmRepository, fertilization_item: FertilizationItem, farm_id: int | None, requested_quantity: float) -> tuple[float, float]:
    candidate_lots = _find_candidate_lots(
        repository,
        fertilization_item.input_id,
        fertilization_item.purchased_input_id,
        fertilization_item.name,
        fertilization_item.unit,
        farm_id,
    )
    if not fertilization_item.input_id and candidate_lots:  # item antigo, achado pelo nome ou pelo lote
        lock_stock(repository.db, [candidate_lots[0].input_id])
        candidate_lots = [lot for lot in candidate_lots if _available_stock_for_input(lot) > 0]
    candidate_lots = sorted(candidate_lots, key=lambda item: (item.expiration_date or date.max, item.purchase_date or date.max, item.id))
    total_available = sum(_available_stock_for_input(item) for item in candidate_lots)
    if requested_quantity > total_available:
        missing = round(requested_quantity - total_available, 2)
        raise ValueError(f"Estoque insuficiente para {fertilization_item.name}. Necessario comprar {missing} {fertilization_item.unit}.")

    average_cost = _current_average_cost(repository, farm_id, fertilization_item.name, fertilization_item.unit)
    remaining = requested_quantity
    total_cost = 0.0
    output_input_id = fertilization_item.input_id
    for lot in candidate_lots:
        if remaining <= 0:
            break
        lot_available = _available_stock_for_input(lot)
        consumed = min(lot_available, remaining)
        unit_cost = float(lot.total_cost or 0) / max(float(lot.total_quantity or 0), 1)
        lot.available_quantity = round(lot_available - consumed, 2)
        allocation_total_cost = round(consumed * unit_cost, 2)
        fertilization_item.stock_allocations.append(
            FertilizationStockAllocation(
                purchased_input_id=lot.id,
                quantity_used=consumed,
                unit_cost=round(unit_cost, 4),
                total_cost=allocation_total_cost,
            )
        )
        total_cost = round(total_cost + allocation_total_cost, 2)
        output_input_id = output_input_id or lot.input_id
        remaining = round(remaining - consumed, 2)
        if fertilization_item.purchased_input_id is None:
            fertilization_item.purchased_input_id = lot.id

    unit_cost = round(total_cost / requested_quantity, 4) if requested_quantity else round(average_cost, 4)
    repository.db.add(
        StockOutput(
            input_id=output_input_id,
            purchased_input_id=fertilization_item.purchased_input_id,
            farm_id=farm_id,
            plot_id=fertilization_item.fertilization.plot_id if fertilization_item.fertilization else None,
            season_id=fertilization_item.fertilization.season_id if fertilization_item.fertilization else None,
            movement_date=fertilization_item.fertilization.application_date if fertilization_item.fertilization else today_in_app_timezone(),
            quantity=requested_quantity,
            unit=fertilization_item.unit,
            origin="fertilizacao",
            reference_type="fertilization_item",
            reference_id=fertilization_item.id,
            unit_cost=unit_cost,
            total_cost=round(total_cost, 2),
            notes=fertilization_item.name,
        )
    )

    return unit_cost, round(total_cost, 2)


def _restore_fertilization_stock(repository: FarmRepository, fertilization: FertilizationRecord) -> None:
    item_ids = [item.id for item in fertilization.items if item.id]
    lock_stock(repository.db, [a.purchased_input.input_id for item in fertilization.items for a in item.stock_allocations if a.purchased_input])
    for item in fertilization.items:
        for allocation in item.stock_allocations:
            if allocation.purchased_input:
                current_available = float(allocation.purchased_input.available_quantity or 0)
                allocation.purchased_input.available_quantity = round(current_available + float(allocation.quantity_used or 0), 2)
        item.stock_allocations.clear()
    if item_ids or fertilization.id:
        for output in repository.list_stock_outputs():
            if (
                output.reference_type == "fertilization_item"
                and output.reference_id in item_ids
            ) or (
                output.reference_type == "fertilization_record"
                and output.reference_id == fertilization.id
            ):
                repository.db.delete(output)


def _save_fertilization(repository: FarmRepository, fertilization: FertilizationRecord | None, form: dict, *, commit: bool = True) -> FertilizationRecord:
    items = _normalize_fertilization_items(form.get("items"), form.get("area_hectares"))
    plot = repository.get_plot(form["plot_id"])
    if not plot:
        raise ValueError("Setor nao encontrado para fertilizacao.")
    application_date = date.fromisoformat(form["application_date"])
    season_id = _resolve_season_for_plot(repository, plot, application_date, form.get("season_id"))
    product, dose = _fertilization_summary(items)
    application_method = _normalize_fertilization_application_method(form.get("application_method"))
    duration_minutes = _resolve_fertilization_duration_minutes(application_method, form.get("duration_minutes"))
    record = fertilization or FertilizationRecord(
        plot_id=form["plot_id"],
        season_id=season_id,
        application_date=application_date,
        product=product,
        dose=dose,
        cost=0,
        duration_minutes=duration_minutes,
        application_method=application_method,
        responsible_name=(str(form.get("responsible_name") or "").strip() or None),
        recipe_name=(str(form.get("recipe_name") or "").strip() or None),
        notes=form.get("notes"),
    )
    record.plot_id = form["plot_id"]
    record.season_id = season_id
    record.application_date = application_date
    record.product = product
    record.dose = dose
    record.duration_minutes = duration_minutes
    record.application_method = application_method
    if "responsible_name" in form:
        record.responsible_name = str(form.get("responsible_name") or "").strip() or None
    if "recipe_name" in form:
        record.recipe_name = str(form.get("recipe_name") or "").strip() or None
    record.notes = form.get("notes")
    if fertilization:
        record.items.clear()
        repository.db.flush()
    repository.db.add(record)
    repository.db.flush()

    total_cost = Decimal("0")
    lock_stock(repository.db, [item.get("input_id") for item in items])
    for item in items:
        if item.get("input_id"):
            input_catalog = repository.get_input_catalog(item["input_id"])
            if not input_catalog or input_catalog.item_type != "insumo_agricola" or not input_catalog.is_active:
                raise ValueError("Selecione apenas insumos agrícolas válidos para a fertilização.")
        fertilization_item = FertilizationItem(
            fertilization_record_id=record.id,
            input_id=item.get("input_id"),
            purchased_input_id=item.get("purchased_input_id"),
            name=item["name"],
            unit=item["unit"],
            quantity_per_hectare=item["quantity_per_hectare"],
            total_quantity=item["total_quantity"],
        )
        repository.db.add(fertilization_item)
        repository.db.flush()
        unit_cost, item_total_cost = _deduct_stock(repository, fertilization_item, plot.farm_id, float(item["total_quantity"]))
        fertilization_item.unit_cost = unit_cost
        fertilization_item.total_cost = item_total_cost
        total_cost += Decimal(str(item_total_cost))

    record.cost = round(float(total_cost), 2)
    repository.db.add(record)

    if application_method == FERTILIZATION_METHOD_FERTIRRIGACAO and duration_minutes:
        calculated_volume = calculate_irrigation_volume(plot, duration_minutes)
        if calculated_volume is not None:
            repository.db.add(
                IrrigationRecord(
                    plot_id=plot.id,
                    irrigation_date=application_date,
                    volume_liters=calculated_volume,
                    duration_minutes=duration_minutes,
                    origin="fertilizacao",
                    reference_type="fertilization_record",
                    reference_id=record.id,
                    notes=f"Irrigacao automatica durante fertilizacao ({record.product}).",
                )
            )

    if commit:
        repository.db.commit()
        repository.db.refresh(record)
    else:
        repository.db.flush()
    return record


def create_fertilization(repository: FarmRepository, form: dict) -> FertilizationRecord:
    return _save_fertilization(repository, None, form)


def create_soil_analysis(repository: FarmRepository, form: dict) -> SoilAnalysis:
    return repository.create(
        SoilAnalysis(
            farm_id=form["farm_id"],
            plot_id=form["plot_id"],
            analysis_date=date.fromisoformat(form["analysis_date"]),
            laboratory=form["laboratory"],
            ph=form.get("ph"),
            organic_matter=form.get("organic_matter"),
            phosphorus=form.get("phosphorus"),
            potassium=form.get("potassium"),
            calcium=form.get("calcium"),
            magnesium=form.get("magnesium"),
            aluminum=form.get("aluminum"),
            h_al=form.get("h_al"),
            ctc=form.get("ctc"),
            base_saturation=form.get("base_saturation"),
            laboratory_metadata=form.get("laboratory_metadata"),
            observations=form.get("observations"),
            pdf_filename=form.get("pdf_filename"),
            pdf_content_type=form.get("pdf_content_type"),
            pdf_data=form.get("pdf_data"),
            liming_need_t_ha=form.get("liming_need_t_ha"),
            npk_recommendation=form.get("npk_recommendation"),
            micronutrient_recommendation=form.get("micronutrient_recommendation"),
            ai_recommendation=form.get("ai_recommendation"),
            ai_status=form.get("ai_status"),
            ai_model=form.get("ai_model"),
            ai_error=form.get("ai_error"),
            ai_generated_at=form.get("ai_generated_at"),
        )
    )


def update_soil_analysis(repository: FarmRepository, analysis: SoilAnalysis, form: dict) -> SoilAnalysis:
    return repository.update(
        analysis,
        {
            "farm_id": form["farm_id"],
            "plot_id": form["plot_id"],
            "analysis_date": date.fromisoformat(form["analysis_date"]),
            "laboratory": form["laboratory"],
            "ph": form.get("ph"),
            "organic_matter": form.get("organic_matter"),
            "phosphorus": form.get("phosphorus"),
            "potassium": form.get("potassium"),
            "calcium": form.get("calcium"),
            "magnesium": form.get("magnesium"),
            "aluminum": form.get("aluminum"),
            "h_al": form.get("h_al"),
            "ctc": form.get("ctc"),
            "base_saturation": form.get("base_saturation"),
            "laboratory_metadata": form.get("laboratory_metadata"),
            "observations": form.get("observations"),
            "pdf_filename": form.get("pdf_filename"),
            "pdf_content_type": form.get("pdf_content_type"),
            "pdf_data": form.get("pdf_data"),
            "liming_need_t_ha": form.get("liming_need_t_ha"),
            "npk_recommendation": form.get("npk_recommendation"),
            "micronutrient_recommendation": form.get("micronutrient_recommendation"),
            "ai_status": "outdated" if analysis.ai_recommendation else analysis.ai_status,
        },
    )


def normalize_geojson(raw_text: str | None) -> str | None:
    if not raw_text:
        return None
    normalized = raw_text.strip()
    if not normalized:
        return None
    try:
        parsed = json.loads(normalized)
    except json.JSONDecodeError:
        return None
    if isinstance(parsed, dict) and parsed.get("type") == "FeatureCollection":
        features = parsed.get("features") or []
        if not features:
            return None
        first_feature = features[0]
        if isinstance(first_feature, dict):
            geometry = first_feature.get("geometry")
            return json.dumps(geometry) if geometry else None
        return None
    if isinstance(parsed, dict) and parsed.get("type") == "Feature":
        geometry = parsed.get("geometry")
        return json.dumps(geometry) if geometry else None
    return json.dumps(parsed)


def normalize_kml_to_geojson(raw_text: str | None) -> str | None:
    """Converte um polígono KML (<coordinates>) em GeoJSON Polygon normalizado."""
    if not raw_text:
        return None
    text = raw_text.lstrip("\ufeff").strip()
    if not text or "<" not in text:
        return None
    upper = text.upper()
    if "<!DOCTYPE" in upper or "<!ENTITY" in upper:
        return None
    try:
        root = ET.fromstring(text)
    except ET.ParseError:
        return None

    def _parse_coord_blob(blob: str) -> list[list[float]]:
        pts: list[list[float]] = []
        for token in (blob or "").replace("\n", " ").replace("\t", " ").split():
            parts = token.split(",")
            if len(parts) < 2:
                continue
            try:
                lng = float(parts[0])
                lat = float(parts[1])
            except ValueError:
                continue
            if -180.0 <= lng <= 180.0 and -90.0 <= lat <= 90.0:
                pts.append([lng, lat])
        return pts

    # Prioriza Polygon -> outerBoundaryIs -> LinearRing -> coordinates; fallback para qualquer <coordinates>
    coord_texts: list[str] = []
    for elem in root.iter():
        tag = elem.tag.split("}")[-1].lower()
        if tag == "outerboundaryis":
            for child in elem.iter():
                if child.tag.split("}")[-1].lower() == "coordinates" and (child.text or "").strip():
                    coord_texts.append(child.text)
    if not coord_texts:
        for elem in root.iter():
            if elem.tag.split("}")[-1].lower() == "coordinates" and (elem.text or "").strip():
                coord_texts.append(elem.text)

    for blob in coord_texts:
        pts = _parse_coord_blob(blob)
        if len(pts) >= 3:
            if pts[0] != pts[-1]:
                pts.append(pts[0])
            if len(pts) >= 4:
                return json.dumps({"type": "Polygon", "coordinates": [pts]})
    return None


def extract_geojson_file(raw_bytes: bytes | None) -> str | None:
    if not raw_bytes:
        return None
    try:
        decoded = raw_bytes.decode("utf-8")
    except UnicodeDecodeError:
        decoded = raw_bytes.decode("latin-1")
    parsed = normalize_geojson(decoded)
    if parsed is not None:
        return parsed
    return normalize_kml_to_geojson(decoded)


def estimate_geojson_centroid(geojson_text: str | None) -> tuple[float | None, float | None]:
    if not geojson_text:
        return None, None
    try:
        geometry = json.loads(geojson_text)
    except json.JSONDecodeError:
        return None, None

    coordinates = _flatten_coordinates(geometry.get("coordinates"))
    if not coordinates:
        return None, None

    longitudes = [point[0] for point in coordinates]
    latitudes = [point[1] for point in coordinates]
    return round(sum(latitudes) / len(latitudes), 6), round(sum(longitudes) / len(longitudes), 6)


def calculate_geojson_area_hectares(geojson_text: str | None) -> float | None:
    if not geojson_text:
        return None
    try:
        geometry = json.loads(geojson_text)
    except json.JSONDecodeError:
        return None

    geometry_type = geometry.get("type")
    coordinates = geometry.get("coordinates") or []
    rings: list[list[tuple[float, float]]] = []
    if geometry_type == "Polygon":
        if coordinates:
            rings.append(_flatten_coordinates(coordinates[0]))
    elif geometry_type == "MultiPolygon":
        for polygon in coordinates:
            if polygon:
                rings.append(_flatten_coordinates(polygon[0]))

    areas = [_polygon_area_hectares(ring) for ring in rings if len(ring) >= 3]
    valid_areas = [area for area in areas if area > 0]
    return round(sum(valid_areas), 4) if valid_areas else None


AREA_DIVERGENCE_TOLERANCE_PCT = 5.0


def evaluate_area_divergence(
    declared_area: float | None,
    geojson_text: str | None,
    *,
    tolerance_pct: float = AREA_DIVERGENCE_TOLERANCE_PCT,
) -> dict:
    """Compara área declarada vs. área calculada do polígono com tolerância percentual (padrão 5%)."""
    declared = float(declared_area or 0)
    polygon_area = calculate_geojson_area_hectares(geojson_text)
    if declared <= 0 or polygon_area is None or polygon_area <= 0:
        return {
            "divergent": False,
            "declared_area": round(declared, 2),
            "polygon_area": round(polygon_area, 2) if polygon_area else None,
            "diff_pct": None,
            "tolerance_pct": tolerance_pct,
        }
    diff_pct = abs(polygon_area - declared) / declared * 100.0
    return {
        "divergent": diff_pct > tolerance_pct + 1e-9,
        "declared_area": round(declared, 2),
        "polygon_area": round(polygon_area, 2),
        "diff_pct": round(diff_pct, 1),
        "tolerance_pct": tolerance_pct,
    }


def calculate_irrigation_volume(plot: Plot, duration_minutes: int) -> float | None:
    if not plot or not duration_minutes:
        return None
    hours = duration_minutes / 60

    if plot.irrigation_type == "gotejo":
        if not (
            plot.irrigation_line_count
            and plot.irrigation_line_length_meters
            and plot.drip_spacing_meters
            and plot.drip_liters_per_hour
        ):
            return None
        emitters_per_line = float(plot.irrigation_line_length_meters) / float(plot.drip_spacing_meters)
        total_emitters = float(plot.irrigation_line_count) * emitters_per_line
        return round(total_emitters * float(plot.drip_liters_per_hour) * hours, 2)

    if plot.irrigation_type == "aspersor":
        if not (plot.sprinkler_count and plot.sprinkler_liters_per_hour):
            return None
        return round(float(plot.sprinkler_count) * float(plot.sprinkler_liters_per_hour) * hours, 2)

    return None


def calculate_soil_recommendations(form: dict) -> dict:
    ph = _float(form.get("ph"))
    phosphorus = _float(form.get("phosphorus"))
    potassium = _float(form.get("potassium"))
    organic_matter = _float(form.get("organic_matter"))
    ctc = _float(form.get("ctc"))
    base_saturation = _float(form.get("base_saturation"))

    liming_need = None
    if ctc is not None and base_saturation is not None:
        liming_need = max(0.0, ((60 - base_saturation) / 100) * ctc * 2)
    elif ph is not None and ph < 5.5:
        liming_need = round((5.5 - ph) * 1.6, 2)

    npk_parts = []
    if phosphorus is not None:
        if phosphorus < 12:
            npk_parts.append("Elevar fosforo com formulacao rica em P, priorizando MAP ou fosfatado de alta solubilidade.")
        elif phosphorus < 20:
            npk_parts.append("Manutencao moderada de fosforo, ajustando pela meta produtiva do setor.")
        else:
            npk_parts.append("Fosforo em faixa satisfatoria para manutencao.")
    if potassium is not None:
        if potassium < 120:
            npk_parts.append("Reforcar potassio com NPK de cobertura ou fertirrigacao potassica.")
        elif potassium < 180:
            npk_parts.append("Potassio em faixa intermediaria, manter reposicao parcelada.")
        else:
            npk_parts.append("Potassio adequado para manutencao.")
    if organic_matter is not None:
        if organic_matter < 2.5:
            npk_parts.append("Associar materia organica e nitrogenio de arranque para estimular raiz e brotacao.")
        else:
            npk_parts.append("Materia organica favorece resposta a adubacao nitrogenada parcelada.")

    micronutrients = []
    if ph is not None and ph < 5.3:
        micronutrients.append("Monitorar Boro e Zinco apos correcao de acidez.")
    if ph is not None and ph > 6.4:
        micronutrients.append("Atencao a possiveis limitacoes de Zinco, Boro e Manganes em pH mais alto.")
    if organic_matter is not None and organic_matter < 2.0:
        micronutrients.append("Considerar programa com micronutrientes foliares e fontes organicas.")
    if not micronutrients:
        micronutrients.append("Micronutrientes em manutencao, com foco em Boro e Zinco conforme diagnostico foliar.")

    return {
        "liming_need_t_ha": round(liming_need, 2) if liming_need is not None else None,
        "npk_recommendation": " ".join(npk_parts) if npk_parts else "Definir NPK conforme produtividade alvo e historico do setor.",
        "micronutrient_recommendation": " ".join(micronutrients),
    }


def _flatten_coordinates(value) -> list[tuple[float, float]]:
    if not isinstance(value, list):
        return []
    if len(value) >= 2 and all(isinstance(item, (int, float)) for item in value[:2]):
        return [(float(value[0]), float(value[1]))]

    coordinates: list[tuple[float, float]] = []
    for item in value:
        coordinates.extend(_flatten_coordinates(item))
    return coordinates


def _float(value):
    return float(value) if value is not None else None


def _normalize_fertilization_items(items: list[dict] | None, area_hectares: float | None) -> list[dict]:
    normalized: list[dict] = []
    grouped: dict[tuple, dict] = {}
    for item in items or []:
        name = (item.get("name") or "").strip()
        unit = (item.get("unit") or "").strip()
        quantity = item.get("quantity")
        if not name or not unit or quantity in (None, ""):
            continue
        quantity_value = round(float(quantity), 2)
        key = (item.get("input_id"), item.get("purchased_input_id"), name.lower(), unit.lower())
        if key in grouped:
            grouped_item = grouped[key]
            grouped_item["quantity_per_hectare"] = round(float(grouped_item["quantity_per_hectare"] or 0) + quantity_value, 2)
            grouped_item["total_quantity"] = round(float(grouped_item["total_quantity"] or 0) + quantity_value, 2)
            continue
        grouped[key] = {
            "input_id": item.get("input_id"),
            "purchased_input_id": item.get("purchased_input_id"),
            "name": name,
            "unit": unit,
            "quantity_per_hectare": quantity_value,
            "total_quantity": quantity_value,
        }
        normalized.append(grouped[key])
    return normalized


def _fertilization_summary(items: list[dict]) -> tuple[str, str]:
    if not items:
        return "Aplicacao sem itens", "-"
    first = items[0]
    if len(items) == 1:
        return first["name"], f'{first["quantity_per_hectare"]:.2f} {first["unit"]}'
    return f'{len(items)} insumos aplicados', f'{first["quantity_per_hectare"]:.2f} {first["unit"]} + {len(items) - 1} item(ns)'


def _polygon_area_hectares(points: list[tuple[float, float]]) -> float:
    if len(points) < 3:
        return 0.0
    if points[0] == points[-1]:
        points = points[:-1]
    avg_lat = sum(lat for _, lat in points) / len(points)
    meters_per_degree_lat = 111_320
    meters_per_degree_lng = 111_320 * math.cos(math.radians(avg_lat))
    projected = [(lng * meters_per_degree_lng, lat * meters_per_degree_lat) for lng, lat in points]
    area = 0.0
    for index, (x1, y1) in enumerate(projected):
        x2, y2 = projected[(index + 1) % len(projected)]
        area += (x1 * y2) - (x2 * y1)
    return abs(area) / 2 / 10_000
