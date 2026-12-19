import logging
import secrets
from datetime import date

from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.core.security import get_password_hash
from app.db.base import Base
from app.db.session import engine
import app.models.map_tile_usage  # noqa: F401  (tabela do controle de tiles da Análise de área)
import app.models.area_report  # noqa: F401  (laudos em PDF da Análise de área)
import app.models.area_record  # noqa: F401  (clientes, imóveis e laudos salvos da Análise de área)
from app.models import (
    AgronomicProfile,
    AuditLog,
    BackupAutomationSetting,
    BackupRun,
    CoffeeCommercializationRecord,
    CoffeeQuote,
    CoffeeVariety,
    CropSeason,
    EquipmentAsset,
    EquipmentAssetAttachment,
    Farm,
    FarmAttachment,
    FinanceAccount,
    FinanceCreditCard,
    FinanceCustomBank,
    FinanceTransaction,
    FinanceTransactionAttachment,
    FertilizationItem,
    FertilizationSchedule,
    FertilizationScheduleItem,
    FertilizationStockAllocation,
    FertilizationRecord,
    HarvestRecord,
    InputCatalog,
    InputRecommendation,
    InputRecommendationItem,
    IrrigationRecord,
    LoginVerificationCode,
    Organization,
    PasswordChangeVerification,
    Permission,
    PasswordResetToken,
    PestIncident,
    Plot,
    PlotAttachment,
    Role,
    PurchasedInput,
    PurchasedInputAttachment,
    RainfallRecord,
    SoilAnalysis,
    StockOutput,
    TrustedBrowserToken,
    User,
)
from app.services.email_service import send_bootstrap_admin_password_email

logger = logging.getLogger(__name__)


def _ensure_default_organization(db: Session) -> Organization:
    organization = db.query(Organization).filter(Organization.slug == "sisfarm").first()
    if organization:
        return organization
    organization = Organization(name="SiSFarm", slug="sisfarm", is_active=True)
    db.add(organization)
    db.flush()
    return organization


def _reassign_input_catalog_refs_for_org(connection, *, old_id: int, new_id: int, org_id: int) -> None:
    params = {"old_id": old_id, "new_id": new_id, "org_id": org_id}
    connection.execute(
        text(
            """
            UPDATE purchased_inputs
            SET input_id = :new_id
            WHERE input_id = :old_id
              AND farm_id IN (SELECT id FROM farms WHERE organization_id = :org_id)
            """
        ),
        params,
    )
    connection.execute(
        text(
            """
            UPDATE stock_outputs
            SET input_id = :new_id
            WHERE input_id = :old_id
              AND farm_id IN (SELECT id FROM farms WHERE organization_id = :org_id)
            """
        ),
        params,
    )
    connection.execute(
        text(
            """
            UPDATE equipment_fuelings
            SET input_id = :new_id
            WHERE input_id = :old_id
              AND farm_id IN (SELECT id FROM farms WHERE organization_id = :org_id)
            """
        ),
        params,
    )
    connection.execute(
        text(
            """
            UPDATE stock_inventory_items
            SET input_id = :new_id
            WHERE input_id = :old_id
              AND session_id IN (
                  SELECT s.id
                  FROM stock_inventory_sessions s
                  JOIN farms f ON f.id = s.farm_id
                  WHERE f.organization_id = :org_id
              )
            """
        ),
        params,
    )
    connection.execute(
        text(
            """
            UPDATE input_recommendation_items
            SET input_id = :new_id
            WHERE input_id = :old_id
              AND recommendation_id IN (
                  SELECT r.id
                  FROM input_recommendations r
                  LEFT JOIN plots p ON p.id = r.plot_id
                  JOIN farms f ON f.id = COALESCE(r.farm_id, p.farm_id)
                  WHERE f.organization_id = :org_id
              )
            """
        ),
        params,
    )
    connection.execute(
        text(
            """
            UPDATE fertilization_items
            SET input_id = :new_id
            WHERE input_id = :old_id
              AND fertilization_record_id IN (
                  SELECT r.id
                  FROM fertilization_records r
                  JOIN plots p ON p.id = r.plot_id
                  JOIN farms f ON f.id = p.farm_id
                  WHERE f.organization_id = :org_id
              )
            """
        ),
        params,
    )
    connection.execute(
        text(
            """
            UPDATE fertilization_schedule_items
            SET input_id = :new_id
            WHERE input_id = :old_id
              AND schedule_id IN (
                  SELECT s.id
                  FROM fertilization_schedules s
                  JOIN plots p ON p.id = s.plot_id
                  JOIN farms f ON f.id = p.farm_id
                  WHERE f.organization_id = :org_id
              )
            """
        ),
        params,
    )
    connection.execute(
        text(
            """
            UPDATE stock_assistant_drafts
            SET input_id = :new_id
            WHERE input_id = :old_id
              AND (
                  organization_id = :org_id
                  OR (
                      organization_id IS NULL
                      AND farm_id IN (SELECT id FROM farms WHERE organization_id = :org_id)
                  )
              )
            """
        ),
        params,
    )


def _input_catalog_has_any_refs(connection, catalog_id: int) -> bool:
    for table in (
        "purchased_inputs",
        "stock_outputs",
        "equipment_fuelings",
        "stock_inventory_items",
        "input_recommendation_items",
        "fertilization_items",
        "fertilization_schedule_items",
        "stock_assistant_drafts",
    ):
        found = connection.execute(
            text(f"SELECT 1 FROM {table} WHERE input_id = :cid LIMIT 1"),
            {"cid": catalog_id},
        ).first()
        if found:
            return True
    return False


def backfill_input_catalog_organizations(connection) -> int:
    """Isola registros legados de input_catalog por organização de forma idempotente.

    - Se um insumo foi usado por apenas 1 organização, vincula-o a essa organização.
    - Se foi compartilhado por 2+ organizações, mantém o registro original na primeira
      e cria uma cópia isolada para cada organização adicional, reatribuindo todas as FKs.
    - Itens sem uso vão para a organização padrão (slug 'sisfarm' ou primeira existente).
    """
    pending = connection.execute(
        text(
            """
            SELECT id, name, normalized_name, item_type, category, default_unit, low_stock_threshold, is_active
            FROM input_catalog
            WHERE organization_id IS NULL
            ORDER BY id ASC
            """
        )
    ).mappings().all()
    if not pending:
        return 0

    default_org_row = connection.execute(
        text("SELECT id FROM organizations WHERE slug = 'sisfarm' LIMIT 1")
    ).first()
    if not default_org_row:
        default_org_row = connection.execute(
            text("SELECT id FROM organizations ORDER BY id ASC LIMIT 1")
        ).first()
    default_org_id = int(default_org_row[0]) if default_org_row else None

    org_lookup_queries = (
        "SELECT DISTINCT f.organization_id FROM purchased_inputs t JOIN farms f ON f.id = t.farm_id WHERE t.input_id = :cid AND f.organization_id IS NOT NULL",
        "SELECT DISTINCT f.organization_id FROM stock_outputs t JOIN farms f ON f.id = t.farm_id WHERE t.input_id = :cid AND f.organization_id IS NOT NULL",
        "SELECT DISTINCT f.organization_id FROM equipment_fuelings t JOIN farms f ON f.id = t.farm_id WHERE t.input_id = :cid AND f.organization_id IS NOT NULL",
        "SELECT DISTINCT f.organization_id FROM stock_inventory_items t JOIN stock_inventory_sessions s ON s.id = t.session_id JOIN farms f ON f.id = s.farm_id WHERE t.input_id = :cid AND f.organization_id IS NOT NULL",
        "SELECT DISTINCT f.organization_id FROM input_recommendation_items t JOIN input_recommendations r ON r.id = t.recommendation_id LEFT JOIN plots p ON p.id = r.plot_id JOIN farms f ON f.id = COALESCE(r.farm_id, p.farm_id) WHERE t.input_id = :cid AND f.organization_id IS NOT NULL",
        "SELECT DISTINCT f.organization_id FROM fertilization_items t JOIN fertilization_records r ON r.id = t.fertilization_record_id JOIN plots p ON p.id = r.plot_id JOIN farms f ON f.id = p.farm_id WHERE t.input_id = :cid AND f.organization_id IS NOT NULL",
        "SELECT DISTINCT f.organization_id FROM fertilization_schedule_items t JOIN fertilization_schedules s ON s.id = t.schedule_id JOIN plots p ON p.id = s.plot_id JOIN farms f ON f.id = p.farm_id WHERE t.input_id = :cid AND f.organization_id IS NOT NULL",
        "SELECT DISTINCT COALESCE(t.organization_id, f.organization_id) FROM stock_assistant_drafts t LEFT JOIN farms f ON f.id = t.farm_id WHERE t.input_id = :cid AND COALESCE(t.organization_id, f.organization_id) IS NOT NULL",
    )

    migrated = 0
    for row in pending:
        cid = int(row["id"])
        norm = row["normalized_name"]
        org_ids_set: set[int] = set()
        for q in org_lookup_queries:
            for (oid,) in connection.execute(text(q), {"cid": cid}).all():
                if oid is not None:
                    org_ids_set.add(int(oid))
        org_ids = sorted(org_ids_set)

        if not org_ids:
            if default_org_id is None:
                continue
            existing = connection.execute(
                text(
                    "SELECT id FROM input_catalog WHERE organization_id = :org_id AND normalized_name = :norm LIMIT 1"
                ),
                {"org_id": default_org_id, "norm": norm},
            ).first()
            if existing:
                if not _input_catalog_has_any_refs(connection, cid):
                    connection.execute(text("DELETE FROM input_catalog WHERE id = :cid"), {"cid": cid})
            else:
                connection.execute(
                    text("UPDATE input_catalog SET organization_id = :org_id WHERE id = :cid"),
                    {"org_id": default_org_id, "cid": cid},
                )
            migrated += 1
            continue

        primary_org = org_ids[0]
        extra_orgs = org_ids[1:]

        # Cria/reutiliza cópias isoladas para cada organização adicional antes de atualizar o registro original.
        for extra_org in extra_orgs:
            existing_extra = connection.execute(
                text(
                    "SELECT id FROM input_catalog WHERE organization_id = :org_id AND normalized_name = :norm LIMIT 1"
                ),
                {"org_id": extra_org, "norm": norm},
            ).first()
            if existing_extra:
                target_id = int(existing_extra[0])
            else:
                connection.execute(
                    text(
                        """
                        INSERT INTO input_catalog (
                            organization_id, name, normalized_name, item_type, category,
                            default_unit, low_stock_threshold, is_active
                        )
                        VALUES (
                            :organization_id, :name, :normalized_name, :item_type, :category,
                            :default_unit, :low_stock_threshold, :is_active
                        )
                        """
                    ),
                    {
                        "organization_id": extra_org,
                        "name": row["name"],
                        "normalized_name": norm,
                        "item_type": row["item_type"] or "insumo_agricola",
                        "category": row["category"] or "Geral",
                        "default_unit": row["default_unit"] or "kg",
                        "low_stock_threshold": row["low_stock_threshold"],
                        "is_active": bool(row["is_active"]) if row["is_active"] is not None else True,
                    },
                )
                created_row = connection.execute(
                    text(
                        "SELECT id FROM input_catalog WHERE organization_id = :org_id AND normalized_name = :norm LIMIT 1"
                    ),
                    {"org_id": extra_org, "norm": norm},
                ).first()
                target_id = int(created_row[0])
            _reassign_input_catalog_refs_for_org(connection, old_id=cid, new_id=target_id, org_id=extra_org)

        existing_primary = connection.execute(
            text(
                "SELECT id FROM input_catalog WHERE organization_id = :org_id AND normalized_name = :norm AND id <> :cid LIMIT 1"
            ),
            {"org_id": primary_org, "norm": norm, "cid": cid},
        ).first()
        if existing_primary:
            _reassign_input_catalog_refs_for_org(
                connection,
                old_id=cid,
                new_id=int(existing_primary[0]),
                org_id=primary_org,
            )
            if not _input_catalog_has_any_refs(connection, cid):
                connection.execute(text("DELETE FROM input_catalog WHERE id = :cid"), {"cid": cid})
        else:
            connection.execute(
                text("UPDATE input_catalog SET organization_id = :org_id WHERE id = :cid"),
                {"org_id": primary_org, "cid": cid},
            )
        migrated += 1

    return migrated


def create_tables() -> None:
    logger.info("Sincronizando o esquema do PostgreSQL.")
    try:
        _sync_schema()
    except DBAPIError as exc:
        if getattr(exc.orig, "sqlstate", None) == "55P03":
            raise RuntimeError(
                "Sincronização do PostgreSQL interrompida após 1 segundo de espera por um bloqueio. "
                "A transação de esquema foi revertida."
            ) from exc
        raise
    logger.info("Esquema do PostgreSQL sincronizado.")


def _standardize_property_names(connection) -> None:
    """Imóveis do SiSGeo gravados antes da padronização: acerta o nome e cria a chave. Roda uma vez por imóvel."""
    from app.services.property_names import format_name, name_key

    for row in connection.execute(text("SELECT id, name FROM area_properties WHERE normalized_name IS NULL")).all():
        connection.execute(text("UPDATE area_properties SET name = :name, normalized_name = :key WHERE id = :id"),
                           {"name": format_name(row.name), "key": name_key(row.name), "id": row.id})


def _ccir_only_digits(connection) -> None:
    """CCIR fica só com os números no banco (a pontuação é só da tela). Acerta o que foi gravado com pontos; roda uma vez por linha."""
    import json as _json

    connection.execute(text(r"UPDATE area_properties SET ccir_number = NULLIF(regexp_replace(ccir_number, '\D', '', 'g'), '') WHERE ccir_number ~ '\D'"))
    connection.execute(text(r"UPDATE area_property_documents SET doc_number = regexp_replace(doc_number, '\D', '', 'g') WHERE doc_kind = 'ccir' AND doc_number ~ '\D'"))
    connection.execute(text(r"UPDATE ccir_emissions SET codigo_imovel = regexp_replace(codigo_imovel, '\D', '', 'g') WHERE codigo_imovel ~ '\D'"))
    rows = connection.execute(text(r"SELECT id, fields FROM area_property_doc_versions WHERE doc_kind = 'ccir' AND fields::text ~ '\"number\": *\"[^\"]*[^0-9\"]'")).all()
    for row in rows:
        fields = row.fields if isinstance(row.fields, dict) else _json.loads(row.fields or "{}")
        fields["number"] = "".join(ch for ch in str(fields.get("number") or "") if ch.isdigit())
        connection.execute(text("UPDATE area_property_doc_versions SET fields = CAST(:f AS JSON) WHERE id = :id"), {"f": _json.dumps(fields, ensure_ascii=False), "id": row.id})


def _sync_schema() -> None:
    # Lightweight Postgres-friendly sync for new nullable columns added after first deploy.
    statements = [
        """
        CREATE TABLE IF NOT EXISTS backup_runs (
            id SERIAL PRIMARY KEY,
            initiated_by_user_id INTEGER REFERENCES users(id) ON DELETE SET NULL,
            trigger_source VARCHAR(40) NOT NULL DEFAULT 'manual',
            status VARCHAR(20) NOT NULL DEFAULT 'running',
            database_bucket VARCHAR(120),
            database_object_path VARCHAR(500),
            database_size_bytes BIGINT,
            files_bucket VARCHAR(120),
            files_object_path VARCHAR(500),
            files_size_bytes BIGINT,
            details_json TEXT,
            error_message TEXT,
            deleted_from_storage_at TIMESTAMPTZ,
            deleted_from_storage_reason VARCHAR(40),
            deleted_from_storage_source VARCHAR(40),
            started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            finished_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS backup_automation_settings (
            id INTEGER PRIMARY KEY,
            automatic_enabled BOOLEAN NOT NULL DEFAULT TRUE,
            interval_days INTEGER NOT NULL DEFAULT 5,
            storage_limit_gb INTEGER NOT NULL DEFAULT 1,
            storage_limit_bytes BIGINT,
            storage_limit_source VARCHAR(40),
            storage_plan_name VARCHAR(80),
            last_storage_limit_checked_at TIMESTAMPTZ,
            last_storage_limit_attempted_at TIMESTAMPTZ,
            last_storage_limit_error TEXT,
            scheduled_hour INTEGER NOT NULL DEFAULT 3,
            scheduled_minute INTEGER NOT NULL DEFAULT 0,
            next_run_at TIMESTAMPTZ,
            last_auto_run_at TIMESTAMPTZ,
            last_auto_run_status VARCHAR(20),
            last_error_message TEXT,
            last_storage_database_bytes BIGINT,
            last_storage_files_bytes BIGINT,
            last_storage_other_bytes BIGINT,
            last_storage_checked_at TIMESTAMPTZ,
            scheduler_locked_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS organizations (
            id SERIAL PRIMARY KEY,
            name VARCHAR(160) UNIQUE NOT NULL,
            slug VARCHAR(180) UNIQUE NOT NULL,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        "ALTER TABLE organizations DROP CONSTRAINT IF EXISTS organizations_name_key",
        "ALTER TABLE organizations ADD COLUMN IF NOT EXISTS primary_user_id INTEGER REFERENCES users(id) ON DELETE SET NULL",
        """
        CREATE TABLE IF NOT EXISTS farms (
            id SERIAL PRIMARY KEY,
            organization_id INTEGER REFERENCES organizations(id) ON DELETE SET NULL,
            name VARCHAR(160) NOT NULL,
            location VARCHAR(180) NOT NULL,
            total_area NUMERIC(12,2) NOT NULL,
            boundary_geojson TEXT,
            notes TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS agronomic_profiles (
            id SERIAL PRIMARY KEY,
            farm_id INTEGER UNIQUE NOT NULL REFERENCES farms(id),
            culture VARCHAR(120) NOT NULL,
            region VARCHAR(180) NOT NULL,
            climate VARCHAR(180),
            soil_type VARCHAR(180),
            irrigation_system VARCHAR(120),
            plant_spacing VARCHAR(120),
            drip_spacing VARCHAR(120),
            fertilizers_used TEXT,
            crop_stage TEXT,
            common_pests TEXT,
            cultivar VARCHAR(120),
            production_system VARCHAR(120),
            altitude_meters INTEGER,
            terrain_slope VARCHAR(80),
            sun_exposure VARCHAR(80),
            target_productivity_sacks_per_ha NUMERIC(10,2),
            last_liming_date DATE,
            last_gypsum_date DATE,
            last_organic_matter_date DATE,
            pruning_history TEXT,
            current_limitations TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS coffee_varieties (
            id SERIAL PRIMARY KEY,
            organization_id INTEGER REFERENCES organizations(id) ON DELETE SET NULL,
            name VARCHAR(120) NOT NULL,
            species VARCHAR(80) NOT NULL DEFAULT 'Arabica',
            maturation_cycle VARCHAR(80) NOT NULL DEFAULT 'Media',
            flavor_profile VARCHAR(180),
            notes TEXT,
            CONSTRAINT uq_coffee_varieties_organization_name UNIQUE (organization_id, name)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS crop_seasons (
            id SERIAL PRIMARY KEY,
            farm_id INTEGER NOT NULL REFERENCES farms(id) ON DELETE CASCADE,
            plot_id INTEGER REFERENCES plots(id) ON DELETE SET NULL,
            season_id INTEGER REFERENCES crop_seasons(id) ON DELETE SET NULL,
            variety_id INTEGER REFERENCES coffee_varieties(id) ON DELETE SET NULL,
            name VARCHAR(160) NOT NULL,
            start_date DATE NOT NULL,
            end_date DATE NOT NULL,
            culture VARCHAR(120) NOT NULL,
            cultivated_area NUMERIC(12,2) NOT NULL,
            area_unit VARCHAR(20) NOT NULL DEFAULT 'ha',
            notes TEXT,
            status VARCHAR(20) NOT NULL DEFAULT 'planejada'
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS coffee_commercialization_records (
            id SERIAL PRIMARY KEY,
            farm_id INTEGER NOT NULL REFERENCES farms(id) ON DELETE CASCADE,
            harvest_id INTEGER REFERENCES harvest_records(id) ON DELETE SET NULL,
            finance_account_id INTEGER REFERENCES finance_accounts(id) ON DELETE SET NULL,
            finance_transaction_id INTEGER REFERENCES finance_transactions(id) ON DELETE SET NULL,
            sale_date DATE NOT NULL,
            buyer_name VARCHAR(180) NOT NULL,
            lot_label VARCHAR(220) NOT NULL,
            plot_name VARCHAR(160),
            variety_name VARCHAR(160),
            harvest_date_snapshot DATE,
            coffee_type VARCHAR(60),
            sale_unit VARCHAR(20) NOT NULL DEFAULT 'sc_60',
            quantity_sold NUMERIC(14,2) NOT NULL,
            equivalent_sacks NUMERIC(14,4) NOT NULL,
            unit_price NUMERIC(14,2) NOT NULL,
            total_value NUMERIC(14,2) NOT NULL,
            status VARCHAR(40) NOT NULL DEFAULT 'negociado',
            payment_method VARCHAR(80),
            payment_condition VARCHAR(20) NOT NULL DEFAULT 'a_vista',
            installment_count INTEGER NOT NULL DEFAULT 1,
            installment_frequency VARCHAR(20),
            first_installment_date DATE,
            notes TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS coffee_quotes (
            id SERIAL PRIMARY KEY,
            quote_type VARCHAR(30) NOT NULL,
            quote_date DATE NOT NULL,
            price_brl NUMERIC(14,2) NOT NULL,
            variation_day NUMERIC(8,2),
            variation_month NUMERIC(8,2),
            price_usd NUMERIC(14,2),
            source VARCHAR(80) NOT NULL DEFAULT 'CEPEA/ESALQ',
            source_url VARCHAR(500),
            fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT uq_coffee_quotes_type_date_source UNIQUE (quote_type, quote_date, source)
        )
        """,
        "CREATE INDEX IF NOT EXISTS ix_coffee_quotes_type_date ON coffee_quotes (quote_type, quote_date DESC)",
        """
        CREATE TABLE IF NOT EXISTS fertilization_items (
            id SERIAL PRIMARY KEY,
            fertilization_record_id INTEGER NOT NULL REFERENCES fertilization_records(id) ON DELETE CASCADE,
            name VARCHAR(120) NOT NULL,
            unit VARCHAR(40) NOT NULL,
            quantity_per_hectare NUMERIC(10,2) NOT NULL,
            total_quantity NUMERIC(10,2) NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS rainfall_records (
            id SERIAL PRIMARY KEY,
            farm_id INTEGER NOT NULL REFERENCES farms(id) ON DELETE CASCADE,
            rainfall_date DATE NOT NULL,
            millimeters NUMERIC(10,2) NOT NULL,
            source VARCHAR(120),
            notes TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS input_catalog (
            id SERIAL PRIMARY KEY,
            organization_id INTEGER REFERENCES organizations(id) ON DELETE SET NULL,
            name VARCHAR(160) NOT NULL,
            normalized_name VARCHAR(180) NOT NULL,
            item_type VARCHAR(40) NOT NULL DEFAULT 'insumo_agricola',
            category VARCHAR(120) NOT NULL DEFAULT 'Geral',
            default_unit VARCHAR(20) NOT NULL DEFAULT 'kg',
            low_stock_threshold NUMERIC(10,2),
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            CONSTRAINT uq_input_catalog_organization_normalized_name UNIQUE (organization_id, normalized_name)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS equipment_assets (
            id SERIAL PRIMARY KEY,
            farm_id INTEGER REFERENCES farms(id) ON DELETE SET NULL,
            finance_account_id INTEGER REFERENCES finance_accounts(id) ON DELETE SET NULL,
            credit_card_id INTEGER REFERENCES finance_credit_cards(id) ON DELETE SET NULL,
            name VARCHAR(180) NOT NULL,
            category VARCHAR(120) NOT NULL,
            subtype VARCHAR(120),
            manufacturer VARCHAR(180),
            manufacture_year INTEGER,
            brand_model VARCHAR(180),
            asset_code VARCHAR(120),
            measurement_label VARCHAR(120),
            measurement_value NUMERIC(12,2),
            measurement_unit VARCHAR(30),
            acquisition_date DATE,
            acquisition_value NUMERIC(12,2),
            status VARCHAR(60) NOT NULL DEFAULT 'ativo',
            notes TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS equipment_asset_attachments (
            id SERIAL PRIMARY KEY,
            equipment_asset_id INTEGER NOT NULL REFERENCES equipment_assets(id) ON DELETE CASCADE,
            filename VARCHAR(255) NOT NULL,
            content_type VARCHAR(120) NOT NULL,
            file_data BYTEA NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS finance_custom_banks (
            id SERIAL PRIMARY KEY,
            bank_code VARCHAR(12) NOT NULL,
            bank_name VARCHAR(180) NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS finance_accounts (
            id SERIAL PRIMARY KEY,
            farm_id INTEGER NOT NULL REFERENCES farms(id) ON DELETE CASCADE,
            account_name VARCHAR(180) NOT NULL,
            initial_balance_date DATE NOT NULL,
            initial_balance NUMERIC(14,2) NOT NULL DEFAULT 0,
            bank_code VARCHAR(12) NOT NULL,
            bank_name VARCHAR(180) NOT NULL,
            custom_bank_id INTEGER REFERENCES finance_custom_banks(id) ON DELETE SET NULL,
            branch_number VARCHAR(30),
            account_number VARCHAR(60),
            is_default BOOLEAN NOT NULL DEFAULT FALSE,
            display_order INTEGER NOT NULL DEFAULT 0,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS finance_credit_cards (
            id SERIAL PRIMARY KEY,
            farm_id INTEGER NOT NULL REFERENCES farms(id) ON DELETE CASCADE,
            payment_account_id INTEGER REFERENCES finance_accounts(id) ON DELETE SET NULL,
            card_name VARCHAR(180) NOT NULL,
            issuer VARCHAR(120) NOT NULL,
            brand VARCHAR(40),
            closing_day INTEGER NOT NULL,
            due_day INTEGER NOT NULL,
            credit_limit NUMERIC(14,2),
            is_default BOOLEAN NOT NULL DEFAULT FALSE,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            display_order INTEGER NOT NULL DEFAULT 0,
            notes VARCHAR(240),
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS finance_transactions (
            id SERIAL PRIMARY KEY,
            farm_id INTEGER NOT NULL REFERENCES farms(id) ON DELETE CASCADE,
            finance_account_id INTEGER NOT NULL REFERENCES finance_accounts(id) ON DELETE CASCADE,
            credit_card_id INTEGER REFERENCES finance_credit_cards(id) ON DELETE SET NULL,
            operation_type VARCHAR(20) NOT NULL,
            launch_date DATE NOT NULL,
            amount NUMERIC(14,2) NOT NULL,
            category VARCHAR(160) NOT NULL,
            product_service VARCHAR(180) NOT NULL,
            description TEXT,
            counterparty_name VARCHAR(180),
            document_number VARCHAR(120),
            payment_method VARCHAR(80),
            payment_condition VARCHAR(20) NOT NULL DEFAULT 'a_vista',
            installment_count INTEGER NOT NULL DEFAULT 1,
            installment_frequency VARCHAR(20),
            first_installment_date DATE,
            notes TEXT,
            source VARCHAR(40),
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS finance_transaction_installments (
            id SERIAL PRIMARY KEY,
            finance_transaction_id INTEGER NOT NULL REFERENCES finance_transactions(id) ON DELETE CASCADE,
            installment_number INTEGER NOT NULL,
            due_date DATE NOT NULL,
            amount NUMERIC(14,2) NOT NULL,
            status VARCHAR(30) NOT NULL DEFAULT 'pendente',
            paid_at DATE,
            payment_notes TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS finance_transaction_attachments (
            id SERIAL PRIMARY KEY,
            finance_transaction_id INTEGER NOT NULL REFERENCES finance_transactions(id) ON DELETE CASCADE,
            filename VARCHAR(255) NOT NULL,
            content_type VARCHAR(120) NOT NULL,
            file_data BYTEA NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS purchased_inputs (
            id SERIAL PRIMARY KEY,
            input_id INTEGER REFERENCES input_catalog(id) ON DELETE SET NULL,
            farm_id INTEGER REFERENCES farms(id) ON DELETE SET NULL,
            finance_account_id INTEGER REFERENCES finance_accounts(id) ON DELETE SET NULL,
            credit_card_id INTEGER REFERENCES finance_credit_cards(id) ON DELETE SET NULL,
            name VARCHAR(160) NOT NULL,
            normalized_name VARCHAR(180),
            quantity_purchased NUMERIC(10,2) NOT NULL,
            package_size NUMERIC(10,2) NOT NULL,
            package_unit VARCHAR(20) NOT NULL,
            unit_price NUMERIC(10,2) NOT NULL,
            purchase_date DATE,
            total_quantity NUMERIC(12,2) NOT NULL,
            available_quantity NUMERIC(12,2),
            total_cost NUMERIC(12,2) NOT NULL,
            low_stock_threshold NUMERIC(10,2),
            notes TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS purchased_input_attachments (
            id SERIAL PRIMARY KEY,
            purchased_input_id INTEGER NOT NULL REFERENCES purchased_inputs(id) ON DELETE CASCADE,
            filename VARCHAR(255) NOT NULL,
            content_type VARCHAR(120) NOT NULL,
            file_data BYTEA NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS plot_attachments (
            id SERIAL PRIMARY KEY,
            plot_id INTEGER NOT NULL REFERENCES plots(id) ON DELETE CASCADE,
            filename VARCHAR(255) NOT NULL,
            content_type VARCHAR(120) NOT NULL,
            file_data BYTEA NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS input_recommendations (
            id SERIAL PRIMARY KEY,
            farm_id INTEGER REFERENCES farms(id) ON DELETE SET NULL,
            plot_id INTEGER REFERENCES plots(id) ON DELETE SET NULL,
            application_name VARCHAR(160) NOT NULL,
            purchased_input_id INTEGER REFERENCES purchased_inputs(id) ON DELETE CASCADE,
            unit VARCHAR(20),
            quantity_per_hectare NUMERIC(10,2),
            notes TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS input_recommendation_items (
            id SERIAL PRIMARY KEY,
            recommendation_id INTEGER NOT NULL REFERENCES input_recommendations(id) ON DELETE CASCADE,
            input_id INTEGER REFERENCES input_catalog(id) ON DELETE CASCADE,
            purchased_input_id INTEGER REFERENCES purchased_inputs(id) ON DELETE CASCADE,
            unit VARCHAR(20) NOT NULL,
            quantity NUMERIC(10,2) NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS fertilization_schedules (
            id SERIAL PRIMARY KEY,
            plot_id INTEGER NOT NULL REFERENCES plots(id) ON DELETE CASCADE,
            season_id INTEGER REFERENCES crop_seasons(id) ON DELETE SET NULL,
            scheduled_date DATE NOT NULL,
            status VARCHAR(20) NOT NULL DEFAULT 'scheduled',
            notes TEXT,
            fertilization_record_id INTEGER REFERENCES fertilization_records(id) ON DELETE SET NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS fertilization_schedule_items (
            id SERIAL PRIMARY KEY,
            schedule_id INTEGER NOT NULL REFERENCES fertilization_schedules(id) ON DELETE CASCADE,
            input_id INTEGER REFERENCES input_catalog(id) ON DELETE CASCADE,
            purchased_input_id INTEGER REFERENCES purchased_inputs(id) ON DELETE CASCADE,
            name VARCHAR(160) NOT NULL,
            unit VARCHAR(20) NOT NULL,
            quantity NUMERIC(10,2) NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS stock_outputs (
            id SERIAL PRIMARY KEY,
            input_id INTEGER NOT NULL REFERENCES input_catalog(id) ON DELETE CASCADE,
            purchased_input_id INTEGER REFERENCES purchased_inputs(id) ON DELETE SET NULL,
            farm_id INTEGER REFERENCES farms(id) ON DELETE SET NULL,
            plot_id INTEGER REFERENCES plots(id) ON DELETE SET NULL,
            season_id INTEGER REFERENCES crop_seasons(id) ON DELETE SET NULL,
            movement_date DATE NOT NULL,
            quantity NUMERIC(10,2) NOT NULL,
            unit VARCHAR(20) NOT NULL,
            origin VARCHAR(40) NOT NULL,
            reference_type VARCHAR(40),
            reference_id INTEGER,
            unit_cost NUMERIC(10,4),
            total_cost NUMERIC(12,2),
            notes TEXT,
            created_at TIMESTAMPTZ DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS login_verification_codes (
            id SERIAL PRIMARY KEY,
            user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            code_hash VARCHAR(255) NOT NULL,
            expires_at TIMESTAMPTZ NOT NULL,
            attempts_count INTEGER NOT NULL DEFAULT 0,
            max_attempts INTEGER NOT NULL DEFAULT 5,
            used_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS trusted_browser_tokens (
            id SERIAL PRIMARY KEY,
            user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            token_hash VARCHAR(255) NOT NULL UNIQUE,
            user_agent_hash VARCHAR(255) NOT NULL,
            device_label VARCHAR(120),
            expires_at TIMESTAMPTZ NOT NULL,
            last_used_at TIMESTAMPTZ,
            revoked_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS password_reset_tokens (
            id SERIAL PRIMARY KEY,
            user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            token_hash VARCHAR(255) NOT NULL UNIQUE,
            expires_at TIMESTAMPTZ NOT NULL,
            used_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS password_change_verifications (
            id SERIAL PRIMARY KEY,
            user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            code_hash VARCHAR(255) NOT NULL,
            new_password_hash VARCHAR(255) NOT NULL,
            expires_at TIMESTAMPTZ NOT NULL,
            attempts_count INTEGER NOT NULL DEFAULT 0,
            max_attempts INTEGER NOT NULL DEFAULT 5,
            used_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS fertilization_stock_allocations (
            id SERIAL PRIMARY KEY,
            fertilization_item_id INTEGER NOT NULL REFERENCES fertilization_items(id) ON DELETE CASCADE,
            purchased_input_id INTEGER NOT NULL REFERENCES purchased_inputs(id) ON DELETE CASCADE,
            quantity_used NUMERIC(10,2) NOT NULL,
            unit_cost NUMERIC(10,4) NOT NULL,
            total_cost NUMERIC(12,2) NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS soil_analyses (
            id SERIAL PRIMARY KEY,
            farm_id INTEGER NOT NULL REFERENCES farms(id),
            plot_id INTEGER NOT NULL REFERENCES plots(id),
            analysis_date DATE NOT NULL,
            laboratory VARCHAR(180) NOT NULL,
            ph NUMERIC(6,2),
            organic_matter NUMERIC(8,2),
            phosphorus NUMERIC(8,2),
            potassium NUMERIC(8,2),
            calcium NUMERIC(8,2),
            magnesium NUMERIC(8,2),
            aluminum NUMERIC(8,2),
            h_al NUMERIC(8,2),
            ctc NUMERIC(8,2),
            base_saturation NUMERIC(8,2),
            observations TEXT,
            pdf_filename VARCHAR(255),
            pdf_content_type VARCHAR(120),
            pdf_data BYTEA,
            liming_need_t_ha NUMERIC(8,2),
            npk_recommendation TEXT,
            micronutrient_recommendation TEXT,
            ai_recommendation TEXT,
            ai_status VARCHAR(40),
            ai_model VARCHAR(120),
            ai_error TEXT,
            ai_generated_at TIMESTAMPTZ
        )
        """,
        "ALTER TABLE soil_analyses ADD COLUMN IF NOT EXISTS laboratory_metadata TEXT",
        "ALTER TABLE farm_rain_settings ADD COLUMN IF NOT EXISTS crop_water_mm_day NUMERIC(4,1)",
        """
        CREATE TABLE IF NOT EXISTS soil_report_imports (
            id SERIAL PRIMARY KEY,
            farm_id INTEGER NOT NULL REFERENCES farms(id) ON DELETE CASCADE,
            organization_id INTEGER,
            user_id INTEGER REFERENCES users(id) ON DELETE SET NULL,
            batch_id VARCHAR(40) NOT NULL,
            file_hash VARCHAR(64) NOT NULL,
            filename VARCHAR(255) NOT NULL,
            content_type VARCHAR(120) NOT NULL,
            file_size INTEGER NOT NULL DEFAULT 0,
            file_data BYTEA,
            status VARCHAR(32) NOT NULL DEFAULT 'pending',
            extraction_mode VARCHAR(32),
            ai_provider VARCHAR(32),
            ai_model VARCHAR(120),
            escalated BOOLEAN NOT NULL DEFAULT FALSE,
            prompt_tokens INTEGER,
            completion_tokens INTEGER,
            estimated_cost_usd NUMERIC(10,6),
            parsed_payload_json TEXT,
            error_message TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            expires_at TIMESTAMPTZ
        )
        """,
        "CREATE INDEX IF NOT EXISTS ix_soil_report_imports_farm_hash ON soil_report_imports (farm_id, file_hash)",
        "CREATE INDEX IF NOT EXISTS ix_soil_report_imports_farm_created ON soil_report_imports (farm_id, created_at)",
        "CREATE INDEX IF NOT EXISTS ix_soil_report_imports_batch ON soil_report_imports (batch_id)",
        """
        DO $$
        DECLARE field_name TEXT;
        BEGIN
            FOREACH field_name IN ARRAY ARRAY['ph', 'organic_matter', 'phosphorus', 'potassium',
                'calcium', 'magnesium', 'aluminum', 'h_al', 'ctc', 'base_saturation']
            LOOP
                IF EXISTS (SELECT 1 FROM information_schema.columns
                    WHERE table_schema = current_schema() AND table_name = 'soil_analyses'
                    AND column_name = field_name AND numeric_scale < 4) THEN
                    EXECUTE format('ALTER TABLE soil_analyses ALTER COLUMN %I TYPE NUMERIC(14,4)', field_name);
                END IF;
            END LOOP;
        END $$
        """,
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT NOW()",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS is_admin BOOLEAN DEFAULT FALSE",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS is_two_factor_enabled BOOLEAN DEFAULT FALSE",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS totp_secret_encrypted TEXT",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS totp_last_step INTEGER",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS totp_email_first BOOLEAN",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS totp_suspended BOOLEAN",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS totp_session_version INTEGER",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS totp_failed_attempts INTEGER",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS totp_retry_at TIMESTAMPTZ",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS active_farm_id INTEGER",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS active_season_id INTEGER",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS display_name VARCHAR(120)",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS gender VARCHAR(30)",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS birth_date DATE",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS phone VARCHAR(40)",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS job_title VARCHAR(120)",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS notes TEXT",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS avatar_filename VARCHAR(255)",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS avatar_content_type VARCHAR(120)",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS avatar_data BYTEA",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS last_login_at TIMESTAMPTZ",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS welcome_email_sent_at TIMESTAMPTZ",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS asaas_customer_id VARCHAR(40)",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS preferences_json TEXT",
        "ALTER TABLE trusted_browser_tokens ADD COLUMN IF NOT EXISTS device_label VARCHAR(120)",
        "ALTER TABLE organization_billing ADD COLUMN IF NOT EXISTS cpf_cnpj VARCHAR(14)",
        "ALTER TABLE organization_billing ADD COLUMN IF NOT EXISTS postal_code VARCHAR(8)",
        "ALTER TABLE organization_billing ADD COLUMN IF NOT EXISTS address_number VARCHAR(40)",
        "ALTER TABLE organization_billing ADD COLUMN IF NOT EXISTS address VARCHAR(255)",
        "ALTER TABLE organization_billing ADD COLUMN IF NOT EXISTS address_complement VARCHAR(255)",
        "ALTER TABLE organization_billing ADD COLUMN IF NOT EXISTS province VARCHAR(120)",
        "ALTER TABLE organization_billing ADD COLUMN IF NOT EXISTS city VARCHAR(120)",
        "ALTER TABLE organization_billing ADD COLUMN IF NOT EXISTS state VARCHAR(2)",
        "ALTER TABLE organization_billing ADD COLUMN IF NOT EXISTS asaas_environment VARCHAR(20)",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS asaas_last_event_at TIMESTAMP",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS next_due_date DATE",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS is_current BOOLEAN NOT NULL DEFAULT TRUE",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS plan_id INTEGER REFERENCES subscription_plans(id) ON DELETE RESTRICT",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS last_synced_at TIMESTAMP",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS sync_issue VARCHAR(255)",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS mercadopago_id VARCHAR(80)",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS mercadopago_reference VARCHAR(80)",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS mercadopago_status VARCHAR(30)",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS mercadopago_version INTEGER",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS mercadopago_checkout_url VARCHAR(512)",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS mercadopago_payer_email VARCHAR(254)",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS mercadopago_ended_at TIMESTAMP",
        "ALTER TABLE mercadopago_events ADD COLUMN IF NOT EXISTS environment VARCHAR(20) NOT NULL DEFAULT 'mercadopago_test'",
        "CREATE UNIQUE INDEX IF NOT EXISTS organization_subscriptions_mercadopago_id_key ON organization_subscriptions (mercadopago_id)",
        "CREATE UNIQUE INDEX IF NOT EXISTS organization_subscriptions_mercadopago_reference_key ON organization_subscriptions (mercadopago_reference)",
        "ALTER TABLE subscription_plans ADD COLUMN IF NOT EXISTS icon VARCHAR(30) NOT NULL DEFAULT 'crown'",
        "ALTER TABLE subscription_plans ADD COLUMN IF NOT EXISTS max_assistant_messages INTEGER",
        "ALTER TABLE system_maintenance ADD COLUMN IF NOT EXISTS redirect_render_host BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE subscription_plans ADD COLUMN IF NOT EXISTS max_nfe_per_month INTEGER",
        "ALTER TABLE subscription_plans ADD COLUMN IF NOT EXISTS max_documents_per_month INTEGER",
        "ALTER TABLE subscription_plans ADD COLUMN IF NOT EXISTS max_sisgeo_per_month INTEGER",
        "ALTER TABLE organization_access_grants ADD COLUMN IF NOT EXISTS notices_sent VARCHAR(80) NOT NULL DEFAULT ''",
        # Nome de fazenda passa a ser unico por organizacao (antes era global e quebrava o autocadastro).
        "ALTER TABLE organizations ADD COLUMN IF NOT EXISTS archived_at TIMESTAMPTZ",
        "ALTER TABLE organizations ADD COLUMN IF NOT EXISTS onboarding_dismissed BOOLEAN NOT NULL DEFAULT false",
        "ALTER TABLE organizations ADD COLUMN IF NOT EXISTS onboarding_tour VARCHAR(12) NOT NULL DEFAULT ''",
        "ALTER TABLE organizations ADD COLUMN IF NOT EXISTS onboarding_plot_skipped BOOLEAN NOT NULL DEFAULT false",
        "ALTER TABLE organizations ADD COLUMN IF NOT EXISTS onboarding_last_step VARCHAR(60) NOT NULL DEFAULT ''",
        "ALTER TABLE organizations ADD COLUMN IF NOT EXISTS onboarding_last_at TIMESTAMP WITH TIME ZONE",
        "ALTER TABLE plots DROP CONSTRAINT IF EXISTS plots_name_key",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_plots_farm_name ON plots (farm_id, name)",
        # Historico de plantios: cada setor existente ganha um plantio ativo com os dados atuais.
        """
        INSERT INTO plot_plantings (plot_id, culture, variety_id, planting_date, plant_count, spacing_row_meters, spacing_plant_meters, estimated_yield_sacks, created_at)
        SELECT p.id, 'Café', p.variety_id, p.planting_date, p.plant_count, p.spacing_row_meters, p.spacing_plant_meters, p.estimated_yield_sacks, NOW()
        FROM plots p
        WHERE NOT EXISTS (SELECT 1 FROM plot_plantings pp WHERE pp.plot_id = p.id)
        """,
        "ALTER TABLE crop_season_plots ADD COLUMN IF NOT EXISTS planting_id INTEGER REFERENCES plot_plantings(id) ON DELETE SET NULL",
        "ALTER TABLE crop_seasons ADD COLUMN IF NOT EXISTS goals_json TEXT",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS map_color VARCHAR(9)",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS group_name VARCHAR(80)",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS soil_texture VARCHAR(20)",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS field_reference VARCHAR(160)",
        "ALTER TABLE stock_assistant_drafts ALTER COLUMN plot_id DROP NOT NULL",
        "ALTER TABLE assistant_threads ADD COLUMN IF NOT EXISTS channel VARCHAR(20)",
        "ALTER TABLE stock_assistant_drafts ADD COLUMN IF NOT EXISTS notes TEXT",
        "ALTER TABLE stock_assistant_drafts ADD COLUMN IF NOT EXISTS kind VARCHAR(16) NOT NULL DEFAULT 'consumo'",
        "ALTER TABLE stock_assistant_drafts ADD COLUMN IF NOT EXISTS payload_json TEXT",
        "ALTER TABLE stock_assistant_drafts ALTER COLUMN input_id DROP NOT NULL",
        # Safras antigas apontam para o plantio que valia no periodo delas.
        """
        UPDATE crop_season_plots csp SET planting_id = (
            SELECT pp.id FROM plot_plantings pp JOIN crop_seasons cs ON cs.id = csp.season_id
            WHERE pp.plot_id = csp.plot_id
              AND (pp.planting_date IS NULL OR pp.planting_date <= cs.end_date)
              AND (pp.ended_on IS NULL OR pp.ended_on >= cs.start_date)
            ORDER BY pp.planting_date DESC NULLS LAST, pp.id DESC LIMIT 1
        )
        WHERE csp.planting_id IS NULL
        """,
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS operations_paused BOOLEAN NOT NULL DEFAULT false",
        "ALTER TABLE farms DROP CONSTRAINT IF EXISTS farms_name_key",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_farms_organization_name ON farms (organization_id, name)",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS plan_changed_at TIMESTAMP",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS pending_plan_id INTEGER REFERENCES subscription_plans(id) ON DELETE RESTRICT",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS pending_plan_name VARCHAR(120)",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS pending_amount NUMERIC(12, 2)",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS pending_cycle VARCHAR(20)",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS pending_effective_on DATE",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS pending_previous_amount NUMERIC(12, 2)",
        "ALTER TABLE organization_subscriptions ADD COLUMN IF NOT EXISTS pending_previous_cycle VARCHAR(20)",
        "CREATE INDEX IF NOT EXISTS ix_organization_subscriptions_plan_id ON organization_subscriptions (plan_id)",
        "ALTER TABLE organization_card_migrations ADD COLUMN IF NOT EXISTS environment VARCHAR(20) NOT NULL DEFAULT 'sandbox'",
        "ALTER TABLE organization_card_migrations ADD COLUMN IF NOT EXISTS first_due_date DATE",
        "ALTER TABLE organization_card_migrations ADD COLUMN IF NOT EXISTS last_check_error VARCHAR(255)",
        "ALTER TABLE organization_card_migrations ALTER COLUMN old_subscription_id DROP NOT NULL",
        "ALTER TABLE organization_card_migrations ADD COLUMN IF NOT EXISTS checkout_link VARCHAR(255)",
        "ALTER TABLE organization_card_migrations ADD COLUMN IF NOT EXISTS plan_id INTEGER REFERENCES subscription_plans(id) ON DELETE RESTRICT",
        "ALTER TABLE organization_card_migrations ADD COLUMN IF NOT EXISTS plan_name VARCHAR(120)",
        "ALTER TABLE organization_card_migrations ADD COLUMN IF NOT EXISTS amount NUMERIC(12, 2)",
        "ALTER TABLE organization_card_migrations ADD COLUMN IF NOT EXISTS cycle VARCHAR(20)",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS invoice_url VARCHAR(255)",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS bank_slip_url VARCHAR(255)",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS card_last4 VARCHAR(4)",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS card_brand VARCHAR(30)",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS card_tokenized BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE organization_subscriptions DROP CONSTRAINT IF EXISTS organization_subscriptions_organization_id_key",
        "DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = current_schema() AND indexname = 'ix_organization_subscriptions_organization_id' AND indexdef LIKE 'CREATE UNIQUE INDEX%') THEN DROP INDEX ix_organization_subscriptions_organization_id; END IF; END $$",
        "CREATE INDEX IF NOT EXISTS ix_organization_subscriptions_organization_id ON organization_subscriptions (organization_id)",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_org_subscription_current ON organization_subscriptions (organization_id) WHERE is_current",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS billing_type VARCHAR(30)",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS operation_state VARCHAR(30)",
        "ALTER TABLE organization_subscription_payments ALTER COLUMN asaas_payment_id DROP NOT NULL",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS mercadopago_invoice_id VARCHAR(80)",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS mercadopago_payment_id VARCHAR(80)",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS mercadopago_order_id VARCHAR(80)",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS mercadopago_order_reference VARCHAR(64)",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS mercadopago_order_status VARCHAR(40)",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS pix_qr_code TEXT",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS pix_qr_code_base64 TEXT",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS pix_expires_at TIMESTAMP",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS charge_kind VARCHAR(24)",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS target_plan_id INTEGER REFERENCES subscription_plans(id) ON DELETE RESTRICT",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS target_cycle VARCHAR(20)",
        "ALTER TABLE organization_subscription_payments ADD COLUMN IF NOT EXISTS refunded_amount NUMERIC(12, 2)",
        "CREATE UNIQUE INDEX IF NOT EXISTS organization_subscription_payments_mercadopago_invoice_id_key ON organization_subscription_payments (mercadopago_invoice_id)",
        "CREATE UNIQUE INDEX IF NOT EXISTS organization_subscription_payments_mercadopago_payment_id_key ON organization_subscription_payments (mercadopago_payment_id)",
        "CREATE UNIQUE INDEX IF NOT EXISTS organization_subscription_payments_mercadopago_order_id_key ON organization_subscription_payments (mercadopago_order_id)",
        "CREATE UNIQUE INDEX IF NOT EXISTS organization_subscription_payments_mercadopago_order_reference_key ON organization_subscription_payments (mercadopago_order_reference)",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS organization_id INTEGER REFERENCES organizations(id) ON DELETE SET NULL",
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS organization_id INTEGER REFERENCES organizations(id) ON DELETE SET NULL",
        "CREATE INDEX IF NOT EXISTS ix_organizations_slug ON organizations(slug)",
        "CREATE INDEX IF NOT EXISTS ix_users_organization_id ON users(organization_id)",
        "CREATE INDEX IF NOT EXISTS ix_farms_organization_id ON farms(organization_id)",
        """
        INSERT INTO organizations (name, slug, is_active, created_at)
        SELECT 'SiSFarm', 'sisfarm', TRUE, NOW()
        WHERE NOT EXISTS (SELECT 1 FROM organizations WHERE slug = 'sisfarm')
        """,
        """
        UPDATE users
        SET organization_id = (SELECT id FROM organizations WHERE slug = 'sisfarm' LIMIT 1)
        WHERE organization_id IS NULL
        """,
        """
        UPDATE farms
        SET organization_id = (SELECT id FROM organizations WHERE slug = 'sisfarm' LIMIT 1)
        WHERE organization_id IS NULL
        """,
        "ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS storage_limit_gb INTEGER DEFAULT 1",
        "ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS storage_limit_bytes BIGINT",
        "ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS storage_limit_source VARCHAR(40)",
        "ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS storage_plan_name VARCHAR(80)",
        "ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS last_storage_limit_checked_at TIMESTAMPTZ",
        "ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS last_storage_limit_attempted_at TIMESTAMPTZ",
        "ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS last_storage_limit_error TEXT",
        "ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS last_storage_database_bytes BIGINT",
        "ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS last_storage_files_bytes BIGINT",
        "ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS last_storage_other_bytes BIGINT",
        "ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS last_storage_checked_at TIMESTAMPTZ",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS manufacturer VARCHAR(180)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS serial_number VARCHAR(120)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS plate VARCHAR(20)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS towed_by_asset_id INTEGER",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS useful_life_years INTEGER",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS residual_value NUMERIC(12,2)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS source_access_key VARCHAR(44)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS initial_meter NUMERIC(12,2)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS supplier_name VARCHAR(180)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS invoice_number VARCHAR(40)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS down_payment_transaction_id INTEGER",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS financing_bank VARCHAR(120)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS financing_line VARCHAR(120)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS interest_rate NUMERIC(6,2)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS down_payment NUMERIC(12,2)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS disposed_at DATE",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS disposal_reason VARCHAR(30)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS disposal_value NUMERIC(12,2)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS disposal_buyer VARCHAR(180)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS disposal_meter NUMERIC(12,2)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS disposal_transaction_id INTEGER",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS manufacture_year INTEGER",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS subtype VARCHAR(120)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS uses_fuel BOOLEAN",
        "UPDATE equipment_assets SET uses_fuel = TRUE WHERE uses_fuel IS NULL AND id IN (SELECT DISTINCT asset_id FROM equipment_fuelings WHERE asset_id IS NOT NULL)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS measurement_label VARCHAR(120)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS measurement_value NUMERIC(12,2)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS measurement_unit VARCHAR(30)",
        "ALTER TABLE finance_accounts ADD COLUMN IF NOT EXISTS account_name VARCHAR(180)",
        "ALTER TABLE finance_accounts ADD COLUMN IF NOT EXISTS initial_balance_date DATE",
        "ALTER TABLE finance_accounts ADD COLUMN IF NOT EXISTS initial_balance NUMERIC(14,2) DEFAULT 0",
        "ALTER TABLE finance_accounts ADD COLUMN IF NOT EXISTS bank_code VARCHAR(12)",
        "ALTER TABLE finance_accounts ADD COLUMN IF NOT EXISTS bank_name VARCHAR(180)",
        "ALTER TABLE finance_accounts ADD COLUMN IF NOT EXISTS custom_bank_id INTEGER",
        "ALTER TABLE finance_accounts ADD COLUMN IF NOT EXISTS branch_number VARCHAR(30)",
        "ALTER TABLE finance_accounts ADD COLUMN IF NOT EXISTS account_number VARCHAR(60)",
        "ALTER TABLE finance_accounts ADD COLUMN IF NOT EXISTS is_default BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE finance_accounts ADD COLUMN IF NOT EXISTS display_order INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE finance_accounts ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT NOW()",
        "ALTER TABLE finance_credit_cards ADD COLUMN IF NOT EXISTS farm_id INTEGER",
        "ALTER TABLE finance_credit_cards ADD COLUMN IF NOT EXISTS payment_account_id INTEGER",
        "ALTER TABLE finance_credit_cards ADD COLUMN IF NOT EXISTS card_name VARCHAR(180)",
        "ALTER TABLE finance_credit_cards ADD COLUMN IF NOT EXISTS issuer VARCHAR(120)",
        "ALTER TABLE finance_credit_cards ADD COLUMN IF NOT EXISTS brand VARCHAR(40)",
        "ALTER TABLE finance_credit_cards ADD COLUMN IF NOT EXISTS closing_day INTEGER",
        "ALTER TABLE finance_credit_cards ADD COLUMN IF NOT EXISTS due_day INTEGER",
        "ALTER TABLE finance_credit_cards ADD COLUMN IF NOT EXISTS credit_limit NUMERIC(14,2)",
        "ALTER TABLE finance_credit_cards ADD COLUMN IF NOT EXISTS is_default BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE finance_credit_cards ADD COLUMN IF NOT EXISTS is_active BOOLEAN NOT NULL DEFAULT TRUE",
        "ALTER TABLE finance_credit_cards ADD COLUMN IF NOT EXISTS display_order INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE finance_credit_cards ADD COLUMN IF NOT EXISTS notes VARCHAR(240)",
        "ALTER TABLE finance_credit_cards ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT NOW()",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS farm_id INTEGER",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS plot_id INTEGER REFERENCES plots(id) ON DELETE SET NULL",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS season_id INTEGER REFERENCES crop_seasons(id) ON DELETE SET NULL",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS finance_account_id INTEGER",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS credit_card_id INTEGER REFERENCES finance_credit_cards(id) ON DELETE SET NULL",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS finance_account_id INTEGER",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS credit_card_id INTEGER REFERENCES finance_credit_cards(id) ON DELETE SET NULL",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS finance_transaction_id INTEGER",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS finance_account_id INTEGER",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS credit_card_id INTEGER REFERENCES finance_credit_cards(id) ON DELETE SET NULL",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS finance_transaction_id INTEGER",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS operation_type VARCHAR(20)",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS launch_date DATE",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS amount NUMERIC(14,2) DEFAULT 0",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS category VARCHAR(160)",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS product_service VARCHAR(180)",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS description TEXT",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS counterparty_name VARCHAR(180)",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS document_number VARCHAR(120)",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS payment_method VARCHAR(80)",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS payment_condition VARCHAR(20) DEFAULT 'a_vista'",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS installment_count INTEGER DEFAULT 1",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS installment_frequency VARCHAR(20)",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS first_installment_date DATE",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS notes TEXT",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS source VARCHAR(40)",
        """
        CREATE TABLE IF NOT EXISTS finance_recurrences (
            id SERIAL PRIMARY KEY,
            farm_id INTEGER NOT NULL REFERENCES farms(id) ON DELETE CASCADE,
            step_months INTEGER NOT NULL DEFAULT 1,
            start_date DATE NOT NULL,
            first_date DATE NOT NULL,
            total_count INTEGER,
            current_amount NUMERIC(14,2) NOT NULL,
            amount_history TEXT,
            is_ended BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        "CREATE INDEX IF NOT EXISTS ix_finance_recurrences_farm_id ON finance_recurrences (farm_id)",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS recurrence_id INTEGER REFERENCES finance_recurrences(id) ON DELETE SET NULL",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS recurrence_seq INTEGER",
        "CREATE INDEX IF NOT EXISTS ix_finance_transactions_recurrence_id ON finance_transactions (recurrence_id)",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_finance_transactions_recurrence_seq ON finance_transactions (recurrence_id, recurrence_seq)",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT NOW()",
        "ALTER TABLE finance_transaction_installments ADD COLUMN IF NOT EXISTS finance_transaction_id INTEGER",
        "ALTER TABLE finance_transaction_installments ADD COLUMN IF NOT EXISTS installment_number INTEGER",
        "ALTER TABLE finance_transaction_installments ADD COLUMN IF NOT EXISTS due_date DATE",
        "ALTER TABLE finance_transaction_installments ADD COLUMN IF NOT EXISTS amount NUMERIC(14,2) DEFAULT 0",
        "ALTER TABLE finance_transaction_installments ADD COLUMN IF NOT EXISTS status VARCHAR(30) DEFAULT 'pendente'",
        "ALTER TABLE finance_transaction_installments ADD COLUMN IF NOT EXISTS paid_at DATE",
        "ALTER TABLE finance_transaction_installments ADD COLUMN IF NOT EXISTS payment_notes TEXT",
        "ALTER TABLE finance_transaction_installments ADD COLUMN IF NOT EXISTS paid_account_id INTEGER REFERENCES finance_accounts(id) ON DELETE SET NULL",
        "ALTER TABLE finance_transaction_installments ADD COLUMN IF NOT EXISTS paid_amount NUMERIC(14,2)",
        "ALTER TABLE finance_transaction_installments ADD COLUMN IF NOT EXISTS is_remainder BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE finance_transaction_installments ADD COLUMN IF NOT EXISTS has_own_amount BOOLEAN NOT NULL DEFAULT FALSE",
        "CREATE INDEX IF NOT EXISTS ix_finance_transaction_installments_paid_account_id ON finance_transaction_installments (paid_account_id)",
        "ALTER TABLE finance_transaction_installments ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT NOW()",
        "ALTER TABLE finance_transaction_attachments ADD COLUMN IF NOT EXISTS finance_transaction_id INTEGER",
        "ALTER TABLE finance_transaction_attachments ADD COLUMN IF NOT EXISTS filename VARCHAR(255)",
        "ALTER TABLE finance_transaction_attachments ADD COLUMN IF NOT EXISTS content_type VARCHAR(120)",
        "ALTER TABLE finance_transaction_attachments ADD COLUMN IF NOT EXISTS file_data BYTEA",
        "ALTER TABLE finance_transaction_attachments ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT NOW()",
        "ALTER TABLE finance_custom_banks ADD COLUMN IF NOT EXISTS bank_code VARCHAR(12)",
        "ALTER TABLE finance_custom_banks ADD COLUMN IF NOT EXISTS bank_name VARCHAR(180)",
        "ALTER TABLE finance_custom_banks ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT NOW()",
        "ALTER TABLE agronomic_profiles ADD COLUMN IF NOT EXISTS cultivar VARCHAR(120)",
        "ALTER TABLE agronomic_profiles ADD COLUMN IF NOT EXISTS production_system VARCHAR(120)",
        "ALTER TABLE agronomic_profiles ADD COLUMN IF NOT EXISTS altitude_meters INTEGER",
        "ALTER TABLE agronomic_profiles ADD COLUMN IF NOT EXISTS terrain_slope VARCHAR(80)",
        "ALTER TABLE agronomic_profiles ADD COLUMN IF NOT EXISTS sun_exposure VARCHAR(80)",
        "ALTER TABLE agronomic_profiles ADD COLUMN IF NOT EXISTS target_productivity_sacks_per_ha NUMERIC(10,2)",
        "ALTER TABLE agronomic_profiles ADD COLUMN IF NOT EXISTS last_liming_date DATE",
        "ALTER TABLE agronomic_profiles ADD COLUMN IF NOT EXISTS last_gypsum_date DATE",
        "ALTER TABLE agronomic_profiles ADD COLUMN IF NOT EXISTS last_organic_matter_date DATE",
        "ALTER TABLE agronomic_profiles ADD COLUMN IF NOT EXISTS pruning_history TEXT",
        "ALTER TABLE agronomic_profiles ADD COLUMN IF NOT EXISTS current_limitations TEXT",
        "ALTER TABLE input_recommendations ADD COLUMN IF NOT EXISTS dose_mode VARCHAR(20) NOT NULL DEFAULT 'per_ha'",
        "ALTER TABLE input_recommendations ADD COLUMN IF NOT EXISTS application_method VARCHAR(40) NOT NULL DEFAULT 'fertirrigacao'",
        "ALTER TABLE rainfall_records ADD COLUMN IF NOT EXISTS plot_id INTEGER REFERENCES plots(id) ON DELETE SET NULL",
        "ALTER TABLE agricultural_operations ADD COLUMN IF NOT EXISTS status VARCHAR(20) NOT NULL DEFAULT 'realizada'",
        "ALTER TABLE agricultural_operations ADD COLUMN IF NOT EXISTS equipment_asset_id INTEGER REFERENCES equipment_assets(id) ON DELETE SET NULL",
        "ALTER TABLE agricultural_operations ADD COLUMN IF NOT EXISTS pest_incident_id INTEGER REFERENCES pest_incidents(id) ON DELETE SET NULL",
        "ALTER TABLE agricultural_operations ADD COLUMN IF NOT EXISTS equipment_hours NUMERIC(8,2)",
        "ALTER TABLE agricultural_operations ADD COLUMN IF NOT EXISTS spray_volume_liters NUMERIC(10,2)",
        "ALTER TABLE agricultural_operations ADD COLUMN IF NOT EXISTS withdrawal_days INTEGER",
        "ALTER TABLE agricultural_operations ADD COLUMN IF NOT EXISTS target_pest VARCHAR(140)",
        "ALTER TABLE agricultural_operations ADD COLUMN IF NOT EXISTS pruning_subtype VARCHAR(60)",
        "ALTER TABLE agricultural_operations ADD COLUMN IF NOT EXISTS inputs_cost NUMERIC(12,2) DEFAULT 0",
        "ALTER TABLE pest_incidents ADD COLUMN IF NOT EXISTS status VARCHAR(24) NOT NULL DEFAULT 'ativa'",
        "ALTER TABLE pest_incidents ADD COLUMN IF NOT EXISTS incidence_pct NUMERIC(5,2)",
        "ALTER TABLE pest_incidents ADD COLUMN IF NOT EXISTS reinspection_date DATE",
        "ALTER TABLE pest_incidents ADD COLUMN IF NOT EXISTS resolved_date DATE",
        "ALTER TABLE pest_incidents ADD COLUMN IF NOT EXISTS photo_filename VARCHAR(255)",
        "ALTER TABLE pest_incidents ADD COLUMN IF NOT EXISTS photo_content_type VARCHAR(120)",
        "ALTER TABLE pest_incidents ADD COLUMN IF NOT EXISTS photo_data BYTEA",
        "ALTER TABLE pest_incidents ADD COLUMN IF NOT EXISTS sampled_count INTEGER",
        "ALTER TABLE pest_incidents ADD COLUMN IF NOT EXISTS affected_count INTEGER",
        "ALTER TABLE pest_incidents ADD COLUMN IF NOT EXISTS control_threshold_pct NUMERIC(5,2)",
        "ALTER TABLE pest_incidents ADD COLUMN IF NOT EXISTS location_in_plot VARCHAR(40)",
        "ALTER TABLE pest_incidents ADD COLUMN IF NOT EXISTS created_by VARCHAR(160)",
        "ALTER TABLE agricultural_operations ADD COLUMN IF NOT EXISTS planned_input_id INTEGER",
        "ALTER TABLE agricultural_operations ADD COLUMN IF NOT EXISTS planned_input_qty NUMERIC(12,2)",
        "ALTER TABLE input_catalog ADD COLUMN IF NOT EXISTS organization_id INTEGER REFERENCES organizations(id) ON DELETE SET NULL",
        "ALTER TABLE input_catalog ADD COLUMN IF NOT EXISTS item_type VARCHAR(40) DEFAULT 'insumo_agricola'",
        "ALTER TABLE input_catalog ADD COLUMN IF NOT EXISTS category VARCHAR(120) DEFAULT 'Geral'",
        "CREATE INDEX IF NOT EXISTS ix_input_catalog_organization_id ON input_catalog(organization_id)",
        "ALTER TABLE input_catalog DROP CONSTRAINT IF EXISTS input_catalog_normalized_name_key",
        """
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM pg_indexes
                WHERE schemaname = current_schema()
                  AND indexname = 'ix_input_catalog_normalized_name'
                  AND indexdef LIKE 'CREATE UNIQUE INDEX%'
            ) THEN
                DROP INDEX ix_input_catalog_normalized_name;
            END IF;
        END $$;
        """,
        "CREATE INDEX IF NOT EXISTS ix_input_catalog_normalized_name ON input_catalog(normalized_name)",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS input_id INTEGER",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS normalized_name VARCHAR(180)",
        "ALTER TABLE input_recommendation_items ADD COLUMN IF NOT EXISTS input_id INTEGER",
        "ALTER TABLE fertilization_items ADD COLUMN IF NOT EXISTS input_id INTEGER",
        "ALTER TABLE fertilization_schedule_items ADD COLUMN IF NOT EXISTS input_id INTEGER",
        "ALTER TABLE coffee_varieties ADD COLUMN IF NOT EXISTS organization_id INTEGER REFERENCES organizations(id) ON DELETE SET NULL",
        "ALTER TABLE coffee_varieties ADD COLUMN IF NOT EXISTS flavor_profile VARCHAR(180)",
        "ALTER TABLE coffee_varieties ADD COLUMN IF NOT EXISTS plant_height VARCHAR(20)",
        "ALTER TABLE coffee_varieties ADD COLUMN IF NOT EXISTS rust_resistance VARCHAR(20)",
        "ALTER TABLE coffee_varieties ADD COLUMN IF NOT EXISTS map_color VARCHAR(9)",
        "ALTER TABLE coffee_varieties DROP CONSTRAINT IF EXISTS coffee_varieties_name_key",
        "CREATE INDEX IF NOT EXISTS ix_coffee_varieties_organization_id ON coffee_varieties(organization_id)",
        """
        UPDATE coffee_varieties
        SET organization_id = (SELECT id FROM organizations WHERE slug = 'sisfarm' LIMIT 1)
        WHERE organization_id IS NULL
        """,
        """
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conname = 'uq_coffee_varieties_organization_name'
            ) THEN
                ALTER TABLE coffee_varieties
                ADD CONSTRAINT uq_coffee_varieties_organization_name UNIQUE (organization_id, name);
            END IF;
        END $$;
        """,
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS planting_date DATE",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS farm_id INTEGER",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS spacing_row_meters NUMERIC(8,2)",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS spacing_plant_meters NUMERIC(8,2)",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS estimated_yield_sacks NUMERIC(10,2)",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS centroid_lat NUMERIC(10,6)",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS centroid_lng NUMERIC(10,6)",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS boundary_geojson TEXT",
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS boundary_geojson TEXT",
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS car_registration_number VARCHAR(140)",
        "CREATE INDEX IF NOT EXISTS ix_farms_car_registration_number ON farms(car_registration_number)",
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS ccir_number VARCHAR(80)",
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS itr_registration_number VARCHAR(100)",
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS property_registration_number VARCHAR(140)",
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS registry_office VARCHAR(180)",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS irrigation_type VARCHAR(40) DEFAULT 'none'",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS irrigation_line_count INTEGER",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS irrigation_line_length_meters NUMERIC(10,2)",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS drip_spacing_meters NUMERIC(8,3)",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS drip_liters_per_hour NUMERIC(10,2)",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS sprinkler_count INTEGER",
        "ALTER TABLE plots ADD COLUMN IF NOT EXISTS sprinkler_liters_per_hour NUMERIC(10,2)",
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS notes TEXT",
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS car_status VARCHAR(80)",
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS car_condition VARCHAR(180)",
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS car_declared_area NUMERIC(12,2)",
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS car_legal_reserve_ha NUMERIC(12,2)",
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS car_app_ha NUMERIC(12,2)",
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS car_checked_at DATE",
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS area_ack_ha NUMERIC(12,2)",
        "ALTER TABLE farms ADD COLUMN IF NOT EXISTS activities VARCHAR(60) DEFAULT 'agricultura'",
        "ALTER TABLE farm_attachments ADD COLUMN IF NOT EXISTS doc_type VARCHAR(60)",
        "ALTER TABLE farm_attachments ADD COLUMN IF NOT EXISTS reference VARCHAR(120)",
        "ALTER TABLE farm_attachments ADD COLUMN IF NOT EXISTS valid_until DATE",
        "ALTER TABLE plots ALTER COLUMN location DROP NOT NULL",
        "ALTER TABLE irrigation_records ADD COLUMN IF NOT EXISTS water_volume_mm NUMERIC(10,2)",
        "ALTER TABLE irrigation_records ADD COLUMN IF NOT EXISTS method VARCHAR(80)",
        "ALTER TABLE irrigation_records ADD COLUMN IF NOT EXISTS volume_liters NUMERIC(12,2)",
        "ALTER TABLE irrigation_records ADD COLUMN IF NOT EXISTS duration_minutes INTEGER",
        "ALTER TABLE irrigation_records ADD COLUMN IF NOT EXISTS origin VARCHAR(40) DEFAULT 'manual'",
        "ALTER TABLE irrigation_records ADD COLUMN IF NOT EXISTS reference_type VARCHAR(40)",
        "ALTER TABLE irrigation_records ADD COLUMN IF NOT EXISTS reference_id INTEGER",
        "ALTER TABLE coffee_commercialization_records ADD COLUMN IF NOT EXISTS sale_code VARCHAR(20)",
        "ALTER TABLE coffee_commercialization_records ADD COLUMN IF NOT EXISTS contract_number VARCHAR(60)",
        "ALTER TABLE coffee_commercialization_records ADD COLUMN IF NOT EXISTS delivery_due_date DATE",
        "ALTER TABLE coffee_commercialization_records ADD COLUMN IF NOT EXISTS delivered_on DATE",
        "ALTER TABLE coffee_commercialization_records ADD COLUMN IF NOT EXISTS received_on DATE",
        "ALTER TABLE coffee_commercialization_records ADD COLUMN IF NOT EXISTS funrural_percent NUMERIC(6,3)",
        "ALTER TABLE coffee_commercialization_records ADD COLUMN IF NOT EXISTS brokerage_percent NUMERIC(6,3)",
        "ALTER TABLE coffee_commercialization_records ADD COLUMN IF NOT EXISTS freight_value NUMERIC(14,2)",
        "ALTER TABLE coffee_commercialization_records ADD COLUMN IF NOT EXISTS discount_value NUMERIC(14,2)",
        # Entrega e recebimento independentes: vendas antigas ganham as datas que a situação já indicava.
        "UPDATE coffee_commercialization_records SET delivered_on = sale_date WHERE status IN ('entregue', 'recebido') AND delivered_on IS NULL AND received_on IS NULL",
        "UPDATE coffee_commercialization_records SET received_on = sale_date WHERE status = 'recebido' AND received_on IS NULL",
        "ALTER TABLE coffee_commercialization_records ADD COLUMN IF NOT EXISTS net_value NUMERIC(14,2)",
        "CREATE INDEX IF NOT EXISTS ix_coffee_commercialization_records_sale_code ON coffee_commercialization_records (sale_code)",
        "UPDATE coffee_commercialization_records SET sale_code = 'V-' || LPAD(id::text, 4, '0') WHERE sale_code IS NULL",
        "UPDATE coffee_commercialization_records SET net_value = total_value, discount_value = 0 WHERE net_value IS NULL",
        "ALTER TABLE coffee_commercialization_records ADD COLUMN IF NOT EXISTS buyer_id INTEGER REFERENCES coffee_buyers(id) ON DELETE SET NULL",
        "CREATE INDEX IF NOT EXISTS ix_coffee_commercialization_records_buyer_id ON coffee_commercialization_records (buyer_id)",
        "ALTER TABLE coffee_commercialization_records ADD COLUMN IF NOT EXISTS cancelled_at TIMESTAMPTZ",
        """
        CREATE TABLE IF NOT EXISTS coffee_sale_sequences (
            farm_id INTEGER PRIMARY KEY REFERENCES farms(id) ON DELETE CASCADE,
            last_number INTEGER NOT NULL DEFAULT 0,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        """
        INSERT INTO coffee_sale_sequences (farm_id, last_number, updated_at)
        SELECT farm_id, MAX(num) AS last_number, NOW()
        FROM (
            SELECT farm_id, CAST(SUBSTRING(sale_code FROM '^V-([0-9]+)$') AS INTEGER) AS num
            FROM coffee_commercialization_records
            WHERE sale_code ~ '^V-[0-9]+$'
            UNION ALL
            SELECT farm_id, CAST(SUBSTRING(sale_code FROM '^V-([0-9]+)$') AS INTEGER) AS num
            FROM nfe_drafts
            WHERE sale_code ~ '^V-[0-9]+$'
        ) used_codes
        WHERE farm_id IS NOT NULL AND num IS NOT NULL
        GROUP BY farm_id
        ON CONFLICT (farm_id) DO UPDATE
        SET last_number = GREATEST(coffee_sale_sequences.last_number, EXCLUDED.last_number),
            updated_at = NOW()
        """,
        "ALTER TABLE coffee_buyers ADD COLUMN IF NOT EXISTS municipality_code VARCHAR(7)",
        "ALTER TABLE coffee_buyers ADD COLUMN IF NOT EXISTS ie_indicator VARCHAR(20)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS measure_unit VARCHAR(20)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS measured_quantity NUMERIC(14,2)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS yield_factor NUMERIC(10,3)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS sacks_estimated BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS lot_stage VARCHAR(30)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS storage_location VARCHAR(120)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS warehouse_receipt VARCHAR(60)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS processed_on DATE",
        "ALTER TABLE coffee_classifications ADD COLUMN IF NOT EXISTS analysis_kind VARCHAR(20)",
        "ALTER TABLE coffee_classifications ADD COLUMN IF NOT EXISTS sample_number VARCHAR(60)",
        "ALTER TABLE coffee_classifications ADD COLUMN IF NOT EXISTS broca_percentage NUMERIC(5,2)",
        "ALTER TABLE coffee_classifications ADD COLUMN IF NOT EXISTS flavor_notes VARCHAR(400)",
        "ALTER TABLE coffee_sensory_attributes ADD COLUMN IF NOT EXISTS hint VARCHAR(160)",
        "ALTER TABLE coffee_sensory_attributes ADD COLUMN IF NOT EXISTS sort_order INTEGER",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS season_id INTEGER REFERENCES crop_seasons(id) ON DELETE SET NULL",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS productivity_per_hectare NUMERIC(10,2)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS lot_code VARCHAR(40)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS harvest_type VARCHAR(40)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS coffee_stage VARCHAR(40)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS initial_destination VARCHAR(60)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS responsible_name VARCHAR(160)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS work_shift VARCHAR(30)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS maturation_percentage NUMERIC(5,2)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS impurity_percentage NUMERIC(5,2)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS input_moisture_percentage NUMERIC(5,2)",
        "ALTER TABLE harvest_records ADD COLUMN IF NOT EXISTS volume_count INTEGER",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS purchase_date DATE",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS supplier_name VARCHAR(160)",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS batch_number VARCHAR(120)",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS manufacture_date DATE",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS expiration_date DATE",
        "CREATE INDEX IF NOT EXISTS ix_purchased_inputs_expiration_date ON purchased_inputs(expiration_date)",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS available_quantity NUMERIC(12,2)",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS low_stock_threshold NUMERIC(10,2)",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS payment_condition VARCHAR(20) DEFAULT 'a_vista'",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS payment_method VARCHAR(80)",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS installment_count INTEGER DEFAULT 1",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS installment_frequency VARCHAR(20)",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS first_installment_date DATE",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS entry_origin VARCHAR(40) NOT NULL DEFAULT 'purchase'",
        "ALTER TABLE purchased_inputs ADD COLUMN IF NOT EXISTS adjustment_reason VARCHAR(100)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS payment_condition VARCHAR(20) DEFAULT 'a_vista'",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS payment_method VARCHAR(80)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS installment_count INTEGER DEFAULT 1",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS installment_frequency VARCHAR(20)",
        "ALTER TABLE equipment_assets ADD COLUMN IF NOT EXISTS first_installment_date DATE",
        "ALTER TABLE fertilization_records ADD COLUMN IF NOT EXISTS season_id INTEGER",
        "ALTER TABLE fertilization_schedules ADD COLUMN IF NOT EXISTS season_id INTEGER",
        "ALTER TABLE fertilization_records ADD COLUMN IF NOT EXISTS duration_minutes INTEGER",
        "ALTER TABLE fertilization_schedules ADD COLUMN IF NOT EXISTS duration_minutes INTEGER",
        "ALTER TABLE fertilization_records ADD COLUMN IF NOT EXISTS application_method VARCHAR(40) NOT NULL DEFAULT 'fertirrigacao'",
        "ALTER TABLE fertilization_schedules ADD COLUMN IF NOT EXISTS application_method VARCHAR(40) NOT NULL DEFAULT 'fertirrigacao'",
        "ALTER TABLE fertilization_records ADD COLUMN IF NOT EXISTS responsible_name VARCHAR(160)",
        "ALTER TABLE fertilization_schedules ADD COLUMN IF NOT EXISTS responsible_name VARCHAR(160)",
        "ALTER TABLE fertilization_records ADD COLUMN IF NOT EXISTS recipe_name VARCHAR(160)",
        "ALTER TABLE fertilization_schedules ADD COLUMN IF NOT EXISTS recipe_name VARCHAR(160)",
        "ALTER TABLE stock_outputs ADD COLUMN IF NOT EXISTS season_id INTEGER",
        "ALTER TABLE stock_outputs ADD COLUMN IF NOT EXISTS adjustment_reason VARCHAR(100)",
        "UPDATE stock_outputs SET unit_cost = NULL, total_cost = NULL WHERE reference_type = 'stock_adjustment_output'",
        """
        CREATE TABLE IF NOT EXISTS stock_inventory_sessions (
            id SERIAL PRIMARY KEY,
            farm_id INTEGER NOT NULL REFERENCES farms(id),
            inventory_date DATE NOT NULL,
            status VARCHAR(20) NOT NULL DEFAULT 'completed',
            responsible_name VARCHAR(120),
            notes TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        "ALTER TABLE stock_inventory_sessions ADD COLUMN IF NOT EXISTS responsible_name VARCHAR(120)",
        "CREATE INDEX IF NOT EXISTS ix_stock_inventory_sessions_farm_id ON stock_inventory_sessions(farm_id)",
        """
        CREATE TABLE IF NOT EXISTS stock_inventory_items (
            id SERIAL PRIMARY KEY,
            session_id INTEGER NOT NULL REFERENCES stock_inventory_sessions(id) ON DELETE CASCADE,
            input_id INTEGER NOT NULL REFERENCES input_catalog(id),
            system_quantity NUMERIC(12,2) NOT NULL,
            counted_quantity NUMERIC(12,2) NOT NULL,
            difference_quantity NUMERIC(12,2) NOT NULL,
            unit VARCHAR(20) NOT NULL,
            adjustment_entry_id INTEGER,
            adjustment_output_id INTEGER
        )
        """,
        "CREATE INDEX IF NOT EXISTS ix_stock_inventory_items_session_id ON stock_inventory_items(session_id)",
        """
        CREATE TABLE IF NOT EXISTS equipment_maintenance_plans (
            id SERIAL PRIMARY KEY,
            asset_id INTEGER NOT NULL REFERENCES equipment_assets(id) ON DELETE CASCADE,
            maintenance_type VARCHAR(30) NOT NULL DEFAULT 'preventiva',
            description VARCHAR(220) NOT NULL,
            responsible_name VARCHAR(160),
            supplier_name VARCHAR(180),
            interval_days INTEGER,
            interval_hours NUMERIC(12,2),
            next_due_date DATE,
            next_due_hours NUMERIC(12,2),
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            notes TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        "CREATE INDEX IF NOT EXISTS ix_equipment_maintenance_plans_asset_id ON equipment_maintenance_plans(asset_id)",
        "CREATE INDEX IF NOT EXISTS ix_equipment_maintenance_plans_next_due_date ON equipment_maintenance_plans(next_due_date)",
        """
        CREATE TABLE IF NOT EXISTS equipment_maintenances (
            id SERIAL PRIMARY KEY,
            asset_id INTEGER NOT NULL REFERENCES equipment_assets(id) ON DELETE CASCADE,
            plan_id INTEGER REFERENCES equipment_maintenance_plans(id) ON DELETE SET NULL,
            finance_transaction_id INTEGER REFERENCES finance_transactions(id) ON DELETE SET NULL,
            maintenance_date DATE NOT NULL,
            maintenance_type VARCHAR(30) NOT NULL DEFAULT 'preventiva',
            status VARCHAR(30) NOT NULL DEFAULT 'agendada',
            description VARCHAR(220) NOT NULL,
            responsible_name VARCHAR(160),
            supplier_name VARCHAR(180),
            meter_reading_hours NUMERIC(12,2),
            service_cost NUMERIC(12,2),
            parts_cost NUMERIC(12,2),
            next_due_date DATE,
            next_due_hours NUMERIC(12,2),
            notes TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        "ALTER TABLE equipment_maintenances ADD COLUMN IF NOT EXISTS plan_id INTEGER REFERENCES equipment_maintenance_plans(id) ON DELETE SET NULL",
        "ALTER TABLE equipment_maintenances ADD COLUMN IF NOT EXISTS finance_transaction_id INTEGER REFERENCES finance_transactions(id) ON DELETE SET NULL",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS is_reversed BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE finance_transactions ADD COLUMN IF NOT EXISTS reversed_at TIMESTAMPTZ",
        "CREATE INDEX IF NOT EXISTS ix_equipment_maintenances_asset_id ON equipment_maintenances(asset_id)",
        "CREATE INDEX IF NOT EXISTS ix_equipment_maintenances_plan_id ON equipment_maintenances(plan_id)",
        "CREATE INDEX IF NOT EXISTS ix_equipment_maintenances_finance_transaction_id ON equipment_maintenances(finance_transaction_id)",
        "ALTER TABLE equipment_maintenances ADD COLUMN IF NOT EXISTS machine_stopped BOOLEAN",
        "ALTER TABLE equipment_maintenances ADD COLUMN IF NOT EXISTS supplier_contact VARCHAR(120)",
        "ALTER TABLE equipment_maintenance_plans ADD COLUMN IF NOT EXISTS warn_days INTEGER",
        "ALTER TABLE equipment_maintenance_plans ADD COLUMN IF NOT EXISTS warn_hours NUMERIC(12,2)",
        "ALTER TABLE equipment_maintenance_plans ADD COLUMN IF NOT EXISTS default_parts TEXT",
        "CREATE INDEX IF NOT EXISTS ix_finance_transactions_is_reversed ON finance_transactions(is_reversed)",
        "CREATE INDEX IF NOT EXISTS ix_finance_transactions_plot_season ON finance_transactions(plot_id, season_id)",
        """
        CREATE TABLE IF NOT EXISTS agricultural_operations (
            id SERIAL PRIMARY KEY,
            plot_id INTEGER NOT NULL REFERENCES plots(id) ON DELETE CASCADE,
            season_id INTEGER REFERENCES crop_seasons(id) ON DELETE SET NULL,
            finance_transaction_id INTEGER REFERENCES finance_transactions(id) ON DELETE SET NULL,
            operation_date DATE NOT NULL,
            operation_type VARCHAR(80) NOT NULL,
            responsible_name VARCHAR(160) NOT NULL,
            notes TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        "CREATE INDEX IF NOT EXISTS ix_agricultural_operations_plot_season ON agricultural_operations(plot_id, season_id)",
        "CREATE INDEX IF NOT EXISTS ix_equipment_maintenances_maintenance_date ON equipment_maintenances(maintenance_date)",
        """
        CREATE TABLE IF NOT EXISTS equipment_maintenance_attachments (
            id SERIAL PRIMARY KEY,
            maintenance_id INTEGER NOT NULL REFERENCES equipment_maintenances(id) ON DELETE CASCADE,
            filename VARCHAR(255) NOT NULL,
            content_type VARCHAR(120) NOT NULL,
            file_data BYTEA NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        "CREATE INDEX IF NOT EXISTS ix_equipment_maintenance_attachments_maintenance_id ON equipment_maintenance_attachments(maintenance_id)",
        "ALTER TABLE input_recommendations ADD COLUMN IF NOT EXISTS plot_id INTEGER",
        "ALTER TABLE fertilization_items ADD COLUMN IF NOT EXISTS purchased_input_id INTEGER",
        "ALTER TABLE fertilization_items ADD COLUMN IF NOT EXISTS unit_cost NUMERIC(10,4)",
        "ALTER TABLE fertilization_items ADD COLUMN IF NOT EXISTS total_cost NUMERIC(12,2)",
        """
        CREATE TABLE IF NOT EXISTS audit_logs (
            id SERIAL PRIMARY KEY,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            actor_user_id INTEGER REFERENCES users(id) ON DELETE SET NULL,
            actor_email VARCHAR(120),
            organization_id INTEGER REFERENCES organizations(id) ON DELETE SET NULL,
            event_type VARCHAR(80) NOT NULL,
            outcome VARCHAR(20) NOT NULL DEFAULT 'success',
            http_method VARCHAR(12),
            path VARCHAR(500),
            status_code INTEGER,
            ip_address VARCHAR(45),
            user_agent VARCHAR(400),
            duration_ms NUMERIC(12,2),
            metadata_json TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS ix_audit_logs_created_at ON audit_logs (created_at DESC)",
        "CREATE INDEX IF NOT EXISTS ix_audit_logs_actor_user_id ON audit_logs (actor_user_id)",
        "CREATE INDEX IF NOT EXISTS ix_audit_logs_event_type ON audit_logs (event_type)",
        "CREATE INDEX IF NOT EXISTS ix_audit_logs_organization_id ON audit_logs (organization_id)",
        """
        CREATE TABLE IF NOT EXISTS permissions (
            id SERIAL PRIMARY KEY,
            code VARCHAR(80) UNIQUE NOT NULL,
            description TEXT NOT NULL DEFAULT ''
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS roles (
            id SERIAL PRIMARY KEY,
            organization_id INTEGER NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
            name VARCHAR(120) NOT NULL,
            slug VARCHAR(80) NOT NULL,
            is_system BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT uq_roles_organization_slug UNIQUE (organization_id, slug)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS role_permissions (
            role_id INTEGER NOT NULL REFERENCES roles(id) ON DELETE CASCADE,
            permission_id INTEGER NOT NULL REFERENCES permissions(id) ON DELETE CASCADE,
            PRIMARY KEY (role_id, permission_id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS user_roles (
            user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            role_id INTEGER NOT NULL REFERENCES roles(id) ON DELETE CASCADE,
            PRIMARY KEY (user_id, role_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS ix_roles_organization_id ON roles (organization_id)",
        "CREATE INDEX IF NOT EXISTS ix_user_roles_user_id ON user_roles (user_id)",
        """
        CREATE TABLE IF NOT EXISTS automated_test_runs (
            id SERIAL PRIMARY KEY,
            trigger_source VARCHAR(40) NOT NULL DEFAULT 'manual',
            overall_status VARCHAR(20) NOT NULL DEFAULT 'running',
            is_running BOOLEAN NOT NULL DEFAULT TRUE,
            deploy_revision VARCHAR(64),
            environment VARCHAR(20) NOT NULL DEFAULT 'development',
            initiated_by_user_id INTEGER REFERENCES users(id) ON DELETE SET NULL,
            duration_seconds NUMERIC(10,2),
            summary_json TEXT,
            started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            finished_at TIMESTAMPTZ,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
        "CREATE INDEX IF NOT EXISTS ix_automated_test_runs_finished_at ON automated_test_runs (finished_at DESC)",
        "CREATE INDEX IF NOT EXISTS ix_automated_test_runs_deploy_revision ON automated_test_runs (deploy_revision)",
        """
        CREATE TABLE IF NOT EXISTS automated_test_suite_results (
            id SERIAL PRIMARY KEY,
            run_id INTEGER NOT NULL REFERENCES automated_test_runs(id) ON DELETE CASCADE,
            suite_id VARCHAR(60) NOT NULL,
            suite_name VARCHAR(160) NOT NULL,
            suite_domain VARCHAR(120) NOT NULL DEFAULT '',
            status VARCHAR(20) NOT NULL DEFAULT 'unknown',
            passed_count INTEGER NOT NULL DEFAULT 0,
            failed_count INTEGER NOT NULL DEFAULT 0,
            skipped_count INTEGER NOT NULL DEFAULT 0,
            error_count INTEGER NOT NULL DEFAULT 0,
            duration_seconds NUMERIC(10,2) NOT NULL DEFAULT 0,
            failures_json TEXT,
            output_tail TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS ix_automated_test_suite_results_run_id ON automated_test_suite_results (run_id)",
        "CREATE INDEX IF NOT EXISTS ix_automated_test_suite_results_suite_id ON automated_test_suite_results (suite_id)",
        "ALTER TABLE nfe_fiscal_operations ADD COLUMN IF NOT EXISTS icms_rate VARCHAR(10) NOT NULL DEFAULT ''",
        "ALTER TABLE nfe_fiscal_operations ADD COLUMN IF NOT EXISTS cbs_rate VARCHAR(10) NOT NULL DEFAULT ''",
        "ALTER TABLE nfe_fiscal_operations ADD COLUMN IF NOT EXISTS ibs_uf_rate VARCHAR(10) NOT NULL DEFAULT ''",
        "ALTER TABLE nfe_fiscal_operations ADD COLUMN IF NOT EXISTS ibs_municipal_rate VARCHAR(10) NOT NULL DEFAULT ''",
        # Marketing (fase 2): níveis da IA, campanhas e envio real
        "ALTER TABLE marketing_flows ADD COLUMN IF NOT EXISTS overrides JSON",
        "ALTER TABLE marketing_flows ADD COLUMN IF NOT EXISTS definition JSON",
        "ALTER TABLE marketing_flows ADD COLUMN IF NOT EXISTS origin VARCHAR(10) NOT NULL DEFAULT 'catalogo'",
        "ALTER TABLE marketing_flows ADD COLUMN IF NOT EXISTS created_by_email VARCHAR(254)",
        "ALTER TABLE marketing_messages ADD COLUMN IF NOT EXISTS campaign_id INTEGER REFERENCES marketing_campaigns(id) ON DELETE SET NULL",
        "ALTER TABLE marketing_messages ADD COLUMN IF NOT EXISTS step_key VARCHAR(12)",
        "ALTER TABLE marketing_enrollments ADD COLUMN IF NOT EXISTS path VARCHAR(60)",
        "ALTER TABLE marketing_enrollments ADD COLUMN IF NOT EXISTS until_at TIMESTAMPTZ",
        "ALTER TABLE marketing_enrollments ADD COLUMN IF NOT EXISTS entry_trigger VARCHAR(30)",
        "ALTER TABLE marketing_enrollments ADD COLUMN IF NOT EXISTS goal_at TIMESTAMP WITH TIME ZONE",
        "ALTER TABLE marketing_enrollments ADD COLUMN IF NOT EXISTS goal_step VARCHAR(60)",
        "ALTER TABLE marketing_leads ADD COLUMN IF NOT EXISTS tags JSON",
        "ALTER TABLE marketing_messages ADD COLUMN IF NOT EXISTS assignee VARCHAR(60)",
        "ALTER TABLE marketing_messages ADD COLUMN IF NOT EXISTS due_at TIMESTAMP WITH TIME ZONE",
        "ALTER TABLE marketing_messages ADD COLUMN IF NOT EXISTS variant VARCHAR(1)",
        "ALTER TABLE marketing_messages ADD COLUMN IF NOT EXISTS provider_id VARCHAR(160)",
        "ALTER TABLE marketing_messages ADD COLUMN IF NOT EXISTS replied_at TIMESTAMPTZ",
        "CREATE INDEX IF NOT EXISTS ix_marketing_messages_campaign_id ON marketing_messages (campaign_id)",
        "CREATE INDEX IF NOT EXISTS ix_marketing_messages_provider_id ON marketing_messages (provider_id)",
        "ALTER TABLE marketing_settings ADD COLUMN IF NOT EXISTS email_mode VARCHAR(10) NOT NULL DEFAULT 'simulado'",
        "ALTER TABLE marketing_settings ADD COLUMN IF NOT EXISTS whatsapp_mode VARCHAR(10) NOT NULL DEFAULT 'simulado'",
        "ALTER TABLE marketing_settings ADD COLUMN IF NOT EXISTS whatsapp_template VARCHAR(80)",
        "ALTER TABLE marketing_settings ADD COLUMN IF NOT EXISTS reply_to VARCHAR(254)",
        "ALTER TABLE marketing_settings ADD COLUMN IF NOT EXISTS email_daily_limit INTEGER NOT NULL DEFAULT 300",
        "ALTER TABLE marketing_settings ADD COLUMN IF NOT EXISTS email_monthly_limit INTEGER NOT NULL DEFAULT 5000",
        "ALTER TABLE marketing_settings ADD COLUMN IF NOT EXISTS email_warmup_initial INTEGER NOT NULL DEFAULT 50",
        "ALTER TABLE marketing_settings ADD COLUMN IF NOT EXISTS email_warmup_start DATE",
        "ALTER TABLE marketing_settings ADD COLUMN IF NOT EXISTS email_warmup_level INTEGER",
        "ALTER TABLE marketing_settings ADD COLUMN IF NOT EXISTS email_warmup_checked_on DATE",
        "ALTER TABLE marketing_settings ADD COLUMN IF NOT EXISTS email_warmup_note VARCHAR(200)",
        "ALTER TABLE marketing_settings ADD COLUMN IF NOT EXISTS email_suspended_reason VARCHAR(200)",
        "ALTER TABLE marketing_settings ADD COLUMN IF NOT EXISTS email_suspended_at TIMESTAMPTZ",
        "ALTER TABLE marketing_messages ADD COLUMN IF NOT EXISTS delivery_status VARCHAR(20)",
        "ALTER TABLE marketing_campaigns ADD COLUMN IF NOT EXISTS design JSON",
        "ALTER TABLE marketing_campaigns ADD COLUMN IF NOT EXISTS tag VARCHAR(30)",
        "ALTER TABLE marketing_messages ADD COLUMN IF NOT EXISTS design JSON",
        "ALTER TABLE marketing_cards ADD COLUMN IF NOT EXISTS archived BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE marketing_banners ADD COLUMN IF NOT EXISTS archived BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE marketing_cta_presets ADD COLUMN IF NOT EXISTS archived BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE caf_consultations ADD COLUMN IF NOT EXISTS receipt_bytes BYTEA",
        "ALTER TABLE caf_consultations ADD COLUMN IF NOT EXISTS receipt_content_type VARCHAR(80) NOT NULL DEFAULT ''",
        "ALTER TABLE caf_consultations ADD COLUMN IF NOT EXISTS receipt_filename VARCHAR(160) NOT NULL DEFAULT ''",
        """
        CREATE TABLE IF NOT EXISTS one_time_data_migrations (
            migration_key VARCHAR(120) PRIMARY KEY,
            executed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """,
    ]
    with engine.begin() as connection:
        # Uma migração aguardando acesso exclusivo pode enfileirar consultas da instância ativa.
        connection.execute(text("SET LOCAL lock_timeout = '1s'"))
        # Tabelas marcadas como do Alembic (app mobile, sincronização) são criadas pelas migrations.
        Base.metadata.create_all(
            bind=connection,
            tables=[t for t in Base.metadata.tables.values() if t.info.get("managed_by") != "alembic"],
        )
        for statement in statements:
            connection.execute(text(statement))
        migration_key = "remove_orphaned_maintenance_finance_expenses_20261112"
        migration_started = connection.execute(
            text(
                """
                INSERT INTO one_time_data_migrations (migration_key)
                VALUES (:migration_key)
                ON CONFLICT (migration_key) DO NOTHING
                RETURNING migration_key
                """
            ),
            {"migration_key": migration_key},
        ).scalar_one_or_none()
        if migration_started:
            deleted = connection.execute(
                text(
                    """
                    DELETE FROM finance_transactions AS finance_transaction
                    WHERE LOWER(COALESCE(finance_transaction.source, '')) IN ('manutenção de patrimônio', 'manutencao de patrimonio')
                      AND NOT EXISTS (
                          SELECT 1
                          FROM equipment_maintenances maintenance
                          WHERE maintenance.finance_transaction_id = finance_transaction.id
                      )
                    """
                )
            )
            logger.info(
                "Migração pontual de despesas órfãs de manutenção concluída: %s lançamento(s) removido(s).",
                deleted.rowcount,
            )
        connection.execute(text("ALTER TABLE irrigation_records ALTER COLUMN water_volume_mm DROP NOT NULL"))
        connection.execute(text("ALTER TABLE irrigation_records ALTER COLUMN method DROP NOT NULL"))
        connection.execute(text("ALTER TABLE input_recommendations ALTER COLUMN purchased_input_id DROP NOT NULL"))
        connection.execute(text("ALTER TABLE input_recommendations ALTER COLUMN unit DROP NOT NULL"))
        connection.execute(text("ALTER TABLE input_recommendations ALTER COLUMN quantity_per_hectare DROP NOT NULL"))
        connection.execute(text("ALTER TABLE input_recommendation_items ALTER COLUMN purchased_input_id DROP NOT NULL"))
        connection.execute(text("ALTER TABLE fertilization_schedule_items ALTER COLUMN purchased_input_id DROP NOT NULL"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_trusted_browser_tokens_user_id ON trusted_browser_tokens(user_id)"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_trusted_browser_tokens_token_hash ON trusted_browser_tokens(token_hash)"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_trusted_browser_tokens_expires_at ON trusted_browser_tokens(expires_at)"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_password_reset_tokens_user_id ON password_reset_tokens(user_id)"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_password_reset_tokens_token_hash ON password_reset_tokens(token_hash)"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_password_reset_tokens_expires_at ON password_reset_tokens(expires_at)"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_password_change_verifications_user_id ON password_change_verifications(user_id)"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_password_change_verifications_expires_at ON password_change_verifications(expires_at)"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_purchased_input_attachments_input_id ON purchased_input_attachments(purchased_input_id)"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_equipment_asset_attachments_asset_id ON equipment_asset_attachments(equipment_asset_id)"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_plot_attachments_plot_id ON plot_attachments(plot_id)"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_backup_runs_started_at ON backup_runs(started_at DESC)"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_backup_runs_user_id ON backup_runs(initiated_by_user_id)"))
        connection.execute(text("ALTER TABLE backup_runs ADD COLUMN IF NOT EXISTS deleted_from_storage_at TIMESTAMPTZ"))
        connection.execute(text("ALTER TABLE backup_runs ADD COLUMN IF NOT EXISTS deleted_from_storage_reason VARCHAR(40)"))
        connection.execute(text("ALTER TABLE backup_runs ADD COLUMN IF NOT EXISTS deleted_from_storage_source VARCHAR(40)"))
        connection.execute(text("ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS automatic_enabled BOOLEAN DEFAULT TRUE"))
        connection.execute(text("ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS interval_days INTEGER DEFAULT 5"))
        connection.execute(text("ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS scheduled_hour INTEGER DEFAULT 3"))
        connection.execute(text("ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS scheduled_minute INTEGER DEFAULT 0"))
        connection.execute(text("ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS next_run_at TIMESTAMPTZ"))
        connection.execute(text("ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS last_auto_run_at TIMESTAMPTZ"))
        connection.execute(text("ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS last_auto_run_status VARCHAR(20)"))
        connection.execute(text("ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS last_error_message TEXT"))
        connection.execute(text("ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS scheduler_locked_at TIMESTAMPTZ"))
        connection.execute(text("ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ DEFAULT NOW()"))
        connection.execute(text("ALTER TABLE backup_automation_settings ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ DEFAULT NOW()"))
        connection.execute(text("ALTER TABLE digital_certificate_purposes ADD COLUMN IF NOT EXISTS secret_ciphertext TEXT"))
        connection.execute(text("ALTER TABLE nfe_certificate_vaults ADD COLUMN IF NOT EXISTS deleted_at TIMESTAMPTZ"))
        connection.execute(text("ALTER TABLE signing_documents ADD COLUMN IF NOT EXISTS title VARCHAR(180)"))
        connection.execute(text("ALTER TABLE signing_documents ADD COLUMN IF NOT EXISTS category VARCHAR(48)"))
        connection.execute(text("ALTER TABLE signing_documents ADD COLUMN IF NOT EXISTS owner_signs BOOLEAN NOT NULL DEFAULT TRUE"))
        connection.execute(text("ALTER TABLE signing_documents ADD COLUMN IF NOT EXISTS verification_code VARCHAR(24)"))
        connection.execute(text("ALTER TABLE signing_documents ADD COLUMN IF NOT EXISTS signing_policy VARCHAR(24) NOT NULL DEFAULT 'flexible'"))
        connection.execute(text("ALTER TABLE signing_documents ADD COLUMN IF NOT EXISTS original_sha256 VARCHAR(64)"))
        connection.execute(text("ALTER TABLE signing_documents ADD COLUMN IF NOT EXISTS sealed_sha256 VARCHAR(64)"))
        connection.execute(text("ALTER TABLE signing_documents ADD COLUMN IF NOT EXISTS seal_mode VARCHAR(24)"))
        connection.execute(text("ALTER TABLE signing_documents ADD COLUMN IF NOT EXISTS sealed_at TIMESTAMPTZ"))
        connection.execute(text("ALTER TABLE signing_documents ADD COLUMN IF NOT EXISTS notify_owner_app BOOLEAN NOT NULL DEFAULT TRUE"))
        connection.execute(text("ALTER TABLE signing_documents ADD COLUMN IF NOT EXISTS notify_owner_email BOOLEAN NOT NULL DEFAULT FALSE"))
        connection.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS ix_signing_documents_verification_code ON signing_documents (verification_code)"))
        connection.execute(text("ALTER TABLE signing_external_signers ADD COLUMN IF NOT EXISTS cpf_masked VARCHAR(24)"))
        connection.execute(text("ALTER TABLE signing_external_signers ADD COLUMN IF NOT EXISTS cpf_encrypted TEXT"))
        connection.execute(text("ALTER TABLE signing_external_signers ADD COLUMN IF NOT EXISTS appearance JSON"))
        connection.execute(text("ALTER TABLE signing_external_signers ADD COLUMN IF NOT EXISTS whatsapp_message_id VARCHAR(128)"))
        connection.execute(text("ALTER TABLE signing_external_signers ADD COLUMN IF NOT EXISTS whatsapp_status VARCHAR(24)"))
        connection.execute(text("ALTER TABLE signing_external_signers ADD COLUMN IF NOT EXISTS whatsapp_sent_at TIMESTAMPTZ"))
        connection.execute(text("ALTER TABLE signing_external_signers ADD COLUMN IF NOT EXISTS whatsapp_delivered_at TIMESTAMPTZ"))
        connection.execute(text("ALTER TABLE signing_external_signers ADD COLUMN IF NOT EXISTS whatsapp_read_at TIMESTAMPTZ"))
        connection.execute(text("ALTER TABLE signing_external_signers ADD COLUMN IF NOT EXISTS whatsapp_failed_at TIMESTAMPTZ"))
        connection.execute(text("ALTER TABLE signing_external_signers ADD COLUMN IF NOT EXISTS whatsapp_error VARCHAR(255)"))
        connection.execute(text("ALTER TABLE signing_external_signers ADD COLUMN IF NOT EXISTS first_accessed_at TIMESTAMPTZ"))
        connection.execute(text("ALTER TABLE signing_external_signers ADD COLUMN IF NOT EXISTS last_accessed_at TIMESTAMPTZ"))
        connection.execute(text("ALTER TABLE signing_external_signers ADD COLUMN IF NOT EXISTS access_count INTEGER NOT NULL DEFAULT 0"))
        connection.execute(text("ALTER TABLE sisgeo_jobs ADD COLUMN IF NOT EXISTS cost_usd DOUBLE PRECISION NOT NULL DEFAULT 0"))
        connection.execute(text("ALTER TABLE area_report_jobs ADD COLUMN IF NOT EXISTS area_ha DOUBLE PRECISION"))
        connection.execute(text("ALTER TABLE area_report_jobs ADD COLUMN IF NOT EXISTS cost_usd DOUBLE PRECISION NOT NULL DEFAULT 0"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS postal_code VARCHAR(9)"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS street VARCHAR(180)"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS number VARCHAR(20)"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS complement VARCHAR(120)"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS district VARCHAR(120)"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS city VARCHAR(120)"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS state VARCHAR(2)"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS reference VARCHAR(180)"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS birth_date VARCHAR(10)"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS id_doc_type VARCHAR(20)"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS id_doc_number VARCHAR(30)"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS id_doc_expiry VARCHAR(10)"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS id_doc_rg VARCHAR(30)"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS id_doc_issuer VARCHAR(20)"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS id_doc_issuer_state VARCHAR(2)"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS marital_status VARCHAR(20)"))
        connection.execute(text("ALTER TABLE area_clients ADD COLUMN IF NOT EXISTS spouse_name VARCHAR(160)"))
        connection.execute(text("ALTER TABLE area_properties ADD COLUMN IF NOT EXISTS access_route TEXT"))
        connection.execute(text("ALTER TABLE area_properties ADD COLUMN IF NOT EXISTS parcels JSON"))
        connection.execute(text("ALTER TABLE area_properties ADD COLUMN IF NOT EXISTS ccir_number VARCHAR(80)"))
        connection.execute(text("ALTER TABLE area_properties ADD COLUMN IF NOT EXISTS itr_number VARCHAR(100)"))
        connection.execute(text("ALTER TABLE area_properties ADD COLUMN IF NOT EXISTS registry_office VARCHAR(180)"))
        connection.execute(text("ALTER TABLE area_properties ADD COLUMN IF NOT EXISTS legal_reserve_ha DOUBLE PRECISION"))
        connection.execute(text("ALTER TABLE area_properties ADD COLUMN IF NOT EXISTS app_ha DOUBLE PRECISION"))
        connection.execute(text("ALTER TABLE area_properties ADD COLUMN IF NOT EXISTS activities VARCHAR(60)"))
        connection.execute(text("ALTER TABLE area_properties ADD COLUMN IF NOT EXISTS declared_area_ha DOUBLE PRECISION"))
        connection.execute(text("ALTER TABLE area_properties ADD COLUMN IF NOT EXISTS normalized_name VARCHAR(160)"))
        connection.execute(text("ALTER TABLE area_properties ADD COLUMN IF NOT EXISTS sisfarm_farm_id INTEGER"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_area_properties_sisfarm_farm_id ON area_properties (sisfarm_farm_id)"))
        connection.execute(text("ALTER TABLE area_livestock_sheets ADD COLUMN IF NOT EXISTS brand_for VARCHAR(300) NOT NULL DEFAULT ''"))
        connection.execute(text("ALTER TABLE area_cessions ADD COLUMN IF NOT EXISTS clauses JSON"))
        connection.execute(text("ALTER TABLE area_cessions ADD COLUMN IF NOT EXISTS template_id INTEGER"))
        connection.execute(text("ALTER TABLE area_productions ADD COLUMN IF NOT EXISTS model JSON"))
        connection.execute(text("ALTER TABLE area_productions ADD COLUMN IF NOT EXISTS report JSON"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_area_properties_normalized_name ON area_properties (normalized_name)"))
        _standardize_property_names(connection)
        _ccir_only_digits(connection)
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_signing_external_signers_whatsapp_message_id ON signing_external_signers (whatsapp_message_id)"))
        connection.execute(text("CREATE INDEX IF NOT EXISTS ix_backup_runs_deleted_from_storage_at ON backup_runs(deleted_from_storage_at)"))
        connection.execute(
            text(
                """
                INSERT INTO backup_automation_settings (
                    id, automatic_enabled, interval_days, storage_limit_gb, scheduled_hour, scheduled_minute, next_run_at
                )
                VALUES (1, TRUE, 5, 1, 3, 0, NOW() + INTERVAL '5 days')
                ON CONFLICT (id) DO NOTHING
                """
            )
        )
        connection.execute(text("UPDATE plots SET irrigation_type = 'none' WHERE irrigation_type IS NULL"))
        connection.execute(text("ALTER TABLE plots ALTER COLUMN irrigation_type SET DEFAULT 'none'"))
        connection.execute(text("UPDATE purchased_inputs SET purchase_date = CURRENT_DATE WHERE purchase_date IS NULL"))
        connection.execute(text("UPDATE purchased_inputs SET available_quantity = total_quantity WHERE available_quantity IS NULL"))
        connection.execute(text("UPDATE purchased_inputs SET low_stock_threshold = 0 WHERE low_stock_threshold IS NULL"))
        connection.execute(text("UPDATE input_catalog SET item_type = 'insumo_agricola' WHERE item_type IS NULL OR item_type = ''"))
        connection.execute(text("UPDATE input_catalog SET category = 'Geral' WHERE category IS NULL OR category = ''"))
        connection.execute(
            text(
                """
                UPDATE purchased_inputs
                SET normalized_name = lower(
                    regexp_replace(
                        translate(trim(name), 'ÁÀÂÃÄáàâãäÉÈÊËéèêëÍÌÎÏíìîïÓÒÔÕÖóòôõöÚÙÛÜúùûüÇç', 'AAAAAaaaaaEEEEeeeeIIIIiiiiOOOOOoooooUUUUuuuuCc'),
                        '\\s+',
                        ' ',
                        'g'
                    )
                )
                WHERE normalized_name IS NULL OR normalized_name = ''
                """
            )
        )
        backfill_input_catalog_organizations(connection)
        connection.execute(
            text(
                """
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM pg_constraint
                        WHERE conname = 'uq_input_catalog_organization_normalized_name'
                    ) THEN
                        ALTER TABLE input_catalog
                        ADD CONSTRAINT uq_input_catalog_organization_normalized_name UNIQUE (organization_id, normalized_name);
                    END IF;
                END $$;
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO input_catalog (organization_id, name, normalized_name, default_unit, low_stock_threshold, is_active)
                SELECT
                    f.organization_id,
                    MIN(entry.name) AS name,
                    entry.normalized_name,
                    MIN(entry.package_unit) AS default_unit,
                    MAX(COALESCE(entry.low_stock_threshold, 0)) AS low_stock_threshold,
                    TRUE
                FROM purchased_inputs entry
                JOIN farms f ON f.id = entry.farm_id
                WHERE f.organization_id IS NOT NULL
                  AND entry.normalized_name IS NOT NULL
                  AND entry.normalized_name <> ''
                GROUP BY f.organization_id, entry.normalized_name
                ON CONFLICT (organization_id, normalized_name) DO UPDATE
                SET
                    name = COALESCE(input_catalog.name, EXCLUDED.name),
                    default_unit = COALESCE(input_catalog.default_unit, EXCLUDED.default_unit),
                    low_stock_threshold = GREATEST(COALESCE(input_catalog.low_stock_threshold, 0), COALESCE(EXCLUDED.low_stock_threshold, 0)),
                    is_active = TRUE
                """
            )
        )
        connection.execute(
            text(
                """
                UPDATE purchased_inputs entry
                SET input_id = catalog.id
                FROM input_catalog catalog, farms f
                WHERE entry.farm_id = f.id
                  AND catalog.organization_id = f.organization_id
                  AND entry.normalized_name = catalog.normalized_name
                  AND (entry.input_id IS NULL OR entry.input_id <> catalog.id)
                """
            )
        )
        connection.execute(
            text(
                """
                UPDATE input_recommendation_items item
                SET input_id = entry.input_id
                FROM purchased_inputs entry
                WHERE item.purchased_input_id = entry.id
                  AND (item.input_id IS NULL OR item.input_id <> entry.input_id)
                """
            )
        )
        connection.execute(
            text(
                """
                UPDATE fertilization_items item
                SET input_id = entry.input_id
                FROM purchased_inputs entry
                WHERE item.purchased_input_id = entry.id
                  AND (item.input_id IS NULL OR item.input_id <> entry.input_id)
                """
            )
        )
        connection.execute(
            text(
                """
                UPDATE fertilization_schedule_items item
                SET input_id = entry.input_id
                FROM purchased_inputs entry
                WHERE item.purchased_input_id = entry.id
                  AND (item.input_id IS NULL OR item.input_id <> entry.input_id)
                """
            )
        )
        connection.execute(
            text(
                """
                UPDATE input_catalog catalog
                SET default_unit = first_entry.package_unit
                FROM (
                    SELECT DISTINCT ON (entry.input_id)
                        entry.input_id,
                        entry.package_unit
                    FROM purchased_inputs entry
                    WHERE entry.input_id IS NOT NULL
                      AND entry.package_unit IS NOT NULL
                      AND entry.package_unit <> ''
                    ORDER BY
                        entry.input_id,
                        entry.purchase_date ASC NULLS LAST,
                        entry.id ASC
                ) first_entry
                WHERE catalog.id = first_entry.input_id
                  AND catalog.default_unit <> first_entry.package_unit
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO input_recommendation_items (recommendation_id, purchased_input_id, unit, quantity)
                SELECT id, purchased_input_id, COALESCE(unit, 'kg'), COALESCE(quantity_per_hectare, 0)
                FROM input_recommendations recommendation
                WHERE recommendation.purchased_input_id IS NOT NULL
                  AND NOT EXISTS (
                    SELECT 1 FROM input_recommendation_items item
                    WHERE item.recommendation_id = recommendation.id
                  )
                """
            )
        )
        connection.execute(
            text(
                """
                INSERT INTO stock_outputs (
                    input_id,
                    purchased_input_id,
                    farm_id,
                    plot_id,
                    season_id,
                    movement_date,
                    quantity,
                    unit,
                    origin,
                    reference_type,
                    reference_id,
                    unit_cost,
                    total_cost,
                    notes
                )
                SELECT
                    entry.input_id,
                    allocation.purchased_input_id,
                    plot.farm_id,
                    record.plot_id,
                    record.season_id,
                    record.application_date,
                    allocation.quantity_used,
                    item.unit,
                    'fertilizacao',
                    'fertilization_record',
                    record.id,
                    allocation.unit_cost,
                    allocation.total_cost,
                    'Saida gerada automaticamente a partir da aplicacao historica'
                FROM fertilization_stock_allocations allocation
                JOIN fertilization_items item ON item.id = allocation.fertilization_item_id
                JOIN fertilization_records record ON record.id = item.fertilization_record_id
                LEFT JOIN plots plot ON plot.id = record.plot_id
                LEFT JOIN purchased_inputs entry ON entry.id = allocation.purchased_input_id
                WHERE entry.input_id IS NOT NULL
                  AND NOT EXISTS (
                    SELECT 1
                    FROM stock_outputs output
                    WHERE output.reference_type = 'fertilization_item'
                      AND output.reference_id = item.id
                  )
                  AND NOT EXISTS (
                    SELECT 1
                    FROM stock_outputs output
                    WHERE output.reference_type = 'fertilization_record'
                      AND output.reference_id = record.id
                      AND output.purchased_input_id = allocation.purchased_input_id
                      AND output.quantity = allocation.quantity_used
                  )
                """
            )
        )
        connection.execute(
            text(
                """
                DELETE FROM stock_outputs legacy
                USING fertilization_records record,
                      fertilization_items item,
                      stock_outputs modern
                WHERE legacy.reference_type = 'fertilization_record'
                  AND legacy.reference_id = record.id
                  AND item.fertilization_record_id = record.id
                  AND modern.reference_type = 'fertilization_item'
                  AND modern.reference_id = item.id
                  AND modern.input_id = legacy.input_id
                  AND modern.unit = legacy.unit
                  AND modern.movement_date = legacy.movement_date
                """
            )
        )
        connection.execute(
            text(
                """
                DELETE FROM stock_outputs duplicate
                USING stock_outputs keeper
                WHERE duplicate.reference_type = 'fertilization_item'
                  AND keeper.reference_type = 'fertilization_item'
                  AND duplicate.reference_id = keeper.reference_id
                  AND duplicate.id > keeper.id
                """
            )
        )
        connection.execute(
            text(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS ux_stock_outputs_fertilization_item_reference
                ON stock_outputs (reference_id)
                WHERE reference_type = 'fertilization_item'
                  AND reference_id IS NOT NULL
                """
            )
        )
        connection.execute(
            text(
                """
                UPDATE fertilization_records record
                SET season_id = season.id
                FROM plots plot
                JOIN crop_seasons season
                  ON season.farm_id = plot.farm_id
                WHERE record.plot_id = plot.id
                  AND record.application_date BETWEEN season.start_date AND season.end_date
                  AND (season.variety_id IS NULL OR season.variety_id = plot.variety_id)
                  AND record.season_id IS NULL
                """
            )
        )
        connection.execute(
            text(
                """
                UPDATE fertilization_schedules schedule
                SET season_id = season.id
                FROM plots plot
                JOIN crop_seasons season
                  ON season.farm_id = plot.farm_id
                WHERE schedule.plot_id = plot.id
                  AND schedule.scheduled_date BETWEEN season.start_date AND season.end_date
                  AND (season.variety_id IS NULL OR season.variety_id = plot.variety_id)
                  AND schedule.season_id IS NULL
                """
            )
        )
        connection.execute(
            text(
                """
                UPDATE stock_outputs output
                SET season_id = season.id
                FROM crop_seasons season
                WHERE output.farm_id = season.farm_id
                  AND output.movement_date BETWEEN season.start_date AND season.end_date
                  AND output.season_id IS NULL
                """
            )
        )
        connection.execute(
            text(
                """
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM information_schema.table_constraints
                        WHERE constraint_name = 'plots_farm_id_fkey'
                    ) THEN
                        ALTER TABLE plots
                        ADD CONSTRAINT plots_farm_id_fkey
                        FOREIGN KEY (farm_id) REFERENCES farms(id);
                    END IF;
                END $$;
                """
            )
        )
        connection.execute(
            text(
                """
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM information_schema.table_constraints
                        WHERE constraint_name = 'fertilization_records_season_id_fkey'
                    ) THEN
                        ALTER TABLE fertilization_records
                        ADD CONSTRAINT fertilization_records_season_id_fkey
                        FOREIGN KEY (season_id) REFERENCES crop_seasons(id) ON DELETE SET NULL;
                    END IF;
                END $$;
                """
            )
        )
        connection.execute(
            text(
                """
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM information_schema.table_constraints
                        WHERE constraint_name = 'fertilization_schedules_season_id_fkey'
                    ) THEN
                        ALTER TABLE fertilization_schedules
                        ADD CONSTRAINT fertilization_schedules_season_id_fkey
                        FOREIGN KEY (season_id) REFERENCES crop_seasons(id) ON DELETE SET NULL;
                    END IF;
                END $$;
                """
            )
        )
        connection.execute(
            text(
                """
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM information_schema.table_constraints
                        WHERE constraint_name = 'stock_outputs_season_id_fkey'
                    ) THEN
                        ALTER TABLE stock_outputs
                        ADD CONSTRAINT stock_outputs_season_id_fkey
                        FOREIGN KEY (season_id) REFERENCES crop_seasons(id) ON DELETE SET NULL;
                    END IF;
                END $$;
                """
            )
        )
        connection.execute(
            text(
                """
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM information_schema.table_constraints
                        WHERE constraint_name = 'purchased_inputs_input_id_fkey'
                    ) THEN
                        ALTER TABLE purchased_inputs
                        ADD CONSTRAINT purchased_inputs_input_id_fkey
                        FOREIGN KEY (input_id) REFERENCES input_catalog(id);
                    END IF;
                END $$;
                """
            )
        )
        connection.execute(
            text(
                """
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM information_schema.table_constraints
                        WHERE constraint_name = 'input_recommendation_items_input_id_fkey'
                    ) THEN
                        ALTER TABLE input_recommendation_items
                        ADD CONSTRAINT input_recommendation_items_input_id_fkey
                        FOREIGN KEY (input_id) REFERENCES input_catalog(id);
                    END IF;
                END $$;
                """
            )
        )
        connection.execute(
            text(
                """
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM information_schema.table_constraints
                        WHERE constraint_name = 'fertilization_items_input_id_fkey'
                    ) THEN
                        ALTER TABLE fertilization_items
                        ADD CONSTRAINT fertilization_items_input_id_fkey
                        FOREIGN KEY (input_id) REFERENCES input_catalog(id);
                    END IF;
                END $$;
                """
            )
        )
        connection.execute(
            text(
                """
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM information_schema.table_constraints
                        WHERE constraint_name = 'fertilization_schedule_items_input_id_fkey'
                    ) THEN
                        ALTER TABLE fertilization_schedule_items
                        ADD CONSTRAINT fertilization_schedule_items_input_id_fkey
                        FOREIGN KEY (input_id) REFERENCES input_catalog(id);
                    END IF;
                END $$;
                """
            )
        )


def seed_admin(db: Session) -> None:
    settings = get_settings()
    default_organization = _ensure_default_organization(db)
    existing_admin = db.query(User).filter(User.is_admin.is_(True)).first()
    if existing_admin:
        if not existing_admin.organization_id:
            existing_admin.organization_id = default_organization.id
            db.add(existing_admin)
            db.commit()
        return

    bootstrap_email = settings.super_admin_email or settings.admin_email
    existing = db.query(User).filter(User.email == bootstrap_email).first()
    if existing:
        updated = False
        if not existing.is_admin:
            existing.is_admin = True
            updated = True
        if not existing.is_active:
            existing.is_active = True
            updated = True
        if not existing.is_two_factor_enabled:
            existing.is_two_factor_enabled = True
            updated = True
        if not existing.organization_id:
            existing.organization_id = default_organization.id
            updated = True
        if updated:
            db.add(existing)
            db.commit()
        return

    bootstrap_password = secrets.token_urlsafe(12)

    admin = User(
        name=settings.admin_name,
        email=bootstrap_email,
        hashed_password=get_password_hash(bootstrap_password),
        is_active=True,
        is_admin=True,
        is_two_factor_enabled=True,
        organization_id=default_organization.id,
    )
    db.add(admin)
    db.commit()
    try:
        send_bootstrap_admin_password_email(bootstrap_email, bootstrap_password)
    except Exception:
        logger.exception(
            "Conta administrativa de contingencia criada, mas o envio da senha por email falhou.",
            extra={"recipient_email": bootstrap_email},
        )


def seed_demo_data(db: Session) -> None:
    default_organization = _ensure_default_organization(db)
    # Never inject demo data into an environment that already has operational records.
    if db.query(Farm).count() or db.query(Plot).count():
        return

    catuai = db.query(CoffeeVariety).filter(CoffeeVariety.name == "Catuai 144").first()
    if not catuai:
        catuai = CoffeeVariety(
            organization_id=default_organization.id,
            name="Catuai 144",
            species="Arabica",
            maturation_cycle="Media",
            flavor_profile="Doce, caramelo e frutas amarelas",
            notes="Alta adaptacao em cafeicultura de montanha.",
        )
        db.add(catuai)
        db.flush()

    mundo_novo = db.query(CoffeeVariety).filter(CoffeeVariety.name == "Mundo Novo").first()
    if not mundo_novo:
        mundo_novo = CoffeeVariety(
            organization_id=default_organization.id,
            name="Mundo Novo",
            species="Arabica",
            maturation_cycle="Tardia",
            flavor_profile="Chocolate e castanhas",
            notes="Boa produtividade e vigor.",
        )
        db.add(mundo_novo)
        db.flush()

    farm = Farm(
        name="Fazenda Bela Vista",
        location="Manhuacu - MG",
        total_area=28.5,
        organization_id=default_organization.id,
        boundary_geojson='{"type":"Polygon","coordinates":[[[-42.8784,-20.7415],[-42.8686,-20.7415],[-42.8686,-20.7472],[-42.8784,-20.7472],[-42.8784,-20.7415]]]}',
        notes="Unidade principal com foco em cafe especial.",
    )
    db.add(farm)
    db.flush()

    db.add(
        AgronomicProfile(
            farm_id=farm.id,
            culture="Cafe arabica",
            region="Bahia - Brasil",
            climate="Tropical semiarido com estacao chuvosa no verao",
            soil_type="Argilosa a media",
            irrigation_system="Gotejamento",
            plant_spacing="60 a 70 cm",
            drip_spacing="30 cm",
            fertilizers_used="MAP\nNPK\nUreia\nEsterco curtido",
            crop_stage="implantacao\nformacao de raiz\ndesenvolvimento vegetativo",
            common_pests="bicho-mineiro\nbroca-do-cafe\nferrugem",
        )
    )

    plot_alpha = Plot(
        name="Setor Alpha",
        area_hectares=12.5,
        location=farm.location,
        planting_date=date.fromisoformat("2019-10-12"),
        plant_count=42000,
        spacing_row_meters=3.5,
        spacing_plant_meters=0.6,
        estimated_yield_sacks=420,
        centroid_lat=-20.743218,
        centroid_lng=-42.874221,
        boundary_geojson='{"type":"Polygon","coordinates":[[[-42.8758,-20.7428],[-42.8736,-20.7428],[-42.8736,-20.7442],[-42.8758,-20.7442],[-42.8758,-20.7428]]]}',
        irrigation_type="gotejo",
        irrigation_line_count=12,
        irrigation_line_length_meters=90,
        drip_spacing_meters=0.3,
        drip_liters_per_hour=1.6,
        notes="Talhao com maior vigor vegetativo.",
        farm_id=farm.id,
        variety_id=catuai.id,
    )
    plot_beta = Plot(
        name="Setor Beta",
        area_hectares=8.2,
        location=farm.location,
        planting_date=date.fromisoformat("2017-11-05"),
        plant_count=25500,
        spacing_row_meters=3.4,
        spacing_plant_meters=0.7,
        estimated_yield_sacks=255,
        centroid_lat=-20.745418,
        centroid_lng=-42.870411,
        boundary_geojson='{"type":"Polygon","coordinates":[[[-42.8717,-20.7447],[-42.8694,-20.7447],[-42.8694,-20.7461],[-42.8717,-20.7461],[-42.8717,-20.7447]]]}',
        irrigation_type="aspersor",
        sprinkler_count=24,
        sprinkler_liters_per_hour=480,
        notes="Area com foco em qualidade de bebida.",
        farm_id=farm.id,
        variety_id=mundo_novo.id,
    )
    db.add_all([plot_alpha, plot_beta])
    db.flush()

    db.add_all(
        [
            IrrigationRecord(plot_id=plot_alpha.id, irrigation_date=date.fromisoformat("2026-03-10"), volume_liters=18000, duration_minutes=90, notes="Irrigacao preventiva."),
            IrrigationRecord(plot_id=plot_beta.id, irrigation_date=date.fromisoformat("2026-03-12"), volume_liters=12500, duration_minutes=70, notes="Complemento apos estiagem."),
            FertilizationRecord(plot_id=plot_alpha.id, application_date=date.fromisoformat("2026-02-05"), product="NPK 20-05-20", dose="320 kg/ha", cost=4850, notes="Cobertura 1."),
            FertilizationRecord(plot_id=plot_beta.id, application_date=date.fromisoformat("2026-02-18"), product="Organomineral 16-06-16", dose="280 kg/ha", cost=3620, notes="Aplicacao em sulco."),
            HarvestRecord(plot_id=plot_alpha.id, harvest_date=date.fromisoformat("2024-07-14"), sacks_produced=395, productivity_per_hectare=31.6, notes="Safra forte."),
            HarvestRecord(plot_id=plot_alpha.id, harvest_date=date.fromisoformat("2025-07-18"), sacks_produced=408, productivity_per_hectare=32.6, notes="Boa uniformidade."),
            HarvestRecord(plot_id=plot_beta.id, harvest_date=date.fromisoformat("2024-07-22"), sacks_produced=228, productivity_per_hectare=27.8, notes="Oscilacao por estiagem."),
            HarvestRecord(plot_id=plot_beta.id, harvest_date=date.fromisoformat("2025-07-20"), sacks_produced=241, productivity_per_hectare=29.4, notes="Recuperacao nutricional."),
            PestIncident(plot_id=plot_alpha.id, occurrence_date=date.fromisoformat("2026-03-08"), category="Praga", name="Bicho-mineiro", severity=2, treatment="Aplicacao seletiva", notes="Monitoramento em andamento."),
            SoilAnalysis(
                farm_id=farm.id,
                plot_id=plot_alpha.id,
                analysis_date=date.fromisoformat("2026-02-12"),
                laboratory="Laboratorio Referencia Cafe",
                ph=5.2,
                organic_matter=2.1,
                phosphorus=10.5,
                potassium=105,
                calcium=2.9,
                magnesium=0.8,
                aluminum=0.2,
                h_al=4.8,
                ctc=7.6,
                base_saturation=38,
                observations="Analise inicial para planejamento de implantacao.",
                liming_need_t_ha=3.34,
                npk_recommendation="Elevar fosforo e potassio com manejo parcelado.",
                micronutrient_recommendation="Monitorar Boro e Zinco.",
                ai_status="seeded",
            ),
            RainfallRecord(farm_id=farm.id, rainfall_date=date.fromisoformat("2026-03-02"), millimeters=18.5, source="Pluviometro", notes="Chuva isolada no inicio do mes."),
            RainfallRecord(farm_id=farm.id, rainfall_date=date.fromisoformat("2026-03-09"), millimeters=7.2, source="Pluviometro", notes="Precipitacao leve no fim da tarde."),
            RainfallRecord(farm_id=farm.id, rainfall_date=date.fromisoformat("2026-03-18"), millimeters=24.0, source="Pluviometro", notes="Evento mais intenso da quinzena."),
        ]
    )
    db.flush()

    purchased_input = PurchasedInput(
        farm_id=farm.id,
        name="MAP",
        quantity_purchased=20,
        package_size=50,
        package_unit="kg",
        unit_price=210,
        total_quantity=1000,
        total_cost=4200,
        notes="Lote inicial para implantacao.",
    )
    db.add(purchased_input)
    db.flush()

    db.add(
        InputRecommendation(
            farm_id=farm.id,
            application_name="Fertilizacao de Base",
            purchased_input_id=purchased_input.id,
            unit="kg",
            quantity_per_hectare=1.5,
            notes="Dose padrao de abertura.",
        )
    )

    for record in db.query(FertilizationRecord).all():
        if record.items:
            continue
        quantity_text = (record.dose or "0").split(" ")[0].replace(",", ".")
        try:
            quantity_value = float(quantity_text)
        except ValueError:
            quantity_value = 0
        area = float(record.plot.area_hectares) if record.plot and record.plot.area_hectares else 0
        db.add(
            FertilizationItem(
                fertilization_record_id=record.id,
                name=record.product,
                unit="kg",
                quantity_per_hectare=quantity_value,
                total_quantity=round(quantity_value * area, 2),
            )
        )
    db.commit()
