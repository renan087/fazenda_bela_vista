"""Catálogo local de taxas do Plano Safra e índices econômicos oficiais (BCB/SGS).

Regra operacional:
1. Toda consulta lê primeiro as tabelas locais (`rural_credit_program_rates` e `economic_index_rates`),
   já populadas no startup do SiSFarm (`seed_rural_financing_reference_tables`).
2. Apenas quando um ano/índice solicitado não existe na tabela local, o serviço tenta consulta
   sob demanda na API pública oficial do Banco Central (SGS) e grava o resultado localmente para
   evitar novas consultas externas.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timezone
from typing import Any

import httpx
from sqlalchemy.orm import Session

from app.models.rural_financing import EconomicIndexRate, RuralCreditProgramRate

logger = logging.getLogger(__name__)

RURAL_BANKS: list[dict[str, str]] = [
    {"code": "001", "name": "Banco do Brasil", "bg": "#FFF7CC", "fg": "#0038A8"},
    {"code": "756", "name": "Sicoob Agro", "bg": "#E4F4EE", "fg": "#005A43"},
    {"code": "748", "name": "Sicredi", "bg": "#EAF5E2", "fg": "#2C6B1F"},
    {"code": "237", "name": "Bradesco Agro", "bg": "#FDECEF", "fg": "#B81434"},
    {"code": "033", "name": "Santander Agro", "bg": "#FDEAEA", "fg": "#B42318"},
    {"code": "341", "name": "Itaú BBA Agro", "bg": "#FFF1E2", "fg": "#B84B00"},
    {"code": "104", "name": "Caixa Econômica", "bg": "#E8F1FB", "fg": "#1F5FA8"},
    {"code": "BNDES", "name": "BNDES / Repasse", "bg": "#EEF3EB", "fg": "#294127"},
    {"code": "217", "name": "Banco John Deere", "bg": "#E8F5E3", "fg": "#266B1F"},
    {"code": "366", "name": "Banco CNH Capital", "bg": "#F5EFE6", "fg": "#7A4F00"},
    {"code": "399", "name": "AGCO Finance", "bg": "#FDECEA", "fg": "#912018"},
    {"code": "133", "name": "Cresol Cooperativa", "bg": "#FFF4E0", "fg": "#9A5B00"},
    {"code": "OUT", "name": "Outro banco / cooperativa", "bg": "#EEF1ED", "fg": "#5B6660"},
]

DOC_CATEGORIES: list[str] = [
    "Cédula / Contrato Assinado (CCR/CCB/CPR)",
    "CET (Custo Efetivo Total)",
    "Planilha de Amortização do Banco",
    "Apólice de Seguro / PROAGRO",
    "Registro de Garantia / Matrícula",
    "Comprovante de Liberação (TED)",
    "Boleto / Comprovante de Parcela",
    "Aditivo / Renegociação",
]

INSTRUMENT_OPTIONS: list[str] = [
    "CCR — Cédula de Crédito Rural",
    "CCB Rural / Repasse BNDES",
    "CPR Financeira",
    "Contrato de Financiamento Rural",
]

RESOURCE_ORIGIN_OPTIONS: list[str] = [
    "Controlados (Plano Safra)",
    "FUNCAFÉ / MAPA",
    "Repasse BNDES",
    "Fundos Constitucionais (FCO/FNE/FNO)",
    "Recursos Livres (LCA / Mercado)",
]

GUARANTEE_TYPE_OPTIONS: list[str] = [
    "Penhor Agrícola (Safra Futura)",
    "Alienação Fiduciária de Equipamento",
    "Hipoteca / Alienação de Imóvel Rural",
    "Penhor Mercantil (Café Armazenado)",
    "Aval / Fiança dos Sócios",
    "Fundo Garantidor (FGO/FGI)",
    "Sem garantia real",
]

PROGRAM_PRESETS_META: list[dict[str, Any]] = [
    {
        "key": "pronamp_custeio",
        "short": "PRONAMP",
        "name": "PRONAMP Custeio",
        "tag": "Plano Safra · Controlado",
        "purpose": "Custeio",
        "instrument": "CCR — Cédula de Crédito Rural",
        "resource_origin": "Controlados (Plano Safra)",
        "default_frequency": "anual",
        "default_amortization": "sac",
        "default_installments": 1,
        "default_grace_months": 12,
        "hint": "Médio produtor · Pagamento pós-colheita",
    },
    {
        "key": "funcafe",
        "short": "FUNCAFÉ",
        "name": "FUNCAFÉ Café",
        "tag": "Exclusivo Cafeicultura",
        "purpose": "Comercialização",
        "instrument": "CCR — Cédula de Crédito Rural",
        "resource_origin": "FUNCAFÉ / MAPA",
        "default_frequency": "trimestral",
        "default_amortization": "price",
        "default_installments": 4,
        "default_grace_months": 3,
        "hint": "Custeio, colheita ou estocagem de café",
    },
    {
        "key": "moderfrota",
        "short": "Moderfrota",
        "name": "Moderfrota (BNDES)",
        "tag": "Investimento · Máquinas",
        "purpose": "Investimento",
        "instrument": "CCB Rural / Repasse BNDES",
        "resource_origin": "Repasse BNDES",
        "default_frequency": "semestral",
        "default_amortization": "sac",
        "default_installments": 10,
        "default_grace_months": 12,
        "hint": "Tratores, colheitadeiras e implementos",
    },
    {
        "key": "pronaf",
        "short": "PRONAF",
        "name": "PRONAF Mais Alimentos",
        "tag": "Plano Safra · Familiar",
        "purpose": "Investimento",
        "instrument": "CCR — Cédula de Crédito Rural",
        "resource_origin": "Controlados (Plano Safra)",
        "default_frequency": "anual",
        "default_amortization": "sac",
        "default_installments": 6,
        "default_grace_months": 12,
        "hint": "Agricultura familiar com juros subsidiados",
    },
    {
        "key": "pca_inovagro",
        "short": "PCA / Inovagro",
        "name": "PCA / Inovagro / ABC+",
        "tag": "Infraestrutura & Irrigação",
        "purpose": "Investimento",
        "instrument": "Contrato de Financiamento Rural",
        "resource_origin": "Controlados (Plano Safra)",
        "default_frequency": "anual",
        "default_amortization": "sac",
        "default_installments": 8,
        "default_grace_months": 24,
        "hint": "Terreiro, secador, armazém, irrigação ou solar",
    },
    {
        "key": "cpr_livre",
        "short": "CPR / Livre",
        "name": "CPR Financeira / Livre",
        "tag": "Recursos Livres / LCA",
        "purpose": "Capital de Giro",
        "instrument": "CPR Financeira",
        "resource_origin": "Recursos Livres (LCA / Mercado)",
        "default_frequency": "mensal",
        "default_amortization": "price",
        "default_installments": 18,
        "default_grace_months": 0,
        "hint": "Agilidade na contratação · garantia de safra",
    },
]

# Série histórica oficial de taxas do Plano Safra (vigência 01/07 a 30/06)
PLANO_SAFRA_SEED: list[dict[str, Any]] = [
    {
        "cycle": "2011/12",
        "start": date(2011, 7, 1),
        "end": date(2012, 6, 30),
        "source": "Resoluções CMN / MCR 2011/12",
        "rates": {"pronamp_custeio": 6.25, "funcafe": 6.75, "moderfrota": 6.75, "pronaf": 4.50, "pca_inovagro": 6.75, "cpr_livre": 11.50},
    },
    {
        "cycle": "2012/13",
        "start": date(2012, 7, 1),
        "end": date(2013, 6, 30),
        "source": "Resoluções CMN / MCR 2012/13",
        "rates": {"pronamp_custeio": 5.00, "funcafe": 5.50, "moderfrota": 5.50, "pronaf": 4.00, "pca_inovagro": 5.50, "cpr_livre": 9.50},
    },
    {
        "cycle": "2015/16",
        "start": date(2015, 7, 1),
        "end": date(2016, 6, 30),
        "source": "Resoluções CMN / MCR 2015/16",
        "rates": {"pronamp_custeio": 7.75, "funcafe": 8.75, "moderfrota": 7.50, "pronaf": 5.50, "pca_inovagro": 7.50, "cpr_livre": 13.75},
    },
    {
        "cycle": "2018/19",
        "start": date(2018, 7, 1),
        "end": date(2019, 6, 30),
        "source": "Resoluções CMN / MCR 2018/19",
        "rates": {"pronamp_custeio": 6.00, "funcafe": 7.00, "moderfrota": 7.50, "pronaf": 4.60, "pca_inovagro": 6.00, "cpr_livre": 10.00},
    },
    {
        "cycle": "2020/21",
        "start": date(2020, 7, 1),
        "end": date(2021, 6, 30),
        "source": "Resoluções CMN / MCR 2020/21",
        "rates": {"pronamp_custeio": 5.00, "funcafe": 6.00, "moderfrota": 6.00, "pronaf": 4.00, "pca_inovagro": 6.00, "cpr_livre": 8.50},
    },
    {
        "cycle": "2021/22",
        "start": date(2021, 7, 1),
        "end": date(2022, 6, 30),
        "source": "Resoluções CMN / MCR 2021/22",
        "rates": {"pronamp_custeio": 6.50, "funcafe": 7.50, "moderfrota": 8.50, "pronaf": 4.50, "pca_inovagro": 7.00, "cpr_livre": 11.50},
    },
    {
        "cycle": "2022/23",
        "start": date(2022, 7, 1),
        "end": date(2023, 6, 30),
        "source": "Resoluções CMN / MCR 2022/23",
        "rates": {"pronamp_custeio": 8.00, "funcafe": 11.00, "moderfrota": 12.50, "pronaf": 6.00, "pca_inovagro": 10.50, "cpr_livre": 14.00},
    },
    {
        "cycle": "2023/24",
        "start": date(2023, 7, 1),
        "end": date(2024, 6, 30),
        "source": "Resoluções CMN / MCR 2023/24",
        "rates": {"pronamp_custeio": 8.00, "funcafe": 11.00, "moderfrota": 12.50, "pronaf": 6.00, "pca_inovagro": 10.50, "cpr_livre": 13.50},
    },
    {
        "cycle": "2024/25",
        "start": date(2024, 7, 1),
        "end": date(2025, 6, 30),
        "source": "Resoluções CMN / MCR 2024/25",
        "rates": {"pronamp_custeio": 8.00, "funcafe": 11.00, "moderfrota": 10.50, "pronaf": 6.00, "pca_inovagro": 10.50, "cpr_livre": 13.50},
    },
    {
        "cycle": "2025/26",
        "start": date(2025, 7, 1),
        "end": date(2026, 6, 30),
        "source": "Resoluções CMN / MAPA 2025/26",
        "rates": {"pronamp_custeio": 10.00, "funcafe": 11.50, "moderfrota": 12.50, "pronaf": 6.00, "pca_inovagro": 12.50, "cpr_livre": 14.50},
    },
    {
        "cycle": "2026/27",
        "start": date(2026, 7, 1),
        "end": date(2027, 6, 30),
        "source": "Ref. vigente (último Plano Safra em tabela)",
        "rates": {"pronamp_custeio": 10.00, "funcafe": 11.50, "moderfrota": 12.50, "pronaf": 6.00, "pca_inovagro": 12.50, "cpr_livre": 14.50},
    },
]

ECONOMIC_INDEXES_META: list[dict[str, Any]] = [
    {"id": "Prefixada", "short": "Prefixada", "sgs": None, "sgs_code": None, "source": "Taxa fixa contratada"},
    {"id": "IRP", "short": "IRP", "sgs": "BCB SGS 195", "sgs_code": 195, "source": "Índice de Reajuste da Poupança"},
    {"id": "CDI", "short": "CDI", "sgs": "BCB SGS 4389", "sgs_code": 4389, "source": "CDI over anualizado"},
    {"id": "IPCA", "short": "IPCA", "sgs": "BCB SGS 433", "sgs_code": 433, "source": "IPCA acumulado 12m"},
    {"id": "SELIC", "short": "SELIC", "sgs": "BCB SGS 432", "sgs_code": 432, "source": "Taxa Selic Meta"},
    {"id": "TLP", "short": "TLP", "sgs": "BCB / BNDES", "sgs_code": None, "source": "IPCA + juro real TLP"},
    {"id": "TR", "short": "TR", "sgs": "BCB SGS 226", "sgs_code": 226, "source": "Taxa Referencial 12m"},
]

# Histórico anual dos principais indexadores oficiais BCB/SGS (já gravado no BD local)
ECONOMIC_INDEX_SEED: dict[int, dict[str, float]] = {
    2011: {"IRP": 7.45, "CDI": 11.60, "IPCA": 6.50, "SELIC": 11.75, "TLP": 6.00, "TR": 1.21},
    2012: {"IRP": 6.48, "CDI": 8.40, "IPCA": 5.84, "SELIC": 7.25, "TLP": 5.50, "TR": 0.29},
    2015: {"IRP": 8.15, "CDI": 13.24, "IPCA": 10.67, "SELIC": 14.25, "TLP": 7.00, "TR": 1.80},
    2018: {"IRP": 4.55, "CDI": 6.42, "IPCA": 3.75, "SELIC": 6.50, "TLP": 6.60, "TR": 0.00},
    2020: {"IRP": 2.11, "CDI": 2.76, "IPCA": 4.52, "SELIC": 2.00, "TLP": 4.88, "TR": 0.00},
    2021: {"IRP": 3.00, "CDI": 4.42, "IPCA": 10.06, "SELIC": 9.25, "TLP": 7.80, "TR": 0.05},
    2022: {"IRP": 7.90, "CDI": 12.39, "IPCA": 5.79, "SELIC": 13.75, "TLP": 10.64, "TR": 1.63},
    2023: {"IRP": 8.05, "CDI": 13.04, "IPCA": 4.62, "SELIC": 11.75, "TLP": 9.88, "TR": 1.76},
    2024: {"IRP": 7.12, "CDI": 10.88, "IPCA": 4.83, "SELIC": 12.25, "TLP": 10.12, "TR": 0.90},
    2025: {"IRP": 7.92, "CDI": 14.15, "IPCA": 5.10, "SELIC": 14.25, "TLP": 11.40, "TR": 1.65},
    2026: {"IRP": 7.92, "CDI": 11.15, "IPCA": 4.68, "SELIC": 11.25, "TLP": 9.85, "TR": 1.65},
}


def compute_safra_cycle_label(ref_date: date) -> str:
    start_year = ref_date.year if ref_date.month >= 7 else ref_date.year - 1
    end_short = str((start_year + 1) % 100).zfill(2)
    return f"{start_year}/{end_short}"


def get_bank_meta(code: str | None) -> dict[str, str]:
    normalized = (code or "").strip().upper()
    for bank in RURAL_BANKS:
        if bank["code"].upper() == normalized:
            return bank
    return RURAL_BANKS[0]


def seed_rural_financing_reference_tables(db: Session) -> dict[str, int]:
    """Popula de forma idempotente as tabelas locais de Plano Safra e índices BCB."""
    now = datetime.now(timezone.utc)
    inserted_programs = 0
    inserted_indexes = 0

    existing_programs = {
        (row.program_key, row.safra_cycle)
        for row in db.query(RuralCreditProgramRate.program_key, RuralCreditProgramRate.safra_cycle).all()
    }
    presets_by_key = {p["key"]: p for p in PROGRAM_PRESETS_META}

    for entry in PLANO_SAFRA_SEED:
        cycle = entry["cycle"]
        for prog_key, rate_val in entry["rates"].items():
            if (prog_key, cycle) in existing_programs:
                continue
            meta = presets_by_key[prog_key]
            db.add(
                RuralCreditProgramRate(
                    program_key=prog_key,
                    program_name=meta["name"],
                    tag=meta["tag"],
                    safra_cycle=cycle,
                    valid_from=entry["start"],
                    valid_until=entry["end"],
                    rate_annual=rate_val,
                    purpose=meta["purpose"],
                    instrument=meta["instrument"],
                    default_frequency=meta["default_frequency"],
                    default_amortization=meta["default_amortization"],
                    default_installments=meta["default_installments"],
                    default_grace_months=meta["default_grace_months"],
                    source=entry["source"],
                    updated_at=now,
                )
            )
            inserted_programs += 1

    existing_indexes = {
        (row.index_code, row.reference_year)
        for row in db.query(EconomicIndexRate.index_code, EconomicIndexRate.reference_year).all()
    }
    meta_by_id = {m["id"]: m for m in ECONOMIC_INDEXES_META}

    for year, rates in ECONOMIC_INDEX_SEED.items():
        for code, rate_val in rates.items():
            if (code, year) in existing_indexes:
                continue
            meta = meta_by_id.get(code, {})
            db.add(
                EconomicIndexRate(
                    index_code=code,
                    reference_year=year,
                    reference_date=date(year, 12, 31),
                    rate_annual=rate_val,
                    sgs_series=meta.get("sgs"),
                    source=meta.get("source") or "BCB / SGS",
                    updated_at=now,
                )
            )
            inserted_indexes += 1

    if inserted_programs or inserted_indexes:
        db.commit()
    return {"programs": inserted_programs, "indexes": inserted_indexes}


def _fetch_bcb_sgs_annual_rate(index_code: str, ref_year: int) -> float | None:
    """Consulta sob demanda na API pública oficial do Banco Central (SGS) apenas se o ano não existir localmente."""
    meta = next((m for m in ECONOMIC_INDEXES_META if m["id"] == index_code), None)
    if not meta or not meta.get("sgs_code"):
        return None
    sgs_code = meta["sgs_code"]
    start_str = f"01/01/{ref_year}"
    end_str = f"31/12/{ref_year}"
    url = (
        f"https://api.bcb.gov.br/dados/serie/bcdata.sgs.{sgs_code}/dados"
        f"?formato=json&dataInicial={start_str}&dataFinal={end_str}"
    )
    try:
        with httpx.Client(timeout=4.0) as client:
            resp = client.get(url)
            if resp.status_code != 200:
                return None
            data = resp.json()
            if not isinstance(data, list) or not data:
                return None
            values: list[float] = []
            for item in data:
                raw = str(item.get("valor") or "").replace(",", ".").strip()
                if raw:
                    values.append(float(raw))
            if not values:
                return None
            if index_code in {"CDI", "SELIC"}:
                # Séries 4389 e 432 já vêm anualizadas (% a.a.) -> pega último valor disponível do ano
                return round(values[-1], 2)
            # IPCA (433), IRP/Poupança (195) e TR (226) vêm em % mensal/período -> compõe no ano
            acc = 1.0
            for v in values:
                acc *= 1.0 + (v / 100.0)
            return round((acc - 1.0) * 100.0, 2)
    except Exception as exc:  # pragma: no cover - proteção de rede em produção
        logger.debug("Consulta BCB SGS %s (%s) indisponível: %s", index_code, ref_year, exc)
        return None


def get_economic_indexes_for_date(
    db: Session,
    ref_date: date,
    *,
    allow_remote: bool = False,
) -> list[dict[str, Any]]:
    """Retorna os indexadores (Prefixada, IRP, CDI, IPCA, SELIC, TLP, TR) para o ano da data informada.

    Lê primeiro o banco local (`economic_index_rates`). Somente se `allow_remote=True` e o ano
    não existir na tabela local, tenta buscar na API SGS do BCB e persiste localmente.
    """
    target_year = ref_date.year
    rows_for_year = (
        db.query(EconomicIndexRate)
        .filter(EconomicIndexRate.reference_year == target_year)
        .all()
    )
    by_code: dict[str, EconomicIndexRate] = {r.index_code: r for r in rows_for_year}

    # Se faltarem códigos para target_year e allow_remote estiver ativo, busca na API BCB e grava
    if allow_remote:
        now = datetime.now(timezone.utc)
        added = False
        for meta in ECONOMIC_INDEXES_META:
            code = meta["id"]
            if code == "Prefixada" or code in by_code or not meta.get("sgs_code"):
                continue
            remote_rate = _fetch_bcb_sgs_annual_rate(code, target_year)
            if remote_rate is not None:
                rec = EconomicIndexRate(
                    index_code=code,
                    reference_year=target_year,
                    reference_date=date(target_year, 12, 31),
                    rate_annual=remote_rate,
                    sgs_series=meta["sgs"],
                    source=f"{meta['source']} (BCB/SGS)",
                    updated_at=now,
                )
                db.add(rec)
                by_code[code] = rec
                added = True
        if added:
            try:
                db.commit()
            except Exception:
                db.rollback()

    # Para qualquer código ainda ausente (ex.: ano futuro ou offline), usa o ano mais próximo já gravado
    all_rows = db.query(EconomicIndexRate).all()
    result: list[dict[str, Any]] = []
    for meta in ECONOMIC_INDEXES_META:
        code = meta["id"]
        if code == "Prefixada":
            result.append(
                {
                    "id": "Prefixada",
                    "short": "Prefixada",
                    "rate_annual": 0.0,
                    "label": "Prefixada (taxa fixa)",
                    "sgs": None,
                    "source": meta["source"],
                    "ref_year": target_year,
                }
            )
            continue
        rec = by_code.get(code)
        if rec is None:
            candidates = [r for r in all_rows if r.index_code == code]
            if candidates:
                rec = min(candidates, key=lambda r: abs(r.reference_year - target_year))
        rate_val = round(float(rec.rate_annual), 2) if rec else 0.0
        ref_y = int(rec.reference_year) if rec else target_year
        rate_br = f"{rate_val:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
        result.append(
            {
                "id": code,
                "short": meta["short"],
                "rate_annual": rate_val,
                "label": f"{meta['short']} ({rate_br}% a.a.) + taxa",
                "sgs": meta["sgs"],
                "source": meta["source"],
                "ref_year": ref_y,
            }
        )
    return result


def get_plano_safra_for_date(db: Session, contract_date: date) -> dict[str, Any]:
    """Retorna o ciclo do Plano Safra e as taxas de cada linha pré-moldada a partir do banco local."""
    exact_rows = (
        db.query(RuralCreditProgramRate)
        .filter(
            RuralCreditProgramRate.valid_from <= contract_date,
            RuralCreditProgramRate.valid_until >= contract_date,
        )
        .all()
    )
    cycle_label = compute_safra_cycle_label(contract_date)
    source_label = f"Resoluções CMN / MCR {cycle_label}"
    rows_by_key: dict[str, RuralCreditProgramRate] = {r.program_key: r for r in exact_rows}

    if not rows_by_key:
        # Fallback para o ciclo mais próximo já existente no banco local, preservando o rótulo do ano-safra
        all_rows = db.query(RuralCreditProgramRate).all()
        if all_rows:
            nearest_row = min(all_rows, key=lambda r: abs((contract_date - r.valid_from).days))
            nearest_cycle = nearest_row.safra_cycle
            rows_by_key = {r.program_key: r for r in all_rows if r.safra_cycle == nearest_cycle}
            source_label = f"Ref. {nearest_cycle} (ano-safra {cycle_label})"
    elif exact_rows:
        cycle_label = exact_rows[0].safra_cycle
        source_label = exact_rows[0].source

    presets: list[dict[str, Any]] = []
    for meta in PROGRAM_PRESETS_META:
        row = rows_by_key.get(meta["key"])
        rate_val = round(float(row.rate_annual), 2) if row else 8.0
        presets.append(
            {
                "key": meta["key"],
                "short": meta["short"],
                "name": meta["name"],
                "tag": meta["tag"],
                "purpose": meta["purpose"],
                "instrument": meta["instrument"],
                "resource_origin": meta["resource_origin"],
                "rate_annual": rate_val,
                "default_frequency": meta["default_frequency"],
                "default_amortization": meta["default_amortization"],
                "default_installments": meta["default_installments"],
                "default_grace_months": meta["default_grace_months"],
                "hint": meta["hint"],
            }
        )

    return {
        "cycle": cycle_label,
        "source": source_label,
        "exact_match": bool(exact_rows),
        "presets": presets,
    }


def get_reference_rates_bundle(
    db: Session,
    contract_date: date,
    *,
    allow_remote: bool = False,
) -> dict[str, Any]:
    """Retorna em uma única chamada o Plano Safra e os indexadores BCB para a data de contratação."""
    plano = get_plano_safra_for_date(db, contract_date)
    indexes = get_economic_indexes_for_date(db, contract_date, allow_remote=allow_remote)
    return {
        "contract_date": contract_date.isoformat(),
        "plano_safra": plano,
        "indexes": indexes,
    }
