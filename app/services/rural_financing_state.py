"""Dados da tela de Financiamentos rurais num formato só, usado pela página e pelos relatórios."""

from __future__ import annotations

from datetime import date
from typing import Any

from sqlalchemy.orm import Session, joinedload, load_only

from app.models import (
    FinanceTransaction,
    RuralFinancing,
    RuralFinancingDisbursement,
    RuralFinancingDocument,
)
from app.services.rural_financing_calc import format_duration_months, freq_step_months, round2
from app.services.rural_financing_rates import PROGRAM_PRESETS_META
from app.services.rural_financing_service import (
    has_extract_entries,
    has_registered_payment,
)

OTHER_LINE = "Outra linha"
OLD_PART_LABELS = {"Liberação integral do contrato": "Valor total"}
_LINES = {p["key"]: p for p in PROGRAM_PRESETS_META}


def _f(value: Any) -> float:
    return round2(float(value or 0))


def _iso(value: date | None) -> str:
    return value.isoformat() if value else ""


def line_label(key: str | None, name: str | None) -> str:
    if key in _LINES:
        return _LINES[key]["short"]
    return OTHER_LINE if not name or name.startswith("Personalizado") else name


def _part_label(label: str | None) -> str:
    text = label or "Valor total"
    if text.startswith("1ª Tranche"):
        return "Primeira parte"
    if text.startswith("2ª Tranche"):
        return "Segunda parte"
    return OLD_PART_LABELS.get(text, text)


def _rows(contract: RuralFinancing) -> list[dict[str, Any]]:
    rows = []
    capital = [i for i in contract.installments if not i.is_grace]
    for inst in contract.installments:
        total, paid = _f(inst.total_amount), inst.status == "pago"
        if paid and total <= 0:
            continue  # quitada por adiantamento: o valor já aparece no adiantamento
        if inst.status == "sem_cobranca" and not inst.is_grace:
            continue
        rows.append(
            {
                "id": inst.id,
                "grace": bool(inst.is_grace),
                "k": inst.amort_index or 1,
                "of": len(capital),
                "due": _iso(inst.due_date),
                "prin": _f(inst.principal_amount),
                "int": _f(inst.interest_amount),
                "total": total,
                "paid": paid,
                "paidAt": _iso(inst.paid_at),
                "acc": inst.paid_account_id or contract.finance_account_id,
                "obs": inst.payment_notes or "",
            }
        )
    return rows


def _contract(contract: RuralFinancing) -> dict[str, Any]:
    disbursements = sorted(contract.disbursements, key=lambda d: d.id)
    released = [d.released_date for d in disbursements if d.status == "liberado" and d.released_date]
    obs = "\n".join(t for t in (contract.guarantee_detail, contract.notes) if t)
    return {
        "id": contract.id,
        "title": contract.title,
        "lineKey": contract.line_key or "outro",
        "lineName": contract.line_name or "",
        "line": line_label(contract.line_key, contract.line_name),
        "bank": contract.contract_bank_code or "OUT",
        "bankName": contract.contract_bank_name or "Banco não informado",
        "number": contract.contract_number or "",
        "instr": contract.instrument or "",
        "origin": contract.resource_origin or "",
        "season": contract.season_label or "",
        "purpose": contract.purpose or "",
        "principal": _f(contract.principal),
        "rate": float(contract.rate_annual or 0),
        "idx": "" if (contract.indexer or "Prefixada").lower() == "prefixada" else contract.indexer.upper(),
        "idxR": float(contract.indexer_rate_snapshot or 0),
        "eff": float(contract.effective_rate_annual or 0) or float(contract.rate_annual or 0),
        "date": _iso(contract.contract_date),
        "base": _iso(min(released) if released else contract.contract_date),
        "acc": contract.finance_account_id,
        "freq": contract.frequency,
        "n": contract.capital_installments_count,
        "first": _iso(contract.first_due_date),
        "payGrace": bool(contract.interest_during_grace),
        "amort": "custom" if contract.amortization == "personalizado" else contract.amortization,
        "mode": contract.interest_calc_mode or "integral",
        "guar": contract.guarantee_type or "",
        "ins": contract.insurance_info or "",
        "obs": obs,
        "feeMode": "net" if any(d.fee_mode == "net" for d in disbursements) else "sep",
        "locked": has_registered_payment(contract),
        "hasExt": has_extract_entries(contract),
        "extra": round2(sum(float(e.amount or 0) for e in contract.extra_amortizations)),
        "docs": [{"id": d.id, "n": d.filename, "cat": d.category or ""} for d in contract.documents],
        "disb": [
            {
                "id": d.id,
                "label": _part_label(d.label),
                "amt": _f(d.gross_amount),
                "fee": round2(float(d.fee_proagro or 0) + float(d.fee_iof or 0) + float(d.fee_tac or 0)),
                "date": _iso((d.released_date if d.status == "liberado" else None) or d.scheduled_date or contract.contract_date),
                "done": d.status == "liberado",
            }
            for d in disbursements
        ],
        "rows": _rows(contract),
    }


def _extract(db: Session, contracts: list[RuralFinancing]) -> list[dict[str, Any]]:
    """Entradas e saídas destes contratos no Extrato."""
    owner: dict[int, tuple[RuralFinancing, str, str]] = {}
    for c in contracts:
        for d in c.disbursements:
            if d.credit_transaction_id:
                owner[d.credit_transaction_id] = (c, "loan", "")
            if d.fee_transaction_id:
                owner[d.fee_transaction_id] = (c, "fee", "")
        for e in c.extra_amortizations:
            if e.finance_transaction_id:
                owner[e.finance_transaction_id] = (c, "pay", e.notes or "")
    out: list[dict[str, Any]] = []
    if owner:
        names = {"loan": "Dinheiro do financiamento", "fee": "Taxas e seguro", "pay": "Adiantamento"}
        for tx in db.query(FinanceTransaction).filter(FinanceTransaction.id.in_(owner)).all():
            c, kind, obs = owner[tx.id]
            sign = 1 if (tx.operation_type or "").strip().lower() == "receita" else -1
            out.append(
                {
                    "cid": c.id,
                    "key": f"t{tx.id}",
                    "date": _iso(tx.launch_date),
                    "title": f"{names[kind]}, {c.title}",
                    "acc": tx.finance_account_id,
                    "amt": sign * _f(tx.amount),
                    "kind": kind,
                    "obs": obs,
                }
            )
    for c in contracts:
        for row in _rows(c):
            if row["paid"]:
                name = "Carência" if row["grace"] else f"Parcela {row['k']}"
                out.append(
                    {
                        "cid": c.id,
                        "key": f"p{row['id']}",
                        "date": row["paidAt"],
                        "title": f"{c.title}, {name}",
                        "acc": row["acc"],
                        "amt": -row["total"],
                        "kind": "pay",
                        "obs": row["obs"],
                    }
                )
    return out


def build_financings_state(db: Session, *, farm_id: int, accounts: list[dict[str, Any]]) -> dict[str, Any]:
    contracts = (
        db.query(RuralFinancing)
        .options(
            joinedload(RuralFinancing.disbursements),
            joinedload(RuralFinancing.installments),
            joinedload(RuralFinancing.extra_amortizations),
            joinedload(RuralFinancing.documents).options(
                load_only(
                    RuralFinancingDocument.id, RuralFinancingDocument.financing_id,
                    RuralFinancingDocument.filename, RuralFinancingDocument.category,
                )
            ),
        )
        .filter(RuralFinancing.farm_id == farm_id)
        .order_by(RuralFinancing.created_at.desc(), RuralFinancing.id.desc())
        .populate_existing()
        .all()
    )
    rows = [_contract(c) for c in contracts]
    rows.sort(key=lambda c: not open_rows(c) and all(d["done"] for d in c["disb"]))  # quitados por último
    return {
        "cs": rows,
        "ext": _extract(db, contracts),
        "accs": [{"id": a["id"], "name": a["name"], "bal": a["balance"]} for a in accounts],
    }


# ---- leituras usadas nos relatórios (mesmas regras da página)


def is_released(c: dict[str, Any]) -> bool:
    return any(d["done"] for d in c["disb"])


def open_rows(c: dict[str, Any]) -> list[dict[str, Any]]:
    return [r for r in c["rows"] if not r["paid"] and r["total"] > 0]


def owed(c: dict[str, Any]) -> float:
    return round2(sum(r["total"] for r in open_rows(c)))


def paid_total(c: dict[str, Any]) -> float:
    return round2(sum(r["total"] for r in c["rows"] if r["paid"]) + c["extra"])


def row_name(r: dict[str, Any]) -> str:
    return "Carência" if r["grace"] else f"Parcela {r['k']}"


def contract_status(c: dict[str, Any], today: date) -> tuple[str, str]:
    pending = any(not d["done"] for d in c["disb"])
    rows = open_rows(c)
    if not rows and not pending:
        return "done", "Quitado"
    if not is_released(c):
        return "info", "Aguardando banco"
    if any(r["due"] < today.isoformat() for r in rows):
        return "err", "Parcela atrasada"
    return ("am", "Liberado em parte") if pending else ("ok", "Em dia")


FREQ_TEXT = {
    "mensal": "Todo mês", "trimestral": "A cada 3 meses", "semestral": "A cada 6 meses",
    "anual": "Todo ano", "unica": "Uma vez só",
}
AMORT_TEXT = {
    "sac": "Vão diminuindo (SAC)", "price": "Quase iguais (Price)",
    "bullet": "Tudo no final", "custom": "Digitadas uma a uma",
}


def br_number(value: float) -> str:
    return f"{round2(value):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def br_money(value: float) -> str:
    return ("- " if value < 0 else "") + "R$ " + br_number(abs(value))


def br_date(iso: str) -> str:
    return "/".join(reversed(iso.split("-"))) if iso else "sem data"


def contract_facts(c: dict[str, Any], account_name: str) -> list[tuple[str, str]]:
    grace = [r for r in c["rows"] if r["grace"]]
    capital = [r for r in c["rows"] if not r["grace"]]
    months = 0
    if c["rows"] and c["base"]:
        span = date.fromisoformat(c["rows"][-1]["due"]) - date.fromisoformat(c["base"])
        months = max(1, round(span.days / 30.4375))
    rate = f"{br_number(c['rate'])}% ao ano" + (f" + {c['idx']}" if c["idx"] else "")
    return [
        ("Linha de crédito", c["line"]),
        ("Banco", c["bankName"]),
        ("Conta usada no SiSFarm", account_name or "Não informada"),
        ("Assinado em", br_date(c["date"])),
        ("Valor contratado", br_money(c["principal"])),
        ("Taxa", rate),
        ("Taxa com o índice", f"{br_number(c['eff'])}% ao ano"),
        ("Finalidade", c["purpose"] or "Não informada"),
        ("Número do contrato", c["number"] or "Não informado"),
        ("Tipo de documento", c["instr"] or "Não informado"),
        ("Origem dos recursos", c["origin"] or "Não informada"),
        ("Safra", c["season"] or "Não informada"),
        ("Parcelas", f"{len(capital)} {'parcela' if len(capital) == 1 else 'parcelas'}"),
        ("Vencimentos", FREQ_TEXT.get(c["freq"], c["freq"])),
        ("Primeira parcela", br_date(c["first"])),
        ("Carência", format_duration_months(len(grace) * freq_step_months(c["freq"]))),
        ("Juros na carência",
         "Não se aplica" if not grace else "Pagos durante a carência" if c["payGrace"] else "Somados às parcelas"),
        ("Prazo total", format_duration_months(months) if months else "Não informado"),
        ("Cobrança dos juros", "Sobre tudo que falta pagar" if c["mode"] == "integral" else "Proporcional à parcela"),
        ("Como são as parcelas", AMORT_TEXT.get(c["amort"], c["amort"])),
        ("Garantia", c["guar"] or "Não informada"),
        ("Seguro ou Proagro", c["ins"] or "Não informado"),
        ("Observação", c["obs"] or "Nenhuma"),
    ]


def financing_url_for_transaction(db: Session, transaction_id: int) -> str:
    """Contrato que gerou um lançamento do Extrato ou do Contas a pagar."""
    base = "/gestao-financeira/financiamentos"
    row = db.query(RuralFinancing.id).filter(RuralFinancing.payables_transaction_id == transaction_id).first()
    if row:
        return f"{base}/{row[0]}"
    row = (
        db.query(RuralFinancingDisbursement.financing_id)
        .filter(
            (RuralFinancingDisbursement.credit_transaction_id == transaction_id)
            | (RuralFinancingDisbursement.fee_transaction_id == transaction_id)
        )
        .first()
    )
    if not row:
        from app.models import RuralFinancingExtraAmortization as Extra

        row = db.query(Extra.financing_id).filter(Extra.finance_transaction_id == transaction_id).first()
    return f"{base}/{row[0]}?tab=dinheiro" if row else base


__all__ = [
    "build_financings_state", "contract_facts", "contract_status",
    "financing_url_for_transaction", "is_released", "open_rows", "owed", "paid_total", "row_name",
]
