"""Relatórios de Insumos e máquinas em PDF no padrão do pdf_kit.

- Movimentações (compras de insumos, extrato do estoque e suprimentos): entradas, saídas ou extrato
- Máquinas e bens: patrimônio com situação e valor de aquisição
As rotas aplicam os filtros da tela; aqui só a apresentação.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime

from reportlab.platypus import Spacer

from app.services.pdf_kit import (
    PORTRAIT, Col, DocumentInfo, GroupRow, Kpi, KpiRow, Meta, StatusLabel, build_pdf, callout, cell,
    data_table, fmt_money, fmt_number, meta_strip, section, summary_lines, title_block,
)



def _n(count: int, word: str) -> str:
    """'1 lançamento', '3 lançamentos'."""
    return f"{count} {word}{'' if count == 1 else 's'}"


MONTHS = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro",
          "outubro", "novembro", "dezembro"]


@dataclass
class ReportHeader:
    property_name: str
    issued_by: str
    issued_at: datetime
    scope_label: str = ""  # ex.: "Insumos agrícolas", "Todos os itens"
    period_label: str = ""
    filters: str = ""


def _info(h: ReportHeader, kind: str, code: str) -> DocumentInfo:
    return DocumentInfo(kind=kind, title=kind, property_name=h.property_name, issued_at=h.issued_at,
                        issued_by=h.issued_by, code=f"{code}-{h.issued_at:%y%m%d-%H%M}", page=PORTRAIT,
                        period_label=h.period_label, keywords="SiSFarm, insumos")


def _intro(h: ReportHeader, eyebrow: str, title: str, subtitle: str, second: Meta) -> list:
    W = PORTRAIT.content_width
    return title_block(eyebrow, title, subtitle, compact=True) + [
        meta_strip([Meta("Propriedade", h.property_name, h.scope_label), second,
                    Meta("Emissão", h.issued_at.strftime("%d/%m/%Y, %H:%M"), f"por {h.issued_by}")], W),
        Spacer(1, 16),
    ]


# ---------------------------------------------------------------- movimentações


@dataclass
class MoveRow:
    day: date | None
    entry: bool
    name: str
    quantity: str  # já formatada com unidade
    value: float = 0.0
    item_type: str = ""
    origin: str = ""
    notes: str = ""
    balance_after: str = ""  # só no extrato


LISTINGS = {
    "entries": ("Entradas", "Compras e entradas registradas no estoque, da mais recente para a mais antiga."),
    "outputs": ("Saídas", "Usos, aplicações e abastecimentos que saíram do estoque, do mais recente para o mais antigo."),
    "extract": ("Extrato", "Entradas e saídas na ordem em que aconteceram, com o saldo do item depois de cada uma."),
}


def build_input_movements_pdf(h: ReportHeader, rows: list[MoveRow], *, listing: str, kind: str,
                              eyebrow: str, code: str) -> bytes:
    W = PORTRAIT.content_width
    label, subtitle = LISTINGS.get(listing, LISTINGS["extract"])
    ins = [r for r in rows if r.entry]
    outs = [r for r in rows if not r.entry]
    story = _intro(h, eyebrow, f"{kind} · {label.lower()}" if listing != "extract" else f"{kind} · extrato",
                   subtitle, Meta("Período", h.period_label or "Período completo", h.filters))
    story.append(KpiRow([
        Kpi("Entradas", fmt_number(sum(r.value for r in ins), 2), f"{_n(len(ins), 'lançamento')}", prefix="R$"),
        Kpi("Saídas", fmt_number(sum(r.value for r in outs), 2), f"{_n(len(outs), 'lançamento')}", prefix="R$"),
        Kpi("Lançamentos", str(len(rows)), label.lower()),
        Kpi("Itens", str(len({r.name for r in rows})), "diferentes no período"),
    ], W))
    story += section(label, number="01")
    if not rows:
        story.append(callout("Nada para mostrar", [("info", "Nenhuma movimentação encontrada com os filtros aplicados.")], W))
        return build_pdf(_info(h, kind, code), story)
    extract = listing == "extract"
    by_month: dict[tuple[int, int], list[MoveRow]] = defaultdict(list)
    for r in rows:  # a rota já entrega na ordem certa (mais recente primeiro)
        by_month[(r.day.year, r.day.month) if r.day else (0, 0)].append(r)
    table_rows: list = []
    for (year, month), lst in by_month.items():
        title = f"{MONTHS[month - 1].capitalize()} de {year}" if year else "Sem data"
        mi = sum(r.value for r in lst if r.entry)
        mo = sum(r.value for r in lst if not r.entry)
        detail = " · ".join(p for p in (f"entradas {fmt_money(mi)}" if mi else "", f"saídas {fmt_money(mo)}" if mo else "") if p)
        table_rows.append(GroupRow(title, "", f"{_n(len(lst), 'lançamento')}" + (f" · {detail}" if detail else "")))
        for r in lst:
            row = [
                cell(r.day.strftime("%d/%m") if r.day else "—", muted=True),
                StatusLabel("Entrada" if r.entry else "Saída", "brand" if r.entry else "neutral"),
                cell(r.name, detail=r.item_type),
                cell(r.origin or "—", muted=True, detail=(r.notes or "")[:80]),
                cell(("+ " if r.entry else "− ") + r.quantity, align="right"),
                cell(fmt_money(r.value), align="right"),
            ]
            if extract:
                row.append(cell(r.balance_after or "—", align="right", muted=True))
            table_rows.append(row)
    cols = [Col("Data", 8), Col("Mov.", 12), Col("Item", 25), Col("Origem ou destino", 24),
            Col("Quantidade", 14, "right"), Col("Valor", 14, "right")]
    if extract:
        cols = [Col("Data", 7), Col("Mov.", 11), Col("Item", 22), Col("Origem ou destino", 21),
                Col("Quantidade", 13, "right"), Col("Valor", 13, "right"), Col("Saldo", 13, "right")]
    story.append(data_table(cols, table_rows, W, keep_last=3))
    lines = []
    if ins:
        lines.append((f"Entradas ({len(ins)})", fmt_money(sum(r.value for r in ins))))
    if outs:
        lines.append((f"Saídas ({len(outs)})", fmt_money(sum(r.value for r in outs))))
    lines.append(("Total movimentado", fmt_money(sum(r.value for r in rows))))
    story += [Spacer(1, 12), summary_lines(lines, W)]
    return build_pdf(_info(h, kind, code), story)


# ---------------------------------------------------------------- máquinas e bens


@dataclass
class AssetRow:
    name: str
    status: str  # ativo | em_manutencao | baixado
    category: str = ""
    farm: str = ""
    maker_model: str = ""
    year_code: str = ""
    acquired: date | None = None
    value: float = 0.0
    notes: str = ""


ASSET_STATUS = {"ativo": ("Ativo", "ok"), "em_manutencao": ("Em manutenção", "warn"), "baixado": ("Baixado", "neutral")}


def build_assets_pdf(h: ReportHeader, rows: list[AssetRow]) -> bytes:
    W = PORTRAIT.content_width
    count = defaultdict(int)
    for r in rows:
        count[r.status] += 1
    total = sum(r.value for r in rows)
    story = _intro(h, "Insumos e máquinas · Patrimônio", "Máquinas e bens",
                   "Bens da fazenda com situação atual e valor de aquisição, separados por categoria.",
                   Meta("Filtros", h.filters or "Todos os bens", h.period_label))
    story.append(KpiRow([
        Kpi("Bens", str(len(rows)), f"{len({r.category for r in rows})} categorias"),
        Kpi("Ativos", str(count["ativo"]), "em uso", tone="ok" if count["ativo"] else None),
        Kpi("Em manutenção", str(count["em_manutencao"]), "parados para reparo",
            tone="warn" if count["em_manutencao"] else None),
        Kpi("Valor de aquisição", fmt_number(total, 2), f"{count['baixado']} baixados incluídos" if count["baixado"] else "soma dos bens",
            prefix="R$"),
    ], W))
    story += section("Bens", number="01")
    if not rows:
        story.append(callout("Nada para mostrar", [("info", "Nenhum bem encontrado com os filtros aplicados.")], W))
        return build_pdf(_info(h, "Máquinas e bens", "BEN"), story)
    groups: dict[str, list[AssetRow]] = defaultdict(list)
    for r in rows:
        groups[r.category or "Sem categoria"].append(r)
    table_rows: list = []
    for name in sorted(groups, key=lambda n: -sum(r.value for r in groups[n])):
        lst = groups[name]
        table_rows.append(GroupRow(name, fmt_money(sum(r.value for r in lst)), f"{len(lst)} {'bem' if len(lst) == 1 else 'bens'}"))
        for r in sorted(lst, key=lambda r: (-r.value, r.name)):
            label, tone = ASSET_STATUS.get(r.status, (r.status.replace("_", " ").capitalize() or "—", "neutral"))
            detail = " · ".join(p for p in (r.maker_model, r.notes[:60] if r.notes else "") if p)
            table_rows.append([
                cell(r.name, detail=detail),
                cell(r.year_code or "—", muted=True, detail=r.farm),
                cell(r.acquired.strftime("%d/%m/%Y") if r.acquired else "—", align="right", muted=True),
                cell(fmt_money(r.value), align="right", strong=True),
                StatusLabel(label, tone),
            ])
    story.append(data_table([Col("Bem", 38), Col("Ano · código", 18), Col("Aquisição", 13, "right"),
                             Col("Valor", 15, "right"), Col("Situação", 16)], table_rows, W, keep_last=2))
    story += [Spacer(1, 12), summary_lines([("Bens", str(len(rows))), ("Valor de aquisição", fmt_money(total))], W)]
    return build_pdf(_info(h, "Máquinas e bens", "BEN"), story)
