"""Relatórios de campo em PDF no padrão do pdf_kit: irrigação, chuva, adubação e agendamentos de adubação.

As rotas aplicam os filtros da tela; aqui só a apresentação.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime

from reportlab.platypus import Spacer

from app.services.pdf_kit import (
    PALETTE, PORTRAIT, ChartTitle, Col, ColumnChart, DocumentInfo, GroupRow, HBarChart, Kpi, KpiRow, Meta,
    Series, StatusLabel, build_pdf, callout, cell, data_table, fmt_money, fmt_number, meta_strip, section,
    summary_lines, title_block,
)

MONTHS = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro",
          "outubro", "novembro", "dezembro"]


def _n(count: int, word: str, plural: str | None = None) -> str:
    return f"{count} {word if count == 1 else (plural or word + 's')}"


@dataclass
class FieldHeader:
    property_name: str
    issued_by: str
    issued_at: datetime
    season_label: str = ""
    period_label: str = ""
    filters: str = ""


def _info(h: FieldHeader, kind: str, code: str) -> DocumentInfo:
    return DocumentInfo(kind=kind, title=kind, property_name=h.property_name, issued_at=h.issued_at,
                        issued_by=h.issued_by, code=f"{code}-{h.issued_at:%y%m%d-%H%M}", page=PORTRAIT,
                        period_label=h.period_label, keywords="SiSFarm, lavoura")


def _intro(h: FieldHeader, eyebrow: str, title: str, subtitle: str, second_label: str = "Período") -> list:
    W = PORTRAIT.content_width
    return title_block(eyebrow, title, subtitle, compact=True) + [
        meta_strip([Meta("Propriedade", h.property_name, h.season_label),
                    Meta(second_label, h.period_label or "—", h.filters),
                    Meta("Emissão", h.issued_at.strftime("%d/%m/%Y, %H:%M"), f"por {h.issued_by}")], W),
        Spacer(1, 16),
    ]


def _by_month(rows, key):
    groups: dict[tuple[int, int], list] = defaultdict(list)
    for r in sorted(rows, key=lambda r: key(r) or date.min, reverse=True):
        d = key(r)
        groups[(d.year, d.month) if d else (0, 0)].append(r)
    return groups


def _month_title(k: tuple[int, int]) -> str:
    return f"{MONTHS[k[1] - 1].capitalize()} de {k[0]}" if k[0] else "Sem data"


def _top(items: dict[str, float], limit: int = 7) -> list[tuple[str, float]]:
    ordered = sorted(items.items(), key=lambda kv: kv[1], reverse=True)
    if len(ordered) > limit:
        ordered = ordered[:limit - 1] + [("Outros", sum(v for _, v in ordered[limit - 1:]))]
    return ordered


def _duration(minutes: int) -> str:
    h, m = divmod(int(minutes or 0), 60)
    return f"{h} h {m:02d} min" if h else f"{m} min"


def _empty(story, W, text):
    story.append(callout("Nada para mostrar", [("info", text)], W))


# ---------------------------------------------------------------- irrigação


@dataclass
class IrrigationRow:
    day: date | None
    plot: str
    liters: float
    minutes: int = 0
    notes: str = ""


def build_irrigation_pdf(h: FieldHeader, rows: list[IrrigationRow]) -> bytes:
    W = PORTRAIT.content_width
    liters = sum(r.liters for r in rows)
    minutes = sum(r.minutes for r in rows)
    per_plot: dict[str, float] = defaultdict(float)
    for r in rows:
        per_plot[r.plot] += r.liters
    story = _intro(h, "Lavoura · Irrigação", "Irrigação", "Volume aplicado e tempo de irrigação em cada setor.")
    story.append(KpiRow([
        Kpi("Volume total", f"{fmt_number(liters / 1000, 1)} m³", f"{fmt_number(liters, 0)} litros"),
        Kpi("Tempo total", _duration(minutes), "somando todos os setores"),
        Kpi("Irrigações", str(len(rows)), "no período"),
        Kpi("Setores", str(len(per_plot)), "irrigados"),
    ], W))
    if not rows:
        story += section("Irrigações", number="01")
        _empty(story, W, "Nenhuma irrigação encontrada com os filtros aplicados.")
        return build_pdf(_info(h, "Irrigação", "IRR"), story)
    n = 1
    if len(per_plot) > 1:
        story += section("Volume por setor", number=f"{n:02d}", min_space=200)
        n += 1
        story.append(HBarChart([(name, v, f"{fmt_number(v / 1000, 1)} m³") for name, v in _top(per_plot, 8)], W,
                               color=PALETTE.info))
    story += section("Irrigações", "Da mais recente para a mais antiga.", number=f"{n:02d}")
    table: list = []
    for k, lst in _by_month(rows, lambda r: r.day).items():
        table.append(GroupRow(_month_title(k), f"{fmt_number(sum(r.liters for r in lst) / 1000, 1)} m³",
                              f"{_n(len(lst), 'irrigação', 'irrigações')} · {_duration(sum(r.minutes for r in lst))}"))
        for r in lst:
            table.append([
                cell(r.day.strftime("%d/%m") if r.day else "—", muted=True),
                cell(r.plot, detail=(r.notes or "")[:90]),
                cell(f"{fmt_number(r.liters, 0)} L", align="right"),
                cell(_duration(r.minutes), align="right", muted=True),
            ])
    story.append(data_table([Col("Data", 9), Col("Setor", 51), Col("Volume", 20, "right"), Col("Duração", 20, "right")],
                            table, W, keep_last=3))
    story += [Spacer(1, 12), summary_lines([("Irrigações", str(len(rows))), ("Tempo total", _duration(minutes)),
                                            ("Volume total", f"{fmt_number(liters / 1000, 3)} m³")], W)]
    return build_pdf(_info(h, "Irrigação", "IRR"), story)


# ---------------------------------------------------------------- chuva


@dataclass
class RainRow:
    day: date | None
    farm: str
    mm: float
    source: str = ""
    notes: str = ""


def build_rainfall_pdf(h: FieldHeader, rows: list[RainRow]) -> bytes:
    W = PORTRAIT.content_width
    total = sum(r.mm for r in rows)
    rainy_days = len({r.day for r in rows if r.day and r.mm > 0})
    biggest = max(rows, key=lambda r: r.mm, default=None)
    story = _intro(h, "Lavoura · Chuva", "Pluviometria", "Chuva registrada nos pluviômetros, dia a dia e por mês.")
    story.append(KpiRow([
        Kpi("Chuva total", f"{fmt_number(total, 1)} mm", "no período"),
        Kpi("Dias com chuva", str(rainy_days), _n(len(rows), "registro")),
        Kpi("Maior chuva", f"{fmt_number(biggest.mm, 1)} mm" if biggest else "—",
            biggest.day.strftime("%d/%m/%Y") if biggest and biggest.day else ""),
        Kpi("Média por dia de chuva", f"{fmt_number(total / rainy_days, 1)} mm" if rainy_days else "—", ""),
    ], W))
    if not rows:
        story += section("Registros", number="01")
        _empty(story, W, "Nenhuma chuva registrada com os filtros aplicados.")
        return build_pdf(_info(h, "Pluviometria", "CHV"), story)
    months = _by_month(rows, lambda r: r.day)
    keys = sorted(k for k in months if k[0])[-12:]
    n = 1
    if len(keys) > 1:
        story += section("Chuva por mês", number=f"{n:02d}", min_space=200)
        n += 1
        story.append(ColumnChart([MONTHS[m - 1][:3] for _, m in keys],
                                 [Series("Chuva (mm)", [sum(r.mm for r in months[k]) for k in keys], PALETTE.info)],
                                 W, height=130, axis_format=lambda v: f"{fmt_number(v, 0)}"))
    story += section("Registros", "Do mais recente para o mais antigo.", number=f"{n:02d}")
    table: list = []
    for k, lst in months.items():
        table.append(GroupRow(_month_title(k), f"{fmt_number(sum(r.mm for r in lst), 1)} mm", _n(len(lst), "registro")))
        for r in lst:
            table.append([
                cell(r.day.strftime("%d/%m") if r.day else "—", muted=True),
                cell(r.farm, detail=(r.notes or "")[:90]),
                cell(r.source or "—", muted=True),
                cell(f"{fmt_number(r.mm, 1)} mm", align="right", strong=r.mm >= 30),
            ])
    story.append(data_table([Col("Data", 9), Col("Fazenda", 47), Col("Origem", 24), Col("Chuva", 20, "right")],
                            table, W, keep_last=3))
    story += [Spacer(1, 12), summary_lines([("Registros", str(len(rows))), ("Dias com chuva", str(rainy_days)),
                                            ("Chuva total", f"{fmt_number(total, 1)} mm")], W)]
    return build_pdf(_info(h, "Pluviometria", "CHV"), story)


# ---------------------------------------------------------------- adubação


@dataclass
class FertilizationRow:
    day: date | None
    plot: str
    method: str = ""
    product: str = ""
    items: list[str] = field(default_factory=list)  # "Ureia (120,00 kg)"
    cost: float = 0.0
    notes: str = ""


def build_fertilization_pdf(h: FieldHeader, rows: list[FertilizationRow]) -> bytes:
    W = PORTRAIT.content_width
    cost = sum(r.cost for r in rows)
    per_plot: dict[str, float] = defaultdict(float)
    for r in rows:
        per_plot[r.plot] += r.cost
    items_total = sum(len(r.items) for r in rows)
    story = _intro(h, "Lavoura · Adubação", "Adubação", "Aplicações feitas em cada setor, com os insumos usados e o custo.")
    story.append(KpiRow([
        Kpi("Custo total", fmt_number(cost, 2), "das aplicações", prefix="R$"),
        Kpi("Aplicações", str(len(rows)), "no período"),
        Kpi("Insumos aplicados", str(items_total), "somando as aplicações"),
        Kpi("Setores", str(len(per_plot)), "adubados"),
    ], W))
    if not rows:
        story += section("Aplicações", number="01")
        _empty(story, W, "Nenhuma adubação encontrada com os filtros aplicados.")
        return build_pdf(_info(h, "Adubação", "ADU"), story)
    n = 1
    if len(per_plot) > 1 and cost > 0:
        story += section("Custo por setor", number=f"{n:02d}", min_space=200)
        n += 1
        story.append(HBarChart([(name, v, fmt_money(v, 0)) for name, v in _top(per_plot, 8)], W))
    story += section("Aplicações", "Da mais recente para a mais antiga.", number=f"{n:02d}")
    table: list = []
    for k, lst in _by_month(rows, lambda r: r.day).items():
        table.append(GroupRow(_month_title(k), fmt_money(sum(r.cost for r in lst)), _n(len(lst), "aplicação", "aplicações")))
        for r in lst:
            used = " · ".join(r.items)
            table.append([
                cell(r.day.strftime("%d/%m") if r.day else "—", muted=True),
                cell(r.plot, detail=r.method),
                cell(r.product or "—", detail=" — ".join(p for p in (used, (r.notes or "")[:70]) if p)),
                cell(fmt_money(r.cost), align="right", strong=True),
            ])
    story.append(data_table([Col("Data", 9), Col("Setor", 25), Col("Produto e insumos", 48), Col("Custo", 18, "right")],
                            table, W, keep_last=3))
    story += [Spacer(1, 12), summary_lines([("Aplicações", str(len(rows))), ("Insumos aplicados", str(items_total)),
                                            ("Custo total", fmt_money(cost))], W)]
    return build_pdf(_info(h, "Adubação", "ADU"), story)


# ---------------------------------------------------------------- agendamentos de adubação


@dataclass
class ScheduleRow:
    day: date | None
    plot: str
    done: bool
    method: str = ""
    items: list[str] = field(default_factory=list)
    notes: str = ""


def build_fertilization_schedules_pdf(h: FieldHeader, rows: list[ScheduleRow], *, completed_tab: bool,
                                      today: date) -> bytes:
    W = PORTRAIT.content_width
    pending = [r for r in rows if not r.done]
    late = [r for r in pending if r.day and r.day < today]
    week = [r for r in pending if r.day and 0 <= (r.day - today).days <= 7]
    title = "Adubações concluídas" if completed_tab else "Adubações agendadas"
    story = _intro(h, "Lavoura · Planejamento", title,
                   "Programação de adubação por setor, com os insumos previstos em cada aplicação.", "Lista")
    story.append(KpiRow([
        Kpi("Agendamentos", str(len(rows)), "na lista"),
        Kpi("Atrasados", str(len(late)), "data já passou" if late else "nenhum atrasado", tone="danger" if late else "ok"),
        Kpi("Próximos 7 dias", str(len(week)), "para preparar", tone="warn" if week else None),
        Kpi("Itens programados", str(sum(len(r.items) for r in rows)), "somando os agendamentos"),
    ], W))
    story += section("Agendamentos", "Do mais recente para o mais antigo.", number="01")
    if not rows:
        _empty(story, W, "Nenhum agendamento encontrado com os filtros aplicados.")
        return build_pdf(_info(h, title, "AGE"), story)
    table: list = []
    for k, lst in _by_month(rows, lambda r: r.day).items():
        table.append(GroupRow(_month_title(k), "", _n(len(lst), "agendamento")))
        for r in lst:
            is_late = not r.done and r.day and r.day < today
            label, tone = ("Concluído", "ok") if r.done else (("Atrasado", "danger") if is_late else ("Agendado", "info"))
            table.append([
                cell(r.day.strftime("%d/%m/%Y") if r.day else "—", strong=bool(is_late), tone="danger" if is_late else None),
                cell(r.plot, detail=r.method),
                cell(" · ".join(r.items) or "—", detail=(r.notes or "")[:90]),
                StatusLabel(label, tone, emphasis=bool(is_late)),
            ])
    story.append(data_table([Col("Data", 13), Col("Setor", 22), Col("Itens programados", 47), Col("Situação", 18)],
                            table, W, keep_last=3))
    return build_pdf(_info(h, title, "AGE"), story)
