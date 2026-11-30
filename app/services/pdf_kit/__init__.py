"""Padrão visual único dos PDFs do SiSFarm.

- theme: cores, fontes, medidas de página (um só lugar para mudar o visual)
- document: cabeçalho, rodapé, paginação "x de y" e montagem do arquivo
- components: título, dados do documento, indicadores, seções, quadros e tabelas
- charts: gráficos vetoriais leves

Documentos fiscais (DANFE, CC-e) e assinados digitalmente seguem layouts próprios
e não devem ser gerados por aqui sem revisão dos requisitos legais.
"""
from .charts import ChartTitle, ColumnChart, HBarChart, ProportionBar, Series
from .components import (
    CheckBox, Col, Dot, GroupRow, Kpi, KpiRow, Meta, MiniBar, StatusLabel, TotalRow, callout, cell,
    data_table, esc, fmt_compact_money, fmt_money, fmt_number, keep, meta_strip, note, section,
    side_by_side, signature_lines, summary_lines, title_block, WriteIn,
)
from .document import DocumentInfo, build_pdf, draw_brand_mark, draw_wordmark
from .theme import LANDSCAPE, PALETTE, PORTRAIT, fonts, styles

__all__ = [
    "ChartTitle", "CheckBox", "Col", "ColumnChart", "Dot", "DocumentInfo", "GroupRow", "HBarChart", "Kpi", "KpiRow",
    "LANDSCAPE", "Meta", "MiniBar", "PALETTE", "PORTRAIT", "ProportionBar", "Series", "StatusLabel",
    "TotalRow", "build_pdf", "callout", "cell", "data_table", "draw_brand_mark", "draw_wordmark", "esc",
    "fmt_compact_money", "fmt_money", "fmt_number", "fonts", "keep", "meta_strip", "note", "section",
    "side_by_side", "signature_lines", "styles", "WriteIn", "summary_lines", "title_block",
]
