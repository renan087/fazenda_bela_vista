from app.services.pdf_kit import fmt_money, fmt_number
from app.services.stock_report_pdf import build_stock_report_pdf, demo_data


def test_formatos_pt_br():
    assert fmt_number(1234567.891, 2) == "1.234.567,89"
    assert fmt_money(-15.5) == "−R$ 15,50"


def test_relatorio_de_estoque_gera_pdf_paginado_e_leve():
    import pypdfium2

    pdf = build_stock_report_pdf(demo_data())
    assert pdf.startswith(b"%PDF-")
    assert len(pdf) < 80_000
    doc = pypdfium2.PdfDocument(pdf)
    total = len(doc)
    assert total >= 2
    last_text = doc[total - 1].get_textpage().get_text_range()
    assert f"Página {total} de {total}" in last_text


def _text(pdf: bytes) -> str:
    import pypdfium2

    doc = pypdfium2.PdfDocument(pdf)
    return "\n".join(doc[i].get_textpage().get_text_range() for i in range(len(doc)))


def test_modelos_simples_geram_pdf_e_respeitam_acesso_a_valores():
    import pytest

    from app.services.stock_report_pdf import REPORT_OPTIONS, build_stock_report, report_options

    data = demo_data()
    for option in REPORT_OPTIONS:
        if option.needs_values:
            continue
        sem_valor = build_stock_report(option.key, data, can_view_values=False)
        assert sem_valor.startswith(b"%PDF-")
        assert "R$" not in _text(sem_valor), option.key
    # pedir valores sem permissão não vaza R$
    assert "R$" not in _text(build_stock_report("lista", data, can_view_values=False, include_values=True))
    assert "R$" in _text(build_stock_report("lista", data, can_view_values=True))
    assert "completo" not in {o.key for o in report_options(False)}
    with pytest.raises(PermissionError):
        build_stock_report("completo", data, can_view_values=False)
    # contagem às cegas esconde o saldo do sistema
    assert "No sistema".upper() not in _text(build_stock_report("contagem", data, can_view_values=False, blind=True))


def test_validades_pode_deixar_vencidos_de_fora():
    from app.services.stock_report_pdf import build_stock_report

    data = demo_data()
    assert "Vencidos" in _text(build_stock_report("validades", data, can_view_values=False))
    assert "Vencidos" not in _text(build_stock_report("validades", data, can_view_values=False, include_expired=False))
