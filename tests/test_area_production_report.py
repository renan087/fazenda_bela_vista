"""Laudo da produção agropecuária: campos do modelo da instituição (1 a 8) + estudos técnicos da empresa, escolhidos por switch."""

import pypdfium2

from test_area_analysis import area_app  # noqa: F401
from test_area_production import Prod, ap
import pytest


@pytest.fixture
def prod(area_app, monkeypatch):  # noqa: F811
    monkeypatch.setattr(ap, "_pasture", lambda db, scope, prop_id: (400.0, 180.0))
    return Prod(area_app)


def _new(prod, forma="cc", n=60):
    prod.animals()
    r = prod.post("/salvar", {"ano": 2026, "forma": forma, "quantidade": n, "inicio": "01/01/2026", "fim": "31/12/2026"})
    assert r.status_code == 200, r.text
    return r.json()["id"]


def _text(pdf):
    doc = pypdfium2.PdfDocument(pdf)
    return len(doc), "\n".join(p.get_textpage().get_text_range() for p in doc)


def test_page_brings_the_report_form_prefilled(prod):
    pid = _new(prod)
    page = prod.app.get(f"{prod.url}/{pid}")
    assert page.status_code == 200 and '"laudo"' in page.text
    from app.services import area_production_report as rp
    assert rp.TECH["m"][0] == "Média" and "Ponta" in rp.TECH["a"]


def test_report_has_the_institution_fields_and_our_sections(prod):
    pid = _new(prod)
    dados = {"tec": "Média-alta", "cadeia": "par", "part": "50,00", "arr_terra": "1.200,00", "maq": "10", "rt_cpf": "111.222.333-96",
             "local": "Piatã - BA", "data": "17/12/2026", "obs": "Observação de teste.", "secoes": {"cadastro": False}}
    r = prod.post(f"/{pid}/laudo", dados)
    assert r.status_code == 200 and r.json()["url"].endswith("/laudo.pdf"), r.text
    reply = prod.app.get(r.json()["url"])
    assert reply.status_code == 200 and reply.headers["content-type"] == "application/pdf"
    pages, text = _text(reply.content)
    up = text.upper()
    for s in ("DADOS DO CLIENTE", "INFORMAÇÕES GERAIS DA PRODUÇÃO", "CARACTERÍSTICAS DA PRODUÇÃO", "IMÓVEIS UTILIZADOS NA PRODUÇÃO",
              "PRESTADOR DA INFORMAÇÃO", "ARRENDAMENTOS E CUSTOS", "VALIDAÇÃO FINAL", "OBSERVAÇÕES", "RESUMO TÉCNICO", "MÉTODO"):
        assert s in up, s
    assert "CONFERÊNCIA COM O CADASTRO" not in up  # switch desligado
    assert "Média-alta" in text and "Integração parcial" in text and "50,00%" in text and "1.200,00" in text and "111.222.333-96" in text
    assert "cabeça por matriz" in text and "Observação de teste." in text
    low = text.lower()
    assert "banco" not in low and "agente financeiro" not in low and "rta" not in low.split()
    assert pages >= 3
    # o CPF do responsável fica guardado para os próximos laudos
    pid2 = _new(prod, "cria", 20)
    from app.services import area_production_report as rp
    db = next(prod.app.app.dependency_overrides[__import__("app.db.session", fromlist=["get_db"]).get_db]())
    fd = rp.form_data(db, 1, prod.client, pid2)
    assert fd["dados"]["tec"] == "Média" and fd["dados"]["part"] == 100.0


def test_report_validates_and_handles_milk(prod):
    pid = _new(prod, "leite", 30)
    bad = prod.post(f"/{pid}/laudo", {"rt_cpf": "123"})
    assert bad.status_code == 422 and "CPF" in bad.json()["message"]
    ok = prod.post(f"/{pid}/laudo", {"tec": "Ponta"})  # Ponta não combina com a planilha média: volta para Média
    assert ok.status_code == 200
    _, text = _text(prod.app.get(f"{prod.url}/{pid}/laudo.pdf").content)
    assert "litros por matriz/dia" in text and "Indeterminado" in text and "Ponta" not in text and "Pecuária leiteira" in text
    assert "Laudo nº LA-" in text  # número da aba Laudos; gerado de novo, mantém o mesmo
    _, again = _text(prod.app.get(f"{prod.url}/{pid}/laudo.pdf").content)
    assert again.split("Laudo nº ")[1][:12] == text.split("Laudo nº ")[1][:12]


def test_report_in_hectares_when_the_property_uses_the_company_table(prod, monkeypatch):
    """Imóvel pela tabela da empresa: o laudo mostra pasto em hectares e o rebanho só em cabeças (sem UA)."""
    monkeypatch.setattr(ap, "_pasture_method", lambda db, scope, prop_id: "tab")
    pid = _new(prod, "cc", 60)
    r = prod.post(f"/{pid}/laudo", {"rt_cpf": "111.222.333-96"})
    assert r.status_code == 200, r.text
    _, text = _text(prod.app.get(r.json()["url"]).content)
    assert "Pasto (ha)" in text and "Esta produção (ha)" in text and "ha por cabeça" in text
    assert " UA" not in text and "tabela" not in text.lower()
