"""Navegador antigo não conhece `dvh`: sem a medida em `vh` antes, a página ou a janela fica sem altura e não rola."""
import re
from pathlib import Path

APP = Path(__file__).resolve().parents[1] / "app"
FILES = [p for p in [*(APP / "templates").rglob("*.html"), *(APP / "static/css").glob("*.css")] if not re.search(r" \d+\.|^dark\.css$", p.name)]


def test_every_dvh_has_a_vh_fallback_right_before():
    missing = []
    for path in FILES:
        text = re.sub(r"@supports \(height: 100dvh\) \{(?:[^{}]*\{[^{}]*\})*\s*\}", "", path.read_text(encoding="utf-8"))
        for m in re.finditer(r"([a-z-]+)\s*:\s*([^;{}\"]*\ddvh[^;{}\"]*)", text):
            if "var(" in m[2]:  # com var() o navegador antigo aceita a linha e perde a medida: precisa de @supports
                missing.append(f"{path.name}: {m[0][:80]}")
                continue
            before = text[:m.start()].rstrip().rstrip(";").rsplit(";", 1)[-1].rsplit("{", 1)[-1]
            want = f"{m[1]}:{m[2]}".replace("dvh", "vh")
            if re.sub(r"\s", "", before) != re.sub(r"\s", "", want):
                missing.append(f"{path.name}: {m[0][:80]}")
    assert not missing, missing


def test_sisgeo_pages_scroll_with_the_document():
    """Fora o mapa, quem rola é a página inteira: caixa interna de rolagem travou no Safari 17."""
    for name in ("area_property_new", "area_records", "area_access"):
        text = (APP / f"templates/{name}.html").read_text(encoding="utf-8")
        assert "{% block body_class %} ax-rola{% endblock %}" in text, name
    css = (APP / "static/css/sisgeo_imovel.css").read_text(encoding="utf-8")
    assert "overflow" not in re.search(r"\.gi-page\{[^}]*\}", css)[0]
