"""O modo escuro (dark.css) precisa acompanhar o CSS claro."""

import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _gerador():
    spec = importlib.util.spec_from_file_location("gerar_tema_escuro", ROOT / "scripts/gerar_tema_escuro.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_dark_css_atualizado():
    atual = (ROOT / "app/static/css/dark.css").read_text(encoding="utf-8")
    assert atual == _gerador().build(), "Rode: python scripts/gerar_tema_escuro.py"


def test_cores_claras_viram_escuras():
    g = _gerador()
    assert g.convert_declaration("background", "#fff", False) == g.CARD
    assert g.convert_declaration("color", "#16201a", False) == g.INK
    assert g.convert_declaration("background", "#fff6e5", False) == g.WARN_BG
    # bolinha branca de chave continua branca
    assert g.convert_declaration("background", "#fff", False, pseudo=True) is None
