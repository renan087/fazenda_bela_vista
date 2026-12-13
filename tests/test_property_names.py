"""Nome do imóvel padronizado na tela, no laudo e no banco."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

from app.models.area_record import AreaProperty
from app.services.property_names import format_name, name_key

NAMES = {
    "  fAzenDa  bELa vIsta ": "Fazenda Bela Vista",
    "SÍTIO SÃO JOÃO II": "Sítio São João II",
    "fazenda santo antônio da barra": "Fazenda Santo Antônio da Barra",
    "olho d’água do meio": "Olho d'Água do Meio",
    "FAZENDA ANGICO/RIBEIRINHA": "Fazenda Angico/Ribeirinha",
    "gleba a": "Gleba A",
    "lote 3b - jbs": "Lote 3B - JBS",
    "sítio do sr. josé": "Sítio do Sr. José",
    "estância s/a": "Estância S/A",
    "": "",
}


@pytest.mark.parametrize("typed, shown", NAMES.items())
def test_name_is_shown_in_the_standard_form(typed, shown):
    assert format_name(typed) == shown
    assert format_name(shown) == shown  # padronizar de novo não muda nada


def test_key_has_no_accent_case_or_punctuation():
    assert name_key("Sítio  São João, d'Água - II") == "SITIO SAO JOAO DAGUA II"


def test_model_standardizes_every_write():
    prop = AreaProperty(name="fAzenDa bELa vIsta")
    assert (prop.name, prop.normalized_name) == ("Fazenda Bela Vista", "FAZENDA BELA VISTA")
    prop.name = "SÍTIO REAL"
    assert (prop.name, prop.normalized_name) == ("Sítio Real", "SITIO REAL")


def test_old_properties_are_standardized_once():
    from app.db.init_db import _standardize_property_names

    with create_engine("sqlite://").begin() as db:
        db.execute(text("CREATE TABLE area_properties (id INTEGER, name TEXT, normalized_name TEXT)"))
        db.execute(text("INSERT INTO area_properties VALUES (1, 'FAZENDA BOA ESPERANÇA', NULL), (2, 'ja feito', 'JA FEITO')"))
        _standardize_property_names(db)
        assert db.execute(text("SELECT name, normalized_name FROM area_properties ORDER BY id")).all() == [
            ("Fazenda Boa Esperança", "FAZENDA BOA ESPERANCA"), ("ja feito", "JA FEITO")]


JSC = "/System/Library/Frameworks/JavaScriptCore.framework/Versions/Current/Helpers/jsc"


@pytest.mark.skipif(not Path(JSC).exists() and not shutil.which("node"), reason="sem interpretador de JavaScript")
def test_screen_uses_the_same_rule(tmp_path):
    source = (Path(__file__).resolve().parents[1] / "app/static/js/sisgeo_imovel.js").read_text(encoding="utf-8")
    script = tmp_path / "nome.js"
    script.write_text("var window = { addEventListener() {} }; var matchMedia = () => ({ matches: false }); var say = typeof print === 'function' ? print : console.log;\n"
                      + source + f"\nsay(JSON.stringify({json.dumps(list(NAMES))}.map(window.SisgeoImovel.nome)));", encoding="utf-8")
    run = subprocess.run([JSC if Path(JSC).exists() else "node", str(script)], capture_output=True, text=True, timeout=30)
    assert json.loads(run.stdout) == list(NAMES.values()), run.stderr
