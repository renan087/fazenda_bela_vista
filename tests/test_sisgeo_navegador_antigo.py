"""Navegador antigo não conhece `dvh`: sem a medida em `vh` antes, a página do SiSGeo fica sem altura e não rola."""
import re
from pathlib import Path

APP = Path(__file__).resolve().parents[1] / "app"
FILES = [APP / "templates" / n for n in ("area_analysis_layout.html", "area_records.html", "area_access.html", "area_analysis.html", "area_property_new.html")]
FILES += sorted((APP / "static/css").glob("sisgeo_*.css"))


def test_every_dvh_has_a_vh_fallback_right_before():
    missing = []
    for path in FILES:
        text = path.read_text(encoding="utf-8")
        for m in re.finditer(r"([a-z-]+)\s*:\s*([^;{}\"]*\ddvh[^;{}\"]*)", text):
            before = text[:m.start()].rstrip().rstrip(";").rsplit(";", 1)[-1].rsplit("{", 1)[-1]
            want = f"{m[1]}:{m[2]}".replace("dvh", "vh")
            if re.sub(r"\s", "", before) != re.sub(r"\s", "", want):
                missing.append(f"{path.name}: {m[0][:80]}")
    assert not missing, missing
