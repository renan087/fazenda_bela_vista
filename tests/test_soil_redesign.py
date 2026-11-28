import asyncio
import json
import re
from datetime import date

from starlette.datastructures import FormData

from app.models import FertilizationSchedule, Plot, SoilAnalysis
from app.services.soil_page import bar_for, build_soil_page, form_scales
from tests.test_coffee_sales import env  # noqa: F401


def _analysis(db, plot, day, **values):
    row = SoilAnalysis(farm_id=plot.farm_id, plot_id=plot.id, analysis_date=day, laboratory="Lab Terra",
                       laboratory_metadata=json.dumps({"units": {"potassium": "mg/dm³", "calcium": "cmolc/dm³",
                                                                 "magnesium": "cmolc/dm³", "h_al": "cmolc/dm³"},
                                                       "depth_from_cm": values.pop("depth_from", 0),
                                                       "depth_to_cm": values.pop("depth_to", 20)}),
                       **values)
    db.add(row)
    db.commit()
    return row


def _page_data(html):
    match = re.search(r'<script type="application/json" id="so-data">(.*?)</script>', html, re.S)
    return json.loads(match.group(1))


def test_situacao_por_talhao_e_regua():
    scale = form_scales()
    assert scale["ph"]["limits"] == [4.4, 5.4, 6.0, 7.0]
    bar = bar_for("base_saturation", 46)
    assert len(bar["zones"]) == 5 and 0 < bar["mk"] < 100

    class P:
        def __init__(self, pid, name):
            self.id, self.name, self.area_hectares, self.farm_id, self.soil_texture, self.variety = pid, name, 5, 1, None, None

    class A:
        def __init__(self, aid, plot_id, day, v):
            self.id, self.plot_id, self.analysis_date, self.laboratory = aid, plot_id, day, "Lab"
            self.ph, self.base_saturation = 5.0, v
            for key in ("organic_matter", "phosphorus", "potassium", "calcium", "magnesium", "aluminum", "h_al", "ctc"):
                setattr(self, key, None)
            self.laboratory_metadata = None
            self.ai_recommendation = self.ai_status = self.ai_error = self.pdf_filename = self.observations = None

    plots = [P(1, "Talhão 01"), P(2, "Talhão 02"), P(3, "Talhão 03"), P(4, "Talhão 04")]
    analyses = [A(10, 1, date(2026, 3, 1), 40), A(11, 2, date(2023, 3, 1), 70), A(12, 3, date(2026, 3, 1), 65),
                A(13, 3, date(2024, 3, 1), 55)]
    page = build_soil_page(analyses=analyses, plots=plots, today=date(2026, 11, 28), allowed_pages=set(),
                           agenda_counts={12: 2})
    status = {row["name"]: row["status"] for row in page["plots"]}
    assert status == {"Talhão 01": "corrigir", "Talhão 02": "vencido", "Talhão 03": "ok", "Talhão 04": "sem"}
    assert [s["count"] for s in page["segments"]] == [1, 1, 1, 1]
    assert page["plots"][0]["name"] == "Talhão 01"  # o que fazer primeiro
    t3 = page["details"]["3"]
    assert t3["todo"] == "2 aplicações na agenda"
    assert [h["base_saturation"] for h in t3["history"]] == [55, 65]
    v = next(i for i in t3["indicators"] if i["key"] == "base_saturation")
    assert v["delta"].startswith("↑ subiu 10 pontos") and v["deltaTone"] == "ok"
    assert page["avg_v"] == 52  # média de 40 e 65; o laudo vencido fica de fora


def test_pagina_mostra_talhoes_e_abre_o_talhao(env, monkeypatch):
    r = env.routes
    monkeypatch.setattr(r, "_global_scope_context", lambda *args: {**env.scope, "context_farms": [env.scope["active_farm"]]})
    monkeypatch.setattr(r, "_soil_ai_allowed_pages", lambda db, user: set())
    farm_id = env.scope["active_farm_id"]
    plot = env.db.query(Plot).filter(Plot.farm_id == farm_id).first()
    other = Plot(name="Talhão 09", farm_id=farm_id, area_hectares=3, plant_count=1)
    env.db.add(other)
    env.db.commit()
    a = _analysis(env.db, plot, date(2026, 3, 14), ph=5.0, phosphorus=9, potassium=118, calcium=2.1, magnesium=0.7, h_al=3.6)
    env.db.add(FertilizationSchedule(plot_id=plot.id, scheduled_date=date(2026, 12, 10), status="scheduled",
                                     application_method="adubacao_solida", notes=f"Origem: Análise de solo #{a.id}"))
    env.db.commit()
    html = r.soil_analysis_page(env.request(f"/analise-solo?plot_id={plot.id}&ficha=1"), plot_id=plot.id, ficha=1,
                                db=env.db, user=env.user, csrf_token="x").body.decode()
    assert "Análise de solo" in html and "Talhão 09" in html and "Sem laudo" in html
    data = _page_data(html)
    assert data["open"] == {"plot": plot.id, "ficha": True, "novo": False, "edit": None, "agendar": None}
    detail = data["details"][str(plot.id)]
    assert detail["status"]["key"] == "corrigir"  # V% calculado abaixo de 50
    assert detail["agenda"] == 1 and detail["todo"] == "1 aplicação na agenda"
    v = next(i for i in detail["indicators"] if i["key"] == "base_saturation")
    assert v["value"] == "46%"
    assert detail["edit"]["values"]["ph"] == 5.0


def test_mesmo_laudo_para_varios_talhoes(env, monkeypatch):
    r = env.routes
    farm_id = env.scope["active_farm_id"]
    plot = env.db.query(Plot).filter(Plot.farm_id == farm_id).first()
    other = Plot(name="Talhão 10", farm_id=farm_id, area_hectares=4, plant_count=1)
    env.db.add(other)
    env.db.commit()

    async def run_inline(func):
        return func()

    monkeypatch.setattr(r, "run_in_threadpool", run_inline)
    monkeypatch.setattr(r, "_resolve_farm_plot_in_scope", lambda req, repo, pid, path: (env.db.get(Plot, int(pid)), env.scope, None))
    called = []
    monkeypatch.setattr(r, "_apply_soil_ai_recommendation", lambda repo, analysis, user: called.append(analysis.plot_id) or analysis)
    fields = [("also_plot_id", str(other.id)), ("collection_date", "2026-11-20"), ("depth_from", "0"), ("depth_to", "20"),
              ("unit_potassium", "mg/dm³"), ("return_to", "ficha")]
    req = env.request("/analise-solo")

    async def form():
        return FormData([("csrf_token", "x"), *fields])

    req.form = form
    resp = asyncio.run(r.create_soil_analysis_action(
        req, csrf_token="x", plot_id=plot.id, analysis_date="2026-11-20", laboratory="Lab Terra", ph="5.1",
        organic_matter=None, phosphorus="9", potassium="118", calcium=None, magnesium=None, aluminum=None, h_al=None,
        ctc=None, base_saturation=None, observations=None, analysis_pdf=None, db=env.db, user=env.user))
    rows = env.db.query(SoilAnalysis).order_by(SoilAnalysis.id).all()
    assert [row.plot_id for row in rows] == [plot.id, other.id]
    assert float(rows[1].potassium) == 118 and json.loads(rows[1].laboratory_metadata)["collected"] == "2026-11-20"
    assert called == [plot.id, other.id]
    assert resp.headers["location"] == f"/analise-solo?plot_id={plot.id}&ficha=1"

    # Sem calcular a recomendação, quando o produtor desliga a opção
    fields[:] = [("collection_date", "2026-11-21"), ("skip_recommendation", "1")]
    called.clear()
    asyncio.run(r.create_soil_analysis_action(
        req, csrf_token="x", plot_id=other.id, analysis_date="2026-11-21", laboratory="Lab Terra", ph="5.4",
        organic_matter=None, phosphorus=None, potassium=None, calcium=None, magnesium=None, aluminum=None, h_al=None,
        ctc=None, base_saturation=None, observations=None, analysis_pdf=None, db=env.db, user=env.user))
    assert called == [] and env.db.query(SoilAnalysis).count() == 3
