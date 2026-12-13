"""SiSGeo: a última análise de cada imóvel abre de novo por 30 dias, sem consultar o satélite nem gastar cota."""

import json
from datetime import timedelta

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.middleware.sessions import SessionMiddleware

from app.core.config import get_settings
from app.core.csrf import ensure_csrf_token
from app.db.base import Base
from app.db.session import get_db
from app.models import Organization, User
from app.models.sisgeo_analysis import SisgeoAnalysisPart as Part
from app.services import area_analysis, area_check, area_restrictions, sisgeo_jobs, sisgeo_saved
from app.services.area_records import Scope
from app.web import routes

ANA, BIA = "ana@guardada.example.test", "bia@guardada.example.test"
SQUARE = {"type": "Polygon", "coordinates": [[[-47.0, -19.0], [-46.99, -19.0], [-46.99, -18.99], [-47.0, -18.99], [-47.0, -19.0]]]}
OTHER = {"type": "Polygon", "coordinates": [[[-47.0, -19.0], [-46.98, -19.0], [-46.98, -18.99], [-47.0, -18.99], [-47.0, -19.0]]]}
FIX = {"geometry": {"type": "Polygon", "coordinates": [[[-46.998, -18.998], [-46.995, -18.998], [-46.995, -18.995], [-46.998, -18.998]]]},
       "to": "vegetacao", "reason": "conferi", "sat": True, "sugestao": "s1"}


class LocalTestClient(TestClient):
    send = httpx.Client.send  # chamada interna ao app, sem internet


@pytest.fixture
def geo(monkeypatch):
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine)
    monkeypatch.setattr(get_settings(), "super_admin_email", ANA)
    monkeypatch.setattr(routes, "_area_analysis_denied", lambda user: None)
    calls = []

    def land_use(geometry, corrections=None):
        fixes = area_analysis.parse_corrections(corrections or [])
        calls.append(len(fixes))
        return {"area_label": "1 ha", "classes": [], "overlays": [], "source_key": "mapbiomas", "corrections": fixes, "n": len(calls)}

    monkeypatch.setattr(area_analysis, "analyze_land_use", land_use)
    monkeypatch.setattr(area_analysis, "analyze_relief", lambda geometry: {"relevo": True})
    with sessions() as db:
        db.add(Organization(id=1, name="Org", slug="org-guardada"))
        db.add(User(id=1, organization_id=1, email=ANA, name="Ana", hashed_password="x", is_admin=True))
        db.add(User(id=2, organization_id=1, email=BIA, name="Bia", hashed_password="x"))
        db.commit()

    def dep():
        with sessions() as db:
            yield db

    app = FastAPI()
    app.add_middleware(SessionMiddleware, secret_key="test")
    app.dependency_overrides[get_db] = dep
    app.include_router(routes.router)

    @app.post("/entrar")
    def enter(request: Request, email: str):
        request.session.clear()
        request.session["user_email"] = email
        return {"csrf": ensure_csrf_token(request)}

    with LocalTestClient(app, follow_redirects=False) as client:
        class Geo:
            def login(self, email):
                self.csrf = client.post("/entrar", params={"email": email}).json()["csrf"]

            def post(self, path, geometry=SQUARE, **fields):
                return client.post(f"/sisgeo/{path}", data={"csrf_token": self.csrf, "geometry": json.dumps(geometry), **fields})

            def saved(self, geometry=SQUARE):
                return self.post("guardada", geometry).json()["data"]

            def age(self, days):
                with sessions() as db:
                    for row in db.scalars(select(Part)):
                        row.analyzed_at = row.analyzed_at - timedelta(days=days)
                    db.commit()

            def count(self):
                with sessions() as db:
                    return len(db.scalars(select(Part.id)).all())

        helper = Geo()
        helper.calls, helper.sessions, helper.client = calls, sessions, client
        helper.login(ANA)
        yield helper
    area_check.clear_consolidated_cache()
    engine.dispose()


def test_saved_analysis_opens_again_without_new_queries(geo):
    assert geo.post("analisar", nova="1", correcoes="[]").json()["ok"]
    geo.post("relevo")
    prop = geo.post("salvar", name="Boa Vista").json()["id"]
    saved = geo.saved()
    assert saved["partes"]["uso"]["n"] == 1 and saved["partes"]["relevo"] == {"relevo": True}
    assert saved["data"] and not saved["vencida"] and geo.calls == [0]
    with geo.sessions() as db:
        assert {r.property_id for r in db.scalars(select(Part))} == {prop}
        assert sisgeo_saved.dates(db, Scope(1, ANA))[prop] == {"date": saved["data"], "fresh": True}


def test_each_user_sees_only_their_own_analysis(geo):
    geo.post("analisar", nova="1")
    geo.login(BIA)
    assert geo.saved()["partes"] == {}
    geo.post("analisar", nova="1")  # o mesmo perímetro de outra pessoa não troca o da primeira
    geo.login(ANA)
    assert geo.saved()["partes"]["uso"]["n"] == 1


def test_expired_analysis_is_redone_but_keeps_the_corrections(geo):
    geo.post("analisar", nova="1")
    geo.post("salvar", name="Boa Vista")
    assert geo.post("correcoes", correcoes=json.dumps([FIX])).json()["data"]["total"] == 1
    assert geo.saved()["partes"]["uso"]["corrections"]
    geo.age(29)
    assert geo.saved()["partes"]["uso"]
    geo.age(2)
    saved = geo.saved()
    assert saved["vencida"] and saved["partes"] == {} and saved["data"]
    assert [(f["to"], f["sat"], f["sugestao"]) for f in saved["correcoes"]] == [("vegetacao", True, "s1")]
    geo.post("analisar", nova="1", correcoes=json.dumps(saved["correcoes"]))
    again = geo.saved()
    assert not again["vencida"] and again["partes"]["uso"]["corrections"] and len(again["correcoes"]) == 1


def test_correction_preview_is_not_saved_and_correcting_keeps_the_date(geo):
    geo.post("analisar", nova="1")
    geo.post("salvar", name="Boa Vista")
    geo.age(10)
    date = geo.saved()["data"]
    geo.post("analisar", correcoes=json.dumps([FIX]))  # prévia do Corrigir
    assert geo.saved()["partes"]["uso"]["corrections"] == [] and geo.saved()["correcoes"] == []
    geo.post("correcoes", correcoes=json.dumps([FIX]))
    assert geo.saved()["data"] == date and len(geo.saved()["correcoes"]) == 1
    geo.post("analisar", correcoes="[]")  # desfazer a última
    geo.post("correcoes", correcoes="[]")
    assert geo.saved()["data"] == date and geo.saved()["correcoes"] == []


def test_new_analysis_with_corrections_counts_in_the_quota(geo, monkeypatch):
    counted = []
    monkeypatch.setattr(routes, "_sisgeo_query_denied", lambda db, user, *a: counted.append(1))
    geo.post("analisar", correcoes=json.dumps([FIX]))
    geo.post("guardada")
    assert counted == []
    geo.post("analisar", nova="1", correcoes=json.dumps([FIX]))
    assert counted == [1]


def test_failed_analysis_keeps_the_previous_one(geo, monkeypatch):
    geo.post("analisar", nova="1")

    def fail(*a):
        raise area_analysis.AreaAnalysisError("satélite fora do ar")

    monkeypatch.setattr(area_analysis, "analyze_land_use", fail)
    assert geo.post("analisar", nova="1").status_code == 422
    assert geo.saved()["partes"]["uso"]["n"] == 1


def test_storage_failure_never_breaks_the_analysis(geo, monkeypatch):
    def fail(*a, **k):
        raise RuntimeError("banco cheio")

    monkeypatch.setattr(sisgeo_saved, "_put", fail)
    assert geo.post("analisar", nova="1").json()["ok"]
    assert geo.post("relevo").json()["ok"]


def test_new_perimeter_or_deleted_property_discards_the_analysis(geo):
    geo.post("analisar", nova="1")
    prop = geo.post("salvar", name="Boa Vista").json()["id"]
    geo.post("salvar", OTHER, name="Boa Vista", imovel_id=prop)
    assert geo.saved()["partes"] == {} and geo.count() == 0
    geo.post("analisar", OTHER, nova="1")  # imóvel já salvo: a análise nasce ligada a ele
    with geo.sessions() as db:
        assert db.scalar(select(Part.property_id)) == prop
    geo.client.post(f"/sisgeo/imoveis/{prop}/excluir", data={"csrf_token": geo.csrf})
    assert geo.count() == 0


def test_area_nobody_saved_is_removed_after_two_days(geo):
    geo.post("analisar", nova="1")
    geo.age(3)
    geo.post("analisar", OTHER, nova="1")
    assert geo.count() == 1 and geo.saved()["partes"] == {}


def _restr(*status):
    checks = [{"key": k, "name": k, "status": s} for k, s in status]
    return {"checks": checks, "overlays": [{"key": k, "image": s} for k, s in status], "bioma": "Cerrado",
            "counts": {st: sum(c["status"] == st for c in checks) for st in ("block", "warn", "error", "ok")}}


def test_restrictions_merge_the_missing_bases_and_never_lose_an_answer(geo, monkeypatch):
    geo.post("analisar", nova="1")
    answer = {}
    monkeypatch.setattr(area_restrictions, "parse_only", lambda bases: None)
    monkeypatch.setattr(area_restrictions, "analyze_restrictions", lambda *a: answer["r"])
    answer["r"] = _restr(("prodes", "ok"), ("ibama", "error"))
    geo.post("restricoes")
    answer["r"] = _restr(("ibama", "block"))
    geo.post("restricoes", junta="1")
    kept = geo.saved()["partes"]["restricoes"]
    assert [(c["key"], c["status"]) for c in kept["checks"]] == [("prodes", "ok"), ("ibama", "block")]
    assert kept["counts"] == {"block": 1, "warn": 0, "error": 0, "ok": 1} and len(kept["overlays"]) == 2
    answer["r"] = _restr(("prodes", "error"), ("ibama", "error"))
    geo.post("restricoes")
    assert geo.saved()["partes"]["restricoes"] == kept


def test_ai_review_is_kept_with_its_grid_and_clears_old_marks(geo, monkeypatch):
    geo.post("analisar", nova="1")
    geo.post("correcoes", correcoes=json.dumps([FIX]))
    scope, shape = Scope(1, ANA), area_analysis.normalize_geometry(SQUARE)
    restored = []
    monkeypatch.setattr(area_check, "restore_confirm_base", lambda shape, data: restored.append(data))
    with geo.sessions() as db:
        sisgeo_saved.keep_review(db, scope, shape, {"suggestions": []}, {"map": "m"})
        sisgeo_saved.ensure_review_base(db, scope, shape)
    saved = geo.saved()
    assert saved["partes"]["revisao"] == {"suggestions": []} and "revisao_base" not in saved["partes"]
    assert saved["correcoes"][0]["sat"] and "sugestao" not in saved["correcoes"][0]
    assert restored == [{"map": "m"}]


def test_queue_result_is_saved_even_if_the_page_was_closed(geo, monkeypatch):
    geo.post("analisar", nova="1")
    monkeypatch.setattr(area_check, "default_engine", lambda: 6)
    shape = area_analysis.normalize_geometry(SQUARE)
    with geo.sessions() as db:
        job = sisgeo_jobs.enqueue(db, user_id=1, organization_id=1, geometry=shape, area_ha=1, engine=6).id
        test = sisgeo_jobs.enqueue(db, user_id=2, organization_id=1, geometry=shape, area_ha=1, engine=4).id
    sisgeo_jobs._keep_saved(geo.sessions, job, {"suggestions": []}, None)
    sisgeo_jobs._keep_saved(geo.sessions, test, {"suggestions": []}, None)  # outro motor: só teste
    assert "revisao" in geo.saved()["partes"]
    geo.login(BIA)
    assert geo.saved()["partes"] == {}


# --------------------------------------------------------------------------- registro no INCRA (SIGEF)

@pytest.fixture()
def incra(monkeypatch):
    from app.services import cafir_lookup, sigef_lookup

    monkeypatch.setattr(cafir_lookup, "lookup_by_incra_codes", lambda codes, **_k: {})  # nunca lê o índice real no R2
    monkeypatch.setattr(cafir_lookup, "index_missing", lambda codes, **_k: False)
    state = {"calls": 0, "available": True}

    def lookup(geometry):
        state["calls"] += 1
        if not state["available"]:
            return {"available": False, "status": "indisponivel", "parcelas": []}
        return {"available": True, "status": "encontrado", "consulted_at": "2026-12-13T12:00:00+00:00", "area_certificada_coberta_pct": 99.9, "parcelas": [
            {"nome_area": "FAZENDA SÃO LUIZ - Parte 1", "codigo_imovel": "9501229090501", "codigo_imovel_formatado": "950.122.909.050-1", "registro_matricula": "2614",
             "status": "REGISTRADA", "sobreposicao_ha": 1.0, "sobreposicao_pct": 99.9, "area_certificada_ha": 1.0}]}

    monkeypatch.setattr(sigef_lookup, "lookup_sigef", lookup)
    return state


def test_incra_registry_is_kept_and_not_asked_again(geo, incra):
    first = geo.post("sigef").json()["data"]
    assert first["grupos"]["nome"] == "Fazenda São Luiz"
    assert geo.post("sigef").json()["data"] == first and incra["calls"] == 1
    geo.post("analisar", nova="1", correcoes="[]")
    assert geo.saved()["partes"]["sigef"] == first  # abre junto com a análise guardada
    geo.age(31)
    geo.post("sigef")
    assert incra["calls"] == 2


def test_incra_registry_found_before_saving_stays_with_the_property(geo, incra):
    geo.post("sigef")  # Novo imóvel: busca o nome pelo CAR antes de gravar
    prop = geo.post("imoveis/salvar", name="fAzenDa bELa vIsta", geometry_from="car").json()
    assert next(p for p in prop["data"]["properties"] if p["id"] == prop["id"])["name"] == "Fazenda Bela Vista"
    geo.age(3)
    geo.post("sigef")
    assert incra["calls"] == 1


def test_registry_kept_before_the_cib_index_receives_it_later(geo, incra, monkeypatch):
    from app.services import cafir_lookup

    index = {}
    monkeypatch.setattr(cafir_lookup, "lookup_by_incra_codes", lambda codes, **_k: {c: index[c] for c in codes if c in index})
    assert not geo.post("sigef").json()["data"]["grupos"]["cadastro"].get("itr")
    index["9501229090501"] = {"cib": "23101121", "cib_formatado": "2.310.112-1", "situacao": "Ativo", "situacao_categoria": "ativo"}
    groups = geo.post("sigef").json()["data"]["grupos"]
    assert groups["cadastro"]["itr"] == "2.310.112-1" and groups["dono"]["cafir"]["situacao"] == "Ativo"
    assert incra["calls"] == 1  # o INCRA não é consultado de novo por causa disso


def test_incra_without_answer_is_not_kept(geo, incra):
    incra["available"] = False
    assert geo.post("sigef").json()["data"]["available"] is False and geo.count() == 0
    incra["available"] = True
    assert geo.post("sigef").json()["data"]["grupos"]["dono"] and incra["calls"] == 2
