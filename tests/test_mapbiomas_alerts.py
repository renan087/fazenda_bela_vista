"""Alertas do MapBiomas e separação do PRODES por 31/07/2019 (SiSGeo). A API é sempre simulada."""

import json

import httpx
import pytest
import pypdfium2 as pdfium
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.core.config import get_settings
from app.db.base import Base
from app.services import area_report as ar
from app.services import area_restrictions as rs
from app.services import mapbiomas_alerts as mb

W, S, E, N = -43.46, -13.95, -43.4508, -13.9409
SQUARE = {"type": "Polygon", "coordinates": [[[W, S], [E, S], [E, N], [W, N], [W, S]]]}
CAR = "BA-2920205-D292FA9F7C174D67A6B1A2C15FE4EA81"


def _ring(a: float, b: float) -> list:
    """Faixa vertical do quadrado, de a até b da largura."""
    x0, x1 = W + (E - W) * a, W + (E - W) * b
    return [[x0, S], [x1, S], [x1, N], [x0, N], [x0, S]]


def _wkt(a: float, b: float) -> str:
    return "POLYGON ((" + ", ".join(f"{x} {y}" for x, y in _ring(a, b)) + "))"


def _alert(code, a, b, **extra):
    return {"alertCode": code, "areaHa": 19.85, "detectedAt": "2020-06-01", "publishedAt": "2020-09-01", "sources": ["SAD"],
            "crossedDeforestationAuthorizationsArea": None, "geometryWkt": _wkt(a, b), **extra}


class FakeApi:
    """Simula a API: token vale até o próximo login; só a ordem oeste, sul, leste, norte acha alertas."""

    def __init__(self, alerts, *, refuse_login=False):
        self.alerts, self.refuse_login = alerts, refuse_login
        self.token, self.logins, self.queries = "", 0, []

    def client(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def post(self, url, json=None, headers=None):  # a rede fica bloqueada nos testes
        request = httpx.Request("POST", url, json=json, headers=headers)
        response = self.handle(request)
        response.request = request
        return response

    def handle(self, request):
        assert str(request.url) == mb.ENDPOINT
        body = json.loads(request.content)
        if "signIn" in body["query"]:
            self.logins += 1
            if self.refuse_login:
                return httpx.Response(200, json={"errors": [{"message": "Email ou senha inválidos"}], "data": None})
            self.token = f"t{self.logins}"
            return httpx.Response(200, json={"data": {"signIn": {"token": self.token}}})
        if request.headers.get("Authorization") != f"Bearer {self.token}" or not self.token:
            return httpx.Response(200, json={"errors": [{"message": "Token de acesso inválido"}], "data": None})
        self.queries.append(body["query"])
        swapped = "boundingBox: [-13" in body["query"]
        rows = [] if swapped else self.alerts
        return httpx.Response(200, json={"data": {"alerts": {"metadata": {"totalPages": 1}, "collection": rows}}})


@pytest.fixture(autouse=True)
def account(monkeypatch):
    monkeypatch.setattr(get_settings(), "mapbiomas_alerta_email", "teste@exemplo.test")
    monkeypatch.setattr(get_settings(), "mapbiomas_alerta_password", "senha-de-teste")
    mb._session.update(token="", refused_at=0.0)
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(engine)
    monkeypatch.setattr(mb, "SessionLocal", sessionmaker(bind=engine))
    yield
    mb._session.update(token="", refused_at=0.0)
    engine.dispose()


@pytest.fixture
def sources(monkeypatch):
    def prodes(client, ws, bounds):
        if ws != "prodes-caatinga-nb":
            return []
        return [{"geometry": {"type": "Polygon", "coordinates": [_ring(a, b)]}, "properties": {"year": y}}
                for a, b, y in ((0, 0.1, 2005), (0.2, 0.4, 2016), (0.5, 0.7, 2020))]

    monkeypatch.setattr(rs, "_arcgis", lambda *a: [])
    monkeypatch.setattr(rs, "_arcgis_nearby", lambda *a: [])
    monkeypatch.setattr(rs, "_prodes", prodes)
    monkeypatch.setattr(rs, "_bioma", lambda *a: "Caatinga")


def test_car_wkt_and_dates():
    assert mb.normalize_car("ba 2920205 D292 FA9F 7C17 4D67 A6B1 A2C1 5FE4 EA81") == CAR
    assert mb.normalize_car('X"] } hack') == "" and mb.normalize_car(None) == ""
    multi = mb.parse_wkt("MULTIPOLYGON (((0 0, 4 0, 4 4, 0 0), (1 1, 2 1, 2 2, 1 1)), ((9 9, 8 9, 8 8, 9 9)))")
    assert [len(p) for p in multi["coordinates"]] == [2, 1]
    assert mb.parse_wkt("POINT (1 2)") is None and mb.parse_wkt(None) is None
    assert mb.date_label("2020-06-01") == "01/06/2020"


def test_token_is_reused_and_renewed_only_when_refused():
    api = FakeApi([_alert(138509, 0.5, 0.7)])
    with api.client() as client:
        alerts, when = mb.alerts_near(client, (W, S, E, N), CAR)
        assert [a["code"] for a in alerts] == ["138509"] and when and api.logins == 1
        assert len(api.queries) == 3 and CAR in api.queries[-1]
        assert mb.alerts_near(client, (W, S, E, N), CAR) == (alerts, when) and len(api.queries) == 3  # cache de 7 dias
        api.token = "outro-computador"  # outro login derrubou o token guardado
        mb.alerts_near(client, (W, S, E, N - 0.001))
        assert api.logins == 2


def test_refused_login_does_not_insist():
    api = FakeApi([], refuse_login=True)
    with api.client() as client:
        for _ in range(3):
            with pytest.raises(mb.MapbiomasError):
                mb.alerts_near(client, (W, S, E, N))
    assert api.logins == 1


def test_restrictions_split_the_credit_date_and_compare_alerts(sources):
    api = FakeApi([_alert(138509, 0.5, 0.7), _alert(326479, 1.01, 1.1)])
    with api.client() as client:
        result = rs.analyze_restrictions(SQUARE, client=client, car=CAR)
    prodes, alerts = result["checks"][:2]
    assert prodes["key"] == "prodes" and alerts["key"] == "mapbiomas"
    assert 18 < prodes["credit_ha"] < 22 and 18 < prodes["mid_ha"] < 22 and 8 < prodes["before_ha"] < 12
    assert "Passa do limite de 2 ha" in prodes["credit_note"] and "Caatinga" in prodes["credit_note"]
    assert alerts["status"] == "warn" and [i["code"] for i in alerts["items"]] == ["138509"]
    assert 18 < alerts["hectares"] < 22 and alerts["items"][0]["authorized_label"] == "Não consta"
    assert [o["code"] for o in alerts["outside"]] == ["326479"]
    assert "já aparece no PRODES de 2020" in alerts["note"] and "Não some" in alerts["note"]
    assert "mapbiomas:138509" in {o["key"] for o in result["overlays"]}
    assert result["counts"]["warn"] == 2
    assert "senha" not in json.dumps(result) and "teste@exemplo.test" not in json.dumps(result)


def test_alerts_base_fails_alone_and_hides_without_account(sources, monkeypatch):
    with FakeApi([], refuse_login=True).client() as client:
        result = rs.analyze_restrictions(SQUARE, client=client)
    by = {c["key"]: c for c in result["checks"]}
    assert by["mapbiomas"]["status"] == "error" and by["prodes"]["status"] == "warn"
    assert "mapbiomas" in {b["key"] for b in rs.bases()}
    monkeypatch.setattr(get_settings(), "mapbiomas_alerta_password", "")
    assert "mapbiomas" not in {b["key"] for b in rs.bases()}
    assert "mapbiomas" not in {c["key"] for c in rs.analyze_restrictions(SQUARE, client=object())["checks"]}


def test_credit_note_follows_the_biome():
    assert "dentro do limite de 5 ha" in rs.credit_note(3, "Cerrado")
    assert "Passa do limite de 6,25 ha" in rs.credit_note(7, "Amazônia")
    assert "vai de 2 a 5 ha" in rs.credit_note(3, "Caatinga e Cerrado")
    assert "Passa do limite de 5 ha" in rs.credit_note(6, "Caatinga e Cerrado")
    assert rs.credit_note(0, "Caatinga").startswith("Sem desmatamento depois de 31/07/2019")
    assert rs.credit_note(3, "").startswith("Conta para o crédito rural")


def test_report_has_the_credit_page(sources):
    with FakeApi([_alert(138509, 0.5, 0.7), _alert(326479, 1.01, 1.1)]).client() as client:
        data = rs.analyze_restrictions(SQUARE, client=client, car=CAR)
    payload = {"form": {"imovel": "Faz", "incluir_restricoes": True}, "perimeter": {"geometry": SQUARE},
               "uso": {"classes": [{"key": "pastagem", "name": "Pastagem", "hectares": 100, "share": 100}]}, "restricoes": data}
    summary = ar.build_summary(payload)
    meta = {"number": "2026-0009", "code": "WXYZ-2345", "issued": "12/12/2026", "issued_long": "12 de dezembro de 2026",
            "month_label": "Dezembro de 2026", "verify_url": "https://exemplo/laudo"}
    pdf = ar.build_pdf(summary, meta, uso=payload["uso"], relevo=None, geometry=SQUARE, fetcher=lambda z, t: {}, restricoes=data)
    pages = [page.get_textpage().get_text_range() for page in pdfium.PdfDocument(pdf)]
    assert len(pages) == 6
    page = next(p for p in pages if "Desmatamento e crédito rural" in p)
    assert "138509" in page and "PRODES 2020" in page and "326479" in page and "CC BY 4.0" in page and "Passa do limite" in page
    # Resultado antigo, sem a separação: o laudo sai como antes.
    old = json.loads(json.dumps(data))
    old["checks"] = [{k: v for k, v in c.items() if not k.startswith(("credit", "mid"))} for c in old["checks"] if c["key"] != "mapbiomas"]
    assert ar.build_summary({**payload, "restricoes": old})["restricoes"]["credito"] is None
