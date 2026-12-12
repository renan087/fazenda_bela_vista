"""SiSGeo — cache experimental de blocos do motor 4: chaves, concorrência, retomada, expiração, limites e plano B."""

from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.db.base import Base
from app.models.area_cache import AreaCacheBlock, AreaCacheUse
from app.services import area_analysis as aa
from app.services import area_cache as ac
from app.services import area_check

BOUNDS = (-43.02, -13.98, -42.99, -13.96)  # perímetro pequeno
MARGIN = area_check.TRAIN_MARGIN_DEG


@pytest.fixture()
def db(monkeypatch):
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(engine, tables=[AreaCacheBlock.__table__, AreaCacheUse.__table__])
    factory = sessionmaker(bind=engine, autoflush=False)
    monkeypatch.setattr(ac, "SessionLocal", factory)
    monkeypatch.setattr(ac, "cache_credentials", lambda: {"client_email": "grava@x", "private_key": "k"})
    monkeypatch.setattr(ac, "_project", lambda: "proj")
    monkeypatch.setattr(ac, "_write_headers", lambda creds: {})
    return factory


def _ready(factory, tiles, year=2024, radar=True, **extra):
    with factory() as s:
        for col, row in tiles:
            s.add(AreaCacheBlock(key=ac.block_key(col, row, year, radar), col=col, row=row, year=year, version=ac.CACHE_VERSION,
                                 radar=radar, status="pronto", generation=1, asset=f"a/{col}_{row}", hits=0, **extra))
        s.commit()


def test_tiles_cover_training_window_across_borders():
    tiles = ac.tiles_for(BOUNDS, MARGIN)
    # janela -43,05..-42,96 × -14,01..-13,93 cruza a divisa de blocos nos dois eixos
    assert set(tiles) == {(-431, -141), (-431, -140), (-430, -141), (-430, -140)}
    assert ac.tile_bounds(-431, -140) == (-43.1, -14.0, -43.0, -13.9)
    assert ac.block_key(-431, -140, 2024, True) == f"{ac.CACHE_VERSION}_2024_r_-431_-140"
    assert ac._asset_name("p", "f", -431, -140, 2024, False, 2).endswith(f"/f/{ac.CACHE_VERSION}_2024_s_m431_m140_g2")


def test_lookup_needs_every_block_ready(db):
    tiles = ac.tiles_for(BOUNDS, MARGIN)
    _ready(db, tiles[:-1])
    assert ac.lookup(BOUNDS, MARGIN, 2024)["assets"] is None  # falta um bloco: segue normal
    _ready(db, tiles[-1:])
    found = ac.lookup(BOUNDS, MARGIN, 2024)
    assert found["assets"] == [f"a/{c}_{r}" for c, r in tiles] and found["radar"] is True
    with db() as s:
        assert all(b.hits == 1 for b in s.query(AreaCacheBlock))
    assert ac.lookup(BOUNDS, MARGIN, 2023)["assets"] is None  # outro ano não serve


def test_expired_current_year_and_old_recipe_are_not_used(db):
    tiles = ac.tiles_for(BOUNDS, MARGIN)
    _ready(db, tiles, year=2026, expires_at=datetime.now(timezone.utc) - timedelta(days=1))
    assert ac.lookup(BOUNDS, MARGIN, 2026)["assets"] is None
    with db() as s:
        assert {b.status for b in s.query(AreaCacheBlock)} == {"expirado"}
        s.query(AreaCacheBlock).update({"status": "pronto", "expires_at": None, "version": "v0"})
        s.commit()
    assert ac.lookup(BOUNDS, MARGIN, 2026)["assets"] is None  # receita antiga não vale


def test_only_one_claim_per_block(db):
    with db() as a, db() as b:
        assert ac._claim(a, 1, 2, 2024, True) is not None
        assert ac._claim(b, 1, 2, 2024, True) is None  # já está gerando
        assert ac._claim(b, 1, 2, 2024, False) is not None  # sem radar é outro bloco


def test_failed_block_is_retried_only_after_a_day(db):
    with db() as s:
        block = ac._claim(s, 1, 2, 2024, True)
        block.status = "falhou"
        s.commit()
        assert ac._claim(s, 1, 2, 2024, True) is None
        block.started_at = datetime.now(timezone.utc) - timedelta(days=2)
        s.commit()
        again = ac._claim(s, 1, 2, 2024, True)
        assert again is not None and again.generation == 2 and again.status == "gerando"


def test_ensure_starts_missing_blocks_and_respects_limits(db, monkeypatch):
    calls = []

    class Resp:
        def __init__(self, data):
            self.data = data

        def raise_for_status(self):
            pass

        def json(self):
            return self.data

    def post(url, headers, json, timeout):
        calls.append(json["assetExportOptions"]["earthEngineDestination"]["name"])
        return Resp({"name": f"projects/proj/operations/op{len(calls)}"})

    monkeypatch.setattr(ac.httpx, "post", post)
    monkeypatch.setattr(area_check, "cache_block_expression", lambda *a, **k: {"result": "0", "values": {}})
    out = ac.ensure(BOUNDS, MARGIN, 2024, True)
    assert out["started"] == 4 and len(calls) == 4
    assert ac.ensure(BOUNDS, MARGIN, 2024, True)["started"] == 0  # nada duplicado
    with db() as s:
        assert {b.status for b in s.query(AreaCacheBlock)} == {"gerando"}
        assert all(b.operation for b in s.query(AreaCacheBlock))
    monkeypatch.setattr(ac, "_settings", lambda: type("S", (), {"sisgeo_cache_max_gb": 0.1, "sisgeo_cache_max_eecu_h_month": 30,
                                                                  "sisgeo_cache_folder": "f"})())
    assert ac.ensure(BOUNDS, MARGIN, 2025, True) == {"started": 0, "reason": "limite de espaço do cache"}


def test_refresh_resumes_operations_after_restart(db, monkeypatch):
    with db() as s:
        block = ac._claim(s, 1, 2, 2026, True)
        block.operation, block.asset = "projects/proj/operations/op1", "projects/proj/assets/f/b"
        s.commit()

    class Resp:
        def __init__(self, data):
            self.data = data

        def raise_for_status(self):
            pass

        def json(self):
            return self.data

    answers = {"projects/proj/operations/op1": {"done": True, "metadata": {"state": "SUCCEEDED", "batchEecuUsageSeconds": 900}},
               "projects/proj/assets/f/b": {"sizeBytes": "33000000"}}
    monkeypatch.setattr(ac.httpx, "get", lambda url, headers, timeout: Resp(answers[url.split("/v1/")[-1]]))
    assert ac.refresh_pending() == 1
    with db() as s:
        b = s.query(AreaCacheBlock).one()
        assert (b.status, b.size_bytes, b.eecu_export) == ("pronto", 33_000_000, 900)
        assert b.expires_at is not None  # ano corrente expira


def test_engine_falls_back_when_block_is_unreadable(db, monkeypatch):
    tiles = ac.tiles_for(BOUNDS, MARGIN)
    _ready(db, tiles)
    seen = []

    def fetch(*args, tiles=None, radar=True, **kw):
        seen.append(tiles)
        if tiles:
            raise aa.AreaAnalysisError("Image.load: Asset 'a/x' not found.")
        return bytearray(b"ok")

    monkeypatch.setattr(area_check, "_fetch_engine", fetch)
    monkeypatch.setattr(ac, "ensure_in_background", lambda *a, **k: None)
    engine, info = area_check._fetch_engine_cached(2024, 1, 1, 0, 0, 1, BOUNDS, "mb", "b")
    assert bytes(engine) == b"ok" and info["modo"] == "reserva" and seen[0] and seen[1] is None
    with db() as s:
        assert {b.status for b in s.query(AreaCacheBlock)} == {"invalido"}


def test_engine_reads_cache_or_schedules_blocks(db, monkeypatch):
    started = []
    monkeypatch.setattr(ac, "ensure_in_background", lambda *a, **k: started.append(k["radar"]))
    monkeypatch.setattr(area_check, "_fetch_engine", lambda *a, tiles=None, radar=True, **k: bytearray(b"t" if tiles else b"n"))
    engine, info = area_check._fetch_engine_cached(2024, 1, 1, 0, 0, 1, BOUNDS, "mb", "b")
    assert bytes(engine) == b"n" and info["modo"] == "normal" and started == [True]
    _ready(db, ac.tiles_for(BOUNDS, MARGIN))
    engine, info = area_check._fetch_engine_cached(2024, 1, 1, 0, 0, 1, BOUNDS, "mb", "b")
    assert bytes(engine) == b"t" and info["modo"] == "cache" and info["blocos"] == 4


def test_block_expression_scales_features_to_int16():
    expr = area_check.cache_block_expression(2024, (-43.1, -14.0, -43.0, -13.9))
    calls = [v["functionInvocationValue"]["functionName"] for v in expr["values"].values()]
    assert "Image.toInt16" in calls and "ImageCollection.mosaic" not in calls
    engine = area_check._engine_expression(2024, BOUNDS, "mb", "b", 4, sources=frozenset(), tiles=["a/1", "a/2"])
    names = [v["functionInvocationValue"]["functionName"] for v in engine["values"].values()]
    assert "ImageCollection.reduce" not in names  # nada de composição: lê os blocos
    assert names.count("Image.load") >= 3


def test_stats_report_savings(db):
    _ready(db, [(1, 1)], eecu_export=900.0, size_bytes=33_000_000)
    for mode, eecu in (("normal", 2400.0), ("cache", 330.0), ("cache", 330.0)):
        ac.record_use(mode, eecu, 10, 4, 0, 50.0)
    out = ac.stats()
    assert out["armazenamento_gb"] == 0.033 and out["consultas"]["cache"]["consultas"] == 2
    assert out["economia_bruta_eecu_h"] == round((2 * 2400 - 660) / 3600, 3)
    assert out["economia_liquida_eecu_h"] == round((2 * 2400 - 660 - 900) / 3600, 3)


def test_startup_wiring_keeps_lifespan_and_loop_coroutine():
    """O laço do cache é uma corrotina e o lifespan segue com o @asynccontextmanager (deploy quebrou assim)."""
    import inspect
    from app import main

    loop = main._sisgeo_cache_loop()
    assert inspect.iscoroutine(loop)
    loop.close()
    assert inspect.isasyncgenfunction(inspect.unwrap(main.lifespan))
    assert not inspect.isasyncgenfunction(main.lifespan)  # decorado: devolve um gerenciador de contexto
