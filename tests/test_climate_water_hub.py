from datetime import date, timedelta
from types import SimpleNamespace

from app.models import IrrigationRecord, RainfallRecord
from app.models.farm_rain_settings import FarmRainSettings
from app.services.climate_water_hub import (
    build_history,
    build_plot_rows,
    farm_daily_rain,
    fmt_br,
    resolve_period,
    water_status,
)
from tests.test_coffee_sales import env  # noqa: F401
from tests.test_fertilization_redesign import _post, _seed_stock_and_drip_plot


def _rain(day, mm, plot_id=None):
    return SimpleNamespace(rainfall_date=day, millimeters=mm, plot_id=plot_id)


def test_period_presets_and_custom():
    today = date(2026, 11, 30)
    assert resolve_period(None, None, None, today)["start"] == date(2026, 11, 1)  # últimos 30 dias
    assert resolve_period("mesant", None, None, today)["start"] == date(2026, 10, 1)
    assert resolve_period("mesant", None, None, today)["end"] == date(2026, 10, 31)
    assert resolve_period("safra", None, None, today)["start"] == date(2026, 7, 1)
    assert resolve_period("tudo", None, None, today)["start"] is None
    custom = resolve_period("custom", "2026-11-20", "2026-11-05", today)
    assert custom["key"] == "custom" and custom["start"] == date(2026, 11, 5) and custom["label"] == "05/11 a 20/11"


def test_water_status_and_farm_daily_rain_does_not_double_count():
    assert water_status(50, 52.5, True)["label"] == "Em dia"
    assert water_status(40, 52.5, True)["label"] == "Atenção"
    assert water_status(10, 52.5, True)["label"] == "Precisa de água"
    assert water_status(10, 52.5, False)["label"] == "Depende da chuva"
    d = date(2026, 11, 10)
    # mesma chuva lançada talhão a talhão conta uma vez; registro geral prevalece
    daily = farm_daily_rain([_rain(d, 18, 1), _rain(d, 18, 2), _rain(d + timedelta(days=1), 10), _rain(d + timedelta(days=1), 12, 1)])
    assert daily[d] == 18 and daily[d + timedelta(days=1)] == 10
    assert fmt_br(1234.5) == "1.234,5"


def test_plot_balance_and_history_dry_spell():
    today = date(2026, 11, 30)
    plot = SimpleNamespace(id=1, name="Talhão 1", area_hectares=5, irrigation_type="gotejo", group_name="Setor Alto",
                           irrigation_line_count=20, irrigation_line_length_meters=100, drip_spacing_meters=0.5,
                           drip_liters_per_hour=2.0, sprinkler_count=None, sprinkler_liters_per_hour=None, variety=None)
    irrigations = [SimpleNamespace(plot_id=1, irrigation_date=today, volume_liters=50000, origin="manual")]
    rows = build_plot_rows(plots=[plot], rainfalls=[_rain(today - timedelta(days=2), 20)], irrigations=irrigations, today=today, need_day=3.5)
    row = rows[0]
    assert row["rain"] == 20 and row["irr"] == 1.0 and row["total"] == 21.0 and row["need"] == 52.5
    assert row["status"]["label"] == "Precisa de água" and row["flow_lph"] == 8000.0
    assert len(row["series"]) == 15
    daily = {date(2026, 10, 1): 20.0, date(2026, 10, 20): 15.0}
    history = build_history(daily=daily, today=today, rainy_day_mm=1, since_year=None)
    assert history["veranicos"][0]["days"] >= 10
    assert history["safras"][2]["total"] == 35.0


def test_pages_render_and_rain_for_many_plots_and_irrigation_by_meter(env):
    plot_a, plot_b, _, _ = _seed_stock_and_drip_plot(env)
    r = env.routes
    farm_id = env.scope["active_farm_id"]
    today = r.today_in_app_timezone()
    env.db.add(RainfallRecord(farm_id=farm_id, rainfall_date=today - timedelta(days=3), millimeters=42, source="Pluviômetro"))
    env.db.add(IrrigationRecord(plot_id=plot_a.id, irrigation_date=today, volume_liters=16000, duration_minutes=120, origin="fertilizacao"))
    env.db.commit()

    # Chuva em dois talhões de uma vez: um registro por talhão e volta com a confirmação
    resp = r.create_rainfall_action(
        env.request("/pluviometria"), csrf_token="x", rainfall_date=today.isoformat(), millimeters="12,50",
        plot_id=None, plot_ids=[str(plot_a.id), str(plot_b.id)], source="Pluviômetro", notes="", redirect_to="/clima-agua",
        db=env.db, user=env.user,
    )
    assert resp.status_code == 303 and resp.headers["location"] == "/clima-agua?feito=chuva"
    created = env.db.query(RainfallRecord).filter(RainfallRecord.rainfall_date == today).all()
    assert sorted(x.plot_id for x in created) == sorted([plot_a.id, plot_b.id]) and all(float(x.millimeters) == 12.5 for x in created)

    # Irrigação pelo hidrômetro: 8 m³ no talhão com gotejo (vazão 8.000 L/h → 60 min)
    resp = _post(env, r.create_irrigation_action, [
        ("plot_id", str(plot_a.id)), ("irrigation_date", today.isoformat()), ("mode", "volume"),
        ("volume_m3", "8.00"), ("redirect_to", "/irrigacao"),
    ], path="/irrigacao")
    assert resp.headers["location"] == "/irrigacao?feito=irrigacao"
    rec = env.db.query(IrrigationRecord).order_by(IrrigationRecord.id.desc()).first()
    assert float(rec.volume_liters) == 8000 and rec.duration_minutes == 60

    # Preferências: consumo do café com vírgula
    r.save_rain_settings_action(
        env.request("/pluviometria"), csrf_token="x", heavy_rain_mm="35", rainy_day_mm="1,5", alert_registered="1",
        alert_forecast=None, notify_dashboard="1", notify_bell=None, average_since_year="", crop_water_mm_day="4,0",
        redirect_to="/clima-agua", db=env.db, user=env.user,
    )
    row = env.db.query(FarmRainSettings).filter(FarmRainSettings.farm_id == farm_id).first()
    assert float(row.crop_water_mm_day) == 4.0 and float(row.rainy_day_mm) == 1.5 and float(row.heavy_rain_mm) == 35

    painel = r.climate_water_overview_page(env.request("/clima-agua"), db=env.db, user=env.user, csrf_token="x").body.decode()
    assert "Quanta água cada talhão recebeu" in painel and plot_a.name in painel and "4,0 mm por dia" in painel
    assert 'id="cw-data"' in painel and "Fertirrigação já entrou como irrigação" in painel

    chuva = r.rainfall_page(env.request("/pluviometria?periodo=7&local=fazenda"), db=env.db, user=env.user, csrf_token="x").body.decode()
    assert "Leituras de chuva" in chuva and "Últimos 7 dias" in chuva and "Fazenda inteira" in chuva
    assert "1 leitura" in chuva

    irr = r.irrigation_page(env.request("/irrigacao?origem=fert"), db=env.db, user=env.user, csrf_token="x").body.decode()
    assert "Turnos de irrigação" in irr and "1 turno" in irr and "Limpar filtros" in irr

    hist = r.climate_water_history_page(env.request("/clima-agua/historico"), db=env.db, user=env.user, csrf_token="x").body.decode()
    assert "Chuva por mês em cada safra" in hist and "Veranicos na época das chuvas" in hist


def test_rain_validation_rejects_zero(env):
    r = env.routes
    before = env.db.query(RainfallRecord).count()
    resp = r.create_rainfall_action(
        env.request("/pluviometria"), csrf_token="x", rainfall_date=r.today_in_app_timezone().isoformat(), millimeters="0",
        plot_id=None, plot_ids=None, source=None, notes=None, redirect_to="/pluviometria", db=env.db, user=env.user,
    )
    assert resp.status_code == 303 and "feito" not in resp.headers["location"]
    assert env.db.query(RainfallRecord).count() == before



def test_meter_with_many_plots_splits_the_total_instead_of_copying(env):
    """Hidrômetro com vários talhões: o total é dividido (automática pela vazão ou manual) e a soma fecha."""
    plot_a, plot_b, _, _ = _seed_stock_and_drip_plot(env)  # A: 8.000 L/h; B: sequeiro (sem vazão)
    r = env.routes
    today = r.today_in_app_timezone().isoformat()
    base = [("plot_id", str(plot_a.id)), ("plot_id", str(plot_b.id)), ("irrigation_date", today), ("mode", "volume"),
            ("volume_m3", "10.00"), ("redirect_to", "/irrigacao")]
    count = env.db.query(IrrigationRecord).count

    before = count()
    _post(env, r.create_irrigation_action, base + [("distribution", "auto")], path="/irrigacao")
    assert count() == before  # B sem vazão: automática não dá; nada é gravado

    _post(env, r.create_irrigation_action, base + [("distribution", "manual"), (f"plot_liters_{plot_a.id}", "6000.00"),
                                                   (f"plot_liters_{plot_b.id}", "3999.99")], path="/irrigacao")
    assert count() == before  # soma não fecha (faltam 0,01 L)

    resp = _post(env, r.create_irrigation_action, base + [("distribution", "manual"), (f"plot_liters_{plot_a.id}", "6000.00"),
                                                          (f"plot_liters_{plot_b.id}", "4000.00")], path="/irrigacao")
    assert resp.headers["location"] == "/irrigacao?feito=irrigacao"
    rows = env.db.query(IrrigationRecord).order_by(IrrigationRecord.id.desc()).limit(2).all()
    assert sorted(float(x.volume_liters) for x in rows) == [4000.0, 6000.0]

    plot_b.irrigation_type, plot_b.sprinkler_count, plot_b.sprinkler_liters_per_hour = "aspersor", 2, 1000  # 2.000 L/h
    env.db.commit()
    _post(env, r.create_irrigation_action, base + [("distribution", "auto")], path="/irrigacao")
    rows = env.db.query(IrrigationRecord).order_by(IrrigationRecord.id.desc()).limit(2).all()
    assert {x.plot_id: float(x.volume_liters) for x in rows} == {plot_a.id: 8000.0, plot_b.id: 2000.0}
    assert all(x.duration_minutes == 60 for x in rows)  # mesmo período: 10 m³ ÷ 10 m³/h
