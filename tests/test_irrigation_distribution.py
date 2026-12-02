"""Divisão do volume do hidrômetro entre setores (web e app usam a mesma regra)."""

from types import SimpleNamespace

import pytest

from app.services import irrigation as rules


def _plot(pid, kind="aspersor", count=None, lph=None, name=None):
    return SimpleNamespace(id=pid, name=name or f"Talhão {pid}", irrigation_type=kind, sprinkler_count=count,
                           sprinkler_liters_per_hour=lph, irrigation_line_count=None, irrigation_line_length_meters=None,
                           drip_spacing_meters=None, drip_liters_per_hour=None)


def _cents(result):
    return [round(a.liters * 100) for _, a in result]


def test_automatic_is_proportional_to_flow_and_sums_exactly():
    a, b = _plot(1, count=10, lph=1000), _plot(2, count=30, lph=1000)  # 10 m³/h e 30 m³/h
    result = rules.distribute_meter([a, b], "20", rules.DIST_AUTO)
    assert [x.liters for _, x in result] == [5000.0, 15000.0]
    assert all(x.minutes == 30 for _, x in result)  # mesmo período: 20 m³ ÷ 40 m³/h


@pytest.mark.parametrize("total", ["10", "0,01", "33,33", "1234,57", "7"])
def test_automatic_rounding_never_loses_or_creates_water(total):
    plots = [_plot(1, count=3, lph=777), _plot(2, count=7, lph=333), _plot(3, count=1, lph=1001)]
    result = rules.distribute_meter(plots, total, rules.DIST_AUTO)
    expected = round(float(total.replace(",", ".")) * 1000 * 100)
    assert sum(_cents(result)) == expected


def test_automatic_needs_flow_in_every_plot():
    with pytest.raises(rules.IrrigationValidationError) as err:
        rules.distribute_meter([_plot(1, count=10, lph=1000), _plot(2, kind="none")], "10", rules.DIST_AUTO)
    assert err.value.field == "distribution"
    assert not rules.can_distribute_automatically([_plot(1, count=10, lph=1000), _plot(2, kind="none")])


def test_manual_must_match_the_total_exactly():
    a, b = _plot(1, count=10, lph=1000), _plot(2, kind="none")
    result = rules.distribute_meter([a, b], "12,5", rules.DIST_MANUAL, {1: "10000", "2": "2500"}, duration_minutes=40)
    assert [(x.liters, x.minutes) for _, x in result] == [(10000.0, 60), (2500.0, 40)]
    with pytest.raises(rules.IrrigationValidationError) as err:
        rules.distribute_meter([a, b], "12,5", rules.DIST_MANUAL, {1: "10000", 2: "2499.99"})
    assert err.value.message.endswith("(12,500 m³): faltam 0,01 L.")
    with pytest.raises(rules.IrrigationValidationError):
        rules.distribute_meter([a, b], "12,5", rules.DIST_MANUAL, {1: "12500"})


def test_single_plot_takes_the_whole_volume():
    [(plot, amount)] = rules.distribute_meter([_plot(1, count=10, lph=1000)], "5", rules.DIST_MANUAL)
    assert (plot.id, amount.liters, amount.minutes) == (1, 5000.0, 30)
