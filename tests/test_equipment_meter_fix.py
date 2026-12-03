"""Ficha da máquina: leituras avulsas no histórico, com correção e exclusão."""

import json
from datetime import timedelta

import pytest

from app.models.audit_log import AuditLog
from app.models.equipment_meter_reading import EquipmentMeterReading
from app.services import inputs_hub as ih
from tests.test_equipment_portfolio import _run, mb  # noqa: F401
from tests.test_inputs_hub import env, hub  # noqa: F401


@pytest.fixture
def wrong(mb):  # noqa: F811
    env, x, farm, _ = mb  # noqa: F811
    today = env.routes.today_in_app_timezone()
    good = ih.register_meter_reading(env.db, x["trator"], 1200, today - timedelta(days=10), user_id=env.user.id)
    bad = ih.register_meter_reading(env.db, x["trator"], 5210, today, user_id=env.user.id)
    return env, x["trator"], good, bad


def _post(env, asset_id, row_id, action, **form):  # noqa: F811
    req = env.request(f"/insumos/patrimonio/{asset_id}/leituras/{row_id}/{action}", form=list(form.items()))
    req.headers, req.client, req.method = {}, None, "POST"
    fn = env.routes.correct_equipment_meter_reading_action if action == "editar" else env.routes.delete_equipment_meter_reading_action
    return _run(fn(asset_id, row_id, req, db=env.db, user=env.user))


def test_sheet_lists_readings_with_the_impact_data(wrong):
    env, trator, good, bad = wrong  # noqa: F811
    sheet = env.routes._asset_sheet(env.db, env.routes._repository(env.db), trator, env.scope, env.routes.today_in_app_timezone())
    assert [t["id"] for t in sheet["timeline"] if t["kind"] == "meter"] == [bad.id, good.id]
    row = sheet["meter_fix"]["readings"][bad.id]
    assert (row["reading"], row["rest"], row["low"], row["high"]) == (5210, 1200, 1200, None)
    assert sheet["meter_fix"]["plans"] == [{"name": "Revisão de 250 h", "due": 1250.0}]
    json.dumps(sheet["meter_fix"])  # vai para a página como JSON


def test_correct_reading_updates_the_meter_and_keeps_the_reason(wrong):
    env, trator, good, bad = wrong  # noqa: F811
    assert ih.current_meters(env.db, [trator])[trator.id] == 5210
    _post(env, trator.id, bad.id, "editar", reading="1.240,50", reason="Número trocado")
    assert env.session["flash"]["kind"] == "success", env.session["flash"]
    assert ih.current_meters(env.db, [trator])[trator.id] == 1240.5
    event = env.db.query(AuditLog).filter_by(event_type="equipment.meter_reading.corrected").one()
    data = json.loads(event.metadata_json)
    assert (data["de"], data["para"], data["motivo"]) == (5210, 1240.5, "Número trocado")


@pytest.mark.parametrize("value,message", [("1.100,00", "menor que a leitura anterior"), ("5.210,00", "igual ao que já estava"),
                                           ("", "Informe o valor certo"), ("abc", "use só números")])
def test_wrong_correction_changes_nothing(wrong, value, message):
    env, trator, good, bad = wrong  # noqa: F811
    _post(env, trator.id, bad.id, "editar", reading=value)
    assert message in env.session["flash"]["message"]
    env.db.expire_all()
    assert float(env.db.get(EquipmentMeterReading, bad.id).reading) == 5210


def test_old_reading_cannot_pass_a_later_one(wrong):
    env, trator, good, bad = wrong  # noqa: F811
    _post(env, trator.id, good.id, "editar", reading="6.000,00")
    assert "maior que uma leitura feita depois" in env.session["flash"]["message"]


def test_delete_reading_goes_back_to_the_previous_meter(wrong):
    env, trator, good, bad = wrong  # noqa: F811
    _post(env, trator.id, bad.id, "excluir")
    assert env.db.query(EquipmentMeterReading).count() == 1
    assert ih.current_meters(env.db, [trator])[trator.id] == 1200
    _post(env, trator.id, bad.id, "excluir")
    assert "não existe mais" in env.session["flash"]["message"]


def test_reading_of_another_machine_is_not_touched(wrong, mb):  # noqa: F811
    env, trator, good, bad = wrong  # noqa: F811
    _post(env, mb[1]["galpao"].id, bad.id, "excluir")
    assert env.db.query(EquipmentMeterReading).count() == 2


def test_permissions_of_the_new_paths():
    from app.core.path_access import required_permissions_for_web_path as needed

    assert needed("/insumos/patrimonio/1/leituras/2/editar", "POST") == ("page.assets", "write.assets")
    assert "data.delete" in needed("/insumos/patrimonio/1/leituras/2/excluir", "POST")
    assert needed("/pragas/1/fotos/abc") == ("page.pests",)
    assert needed("/insumos/patrimonio/manutencoes/1/fotos") == ("page.assets",)
    assert needed("/producao/lotes/1/fotos") == ("page.production",)
    assert needed("/pluviometria/1/fotos") == ("page.rainfall",)
