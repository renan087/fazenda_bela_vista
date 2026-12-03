"""Pragas no app em PostgreSQL real: rondas, observações (regras do web), focos e sincronização."""

from __future__ import annotations

import uuid
from datetime import date, timedelta

from sqlalchemy import text

from app.core.timezone import today_in_app_timezone
from app.core import permissions_catalog as perms
from app.models import PestIncident, PestInspection, PestRound, Plot
from tests.mobile.conftest import auth, login

TODAY = today_in_app_timezone().isoformat()


def _push(client, s, ops):
    r = client.post("/api/m1/sync/push", json={"ops": ops}, headers=auth(s))
    assert r.status_code == 200, r.text
    return r.json()["results"]


def _op(entity, payload, action="create", record=None, base_version=None):
    return {"op_id": str(uuid.uuid4()), "entity": entity, "action": action, "record_uuid": str(record or uuid.uuid4()),
            "base_version": base_version, "payload": payload}


def _obs(world, plot, key="ferrugem", **extra):
    return _op("pest_observation", {"farm_id": world.ids["f1"], "plot_id": plot, "pest_key": key, "observed_on": TODAY, **extra})


def _pull_all(client, s, cursor):
    items = []
    while True:
        body = client.get("/api/m1/sync/pull", params={"cursor": cursor, "limit": 3}, headers=auth(s)).json()
        items += body["items"]
        cursor = body["cursor"]
        if not body["has_more"]:
            return items, cursor, body


def _second_plot(world):
    with world.session() as db:
        plot = Plot(farm_id=world.ids["f1"], name="Talhão 9", area_hectares=4, plant_count=100)
        db.add(plot)
        db.commit()
        return plot.id


def test_round_creates_foci_and_counts_like_the_web(client, world):
    s = login(client)
    p1, p9 = world.ids["p1"], _second_plot(world)
    with world.session() as db:  # foco em observação já existente no Talhão 1
        db.add(PestIncident(plot_id=p1, occurrence_date=date.today() - timedelta(days=10), category="Praga",
                            name="Bicho-mineiro", severity=2, status="monitoramento", control_threshold_pct=30))
        db.commit()
    round_uuid = uuid.uuid4()
    ops = [_op("pest_round", {"farm_id": world.ids["f1"], "round_date": TODAY, "plot_ids": [p1, p9],
                              "pest_keys": ["bicho_mineiro", "ferrugem"], "status": "em_andamento"}, record=round_uuid)]
    ops += [
        _obs(world, p1, "bicho_mineiro", level=3, round_uuid=str(round_uuid)),   # piorou: observação → precisa controle
        _obs(world, p1, "ferrugem", level=0, round_uuid=str(round_uuid)),        # ausente, sem foco: nada
        _obs(world, p9, "ferrugem", level=2, round_uuid=str(round_uuid), location="Reboleira"),  # foco novo
    ]
    results = _push(client, s, ops)
    assert [r["status"] for r in results] == ["applied"] * 4
    assert results[1]["worsened"] is True and results[2]["absent"] is True and results[3]["created"] is True
    assert _push(client, s, [_op("pest_round", {"farm_id": world.ids["f1"], "round_date": TODAY, "plot_ids": [p1, p9],
                                                "pest_keys": ["bicho_mineiro", "ferrugem"], "status": "concluida"},
                                 action="update", record=round_uuid, base_version=3)])[0]["status"] == "applied"
    with world.session() as db:
        rnd = db.query(PestRound).filter_by(uuid=round_uuid).one()
        assert (rnd.status, rnd.new_count, rnd.reinspect_count, rnd.worse_count) == ("concluida", 1, 1, 1)
        assert rnd.completed_at is not None
        mineiro = db.query(PestIncident).filter_by(plot_id=p1).one()
        assert mineiro.status == "ativa" and mineiro.farm_id == world.ids["f1"]  # farm_id veio do gatilho
        ferrugem = db.query(PestIncident).filter_by(plot_id=p9).one()
        assert (ferrugem.status, ferrugem.location_in_plot) == ("monitoramento", "Reboleira")
        assert ferrugem.reinspection_date == today_in_app_timezone() + timedelta(days=15)
        assert db.query(PestInspection).filter_by(uuid=uuid.UUID(ops[3]["record_uuid"])).one().kind == "ronda"


def test_observation_is_idempotent_even_with_new_op_id(client, world):
    s = login(client)
    obs = _obs(world, world.ids["p1"], level=2)
    assert _push(client, s, [obs])[0]["created"] is True
    assert _push(client, s, [obs])[0]["replayed"] is True
    again = {**obs, "op_id": str(uuid.uuid4())}  # mesma observação reenviada com outro op_id
    assert _push(client, s, [again])[0]["duplicate"] is True
    with world.session() as db:
        assert db.query(PestIncident).count() == 1 and db.query(PestInspection).count() == 1


def test_counts_follow_reinspection_rules(client, world):
    s = login(client)
    p1 = world.ids["p1"]
    created = _push(client, s, [_obs(world, p1, sampled_count=100, affected_count=12)])[0]  # 12% > 5% da ferrugem
    assert created["created"] is True and created["incident_status"] == "ativa"
    keep = _push(client, s, [_obs(world, p1, sampled_count=100, affected_count=4)])[0]  # 4% ≤ 5%: manter
    assert keep["incident_status"] == "monitoramento"
    done = _push(client, s, [_obs(world, p1, sampled_count=100, affected_count=1, decision="encerrar")])[0]
    assert done["incident_status"] == "controlada"
    absent = _push(client, s, [_obs(world, p1, "broca", sampled_count=50, affected_count=0)])[0]
    assert absent["absent"] is True
    with world.session() as db:
        inc = db.query(PestIncident).one()
        assert [i.kind for i in sorted(inc.inspections, key=lambda x: x.id)] == ["registro", "reinspecao", "reinspecao"]


def test_invalid_observations_are_rejected(client, world):
    s = login(client)
    bad = _push(client, s, [
        _obs(world, world.ids["p1"], level=7),
        _obs(world, world.ids["p1"], sampled_count=10, affected_count=11),
        _obs(world, world.ids["p1"], "nao_existe", level=1),
        _op("pest_observation", {"farm_id": world.ids["f1"], "plot_id": world.ids["p2"], "pest_key": "ferrugem", "level": 1}),
        _op("pest_observation", {"farm_id": world.ids["f2"], "plot_id": world.ids["p2"], "pest_key": "ferrugem", "level": 1}),
        _op("pest_incident", {"farm_id": world.ids["f1"]}),  # foco não se altera direto pelo app
    ])
    assert [r["status"] for r in bad] == ["rejected"] * 6
    assert bad[5]["code"] == "unsupported"


def test_foci_and_web_changes_reach_the_app_and_stay_isolated(client, world):
    s1 = login(client)
    s2 = login(client, "bia@dois.test", "aparelho-teste-0002")
    cursor1 = client.get("/api/m1/sync/watermark", headers=auth(s1)).json()["cursor"]
    cursor2 = client.get("/api/m1/sync/watermark", headers=auth(s2)).json()["cursor"]
    _push(client, s1, [_obs(world, world.ids["p1"], level=2)])
    items, cursor1, body = _pull_all(client, s1, cursor1)
    assert "pest_incident" in body["entities"] and "pest_observation" not in body["entities"]
    [foco] = [i for i in items if i["entity"] == "pest_incident"]
    assert foco["data"]["pest_key"] == "ferrugem" and len(foco["data"]["inspections"]) == 1
    assert _pull_all(client, s2, cursor2)[0] == []  # outra organização não vê
    with world.session() as db:  # reinspeção feita pelo web
        inc = db.query(PestIncident).one()
        inc.inspections.append(PestInspection(inspection_date=date.today(), kind="reinspecao", incidence_pct=3, sampled_count=100, affected_count=3))
        db.commit()
    items, _, _ = _pull_all(client, s1, cursor1)
    [again] = [i for i in items if i["entity"] == "pest_incident"]
    assert again["version"] > foco["version"] and len(again["data"]["inspections"]) == 2


def test_round_planned_on_web_appears_and_is_concluded_in_the_app(client, world):
    s = login(client)
    with world.session() as db:
        rnd = PestRound(farm_id=world.ids["f1"], round_date=date.today(), responsible_name="Joana",
                        plot_ids=str(world.ids["p1"]), pest_keys="ferrugem,broca", status="planejada")
        db.add(rnd)
        db.commit()
        round_uuid = rnd.uuid
    snap = client.get("/api/m1/sync/snapshot", params={"entity": "pest_round"}, headers=auth(s)).json()
    [item] = snap["items"]
    assert item["data"]["pest_keys"] == ["ferrugem", "broca"] and item["data"]["status"] == "planejada"
    done = _push(client, s, [_op("pest_round", {**item["data"], "status": "concluida"}, action="update",
                                 record=round_uuid, base_version=item["version"])])[0]
    assert done["status"] == "applied"


def test_round_in_progress_can_be_discarded_even_after_sent(client, world):
    """BUG-002: a ronda sobe logo ao começar; descartar precisa funcionar no servidor, sem tocar em ocorrências."""
    # equipe de campo: escreve em pragas, mas não tem a permissão de excluir dados
    world.permissions[world.ids["u1"]] = {perms.PAGE_PESTS, perms.WRITE_PESTS}
    s = login(client)
    round_uuid = uuid.uuid4()
    payload = {"farm_id": world.ids["f1"], "round_date": TODAY, "plot_ids": [world.ids["p1"]], "pest_keys": ["ferrugem"],
               "status": "em_andamento"}
    created = _push(client, s, [_op("pest_round", payload, record=round_uuid)])[0]
    assert created["status"] == "applied"
    gone = _push(client, s, [_op("pest_round", {}, action="delete", record=round_uuid, base_version=created["version"])])[0]
    assert gone["status"] == "applied", gone
    with world.session() as db:
        assert db.query(PestRound).filter(PestRound.uuid == round_uuid).count() == 0
    # reenvio do descarte (resposta perdida) não falha
    again = _push(client, s, [_op("pest_round", {}, action="delete", record=round_uuid, base_version=created["version"])])[0]
    assert again["status"] == "applied"

    # ronda que já registrou ocorrência: não some, e a ocorrência fica intacta
    other = uuid.uuid4()
    _push(client, s, [_op("pest_round", payload, record=other), _obs(world, world.ids["p1"], "ferrugem", level=3, round_uuid=str(other))])
    with world.session() as db:
        version = db.query(PestRound).filter(PestRound.uuid == other).one().version
        incidents = db.query(PestIncident).count()
    kept = _push(client, s, [_op("pest_round", {}, action="delete", record=other, base_version=version)])[0]
    assert kept["status"] == "rejected" and "ocorrências" in kept["message"], kept
    with world.session() as db:
        assert db.query(PestRound).filter(PestRound.uuid == other).count() == 1
        assert db.query(PestIncident).count() == incidents >= 1


def test_reference_brings_pest_catalog(client, world):
    s = login(client)
    ref = client.get("/api/m1/reference", headers=auth(s)).json()
    keys = {p["key"] for p in ref["pest_catalog"]}
    assert {"ferrugem", "broca", "bicho_mineiro"} <= keys
    assert ref["pest_round_levels"] == ["Ausente", "Baixa", "Média", "Alta"]


def test_migration_0002_triggers(world):
    with world.engine.begin() as conn:
        names = set(conn.execute(text(
            "SELECT tgname FROM pg_trigger WHERE tgrelid IN ('pest_incidents'::regclass, 'pest_inspections'::regclass, "
            "'pest_rounds'::regclass) AND NOT tgisinternal")).scalars())
    assert {"pest_incidents_a_farm", "pest_inspections_touch_incident", "pest_rounds_sync_capture_insert",
            "pest_incidents_sync_block_truncate"} <= names
