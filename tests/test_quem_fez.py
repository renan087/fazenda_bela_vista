"""Quem fez: pessoas da equipe nos registros de Operações, Adubação e Pragas."""

from __future__ import annotations

from datetime import date

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.datastructures import FormData

from app.core.timezone import app_now
from app.db.base import Base
from app.models import AgriculturalOperation, CropSeason, Farm, Organization, Plot
from app.models.pesticide import PestRound
from app.models.team import LaborEntry, TeamWorkLink, TeamWorker
from app.services.team import rates, who, workers
from app.services.team.access import TeamAccess, TeamPermissionError

OWNER = TeamAccess.full()
T = date(2026, 12, 5)


@pytest.fixture
def db():
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    event.listen(engine, "connect", lambda c, _: c.execute("PRAGMA foreign_keys=ON"))
    Base.metadata.create_all(engine)
    make = sessionmaker(bind=engine, autoflush=False)
    with make() as s:
        org = Organization(name="Org", slug="org", is_active=True)
        s.add(org)
        s.flush()
        farm = Farm(organization_id=org.id, name="Boa Vista", location="Patrocínio, MG", total_area=30)
        s.add(farm)
        s.flush()
        s.add_all([
            Plot(farm_id=farm.id, name="T3", area_hectares=10, plant_count=100),
            Plot(farm_id=farm.id, name="T4", area_hectares=30, plant_count=100),
            CropSeason(farm_id=farm.id, name="26/27", start_date=date(2026, 7, 1), end_date=date(2027, 6, 30), cultivated_area=1, status="ativa"),
        ])
        s.commit()
        yield s
    engine.dispose()


def _team(db):
    crew = workers.save_crew(db, OWNER, 1, "Turma da roçagem")
    ze = workers.save_worker(db, OWNER, 1, workers.WorkerData(name="José Aparecido", nickname="Zé", kind="fixo", farm_ids=(1,)))
    ze.monthly_salary = 3000
    ant = workers.save_worker(db, OWNER, 1, workers.WorkerData(name="Antônio Carlos", crew_id=crew.id, farm_ids=(1,)))
    mar = workers.save_worker(db, OWNER, 1, workers.WorkerData(name="Maria das Dores", crew_id=crew.id, farm_ids=(1,)))
    tiao = workers.save_worker(db, OWNER, 1, workers.WorkerData(name="Sebastião Ramos", nickname="Tião", kind="empreiteiro", farm_ids=(1,)))
    svc = workers.save_service(db, OWNER, 1, "Roçagem", "diaria")
    rates.set_rate(db, OWNER, organization_id=1, unit="diaria", amount=150.0, valid_from=date(2026, 1, 1), service_id=svc.id)
    db.commit()
    return crew, ze, ant, mar, tiao


def _ops(db, names=("T3", "T4")):
    ops = []
    for p in db.query(Plot).filter(Plot.name.in_(names)).order_by(Plot.id):
        op = AgriculturalOperation(plot_id=p.id, operation_date=T, operation_type="Roçagem", status="realizada", responsible_name="x")
        db.add(op)
        ops.append(op)
    db.flush()
    return ops


def test_picker_lists_people_and_crews_and_builds_text(db):
    crew, ze, ant, mar, tiao = _team(db)
    data = who.picker_data(db, 1, OWNER)
    assert [p["name"] for p in data["people"]][:2] == ["Antônio Carlos", "José Aparecido"]
    assert data["crews"] == [{"id": crew.id, "name": "Turma da roçagem", "members": [ant.id, mar.id]}]
    assert data["can_launch"] and not who.picker_data(db, 1, TeamAccess())["can_launch"]
    form = FormData([("qf_present", "1"), ("qf_worker", str(ze.id)), ("qf_worker", str(ant.id)), ("qf_worker", str(ze.id)),
                     ("qf_other", "  Agromáquinas  ")])
    ids, other = who.parse_form(form)
    people, text = who.resolve(db, 1, ids, other)
    assert [p.id for p in people] == [ze.id, ant.id]
    assert text == "Zé, Antônio Carlos, Agromáquinas"
    with pytest.raises(ValueError):
        who.resolve(db, 1, [999], "")


def test_links_replace_and_list(db):
    _, ze, ant, _, _ = _team(db)
    op = _ops(db, ("T3",))[0]
    who.set_links(db, 1, "operacao", [op.id], [ze.id, ant.id])
    who.set_links(db, 1, "operacao", [op.id], [ant.id])
    assert [w.id for w in who.links_map(db, "operacao", [op.id])[op.id]] == [ant.id]
    assert who.badge([ant])["people"][0]["ini"] == "AC"
    assert who.save_from_form(db, 1, "operacao", [op.id], FormData([])) is None  # sem o campo, não mexe
    assert who.link_ids(db, "operacao", op.id) == [ant.id]


def test_launch_day_splits_by_area_and_skips_contractor(db):
    _, ze, ant, mar, tiao = _team(db)
    ops = _ops(db)
    count, notes = who.launch_day(db, OWNER, 1, 1, T, ops, [ze, ant, mar, tiao], {mar.id}, user_id=None)
    db.commit()
    assert count == 3
    assert notes == ["Tião entra pela medição da empreita"]
    rows = {e.worker_id: e for e in db.query(LaborEntry).all()}
    assert rows[ant.id].kind == "diaria" and float(rows[ant.id].amount) == 150.0
    assert rows[mar.id].kind == "meia" and float(rows[mar.id].quantity) == 0.5 and float(rows[mar.id].amount) == 75.0
    assert rows[ze.id].kind == "fixo"
    assert all(e.agricultural_operation_id == ops[0].id for e in rows.values())
    split = sorted(float(a.amount) for a in rows[ant.id].allocations)
    assert split == [37.5, 112.5]  # 10 ha e 30 ha
    # mesma pessoa no mesmo dia de novo: recusa (nada é lançado duas vezes)
    with pytest.raises(ValueError):
        who.launch_day(db, OWNER, 1, 1, T, ops, [ant], set())
    with pytest.raises(TeamPermissionError):
        who.launch_day(db, TeamAccess(view=True), 1, 1, T, ops, [ant], set())


def test_legacy_groups_suggest_and_link_without_days(db):
    crew, ze, ant, mar, tiao = _team(db)
    plot = db.query(Plot).first()
    for name in ("Zé", "Zé", "Turma da roçagem", "Agromáquinas", "Tião empreiteiro"):
        db.add(AgriculturalOperation(plot_id=plot.id, operation_date=T, operation_type="Roçagem", status="realizada", responsible_name=name))
    db.add(PestRound(farm_id=1, round_date=T, responsible_name="zé", plot_ids=str(plot.id), pest_keys="ferrugem"))
    db.commit()
    data = who.legacy_groups(db, 1, 1)
    groups = {g["text"].lower(): g for g in data["groups"]}
    assert data["records"] == 6
    assert groups["zé"]["count"] == 3 and "Rondas de pragas" in groups["zé"]["where"]
    assert groups["zé"]["suggest"] == str(ze.id)
    assert groups["turma da roçagem"]["suggest"] == f"c{crew.id}"
    assert groups["tião empreiteiro"]["suggest"] == str(tiao.id)
    assert groups["agromáquinas"]["suggest"] == ""
    linked = who.link_legacy(db, 1, 1, {"ze": str(ze.id), "turma da rocagem": f"c{crew.id}"})
    db.commit()
    assert linked == 4
    assert db.query(LaborEntry).count() == 0  # não lança dias
    assert db.query(TeamWorkLink).filter_by(legacy=True).count() == 5  # 3 do Zé + turma com 2 pessoas
    assert who.legacy_count(db, 1) == 2
    with pytest.raises(ValueError):
        who.link_legacy(db, 1, 1, {"agromaquinas": "999"})


# ---------------------------------------------------------------- pela rota
from tests.test_coffee_sales import env  # noqa: E402,F401
from tests.test_fertilization_redesign import _post  # noqa: E402


def test_operation_route_saves_who_and_launches_day(env, monkeypatch):
    org_id = env.db.get(Farm, env.scope["active_farm_id"]).organization_id
    env.user.organization_id = org_id
    plot = env.db.query(Plot).filter(Plot.farm_id == env.scope["active_farm_id"]).first()
    a = TeamWorker(organization_id=org_id, name="Antônio Carlos", kind="diarista", created_at=app_now())
    b = TeamWorker(organization_id=org_id, name="Pedro Lima", nickname="Pedrinho", kind="diarista", created_at=app_now())
    env.db.add_all([a, b])
    env.db.commit()
    monkeypatch.setattr(env.routes, "permission_codes_for_user", lambda db, user: {"page.team", "write.team", "pg.equipe", "pg.equipe.edit"})
    monkeypatch.setattr(env.routes, "_TeamAccess", type("A", (), {"from_codes": staticmethod(lambda codes: OWNER)}))
    _post(env, env.routes.create_agricultural_operation_action, [
        ("plot_id", str(plot.id)), ("operation_type", "rocagem"), ("operation_date", "2026-12-05"), ("status", "realizada"),
        ("responsible_name", "ignorado"), ("qf_present", "1"), ("qf_worker", str(a.id)), ("qf_worker", str(b.id)),
        ("qf_other", ""), ("qf_launch", "1"), ("qf_half", str(b.id)), ("next_url", "/pragas/tratos"),
    ], path="/operacoes")
    op = env.db.query(AgriculturalOperation).order_by(AgriculturalOperation.id.desc()).first()
    assert op.responsible_name == "Antônio Carlos, Pedrinho"
    assert who.link_ids(env.db, "operacao", op.id) == [a.id, b.id]
    entries = env.db.query(LaborEntry).filter_by(agricultural_operation_id=op.id).all()
    assert sorted(e.kind for e in entries) == ["diaria", "meia"]
    assert "Equipe e diárias" in str(env.request("/pragas").session.get("flash") or "")

    page = env.routes.agricultural_operations_page(env.request("/pragas/tratos"), aba="tratos", quem=b.id, db=env.db, user=env.user, csrf_token="x").body.decode()
    assert 'id="qf-data"' in page and 'data-quem-fez="operacao"' in page
    assert "Antônio Carlos, Pedrinho" in page and '<option value="%d" selected>Pedro Lima</option>' % b.id in page
