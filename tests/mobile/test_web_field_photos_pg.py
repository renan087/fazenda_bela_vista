"""Fotos do app no SiSFarm Web: lista e abertura em cada módulo, só da própria fazenda (PostgreSQL real)."""

from __future__ import annotations

import json
import uuid
from datetime import date
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from app.models import EquipmentAsset, EquipmentMaintenance, Farm, HarvestRecord, MediaObject, PestIncident, PestInspection, RainfallRecord
from app.web import routes
from tests.mobile.test_mobile_media_pg import r2  # noqa: F401

DAY = date(2026, 12, 1)


def _endpoint(name):
    return next(r.endpoint for r in routes.router.routes if getattr(r, "name", "") == name)


def _photo(world, entity, record_uuid, **extra):
    data = {"id": uuid.uuid4(), "organization_id": world.ids["org1"], "farm_id": world.ids["f1"], "uploaded_by_user_id": world.ids["u1"],
            "entity": entity, "record_uuid": record_uuid, "object_key": f"org/{uuid.uuid4()}.jpg", "content_type": "image/jpeg",
            "size_bytes": 10, "sha256": "0" * 64, "status": "ready", **extra}
    return MediaObject(**data)


@pytest.fixture
def records(world):
    f1, p1 = world.ids["f1"], world.ids["p1"]
    with world.session() as db:
        asset = EquipmentAsset(farm_id=f1, name="Trator", category="Máquina", status="ativo")
        db.add(asset)
        db.flush()
        rows = {
            "maintenance": EquipmentMaintenance(asset_id=asset.id, maintenance_date=DAY, maintenance_type="corretiva", description="Vazamento", status="agendada"),
            "harvest": HarvestRecord(plot_id=p1, harvest_date=DAY, lot_code="2026-L001", sacks_produced=1, productivity_per_hectare=1),
            "rainfall": RainfallRecord(farm_id=f1, rainfall_date=DAY, millimeters=18),
            "pest": PestIncident(farm_id=f1, plot_id=p1, occurrence_date=DAY, category="Praga", name="Bicho-mineiro", severity=2, status="monitorando"),
        }
        db.add_all(rows.values())
        db.flush()
        inspection = PestInspection(incident_id=rows["pest"].id, inspection_date=DAY)
        db.add(inspection)
        db.flush()
        for kind, row in rows.items():
            db.add(_photo(world, "pest_observation", inspection.uuid) if kind == "pest" else _photo(world, kind, row.uuid))
        db.add(_photo(world, "rainfall", rows["rainfall"].uuid, status="pending"))  # ainda não chegou
        db.add(_photo(world, "rainfall", rows["rainfall"].uuid, organization_id=world.ids["org2"]))  # de outra organização
        db.commit()
        return {kind: row.id for kind, row in rows.items()}


def _as(world, monkeypatch, org, farm):
    def scope(*a, **k):
        with world.session() as db:
            return {"active_organization_id": world.ids[org], "active_farm_id": world.ids[farm], "context_farms": [db.get(Farm, world.ids[farm])]}

    monkeypatch.setattr(routes, "_global_scope_context", scope)


@pytest.mark.parametrize("kind", ["maintenance", "harvest", "rainfall", "pest"])
def test_each_screen_lists_and_opens_its_photos(world, records, r2, monkeypatch, kind):  # noqa: F811
    _as(world, monkeypatch, "org1", "f1")
    with world.session() as db:
        args = {"request": SimpleNamespace(), "db": db, "user": SimpleNamespace(id=world.ids["u1"])}
        photos = json.loads(_endpoint(f"field_photos_{kind}")(records[kind], **args).body)["photos"]
        assert len(photos) == 1 and photos[0]["by"] == "Ana" and " às " in photos[0]["at"]
        assert photos[0]["url"].endswith(f"/{records[kind]}/fotos/{photos[0]['id']}")
        opened = _endpoint(f"field_photo_{kind}")(records[kind], uuid.UUID(photos[0]["id"]), **args)
        assert opened.status_code == 302 and opened.headers["location"].startswith("https://r2.example.test/")
        with pytest.raises(HTTPException) as missing:
            _endpoint(f"field_photo_{kind}")(records[kind], uuid.uuid4(), **args)
        assert missing.value.status_code == 404


@pytest.mark.parametrize("org,farm", [("org2", "f2"), ("org1", "f1b")])
def test_other_organization_or_farm_gets_nothing(world, records, monkeypatch, org, farm):
    _as(world, monkeypatch, org, farm)
    with world.session() as db:
        for kind, record_id in records.items():
            with pytest.raises(HTTPException) as denied:
                _endpoint(f"field_photos_{kind}")(record_id, request=SimpleNamespace(), db=db, user=SimpleNamespace(id=1))
            assert denied.value.status_code == 404


def test_storage_off_answers_clearly(world, records, monkeypatch):
    from app.core.config import get_settings

    monkeypatch.setattr(get_settings(), "r2_bucket_name", None)
    _as(world, monkeypatch, "org1", "f1")
    with world.session() as db:
        args = {"request": SimpleNamespace(), "db": db, "user": SimpleNamespace(id=1)}
        photo = json.loads(_endpoint("field_photos_rainfall")(records["rainfall"], **args).body)["photos"][0]
        with pytest.raises(HTTPException) as off:
            _endpoint("field_photo_rainfall")(records["rainfall"], uuid.UUID(photo["id"]), **args)
        assert off.value.status_code == 503
