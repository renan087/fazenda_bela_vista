"""Fotos tiradas no app e mostradas no SiSFarm Web (só consulta). Os arquivos ficam no R2 (``media_storage``)."""

from __future__ import annotations

from sqlalchemy import and_, or_

from app.core.timezone import as_app_timezone
from app.models import EquipmentAsset, EquipmentMaintenance, HarvestRecord, MediaObject, PestIncident, Plot, RainfallRecord, User
from app.services.media_storage import IMAGE_TYPES


def record_refs(db, kind: str, record_id: int) -> tuple[int, list[tuple]] | None:
    """(fazenda, [(entidade, uuid), ...]) do registro aberto na tela; ``None`` se não existir."""
    if kind == "maintenance":
        row = (db.query(EquipmentAsset.farm_id, EquipmentMaintenance.uuid)
               .join(EquipmentMaintenance, EquipmentMaintenance.asset_id == EquipmentAsset.id)
               .filter(EquipmentMaintenance.id == record_id).first())
    elif kind == "harvest":
        row = (db.query(Plot.farm_id, HarvestRecord.uuid).join(HarvestRecord, HarvestRecord.plot_id == Plot.id)
               .filter(HarvestRecord.id == record_id).first())
    elif kind == "rainfall":
        row = db.query(RainfallRecord.farm_id, RainfallRecord.uuid).filter(RainfallRecord.id == record_id).first()
    else:  # foco de praga: as fotos estão nas vistorias dele
        incident = db.get(PestIncident, record_id)
        if incident is None:
            return None
        return incident.farm_id, [("pest_incident", incident.uuid), *(("pest_observation", i.uuid) for i in incident.inspections)]
    return (row[0], [(kind, row[1])]) if row else None


def list_photos(db, organization_id: int, refs: list[tuple]) -> list[MediaObject]:
    return (db.query(MediaObject)
            .filter(MediaObject.organization_id == organization_id, MediaObject.status == "ready",
                    MediaObject.content_type.in_(list(IMAGE_TYPES)),
                    or_(*[and_(MediaObject.entity == entity, MediaObject.record_uuid == record_uuid) for entity, record_uuid in refs]))
            .order_by(MediaObject.created_at, MediaObject.id).all())


def to_json(db, rows: list[MediaObject], base_url: str) -> list[dict]:
    names = dict(db.query(User.id, User.name).filter(User.id.in_({m.uploaded_by_user_id for m in rows if m.uploaded_by_user_id})).all()) if rows else {}
    return [{"id": str(m.id), "url": f"{base_url}/{m.id}", "by": names.get(m.uploaded_by_user_id) or "Equipe",
             "at": as_app_timezone(m.created_at).strftime("%d/%m/%Y às %Hh%M")} for m in rows]
