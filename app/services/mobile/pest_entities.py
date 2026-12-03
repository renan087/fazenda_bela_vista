"""Pragas no app: rondas (nos dois sentidos), focos (servidor → app) e observações (app → servidor).

A observação é o que o monitor viu no setor (nível da ronda ou contagem). Ao chegar, o servidor
aplica as MESMAS regras do web (``app/services/pest_field.py``) sobre a situação atual do foco —
que pode ter mudado enquanto o celular estava offline — e guarda a inspeção com o uuid da
observação (idempotência e vínculo das fotos).
"""

from __future__ import annotations

import uuid as uuid_lib
from datetime import date
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from app.core.timezone import app_now, today_in_app_timezone
from app.models import Plot, PestIncident, PestInspection, PestRound, User
from app.services import pest_field
from app.services.mobile.entities import OpRejected
from app.services.mobile.scope import MobileScope
from app.services.pest_monitoring import LOCATIONS, PEST_CATALOG, ROUND_LEVELS, catalog_entry

ROUND_STATUSES = ("planejada", "em_andamento", "concluida")
DECISIONS = ("encerrar", "manter", "novo")


def _int(value) -> int | None:
    if value is None or isinstance(value, bool) or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _day(value, field: str) -> date:
    if not value:
        return today_in_app_timezone()
    try:
        day = date.fromisoformat(str(value))
    except ValueError:
        raise OpRejected("invalid", "Data inválida.", field) from None
    if day > today_in_app_timezone():
        raise OpRejected("invalid", "A data não pode ser no futuro.", field)
    return day


def _farm_in_scope(scope: MobileScope, payload: dict) -> int:
    farm_id = _int(payload.get("farm_id"))
    if farm_id is None or farm_id not in scope.farm_ids:
        raise OpRejected("farm_not_allowed", "Fazenda não encontrada ou sem acesso.", "farm_id")
    return farm_id


def _author(user: User) -> str:
    return (user.display_name or user.name or user.email or "")[:160]


def catalog_payload() -> dict[str, Any]:
    return {
        "pest_catalog": [{k: item[k] for k in ("key", "name", "category", "threshold", "unit", "noun", "days")} for item in PEST_CATALOG],
        "pest_locations": list(LOCATIONS),
        "pest_round_levels": list(ROUND_LEVELS),
    }


class PestRoundHandler:
    entity = "pest_round"
    module = "pests"
    model = PestRound
    pullable = True
    push_actions = ("create", "update", "delete")
    # Descartar a própria ronda em andamento não é "excluir dados": não exige a permissão de exclusão.
    delete_needs_permission = False

    def delete_blocked(self, record: PestRound) -> str | None:
        """Só some a ronda que ainda não registrou nada; ocorrências já gravadas nunca são afetadas."""
        if record.status == "concluida":
            return "Esta ronda já foi concluída. Se precisar, o escritório ajusta no SiSFarm Web."
        if record.new_count or record.reinspect_count:
            return "Esta ronda já registrou ocorrências. Conclua a ronda; o escritório pode ajustar no SiSFarm Web."
        return None

    def validate(self, db: Session, scope: MobileScope, payload: dict[str, Any]) -> dict[str, Any]:
        farm_id = _farm_in_scope(scope, payload)
        plot_ids = [pid for pid in dict.fromkeys(_int(v) for v in (payload.get("plot_ids") or [])) if pid]
        plots = {p.id for p in db.query(Plot.id).filter(Plot.id.in_(plot_ids), Plot.farm_id == farm_id)} if plot_ids else set()
        if not plot_ids or set(plot_ids) - plots:
            raise OpRejected("invalid", "Escolha ao menos um setor desta fazenda.", "plot_ids")
        keys = [k for k in dict.fromkeys(str(v) for v in (payload.get("pest_keys") or [])) if catalog_entry(k)]
        if not keys:
            raise OpRejected("invalid", "Escolha ao menos uma praga para observar.", "pest_keys")
        status = str(payload.get("status") or "em_andamento")
        if status not in ROUND_STATUSES:
            raise OpRejected("invalid", "Situação da ronda inválida.", "status")
        return {
            "farm_id": farm_id,
            "round_date": _day(payload.get("round_date"), "round_date"),
            "plot_ids": ",".join(str(p) for p in plot_ids),
            "pest_keys": ",".join(keys),
            "responsible_name": (str(payload.get("responsible_name") or "").strip() or None),
            "status": status,
        }

    def before_save(self, record: PestRound, values: dict[str, Any]) -> None:
        if values.get("status") == "concluida" and record.completed_at is None:
            record.completed_at = app_now()

    def to_wire(self, r: PestRound) -> dict[str, Any]:
        return {
            "farm_id": r.farm_id,
            "round_date": r.round_date.isoformat(),
            "responsible_name": r.responsible_name,
            "plot_ids": [int(x) for x in (r.plot_ids or "").split(",") if x.strip().isdigit()],
            "pest_keys": [k for k in (r.pest_keys or "").split(",") if k],
            "status": r.status,
            "new_count": r.new_count,
            "reinspect_count": r.reinspect_count,
            "worse_count": r.worse_count,
            "completed_at": r.completed_at.isoformat() if r.completed_at else None,
        }

    def same_values(self, record: PestRound, values: dict[str, Any]) -> bool:
        return all(getattr(record, k) == v for k, v in values.items())


class PestIncidentHandler:
    """Focos: o app recebe (situação, histórico); mudanças chegam pelas observações."""

    entity = "pest_incident"
    module = "pests"
    model = PestIncident
    pullable = True
    push_actions: tuple[str, ...] = ()

    def to_wire(self, i: PestIncident) -> dict[str, Any]:
        recent = sorted(i.inspections or [], key=lambda x: (x.inspection_date, x.id), reverse=True)[:10]
        return {
            "farm_id": i.farm_id,
            "plot_id": i.plot_id,
            "occurrence_date": i.occurrence_date.isoformat(),
            "pest_key": (catalog_entry(i.name) or {}).get("key"),
            "category": i.category,
            "name": i.name,
            "severity": i.severity,
            "status": i.status,
            "incidence_pct": None if i.incidence_pct is None else float(i.incidence_pct),
            "sampled_count": i.sampled_count,
            "affected_count": i.affected_count,
            "control_threshold_pct": None if i.control_threshold_pct is None else float(i.control_threshold_pct),
            "reinspection_date": i.reinspection_date.isoformat() if i.reinspection_date else None,
            "resolved_date": i.resolved_date.isoformat() if i.resolved_date else None,
            "treatment": i.treatment,
            "notes": i.notes,
            "location_in_plot": i.location_in_plot,
            "created_by": i.created_by,
            "inspections": [
                {"uuid": str(x.uuid), "date": x.inspection_date.isoformat(), "kind": x.kind, "level": x.level,
                 "incidence_pct": None if x.incidence_pct is None else float(x.incidence_pct),
                 "sampled_count": x.sampled_count, "affected_count": x.affected_count, "decision": x.decision,
                 "note": x.note, "created_by": x.created_by}
                for x in recent
            ],
        }


class PestObservationHandler:
    """Observação de campo (só envio). Aplicada sobre a situação atual do foco no servidor."""

    entity = "pest_observation"
    module = "pests"
    model = PestInspection
    pullable = False
    push_actions = ("create",)
    custom = True

    def validate(self, db: Session, scope: MobileScope, payload: dict[str, Any]) -> dict[str, Any]:
        farm_id = _farm_in_scope(scope, payload)
        plot_id = _int(payload.get("plot_id"))
        plot = db.get(Plot, plot_id) if plot_id else None
        if not plot or plot.farm_id != farm_id:
            raise OpRejected("invalid", "Setor não encontrado nesta fazenda.", "plot_id")
        key = str(payload.get("pest_key") or "").strip() or None
        name = str(payload.get("pest_name") or "").strip()[:120] or None
        if key and not catalog_entry(key):
            raise OpRejected("invalid", "Praga desconhecida. Atualize o app.", "pest_key")
        if not key and not name:
            raise OpRejected("invalid", "Escolha a praga ou doença.", "pest_key")
        level = _int(payload.get("level"))
        sampled, affected = _int(payload.get("sampled_count")), _int(payload.get("affected_count"))
        has_count = sampled is not None or affected is not None
        if has_count and (not sampled or sampled <= 0 or affected is None or affected < 0 or affected > sampled):
            raise OpRejected("invalid", "Informe quantas amostras foram avaliadas e quantas tinham sintoma.", "affected_count")
        if not has_count and (level is None or not 0 <= level <= 3):
            raise OpRejected("invalid", "Marque o nível observado.", "level")
        if not key and not has_count:
            raise OpRejected("invalid", "Para outra praga, informe a contagem.", "sampled_count")
        location = str(payload.get("location") or "").strip() or None
        if location and location not in LOCATIONS:
            raise OpRejected("invalid", "Local no setor inválido.", "location")
        decision = str(payload.get("decision") or "").strip() or None
        if decision and decision not in DECISIONS:
            raise OpRejected("invalid", "Decisão inválida.", "decision")
        round_uuid = payload.get("round_uuid")
        try:
            round_uuid = uuid_lib.UUID(str(round_uuid)) if round_uuid else None
        except ValueError:
            raise OpRejected("invalid", "Ronda inválida.", "round_uuid") from None
        return {
            "farm_id": farm_id, "plot_id": plot.id, "pest_key": key, "pest_name": name,
            "category": str(payload.get("category") or "").strip() or None, "level": level,
            "sampled": sampled if has_count else None, "affected": affected if has_count else None,
            "location": location, "decision": decision, "note": (str(payload.get("note") or "").strip()[:2000] or None),
            "day": _day(payload.get("observed_on"), "observed_on"), "round_uuid": round_uuid,
        }

    def media_farm(self, db: Session, record_uuid) -> int | None:
        row = db.execute(
            select(PestIncident.farm_id).join(PestInspection, PestInspection.incident_id == PestIncident.id)
            .where(PestInspection.uuid == record_uuid)
        ).first()
        return row[0] if row else None

    def apply(self, db: Session, user: User, record_uuid, values: dict[str, Any]) -> dict[str, Any]:
        if db.execute(select(PestInspection.id).where(PestInspection.uuid == record_uuid)).first():
            return {"duplicate": True}
        incidents = (db.query(PestIncident).options(selectinload(PestIncident.inspections))
                     .filter(PestIncident.plot_id == values["plot_id"], PestIncident.status != "controlada")
                     .with_for_update().all())
        author = _author(user)
        if values["sampled"] is not None:
            existing = pest_field.open_incident_for(incidents, values["plot_id"], values["pest_key"], values["pest_name"] or "")
            if existing:
                result = pest_field.apply_reinspection(
                    existing, sampled=values["sampled"], affected=values["affected"], day=values["day"], author=author,
                    decision=values["decision"], note=values["note"], inspection_uuid=record_uuid)
            else:
                result = pest_field.apply_new_count(
                    plot_id=values["plot_id"], pest_key=values["pest_key"], pest_name=values["pest_name"],
                    category=values["category"], sampled=values["sampled"], affected=values["affected"], day=values["day"],
                    author=author, location=values["location"], note=values["note"], inspection_uuid=record_uuid)
        else:
            result = pest_field.apply_round_level(
                incidents, plot_id=values["plot_id"], pest_key=values["pest_key"], level=values["level"], day=values["day"],
                author=author, location=values["location"], note=values["note"], inspection_uuid=record_uuid)
        if result.incident is not None:
            db.add(result.incident)
            db.flush()
        if values["round_uuid"]:
            rnd = db.execute(select(PestRound).where(PestRound.uuid == values["round_uuid"], PestRound.farm_id == values["farm_id"])
                             .with_for_update()).scalar_one_or_none()
            if rnd is not None and result.incident is not None:
                if result.created:
                    rnd.new_count += 1
                else:
                    rnd.reinspect_count += 1
                    rnd.worse_count += int(result.worsened)
        if result.incident is None:
            return {"absent": True}
        return {"incident_uuid": str(result.incident.uuid), "created": result.created, "worsened": result.worsened,
                "incident_status": result.incident.status}
