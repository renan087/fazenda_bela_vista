"""Regras de campo das pragas, usadas pelo web (/pragas) e pelo app mobile.

- ``apply_round_level``: nível observado na ronda (Ausente/Baixa/Média/Alta) → soma inspeção ao foco
  em aberto ou cria foco novo (mesma regra da ronda do web).
- ``apply_reinspection``: contagem (amostras × com sintoma) num foco em aberto → incidência, situação
  e próxima reinspeção (mesma regra da reinspeção do web).
- ``apply_new_count``: contagem sem foco em aberto → cria o foco já classificado pela incidência.
"""

from __future__ import annotations

import uuid as uuid_lib
from dataclasses import dataclass
from datetime import date, timedelta

from app.models import PestIncident, PestInspection
from app.services.pest_monitoring import catalog_entry, classify, compute_incidence, decision_for, pest_spec

OPEN_STATUSES = ("ativa", "em_tratamento", "monitoramento")


@dataclass
class FieldResult:
    incident: PestIncident | None
    inspection: PestInspection | None
    created: bool = False
    worsened: bool = False


def open_incident_for(incidents: list[PestIncident], plot_id: int, pest_key: str | None, pest_name: str) -> PestIncident | None:
    """Foco em aberto (não controlado) da mesma praga no setor."""
    target = pest_key or (catalog_entry(pest_name) or {}).get("key")
    for inc in incidents:
        if inc.plot_id != plot_id or (inc.status or "ativa") == "controlada":
            continue
        key = (catalog_entry(inc.name) or {}).get("key")
        if (target and key == target) or (not target and (inc.name or "").strip().lower() == pest_name.strip().lower()):
            return inc
    return None


def _new_incident(plot_id: int, spec: dict, day: date, author: str | None, location: str | None) -> PestIncident:
    return PestIncident(
        plot_id=plot_id, occurrence_date=day, category=spec["category"], name=spec["name"],
        control_threshold_pct=float(spec["threshold"]), location_in_plot=location, created_by=author,
    )


def apply_round_level(incidents: list[PestIncident], *, plot_id: int, pest_key: str, level: int, day: date,
                      author: str | None, location: str | None = None, note: str | None = None,
                      inspection_uuid: uuid_lib.UUID | None = None) -> FieldResult:
    level = max(0, min(3, int(level)))
    spec = pest_spec(pest_key)
    existing = open_incident_for(incidents, plot_id, spec.get("key"), spec["name"])
    if existing:
        inspection = PestInspection(inspection_date=day, kind="ronda", level=level,
                                    note=note or (None if level else "Não encontrado na ronda"), created_by=author)
        if inspection_uuid:
            inspection.uuid = inspection_uuid
        existing.inspections.append(inspection)
        worsened = False
        if level >= 3 and existing.status == "monitoramento":
            existing.status = "ativa"
            existing.reinspection_date = None
            worsened = True
        return FieldResult(existing, inspection, worsened=worsened)
    if level <= 0:
        return FieldResult(None, None)
    status_db, severity = classify(None, float(spec["threshold"]), level)
    incident = _new_incident(plot_id, spec, day, author, location)
    incident.severity, incident.status = severity, status_db
    incident.reinspection_date = day + timedelta(days=int(spec["days"])) if status_db == "monitoramento" else None
    inspection = PestInspection(inspection_date=day, kind="ronda", level=level, note=note, created_by=author)
    if inspection_uuid:
        inspection.uuid = inspection_uuid
    incident.inspections.append(inspection)
    return FieldResult(incident, inspection, created=True)


def apply_reinspection(incident: PestIncident, *, sampled: int, affected: int, day: date, author: str | None,
                       decision: str | None = None, note: str | None = None,
                       inspection_uuid: uuid_lib.UUID | None = None) -> FieldResult:
    spec = pest_spec(incident.name, incident.category,
                     float(incident.control_threshold_pct) if incident.control_threshold_pct is not None else None)
    threshold = float(spec["threshold"])
    incidence = compute_incidence(sampled, affected)
    if incidence is None:
        raise ValueError("Informe quantas amostras foram avaliadas e quantas tinham sintoma.")
    decision = (decision or "").strip().lower()
    if decision not in {"encerrar", "manter", "novo"}:
        decision = decision_for(incidence, threshold)
    incident.incidence_pct = incidence
    incident.sampled_count = sampled
    incident.affected_count = affected
    incident.severity = classify(incidence, threshold)[1]
    if decision == "encerrar":
        incident.status, incident.resolved_date, incident.reinspection_date = "controlada", day, None
    elif decision == "manter":
        incident.status = "em_tratamento" if incident.status == "em_tratamento" else "monitoramento"
        incident.resolved_date, incident.reinspection_date = None, day + timedelta(days=7)
    else:
        incident.status, incident.resolved_date, incident.reinspection_date = "ativa", None, None
    inspection = PestInspection(inspection_date=day, kind="reinspecao", incidence_pct=incidence, sampled_count=sampled,
                                affected_count=affected, decision=decision, note=note, created_by=author)
    if inspection_uuid:
        inspection.uuid = inspection_uuid
    incident.inspections.append(inspection)
    return FieldResult(incident, inspection)


def apply_new_count(*, plot_id: int, pest_key: str | None, pest_name: str | None, category: str | None, sampled: int,
                    affected: int, day: date, author: str | None, location: str | None = None, note: str | None = None,
                    inspection_uuid: uuid_lib.UUID | None = None) -> FieldResult:
    spec = pest_spec(pest_key or pest_name, category)
    incidence = compute_incidence(sampled, affected)
    if incidence is None:
        raise ValueError("Informe quantas amostras foram avaliadas e quantas tinham sintoma.")
    if incidence <= 0:
        return FieldResult(None, None)
    status_db, severity = classify(incidence, float(spec["threshold"]))
    incident = _new_incident(plot_id, spec, day, author, location)
    incident.severity, incident.status = severity, status_db
    incident.incidence_pct, incident.sampled_count, incident.affected_count = incidence, sampled, affected
    incident.reinspection_date = day + timedelta(days=int(spec["days"])) if status_db == "monitoramento" else None
    inspection = PestInspection(inspection_date=day, kind="registro", incidence_pct=incidence, sampled_count=sampled,
                                affected_count=affected, note=note, created_by=author)
    if inspection_uuid:
        inspection.uuid = inspection_uuid
    incident.inspections.append(inspection)
    return FieldResult(incident, inspection, created=True)
