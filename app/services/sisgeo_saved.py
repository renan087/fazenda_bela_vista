"""SiSGeo: guarda a última análise de cada imóvel por 30 dias.

- Quem grava é o servidor, na hora em que calcula cada parte; a tela nunca manda resultado para guardar.
- A análise é achada pelo perímetro: mudou o desenho, a guardada deixa de valer.
- Área ainda não salva em Imóveis fica só 2 dias, tempo de a pessoa clicar em Salvar.
- Correções feitas à mão não vencem: são reaplicadas quando a análise é refeita.
- Guardar é um extra: qualquer falha aqui vai para o log e a análise segue normal."""

from __future__ import annotations

import gzip
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import delete, func, select, update
from sqlalchemy.orm import Session, undefer

from app.models.area_record import AreaProperty
from app.models.sisgeo_analysis import SisgeoAnalysisPart as Part
from app.services import area_analysis, cafir_lookup, sigef_lookup
from app.services.area_records import Scope, _org_filter

logger = logging.getLogger(__name__)

KEEP_DAYS = 30
LOOSE_DAYS = 2
USO, FIXES, REVIEW, REVIEW_BASE, SIGEF = "uso", "correcoes", "revisao", "revisao_base", "sigef"
SHOWN = (USO, "relevo", "solo", "clima", "benfeitorias", "restricoes", REVIEW, SIGEF)  # partes que a tela recebe
MAX_BYTES = 8_000_000  # compactado; bem acima do normal (10 a 170 KB)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _aware(value: datetime) -> datetime:
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)  # o SQLite devolve sem fuso


def _fresh(value: datetime) -> bool:
    return _now() - _aware(value) < timedelta(days=KEEP_DAYS)


def date_label(value: datetime) -> str:
    from zoneinfo import ZoneInfo

    return _aware(value).astimezone(ZoneInfo("America/Sao_Paulo")).strftime("%d/%m/%Y")


def geometry_key(geometry: Any) -> str:
    from app.services.area_check import _perimeter_cache_key

    return _perimeter_cache_key(area_analysis.normalize_geometry(geometry))


def _pack(data: Any) -> bytes:
    return gzip.compress(json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode())


def _unpack(row: Part) -> Any:
    return json.loads(gzip.decompress(row.data))


def _mine(query, scope: Scope):
    org = Part.organization_id.is_(None) if scope.org_id is None else Part.organization_id == scope.org_id
    return query.where(org, Part.owner == scope.owner)


def _row(db: Session, scope: Scope, key: str, part: str) -> Part | None:
    return db.scalar(_mine(select(Part), scope).where(Part.geometry_key == key, Part.part == part).options(undefer(Part.data)))


def _property_for(db: Session, scope: Scope, geometry: Any, key: str) -> int | None:
    """Imóvel da pessoa com este mesmo perímetro."""
    near = db.scalar(_mine(select(Part.property_id), scope).where(Part.geometry_key == key, Part.property_id.is_not(None)).limit(1))
    if near:
        return near
    area = area_analysis.geometry_area_ha(area_analysis.normalize_geometry(geometry))
    for prop in _org_filter(db.query(AreaProperty), AreaProperty, scope).filter(AreaProperty.area_ha.between(area - 0.01, area + 0.01)):
        try:
            if prop.geometry and geometry_key(prop.geometry) == key:
                return prop.id
        except area_analysis.AreaAnalysisError:
            continue
    return None


def _put(db: Session, scope: Scope, geometry: Any, part: str, data: Any, *, same_date: bool = False) -> None:
    blob = _pack(data)
    if len(blob) > MAX_BYTES:
        logger.warning("SiSGeo: parte %s grande demais para guardar (%s bytes)", part, len(blob))
        return
    key = geometry_key(geometry)
    prop_id = _property_for(db, scope, geometry, key)
    row = db.scalar(select(Part).where(Part.owner == scope.owner, Part.geometry_key == key, Part.part == part))
    if row is None:
        row = Part(owner=scope.owner, geometry_key=key, part=part, analyzed_at=_now())
        db.add(row)
    elif not same_date:
        row.analyzed_at = _now()
    row.organization_id, row.property_id, row.data = scope.org_id, prop_id, blob


def keep(db: Session, scope: Scope, geometry: Any, part: str, data: Any) -> None:
    """Guarda uma parte recém-calculada no lugar da anterior."""
    try:
        if part == USO:  # começo de uma análise: boa hora para limpar as áreas que ninguém salvou
            db.execute(delete(Part).where(Part.property_id.is_(None), Part.analyzed_at < _now() - timedelta(days=LOOSE_DAYS))
                       .execution_options(synchronize_session=False))
        _put(db, scope, geometry, part, data)
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("SiSGeo: não consegui guardar a parte %s da análise", part)


def incra_registry(db: Session, scope: Scope, geometry: Any) -> dict[str, Any]:
    """Registro do imóvel no INCRA (SIGEF): o guardado, se ainda vale; senão consulta e guarda. Sem resposta não é guardada."""
    key = geometry_key(geometry)
    try:
        row = _row(db, scope, key, SIGEF)
        if row and _fresh(row.analyzed_at):
            kept = _unpack(row)
            if not kept.get("cib_codigos"):  # guardado antes de o CIB (Receita) existir ou estar no ar
                found = cafir_lookup.enrich_sigef_result(dict(kept))
                kept.pop("cafir_indisponivel", None)
                kept = found if found["cib_codigos"] or found.get("cafir_indisponivel") else kept
            return sigef_lookup.with_groups(kept)
    except Exception:
        db.rollback()
        logger.exception("SiSGeo: registro do INCRA guardado ilegível")
    data = sigef_lookup.lookup_sigef(geometry)
    if data.get("available"):
        keep(db, scope, geometry, SIGEF, data)
    return sigef_lookup.with_groups(data)


def keep_restrictions(db: Session, scope: Scope, geometry: Any, data: dict[str, Any], merge: bool) -> None:
    """merge: consulta só das bases que faltaram; junta com a guardada. Consulta sem nenhuma resposta não apaga a anterior."""
    answered = {c["key"]: c for c in data.get("checks", []) if c.get("status") != "error"}
    if not answered:
        return
    if merge:
        try:
            row = _row(db, scope, geometry_key(geometry), "restricoes")
            before = _unpack(row) if row else None
        except Exception:
            logger.exception("SiSGeo: restrições guardadas ilegíveis")
            before = None
        if before is None:
            return  # só um pedaço da consulta: sozinho pareceria completo
        new = lambda o: o["key"].split(":")[0] in answered  # noqa: E731
        checks = [answered.get(c["key"], c) for c in before["checks"]]
        data = {**before, **data, "checks": checks, "selected": [c["key"] for c in checks], "bioma": before.get("bioma") or data.get("bioma"),
                "sigef": data.get("sigef") or before.get("sigef"),
                "overlays": [o for o in before["overlays"] if not new(o)] + [o for o in data["overlays"] if new(o)],
                "counts": {st: sum(c["status"] == st for c in checks) for st in ("block", "warn", "error", "ok")}}
    keep(db, scope, geometry, "restricoes", data)


def keep_review(db: Session, scope: Scope, geometry: Any, data: dict[str, Any], base: dict[str, Any] | None) -> None:
    """Análise com IA e a grade de 10 m dela, de onde partem as correções feitas depois."""
    keep(db, scope, geometry, REVIEW, data)
    try:
        key = geometry_key(geometry)
        if base:
            _put(db, scope, geometry, REVIEW_BASE, base)
        else:
            db.execute(_mine(delete(Part), scope).where(Part.geometry_key == key, Part.part == REVIEW_BASE).execution_options(synchronize_session=False))
        row = _row(db, scope, key, FIXES)
        if row:  # as marcas de "já aplicada" eram das sugestões da análise anterior
            row.data = _pack([{k: v for k, v in fix.items() if k != "sugestao"} for fix in _unpack(row)])
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("SiSGeo: não consegui guardar a base da análise com IA")


def ensure_review_base(db: Session, scope: Scope, geometry: Any) -> None:
    """Devolve à memória a grade de 10 m da análise com IA guardada, para uma correção não mudar os hectares de todo o mapa."""
    from app.services import area_check

    try:
        shape = area_analysis.normalize_geometry(geometry)
        if area_check._get_consolidated_base(shape) is not None:
            return
        row = _row(db, scope, geometry_key(shape), REVIEW_BASE)
        if row and _fresh(row.analyzed_at):
            area_check.restore_confirm_base(shape, _unpack(row))
    except Exception:
        logger.exception("SiSGeo: não consegui recuperar a base da análise com IA")


def clean_fixes(raw: Any) -> list[dict[str, Any]]:
    """Correções confirmadas, conferidas como em /analisar, com a marca de qual sugestão da IA cada uma veio."""
    try:
        items = json.loads(raw) if isinstance(raw, str) else raw
    except json.JSONDecodeError as exc:
        raise area_analysis.AreaAnalysisError("Não foi possível ler as correções.") from exc
    items = [item for item in items or [] if isinstance(item, dict)] if isinstance(items, list) else []
    out = area_analysis.parse_corrections(items)
    for fix, item in zip(out, items):
        if not fix["to"]:
            raise area_analysis.AreaAnalysisError("Escolha a classe da correção.")
        if item.get("sat"):
            fix["sat"] = True
            if item.get("sugestao"):
                fix["sugestao"] = str(item["sugestao"])[:80]
    return out


def keep_fixes(db: Session, scope: Scope, geometry: Any, fixes: list[dict[str, Any]], uso: dict[str, Any], *, same_date: bool) -> None:
    """Correções e o mapa já corrigido. same_date: corrigir não é analisar de novo, a data da análise continua a mesma."""
    try:
        _put(db, scope, geometry, USO, uso, same_date=same_date)
        _put(db, scope, geometry, FIXES, fixes)
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("SiSGeo: não consegui guardar as correções")
        raise


def load(db: Session, scope: Scope, geometry: Any) -> dict[str, Any]:
    """O que ainda vale. Mapa vencido: volta sem ele, só com as correções, para a tela refazer a análise."""
    rows = {row.part: row for row in db.scalars(_mine(select(Part), scope).where(Part.geometry_key == geometry_key(geometry)).options(undefer(Part.data)))}
    out: dict[str, Any] = {"partes": {}, "correcoes": [], "data": "", "vencida": False, "dias": KEEP_DAYS}

    def read(part: str) -> Any:
        try:
            return _unpack(rows[part]) if part in rows else None
        except Exception:
            logger.exception("SiSGeo: parte %s guardada ilegível", part)
            return None

    out["correcoes"] = read(FIXES) or []
    uso = rows.get(USO)
    if uso is None:
        return out
    out["data"] = date_label(uso.analyzed_at)
    out["vencida"] = not _fresh(uso.analyzed_at)
    for part in SHOWN:
        if part in rows and _fresh(rows[part].analyzed_at) and (data := read(part)) is not None:
            out["partes"][part] = sigef_lookup.with_groups(data) if part == SIGEF else data
    return out


def buildings_for_task(db: Session, scope: Scope, geometry: Any) -> list[list[list[float]]] | None:
    """Construções do Google para a revisão do SiSGeo: as que a tela já trouxe ou, se faltam, uma consulta agora (e guarda).

    None quando o Google não respondeu: a revisão segue sem elas, como antes."""
    from app.services import area_buildings

    data = None
    try:
        row = _row(db, scope, geometry_key(geometry), "benfeitorias")
        if row is not None and _fresh(row.analyzed_at):
            data = _unpack(row)
    except Exception:
        logger.exception("SiSGeo: construções guardadas ilegíveis")
    if data is None:
        try:
            data = area_buildings.analyze_buildings(geometry)
        except Exception as exc:
            logger.warning("SiSGeo: revisão sem as construções do Google: %s", exc)
            return None
        keep(db, scope, geometry, "benfeitorias", data)
    return area_buildings.task_polygons(data)


def link(db: Session, scope: Scope, prop: AreaProperty) -> None:
    """Imóvel salvo: prende a análise do perímetro a ele. Se o desenho mudou, a análise do desenho antigo sai."""
    try:
        with db.begin_nested():
            key = geometry_key(prop.geometry) if prop.geometry else ""
            db.execute(delete(Part).where(Part.property_id == prop.id, Part.geometry_key != key).execution_options(synchronize_session=False))
            if key:
                db.execute(_mine(update(Part), scope).where(Part.geometry_key == key, Part.property_id.is_(None)).values(property_id=prop.id)
                           .execution_options(synchronize_session=False))
    except Exception:
        logger.exception("SiSGeo: não consegui ligar a análise ao imóvel")


def unlink(db: Session, prop_id: int) -> None:
    db.execute(delete(Part).where(Part.property_id == prop_id).execution_options(synchronize_session=False))


def dates(db: Session, scope: Any) -> dict[int, dict[str, Any]]:
    """Data da última análise de cada imóvel, para a lista."""
    if not isinstance(scope, Scope):
        return {}
    rows = db.execute(_mine(select(Part.property_id, func.max(Part.analyzed_at)), scope)
                      .where(Part.part == USO, Part.property_id.is_not(None)).group_by(Part.property_id)).all()
    return {pid: {"date": date_label(when), "fresh": _fresh(when)} for pid, when in rows}
