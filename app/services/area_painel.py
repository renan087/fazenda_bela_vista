"""SiSGeo · Painel dos clientes: os números que a assistência técnica acompanha.

O que depende da situação das certidões (vencidas, a vencer) é calculado na tela, com a mesma regra da lista.
Aqui fica só o que a tela não recebe: avaliações, uso do solo somado, clientes novos e atividade recente.
"""
from __future__ import annotations

import gzip
import json
from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session, undefer

from app.models.area_cession import AreaCession
from app.models.area_record import AreaClient, AreaProperty, AreaPropertyDocument, AreaSavedReport, AreaValuation
from app.services.area_records import Scope, _org_filter

# grupos do painel; os usos da análise do SiSGeo caem num deles
GRUPOS = [("pastagem", "Pastagem", "#9BCB6B"), ("nativa", "Vegetação nativa", "#294127"), ("lavoura", "Lavoura", "#D18A00"), ("outros", "Outros", "#C9D2C6")]
GRUPO_DO_USO = {"pastagem": "pastagem", "campo_nativo": "nativa", "vegetacao": "nativa", "lavoura": "lavoura", "lavoura_perene": "lavoura",
                "mosaico": "lavoura", "silvicultura": "lavoura"}
RESERVA_MIN = 20.0  # % de vegetação nativa abaixo do qual o imóvel ganha aviso
MAX_ATIVIDADE = 6


def _quando(dt: datetime | None, agora: datetime) -> str:
    if not dt:
        return ""
    dt = dt.replace(tzinfo=None) if dt.tzinfo else dt
    dias = (agora.date() - dt.date()).days
    if dias <= 0:
        return f"hoje, {dt:%H}h{dt:%M}"
    if dias == 1:
        return "ontem"
    return dt.strftime("%d/%m")


def _uso(db: Session, scope: Any) -> dict:
    """Uso do solo da última análise de cada imóvel, somado por grupo."""
    from app.models.sisgeo_analysis import SisgeoAnalysisPart as Part
    from app.services.sisgeo_saved import USO, _mine

    vazio = {"grupos": [], "imoveis": 0, "pouca_reserva": []}
    if not isinstance(scope, Scope):
        return vazio
    rows = db.scalars(_mine(select(Part), scope).where(Part.part == USO, Part.property_id.is_not(None))
                      .order_by(Part.analyzed_at.desc()).options(undefer(Part.data))).all()
    soma = {g[0]: 0.0 for g in GRUPOS}
    vistos, pouca = set(), []
    for row in rows:
        if row.property_id in vistos:
            continue
        try:
            classes = (json.loads(gzip.decompress(row.data)) or {}).get("classes") or []
        except (OSError, ValueError, AttributeError):
            continue
        por = {g[0]: 0.0 for g in GRUPOS}
        for c in classes:
            try:
                ha = float(c.get("hectares") or 0)
            except (TypeError, ValueError):
                ha = 0.0
            if ha > 0:
                por[GRUPO_DO_USO.get(str(c.get("key") or ""), "outros")] += ha
        total = sum(por.values())
        if total <= 0:
            continue
        vistos.add(row.property_id)
        for k, v in por.items():
            soma[k] += v
        if 100 * por["nativa"] / total < RESERVA_MIN:
            pouca.append(row.property_id)
    total = sum(soma.values())
    if not total:
        return vazio
    pct = {k: round(100 * v / total) for k, v in soma.items()}
    return {"grupos": [{"key": k, "nome": n, "cor": c, "pct": pct[k], "ha": round(soma[k], 2)} for k, n, c in GRUPOS],
            "imoveis": len(vistos), "pouca_reserva": pouca}


def _atividade(db: Session, scope: Any, clients: dict[int, AreaClient], props: dict[int, AreaProperty]) -> list[dict]:
    from app.models.sisgeo_analysis import SisgeoAnalysisPart as Part
    from app.services.sisgeo_saved import USO, _mine

    agora = datetime.now()
    nome_c = lambda cid: clients[cid].name if cid in clients else ""  # noqa: E731
    dono = lambda pid: nome_c(props[pid].client_id) if pid in props and props[pid].client_id else ""  # noqa: E731
    itens: list[tuple[datetime, str, str, str]] = []  # (quando, texto, quem, tipo)
    for r in _org_filter(db.query(AreaSavedReport), AreaSavedReport, scope).order_by(AreaSavedReport.created_at.desc()).limit(MAX_ATIVIDADE):
        tipo = "Laudo de avaliação emitido" if (r.file_name or "").startswith("laudo_avaliacao") else "Laudo emitido"
        nome = props[r.property_id].name if r.property_id in props else (r.property_name or "")
        itens.append((r.created_at, f"{tipo} · {nome}" if nome else tipo, nome_c(r.client_id) or r.client_name or "", "ok"))
    for c in _org_filter(db.query(AreaCession), AreaCession, scope).filter(AreaCession.signed_at.isnot(None)).order_by(AreaCession.signed_at.desc()).limit(MAX_ATIVIDADE):
        nome = props[c.property_id].name if c.property_id in props else ""
        itens.append((c.signed_at, f"Contrato assinado · {nome}" if nome else "Contrato assinado", c.lessee_name or "", "ok"))
    for c in sorted(clients.values(), key=lambda x: x.created_at or datetime.min, reverse=True)[:MAX_ATIVIDADE]:
        itens.append((c.created_at, "Novo cliente cadastrado", c.name, "info"))
    for d in db.query(AreaPropertyDocument).filter(AreaPropertyDocument.property_id.in_(list(props) or [0])).order_by(AreaPropertyDocument.uploaded_at.desc()).limit(MAX_ATIVIDADE):
        nome = props[d.property_id].name if d.property_id in props else ""
        rot = {"ccir": "CCIR", "cnd_itr": "Certidão do ITR"}.get(d.doc_kind, "Documento")
        itens.append((d.uploaded_at, f"{rot} guardado · {nome}" if nome else f"{rot} guardado", dono(d.property_id), "marca"))
    if isinstance(scope, Scope):
        for pid, quando in db.execute(_mine(select(Part.property_id, Part.analyzed_at), scope).where(Part.part == USO, Part.property_id.is_not(None))
                                      .order_by(Part.analyzed_at.desc()).limit(MAX_ATIVIDADE)).all():
            if pid in props:
                itens.append((quando, f"Uso do solo analisado · {props[pid].name}", dono(pid), "marca"))
    norm = lambda dt: (dt.replace(tzinfo=None) if dt and dt.tzinfo else dt) or datetime.min  # noqa: E731
    itens.sort(key=lambda x: norm(x[0]), reverse=True)
    return [{"texto": t, "quem": q, "quando": _quando(w, agora), "tipo": k} for w, t, q, k in itens[:MAX_ATIVIDADE]]


def painel(db: Session, scope: Any) -> dict:
    clients = {c.id: c for c in _org_filter(db.query(AreaClient), AreaClient, scope).all()}
    props = {p.id: p for p in _org_filter(db.query(AreaProperty), AreaProperty, scope).all()}
    avaliados = sorted({pid for (pid,) in _org_filter(db.query(AreaValuation.property_id), AreaValuation, scope).distinct().all() if pid in props})
    inicio_mes = datetime.now().replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    novos = sum(1 for c in clients.values() if c.created_at and c.created_at >= inicio_mes)
    return {"avaliados": avaliados, "clientes_novos_mes": novos, "uso": _uso(db, scope),
            "atividade": _atividade(db, scope, clients, props)}

