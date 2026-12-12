"""SiSGeo — cache experimental de blocos para o motor 4 (só o super admin).

As composições do ano (a parte cara da conferência, ~75% do EECU) são gravadas no Earth Engine em blocos de 0,1°.
A primeira conferência numa região funciona como sempre e dispara a gravação dos blocos que faltam em segundo plano;
as seguintes leem os blocos prontos. Qualquer falha cai no processamento normal (plano B).

- Chave do bloco: versão da receita × ano × radar × coluna × linha. Mudar a receita (CACHE_VERSION) invalida tudo.
- Concorrência: a linha do bloco é criada (chave única) antes de a gravação começar; quem não conseguir criar não grava.
- Reinícios: o nome da operação do Earth Engine fica no banco; o acompanhamento é retomado quando o bloco é consultado
  de novo ou por refresh_pending().
- Limites: espaço total (sisgeo_cache_max_gb) e EECU de gravação no mês (sisgeo_cache_max_eecu_h_month).
- Contas: o sistema lê com EARTHENGINE_SERVICE_ACCOUNT (só leitura); só a gravação usa EARTHENGINE_CACHE_SERVICE_ACCOUNT.
"""
from __future__ import annotations

import json
import logging
import math
import os
import threading
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError

from app.services import area_analysis as aa

logger = logging.getLogger(__name__)

CACHE_VERSION = "v4c1"  # receita das composições guardadas (area_check._composites + FEATURE_SCALE)
TILE_DEG = 0.1
TILE_PX = 1112  # ~10 m por pixel
EST_BLOCK_BYTES = 35_000_000  # estimativa por bloco, até medir (teste da Angico: 32,7 MB)
EST_BLOCK_EECU_S = 950.0  # estimativa de gravação por bloco (teste da Angico: 907 EECU·s)
CURRENT_YEAR_TTL = timedelta(days=90)  # ano ainda aberto: regrava depois de 90 dias
STALE_RUNNING = timedelta(hours=6)  # gravação sem notícia há 6 h: considera perdida
FAILED_RETRY = timedelta(hours=24)  # bloco que falhou só volta a ser tentado depois de 24 h
CHECK_EVERY = timedelta(seconds=30)  # não consulta a mesma operação mais de uma vez a cada 30 s
MAX_NEW_PER_CHECK = 6  # gravações disparadas por uma conferência


def SessionLocal():  # noqa: N802 — trocado nos testes
    from app.db.session import SessionLocal as factory

    return factory()


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _aware(value: datetime | None) -> datetime | None:
    return value.replace(tzinfo=timezone.utc) if value is not None and value.tzinfo is None else value


# ---------------------------------------------------------------- blocos e chaves
def tiles_for(bounds: tuple[float, float, float, float], margin: float) -> list[tuple[int, int]]:
    """Blocos de 0,1° que cobrem a janela de treino do motor (perímetro + margem)."""
    west, south, east, north = bounds
    c0, c1 = math.floor((west - margin) / TILE_DEG), math.floor((east + margin) / TILE_DEG)
    r0, r1 = math.floor((south - margin) / TILE_DEG), math.floor((north + margin) / TILE_DEG)
    return [(c, r) for c in range(c0, c1 + 1) for r in range(r0, r1 + 1)]


def tile_bounds(col: int, row: int) -> tuple[float, float, float, float]:
    return (round(col * TILE_DEG, 6), round(row * TILE_DEG, 6), round((col + 1) * TILE_DEG, 6), round((row + 1) * TILE_DEG, 6))


def block_key(col: int, row: int, year: int, radar: bool, version: str = CACHE_VERSION) -> str:
    return f"{version}_{year}_{'r' if radar else 's'}_{col}_{row}"


def _asset_name(project: str, folder: str, col: int, row: int, year: int, radar: bool, generation: int) -> str:
    part = lambda n: f"m{-n}" if n < 0 else str(n)  # noqa: E731  (o nome do asset não aceita sinal de menos)
    return f"projects/{project}/assets/{folder}/{CACHE_VERSION}_{year}_{'r' if radar else 's'}_{part(col)}_{part(row)}_g{generation}"


# ---------------------------------------------------------------- credenciais
def cache_credentials() -> dict[str, Any] | None:
    from app.core.config import get_settings

    raw = (get_settings().earthengine_cache_service_account or "").strip()
    if not raw:
        return None
    try:
        if not raw.startswith("{") and os.path.exists(raw):
            with open(raw, encoding="utf-8") as handle:
                raw = handle.read()
        data = json.loads(raw)
    except (OSError, ValueError):
        logger.warning("EARTHENGINE_CACHE_SERVICE_ACCOUNT inválida")
        return None
    return data if data.get("client_email") and data.get("private_key") else None


def _write_headers(creds: dict[str, Any]) -> dict[str, str]:
    return aa._ee_headers(creds, aa.EE_WRITE_SCOPE)


def _project() -> str:
    creds = aa._ee_credentials() or cache_credentials() or {}
    return aa._ee_project(creds) if creds else ""


def _settings():
    from app.core.config import get_settings

    return get_settings()


# ---------------------------------------------------------------- consulta e acompanhamento
def _refresh(db, block, creds: dict[str, Any] | None) -> None:
    """Atualiza um bloco "gerando" pela operação do Earth Engine (retoma o acompanhamento depois de reinícios)."""
    now = _now()
    if block.status != "gerando":
        return
    if block.checked_at and now - _aware(block.checked_at) < CHECK_EVERY:
        return
    block.checked_at = now
    if not block.operation or not creds:
        if now - (_aware(block.started_at) or now) > STALE_RUNNING:
            block.status, block.error = "falhou", "gravação sem operação registrada"
        return
    try:
        response = httpx.get(f"{aa.EE_API}/{block.operation}", headers=_write_headers(creds), timeout=30)
        response.raise_for_status()
        op = response.json()
    except Exception as exc:  # sem notícia: tenta de novo depois
        logger.info("Cache SiSGeo: não consegui consultar %s: %s", block.operation, exc)
        if now - (_aware(block.started_at) or now) > STALE_RUNNING:
            block.status, block.error = "falhou", f"operação sem resposta: {str(exc)[:200]}"
        return
    meta = op.get("metadata") or {}
    if meta.get("batchEecuUsageSeconds") is not None:
        block.eecu_export = float(meta["batchEecuUsageSeconds"])
    if not op.get("done"):
        return
    if op.get("error") or meta.get("state") not in (None, "SUCCEEDED"):
        block.status = "falhou"
        block.error = json.dumps(op.get("error") or meta.get("state"))[:500]
        return
    try:
        asset = httpx.get(f"{aa.EE_API}/{block.asset}", headers=_write_headers(creds), timeout=30)
        asset.raise_for_status()
        block.size_bytes = int(asset.json().get("sizeBytes") or 0) or None
    except Exception as exc:
        logger.info("Cache SiSGeo: bloco gravado, mas não li o tamanho de %s: %s", block.asset, exc)
    block.status, block.ready_at, block.error = "pronto", now, None
    if block.year >= now.year:
        block.expires_at = now + CURRENT_YEAR_TTL


def _usable(block, now: datetime) -> bool:
    if block.status != "pronto" or block.version != CACHE_VERSION:
        return False
    expires = _aware(block.expires_at)
    return not (expires and expires <= now)


def lookup(bounds: tuple[float, float, float, float], margin: float, year: int) -> dict[str, Any]:
    """Blocos da janela. Devolve os assets se TODOS estiverem prontos (com o mesmo radar); senão, o que falta."""
    tiles = tiles_for(bounds, margin)
    creds = cache_credentials()
    now = _now()
    out: dict[str, Any] = {"tiles": len(tiles), "assets": None, "radar": None, "pending": 0}
    with SessionLocal() as db:
        rows = db.scalars(select(_model()).where(_model().version == CACHE_VERSION, _model().year == year,
                                                 _model().col.in_({c for c, _ in tiles}), _model().row.in_({r for _, r in tiles}))).all()
        for block in rows:
            if block.status == "gerando":
                _refresh(db, block, creds)
            elif block.status == "pronto" and not _usable(block, now):
                block.status = "expirado"
        db.commit()
        for radar in (True, False):
            ready = {(b.col, b.row): b for b in rows if b.radar == radar and _usable(b, now)}
            if all(t in ready for t in tiles):
                for t in tiles:
                    ready[t].hits += 1
                db.commit()
                out.update(assets=[ready[t].asset for t in tiles], radar=radar)
                return out
        out["pending"] = sum(1 for b in rows if b.status == "gerando")
    return out


def _model():
    from app.models.area_cache import AreaCacheBlock

    return AreaCacheBlock


# ---------------------------------------------------------------- gravação
def _limits_ok(db, new_blocks: int) -> tuple[bool, str]:
    s = _settings()
    model = _model()
    used = db.scalar(select(func.coalesce(func.sum(model.size_bytes), 0)).where(model.status == "pronto")) or 0
    running = db.scalar(select(func.count()).select_from(model).where(model.status == "gerando")) or 0
    if used + (running + new_blocks) * EST_BLOCK_BYTES > s.sisgeo_cache_max_gb * 1e9:
        return False, "limite de espaço do cache"
    month = _now().replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    spent = db.scalar(select(func.coalesce(func.sum(model.eecu_export), 0)).where(model.started_at >= month)) or 0
    if spent + new_blocks * EST_BLOCK_EECU_S > s.sisgeo_cache_max_eecu_h_month * 3600:
        return False, "limite mensal de EECU do cache"
    return True, ""


def _claim(db, col: int, row: int, year: int, radar: bool) -> Any | None:
    """Reserva o bloco para gravar. Só uma conferência consegue (chave única / troca de status atômica)."""
    model = _model()
    key = block_key(col, row, year, radar)
    now = _now()
    block = db.scalar(select(model).where(model.key == key))
    if block is None:
        block = model(key=key, col=col, row=row, year=year, version=CACHE_VERSION, radar=radar, status="gerando",
                      generation=1, started_at=now, hits=0)
        db.add(block)
        try:
            db.commit()
        except IntegrityError:
            db.rollback()
            return None
        return block
    retry = block.status in ("expirado", "invalido") or (block.status == "falhou" and now - (_aware(block.started_at) or now) > FAILED_RETRY)
    if not retry:
        return None
    old = block.status
    result = db.execute(update(model).where(model.id == block.id, model.status == old)
                        .values(status="gerando", generation=block.generation + 1, started_at=now, operation=None, error=None,
                                checked_at=None, eecu_export=None))
    db.commit()
    if result.rowcount != 1:
        return None
    db.refresh(block)
    return block


def _start_export(block, creds: dict[str, Any], project: str) -> None:
    from app.services import area_check

    folder = _settings().sisgeo_cache_folder.strip("/")
    block.asset = _asset_name(project, folder, block.col, block.row, block.year, block.radar, block.generation)
    west, south, east, north = tile_bounds(block.col, block.row)
    step = TILE_DEG / TILE_PX
    body = {
        "expression": area_check.cache_block_expression(block.year, (west, south, east, north), block.radar),
        "description": f"sisgeo_cache_{block.key}",
        "assetExportOptions": {"earthEngineDestination": {"name": block.asset}},
        "grid": {"dimensions": {"width": TILE_PX, "height": TILE_PX}, "crsCode": "EPSG:4326",
                 "affineTransform": {"scaleX": step, "shearX": 0, "translateX": west, "shearY": 0, "scaleY": -step, "translateY": north}},
        "maxPixels": 1e9,
    }
    response = httpx.post(f"{aa.EE_API}/projects/{project}/image:export", headers=_write_headers(creds), json=body, timeout=60)
    response.raise_for_status()
    block.operation = response.json()["name"]


def ensure(bounds: tuple[float, float, float, float], margin: float, year: int, radar: bool) -> dict[str, Any]:
    """Dispara a gravação dos blocos que faltam na janela (respeitando limites). Rápido: só inicia as tarefas."""
    creds = cache_credentials()
    project = _project()
    if not creds or not project:
        return {"started": 0, "reason": "sem conta de gravação do cache"}
    tiles = tiles_for(bounds, margin)
    started, skipped = 0, ""
    with SessionLocal() as db:
        model = _model()
        existing = {(b.col, b.row): b for b in db.scalars(select(model).where(
            model.version == CACHE_VERSION, model.year == year, model.radar == radar,
            model.col.in_({c for c, _ in tiles}), model.row.in_({r for _, r in tiles}))).all()}
        wanted = [t for t in tiles if t not in existing or existing[t].status in ("falhou", "expirado", "invalido")][:MAX_NEW_PER_CHECK]
        ok, skipped = _limits_ok(db, len(wanted))
        if not ok:
            return {"started": 0, "reason": skipped}
        for col, row in wanted:
            block = _claim(db, col, row, year, radar)
            if block is None:
                continue
            try:
                _start_export(block, creds, project)
                started += 1
            except Exception as exc:
                block.status, block.error = "falhou", f"não iniciou a gravação: {str(exc)[:300]}"
                logger.warning("Cache SiSGeo: falha ao iniciar a gravação de %s: %s", block.key, exc)
            db.commit()
    return {"started": started, "reason": skipped}


def ensure_in_background(bounds: tuple[float, float, float, float], margin: float, year: int, radar: bool) -> None:
    """Não segura a resposta do usuário: a gravação é iniciada numa linha de execução à parte."""
    def run() -> None:
        try:
            ensure(bounds, margin, year, radar)
        except Exception:
            logger.exception("Cache SiSGeo: falha ao preparar blocos")

    threading.Thread(target=run, daemon=True, name="sisgeo-cache").start()


def mark_invalid(assets: list[str], reason: str) -> None:
    """O Earth Engine não leu um bloco (apagado ou corrompido): tira do cache para regravar depois."""
    with SessionLocal() as db:
        model = _model()
        if "not found" in reason.lower() or "does not exist" in reason.lower():
            db.execute(update(model).where(model.asset.in_(assets)).values(status="invalido", error=reason[:500]))
            db.commit()


def refresh_pending() -> int:
    """Retoma todas as gravações em andamento (ex.: depois de reiniciar o servidor)."""
    creds = cache_credentials()
    with SessionLocal() as db:
        model = _model()
        blocks = db.scalars(select(model).where(model.status == "gerando")).all()
        for block in blocks:
            block.checked_at = None
            _refresh(db, block, creds)
        db.commit()
        return len(blocks)


# ---------------------------------------------------------------- uso e indicadores
def record_use(mode: str, eecu_s: float | None, seconds: float, blocks: int, started: int, area_ha: float | None, note: str = "") -> None:
    from app.models.area_cache import AreaCacheUse

    try:
        with SessionLocal() as db:
            db.add(AreaCacheUse(mode=mode, eecu_s=eecu_s, seconds=round(seconds, 1), blocks=blocks, started=started,
                                area_ha=area_ha, note=note[:240] or None))
            db.commit()
    except Exception:
        logger.exception("Cache SiSGeo: não registrei o uso")


def stats() -> dict[str, Any]:
    """Indicadores para o administrador: blocos, espaço, consultas atendidas, EECU economizado e custo equivalente."""
    from app.models.area_cache import AreaCacheUse

    model = _model()
    with SessionLocal() as db:
        by_status = dict(db.execute(select(model.status, func.count()).group_by(model.status)).all())
        size = db.scalar(select(func.coalesce(func.sum(model.size_bytes), 0)).where(model.status == "pronto")) or 0
        export = db.scalar(select(func.coalesce(func.sum(model.eecu_export), 0))) or 0.0
        uses = db.execute(select(AreaCacheUse.mode, func.count(), func.avg(AreaCacheUse.eecu_s), func.avg(AreaCacheUse.seconds),
                                 func.sum(AreaCacheUse.eecu_s)).group_by(AreaCacheUse.mode)).all()
    modes = {m: {"consultas": n, "eecu_s_medio": round(a or 0, 1), "seg_medio": round(sec or 0, 1), "eecu_s_total": round(t or 0, 1)}
             for m, n, a, sec, t in uses}
    normal_avg = (modes.get("normal") or modes.get("reserva") or {}).get("eecu_s_medio") or 0
    cache = modes.get("cache") or {}
    saved = cache.get("consultas", 0) * normal_avg - cache.get("eecu_s_total", 0)
    net = saved - export
    return {
        "versao": CACHE_VERSION,
        "blocos": by_status,
        "armazenamento_gb": round(size / 1e9, 3),
        "limite_gb": _settings().sisgeo_cache_max_gb,
        "gravacao_eecu_h": round(export / 3600, 3),
        "consultas": modes,
        "economia_bruta_eecu_h": round(saved / 3600, 3),
        "economia_liquida_eecu_h": round(net / 3600, 3),
        "economia_liquida_usd_se_comercial": round(net / 3600 * 0.40, 2),
        "atendidas_pelo_cache_pct": round(100 * cache.get("consultas", 0) / max(sum(m["consultas"] for m in modes.values()), 1), 1),
    }


async def run_cache_loop(interval_s: int = 300) -> None:
    """Retoma o acompanhamento das gravações a cada 5 min (inclusive as que estavam em andamento antes de um reinício)."""
    import asyncio

    while True:
        await asyncio.sleep(interval_s)
        if not cache_credentials():
            continue
        try:
            await asyncio.to_thread(refresh_pending)
        except Exception:
            logger.exception("Cache SiSGeo: falha ao acompanhar gravações")
