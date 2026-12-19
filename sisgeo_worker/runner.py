"""Roda uma tarefa do SiSGeo, sem saber em qual fornecedor está (local, Render Workflows, Cloud Run ou Docker).

Nunca levanta exceção por falha da análise: devolve a saída do contrato, e quem chamou decide se tenta de novo
(`error.retryable`). Não usa banco, FastAPI nem módulos administrativos do SiSFarm.
"""

from __future__ import annotations

import json
import logging
import os
import resource
import sys
import time
from typing import Any

from sisgeo_worker import contract

logger = logging.getLogger("sisgeo_worker")
DEFAULT_MAX_HA = 4_500.0
FORBIDDEN = ("DATABASE_URL", "DATABASE_URL_OVERRIDE", "SECRET_KEY", "RENDER_API_KEY")


def max_area_ha() -> float:
    """Limite de área por tarefa (SISGEO_JOB_MAX_HA). Valor inválido: aviso no log e limite padrão."""
    raw = os.getenv("SISGEO_JOB_MAX_HA", "").strip()
    try:
        value = float(raw) if raw else DEFAULT_MAX_HA
    except ValueError:
        value = 0.0
    if 0 < value < float("inf"):
        return value
    logger.warning("SISGEO_JOB_MAX_HA inválida (%r); usando %s ha", raw[:20], DEFAULT_MAX_HA)
    return DEFAULT_MAX_HA


def _metrics(started: float, cpu_started: float) -> dict[str, Any]:
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {
        "elapsed_s": round(time.monotonic() - started, 2),
        "cpu_s": round(time.process_time() - cpu_started, 2),
        # Pico do processo desde que iniciou: macOS informa em bytes e Linux em KB.
        "peak_mb": round(peak / (1024 * 1024 if sys.platform == "darwin" else 1024), 1),
    }


def run(raw: Any) -> dict[str, Any]:
    started, cpu_started = time.monotonic(), time.process_time()
    job_id = str(raw.get("job_id") or "")[:64] if isinstance(raw, dict) else ""

    def fail(code: str, message: str, retryable: bool) -> dict[str, Any]:
        return contract.failure(job_id, code, message, retryable=retryable, metrics=_metrics(started, cpu_started))

    try:
        job = contract.parse_input(raw)
    except contract.ContractError as exc:
        return fail("entrada_invalida", str(exc), False)
    job_id = job.job_id

    from app.services import area_analysis, area_check

    try:
        perimeter = area_analysis.describe_perimeter(job.geometry, source="")
        area_ha = perimeter["area_ha"]
        limit = max_area_ha()
        if area_ha > limit:
            return fail("area_acima_do_limite", f"A área tem {area_ha:.0f} ha, e o limite por análise é {limit:.0f} ha.", False)
        sources = None if job.sources is None else list(job.sources)
        if job.engine in (7, 8):
            from app.services import area_buildings, area_esri_engine, area_seasons

            # Só o executor tem memória para a foto na melhor definição em imóveis grandes.
            budget = area_esri_engine.tile_budget.set(area_esri_engine.executor_tile_budget())
            token = area_seasons.incoming.set(job.seasons if job.engine == 8 else None)
            houses = area_buildings.incoming.set(job.buildings)
            try:
                data = area_check.check_land_use(job.geometry, job.engine, False, sources, job.profile)
            finally:
                area_buildings.incoming.reset(houses)
                area_seasons.incoming.reset(token)
                area_esri_engine.tile_budget.reset(budget)
        else:
            data = area_check.check_land_use(job.geometry, job.engine, False, sources, job.profile)
        if isinstance(data.get("engine"), dict) and (build := os.getenv("RENDER_GIT_COMMIT", "").strip()):
            data["engine"]["build"] = build[:8]  # versão do código que fez a análise
        logger.info("Tarefa %s: %.0f ha %s", job_id, area_ha, contract.summary(data))
        if job.engine >= 5 and (base := area_check.export_confirm_base(perimeter["geometry"])):
            data["confirm_base"] = base  # o Web precisa dela para confirmar as sugestões na mesma grade da prévia
        if len(json.dumps(data, allow_nan=False)) > contract.MAX_OUTPUT_BYTES:
            logger.error("Tarefa %s: resultado acima do tamanho permitido", job_id)
            return fail("resultado_grande", "O resultado desta área ficou grande demais.", False)
    except area_check._EngineComputeError as exc:
        logger.warning("Tarefa %s: imagens de satélite indisponíveis: %s", job_id, exc)
        return fail("satelite_indisponivel", "O satélite não respondeu agora. Tente de novo em alguns minutos.", True)
    except area_analysis.AreaAnalysisError as exc:
        return fail("analise_recusada", str(exc), False)
    except Exception:
        logger.exception("Tarefa %s: falha inesperada", job_id)
        return fail("falha_inesperada", "Não consegui concluir a análise agora. Tente de novo em alguns minutos.", True)
    return contract.success(job_id, data, _metrics(started, cpu_started))


def forbidden_variables() -> list[str]:
    """Segredos do site que nunca podem estar no executor."""
    return [name for name in FORBIDDEN if os.getenv(name, "").strip()]


def self_check() -> dict[str, Any]:
    """Confere o modelo próprio, as imagens abertas e o Earth Engine (com um cálculo constante). Nunca devolve segredos.

    Sem credencial do Earth Engine, os motores 6 e 7 usam mapas abertos. Com uma
    credencial recusada, a conferência falha, porque é sinal de configuração errada."""
    import httpx

    from app.services import area_analysis as aa
    from app.services import area_check, area_esri_engine, area_model, area_vision, area_vision_ai  # noqa: F401  (confirma que os motores carregam)

    started, cpu_started = time.monotonic(), time.process_time()
    key, model, _ = area_vision_ai.resolve_vision_ai_config()
    out: dict[str, Any] = {"earth_engine": "ok", "ia_modelo": model, "ia_chave": bool(key), "ia_escalonamento": area_vision_ai.opus_enabled(),
                           "area_maxima_ha": max_area_ha(), "variaveis_proibidas": forbidden_variables()}
    try:
        out["modelo_anos"] = area_model.self_check()
        out["modelo"] = "ok"
    except Exception as exc:
        out["modelo"] = f"falhou ({type(exc).__name__})"
    out["modelo_esri"] = "ok" if area_esri_engine._load_national_esri_model() is not None else "ausente"
    creds = aa._ee_credentials()
    if not creds and not os.getenv("EARTHENGINE_SERVICE_ACCOUNT", "").strip():
        out["earth_engine"] = "sem credencial (motores 6 e 7)"
    elif not creds or not aa._ee_project(creds):
        out["earth_engine"] = "credencial ausente ou inválida"
    else:
        try:
            response = httpx.post(f"{aa.EE_API}/projects/{aa._ee_project(creds)}/value:compute", headers=aa._ee_headers(creds), timeout=30,
                                  json={"expression": {"result": "0", "values": {"0": {"constantValue": 1}}}})
            response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            out["earth_engine"] = f"recusado pelo Google (HTTP {exc.response.status_code})"
        except Exception as exc:
            out["earth_engine"] = f"falhou ({type(exc).__name__})"
    default = area_check.default_engine()
    ee_ok = out["earth_engine"] == "ok" or (out["earth_engine"].startswith("sem credencial") and default in (6, 7, 8))
    ready = out["modelo_esri"] == "ok" if default in (7, 8) else out["modelo"] == "ok" and out["ia_chave"] and not out["ia_escalonamento"]
    out["motor_padrao"] = default
    out["ok"] = ee_ok and ready and not out["variaveis_proibidas"]
    out["metrics"] = _metrics(started, cpu_started)
    return out
