"""Escalonamento para IA multimodal do SiSGeo (integrado ao gerenciador central `ai_models.py`).

Regras permanentes:
1. Acionado EXCLUSIVAMENTE após o detector determinístico (`area_vision.py`) marcar uma mancha como
   `inconclusivo` (nunca roda em áreas já decididas com alta confiança).
2. Envia SOMENTE recortes da imagem CBERS-4A WPM 2 m (INPE/BDC, CC-BY 4.0) + resumo numérico
   (FFT, coerência, espaçamento, fenologia Sentinel-2). Nunca utiliza imagens Google ou Esri.
3. Pipeline exclusivamente Anthropic via gerenciador central (`app/services/ai_models.py`):
   - 1º estágio (inicial / econômico): Claude Haiku (`SISGEO_VISION_FAST_MODEL` -> `ai_models.ANTHROPIC_FAST_DEFAULT`);
   - 2º estágio (escalonamento exclusivo): Claude Opus (`SISGEO_VISION_OPUS_MODEL` -> `ai_models.ANTHROPIC_OPUS_DEFAULT`)
     SOMENTE quando o Haiku retornar `evidencia_insuficiente` ou confiança `< 0,75`.
   - GPT-4o-mini foi removido do pipeline do SiSGeo (sem interferir nos demais módulos do SiSFarm).
4. A IA pode — e deve quando a evidência visual não for conclusiva — declarar `evidencia_insuficiente`
   (`status: "incerto"`), preservando o fluxo seguro `rascunho → conferir → confirmar`.
5. Isolamento total de falhas: timeout, falta de chave ou erro de API nunca interrompem a análise.
"""
from __future__ import annotations

import base64
import io
import json
import logging
import os
import time
from typing import Any

import numpy as np
from PIL import Image, ImageDraw

from app.core.config import Settings, get_settings
from app.services import ai_models

logger = logging.getLogger(__name__)

ALLOWED_CLASSES = {
    "lavoura_perene",
    "lavoura",
    "pastagem",
    "vegetacao",
    "silvicultura",
    "agua",
    "construcoes",
    "evidencia_insuficiente",
}

SYSTEM_PROMPT = (
    "Você é um fotointerpretador agrícola especialista em imagens orbitais brasileiras CBERS-4A WPM (2 m/pixel). "
    "Avalie APENAS a área destacada pelo contorno ciano na imagem e os indicadores numéricos fornecidos. "
    "Responda SOMENTE com um objeto JSON válido com as chaves:\n"
    '  "classe": uma entre ["lavoura_perene", "lavoura", "pastagem", "vegetacao", "silvicultura", "agua", "construcoes", "evidencia_insuficiente"],\n'
    '  "confianca": número entre 0.0 e 1.0,\n'
    '  "justificativa": frase curta em português do Brasil explicando o padrão visual observado.\n'
    "REGRA CRÍTICA: se a resolução de 2 m, a sombra ou a mistura de cobertura não permitirem afirmar a classe com segurança, "
    'responda obrigatoriamente "classe": "evidencia_insuficiente" e "confianca": 0.0. Nunca chute.'
)


def resolve_vision_ai_config(settings: Settings | None = None) -> tuple[str, str, str]:
    """Retorna `(anthropic_api_key, fast_haiku_model, opus_model)` via gerenciador central `ai_models.py`."""
    cfg = settings or get_settings()
    api_key = (os.getenv("ANTHROPIC_API_KEY") or "").strip()
    fast_model = (
        os.getenv("SISGEO_VISION_FAST_MODEL")
        or cfg.sisgeo_vision_fast_model
        or ai_models.ANTHROPIC_FAST_DEFAULT
    ).strip()
    if "haiku" not in fast_model:
        logger.warning("SISGEO_VISION_FAST_MODEL precisa ser um Haiku; usando %s", ai_models.ANTHROPIC_FAST_DEFAULT)
        fast_model = ai_models.ANTHROPIC_FAST_DEFAULT
    opus_model = (
        os.getenv("SISGEO_VISION_OPUS_MODEL")
        or cfg.sisgeo_vision_opus_model
        or ai_models.ANTHROPIC_OPUS_DEFAULT
    ).strip()
    return api_key, fast_model, opus_model


def opus_enabled(settings: Settings | None = None) -> bool:
    """O SiSGeo usa só o Haiku. O Opus nas dúvidas volta apenas com SISGEO_VISION_OPUS_ENABLED=true."""
    return bool((settings or get_settings()).sisgeo_vision_opus_enabled)


def estimate_cost_usd(model: str, input_tokens: int, output_tokens: int) -> float:
    return ai_models.estimate_cost(model, input_tokens, output_tokens)


def crop_inconclusive_png_b64(
    rgb_stretched: np.ndarray,
    bbox_px: list[int],
    polygon_px: list[tuple[float, float]] | None = None,
    *,
    pad_px: int = 48,
    max_side: int = 512,
) -> str:
    """Recorta a região em dúvida diretamente da imagem CBERS-4A 2 m (CC-BY 4.0) com contorno ciano e devolve PNG base64."""
    h, w, _ = rgb_stretched.shape
    x0 = max(0, int(bbox_px[0]) - pad_px)
    y0 = max(0, int(bbox_px[1]) - pad_px)
    x1 = min(w, int(bbox_px[2]) + pad_px)
    y1 = min(h, int(bbox_px[3]) + pad_px)
    if x1 <= x0 or y1 <= y0:
        x0, y0, x1, y1 = 0, 0, min(w, 256), min(h, 256)

    patch = Image.fromarray(rgb_stretched[y0:y1, x0:x1], mode="RGB")
    dr = ImageDraw.Draw(patch)
    if polygon_px and len(polygon_px) >= 3:
        pts = [(px - x0, py - y0) for px, py in polygon_px]
        dr.line(pts + [pts[0]], fill=(0, 245, 255), width=2)
    else:
        rx0, ry0 = max(0, int(bbox_px[0]) - x0), max(0, int(bbox_px[1]) - y0)
        rx1, ry1 = min(patch.width - 1, int(bbox_px[2]) - x0), min(patch.height - 1, int(bbox_px[3]) - y0)
        dr.rectangle([rx0, ry0, rx1, ry1], outline=(0, 245, 255), width=2)

    scale = min(1.0, max_side / max(patch.width, patch.height, 1))
    if scale < 1.0:
        patch = patch.resize((max(32, int(patch.width * scale)), max(32, int(patch.height * scale))), Image.LANCZOS)

    buf = io.BytesIO()
    patch.save(buf, format="PNG", optimize=True)
    return base64.b64encode(buf.getvalue()).decode("ascii")


def _parse_vlm_json(text: str) -> dict[str, Any]:
    raw = (text or "").strip()
    if "```" in raw:
        for chunk in raw.split("```"):
            c = chunk.strip()
            if c.startswith("json"):
                c = c[4:].strip()
            if c.startswith("{") and c.endswith("}"):
                raw = c
                break
    start = raw.find("{")
    end = raw.rfind("}")
    if start >= 0 and end > start:
        raw = raw[start:end + 1]
    parsed = json.loads(raw)
    cls = str(parsed.get("classe") or "evidencia_insuficiente").strip().lower()
    if cls not in ALLOWED_CLASSES:
        cls = "evidencia_insuficiente"
    try:
        conf = max(0.0, min(1.0, float(parsed.get("confianca", 0.0))))
    except (TypeError, ValueError):
        conf = 0.0
    if cls == "evidencia_insuficiente":
        conf = 0.0
    return {
        "classe": cls,
        "confianca": round(conf, 3),
        "justificativa": str(parsed.get("justificativa") or "").strip()[:280],
    }


def _build_user_prompt(doubt: dict[str, Any]) -> str:
    summary = {
        "area_ha": doubt.get("hectares"),
        "classe_base_mapbiomas": doubt.get("from"),
        "hipotese_deterministica": doubt.get("to"),
        "fft_log_z": doubt.get("fft_log_z"),
        "fft_conc": doubt.get("fft_conc"),
        "coerencia_direcional": doubt.get("coherence"),
        "espacamento_estimado_m": doubt.get("row_spacing_m"),
        "fracao_verde_ano_todo_s2": doubt.get("stable_green_frac"),
        "fracao_irrigada_seca_s2": doubt.get("irrigated_frac"),
        "fracao_lavoura_anual_10m": doubt.get("annual_crop_frac"),
    }
    return (
        "Imagem CBERS-4A WPM 2 m (CC-BY 4.0, INPE/BDC). A área em dúvida está marcada pelo contorno ciano.\n"
        f"Indicadores espectrais/fenológicos auxiliares: {json.dumps(summary, ensure_ascii=False)}\n"
        "Classifique a cobertura predominante dentro do contorno ciano ou declare evidencia_insuficiente."
    )


def call_anthropic_vlm(
    image_b64: str,
    prompt_text: str,
    *,
    model: str,
    api_key: str,
    timeout_s: float = 35.0,
) -> dict[str, Any]:
    """Chama a API oficial da Anthropic (SDK instalado no SiSFarm) respeitando as regras de `ai_models.py`."""
    import anthropic

    t0 = time.monotonic()
    client = anthropic.Anthropic(api_key=api_key, timeout=timeout_s, max_retries=1)
    tool_schema = {
        "type": "object",
        "properties": {
            "classe": {"type": "string", "enum": sorted(ALLOWED_CLASSES)},
            "confianca": {"type": "number", "minimum": 0.0, "maximum": 1.0},
            "justificativa": {"type": "string"},
        },
        "required": ["classe", "confianca", "justificativa"],
    }
    params: dict[str, Any] = {
        "model": model,
        "max_tokens": 1200,
        "system": SYSTEM_PROMPT + "\n\nResponda sempre chamando a ferramenta classificar_mancha_sisgeo.",
        "messages": [
            {
                "role": "user",
                "content": [
                    {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": image_b64}},
                    {"type": "text", "text": prompt_text},
                ],
            }
        ],
        "tools": [{
            "name": "classificar_mancha_sisgeo",
            "description": "Registra a classificação da mancha duvidosa ou declara evidencia_insuficiente.",
            "input_schema": tool_schema,
        }],
        "tool_choice": ai_models.anthropic_tool_choice(model, "classificar_mancha_sisgeo"),
    }
    if model.startswith(("claude-opus-5", "claude-fable-5", "claude-sonnet-5-5")):
        params.update(betas=["server-side-fallback-2026-07-01"], fallbacks="default")
        response = client.beta.messages.create(**params)
    else:
        response = client.messages.create(**params)

    payload: dict[str, Any] | None = None
    for block in (response.content or []):
        if getattr(block, "type", None) == "tool_use" and getattr(block, "name", "") == "classificar_mancha_sisgeo":
            payload = getattr(block, "input", None)
            break
    if isinstance(payload, dict):
        parsed = _parse_vlm_json(json.dumps(payload, ensure_ascii=False))
    else:
        text = "".join(getattr(b, "text", "") for b in (response.content or []) if getattr(b, "type", None) == "text")
        parsed = _parse_vlm_json(text)
    usage = getattr(response, "usage", None)
    in_tok = int(getattr(usage, "input_tokens", 0) or 0)
    out_tok = int(getattr(usage, "output_tokens", 0) or 0)

    return {
        "ok": True,
        "provider": "anthropic",
        "model": model,
        "classe": parsed["classe"],
        "confianca": parsed["confianca"],
        "justificativa": parsed["justificativa"],
        "status": "incerto" if parsed["classe"] == "evidencia_insuficiente" else "resolvido_ia",
        "input_tokens": in_tok,
        "output_tokens": out_tok,
        "cost_usd": estimate_cost_usd(model, in_tok, out_tok),
        "latency_s": round(time.monotonic() - t0, 2),
    }


def resolve_inconclusive_doubts(
    doubts: list[dict[str, Any]],
    rgb_stretched: np.ndarray | None,
    *,
    max_items: int = 3,
    allow_opus_escalation: bool | None = None,
    escalation_threshold: float = 0.75,
    caller: Any = None,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Resolve apenas dúvidas inconclusivas com o Claude Haiku. A segunda etapa, com o Opus, fica desligada (ver opus_enabled).

    Nunca utiliza GPT-4o-mini ou imagens Google/Esri. Se não houver chave Anthropic ou imagem CBERS 2 m,
    preserva as dúvidas como `incerto` sem interromper a análise.
    """
    eligible = [d for d in doubts if d.get("status") == "ia" and d.get("bbox_px")]
    if not eligible or rgb_stretched is None:
        return {"ran": False, "resolved": [], "total_cost_usd": 0.0, "total_latency_s": 0.0, "escalations": 0}

    api_key, fast_model, opus_model = resolve_vision_ai_config(settings)
    if caller is None and not api_key:
        return {
            "ran": False,
            "reason": "sem_chave_anthropic",
            "resolved": [],
            "total_cost_usd": 0.0,
            "total_latency_s": 0.0,
            "escalations": 0,
        }

    if allow_opus_escalation is None:
        allow_opus_escalation = opus_enabled(settings)
    fn = caller or call_anthropic_vlm
    resolved: list[dict[str, Any]] = []
    total_cost = 0.0
    total_lat = 0.0
    escalations = 0

    for item in eligible[:max_items]:
        img_b64 = crop_inconclusive_png_b64(rgb_stretched, item["bbox_px"])
        prompt = _build_user_prompt(item)
        try:
            first = fn(img_b64, prompt, model=fast_model, api_key=api_key or "mock")
        except Exception as exc:
            logger.warning("IA multimodal (Haiku) indisponível para dúvida %s: %s", item.get("id"), exc)
            resolved.append({
                "doubt_id": item.get("id"),
                "status": "incerto",
                "classe": "evidencia_insuficiente",
                "confianca": 0.0,
                "justificativa": "IA multimodal temporariamente indisponível; manter como dúvida para conferência manual.",
                "escalated": False,
                "error": type(exc).__name__,
            })
            continue

        total_cost += float(first.get("cost_usd") or 0.0)
        total_lat += float(first.get("latency_s") or 0.0)
        stage1_rec = {
            "model": first["model"],
            "classe": first["classe"],
            "confianca": first["confianca"],
            "cost_usd": first["cost_usd"],
        }
        final = dict(first)
        final["escalated"] = False
        final["stages"] = [stage1_rec]

        needs_escalation = (
            allow_opus_escalation
            and opus_model != fast_model
            and (first["classe"] == "evidencia_insuficiente" or float(first.get("confianca") or 0.0) < escalation_threshold)
        )
        if needs_escalation:
            try:
                second = fn(img_b64, prompt, model=opus_model, api_key=api_key or "mock")
                escalations += 1
                total_cost += float(second.get("cost_usd") or 0.0)
                total_lat += float(second.get("latency_s") or 0.0)
                final = dict(second)
                final["escalated"] = True
                final["stages"] = [
                    stage1_rec,
                    {
                        "model": second["model"],
                        "classe": second["classe"],
                        "confianca": second["confianca"],
                        "cost_usd": second["cost_usd"],
                    },
                ]
            except Exception as exc:
                logger.warning("Escalonamento Opus falhou para dúvida %s: %s", item.get("id"), exc)

        final["doubt_id"] = item.get("id")
        final["image_license"] = "CC-BY 4.0 (CBERS-4A WPM 2 m, INPE/BDC)"
        resolved.append(final)

    return {
        "ran": True,
        "provider": "anthropic",
        "fast_model": fast_model,
        "opus_model": opus_model,
        "resolved": resolved,
        "total_cost_usd": round(total_cost, 6),
        "total_latency_s": round(total_lat, 2),
        "escalations": escalations,
    }
