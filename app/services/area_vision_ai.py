"""Escalonamento para IA multimodal (Etapa 6 do SiSGeo) exclusivamente para manchas inconclusivas.

Regras permanentes:
1. Só é acionado após o detector determinístico (`area_vision.py`) marcar uma mancha como `inconclusivo`
   (nunca roda em áreas já decididas com alta confiança).
2. Envia EXCLUSIVAMENTE recorte da imagem CBERS-4A WPM 2 m (INPE/BDC, CC-BY 4.0) + resumo numérico
   (FFT, coerência, espaçamento, fenologia Sentinel-2). Nunca usa imagens Google ou Esri.
3. Política em cascata de custo controlado:
   - 1º estágio (econômico): `gpt-4o-mini` (OpenAI) ou `claude-haiku-4-5` (Anthropic);
   - 2º estágio (escalonamento): `claude-opus-4-6` (ou modelo configurado em `SISGEO_VISION_ESCALATION_MODEL`)
     SOMENTE quando o modelo econômico retornar `evidencia_insuficiente` ou confiança < `0.75` e o escalonamento
     estiver habilitado.
4. A IA pode — e deve quando a evidência visual não for clara — responder `evidencia_insuficiente`
   (`status: "incerto"`), preservando o princípio de nunca chutar nem alterar números sem confirmação do usuário.
5. Isolamento total de falhas: timeout, falta de chave ou erro de API nunca derrubam a conferência.
"""
from __future__ import annotations

import base64
import io
import json
import logging
import os
import time
from typing import Any

import httpx
import numpy as np
from PIL import Image, ImageDraw

logger = logging.getLogger(__name__)

ECONOMIC_OPENAI_MODEL = os.getenv("SISGEO_VISION_ECONOMIC_OPENAI_MODEL", "gpt-4o-mini")
ECONOMIC_ANTHROPIC_MODEL = os.getenv("SISGEO_VISION_ECONOMIC_ANTHROPIC_MODEL", "claude-haiku-4-5-20251001")
OPUS_ANTHROPIC_MODEL = os.getenv("SISGEO_VISION_OPUS_MODEL", "claude-opus-4-6")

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

# Preços referenciais públicos (US$ por 1 milhão de tokens) para estimativa de custo no benchmark
PRICE_PER_1M_TOKENS: dict[str, tuple[float, float]] = {
    "gpt-4o-mini": (0.15, 0.60),
    "gpt-4.1-mini": (0.40, 1.60),
    "claude-3-5-haiku-latest": (0.80, 4.00),
    "claude-haiku-4-5-20251001": (1.00, 5.00),
    "claude-sonnet-4-5-20250929": (3.00, 15.00),
    "claude-opus-4-1-20250805": (15.00, 75.00),
    "claude-opus-4-5-20251101": (5.00, 25.00),
    "claude-opus-4-6": (5.00, 25.00),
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


def estimate_cost_usd(model: str, input_tokens: int, output_tokens: int) -> float:
    in_p, out_p = PRICE_PER_1M_TOKENS.get(model, (1.0, 5.0))
    return round((input_tokens * in_p + output_tokens * out_p) / 1_000_000.0, 6)


def crop_inconclusive_png_b64(
    rgb_stretched: np.ndarray,
    bbox_px: list[int],
    polygon_px: list[tuple[float, float]] | None = None,
    *,
    pad_px: int = 48,
    max_side: int = 512,
) -> str:
    """Recorta a região da dúvida diretamente da imagem CBERS-4A 2 m (CC-BY 4.0) com contorno ciano e devolve PNG base64."""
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


def call_vlm_provider(
    image_b64: str,
    prompt_text: str,
    *,
    provider: str,
    model: str,
    api_key: str,
    client: httpx.Client | None = None,
    timeout_s: float = 35.0,
) -> dict[str, Any]:
    """Chama OpenAI ou Anthropic via HTTP com resposta estruturada e contabiliza tokens, custo e latência."""
    t0 = time.monotonic()
    own_client = client is None
    http = client or httpx.Client(timeout=httpx.Timeout(timeout_s, connect=10.0))
    try:
        if provider == "openai":
            resp = http.post(
                "https://api.openai.com/v1/chat/completions",
                headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
                json={
                    "model": model,
                    "temperature": 0.0,
                    "max_tokens": 220,
                    "response_format": {"type": "json_object"},
                    "messages": [
                        {"role": "system", "content": SYSTEM_PROMPT},
                        {
                            "role": "user",
                            "content": [
                                {"type": "text", "text": prompt_text},
                                {"type": "image_url", "image_url": {"url": f"data:image/png;base64,{image_b64}", "detail": "high"}},
                            ],
                        },
                    ],
                },
            )
            resp.raise_for_status()
            body = resp.json()
            text = body["choices"][0]["message"]["content"]
            usage = body.get("usage") or {}
            in_tok = int(usage.get("prompt_tokens") or 0)
            out_tok = int(usage.get("completion_tokens") or 0)
        elif provider == "anthropic":
            resp = http.post(
                "https://api.anthropic.com/v1/messages",
                headers={
                    "x-api-key": api_key,
                    "anthropic-version": "2023-06-01",
                    "Content-Type": "application/json",
                },
                json={
                    "model": model,
                    "max_tokens": 260,
                    "temperature": 0.0,
                    "system": SYSTEM_PROMPT,
                    "messages": [
                        {
                            "role": "user",
                            "content": [
                                {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": image_b64}},
                                {"type": "text", "text": prompt_text},
                            ],
                        }
                    ],
                },
            )
            resp.raise_for_status()
            body = resp.json()
            text = "".join(b.get("text", "") for b in (body.get("content") or []) if b.get("type") == "text")
            usage = body.get("usage") or {}
            in_tok = int(usage.get("input_tokens") or 0)
            out_tok = int(usage.get("output_tokens") or 0)
        else:
            raise ValueError(f"Provedor VLM não suportado: {provider}")

        parsed = _parse_vlm_json(text)
        return {
            "ok": True,
            "provider": provider,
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
    finally:
        if own_client:
            http.close()


def resolve_inconclusive_doubts(
    doubts: list[dict[str, Any]],
    rgb_stretched: np.ndarray | None,
    *,
    max_items: int = 3,
    allow_opus_escalation: bool = True,
    escalation_threshold: float = 0.75,
    caller: Any = None,
) -> dict[str, Any]:
    """Resolve apenas dúvidas marcadas como inconclusivas em cascata (modelo econômico -> Opus se incerto).

    Se não houver imagem CBERS 2 m ou chaves configuradas, preserva as dúvidas como `incerto` sem erro.
    """
    eligible = [d for d in doubts if d.get("status") == "ia" and d.get("bbox_px")]
    if not eligible or rgb_stretched is None:
        return {"ran": False, "resolved": [], "total_cost_usd": 0.0, "total_latency_s": 0.0, "escalations": 0}

    oai_key = (os.getenv("OPENAI_API_KEY") or "").strip()
    anth_key = (os.getenv("ANTHROPIC_API_KEY") or "").strip()
    if caller is None and not oai_key and not anth_key:
        return {"ran": False, "reason": "sem_chave_ia", "resolved": [], "total_cost_usd": 0.0, "total_latency_s": 0.0, "escalations": 0}

    fn = caller or call_vlm_provider
    # Prioriza Claude Haiku 4.5 no estágio econômico (benchmark real: 4/4 acertos, $0.0015/dúvida); fallback gpt-4o-mini
    econ_provider, econ_model, econ_key = (
        ("anthropic", ECONOMIC_ANTHROPIC_MODEL, anth_key) if anth_key else ("openai", ECONOMIC_OPENAI_MODEL, oai_key)
    )

    resolved: list[dict[str, Any]] = []
    total_cost = 0.0
    total_lat = 0.0
    escalations = 0

    for item in eligible[:max_items]:
        img_b64 = crop_inconclusive_png_b64(rgb_stretched, item["bbox_px"])
        prompt = _build_user_prompt(item)
        try:
            first = fn(img_b64, prompt, provider=econ_provider, model=econ_model, api_key=econ_key)
        except Exception as exc:
            logger.warning("IA multimodal (estágio econômico) indisponível para dúvida %s: %s", item.get("id"), exc)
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
        final = dict(first)
        final["escalated"] = False
        final["stages"] = [{"model": first["model"], "classe": first["classe"], "confianca": first["confianca"], "cost_usd": first["cost_usd"]}]

        needs_escalation = (
            allow_opus_escalation
            and (anth_key or caller is not None)
            and (first["classe"] == "evidencia_insuficiente" or float(first.get("confianca") or 0.0) < escalation_threshold)
        )
        if needs_escalation:
            try:
                second = fn(img_b64, prompt, provider="anthropic", model=OPUS_ANTHROPIC_MODEL, api_key=anth_key or "mock")
                escalations += 1
                total_cost += float(second.get("cost_usd") or 0.0)
                total_lat += float(second.get("latency_s") or 0.0)
                final = dict(second)
                final["escalated"] = True
                final["stages"] = first["stages"] if "stages" in first else [
                    {"model": first["model"], "classe": first["classe"], "confianca": first["confianca"], "cost_usd": first["cost_usd"]},
                    {"model": second["model"], "classe": second["classe"], "confianca": second["confianca"], "cost_usd": second["cost_usd"]},
                ]
            except Exception as exc:
                logger.warning("Escalonamento Opus falhou para dúvida %s: %s", item.get("id"), exc)

        final["doubt_id"] = item.get("id")
        final["image_license"] = "CC-BY 4.0 (CBERS-4A WPM 2 m, INPE/BDC)"
        resolved.append(final)

    return {
        "ran": True,
        "resolved": resolved,
        "total_cost_usd": round(total_cost, 6),
        "total_latency_s": round(total_lat, 2),
        "escalations": escalations,
    }
