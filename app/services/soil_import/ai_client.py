"""Cliente híbrido de IA para leitura estruturada de laudos de solo (OpenAI e Anthropic).

Reutiliza a infraestrutura de IA já existente no SiSFarm, priorizando modelos econômicos e
escalando para modelos avançados apenas quando a extração retorna baixa confiabilidade ou
falha estrutural.
"""
from __future__ import annotations

import base64
import json
import logging
import os
import time
from dataclasses import dataclass
from typing import Any

from app.core.config import Settings, get_settings
from app.services.soil_import.schema import ExtractedReport, SYSTEM_EXTRACTION_PROMPT

logger = logging.getLogger(__name__)

# Custos aproximados em USD por 1M de tokens (entrada, saída) para controle de consumo.
_PRICING_PER_1M: dict[str, tuple[float, float]] = {
    "gpt-4o-mini": (0.15, 0.60),
    "gpt-4o": (2.50, 10.00),
    "gpt-5-mini": (0.25, 2.00),
    "gpt-5": (1.25, 10.00),
    "claude-haiku-4-5": (0.80, 4.00),
    "claude-sonnet-4-5": (3.00, 15.00),
    "claude-opus-5-5": (5.00, 25.00),
}


@dataclass
class AiExtractionResult:
    report: ExtractedReport
    provider: str
    model: str
    extraction_mode: str  # local_text | multimodal_vision
    escalated: bool = False
    prompt_tokens: int = 0
    completion_tokens: int = 0
    estimated_cost_usd: float = 0.0
    duration_ms: float = 0.0


def _estimate_cost(model: str, prompt_tokens: int, completion_tokens: int) -> float:
    m = (model or "").lower()
    in_rate, out_rate = (0.30, 1.20)
    for key, rates in _PRICING_PER_1M.items():
        if m.startswith(key):
            in_rate, out_rate = rates
            break
    cost = (prompt_tokens * in_rate + completion_tokens * out_rate) / 1_000_000.0
    return round(cost, 6)


def resolve_ai_config(settings: Settings | None = None) -> tuple[str, str, str, str]:
    """Retorna ``(provider, api_key, fast_model, strong_model)``.

    Levanta ValueError com mensagem clara em pt-BR se nenhum provedor estiver configurado.
    """
    cfg = settings or get_settings()
    openai_key = (os.getenv("OPENAI_API_KEY") or cfg.openai_api_key or "").strip()
    anthropic_key = (os.getenv("ANTHROPIC_API_KEY") or "").strip()

    preferred = (
        os.getenv("SOIL_IMPORT_PROVIDER")
        or cfg.soil_import_provider
        or os.getenv("ASSISTANT_PROVIDER")
        or ""
    ).strip().lower()

    if preferred == "anthropic" and anthropic_key:
        provider = "anthropic"
    elif preferred == "openai" and openai_key:
        provider = "openai"
    elif openai_key:
        provider = "openai"
    elif anthropic_key:
        provider = "anthropic"
    else:
        raise ValueError(
            "A leitura automática com IA ainda não está configurada neste ambiente. "
            "Você pode preencher o laudo manualmente ou pedir ao administrador para ativar a chave de IA."
        )

    if provider == "openai":
        fast = (os.getenv("SOIL_IMPORT_FAST_MODEL") or cfg.soil_import_fast_model or "gpt-4o-mini").strip()
        strong = (os.getenv("SOIL_IMPORT_STRONG_MODEL") or cfg.soil_import_strong_model or "gpt-4o").strip()
        return provider, openai_key, fast, strong

    assistant_model = (os.getenv("ANTHROPIC_ASSISTANT_MODEL") or "").strip()
    fast = (os.getenv("SOIL_IMPORT_FAST_MODEL") or cfg.soil_import_fast_model or "claude-haiku-4-5").strip()
    strong = (
        os.getenv("SOIL_IMPORT_STRONG_MODEL")
        or cfg.soil_import_strong_model
        or assistant_model
        or "claude-sonnet-4-5"
    ).strip()
    return provider, anthropic_key, fast, strong


def _needs_escalation(report: ExtractedReport, *, expect_samples: bool) -> bool:
    if report.document_type == "not_soil_report":
        return False
    if expect_samples and not report.samples:
        return True
    if report.overall_confidence == "low":
        return True
    measurements = [m for s in report.samples for m in s.measurements]
    if not measurements and expect_samples:
        return True
    if measurements:
        low_ratio = sum(1 for m in measurements if m.confidence == "low") / len(measurements)
        if low_ratio > 0.35:
            return True
    return False


def _user_instruction(*, filename: str, mode: str, text_content: str | None = None) -> str:
    header = (
        f"Arquivo enviado: {filename}\n"
        "Extraia todas as amostras válidas deste laudo de solo (químico, físico e/ou granulométrico), "
        "preservando exatamente os valores originais, unidades, métodos de extração, datas, profundidades "
        "e referências cruzadas de códigos entre parênteses.\n"
        "Lembre-se: NÃO faça conversões, NÃO some H+Al por conta própria, NÃO converta '-' em 0 e NÃO gere recomendações."
    )
    if mode == "local_text" and text_content:
        return f"{header}\n\nTEXTO E TABELAS EXTRAÍDOS DO PDF:\n{text_content}"
    return f"{header}\n\nAnalise visualmente o documento anexado com máxima atenção ao alinhamento das colunas e linhas."


def _call_openai(
    *,
    api_key: str,
    model: str,
    filename: str,
    mode: str,
    text_content: str | None = None,
    image_media_type: str | None = None,
    image_b64: str | None = None,
    pdf_bytes: bytes | None = None,
    timeout: float = 55.0,
) -> tuple[ExtractedReport, int, int]:
    from openai import OpenAI

    client = OpenAI(api_key=api_key, timeout=timeout, max_retries=1)
    instruction = _user_instruction(filename=filename, mode=mode, text_content=text_content)

    user_content: Any
    if mode == "local_text":
        user_content = instruction
    else:
        parts: list[dict[str, Any]] = []
        if image_b64 and image_media_type:
            parts.append({
                "type": "image_url",
                "image_url": {"url": f"data:{image_media_type};base64,{image_b64}", "detail": "high"},
            })
        elif pdf_bytes:
            b64_pdf = base64.b64encode(pdf_bytes).decode("ascii")
            parts.append({
                "type": "file",
                "file": {
                    "filename": filename or "laudo.pdf",
                    "file_data": f"data:application/pdf;base64,{b64_pdf}",
                },
            })
        parts.append({"type": "text", "text": instruction})
        user_content = parts

    kwargs: dict[str, Any] = {
        "model": model,
        "messages": [
            {"role": "system", "content": SYSTEM_EXTRACTION_PROMPT},
            {"role": "user", "content": user_content},
        ],
        "response_format": ExtractedReport,
        "max_completion_tokens": 4500,
    }
    if not model.startswith(("gpt-5", "o1", "o3", "o4")):
        kwargs["temperature"] = 0.0

    response = client.beta.chat.completions.parse(**kwargs)
    parsed = response.choices[0].message.parsed
    if parsed is None:
        raw_text = response.choices[0].message.content or "{}"
        parsed = ExtractedReport.model_validate_json(raw_text)

    usage = getattr(response, "usage", None)
    pt = int(getattr(usage, "prompt_tokens", 0) or 0)
    ct = int(getattr(usage, "completion_tokens", 0) or 0)
    return parsed, pt, ct


def _call_anthropic(
    *,
    api_key: str,
    model: str,
    filename: str,
    mode: str,
    text_content: str | None = None,
    image_media_type: str | None = None,
    image_b64: str | None = None,
    pdf_bytes: bytes | None = None,
    timeout: float = 65.0,
) -> tuple[ExtractedReport, int, int]:
    import anthropic

    client = anthropic.Anthropic(api_key=api_key, timeout=timeout, max_retries=1)
    instruction = _user_instruction(filename=filename, mode=mode, text_content=text_content)

    blocks: list[dict[str, Any]] = []
    if mode != "local_text":
        if image_b64 and image_media_type:
            blocks.append({
                "type": "image",
                "source": {"type": "base64", "media_type": image_media_type, "data": image_b64},
            })
        elif pdf_bytes:
            b64_pdf = base64.b64encode(pdf_bytes).decode("ascii")
            blocks.append({
                "type": "document",
                "source": {"type": "base64", "media_type": "application/pdf", "data": b64_pdf},
            })
    blocks.append({"type": "text", "text": instruction})

    tool_schema = ExtractedReport.model_json_schema()
    params: dict[str, Any] = {
        "model": model,
        "max_tokens": 4500,
        "system": SYSTEM_EXTRACTION_PROMPT,
        "messages": [{"role": "user", "content": blocks}],
        "tools": [{
            "name": "registrar_leitura_laudo",
            "description": "Registra a leitura estruturada em JSON dos dados encontrados no laudo de solo.",
            "input_schema": tool_schema,
        }],
        "tool_choice": {"type": "tool", "name": "registrar_leitura_laudo"},
    }
    if model.startswith(("claude-opus-5", "claude-fable-5", "claude-sonnet-5-5")):
        params.update(betas=["server-side-fallback-2026-07-01"], fallbacks="default")
        response = client.beta.messages.create(**params)
    else:
        response = client.messages.create(**params)

    payload: dict[str, Any] | None = None
    for block in response.content:
        if getattr(block, "type", None) == "tool_use" and getattr(block, "name", "") == "registrar_leitura_laudo":
            payload = block.input
            break
    if payload is None:
        text_parts = [b.text for b in response.content if getattr(b, "type", None) == "text"]
        payload = json.loads("\n".join(text_parts) or "{}")

    parsed = ExtractedReport.model_validate(payload)
    usage = getattr(response, "usage", None)
    pt = int(getattr(usage, "input_tokens", 0) or 0)
    ct = int(getattr(usage, "output_tokens", 0) or 0)
    return parsed, pt, ct


def _explain_error(provider: str, exc: Exception, model: str) -> str:
    if provider == "anthropic":
        from app.services.anthropic_adapter import explain_anthropic_error
        return explain_anthropic_error(exc, model)
    from app.services.stock_assistant import explain_openai_error
    return explain_openai_error(exc, model)


def interpret_soil_document(
    *,
    filename: str,
    mode: str,
    text_content: str | None = None,
    image_media_type: str | None = None,
    image_b64: str | None = None,
    pdf_bytes: bytes | None = None,
    expect_samples: bool = True,
    settings: Settings | None = None,
) -> AiExtractionResult:
    """Executa a interpretação estruturada do laudo com modelo econômico e fallback automático."""
    provider, api_key, fast_model, strong_model = resolve_ai_config(settings)
    caller = _call_openai if provider == "openai" else _call_anthropic

    started = time.perf_counter()
    total_pt = 0
    total_ct = 0
    total_cost = 0.0
    used_model = fast_model
    escalated = False

    def _invoke(target_model: str, target_mode: str) -> ExtractedReport:
        nonlocal total_pt, total_ct, total_cost, used_model
        used_model = target_model
        rep, pt, ct = caller(
            api_key=api_key,
            model=target_model,
            filename=filename,
            mode=target_mode,
            text_content=text_content if target_mode == "local_text" else None,
            image_media_type=image_media_type,
            image_b64=image_b64,
            pdf_bytes=pdf_bytes,
        )
        total_pt += pt
        total_ct += ct
        total_cost += _estimate_cost(target_model, pt, ct)
        return rep

    first_error: Exception | None = None
    report: ExtractedReport | None = None
    try:
        report = _invoke(fast_model, mode)
    except Exception as exc:
        first_error = exc
        logger.warning(
            "Leitura de laudo de solo falhou no modelo econômico %s (%s): %s",
            fast_model, type(exc).__name__, exc,
        )

    should_escalate = report is None or _needs_escalation(report, expect_samples=expect_samples)
    if should_escalate and strong_model and strong_model != fast_model:
        # Se estava em modo texto local e falhou/teve baixa confiança com PDF original disponível,
        # tenta leitura visual multimodal no modelo avançado!
        next_mode = "multimodal_vision" if (mode == "local_text" and pdf_bytes) else mode
        try:
            escalated = True
            report = _invoke(strong_model, next_mode)
            mode = next_mode
        except Exception as exc:
            logger.warning(
                "Leitura de laudo de solo falhou no modelo avançado %s (%s): %s",
                strong_model, type(exc).__name__, exc,
            )
            if report is None:
                raise ValueError(_explain_error(provider, exc, strong_model)) from None
    elif report is None and first_error is not None:
        raise ValueError(_explain_error(provider, first_error, fast_model)) from None

    assert report is not None
    return AiExtractionResult(
        report=report,
        provider=provider,
        model=used_model,
        extraction_mode=mode,
        escalated=escalated,
        prompt_tokens=total_pt,
        completion_tokens=total_ct,
        estimated_cost_usd=round(total_cost, 6),
        duration_ms=round((time.perf_counter() - started) * 1000.0, 1),
    )
