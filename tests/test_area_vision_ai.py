"""Testes automatizados do escalonamento multimodal VLM (Etapa 6)."""
from __future__ import annotations

import numpy as np

from app.services import area_vision_ai as vai


def test_vlm_json_parser_enforces_allowed_classes_and_evidencia_insuficiente():
    ok = vai._parse_vlm_json('```json\n{"classe": "lavoura_perene", "confianca": 0.88, "justificativa": "Fileiras paralelas."}\n```')
    assert ok == {"classe": "lavoura_perene", "confianca": 0.88, "justificativa": "Fileiras paralelas."}

    unknown = vai._parse_vlm_json('{"classe": "banana_espacial", "confianca": 0.99, "justificativa": "chute"}')
    assert unknown["classe"] == "evidencia_insuficiente" and unknown["confianca"] == 0.0

    insuf = vai._parse_vlm_json('{"classe": "evidencia_insuficiente", "confianca": 0.6, "justificativa": "Nuvem fina"}')
    assert insuf["classe"] == "evidencia_insuficiente" and insuf["confianca"] == 0.0


def test_resolve_inconclusive_uses_economic_first_and_escalates_only_when_uncertain():
    rgb = np.full((256, 256, 3), 120, dtype=np.uint8)
    doubts = [
        {"id": "dv1", "status": "ia", "hectares": 4.5, "from": "pastagem", "to": "lavoura_perene", "bbox_px": [20, 20, 100, 100]},
        {"id": "dv2", "status": "ia", "hectares": 2.1, "from": "mosaico", "to": "lavoura_perene", "bbox_px": [110, 110, 190, 190]},
        {"id": "dv3", "status": "incerto", "hectares": 1.0, "bbox_px": [10, 10, 40, 40]},  # não vai à IA
    ]
    calls = []

    def fake_caller(img_b64, prompt, *, provider, model, api_key):
        calls.append((provider, model))
        assert len(img_b64) > 50 and "CC-BY 4.0" in prompt
        # 1ª dúvida: modelo econômico resolve com alta confiança (0.86) -> NÃO escalona para Opus!
        if "4.5" in prompt:
            return {
                "ok": True, "provider": provider, "model": model,
                "classe": "vegetacao", "confianca": 0.86, "justificativa": "Mata nativa irregular.",
                "status": "resolvido_ia", "input_tokens": 900, "output_tokens": 60, "cost_usd": 0.0002, "latency_s": 1.1,
            }
        # 2ª dúvida: modelo econômico declara evidencia_insuficiente -> ESCALONA para Opus, que também pode devolver evidencia_insuficiente
        if provider != "anthropic" or "opus" not in model:
            return {
                "ok": True, "provider": provider, "model": model,
                "classe": "evidencia_insuficiente", "confianca": 0.0, "justificativa": "Sombra parcial.",
                "status": "incerto", "input_tokens": 900, "output_tokens": 50, "cost_usd": 0.0002, "latency_s": 1.0,
            }
        return {
            "ok": True, "provider": provider, "model": model,
            "classe": "evidencia_insuficiente", "confianca": 0.0, "justificativa": "Sem evidência suficiente a 2 m.",
            "status": "incerto", "input_tokens": 1100, "output_tokens": 70, "cost_usd": 0.018, "latency_s": 3.4,
        }

    out = vai.resolve_inconclusive_doubts(doubts, rgb, caller=fake_caller)
    assert out["ran"] is True and out["escalations"] == 1
    assert len(out["resolved"]) == 2
    assert out["resolved"][0]["doubt_id"] == "dv1" and out["resolved"][0]["escalated"] is False and out["resolved"][0]["classe"] == "vegetacao"
    assert out["resolved"][1]["doubt_id"] == "dv2" and out["resolved"][1]["escalated"] is True and out["resolved"][1]["status"] == "incerto"
    assert len(calls) == 3  # 2 econômicos + 1 Opus (apenas na dúvida incerta)


def test_resolve_inconclusive_handles_api_error_gracefully():
    rgb = np.full((128, 128, 3), 100, dtype=np.uint8)
    doubts = [{"id": "dv1", "status": "ia", "hectares": 3.0, "bbox_px": [10, 10, 80, 80]}]

    def failing(*a, **k):
        raise TimeoutError("API lenta")

    out = vai.resolve_inconclusive_doubts(doubts, rgb, caller=failing)
    assert out["ran"] is True
    assert out["resolved"][0]["status"] == "incerto"
    assert out["resolved"][0]["classe"] == "evidencia_insuficiente"
    assert out["resolved"][0]["error"] == "TimeoutError"
