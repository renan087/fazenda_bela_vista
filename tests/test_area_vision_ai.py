"""Testes automatizados do escalonamento multimodal VLM integrado a `ai_models.py` (Haiku -> Opus)."""
from __future__ import annotations

import numpy as np

from app.services import ai_models
from app.services import area_vision_ai as vai


def test_vision_ai_uses_central_ai_models_haiku_and_opus_without_gpt4o_mini(monkeypatch):
    monkeypatch.delenv("SISGEO_VISION_FAST_MODEL", raising=False)
    monkeypatch.delenv("SISGEO_VISION_OPUS_MODEL", raising=False)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-ant-test")
    key, fast, opus = vai.resolve_vision_ai_config()
    assert key == "sk-ant-test"
    assert fast == ai_models.ANTHROPIC_FAST_DEFAULT and "haiku" in fast
    assert opus == ai_models.ANTHROPIC_OPUS_DEFAULT and "opus" in opus
    assert "gpt-4o-mini" not in fast and "gpt-4o-mini" not in opus
    assert vai.estimate_cost_usd(fast, 1_000_000, 0) == ai_models.rates(fast)[0]


def test_vlm_json_parser_enforces_allowed_classes_and_evidencia_insuficiente():
    ok = vai._parse_vlm_json('```json\n{"classe": "lavoura_perene", "confianca": 0.88, "justificativa": "Fileiras paralelas."}\n```')
    assert ok == {"classe": "lavoura_perene", "confianca": 0.88, "justificativa": "Fileiras paralelas."}

    unknown = vai._parse_vlm_json('{"classe": "banana_espacial", "confianca": 0.99, "justificativa": "chute"}')
    assert unknown["classe"] == "evidencia_insuficiente" and unknown["confianca"] == 0.0

    insuf = vai._parse_vlm_json('{"classe": "evidencia_insuficiente", "confianca": 0.6, "justificativa": "Nuvem fina"}')
    assert insuf["classe"] == "evidencia_insuficiente" and insuf["confianca"] == 0.0


def test_resolve_inconclusive_uses_haiku_first_and_escalates_only_when_uncertain(monkeypatch):
    monkeypatch.delenv("SISGEO_VISION_FAST_MODEL", raising=False)
    monkeypatch.delenv("SISGEO_VISION_OPUS_MODEL", raising=False)
    rgb = np.full((256, 256, 3), 120, dtype=np.uint8)
    doubts = [
        {"id": "dv1", "status": "ia", "hectares": 4.5, "from": "pastagem", "to": "lavoura_perene", "bbox_px": [20, 20, 100, 100]},
        {"id": "dv2", "status": "ia", "hectares": 2.1, "from": "mosaico", "to": "lavoura_perene", "bbox_px": [110, 110, 190, 190]},
        {"id": "dv3", "status": "incerto", "hectares": 1.0, "bbox_px": [10, 10, 40, 40]},  # não vai à IA
    ]
    calls = []

    def fake_caller(img_b64, prompt, *, model, api_key):
        calls.append(model)
        assert len(img_b64) > 50 and "CC-BY 4.0" in prompt
        # 1ª dúvida: Claude Haiku resolve com alta confiança (0.86) -> NÃO escalona para Opus!
        if "4.5" in prompt:
            return {
                "ok": True, "provider": "anthropic", "model": model,
                "classe": "vegetacao", "confianca": 0.86, "justificativa": "Mata nativa irregular.",
                "status": "resolvido_ia", "input_tokens": 900, "output_tokens": 60,
                "cost_usd": vai.estimate_cost_usd(model, 900, 60), "latency_s": 1.1,
            }
        # 2ª dúvida: Haiku declara evidencia_insuficiente -> escalona EXCLUSIVAMENTE para Claude Opus
        if "haiku" in model:
            return {
                "ok": True, "provider": "anthropic", "model": model,
                "classe": "evidencia_insuficiente", "confianca": 0.0, "justificativa": "Sombra parcial.",
                "status": "incerto", "input_tokens": 900, "output_tokens": 50,
                "cost_usd": vai.estimate_cost_usd(model, 900, 50), "latency_s": 1.0,
            }
        return {
            "ok": True, "provider": "anthropic", "model": model,
            "classe": "evidencia_insuficiente", "confianca": 0.0, "justificativa": "Sem evidência suficiente a 2 m.",
            "status": "incerto", "input_tokens": 1100, "output_tokens": 70,
            "cost_usd": vai.estimate_cost_usd(model, 1100, 70), "latency_s": 3.4,
        }

    # Padrão do SiSGeo: só o Haiku. A dúvida que ele não resolve continua como dúvida.
    only_haiku = vai.resolve_inconclusive_doubts(doubts, rgb, caller=fake_caller)
    assert only_haiku["escalations"] == 0 and calls == [ai_models.ANTHROPIC_FAST_DEFAULT] * 2
    assert only_haiku["resolved"][1]["status"] == "incerto"
    calls.clear()

    out = vai.resolve_inconclusive_doubts(doubts, rgb, caller=fake_caller, allow_opus_escalation=True)
    assert out["ran"] is True and out["provider"] == "anthropic" and out["escalations"] == 1
    assert calls == [ai_models.ANTHROPIC_FAST_DEFAULT, ai_models.ANTHROPIC_FAST_DEFAULT, ai_models.ANTHROPIC_OPUS_DEFAULT]
    assert len(out["resolved"]) == 2
    assert out["resolved"][0]["doubt_id"] == "dv1" and out["resolved"][0]["escalated"] is False and out["resolved"][0]["classe"] == "vegetacao"
    assert out["resolved"][1]["doubt_id"] == "dv2" and out["resolved"][1]["escalated"] is True and out["resolved"][1]["status"] == "incerto"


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


def test_fast_model_is_always_a_haiku(monkeypatch):
    monkeypatch.setenv("SISGEO_VISION_FAST_MODEL", "claude-opus-5-5")
    assert vai.resolve_vision_ai_config()[1] == ai_models.ANTHROPIC_FAST_DEFAULT
    monkeypatch.setenv("SISGEO_VISION_FAST_MODEL", "claude-haiku-4-5")
    assert vai.resolve_vision_ai_config()[1] == "claude-haiku-4-5"


def test_prancha_visual_v2_works_with_temporal_data_even_without_cbers(monkeypatch):
    """Prancha Visual v2 (Sentinel-2 + Radar Sentinel-1) resolve dúvidas no Haiku mesmo se o CBERS 2 m estiver fora do ar."""
    square = {
        "type": "Polygon",
        "coordinates": [[[-43.46, -13.95], [-43.45, -13.95], [-43.45, -13.94], [-43.46, -13.94], [-43.46, -13.95]]],
    }
    gh, gw = 40, 40
    temporal = {
        "available": True,
        "bounds": (-43.465, -13.955, -43.445, -13.935),
        "grid_shape": (gh, gw),
        "inside": np.ones((gh, gw), dtype=bool),
        "s2": {
            "available": True,
            "dates": ["2026-03-11", "2026-09-04", "2026-12-06"],
            "rgb": np.full((3, gh, gw, 3), 110, dtype=np.uint8),
            "ndvi": np.stack([np.full((gh, gw), v, dtype=np.float32) for v in (0.84, 0.22, 0.19)], axis=0),
            "evi2": np.stack([np.full((gh, gw), v, dtype=np.float32) for v in (0.55, 0.14, 0.12)], axis=0),
            "bsi": np.stack([np.full((gh, gw), v, dtype=np.float32) for v in (-0.18, 0.26, 0.31)], axis=0),
            "farm_ref_ndvi": [0.85, 0.30, 0.74],
            "farm_ref_evi2": [0.58, 0.18, 0.45],
        },
        "s1": {
            "available": True,
            "dates": ["2026-10-01", "2026-12-12"],
            "vh_db": np.full((gh, gw), -21.5, dtype=np.float32),
            "vv_db": np.full((gh, gw), -13.5, dtype=np.float32),
            "vh_vv": np.full((gh, gw), -8.0, dtype=np.float32),
            "farm_vh_med": -16.0,
        },
    }
    doubts = [{
        "id": "dc1",
        "from": "vegetacao",
        "to": "lavoura",
        "kind": "mudanca_recente",
        "hectares": 42.5,
        "status": "ia",
        "shape": square,
    }]
    seen_prompts: list[str] = []

    def fake_caller(img_b64, prompt, *, model, api_key):
        assert len(img_b64) > 500
        seen_prompts.append(prompt)
        return {
            "ok": True,
            "provider": "anthropic",
            "model": model,
            "classe": "lavoura",
            "confianca": 0.85,
            "justificativa": "Solo preparado na janela de chuvas (BSI 0,31) com radar VH baixo (-21,5 dB).",
            "status": "resolvido_ia",
            "input_tokens": 1200,
            "output_tokens": 80,
            "cost_usd": 0.00034,
            "latency_s": 1.2,
        }

    out = vai.resolve_inconclusive_doubts(doubts, None, temporal_data=temporal, caller=fake_caller)
    assert out["ran"] is True and len(out["resolved"]) == 1
    r0 = out["resolved"][0]
    assert r0["classe"] == "lavoura" and r0["board_mode"] == "prancha_multitemporal_v2"
    assert "Sentinel-2" in r0["image_license"] and "Sentinel-1" in r0["image_license"]
    assert "evidencia_temporal_12m" in seen_prompts[0] and "-21.5" in seen_prompts[0]
