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
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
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
    "Você é um engenheiro agrônomo fotointerpretador especialista em imagens orbitais brasileiras "
    "(CBERS-4A WPM 2 m, Sentinel-2 L2A multitemporal e Radar Sentinel-1 RTC VH/VV). "
    "Avalie APENAS a área destacada pelo contorno ciano na imagem (ou prancha visual multipainel) e os indicadores numéricos fornecidos.\n"
    "Critérios físicos para distinguir as classes principais:\n"
    "- lavoura / lavoura_perene: preparo de solo/solo exposto na janela de plantio (BSI alto / NDVI baixo quando a mata ao redor já reverdeceu), "
    "queda brusca de NDVI por colheita, geometria retilínea/pivô ou fileiras regulares em 2 m com verde mantido.\n"
    "- vegetacao: radar Sentinel-1 VH atual alto (tipicamente >= -16 dB = estrutura lenhosa em pé hoje), textura orgânica/irregular, "
    "acompanha ou supera o vigor de referência da fazenda nas águas sem preparo mecanizado.\n"
    "- pastagem: área aberta com radar VH atual baixo (tipicamente <= -17,5 dB), responde às chuvas sem solo arado prolongado, "
    "com vigor menor ou mais irregular que a mata nativa.\n"
    "Responda SOMENTE com um objeto JSON válido com as chaves:\n"
    '  "classe": uma entre ["lavoura_perene", "lavoura", "pastagem", "vegetacao", "silvicultura", "agua", "construcoes", "evidencia_insuficiente"],\n'
    '  "confianca": número entre 0.0 e 1.0,\n'
    '  "justificativa": frase curta em português do Brasil explicando o padrão visual e temporal observado.\n'
    "REGRA CRÍTICA: se a resolução, a sombra ou a mistura de cobertura não permitirem afirmar a classe com segurança, "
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


def _draw_mask_outline(img: Image.Image, mask_crop: np.ndarray, color: tuple[int, int, int] = (0, 245, 255), thickness: int = 2) -> None:
    eroded = mask_crop.copy()
    for _ in range(thickness):
        p = np.pad(eroded, 1, mode="constant", constant_values=False)
        eroded = p[1:-1, 1:-1] & p[:-2, 1:-1] & p[2:, 1:-1] & p[1:-1, :-2] & p[1:-1, 2:]
    border = mask_crop & (~eroded)
    if np.any(border):
        arr = np.asarray(img).copy()
        arr[border] = color
        img.paste(Image.fromarray(arr))


def _draw_scale_bar(dr: ImageDraw.ImageDraw, x: int, y: int, px_per_m: float, bar_m: int = 200) -> None:
    bar_px = max(24, min(140, int(round(bar_m * px_per_m))))
    dr.rectangle([x - 4, y - 16, x + bar_px + 8, y + 8], fill=(15, 21, 19))
    dr.rectangle([x, y, x + bar_px, y + 4], fill=(255, 255, 255))
    dr.text((x, y - 14), f"{bar_m} m", fill=(255, 255, 255))


def build_doubt_board_png_b64(
    doubt: dict[str, Any],
    *,
    rgb_stretched: np.ndarray | None = None,
    temporal_data: dict[str, Any] | None = None,
    poly_summary: dict[str, Any] | None = None,
) -> tuple[str, str]:
    """Monta a Prancha Visual v2 (CBERS 2 m CIELAB + épocas Sentinel-2 + Radar S1 VH atual + curva EVI2/NDVI/BSI).

    Retorna `(png_base64, image_license)`. Se `temporal_data` não estiver disponível, recua para o recorte
    simples CBERS 2 m (`crop_inconclusive_png_b64`), preservando 100% da retrocompatibilidade.
    """
    if not temporal_data or not temporal_data.get("available") or not poly_summary:
        if rgb_stretched is None or not doubt.get("bbox_px"):
            raise ValueError("Sem imagem CBERS 2 m nem evidência temporal para montar a prancha.")
        return (
            crop_inconclusive_png_b64(rgb_stretched, doubt["bbox_px"]),
            "CC-BY 4.0 (CBERS-4A WPM 2 m, INPE/BDC)",
        )

    from app.services import area_temporal_2026 as at

    gh, gw = temporal_data["grid_shape"]
    w, s, e, n = temporal_data["bounds"]
    x0, y0, x1, y1 = poly_summary["bbox_grid"]
    bw, bh = max(12, x1 - x0), max(12, y1 - y0)
    pad_x, pad_y = max(12, int(bw * 0.45)), max(12, int(bh * 0.45))
    cx0, cy0 = max(0, x0 - pad_x), max(0, y0 - pad_y)
    cx1, cy1 = min(gw, x1 + pad_x), min(gh, y1 + pad_y)
    pmask = poly_summary["mask"][cy0:cy1, cx0:cx1]
    crop_w_m = max(50.0, (cx1 - cx0) * ((e - w) / max(gw, 1)) * 111_320.0)

    tw, th = 300, 220
    canvas = Image.new("RGB", (960, 560), (248, 250, 247))
    dr = ImageDraw.Draw(canvas)
    ha_txt = f"{float(doubt.get('hectares') or 0):.1f} ha"
    dr.rectangle([0, 0, 960, 32], fill=(22, 32, 26))
    dr.text((12, 9), f"Prancha Visual SiSGeo ({ha_txt}) — Contorno ciano = area em duvida", fill=(255, 255, 255))

    m_rs = np.asarray(Image.fromarray(pmask.astype(np.uint8) * 255).resize((tw, th), Image.NEAREST)) > 127
    px_per_m = tw / crop_w_m
    bar_m = 500 if crop_w_m > 1600 else (200 if crop_w_m > 600 else 100)

    s2 = temporal_data.get("s2") or {}
    s1 = temporal_data.get("s1") or {}
    top_panels: list[tuple[str, Image.Image]] = []
    licenses: list[str] = []

    if rgb_stretched is not None and doubt.get("bbox_px"):
        licenses.append("CBERS-4A WPM 2 m (INPE/BDC, CC-BY 4.0)")
        h_c, w_c, _ = rgb_stretched.shape
        bx0, by0, bx1, by1 = [int(v) for v in doubt["bbox_px"]]
        pad_c = max(36, int(max(bx1 - bx0, by1 - by0) * 0.4))
        rx0, ry0 = max(0, bx0 - pad_c), max(0, by0 - pad_c)
        rx1, ry1 = min(w_c, bx1 + pad_c), min(h_c, by1 + pad_c)
        cbers_im = Image.fromarray(rgb_stretched[ry0:ry1, rx0:rx1], mode="RGB").resize((tw, th), Image.LANCZOS)
        cdr = ImageDraw.Draw(cbers_im)
        sx, sy = tw / max(rx1 - rx0, 1), th / max(ry1 - ry0, 1)
        cdr.rectangle(
            [int((bx0 - rx0) * sx), int((by0 - ry0) * sy), int((bx1 - rx0) * sx), int((by1 - ry0) * sy)],
            outline=(0, 245, 255),
            width=2,
        )
        _draw_scale_bar(cdr, 10, th - 14, tw / max((rx1 - rx0) * 2.0, 20.0), bar_m=100 if (rx1 - rx0) * 2.0 < 600 else 200)
        top_panels.append(("A. CBERS-4A 2m (cor fiel CIELAB)", cbers_im))

    if s2.get("available") and s2.get("dates"):
        licenses.append("Copernicus Sentinel-2 L2A (AWS Open Data)")
        dates = s2["dates"]
        ndvi_c = poly_summary.get("ndvi_curve") or [0.0] * len(dates)
        # Escolhe até 2 ou 3 épocas informativas: pico verde (máx NDVI), seca/mínimo e mais recente
        i_max = int(np.argmax(ndvi_c))
        i_min = int(np.argmin(ndvi_c))
        i_last = len(dates) - 1
        slots = 3 - len(top_panels)
        chosen: list[tuple[str, int]] = []
        if slots >= 3:
            chosen = [("A. Pico verde", i_max), ("B. Minimo/seca", i_min), ("C. Mais recente", i_last)]
        elif slots == 2:
            chosen = [("B. Pico verde S2", i_max), ("C. Mais recente S2", i_last if i_last != i_max else i_min)]
        elif slots == 1:
            chosen = [("C. Mais recente S2", i_last)]
        for title, idx in chosen:
            arr = s2["rgb"][idx][cy0:cy1, cx0:cx1]
            im = Image.fromarray(arr, mode="RGB").resize((tw, th), Image.BILINEAR)
            _draw_mask_outline(im, m_rs, color=(0, 245, 255), thickness=2)
            if not top_panels:
                _draw_scale_bar(ImageDraw.Draw(im), 10, th - 14, px_per_m, bar_m=bar_m)
            top_panels.append((f"{title} ({dates[idx]})", im))

    for idx, (lbl, im) in enumerate(top_panels[:3]):
        xp = 15 + idx * (tw + 15)
        dr.text((xp, 40), lbl, fill=(22, 32, 26))
        canvas.paste(im, (xp, 56))

    # Painel D (baixo esquerda): Radar Sentinel-1 VH atual (ou texto fallback)
    if s1.get("available"):
        licenses.append("Copernicus Sentinel-1 RTC (Planetary Computer)")
        vh_arr = at.colorize_vh_db(s1["vh_db"][cy0:cy1, cx0:cx1])
        im_vh = Image.fromarray(vh_arr, mode="RGB").resize((tw, th), Image.BILINEAR)
        _draw_mask_outline(im_vh, m_rs, color=(0, 245, 255), thickness=2)
        dr.text((15, 288), "D. Radar S1 VH atual (bege=aberto, vd=mata)", fill=(22, 32, 26))
        canvas.paste(im_vh, (15, 304))
    else:
        dr.rectangle([15, 304, 15 + tw, 304 + th], fill=(238, 241, 237), outline=(214, 221, 213))
        dr.text((28, 405), "Radar Sentinel-1 indisponivel", fill=(91, 102, 96))

    # Painel E (baixo direita): Curva temporal EVI2/NDVI/BSI + ficha numérica
    gx0, gy0, gx1, gy1 = 335, 304, 945, 524
    dr.rectangle([gx0, gy0, gx1, gy1], fill=(255, 255, 255), outline=(214, 221, 213))
    dr.text((gx0 + 10, gy0 + 8), "E. Serie 12m: Verde=NDVI | Cinza=Ref.Fazenda(P80) | Marrom=BSI Solo", fill=(22, 32, 26))
    px0, py0, px1, py1 = gx0 + 44, gy0 + 30, gx1 - 16, gy0 + 148
    dr.rectangle([px0, py0, px1, py1], fill=(250, 252, 249), outline=(227, 232, 226))
    for v in (0.0, 0.25, 0.5, 0.75):
        yy = int(py1 - (v + 0.2) / 1.1 * (py1 - py0))
        dr.line([px0, yy, px1, yy], fill=(232, 236, 231), width=1)
        dr.text((gx0 + 8, yy - 6), f"{v:.2f}", fill=(91, 102, 96))

    dates_c = poly_summary.get("dates") or []
    if len(dates_c) >= 2:
        ndvi_c = poly_summary["ndvi_curve"]
        ref_c = poly_summary.get("farm_ref_ndvi") or ndvi_c
        bsi_c = poly_summary["bsi_curve"]
        n_pts = len(dates_c)
        pts_n, pts_r, pts_b = [], [], []
        for idx in range(n_pts):
            xx = int(px0 + idx / (n_pts - 1) * (px1 - px0))
            yn = int(py1 - (max(-0.2, min(0.9, ndvi_c[idx])) + 0.2) / 1.1 * (py1 - py0))
            yr = int(py1 - (max(-0.2, min(0.9, ref_c[idx])) + 0.2) / 1.1 * (py1 - py0))
            yb = int(py1 - (max(-0.2, min(0.9, bsi_c[idx])) + 0.2) / 1.1 * (py1 - py0))
            pts_n.append((xx, yn))
            pts_r.append((xx, yr))
            pts_b.append((xx, yb))
            dr.text((xx - 14, py1 + 3), dates_c[idx][2:7], fill=(91, 102, 96))
        dr.line(pts_r, fill=(130, 140, 134), width=2)
        dr.line(pts_b, fill=(166, 94, 46), width=2)
        dr.line(pts_n, fill=(31, 122, 58), width=3)
        for pt in pts_n:
            dr.ellipse([pt[0] - 3, pt[1] - 3, pt[0] + 3, pt[1] + 3], fill=(31, 122, 58))

    vh_txt = f"VH={poly_summary['vh_db']:.1f} dB (ref={poly_summary.get('farm_vh_med')})" if poly_summary.get("vh_db") is not None else "VH=n/d"
    evi_txt = f"EVI2={poly_summary.get('evi2_min')}/{poly_summary.get('evi2_max')}" if poly_summary.get("evi2_max") is not None else ""
    ndre_txt = f" | NDRE={poly_summary.get('ndre_min')}/{poly_summary.get('ndre_max')}" if poly_summary.get("ndre_max") is not None else ""
    ndvi_txt = f"NDVI rec={poly_summary.get('ndvi_recente')} | BSI rec={poly_summary.get('bsi_recente')}" if poly_summary.get("ndvi_recente") is not None else ""
    dr.rectangle([gx0 + 8, gy0 + 168, gx1 - 8, gy1 - 8], fill=(243, 245, 242))
    dr.text((gx0 + 14, gy0 + 176), f"Radar S1 atual: {vh_txt} | {evi_txt}{ndre_txt}", fill=(22, 32, 26))
    dr.text((gx0 + 14, gy0 + 195), f"Fenologia 12m: {ndvi_txt} | maior queda={poly_summary.get('maior_queda_ndvi')}", fill=(22, 32, 26))

    buf = io.BytesIO()
    canvas.save(buf, format="PNG", optimize=True)
    return base64.b64encode(buf.getvalue()).decode("ascii"), " · ".join(licenses) or "CC-BY 4.0"


def _build_user_prompt(doubt: dict[str, Any], poly_summary: dict[str, Any] | None = None) -> str:
    summary: dict[str, Any] = {
        "area_ha": doubt.get("hectares"),
        "classe_base_mapbiomas": doubt.get("from"),
        "hipotese_deterministica": doubt.get("to"),
        "tipo_duvida": doubt.get("kind"),
        "fft_log_z": doubt.get("fft_log_z"),
        "fft_conc": doubt.get("fft_conc"),
        "coerencia_direcional": doubt.get("coherence"),
        "espacamento_estimado_m": doubt.get("row_spacing_m"),
        "fracao_verde_ano_todo_s2": doubt.get("stable_green_frac"),
        "fracao_irrigada_seca_s2": doubt.get("irrigated_frac"),
        "fracao_lavoura_anual_10m": doubt.get("annual_crop_frac"),
    }
    if poly_summary:
        ev_temp: dict[str, Any] = {
            "datas": poly_summary.get("dates"),
            "ndvi_curva": poly_summary.get("ndvi_curve"),
            "evi2_curva": poly_summary.get("evi2_curve"),
            "bsi_curva": poly_summary.get("bsi_curve"),
            "ndvi_ref_fazenda_p80": poly_summary.get("farm_ref_ndvi"),
            "maior_queda_ndvi": poly_summary.get("maior_queda_ndvi"),
            "radar_s1_vh_db_atual": poly_summary.get("vh_db"),
            "radar_s1_vh_vv_db": poly_summary.get("vh_vv_db"),
            "radar_s1_vh_mediana_fazenda": poly_summary.get("farm_vh_med"),
        }
        if poly_summary.get("msavi_curve") is not None:
            ev_temp["msavi_curva"] = poly_summary["msavi_curve"]
        if poly_summary.get("ndre_curve") is not None:
            ev_temp["ndre_curva"] = poly_summary["ndre_curve"]
        summary["evidencia_temporal_12m"] = ev_temp
        header = (
            "Prancha Visual SiSGeo (CBERS-4A 2 m + Sentinel-2 L2A multitemporal + Radar Sentinel-1 RTC atual). "
            "A área em dúvida está marcada pelo contorno ciano.\n"
        )
    else:
        header = "Imagem CBERS-4A WPM 2 m (CC-BY 4.0, INPE/BDC). A área em dúvida está marcada pelo contorno ciano.\n"
    return (
        header
        + f"Indicadores espectrais/fenológicos auxiliares: {json.dumps(summary, ensure_ascii=False)}\n"
        + "Classifique a cobertura predominante dentro do contorno ciano ou declare evidencia_insuficiente."
    )


@lru_cache(maxsize=4)
def _anthropic_client(api_key: str, timeout_s: float):
    import anthropic

    return anthropic.Anthropic(api_key=api_key, timeout=timeout_s, max_retries=1)


def call_anthropic_vlm(
    image_b64: str,
    prompt_text: str,
    *,
    model: str,
    api_key: str,
    timeout_s: float = 35.0,
) -> dict[str, Any]:
    """Chama a API oficial da Anthropic reutilizando pool HTTP e Prompt Caching nas instruções estáticas."""
    t0 = time.monotonic()
    client = _anthropic_client(api_key, float(timeout_s))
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
        "max_tokens": 400,
        "system": [
            {
                "type": "text",
                "text": SYSTEM_PROMPT + "\n\nResponda sempre chamando a ferramenta classificar_mancha_sisgeo.",
                "cache_control": {"type": "ephemeral"},
            }
        ],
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
    temporal_data: dict[str, Any] | None = None,
    max_items: int = 3,
    allow_opus_escalation: bool | None = None,
    escalation_threshold: float = 0.75,
    caller: Any = None,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Resolve apenas dúvidas inconclusivas com o Claude Haiku. A segunda etapa, com o Opus, fica desligada (ver opus_enabled).

    Nunca utiliza GPT-4o-mini ou imagens Google/Esri. Se `temporal_data` (Sentinel-2 + Sentinel-1) estiver
    disponível, monta a Prancha Visual v2 (mesmo que o CBERS 2 m esteja fora do ar). Se não houver chave
    Anthropic nem imagem válida, preserva as dúvidas como `incerto` sem interromper a análise.
    """
    has_temporal = bool(temporal_data and temporal_data.get("available"))
    eligible = [
        d for d in doubts
        if d.get("status") == "ia" and ((rgb_stretched is not None and d.get("bbox_px")) or (has_temporal and d.get("shape")))
    ]
    if not eligible:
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

    from app.services import area_temporal_2026 as at

    items = eligible[:max_items]
    prepared: list[tuple[dict[str, Any], Any, str, str, str]] = []
    for item in items:
        poly_summary = (
            at.summarize_polygon_temporal(temporal_data, item["shape"])
            if (has_temporal and item.get("shape"))
            else None
        )
        img_b64, img_license = build_doubt_board_png_b64(
            item,
            rgb_stretched=rgb_stretched,
            temporal_data=temporal_data,
            poly_summary=poly_summary,
        )
        prompt = _build_user_prompt(item, poly_summary=poly_summary)
        prepared.append((item, poly_summary, img_b64, img_license, prompt))

    # Estágio 1 (Haiku): executa todas as dúvidas elegíveis em paralelo mantendo ordem determinística
    def _run_stage1(entry: tuple[dict[str, Any], Any, str, str, str]) -> tuple[dict[str, Any] | None, Exception | None]:
        _item, _poly, img_b64, _lic, prompt = entry
        try:
            return fn(img_b64, prompt, model=fast_model, api_key=api_key or "mock"), None
        except Exception as exc:  # noqa: BLE001
            return None, exc

    if len(prepared) > 1 and caller is None:
        with ThreadPoolExecutor(max_workers=len(prepared)) as pool:
            stage1_results = list(pool.map(_run_stage1, prepared))
    else:
        stage1_results = [_run_stage1(entry) for entry in prepared]

    for (item, poly_summary, img_b64, img_license, prompt), (first, err) in zip(prepared, stage1_results):
        if err is not None or first is None:
            logger.warning("IA multimodal (Haiku) indisponível para dúvida %s: %s", item.get("id"), err)
            resolved.append({
                "doubt_id": item.get("id"),
                "status": "incerto",
                "classe": "evidencia_insuficiente",
                "confianca": 0.0,
                "justificativa": "IA multimodal temporariamente indisponível; manter como dúvida para conferência manual.",
                "escalated": False,
                "error": type(err).__name__ if err is not None else "RuntimeError",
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
        final["image_license"] = img_license
        final["board_mode"] = "prancha_multitemporal_v2" if poly_summary else "cbers_2m_simples"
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
