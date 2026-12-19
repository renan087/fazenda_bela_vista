"""Conferência do uso do solo: motor próprio do SiSFarm cruzado com o MapBiomas e o Dynamic World.

O MapBiomas continua sendo a base da análise. A conferência só SUGERE correções; nada muda nos
números até o usuário escolher quais aceitar (elas entram como correções do Corrigir).

Como funciona — tudo calculado no Google Earth Engine, numa única consulta por fonte:

1. Motor SiSFarm (classificação própria, 10 m)
   - Imagens: Sentinel-2 (reflectância de superfície) e Sentinel-1 (radar) do mesmo ano do MapBiomas.
   - Sinais por pixel: cores do ano (B2, B3, B4, B8, B11, B12), verdor nas águas e na seca
     (NDVI), umidade da folhagem na seca (NDMI), verdor médio, textura da copa (desvio do
     infravermelho num quadrado de 50 m) e radar VH/VV (o radar enxerga a estrutura lenhosa,
     com ou sem folha — decisivo na Caatinga e no Cerrado, que perdem folha na seca).
   - Aprendizado local: uma floresta aleatória (Random Forest, 60 árvores) é treinada, a cada
     análise, com pixels do MapBiomas ESTÁVEIS nos últimos anos (mesma classe em 4 anos) numa
     janela de ~3 km em volta do imóvel. Assim o motor aprende como mata, pasto e lavoura
     aparecem NAQUELA região; mosaico (classe ambígua) fica fora do treino.
   - O resultado vale só dentro do perímetro: classe e confiança (0 a 100%) de cada pixel de 10 m.

2. Dynamic World (Google/WRI, 10 m) — segunda opinião independente: chance média no ano de
   vegetação lenhosa (árvore + arbusto), pasto/grama e lavoura/solo.

3. Cruzamento, célula a célula de 30 m (a grade do MapBiomas), só dentro do perímetro:
   - sugere quando o motor SiSFarm discorda do MapBiomas em pelo menos 6 dos 9 pixels de 10 m,
     com confiança ≥ 60%;
   - a sugestão é de confiança ALTA quando o Dynamic World também concorda (≥ 5 de 9 pixels) e
     MÉDIA quando só o motor vê. Só as de confiança alta já vêm marcadas na tela;
   - células vizinhas viram manchas; ficam só as de pelo menos 0,5 ha.
"""
from __future__ import annotations

import base64
import hashlib
import io
import json
import logging
import contextvars
import math
import threading
import time
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import httpx
from PIL import Image, ImageDraw

from app.services import area_analysis as aa
from app.services import area_native_check

logger = logging.getLogger(__name__)

DW_ASSET = "GOOGLE/DYNAMICWORLD/V1"
S2_ASSET = "COPERNICUS/S2_SR_HARMONIZED"
S1_ASSET = "COPERNICUS/S1_GRD"
# Motor 4 (experimental, só ?motor=4 do administrador): fontes extras que podem ser ligadas uma a uma para medir a
# contribuição de cada uma. Todas têm plano B: se faltar no ano/região, o motor segue sem ela.
EMB_ASSET = "GOOGLE/SATELLITE_EMBEDDING/V1/ANNUAL"  # AlphaEarth Foundations, 64 bandas, 10 m, anual (CC BY 4.0)
EMB_LAST_YEAR = 2024  # último ano no catálogo em 12/2026
EMB_BANDS = [f"A{i:02d}" for i in range(64)]
MB_AGRO_IRRIGATION = "projects/mapbiomas-public/assets/brazil/lulc/collection10/mapbiomas_brazil_collection10_agriculture_irrigation_systems_v3"
MB_AGRO_CYCLES = "projects/mapbiomas-public/assets/brazil/lulc/collection10/mapbiomas_brazil_collection10_agriculture_number_cycles_v2"
MB_AGRO_LAST_YEAR = 2024
CH_ASSET = "projects/meta-forest-monitoring-okw37/assets/CanopyHeight"  # Meta & WRI Global 1m Canopy Height (CC BY 4.0)
MB11_ASSET = "projects/mapbiomas-public/assets/brazil/lulc/collection11/mapbiomas_brazil_collection11_coverage_v3"
V4_SOURCES = ("emb", "agro")  # AlphaEarth · irrigação e ciclos do MapBiomas (padrão do motor 4)
V4_OPTIONAL = ("mb11",)  # rótulos da Coleção 11: só por fontes=mb11 (no teste quase não ajudou e encarece)
V5_SOURCES = ("emb", "agro", "ch")  # Motor 5 principal: AlphaEarth 64D + irrigação/ciclos + altura do dossel 10 m
V5_OPTIONAL = ("svm_lin", "mb11", "sem_visao", "sem_ia", "ia")  # flags de diagnóstico/benchmark (super admin)
V5_TRAIN_POINTS = 250
V5_AGREE_SCORE = 13  # concordância discreta SVM == Cosseno (não é probabilidade calibrada)
V5_DISAGREE_SCORE = 6  # divergência SVM != Cosseno (abaixo de ENGINE_CONF=9)
# Limiares mínimos diferenciados por classe na consolidação 10 m (Etapa 5): preserva açudes, construções e matas ciliares
V5_MIN_HA_BY_CLASS = {
    "construcoes": 0.05,
    "agua": 0.05,
    "vegetacao": 0.15,
    "lavoura_perene": 0.25,
    "lavoura": 0.25,
    "pastagem": 0.50,
    "campo_nativo": 0.50,
    "silvicultura": 0.50,
    "solo_exposto": 0.25,
    "mosaico": 0.50,
}
# Trecho do erro do Earth Engine que identifica cada fonte faltando (para o plano B).
SOURCE_ERRORS = {"radar": ("VH_median", "VV_median", "VH_stdDev"), "emb": ("'A00'", "SATELLITE_EMBEDDING"),
                 "agro": ("irrigation_systems", "number_cycles"), "ch": ("CanopyHeight", "'dossel'"),
                 "mb11": ("collection11",)}
EMB_CREDIT = " · The AlphaEarth Foundations Satellite Embedding dataset is produced by Google and Google DeepMind (CC BY 4.0)"
CH_CREDIT = " · Global 1m Canopy Height Maps (Meta e World Resources Institute, CC BY 4.0)"
SOURCE_V5 = ("Motor SiSFarm v5 ({clf} + concordância por cosseno, 10 m, treinado na região do imóvel) "
             "cruzado com o Dynamic World (Google e WRI, CC-BY 4.0) e MapBiomas (CC BY 4.0) · {year} · via Google Earth Engine")
SOURCE = ("Motor SiSFarm (Random Forest com Sentinel-2 e Sentinel-1, 10 m, treinado na região do imóvel) "
          "cruzado com o Dynamic World (Google e WRI, CC-BY 4.0) · {year} · via Google Earth Engine")
FACTOR = 3  # 3 × 3 pixels de 10 m dentro de cada pixel de 30 m do MapBiomas
MAX_FINE_PX = 16_000_000
TRAIN_MARGIN_DEG = 0.03  # ~3 km de cada lado do imóvel para o motor aprender a região
TRAIN_POINTS = 350  # pontos de treino por classe
TREES = 60
STABLE_YEARS = (1, 2, 4)  # o pixel de treino precisa ter a mesma classe nestes anos para trás
CELL_NEED = 6  # de 9 pixels de 10 m
ENGINE_CONF = 9  # confiança em 16 avos (0–15): 9 ≈ 60%
DW_AGREE = 5  # de 9 pixels
CONSENSUS_WOODY = 0.45  # treino: vegetação nativa só onde o Dynamic World vê lenhosa (árvore + arbusto) ≥ 45%
CONSENSUS_OPEN = 0.25  # treino: pasto, lavoura e solo só onde a lenhosa fica abaixo de 25%
MAX_OVERLAY_PX = 4_000_000
DW_WOODY = 3  # lenhosa (árvore + arbusto) ≥ ~50% (quintis 0–5)
DW_OPEN = 3  # pasto + lavoura + solo ≥ ~50%, com lenhosa < 30%
MIN_HA = 0.5
MAX_SUGGESTIONS = 20
# Motor 4 — resolução de divergências: o que não tem confiança alta vira "dúvida" (segunda opinião da IA ou incerto).
MAX_DOUBTS = 3  # dúvidas por conferência que vão à IA (as maiores); o resto fica "incerto"
DOUBT_MIN_HA = 1.0  # divergência genérica (motor × MapBiomas sem regra própria): só a partir de 1 ha
LOW_COVERAGE_PCT = 40  # o motor classificou menos que isto da área (nuvens, falta de imagem): tudo vira incerto
INSET = 0.25
OPEN_KEYS = ("pastagem", "lavoura", "solo_exposto", "construcoes")
WRONG_OPEN = {"pastagem", "lavoura", "mosaico", "solo_exposto"}
SAME = {"mosaico": {"pastagem", "lavoura", "lavoura_perene", "mosaico"}}
SOURCE_V6 = "Modelo SiSFarm 6 (10 m, imagens de {years}) comparado com {base}"
NOTE_V6 = ("Estimativa automática por satélite: o modelo do SiSFarm aponta, só dentro do perímetro, manchas de pelo menos 0,5 ha "
           "em que discorda do mapa de referência. Ele pode errar, principalmente em café e pomar novos e em pasto degradado. "
           "Confira na foto e em campo antes de aceitar.")
NOTE = ("Sugestões automáticas: o motor do SiSFarm aprende na região do imóvel como mata, pasto e lavoura aparecem "
        "nos satélites Sentinel-2 e Sentinel-1 e aponta, só dentro do perímetro, manchas de pelo menos 0,5 ha em que "
        "discorda do MapBiomas. Confiança alta = o Dynamic World também concorda. Confira na foto antes de aceitar.")
S2_BANDS = ["B2", "B3", "B4", "B8", "B11", "B12"]
FEATURES = ["b2", "b3", "b4", "b8", "b11", "b12", "ndvi_aguas", "ndvi_seca", "ndmi_seca", "ndvi_ano", "textura", "vh", "vv"]
# Pomar / lavoura perene (manga, laranja, café, coco…): grupo próprio, separado da lavoura anual.
POMAR = aa.GROUP_INDEX["lavoura_perene"] + 1
POMAR_COLOR = aa.GROUPS[POMAR - 1]["color"]
PERENNIAL_MB = aa.GROUPS[POMAR - 1]["mb"]  # dendê, perene, café, citros, outras perenes no MapBiomas
ANTHROPIC_MB = (15, 18, 19, 20, 21, 23, 24, 25, 30, 35, 36, 39, 40, 41, 46, 47, 48, 62, 75)
HISTORY_FROM, HISTORY_STEP = 1985, 3  # anos do MapBiomas consultados para saber se a área já foi aberta
IRR_NDVI = 0.45  # verde na seca: NDVI de junho a setembro ≥ 0,45…
IRR_RATIO = 0.7  # …e ≥ 70% do NDVI das águas (a Caatinga perde folha; manga e laranja regadas não, mesmo sob estresse)
RECT_MIN = 0.75  # talhão de bordas retas: a mancha ocupa ≥ 75% do menor retângulo que a contém
POMAR_SIGNS_HA = 1.0  # pomar só pelos sinais de cultivo: mancha de pelo menos 1 ha
EV_IRRIGATED, EV_HISTORY, EV_PERENNIAL, EV_STABLE = 1, 2, 4, 8

# Motor versão 2 — série do ano todo (fenologia). Ligado por ?motor=2 enquanto é comparado com a versão 1.
# Cada imagem do Sentinel-2 de 2 anos (sem nuvem, pixel a pixel) vira verdor (NDVI) e "solo nu" (NDVI < 0,25);
# o motor passa a ver o comportamento no ano: lavoura anual tem solo nu e verdor que sobe e desce; perene
# fica verde o ano todo com pouca variação; pasto seca forte na estiagem; o radar varia com plantio e colheita.
# Versão 3: a série entra só nos sinais de cultivo (janela da fazenda, leve); o motor de aprendizado fica como
# na versão 1. Talhão de bordas retas, verde o ano todo e já aberto antes vira sugestão de pomar (confiança média)
# também sobre pasto, lavoura e mosaico — o MapBiomas da região às vezes rotula pomar assim e o motor aprende junto.
ENGINE_VERSIONS = (1, 2, 3, 4, 5, 6, 7, 8)
# Motor 6 — modelo próprio pronto (area_model.py), sem treinar no Earth Engine a cada análise. A leitura dele vira sugestão
# direto: nas 12 áreas de referência, exigir a confirmação do Dynamic World deixava o mapa final quase igual ao MapBiomas.
V6_OPTIONAL = ("sem_visao", "sem_ia")  # diagnóstico do super admin
# Motor 7 — Esri Local: roda direto no servidor Web (~3–7 s, < 60 MB), sem fila, sem GEE no cálculo e sem LLM.
V7_OPTIONAL = ("sem_dossel", "sem_worldcover")
V6_MIN_PROB = {"lavoura_perene": 0.75, "silvicultura": 0.75, "campo_nativo": 0.75}  # classes em que o modelo erra mais
V6_ORCHARD_HINT = 0.35  # chance de lavoura perene que já vale uma dúvida para a IA conferir
V6_FINE_RECTS = 2_500  # retângulos das manchas pequenas: mantém a correção enviada pela tela abaixo de 1 MB
V6_FINE_MAX = 8  # sugestões de manchas pequenas, uma por troca de classe
V6_FINE_MIN_HA = 0.25
V6_VISION_HINT = 0.15  # chance mínima para aceitar fileiras vistas a 2 m (nas 12 áreas, 98% dos pixels aceitos eram lavoura)
# ESA WorldCover nos códigos do MapBiomas: base do motor 6 quando o Earth Engine não está configurado ou não responde.
_WORLDCOVER_TO_MB = {10: 3, 20: 4, 30: 15, 40: 18, 50: 24, 60: 25, 70: 25, 80: 33, 90: 11, 95: 5, 100: 25}
PHENO_YEARS = 2
PHENO_FEATURES = ["ndvi_p10", "ndvi_p90", "ndvi_sd", "solo_frac", "vh_sd"]
FEATURES_V2 = FEATURES + PHENO_FEATURES
RADAR_FEATURES = ("vh", "vv", "vh_sd")
SCL_CLOUD = (3, 8, 9, 10, 11)  # sombra, nuvem média/alta, cirro e neve na classificação de cena do Sentinel-2
BARE_NDVI = 0.25
# Sinal "verde o ano todo" (pomar novo ou espaçado, mesmo sem ficar tão verde na seca):
# Calibrado no ar (11/12, Fazenda Angico, 1 ano de série): o pomar novo marcado como pasto teve verdor baixo 0,36,
# solo nu 0% e variação 0,40 (fica bem verde nas águas, com o mato entre as linhas); os pastos de verdade, verdor
# baixo 0,25–0,27 e solo nu 4–12%; as lavouras anuais, 0,17–0,19 e 24–27% de solo nu.
STABLE_P10 = 0.30  # nunca fica com cara de pasto seco ou solo (10% mais baixos do ano ≥ 0,30)…
STABLE_AMP = 0.45  # …variação no ano de até 0,45 (lavoura anual passa de 0,7)…
STABLE_BARE = 0.05  # …e solo nu em no máximo 5% das imagens
_LABELS = {i + 1: g["key"] for i, g in enumerate(aa.GROUPS)}
_ENGINE_CODES = [(code, idx + 1) for code, idx in sorted(aa._MB_TO_GROUP.items()) if aa.GROUPS[idx]["key"] != "mosaico"]


# --------------------------------------------------------------------------- expressões do Earth Engine

class _Graph:
    """Monta a expressão do Earth Engine (REST) com nós reaproveitáveis."""

    def __init__(self) -> None:
        self.values: dict[str, Any] = {}

    @staticmethod
    def c(value: Any) -> dict[str, Any]:
        return {"constantValue": value}

    def f(self, name: str, **args: Any) -> dict[str, Any]:
        key = str(len(self.values))
        self.values[key] = {"functionInvocationValue": {"functionName": name, "arguments": args}}
        return {"valueReference": key}

    def k(self, value: float) -> dict[str, Any]:
        return self.f("Image.constant", value=self.c(value))

    def done(self, result: dict[str, Any]) -> dict[str, Any]:
        return {"result": result["valueReference"], "values": self.values}

    # atalhos
    def rect(self, west: float, south: float, east: float, north: float) -> dict[str, Any]:
        ring = [[west, south], [east, south], [east, north], [west, north], [west, south]]
        return self.f("GeometryConstructors.Polygon", coordinates=self.c([ring]), geodesic=self.c(False))

    def collection(self, asset: str, region: dict[str, Any], start: str, end: str) -> dict[str, Any]:
        x = self.f("ImageCollection.load", id=self.c(asset))
        x = self.f("Collection.filter", collection=x, filter=self.f("Filter.intersects", leftField=self.c(".geo"), rightValue=region))
        return self.f("Collection.filter", collection=x, filter=self.f(
            "Filter.dateRangeContains", leftValue=self.f("DateRange", start=self.c(start), end=self.c(end)),
            rightField=self.c("system:time_start")))

    def where(self, collection: dict[str, Any], flt: dict[str, Any]) -> dict[str, Any]:
        return self.f("Collection.filter", collection=collection, filter=flt)

    def months(self, start: int, end: int) -> dict[str, Any]:
        return self.f("Filter.calendarRange", start=self.c(start), end=self.c(end), field=self.c("month"))

    def reduce(self, collection: dict[str, Any], reducer: str) -> dict[str, Any]:
        return self.f("ImageCollection.reduce", collection=collection, reducer=self.f(reducer))

    def select(self, image: dict[str, Any], bands: list[str]) -> dict[str, Any]:
        return self.f("Image.select", input=image, bandSelectors=self.c(bands))

    def nd(self, image: dict[str, Any], a: str, b: str) -> dict[str, Any]:
        return self.f("Image.normalizedDifference", input=image, bandNames=self.c([a, b]))

    def add_bands(self, *images: dict[str, Any]) -> dict[str, Any]:
        out = images[0]
        for image in images[1:]:
            out = self.f("Image.addBands", dstImg=out, srcImg=image)
        return out

    def quintile(self, image: dict[str, Any]) -> dict[str, Any]:
        return self.f("Image.min", image1=self.f("Image.round", value=self.f("Image.multiply", image1=image, image2=self.k(5))), image2=self.k(5))


def _any(g: _Graph, images: list[dict[str, Any]]) -> dict[str, Any]:
    out = images[0]
    for image in images[1:]:
        out = g.f("Image.or", image1=out, image2=image)
    return out


def _s2_seasons(g: _Graph, region: dict[str, Any], start: str, end: str) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """Medianas do Sentinel-2 nas águas (nov–abr), na seca (jun–set) e no ano todo."""
    s2 = g.where(g.collection(S2_ASSET, region, start, end),
                 g.f("Filter.lessThan", leftField=g.c("CLOUDY_PIXEL_PERCENTAGE"), rightValue=g.c(40)))
    wet = g.reduce(g.where(s2, g.f("Filter.or", filters={"arrayValue": {"values": [g.months(1, 4), g.months(11, 12)]}})), "Reducer.median")
    dry = g.reduce(g.where(s2, g.months(6, 9)), "Reducer.median")
    return wet, dry, g.reduce(s2, "Reducer.median")


def _pheno_years(version: int) -> int:
    return PHENO_YEARS if version == 2 else 1  # versão 3: 1 ano (o tempo da consulta cai quase pela metade)


def _phenology(g: _Graph, region: dict[str, Any], year: int, years: int = PHENO_YEARS) -> dict[str, Any]:
    """Série do Sentinel-2 (1 ou 2 anos) resumida por pixel: ndvi_p10, ndvi_p90, ndvi_sd e solo_frac."""
    s2 = g.where(g.collection(S2_ASSET, region, f"{year - years + 1}-01-01", f"{year + 1}-01-01"),
                 g.f("Filter.lessThan", leftField=g.c("CLOUDY_PIXEL_PERCENTAGE"), rightValue=g.c(40)))
    img = {"argumentReference": "img"}
    clear = g.f("Image.remap", image=g.f("Image.select", input=img, bandSelectors=g.c(["SCL"])),
                **{"from": g.c(list(SCL_CLOUD)), "to": g.c([0] * len(SCL_CLOUD)), "defaultValue": g.c(1)})
    ndvi = g.f("Image.rename", input=g.f("Image.normalizedDifference", input=img, bandNames=g.c(["B8", "B4"])), names=g.c(["ndvi"]))
    bare = g.f("Image.rename", input=g.f("Image.lt", image1=ndvi, image2=g.k(BARE_NDVI)), names=g.c(["bare"]))
    body = g.f("Image.updateMask", image=g.f("Image.addBands", dstImg=ndvi, srcImg=bare), mask=clear)
    series = g.f("Collection.map", collection=s2, baseAlgorithm={"functionDefinitionValue": {"argumentNames": ["img"], "body": body["valueReference"]}})
    # Uma passada só pela série: percentis, desvio e média juntos.
    reducer = g.f("Reducer.combine", reducer1=g.f("Reducer.percentile", percentiles=g.c([10, 90])),
                  reducer2=g.f("Reducer.combine", reducer1=g.f("Reducer.stdDev"), reducer2=g.f("Reducer.mean"), sharedInputs=g.c(True)),
                  sharedInputs=g.c(True))
    summary = g.f("ImageCollection.reduce", collection=series, reducer=reducer)
    stack = g.select(summary, ["ndvi_p10", "ndvi_p90", "ndvi_stdDev", "bare_mean"])
    return g.f("Image.rename", input=stack, names=g.c(["ndvi_p10", "ndvi_p90", "ndvi_sd", "solo_frac"]))


def _stable_green(g: _Graph, pheno: dict[str, Any]) -> dict[str, Any]:
    """Verde o ano todo: nunca solo nu, pouca variação no ano (pomar, mesmo novo, regado ou não)."""
    band = lambda name: g.select(pheno, [name])  # noqa: E731
    amp = g.f("Image.subtract", image1=band("ndvi_p90"), image2=band("ndvi_p10"))
    out = g.f("Image.gte", image1=band("ndvi_p10"), image2=g.k(STABLE_P10))
    out = g.f("Image.and", image1=out, image2=g.f("Image.lte", image1=amp, image2=g.k(STABLE_AMP)))
    return g.f("Image.and", image1=out, image2=g.f("Image.lte", image1=band("solo_frac"), image2=g.k(STABLE_BARE)))


DIAG_BANDS = ("ndvi_p10", "ndvi_p90", "solo_frac")
DIAG_SCALE = 250  # 0–1 vira 0–250 (1 byte por pixel)
DIAG_MIN_HA = 2.0


def _pheno_band_expression(year: int, bounds: tuple[float, float, float, float], band: str, years: int) -> dict[str, Any]:
    """Diagnóstico: uma banda da série (0–1) em bytes de 0 a 250, só na janela da fazenda."""
    g = _Graph()
    value = g.select(_phenology(g, g.rect(*bounds), year, years), [band])
    value = g.f("Image.max", image1=g.f("Image.min", image1=value, image2=g.k(1)), image2=g.k(0))
    return g.done(g.f("Image.toUint8", value=g.f("Image.round", value=g.f("Image.multiply", image1=value, image2=g.k(DIAG_SCALE)))))


def _fetch_pheno_band(year: int, width: int, height: int, left: float, top: float, step: float, bounds: tuple[float, float, float, float],
                      band: str, years: int) -> bytearray:
    return _compute(_pheno_band_expression(year, bounds, band, years), width, height, left, top, step, f"série {band}")


def _median(values: list[float]) -> float | None:
    if not values:
        return None
    v = sorted(values)
    return v[len(v) // 2]


def phenology_patches(grid: bytes, inside: bytes, width: int, height: int, left: float, top: float, step: float, area_ha: float,
                      factor: int, bands: dict[str, bytes]) -> list[dict[str, Any]]:
    """Calibração: manchas contínuas de uma mesma classe do MapBiomas, com os números da série de cada uma."""
    lookup = aa._MB_TO_GROUP
    fine_w = width * factor
    weights = [0.0] * (width * height)
    total = 0.0
    for y in range(height):
        w = math.cos(math.radians(top - (y + 0.5) * step))
        for x in range(width):
            if inside[y * width + x]:
                weights[y * width + x] = w
                total += w
    seen = bytearray(width * height)
    out = []
    for start in range(width * height):
        if seen[start] or not inside[start] or lookup.get(grid[start]) is None:
            continue
        key = aa.GROUPS[lookup[grid[start]]]["key"]
        stack, cells, mass = [start], [], 0.0
        seen[start] = 1
        while stack:
            i = stack.pop()
            x, y = i % width, i // width
            cells.append((x, y))
            mass += weights[i]
            for nx, ny in ((x + 1, y), (x - 1, y), (x, y + 1), (x, y - 1)):
                j = ny * width + nx
                if 0 <= nx < width and 0 <= ny < height and not seen[j] and inside[j] and lookup.get(grid[j]) is not None \
                        and aa.GROUPS[lookup[grid[j]]]["key"] == key:
                    seen[j] = 1
                    stack.append(j)
        hectares = area_ha * mass / total if total else 0.0
        if hectares < DIAG_MIN_HA:
            continue
        vals: dict[str, list[float]] = {b: [] for b in bands}
        amps: list[float] = []
        for x, y in cells:
            for fy in range(factor):
                base = (y * factor + fy) * fine_w + x * factor
                for fx in range(factor):
                    px = {b: bands[b][base + fx] / DIAG_SCALE for b in bands}
                    for b in bands:
                        vals[b].append(px[b])
                    if "ndvi_p10" in px and "ndvi_p90" in px:
                        amps.append(px["ndvi_p90"] - px["ndvi_p10"])
        cx = sum(c[0] for c in cells) / len(cells)
        cy = sum(c[1] for c in cells) / len(cells)
        stable = [(p10 >= STABLE_P10 and a <= STABLE_AMP and s <= STABLE_BARE)
                  for p10, a, s in zip(vals.get("ndvi_p10", []), amps, vals.get("solo_frac", []))]
        out.append({
            "classe": key, "ha": round(hectares, 1), "retangular": round(rectangularity(cells), 2),
            "centro": [round(top - (cy + 0.5) * step, 5), round(left + (cx + 0.5) * step, 5)],
            **{f"{b}_med": round(_median(vals[b]), 3) for b in bands if vals[b]},
            "amplitude_med": round(_median(amps), 3) if amps else None,
            "verde_ano_todo_pct": round(100 * sum(stable) / len(stable)) if stable else None,
        })
    out.sort(key=lambda r: -r["ha"])
    return out[:20]


def _irrigated(g: _Graph, ndvi_wet: dict[str, Any], ndvi_dry: dict[str, Any]) -> dict[str, Any]:
    """Verde na seca: copa que não perde folha de junho a setembro (irrigação ou lavoura perene)."""
    return g.f("Image.and", image1=g.f("Image.gte", image1=ndvi_dry, image2=g.k(IRR_NDVI)),
               image2=g.f("Image.gte", image1=ndvi_dry, image2=g.f("Image.multiply", image1=ndvi_wet, image2=g.k(IRR_RATIO))))


def _history(g: _Graph, mb: dict[str, Any], year: int, mb_band: str) -> dict[str, Any] | None:
    """1 onde o MapBiomas já mostrou uso humano (pasto, lavoura, solo, construção) em algum ano antes."""
    if mb_band == "classification":
        return None
    out = None
    for past in range(HISTORY_FROM, year - 1, HISTORY_STEP):
        used = g.f("Image.remap", image=g.select(mb, [f"classification_{past}"]), **{"from": g.c(list(ANTHROPIC_MB)),
                   "to": g.c([1] * len(ANTHROPIC_MB)), "defaultValue": g.c(0)})
        out = used if out is None else g.f("Image.max", image1=out, image2=used)
    return out


def _evidence_expression(year: int, bounds: tuple[float, float, float, float], mb_image: str, mb_band: str, version: int = 1) -> dict[str, Any]:
    """Sinais de cultivo por pixel (bits): 1 = verde na seca, 2 = já foi área aberta, 4 = perene no MapBiomas,
    8 = verde o ano todo (só na versão 2 do motor)."""
    g = _Graph()
    region = g.rect(*bounds)
    wet, dry, _year_img = _s2_seasons(g, region, f"{year}-01-01", f"{year + 1}-01-01")
    irrigated = _irrigated(g, g.nd(wet, "B8_median", "B4_median"), g.nd(dry, "B8_median", "B4_median"))
    mb = g.f("Image.load", id=g.c(mb_image))
    current = g.select(mb, [mb_band if mb_band == "classification" else f"classification_{year}"])
    perennial = g.f("Image.remap", image=current, **{"from": g.c(list(PERENNIAL_MB)), "to": g.c([1] * len(PERENNIAL_MB)), "defaultValue": g.c(0)})
    zero = lambda image: g.f("Image.unmask", input=image, value=g.k(0))  # noqa: E731
    code = g.f("Image.add", image1=zero(irrigated), image2=g.f("Image.multiply", image1=zero(perennial), image2=g.k(EV_PERENNIAL)))
    history = _history(g, mb, year, mb_band)
    if history is not None:
        code = g.f("Image.add", image1=code, image2=g.f("Image.multiply", image1=zero(history), image2=g.k(EV_HISTORY)))
    if version >= 2:
        stable = _stable_green(g, _phenology(g, region, year, _pheno_years(version)))
        code = g.f("Image.add", image1=code, image2=g.f("Image.multiply", image1=zero(stable), image2=g.k(EV_STABLE)))
    return g.done(g.f("Image.toUint8", value=code))


def _dw_expression(year: int, bounds: tuple[float, float, float, float]) -> dict[str, Any]:
    """Dynamic World: um código por pixel = lenhosa × 36 + pasto × 6 + (lavoura + solo), em quintis."""
    g = _Graph()
    region = g.rect(*bounds)
    mean = g.reduce(g.collection(DW_ASSET, region, f"{year}-01-01", f"{year + 1}-01-01"), "Reducer.mean")
    band = lambda name: g.select(mean, [f"{name}_mean"])  # noqa: E731
    woody = g.quintile(g.f("Image.add", image1=band("trees"), image2=band("shrub_and_scrub")))
    grass = g.quintile(band("grass"))
    worked = g.quintile(g.f("Image.add", image1=band("crops"), image2=band("bare")))
    code = g.f("Image.add", image1=g.f("Image.add", image1=g.f("Image.multiply", image1=woody, image2=g.k(36)),
                                       image2=g.f("Image.multiply", image1=grass, image2=g.k(6))), image2=worked)
    return g.done(g.f("Image.toUint8", value=code))


# Bandas guardadas no bloco do cache (int16): variáveis do motor × escala e médias do Dynamic World × 10000.
FEATURE_SCALE = {"ndvi_aguas": 10000, "ndvi_seca": 10000, "ndmi_seca": 10000, "ndvi_ano": 10000, "vh": 100, "vv": 100}
CACHE_DW = ("trees", "shrub_and_scrub", "built", "water")


def _composites(g: _Graph, region: dict[str, Any], year: int, radar: bool = True) -> tuple[dict[str, Any], list[str], dict[str, Any], dict[str, Any] | None]:
    """Composições do ano (a parte cara da conferência): variáveis do motor, médias do Dynamic World e coleção do radar."""
    start, end = f"{year}-01-01", f"{year + 1}-01-01"
    wet, dry, year_img = _s2_seasons(g, region, start, end)
    ndvi_wet, ndvi_dry = g.nd(wet, "B8_median", "B4_median"), g.nd(dry, "B8_median", "B4_median")
    med = [f"{b}_median" for b in S2_BANDS]
    refl = g.select(year_img, med)
    texture = g.f("Image.reduceNeighborhood", image=g.select(year_img, ["B8_median"]), reducer=g.f("Reducer.stdDev"),
                  kernel=g.f("Kernel.square", radius=g.c(2), units=g.c("pixels")))
    s1 = None
    if radar:
        s1 = g.collection(S1_ASSET, region, start, end)
        s1 = g.where(s1, g.f("Filter.listContains", leftField=g.c("transmitterReceiverPolarisation"), rightValue=g.c("VH")))
        s1 = g.where(s1, g.f("Filter.equals", leftField=g.c("instrumentMode"), rightValue=g.c("IW")))
    optical = [refl, ndvi_wet, ndvi_dry, g.nd(dry, "B8_median", "B11_median"), g.nd(year_img, "B8_median", "B4_median"), texture]
    stack = g.add_bands(*optical, *([g.select(g.reduce(s1, "Reducer.median"), ["VH_median", "VV_median"])] if radar else []))
    names = FEATURES if radar else [f for f in FEATURES if f not in RADAR_FEATURES]
    dw = g.reduce(g.collection(DW_ASSET, region, start, end), "Reducer.mean")
    return stack, list(names), dw, s1


def cache_block_expression(year: int, tile: tuple[float, float, float, float], radar: bool = True) -> dict[str, Any]:
    """Bloco do cache: as mesmas composições que o motor monta, gravadas em int16 (ver FEATURE_SCALE)."""
    g = _Graph()
    region = g.rect(*tile)
    stack, names, dw, _s1 = _composites(g, region, year, radar)
    scale = [FEATURE_SCALE.get(n, 1) for n in names]
    scaled = g.f("Image.rename", input=g.f("Image.multiply", image1=g.f("Image.rename", input=stack, names=g.c(names)),
                                            image2=g.f("Image.constant", value=g.c(scale))), names=g.c(names))
    dws = g.f("Image.rename", input=g.f("Image.multiply", image1=g.select(dw, [f"{b}_mean" for b in CACHE_DW]), image2=g.k(10000)),
              names=g.c([f"dw_{b}" for b in CACHE_DW]))
    return g.done(g.f("Image.toInt16", value=g.add_bands(scaled, dws)))


def _v5_sampling_params(bounds: tuple[float, float, float, float]) -> tuple[float, int, int, int]:
    """Ajusta margem, escala e tileScale para imóveis pequenos, alongados, MultiPolygon ou grandes (até 30 mil ha)."""
    west, south, east, north = bounds
    span_lon = max(east - west, 1e-5)
    span_lat = max(north - south, 1e-5)
    max_span = max(span_lon, span_lat)
    margin = TRAIN_MARGIN_DEG if max_span <= 0.08 else max(0.015, TRAIN_MARGIN_DEG - (max_span - 0.08) * 0.25)
    lat_mid = math.radians((south + north) / 2.0)
    box_ha = ((span_lon + 2 * margin) * 111.32 * max(math.cos(lat_mid), 0.2)) * ((span_lat + 2 * margin) * 110.57) * 100.0
    if box_ha <= 14_000:
        return margin, 10, V5_TRAIN_POINTS, 8
    if box_ha <= 45_000:
        return margin, 20, V5_TRAIN_POINTS, 8
    return margin, 30, 220, 12


def _v5_expression(year: int, bounds: tuple[float, float, float, float], mb_image: str, mb_band: str,
                   sources: frozenset[str] = frozenset(), radar: bool = True) -> dict[str, Any]:
    """Motor 5 experimental: AlphaEarth 64D + MapBiomas irrigação/ciclos + CanopyHeight (10 m) com SVM (RBF ou Linear)
    e classificador auxiliar por distância de cosseno para medir concordância discreta (não é probabilidade calibrada).
    Se AlphaEarth faltar no ano/região, recua automaticamente para composições Sentinel-2/Sentinel-1."""
    g = _Graph()
    west, south, east, north = bounds
    m, sample_scale, num_points, tile_scale = _v5_sampling_params(bounds)
    region = g.rect(west - m, south - m, east + m, north + m)
    start, end = f"{year}-01-01", f"{year + 1}-01-01"

    bands_list: list[dict[str, Any]] = []
    names: list[str] = []
    dw = None

    if "emb" in sources:
        ey = min(year, EMB_LAST_YEAR)
        emb = g.f("ImageCollection.mosaic", collection=g.collection(EMB_ASSET, region, f"{ey}-01-01", f"{ey + 1}-01-01"))
        bands_list.append(g.select(emb, EMB_BANDS))
        names += [f"emb{i:02d}" for i in range(64)]
    else:
        # Plano B: sem AlphaEarth na região/ano, monta composições ópticas/radar para não deixar o SVM só com 3 bandas.
        comp_stack, comp_names, dw, _s1 = _composites(g, region, year, radar=radar)
        bands_list.append(comp_stack)
        names += list(comp_names)

    if "agro" in sources:
        ay = min(year, MB_AGRO_LAST_YEAR)
        irr_raw = g.f("Image.unmask", input=g.select(g.f("Image.load", id=g.c(MB_AGRO_IRRIGATION)), [f"classification_{ay}"]), value=g.k(0))
        irr = g.f("Image.multiply", image1=g.f("Image.gt", image1=irr_raw, image2=g.k(0)), image2=g.k(0.25))
        cyc_raw = g.f("Image.unmask", input=g.select(g.f("Image.load", id=g.c(MB_AGRO_CYCLES)), [f"classification_{ay}"]), value=g.k(0))
        cyc = g.f("Image.multiply", image1=g.f("Image.toFloat", value=cyc_raw), image2=g.k(0.10))
        bands_list += [irr, cyc]
        names += ["irrigacao", "ciclos"]

    if "ch" in sources:
        # Leitura direta reamostrada na grade de saída (10 m), sem reduceNeighborhood na grade de 1 m (evita erro 503).
        ch_col = g.f("Collection.filter", collection=g.f("ImageCollection.load", id=g.c(CH_ASSET)),
                     filter=g.f("Filter.intersects", leftField=g.c(".geo"), rightValue=region))
        ch_raw = g.f("Image.unmask", input=g.f("ImageCollection.mosaic", collection=ch_col), value=g.k(0))
        ch_scaled = g.f("Image.multiply", image1=g.f("Image.toFloat", value=ch_raw), image2=g.k(0.015))
        bands_list.append(ch_scaled)
        names.append("dossel")

    if "mb11" in sources:
        mb_image, mb_band = MB11_ASSET, f"classification_{year}"

    stack = g.add_bands(*bands_list)
    features = g.f("Image.rename", input=stack, names=g.c(names))
    if dw is None:
        dw = g.reduce(g.collection(DW_ASSET, region, start, end), "Reducer.mean")

    mb = g.f("Image.load", id=g.c(mb_image))
    if mb_band == "classification":
        current, stable = g.select(mb, [mb_band]), None
    else:
        current = g.select(mb, [f"classification_{year}"])
        stable = None
        for back in STABLE_YEARS:
            same = g.f("Image.eq", image1=current, image2=g.select(mb, [f"classification_{year - back}"]))
            stable = same if stable is None else g.f("Image.and", image1=stable, image2=same)
    label = g.f("Image.remap", image=current, **{"from": g.c([code for code, _ in _ENGINE_CODES]), "to": g.c([v for _, v in _ENGINE_CODES])})
    dwb = lambda name: g.select(dw, [f"{name}_mean"])  # noqa: E731
    woody = g.f("Image.add", image1=dwb("trees"), image2=dwb("shrub_and_scrub"))
    is_ = lambda *keys: _any(g, [g.f("Image.eq", image1=label, image2=g.k(aa.GROUP_INDEX[k] + 1)) for k in keys])  # noqa: E731
    both = lambda a, b: g.f("Image.and", image1=a, image2=b)  # noqa: E731
    agrees = _any(g, [
        g.f("Image.eq", image1=label, image2=g.k(POMAR)),
        both(is_("vegetacao"), g.f("Image.gte", image1=woody, image2=g.k(CONSENSUS_WOODY))),
        both(is_("pastagem", "lavoura", "solo_exposto"), g.f("Image.lt", image1=woody, image2=g.k(CONSENSUS_OPEN))),
        both(is_("construcoes"), g.f("Image.gte", image1=dwb("built"), image2=g.k(0.25))),
        both(is_("agua"), g.f("Image.gte", image1=dwb("water"), image2=g.k(0.5))),
        is_("campo_nativo", "silvicultura"),
    ])
    keep = agrees if stable is None else both(stable, agrees)
    label = g.f("Image.rename", input=g.f("Image.updateMask", image=label, mask=keep), names=g.c(["label"]))

    samples = g.f("Image.stratifiedSample", image=g.f("Image.addBands", dstImg=features, srcImg=label),
                  numPoints=g.c(num_points), classBand=g.c("label"), region=region,
                  scale=g.c(sample_scale), seed=g.c(7), tileScale=g.c(tile_scale), dropNulls=g.c(True))
    if "svm_lin" in sources:
        svm = g.f("Classifier.libsvm", kernelType=g.c("LINEAR"), cost=g.c(1.0))
    else:
        svm = g.f("Classifier.libsvm", kernelType=g.c("RBF"), gamma=g.c(0.5), cost=g.c(10.0))
    trained_svm = g.f("Classifier.train", classifier=svm, features=samples, classProperty=g.c("label"), inputProperties=g.c(names))
    trained_cos = g.f("Classifier.train", classifier=g.f("Classifier.minimumDistance", metric=g.c("cosine")),
                      features=samples, classProperty=g.c("label"), inputProperties=g.c(names))
    klass_svm = g.f("Image.classify", image=features, classifier=trained_svm, outputName=g.c("c"))
    klass_cos = g.f("Image.classify", image=features, classifier=trained_cos, outputName=g.c("cc"))
    same_clf = g.f("Image.eq", image1=klass_svm, image2=klass_cos)
    score = g.f("Image.add", image1=g.k(V5_DISAGREE_SCORE),
                image2=g.f("Image.multiply", image1=same_clf, image2=g.k(V5_AGREE_SCORE - V5_DISAGREE_SCORE)))
    code = g.f("Image.add", image1=g.f("Image.multiply", image1=klass_svm, image2=g.k(16)), image2=score)
    return g.done(g.f("Image.toUint8", value=code))


def _engine_expression(year: int, bounds: tuple[float, float, float, float], mb_image: str, mb_band: str, version: int = 1,
                       radar: bool = True, sources: frozenset[str] = frozenset(), tiles: list[str] | None = None) -> dict[str, Any]:
    """Motor SiSFarm: classe (1–9, índice do grupo + 1) × 16 + score (0–15) por pixel.
    radar=False: só Sentinel-2 (há regiões, como partes de MG, sem cena do Sentinel-1 no ano).
    tiles: blocos do cache (motor 4) — lê as composições prontas em vez de montá-las; o resto é idêntico."""
    if version == 5:
        return _v5_expression(year, bounds, mb_image, mb_band, sources=sources, radar=radar)
    g = _Graph()
    west, south, east, north = bounds
    m = TRAIN_MARGIN_DEG
    region = g.rect(west - m, south - m, east + m, north + m)
    start, end = f"{year}-01-01", f"{year + 1}-01-01"

    if tiles:
        names = list(FEATURES if radar else [f for f in FEATURES if f not in RADAR_FEATURES])
        block = g.f("ImageCollection.mosaic", collection=g.f("ImageCollection.fromImages", images={"arrayValue": {"values": [
            g.f("Image.load", id=g.c(asset)) for asset in tiles]}}))
        stack = g.f("Image.divide", image1=g.f("Image.toFloat", value=g.select(block, names)),
                    image2=g.f("Image.constant", value=g.c([FEATURE_SCALE.get(n, 1) for n in names])))
        dw, s1 = None, None
    else:
        stack, names, dw, s1 = _composites(g, region, year, radar)
    if version == 2:
        stack = g.add_bands(stack, _phenology(g, region, year), *([g.select(g.reduce(s1, "Reducer.stdDev"), ["VH_stdDev"])] if radar else []))
        names = FEATURES_V2 if radar else [f for f in FEATURES_V2 if f not in RADAR_FEATURES]
    if version == 4:
        names = list(names)
        if "emb" in sources:
            ey = min(year, EMB_LAST_YEAR)
            emb = g.f("ImageCollection.mosaic", collection=g.collection(EMB_ASSET, region, f"{ey}-01-01", f"{ey + 1}-01-01"))
            stack = g.add_bands(stack, g.select(emb, EMB_BANDS))
            names += [f"emb{i:02d}" for i in range(64)]
        if "agro" in sources:
            ay = min(year, MB_AGRO_LAST_YEAR)
            for asset, name in ((MB_AGRO_IRRIGATION, "irrigacao"), (MB_AGRO_CYCLES, "ciclos")):
                band = g.select(g.f("Image.load", id=g.c(asset)), [f"classification_{ay}"])
                stack = g.add_bands(stack, g.f("Image.unmask", input=band, value=g.k(0)))
                names.append(name)
        if "mb11" in sources:
            mb_image, mb_band = MB11_ASSET, f"classification_{year}"
    features = g.f("Image.rename", input=stack, names=g.c(names))

    # Rótulos de treino: MapBiomas reclassificado nos grupos do SiSFarm, só pixels estáveis.
    mb = g.f("Image.load", id=g.c(mb_image))
    if mb_band == "classification":  # coleção com uma imagem por ano: sem histórico para conferir estabilidade
        current, stable = g.select(mb, [mb_band]), None
    else:
        current = g.select(mb, [f"classification_{year}"])
        stable = None
        for back in STABLE_YEARS:
            same = g.f("Image.eq", image1=current, image2=g.select(mb, [f"classification_{year - back}"]))
            stable = same if stable is None else g.f("Image.and", image1=stable, image2=same)
    label = g.f("Image.remap", image=current, **{"from": g.c([code for code, _ in _ENGINE_CODES]), "to": g.c([v for _, v in _ENGINE_CODES])})
    # Treino por consenso: só entra o pixel em que o Dynamic World confirma o MapBiomas. Assim o motor não
    # aprende os vícios do MapBiomas na região (ex.: Caatinga fechada marcada como pastagem).
    if tiles:
        dwb = lambda name: g.f("Image.divide", image1=g.f("Image.toFloat", value=g.select(block, [f"dw_{name}"])), image2=g.k(10000))  # noqa: E731
    else:
        dwb = lambda name: g.select(dw, [f"{name}_mean"])  # noqa: E731
    woody = g.f("Image.add", image1=dwb("trees"), image2=dwb("shrub_and_scrub"))
    is_ = lambda *keys: _any(g, [g.f("Image.eq", image1=label, image2=g.k(aa.GROUP_INDEX[k] + 1)) for k in keys])  # noqa: E731
    both = lambda a, b: g.f("Image.and", image1=a, image2=b)  # noqa: E731
    # Pomar: as lavouras perenes do MapBiomas (café, citros, outras perenes) entram como classe própria e não passam
    # pelo filtro de "pouca árvore" — são lenhosas. (Rótulos de pomar inventados pelos sinais confundiram a Caatinga
    # verde de beira de rio; a separação pomar × mata por sinais é feita no cruzamento, com o desenho do talhão.)
    is_pomar = g.f("Image.eq", image1=label, image2=g.k(POMAR))
    agrees = _any(g, [
        is_pomar,
        both(is_("vegetacao"), g.f("Image.gte", image1=woody, image2=g.k(CONSENSUS_WOODY))),
        both(is_("pastagem", "lavoura", "solo_exposto"), g.f("Image.lt", image1=woody, image2=g.k(CONSENSUS_OPEN))),
        both(is_("construcoes"), g.f("Image.gte", image1=dwb("built"), image2=g.k(0.25))),
        both(is_("agua"), g.f("Image.gte", image1=dwb("water"), image2=g.k(0.5))),
        is_("campo_nativo", "silvicultura"),
    ])
    keep = agrees if stable is None else both(stable, agrees)
    label = g.f("Image.updateMask", image=label, mask=keep)
    label = g.f("Image.rename", input=label, names=g.c(["label"]))
    samples = g.f("Image.stratifiedSample", image=g.f("Image.addBands", dstImg=features, srcImg=label), numPoints=g.c(TRAIN_POINTS),
                  classBand=g.c("label"), region=region, scale=g.c(10), seed=g.c(7), tileScale=g.c(4), dropNulls=g.c(True))
    trained = g.f("Classifier.train", classifier=g.f("Classifier.smileRandomForest", numberOfTrees=g.c(TREES), minLeafPopulation=g.c(3), seed=g.c(7)),
                  features=samples, classProperty=g.c("label"), inputProperties=g.c(names))
    klass = g.f("Image.classify", image=features, classifier=trained, outputName=g.c("c"))
    probs = g.f("Image.classify", image=features, outputName=g.c("p"),
                classifier=g.f("Classifier.setOutputMode", classifier=trained, mode=g.c("MULTIPROBABILITY")))
    best = g.f("Image.arrayFlatten", image=g.f("Image.arrayReduce", input=probs, reducer=g.f("Reducer.max"), axes=g.c([0])),
               coordinateLabels=g.c([["p"]]))
    conf = g.f("Image.min", image1=g.f("Image.round", value=g.f("Image.multiply", image1=best, image2=g.k(15))), image2=g.k(15))
    code = g.f("Image.add", image1=g.f("Image.multiply", image1=klass, image2=g.k(16)), image2=conf)
    return g.done(g.f("Image.toUint8", value=code))


# Medição de consumo (EECU) por análise: ids dos perfis do Earth Engine das consultas desta análise.
_PROFILE: contextvars.ContextVar[list[str] | None] = contextvars.ContextVar("area_check_profile", default=None)


def _profile_eecu(ids: list[str]) -> float | None:
    """Soma o EECU·s de todas as consultas da análise (Profile.getProfiles do Earth Engine)."""
    if not ids:
        return None
    creds = aa._ee_credentials()
    if not creds:
        return None
    expression = {"result": "0", "values": {"0": {"functionInvocationValue": {
        "functionName": "Profile.getProfiles", "arguments": {"ids": {"constantValue": ids}}}}}}
    text = ""
    for attempt in range(3):  # o perfil pode levar alguns segundos para ficar pronto
        try:
            response = httpx.post(f"{aa.EE_API}/projects/{aa._ee_project(creds)}/value:compute", headers=aa._ee_headers(creds),
                                  json={"expression": expression}, timeout=60)
            response.raise_for_status()
            text = response.json().get("result", "")
            break
        except Exception as exc:
            logger.info("Não consegui ler o consumo do Earth Engine (tentativa %s): %s", attempt + 1, exc)
            time.sleep(2)
    if not text:
        return None
    total = 0.0
    for line in str(text).splitlines()[1:]:
        first = line.strip().split(" ", 1)[0]
        try:
            total += float(first)
        except ValueError:
            continue
    return round(total, 1)


class _EngineComputeError(aa.AreaAnalysisError):
    """Falha transitória ou de serviço no Earth Engine (queda, demora, limite ou erro de cálculo).

    Herda de AreaAnalysisError para manter o contrato HTTP 422 quando até a reserva falha,
    mas permite que check_land_use acione a reserva automática V5 -> V4 -> V1.
    """


def _compute(expression: dict[str, Any], width: int, height: int, left: float, top: float, step: float, what: str) -> bytearray:
    creds = aa._ee_credentials()
    project = aa._ee_project(creds) if creds else ""
    if not creds or not project:
        raise aa.AreaAnalysisError("A conferência precisa do Google Earth Engine configurado.")
    body = {
        "expression": expression,
        "fileFormat": "NPY",
        "grid": {
            "dimensions": {"width": width, "height": height},
            "affineTransform": {"scaleX": step, "shearX": 0, "translateX": left, "shearY": 0, "scaleY": -step, "translateY": top},
            "crsCode": "EPSG:4326",
        },
    }
    headers = aa._ee_headers(creds)
    ids = _PROFILE.get()
    if ids is not None:
        headers = {**headers, "X-Earth-Engine-Computation-Profiling": "1"}
    try:
        response = httpx.post(f"{aa.EE_API}/projects/{project}/image:computePixels", headers=headers, json=body, timeout=170)
        if ids is not None and response.headers.get("x-earth-engine-computation-profile"):
            ids.append(response.headers["x-earth-engine-computation-profile"])
        response.raise_for_status()
        return aa._parse_npy(response.content, width, height)
    except Exception as exc:
        detail = exc.response.text[:400] if isinstance(exc, httpx.HTTPStatusError) else str(exc)[:400]
        logger.warning("Conferência (%s) indisponível: %s", what, detail)
        # Módulo só do super admin: o motivo do Earth Engine ajuda a resolver sem abrir os logs.
        raise _EngineComputeError(f"Não consegui conferir com o satélite ({what}) agora. Motivo: {detail}") from exc


def _fetch_dw(year: int, width: int, height: int, left: float, top: float, step: float, bounds: tuple[float, float, float, float]) -> bytearray:
    return _compute(_dw_expression(year, bounds), width, height, left, top, step, "Dynamic World")


class _Pixels(bytearray):
    """Pixels do motor com as fontes que ficaram de fora (plano B)."""
    no_radar = False
    dropped: tuple[str, ...] = ()


def _missing_source(message: str, active: set[str]) -> str | None:
    """Qual fonte opcional faltou, pelo erro do Earth Engine (bandas vazias ou ativo/ano inexistente)."""
    for source, marks in SOURCE_ERRORS.items():
        if source in active and any(mark in message for mark in marks):
            return source
    return None


def _fetch_engine(year: int, width: int, height: int, left: float, top: float, step: float, bounds: tuple[float, float, float, float],
                  mb_image: str, mb_band: str, version: int = 1, sources: frozenset[str] = frozenset(),
                  tiles: list[str] | None = None, radar: bool = True) -> bytearray:
    # Plano B: se uma fonte opcional não existir no ano/região (ex.: sem Sentinel-1 em partes de MG), o motor segue sem ela
    # em vez de falhar a conferência inteira. Cada nova tentativa tira só a fonte que o Earth Engine apontou.
    active = {"radar", *sources} if radar else set(sources)
    dropped: list[str] = [] if radar else ["radar"]
    while True:
        if version == 4:
            extra: dict[str, Any] = {"sources": frozenset(active - {"radar"}), "tiles": tiles}
        elif version == 5:
            extra = {"sources": frozenset(active - {"radar"})}
        else:
            extra = {}
        expression = _engine_expression(year, bounds, mb_image, mb_band, version, radar="radar" in active, **extra)
        try:
            data = _compute(expression, width, height, left, top, step, "motor SiSFarm")
        except aa.AreaAnalysisError as exc:
            missing = _missing_source(str(exc), active)
            if not missing:
                raise
            logger.info("Motor sem a fonte %s nesta área: seguindo sem ela", missing)
            active.discard(missing)
            dropped.append(missing)
            continue
        if not dropped:
            return data
        out = _Pixels(data)
        out.no_radar = "radar" in dropped
        out.dropped = tuple(dropped)
        return out


def _fetch_engine_cached(year: int, width: int, height: int, left: float, top: float, step: float,
                         bounds: tuple[float, float, float, float], mb_image: str, mb_band: str, version: int = 4,
                         sources: frozenset[str] = frozenset()) -> tuple[bytearray, dict[str, Any]]:
    """Motor 4 com o cache de blocos (experimental). Blocos prontos → lê as composições gravadas; faltando → processamento
    normal e gravação dos blocos em segundo plano; bloco com problema → processamento normal (plano B)."""
    from app.services import area_cache

    args = (year, width, height, left, top, step, bounds, mb_image, mb_band)
    info: dict[str, Any] = {"modo": "normal", "blocos": 0, "gravando": 0}
    try:
        found = area_cache.lookup(bounds, TRAIN_MARGIN_DEG, year)
        info.update(blocos=found["tiles"], gravando=found["pending"])
    except Exception as exc:  # banco/rede: segue sem cache
        logger.warning("Cache SiSGeo indisponível: %s", exc)
        found = {"assets": None}
    if found.get("assets"):
        try:
            engine = _fetch_engine(*args, version=version, sources=sources, tiles=found["assets"], radar=found["radar"])
            info["modo"] = "cache"
            return engine, info
        except aa.AreaAnalysisError as exc:
            logger.warning("Cache SiSGeo: bloco ilegível, seguindo sem cache: %s", exc)
            area_cache.mark_invalid(found["assets"], str(exc))
            info["modo"] = "reserva"
    engine = _fetch_engine(*args, version=version, sources=sources)
    if info["modo"] == "normal" and not info["gravando"]:
        area_cache.ensure_in_background(bounds, TRAIN_MARGIN_DEG, year, radar=not getattr(engine, "no_radar", False))
        info["gravacao_iniciada"] = True
    return engine, info


def _fetch_evidence(year: int, width: int, height: int, left: float, top: float, step: float, bounds: tuple[float, float, float, float],
                    mb_image: str, mb_band: str, version: int = 1) -> bytearray:
    return _compute(_evidence_expression(year, bounds, mb_image, mb_band, version), width, height, left, top, step, "sinais de cultivo")


_MB_SOURCE: dict[str, tuple[str, str]] = {}


def _mb_source() -> tuple[str, str]:
    """Imagem e banda do MapBiomas em uso (o motor treina com o mesmo mapa)."""
    from app.core.config import get_settings

    asset = get_settings().mapbiomas_asset.strip().strip("/")
    if asset not in _MB_SOURCE:
        creds = aa._ee_credentials() or {}
        try:
            image, band, _year, _collection = aa._mapbiomas_band(asset, creds.get("client_email", ""))
        except Exception:
            image, band, _year, _collection = aa._mapbiomas_band(aa.MAPBIOMAS_FALLBACK_ASSET, creds.get("client_email", ""))
        _MB_SOURCE[asset] = (image, band)
    return _MB_SOURCE[asset]


# --------------------------------------------------------------------------- cruzamento

def _dw_votes(code: int) -> tuple[bool, bool]:
    """(lenhosa clara, aberta clara) num pixel do Dynamic World."""
    woody, grass, worked = code // 36, (code // 6) % 6, code % 6
    return woody >= DW_WOODY, woody <= 1 and grass + worked >= DW_OPEN


def _rects(cells: list[tuple[int, int]]) -> list[tuple[int, int, int, int]]:
    """Junta as células em retângulos (x0, y0, x1, y1): corridas por linha, emendadas quando se repetem embaixo."""
    rows: dict[int, set[int]] = {}
    for x, y in cells:
        rows.setdefault(y, set()).add(x)
    out: list[tuple[int, int, int, int]] = []
    active: dict[tuple[int, int], int] = {}
    for y in range(min(rows), max(rows) + 2):
        xs = sorted(rows.get(y, ()))
        runs = set()
        i = 0
        while i < len(xs):
            j = i
            while j + 1 < len(xs) and xs[j + 1] == xs[j] + 1:
                j += 1
            runs.add((xs[i], xs[j] + 1))
            i = j + 1
        for run, y0 in list(active.items()):
            if run not in runs:
                out.append((run[0], y0, run[1], y))
                del active[run]
        for run in runs:
            active.setdefault(run, y)
    return out


def rectangularity(cells: list[tuple[int, int]]) -> float:
    """Quanto a mancha parece um talhão: área ÷ área do menor retângulo (em qualquer ângulo) que a contém."""
    pts = sorted({(x + dx, y + dy) for x, y in cells for dx in (0, 1) for dy in (0, 1)})
    if len(pts) < 3:
        return 1.0

    def half(points):
        out = []
        for p in points:
            while len(out) >= 2 and (out[-1][0] - out[-2][0]) * (p[1] - out[-2][1]) - (out[-1][1] - out[-2][1]) * (p[0] - out[-2][0]) <= 0:
                out.pop()
            out.append(p)
        return out[:-1]

    hull = half(pts) + half(pts[::-1])
    best = math.inf
    for i in range(len(hull)):
        (x0, y0), (x1, y1) = hull[i], hull[(i + 1) % len(hull)]
        length = math.hypot(x1 - x0, y1 - y0)
        if not length:
            continue
        ux, uy = (x1 - x0) / length, (y1 - y0) / length
        a = [px * ux + py * uy for px, py in hull]
        b = [-px * uy + py * ux for px, py in hull]
        best = min(best, (max(a) - min(a)) * (max(b) - min(b)))
    return min(1.0, len(cells) / best) if best else 1.0


def _trusted_kind(mb_key: str, eng_key: str | None, orchard_hint: bool) -> tuple[str, str, bool] | None:
    """Motor 6: o que fazer com a célula em que o modelo e o mapa de referência não dizem a mesma coisa."""
    native = ("vegetacao", "campo_nativo")
    if mb_key in ("construcoes", "agua") or eng_key == mb_key or (eng_key in native and mb_key in native):
        return None
    if eng_key:
        direction = ("pomar" if eng_key == "lavoura_perene" else "nativa" if eng_key in native
                     else "aberta" if mb_key in native else "divergencia")
        return direction, eng_key, True
    return ("pomar", "lavoura_perene", False) if orchard_hint and mb_key != "lavoura_perene" else None


def cross(grid: bytes, engine: bytes, dw: bytes, inside: bytes, width: int, height: int, left: float, top: float, step: float,
          area_ha: float, factor: int = FACTOR, evidence: bytes | None = None, open_orchards: bool = False,
          resolve: bool = False, trust_engine: bool = False) -> dict[str, Any]:
    """Cruza MapBiomas × motor SiSFarm × Dynamic World célula a célula e agrupa as discordâncias em manchas.

    resolve (motor 4): só vira sugestão o que tem confiança alta; pomar só pelos sinais, floresta plantada → nativa e
    qualquer outra divergência do motor com o MapBiomas viram "dúvidas" (segunda opinião da IA ou incerto).
    trust_engine (motor 6): o que o modelo viu com confiança vira sugestão; só a suspeita de pomar vira dúvida."""
    lookup = aa._MB_TO_GROUP
    fine_w = width * factor
    subs = factor * factor
    need = max(1, round(CELL_NEED * subs / 9))
    agree_need = max(1, round(DW_AGREE * subs / 9))
    veg = aa.GROUP_INDEX["vegetacao"] + 1
    campo, silv = aa.GROUP_INDEX["campo_nativo"] + 1, aa.GROUP_INDEX["silvicultura"] + 1
    woody_keys = {"vegetacao", "silvicultura", "lavoura_perene"}
    open_labels = {aa.GROUP_INDEX[k] + 1 for k in OPEN_KEYS} | {POMAR}
    kind = [None] * (width * height)  # (direção, alvo, alta?)
    backed = bytearray(width * height)  # pomar: o motor também vê plantio (não só os sinais de cultivo)
    history = bytearray(width * height)
    stable_cell = bytearray(width * height)
    weights = [0.0] * (width * height)
    total = 0.0
    engine_mass: dict[str, float] = {}
    agree = compared = 0.0
    for y in range(height):
        weight = math.cos(math.radians(top - (y + 0.5) * step))
        for x in range(width):
            i = y * width + x
            if not inside[i]:
                continue
            total += weight
            weights[i] = weight
            votes: dict[int, int] = {}
            dw_woody = dw_open = ev_orchard = ev_history = ev_stable = 0
            for fy in range(factor):
                base = (y * factor + fy) * fine_w + x * factor
                for fx in range(factor):
                    if evidence is not None:
                        ev = evidence[base + fx]
                        ev_orchard += (ev & (EV_IRRIGATED | EV_HISTORY)) == (EV_IRRIGATED | EV_HISTORY) or bool(ev & EV_PERENNIAL)
                        ev_history += bool(ev & EV_HISTORY)
                        ev_stable += (ev & (EV_STABLE | EV_HISTORY)) == (EV_STABLE | EV_HISTORY)
                    e = engine[base + fx]
                    if e % 16 >= ENGINE_CONF and e // 16:
                        votes[e // 16] = votes.get(e // 16, 0) + 1
                    w, o = _dw_votes(dw[base + fx])
                    dw_woody += w
                    dw_open += o
            top_label = max(votes, key=votes.get) if votes else 0
            top_votes = votes.get(top_label, 0)
            eng_key = _LABELS.get(top_label) if top_votes * 2 > subs else None
            if eng_key:
                engine_mass[eng_key] = engine_mass.get(eng_key, 0.0) + weight
            group = lookup.get(grid[i])
            if group is None:
                continue
            mb_key = aa.GROUPS[group]["key"]
            if eng_key:
                compared += weight
                if eng_key == mb_key or eng_key in SAME.get(mb_key, ()):
                    agree += weight
            pomar_eng = votes.get(POMAR, 0) >= need
            orchard = pomar_eng or ev_orchard >= need
            history[i] = ev_history >= need
            stable_cell[i] = ev_stable >= need
            if trust_engine:
                kind[i] = _trusted_kind(mb_key, eng_key, ev_stable >= need)
                backed[i] = bool(eng_key)
                continue
            if mb_key in WRONG_OPEN and votes.get(veg, 0) >= need and not orchard:
                kind[i] = ("nativa", "vegetacao", dw_woody >= agree_need)
            elif mb_key in ("vegetacao", "campo_nativo") and orchard:
                kind[i] = ("pomar", "lavoura_perene", pomar_eng and ev_orchard >= agree_need)
                backed[i] = pomar_eng
            elif mb_key in ("pastagem", "mosaico", "lavoura") and pomar_eng and max(ev_orchard, ev_stable) >= agree_need:
                kind[i] = ("pomar", "lavoura_perene", True)
                backed[i] = 1
            elif open_orchards and mb_key in ("pastagem", "mosaico", "lavoura") and ev_stable >= need:
                kind[i] = ("pomar", "lavoura_perene", False)  # só sinais: exige talhão de bordas retas (abaixo)
            elif resolve and mb_key == "silvicultura" and votes.get(veg, 0) + votes.get(campo, 0) >= need and votes.get(silv, 0) < need:
                # Mata dentro do eucalipto (Mucuri): o Dynamic World vê "árvore" nos dois, então não confirma — vai como dúvida.
                kind[i] = ("nativa", "vegetacao" if votes.get(veg, 0) >= votes.get(campo, 0) else "campo_nativo", False)
            elif mb_key == "vegetacao":
                opens = {k: v for k, v in votes.items() if k in open_labels}
                if sum(opens.values()) >= need:
                    target = _LABELS[max(opens, key=opens.get)]
                    kind[i] = ("aberta", target, dw_open >= agree_need)
            if resolve and not kind[i] and eng_key and eng_key != mb_key and eng_key not in SAME.get(mb_key, ()) \
                    and mb_key not in SAME.get(eng_key, ()):
                # Divergência sem regra própria: o motor vê outra classe com maioria dos votos.
                kind[i] = ("divergencia", eng_key, (dw_woody if eng_key in woody_keys else dw_open) >= agree_need)
    if total <= 0:
        return {"suggestions": [], "engine": {"classes": [], "agreement_pct": None}}

    seen = bytearray(width * height)
    found = []
    dropped: list[dict[str, Any]] = []  # pomar só pelos sinais, descartado por não ter bordas retas (calibração)
    for start in range(width * height):
        if not kind[start] or seen[start]:
            continue
        direction, target = kind[start][0], kind[start][1]
        stack, cells, mass, strong, froms, eng_mass, hist_mass, stab_mass = [start], [], 0.0, 0.0, {}, 0.0, 0.0, 0.0
        seen[start] = 1
        while stack:
            i = stack.pop()
            x, y = i % width, i // width
            cells.append((x, y))
            mass += weights[i]
            if kind[i][2]:
                strong += weights[i]
            eng_mass += weights[i] * backed[i]
            hist_mass += weights[i] * history[i]
            stab_mass += weights[i] * stable_cell[i]
            key = aa.GROUPS[lookup[grid[i]]]["key"]
            froms[key] = froms.get(key, 0.0) + weights[i]
            for nx, ny in ((x + 1, y), (x - 1, y), (x, y + 1), (x, y - 1)):
                if 0 <= nx < width and 0 <= ny < height:
                    j = ny * width + nx
                    # "Só sinais" e "o motor também vê" não se misturam: cada mancha passa pela sua própria regra.
                    if kind[j] and not seen[j] and kind[j][0] == direction and kind[j][1] == target and backed[j] == backed[start]:
                        seen[j] = 1
                        stack.append(j)
        hectares = area_ha * mass / total
        if hectares < (DOUBT_MIN_HA if direction == "divergencia" else MIN_HA):
            continue
        # Tira de 1–2 pixels na divisa entre duas classes é erro de borda (as imagens não casam ao metro): fica de fora.
        members = set(cells)
        if not any(all(n in members for n in ((x + 1, y), (x - 1, y), (x, y + 1), (x, y - 1))) for x, y in cells):
            continue
        rect = rectangularity(cells) if direction == "pomar" else None
        # Só os sinais de cultivo, sem o motor ver plantio: exige talhão de bordas retas (o desenho do plantio) e ≥ 1 ha.
        # (No motor 6 basta o tamanho: quem confere o desenho é a visão de 2 m ou a IA.)
        if direction == "pomar" and eng_mass < 0.5 * mass and ((rect < RECT_MIN and not trust_engine) or hectares < POMAR_SIGNS_HA):
            cx = sum(c[0] for c in cells) / len(cells)
            cy = sum(c[1] for c in cells) / len(cells)
            dropped.append({"ha": round(hectares, 1), "retangular": round(rect, 2),
                            "centro": [round(top - (cy + 0.5) * step, 5), round(left + (cx + 0.5) * step, 5)]})
            continue
        found.append({"cells": cells, "hectares": hectares, "to": target, "from": max(froms, key=froms.get), "direction": direction,
                      "high": strong >= 0.6 * mass, "dw_share": round(100 * strong / mass), "rect": rect,
                      "engine": eng_mass >= 0.5 * mass, "history": hist_mass >= 0.5 * mass, "stable": stab_mass >= 0.5 * mass})
    found.sort(key=lambda s: (not s["high"], -s["hectares"]))
    seen_pct = 100 * sum(engine_mass.values()) / total if total > 0 else 0.0
    # No motor 6 falta de imagem já é falha de leitura; pouca leitura segura só quer dizer um modelo em dúvida.
    low_coverage = seen_pct < LOW_COVERAGE_PCT and not trust_engine
    doubts: list[dict[str, Any]] = []
    if resolve:
        auto, pending = [], []
        for s in found:
            s["score"] = round(0.6 * s["dw_share"] / 100 + 0.4 * (s["engine"] or s["direction"] != "pomar"), 2)
            sure = s["high"] if trust_engine else s["high"] and s["direction"] in ("pomar", "nativa", "aberta") and (s["direction"] != "pomar" or s["engine"]) \
                and not (s["direction"] == "nativa" and s["from"] == "silvicultura")
            (auto if sure and not low_coverage else pending).append(s)
        found = auto
        pending.sort(key=lambda s: -s["hectares"])
        for n, s in enumerate(pending, start=1):
            cx = sum(c[0] for c in s["cells"]) / len(s["cells"])
            cy = sum(c[1] for c in s["cells"]) / len(s["cells"])
            if trust_engine:
                why = "pode ser café ou pomar, mas o modelo não tem certeza"
            elif s["direction"] == "pomar":
                why = "pomar só pelos sinais de cultivo (o motor não vê plantio)"
            elif s["direction"] == "nativa" and s["from"] == "silvicultura":
                why = "parece mata nativa dentro da floresta plantada"
            elif s["direction"] == "divergencia":
                why = "o motor vê outra classe e não há regra para decidir"
            else:
                why = "o motor vê a mudança, mas o Dynamic World não confirma"
            review = not low_coverage and n <= MAX_DOUBTS
            rects_d = _rects(s["cells"])
            insets_d, outlines_d = [], []
            for x0, y0, x1, y1 in rects_d:
                iw, ie = left + (x0 + INSET) * step, left + (x1 - INSET) * step
                inn, iss = top - (y0 + INSET) * step, top - (y1 - INSET) * step
                insets_d.append([[[iw, inn], [ie, inn], [ie, iss], [iw, iss], [iw, inn]]])
                ow, oe, onn, oss = left + x0 * step, left + x1 * step, top - y0 * step, top - y1 * step
                outlines_d.append([[[ow, onn], [oe, onn], [oe, oss], [ow, oss], [ow, onn]]])
            doubts.append({"id": f"d{n}", "from": s["from"], "to": s["to"], "kind": s["direction"], "hectares": round(s["hectares"], 2),
                           "score": s["score"], "reason": why, "status": "ia" if review else "incerto",
                           "center": [top - (cy + 0.5) * step, left + (cx + 0.5) * step],
                           "geometry": {"type": "MultiPolygon", "coordinates": insets_d},
                           "shape": {"type": "MultiPolygon", "coordinates": outlines_d}})

    suggestions = []
    for n, s in enumerate(found[:MAX_SUGGESTIONS], start=1):
        polygons, outline = [], []
        for x0, y0, x1, y1 in _rects(s["cells"]):
            # A correção usa um recuo de ¼ de pixel: assim ela pega exatamente estas células na grade do MapBiomas.
            w, e = left + (x0 + INSET) * step, left + (x1 - INSET) * step
            nn, ss = top - (y0 + INSET) * step, top - (y1 - INSET) * step
            polygons.append([[[w, nn], [e, nn], [e, ss], [w, ss], [w, nn]]])
            w, e, nn, ss = left + x0 * step, left + x1 * step, top - y0 * step, top - y1 * step
            outline.append([[[w, nn], [e, nn], [e, ss], [w, ss], [w, nn]]])
        cx = sum(c[0] for c in s["cells"]) / len(s["cells"])
        cy = sum(c[1] for c in s["cells"]) / len(s["cells"])
        to, src = aa.GROUPS[aa.GROUP_INDEX[s["to"]]], aa.GROUPS[aa.GROUP_INDEX[s["from"]]]
        if s["direction"] == "pomar" and trust_engine:
            reason = "Parece café, pomar ou outra lavoura perene na imagem de satélite."
        elif s["direction"] == "pomar":
            signs = ["verde o ano todo, sem solo nu" if s["stable"] else "verde na seca"]
            if s["history"]:
                signs.append("já foi aberta antes")
            if s["rect"] is not None and s["rect"] >= RECT_MIN:
                signs.append("talhão de bordas retas")
            reason = "Parece pomar: " + ", ".join(signs) + "."
        else:
            reason = f"Na imagem parece {'mata' if s['to'] == 'vegetacao' else to['name'].lower()}."
        suggestions.append({
            "id": f"s{n}", "to": s["to"], "to_name": to["name"], "to_color": to["color"],
            "kind": s["direction"],
            "from": s["from"], "from_name": src["name"], "from_color": src["color"],
            "hectares": round(s["hectares"], 2), "hectares_label": f"{aa._fmt(s['hectares'])} ha",
            "confidence": "alta" if s["high"] else "media", "reason": reason, **({"score": s["score"]} if resolve else {}),
            "center": [top - (cy + 0.5) * step, left + (cx + 0.5) * step],
            "geometry": {"type": "MultiPolygon", "coordinates": polygons},
            "shape": {"type": "MultiPolygon", "coordinates": outline},
        })
    classes = []
    for key, value in sorted(engine_mass.items(), key=lambda kv: -kv[1]):
        group = aa.GROUPS[aa.GROUP_INDEX[key]]
        ha = area_ha * value / total
        classes.append({"key": key, "name": group["name"], "color": group["color"], "hectares": round(ha, 2),
                        "hectares_label": f"{aa._fmt(ha)} ha", "share": round(100 * value / total, 1)})
    result = {
        "suggestions": suggestions,
        "engine": {
            "classes": classes,
            "agreement_pct": round(100 * agree / compared, 1) if compared else None,
            "classified_pct": round(seen_pct, 1),
            "pomar_descartadas": sorted(dropped, key=lambda d: -d["ha"])[:10],
        },
    }
    if resolve:
        if low_coverage:
            # Imagem insuficiente: o motor não confirma nem contesta o MapBiomas — a área toda vai à IA (ou fica incerta).
            cells = [(i % width, i // width) for i in range(width * height) if inside[i]]
            doubts.insert(0, {"id": "d0", "from": None, "to": None, "kind": "cobertura", "hectares": round(area_ha, 2), "score": 0.0,
                              "reason": "o motor não conseguiu classificar a área (nuvens ou imagem insuficiente)", "status": "ia",
                              "center": [top - (sum(c[1] for c in cells) / len(cells) + 0.5) * step, left + (sum(c[0] for c in cells) / len(cells) + 0.5) * step],
                              "shape": {"type": "MultiPolygon", "coordinates": [
                                  [[[left + x0 * step, top - y0 * step], [left + x1 * step, top - y0 * step], [left + x1 * step, top - y1 * step],
                                    [left + x0 * step, top - y1 * step], [left + x0 * step, top - y0 * step]]] for x0, y0, x1, y1 in _rects(cells)]}})
        result["doubts"] = doubts
        result["engine"]["imagem_insuficiente"] = low_coverage
    return result


def _classifier_agreement_pct(engine: bytes, width: int, height: int, shape: dict[str, Any],
                              left: float, top: float, step: float) -> float | None:
    """Fração dos pixels classificados dentro do perímetro em que o SVM e o classificador por cosseno concordam."""
    mask = Image.new("L", (width, height), 0)
    draw = ImageDraw.Draw(mask)
    to_px = lambda p: ((p[0] - left) / step, (top - p[1]) / step)  # noqa: E731
    for polygon in shape["coordinates"]:
        outer, *holes = polygon
        draw.polygon([to_px(p) for p in outer], fill=1)
        for hole in holes:
            draw.polygon([to_px(p) for p in hole], fill=0)
    inside = mask.tobytes()
    classified = agreed = 0
    for ins, val in zip(inside, engine):
        if not ins or not (val // 16):
            continue
        classified += 1
        if val % 16 >= ENGINE_CONF:
            agreed += 1
    return round(100.0 * agreed / classified, 1) if classified else None


def _rasterize_geojson_to_grid(geometry: dict[str, Any], width: int, height: int, left: float, top: float, step: float) -> bytes:
    """Rasteriza Polygon/MultiPolygon GeoJSON numa grade (width x height) com coordenadas (left, top, step)."""
    mask = Image.new("L", (width, height), 0)
    draw = ImageDraw.Draw(mask)
    to_px = lambda p: ((p[0] - left) / step, (top - p[1]) / step)  # noqa: E731
    gtype = geometry.get("type")
    polys = geometry.get("coordinates", []) if gtype == "MultiPolygon" else [geometry.get("coordinates", [])] if gtype == "Polygon" else []
    for polygon in polys:
        if not polygon:
            continue
        outer, *holes = polygon
        if len(outer) >= 3:
            draw.polygon([to_px(p) for p in outer], fill=1)
        for hole in holes:
            if len(hole) >= 3:
                draw.polygon([to_px(p) for p in hole], fill=0)
    return mask.tobytes()


def _merge_vision_candidates(
    result: dict[str, Any],
    vision: dict[str, Any],
    grid: bytes,
    inside: bytes,
    width: int,
    height: int,
    left: float,
    top: float,
    step: float,
    area_ha: float,
) -> None:
    """Integra polígonos de lavoura perene confirmados pela visão CBERS-4A 2 m ao retorno do Motor 5.

    - Polígonos `alta_confianca` da visão 2 m entram como sugestões de lavoura perene de confiança ALTA,
      substituindo sugestões parciais de pomar que caiam sobre o mesmo talhão (evitando duplicidade).
    - Polígonos `inconclusivo` da visão 2 m entram em `doubts` para revisão humana ou escalonamento VLM (Etapa 6).
    """
    candidates = vision.get("candidates") or []
    inconclusives = vision.get("inconclusive") or []
    if not candidates and not inconclusives:
        return

    lookup = aa._MB_TO_GROUP
    perene_group = aa.GROUPS[aa.GROUP_INDEX["lavoura_perene"]]
    existing_sugg = list(result.get("suggestions") or [])

    # Marca quais células 30 m foram cobertas por polígonos confirmados da visão 2 m
    vision_cells_union = bytearray(width * height)
    new_vision_suggestions: list[dict[str, Any]] = []
    for idx, cand in enumerate(candidates, start=1):
        geom = cand.get("geometry")
        if not geom:
            continue
        c_mask = _rasterize_geojson_to_grid(geom, width, height, left, top, step)
        from_counts: dict[str, int] = {}
        covered = 0
        for i in range(width * height):
            if inside[i] and c_mask[i]:
                vision_cells_union[i] = 1
                covered += 1
                grp = lookup.get(grid[i])
                if grp is not None:
                    k = aa.GROUPS[grp]["key"]
                    from_counts[k] = from_counts.get(k, 0) + 1
        if not covered:
            continue
        from_key = max(from_counts, key=from_counts.get) if from_counts else "pastagem"
        src = aa.GROUPS[aa.GROUP_INDEX[from_key]]
        ha = round(float(cand["hectares"]), 2)
        spacing = cand.get("row_spacing_m")
        spacing_txt = f" (fileiras ~{str(spacing).replace('.', ',')} m)" if spacing else ""
        new_vision_suggestions.append({
            "id": f"v{idx}",
            "to": "lavoura_perene",
            "to_name": perene_group["name"],
            "to_color": perene_group["color"],
            "kind": "pomar",
            "source_origin": "visao_cbers_2m",
            "from": from_key,
            "from_name": src["name"],
            "from_color": src["color"],
            "hectares": ha,
            "hectares_label": f"{aa._fmt(ha)} ha",
            "confidence": "alta",
            "score": cand.get("score", 0.9),
            "reason": f"Pomar/lavoura perene confirmado por visão CBERS-4A 2 m{spacing_txt} e cobertura estável no ano.",
            "center": cand["center"],
            "geometry": geom,
            "shape": geom,
            "vision_metrics": {
                "fft_log_z": cand.get("fft_log_z"),
                "fft_conc": cand.get("fft_conc"),
                "coherence": cand.get("coherence"),
                "row_spacing_m": spacing,
                "stable_green_frac": cand.get("stable_green_frac"),
            },
        })

    # Remove sugestões antigas de pomar que sobrepõem >= 40% com os polígonos consolidados da visão 2 m (sem duplicar)
    kept_existing: list[dict[str, Any]] = []
    for s in existing_sugg:
        if s.get("kind") == "pomar" and new_vision_suggestions and s.get("shape"):
            s_mask = _rasterize_geojson_to_grid(s["shape"], width, height, left, top, step)
            s_tot = sum(1 for i in range(width * height) if inside[i] and s_mask[i])
            s_ov = sum(1 for i in range(width * height) if inside[i] and s_mask[i] and vision_cells_union[i])
            if s_tot > 0 and (s_ov / s_tot) >= 0.35:
                continue
        kept_existing.append(s)

    combined = new_vision_suggestions + kept_existing
    combined.sort(key=lambda s: (s.get("confidence") != "alta", -float(s.get("hectares") or 0)))
    result["suggestions"] = combined[:MAX_SUGGESTIONS]

    # Adiciona manchas limítrofes da visão 2 m como dúvidas (escalonáveis para IA na Etapa 6)
    doubts = list(result.get("doubts") or [])
    for idx, inc in enumerate(inconclusives, start=1):
        geom = inc.get("geometry")
        if not geom:
            continue
        doubts.append({
            "id": f"dv{idx}",
            "from": "pastagem",
            "to": "lavoura_perene",
            "kind": "pomar_visao",
            "source_origin": "visao_cbers_2m",
            "hectares": round(float(inc["hectares"]), 2),
            "score": inc.get("score", 0.5),
            "reason": "Sinal limítrofe de fileiras na imagem CBERS-4A 2 m; requer verificação visual ou IA multimodal.",
            "status": "ia",
            "center": inc["center"],
            "bbox_px": inc.get("bbox_px"),
            "shape": geom,
        })
    result["doubts"] = doubts


_CONSOLIDATED_CACHE_LOCK = threading.Lock()
_CONSOLIDATED_CACHE: OrderedDict[str, dict[str, Any]] = OrderedDict()
_CONSOLIDATED_CACHE_MAX = 64
_CONSOLIDATED_CACHE_TTL_S = 7200.0


def _perimeter_cache_key(shape: dict[str, Any]) -> str:
    """Hash determinístico da geometria normalizada do perímetro para casar /conferir com /analisar."""
    def _round_coords(obj: Any) -> Any:
        if isinstance(obj, list):
            if obj and isinstance(obj[0], (int, float)):
                return [round(float(v), 6) for v in obj]
            return [_round_coords(item) for item in obj]
        return obj

    payload = json.dumps(
        {"type": shape.get("type"), "coordinates": _round_coords(shape.get("coordinates") or [])},
        separators=(",", ":"),
        sort_keys=True,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _store_consolidated_base(shape: dict[str, Any], entry: dict[str, Any]) -> None:
    key = _perimeter_cache_key(shape)
    now = time.monotonic()
    entry = {**entry, "ts": now}
    with _CONSOLIDATED_CACHE_LOCK:
        _CONSOLIDATED_CACHE[key] = entry
        _CONSOLIDATED_CACHE.move_to_end(key)
        while len(_CONSOLIDATED_CACHE) > _CONSOLIDATED_CACHE_MAX:
            _CONSOLIDATED_CACHE.popitem(last=False)


def _get_consolidated_base(shape: dict[str, Any]) -> dict[str, Any] | None:
    key = _perimeter_cache_key(shape)
    now = time.monotonic()
    with _CONSOLIDATED_CACHE_LOCK:
        entry = _CONSOLIDATED_CACHE.get(key)
        if not entry:
            return None
        if now - float(entry.get("ts") or 0.0) > _CONSOLIDATED_CACHE_TTL_S:
            _CONSOLIDATED_CACHE.pop(key, None)
            return None
        _CONSOLIDATED_CACHE.move_to_end(key)
        return entry


_BASE_FIELDS = ("left", "top", "fstep", "width", "height", "step", "year", "collection")
_BASE_OPTIONAL = ("source", "source_key")  # só o motor 6 preenche: a base dele não é só o MapBiomas


def export_confirm_base(shape: dict[str, Any]) -> dict[str, Any] | None:
    """Base 10 m da confirmação em formato transportável: o executor do SiSGeo roda em outra máquina e a devolve ao Web."""
    entry = _get_consolidated_base(shape)
    if entry is None:
        return None
    buf = io.BytesIO()
    Image.frombytes("L", (entry["fw"], entry["fh"]), entry["base_cls_map"]).save(buf, format="PNG", optimize=True)
    return {"key": _perimeter_cache_key(shape), "map": base64.b64encode(buf.getvalue()).decode("ascii"),
            **{name: entry[name] for name in _BASE_FIELDS + _BASE_OPTIONAL if name in _BASE_FIELDS or entry.get(name)}}


def restore_confirm_base(shape: dict[str, Any], data: dict[str, Any]) -> None:
    """Guarda no Web a base recebida do executor, para a confirmação partir da mesma grade da prévia."""
    if data["key"] != _perimeter_cache_key(shape):
        raise ValueError("base 10 m de outro perímetro")
    with Image.open(io.BytesIO(base64.b64decode(data["map"])), formats=("PNG",)) as image:
        fw, fh = image.size
        if image.mode != "L" or fw * fh > MAX_FINE_PX:
            raise ValueError("base 10 m fora do formato")
        cls_map = image.tobytes()
    # Fora do perímetro o mapa vale 0; dentro, toda célula tem classe (ou o código de "sem classificação").
    _store_consolidated_base(shape, {"base_cls_map": cls_map, "inside_10m": cls_map.translate(bytes([0]) + bytes([1]) * 255),
                                     "fw": fw, "fh": fh, **{name: data[name] for name in _BASE_FIELDS},
                                     **{name: str(data[name])[:600] for name in _BASE_OPTIONAL if data.get(name)}})


def clear_consolidated_cache() -> None:
    """Limpa o cache em memória das grades 10 m do Motor 5 (usado em testes)."""
    with _CONSOLIDATED_CACHE_LOCK:
        _CONSOLIDATED_CACHE.clear()


def apply_confirmed_on_10m(
    shape: dict[str, Any],
    perimeter: dict[str, Any],
    fixes: list[dict[str, Any]],
) -> dict[str, Any] | None:
    """Aplica correções confirmadas pelo usuário sobre a base 10 m do Motor 5 em cache.

    Garante que o resultado confirmado de /sisgeo/analisar parta exatamente da mesma grade
    10 m da prévia `consolidated`, aplicando SOMENTE as correções que o usuário confirmou
    (mantendo 100% o contrato de retorno de `area_analysis.analyze_land_use`).
    Retorna None se não houver base 10 m em cache para este perímetro.
    """
    entry = _get_consolidated_base(shape)
    if entry is None:
        return None

    fw = int(entry["fw"])
    fh = int(entry["fh"])
    left = float(entry["left"])
    top = float(entry["top"])
    fstep = float(entry["fstep"])
    width = int(entry["width"])
    height = int(entry["height"])
    step = float(entry["step"])
    inside_10m: bytes = entry["inside_10m"]
    cls_map = bytearray(entry["base_cls_map"])

    n_groups = len(aa.GROUPS)

    # Rasteriza cada correção confirmada na grade 10 m
    fix_px = [_rasterize_geojson_to_grid(fix["geometry"], fw, fh, left, top, fstep) for fix in fixes]
    fix_targets = [(aa.GROUP_INDEX[fix["to"]] + 1) if fix.get("to") in aa.GROUP_INDEX else None for fix in fixes]
    fix_from = [[0.0] * (n_groups + 1) for _ in fixes]

    counts = [0.0] * n_groups
    unknown = 0.0
    layer_px = [bytearray(fw * fh) for _ in aa.GROUPS]

    for fy in range(fh):
        weight = math.cos(math.radians(top - (fy + 0.5) * fstep))
        base = fy * fw
        row_inside = inside_10m[base:base + fw]
        if not any(row_inside):
            continue
        row_fixes = [(i, px[base:base + fw]) for i, px in enumerate(fix_px) if any(px[base:base + fw])]
        for fx in range(fw):
            if not row_inside[fx]:
                continue
            fi = base + fx
            c_code = cls_map[fi]
            for i, fpx in row_fixes:
                if fpx[fx]:
                    prev_idx = (c_code - 1) if 1 <= c_code <= n_groups else n_groups
                    fix_from[i][prev_idx] += weight
                    if fix_targets[i] is not None:
                        c_code = fix_targets[i]
                        cls_map[fi] = c_code
            if 1 <= c_code <= n_groups:
                grp_idx = c_code - 1
                counts[grp_idx] += weight
                layer_px[grp_idx][fi] = 255
            else:
                unknown += weight

    total_weight = sum(counts) + unknown
    if total_weight <= 0:
        return None

    area = float(perimeter["area_ha"])
    target_total = round(area, 2)
    classes: list[dict[str, Any]] = []
    overlays: list[dict[str, Any]] = []
    for index, group in enumerate(aa.GROUPS):
        if counts[index] <= 0:
            continue
        hectares = area * counts[index] / total_weight
        share = 100.0 * counts[index] / total_weight
        classes.append({
            "key": group["key"],
            "name": group["name"],
            "detail": group["detail"],
            "color": group["color"],
            "hectares": round(hectares, 2),
            "share": round(share, 1),
            "hectares_label": f"{aa._fmt(hectares)} ha",
            "share_label": f"{aa._fmt(share, 1)}%",
        })
        im = Image.new("L", (fw, fh), 0)
        im.frombytes(bytes(layer_px[index]))
        overlays.append({
            "key": group["key"],
            "image": aa._overlay_png(aa.clip_layer(im, shape, left, top, fstep), group["color"]),
        })
    classes.sort(key=lambda item: item["hectares"], reverse=True)

    # Mesmo ajuste determinístico de centésimo de hectare da prévia `consolidated` quando não há pixels sem classificação
    if classes and unknown <= 0:
        diff = round(target_total - sum(it["hectares"] for it in classes), 2)
        if abs(diff) <= 0.05:
            classes[0]["hectares"] = round(classes[0]["hectares"] + diff, 2)
            classes[0]["hectares_label"] = f"{aa._fmt(classes[0]['hectares'])} ha"

    covered = 100.0 * (total_weight - unknown) / total_weight
    corrections_out = []
    for fix, weights in zip(fixes, fix_from):
        moved = area * sum(weights) / total_weight
        before = []
        for index, value in enumerate(weights):
            if value <= 0:
                continue
            group = aa.GROUPS[index] if index < n_groups else {"key": "", "name": "Sem classificação", "color": "#C9D2C6"}
            ha = area * value / total_weight
            before.append({
                "key": group["key"],
                "name": group["name"],
                "color": group["color"],
                "hectares": round(ha, 2),
                "hectares_label": f"{aa._fmt(ha)} ha",
            })
        before.sort(key=lambda item: item["hectares"], reverse=True)
        target = aa.GROUPS[aa.GROUP_INDEX[fix["to"]]] if fix.get("to") in aa.GROUP_INDEX else None
        corrections_out.append({
            "geometry": fix["geometry"],
            "to": fix["to"],
            "to_name": target["name"] if target else "",
            "to_color": target["color"] if target else "",
            "reason": fix["reason"],
            "hectares": round(moved, 2),
            "hectares_label": f"{aa._fmt(moved)} ha",
            "before": before,
        })

    year = int(entry["year"])
    collection = entry["collection"]
    return {
        "area_ha": area,
        "area_label": perimeter["area_label"],
        "classes": classes,
        "overlays": overlays,
        "overlay_bounds": [[top - height * step, left], [top, left + width * step]],
        "source": entry.get("source") or aa.MAPBIOMAS_SOURCE.format(collection=collection, year=year),
        "source_key": entry.get("source_key") or "mapbiomas",
        "source_warning": aa._last_fallback.get("detail", ""),
        "image_year": year,
        "note": NOTE_V6 if entry.get("source") else "Estimativa por satélite (MapBiomas, feito para o Brasil). Confira em campo antes de usar no projeto.",
        "coverage_pct": round(covered, 1),
        "corrections": corrections_out,
    }


def build_consolidated_10m(
    grid: bytes,
    engine: bytes,
    dw: bytes,
    shape: dict[str, Any],
    width: int,
    height: int,
    left: float,
    top: float,
    step: float,
    area_ha: float,
    factor: int,
    suggestions: list[dict[str, Any]],
    doubts: list[dict[str, Any]],
    *,
    vision: dict[str, Any] | None = None,
    confirmed_corrections: list[dict[str, Any]] | None = None,
    buildings_mask_10m: bytes | None = None,
    trust_engine: bool = False,
    _cache_meta: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Consolidação experimental em resolução nativa de 10 m com classes mutuamente exclusivas (Etapas 4 e 5).

    Regras:
    - Opera diretamente na grade fina (`width*factor x height*factor`, ~10 m) sem degradação para blocos 30 m.
    - Aplica limiares mínimos de área diferenciados por classe (`V5_MIN_HA_BY_CLASS`), preservando açudes (0,05 ha),
      construções (0,05 ha), matas ciliares (0,15 ha) e talhões estreitos (0,25 ha).
    - Hierarquia mutuamente exclusiva por pixel 10 m:
        1) Base MapBiomas reamostrada a 10 m (ou `sem_classificacao` se código ausente)
        2) Sugestões de ALTA confiança do Motor 5 (GEE 10 m + Dynamic World)
        3) Polígonos confirmados de lavoura perene pela visão CBERS-4A 2 m
        4) Edificações (Open Buildings v3 / 2.5D) quando fornecidas: a construção fica com a medida do Google, e a da base
           que o Google não confirma volta para a classe que o motor viu (a não ser que o motor também veja construção)
        5) Correções explicitamente confirmadas pelo usuário (sempre vencem)
    - Garante soma exata das classes (incluindo eventual `sem_classificacao`) == `round(area_ha, 2)`.
    - Diferencia explicitamente a origem da área: `confirmado_usuario`, `sugestao_alta_confianca`,
      `duvida_pendente` e `base_mapbiomas`.
    """
    fw, fh = width * factor, height * factor
    fstep = step / factor
    inside_10m = _rasterize_geojson_to_grid(shape, fw, fh, left, top, fstep)

    lookup = aa._MB_TO_GROUP
    n_groups = len(aa.GROUPS)
    UNCLASS = n_groups + 1  # código interno para eventual pixel sem classificação

    # Mapa de pixels 10 m (1..n_groups, ou UNCLASS) + camada de origem (0=base, 1=alta_conf, 2=confirmado_usuario)
    cls_map = bytearray(fw * fh)
    provenance = bytearray(fw * fh)
    doubt_mask = bytearray(fw * fh)
    weights = [0.0] * (fw * fh)
    total_w = 0.0

    # 1) Base MapBiomas na grade 10 m + preservação fina de água/construção/mata ciliar onde o motor 10 m tem concordância
    veg_code = aa.GROUP_INDEX["vegetacao"] + 1
    wat_code = aa.GROUP_INDEX["agua"] + 1
    bld_code = aa.GROUP_INDEX["construcoes"] + 1
    for fy in range(fh):
        w_row = math.cos(math.radians(top - (fy + 0.5) * fstep))
        cy = min(height - 1, fy // factor)
        for fx in range(fw):
            fi = fy * fw + fx
            if not inside_10m[fi]:
                continue
            weights[fi] = w_row
            total_w += w_row
            cx = min(width - 1, fx // factor)
            grp = lookup.get(grid[cy * width + cx])
            cls_map[fi] = (grp + 1) if grp is not None else UNCLASS

            # Em 10 m, se o motor 10 m vê água ou construção com concordância do classificador auxiliar,
            # preserva pequenos açudes e construções que o MapBiomas 30 m apagou.
            e_val = engine[fi]
            if trust_engine:
                # Motor 6: só as sugestões mudam o mapa (as manchas pequenas viram sugestão em _fine_suggestions). A leitura
                # segura entra direto apenas onde o mapa de referência não tem classe nenhuma.
                if grp is None and e_val % 16 >= ENGINE_CONF:
                    cls_map[fi] = e_val // 16
                    provenance[fi] = 1
            elif e_val % 16 >= ENGINE_CONF:
                e_cls = e_val // 16
                dw_woody, dw_open = _dw_votes(dw[fi])
                if e_cls == wat_code and cls_map[fi] != wat_code:
                    cls_map[fi] = wat_code
                    provenance[fi] = 1
                elif e_cls == bld_code and cls_map[fi] != bld_code and dw_open:
                    cls_map[fi] = bld_code
                    provenance[fi] = 1
                elif e_cls == veg_code and cls_map[fi] != veg_code and dw_woody:
                    # Preserva matas ciliares e faixas de vegetação nativa a partir de 0,15 ha (filtradas abaixo)
                    cls_map[fi] = veg_code
                    provenance[fi] = 1

    if total_w <= 0:
        return {"classes": [], "total_ha": round(area_ha, 2), "by_status_ha": {}, "overlay": None}

    # Limpeza de manchas muito pequenas geradas só pela sobreposição fina 10 m (respeitando V5_MIN_HA_BY_CLASS)
    seen = bytearray(fw * fh)
    for start in range(fw * fh):
        if seen[start] or not inside_10m[start] or provenance[start] != 1:
            continue
        c_code = cls_map[start]
        c_key = aa.GROUPS[c_code - 1]["key"] if 1 <= c_code <= n_groups else "sem_classificacao"
        min_ha = V5_MIN_HA_BY_CLASS.get(c_key, MIN_HA)
        stack, idxs, mass = [start], [], 0.0
        seen[start] = 1
        while stack:
            i = stack.pop()
            idxs.append(i)
            mass += weights[i]
            x, y = i % fw, i // fw
            for nx, ny in ((x + 1, y), (x - 1, y), (x, y + 1), (x, y - 1)):
                if 0 <= nx < fw and 0 <= ny < fh:
                    j = ny * fw + nx
                    if not seen[j] and inside_10m[j] and provenance[j] == 1 and cls_map[j] == c_code:
                        seen[j] = 1
                        stack.append(j)
        if (area_ha * mass / total_w) < min_ha:
            # Reverte ruído sub-limiar para a classe base do MapBiomas
            for i in idxs:
                cx, cy = min(width - 1, (i % fw) // factor), min(height - 1, (i // fw) // factor)
                grp = lookup.get(grid[cy * width + cx])
                cls_map[i] = (grp + 1) if grp is not None else UNCLASS
                provenance[i] = 0

    google = buildings_mask_10m if buildings_mask_10m is not None and len(buildings_mask_10m) == fw * fh else None

    def google_buildings(cmap: bytearray, prov: bytearray | None) -> None:
        """Construções do Google com a medida dele; o resto que a base chamou de construção volta à leitura do motor."""
        if google is None:
            return
        for i in range(fw * fh):
            if not inside_10m[i]:
                continue
            if google[i]:
                new = bld_code
            elif cmap[i] == bld_code and 1 <= engine[i] // 16 <= n_groups and engine[i] // 16 != bld_code:
                new = engine[i] // 16
            else:
                continue
            if cmap[i] != new:
                cmap[i] = new
                if prov is not None:
                    prov[i] = 1

    # 3) Edificações do Google (antes de guardar a base: a confirmação parte do mesmo mapa da prévia)
    google_buildings(cls_map, provenance)

    # Salva a base 10 m para confirmação em /sisgeo/analisar:
    # onde existe uma sugestão explícita para o usuário aprovar/rejeitar, a base antes da confirmação
    # volta ao MapBiomas (para que desmarcar a sugestão realmente não a aplique; marcar todas fecha 100% com a prévia).
    if _cache_meta is not None:
        confirm_base_cls = bytearray(cls_map)
        for s in suggestions:
            geom = s.get("geometry") or s.get("shape")
            if not geom:
                continue
            s_mask = _rasterize_geojson_to_grid(geom, fw, fh, left, top, fstep)
            for i in range(fw * fh):
                if inside_10m[i] and s_mask[i]:
                    cx = min(width - 1, (i % fw) // factor)
                    cy = min(height - 1, (i // fw) // factor)
                    grp = lookup.get(grid[cy * width + cx])
                    confirm_base_cls[i] = (grp + 1) if grp is not None else UNCLASS
        google_buildings(confirm_base_cls, None)
        _store_consolidated_base(shape, {
            "base_cls_map": bytes(confirm_base_cls),
            "inside_10m": bytes(inside_10m),
            "fw": fw,
            "fh": fh,
            "left": left,
            "top": top,
            "fstep": fstep,
            "width": width,
            "height": height,
            "step": step,
            "year": _cache_meta["year"],
            "collection": _cache_meta["collection"],
            **{name: _cache_meta[name] for name in _BASE_OPTIONAL if name in _cache_meta},
        })

    # 2) Aplica sugestões de ALTA confiança do Motor 5 na mesma ordem e geometria (`geometry`) enviadas ao frontend,
    # garantindo paridade exata entre a prévia `consolidated` e a confirmação em /sisgeo/analisar.
    for s in suggestions:
        if s.get("confidence") != "alta":
            continue
        geom = s.get("geometry") or s.get("shape")
        to_key = s.get("to")
        if not geom or to_key not in aa.GROUP_INDEX:
            continue
        to_code = aa.GROUP_INDEX[to_key] + 1
        s_mask = _rasterize_geojson_to_grid(geom, fw, fh, left, top, fstep)
        for i in range(fw * fh):
            if inside_10m[i] and s_mask[i]:
                cls_map[i] = to_code
                provenance[i] = 1

    # 4) Dúvidas pendentes (apenas marca pixels que ainda não viraram sugestão alta nem confirmação)
    for d in doubts:
        geom = d.get("shape")
        if not geom:
            continue
        d_mask = _rasterize_geojson_to_grid(geom, fw, fh, left, top, fstep)
        for i in range(fw * fh):
            if inside_10m[i] and d_mask[i] and provenance[i] == 0:
                doubt_mask[i] = 1

    # 5) Correções confirmadas pelo usuário têm prioridade absoluta (camada final)
    for corr in (confirmed_corrections or []):
        geom = corr.get("geometry")
        to_key = corr.get("to")
        if not geom or to_key not in aa.GROUP_INDEX:
            continue
        to_code = aa.GROUP_INDEX[to_key] + 1
        c_mask = _rasterize_geojson_to_grid(geom, fw, fh, left, top, fstep)
        for i in range(fw * fh):
            if inside_10m[i] and c_mask[i]:
                cls_map[i] = to_code
                provenance[i] = 2
                doubt_mask[i] = 0

    # 6) Contabilidade mutuamente exclusiva somando EXATAMENTE round(area_ha, 2)
    class_mass: dict[int, float] = {}
    status_mass = {"base_mapbiomas": 0.0, "sugestao_alta_confianca": 0.0, "duvida_pendente": 0.0, "confirmado_usuario": 0.0}
    for i in range(fw * fh):
        if not inside_10m[i]:
            continue
        w = weights[i]
        c = cls_map[i]
        class_mass[c] = class_mass.get(c, 0.0) + w
        if provenance[i] == 2:
            status_mass["confirmado_usuario"] += w
        elif provenance[i] == 1:
            status_mass["sugestao_alta_confianca"] += w
        elif doubt_mask[i]:
            status_mass["duvida_pendente"] += w
        else:
            status_mass["base_mapbiomas"] += w

    target_total = round(area_ha, 2)
    raw_items: list[dict[str, Any]] = []
    for c_code, mass in sorted(class_mass.items(), key=lambda kv: -kv[1]):
        ha_exact = area_ha * mass / total_w
        if 1 <= c_code <= n_groups:
            grp = aa.GROUPS[c_code - 1]
            key, name, color = grp["key"], grp["name"], grp["color"]
        else:
            key, name, color = "sem_classificacao", "Sem classificação", "#9CA3AF"
        raw_items.append({
            "key": key,
            "name": name,
            "color": color,
            "hectares": round(ha_exact, 2),
            "share": round(100.0 * mass / total_w, 2),
        })

    # Ajuste determinístico de centésimo de hectare na maior classe para soma exata == target_total
    if raw_items:
        diff = round(target_total - sum(it["hectares"] for it in raw_items), 2)
        if abs(diff) <= 0.05:
            raw_items[0]["hectares"] = round(raw_items[0]["hectares"] + diff, 2)
        for it in raw_items:
            it["hectares_label"] = f"{aa._fmt(it['hectares'])} ha"

    by_status = {k: round(area_ha * v / total_w, 2) for k, v in status_mass.items()}
    diff_st = round(target_total - sum(by_status.values()), 2)
    if abs(diff_st) <= 0.05:
        top_st = max(by_status, key=by_status.get)
        by_status[top_st] = round(by_status[top_st] + diff_st, 2)

    # Gera PNG transparente 10 m do mapa consolidado
    overlay_b64 = None
    if fw * fh <= MAX_OVERLAY_PX:
        im = Image.frombytes("L", (fw, fh), bytes(cls_map))
        im_p = im.convert("P")
        palette = [0, 0, 0]
        for grp in aa.GROUPS:
            col = grp["color"]
            palette += [int(col[k:k + 2], 16) for k in (1, 3, 5)]
        palette += [156, 163, 175]  # sem_classificacao
        im_p.putpalette(palette + [0] * (768 - len(palette)))
        buf = io.BytesIO()
        im_p.save(buf, format="PNG", optimize=True, transparency=0)
        overlay_b64 = "data:image/png;base64," + base64.b64encode(buf.getvalue()).decode("ascii")

    return {
        "resolution_m": round(fstep * 111_320.0, 1),
        "mutually_exclusive": True,
        "min_ha_by_class": dict(V5_MIN_HA_BY_CLASS),
        "total_ha": round(sum(it["hectares"] for it in raw_items), 2),
        "perimeter_area_ha": target_total,
        "classes": raw_items,
        "by_status_ha": by_status,
        "overlay": overlay_b64,
        "overlay_bounds": [[top - height * step, left], [top, left + width * step]],
        "grid_shape": [fw, fh],
    }


def default_engine() -> int:
    """Motor padrão da conferência, escolhido em SISGEO_DEFAULT_ENGINE (1 a 8). Valor inválido: aviso no log e motor 5."""
    from app.core.config import get_settings

    raw = (get_settings().sisgeo_default_engine or "").strip()
    if raw in {str(v) for v in ENGINE_VERSIONS}:
        return int(raw)
    if raw:
        logger.warning("SISGEO_DEFAULT_ENGINE inválida (%r); usando o motor 5", raw[:20])
    return 5


def check_land_use(geometry: Any, version: int = 1, diag: bool = False, sources: Any = None,
                   profile: bool = False, cache: bool = False) -> dict[str, Any]:
    """version 5 (motor principal da tela, com reserva automática no motor 4/1): AlphaEarth 64D + irrigação/ciclos +
    CanopyHeight (10 m) com SVM RBF/Linear + cosseno + visão CBERS-4A 2 m + consolidação 10 m + escalonamento VLM.
    version 1..4 preservados integralmente para comparação e fallback.
    profile: mede o EECU gasto. cache (só motor 4, experimental): usa os blocos gravados do SiSGeo."""
    cache = cache and version == 4
    profile = profile or cache  # o cache registra o EECU de cada conferência para medir a economia
    version = version if version in ENGINE_VERSIONS else 1
    if version == 4:
        extra_sources = frozenset(V4_SOURCES if sources is None else (s for s in sources if s in V4_SOURCES + V4_OPTIONAL))
    elif version == 5:
        if sources is None:
            extra_sources = frozenset(V5_SOURCES)
        else:
            picked = {s for s in sources if s in V5_SOURCES + V5_OPTIONAL}
            # Se o admin passou só flags opcionais (ex.: fontes=svm_lin), mantém as fontes base do V5 ligadas.
            base_v5 = picked & set(V5_SOURCES)
            extra_sources = frozenset((base_v5 or set(V5_SOURCES)) | (picked & set(V5_OPTIONAL)))
    elif version == 6:
        extra_sources = frozenset(s for s in sources or () if s in V6_OPTIONAL)
    elif version in (7, 8):
        extra_sources = frozenset(s for s in sources or () if s in V7_OPTIONAL)
    else:
        extra_sources = frozenset()
    profile_ids: list[str] | None = [] if profile else None
    token = _PROFILE.set(profile_ids)
    try:
        try:
            return _check_land_use(geometry, version, diag, extra_sources, profile_ids, cache)
        except Exception as exc:
            # Erros de validação de entrada ou falta de credencial (AreaAnalysisError puro) não disparam reserva;
            # falhas do Earth Engine (_EngineComputeError: queda, demora, limite, erro de computação) ou exceções
            # inesperadas acionam a reserva automática V5 -> V4 -> V1.
            if isinstance(exc, aa.AreaAnalysisError) and not isinstance(exc, _EngineComputeError):
                raise
            if version == 8:
                raise
            if version == 7:
                return _v7_fallback(geometry, exc, profile_ids)
            if version == 6:
                return _v6_fallback(geometry, exc, profile_ids)
            if version == 5:
                logger.warning("Motor 5 da conferência falhou (%s); tentando reserva no motor 4", exc)
                try:
                    result = _check_land_use(geometry, 4, False, frozenset(V4_SOURCES), profile_ids, False)
                    result["engine"]["reserva"] = True
                    result["engine"]["reserva_de"] = 5
                    return result
                except Exception as exc4:
                    if isinstance(exc4, aa.AreaAnalysisError) and not isinstance(exc4, _EngineComputeError):
                        raise
                    logger.warning("Reserva motor 4 também falhou (%s); usando o motor 1", exc4)
                    result = _check_land_use(geometry, 1, False, frozenset(), profile_ids, False)
                    result["engine"]["reserva"] = True
                    result["engine"]["reserva_de"] = 5
                    return result
            if version == 1:
                raise  # o motor 1 é a última reserva
            # Reserva: se o motor 4, 3 ou 2 falhar no Earth Engine, a conferência sai pelo motor 1 em vez de dar erro.
            logger.exception("Motor %s da conferência falhou; usando o motor 1", version)
            result = _check_land_use(geometry, 1, False, frozenset(), profile_ids, False)
            result["engine"]["reserva"] = True
            result["engine"]["reserva_de"] = version
            return result
    finally:
        _PROFILE.reset(token)


def _v7_fallback(geometry: Any, error: Exception, profile_ids: list[str] | None) -> dict[str, Any]:
    """Reserva do motor 7 (Esri Local): registra o erro completo e tenta reserva no motor 6 -> 5 -> 4 -> 1."""
    logger.warning("Motor 7 (Esri Local) falhou (%s: %s); tentando reserva no motor 6", type(error).__name__, error, exc_info=error)
    try:
        result = _check_land_use(geometry, 6, False, frozenset(), profile_ids, False)
        result["engine"]["reserva"] = True
        result["engine"]["reserva_de"] = 7
        return result
    except Exception as exc6:
        if isinstance(exc6, aa.AreaAnalysisError) and not isinstance(exc6, _EngineComputeError):
            raise
        result = _v6_fallback(geometry, exc6, profile_ids)
        result["engine"]["reserva"] = True
        result["engine"]["reserva_de"] = 7
        return result


def _v6_fallback(geometry: Any, error: Exception, profile_ids: list[str] | None) -> dict[str, Any]:
    """Reserva do motor 6: os motores 5, 4 e 1, que dependem do Earth Engine. Sem a conta configurada, pede para tentar depois."""
    if not aa._ee_credentials():
        raise _EngineComputeError("Não consegui ler as imagens de satélite agora. Tente de novo em alguns minutos.") from error
    for version, sources in ((5, V5_SOURCES), (4, V4_SOURCES), (1, ())):
        logger.warning("Motor 6 da conferência falhou (%s); tentando o motor %s", error, version)
        try:
            result = _check_land_use(geometry, version, False, frozenset(sources), profile_ids, False)
        except Exception as exc:
            if version == 1 or (isinstance(exc, aa.AreaAnalysisError) and not isinstance(exc, _EngineComputeError)):
                raise
            error = exc
            continue
        result["engine"].update(reserva=True, reserva_de=6)
        return result
    raise error


def _run_vlm_on_doubts(
    result: dict[str, Any],
    shape: dict[str, Any],
    rgb: Any,
    *,
    use_temporal: bool = True,
    prefetched_temporal: dict[str, Any] | None = None,
) -> str:
    """Executa o Haiku nas dúvidas elegíveis (`status == 'ia'`), enriquecendo com Prancha Visual v2 (S2 + S1) quando disponível."""
    doubts = result.get("doubts") or []
    if not any(d.get("status") == "ia" for d in doubts):
        return ""
    try:
        from app.services import area_vision_ai

        api_key, _fast, _opus = area_vision_ai.resolve_vision_ai_config()
        temporal_data = None
        extra_credit = ""
        if use_temporal and api_key:
            try:
                from app.services import area_temporal_2026

                temporal_data = prefetched_temporal if prefetched_temporal is not None else area_temporal_2026.fetch_temporal_evidence(shape)
                if temporal_data.get("available"):
                    result["temporal_evidence"] = {
                        "available": True,
                        "s2_dates": (temporal_data.get("s2") or {}).get("dates") or [],
                        "s1_dates": (temporal_data.get("s1") or {}).get("dates") or [],
                        "attribution": temporal_data.get("attribution") or "",
                        "elapsed_s": temporal_data.get("elapsed_s"),
                    }
                    if temporal_data.get("attribution"):
                        extra_credit = f" · {temporal_data['attribution']}"
            except Exception as t_exc:
                logger.warning("Evidência temporal recente (S2/S1) indisponível; seguindo sem ela: %s", t_exc)

        result["vision_ai"] = area_vision_ai.resolve_inconclusive_doubts(
            doubts,
            rgb,
            temporal_data=temporal_data,
        )
        return extra_credit
    except Exception as exc:
        logger.warning("Segunda opinião da IA indisponível; seguindo sem ela: %s", exc)
        result["vision_ai"] = {
            "status": "indisponivel",
            "reason": f"Escalonamento multimodal indisponível ({type(exc).__name__}).",
            "evaluated": 0,
        }
        return ""


def _vision_step(result: dict[str, Any], shape: dict[str, Any], year: int, engine: bytes, evidence: bytes, grid: bytes, inside: bytes,
                 width: int, height: int, left: float, top: float, step: float, area_ha: float, factor: int, *,
                 use_vlm: bool, locate_doubts: bool = False, prefetched_cbers: dict[str, Any] | None = None,
                 prefetched_temporal: dict[str, Any] | None = None) -> tuple[dict[str, Any], str]:
    """Visão CBERS-4A 2 m e segunda opinião da IA (Prancha Visual v2) sobre as dúvidas. Nunca derruba a análise."""
    credit = ""
    rgb = None
    temporal_future = None
    temporal_pool: ThreadPoolExecutor | None = None

    # Se a série temporal S2+S1 ainda não veio pré-buscada e já existem dúvidas `ia`, busca em paralelo com a FFT 2 m.
    if prefetched_temporal is None and locate_doubts and use_vlm and any(d.get("status") == "ia" for d in (result.get("doubts") or [])):
        try:
            from app.services import area_temporal_2026, area_vision_ai

            if area_vision_ai.resolve_vision_ai_config()[0]:
                temporal_pool = ThreadPoolExecutor(max_workers=1)
                temporal_future = temporal_pool.submit(area_temporal_2026.fetch_temporal_evidence, shape)
        except Exception:
            temporal_future = None

    try:
        try:
            from app.services import area_vision

            grid_10m = (width * factor, height * factor, left, top, step / factor)
            lav_code = aa.GROUP_INDEX["lavoura"] + 1
            annual_mask = bytes(1 if (e // 16 == lav_code and e % 16 >= ENGINE_CONF) else 0 for e in engine)
            extra_kw = {"prefetched": prefetched_cbers} if (
                prefetched_cbers is not None and area_vision.analyze_cbers_vision is getattr(area_vision, "_ORIG_ANALYZE_CBERS_VISION", None)
            ) else {}
            vision = area_vision.analyze_cbers_vision(
                shape, year=year, evidence_grid=(bytes(evidence), *grid_10m), annual_pivot_mask_10m=(annual_mask, *grid_10m),
                keep_image=use_vlm, **extra_kw)
            rgb = vision.pop("_rgb_stretched", None)
            geo = vision.pop("_geo", None)
            result["vision"] = vision
            if vision.get("available"):
                credit = f" · {vision['attribution']}"
                _merge_vision_candidates(result, vision, grid, inside, width, height, left, top, step, area_ha)
                if locate_doubts:  # fileiras vistas onde o mapa já diz lavoura perene só confirmam: não há o que o usuário decidir
                    result["suggestions"] = [s for s in result["suggestions"] if s["from"] != s["to"]]
                if locate_doubts and geo and rgb is not None:
                    _locate_doubts(result.get("doubts") or [], geo, rgb.shape)
        except Exception as exc:
            logger.warning("Visão CBERS-4A 2 m indisponível; seguindo apenas com a classificação de 10 m: %s", exc)
            result["vision"] = {"status": "indisponivel", "available": False, "reason": f"Visão 2 m indisponível ({type(exc).__name__}).",
                                "candidates": [], "inconclusive": [], "rejected": []}

        if prefetched_temporal is None and temporal_future is not None:
            try:
                prefetched_temporal = temporal_future.result()
            except Exception as t_exc:
                logger.warning("Pré-busca temporal S2/S1 falhou: %s", t_exc)

        # Mesmo se o CBERS 2 m estiver fora do ar, no Motor 6 (`locate_doubts`) o Haiku ainda pode analisar dúvidas via Prancha S2+S1.
        if use_vlm and result.get("doubts") and (rgb is not None or locate_doubts):
            credit += _run_vlm_on_doubts(result, shape, rgb, use_temporal=locate_doubts, prefetched_temporal=prefetched_temporal)
    finally:
        if temporal_pool is not None:
            temporal_pool.shutdown(wait=False)
    return result["vision"], credit


def _locate_doubts(doubts: list[dict[str, Any]], geo: dict[str, Any], size: tuple[int, ...]) -> None:
    """Marca onde cada dúvida do modelo cai na imagem de 2 m. As maiores vão primeiro para a IA."""
    from app.services.area_vision import lonlat_to_utm

    for doubt in doubts:
        if doubt.get("bbox_px") or doubt.get("status") != "ia" or not doubt.get("shape"):
            continue
        points = [lonlat_to_utm(x, y, int(geo["zone"]), south=bool(geo["south"])) for polygon in doubt["shape"]["coordinates"] for x, y in polygon[0]]
        cols = [(x - geo["origin_ux"]) / geo["step_x"] for x, _ in points]
        rows = [(geo["origin_uy"] - y) / geo["step_y"] for _, y in points]
        box = [max(0, int(min(cols))), max(0, int(min(rows))), min(size[1], int(max(cols)) + 1), min(size[0], int(max(rows)) + 1)]
        if box[2] - box[0] >= 16 and box[3] - box[1] >= 16:
            doubt["bbox_px"] = box
    doubts.sort(key=lambda d: -float(d.get("hectares") or 0))


def _fine_suggestions(result: dict[str, Any], shape: dict[str, Any], grid: bytes, engine: bytes, width: int, height: int,
                      left: float, top: float, step: float, area_ha: float, factor: int, *, collect_crop_fragments: bool = False) -> None:
    """Motor 6: reúne em sugestões por classe as manchas pequenas e as bordas que o modelo leu com segurança.

    As sugestões comuns saem em células de 30 m, e o que sobra em 10 m soma bastante. Sem isto, ou a leitura se perderia, ou
    mudaria o mapa sem o usuário marcar. O que está em dúvida fica de fora: a tela promete que dúvida não muda nada."""
    fw, fh, fstep = width * factor, height * factor, step / factor
    inside = _rasterize_geojson_to_grid(shape, fw, fh, left, top, fstep)
    taken = bytearray(fw * fh)
    for item in (*result["suggestions"], *(result.get("doubts") or [])):
        geometry = item.get("geometry") or item.get("shape")
        if geometry:
            for i, value in enumerate(_rasterize_geojson_to_grid(geometry, fw, fh, left, top, fstep)):
                if value:
                    taken[i] = 1
    change: list[tuple[str, str] | None] = [None] * (fw * fh)
    total = 0.0
    for fy in range(fh):
        weight = math.cos(math.radians(top - (fy + 0.5) * fstep))
        line = (fy // factor) * width
        for fx in range(fw):
            i = fy * fw + fx
            if not inside[i]:
                continue
            total += weight
            group = aa._MB_TO_GROUP.get(grid[line + fx // factor])
            if taken[i] or group is None or engine[i] % 16 < ENGINE_CONF:
                continue
            source, target = aa.GROUPS[group]["key"], _LABELS[engine[i] // 16]
            if _trusted_kind(source, target, False):
                change[i] = (source, target)
    if total <= 0:
        return
    patches: list[tuple[float, str, list[int]]] = []
    seen = bytearray(fw * fh)
    for start in range(fw * fh):
        if seen[start] or change[start] is None:
            continue
        target, stack, cells, mass = change[start][1], [start], [], 0.0
        seen[start] = 1
        while stack:
            i = stack.pop()
            cells.append(i)
            x, y = i % fw, i // fw
            mass += math.cos(math.radians(top - (y + 0.5) * fstep))
            for nx, ny in ((x + 1, y), (x - 1, y), (x, y + 1), (x, y - 1)):
                if 0 <= nx < fw and 0 <= ny < fh:
                    j = ny * fw + nx
                    if not seen[j] and change[j] is not None and change[j][1] == target:
                        seen[j] = 1
                        stack.append(j)
        hectares = area_ha * mass / total
        # Fragmentos da base agrícola podem somar hectares mesmo quando cada
        # ilha fica abaixo da área mínima. Agrupa somente pixels com leitura segura.
        if hectares < V5_MIN_HA_BY_CLASS.get(target, MIN_HA):
            if not collect_crop_fragments:
                continue
            cells = [i for i in cells if change[i][0] == "lavoura"]
            if not cells:
                continue
            hectares = area_ha * sum(math.cos(math.radians(top - (i // fw + 0.5) * fstep)) for i in cells) / total
        patches.append((hectares, target, cells))
    patches.sort(key=lambda patch: -patch[0])

    # Camada 1 (Fase 2 — Segmentação direta em 10 m): manchas contínuas >= 0,65 ha com núcleo real 3×3 em 10 m (>= 30 m de
    # largura, como matas ciliares de APP e talhões estreitos de café que `cross()` em 30 m descartava por exigir 90 m)
    # viram sugestões individuais próprias em vez de cair no pacote agregado de bordas.
    standalone_10m: list[dict[str, Any]] = []
    residual_patches: list[tuple[float, str, list[int]]] = []
    slots_left = max(0, MAX_SUGGESTIONS - len(result["suggestions"]))
    for patch_ha, target, cells in patches:
        if slots_left <= 0 or patch_ha < 0.65:
            residual_patches.append((patch_ha, target, cells))
            continue
        pairs: dict[tuple[str, str], list[tuple[int, int]]] = {}
        for i in cells:
            pairs.setdefault(change[i], []).append((i % fw, i // fw))
        leftover_cells: list[int] = []
        for (source, tgt), members in sorted(pairs.items(), key=lambda kv: -len(kv[1])):
            mem_set = set(members)
            # Exige ao menos 4 pixels de 10 m com vizinhança 3×3 interna completa (evita fiapos/rebarbas de 1-2 px de borda)
            core_count = sum(
                1 for mx, my in members
                if all((mx + dx, my + dy) in mem_set for dx in (-1, 0, 1) for dy in (-1, 0, 1))
            )
            sub_mass = sum(math.cos(math.radians(top - (my + 0.5) * fstep)) for _mx, my in members)
            sub_ha = area_ha * sub_mass / total
            boxes = _rects(members) if (slots_left > 0 and sub_ha >= 0.65 and core_count >= 4) else []
            if boxes and len(boxes) <= 450:
                slots_left -= 1
                src, to = aa.GROUPS[aa.GROUP_INDEX[source]], aa.GROUPS[aa.GROUP_INDEX[tgt]]
                tk = _trusted_kind(source, tgt, False)
                direction = tk[0] if tk else "divergencia"
                poly_in, poly_out = [], []
                for x0, y0, x1, y1 in boxes:
                    iw, ie = round(left + (x0 + INSET) * fstep, 7), round(left + (x1 - INSET) * fstep, 7)
                    inn, iss = round(top - (y0 + INSET) * fstep, 7), round(top - (y1 - INSET) * fstep, 7)
                    poly_in.append([[[iw, inn], [ie, inn], [ie, iss], [iw, iss], [iw, inn]]])
                    ow, oe = round(left + x0 * fstep, 7), round(left + x1 * fstep, 7)
                    onn, oss = round(top - y0 * fstep, 7), round(top - y1 * fstep, 7)
                    poly_out.append([[[ow, onn], [oe, onn], [oe, oss], [ow, oss], [ow, onn]]])
                x0, y0, x1, y1 = max(boxes, key=lambda b: (b[2] - b[0]) * (b[3] - b[1]))
                idx10 = len(standalone_10m) + 1
                reason_txt = (
                    "Parece café, pomar ou outra lavoura perene na imagem de satélite de 10 m."
                    if direction == "pomar"
                    else f"Talhão ou faixa contínua de {'mata' if tgt == 'vegetacao' else to['name'].lower()} vista a 10 m."
                )
                standalone_10m.append({
                    "id": f"s10_{idx10}",
                    "kind": direction,
                    "to": tgt,
                    "to_name": to["name"],
                    "to_color": to["color"],
                    "from": source,
                    "from_name": src["name"],
                    "from_color": src["color"],
                    "hectares": round(sub_ha, 2),
                    "hectares_label": f"{aa._fmt(sub_ha)} ha",
                    "confidence": "alta",
                    "score": 1.0,
                    "reason": reason_txt,
                    "center": [top - (y0 + y1) / 2 * fstep, left + (x0 + x1) / 2 * fstep],
                    "geometry": {"type": "MultiPolygon", "coordinates": poly_in},
                    "shape": {"type": "MultiPolygon", "coordinates": poly_out},
                })
            else:
                leftover_cells.extend(my * fw + mx for mx, my in members)
        if leftover_cells:
            rem_mass = sum(math.cos(math.radians(top - (i // fw + 0.5) * fstep)) for i in leftover_cells)
            residual_patches.append((area_ha * rem_mass / total, target, leftover_cells))

    if standalone_10m:
        result["suggestions"].extend(standalone_10m)
        result["suggestions"].sort(key=lambda s: (s.get("confidence") != "alta", -float(s.get("hectares") or 0)))

    # Camada 2: manchas residuais menores (< 0,65 ha) e ajustes finos de borda reunidos por par de troca
    rects: dict[tuple[str, str], list[tuple[int, int, int, int]]] = {}
    room = V6_FINE_RECTS
    for _, _, cells in residual_patches:  # as maiores primeiro, até o limite de desenho; o resto fica como no mapa de referência
        pairs: dict[tuple[str, str], list[tuple[int, int]]] = {}
        for i in cells:
            pairs.setdefault(change[i], []).append((i % fw, i // fw))
        for pair, members in pairs.items():
            drawn = _rects(members)
            if len(drawn) <= room:
                rects.setdefault(pair, []).extend(drawn)
                room -= len(drawn)
    found = []
    for (source, target), boxes in rects.items():
        mass = sum((x1 - x0) * sum(math.cos(math.radians(top - (y + 0.5) * fstep)) for y in range(y0, y1)) for x0, y0, x1, y1 in boxes)
        found.append((area_ha * mass / total, source, target, boxes))
    found.sort(key=lambda item: -item[0])
    for n, (hectares, source, target, boxes) in enumerate([item for item in found if item[0] >= V6_FINE_MIN_HA][:V6_FINE_MAX], start=1):
        src, to = aa.GROUPS[aa.GROUP_INDEX[source]], aa.GROUPS[aa.GROUP_INDEX[target]]
        polygons = []
        for x0, y0, x1, y1 in boxes:
            w, e = round(left + (x0 + INSET) * fstep, 7), round(left + (x1 - INSET) * fstep, 7)
            nn, ss = round(top - (y0 + INSET) * fstep, 7), round(top - (y1 - INSET) * fstep, 7)
            polygons.append([[[w, nn], [e, nn], [e, ss], [w, ss], [w, nn]]])
        x0, y0, x1, y1 = max(boxes, key=lambda b: (b[2] - b[0]) * (b[3] - b[1]))
        geometry = {"type": "MultiPolygon", "coordinates": polygons}
        result["suggestions"].append({
            "id": f"f{n}", "kind": "ajuste_fino", "to": target, "to_name": to["name"], "to_color": to["color"],
            "from": source, "from_name": src["name"], "from_color": src["color"],
            "hectares": round(hectares, 2), "hectares_label": f"{aa._fmt(hectares)} ha", "confidence": "alta",
            "note": "Manchas pequenas e bordas", "reason": "Manchas pequenas e bordas vistas na imagem de satélite de 10 m.",
            "center": [top - (y0 + y1) / 2 * fstep, left + (x0 + x1) / 2 * fstep], "geometry": geometry, "shape": geometry,
        })


def _v6_base(bounds: tuple[float, float, float, float], *, cached_mapbiomas_only: bool = False) -> dict[str, Any]:
    """Usa MapBiomas ou WorldCover. O Motor 7 só consulta o MapBiomas já em memória."""
    read = None
    if cached_mapbiomas_only:
        key = (*[round(value, 7) for value in bounds], aa._read_mapbiomas)
        with aa._READ_CACHE_LOCK:
            read = aa._READ_CACHE.get(key)
    elif aa._ee_credentials():
        try:
            read = aa._cached_read(*bounds, aa._read_mapbiomas)
        except aa.AreaAnalysisError:
            raise
        except Exception:
            logger.exception("Motor 6: MapBiomas indisponível; usando o ESA WorldCover como base")
    if read is not None:
        grid, width, height, left, top, step, year, collection = read
        return {"grid": bytes(grid), "width": width, "height": height, "left": left, "top": top, "step": step, "year": year,
                "collection": collection, "key": "mapbiomas", "name": f"o MapBiomas {year} (Coleção {collection})",
                "source": aa.MAPBIOMAS_SOURCE.format(collection=collection, year=year)}
    try:
        cover, wc_width, wc_height, wc_left, wc_top, wc_step = aa._cached_read(*bounds, aa._read_window)
    except aa.AreaAnalysisError:
        raise
    except Exception as exc:
        raise _EngineComputeError("Não consegui baixar as imagens de satélite agora. Tente de novo em alguns minutos.") from exc
    west, south, east, north = bounds
    step = aa.MAPBIOMAS_STEP
    col0, row0 = math.floor(west / step), math.floor(-north / step)
    width, height = math.ceil(east / step) - col0, math.ceil(-south / step) - row0
    left, top = col0 * step, -row0 * step
    grid = bytearray(width * height)
    cols = [min(max(int((left + (x + 0.5) * step - wc_left) / wc_step), 0), wc_width - 1) for x in range(width)]
    for y in range(height):
        line = min(max(int((wc_top - (top - (y + 0.5) * step)) / wc_step), 0), wc_height - 1) * wc_width
        for x in range(width):
            grid[y * width + x] = _WORLDCOVER_TO_MB.get(cover[line + cols[x]], 0)
    return {"grid": bytes(grid), "width": width, "height": height, "left": left, "top": top, "step": step, "year": 2021,
            "collection": "", "key": "worldcover", "name": "o ESA WorldCover 2021 (CC BY 4.0)", "source": aa.WORLDCOVER_SOURCE}


def _add_recent_change_doubts(
    result: dict[str, Any],
    reading: dict[str, Any],
    grid: bytes,
    shape: dict[str, Any],
    width: int,
    height: int,
    left: float,
    top: float,
    step: float,
    area_ha: float,
    factor: int,
    *,
    min_ha: float = 5.0,
    max_items: int = 2,
) -> None:
    """Motor 6: destaca grandes áreas (>= 5 ha) onde os 2 anos do AlphaEarth discordam (mudança recente) como dúvidas para a Prancha Visual 2026."""
    import numpy as np

    valid = reading.get("valid")
    agree = reading.get("agree")
    index = reading.get("index")
    prob = reading.get("prob")
    if valid is None or agree is None or index is None or prob is None:
        return
    changed_mask = valid & (~agree)
    if not np.any(changed_mask):
        return

    fw, fh, fstep = width * factor, height * factor, step / factor
    inside_10m = _rasterize_geojson_to_grid(shape, fw, fh, left, top, fstep)
    taken = bytearray(fw * fh)
    for item in (*(result.get("suggestions") or []), *(result.get("doubts") or [])):
        geom = item.get("geometry") or item.get("shape")
        if geom:
            for i, val in enumerate(_rasterize_geojson_to_grid(geom, fw, fh, left, top, fstep)):
                if val:
                    taken[i] = 1

    # Marca em 10 m apenas pixels de mudança recente ainda não cobertos por sugestão/dúvida
    chg_grid = bytearray(fw * fh)
    for pos in np.nonzero(changed_mask)[0]:
        px = int(index[pos])
        if 0 <= px < fw * fh and inside_10m[px] and not taken[px]:
            chg_grid[px] = 1
    if not any(chg_grid):
        return

    total_w = sum(
        math.cos(math.radians(top - (fy + 0.5) * fstep)) * sum(inside_10m[fy * fw:(fy + 1) * fw])
        for fy in range(fh)
    )
    if total_w <= 0:
        return

    seen = bytearray(fw * fh)
    patches: list[tuple[float, list[tuple[int, int]]]] = []
    for start in range(fw * fh):
        if seen[start] or not chg_grid[start]:
            continue
        stack, cells, mass = [start], [], 0.0
        seen[start] = 1
        while stack:
            i = stack.pop()
            x, y = i % fw, i // fw
            cells.append((x, y))
            mass += math.cos(math.radians(top - (y + 0.5) * fstep))
            for nx, ny in ((x + 1, y), (x - 1, y), (x, y + 1), (x, y - 1)):
                if 0 <= nx < fw and 0 <= ny < fh:
                    j = ny * fw + nx
                    if not seen[j] and chg_grid[j]:
                        seen[j] = 1
                        stack.append(j)
        ha = area_ha * mass / total_w
        if ha >= min_ha:
            patches.append((ha, cells))
    if not patches:
        return

    patches.sort(key=lambda item: -item[0])
    from app.services import area_model

    model_names = area_model.model_classes()
    top_by_px = {int(index[p]): model_names[int(prob[p].argmax())] for p in np.nonzero(changed_mask)[0]}
    doubts = list(result.get("doubts") or [])
    for idx, (ha, cells) in enumerate(patches[:max_items], start=1):
        boxes = _rects(cells)
        if not boxes:
            continue
        polygons_inset, polygons_outline = [], []
        for x0, y0, x1, y1 in boxes:
            w_b, e_b = round(left + (x0 + INSET) * fstep, 7), round(left + (x1 - INSET) * fstep, 7)
            nn_b, ss_b = round(top - (y0 + INSET) * fstep, 7), round(top - (y1 - INSET) * fstep, 7)
            polygons_inset.append([[[w_b, nn_b], [e_b, nn_b], [e_b, ss_b], [w_b, ss_b], [w_b, nn_b]]])
            ow_b, oe_b = round(left + x0 * fstep, 7), round(left + x1 * fstep, 7)
            onn_b, oss_b = round(top - y0 * fstep, 7), round(top - y1 * fstep, 7)
            polygons_outline.append([[[ow_b, onn_b], [oe_b, onn_b], [oe_b, oss_b], [ow_b, oss_b], [ow_b, onn_b]]])
        x0, y0, x1, y1 = max(boxes, key=lambda b: (b[2] - b[0]) * (b[3] - b[1]))
        from_counts: dict[str, int] = {}
        to_counts: dict[str, int] = {}
        for cx, cy in cells:
            grp = aa._MB_TO_GROUP.get(grid[(cy // factor) * width + (cx // factor)])
            if grp is not None:
                k = aa.GROUPS[grp]["key"]
                from_counts[k] = from_counts.get(k, 0) + 1
            tk = top_by_px.get(cy * fw + cx)
            if tk and tk in aa.GROUP_INDEX:
                to_counts[tk] = to_counts.get(tk, 0) + 1
        from_key = max(from_counts, key=from_counts.get) if from_counts else "pastagem"
        to_key = max(to_counts, key=to_counts.get) if to_counts else from_key
        geom_inset = {"type": "MultiPolygon", "coordinates": polygons_inset}
        geom_outline = {"type": "MultiPolygon", "coordinates": polygons_outline}
        doubts.append({
            "id": f"dc{idx}",
            "from": from_key,
            "to": to_key,
            "kind": "mudanca_recente",
            "hectares": round(ha, 2),
            "score": 0.5,
            "reason": "Uso do solo mudou entre os dois últimos anos no satélite; recomenda-se conferência com imagens recentes.",
            "status": "ia",
            "center": [top - (y0 + y1) / 2 * fstep, left + (x0 + x1) / 2 * fstep],
            "geometry": geom_inset,
            "shape": geom_outline,
        })
    result["doubts"] = doubts


def _resolve_mosaic_pixels(
    reading: dict[str, Any],
    engine: bytearray,
    grid: bytes,
    width: int,
    height: int,
    factor: int,
) -> None:
    """Motor 6: onde o mapa base é 'Mosaico de Usos' (código 21 — incerteza do próprio MapBiomas), resolve para uma
    classe concreta quando o modelo AlphaEarth tem vencedor líquido (prob >= 0,38, ou >= 0,55 em perene/silvicultura/campo,
    com margem >= 0,10 sobre o 2º colocado), gerando sugestão explícita sem alterar nada sem confirmação do usuário."""
    import numpy as np
    from app.services import area_model

    if 21 not in grid:
        return
    valid = reading.get("valid")
    index = reading.get("index")
    prob = reading.get("prob")
    agree = reading.get("agree")
    if valid is None or index is None or prob is None:
        return

    names = area_model.model_classes()
    concrete_idxs = [i for i, nm in enumerate(names) if nm in aa.GROUP_INDEX]
    if len(concrete_idxs) < 2:
        return
    codes = np.array([aa.GROUP_INDEX[names[i]] + 1 for i in concrete_idxs], dtype=np.uint8)
    min_req = np.array([0.55 if names[i] in V6_MIN_PROB else 0.38 for i in concrete_idxs], dtype=np.float32)

    fw = width * factor
    grid_arr = np.frombuffer(bytes(grid), dtype=np.uint8).reshape(height, width)
    px_idx = index[valid]
    if not len(px_idx):
        return
    cy = np.minimum(height - 1, (px_idx // fw) // factor)
    cx = np.minimum(width - 1, (px_idx % fw) // factor)
    is_mosaic = grid_arr[cy, cx] == 21
    if not np.any(is_mosaic):
        return

    valid_positions = np.nonzero(valid)[0][is_mosaic]
    target_pixels = px_idx[is_mosaic]
    sub_prob = prob[valid_positions][:, concrete_idxs].copy()
    sub_names = [names[i] for i in concrete_idxs]

    # Soma afinidade de vegetação nativa mista em áreas de mosaico
    if "vegetacao" in sub_names and "campo_nativo" in sub_names:
        iv, ic = sub_names.index("vegetacao"), sub_names.index("campo_nativo")
        both_nat = (sub_prob[:, iv] >= 0.14) & (sub_prob[:, ic] >= 0.12)
        sub_prob[both_nat, iv] = sub_prob[both_nat, iv] + sub_prob[both_nat, ic]

    order = np.argsort(sub_prob, axis=1)
    best_col = order[:, -1]
    second_col = order[:, -2]
    best_p = sub_prob[np.arange(len(valid_positions)), best_col]
    second_p = sub_prob[np.arange(len(valid_positions)), second_col]
    agrees_here = agree[valid_positions] if agree is not None else np.ones(len(valid_positions), dtype=bool)

    promote = agrees_here & (best_p >= min_req[best_col]) & ((best_p - second_p) >= 0.10)
    for k in np.nonzero(promote)[0]:
        px = int(target_pixels[k])
        if engine[px] % 16 < ENGINE_CONF:
            engine[px] = int(codes[best_col[k]]) * 16 + ENGINE_CONF


def _native_step(reading: dict[str, Any], engine: bytearray, grid: bytes, inside: bytes, width: int, height: int, factor: int,
                 left: float, top: float, step: float, *, pre_in_scope: bool | None = None,
                 pre_s2: Any = None, canopy: dict[str, Any] | None = None) -> dict[str, Any] | None:
    """Mata ou pasto (Haiku com prancha de 5 pontos por mancha). Sem chave ou com falha, o motor segue como antes."""
    try:
        from app.services import area_vision_ai

        api_key, model, _opus = area_vision_ai.resolve_vision_ai_config()
        if not api_key:
            return None
        scoped = pre_in_scope if pre_in_scope is not None else area_native_check.in_scope(left + width * step / 2, top - height * step / 2)
        if not scoped:
            return None
        imagery_fn = (lambda *_a: pre_s2) if pre_s2 is not None else None
        extra_kw = {"canopy": canopy} if canopy is not None else {}
        return area_native_check.apply(
            reading, engine, grid, inside, width, height, factor, left, top, step, api_key, model,
            imagery=imagery_fn, **extra_kw,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("Mata ou pasto indisponível; seguindo sem ela: %s", exc)
        return None


def _check_v6(geometry: Any, options: frozenset[str]) -> dict[str, Any]:
    """Motor 6: modelo próprio + Dossel 10 m (Meta/WRI) + S2/S1 2026 + CBERS 2 m em DAG paralelo, com IA nas dúvidas."""
    from app.services import area_canopy, area_model, area_temporal_2026, area_vision, area_vision_ai

    started = time.monotonic()
    perimeter = aa.describe_perimeter(geometry, source="")
    shape, area_ha = perimeter["geometry"], perimeter["area_ha"]
    base = _v6_base(aa.geometry_bounds(shape))
    grid, width, height = base["grid"], base["width"], base["height"]
    left, top, step = base["left"], base["top"], base["step"]
    factor = FACTOR if width * height * FACTOR * FACTOR <= MAX_FINE_PX else 1
    fw, fh, fstep = width * factor, height * factor, step / factor
    inside = _rasterize_geojson_to_grid(shape, width, height, left, top, step)
    inside_10m = _rasterize_geojson_to_grid(shape, fw, fh, left, top, fstep)
    # As células de 30 m da divisa votam com todos os pixels de 10 m, mesmo os que passam um pouco do perímetro.
    wanted = bytearray(inside_10m)
    for y in range(fh):
        row = inside[(y // factor) * width:(y // factor + 1) * width]
        if any(row):
            for x in range(fw):
                if row[x // factor]:
                    wanted[y * fw + x] = 1

    want_vision = "sem_visao" not in options
    want_ai = want_vision and ("sem_ia" not in options)
    is_live_classify = area_model.classify is getattr(area_model, "_ORIG_CLASSIFY", None)
    can_prefetch_cbers = want_vision and (
        area_vision.analyze_cbers_vision is getattr(area_vision, "_ORIG_ANALYZE_CBERS_VISION", None)
    )
    can_fetch_canopy = want_vision and (
        is_live_classify or area_canopy.fetch_canopy_10m is not getattr(area_canopy, "_ORIG_FETCH_CANOPY_10M", None)
    )
    can_fetch_temporal = want_vision and (
        is_live_classify or area_temporal_2026.fetch_temporal_evidence is not getattr(area_temporal_2026, "_ORIG_FETCH_TEMPORAL", None)
    )
    can_prefetch_native = want_ai and (
        is_live_classify or area_native_check.in_scope is not getattr(area_native_check, "_ORIG_IN_SCOPE", None)
    )

    def _prefetch_native_context() -> tuple[bool | None, Any]:
        if not can_prefetch_native:
            return None, None
        try:
            api_key, _, _ = area_vision_ai.resolve_vision_ai_config()
            if not api_key:
                return False, None
            cx_lon, cy_lat = left + width * step / 2, top - height * step / 2
            scoped = area_native_check.in_scope(cx_lon, cy_lat)
            if not scoped:
                return False, None
            s2_pref = area_native_check.s2_images(
                left, top - height * step, left + width * step, top, area_native_check._season_year()
            )
            return True, s2_pref
        except Exception as exc:  # noqa: BLE001
            logger.debug("Pré-busca de contexto Caatinga ignorada: %s", exc)
            return None, None

    if can_prefetch_cbers or can_fetch_canopy or can_fetch_temporal or can_prefetch_native:
        with ThreadPoolExecutor(max_workers=5) as dag_pool:
            f_reading = dag_pool.submit(area_model.classify, wanted, fw, fh, left, top, fstep)
            f_cbers = dag_pool.submit(area_vision.prefetch_cbers_scene, shape, year=base["year"]) if can_prefetch_cbers else None
            f_canopy = dag_pool.submit(area_canopy.fetch_canopy_10m, left, top, fstep, fw, fh) if can_fetch_canopy else None
            f_temporal = dag_pool.submit(area_temporal_2026.fetch_temporal_evidence, shape) if can_fetch_temporal else None
            f_native_ctx = dag_pool.submit(_prefetch_native_context) if can_prefetch_native else None

            reading = f_reading.result()
            prefetched_cbers = f_cbers.result() if f_cbers is not None else None
            canopy_data = f_canopy.result() if f_canopy is not None else None
            prefetched_temporal = f_temporal.result() if f_temporal is not None else None
            pre_in_scope, pre_s2 = f_native_ctx.result() if f_native_ctx is not None else (None, None)
    else:
        reading = area_model.classify(wanted, fw, fh, left, top, fstep)
        prefetched_cbers = None
        canopy_data = None
        prefetched_temporal = None
        pre_in_scope, pre_s2 = None, None

    engine = area_model.engine_pixels(reading, fw, fh, V6_MIN_PROB)
    _resolve_mosaic_pixels(reading, engine, grid, width, height, factor)

    # Fase 2A/2B: Fusão física multi-bioma (Dossel 10 m + Radar S1 + Fenologia S2) para mata nativa contínua e café/pomar
    structure_info = area_canopy.apply_physical_structure_rules(
        reading, engine, grid, inside_10m, width, height, factor, left, top, step,
        canopy=canopy_data, temporal_data=prefetched_temporal, engine_conf=ENGINE_CONF,
    )

    hint = area_model.chance_mask(reading, "lavoura_perene", V6_ORCHARD_HINT, fw, fh).tobytes()
    rows_hint = area_model.chance_mask(reading, "lavoura_perene", V6_VISION_HINT, fw, fh).tobytes()
    # Os mesmos sinais de cultivo dos outros motores, tirados do modelo e do mapa de referência.
    signs = bytes((EV_PERENNIAL if code in PERENNIAL_MB else 0) | (EV_HISTORY if code in ANTHROPIC_MB else 0) for code in range(256))
    evidence, vision_signs = bytearray(fw * fh), bytearray(fw * fh)
    for y in range(fh):
        line = (y // factor) * width
        for x in range(fw):
            i = y * fw + x
            sign = signs[grid[line + x // factor]]
            evidence[i] = sign | (EV_STABLE | EV_HISTORY if hint[i] else 0)
            vision_signs[i] = sign | (EV_STABLE if rows_hint[i] else 0)
    no_dw = bytes(fw * fh)  # o motor 6 não usa o Dynamic World
    native = _native_step(
        reading, engine, grid, inside, width, height, factor, left, top, step,
        pre_in_scope=pre_in_scope, pre_s2=pre_s2, canopy=canopy_data,
    ) if want_ai else None

    # Fase 2C (parte 1): se áreas lenhosas no modelo foram abertas em 2025/2026 (S1 VH + S2 BSI), rebaixa voto antigo antes de `cross`
    clearing_pre = area_canopy.detect_post_alphaearth_clearing(
        engine, grid, inside_10m, width, height, factor, left, top, step, area_ha, prefetched_temporal,
        existing_items=[], inset=INSET, engine_conf=ENGINE_CONF,
    ) if prefetched_temporal else []

    result = cross(grid, engine, no_dw, inside, width, height, left, top, step, area_ha, factor, evidence,
                   open_orchards=True, resolve=True, trust_engine=True)
    years = reading["years"]
    source = SOURCE_V6.format(years=" e ".join(str(y) for y in years), base=base["name"]) + f" · {area_model.CREDIT}"
    fontes_v6 = ["alphaearth_aberto"]
    if canopy_data and canopy_data.get("available"):
        fontes_v6.append("dossel_10m")
        if structure_info.get("used_canopy"):
            source += f" · {area_canopy.CHM_ATTRIBUTION}"
        result["canopy_10m"] = {
            "available": True,
            "valid_frac": canopy_data.get("valid_frac"),
            "native_promoted_px": structure_info.get("native_promoted_px", 0),
            "perennial_promoted_px": structure_info.get("perennial_promoted_px", 0),
            "elapsed_s": canopy_data.get("elapsed_s"),
        }
    has_s1 = bool(prefetched_temporal and (prefetched_temporal.get("s1") or {}).get("available"))
    result["engine"].update({
        "overlay": engine_overlay(engine, fw, fh, shape, left, top, fstep),
        "overlay_bounds": [[top - height * step, left], [top, left + width * step]],
        "radar": has_s1, "fontes": fontes_v6, "fontes_faltando": [] if base["key"] == "mapbiomas" else ["mapbiomas"],
        "classifier": "modelo_sisfarm", "model_version": area_model.MODEL_VERSION, "model_years": years, "base": base["key"],
        "calibrated_probability": False,
    })
    vision = None
    _add_recent_change_doubts(result, reading, grid, shape, width, height, left, top, step, area_ha, factor)

    # Fase 2C (parte 2): registra dúvidas `pos26_*` para conversões pós-2024 ainda não cobertas por sugestões/dúvidas
    if clearing_pre:
        post_doubts = area_canopy.detect_post_alphaearth_clearing(
            engine, grid, inside_10m, width, height, factor, left, top, step, area_ha, prefetched_temporal,
            existing_items=[*(result.get("suggestions") or []), *(result.get("doubts") or [])],
            inset=INSET, engine_conf=ENGINE_CONF,
        )
        if post_doubts:
            result["doubts"] = list(result.get("doubts") or []) + post_doubts

    if want_vision:
        vision, credit = _vision_step(
            result, shape, max(years), engine, vision_signs, grid, inside, width, height, left, top, step, area_ha,
            factor, use_vlm=want_ai, locate_doubts=True, prefetched_cbers=prefetched_cbers,
            prefetched_temporal=prefetched_temporal,
        )
        source += credit
    _fine_suggestions(result, shape, grid, engine, width, height, left, top, step, area_ha, factor)
    if native:
        result["mata_ia"] = native
        if native.get("custo_usd"):
            ai = result.setdefault("vision_ai", {})
            ai["total_cost_usd"] = round(float(ai.get("total_cost_usd") or 0) + native["custo_usd"], 5)
        if native.get("trocadas"):
            source += area_native_check.CREDIT
    result["consolidated"] = build_consolidated_10m(
        grid, engine, no_dw, shape, width, height, left, top, step, area_ha, factor, result["suggestions"], result.get("doubts") or [],
        vision=vision, trust_engine=True,
        _cache_meta={"year": base["year"], "collection": base["collection"], "source": f"{source} · {base['source']}", "source_key": base["key"]},
    )
    return {"year": base["year"], **result, "source": source, "note": NOTE_V6, "engine_version": 6,
            "elapsed_s": round(time.monotonic() - started, 1), "eecu_s": 0.0}


def _check_land_use(geometry: Any, version: int, diag: bool, v4_sources: frozenset[str], profile_ids: list[str] | None,
                    cache: bool = False) -> dict[str, Any]:
    if version in (7, 8):
        from app.services import area_esri_engine

        if version == 8:
            return area_esri_engine.check_land_use_v8(geometry, v4_sources)

        return area_esri_engine.check_land_use_v7(geometry, v4_sources)
    if version == 6:
        return _check_v6(geometry, v4_sources)
    started = time.monotonic()
    perimeter = aa.describe_perimeter(geometry, source="")
    shape = perimeter["geometry"]
    if not aa._ee_credentials():
        raise aa.AreaAnalysisError("A conferência precisa do Google Earth Engine configurado.")
    west, south, east, north = aa.geometry_bounds(shape)
    try:
        grid, width, height, left, top, step, year, _collection = aa._cached_read(west, south, east, north, aa._read_mapbiomas)
        mb_image, mb_band = _mb_source()
    except aa.AreaAnalysisError:
        raise
    except Exception as exc:
        raise aa.AreaAnalysisError("Não consegui ler o MapBiomas para conferir. Tente de novo em alguns minutos.") from exc
    factor = FACTOR if width * height * FACTOR * FACTOR <= MAX_FINE_PX else 1
    bounds = (left, top - height * step, left + width * step, top)
    args = (year, width * factor, height * factor, left, top, step / factor, bounds)
    diag = diag and version in (3, 4, 5)
    with ThreadPoolExecutor(max_workers=6 if diag else 3) as pool:
        submit = lambda fn, *a, **k: pool.submit(contextvars.copy_context().run, fn, *a, **k)  # noqa: E731  (leva a medição de EECU)
        engine_extra = {"version": version} if version == 2 else {"version": version, "sources": v4_sources} if version in (4, 5) else {}
        ev_extra = {"version": version} if version != 1 else {}
        engine_job = submit(_fetch_engine_cached if cache else _fetch_engine, *args, mb_image, mb_band, **engine_extra)
        dw_job = submit(_fetch_dw, *args)
        ev_job = submit(_fetch_evidence, *args, mb_image, mb_band, **ev_extra)
        diag_jobs = {b: submit(_fetch_pheno_band, *args, b, _pheno_years(version)) for b in DIAG_BANDS} if diag else {}
        engine, dw, evidence = engine_job.result(), dw_job.result(), ev_job.result()
        engine, cache_info = engine if cache else (engine, None)
        diag_bands = {b: job.result() for b, job in diag_jobs.items()}
    mask = Image.new("L", (width, height), 0)
    draw = ImageDraw.Draw(mask)
    to_px = lambda p: ((p[0] - left) / step, (top - p[1]) / step)  # noqa: E731
    for polygon in shape["coordinates"]:
        outer, *holes = polygon
        draw.polygon([to_px(p) for p in outer], fill=1)
        for hole in holes:
            draw.polygon([to_px(p) for p in hole], fill=0)
    result = cross(grid, engine, dw, mask.tobytes(), width, height, left, top, step, perimeter["area_ha"], factor, evidence,
                   open_orchards=version in (3, 4, 5), resolve=version in (4, 5))
    if diag:
        result["diag"] = {"anos": _pheno_years(version), "limites": {"ndvi_p10_min": STABLE_P10, "amplitude_max": STABLE_AMP, "solo_frac_max": STABLE_BARE},
                          "manchas": phenology_patches(grid, mask.tobytes(), width, height, left, top, step, perimeter["area_ha"], factor, diag_bands)}
    result["engine"]["overlay"] = engine_overlay(engine, width * factor, height * factor, shape, left, top, step / factor)
    result["engine"]["overlay_bounds"] = [[top - height * step, left], [top, left + width * step]]
    source = SOURCE.format(year=year)
    result["engine"]["radar"] = not getattr(engine, "no_radar", False)
    if version == 4:
        missing = set(getattr(engine, "dropped", ()))
        result["engine"]["fontes"] = sorted(v4_sources - missing)
        result["engine"]["fontes_faltando"] = sorted(missing - {"radar"})
        if "emb" in result["engine"]["fontes"]:
            source += EMB_CREDIT
    elif version == 5:
        missing = set(getattr(engine, "dropped", ()))
        active_v5 = v4_sources - missing
        clf_label = "SVM Linear" if "svm_lin" in active_v5 else "SVM RBF"
        source = SOURCE_V5.format(clf=clf_label, year=year)
        if "emb" in active_v5:
            source += EMB_CREDIT
        if "ch" in active_v5:
            source += CH_CREDIT
        result["engine"]["fontes"] = sorted(active_v5 - {"svm_lin", "sem_visao", "sem_ia", "ia"})
        result["engine"]["fontes_faltando"] = sorted(missing - {"radar"})
        result["engine"]["classifier"] = "svm_lin" if "svm_lin" in active_v5 else "svm_rbf"
        result["engine"]["auxiliary_classifier"] = "cosine_minimum_distance"
        result["engine"]["agreement_metric"] = "concordancia_discreta_entre_classificadores"
        result["engine"]["calibrated_probability"] = False
        result["engine"]["classifier_agreement_pct"] = _classifier_agreement_pct(
            engine, width * factor, height * factor, shape, left, top, step / factor
        )
        if "emb" in active_v5:
            result["engine"]["radar"] = False  # V5 com AlphaEarth dispensa recompor Sentinel-1

        # Visão computacional CBERS-4A 2 m como componente central do Motor 5 (degradação graciosa se falhar)
        vision_data: dict[str, Any] | None = None
        if "sem_visao" not in active_v5:
            vision_data, credit = _vision_step(result, shape, year, engine, evidence, grid, mask.tobytes(), width, height, left, top, step,
                                               perimeter["area_ha"], factor, use_vlm="sem_ia" not in active_v5)
            source += credit

        result["consolidated"] = build_consolidated_10m(
            grid, engine, dw, shape, width, height, left, top, step, perimeter["area_ha"], factor,
            result["suggestions"], result.get("doubts") or [], vision=vision_data,
            _cache_meta={"year": year, "collection": _collection},
        )
    if profile_ids is not None:
        result["eecu_s"] = _profile_eecu(profile_ids)
    if cache_info is not None:
        from app.services import area_cache

        result["cache"] = cache_info
        area_cache.record_use(cache_info["modo"], result.get("eecu_s"), time.monotonic() - started, cache_info["blocos"],
                              int(bool(cache_info.get("gravacao_iniciada"))), perimeter["area_ha"])
    if version != 5 and not result["engine"]["radar"]:
        source = source.replace("Sentinel-2 e Sentinel-1", "Sentinel-2; sem radar Sentinel-1 nesta região")
    if version == 2:
        source = source.replace("10 m, treinado", f"10 m, série de {PHENO_YEARS} anos, treinado")
    return {"year": year, **result, "source": source, "note": NOTE, "engine_version": version,
            "elapsed_s": round(time.monotonic() - started, 1)}


def engine_overlay(engine: bytes, width: int, height: int, shape: dict[str, Any], left: float, top: float, step: float) -> str | None:
    """Mapa do motor SiSFarm (só pixels com confiança ≥ 60%, dentro do perímetro), em PNG com paleta."""
    if width * height > MAX_OVERLAY_PX:
        return None
    table = [0] * 256
    for code in range(256):
        if code % 16 >= ENGINE_CONF and 1 <= code // 16 <= len(aa.GROUPS):
            table[code] = code // 16
    image = Image.frombytes("L", (width, height), bytes(engine)).point(table)
    mask = Image.new("L", (width, height), 0)
    draw = ImageDraw.Draw(mask)
    to_px = lambda p: ((p[0] - left) / step, (top - p[1]) / step)  # noqa: E731
    for polygon in shape["coordinates"]:
        outer, *holes = polygon
        draw.polygon([to_px(p) for p in outer], fill=255)
        for hole in holes:
            draw.polygon([to_px(p) for p in hole], fill=0)
    out = Image.new("L", (width, height), 0)
    out.paste(image, mask=mask)
    out = out.convert("P")
    palette = [0, 0, 0]
    for color in [group["color"] for group in aa.GROUPS]:
        palette += [int(color[i:i + 2], 16) for i in (1, 3, 5)]
    out.putpalette(palette + [0] * (768 - len(palette)))
    buffer = io.BytesIO()
    out.save(buffer, format="PNG", optimize=True, transparency=0)
    return "data:image/png;base64," + base64.b64encode(buffer.getvalue()).decode("ascii")
