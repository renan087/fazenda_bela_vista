"""Consulta local/R2 ao índice compacto dos Dados Abertos do CAFIR (Receita Federal).

Permite recuperar o **CIB / NIRF** (número do ITR na Receita Federal) e a **situação cadastral**
do imóvel rural a partir do **Código do Imóvel no INCRA (SNCR, 13 dígitos)** obtido no SIGEF,
a custo zero por consulta e com latência < 80 ms.

Arquitetura:
- Os arquivos oficiais de Dados Abertos do CAFIR (largura fixa, 245 caracteres por linha) são
  processados offline pelo script `scripts/sync_cafir_index.py` em 256 shards gzipados
  (`00.tsv.gz` .. `ff.tsv.gz`), particionados por `md5(codigo_incra)[:2]`.
- Em produção, os shards ficam no Cloudflare R2 (`sisgeo/cafir-index/`); em desenvolvimento/testes,
  podem ser lidos também de um diretório local (`SISGEO_CAFIR_LOCAL_DIR`).
- Degradação graciosa total: se o índice ainda não foi publicado ou o R2 não estiver configurado,
  retorna vazio sem nunca afetar o SIGEF ou o SiSGeo.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
import re
import threading
from collections import OrderedDict
from pathlib import Path
from typing import Any

from app.core.config import get_settings

logger = logging.getLogger(__name__)

CAFIR_SOURCE = "Dados Abertos CAFIR / Receita Federal do Brasil (consulta indicativa)"
CAFIR_WEBDAV_BASE = "https://arquivos.receitafederal.gov.br/public.php/dav/files/RRmcpB2tf5cXskz"

# Dicionário oficial (`Layout Campos Dados Abertos Cafir.pdf` — Receita Federal)
SITUACAO_LABELS: dict[str, str] = {
    "02": "Ativo",
    # Pendências cadastrais
    "83": "Pendência cadastral (área superior a 1,5 milhão de ha)",
    "88": "Pendência cadastral (indicativo de duplicidade)",
    "93": "Pendência cadastral (indicativo de inconsistência)",
    "94": "Pendência cadastral (contribuinte não encontrado no CPF/CNPJ)",
    "95": "Pendência cadastral (município inválido)",
    "96": "Pendência cadastral (CPF ou CNPJ inválido)",
    "98": "Pendência cadastral (CPF/CNPJ irregular)",
    # Cancelamentos
    "46": "Cancelado (usucapião)",
    "47": "Cancelado (arrematação em hasta pública)",
    "48": "Cancelado (renúncia de propriedade)",
    "49": "Cancelado (decisão administrativa)",
    "50": "Cancelado (processo/SRL)",
    "51": "Cancelado (transformação em imóvel urbano)",
    "52": "Cancelado (anexação total)",
    "55": "Cancelado (inscrição indevida)",
    "56": "Cancelado (desapropriação pelo Poder Público)",
    "57": "Cancelado (desapropriação por PJ de Direito Privado)",
    "58": "Cancelado (duplicidade)",
    "59": "Cancelado (determinação judicial)",
}

VINCULO_SNCR_LABELS: dict[str, str] = {
    "1": "Vinculação provisória",
    "2": "Vinculação confirmada",
    "3": "Desvinculado",
    "4": "Descaracterizado",
}

_SHARD_CACHE_MAX = 16
_SHARD_CACHE_LOCK = threading.Lock()
_SHARD_CACHE: OrderedDict[str, dict[str, dict[str, Any]]] = OrderedDict()
_META_CACHE: dict[str, Any] | None = None


def clear_cache() -> None:
    """Limpa o cache LRU de shards do CAFIR em memória."""
    global _META_CACHE
    with _SHARD_CACHE_LOCK:
        _SHARD_CACHE.clear()
        _META_CACHE = None


def clean_cib(raw: Any) -> str:
    """CIB sem pontuação. As inscrições novas da Receita têm letras (ex.: `2P39A1SE`); as antigas, só números."""
    return re.sub(r"[^0-9A-Z]+", "", str(raw or "").upper())


def format_cib(raw: Any) -> str:
    """Formata o CIB/NIRF só de números como `0.000.000-0`; o que tem letras fica como a Receita publica."""
    cib = clean_cib(raw)
    if len(cib) == 8 and cib.isdigit():
        return f"{cib[0]}.{cib[1:4]}.{cib[4:7]}-{cib[7]}"
    return cib


def situacao_category(code: str) -> str:
    if code == "02":
        return "ativo"
    if code in {"83", "88", "93", "94", "95", "96", "98"}:
        return "pendente"
    if code in {"46", "47", "48", "49", "50", "51", "52", "55", "56", "57", "58", "59"}:
        return "cancelado"
    return "outro"


def shard_for_incra(incra_code: str) -> str:
    digits = re.sub(r"\D+", "", str(incra_code or ""))
    return hashlib.md5(digits.encode("ascii")).hexdigest()[:2]


def _format_date(raw: str) -> str:
    s = raw.strip()
    if len(s) == 8 and s.isdigit() and s != "00000000":
        return f"{s[0:4]}-{s[4:6]}-{s[6:8]}"
    return ""


def parse_cafir_line(line: str) -> dict[str, Any] | None:
    """Interpreta uma linha de largura fixa (245 chars) do arquivo oficial do CAFIR da Receita Federal."""
    if not line or len(line) < 87:
        return None
    incra = re.sub(r"\D+", "", line[17:30])
    cib = clean_cib(line[0:8])
    if len(incra) != 13 or len(cib) != 8:
        return None
    area_raw = line[8:17].strip()
    area_ha = round(int(area_raw) / 10.0, 1) if area_raw.isdigit() else 0.0
    nome = " ".join(line[30:85].split())
    sit_code = line[85:87].strip().zfill(2) if line[85:87].strip() else ""
    uf = line[183:185].strip() if len(line) >= 185 else ""
    municipio = " ".join(line[185:225].split()) if len(line) >= 225 else ""
    atualizacao = _format_date(line[233:241]) if len(line) >= 241 else ""
    imune = line[241:244].strip().upper() if len(line) >= 244 else ""
    vinculo = line[244:245].strip() if len(line) >= 245 else ""
    return {
        "codigo_incra": incra,
        "cib": cib,
        "area_ha": area_ha,
        "nome": nome,
        "situacao_codigo": sit_code,
        "uf": uf,
        "municipio": municipio,
        "atualizacao": atualizacao,
        "imune_isento": imune == "SIM",
        "vinculo_sncr_codigo": vinculo,
    }


def _record_priority(rec: dict[str, Any]) -> tuple[int, int, str]:
    """Ordem de preferência quando há mais de um registro CAFIR para o mesmo código INCRA."""
    cat = situacao_category(rec.get("situacao_codigo", ""))
    cat_rank = 3 if cat == "ativo" else (2 if cat == "pendente" else 1)
    vinc_rank = 2 if rec.get("vinculo_sncr_codigo") == "2" else (1 if rec.get("vinculo_sncr_codigo") == "1" else 0)
    return (cat_rank, vinc_rank, rec.get("atualizacao") or "")


def _build_public_entry(row: dict[str, Any], referencia: str = "") -> dict[str, Any]:
    sit_code = row.get("situacao_codigo") or ""
    vinc_code = row.get("vinculo_sncr_codigo") or ""
    return {
        "cib": row["cib"],
        "cib_formatado": format_cib(row["cib"]),
        "situacao_codigo": sit_code,
        "situacao": SITUACAO_LABELS.get(sit_code, f"Situação {sit_code}" if sit_code else ""),
        "situacao_categoria": situacao_category(sit_code),
        "vinculo_sncr_codigo": vinc_code,
        "vinculo_sncr": VINCULO_SNCR_LABELS.get(vinc_code, ""),
        "imune_isento": bool(row.get("imune_isento")),
        "area_ha": float(row.get("area_ha") or 0.0),
        "atualizacao": row.get("atualizacao") or "",
        "nome": row.get("nome") or "",
        "municipio": row.get("municipio") or "",
        "uf": row.get("uf") or "",
        "referencia": referencia,
        "source": CAFIR_SOURCE,
    }


def _decode_shard_bytes(blob: bytes) -> dict[str, dict[str, Any]]:
    raw = gzip.decompress(blob).decode("utf-8", errors="replace")
    out: dict[str, dict[str, Any]] = {}
    for line in raw.splitlines():
        parts = line.split("\t")
        if len(parts) < 10:
            continue
        incra, cib, sit, vinc, imune, area_s, atual, uf, mun, nome = parts[:10]
        try:
            area_ha = float(area_s)
        except ValueError:
            area_ha = 0.0
        out[incra] = {
            "codigo_incra": incra,
            "cib": cib,
            "situacao_codigo": sit,
            "vinculo_sncr_codigo": vinc,
            "imune_isento": imune == "1",
            "area_ha": area_ha,
            "atualizacao": atual,
            "uf": uf,
            "municipio": mun,
            "nome": nome,
        }
    return out


def encode_shard_bytes(records: dict[str, dict[str, Any]]) -> bytes:
    """Serializa um dicionário `{codigo_incra: record}` no formato TSV gzipado do índice."""
    lines = []
    for incra in sorted(records):
        r = records[incra]
        clean_nome = str(r.get("nome") or "").replace("\t", " ").replace("\n", " ")
        clean_mun = str(r.get("municipio") or "").replace("\t", " ").replace("\n", " ")
        lines.append("\t".join([
            incra,
            str(r.get("cib") or ""),
            str(r.get("situacao_codigo") or ""),
            str(r.get("vinculo_sncr_codigo") or ""),
            "1" if r.get("imune_isento") else "0",
            f"{float(r.get('area_ha') or 0.0):.1f}",
            str(r.get("atualizacao") or ""),
            str(r.get("uf") or ""),
            clean_mun,
            clean_nome,
        ]))
    return gzip.compress("\n".join(lines).encode("utf-8"), compresslevel=6)


def _r2_prefix(settings: Any | None = None) -> str:
    s = settings or get_settings()
    return (getattr(s, "sisgeo_cafir_r2_prefix", None) or "sisgeo/cafir-index").strip("/")


def _local_dir(settings: Any | None = None) -> Path | None:
    s = settings or get_settings()
    raw = (getattr(s, "sisgeo_cafir_local_dir", None) or "").strip()
    if raw:
        p = Path(raw)
        if p.is_dir():
            return p
    return None


def _load_blob(rel_name: str, *, local_dir: Path | None = None, r2_client: Any = None, settings: Any | None = None) -> bytes | None:
    ldir = local_dir if local_dir is not None else _local_dir(settings)
    if ldir is not None:
        fpath = ldir / rel_name
        if fpath.is_file():
            return fpath.read_bytes()
        return None

    from app.services import area_vision as av

    s = settings or get_settings()
    s3 = r2_client if r2_client is not None else av._r2_client(s)
    bucket = av._r2_bucket_name(s)
    if s3 is None or not bucket:
        return None
    key = f"{_r2_prefix(s)}/{rel_name}"
    try:
        resp = s3.get_object(Bucket=bucket, Key=key)
        body = resp.get("Body")
        return body.read() if body is not None else None
    except Exception as exc:
        logger.debug("Índice CAFIR R2 sem objeto %s: %s", key, type(exc).__name__)
        return None


def _get_meta(*, local_dir: Path | None = None, r2_client: Any = None, settings: Any | None = None) -> dict[str, Any]:
    global _META_CACHE
    with _SHARD_CACHE_LOCK:
        if _META_CACHE is not None and local_dir is None and r2_client is None:
            return _META_CACHE
    blob = _load_blob("meta.json", local_dir=local_dir, r2_client=r2_client, settings=settings)
    meta: dict[str, Any] = {}
    if blob:
        try:
            meta = json.loads(blob.decode("utf-8"))
        except Exception:
            meta = {}
    if local_dir is None and r2_client is None:
        with _SHARD_CACHE_LOCK:
            _META_CACHE = meta
    return meta


def _load_shard(shard: str, *, local_dir: Path | None = None, r2_client: Any = None, settings: Any | None = None) -> dict[str, dict[str, Any]]:
    use_cache = local_dir is None and r2_client is None
    if use_cache:
        with _SHARD_CACHE_LOCK:
            cached = _SHARD_CACHE.get(shard)
            if cached is not None:
                _SHARD_CACHE.move_to_end(shard)
                return cached

    blob = _load_blob(f"{shard}.tsv.gz", local_dir=local_dir, r2_client=r2_client, settings=settings)
    parsed = _decode_shard_bytes(blob) if blob else {}
    if use_cache and parsed:
        with _SHARD_CACHE_LOCK:
            _SHARD_CACHE[shard] = parsed
            _SHARD_CACHE.move_to_end(shard)
            while len(_SHARD_CACHE) > _SHARD_CACHE_MAX:
                _SHARD_CACHE.popitem(last=False)
    return parsed


def lookup_by_incra_codes(
    codes: list[str],
    *,
    local_dir: Path | None = None,
    r2_client: Any = None,
    settings: Any | None = None,
) -> dict[str, dict[str, Any]]:
    """Consulta um ou mais códigos INCRA (13 dígitos) no índice CAFIR.

    Retorna `{codigo_incra_13_digitos: {...}}` apenas para os encontrados.
    """
    clean_codes = list(dict.fromkeys(
        re.sub(r"\D+", "", str(c or "")) for c in codes
    ))
    clean_codes = [c for c in clean_codes if len(c) == 13]
    if not clean_codes:
        return {}

    by_shard: dict[str, list[str]] = {}
    for code in clean_codes:
        by_shard.setdefault(shard_for_incra(code), []).append(code)

    referencia = ""
    found: dict[str, dict[str, Any]] = {}
    for shard, group in by_shard.items():
        data = _load_shard(shard, local_dir=local_dir, r2_client=r2_client, settings=settings)
        if not data:
            continue
        if not referencia:
            meta = _get_meta(local_dir=local_dir, r2_client=r2_client, settings=settings)
            referencia = str(meta.get("referencia") or meta.get("lote") or "")
        for code in group:
            row = data.get(code)
            if row:
                found[code] = _build_public_entry(row, referencia=referencia)
    return found


def index_missing(codes: list[str], *, local_dir: Path | None = None, r2_client: Any = None, settings: Any | None = None) -> bool:
    """True quando o índice não pôde ser lido (não publicado neste ambiente ou R2 fora do ar): não é o mesmo que "não encontrado"."""
    clean = [c for c in (re.sub(r"\D+", "", str(c or "")) for c in codes) if len(c) == 13]
    return bool(clean) and not any(_load_shard(s, local_dir=local_dir, r2_client=r2_client, settings=settings) for s in {shard_for_incra(c) for c in clean})


def enrich_sigef_result(
    sigef_data: dict[str, Any],
    *,
    local_dir: Path | None = None,
    r2_client: Any = None,
    settings: Any | None = None,
) -> dict[str, Any]:
    """Enriquece o dicionário retornado por `sigef_lookup.lookup_sigef` com CIB/NIRF (ITR) e situação CAFIR."""
    if not isinstance(sigef_data, dict):
        return sigef_data
    parcelas = sigef_data.get("parcelas") or []
    codes = [str(p.get("codigo_imovel") or "") for p in parcelas if p.get("codigo_imovel")]
    try:
        matches = lookup_by_incra_codes(codes, local_dir=local_dir, r2_client=r2_client, settings=settings)
    except Exception as exc:
        logger.debug("Enriquecimento CAFIR ignorado: %s", exc)
        matches = {}

    referencia = ""
    for p in parcelas:
        incra = re.sub(r"\D+", "", str(p.get("codigo_imovel") or ""))
        cafir = matches.get(incra)
        if cafir:
            p["cafir"] = cafir
            if not referencia and cafir.get("referencia"):
                referencia = cafir["referencia"]

    relevant = [p for p in parcelas if float(p.get("sobreposicao_pct") or 0) >= 5.0] or parcelas[:1]
    cib_codigos = list(dict.fromkeys(
        p["cafir"]["cib_formatado"] for p in relevant if isinstance(p.get("cafir"), dict) and p["cafir"].get("cib_formatado")
    ))
    sigef_data["cib_codigos"] = cib_codigos
    sigef_data.pop("cafir_indisponivel", None)
    if not matches and index_missing(codes, local_dir=local_dir, r2_client=r2_client, settings=settings):
        sigef_data["cafir_indisponivel"] = True
        logger.warning("Índice CAFIR (Receita) indisponível neste ambiente: ITR/CIB não consultado. Confira %s no R2.", _r2_prefix(settings))
    if referencia:
        sigef_data["cafir_referencia"] = referencia
    return sigef_data
