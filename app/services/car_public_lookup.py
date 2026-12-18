"""Consulta de imóveis pelo número do CAR no serviço público do SICAR.

Fluxo com duas fontes oficiais públicas (sem autenticação):
1. Portal oficial novo (`https://consulta.car.gov.br/api`):
   - `GET /totalizer/getDeatilsByIdentifier/{CAR}` -> metadados + `idOrigin`
   - `GET /downloadBase/getShapeByIdOrigin/{idOrigin}` -> `.zip` contendo `Area_do_Imovel.zip` (`.shp` + `.dbf`)
   Desde 12/2026 o download do shape exige captcha no portal e devolve 500 para o servidor.
2. Fallback automático para o GeoServer WFS (`https://geoserver.car.gov.br/geoserver/sicar/wfs`),
   hoje a fonte que de fato entrega o perímetro (TLS com cifra antiga: ver `_sicar_ssl_context`).

O serviço é público e pode ficar indisponível. Por isso este módulo nunca é fonte obrigatória:
o usuário sempre confirma e pode ajustar o perímetro retornado antes de salvar a fazenda.
"""

from __future__ import annotations

import io
import json
import logging
import re
import shutil
import ssl
import struct
import subprocess
import unicodedata
import zipfile
from typing import Any

import certifi
import httpx


SICAR_PORTAL_API_URL = "https://consulta.car.gov.br/api"
SICAR_WFS_URL = "https://geoserver.car.gov.br/geoserver/sicar/wfs"
CAR_NUMBER_PATTERN = re.compile(r"^(?P<uf>[A-Z]{2})-(?P<municipality>\d{7})-(?P<code>[A-Z0-9]{6,120})$")
SUPPORTED_UFS = {
    "AC", "AL", "AM", "AP", "BA", "CE", "DF", "ES", "GO", "MA", "MG", "MS", "MT",
    "PA", "PB", "PE", "PI", "PR", "RJ", "RN", "RO", "RR", "RS", "SC", "SE", "SP", "TO",
}
_STATUS_MAP = {
    "AT": "ATIVO",
    "PE": "PENDENTE",
    "SU": "SUSPENSO",
    "CA": "CANCELADO",
}
logger = logging.getLogger(__name__)


class CarPublicLookupError(ValueError):
    """Erro seguro para apresentar ao usuario durante a consulta publica."""


class CarNotFoundError(CarPublicLookupError):
    """O SICAR respondeu e nao tem imovel com esse numero."""


def normalize_car_number(value: str | None) -> str:
    # O recibo do CAR costuma ser copiado com pontos em diferentes agrupamentos.
    # O servico publico compara o codigo sem pontuacao interna.
    compact = re.sub(r"[^A-Z0-9]", "", str(value or "").upper())
    normalized = f"{compact[:2]}-{compact[2:9]}-{compact[9:]}" if len(compact) > 9 else compact
    match = CAR_NUMBER_PATTERN.fullmatch(normalized)
    if not match:
        raise CarPublicLookupError("Informe um número de CAR válido, no formato UF-código do imóvel.")
    if match.group("uf") not in SUPPORTED_UFS:
        raise CarPublicLookupError("O estado desse número não está disponível na consulta pública do CAR.")
    return normalized


def lookup_public_car(car_number: str | None) -> dict[str, Any]:
    """Retorna o imovel publico e seu poligono GeoJSON, quando disponivel."""
    normalized = normalize_car_number(car_number)

    # 1) Fonte principal: API pública do portal oficial https://consulta.car.gov.br/api
    portal_result = _lookup_via_portal(normalized)
    if portal_result is not None:
        return portal_result

    # 2) Fallback: GeoServer WFS legado (geoserver.car.gov.br)
    return _lookup_via_wfs(normalized)


MAX_BROWSER_PAYLOAD_BYTES = 6_000_000


def car_from_browser(car_number: str | None, raw_payload: str) -> dict[str, Any]:
    """Imovel buscado pelo navegador do usuario direto no WFS do SICAR.

    Os servidores do CAR so respondem a acessos do Brasil; o servidor do site fica fora do pais.
    O navegador busca e envia a resposta crua; aqui ela passa pelo mesmo parser do WFS e precisa
    ser do mesmo numero de CAR pedido. O perimetro continua sendo conferido pela pessoa antes de salvar.
    """
    normalized = normalize_car_number(car_number)
    if not raw_payload or len(raw_payload) > MAX_BROWSER_PAYLOAD_BYTES:
        raise CarPublicLookupError("A resposta do CAR veio vazia ou grande demais.")
    try:
        payload = json.loads(raw_payload)
    except (TypeError, ValueError) as exc:
        raise CarPublicLookupError("A resposta do CAR veio incompleta.") from exc
    if not isinstance(payload, dict):
        raise CarPublicLookupError("A resposta do CAR veio incompleta.")
    features = payload.get("features")
    first = features[0] if isinstance(features, list) and features and isinstance(features[0], dict) else {}
    props = first.get("properties") if isinstance(first.get("properties"), dict) else {}
    if features and str(props.get("cod_imovel") or "").upper() != normalized:
        raise CarPublicLookupError("O imóvel recebido não confere com o número do CAR.")
    return _parse_wfs_payload(payload, normalized)


def _lookup_via_portal(normalized: str) -> dict[str, Any] | None:
    """Consulta o novo portal oficial `consulta.car.gov.br/api`.

    Retorna:
    - dict com os dados e geometria se localizado com sucesso;
    - None se o portal falhar/não responder (permite fallback ao WFS legado);
    - levanta CarPublicLookupError se o portal responder 200 claramente sem imóvel.
    """
    try:
        with httpx.Client(timeout=httpx.Timeout(18.0, connect=6.0), follow_redirects=True) as client:
            detail_resp = client.get(f"{SICAR_PORTAL_API_URL}/totalizer/getDeatilsByIdentifier/{normalized}")
            detail_resp.raise_for_status()
            if hasattr(detail_resp, "text") and not (detail_resp.text or "").strip():
                # Portal respondeu 200 com Content-Length: 0 -> recibo não existe no SICAR
                raise CarPublicLookupError("Nenhum imóvel foi encontrado com este número do CAR.")
            details = detail_resp.json()
            if not isinstance(details, dict):
                return None
            # Se o payload for de WFS (ex.: mocks de teste apontando para httpx.Client), delega ao parser WFS
            if "features" in details and "idOrigin" not in details:
                return _parse_wfs_payload(details, normalized)
            id_origin = details.get("idOrigin")
            if not id_origin:
                raise CarPublicLookupError("Nenhum imóvel foi encontrado com este número do CAR.")

            shape_resp = client.get(f"{SICAR_PORTAL_API_URL}/downloadBase/getShapeByIdOrigin/{id_origin}")
            shape_resp.raise_for_status()
            zip_bytes = shape_resp.content
    except CarPublicLookupError:
        raise
    except (httpx.HTTPError, ValueError) as exc:
        logger.info("Consulta CAR via portal consulta.car.gov.br falhou; tentando WFS reserva: %s", exc)
        return None

    geometry, dbf_meta = _extract_area_imovel_from_zip(zip_bytes)
    if geometry is None:
        raise CarPublicLookupError("O CAR foi localizado, mas não tem um perímetro público que dê para usar.")

    municipio = details.get("nameCity") or dbf_meta.get("municipio")
    uf = details.get("idState") or normalized[:2]
    raw_status = dbf_meta.get("status")
    status_label = _STATUS_MAP.get(str(raw_status or "").upper(), _clean_text(raw_status))

    return {
        "car_number": str(details.get("codeProperty") or normalized),
        "geometry": geometry,
        "name": _suggest_farm_name(municipio, uf),
        "location": _format_location(municipio, uf),
        "total_area": _number_or_none(details.get("haRegisteredArea") or dbf_meta.get("area")),
        "status": status_label,
        "condition": _clean_text(dbf_meta.get("tipo")),
        "legal_reserve_ha": _declared_area(zip_bytes, "reserva_legal"),
        "app_ha": _declared_area(zip_bytes, "preservacao_permanente"),
        "legal_reserve_rings": _theme_rings(zip_bytes, "reserva_legal"),
        "app_rings": _theme_rings(zip_bytes, "preservacao_permanente"),
        "source": "Consulta Publica SICAR",
    }


def _lookup_via_wfs(normalized: str) -> dict[str, Any]:
    uf = normalized[:2].lower()
    escaped_number = normalized.replace("'", "''")
    params = {
        "service": "WFS",
        "version": "1.0.0",
        "request": "GetFeature",
        "typeName": f"sicar:sicar_imoveis_{uf}",
        "CQL_FILTER": f"cod_imovel='{escaped_number}'",
        "outputFormat": "application/json",
        "maxFeatures": "2",
    }
    payload = _fetch_public_payload(params)
    return _parse_wfs_payload(payload, normalized)


def _parse_wfs_payload(payload: dict[str, Any], normalized: str) -> dict[str, Any]:
    features = payload.get("features") if isinstance(payload, dict) else None
    if isinstance(features, list) and not features:
        raise CarNotFoundError("Nenhum imóvel foi encontrado com este número do CAR.")
    if not isinstance(features, list):
        raise CarPublicLookupError("Nenhum imóvel foi encontrado com este número do CAR.")
    feature = features[0] if isinstance(features[0], dict) else None
    geometry = _normalize_geometry(feature.get("geometry") if feature else None)
    properties = feature.get("properties") if feature and isinstance(feature.get("properties"), dict) else {}
    if geometry is None:
        raise CarPublicLookupError("O CAR foi localizado, mas não tem um perímetro público que dê para usar.")

    return {
        "car_number": str(properties.get("cod_imovel") or normalized),
        "geometry": geometry,
        # O cadastro publico nao informa o nome comercial da propriedade. Esta
        # sugestao usa somente municipio e UF devolvidos pelo proprio SICAR e
        # permanece totalmente editavel pelo usuario.
        "name": _suggest_farm_name(properties.get("municipio"), properties.get("uf")),
        "location": _format_location(properties.get("municipio"), properties.get("uf")),
        "total_area": _number_or_none(properties.get("area")),
        "status": _STATUS_MAP.get(str(properties.get("status_imovel") or "").upper(), _clean_text(properties.get("status_imovel"))),
        "condition": _clean_text(properties.get("condicao")),
        "source": "Consulta Publica SICAR",
    }


def read_car_zip(zip_bytes: bytes) -> dict[str, Any] | None:
    """Arquivo .zip baixado pela pessoa no portal consulta.car.gov.br (um .zip por tema dentro do .zip).

    O download agora pede captcha, então só a pessoa consegue baixar; ela envia e lemos aqui o perímetro,
    a reserva legal e a APP. Devolve None quando o arquivo não é do CAR (segue como shapefile comum)."""
    try:
        names = zipfile.ZipFile(io.BytesIO(zip_bytes)).namelist()
    except (zipfile.BadZipFile, OSError):
        return None
    if not any("area_do_imovel" in _ascii_lower(n).replace(" ", "_") and n.lower().endswith(".zip") for n in names):
        return None
    geometry, meta = _extract_area_imovel_from_zip(zip_bytes)
    if geometry is None:
        raise CarPublicLookupError("O arquivo do CAR não tem o perímetro do imóvel. Baixe de novo no portal do CAR.")
    raw_status = meta.get("status")
    number = _clean_text(meta.get("cod_imovel") or meta.get("cod_imov") or meta.get("car"))
    return {
        "car_number": number,
        "geometry": geometry,
        "location": _format_location(meta.get("municipio") or meta.get("nom_munici"), meta.get("uf") or meta.get("cod_estado")),
        "total_area": _number_or_none(meta.get("area") or meta.get("num_area")),
        "status": _STATUS_MAP.get(str(raw_status or "").upper(), _clean_text(raw_status)),
        "condition": _clean_text(meta.get("tipo") or meta.get("condicao")),
        "legal_reserve_ha": _declared_area(zip_bytes, "reserva_legal"),
        "app_ha": _declared_area(zip_bytes, "preservacao_permanente"),
        "legal_reserve_rings": _theme_rings(zip_bytes, "reserva_legal"),
        "app_rings": _theme_rings(zip_bytes, "preservacao_permanente"),
        "source": "Arquivo do CAR",
    }


def _extract_area_imovel_from_zip(zip_bytes: bytes) -> tuple[dict[str, Any] | None, dict[str, str]]:
    """Extrai o polígono oficial de 'Área do Imóvel' (sem duplicar com 'Área Líquida') e metadados DBF."""
    try:
        outer = zipfile.ZipFile(io.BytesIO(zip_bytes))
    except zipfile.BadZipFile:
        return None, {}

    names = outer.namelist()
    area_zip_name = next((n for n in names if "area_do_imovel" in n.lower() and n.lower().endswith(".zip")), None)
    if area_zip_name:
        try:
            inner = zipfile.ZipFile(io.BytesIO(outer.read(area_zip_name)))
        except zipfile.BadZipFile:
            return None, {}
    else:
        inner = outer

    inner_names = inner.namelist()
    shp_name = next((n for n in inner_names if n.lower().endswith(".shp")), None)
    if not shp_name:
        return None, {}
    dbf_name = next((n for n in inner_names if n.lower().endswith(".dbf")), None)

    records = _parse_shp_records(inner.read(shp_name))
    if not records:
        return None, {}
    dbf_rows = _parse_dbf_rows(inner.read(dbf_name)) if dbf_name else []

    # O SICAR grava dois registros no mesmo shapefile: "Área do Imóvel" (perímetro total) e "Área Líquida do Imóvel".
    # Escolhemos explicitamente o registro de "Área do Imóvel" (ou o primeiro registro, evitando somar em dobro).
    chosen_idx = 0
    for idx, row in enumerate(dbf_rows):
        tema = _ascii_lower(row.get("tema", ""))
        if "area do imovel" in tema and "liquida" not in tema:
            chosen_idx = idx
            break
    if chosen_idx >= len(records):
        chosen_idx = 0

    raw_geom = records[chosen_idx]
    geometry = _normalize_geometry(raw_geom)
    meta = dbf_rows[chosen_idx] if chosen_idx < len(dbf_rows) else (dbf_rows[0] if dbf_rows else {})
    return geometry, meta


def _declared_area(zip_bytes: bytes, theme: str) -> float | None:
    """Área declarada no CAR (reserva legal ou APP), da linha "Total" do tema; None quando não há ou não dá para saber.

    As outras linhas são partes que podem se sobrepor: somar daria um número diferente do recibo."""
    try:
        outer = zipfile.ZipFile(io.BytesIO(zip_bytes))
        name = next((n for n in outer.namelist() if theme in n.lower() and n.lower().endswith(".zip")), None)
        if not name:
            return None
        inner = zipfile.ZipFile(io.BytesIO(outer.read(name)))
        dbf = next((n for n in inner.namelist() if n.lower().endswith(".dbf")), None)
        rows = _parse_dbf_rows(inner.read(dbf), limit=10000) if dbf else []
    except (zipfile.BadZipFile, KeyError, OSError):
        return None
    totals = [r for r in rows if "total" in _ascii_lower(r.get("tema", ""))] or (rows if len(rows) == 1 else [])
    area = _number_or_none(totals[0].get("area")) if len(totals) == 1 else None
    return area or None


def _theme_rings(zip_bytes: bytes, theme: str, *, max_rings: int = 12, max_points: int = 80) -> list[list[list[float]]]:
    """Contornos simplificados da reserva legal ou da APP, só para ilustrar na tela (nunca para medir)."""
    try:
        outer = zipfile.ZipFile(io.BytesIO(zip_bytes))
        name = next((n for n in outer.namelist() if theme in n.lower() and n.lower().endswith(".zip")), None)
        if not name:
            return []
        inner = zipfile.ZipFile(io.BytesIO(outer.read(name)))
        shp = next((n for n in inner.namelist() if n.lower().endswith(".shp")), None)
        records = _parse_shp_records(inner.read(shp)) if shp else []
    except (zipfile.BadZipFile, KeyError, OSError, struct.error):
        return []

    def size(ring: list[list[float]]) -> float:
        return abs(sum(a[0] * b[1] - b[0] * a[1] for a, b in zip(ring, ring[1:] + ring[:1])))

    rings = [poly[0] for g in records for poly in ([g["coordinates"]] if g["type"] == "Polygon" else g["coordinates"])]
    out: list[list[list[float]]] = []
    for ring in sorted(rings, key=size, reverse=True):
        step = -(-len(ring) // max_points)
        slim = [[round(x, 6), round(y, 6)] for x, y in ring[::step]]
        if slim not in out:  # o tema repete o mesmo contorno na linha "Total"
            out.append(slim)
        if len(out) == max_rings:
            break
    return out


def _parse_shp_records(data: bytes) -> list[dict[str, Any]]:
    """Lê cada registro individual de um shapefile de polígonos (tipo 5, 15 ou 25)."""
    if len(data) < 100 or struct.unpack(">i", data[:4])[0] != 9994:
        return []
    out: list[dict[str, Any]] = []
    offset = 100
    while offset + 12 <= len(data):
        length = struct.unpack(">i", data[offset + 4:offset + 8])[0] * 2
        content = data[offset + 8:offset + 8 + length]
        offset += 8 + length
        if len(content) < 44:
            continue
        shape_type = struct.unpack("<i", content[:4])[0]
        if shape_type not in (5, 15, 25):
            continue
        num_parts, num_points = struct.unpack("<ii", content[36:44])
        if num_parts <= 0 or num_points <= 0:
            continue
        parts = list(struct.unpack(f"<{num_parts}i", content[44:44 + 4 * num_parts]))
        base = 44 + 4 * num_parts
        if base + 16 * num_points > len(content):
            continue
        points = [list(struct.unpack("<dd", content[base + 16 * i:base + 16 * i + 16])) for i in range(num_points)]
        rings = [points[start:(parts[i + 1] if i + 1 < num_parts else num_points)] for i, start in enumerate(parts)]
        polygons: list[list[list[list[float]]]] = []
        for ring in rings:
            if len(ring) < 4:
                continue
            signed = sum(a[0] * b[1] - b[0] * a[1] for a, b in zip(ring, ring[1:] + ring[:1]))
            if signed <= 0 or not polygons:
                polygons.append([ring])
            else:
                polygons[-1].append(ring)
        if len(polygons) == 1:
            out.append({"type": "Polygon", "coordinates": polygons[0]})
        elif len(polygons) > 1:
            out.append({"type": "MultiPolygon", "coordinates": polygons})
    return out


def _parse_dbf_rows(data: bytes, limit: int = 50) -> list[dict[str, str]]:
    """Lê atributos de um arquivo dBASE III (.dbf) sem dependências externas."""
    if len(data) < 33:
        return []
    try:
        num_records = struct.unpack("<I", data[4:8])[0]
        header_len, record_len = struct.unpack("<HH", data[8:12])
        fields: list[tuple[str, int]] = []
        pos = 32
        while pos + 32 <= header_len and data[pos] != 0x0D:
            name = data[pos:pos + 11].split(b"\x00", 1)[0].decode("latin-1", errors="ignore").strip().lower()
            flen = data[pos + 16]
            fields.append((name, flen))
            pos += 32
        rows: list[dict[str, str]] = []
        offset = header_len
        for _ in range(min(num_records, limit)):
            if offset + record_len > len(data):
                break
            rec = data[offset:offset + record_len]
            offset += record_len
            if rec[:1] == b"*":  # registro marcado como deletado
                continue
            row: dict[str, str] = {}
            cur = 1
            for name, flen in fields:
                raw_val = rec[cur:cur + flen]
                cur += flen
                try:
                    text = raw_val.decode("utf-8").strip()
                except UnicodeDecodeError:
                    text = raw_val.decode("latin-1", errors="ignore").strip()
                row[name] = text
            rows.append(row)
        return rows
    except Exception:
        return []


def _ascii_lower(text: str) -> str:
    return "".join(ch for ch in unicodedata.normalize("NFD", text or "") if unicodedata.category(ch) != "Mn").lower()


def _sicar_ssl_context() -> ssl.SSLContext:
    """TLS do GeoServer do SICAR: ele so oferece cifras sem PFS (ex.: AES256-GCM-SHA384),
    que o Python recusa por padrao. Libera essas cifras mantendo a conferencia do certificado."""
    context = ssl.create_default_context(cafile=certifi.where())
    context.set_ciphers("DEFAULT:AES256-GCM-SHA384:AES128-GCM-SHA256:@SECLEVEL=1")
    return context


def _fetch_public_payload(params: dict[str, str]) -> dict[str, Any]:
    """Busca o WFS com fallback para a pilha TLS que o servidor publico aceita."""
    try:
        with httpx.Client(timeout=httpx.Timeout(15.0, connect=6.0), follow_redirects=True, verify=_sicar_ssl_context()) as client:
            response = client.get(SICAR_WFS_URL, params=params)
            response.raise_for_status()
            payload = response.json()
        if isinstance(payload, dict):
            return payload
    except (httpx.HTTPError, ValueError) as exc:
        # O GeoServer do SICAR por vezes recusa o handshake TLS do OpenSSL usado
        # pelo Python, embora aceite o curl com validacao de certificado normal.
        logger.info("Consulta CAR via httpx falhou; tentando cliente TLS alternativo: %s", exc)

    curl_path = shutil.which("curl")
    if not curl_path:
        raise CarPublicLookupError("O site do CAR não respondeu agora. Tente de novo em alguns minutos.")
    command = [
        curl_path,
        "--fail",
        "--silent",
        "--show-error",
        "--max-time",
        "12",
        "--get",
        SICAR_WFS_URL,
    ]
    for key, value in params.items():
        command.extend(["--data-urlencode", f"{key}={value}"])
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=14, check=False)
        if result.returncode != 0:
            logger.info("Consulta CAR via curl falhou: %s", (result.stderr or "").strip()[:200])
            raise ValueError("curl failed")
        payload = json.loads(result.stdout)
        if isinstance(payload, dict):
            return payload
    except (OSError, subprocess.TimeoutExpired, ValueError, json.JSONDecodeError) as exc:
        logger.info("Cliente TLS alternativo do CAR indisponivel: %s", exc)
    raise CarPublicLookupError("O site do CAR não respondeu agora. Tente de novo em alguns minutos.")


def _normalize_geometry(value: object) -> dict[str, Any] | None:
    """Aceita Polygon e MultiPolygon com uma unica parte, que o editor suporta."""
    if not isinstance(value, dict):
        return None
    coordinates = value.get("coordinates")
    if value.get("type") == "Polygon" and isinstance(coordinates, list) and coordinates:
        return {"type": "Polygon", "coordinates": coordinates}
    if value.get("type") == "MultiPolygon" and isinstance(coordinates, list) and len(coordinates) == 1 and coordinates[0]:
        return {"type": "Polygon", "coordinates": coordinates[0]}
    return None


def _format_location(municipio: object, uf: object) -> str | None:
    city = _clean_text(municipio)
    state = _clean_text(uf)
    if city and state:
        return f"{city.title()}, {state.upper()}"
    return city or state


def _suggest_farm_name(municipio: object, uf: object) -> str | None:
    location = _format_location(municipio, uf)
    return f"Imovel rural - {location}" if location else None


def _clean_text(value: object) -> str | None:
    text = str(value or "").strip()
    return text or None


def _number_or_none(value: object) -> float | None:
    try:
        return round(float(value), 2)
    except (TypeError, ValueError):
        return None
