"""Dados do laudo da avaliação: o que a janela em 5 passos precisa para abrir já preenchida.

Junta o cadastro do imóvel (que manda: a certidão só confere e aponta diferença), os proprietários, a certidão de
inteiro teor guardada na ficha (e a leitura dela), e os dados públicos (solo, bacia, asfalto, reserva, bioma,
coordenada e rota). Nada aqui grava os dados do laudo: quem grava é o "Salvar" da janela (save_part "dados").
A leitura da certidão e os dados públicos ficam guardados na avaliação só para a janela abrir rápido da próxima vez.
"""
from __future__ import annotations

import logging
import re
from datetime import date, datetime
from typing import Any

from sqlalchemy.orm import Session

from app.services import area_valuation as av
from app.services.area_records import AreaRecordError, fmt_ccir, fmt_ha

logger = logging.getLogger(__name__)

MAX_CERTIDAO = 25 * 1024 * 1024


def _norm(s: str) -> str:
    from app.services.certidao_reader import fold

    return " ".join(fold(s).replace("-", " ").replace("(", " ").replace(")", " ").split())


def _digits(s: str) -> str:
    return "".join(c for c in str(s or "") if c.isdigit())


def _cidade_uf(s: str) -> tuple[str, str]:
    """"Planalto, BA", "Planalto - BA", "Planalto/BA" e "Planalto (BA)" → ("planalto", "ba")."""
    m = re.match(r"\s*(.+?)\s*(?:[-–/,(]\s*([A-Za-z]{2})\s*\)?)?\s*$", s or "")
    return (_norm(m.group(1)), (m.group(2) or "").lower()) if m else ("", "")


def _mesmo_municipio(cadastro: str, certidao: str) -> bool:
    cid_a, uf_a = _cidade_uf(cadastro)
    cid_b, uf_b = _cidade_uf(certidao)
    if not cid_a or not cid_b:
        return False
    return (cid_a == cid_b or cid_a in cid_b) and (not uf_a or not uf_b or uf_a == uf_b)


def compare(prop: Any, leitura: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Cadastro × certidão. Situação: ok (confere), dv (diferente) ou "" (a certidão não trouxe)."""
    r = leitura or {}
    area_cad = float(prop.declared_area_ha or prop.area_ha or 0)
    rows = []

    def row(key: str, label: str, cad: str, cert: str, same: bool) -> None:
        rows.append({"key": key, "label": label, "cadastro": cad, "certidao": cert, "situacao": ("ok" if same else "dv") if cert and cad else ""})

    nome_c = r.get("denominacao", "")
    row("nome", "Nome do imóvel", prop.name or "", nome_c, bool(nome_c) and (_norm(nome_c) in _norm(prop.name) or _norm(prop.name) in _norm(nome_c)))
    mun_c = r.get("municipio", "")
    row("municipio", "Município", prop.location or "", mun_c, bool(mun_c) and _mesmo_municipio(prop.location or "", mun_c))
    mat_c = r.get("matricula", "")
    row("matricula", "Matrícula", prop.registration or "", mat_c, bool(mat_c) and _digits(mat_c) in [_digits(x) for x in (prop.registration or "").replace(";", ",").split(",")])
    car_c = r.get("cartorio", "")
    rows.append({"key": "cartorio", "label": "Cartório", "cadastro": prop.registry_office or "", "certidao": car_c, "situacao": ""})  # o nome varia muito: não acusa
    area_c = float(r.get("area_ha") or 0)
    row("area", "Área na matrícula (ha)", fmt_ha(area_cad, 4).replace(" ha", "") if area_cad else "", fmt_ha(area_c, 4).replace(" ha", "") if area_c else "",
        bool(area_c) and abs(area_c - area_cad) < 0.00005)
    return rows


def _certidoes(db: Session, scope: Any, prop_id: int) -> list[dict[str, Any]]:
    from app.services import area_property_docs as apd

    out = []
    for it in apd.list_docs(db, scope, prop_id)["items"]:
        if apd.base(it["kind"]) == "matricula" and it.get("version"):
            out.append({"kind": it["kind"], "label": it["label"], "version": it["version"], "pages": it.get("pages") or 0, "sub": it.get("sub", ""),
                        "status": it.get("status", "")})
    return out


def _buildings(db: Session, scope: Any, prop: Any) -> dict[str, Any] | None:
    from app.services import sisgeo_saved

    try:
        return (sisgeo_saved.load(db, scope, prop.geometry).get("partes") or {}).get("benfeitorias")
    except Exception:
        logger.info("SiSGeo laudo: análise guardada indisponível")
        return None


def _public(db: Session, scope: Any, prop: Any, v: Any, *, refresh: bool = False, lookup: Any = None) -> dict[str, Any]:
    from app.core.config import get_settings
    from app.services import area_public_data, sisgeo_saved

    if not prop.geometry:
        return {}
    key = sisgeo_saved.geometry_key(prop.geometry)
    cache = ((v.data or {}).get("publicos") if v else None) or {}
    google_key = (get_settings().google_routes_api_key or "").strip()
    sem_roteiro = not (prop.access_route or "").strip()
    if cache.get("key") == key and not refresh:
        dados = cache.get("dados") or {}
        co = dados.get("coordenada") or {}
        # guardado antes de existir a chave (ou o Google falhou): tenta só a rota de novo, no máximo uma vez por dia
        rota_txt = str((dados.get("rota") or {}).get("text") or "")
        velha = bool(rota_txt) and not rota_txt.startswith("Saindo do centro de")  # texto antigo, sem km nem coordenada das entradas
        if sem_roteiro and google_key and (not rota_txt or velha) and co.get("lon") is not None \
                and (velha or cache.get("rota_em") != date.today().isoformat()):
            try:
                dados = {**dados, "rota": area_public_data.route_from_city(google_key, prop.location or "", co["lon"], co["lat"])}
            except Exception:
                logger.info("SiSGeo laudo: rota não calculada")
            if v is not None:
                data = dict(v.data or {})
                data["publicos"] = {**cache, "dados": dados, "rota_em": date.today().isoformat()}
                v.data = data
                db.commit()
        return dados
    try:
        dados = (lookup or area_public_data.lookup)(prop.geometry, _buildings(db, scope, prop), location=prop.location or "",
                                                     has_route=not sem_roteiro, google_key=google_key)
    except Exception:
        logger.exception("SiSGeo laudo: dados públicos falharam")
        return cache.get("dados") or {}
    if v is not None:
        data = dict(v.data or {})
        data["publicos"] = {"key": key, "dados": dados, "em": date.today().isoformat(), "rota_em": date.today().isoformat() if google_key and sem_roteiro else ""}
        v.data = data
        db.commit()
    return dados


def prefill(db: Session, scope: Any, property_id: Any, *, refresh: bool = False, lookup: Any = None) -> dict[str, Any]:
    from app.services.area_cessions import owners

    prop = av._prop(db, scope, property_id)
    v = av.current(db, scope, prop, create=True)
    data = v.data or {}
    leitura = data.get("leitura")
    own = owners(db, scope, prop)
    area = prop.declared_area_ha or prop.area_ha
    return {
        "cadastro": {"id": prop.id, "name": prop.name, "location": prop.location or "", "registration": prop.registration or "",
                     "office": prop.registry_office or "", "area": fmt_ha(area, 4).replace(" ha", "") if area else "", "area_ha": area or 0,
                     "roteiro": (prop.access_route or "").strip(), "car": prop.car_number or "", "ccir": fmt_ccir(prop.ccir_number),
                     "has_geometry": bool(prop.geometry), "geometry": prop.geometry, "url": f"/sisgeo/imoveis?imovel={prop.id}"},
        "proprietarios": [{"name": o["name"], "doc": o.get("document_label", ""), "share": o.get("share_label", "")} for o in own],
        "certidoes": _certidoes(db, scope, prop.id),
        "leitura": leitura,
        "comparacao": compare(prop, leitura) if leitura else [],
        "publicos": _public(db, scope, prop, v, refresh=refresh, lookup=lookup),
        "dados": data.get("dados") or {},
    }


def _como_pdf(data: bytes) -> bytes:
    """A ficha guarda PDF: a foto da certidão vira um PDF de uma página."""
    if data[:5] == b"%PDF-":
        return data
    import io

    from PIL import Image, ImageOps

    img = ImageOps.exif_transpose(Image.open(io.BytesIO(data))).convert("RGB")
    buf = io.BytesIO()
    img.save(buf, "PDF", resolution=200)
    return buf.getvalue()


def _guarda_na_ficha(db: Session, scope: Any, prop: Any, upload: bytes, r: dict[str, Any], by: str = "") -> dict[str, Any] | None:
    """Certidão enviada na leitura vai para a ficha do imóvel como inteiro teor da matrícula lida (a pessoa marcou a opção).
    Sem a matrícula lida não dá para saber o documento: fica só a leitura, com aviso."""
    from app.services import area_property_docs as apd

    num = _digits(r.get("matricula"))
    if not num:
        r["avisos"].append("Não guardei a certidão na ficha: não achei o número da matrícula. Guarde pela ficha do imóvel.")
        return None
    kind = f"matricula:{num}"
    campos = {"number": r.get("matricula") or num, "area_ha": f"{r['area_ha']:.4f}".replace(".", ",") if r.get("area_ha") else "",
              "office": r.get("cartorio") or ""}
    try:
        out = apd.save(db, scope, prop.id, kind, _como_pdf(upload), by=by, fields=campos, read=True)
    except AreaRecordError as exc:
        r["avisos"].append(f"Não guardei a certidão na ficha: {exc}")
        return None
    return {"origem": "ficha", "kind": kind, "version": out["version"], "label": out["label"], "guardada_agora": True}


def read(db: Session, scope: Any, property_id: Any, *, upload: bytes | None = None, content_type: str = "", kind: str = "",
         caller: Any = None, progress: Any = None, guardar: bool = False, by: str = "") -> dict[str, Any]:
    """Lê a certidão enviada agora ou a guardada na ficha (`kind`) e guarda a leitura na avaliação."""
    from app.services import area_property_docs as apd
    from app.services import certidao_reader as cr

    prop = av._prop(db, scope, property_id)
    meta: dict[str, Any] = {}
    if upload:
        if len(upload) > MAX_CERTIDAO:
            raise AreaRecordError("A certidão passa de 25 MB. Envie um arquivo menor.")
        data, meta = upload, {"origem": "enviada"}
    else:
        if apd.base(kind or "") != "matricula":
            raise AreaRecordError("Escolha a certidão de inteiro teor.")
        pdfs = apd.current_pdfs(db, scope, prop.id, [kind])
        if not pdfs:
            raise AreaRecordError("Essa certidão não está mais na ficha do imóvel.")
        data, meta = pdfs[0][2], {"origem": "ficha", "kind": kind, "version": pdfs[0][1], "label": apd.label(kind)}
    try:
        r = cr.read_certidao(data, content_type, caller=caller, progress=progress)
    except cr.CertidaoError as exc:
        raise AreaRecordError(str(exc)) from exc
    r["fonte"] = meta
    if upload and guardar:
        r["fonte"] = _guarda_na_ficha(db, scope, prop, upload, r, by) or meta
    from app.services.area_records import fill_registry_from_certidao

    fill_registry_from_certidao(prop, r)  # livro, folha e data do registro entram no cadastro se estavam vazios
    v = av.current(db, scope, prop, create=True)
    d = dict(v.data or {})
    d["leitura"] = r
    v.data = d
    v.updated_at = datetime.now().replace(microsecond=0)
    db.commit()
    return {"leitura": r, "comparacao": compare(prop, r), "certidoes": _certidoes(db, scope, prop.id)}
