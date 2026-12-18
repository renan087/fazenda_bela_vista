"""Teste da emissão automática das certidões pela InfoSimples (janela de teste da página Documentos do cliente).

Chama, uma por vez, as consultas que estão ligadas no servidor (CAF, certidão do IBAMA, CND Federal e o CCIR de cada
imóvel), cobra em créditos como a emissão de verdade e devolve o crédito quando a InfoSimples não cobra. O PDF recebido
fica guardado só aqui (`infosimples_test_docs`), para baixar: nada substitui os documentos do dossiê.
"""

from __future__ import annotations

import logging
import re
from typing import Any

import httpx
from sqlalchemy.orm import Session, undefer

from app.core.config import get_settings
from app.models.area_cession import AreaPropertyOwner
from app.models.area_record import AreaProperty
from app.models.infosimples_test import InfosimplesTestDoc
from app.services import caf_lookup, ccir_lookup, cnd_federal_lookup, ibama_cne_lookup, itr_lookup, sisgeo_credits

logger = logging.getLogger(__name__)

NOMES = {"caf": "Agricultura familiar (CAF)", "cne": "Certidão do IBAMA", "cnd_cpf": "CND Federal (CPF)", "ccir": "CCIR", "cnd_itr": "Certidão do ITR"}


class TestEmissionError(Exception):
    def __init__(self, message: str, status_code: int = 400):
        super().__init__(message)
        self.message = message
        self.status_code = status_code


def _digits(v: Any) -> str:
    return re.sub(r"\D", "", str(v or ""))


def _mask(doc: str) -> str:
    d = _digits(doc)
    if len(d) == 11:
        return f"***.{d[3:6]}.{d[6:9]}-**"
    if len(d) == 14:
        return f"{d[:2]}.{d[2:5]}.{d[5:8]}/{d[8:12]}-{d[12:]}"
    return ""


def _properties(db: Session, scope: Any, client: Any) -> list:
    from app.services.area_records import _org, get_property

    org = _org(scope)
    q = db.query(AreaProperty.id).filter(AreaProperty.client_id == client.id)
    q = q.filter(AreaProperty.organization_id.is_(None) if org is None else AreaProperty.organization_id == org)
    ids = {r[0] for r in q.all()}
    o = db.query(AreaPropertyOwner.property_id).filter(AreaPropertyOwner.client_id == client.id)
    o = o.filter(AreaPropertyOwner.organization_id.is_(None) if org is None else AreaPropertyOwner.organization_id == org)
    ids |= {r[0] for r in o.all()}
    return [p for p in (get_property(db, scope, i) for i in sorted(ids)) if p is not None]


def _plan(db: Session, scope: Any, client: Any, s: Any) -> list[dict[str, Any]]:
    """Uma linha por certidão: o que vai ser pedido, se está ligada no servidor e o que falta no cadastro."""
    doc = _digits(client.document)
    out = [
        {"key": "caf", "kind": "caf", "nome": NOMES["caf"], "alvo": f"CPF {_mask(doc)}" if len(doc) == 11 else "",
         "ligada": caf_lookup.is_configured(s), "custo": caf_lookup.credit_cost(s),
         "falta": "" if len(doc) == 11 else "Só para CPF; cadastre o CPF do cliente."},
        {"key": "cne", "kind": "cne", "nome": NOMES["cne"], "alvo": (f"CPF {_mask(doc)}" if len(doc) == 11 else f"CNPJ {_mask(doc)}") if len(doc) in (11, 14) else "",
         "ligada": ibama_cne_lookup.is_cne_configured(s), "custo": ibama_cne_lookup.cne_credit_cost(s),
         "falta": "" if len(doc) in (11, 14) else "Cadastre o CPF ou CNPJ do cliente."},
        {"key": "cnd_cpf", "kind": "cnd_cpf", "nome": NOMES["cnd_cpf"], "alvo": f"CPF {_mask(doc)}" if len(doc) == 11 else "",
         "ligada": cnd_federal_lookup.is_cnd_configured(s), "custo": cnd_federal_lookup.cnd_credit_cost(s),
         "falta": "Só para CPF; cadastre o CPF do cliente." if len(doc) != 11 else "" if client.birth_date else "Cadastre a data de nascimento do cliente."},
    ]
    for p in _properties(db, scope, client):
        codigo = ccir_lookup.format_codigo(p.ccir_number)
        city, uf = ccir_lookup.municipio_uf(p.location or "")
        falta = "" if codigo else "Informe o código do imóvel no INCRA no cadastro do imóvel."
        if not falta and (not city or len(uf) != 2):
            falta = "Informe o município e a UF no cadastro do imóvel."
        if not falta and not ccir_lookup._titular(db, scope, p):
            falta = "Cadastre o CPF ou CNPJ do proprietário."
        out.append({"key": f"ccir:{p.id}", "kind": "ccir", "nome": f"CCIR · {p.name}", "alvo": codigo, "ligada": ccir_lookup.is_configured(s),
                    "custo": ccir_lookup.credit_cost(s), "falta": falta})
        cib = itr_lookup.cib_of(p.itr_number)
        out.append({"key": f"cnd_itr:{p.id}", "kind": "cnd_itr", "nome": f"Certidão do ITR · {p.name}", "alvo": f"CIB {cib}" if cib else "",
                    "ligada": itr_lookup.is_configured(s), "custo": itr_lookup.credit_cost(s),
                    "falta": "" if cib else "Informe o CIB do imóvel (8 números) no cadastro do imóvel."})
    return out


def _last(db: Session, org: int | None, client_id: int) -> dict[str, InfosimplesTestDoc]:
    q = db.query(InfosimplesTestDoc).filter(InfosimplesTestDoc.client_id == client_id)
    q = q.filter(InfosimplesTestDoc.organization_id.is_(None) if org is None else InfosimplesTestDoc.organization_id == org)
    out: dict[str, InfosimplesTestDoc] = {}
    for r in q.order_by(InfosimplesTestDoc.id).all():
        out[r.key] = r
    return out


def _result(r: InfosimplesTestDoc | None) -> dict[str, Any] | None:
    if r is None:
        return None
    return {"id": r.id, "code": r.code, "ok": r.code == 200, "message": r.message, "has_pdf": bool(r.file_name),
            "at": r.created_at.strftime("%d/%m/%Y %H:%M") if r.created_at else "", "credits_charged": int(r.credits_charged or 0)}


def page(db: Session, scope: Any, client_id: Any, settings: Any | None = None) -> dict[str, Any]:
    from app.services.area_records import _org, get_client

    s = settings or get_settings()
    client = get_client(db, scope, client_id)
    if client is None:
        raise TestEmissionError("Cliente não encontrado.", 404)
    last = _last(db, _org(scope), client.id)
    itens = [{**i, "resultado": _result(last.get(i["key"]))} for i in _plan(db, scope, client, s)]
    return {"cliente": client.name, "itens": itens, "credits_balance": sisgeo_credits.get_balance(db, _org(scope))}


def _request(db: Session, scope: Any, client: Any, key: str) -> tuple[str, dict[str, str], str]:
    """URL, campos e nome do arquivo de cada consulta (sem o token)."""
    doc = _digits(client.document)
    if key == "caf":
        return caf_lookup.INFOSIMPLES_CAF_URL, {"cpf": doc}, f"teste_caf_{doc[-4:]}.pdf"
    if key == "cne":
        return ibama_cne_lookup.INFOSIMPLES_IBAMA_CNE_URL, {("cpf" if len(doc) == 11 else "cnpj"): doc}, f"teste_ibama_{doc[-4:]}.pdf"
    if key == "cnd_cpf":
        try:
            birth = cnd_federal_lookup.normalize_birthdate(client.birth_date)
        except cnd_federal_lookup.CndFederalError as exc:
            raise TestEmissionError(exc.message, 422) from exc
        return cnd_federal_lookup.INFOSIMPLES_CND_FEDERAL_URL, {"cpf": doc, "birthdate": birth}, f"teste_cnd_{doc[-4:]}.pdf"
    from app.services.area_records import get_property

    prop = get_property(db, scope, key.split(":", 1)[1])
    if prop is None:
        raise TestEmissionError("Imóvel não encontrado.", 404)
    if key.startswith("cnd_itr:"):
        f = itr_lookup.request_fields(prop)
        return itr_lookup.INFOSIMPLES_ITR_URL, f, f"teste_itr_{f['cib']}.pdf"
    codigo = ccir_lookup.format_codigo(prop.ccir_number)
    city, uf = ccir_lookup.municipio_uf(prop.location or "")
    tit = ccir_lookup._titular(db, scope, prop)
    return ccir_lookup.INFOSIMPLES_CCIR_URL, {"codigo_imovel": codigo, "uf_sede": uf, "municipio_sede": city,
                                              ("cpf_titular" if len(tit) == 11 else "cnpj_titular"): tit}, f"teste_ccir_{_digits(codigo)}.pdf"


def emit(db: Session, scope: Any, client_id: Any, key: str, *, consent: bool, requested_by: str,
         client: httpx.Client | None = None, settings: Any | None = None) -> dict[str, Any]:
    from app.services.area_records import _org, get_client

    s = settings or get_settings()
    if not consent:
        raise TestEmissionError("Marque que o cliente autorizou as consultas.", 422)
    cli = get_client(db, scope, client_id)
    if cli is None:
        raise TestEmissionError("Cliente não encontrado.", 404)
    item = next((i for i in _plan(db, scope, cli, s) if i["key"] == key), None)
    if item is None:
        raise TestEmissionError("Certidão não encontrada para este cliente.", 404)
    if not item["ligada"]:
        raise TestEmissionError("Esta consulta está desligada no servidor.", 503)
    if item["falta"]:
        raise TestEmissionError(item["falta"], 422)
    url, fields, fname = _request(db, scope, cli, key)

    org = _org(scope)
    cost = int(item["custo"])
    ref = f"teste:{key}:{cli.id}"
    service = f"teste_{item['kind']}"
    try:
        sisgeo_credits.consume_credits(db, org, cost, service=service, reference_id=ref, description=f"Teste de emissão: {item['nome']}", actor_email=requested_by)
    except sisgeo_credits.InsufficientCreditsError as exc:
        raise TestEmissionError("Faltam créditos para este teste.", 402) from exc

    def refund(why: str) -> None:
        sisgeo_credits.refund_credits(db, org, cost, service=service, reference_id=ref, description=f"Estorno do teste ({why})", actor_email=requested_by)

    token = (getattr(s, "infosimples_api_token", None) or "").strip()
    timeout_s = max(15, min(600, int(getattr(s, "infosimples_caf_timeout_s", 45) or 45)))
    own = client is None
    http = client or httpx.Client(timeout=httpx.Timeout(float(timeout_s) + 15.0, connect=10.0), headers={"User-Agent": "SiSFarm-SiSGeo/1.0"})
    pdf: bytes | None = None
    charged = cost
    try:
        resp = http.post(url, data={"token": token, "timeout": str(timeout_s), **fields})
        if resp.status_code in (401, 402, 403):
            refund(f"HTTP {resp.status_code}")
            raise TestEmissionError("A InfoSimples recusou a credencial ou está sem saldo. Avise o suporte.", 503)
        resp.raise_for_status()
        body = resp.json()
        code = int(body.get("code") or 0)
        header = body.get("header") or {}
        if code not in (200, 612) and not header.get("billable"):
            refund(f"código {code} não cobrado")
            charged = 0
        first = body["data"][0] if isinstance(body.get("data"), list) and body["data"] and isinstance(body["data"][0], dict) else {}
        receipts = list(body.get("site_receipts") or [])
        if first.get("site_receipt") and first.get("site_receipt") not in receipts:
            receipts.append(first.get("site_receipt"))
        if receipts and code == 200:
            pdf = ccir_lookup._ccir_from(http, receipts[:4])[0] if item["kind"] == "ccir" else next(
                (b for b in (ccir_lookup._download(http, u) for u in receipts[:4]) if b), None)
        message = {200: "Recebido" if pdf else "Respondeu, mas sem PDF", 612: "Nada encontrado na origem"}.get(code) or (
            str(body.get("code_message") or "") or f"A origem respondeu com erro (código {code})")
    except TestEmissionError:
        raise
    except Exception as exc:
        logger.warning("Teste de emissão %s falhou: %s", key, type(exc).__name__)
        refund(type(exc).__name__)
        raise TestEmissionError("A consulta não respondeu. Seu crédito foi devolvido; tente de novo.", 502) from exc
    finally:
        if own:
            http.close()

    row = InfosimplesTestDoc(organization_id=org, client_id=cli.id, key=key, code=code, message=message[:400], pdf_bytes=pdf,
                             file_name=fname if pdf else "", credits_charged=charged, price_brl=caf_lookup._parse_price(header),
                             requested_by=(requested_by or "")[:255])
    db.add(row)
    db.commit()
    db.refresh(row)
    return {"key": key, "resultado": _result(row), "credits_balance": sisgeo_credits.get_balance(db, org)}


def pdf_of(db: Session, scope: Any, doc_id: Any) -> tuple[bytes, str] | None:
    from app.services.area_records import _org, get_client

    org = _org(scope)
    q = db.query(InfosimplesTestDoc).options(undefer(InfosimplesTestDoc.pdf_bytes)).filter(InfosimplesTestDoc.id == int(doc_id))
    row = q.filter(InfosimplesTestDoc.organization_id.is_(None) if org is None else InfosimplesTestDoc.organization_id == org).first()
    if row is None or not row.pdf_bytes or get_client(db, scope, row.client_id) is None:
        return None
    return row.pdf_bytes, row.file_name
