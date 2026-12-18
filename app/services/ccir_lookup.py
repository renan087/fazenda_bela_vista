"""Emissão do CCIR (SNCR/INCRA) pelo SiSGeo, via Infosimples (`POST /api/v2/consultas/sncr/ccir`).

Mesma mecânica da certidão do IBAMA e da CND: créditos pré-pagos da carteira da ASTEC (`sisgeo_credits`), reserva antes
da chamada paga, estorno automático quando a Infosimples não cobra, autorização do titular obrigatória e os arquivos
baixados na hora (os links da Infosimples valem só 7 dias).

Com a taxa de serviços cadastrais paga ("*** QUITADO ***"), o PDF do CCIR entra nos documentos do imóvel pelo mesmo
caminho do PDF anexado à mão. Com a taxa em aberto, fica guardado o boleto para pagar (a consulta não traz PIX) e, depois
de pago, basta emitir de novo.
"""

from __future__ import annotations

import logging
import re
import threading
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlsplit

import httpx
from sqlalchemy.orm import Session, undefer

from app.core.config import get_settings
from app.models.ccir_emission import CcirEmission
from app.services import caf_lookup, sisgeo_credits
from app.services.document_reader import read_document

logger = logging.getLogger(__name__)

INFOSIMPLES_CCIR_URL = "https://api.infosimples.com/api/v2/consultas/sncr/ccir"
INFOSIMPLES_CCIR_SERVICE = "sncr/ccir"
_LOCKS: dict[tuple[int, int], threading.Lock] = {}
_GUARD = threading.Lock()


class CcirError(Exception):
    def __init__(self, message: str, *, status_code: int = 400, code: int | None = None, retryable: bool = False):
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.code = code
        self.retryable = retryable


def is_configured(settings: Any | None = None) -> bool:
    s = settings or get_settings()
    return bool(getattr(s, "infosimples_ccir_enabled", False) and (getattr(s, "infosimples_api_token", None) or "").strip())


def credit_cost(settings: Any | None = None) -> int:
    s = settings or get_settings()
    return max(1, int(getattr(s, "infosimples_ccir_credit_cost", 1) or 1))


def format_codigo(raw: Any) -> str:
    """Código do imóvel no SNCR com a pontuação do site: 111.111.111.111-1."""
    d = re.sub(r"\D", "", str(raw or ""))
    if len(d) != 13:
        return ""
    return f"{d[0:3]}.{d[3:6]}.{d[6:9]}.{d[9:12]}-{d[12]}"


def municipio_uf(location: str) -> tuple[str, str]:
    """"Carinhanha, BA" → ("CARINHANHA", "BA"), como o SNCR lista os municípios."""
    from app.services.area_report import split_location

    city, uf = split_location(location or "")
    city = re.sub(r"\s+", " ", city).strip().upper()
    return city, (uf or "").upper()[:2]


def is_paid(taxa: dict[str, Any]) -> bool:
    total = str((taxa or {}).get("valor_total") or "")
    if "QUITADO" in total.upper():
        return True
    try:
        num = float((taxa or {}).get("normalizado_valor_total"))
    except (TypeError, ValueError):
        return False
    return num <= 0.0 and bool(total)


def _num(value: Any) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def _lock(org_id: int | None, prop_id: int) -> threading.Lock:
    key = (int(org_id or 0), int(prop_id))
    with _GUARD:
        return _LOCKS.setdefault(key, threading.Lock())


def _download(http: httpx.Client, url: Any) -> bytes | None:
    """Baixa um PDF da Infosimples (só https e só PDF de verdade)."""
    url = str(url or "").strip()
    parsed = urlsplit(url)
    host = (parsed.hostname or "").lower()
    if parsed.scheme != "https" or not host or host in ("localhost", "127.0.0.1", "0.0.0.0", "::1"):
        return None
    try:
        resp = http.get(url, timeout=20.0, follow_redirects=True)
        resp.raise_for_status()
        content = resp.content
        if not content or len(content) > caf_lookup.MAX_RECEIPT_BYTES or not content.lstrip().startswith(b"%PDF"):
            return None
        return content
    except Exception as exc:
        logger.warning("Não foi possível baixar o arquivo do CCIR: %s", type(exc).__name__)
        return None


def _pdf_text(pdf: bytes) -> str:
    try:
        import pypdfium2

        doc = pypdfium2.PdfDocument(pdf)
        try:
            return "\n".join(doc[i].get_textpage().get_text_range() for i in range(min(len(doc), 3)))
        finally:
            doc.close()
    except Exception:
        return ""


def _ccir_from(http: httpx.Client, urls: list) -> tuple[bytes | None, str]:
    """Entre os arquivos devolvidos, o que é o certificado do CCIR (tem "CERTIFICADO DE CADASTRO DE IMÓVEL RURAL")."""
    first: tuple[bytes | None, str] = (None, "")
    for url in urls:
        pdf = _download(http, url)
        if not pdf:
            continue
        txt = _pdf_text(pdf)
        if re.search(r"CERTIFICADO\s+DE\s+CADASTRO\s+DE\s+IM[OÓ]VEL\s+RURAL", txt.upper()):
            return pdf, txt
        if first[0] is None:
            first = (pdf, txt)
    return first


def _error(code: int, message: str) -> CcirError:
    if code in (601, 602, 603):
        return CcirError("A emissão do CCIR pelo SiSGeo está sem credencial válida. Avise o suporte.", status_code=503, code=code)
    if code == 605:
        return CcirError("O site do INCRA demorou para responder. Essa tentativa não foi cobrada; tente de novo em instantes.", status_code=504, code=code, retryable=True)
    if code in (606, 607, 608, 619):
        return CcirError("O INCRA não aceitou os dados do imóvel. Confira o código do imóvel, o município e o CPF ou CNPJ do proprietário.", status_code=422, code=code)
    if code in (611, 612, 620):
        return CcirError("O INCRA não achou CCIR para este imóvel com esses dados. Confira o código do imóvel e o proprietário.", status_code=422, code=code)
    if code == 622:
        return CcirError("Muitas emissões seguidas para este imóvel. Espere alguns minutos.", status_code=429, code=code, retryable=True)
    if code in (609, 610, 613, 614, 615, 617, 618, 621):
        return CcirError("O site do INCRA está fora do ar ou instável agora. Tente de novo em alguns minutos.", status_code=503, code=code, retryable=True)
    return CcirError(message or "Não foi possível emitir o CCIR agora. Tente de novo mais tarde.", status_code=502, code=code)


def emission_dict(row: CcirEmission | None, *, balance: int | None = None, doc: dict | None = None) -> dict[str, Any] | None:
    if row is None:
        return None
    out = {
        "codigo_imovel": row.codigo_imovel, "pago": bool(row.pago), "numero_ccir": row.numero_ccir, "situacao_ccir": row.situacao_ccir, "valor_total": row.valor_total,
        "valor_total_num": row.valor_total_num, "vencimento": row.vencimento, "has_boleto": bool(row.has_boleto), "has_ccir": bool(row.has_ccir),
        "consulted_at": row.consulted_at.strftime("%d/%m/%Y %H:%M") if row.consulted_at else "", "credits_charged": int(row.credits_charged or 0),
        "codigo_lido": str((row.payload or {}).get("codigo_lido") or ""),
    }
    if balance is not None:
        out["credits_balance"] = balance
    if doc is not None:
        out["ccir_doc"] = doc
    return out


def emissions_map(db: Session, org_id: int | None, property_ids: list[int]) -> dict[int, dict[str, Any]]:
    if not property_ids:
        return {}
    q = db.query(CcirEmission).filter(CcirEmission.property_id.in_(property_ids))
    q = q.filter(CcirEmission.organization_id.is_(None) if org_id is None else CcirEmission.organization_id == org_id)
    return {r.property_id: emission_dict(r) for r in q.all()}


def _row(db: Session, org_id: int | None, prop_id: int, *, files: bool = False) -> CcirEmission | None:
    q = db.query(CcirEmission)
    if files:
        q = q.options(undefer(CcirEmission.boleto_bytes), undefer(CcirEmission.ccir_bytes))
    q = q.filter(CcirEmission.property_id == prop_id)
    q = q.filter(CcirEmission.organization_id.is_(None) if org_id is None else CcirEmission.organization_id == org_id)
    return q.first()


def boleto_pdf(db: Session, scope: Any, property_id: Any) -> tuple[bytes, str] | None:
    from app.services.area_records import _org, get_property

    prop = get_property(db, scope, property_id)
    if prop is None:
        return None
    row = _row(db, _org(scope), prop.id, files=True)
    if row is None or not row.boleto_bytes:
        return None
    slug = re.sub(r"\D", "", row.codigo_imovel) or str(prop.id)
    return row.boleto_bytes, f"boleto_ccir_{slug}.pdf"


def received_pdf(db: Session, scope: Any, property_id: Any) -> tuple[bytes, str] | None:
    """O CCIR que o INCRA devolveu na última emissão (cobrada), mesmo quando não entrou nos documentos do imóvel."""
    from app.services.area_records import _org, get_property

    prop = get_property(db, scope, property_id)
    if prop is None:
        return None
    row = _row(db, _org(scope), prop.id, files=True)
    if row is None or not row.ccir_bytes:
        return None
    slug = re.sub(r"\D", "", row.codigo_imovel) or str(prop.id)
    return row.ccir_bytes, f"ccir_recebido_{slug}.pdf"


def _titular(db: Session, scope: Any, prop: Any) -> str:
    """CPF ou CNPJ do primeiro proprietário do imóvel (ou do cliente do imóvel)."""
    from app.services.area_cessions import owners

    for o in owners(db, scope, prop):
        d = re.sub(r"\D", "", o.get("document_label") or "")
        if len(d) in (11, 14):
            return d
    return ""


def emit(
    db: Session,
    scope: Any,
    property_id: Any,
    *,
    consent_confirmed: bool,
    requested_by: str,
    client: httpx.Client | None = None,
    settings: Any | None = None,
) -> dict[str, Any]:
    """Emite o CCIR do imóvel. Taxa paga: o PDF vai para os documentos. Taxa em aberto: guarda o boleto."""
    from app.services import area_records
    from app.services.area_records import _org, get_property

    s = settings or get_settings()
    if not consent_confirmed:
        raise CcirError("Marque que o proprietário autorizou a emissão.", status_code=422)
    if not is_configured(s):
        raise CcirError("A emissão do CCIR pelo SiSGeo ainda não está ativada.", status_code=503)
    prop = get_property(db, scope, property_id)
    if prop is None:
        raise CcirError("Imóvel não encontrado.", status_code=404)
    codigo = format_codigo(prop.ccir_number)
    if not codigo:
        raise CcirError("Informe o código do imóvel no INCRA (13 números) no cadastro do imóvel.", status_code=422)
    city, uf = municipio_uf(prop.location or "")
    if not city or len(uf) != 2:
        raise CcirError("Informe o município e a UF do imóvel no cadastro (ex.: Carinhanha, BA).", status_code=422)
    doc = _titular(db, scope, prop)
    if not doc:
        raise CcirError("Cadastre o CPF ou CNPJ do proprietário do imóvel.", status_code=422)

    org = _org(scope)
    cost = credit_cost(s)
    ref = f"ccir:{prop.id}"
    with _lock(org, prop.id):
        try:
            balance = sisgeo_credits.consume_credits(db, org, cost, service="ccir", reference_id=ref, description=f"Emissão do CCIR ({codigo})",
                                                     actor_email=requested_by)
        except sisgeo_credits.InsufficientCreditsError as exc:
            raise CcirError("Faltam créditos para emitir o CCIR por aqui. Pelo site do INCRA a emissão é gratuita.", status_code=402) from exc

        def refund(why: str) -> None:
            sisgeo_credits.refund_credits(db, org, cost, service="ccir", reference_id=ref, description=f"Estorno automático CCIR ({why})", actor_email=requested_by)

        token = (getattr(s, "infosimples_api_token", None) or "").strip()
        timeout_s = max(15, min(600, int(getattr(s, "infosimples_caf_timeout_s", 45) or 45)))
        own = client is None
        http = client or httpx.Client(timeout=httpx.Timeout(float(timeout_s) + 15.0, connect=10.0), headers={"User-Agent": "SiSFarm-SiSGeo/1.0"})
        try:
            form = {"token": token, "timeout": str(timeout_s), "codigo_imovel": codigo, "uf_sede": uf, "municipio_sede": city,
                    ("cpf_titular" if len(doc) == 11 else "cnpj_titular"): doc}
            resp = http.post(INFOSIMPLES_CCIR_URL, data=form)
            if resp.status_code in (401, 402, 403):
                refund(f"HTTP {resp.status_code}")
                raise CcirError("A emissão do CCIR pelo SiSGeo está sem saldo ou sem credencial no provedor. Avise o suporte.", status_code=503)
            resp.raise_for_status()
            body = resp.json()
            code = int(body.get("code") or 0)
            header = body.get("header") or {}
            if code != 200:
                if not header.get("billable"):
                    refund(f"código {code} não cobrado")
                raise _error(code, str(body.get("code_message") or ""))
            first = body["data"][0] if isinstance(body.get("data"), list) and body["data"] and isinstance(body["data"][0], dict) else {}
            receipts = list(body.get("site_receipts") or [])
            if first.get("site_receipt") and first.get("site_receipt") not in receipts:
                receipts.append(first.get("site_receipt"))
            ccir_pdf, ccir_txt = _ccir_from(http, receipts[:4])
            boleto = _download(http, first.get("boleto_pdf")) if first.get("boleto_pdf") else None
        except CcirError:
            raise
        except Exception as exc:
            logger.exception("Falha na emissão do CCIR")
            refund(type(exc).__name__)
            raise CcirError("Não foi possível emitir o CCIR agora. Seu crédito foi devolvido.", status_code=502, retryable=True) from exc
        finally:
            if own:
                http.close()

        ctrl = first.get("dados_controle") or {}
        taxa = first.get("taxa_servicos_cadastrais") or {}
        # O próprio certificado diz se a taxa foi paga ("*** QUITADO ***"); o JSON da consulta pode vir sem esse campo.
        pago = is_paid(taxa) or "QUITADO" in ccir_txt.upper()
        lido = re.sub(r"\D", "", (read_document(ccir_pdf, "ccir").number if ccir_pdf else "") or "")
        outro = bool(ccir_pdf and lido and lido != re.sub(r"\D", "", codigo))
        if outro:
            pago = False  # o INCRA devolveu o certificado de outro imóvel: fica só para baixar, não entra nos documentos
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        row = _row(db, org, prop.id)
        if row is None:
            row = CcirEmission(organization_id=org, property_id=prop.id)
            db.add(row)
        row.codigo_imovel = re.sub(r"\D", "", codigo)  # só os números; a pontuação é da tela
        row.numero_ccir = str(ctrl.get("numero_ccir") or "")[:40]
        row.situacao_ccir = str(first.get("situacao_ccir") or "")[:80]
        row.situacao_pagamento = str(first.get("siuacao_pagamento") or first.get("situacao_pagamento") or "")[:80]
        row.pago = pago
        row.valor_total = str(taxa.get("valor_total") or "")[:40]
        row.valor_total_num = _num(taxa.get("normalizado_valor_total"))
        row.vencimento = str(ctrl.get("data_vencimento") or "")[:20]
        row.data_geracao = str(ctrl.get("data_geracao_ccir") or "")[:20]
        row.numero_autenticidade = str(first.get("numero_autenticidade") or "")[:60]
        row.payload = {"taxa": {k: taxa.get(k) for k in ("taxa_servicos_cadastrais", "debitos_anteriores", "multa", "juros", "valor_cobrado", "valor_total")},
                       "situacao_pagamento": row.situacao_pagamento, "codigo_lido": format_codigo(lido) if outro else ""}
        row.ccir_bytes, row.has_ccir = ccir_pdf, bool(ccir_pdf)
        row.boleto_bytes, row.has_boleto = (boleto, bool(boleto)) if not pago else (None, False)
        row.credits_charged = cost
        row.price_brl = caf_lookup._parse_price(header)
        row.consent_confirmed = True
        row.requested_by = (requested_by or "")[:255]
        row.consulted_at = now
        db.flush()

        saved = None
        if pago and ccir_pdf and not outro:
            # mesmo caminho do PDF anexado à mão: vai para os documentos do imóvel e passa pela leitura
            saved = area_records.save_property_ccir_pdf(db, scope, prop.id, pdf_bytes=ccir_pdf, filename=f"ccir_{re.sub(r'[^0-9]', '', codigo)}.pdf",
                                                        user_email=requested_by)
        db.commit()
        db.refresh(row)
        return emission_dict(row, balance=balance, doc=saved)

