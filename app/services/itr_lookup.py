"""Certidão do ITR pelo SiSGeo (Receita Federal, imóvel rural pelo CIB), via InfoSimples (`receita-federal/nirf`).

Mesmo modelo do CCIR: créditos da carteira cobrados antes, devolvidos quando a InfoSimples não cobra; com o PDF
recebido, a certidão entra nos documentos do imóvel pelo mesmo caminho do PDF anexado à mão.
"""

from __future__ import annotations

import logging
import re
from typing import Any

import httpx

from app.core.config import get_settings
from app.services import caf_lookup, ccir_lookup, sisgeo_credits

logger = logging.getLogger(__name__)

INFOSIMPLES_ITR_URL = "https://api.infosimples.com/api/v2/consultas/receita-federal/nirf"


class ItrError(Exception):
    def __init__(self, message: str, *, status_code: int = 400):
        super().__init__(message)
        self.message = message
        self.status_code = status_code


def is_configured(settings: Any | None = None) -> bool:
    s = settings or get_settings()
    return bool(getattr(s, "infosimples_itr_enabled", False) and (getattr(s, "infosimples_api_token", None) or "").strip())


def credit_cost(settings: Any | None = None) -> int:
    s = settings or get_settings()
    return max(1, int(getattr(s, "infosimples_itr_credit_cost", 1) or 1))


def cib_of(raw: Any) -> str:
    """CIB: letras e números sem pontuação (o antigo NIRF tinha só 8 números; o CIB novo também tem letras)."""
    d = re.sub(r"[^0-9A-Z]", "", str(raw or "").upper())
    return d if 8 <= len(d) <= 14 else ""


def request_fields(prop: Any) -> dict[str, str]:
    return {"cib": cib_of(prop.itr_number)}


def emit(db: Any, scope: Any, property_id: Any, *, consent_confirmed: bool, requested_by: str,
         client: httpx.Client | None = None, settings: Any | None = None) -> dict[str, Any]:
    from app.services import area_records
    from app.services.area_records import _org, get_property

    s = settings or get_settings()
    if not consent_confirmed:
        raise ItrError("Marque que o proprietário autorizou a emissão.", status_code=422)
    if not is_configured(s):
        raise ItrError("A certidão do ITR pelo SiSGeo ainda não está ativada.", status_code=503)
    prop = get_property(db, scope, property_id)
    if prop is None:
        raise ItrError("Imóvel não encontrado.", status_code=404)
    cib = cib_of(prop.itr_number)
    if not cib:
        raise ItrError("Informe o CIB do imóvel no cadastro do imóvel.", status_code=422)

    org = _org(scope)
    cost = credit_cost(s)
    ref = f"itr:{prop.id}"
    try:
        balance = sisgeo_credits.consume_credits(db, org, cost, service="cnd_itr", reference_id=ref, description=f"Certidão do ITR (CIB {cib})",
                                                 actor_email=requested_by)
    except sisgeo_credits.InsufficientCreditsError as exc:
        raise ItrError("Faltam créditos para emitir por aqui. Pelo site da Receita a emissão é gratuita.", status_code=402) from exc

    def refund(why: str) -> int:
        return sisgeo_credits.refund_credits(db, org, cost, service="cnd_itr", reference_id=ref, description=f"Estorno automático ITR ({why})",
                                             actor_email=requested_by)

    token = (getattr(s, "infosimples_api_token", None) or "").strip()
    timeout_s = max(15, min(600, int(getattr(s, "infosimples_caf_timeout_s", 45) or 45)))
    own = client is None
    http = client or httpx.Client(timeout=httpx.Timeout(float(timeout_s) + 15.0, connect=10.0), headers={"User-Agent": "SiSFarm-SiSGeo/1.0"})
    try:
        resp = http.post(INFOSIMPLES_ITR_URL, data={"token": token, "timeout": str(timeout_s), "cib": cib})
        if resp.status_code in (401, 402, 403):
            refund(f"HTTP {resp.status_code}")
            raise ItrError("A certidão do ITR pelo SiSGeo está sem saldo ou sem credencial no provedor. Avise o suporte.", status_code=503)
        resp.raise_for_status()
        body = resp.json()
        code = int(body.get("code") or 0)
        if code != 200:
            if not (body.get("header") or {}).get("billable"):
                refund(f"código {code} não cobrado")
            err = ccir_lookup._error(code, str(body.get("code_message") or ""))
            msg = err.message.replace("INCRA", "Receita Federal").replace("o código do imóvel, o município e o CPF ou CNPJ do proprietário", "o CIB do imóvel")
            raise ItrError(msg, status_code=err.status_code)
        first = body["data"][0] if isinstance(body.get("data"), list) and body["data"] and isinstance(body["data"][0], dict) else {}
        receipts = list(body.get("site_receipts") or [])
        pdf = next((b for b in (ccir_lookup._download(http, u) for u in receipts[:4]) if b), None)
    except ItrError:
        raise
    except Exception as exc:
        logger.warning("Certidão do ITR falhou: %s", type(exc).__name__)
        refund(type(exc).__name__)
        raise ItrError("Não foi possível emitir a certidão do ITR agora. Seu crédito foi devolvido.", status_code=502) from exc
    finally:
        if own:
            http.close()

    out: dict[str, Any] = {"negativa": first.get("negativa"), "validade": str(first.get("validade_data") or ""), "credits_charged": cost,
                           "price_brl": caf_lookup._parse_price(body.get("header") or {}), "credits_balance": balance}
    if pdf:
        out["cnd_itr_doc"] = area_records.save_property_cnd_itr_pdf(db, scope, prop.id, pdf_bytes=pdf, filename=f"cnd_itr_{cib}.pdf", user_email=requested_by)
    return out
