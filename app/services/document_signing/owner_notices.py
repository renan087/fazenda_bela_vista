"""Avisos para quem criou o documento: cada assinatura recebida e a conclusão.

O criador escolhe no envio se quer o aviso na central de notificações do SiSFarm,
por e-mail ou pelos dois. Os avisos da central são montados a partir das evidências
de assinatura e aparecem só para o criador do documento.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

from sqlalchemy import select

from app.models import User
from app.models.signed_document import SigningDocument, SigningEvidence

logger = logging.getLogger("uvicorn.error.signing_owner_notices")

INBOX_WINDOW_DAYS = 30
INBOX_LIMIT = 40


def _doc_title(doc: SigningDocument) -> str:
    return (doc.title or doc.filename or "Documento").strip()


def _doc_href(doc: SigningDocument) -> str:
    return f"/assinatura-digital/documentos/{doc.id}?aba=detalhes"


def _pending(db, doc: SigningDocument) -> int:
    from app.services.document_signing.electronic import _pending_signer_count

    return _pending_signer_count(db, doc)


def _remaining_text(pending: int) -> str:
    if pending <= 0:
        return "Todas as assinaturas foram concluídas."
    return "Falta 1 assinatura." if pending == 1 else f"Faltam {pending} assinaturas."


def owner_inbox_notifications(db, user: User, farm_id: int) -> list[dict]:
    """Avisos da central de notificações, só dos documentos criados por este usuário."""
    if not user or not farm_id:
        return []
    since = datetime.now(timezone.utc) - timedelta(days=INBOX_WINDOW_DAYS)
    rows = db.execute(
        select(SigningEvidence, SigningDocument)
        .join(SigningDocument, SigningDocument.id == SigningEvidence.document_id)
        .where(
            SigningDocument.owner_id == user.id,
            SigningDocument.farm_id == farm_id,
            SigningDocument.organization_id == user.organization_id,
            SigningDocument.notify_owner_app.is_(True),
            SigningEvidence.signed_at >= since,
        )
        .order_by(SigningEvidence.signed_at.desc())
        .limit(INBOX_LIMIT)
    ).all()
    items: list[dict] = []
    docs: dict[str, SigningDocument] = {}
    for evidence, doc in rows:
        docs[doc.id] = doc
        if evidence.user_id is not None and evidence.user_id == user.id:
            continue  # a própria assinatura do criador não vira aviso
        items.append({
            "title": f"{evidence.signer_name} assinou",
            "message": f"“{_doc_title(doc)}” recebeu uma nova assinatura.",
            "href": _doc_href(doc),
            "identity": f"signing-signed:{evidence.id}",
            "severity": "info",
            "completed": False,
        })
    for doc in docs.values():
        if _pending(db, doc) == 0:
            items.append({
                "title": "Documento assinado por todos",
                "message": f"“{_doc_title(doc)}” está concluído. O arquivo final já pode ser conferido e baixado.",
                "href": _doc_href(doc),
                "identity": f"signing-completed:{doc.id}",
                "severity": "info",
                "completed": True,
            })
    return items


def notify_owner_by_email(db, document_id: str, base_url: str) -> None:
    """Depois de uma assinatura confirmada: avisa o criador por e-mail, se ele pediu."""
    try:
        doc = db.get(SigningDocument, document_id)
        if doc is None or not doc.notify_owner_email or not doc.owner_id:
            return
        owner = db.get(User, doc.owner_id)
        if owner is None or not owner.email:
            return
        evidence = db.scalars(
            select(SigningEvidence)
            .filter_by(document_id=doc.id)
            .order_by(SigningEvidence.signed_at.desc(), SigningEvidence.revision_number.desc())
            .limit(1)
        ).first()
        if evidence is None:
            return
        pending = _pending(db, doc)
        signed_by_owner = evidence.user_id is not None and evidence.user_id == owner.id
        if signed_by_owner and pending > 0:
            return
        from app.services.email_service import (
            build_document_signing_owner_notice_email,
            dispatch_email,
            send_plain_email,
        )

        doc_url = f"{(base_url or '').rstrip('/')}{_doc_href(doc)}"
        subject, text_body, html_body = build_document_signing_owner_notice_email(
            owner_name=(owner.display_name or owner.name or "").strip() or "produtor",
            signer_name=evidence.signer_name,
            doc_title=_doc_title(doc),
            doc_url=doc_url,
            pending=pending,
            base_url=base_url,
        )
        dispatch_email(send_plain_email, owner.email, subject, text_body,
                       "aviso de assinatura ao criador", html_body=html_body)
    except Exception:
        logger.exception("Falha ao avisar o criador do documento %s por e-mail", document_id)
