"""Pedido de exclusão de conta (LGPD e Google Play), feito pelo próprio usuário.

Regras:
- só o próprio usuário, logado, pede a exclusão da sua conta; um pedido pendente por vez;
- a equipe SiSFarm recebe o aviso e conclui em até ``DEADLINE_DAYS`` dias;
- o usuário recebe a confirmação por e-mail, com o que é excluído e o que a lei obriga a guardar.
"""

from __future__ import annotations

from sqlalchemy.orm import Session

from app.models import AccountDeletionRequest, User

DEADLINE_DAYS = 15
MAX_REASON = 500


def pending_request(db: Session, user: User) -> AccountDeletionRequest | None:
    return (
        db.query(AccountDeletionRequest)
        .filter(AccountDeletionRequest.user_id == user.id, AccountDeletionRequest.status == "pendente")
        .order_by(AccountDeletionRequest.id.desc())
        .first()
    )


def request_deletion(db: Session, user: User, reason: str = "") -> tuple[AccountDeletionRequest, bool]:
    """Registra o pedido (ou devolve o pendente). Quem chama faz o commit. Devolve (pedido, criado agora)."""
    existing = pending_request(db, user)
    if existing:
        return existing, False
    organization = user.organization
    item = AccountDeletionRequest(
        user_id=user.id,
        organization_id=user.organization_id,
        user_name=(user.name or "")[:255],
        user_email=user.email,
        organization_name=((organization.name if organization else "") or "")[:255],
        reason=(reason or "").strip()[:MAX_REASON],
        status="pendente",
    )
    db.add(item)
    db.flush()
    return item, True


def team_email(item: AccountDeletionRequest) -> tuple[str, str]:
    subject = f"Pedido de exclusão de conta: {item.user_email}"
    body = (
        f"{item.user_name or item.user_email} pediu a exclusão da conta no SiSFarm.\n\n"
        f"E-mail: {item.user_email}\n"
        f"Conta (organização): {item.organization_name or '—'}\n"
        f"Pedido nº {item.id}\n"
        f"Motivo informado: {item.reason or 'não informado'}\n\n"
        f"Prazo para concluir: {DEADLINE_DAYS} dias. Confirme a identidade antes de excluir e guarde só o que a lei exige."
    )
    return subject, body


def user_email(item: AccountDeletionRequest) -> tuple[str, str]:
    subject = "Recebemos seu pedido de exclusão de conta"
    body = (
        f"Olá, {item.user_name or item.user_email}.\n\n"
        f"Recebemos o pedido de exclusão da sua conta no SiSFarm (pedido nº {item.id}). "
        f"Ele será concluído em até {DEADLINE_DAYS} dias, e avisaremos por este e-mail.\n\n"
        "Serão excluídos seus dados pessoais e de acesso, os aparelhos conectados ao aplicativo e, se você for o "
        "responsável pela conta da fazenda, os registros dela. Documentos fiscais e registros de acesso ficam guardados "
        "pelo prazo que a lei exige e depois são apagados.\n\n"
        "Se você não fez este pedido, responda a este e-mail para cancelá-lo."
    )
    return subject, body
