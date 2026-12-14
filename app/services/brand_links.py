"""Link da marca a ferro: a pessoa do SiSGeo manda (ou mostra o QR Code) e o cliente desenha no telefone, sem login.

O endereço é `/marca/<id>-<assinatura>`; a assinatura sai da chave do servidor, então não dá para adivinhar nem precisa ser
guardada. Quem tem o link só consegue mandar um desenho: ele fica esperando e só vira a marca quando alguém confere e salva."""

from __future__ import annotations

import base64
import hashlib
import hmac
import io
import re
import secrets
from datetime import timedelta
from typing import Any

from sqlalchemy.orm import Session, undefer

from app.core.config import get_settings
from app.models.area_livestock import AreaLivestockBrandLink, AreaLivestockSheet
from app.models.area_record import AreaClient
from app.services.area_records import AreaRecordError

DAYS = 7
MAX_BYTES = 2 * 1024 * 1024
MAX_PIXELS = 4_000_000


def _sign(link: AreaLivestockBrandLink) -> str:
    digest = hmac.new(get_settings().secret_key.encode(), f"marca-a-ferro:{link.id}:{link.nonce}".encode(), hashlib.sha256).digest()
    return base64.urlsafe_b64encode(digest)[:24].decode()


def path(link: AreaLivestockBrandLink) -> str:
    return f"/marca/{link.id}-{_sign(link)}"


def _links(db: Session, scope: Any, client: AreaClient):
    from app.services.area_livestock import _rows

    return _rows(db, scope, AreaLivestockBrandLink, client)


def open_link(db: Session, scope: Any, client_id: Any, user_email: str) -> AreaLivestockBrandLink:
    """O link que ainda vale por pelo menos um dia, ou um novo. Assim o QR Code e o link enviado são sempre o mesmo."""
    from app.services.area_livestock import _client, _org, today

    client = _client(db, scope, client_id)
    now = today()
    link = _links(db, scope, client).filter(
        AreaLivestockBrandLink.closed_at.is_(None), AreaLivestockBrandLink.received_at.is_(None), AreaLivestockBrandLink.expires_at > now + timedelta(days=1),
    ).order_by(AreaLivestockBrandLink.id.desc()).first()
    if link is None:
        link = AreaLivestockBrandLink(organization_id=_org(scope), client_id=client.id, nonce=secrets.token_hex(12), expires_at=now + timedelta(days=DAYS), created_by=client.created_by or user_email)
        db.add(link)
        db.flush()
    return link


def _version(link: AreaLivestockBrandLink) -> int:
    return int(link.received_at.timestamp() * 1000)


def waiting(db: Session, scope: Any, client: AreaClient) -> dict | None:
    """Desenho que chegou e ainda não foi conferido."""
    link = _links(db, scope, client).filter(AreaLivestockBrandLink.received_at.isnot(None), AreaLivestockBrandLink.closed_at.is_(None)).order_by(AreaLivestockBrandLink.received_at.desc()).first()
    return {"id": link.id, "at": link.received_at.strftime("%d/%m/%Y às %H:%M"), "version": _version(link)} if link else None


def _received(db: Session, scope: Any, client: AreaClient, link_id: Any) -> AreaLivestockBrandLink:
    link = _links(db, scope, client).options(undefer(AreaLivestockBrandLink.image)).filter(
        AreaLivestockBrandLink.id == int(link_id), AreaLivestockBrandLink.closed_at.is_(None)).first() if re.fullmatch(r"[0-9]{1,9}", str(link_id)) else None
    if link is None or not link.image:
        raise AreaRecordError("Esse desenho não está mais esperando. Atualize a página.")
    return link


def received_image(db: Session, scope: Any, client_id: Any, link_id: Any) -> bytes:
    from app.services.area_livestock import _client

    return _received(db, scope, _client(db, scope, client_id), link_id).image


def use(db: Session, scope: Any, client: AreaClient, link_id: Any, version: Any) -> bytes:
    """O desenho conferido vira a marca. O link se fecha."""
    from app.services.area_livestock import today

    link = _received(db, scope, client, link_id)
    if str(version) != str(_version(link)):  # o cliente reenviou enquanto alguém conferia o anterior
        raise AreaRecordError("O cliente enviou outro desenho agora há pouco. Feche esta janela e atualize a página para conferir o novo.")
    png = link.image
    # fecha também outro desenho que tenha chegado por um link anterior: ele já foi trocado por este
    for other in _links(db, scope, client).filter(AreaLivestockBrandLink.received_at.isnot(None), AreaLivestockBrandLink.closed_at.is_(None)):
        other.image, other.closed_at = None, today()
    return png


def discard(db: Session, scope: Any, client_id: Any, link_id: Any) -> None:
    """Pede outro: o desenho sai e o mesmo link volta a aceitar, com o prazo renovado."""
    from app.services.area_livestock import _client, today

    link = _received(db, scope, _client(db, scope, client_id), link_id)
    link.image, link.received_at, link.expires_at = None, None, today() + timedelta(days=DAYS)
    db.flush()


# --------------------------------------------------------------------------- lado do cliente, sem login

def find(db: Session, code: str) -> AreaLivestockBrandLink | None:
    found = re.fullmatch(r"([0-9]{1,9})-([A-Za-z0-9_-]{24})", code or "")
    link = db.get(AreaLivestockBrandLink, int(found[1])) if found else None
    return link if link and hmac.compare_digest(_sign(link), found[2]) else None


def state(link: AreaLivestockBrandLink | None) -> str:
    from app.services.area_livestock import today

    if link is None:
        return "invalido"
    if link.closed_at:
        return "usado"
    return "vencido" if link.expires_at < today() else "aberto"


def invitation(db: Session, link: AreaLivestockBrandLink) -> dict:
    """Só o necessário para a pessoa saber que o link é dela: primeiro nome e a empresa que pediu."""
    client = db.get(AreaClient, link.client_id)
    sheet = db.query(AreaLivestockSheet).filter(AreaLivestockSheet.client_id == link.client_id).first()
    return {"name": ((client.name if client else "").split() or [""])[0], "company": (sheet.company if sheet else "") or "", "sent": bool(link.received_at)}


def receive(db: Session, link: AreaLivestockBrandLink, raw: bytes) -> None:
    from PIL import Image

    from app.services.area_livestock import _brand_png, today

    if state(link) != "aberto":
        raise AreaRecordError("Este link não aceita mais desenhos. Peça um novo a quem enviou.")
    if not raw or len(raw) > MAX_BYTES:
        raise AreaRecordError("Não consegui receber o desenho. Tente de novo.")
    try:
        with Image.open(io.BytesIO(raw)) as image:
            good = image.format == "PNG" and image.width * image.height <= MAX_PIXELS
    except Exception:
        good = False
    if not good:
        raise AreaRecordError("Não consegui receber o desenho. Tente de novo.")
    png = _brand_png(raw)
    if Image.open(io.BytesIO(png)).convert("L").getextrema()[0] > 128:
        raise AreaRecordError("O desenho está vazio. Desenhe a marca antes de enviar.")
    link.image, link.received_at = png, today()
    db.flush()
