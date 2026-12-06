"""Links rastreáveis: sisfarm.com.br/l/<slug> leva ao destino, conta o clique e guarda a origem para o cadastro."""

from __future__ import annotations

import io
import secrets
from urllib.parse import urlencode

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.marketing import MarketingLead, MarketingLink, MarketingLinkClick
from app.services.marketing import leads as lead_svc
from app.services.marketing.common import DESTINATIONS, LINK_SOURCES, SOURCES, now, slugify

COOKIE = "sf_mk"
COOKIE_DAYS = 30
RESERVED = {"admin", "api", "login", "cadastro", "static"}


def create(db: Session, *, destination: str, source: str, campaign: str = "", slug: str | None = None,
           created_by: str | None = None) -> MarketingLink:
    if destination not in DESTINATIONS:
        raise ValueError("Escolha para onde o link leva.")
    if source not in LINK_SOURCES:
        raise ValueError("Escolha onde o link vai aparecer.")
    campaign = " ".join((campaign or "").split())[:120]
    wanted = slugify(slug or "") or slugify(f"{source}-{campaign or destination}")
    if wanted in RESERVED or len(wanted) < 3:
        wanted = f"{source}-{destination}"
    final = wanted
    while db.scalar(select(MarketingLink.id).where(MarketingLink.slug == final)):
        if slug:
            raise ValueError("Já existe um link com esse nome. Escolha outro.")
        final = f"{wanted}-{secrets.token_hex(2)}"
    link = MarketingLink(slug=final, destination=destination, source=source, campaign=campaign,
                         created_by_email=created_by, created_at=now())
    db.add(link)
    db.flush()
    return link


def target_url(link: MarketingLink) -> str:
    path = DESTINATIONS.get(link.destination, DESTINATIONS["inicio"])[1]
    anchor = ""
    if "#" in path:
        path, anchor = path.split("#", 1)
        anchor = "#" + anchor
    query = urlencode({"utm_source": link.source, "utm_medium": "sisfarm-link",
                       "utm_campaign": link.campaign or link.slug})
    return f"{path}?{query}{anchor}"


def register_click(db: Session, link: MarketingLink, lead: MarketingLead | None = None) -> None:
    link.clicks = (link.clicks or 0) + 1
    db.add(MarketingLinkClick(link_id=link.id, lead_id=lead.id if lead else None, created_at=now()))
    if lead is not None:
        lead_svc.record(db, lead, "link", f"Clicou no link /l/{link.slug}", link.campaign or None)


def from_cookie(db: Session, value: str | None) -> MarketingLink | None:
    slug = (value or "").strip()[:60]
    if not slug:
        return None
    return db.scalar(select(MarketingLink).where(MarketingLink.slug == slug))


def source_label(source: str) -> str:
    return SOURCES.get(source, source)


def qr_svg(url: str) -> str:
    """QR Code em SVG (para mostrar e baixar)."""
    import segno

    buffer = io.BytesIO()
    segno.make(url, error="m").save(buffer, kind="svg", scale=6, border=2, dark="#16201A", light="#FFFFFF",
                                    xmldecl=False, svgns=True)
    return buffer.getvalue().decode()
