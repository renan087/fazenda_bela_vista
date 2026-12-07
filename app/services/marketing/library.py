"""Biblioteca reutilizável do Marketing: Cartões de destaque e Banners/Imagens para e-mail."""

from __future__ import annotations

import io
import secrets
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models.marketing import MarketingBanner, MarketingCard, MarketingCtaPreset
from app.services.marketing.common import DESTINATIONS, now

CARD_TONES = ("brand", "warm", "info", "dark")
BANNER_KINDS = ("text", "image")
BANNER_THEMES = ("green", "soft", "coffee", "dark", "photo")
ALLOWED_IMAGE_MIMES = {"image/jpeg", "image/png", "image/webp"}
MAX_IMAGE_BYTES = 4 * 1024 * 1024  # 4 MB na entrada; redimensionamos para leveza no e-mail
MAX_IMAGE_WIDTH = 1200

DEFAULT_MOBILE = {"banner": "normal", "font": "normal", "cta": "full", "pad": "normal"}
MOBILE_OPTIONS = {
    "banner": ("normal", "compact", "hide"),
    "font": ("normal", "compact", "large"),
    "cta": ("full", "auto"),
    "pad": ("normal", "compact"),
}

DEFAULT_CARDS = (
    {
        "key": "teste_14_dias",
        "name": "Teste grátis 14 dias",
        "icon": "🌱",
        "eyebrow": "SEM COMPROMISSO",
        "title": "Teste grátis por 14 dias na {fazenda}",
        "body": "Cadastre a fazenda e **1 talhão** em menos de 5 minutos e já veja o custo por hectare aparecer.",
        "tone": "brand",
    },
    {
        "key": "dica_pezinho",
        "name": "Dica do Pezinho (IA)",
        "icon": "🤖",
        "eyebrow": "ASSISTENTE PEZINHO",
        "title": "Lance no campo falando ou digitando",
        "body": "Mande “comprei 20 sacos de ureia” ou “choveu 18 mm no talhão 3” — o Pezinho monta tudo para você **conferir antes de salvar**.",
        "tone": "brand",
    },
    {
        "key": "fechamento_safra",
        "name": "Fechamento de safra",
        "icon": "📊",
        "eyebrow": "CUSTO POR SACA",
        "title": "Chega de fechar safra em planilha",
        "body": "Cada colheita, adubação e venda atualiza **automaticamente** o estoque de sacas e o resultado da safra.",
        "tone": "warm",
    },
    {
        "key": "app_no_campo",
        "name": "App no campo",
        "icon": "📱",
        "eyebrow": "NO CELULAR",
        "title": "Funciona no computador e no celular",
        "body": "Acompanhe talhões, chuvas e colheita direto da lavoura em **{cidade}**, sem depender de papel.",
        "tone": "info",
    },
    {
        "key": "atendimento_humano",
        "name": "Atendimento humano",
        "icon": "🤝",
        "eyebrow": "EQUIPE SISFARM",
        "title": "Precisa de ajuda para começar?",
        "body": "Responda este e-mail ou chame no WhatsApp — nossa equipe ajuda você a configurar os primeiros talhões.",
        "tone": "dark",
    },
    {
        "key": "agenda_adubacao",
        "name": "Agenda de adubação",
        "icon": "🗓️",
        "eyebrow": "AGENDA POR TALHÃO",
        "title": "Cada aplicação no dia certo",
        "body": "O SiSFarm avisa a **próxima adubação** de cada talhão e baixa o produto do estoque quando você confirma.",
        "tone": "brand",
    },
    {
        "key": "cobranca_ajuda",
        "name": "Ajuda com a cobrança",
        "icon": "💳",
        "eyebrow": "PRECISA DE AJUDA?",
        "title": "Resolva em poucos minutos",
        "body": "Responda este e-mail ou chame no WhatsApp que a equipe do SiSFarm confere a cobrança com você.",
        "tone": "warm",
    },
    {
        "key": "nota_colheita",
        "name": "Nota da venda do café",
        "icon": "🧾",
        "eyebrow": "NOTA FISCAL",
        "title": "Vendeu o café? A nota sai daqui",
        "body": "Com a colheita lançada, você emite a **nota da venda** sem digitar tudo de novo.",
        "tone": "info",
    },
)

DEFAULT_BANNERS = (
    {
        "key": "cafezal",
        "name": "Painel + Cafezal",
        "kind": "text",
        "theme": "green",
        "eyebrow": "Gestão da lavoura ao financeiro",
        "title": "Tudo da sua fazenda de café na palma da mão",
        "icon": "",
        "right_label": "Custo / saca",
        "right_value": "Tempo real",
    },
    {
        "key": "pezinho",
        "name": "Pezinho (IA)",
        "kind": "text",
        "theme": "soft",
        "eyebrow": "Pezinho · Assistente SiSFarm",
        "title": "Lançamentos por voz ou mensagem, sempre com sua conferência",
        "icon": "🌱",
        "right_label": "",
        "right_value": "",
    },
    {
        "key": "colheita",
        "name": "Safra & Colheita",
        "kind": "text",
        "theme": "coffee",
        "eyebrow": "Safra de café",
        "title": "Colheita, lotes e vendas integrados por talhão",
        "icon": "☕",
        "right_label": "",
        "right_value": "",
    },
    {
        "key": "teste_comecou",
        "name": "Teste começou",
        "kind": "text",
        "theme": "green",
        "eyebrow": "Seu teste começou",
        "title": "Comece pelo talhão da {fazenda}",
        "icon": "",
        "right_label": "Teste grátis",
        "right_value": "14 dias",
    },
    {
        "key": "teste_fim",
        "name": "Fim do teste",
        "kind": "text",
        "theme": "dark",
        "eyebrow": "Último dia de teste",
        "title": "Continue com tudo o que você já lançou",
        "icon": "⏳",
        "right_label": "",
        "right_value": "",
    },
    {
        "key": "novidades",
        "name": "Novidades",
        "kind": "text",
        "theme": "dark",
        "eyebrow": "O que mudou no SiSFarm",
        "title": "Novidades para o dia a dia da fazenda de café",
        "icon": "✨",
        "right_label": "",
        "right_value": "",
    },
    {
        "key": "florada",
        "name": "Florada",
        "kind": "text",
        "theme": "soft",
        "eyebrow": "Calendário do café · Florada",
        "title": "Hora de planejar a adubação da {fazenda}",
        "icon": "🌼",
        "right_label": "",
        "right_value": "",
    },
    {
        "key": "fechamento",
        "name": "Fechamento da safra",
        "kind": "text",
        "theme": "coffee",
        "eyebrow": "Fechamento da safra",
        "title": "Quanto custou cada saca?",
        "icon": "",
        "right_label": "Custo / saca",
        "right_value": "Por talhão",
    },
)


DEFAULT_CTA_PRESETS = (
    {"key": "teste_gratis", "label": "Começar meu teste grátis", "destination": "teste"},
    {"key": "ver_como_funciona", "label": "Ver como funciona", "destination": "inicio"},
    {"key": "abrir_sisfarm", "label": "Abrir o SiSFarm agora", "destination": "entrar"},
    {"key": "ver_planos", "label": "Conhecer os planos", "destination": "planos"},
    {"key": "custo_safra", "label": "Ver o custo da safra", "destination": "entrar"},
    {"key": "conhecer_pezinho", "label": "Conhecer o Pezinho", "destination": "pezinho"},
)


def _clean_text(value, limit: int) -> str:
    return " ".join(str(value or "").split())[:limit]


def ensure_defaults(db: Session) -> None:
    """Semeia os cartões, banners e textos de botão iniciais se a biblioteca ainda estiver vazia."""
    if not db.scalar(select(func.count(MarketingCard.id))):
        for item in DEFAULT_CARDS:
            db.add(MarketingCard(**item, created_at=now(), updated_at=now()))
    if not db.scalar(select(func.count(MarketingBanner.id))):
        for item in DEFAULT_BANNERS:
            db.add(MarketingBanner(**item, created_at=now(), updated_at=now()))
    if not db.scalar(select(func.count(MarketingCtaPreset.id))):
        for item in DEFAULT_CTA_PRESETS:
            db.add(MarketingCtaPreset(**item, created_at=now(), updated_at=now()))
    db.flush()
    _seed_batch(db, MarketingCard, DEFAULT_CARDS, REGUAS_V2_CARDS)
    _seed_batch(db, MarketingBanner, DEFAULT_BANNERS, REGUAS_V2_BANNERS)
    db.flush()


# Peças que chegaram com o visual dos e-mails prontos das réguas. Entram uma vez numa Biblioteca que já existia:
# só quando nenhuma delas está lá (assim, apagar uma depois não a faz voltar).
REGUAS_V2_CARDS = ("agenda_adubacao", "cobranca_ajuda", "nota_colheita")
REGUAS_V2_BANNERS = ("teste_comecou", "teste_fim", "novidades", "florada", "fechamento")


def _seed_batch(db: Session, model, defaults: tuple, keys: tuple) -> None:
    if db.scalar(select(func.count(model.id)).where(model.key.in_(keys))):
        return
    for item in defaults:
        if item["key"] in keys:
            db.add(model(**item, created_at=now(), updated_at=now()))


# ---------------- Cartões de destaque ----------------

def list_cards(db: Session, include_archived: bool = False) -> list[MarketingCard]:
    ensure_defaults(db)
    stmt = select(MarketingCard).order_by(MarketingCard.id.desc())
    if not include_archived:
        stmt = stmt.where(MarketingCard.archived.is_(False))
    return list(db.scalars(stmt).all())


def serialize_card(card: MarketingCard) -> dict:
    return {
        "id": card.id,
        "key": card.key,
        "name": card.name,
        "icon": card.icon or "",
        "eyebrow": card.eyebrow or "",
        "title": card.title,
        "body": card.body,
        "tone": card.tone if card.tone in CARD_TONES else "brand",
    }


def save_card(db: Session, data: dict, *, by_email: str | None, card: MarketingCard | None = None) -> MarketingCard:
    name = _clean_text(data.get("name"), 80)
    if len(name) < 2:
        raise ValueError("Dê um nome interno para o cartão.")
    title = _clean_text(data.get("title"), 120)
    if len(title) < 3:
        raise ValueError("Escreva o título do cartão.")
    body = str(data.get("body") or "").strip()[:500]
    if len(body) < 6:
        raise ValueError("Escreva uma descrição curta para o cartão.")
    icon = _clean_text(data.get("icon"), 12)
    eyebrow = _clean_text(data.get("eyebrow"), 40)
    tone = data.get("tone") if data.get("tone") in CARD_TONES else "brand"
    if card is None:
        card = MarketingCard(created_by_email=by_email, created_at=now())
        db.add(card)
    card.name = name
    card.icon = icon
    card.eyebrow = eyebrow
    card.title = title
    card.body = body
    card.tone = tone
    card.updated_at = now()
    db.flush()
    return card


def delete_card(db: Session, card_id: int) -> None:
    card = db.get(MarketingCard, card_id)
    if card is None:
        raise ValueError("Cartão não encontrado.")
    db.delete(card)
    db.flush()


# ---------------- Banners e Imagens ----------------

def list_banners(db: Session, include_archived: bool = False) -> list[MarketingBanner]:
    ensure_defaults(db)
    stmt = select(MarketingBanner).order_by(MarketingBanner.id.desc())
    if not include_archived:
        stmt = stmt.where(MarketingBanner.archived.is_(False))
    return list(db.scalars(stmt).all())


def serialize_banner(banner: MarketingBanner, base_url: str = "") -> dict:
    base = (base_url or "").rstrip("/")
    image_url = f"{base}/m/img/{banner.image_token}" if banner.image_token else ""
    return {
        "id": banner.id,
        "key": banner.key,
        "name": banner.name,
        "kind": banner.kind if banner.kind in BANNER_KINDS else "text",
        "theme": banner.theme if banner.theme in BANNER_THEMES else "green",
        "eyebrow": banner.eyebrow or "",
        "title": banner.title or "",
        "icon": banner.icon or "",
        "right_label": banner.right_label or "",
        "right_value": banner.right_value or "",
        "image_token": banner.image_token or "",
        "image_url": image_url,
        "has_image": bool(banner.image_token and banner.image_data),
    }


def process_banner_image(raw: bytes, content_type: str | None) -> tuple[bytes, str]:
    """Valida e redimensiona a imagem para até 1200px de largura (leve para abrir em e-mails)."""
    mime = (content_type or "").split(";")[0].strip().lower()
    if mime not in ALLOWED_IMAGE_MIMES:
        raise ValueError("Envie uma imagem PNG, JPG ou WEBP.")
    if not raw or len(raw) > MAX_IMAGE_BYTES:
        raise ValueError("A imagem precisa ter no máximo 4 MB.")
    try:
        from PIL import Image, ImageOps

        with Image.open(io.BytesIO(raw)) as img:
            img = ImageOps.exif_transpose(img)
            if img.width > MAX_IMAGE_WIDTH:
                ratio = MAX_IMAGE_WIDTH / float(img.width)
                img = img.resize((MAX_IMAGE_WIDTH, max(1, int(img.height * ratio))), Image.Resampling.LANCZOS)
            out = io.BytesIO()
            if mime == "image/png" and img.mode in ("RGBA", "LA", "P"):
                img.save(out, format="PNG", optimize=True)
                return out.getvalue(), "image/png"
            if img.mode != "RGB":
                img = img.convert("RGB")
            img.save(out, format="JPEG", quality=84, optimize=True)
            return out.getvalue(), "image/jpeg"
    except ValueError:
        raise
    except Exception:
        raise ValueError("Não conseguimos ler essa imagem. Tente outro arquivo PNG ou JPG.") from None


def save_banner(
    db: Session,
    data: dict,
    *,
    by_email: str | None,
    banner: MarketingBanner | None = None,
    image_bytes: bytes | None = None,
    image_mime: str | None = None,
) -> MarketingBanner:
    name = _clean_text(data.get("name"), 80)
    if len(name) < 2:
        raise ValueError("Dê um nome interno para o banner.")
    kind = data.get("kind") if data.get("kind") in BANNER_KINDS else "text"
    theme = data.get("theme") if data.get("theme") in BANNER_THEMES else "green"
    eyebrow = _clean_text(data.get("eyebrow"), 60)
    title = _clean_text(data.get("title"), 140)
    icon = _clean_text(data.get("icon"), 12)
    right_label = _clean_text(data.get("right_label"), 30)
    right_value = _clean_text(data.get("right_value"), 30)

    processed: tuple[bytes, str] | None = None
    if image_bytes is not None:
        processed = process_banner_image(image_bytes, image_mime)

    has_existing_image = bool(banner is not None and banner.image_data)
    if kind == "image" and processed is None and not has_existing_image:
        raise ValueError("Escolha uma imagem do computador para salvar este banner.")
    if kind == "text" and len(title) < 3:
        raise ValueError("Escreva o título do banner.")

    if banner is None:
        banner = MarketingBanner(created_by_email=by_email, created_at=now())
        db.add(banner)

    banner.name = name
    banner.kind = kind
    banner.theme = theme
    banner.eyebrow = eyebrow
    banner.title = title
    banner.icon = icon
    banner.right_label = right_label
    banner.right_value = right_value
    if processed is not None:
        banner.image_data, banner.image_mime = processed
        if not banner.image_token:
            banner.image_token = secrets.token_urlsafe(18)
    banner.updated_at = now()
    db.flush()
    return banner


def duplicate_banner(db: Session, banner_id: int, *, by_email: str | None) -> MarketingBanner:
    orig = db.get(MarketingBanner, banner_id)
    if orig is None:
        raise ValueError("Banner não encontrado.")
    copy = MarketingBanner(
        name=_clean_text(f"{orig.name} (cópia)", 80),
        kind=orig.kind,
        theme=orig.theme,
        eyebrow=orig.eyebrow,
        title=orig.title,
        icon=orig.icon,
        right_label=orig.right_label,
        right_value=orig.right_value,
        image_token=secrets.token_urlsafe(18) if orig.image_data else None,
        image_mime=orig.image_mime,
        image_data=orig.image_data,
        created_by_email=by_email,
        created_at=now(),
        updated_at=now(),
    )
    db.add(copy)
    db.flush()
    return copy


def delete_banner(db: Session, banner_id: int) -> None:
    banner = db.get(MarketingBanner, banner_id)
    if banner is None:
        raise ValueError("Banner não encontrado.")
    db.delete(banner)
    db.flush()


def banner_by_token(db: Session, token: str) -> MarketingBanner | None:
    token = (token or "").strip()[:40]
    if not token:
        return None
    return db.scalar(select(MarketingBanner).where(MarketingBanner.image_token == token))


# ---------------- Textos de botão (CTAs) ----------------

def list_cta_presets(db: Session, include_archived: bool = False) -> list[MarketingCtaPreset]:
    ensure_defaults(db)
    stmt = select(MarketingCtaPreset).order_by(MarketingCtaPreset.id.desc())
    if not include_archived:
        stmt = stmt.where(MarketingCtaPreset.archived.is_(False))
    return list(db.scalars(stmt).all())


def serialize_cta_preset(item: MarketingCtaPreset) -> dict:
    dest = item.destination if item.destination in DESTINATIONS else "inicio"
    return {
        "id": item.id,
        "key": item.key,
        "label": item.label,
        "destination": dest,
        "destination_label": DESTINATIONS[dest][0],
    }


def save_cta_preset(
    db: Session,
    data: dict,
    *,
    by_email: str | None,
    preset: MarketingCtaPreset | None = None,
) -> MarketingCtaPreset:
    label = _clean_text(data.get("label"), 60)
    if len(label) < 2:
        raise ValueError("Escreva o texto do botão.")
    destination = data.get("destination") if data.get("destination") in DESTINATIONS else "inicio"
    if preset is None:
        preset = MarketingCtaPreset(created_by_email=by_email, created_at=now())
        db.add(preset)
    preset.label = label
    preset.destination = destination
    preset.updated_at = now()
    db.flush()
    return preset


def delete_cta_preset(db: Session, preset_id: int) -> None:
    preset = db.get(MarketingCtaPreset, preset_id)
    if preset is None:
        raise ValueError("Texto de botão não encontrado.")
    db.delete(preset)
    db.flush()


_ARCHIVE = {
    "card": (MarketingCard, "Quadro não encontrado.", "Quadro arquivado. Some das opções ao escrever."),
    "banner": (MarketingBanner, "Capa não encontrada.", "Capa arquivada. Some das opções ao escrever."),
    "cta": (MarketingCtaPreset, "Botão não encontrado.", "Botão arquivado. Some das opções ao escrever."),
}


def archive_piece(db: Session, kind: str, piece_id: int) -> str:
    """Arquiva capa, quadro ou botão: some das opções, mas e-mails já montados continuam iguais."""
    model, missing, done = _ARCHIVE[kind]
    row = db.get(model, piece_id)
    if row is None:
        raise ValueError(missing)
    row.archived = True
    row.updated_at = now()
    db.flush()
    return done


# ---------------- Design do e-mail (normalização e snapshot) ----------------

def _optional_int(value) -> int | None:
    if value in (None, "", "none", 0, "0"):
        return None
    try:
        parsed = int(value)
        return parsed if parsed > 0 else None
    except (TypeError, ValueError):
        return None


def normalize_mobile(raw) -> dict:
    if not isinstance(raw, dict):
        return dict(DEFAULT_MOBILE)
    out = {}
    for key, allowed in MOBILE_OPTIONS.items():
        val = raw.get(key)
        out[key] = val if val in allowed else DEFAULT_MOBILE[key]
    return out


def normalize_design(raw: dict | None) -> dict:
    """Higieniza as opções visuais de um e-mail (campanha ou passo de régua)."""
    if not isinstance(raw, dict):
        return {}
    preheader = _clean_text(raw.get("preheader"), 140)
    badge = _clean_text(raw.get("badge"), 32)
    banner_title = _clean_text(raw.get("banner_title"), 120)
    banner_id = _optional_int(raw.get("banner_id"))
    card_id = _optional_int(raw.get("card_id"))
    mobile = normalize_mobile(raw.get("mobile"))
    result = {}
    if preheader:
        result["preheader"] = preheader
    if badge:
        result["badge"] = badge
    if banner_id is not None:
        result["banner_id"] = banner_id
        if banner_title:
            result["banner_title"] = banner_title
    if card_id is not None:
        result["card_id"] = card_id
    if mobile != DEFAULT_MOBILE:
        result["mobile"] = mobile
    return result


def _apply_vars(text: str, values: dict | None) -> str:
    if not text or not values:
        return text
    out = text
    for key, val in values.items():
        out = out.replace("{" + key + "}", str(val))
    return out


def resolve_design(db: Session | None, design: dict | None, values: dict | None = None, base_url: str = "") -> dict:
    """Resolve banner_id e card_id em snapshots prontos para renderização/envio."""
    if not isinstance(design, dict):
        return {}
    resolved: dict = {
        "preheader": _apply_vars(str(design.get("preheader") or ""), values),
        "badge": str(design.get("badge") or ""),
        "mobile": normalize_mobile(design.get("mobile")),
    }
    banner_data = design.get("banner") if isinstance(design.get("banner"), dict) else None
    if banner_data is None and db is not None and design.get("banner_id"):
        row = db.get(MarketingBanner, _optional_int(design.get("banner_id")))
        if row is not None:
            banner_data = serialize_banner(row, base_url)
    if banner_data:
        resolved["banner"] = {
            **banner_data,
            "eyebrow": _apply_vars(str(banner_data.get("eyebrow") or ""), values),
            "title": _apply_vars(str(design.get("banner_title") or banner_data.get("title") or ""), values),
        }
    card_data = design.get("card") if isinstance(design.get("card"), dict) else None
    if card_data is None and db is not None and design.get("card_id"):
        row = db.get(MarketingCard, _optional_int(design.get("card_id")))
        if row is not None:
            card_data = serialize_card(row)
    if card_data:
        resolved["card"] = {
            **card_data,
            "eyebrow": _apply_vars(str(card_data.get("eyebrow") or ""), values),
            "title": _apply_vars(str(card_data.get("title") or ""), values),
            "body": _apply_vars(str(card_data.get("body") or ""), values),
        }
    return resolved
