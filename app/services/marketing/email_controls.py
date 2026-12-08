"""Controles do e-mail de Marketing: supressão, limites de volume, aumento gradual, custo e saúde do domínio.

Tudo aqui vale só para o Marketing — os e-mails do sistema (código de acesso, senha, avisos) nunca são segurados
por estes limites e têm vazão reservada na camada de envio (email_delivery).

- Limite diário e mensal (Configurações de envio).
- Aumento gradual: a partir do primeiro envio real, o teto do dia começa em `email_warmup_initial` e dobra a cada
  WARMUP_STEP_DAYS dias até chegar ao limite diário.
- Suspensão preventiva: devoluções permanentes ou reclamações acima dos limites abaixo (últimos 7 dias) pausam o
  e-mail do Marketing até alguém retomar nas Configurações.
- Custo: preço por mil destinatários (AWS_SES_PRICE_PER_1000_USD, padrão US$ 0,10), só estimativa.
"""

from __future__ import annotations

import calendar
from datetime import date, datetime, time, timedelta

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models.email_delivery import EmailDelivery, EmailSuppression
from app.models.marketing import MarketingMessage
from app.services.marketing.common import now

WARMUP_STEP_DAYS = 2
HEALTH_DAYS = 7
BOUNCE_MIN_SENT = 20
BOUNCE_MAX_RATE = 0.05  # o SES avisa em 5% e revisa a conta em 10%
COMPLAINT_MIN = 2
COMPLAINT_MAX_RATE = 0.001  # o SES avisa em 0,1% e revisa em 0,5%
DEFAULT_DAILY = 300
DEFAULT_MONTHLY = 5000
DEFAULT_WARMUP = 50


def normalize(email: str | None) -> str:
    return (email or "").strip().lower()


def suppressed(db: Session, email: str | None) -> EmailSuppression | None:
    email = normalize(email)
    return db.scalar(select(EmailSuppression).where(EmailSuppression.email == email)) if email else None


def suppress(db: Session, email: str, reason: str, *, detail: str | None = None,
             provider_message_id: str | None = None) -> bool:
    """Bloqueia o endereço para o Marketing. Devolve True se é um bloqueio novo."""
    email = normalize(email)
    if not email or suppressed(db, email) is not None:
        return False
    with db.begin_nested():
        db.add(EmailSuppression(email=email[:254], reason=reason, detail=(detail or "")[:300] or None,
                                provider_message_id=provider_message_id, created_at=now()))
    return True


def _day_start(moment: datetime) -> datetime:
    return datetime.combine(moment.date(), time.min, tzinfo=moment.tzinfo)


def _real_sent_since(db: Session, since: datetime) -> int:
    return db.scalar(select(func.count(MarketingMessage.id)).where(
        MarketingMessage.channel == "email", MarketingMessage.status.in_(("enviada", "enviando", "incerta")),
        MarketingMessage.simulated.is_(False), MarketingMessage.sent_at >= since)) or 0


def sent_today(db: Session) -> int:
    return _real_sent_since(db, _day_start(now()))


def sent_this_month(db: Session) -> int:
    current = now()
    return _real_sent_since(db, _day_start(current.replace(day=1)))


def warmup_cap(config, today: date | None = None) -> int | None:
    start = getattr(config, "email_warmup_start", None)
    if start is None:
        return None
    today = today or now().date()
    steps = max(0, (today - start).days) // WARMUP_STEP_DAYS
    initial = max(1, int(getattr(config, "email_warmup_initial", None) or DEFAULT_WARMUP))
    return initial * (2 ** min(steps, 20))


def daily_cap(config, today: date | None = None) -> int:
    daily = max(1, int(getattr(config, "email_daily_limit", None) or DEFAULT_DAILY))
    warm = warmup_cap(config, today)
    return min(daily, warm) if warm is not None else daily


def monthly_cap(config) -> int:
    return max(1, int(getattr(config, "email_monthly_limit", None) or DEFAULT_MONTHLY))


def block_reason(db: Session, config) -> str | None:
    """Por que o próximo e-mail de Marketing não pode sair agora (None = pode)."""
    if getattr(config, "email_suspended_reason", None):
        return "Envio de e-mail suspenso: " + config.email_suspended_reason
    if sent_this_month(db) >= monthly_cap(config):
        return f"Limite do mês ({monthly_cap(config)} e-mails) atingido"
    if sent_today(db) >= daily_cap(config):
        return f"Limite do dia ({daily_cap(config)} e-mails) atingido"
    return None


def price_per_1000() -> float:
    from app.core.config import get_settings

    try:
        return max(0.0, float(get_settings().aws_ses_price_per_1000_usd))
    except (TypeError, ValueError):
        return 0.10


def cost_usd(recipients: int) -> float:
    return round(max(0, recipients) * price_per_1000() / 1000, 4)


def money(value: float) -> str:
    """US$ no formato brasileiro: 0.0123 → 'US$ 0,01' (abaixo de um centavo mostra '< US$ 0,01')."""
    if 0 < value < 0.005:
        return "< US$ 0,01"
    return "US$ " + f"{value:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def month_estimate(db: Session) -> dict:
    """Envios do mês pelo SES (todos os e-mails, não só Marketing) e projeção até o fim do mês."""
    current = now()
    start = _day_start(current.replace(day=1))
    ses_month = db.scalar(select(func.count(EmailDelivery.id)).where(
        EmailDelivery.provider == "ses", EmailDelivery.created_at >= start)) or 0
    days_in_month = calendar.monthrange(current.year, current.month)[1]
    elapsed = max(1, current.day)
    projected = round(ses_month / elapsed * days_in_month)
    return {"sent": ses_month, "cost": cost_usd(ses_month), "projected": projected,
            "projected_cost": cost_usd(projected), "price": price_per_1000()}


def pct(rate: float, places: int = 1) -> str:
    return f"{rate * 100:.{places}f}%".replace(".", ",")


def health(db: Session) -> dict:
    """Devoluções permanentes e reclamações do Marketing nos últimos 7 dias (eventos do SES)."""
    since = now() - timedelta(days=HEALTH_DAYS)
    base = select(func.count(EmailDelivery.id)).where(
        EmailDelivery.category == "marketing", EmailDelivery.created_at >= since)
    sent = db.scalar(base) or 0
    bounces = db.scalar(base.where(EmailDelivery.status == "devolvido")) or 0
    complaints = db.scalar(base.where(EmailDelivery.status == "reclamacao")) or 0
    return {"sent": sent, "bounces": bounces, "complaints": complaints,
            "bounce_rate": bounces / sent if sent else 0.0, "complaint_rate": complaints / sent if sent else 0.0}


def check_health(db: Session, config) -> str | None:
    """Suspende o e-mail do Marketing se os índices passarem do limite. Devolve o motivo quando suspende agora."""
    if getattr(config, "email_suspended_reason", None):
        return None
    stats = health(db)
    reason = None
    if stats["sent"] >= BOUNCE_MIN_SENT and stats["bounce_rate"] >= BOUNCE_MAX_RATE:
        reason = (f"{stats['bounces']} devoluções em {stats['sent']} envios nos últimos {HEALTH_DAYS} dias "
                  f"({pct(stats['bounce_rate'], 1)}).")
    elif stats["complaints"] >= COMPLAINT_MIN and stats["complaint_rate"] >= COMPLAINT_MAX_RATE:
        reason = (f"{stats['complaints']} reclamações de spam em {stats['sent']} envios nos últimos {HEALTH_DAYS} "
                  f"dias ({pct(stats['complaint_rate'], 2)}).")
    if reason:
        config.email_suspended_reason = reason[:200]
        config.email_suspended_at = now()
    return reason


def resume(config) -> None:
    config.email_suspended_reason = None
    config.email_suspended_at = None
