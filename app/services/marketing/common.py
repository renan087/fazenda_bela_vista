"""Rótulos, origens, destinos, horários de envio e utilidades de data do Marketing."""

from __future__ import annotations

import re
import unicodedata
from datetime import datetime, time, timedelta, timezone

from app.core.timezone import app_now, get_app_timezone

STAGES = {
    "lead": "Lead",
    "teste": "Em teste",
    "assinante": "Assinante",
    "risco": "Em risco",
    "cancelou": "Cancelou",
}
STAGE_TONES = {"lead": "info", "teste": "brand", "assinante": "ok", "risco": "warn", "cancelou": "danger"}

SOURCES = {
    "google": "Google",
    "instagram": "Instagram",
    "facebook": "Facebook",
    "email": "E-mail",
    "whatsapp": "WhatsApp",
    "feira": "Feira · QR Code",
    "indicacao": "Indicação",
    "cadastro": "Cadastro no site",
    "manual": "Cadastro manual",
    "direto": "Acesso direto",
}
LINK_SOURCES = ("google", "instagram", "facebook", "email", "whatsapp", "feira", "indicacao")

DESTINATIONS = {
    "inicio": ("Página inicial", "/"),
    "teste": ("Teste grátis", "/cadastro"),
    "planos": ("Planos", "/#planos"),
    "pezinho": ("Pezinho no site", "/#pezinho"),
    "aplicativo": ("Aplicativo", "/#aplicativo"),
    "entrar": ("Entrar no SiSFarm", "/login"),
}

COFFEE_TYPES = ("Arábica", "Arábica especial", "Conilon", "Arábica e Conilon")
UFS = ("AC", "AL", "AM", "AP", "BA", "CE", "DF", "ES", "GO", "MA", "MG", "MS", "MT", "PA", "PB", "PE", "PI", "PR",
       "RJ", "RN", "RO", "RR", "RS", "SC", "SE", "SP", "TO")

CHANNELS = {"email": "E-mail", "whatsapp": "WhatsApp"}
LEVELS = {
    "sugere": ("Sugere", "A régua prepara cada mensagem e espera você aprovar."),
    "auto": ("Automática", "Envia sozinha pelas regras aprovadas e ajusta o texto para cada pessoa."),
    "piloto": ("Piloto", "Também testa assuntos e propõe mudanças, que esperam você."),
}
ENABLED_LEVELS = ("sugere", "auto", "piloto")

WEEKLY_LIMIT = 3
SEND_WINDOWS = ((6, 8), (18, 21))  # horas locais [início, fim)


def now() -> datetime:
    return app_now()


def aware(value: datetime | None) -> datetime | None:
    """SQLite devolve data sem fuso; tratamos como UTC (é como o servidor grava)."""
    if value is None:
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value


def in_window(moment: datetime, windows=SEND_WINDOWS) -> bool:
    local = aware(moment).astimezone(get_app_timezone())
    return any(start <= local.hour < end for start, end in windows)


def next_step_window(moment: datetime, window: tuple) -> datetime:
    """Horário próprio de um passo: (início "HH:MM", fim "HH:MM", dias da semana 0=seg...6=dom)."""
    start_txt, end_txt, days = window
    sh, sm = (int(x) for x in start_txt.split(":"))
    eh, em = (int(x) for x in end_txt.split(":"))
    tz = get_app_timezone()
    local = aware(moment).astimezone(tz)
    for offset in range(0, 8):
        day = (local + timedelta(days=offset)).date()
        if day.weekday() not in days:
            continue
        start = datetime.combine(day, time(sh, sm), tzinfo=tz)
        end = datetime.combine(day, time(eh, em), tzinfo=tz)
        if start <= local < end:
            return local
        if start > local:
            return start
    return local + timedelta(hours=1)


def next_window(moment: datetime, windows=SEND_WINDOWS) -> datetime:
    """O próprio momento, se estiver num horário de envio; senão o início do próximo horário."""
    local = aware(moment).astimezone(get_app_timezone())
    if in_window(local, windows):
        return local
    for offset in range(0, 3):
        day = (local + timedelta(days=offset)).date()
        for start, _end in sorted(windows):
            candidate = datetime.combine(day, time(start), tzinfo=get_app_timezone())
            if candidate > local:
                return candidate
    return local + timedelta(hours=1)


def first_name(name: str | None) -> str:
    return ((name or "").strip().split() or [""])[0].capitalize()


def initials(name: str | None) -> str:
    parts = [p for p in (name or "").split() if len(p) > 2] or (name or "?").split()
    return "".join(p[0] for p in parts[:2]).upper() or "?"


def slugify(value: str, limit: int = 40) -> str:
    text = unicodedata.normalize("NFKD", value or "").encode("ascii", "ignore").decode().lower()
    text = re.sub(r"[^a-z0-9]+", "-", text).strip("-")
    return text[:limit].strip("-")


def clean_email(value: str | None) -> str | None:
    email = (value or "").strip().lower()
    if not email:
        return None
    if not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email) or len(email) > 254:
        raise ValueError("Confira o e-mail: parece incompleto.")
    return email


def clean_phone(value: str | None) -> str | None:
    digits = re.sub(r"\D", "", value or "")
    if not digits:
        return None
    if digits.startswith("55") and len(digits) in (12, 13):
        digits = digits[2:]
    if len(digits) not in (10, 11):
        raise ValueError("Confira o telefone: use DDD + número.")
    return f"({digits[:2]}) {digits[2:-4]}-{digits[-4:]}"


def relative(moment: datetime | None, reference: datetime | None = None) -> str:
    """'agora', 'há 2 h', 'ontem', '03/12'."""
    if moment is None:
        return ""
    ref = aware(reference or now()).astimezone(get_app_timezone())
    local = aware(moment).astimezone(get_app_timezone())
    delta = ref - local
    if delta < timedelta(minutes=1):
        return "agora"
    if delta < timedelta(hours=1):
        return f"há {int(delta.total_seconds() // 60)} min"
    if local.date() == ref.date():
        return f"hoje, {local:%H:%M}"
    if local.date() == ref.date() - timedelta(days=1):
        return f"ontem, {local:%H:%M}"
    return f"{local:%d/%m}"


def when_label(moment: datetime | None, reference: datetime | None = None) -> str:
    """Para datas futuras: 'hoje, 18h', 'amanhã, 7h', 'sex, 6h', '12/12, 6h'."""
    if moment is None:
        return ""
    ref = aware(reference or now()).astimezone(get_app_timezone())
    local = aware(moment).astimezone(get_app_timezone())
    hour = f"{local.hour}h" if local.minute == 0 else f"{local:%H:%M}"
    if local <= ref:
        return "agora"
    if local.date() == ref.date():
        return f"hoje, {hour}"
    if local.date() == ref.date() + timedelta(days=1):
        return f"amanhã, {hour}"
    if local.date() < ref.date() + timedelta(days=7):
        return f"{('seg', 'ter', 'qua', 'qui', 'sex', 'sáb', 'dom')[local.weekday()]}, {hour}"
    return f"{local:%d/%m}, {hour}"
