"""Réguas próprias: criadas na tela ("Nova régua") ou sugeridas pela IA ("Pedir régua à IA").

A definição fica em MarketingFlow.definition (JSON) e usa os mesmos blocos do catálogo: um gatilho conhecido,
mensagens (e-mail, WhatsApp, avisar a equipe), esperas e um "Se" com as condições conhecidas. Tudo passa pela
mesma conferência de textos. Régua nova começa desligada e no nível Sugere; a sugerida pela IA só vale depois que
alguém confere os passos e aprova. Só dá para editar ou apagar com a régua desligada.
"""

from __future__ import annotations

import json
import secrets

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.marketing import MarketingFlow
from app.services.marketing import checks
from app.services.marketing.common import COFFEE_TYPES, DESTINATIONS, STAGES, now, slugify
from app.services.marketing.flows import CONDITIONS, EXITS, EXITS_SKIP, TRIGGERS, Flow, If, Msg, Wait

MAX_STEPS = 10
CHANNEL_LABEL = {"email": "e-mail", "whatsapp": "WhatsApp", "equipe": "aviso para a equipe"}
MONTHS = ("janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro",
          "novembro", "dezembro")


def _text(value, limit: int) -> str:
    return " ".join(str(value or "").split())[:limit]


def _message(raw: dict, where: str) -> dict:
    if not isinstance(raw, dict):
        raise ValueError(f"{where}: confira a mensagem.")
    channel = raw.get("type") or raw.get("channel")
    if channel not in CHANNEL_LABEL:
        raise ValueError(f"{where}: escolha e-mail, WhatsApp ou avisar a equipe.")
    subject = _text(raw.get("subject"), 200) if channel != "whatsapp" else ""
    body = str(raw.get("body") or "").strip()[:2000]
    if channel == "equipe":
        if len(subject) < 4:
            raise ValueError(f"{where}: diga o que a equipe deve fazer.")
        if len(body) < 4:
            body = "Aviso da régua para a equipe."
    else:
        issues = checks.problems(subject, body, channel, template=True)
        if issues:
            raise ValueError(f"{where}: {issues[0][0].lower()}{issues[0][1:]}")
    cta_label = _text(raw.get("cta_label"), 60) or None
    destination = raw.get("cta_destination") if raw.get("cta_destination") in DESTINATIONS else "inicio"
    return {"type": channel, "subject": subject, "body": body,
            "cta_label": cta_label if channel != "equipe" else None,
            "cta_destination": destination if channel != "equipe" and cta_label else None}


def clean(data: dict) -> dict:
    """Confere e normaliza a definição. Mensagens de erro dizem qual passo corrigir."""
    if not isinstance(data, dict):
        raise ValueError("Não deu para ler a régua.")
    name = _text(data.get("name"), 80)
    if len(name) < 3:
        raise ValueError("Dê um nome para a régua.")
    description = _text(data.get("description"), 200)
    trigger = data.get("trigger")
    if trigger not in TRIGGERS:
        raise ValueError("Escolha quando a régua começa.")
    result = {"name": name, "description": description, "trigger": trigger, "steps": []}
    if trigger == "calendario":
        season = data.get("season") or {}
        try:
            month, first, last = int(season.get("month")), int(season.get("from", 1)), int(season.get("to", 15))
        except (TypeError, ValueError):
            raise ValueError("Escolha o mês e os dias do calendário.") from None
        if not (1 <= month <= 12 and 1 <= first <= last <= 31):
            raise ValueError("Confira o mês e os dias do calendário.")
        coffee = season.get("coffee") or None
        if coffee not in (None, "Arábica", "Conilon"):
            coffee = None
        stages = [s for s in (season.get("stages") or []) if s in STAGES] or ["lead", "teste"]
        result["season"] = {"month": month, "from": first, "to": last, "coffee": coffee, "stages": stages}
    steps = data.get("steps") or []
    if not isinstance(steps, list) or not steps:
        raise ValueError("Coloque pelo menos uma mensagem na régua.")
    if len(steps) > MAX_STEPS:
        raise ValueError(f"Use no máximo {MAX_STEPS} passos.")
    has_message = False
    for number, raw in enumerate(steps, start=1):
        where = f"Passo {number}"
        kind = (raw or {}).get("type") if isinstance(raw, dict) else None
        if kind == "esperar":
            try:
                days = int(raw.get("days"))
            except (TypeError, ValueError):
                raise ValueError(f"{where}: diga quantos dias esperar.") from None
            if not 1 <= days <= 60:
                raise ValueError(f"{where}: espere de 1 a 60 dias.")
            result["steps"].append({"type": "esperar", "days": days})
        elif kind == "se":
            cond = raw.get("cond")
            if cond not in CONDITIONS:
                raise ValueError(f"{where}: escolha a condição.")
            yes = _message(raw["yes"], f"{where} (Sim)") if raw.get("yes") else None
            no = _message(raw["no"], f"{where} (Não)") if raw.get("no") else None
            if not yes and not no:
                raise ValueError(f"{where}: coloque uma mensagem no Sim ou no Não.")
            has_message = True
            result["steps"].append({"type": "se", "cond": cond, "yes": yes, "no": no})
        else:
            result["steps"].append(_message(raw, where))
            has_message = True
    if not has_message:
        raise ValueError("Coloque pelo menos uma mensagem na régua.")
    if isinstance(data.get("settings"), dict):
        result["settings"] = _settings(data["settings"], result["trigger"])
    if result["steps"][-1]["type"] == "esperar":
        result["steps"].pop()  # esperar no fim não faz nada
    return result


def _settings(raw: dict, trigger: str = "") -> dict:
    """Saída e reentrada (aba Configurações do editor)."""
    skip = EXITS_SKIP.get(trigger, ())
    exits = [k for k in EXITS if k in (raw.get("exits") or []) and k not in skip]
    reentry = bool(raw.get("reentry"))
    days = None
    if reentry:
        try:
            days = int(raw.get("reentry_days"))
        except (TypeError, ValueError):
            raise ValueError("Diga depois de quantos dias a pessoa pode entrar de novo.") from None
        if not 1 <= days <= 365:
            raise ValueError("A pessoa pode entrar de novo depois de 1 a 365 dias.")
    return {"exits": exits, "reentry": reentry, "reentry_days": days}


def _msg(raw: dict | None) -> Msg | None:
    if not raw:
        return None
    cta = (raw["cta_label"], raw["cta_destination"] or "inicio") if raw.get("cta_label") else None
    return Msg(raw["type"], raw.get("subject") or "", raw.get("body") or "", cta)


def trigger_label(definition: dict) -> str:
    if definition["trigger"] == "calendario":
        season = definition["season"]
        stages = " e ".join(STAGES[s].lower() for s in season["stages"])
        coffee = f" com café {season['coffee']}" if season.get("coffee") else ""
        return f"{season['from']} a {season['to']} de {MONTHS[season['month'] - 1]} · {stages}{coffee}"
    return TRIGGERS[definition["trigger"]][0]


def build(key: str, definition: dict) -> Flow:
    steps = []
    for raw in definition.get("steps") or []:
        if raw["type"] == "esperar":
            steps.append(Wait(days=int(raw["days"])))
        elif raw["type"] == "se":
            steps.append(If(raw["cond"], CONDITIONS[raw["cond"]], _msg(raw.get("yes")), _msg(raw.get("no"))))
        else:
            steps.append(_msg(raw))
    season = None
    if definition["trigger"] == "calendario":
        s = definition["season"]
        season = (s["month"], s["from"], s["to"], s.get("coffee"), tuple(s["stages"]))
    settings = definition.get("settings") or {}
    return Flow(key, definition["name"], definition.get("description") or "", definition["trigger"],
                trigger_label(definition), TRIGGERS[definition["trigger"]][1], tuple(steps),
                tone="calendar" if season else "custom", season=season,
                exits=tuple(k for k in settings.get("exits") or () if k in EXITS),
                reentry_days=settings.get("reentry_days") if settings.get("reentry") else None)


def _new_key(db: Session, name: str) -> str:
    base = "p_" + (slugify(name, 28).replace("-", "_") or "regua")
    taken = set(db.scalars(select(MarketingFlow.key)))
    key = base
    while key in taken:
        key = f"{base[:30]}_{secrets.token_hex(2)}"
    return key


def create(db: Session, data: dict, *, by_email: str | None, origin: str = "manual") -> MarketingFlow:
    definition = {**clean(data), "edited_at": now().isoformat()}
    row = MarketingFlow(key=_new_key(db, definition["name"]), active=False, level="sugere", definition=definition,
                        origin=origin, created_by_email=by_email, created_at=now())
    db.add(row)
    db.flush()
    return row


def _editable(row: MarketingFlow | None) -> MarketingFlow:
    if row is None or not row.definition:
        raise ValueError("Só as réguas criadas por você ou pela IA podem ser editadas.")
    if row.active:
        raise ValueError("Desligue a régua antes de mudar ou apagar.")
    return row


def update(db: Session, row: MarketingFlow | None, data: dict) -> MarketingFlow:
    row = _editable(row)
    row.definition = {**clean(data), "edited_at": now().isoformat()}
    row.overrides = None  # os passos mudaram: ajustes antigos não valem mais
    db.flush()
    return row


def delete(db: Session, row: MarketingFlow | None) -> None:
    db.delete(_editable(row))
    db.flush()


def as_form(row: MarketingFlow | None) -> dict:
    """Definição pronta para o editor (régua nova vem com um exemplo simples)."""
    if row is not None and row.definition:
        return row.definition
    return {"name": "", "description": "", "trigger": "lead_novo", "steps": [
        {"type": "email", "subject": "{nome}, ", "body": "Oi, {nome}! ", "cta_label": "Ver como funciona",
         "cta_destination": "inicio"},
    ]}


# ---------- a IA propõe ----------

def propose(db: Session, request: str, *, by_email: str | None) -> MarketingFlow:
    """A IA monta uma régua a partir do pedido. Fica desligada, marcada como sugerida, esperando aprovação."""
    from app.services.marketing import writer

    request = " ".join((request or "").split())
    if len(request) < 15:
        raise ValueError("Conte em uma ou duas frases para quem é a régua e o que ela deve fazer.")
    triggers = "; ".join(f"{k} = {v[0]}" for k, v in TRIGGERS.items())
    conditions = "; ".join(f"{k} = {v}" for k, v in CONDITIONS.items())
    destinations = ", ".join(DESTINATIONS)
    reply = writer.complete(
        f"Você monta réguas de relacionamento do SiSFarm. {writer.PRODUCT} {writer.RULES}",
        f"Pedido: {request}\n\n"
        f"Gatilhos possíveis: {triggers}. Para 'calendario' informe season com month (1-12), from e to (dias), "
        f"coffee (Arábica, Conilon ou null) e stages (lead, teste, assinante, risco, cancelou).\n"
        f"Passos possíveis: mensagem {{type: email|whatsapp|equipe, subject, body, cta_label, cta_destination}}; "
        f"{{type: esperar, days}}; {{type: se, cond, yes: mensagem ou null, no: mensagem ou null}}. "
        f"Condições: {conditions}. Destinos do botão: {destinations}. WhatsApp não tem subject. "
        f"No máximo 6 passos, sem duas mensagens seguidas sem esperar.\n\n"
        'Responda só com JSON: {"name": "...", "description": "...", "trigger": "...", "season": null, "steps": [...]}',
    )
    data = writer.parse_json(reply)
    if not data:
        raise ValueError("A IA não devolveu uma régua que dê para ler. Tente pedir de outro jeito.")
    try:
        return create(db, data, by_email=by_email, origin="ia")
    except ValueError as exc:
        raise ValueError(f"A IA montou uma régua fora das regras ({exc}). Peça de novo ou crie à mão.") from None


def discard(db: Session, row: MarketingFlow | None) -> None:
    if row is None or row.origin != "ia" or row.approved_at is not None:
        raise ValueError("Só dá para descartar uma régua sugerida que ainda não foi aprovada.")
    delete(db, row)


def coffee_options() -> tuple:
    return tuple(c for c in COFFEE_TYPES if c in ("Arábica", "Conilon"))


def dumps(definition: dict) -> str:
    return json.dumps(definition, ensure_ascii=False)


# ---------- começar de uma régua pronta ----------

def _msg_def(m: Msg | None) -> dict | None:
    if m is None:
        return None
    return {"type": m.channel, "subject": m.subject or "", "body": m.body or "",
            "cta_label": m.cta[0] if m.cta else None, "cta_destination": m.cta[1] if m.cta else None}


def definition_of(flow: Flow) -> dict:
    """A definição editável de uma régua pronta do catálogo (para começar uma régua própria a partir dela)."""
    from app.services.marketing.flows import If, Wait

    steps, elapsed = [], 0
    for st in flow.steps:
        if isinstance(st, Wait):
            days = int(st.days or 0) or (int(st.trial_day) - elapsed if st.trial_day else 0)  # "até o dia N do teste"
            if days > 0:
                days = max(1, min(60, days))
                elapsed += days
                steps.append({"type": "esperar", "days": days})
        elif isinstance(st, If):
            steps.append({"type": "se", "cond": st.cond, "yes": _msg_def(st.yes), "no": _msg_def(st.no)})
        else:
            steps.append(_msg_def(st))
    data = {"name": flow.name, "description": flow.description, "trigger": flow.trigger, "steps": steps}
    if flow.season:
        month, first, last, coffee, stages = flow.season
        data["season"] = {"month": month, "from": first, "to": last, "coffee": coffee, "stages": list(stages)}
    return data


def ready_options() -> list[dict]:
    """Réguas prontas da SiSFarm que dão para copiar (as que o editor entende)."""
    from app.services.marketing.flows import FLOWS, If, Wait

    out = []
    for flow in FLOWS:
        if flow.trigger not in TRIGGERS:
            continue
        msgs = sum(1 for s in flow.steps if not isinstance(s, (Wait, If))) + sum(1 for s in flow.steps if isinstance(s, If))
        out.append({"key": flow.key, "name": flow.name, "description": flow.description,
                    "trigger": flow.trigger_label, "messages": msgs})
    return out
