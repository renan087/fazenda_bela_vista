"""Réguas próprias: criadas na tela ("Nova régua") ou sugeridas pela IA ("Pedir régua à IA").

A definição fica em MarketingFlow.definition (JSON) e usa os mesmos blocos do catálogo: um gatilho conhecido,
mensagens (e-mail, WhatsApp, avisar a equipe), esperas e um "Se" com as condições conhecidas. Tudo passa pela
mesma conferência de textos. Régua nova começa desligada e no nível Sugere; a sugerida pela IA só vale depois que
alguém confere os passos e aprova. Só dá para editar ou apagar com a régua desligada.
"""

from __future__ import annotations

import json
import re
import secrets

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.marketing import MarketingFlow
from app.services.marketing import checks
from app.services.marketing.common import COFFEE_TYPES, DESTINATIONS, SOURCES, STAGES, UFS, now, slugify
from app.services.marketing.flows import (
    CONDITIONS, EXITS, EXITS_SKIP, SPLIT_BY, SPLIT_LETTERS, TRIGGERS, UNTIL, USES, Act, Flow, If, Msg, Split, Until,
    FILTER_COFFEES, FILTER_KEY, Wait, condition_label, filter_label, is_goal, is_trigger, trigger_info, until_label,
)
from app.services.marketing.leads import clean_tag

MAX_STEPS = 10  # na linha principal
MAX_TOTAL = 30  # contando os de dentro dos ramos
MAX_DEPTH = 3  # Sim/Não dentro de Sim/Não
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
    result = {"type": channel, "subject": subject, "body": body,
              "cta_label": cta_label if channel != "equipe" else None,
              "cta_destination": destination if channel != "equipe" and cta_label else None}
    if raw.get("off"):
        result["off"] = True
    if channel == "equipe":
        who = _text(raw.get("who"), 40)
        try:
            due = int(raw.get("due") or 0)
        except (TypeError, ValueError):
            due = 0
        if not 0 <= due <= 30:
            raise ValueError(f"{where}: o prazo da equipe vai de 1 a 30 dias (ou sem prazo).")
        if who:
            result["who"] = who
        if due:
            result["due"] = due
        if raw.get("nowait"):
            result["nowait"] = True
    if raw.get("window") and channel != "equipe":
        result["window"] = _window(raw["window"], where)
    return result


def _hhmm(value, where: str) -> str:
    text = str(value or "").strip()
    parts = text.split(":")
    try:
        hour, minute = int(parts[0]), int(parts[1]) if len(parts) > 1 else 0
    except (TypeError, ValueError):
        raise ValueError(f"{where}: confira o horário de envio (ex.: 12:00).") from None
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise ValueError(f"{where}: confira o horário de envio (ex.: 12:00).")
    return f"{hour:02d}:{minute:02d}"


def _window(raw, where: str) -> dict:
    """Horário próprio do passo: das HH:MM às HH:MM, nos dias marcados (0 = segunda ... 6 = domingo)."""
    if not isinstance(raw, dict):
        raise ValueError(f"{where}: confira o horário de envio.")
    start, end = _hhmm(raw.get("from"), where), _hhmm(raw.get("to"), where)
    if end <= start:
        raise ValueError(f"{where}: o fim do horário de envio precisa ser depois do começo.")
    days = sorted({int(d) for d in (raw.get("days") or []) if str(d).isdigit() and 0 <= int(d) <= 6})
    if not days:
        raise ValueError(f"{where}: marque pelo menos um dia para o envio.")
    return {"from": start, "to": end, "days": days}


def _side(value) -> list:
    """Um lado do Sim/Não: aceita o formato antigo (uma mensagem só) e o novo (lista de passos)."""
    if not value:
        return []
    return value if isinstance(value, list) else [value]


def _days(raw: dict, where: str, low: int, high: int) -> int:
    try:
        days = int(raw.get("days"))
    except (TypeError, ValueError):
        raise ValueError(f"{where}: diga quantos dias esperar.") from None
    if not low <= days <= high:
        raise ValueError(f"{where}: espere de {low} a {high} dias.")
    return days


def _steps(raw_steps: list, where_prefix: str, depth: int, count: dict) -> list:
    out = []
    for number, raw in enumerate(raw_steps, start=1):
        where = f"{where_prefix}Passo {number}" if not where_prefix else f"{where_prefix}, passo {number}"
        count["total"] += 1
        if count["total"] > MAX_TOTAL:
            raise ValueError(f"Use no máximo {MAX_TOTAL} passos ao todo, contando os de dentro do Sim e do Não.")
        kind = raw.get("type") if isinstance(raw, dict) else None
        if kind == "esperar":
            out.append({"type": "esperar", "days": _days(raw, where, 1, 60)})
        elif kind == "dividir":
            if depth >= MAX_DEPTH:
                raise ValueError(f"{where}: no máximo {MAX_DEPTH} divisões ou perguntas uma dentro da outra.")
            out.append(_split(raw, where, depth, count))
        elif kind in ("se", "ate"):
            if depth >= MAX_DEPTH:
                raise ValueError(f"{where}: no máximo {MAX_DEPTH} perguntas uma dentro da outra.")
            if kind == "se":
                cond = _cond(raw.get("cond"))
                if condition_label(cond) is None:
                    raise ValueError(f"{where}: escolha a condição.")
                item = {"type": "se", "cond": cond}
                labels = ("Sim", "Não")
            else:
                cond = _cond(raw.get("cond"))
                if until_label(cond) is None:
                    raise ValueError(f"{where}: escolha o que esperar.")
                item = {"type": "ate", "cond": cond, "days": _days(raw, where, 1, 30)}
                labels = ("Aconteceu", "Passou o prazo")
            yes = _steps(_side(raw.get("yes")), f"{where} ({labels[0]})", depth + 1, count)
            no = _steps(_side(raw.get("no")), f"{where} ({labels[1]})", depth + 1, count)
            if kind == "se" and not yes and not no:
                raise ValueError(f"{where}: coloque um passo no Sim ou no Não.")
            out.append({**item, "yes": yes, "no": no})
        elif kind == "teste":
            try:
                days = int(raw.get("days"))
            except (TypeError, ValueError):
                days = 0
            if not 1 <= days <= 14:
                raise ValueError(f"{where}: estenda o teste de 1 a 14 dias.")
            out.append({"type": "teste", "days": days})
            count["messages"] += 1
        elif kind == "regua":
            key = _text(raw.get("flow"), 40)
            if not key:
                raise ValueError(f"{where}: escolha para qual régua a pessoa vai.")
            if number != len(raw_steps):
                raise ValueError(f"{where}: “Passar para outra régua” precisa ser o último passo do caminho.")
            out.append({"type": "regua", "flow": key, "name": _text(raw.get("name"), 80)})
            count["messages"] += 1
        elif kind == "etapa":
            if raw.get("stage") not in STAGES:
                raise ValueError(f"{where}: escolha para qual etapa a pessoa vai.")
            out.append({"type": "etapa", "stage": raw["stage"]})
            count["messages"] += 1
        elif kind == "etiqueta":
            tag = clean_tag(raw.get("tag"))
            if len(tag) < 2:
                raise ValueError(f"{where}: escreva a etiqueta (pelo menos 2 letras).")
            out.append({"type": "etiqueta", "tag": tag, "remove": bool(raw.get("remove"))})
            count["messages"] += 1
        else:
            out.append(_message(raw, where))
            count["messages"] += 1
    return out


def _cond(value) -> str:
    """Condição como veio; a de etiqueta é normalizada (sem espaços sobrando)."""
    text = str(value or "")
    if text.startswith("etiqueta:"):
        return "etiqueta:" + clean_tag(text[9:])
    return text


def _split(raw: dict, where: str, depth: int, count: dict) -> dict:
    """Dividir em grupos: 2 ou 3 grupos com % que somam 100, cada um com os próprios passos."""
    groups = raw.get("groups")
    if not isinstance(groups, list) or not 2 <= len(groups) <= len(SPLIT_LETTERS):
        raise ValueError(f"{where}: divida em 2 ou 3 grupos.")
    item = {"type": "dividir", "groups": []}
    total = 0
    for letter, group in zip(SPLIT_LETTERS, groups):
        group = group if isinstance(group, dict) else {}
        try:
            pct = int(group.get("pct"))
        except (TypeError, ValueError):
            raise ValueError(f"{where}: diga quantos % vão para o Grupo {letter.upper()}.") from None
        if not 1 <= pct <= 99:
            raise ValueError(f"{where}: cada grupo recebe de 1% a 99% das pessoas.")
        total += pct
        item["groups"].append({"label": _text(group.get("label"), 30), "pct": pct})
        item[letter] = _steps(_side(raw.get(letter)), f"{where} (Grupo {letter.upper()})", depth + 1, count)
    if total != 100:
        raise ValueError(f"{where}: a soma dos grupos precisa dar 100% (agora dá {total}%).")
    if not any(item[letter] for letter in SPLIT_LETTERS[:len(groups)]):
        raise ValueError(f"{where}: coloque um passo em pelo menos um grupo.")
    try:
        days = int(raw.get("days") or 14)
    except (TypeError, ValueError):
        days = 14
    if not 3 <= days <= 60:
        raise ValueError(f"{where}: escolha o vencedor depois de 3 a 60 dias.")
    item["days"] = days
    item["by"] = raw.get("by") if raw.get("by") in SPLIT_BY else "clicaram"
    chosen = raw.get("chosen")
    item["chosen"] = chosen if chosen in SPLIT_LETTERS[:len(groups)] else None
    return item


def _filter(raw) -> dict:
    """Critérios do gatilho "Atende a um filtro". Vale pelo menos um; dentro de cada um, qualquer opção marcada."""
    raw = raw if isinstance(raw, dict) else {}

    def pick(key, allowed):
        values = raw.get(key) if isinstance(raw.get(key), list) else []
        return [v for v in dict.fromkeys(str(x) for x in values) if v in allowed]

    out = {"states": pick("states", UFS), "coffee": pick("coffee", FILTER_COFFEES), "stages": pick("stages", STAGES),
           "sources": pick("sources", SOURCES)}
    tags = raw.get("tags") if isinstance(raw.get("tags"), list) else []
    out["tags"] = [t for t in dict.fromkeys(clean_tag(str(x)) for x in tags) if len(t) >= 2][:10]
    for key in ("area_min", "area_max"):
        value = raw.get(key)
        if value in (None, ""):
            out[key] = None
            continue
        try:
            number = float(str(value).replace(",", "."))
        except ValueError:
            raise ValueError("Filtro: escreva a área em hectares só com números.") from None
        if not 0 <= number <= 100000:
            raise ValueError("Filtro: a área vai de 0 a 100.000 hectares.")
        out[key] = number
    if out["area_min"] is not None and out["area_max"] is not None and out["area_min"] > out["area_max"]:
        raise ValueError("Filtro: a área mínima precisa ser menor que a máxima.")
    if not any(out[k] for k in ("states", "coffee", "stages", "sources", "tags")) and out["area_min"] is None \
            and out["area_max"] is None:
        raise ValueError("Filtro: escolha pelo menos um critério (estado, café, área, etapa, origem ou etiqueta).")
    return out


def _filter_tuple(f: dict | None) -> tuple:
    return tuple((k, tuple(v) if isinstance(v, list) else v) for k, v in (f or {}).items())


def clean(data: dict) -> dict:
    """Confere e normaliza a definição. Mensagens de erro dizem qual passo corrigir."""
    if not isinstance(data, dict):
        raise ValueError("Não deu para ler a régua.")
    name = _text(data.get("name"), 80)
    if len(name) < 3:
        raise ValueError("Dê um nome para a régua.")
    description = _text(data.get("description"), 200)
    trigger = data.get("trigger")
    if not is_trigger(trigger):
        raise ValueError("Escolha quando a régua começa.")
    result = {"name": name, "description": description, "trigger": trigger, "steps": []}
    also = []
    for extra in data.get("also") or []:
        if is_trigger(extra) and extra not in also and extra != trigger:
            if "calendario" in (trigger, extra):
                raise ValueError("O calendário do café não junta com outros gatilhos. Use uma régua só para ele.")
            also.append(extra)
    if len(also) > 2:
        raise ValueError("Use no máximo 3 gatilhos na mesma régua.")
    if also:
        result["also"] = also
    names = data.get("names") if isinstance(data.get("names"), dict) else {}
    names = {k: _text(names.get(k), 80) for k in (trigger, *also) if _text(names.get(k), 80)
             and str(k).startswith(("campanha:", "link:", "respondeu:"))}
    if FILTER_KEY in (trigger, *also):
        result["filter"] = _filter(data.get("filter"))
        names[FILTER_KEY] = filter_label(_filter_tuple(result["filter"]))[:80]
    if names:
        result["names"] = names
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
        raise ValueError("Coloque pelo menos uma mensagem ou ação na régua.")
    if len(steps) > MAX_STEPS:
        raise ValueError(f"Use no máximo {MAX_STEPS} passos.")
    count = {"total": 0, "messages": 0}
    result["steps"] = _steps(steps, "", 0, count)
    has_message = count["messages"] > 0
    if not has_message:
        raise ValueError("Coloque pelo menos uma mensagem ou ação na régua.")
    if isinstance(data.get("settings"), dict):
        result["settings"] = _settings(data["settings"], result["trigger"], also)
    if result["steps"][-1]["type"] == "esperar":
        result["steps"].pop()  # esperar no fim não faz nada
    return result


def _settings(raw: dict, trigger: str = "", also: list | tuple = ()) -> dict:
    """Saída e reentrada (aba Configurações do editor)."""
    skip = {k for t in (trigger, *also) for k in EXITS_SKIP.get(t, ())}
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
    result = {"exits": exits, "reentry": reentry, "reentry_days": days}
    if "goal" in raw and raw["goal"] is not None:
        goal = str(raw["goal"]).strip()
        if goal and not is_goal(goal):
            raise ValueError("Escolha a meta da régua na lista.")
        result["goal"] = goal
    return result


def _msg(raw: dict | None) -> Msg | None:
    if not raw:
        return None
    cta = (raw["cta_label"], raw["cta_destination"] or "inicio") if raw.get("cta_label") else None
    w = raw.get("window")
    window = (w["from"], w["to"], tuple(w["days"])) if w else None
    return Msg(raw["type"], raw.get("subject") or "", raw.get("body") or "", cta, off=bool(raw.get("off")), window=window,
               who=raw.get("who") or None, due=int(raw.get("due") or 0), nowait=bool(raw.get("nowait")))


def trigger_label(definition: dict) -> str:
    if definition["trigger"] == "calendario":
        season = definition["season"]
        stages = " e ".join(STAGES[s].lower() for s in season["stages"])
        coffee = f" com café {season['coffee']}" if season.get("coffee") else ""
        return f"{season['from']} a {season['to']} de {MONTHS[season['month'] - 1]} · {stages}{coffee}"
    names = definition.get("names") or {}
    return " ou ".join(trigger_info(t, names)[0] for t in (definition["trigger"], *(definition.get("also") or ())) if is_trigger(t))


def _build_steps(raw_steps) -> tuple:
    steps = []
    for raw in raw_steps or []:
        if raw["type"] == "esperar":
            steps.append(Wait(days=int(raw["days"])))
        elif raw["type"] == "se":
            steps.append(If(raw["cond"], condition_label(raw["cond"]) or "Pergunta", _build_steps(_side(raw.get("yes"))),
                            _build_steps(_side(raw.get("no")))))
        elif raw["type"] == "dividir":
            groups = tuple((letter, f"Grupo {letter.upper()}" + (f" · {g['label']}" if g.get("label") else ""), int(g["pct"]), _build_steps(_side(raw.get(letter))))
                           for letter, g in zip(SPLIT_LETTERS, raw.get("groups") or []))
            steps.append(Split(groups, int(raw.get("days") or 14), raw.get("by") or "clicaram", raw.get("chosen")))
        elif raw["type"] == "ate":
            steps.append(Until(raw["cond"], until_label(raw["cond"]) or "", int(raw["days"]), _build_steps(_side(raw.get("yes"))),
                               _build_steps(_side(raw.get("no")))))
        elif raw["type"] == "etapa":
            steps.append(Act("etapa", raw["stage"]))
        elif raw["type"] == "teste":
            steps.append(Act("teste", str(int(raw["days"]))))
        elif raw["type"] == "regua":
            steps.append(Act("regua", raw["flow"], raw.get("name") or ""))
        elif raw["type"] == "etiqueta":
            steps.append(Act("tirar_etiqueta" if raw.get("remove") else "etiqueta", raw["tag"]))
        else:
            steps.append(_msg(raw))
    return tuple(steps)


def build(key: str, definition: dict) -> Flow:
    steps = _build_steps(definition.get("steps"))
    season = None
    if definition["trigger"] == "calendario":
        s = definition["season"]
        season = (s["month"], s["from"], s["to"], s.get("coffee"), tuple(s["stages"]))
    settings = definition.get("settings") or {}
    return Flow(key, definition["name"], definition.get("description") or "", definition["trigger"],
                trigger_label(definition), trigger_info(definition["trigger"])[1], steps,
                tone="calendar" if season else "custom", season=season,
                exits=tuple(k for k in settings.get("exits") or () if k in EXITS),
                reentry_days=settings.get("reentry_days") if settings.get("reentry") else None,
                also=tuple(t for t in definition.get("also") or () if is_trigger(t)),
                names=tuple((definition.get("names") or {}).items()),
                goal=settings.get("goal") if "goal" in settings else None,
                filter=_filter_tuple(definition.get("filter")))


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
    from app.services.marketing.flows import GOALS, all_flows
    from app.services.marketing.leads import all_tags

    def listing(items) -> str:
        return "; ".join(f"{k} = {v}" for k, v in items)

    others = [(row.key, flow.name) for flow, row in all_flows(db) if row.active]
    tags = all_tags(db)
    brief = (
        f"Pedido: {request}\n\n"
        "COMO A RÉGUA É ESCRITA (JSON)\n"
        '{"name": "...", "description": "...", "trigger": "...", "also": [], "season": null, '
        '"settings": {"goal": "...", "exits": []}, "steps": [...]}\n\n'
        "GATILHO (trigger: quando a pessoa entra; also: até 2 gatilhos a mais, vale um OU outro)\n"
        f"- Prontos: {listing((k, v[0]) for k, v in TRIGGERS.items())}.\n"
        "- Para 'calendario' informe season {month 1-12, from, to (dias do mês), coffee (Arábica, Conilon ou null), "
        "stages (lead, teste, assinante, risco, cancelou)}.\n"
        "- 'usou:<uso>' = fez pela primeira vez; 'nao_usou:<uso>:<dias 1-60>' = conta com N dias sem fazer; "
        "'etapa:<etapa>' = passou para a etapa; 'data:fim_teste:<dias 1-14>' = faltam N dias para o teste acabar; "
        f"'data:aniversario' = a conta faz aniversário; 'origem:<origem>' = lead novo vindo de: {listing(SOURCES.items())}.\n"
        "- 'respondeu:qualquer' = respondeu no WhatsApp (até 7 dias depois). 'filtro:1' = atende a um filtro: "
        "informe filter {states: [UF], coffee: [Arábica, Conilon], area_min, area_max (hectares), stages, sources, "
        "tags}; vale pelo menos um critério; entra quem atende e sai quem deixa de atender.\n"
        f"- Usos: {listing((k, v[1]) for k, v in USES.items())}.\n\n"
        "PASSOS (steps, em ordem)\n"
        "- Mensagem: {type: email|whatsapp, subject, body, cta_label, cta_destination}. WhatsApp não tem subject. "
        f"Destinos do botão: {', '.join(DESTINATIONS)}. Use {{nome}}, {{fazenda}} e {{cidade}} no texto.\n"
        "- Avisar a equipe (vira tarefa): {type: equipe, subject (o que fazer), body (detalhes), who (responsável, "
        "opcional), due (prazo em dias 0-30), nowait (true = a régua segue sem esperar a tarefa)}.\n"
        "- {type: esperar, days 1-60}.\n"
        "- Pergunta Sim/Não: {type: se, cond, yes: [passos], no: [passos]} (um dos lados pode ficar vazio).\n"
        "- Esperar até acontecer: {type: ate, cond, days 1-30 (prazo máximo), yes: [passos se aconteceu], "
        "no: [passos se o prazo acabou]}.\n"
        "- Dividir em grupos (teste A/B): {type: dividir, groups: [{label, pct}, ...] (2 ou 3 grupos somando 100), "
        "a: [passos], b: [passos], c: [passos], by: clicaram|abriram|responderam, days 3-60 (quando escolher o "
        "vencedor)}.\n"
        "- Ações: {type: etapa, stage} muda a etapa de quem não tem conta; {type: etiqueta, tag, remove} põe ou tira "
        "uma etiqueta; {type: teste, days 1-14} estende o teste grátis; {type: regua, flow} passa para outra régua "
        "(só como último passo de uma lista).\n"
        f"- Perguntas (se): {listing(CONDITIONS.items())}; também 'usou:<uso>', 'etapa:<etapa>' e 'etiqueta:<texto>'.\n"
        f"- Esperar até (ate): {listing(UNTIL.items())}; também 'usou:<uso>', 'etapa:<etapa>' e 'etiqueta:<texto>'.\n"
        + (f"- Etiquetas que já existem: {', '.join(tags[:30])}.\n" if tags else "")
        + (f"- Réguas ligadas para onde dá para passar a pessoa: {listing(others[:20])}.\n" if others else
           "- Não há outra régua ligada: não use {type: regua}.\n")
        + "\nCONFIGURAÇÕES (settings)\n"
        f"- goal (meta, o resultado que a régua busca): {listing(GOALS.items())}; ou 'usou:<uso>'.\n"
        f"- exits (também sai quando, opcional): {listing(EXITS.items())}.\n\n"
        "REGRAS\n"
        f"- No máximo {MAX_STEPS} passos na linha principal e {MAX_TOTAL} ao todo; perguntas e divisões uma dentro "
        f"da outra até {MAX_DEPTH} níveis.\n"
        "- Nunca duas mensagens seguidas sem um esperar entre elas. Use pergunta, esperar até ou divisão só quando "
        "o pedido pedir um caminho diferente para cada pessoa ou um teste.\n"
        "- Textos curtos, sem preço, desconto ou promessa.\n\n"
        "Responda só com o JSON."
    )
    system = f"Você monta réguas de relacionamento do SiSFarm. {writer.PRODUCT} {writer.RULES}"
    error = ""
    for attempt in range(2):  # se a primeira vier fora das regras, a IA corrige uma vez
        prompt = brief if not error else (f"{brief}\n\nSua resposta anterior veio fora das regras: {error}. "
                                           "Corrija e responda só com o JSON.")
        data = writer.parse_json(writer.complete(system, prompt))
        if not data:
            error = "não era um JSON que dê para ler"
            continue
        try:
            return create(db, data, by_email=by_email, origin="ia")
        except ValueError as exc:
            error = str(exc)
    if error == "não era um JSON que dê para ler":
        raise ValueError("A IA não devolveu uma régua que dê para ler. Tente pedir de outro jeito.")
    raise ValueError(f"A IA montou uma régua fora das regras ({error}). Peça de novo ou crie à mão.")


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
            steps.append({"type": "se", "cond": st.cond, "yes": [m for m in (_msg_def(st.yes),) if m],
                          "no": [m for m in (_msg_def(st.no),) if m]})
        else:
            steps.append(_msg_def(st))
    data = {"name": flow.name, "description": flow.description, "trigger": flow.trigger, "steps": steps}
    if flow.season:
        month, first, last, coffee, stages = flow.season
        data["season"] = {"month": month, "from": first, "to": last, "coffee": coffee, "stages": list(stages)}
    return data


GALLERY = {"lead_novo": "atrair", "teste": "teste", "teste_sem_talhao": "teste", "cobranca": "cobranca",
           "risco": "voltar", "cancelou_90": "voltar", "calendario": "calendario"}
GALLERY_LABELS = {"atrair": "Atrair", "teste": "Teste grátis", "cobranca": "Cobrança", "voltar": "Voltar a usar",
                  "calendario": "Calendário do café"}
_SAMPLE = {"nome": "Pedro", "fazenda": "Fazenda São José", "cidade": "Patrocínio"}
_KIND = {"email": "E-mail", "whatsapp": "WhatsApp", "equipe": "Avisar a equipe"}


def _preview(steps: list, depth: int = 0, out: list | None = None) -> tuple[list, int]:
    """Desenho resumido para a galeria: uma linha por passo (com recuo nos ramos) e quantos dias a régua leva."""
    out = [] if out is None else out
    days = 0
    for st in steps or []:
        kind = st.get("type")
        if kind == "esperar":
            n = int(st.get("days") or 0)
            days += n
            out.append({"k": "esperar", "t": f"Esperar {n} {'dia' if n == 1 else 'dias'}", "d": depth})
        elif kind == "dividir":
            groups = st.get("groups") or []
            out.append({"k": "dividir", "t": "Dividir em grupos · " + " / ".join(f"{g.get('pct')}%" for g in groups),
                        "d": depth})
            best = 0
            for letter, g in zip(SPLIT_LETTERS, groups):
                out.append({"k": "lado", "t": f"Grupo {letter.upper()}", "d": depth + 1, "s": "yes"})
                _, n = _preview(st.get(letter) or [], depth + 1, out)
                best = max(best, n)
            days += best
        elif kind in ("se", "ate"):
            label = condition_label(st.get("cond")) or "Pergunta" if kind == "se" else \
                f"Esperar até: {until_label(st.get('cond')) or ''}".rstrip(": ")
            out.append({"k": kind, "t": label, "d": depth})
            best = 0
            for side, word in (("yes", "Sim"), ("no", "Não")):
                out.append({"k": "lado", "t": word, "d": depth + 1, "s": side})
                _, n = _preview(st.get(side) or [], depth + 1, out)
                best = max(best, n)
            days += best + (int(st.get("days") or 0) if kind == "ate" else 0)
        elif kind == "teste":
            out.append({"k": "acao", "t": f"Estender o teste grátis em {st.get('days')} dias", "d": depth})
        elif kind == "regua":
            out.append({"k": "acao", "t": f"Passar para a régua {st.get('name') or st.get('flow')}", "d": depth})
        elif kind == "etapa":
            out.append({"k": "acao", "t": f"Mudar a etapa para {STAGES.get(st.get('stage'), '')}", "d": depth})
        elif kind == "etiqueta":
            verb = "Tirar" if st.get("remove") else "Colocar"
            out.append({"k": "acao", "t": f"{verb} a etiqueta “{st.get('tag')}”", "d": depth})
        elif kind in _KIND:
            title = re.sub(r"^(?:(?:oi|olá|bom dia),?\s*)?\{nome\}[!,.]?\s*", "", st.get("subject") or st.get("body") or "",
                           flags=re.I)
            title = re.sub(r"\{(\w+)\}", lambda x: _SAMPLE.get(x.group(1), ""), title).strip()
            out.append({"k": kind, "t": f"{_KIND[kind]} · {title[:90]}" if title else _KIND[kind], "d": depth})
    return out, days


def ready_options() -> list[dict]:
    """Réguas prontas da SiSFarm que dão para copiar (as que o editor entende), com o resumo para a galeria."""
    from app.services.marketing.flows import FLOWS, iter_messages

    out = []
    for flow in FLOWS:
        if not is_trigger(flow.trigger):
            continue
        msgs = sum(1 for _ in iter_messages(flow))
        data = definition_of(flow) or {}
        lines, days = _preview(data.get("steps") or [])
        counts = {}
        for _key, m in iter_messages(flow):
            counts[m.channel] = counts.get(m.channel, 0) + 1
        out.append({"key": flow.key, "name": flow.name, "description": flow.description,
                    "trigger": flow.trigger_label, "messages": msgs, "days": max(1, days),
                    "group": GALLERY.get(flow.trigger, "atrair"), "counts": counts, "lines": lines})
    return out
