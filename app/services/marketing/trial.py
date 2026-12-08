"""“Testar com um lead”: mostra o que a régua faria com uma pessoa, passo a passo, sem gravar nem enviar nada.

Usa as mesmas regras do motor (gatilho, parada, condições do "Se", ajustes aprovados, assunto em teste do Piloto,
conferência de textos, limite semanal). As condições são avaliadas com os dados de hoje; o caminho real pode mudar
se a pessoa fizer algo no meio do caminho.
"""

from __future__ import annotations

from datetime import timedelta

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.marketing import MarketingEnrollment, MarketingFlow, MarketingLead
from app.services.marketing import checks, customers, flows
from app.services.marketing.common import CHANNELS, DESTINATIONS, LEVELS, aware, now

CHANNEL = {**CHANNELS, "equipe": "Avisar a equipe"}


def _day(offset: float) -> str:
    days = int(offset)
    return "No dia em que entra" if days == 0 else f"Dia {days}"


def run(db: Session, row: MarketingFlow, lead: MarketingLead, weekly_limit: int = 3) -> dict:
    from app.services.marketing.messages import sent_last_week

    flow = flows.flow_for(row)
    if flow is None:
        raise ValueError("Régua não encontrada.")
    facts = customers.Facts(db)
    values = flows.personal_values(lead)
    notes: list[str] = []
    matches = flows._matches(db, flow, lead, facts)
    enrolled = db.scalar(select(MarketingEnrollment).where(
        MarketingEnrollment.lead_id == lead.id, MarketingEnrollment.flow_id == row.id)
        .order_by(MarketingEnrollment.started_at.desc()).limit(1))
    if lead.unsubscribed_at is not None:
        entry = ("err", "Não entraria: a pessoa pediu para sair da lista.")
    elif lead.automations_paused:
        entry = ("warn", "Não entraria agora: as automações estão pausadas para esta pessoa.")
    elif enrolled is not None and enrolled.status == "ativa":
        entry = ("info", f"Já está nesta régua (passo {enrolled.step} de {len(flow.steps)}).")
    elif enrolled is not None and row.id is not None and flows._blocks(flow, enrolled):
        entry = ("info", "Já passou por esta régua; ela não entra de novo agora.")
    elif matches:
        entry = ("ok", f"Entraria na próxima rodada: {flow.trigger_label.lower()}.")
    else:
        entry = ("warn", f"Hoje não entraria. A régua começa quando: {flow.trigger_label.lower()}.")
    stop = flows._should_stop(flow, lead, facts, db) if matches else None
    if stop and lead.unsubscribed_at is None:
        notes.append(f"Com os dados de hoje a régua pararia logo no começo: {stop.lower()}.")
    if not row.active:
        notes.append("A régua está desligada: nada sai até você ligar.")
    held = sent_last_week(db, lead.id)
    if held >= weekly_limit:
        notes.append(f"A pessoa já recebeu {held} mensagens nesta semana: a primeira fica segurada até abrir vaga.")

    steps: list[dict] = []
    offset = 0.0
    start = aware(lead.stage_changed_at) or now()
    answers: dict[int, bool] = {}
    for index, step in enumerate(flow.steps):
        key = str(index)
        if isinstance(step, flows.Wait):
            if step.trial_day is not None:
                target = (start + timedelta(days=step.trial_day) - now()).total_seconds() / 86400
                gained = max(0.0, target - offset)
                offset = max(offset, target)
                steps.append({"index": index, "kind": "esperar", "title": f"Esperar até o dia {step.trial_day} do teste",
                              "when": _day(offset), "note": "" if gained else "Esse dia já passou: segue direto."})
            else:
                offset += step.days
                steps.append({"index": index, "kind": "esperar", "title": f"Esperar {step.days} dia{'s' if step.days != 1 else ''}",
                              "when": _day(offset), "note": ""})
            continue
        branch = None
        if isinstance(step, flows.If):
            answer = flows._condition(db, step.cond, lead, facts)
            answers[index] = answer
            branch = f"{step.label} Hoje: {'sim' if answer else 'não'}."
            step, key = (step.yes, f"{index}s") if answer else (step.no, f"{index}n")
            if step is None:
                steps.append({"index": index, "answer": answer, "kind": "se", "title": branch, "when": _day(offset),
                              "note": "Nesse caminho não há mensagem; a régua segue."})
                continue
        steps.append({"index": index, "answer": answers.get(index),
                      **_message(row, lead, step, key, values, offset, branch)})
    for item in steps:
        item.setdefault("step_key", None)
    return {"flow": flow, "row": row, "lead": lead, "entry": entry, "notes": notes, "steps": steps,
            "level": LEVELS.get(row.level, LEVELS["sugere"])[0], "stop_label": flow.stop_label}


def _message(row, lead, step, key, values, offset, branch) -> dict:
    subject, body = flows.step_text(row, key, step)
    cta_label, cta_dest = flows.step_cta(row, key, step)
    variant = None
    alternative = flows.subject_b(row, key) if step.channel == "email" else None
    if alternative:
        variant = "B" if lead.id % 2 else "A"
        subject = alternative if variant == "B" else subject
    item = {"kind": step.channel, "step_key": key, "channel": CHANNEL[step.channel], "when": _day(offset),
            "branch": branch, "subject": subject.format_map(values), "body": body.format_map(values),
            "cta": cta_label, "cta_to": DESTINATIONS.get(cta_dest or "", ("",))[0] if cta_label else None,
            "variant": variant, "note": ""}
    if step.channel == "email" and not lead.email:
        item["note"], item["skip"] = "Pulado: a pessoa não tem e-mail.", True
    elif step.channel == "whatsapp" and not lead.phone:
        item["note"], item["skip"] = "Pulado: a pessoa não tem telefone.", True
    elif step.channel == "equipe":
        item["note"] = "Vira uma tarefa para a equipe no Relatório da IA."
    else:
        problems = checks.problems(item["subject"], item["body"], step.channel)
        if problems:
            item["note"], item["warn"] = "A conferência seguraria: " + problems[0], True
        elif row.level == "sugere":
            item["note"] = "Espera a sua aprovação no Relatório da IA."
        else:
            item["note"] = "Sairia sozinha no próximo horário de envio."
        if variant:
            item["note"] += f" Recebe o assunto {variant} do teste do Piloto."
    return item


def search_leads(db: Session, q: str, limit: int = 8) -> list[MarketingLead]:
    q = " ".join((q or "").split())[:80]
    query = select(MarketingLead)
    if q:
        like = f"%{q.lower()}%"
        from sqlalchemy import func, or_

        query = query.where(or_(func.lower(MarketingLead.name).like(like), func.lower(MarketingLead.email).like(like),
                                func.lower(MarketingLead.farm_name).like(like)))
    return db.scalars(query.order_by(MarketingLead.score.desc(), MarketingLead.id.desc()).limit(limit)).all()
