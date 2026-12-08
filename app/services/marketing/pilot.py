"""Nível Piloto: testa um assunto alternativo em cada e-mail da régua e propõe a troca quando ele ganha.

A IA escreve o assunto B (writer.subject_variant); metade das pessoas recebe A e metade B. Com envios suficientes,
se B abrir bem mais, nasce uma sugestão no Relatório da IA. Nada muda no texto oficial sem a sua aprovação.
"""

from __future__ import annotations

from datetime import timedelta

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models.marketing import MarketingFlow, MarketingMessage, MarketingSuggestion
from app.services.marketing import flows, writer
from app.services.marketing.common import now

MIN_SENT = 15  # envios por versão antes de comparar
MIN_GAIN = 0.05  # B precisa abrir pelo menos 5 pontos a mais
WINDOW = timedelta(days=90)


def _rates(db: Session, row: MarketingFlow, key: str) -> dict[str, tuple[int, int]]:
    rows = db.execute(select(MarketingMessage.variant, func.count(MarketingMessage.id),
                             func.count(MarketingMessage.opened_at)).where(
        MarketingMessage.flow_id == row.id, MarketingMessage.step_key == key, MarketingMessage.status == "enviada",
        MarketingMessage.variant.in_(("A", "B")), MarketingMessage.sent_at >= now() - WINDOW,
    ).group_by(MarketingMessage.variant)).all()
    return {variant: (sent, opened) for variant, sent, opened in rows}


MIN_SPLIT = 20  # envios por grupo antes de apontar um vencedor


def _split_winners(db: Session) -> int:
    """Dividir em grupos: passado o prazo, o grupo que foi melhor vira sugestão no Relatório da IA."""
    made = 0
    for row in db.scalars(select(MarketingFlow).where(MarketingFlow.active.is_(True))):
        flow = flows.flow_for(row)
        if flow is None or not row.definition:
            continue
        for key, info in flows.split_stats(db, row, flow).items():
            if info["chosen"] or info["left"] > 0 or not info["leader"]:
                continue
            if min(g["enviadas"] for g in info["groups"]) < MIN_SPLIT:
                continue
            best = next(g for g in info["groups"] if g["letter"] == info["leader"])
            others = " e ".join(f"{g['rate']}% do {g['name']}" for g in info["groups"] if g is not best)
            label = flows.SPLIT_BY.get(info["by"], "Cliques").lower()
            proposed = info["leader"].upper()
            if db.scalar(select(MarketingSuggestion.id).where(
                    MarketingSuggestion.flow_id == row.id, MarketingSuggestion.step_key == key,
                    MarketingSuggestion.field == "grupo", MarketingSuggestion.proposed == proposed).limit(1)):
                continue
            db.add(MarketingSuggestion(
                flow_id=row.id, step_key=key, field="grupo",
                current=" / ".join(f"{g['name']} {g['pct']}%" for g in info["groups"])[:200], proposed=proposed,
                reason=f"O {best['name']} teve {best['rate']}% de {label} contra {others}.", created_at=now()))
            made += 1
            db.flush()
    return made


def tick(db: Session) -> dict:
    """Prepara assuntos B que faltam e avalia os testes. Chamado na rodada do Marketing."""
    summary = {"novos_testes": 0, "sugestoes": _split_winners(db)}
    for row in db.scalars(select(MarketingFlow).where(MarketingFlow.active.is_(True), MarketingFlow.level == "piloto")):
        flow = flows.flow_for(row)
        if flow is None:
            continue
        for key, step in flows.iter_messages(flow):
            if step.channel != "email":
                continue
            subject, body = flows.step_text(row, key, step)
            alternative = flows.subject_b(row, key)
            if not alternative:
                if writer.available():
                    proposed = writer.subject_variant(subject, body)
                    if proposed:
                        flows.set_override(row, key, subject_b=proposed)
                        summary["novos_testes"] += 1
                continue
            rates = _rates(db, row, key)
            (sent_a, open_a), (sent_b, open_b) = rates.get("A", (0, 0)), rates.get("B", (0, 0))
            if min(sent_a, sent_b) < MIN_SENT:
                continue
            rate_a, rate_b = open_a / sent_a, open_b / sent_b
            if rate_b - rate_a >= MIN_GAIN:
                if _propose(db, row, key, subject, alternative, rate_a, rate_b, sent_a + sent_b):
                    summary["sugestoes"] += 1
            elif rate_a - rate_b >= MIN_GAIN:
                flows.set_override(row, key, subject_b=None)  # B perdeu: o atual fica e a IA tenta outro depois
    db.flush()
    return summary


def _propose(db: Session, row: MarketingFlow, key: str, current: str, proposed: str, rate_a: float, rate_b: float,
             total: int) -> bool:
    exists = db.scalar(select(MarketingSuggestion.id).where(
        MarketingSuggestion.flow_id == row.id, MarketingSuggestion.step_key == key,
        MarketingSuggestion.proposed == proposed[:200]).limit(1))
    if exists:
        return False
    db.add(MarketingSuggestion(
        flow_id=row.id, step_key=key, field="subject", current=current[:200], proposed=proposed[:200],
        reason=(f"O assunto novo abriu {round(rate_b * 100)}% contra {round(rate_a * 100)}% do atual "
                f"({total} e-mails enviados)."), created_at=now()))
    return True


def pending(db: Session) -> list[MarketingSuggestion]:
    return db.scalars(select(MarketingSuggestion).where(MarketingSuggestion.status == "pendente")
                      .order_by(MarketingSuggestion.created_at.desc())).all()


def decide(db: Session, suggestion: MarketingSuggestion, apply: bool, *, by_email: str | None) -> MarketingSuggestion:
    if suggestion.status != "pendente":
        raise ValueError("Esta sugestão já foi decidida.")
    suggestion.status = "aplicada" if apply else "descartada"
    suggestion.decided_by_email, suggestion.decided_at = by_email, now()
    row = suggestion.flow
    if suggestion.field == "grupo":
        if apply:
            flows.set_split_choice(row, suggestion.step_key, suggestion.proposed.lower())
        db.flush()
        return suggestion
    if apply:
        flows.set_override(row, suggestion.step_key, subject=suggestion.proposed, subject_b=None)
    else:
        flows.set_override(row, suggestion.step_key, subject_b=None)
    db.flush()
    return suggestion


def step_label(suggestion: MarketingSuggestion) -> str:
    flow = flows.flow_for(suggestion.flow)
    return flow.name if flow else "Régua"
