"""Réguas automáticas: catálogo (passos e textos) e o motor que anda com cada lead.

Fase 1: só o nível "Sugere". Quando a régua chega num envio, a mensagem fica pendente no Relatório da IA e a
régua espera a decisão (aprovar ou descartar) antes de seguir. Toda régua começa desligada: ligar é aprovar.
"""

from __future__ import annotations

import secrets
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Callable

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.marketing import MarketingEnrollment, MarketingFlow, MarketingLead, MarketingMessage
from app.services.marketing import customers
from app.services.marketing import leads as lead_svc
from app.services.marketing.common import aware, now


@dataclass(frozen=True)
class Msg:
    channel: str  # email | whatsapp | equipe
    subject: str
    body: str
    cta: tuple[str, str] | None = None  # (texto do botão, destino)

    @property
    def kind(self) -> str:
        return self.channel


@dataclass(frozen=True)
class Wait:
    days: int = 0
    trial_day: int | None = None  # esperar até o dia N do teste
    kind: str = "esperar"


@dataclass(frozen=True)
class If:
    cond: str
    label: str
    yes: Msg | None
    no: Msg | None
    kind: str = "se"


@dataclass(frozen=True)
class Flow:
    key: str
    name: str
    description: str
    trigger: str
    trigger_label: str
    stop_label: str
    steps: tuple = field(default_factory=tuple)
    tone: str = "brand"


W = "Oi, {nome}!"
FLOWS: tuple[Flow, ...] = (
    Flow(
        "boas_vindas", "Boas-vindas ao lead", "Para quem deixou contato, mas ainda não começou o teste.",
        "lead_novo", "Entrou como lead", "Começou o teste ou pediu para sair",
        (
            Msg("email", "{nome}, o SiSFarm em 3 minutos",
                W + " Obrigado pelo interesse no SiSFarm.\n\nO SiSFarm junta num lugar só o que hoje fica em caderno e "
                "planilha: talhões, adubação, estoque, colheita, custos e vendas do café. Funciona no computador e no "
                "celular.\n\nDá para testar 14 dias sem pagar nada.", ("Começar o teste grátis", "teste")),
            Wait(days=3),
            If("clicou", "Clicou em algum link?",
               Msg("email", "{nome}, quer ver por onde começar?",
                   W + " Vi que você deu uma olhada no SiSFarm. O jeito mais fácil de começar é cadastrar a fazenda "
                   "e um talhão: leva poucos minutos e você já vê o custo por hectare aparecer.",
                   ("Começar agora", "teste")),
               Msg("whatsapp", "",
                   W + " Aqui é do SiSFarm. Ficou alguma dúvida sobre o sistema? Posso te mostrar como ele funciona "
                   "na sua fazenda.", ("Ver o SiSFarm", "inicio"))),
        ),
    ),
    Flow(
        "teste_gratis", "Teste grátis (14 dias)", "Acompanha quem começou o teste até a assinatura.",
        "teste", "Começou o teste grátis", "Assinou, saiu do teste ou pediu para sair",
        (
            Msg("email", "Bem-vindo ao SiSFarm, {nome}! Comece pelo seu talhão",
                W + " Seu teste grátis começou. Para aproveitar bem, comece cadastrando um talhão da {fazenda}: com "
                "ele o SiSFarm já calcula área, custo e produção.", ("Abrir o SiSFarm", "entrar")),
            Wait(days=2),
            If("sem_talhao", "Ainda não cadastrou nenhum talhão?",
               Msg("whatsapp", "",
                   W + " Vi que você ainda não cadastrou o primeiro talhão. Quer ajuda? Respondo por aqui mesmo.",
                   ("Abrir o SiSFarm", "entrar")),
               Msg("email", "{nome}, agora lance uma adubação",
                   W + " Seus talhões já estão no SiSFarm. Lance uma adubação e veja o estoque baixar sozinho e o "
                   "custo entrar no talhão.", ("Lançar adubação", "entrar"))),
            Wait(trial_day=10),
            Msg("whatsapp", "",
                W + " Seu teste do SiSFarm está chegando ao fim. Quer ajuda para escolher o plano? É só responder.",
                ("Ver os planos", "planos")),
            Wait(trial_day=13),
            Msg("email", "{nome}, seu teste acaba amanhã",
                W + " Seu teste grátis termina amanhã. Para continuar com tudo o que você já lançou, escolha um plano.",
                ("Escolher meu plano", "planos")),
        ),
    ),
    Flow(
        "ativacao", "Ativação", "Ajuda quem está no teste e não cadastrou talhão em 3 dias.",
        "teste_sem_talhao", "3 dias de teste sem talhão", "Cadastrou o primeiro talhão",
        (
            Msg("whatsapp", "",
                W + " Posso te ajudar a cadastrar a {fazenda} no SiSFarm? Leva poucos minutos e eu te guio por aqui.",
                ("Abrir o SiSFarm", "entrar")),
        ),
    ),
    Flow(
        "cartao_recusado", "Cartão recusado", "Avisa o assinante quando a cobrança não passa.",
        "cobranca", "Cobrança em atraso no Asaas ou Mercado Pago", "Pagamento em dia",
        (
            Msg("email", "{nome}, não conseguimos cobrar sua assinatura",
                W + " A cobrança da sua assinatura do SiSFarm não passou. Para não perder o acesso, confira o cartão "
                "ou a forma de pagamento.", ("Conferir pagamento", "entrar")),
            Wait(days=2),
            Msg("whatsapp", "",
                W + " Só lembrando: a cobrança do SiSFarm ainda está em aberto. Se precisar de ajuda, me chame aqui.",
                ("Conferir pagamento", "entrar")),
        ),
        tone="warn",
    ),
    Flow(
        "risco", "Risco de cancelamento", "Assinante que ficou 10 dias sem entrar no SiSFarm.",
        "risco", "10 dias sem entrar no SiSFarm", "Voltou a usar",
        (
            Msg("whatsapp", "",
                W + " Sentimos sua falta no SiSFarm. Posso te ajudar a lançar alguma coisa da fazenda?",
                ("Abrir o SiSFarm", "entrar")),
            Wait(days=5),
            If("voltou", "Voltou a entrar?", None,
               Msg("equipe", "Ligar para {nome} ({fazenda})",
                   "Assinante há mais de 15 dias sem entrar no SiSFarm. Vale uma ligação da equipe.")),
        ),
        tone="warn",
    ),
    Flow(
        "reativacao", "Reativação", "Convida quem cancelou a voltar, 90 dias depois, sem insistir.",
        "cancelou_90", "90 dias depois de cancelar", "Voltou a assinar ou pediu para sair",
        (
            Msg("email", "{nome}, veja o que mudou no SiSFarm",
                W + " Faz um tempo que você usou o SiSFarm. Nesse período o sistema ganhou novidades para o dia a dia "
                "da fazenda de café. Se quiser, seus dados continuam guardados.", ("Ver novidades", "inicio")),
        ),
    ),
    Flow(
        "florada", "Calendário do café: florada", "Assunto de outubro para quem tem café Arábica.",
        "florada", "1º a 15 de outubro, para leads e testes de café Arábica", "Começou o teste, assinou ou saiu",
        (
            Msg("email", "{nome}, a florada chegou: hora de planejar a adubação",
                W + " Com a florada, começa o planejamento da adubação. No SiSFarm você monta a agenda por talhão e "
                "o estoque baixa sozinho a cada aplicação.", ("Ver como funciona", "inicio")),
            Wait(days=7),
            Msg("whatsapp", "", W + " Quer montar a agenda de adubação da {fazenda} no SiSFarm? Te mostro por aqui.",
                ("Ver o SiSFarm", "inicio")),
        ),
        tone="calendar",
    ),
)
BY_KEY = {flow.key: flow for flow in FLOWS}


def ensure(db: Session) -> dict[str, MarketingFlow]:
    """Garante uma linha por régua do catálogo (desligada, nível Sugere)."""
    rows = {row.key: row for row in db.scalars(select(MarketingFlow))}
    for flow in FLOWS:
        if flow.key not in rows:
            rows[flow.key] = MarketingFlow(key=flow.key, active=False, level="sugere")
            db.add(rows[flow.key])
    db.flush()
    return rows


def set_active(db: Session, key: str, active: bool, *, by_email: str | None) -> MarketingFlow:
    rows = ensure(db)
    row = rows.get(key)
    if row is None:
        raise ValueError("Régua não encontrada.")
    row.active = active
    if active:
        row.approved_at = now()
        row.approved_by_email = by_email
    else:
        for enrollment in db.scalars(select(MarketingEnrollment).where(
                MarketingEnrollment.flow_id == row.id, MarketingEnrollment.status == "ativa")):
            _finish(db, enrollment, "Régua desligada")
    db.flush()
    return row


# ---------- gatilhos e condições ----------

def _matches(db: Session, flow: Flow, lead: MarketingLead, facts: customers.Facts) -> bool:
    moment = now()
    changed = aware(lead.stage_changed_at) or aware(lead.created_at) or moment
    if flow.trigger == "lead_novo":
        return lead.stage == "lead" and moment - (aware(lead.created_at) or moment) <= timedelta(days=7)
    if flow.trigger == "teste":
        return lead.stage == "teste"
    if flow.trigger == "teste_sem_talhao":
        return lead.stage == "teste" and moment - changed >= timedelta(days=3) and not facts.has_plot(lead)
    if flow.trigger == "cobranca":
        return lead.stage in ("assinante", "risco") and facts.overdue(lead)
    if flow.trigger == "risco":
        return lead.stage == "risco"
    if flow.trigger == "cancelou_90":
        return lead.stage == "cancelou" and timedelta(days=90) <= moment - changed <= timedelta(days=120)
    if flow.trigger == "florada":
        local = moment.date()
        return (local.month == 10 and local.day <= 15 and lead.stage in ("lead", "teste")
                and "Arábica" in (lead.coffee_type or ""))
    return False


def _should_stop(flow: Flow, lead: MarketingLead, facts: customers.Facts) -> str | None:
    if lead.unsubscribed_at is not None:
        return "Pediu para sair da lista"
    stop = {
        "boas_vindas": lead.stage != "lead",
        "teste_gratis": lead.stage != "teste",
        "ativacao": lead.stage != "teste" or facts.has_plot(lead),
        "cartao_recusado": not facts.overdue(lead),
        "risco": lead.stage != "risco",
        "reativacao": lead.stage != "cancelou",
        "florada": lead.stage not in ("lead", "teste"),
    }.get(flow.key, False)
    return flow.stop_label if stop else None


def _condition(db: Session, cond: str, lead: MarketingLead, facts: customers.Facts) -> bool:
    if cond == "clicou":
        from app.models.marketing import MarketingEvent

        return bool(db.scalar(select(MarketingEvent.id).where(
            MarketingEvent.lead_id == lead.id, MarketingEvent.kind.in_(("clique", "link"))).limit(1)))
    if cond == "sem_talhao":
        return not facts.has_plot(lead)
    if cond == "voltou":
        return lead.stage == "assinante"
    return False


# ---------- motor ----------

def run(db: Session, facts: customers.Facts | None = None) -> dict:
    """Coloca leads nas réguas ligadas e anda com quem está na vez. Devolve um resumo."""
    facts = facts or customers.Facts(db)
    rows = ensure(db)
    summary = {"inscritos": 0, "mensagens": 0, "encerradas": 0}
    active = [(BY_KEY[key], row) for key, row in rows.items() if row.active and key in BY_KEY]
    if active:
        enrolled = {(e.lead_id, e.flow_id) for e in db.scalars(select(MarketingEnrollment))}
        leads = db.scalars(select(MarketingLead).where(
            MarketingLead.unsubscribed_at.is_(None), MarketingLead.automations_paused.is_(False))).all()
        for lead in leads:
            for flow, row in active:
                if (lead.id, row.id) not in enrolled and _matches(db, flow, lead, facts):
                    db.add(MarketingEnrollment(lead_id=lead.id, flow_id=row.id, step=0, status="ativa",
                                               next_run_at=now(), started_at=now()))
                    lead_svc.record(db, lead, "ia", f"Entrou na régua {flow.name}", flow.trigger_label, signal=False)
                    summary["inscritos"] += 1
        db.flush()
    due = db.scalars(select(MarketingEnrollment).where(
        MarketingEnrollment.status == "ativa", MarketingEnrollment.next_run_at <= now())).all()
    for enrollment in due:
        result = advance(db, enrollment, facts)
        summary["mensagens"] += result == "mensagem"
        summary["encerradas"] += result == "fim"
    db.flush()
    return summary


def advance(db: Session, enrollment: MarketingEnrollment, facts: customers.Facts) -> str:
    flow = BY_KEY.get(enrollment.flow.key)
    lead = enrollment.lead
    if flow is None or not enrollment.flow.active:
        _finish(db, enrollment, "Régua desligada")
        return "fim"
    reason = _should_stop(flow, lead, facts)
    if reason:
        _finish(db, enrollment, reason)
        return "fim"
    if lead.automations_paused:
        enrollment.next_run_at = now() + timedelta(hours=6)
        return "pausa"
    waiting = db.scalar(select(MarketingMessage.id).where(
        MarketingMessage.enrollment_id == enrollment.id, MarketingMessage.status == "pendente").limit(1))
    if waiting:
        enrollment.next_run_at = None  # volta a andar quando a mensagem for decidida
        return "aguarda"
    while enrollment.step < len(flow.steps):
        step = flow.steps[enrollment.step]
        enrollment.step += 1
        if isinstance(step, Wait):
            if step.trial_day is not None:
                start = aware(lead.stage_changed_at) or now()
                target = start + timedelta(days=step.trial_day)
                if target > now():
                    enrollment.next_run_at = target
                    return "espera"
                continue
            enrollment.next_run_at = now() + timedelta(days=step.days)
            return "espera"
        if isinstance(step, If):
            step = step.yes if _condition(db, step.cond, lead, facts) else step.no
            if step is None:
                continue
        if isinstance(step, Msg):
            if _prepare(db, enrollment, flow, step, lead):
                enrollment.next_run_at = None
                return "mensagem"
    _finish(db, enrollment, "Chegou ao fim da régua")
    return "fim"


def _prepare(db: Session, enrollment: MarketingEnrollment, flow: Flow, step: Msg, lead: MarketingLead) -> bool:
    if step.channel == "email" and not lead.email:
        lead_svc.record(db, lead, "ia", f"Pulou um e-mail da régua {flow.name}", "A pessoa não tem e-mail", signal=False)
        return False
    if step.channel == "whatsapp" and not lead.phone:
        lead_svc.record(db, lead, "ia", f"Pulou um WhatsApp da régua {flow.name}", "A pessoa não tem telefone",
                        signal=False)
        return False
    values = personal_values(lead)
    message = MarketingMessage(
        lead_id=lead.id, flow_id=enrollment.flow_id, enrollment_id=enrollment.id, channel=step.channel,
        subject=step.subject.format_map(values)[:200], body=step.body.format_map(values),
        cta_label=step.cta[0] if step.cta else None, cta_destination=step.cta[1] if step.cta else None,
        status="pendente", token=secrets.token_urlsafe(18), created_at=now(),
    )
    db.add(message)
    db.flush()
    return True


class _Defaults(dict):
    def __missing__(self, key):
        return ""


def personal_values(lead: MarketingLead) -> _Defaults:
    from app.services.marketing.common import first_name

    return _Defaults(nome=first_name(lead.name) or "tudo bem", cidade=lead.city or "sua região",
                     fazenda=lead.farm_name or "sua fazenda")


def _finish(db: Session, enrollment: MarketingEnrollment, reason: str) -> None:
    enrollment.status = "encerrada"
    enrollment.stop_reason = reason[:120]
    enrollment.finished_at = now()
    enrollment.next_run_at = None
    for message in db.scalars(select(MarketingMessage).where(
            MarketingMessage.enrollment_id == enrollment.id, MarketingMessage.status.in_(("pendente", "agendada")))):
        message.status = "cancelada"
        message.hold_reason = reason[:160]


def resume_after_decision(db: Session, message: MarketingMessage) -> None:
    if message.enrollment_id:
        enrollment = db.get(MarketingEnrollment, message.enrollment_id)
        if enrollment is not None and enrollment.status == "ativa":
            enrollment.next_run_at = now()
