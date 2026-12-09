"""Réguas automáticas: catálogo (passos e textos) e o motor que anda com cada lead.

Níveis: "Sugere" (a mensagem fica pendente no Relatório da IA e a régua espera a decisão), "Automática" (a mensagem
já sai agendada se passar na conferência de limites) e "Piloto" (como a Automática, e ainda testa um assunto
alternativo por e-mail; quando um assunto ganha, propõe a troca, que espera aprovação). Toda régua começa desligada
e no nível Sugere: ligar é aprovar.
"""

from __future__ import annotations

import random
import secrets
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Callable

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.marketing import MarketingEnrollment, MarketingFlow, MarketingLead, MarketingMessage
from app.services.marketing import customers
from app.services.marketing import leads as lead_svc
from app.core.timezone import get_app_timezone
from app.services.marketing import checks
from app.services.marketing.common import SOURCES, STAGES, aware, next_step_window, next_window, now


@dataclass(frozen=True)
class Msg:
    channel: str  # email | whatsapp | equipe
    subject: str
    body: str
    cta: tuple[str, str] | None = None  # (texto do botão, destino)
    look: str | None = None  # visual padrão do e-mail (capa, quadro e pré-cabeçalho), ver LOOKS
    off: bool = False  # passo desligado: a régua pula sem apagar
    window: tuple | None = None  # horário só deste passo: ("12:00", "13:30", (0, 1, 2, 3, 4, 5))
    who: str | None = None  # aviso para a equipe: quem cuida
    due: int = 0  # aviso para a equipe: prazo em dias (0 = sem prazo)
    nowait: bool = False  # aviso para a equipe: a régua segue sem esperar a tarefa ser feita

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
    yes: object  # Msg, None ou uma sequência de passos (réguas próprias)
    no: object
    kind: str = "se"


@dataclass(frozen=True)
class Until:
    """Esperar até acontecer: segue no "Sim" assim que acontece; no "Não" se passar o prazo."""
    cond: str
    label: str
    days: int
    yes: tuple = ()
    no: tuple = ()
    kind: str = "ate"


@dataclass(frozen=True)
class Split:
    """Dividir em grupos (teste A/B): cada pessoa cai num grupo por sorteio, pelo peso de cada um.
    groups: ((letra, nome, %, passos), ...). Depois de `days` dias, o melhor em `by` vira sugestão; quando você
    confirma, `chosen` guarda a letra e todo mundo novo vai por ele."""
    groups: tuple
    days: int = 14
    by: str = "clicaram"
    chosen: str | None = None
    kind: str = "dividir"


@dataclass(frozen=True)
class Act:
    """Ação sem mensagem: mudar a etapa do lead ou pôr/tirar uma etiqueta. Acontece na hora e a régua segue."""
    do: str  # etapa | etiqueta | tirar_etiqueta | teste | regua
    value: str
    name: str = ""  # "regua": nome da régua de destino (só para mostrar)
    kind: str = "acao"

    @property
    def label(self) -> str:
        return act_label(self.do, self.value, self.name)


SPLIT_LETTERS = ("a", "b", "c")
SPLIT_BY = {"clicaram": "Cliques", "abriram": "Aberturas", "responderam": "Respostas"}


def sides(step) -> tuple:
    """(letra do lado, passos) de um passo com caminhos: Sim/Não ("s"/"n") ou os grupos ("a", "b", "c")."""
    if isinstance(step, (If, Until)):
        return (("s", branch(step.yes)), ("n", branch(step.no)))
    if isinstance(step, Split):
        return tuple((g[0], branch(g[3])) for g in step.groups)
    return ()


def has_sides(step) -> bool:
    return isinstance(step, (If, Until, Split))


def pick_group(step: Split, seed: str) -> str:
    """Grupo da pessoa: o vencedor confirmado ou um sorteio pelo peso (sempre o mesmo para a mesma semente)."""
    letters = [g[0] for g in step.groups]
    if step.chosen in letters:
        return step.chosen
    roll = random.Random(seed).random() * 100
    total = 0
    for letter, _name, pct, _steps in step.groups:
        total += pct
        if roll < total:
            return letter
    return letters[-1]


def branch(value) -> tuple:
    """Os passos de um lado do Sim/Não: aceita None, um passo só (catálogo) ou uma sequência."""
    if value is None:
        return ()
    if isinstance(value, (tuple, list)):
        return tuple(value)
    return (value,)


def child_key(prefix: str, index: int) -> str:
    """Chave de um passo. Linha principal: "3". Dentro de um ramo "3s": "3s" (o 1º), "3s1", "3s2"..."""
    if not prefix:
        return str(index)
    return prefix if index == 0 else f"{prefix}{index}"


def walk(steps, prefix: str = "", depth: int = 0):
    """(chave, passo, profundidade) de todos os passos, entrando nos ramos."""
    for index, step in enumerate(steps):
        key = child_key(prefix, index)
        yield key, step, depth
        for suffix, inner in sides(step):
            yield from walk(inner, key + suffix, depth + 1)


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
    # Calendário do café: (mês, dia inicial, dia final, tipo de café ou None, etapas que entram)
    season: tuple | None = None
    # Régua própria: saídas extras (chaves de EXITS) e reentrada (dias depois de sair; None = uma vez por pessoa)
    exits: tuple = ()
    reentry_days: int | None = None
    # Régua própria: outros gatilhos que também colocam a pessoa na régua (vale um OU outro)
    also: tuple = ()
    # Nomes das campanhas e links escolhidos nos gatilhos: (("campanha:3", "Colheita 2026"), ...)
    names: tuple = ()
    # Meta da régua (chave de GOALS ou "usou:X"); None = a meta padrão do gatilho; "" = sem meta
    goal: str | None = None
    # Gatilho "Atende a um filtro": critérios guardados como tupla de pares (ver filter_match)
    filter: tuple = ()

    @property
    def triggers(self) -> tuple:
        return (self.trigger, *self.also)

    @property
    def stops(self) -> list[tuple[str, str]]:
        """(por onde entrou, quando sai) de cada gatilho: cada um traz a sua saída."""
        names = dict(self.names)
        return [((trigger_info(t, names) or (self.trigger_label,))[0],
                 self.stop_label if t == self.trigger else (trigger_info(t, names) or ("", self.stop_label))[1])
                for t in self.triggers]


W = "Oi, {nome}!"
FLOWS: tuple[Flow, ...] = (
    Flow(
        "boas_vindas", "Boas-vindas ao lead", "Para quem deixou contato, mas ainda não começou o teste.",
        "lead_novo", "Entrou como lead", "Começou o teste ou pediu para sair",
        (
            Msg("email", "{nome}, o SiSFarm em 3 minutos",
                W + " Obrigado pelo interesse no SiSFarm.\n\n"
                "## O que fica num lugar só\n"
                "- **Talhões** com área, variedade e mapa\n"
                "- **Adubação e estoque** baixando sozinho a cada aplicação\n"
                "- **Colheita, custos e vendas** do café, por safra\n\n"
                "Funciona no computador e no celular. Dá para ==testar 14 dias sem pagar nada==.", ("Começar o teste grátis", "teste"), look="boas_vindas"),
            Wait(days=3),
            If("clicou", "Clicou em algum link?",
               Msg("email", "{nome}, quer ver por onde começar?",
                   W + " Vi que você deu uma olhada no SiSFarm.\n\n"
                   "O jeito mais fácil de começar:\n"
                   "1. Cadastre a **{fazenda}**\n"
                   "2. Desenhe **um talhão** no mapa\n"
                   "3. Veja o ==custo por hectare== aparecer\n\n"
                   "Leva poucos minutos.",
                   ("Começar agora", "teste"), look="por_onde"),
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
                W + " Seu teste grátis começou. [novo]\n\n"
                "Para aproveitar bem, comece por **um talhão da {fazenda}**. Com ele o SiSFarm já calcula:\n"
                "- área e plantas por talhão\n"
                "- custo de cada adubação e serviço\n"
                "- produção e ==custo por saca== na colheita", ("Abrir o SiSFarm", "entrar"), look="teste_inicio"),
            Wait(days=2),
            If("sem_talhao", "Ainda não cadastrou nenhum talhão?",
               Msg("whatsapp", "",
                   W + " Vi que você ainda não cadastrou o primeiro talhão. Quer ajuda? Respondo por aqui mesmo.",
                   ("Abrir o SiSFarm", "entrar")),
               Msg("email", "{nome}, agora lance uma adubação",
                   W + " Seus talhões já estão no SiSFarm. [check]\n\n"
                   "## Próximo passo: a primeira adubação\n"
                   "Lance o produto e a dose. O SiSFarm faz o resto:\n"
                   "- o **estoque baixa sozinho**\n"
                   "- o **custo entra no talhão**\n"
                   "- a agenda mostra a ==próxima aplicação==", ("Lançar adubação", "entrar"), look="teste_adubacao")),
            Wait(trial_day=10),
            Msg("whatsapp", "",
                W + " Seu teste do SiSFarm está chegando ao fim. Quer ajuda para escolher o plano? É só responder.",
                ("Ver os planos", "planos")),
            Wait(trial_day=13),
            Msg("email", "{nome}, seu teste acaba amanhã",
                W + " Seu teste grátis ==termina amanhã==.\n\n"
                "Tudo o que você lançou continua guardado. Para seguir usando, é só escolher um plano.\n\n"
                "> Dúvida sobre qual plano serve para a {fazenda}? Responda este e-mail que a equipe te ajuda.",
                ("Escolher meu plano", "planos"), look="teste_fim"),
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
                W + " A cobrança da sua assinatura do SiSFarm ==não passou==.\n\n"
                "Para não perder o acesso, confira:\n"
                "- se o **cartão** está válido e com limite\n"
                "- ou troque a **forma de pagamento**\n\n"
                "Seus dados continuam guardados.", ("Conferir pagamento", "entrar"), look="cobranca"),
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
                W + " Faz um tempo que você usou o SiSFarm.\n\n"
                "## O que chegou nesse período\n"
                "- **Pezinho**, o assistente: lance falando ou digitando\n"
                "- **Nota fiscal** da venda do café direto do sistema\n"
                "- **Equipe e diárias** de quem trabalha na lavoura\n\n"
                "Se quiser voltar, ==seus dados continuam guardados==.", ("Ver novidades", "inicio"), look="reativacao"),
        ),
    ),
    Flow(
        "florada", "Calendário do café: florada", "Assunto de outubro para quem tem café Arábica.",
        "calendario", "1º a 15 de outubro · leads e testes com café Arábica", "Começou o teste, assinou ou saiu",
        (
            Msg("email", "{nome}, a florada chegou: hora de planejar a adubação",
                W + " Com a florada, começa o planejamento da adubação.\n\n"
                "No SiSFarm você:\n"
                "- monta a **agenda por talhão**\n"
                "- vê o **estoque baixar sozinho** a cada aplicação\n"
                "- acompanha o ==custo da adubação por hectare==", ("Ver como funciona", "inicio"), look="florada"),
            Wait(days=7),
            Msg("whatsapp", "", W + " Quer montar a agenda de adubação da {fazenda} no SiSFarm? Te mostro por aqui.",
                ("Ver o SiSFarm", "inicio")),
        ),
        tone="calendar", season=(10, 1, 15, "Arábica", ("lead", "teste")),
    ),
    Flow(
        "colheita_conilon", "Calendário do café: colheita do Conilon", "Assunto de abril para quem tem Conilon.",
        "calendario", "1º a 15 de abril · leads e testes com café Conilon", "Começou o teste, assinou ou saiu",
        (
            Msg("email", "{nome}, sua colheita de Conilon com nota em 3 passos",
                W + " A colheita do Conilon em {cidade} está chegando.\n\n"
                "## Colheita com nota em 3 passos\n"
                "1. Registre a **produção de cada talhão**\n"
                "2. Veja o **custo por saca** na hora\n"
                "3. Emita a ==nota da venda== direto do sistema\n\n"
                "Tudo funciona no celular.",
                ("Ver como funciona", "inicio"), look="conilon"),
            Wait(days=7),
            Msg("whatsapp", "", W + " Quer ver como registrar a colheita da {fazenda} por talhão no SiSFarm? "
                "Te mostro por aqui.", ("Ver o SiSFarm", "inicio")),
        ),
        tone="calendar", season=(4, 1, 15, "Conilon", ("lead", "teste")),
    ),
    Flow(
        "colheita_arabica", "Calendário do café: colheita do Arábica", "Assunto de maio para quem tem Arábica.",
        "calendario", "1º a 15 de maio · leads e testes com café Arábica", "Começou o teste, assinou ou saiu",
        (
            Msg("email", "{nome}, colheita do Arábica: produção por talhão sem caderno",
                W + " A colheita começa e cada talhão conta uma história.\n\n"
                "No SiSFarm você:\n"
                "- lança a **produção por talhão**, até pelo celular\n"
                "- acompanha o **custo por saca**\n"
                "- emite a ==nota da venda== quando fechar negócio",
                ("Ver como funciona", "inicio"), look="arabica"),
            Wait(days=7),
            Msg("whatsapp", "", W + " Quer ajuda para lançar a colheita da {fazenda} no SiSFarm? É só responder.",
                ("Ver o SiSFarm", "inicio")),
        ),
        tone="calendar", season=(5, 1, 15, "Arábica", ("lead", "teste")),
    ),
    Flow(
        "fechamento_safra", "Calendário do café: fechamento da safra", "Setembro: quanto custou cada saca.",
        "calendario", "15 a 30 de setembro · todos os leads, testes e assinantes", "Pediu para sair",
        (
            Msg("email", "{nome}, quanto custou cada saca nesta safra?",
                W + " Com a colheita no fim, é hora de fechar a conta da safra.\n\n"
                "No SiSFarm os custos já ficam no talhão:\n"
                "- **adubação e defensivos**\n"
                "- **equipe e diárias**\n"
                "- **colheita e vendas**\n\n"
                "Você vê o ==custo por hectare e por saca== sem planilha.",
                ("Ver o custo da safra", "entrar"), look="fechamento"),
        ),
        tone="calendar", season=(9, 15, 30, None, ("lead", "teste", "assinante")),
    ),
)
BY_KEY = {flow.key: flow for flow in FLOWS}

# Visual padrão dos e-mails prontos: pré-cabeçalho + capa e quadro da Biblioteca (pela chave). Se a peça não
# estiver mais na Biblioteca, usa a versão de fábrica; o que a pessoa personalizar no passo vale por cima.
LOOKS = {
    "boas_vindas": {"preheader": "Talhões, adubação, colheita e custos do café num lugar só.", "banner": "cafezal", "card": "teste_14_dias"},
    "por_onde": {"preheader": "Três passos e você já vê o custo por hectare.", "card": "app_no_campo"},
    "teste_inicio": {"preheader": "Seu teste começou: o primeiro passo leva 2 minutos.", "banner": "teste_comecou", "card": "dica_pezinho"},
    "teste_adubacao": {"preheader": "Estoque e custo se atualizam sozinhos.", "card": "agenda_adubacao"},
    "teste_fim": {"preheader": "Tudo o que você lançou continua guardado.", "banner": "teste_fim", "card": "atendimento_humano"},
    "cobranca": {"preheader": "Confira o cartão para não perder o acesso.", "card": "cobranca_ajuda"},
    "reativacao": {"preheader": "Seus dados continuam guardados.", "banner": "novidades", "card": "dica_pezinho"},
    "florada": {"preheader": "Monte a agenda de adubação por talhão.", "banner": "florada", "card": "agenda_adubacao"},
    "conilon": {"preheader": "Produção, custo por saca e nota da venda.", "banner": "colheita", "card": "nota_colheita"},
    "arabica": {"preheader": "Produção por talhão, sem caderno.", "banner": "colheita", "card": "app_no_campo"},
    "fechamento": {"preheader": "Custo por hectare e por saca, sem planilha.", "banner": "fechamento", "card": "fechamento_safra"},
}

# Gatilhos que uma régua pode usar (catálogo e réguas próprias): rótulo e quando ela para.
TRIGGERS = {
    "lead_novo": ("Entrou como lead (até 7 dias)", "Começou o teste ou pediu para sair"),
    "teste": ("Começou o teste grátis", "Assinou, saiu do teste ou pediu para sair"),
    "teste_sem_talhao": ("3 dias de teste sem talhão", "Cadastrou o primeiro talhão"),
    "cobranca": ("Cobrança em atraso no Asaas ou Mercado Pago", "Pagamento em dia"),
    "risco": ("10 dias sem entrar no SiSFarm", "Voltou a usar"),
    "cancelou_90": ("90 dias depois de cancelar", "Voltou a assinar ou pediu para sair"),
    "calendario": ("Data do calendário do café", "Mudou de etapa ou pediu para sair"),
}
# Saídas que a pessoa pode somar à da régua (a do gatilho, pedir para sair e responder valem sempre)
EXITS = {
    "teste": "Começou o teste grátis",
    "assinou": "Virou assinante",
    "clicou": "Clicou em algum link das mensagens",
}
# Saídas que já fazem parte do gatilho (ou que o encerrariam na hora): não aparecem como opção
EXITS_SKIP = {"lead_novo": ("teste",), "teste": ("teste", "assinou"), "cancelou_90": ("assinou",)}
CONDITIONS = {
    "clicou": "Clicou em algum link?",
    "sem_talhao": "Ainda não cadastrou nenhum talhão?",
    "voltou": "Voltou a usar o SiSFarm?",
}
# "Esperar até acontecer": o que a régua espera
UNTIL = {
    "talhao": "Cadastrar o primeiro talhão",
    "clicou": "Clicar em algum link",
    "teste": "Começar o teste grátis",
    "assinou": "Virar assinante",
}
UNTIL_CHECK = timedelta(hours=1)  # de quanto em quanto tempo a régua olha de novo enquanto espera

# O que a pessoa faz dentro do SiSFarm: (no passado, no infinitivo). A régua anota na linha do tempo do lead a
# primeira vez de cada um; quem já fazia antes de a régua começar a olhar fica marcado e não dispara o gatilho.
USES = {
    "talhao": ("Cadastrou um talhão", "cadastrar um talhão"),
    "colheita": ("Lançou uma colheita", "lançar uma colheita"),
    "adubacao": ("Lançou uma adubação", "lançar uma adubação"),
    "chuva": ("Registrou uma chuva", "registrar uma chuva"),
    "financeiro": ("Lançou uma conta no financeiro", "lançar uma conta no financeiro"),
    "equipe": ("Cadastrou a equipe de campo", "cadastrar a equipe de campo"),
    "nfe": ("Começou uma nota fiscal", "começar uma nota fiscal"),
    "pezinho": ("Conversou com o Pezinho", "conversar com o Pezinho"),
}
USE_BASE = "Já fazia antes de a régua acompanhar"
USE_FRESH = timedelta(days=7)  # "fez pela primeira vez" vale até 7 dias depois
STAGE_FRESH = timedelta(days=7)  # "passou para a etapa" vale até 7 dias depois
ACCOUNT_STAGES = ("teste", "assinante", "risco")  # conta em uso (para "N dias sem fazer")
# Meta da régua: o resultado que ela busca (aparece na Atividade). "usou:X" também vale (USES).
GOALS = {
    "teste": "Começou o teste grátis",
    "assinou": "Virou assinante",
    "voltou": "Voltou a usar o SiSFarm",
    "talhao": "Cadastrou o primeiro talhão",
    "pagou": "Pagou a cobrança",
    "clicou": "Clicou num link das mensagens",
}
GOAL_BY_TRIGGER = {"lead_novo": "teste", "teste": "assinou", "teste_sem_talhao": "talhao", "cobranca": "pagou",
                    "risco": "voltou", "cancelou_90": "assinou", "calendario": "clicou",
                    "etapa:lead": "teste", "etapa:teste": "assinou", "etapa:risco": "voltou",
                    "etapa:cancelou": "assinou", "data:fim_teste": "assinou"}
GOAL_AFTER_DAYS = 14  # quem chega à meta até 14 dias depois de sair ainda conta ("depois de sair")


def _parts(key) -> list[str]:
    return str(key or "").split(":", 2)


def _days_ok(text: str) -> bool:
    return text.isdigit() and 1 <= int(text) <= 60


def _plural(n: int, word: str = "dia") -> str:
    return f"{n} {word}{'s' if n != 1 else ''}"


CLICK_FRESH = timedelta(days=7)  # "clicou no link da campanha" vale até 7 dias depois do clique
LEAD_FRESH = timedelta(days=7)  # "veio por uma origem ou link" vale para lead de até 7 dias
REPLY_FRESH = timedelta(days=7)  # "respondeu no WhatsApp" vale até 7 dias depois da resposta
FILTER_KEY = "filtro:1"  # uma régua tem no máximo um filtro; os critérios ficam na definição
FILTER_COFFEES = ("Arábica", "Conilon")


def filter_match(criteria, lead: MarketingLead) -> bool:
    """O lead atende a todos os critérios escolhidos? (dentro de cada critério, vale qualquer opção marcada)"""
    f = dict(criteria or ())
    if not f:
        return False
    if f.get("states") and (lead.state or "").upper() not in f["states"]:
        return False
    if f.get("coffee") and not any(c in (lead.coffee_type or "") for c in f["coffee"]):
        return False
    area = float(lead.area_ha) if lead.area_ha is not None else None
    if f.get("area_min") is not None and (area is None or area < f["area_min"]):
        return False
    if f.get("area_max") is not None and (area is None or area > f["area_max"]):
        return False
    if f.get("stages") and lead.stage not in f["stages"]:
        return False
    if f.get("sources") and lead.source not in f["sources"]:
        return False
    if f.get("tags") and not any(lead_svc.has_tag(lead, t) for t in f["tags"]):
        return False
    return True


def _num(n) -> str:
    return f"{n:g}".replace(".", ",")


def filter_label(criteria) -> str:
    f = dict(criteria or ())
    parts = []
    if f.get("states"):
        parts.append(", ".join(f["states"]))
    if f.get("coffee"):
        parts.append("café " + " ou ".join(f["coffee"]))
    lo, hi = f.get("area_min"), f.get("area_max")
    if lo is not None and hi is not None:
        parts.append(f"{_num(lo)} a {_num(hi)} ha")
    elif lo is not None:
        parts.append(f"{_num(lo)} ha ou mais")
    elif hi is not None:
        parts.append(f"até {_num(hi)} ha")
    if f.get("stages"):
        parts.append(" ou ".join(STAGES[x].lower() for x in f["stages"] if x in STAGES))
    if f.get("sources"):
        parts.append("de " + " ou ".join(SOURCES[x] for x in f["sources"] if x in SOURCES))
    if f.get("tags"):
        parts.append("etiqueta " + " ou ".join(f"“{t}”" for t in f["tags"]))
    return " · ".join(parts)


def trigger_info(key, names: dict | None = None) -> tuple[str, str] | None:
    """(quando entra, quando sai) de um gatilho, inclusive os que levam escolha (ex.: "usou:colheita").
    `names`: nome das campanhas e links escolhidos, guardado na régua."""
    if key in TRIGGERS:
        return TRIGGERS[key]
    p = _parts(key)
    name = (names or {}).get(key)
    if p[0] == "campanha" and len(p) == 2 and p[1].isdigit():
        return (f"Clicou no link da campanha “{name}”" if name else "Clicou no link de uma campanha",
                "Pediu para sair da lista")
    if p[0] == "origem" and len(p) == 2 and p[1] in SOURCES:
        return f"Lead novo vindo de {SOURCES[p[1]]}", "Pediu para sair da lista"
    if p[0] == "link" and len(p) == 2 and p[1].isdigit():
        return (f"Lead novo pelo link “{name}”" if name else "Lead novo por um link rastreável",
                "Pediu para sair da lista")
    if p[0] == "respondeu" and len(p) == 2 and (p[1] == "qualquer" or p[1].isdigit()):
        if p[1] == "qualquer":
            return "Respondeu no WhatsApp", "Pediu para sair da lista"
        return (f"Respondeu no WhatsApp à campanha “{name}”" if name else "Respondeu no WhatsApp a uma campanha",
                "Pediu para sair da lista")
    if key == FILTER_KEY:
        return (f"Atende ao filtro: {name}" if name else "Atende a um filtro"), "Deixou de atender ao filtro"
    if p[0] == "usou" and len(p) == 2 and p[1] in USES:
        return f"{USES[p[1]][0]} pela primeira vez", "Pediu para sair da lista"
    if p[0] == "nao_usou" and len(p) == 3 and p[1] in USES and _days_ok(p[2]):
        return (f"{_plural(int(p[2]))} de conta sem {USES[p[1]][1]}",
                f"{USES[p[1]][0]} ou a conta parou")
    if p[0] == "etapa" and len(p) == 2 and p[1] in STAGES:
        return f"Passou para a etapa {STAGES[p[1]]}", f"Saiu da etapa {STAGES[p[1]]}"
    if key == "data:aniversario":
        return "Aniversário da conta no SiSFarm (todo ano)", "Cancelou a assinatura"
    if p[0] == "data" and len(p) == 3 and p[1] == "fim_teste" and p[2].isdigit() and 1 <= int(p[2]) <= 14:
        n = int(p[2])
        return f"Falta{'m' if n != 1 else ''} {_plural(n)} para o teste grátis acabar", "Assinou ou o teste acabou"
    return None


ANNIVERSARY_WINDOW = 7  # o aniversário vale até 7 dias depois da data


def _anniversary(created, moment) -> bool:
    """A conta faz aniversário (1 ano ou mais) entre hoje e 7 dias atrás?"""
    if created is None:
        return False
    local = moment.astimezone(get_app_timezone()).date()
    start = created.astimezone(get_app_timezone()).date()
    for back in range(ANNIVERSARY_WINDOW + 1):
        day = local - timedelta(days=back)
        if day.year > start.year and (day.month, day.day) == (start.month, start.day if not (start.month == 2 and start.day == 29) else 28):
            return True
    return False


def is_trigger(key) -> bool:
    return trigger_info(key) is not None


def condition_label(cond) -> str | None:
    """Pergunta Sim/Não: as fixas e as que levam escolha (uso do SiSFarm, etapa, etiqueta)."""
    if cond in CONDITIONS:
        return CONDITIONS[cond]
    p = _parts(cond)
    if p[0] == "usou" and len(p) == 2 and p[1] in USES:
        return f"Já {USES[p[1]][0][0].lower()}{USES[p[1]][0][1:]}?"
    if p[0] == "etapa" and len(p) == 2 and p[1] in STAGES:
        return f"Está na etapa {STAGES[p[1]]}?"
    if p[0] == "etiqueta" and len(p) == 2 and len(lead_svc.clean_tag(p[1])) >= 2:
        return f"Tem a etiqueta “{lead_svc.clean_tag(p[1])}”?"
    return None


def until_label(cond) -> str | None:
    """"Esperar até acontecer": as fixas e as que levam escolha."""
    if cond in UNTIL:
        return UNTIL[cond]
    p = _parts(cond)
    if p[0] == "usou" and len(p) == 2 and p[1] in USES:
        inf = USES[p[1]][1]
        return inf[0].upper() + inf[1:]
    if p[0] == "etapa" and len(p) == 2 and p[1] in STAGES:
        return f"Passar para a etapa {STAGES[p[1]]}"
    if p[0] == "etiqueta" and len(p) == 2 and len(lead_svc.clean_tag(p[1])) >= 2:
        return f"Ganhar a etiqueta “{lead_svc.clean_tag(p[1])}”"
    return None


def act_label(do: str, value: str, name: str = "") -> str:
    if do == "teste":
        return f"Estender o teste grátis em {_plural(int(value))}"
    if do == "regua":
        return f"Passar para a régua {name or value}"
    if do == "etapa":
        return f"Mudar a etapa para {STAGES.get(value, value)}"
    if do == "tirar_etiqueta":
        return f"Tirar a etiqueta “{value}”"
    return f"Colocar a etiqueta “{value}”"


def is_goal(key) -> bool:
    p = _parts(key)
    return key in GOALS or (p[0] == "usou" and len(p) == 2 and p[1] in USES)


def default_goal(trigger: str) -> str:
    """Meta sugerida para um gatilho ("" = nenhuma)."""
    p = _parts(trigger)
    if trigger in GOAL_BY_TRIGGER:
        return GOAL_BY_TRIGGER[trigger]
    if p[0] == "nao_usou" and len(p) == 3 and p[1] in USES:
        return f"usou:{p[1]}"
    if p[0] in ("campanha", "origem", "link"):
        return "teste"
    return "clicou"


def goal_of(flow: Flow) -> str:
    return default_goal(flow.trigger) if flow.goal is None else flow.goal


def goal_label(key: str) -> str:
    p = _parts(key)
    if p[0] == "usou" and len(p) == 2 and p[1] in USES:
        return USES[p[1]][0]
    return GOALS.get(key, "")


def goal_met(db: Session, goal: str, lead: MarketingLead, facts: customers.Facts, since=None) -> bool:
    p = _parts(goal)
    if goal == "teste":
        return lead.stage in ("teste", "assinante")
    if goal in ("assinou", "voltou"):
        return lead.stage == "assinante"
    if goal == "talhao":
        return facts.has_plot(lead)
    if goal == "pagou":
        return not facts.overdue(lead)
    if goal == "clicou":
        return _clicked_since(db, lead, since)
    if p[0] == "usou" and len(p) == 2:
        return facts.used(lead, p[1])
    return False


def _enrolled(db: Session, flow: Flow, lead: MarketingLead, facts: customers.Facts, **values) -> MarketingEnrollment:
    """Põe a pessoa na régua. Quem já cumpre a meta ao entrar fica marcado ("ja") e não conta na Atividade."""
    enrollment = MarketingEnrollment(lead_id=lead.id, step=0, status="ativa", next_run_at=now(), started_at=now(),
                                     **values)
    goal = goal_of(flow)
    if goal and goal != "clicou" and goal_met(db, goal, lead, facts):
        enrollment.goal_step = "ja"
    db.add(enrollment)
    return enrollment


def scan_goals(db: Session, facts: customers.Facts, active: list) -> int:
    """Marca quem chegou à meta da régua: em que passo estava ou se foi nos dias seguintes à saída."""
    rules = {row.id: flow for flow, row in active if goal_of(flow)}
    if not rules:
        return 0
    limit = now() - timedelta(days=GOAL_AFTER_DAYS)
    found = 0
    for e in db.scalars(select(MarketingEnrollment).where(
            MarketingEnrollment.flow_id.in_(list(rules)), MarketingEnrollment.goal_at.is_(None),
            MarketingEnrollment.goal_step.is_(None))):
        flow = rules[e.flow_id]
        if e.status != "ativa" and (e.finished_at is None or aware(e.finished_at) < limit):
            continue
        if e.lead is None or not goal_met(db, goal_of(flow), e.lead, facts, e.started_at):
            continue
        if e.status == "ativa":
            try:
                e.goal_step = position_key(flow, e)[:60]
            except (LookupError, IndexError, ValueError):
                e.goal_step = ""
        else:
            e.goal_step = "depois"
        e.goal_at = now()
        found += 1
    return found


def flow_for(row: MarketingFlow | None) -> Flow | None:
    """A régua de uma linha: do catálogo pela chave, ou montada a partir da definição (réguas próprias)."""
    if row is None:
        return None
    if row.definition:
        from app.services.marketing.custom import build

        try:
            return build(row.key, row.definition)
        except ValueError:
            return None
    return BY_KEY.get(row.key)


def all_flows(db: Session) -> list[tuple[Flow, MarketingFlow]]:
    """Catálogo primeiro (na ordem dele) e depois as réguas próprias, das mais novas para as mais antigas."""
    rows = ensure(db)
    result = [(flow, rows[flow.key]) for flow in FLOWS]
    custom = sorted((row for row in rows.values() if row.definition), key=lambda r: r.id, reverse=True)
    result += [(flow, row) for row in custom if (flow := flow_for(row)) is not None]
    return result


def names(db: Session) -> dict[str, str]:
    return {flow.key: flow.name for flow, _ in all_flows(db)}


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

def _matches(db: Session, flow: Flow, lead: MarketingLead, facts: customers.Facts) -> str | None:
    """O gatilho pelo qual a pessoa entra na régua agora (o primeiro que valer), ou None."""
    for trigger in flow.triggers:
        if _matches_one(trigger, flow, lead, facts, db):
            return trigger
    return None


def _matches_one(trigger: str, flow: Flow, lead: MarketingLead, facts: customers.Facts,
                 db: Session | None = None) -> bool:
    moment = now()
    changed = aware(lead.stage_changed_at) or aware(lead.created_at) or moment
    p = _parts(trigger)
    if p[0] == "campanha" and len(p) == 2 and p[1].isdigit():
        return db is not None and bool(db.scalar(select(MarketingMessage.id).where(
            MarketingMessage.lead_id == lead.id, MarketingMessage.campaign_id == int(p[1]),
            MarketingMessage.clicked_at.is_not(None), MarketingMessage.clicked_at >= moment - CLICK_FRESH).limit(1)))
    if p[0] == "respondeu" and len(p) == 2:
        if db is None:
            return False
        query = select(MarketingMessage.id).where(
            MarketingMessage.lead_id == lead.id, MarketingMessage.channel == "whatsapp",
            MarketingMessage.replied_at.is_not(None), MarketingMessage.replied_at >= moment - REPLY_FRESH)
        if p[1].isdigit():
            query = query.where(MarketingMessage.campaign_id == int(p[1]))
        return bool(db.scalar(query.limit(1)))
    if trigger == FILTER_KEY:
        return filter_match(flow.filter, lead)
    if p[0] in ("origem", "link") and len(p) == 2:
        fresh = moment - (aware(lead.created_at) or moment) <= LEAD_FRESH
        if p[0] == "origem":
            return fresh and lead.source == p[1]
        return fresh and p[1].isdigit() and lead.source_link_id == int(p[1])
    if p[0] == "usou" and len(p) == 2:
        first = first_use(db, lead, p[1]) if db is not None else None
        return first is not None and moment - first <= USE_FRESH
    if p[0] == "nao_usou" and len(p) == 3 and _days_ok(p[2]):
        age = facts.account_days(lead)
        return (lead.stage in ACCOUNT_STAGES and age is not None and age >= int(p[2])
                and not facts.used(lead, p[1]))
    if p[0] == "etapa" and len(p) == 2:
        return lead.stage == p[1] and moment - changed <= STAGE_FRESH
    if trigger == "data:aniversario":
        return lead.stage in ("assinante", "risco") and _anniversary(facts.account_created(lead), moment)
    if p[0] == "data" and len(p) == 3 and p[1] == "fim_teste":
        end = facts.trial_end(lead)
        left = (end - moment.astimezone(get_app_timezone()).date()).days if end else None
        return lead.stage == "teste" and left is not None and 0 <= left <= int(p[2])
    if trigger == "lead_novo":
        return lead.stage == "lead" and moment - (aware(lead.created_at) or moment) <= timedelta(days=7)
    if trigger == "teste":
        return lead.stage == "teste"
    if trigger == "teste_sem_talhao":
        return lead.stage == "teste" and moment - changed >= timedelta(days=3) and not facts.has_plot(lead)
    if trigger == "cobranca":
        return lead.stage in ("assinante", "risco") and facts.overdue(lead)
    if trigger == "risco":
        return lead.stage == "risco"
    if trigger == "cancelou_90":
        return lead.stage == "cancelou" and timedelta(days=90) <= moment - changed <= timedelta(days=120)
    if trigger == "calendario" and flow.season:
        return in_season(flow, lead, moment)
    return False


def in_season(flow: Flow, lead: MarketingLead, moment) -> bool:
    month, first, last, coffee, stages = flow.season
    local = moment.astimezone(get_app_timezone()).date()
    if local.month != month or not first <= local.day <= last or lead.stage not in stages:
        return False
    return coffee is None or coffee in (lead.coffee_type or "")


def season_label(flow: Flow) -> str:
    month, first, last, *_ = flow.season
    return f"{first:02d}/{month:02d} a {last:02d}/{month:02d}"


def _clicked_since(db: Session, lead: MarketingLead, since) -> bool:
    from app.models.marketing import MarketingEvent

    query = select(MarketingEvent.id).where(MarketingEvent.lead_id == lead.id,
                                            MarketingEvent.kind.in_(("clique", "link")))
    if since is not None:
        query = query.where(MarketingEvent.created_at >= since)
    return bool(db.scalar(query.limit(1)))


def _extra_exit(db: Session | None, flow: Flow, lead: MarketingLead, since=None) -> str | None:
    """Saídas escolhidas na aba Configurações da régua própria."""
    for key in flow.exits:
        if key == "teste" and lead.stage == "teste":
            return EXITS[key]
        if key == "assinou" and lead.stage == "assinante":
            return EXITS[key]
        if key == "clicou" and db is not None and _clicked_since(db, lead, since):
            return EXITS[key]
    return None


def _should_stop(flow: Flow, lead: MarketingLead, facts: customers.Facts, db: Session | None = None,
                 since=None, trigger: str | None = None) -> str | None:
    """Motivo para tirar a pessoa da régua agora. Cada gatilho traz a sua saída (`trigger`: por onde ela entrou)."""
    if lead.unsubscribed_at is not None:
        return "Pediu para sair da lista"
    extra = _extra_exit(db, flow, lead, since)
    if extra:
        return extra
    trigger = trigger if trigger in flow.triggers else flow.trigger
    p = _parts(trigger)
    if p[0] in ("usou", "campanha", "origem", "link", "respondeu"):
        stop = False
    elif trigger == FILTER_KEY:
        stop = not filter_match(flow.filter, lead)
    elif p[0] == "nao_usou" and len(p) == 3:
        stop = facts.used(lead, p[1]) or lead.stage not in ACCOUNT_STAGES
    elif p[0] == "etapa" and len(p) == 2:
        stop = lead.stage != p[1]
    elif trigger == "data:aniversario":
        stop = lead.stage == "cancelou"
    elif p[0] == "data":
        stop = lead.stage != "teste"
    elif trigger == "lead_novo":
        stop = lead.stage != "lead"
    elif trigger == "teste":
        stop = lead.stage != "teste"
    elif trigger == "teste_sem_talhao":
        stop = lead.stage != "teste" or facts.has_plot(lead)
    elif trigger == "cobranca":
        stop = not facts.overdue(lead)
    elif trigger == "risco":
        stop = lead.stage != "risco"
    elif trigger == "cancelou_90":
        stop = lead.stage != "cancelou"
    else:
        stop = flow.season is not None and lead.stage not in flow.season[4]
    if not stop:
        return None
    return flow.stop_label if trigger == flow.trigger else (trigger_info(trigger) or ("", flow.stop_label))[1]


def _shared(cond: str, lead: MarketingLead, facts: customers.Facts) -> bool | None:
    """Perguntas que levam escolha (valem no Sim/Não e no "esperar até"). None = não é uma delas."""
    p = _parts(cond)
    if len(p) != 2:
        return None
    if p[0] == "usou":
        return facts.used(lead, p[1])
    if p[0] == "etapa":
        return lead.stage == p[1]
    if p[0] == "etiqueta":
        return lead_svc.has_tag(lead, p[1])
    return None


def _condition(db: Session, cond: str, lead: MarketingLead, facts: customers.Facts) -> bool:
    shared = _shared(cond, lead, facts)
    if shared is not None:
        return shared
    if cond == "clicou":
        from app.models.marketing import MarketingEvent

        return bool(db.scalar(select(MarketingEvent.id).where(
            MarketingEvent.lead_id == lead.id, MarketingEvent.kind.in_(("clique", "link"))).limit(1)))
    if cond == "sem_talhao":
        return not facts.has_plot(lead)
    if cond == "voltou":
        return lead.stage == "assinante"
    return False


def _happened(db: Session, cond: str, lead: MarketingLead, facts: customers.Facts, since=None) -> bool:
    shared = _shared(cond, lead, facts)
    if shared is not None:
        return shared
    if cond == "clicou":
        return _clicked_since(db, lead, since)
    if cond == "talhao":
        return facts.has_plot(lead)
    if cond == "teste":
        return lead.stage in ("teste", "assinante")
    if cond == "assinou":
        return lead.stage == "assinante"
    return False


# ---------- uso do SiSFarm ----------

def first_use(db: Session, lead: MarketingLead, what: str):
    """Quando a régua viu a pessoa fazer `what` pela primeira vez (None se ainda não fez ou se já fazia antes)."""
    from app.models.marketing import MarketingEvent

    event = db.scalar(select(MarketingEvent).where(
        MarketingEvent.lead_id == lead.id, MarketingEvent.kind == f"uso:{what}").limit(1))
    if event is None or event.detail == USE_BASE:
        return None
    return aware(event.created_at)


def scan_uses(db: Session, facts: customers.Facts, leads=None) -> int:
    """Anota na linha do tempo a primeira vez que cada conta faz algo no SiSFarm (talhão, colheita, NF-e...).
    Na primeira olhada de cada uso, quem já fazia fica marcado como "já fazia antes" e não dispara gatilho."""
    from app.models.marketing import MarketingEvent

    leads = [lead for lead in (leads if leads is not None else db.scalars(
        select(MarketingLead).where(MarketingLead.organization_id.is_not(None)))) if lead.organization_id]
    if not leads:
        return 0
    seen: dict[int, set[str]] = {}
    known: set[str] = set()
    for lead_id, kind in db.execute(select(MarketingEvent.lead_id, MarketingEvent.kind)
                                    .where(MarketingEvent.kind.like("uso:%"))):
        seen.setdefault(lead_id, set()).add(kind[4:])
        known.add(kind[4:])
    added = 0
    for what, (past, _inf) in USES.items():
        orgs = facts.uses(what)
        baseline = what not in known
        for lead in leads:
            if lead.organization_id in orgs and what not in seen.get(lead.id, ()):
                if baseline:
                    db.add(MarketingEvent(lead_id=lead.id, kind=f"uso:{what}", title=past, detail=USE_BASE,
                                          created_at=now()))
                else:
                    lead_svc.record(db, lead, f"uso:{what}", f"{past} pela primeira vez", "No SiSFarm")
                added += 1
    if added:
        db.flush()
    return added


def _do(db: Session, lead: MarketingLead, step: Act, flow: Flow) -> None:
    """Executa uma ação da régua (mudar etapa, pôr ou tirar etiqueta) e anota na linha do tempo."""
    where = f"Régua {flow.name}"
    if step.do == "teste":
        _extend_trial(db, lead, int(step.value), flow)
    elif step.do == "etapa":
        if lead.organization_id is not None:
            lead_svc.record(db, lead, "ia", f"A régua {flow.name} não mudou a etapa",
                            "Quem tem conta no SiSFarm segue a etapa da assinatura.", signal=False)
        else:
            lead_svc.set_stage(db, lead, step.value, reason=where)
    elif step.do == "tirar_etiqueta":
        lead_svc.remove_tag(db, lead, step.value, detail=where)
    else:
        lead_svc.add_tag(db, lead, step.value, detail=where)


def _extend_trial(db: Session, lead: MarketingLead, days: int, flow: Flow) -> bool:
    """Estende o teste grátis em andamento, pela mesma regra (e auditoria) da prorrogação feita à mão."""
    from app.models import OrganizationAccessGrant
    from app.services.access_grants import GrantValidationError, extend_grant
    from app.services.commercial_audit import record_commercial_event

    def skip(why: str) -> bool:
        lead_svc.record(db, lead, "ia", f"A régua {flow.name} não estendeu o teste", why, signal=False)
        return False

    if lead.organization_id is None or lead.stage != "teste":
        return skip("A pessoa não está em teste grátis.")
    today = now().astimezone(get_app_timezone()).date()
    grant = db.scalar(select(OrganizationAccessGrant).where(
        OrganizationAccessGrant.organization_id == lead.organization_id,
        OrganizationAccessGrant.reason == customers.TRIAL_REASON, OrganizationAccessGrant.revoked_at.is_(None),
        OrganizationAccessGrant.starts_on <= today, OrganizationAccessGrant.ends_on >= today,
    ).order_by(OrganizationAccessGrant.ends_on.desc()).limit(1))
    if grant is None:
        return skip("Não achei um teste grátis em andamento.")
    before = grant.ends_on
    try:
        text = extend_grant(grant, ends_on=before + timedelta(days=days), today=today,
                            justification=f"Régua de Marketing “{flow.name}”: mais {_plural(days)} de teste.")
    except GrantValidationError as exc:
        return skip(str(exc))
    record_commercial_event(db, user=None, organization_id=lead.organization_id, resource="liberacao",
                            resource_id=grant.id, action="prorrogar", outcome="success",
                            details={"fim_anterior": before, "novo_fim": grant.ends_on, "justificativa": text,
                                     "origem": "marketing"})
    lead_svc.record(db, lead, "ia", f"Teste grátis estendido em {_plural(days)}",
                    f"Régua {flow.name} · agora vai até {grant.ends_on.strftime('%d/%m/%Y')}", signal=False)
    return True


def _move(db: Session, enrollment: MarketingEnrollment, flow: Flow, lead: MarketingLead, key: str,
          facts: customers.Facts) -> bool:
    """Passa a pessoa para outra régua ligada: esta termina e a outra começa do primeiro passo."""
    target = db.scalar(select(MarketingFlow).where(MarketingFlow.key == key))
    target_flow = flow_for(target)
    if target is None or target_flow is None or target.id == enrollment.flow_id or not target.active:
        why = "A régua de destino está desligada ou não existe mais." if target is None or not target.active else ""
        lead_svc.record(db, lead, "ia", f"A régua {flow.name} não passou a pessoa adiante",
                        why or "Não dá para passar para a mesma régua.", signal=False)
        return False
    previous = db.scalars(select(MarketingEnrollment).where(
        MarketingEnrollment.lead_id == lead.id, MarketingEnrollment.flow_id == target.id)).all()
    if any(_blocks(target_flow, e) for e in previous):
        lead_svc.record(db, lead, "ia", f"A régua {flow.name} não passou a pessoa para {target_flow.name}",
                        "Ela já está ou já passou por essa régua.", signal=False)
        return False
    enrollment.path = None
    _finish(db, enrollment, f"Passou para a régua {target_flow.name}"[:120])
    _enrolled(db, target_flow, lead, facts, flow_id=target.id, entry_trigger=target_flow.trigger)
    lead_svc.record(db, lead, "ia", f"Entrou na régua {target_flow.name}", f"Veio da régua {flow.name}", signal=False)
    db.flush()
    return True


# ---------- caminho dentro dos ramos ----------

def _frames(path: str | None) -> list[list]:
    """"2s:1/0n:0" -> [[2, "s", 1], [0, "n", 0]]: em que ramo a pessoa está e qual o próximo passo dele."""
    frames = []
    for part in (path or "").split("/"):
        if not part:
            continue
        head, _, nxt = part.partition(":")
        frames.append([int(head[:-1]), head[-1], int(nxt or 0)])
    return frames


def _dump(frames: list[list]) -> str | None:
    return "/".join(f"{o}{b}:{n}" for o, b, n in frames) or None


def _level(flow: Flow, frames: list[list]) -> tuple[tuple, str]:
    """A sequência de passos do ramo mais fundo e o prefixo das chaves dela."""
    seq, prefix = flow.steps, ""
    for owner, side, _ in frames:
        if owner >= len(seq) or not has_sides(seq[owner]):
            raise LookupError("caminho não existe mais")
        step = seq[owner]
        key = child_key(prefix, owner)
        inner = dict(sides(step))
        if side not in inner:
            raise LookupError("caminho não existe mais")
        seq, prefix = inner[side], key + side
    return seq, prefix


def position_key(flow: Flow, enrollment: MarketingEnrollment) -> str:
    """Chave do passo em que a pessoa está agora (o último que ela passou, ou o "esperar até" em que espera)."""
    frames = _frames(enrollment.path)
    try:
        seq, prefix = _level(flow, frames)
    except LookupError:
        return "0"
    index = frames[-1][2] if frames else (enrollment.step or 0)
    if enrollment.until_at is not None:
        return child_key(prefix, index)
    if index > 0:
        return child_key(prefix, index - 1)
    return prefix[:-1] if prefix else "0"


# ---------- motor ----------

def run(db: Session, facts: customers.Facts | None = None) -> dict:
    """Coloca leads nas réguas ligadas e anda com quem está na vez. Devolve um resumo."""
    facts = facts or customers.Facts(db)
    rows = ensure(db)
    summary = {"inscritos": 0, "mensagens": 0, "encerradas": 0}
    active = [(flow, row) for key, row in rows.items() if row.active and (flow := flow_for(row)) is not None]
    if active:
        scan_uses(db, facts)
        # Régua do calendário volta no ano seguinte; as outras, uma vez por pessoa (ou depois de N dias, se a
        # régua própria permite reentrada).
        rules = {row.id: flow for flow, row in active}
        enrolled = {(e.lead_id, e.flow_id) for e in db.scalars(select(MarketingEnrollment))
                    if _blocks(rules.get(e.flow_id), e)}
        leads = db.scalars(select(MarketingLead).where(
            MarketingLead.unsubscribed_at.is_(None), MarketingLead.automations_paused.is_(False))).all()
        for lead in leads:
            for flow, row in active:
                if (lead.id, row.id) in enrolled:
                    continue
                trigger = _matches(db, flow, lead, facts)
                if trigger:
                    _enrolled(db, flow, lead, facts, flow_id=row.id, entry_trigger=trigger)
                    label = flow.trigger_label if trigger == flow.trigger else trigger_info(trigger, dict(flow.names))[0]
                    lead_svc.record(db, lead, "ia", f"Entrou na régua {flow.name}", label, signal=False)
                    summary["inscritos"] += 1
        db.flush()
        scan_goals(db, facts, active)
    due = db.scalars(select(MarketingEnrollment).where(
        MarketingEnrollment.status == "ativa", MarketingEnrollment.next_run_at <= now())).all()
    for enrollment in due:
        result = advance(db, enrollment, facts)
        summary["mensagens"] += result == "mensagem"
        summary["encerradas"] += result == "fim"
    db.flush()
    return summary


def _blocks(flow: Flow | None, enrollment: MarketingEnrollment) -> bool:
    """Esta passagem impede a pessoa de entrar de novo na régua?"""
    if enrollment.status == "ativa" or flow is None:
        return True
    if flow.reentry_days:
        ended = aware(enrollment.finished_at) or aware(enrollment.started_at) or now()
        return now() - ended < timedelta(days=flow.reentry_days)
    if flow.season or "data:aniversario" in flow.triggers:
        return now() - (aware(enrollment.started_at) or now()) < timedelta(days=300)
    return True


def advance(db: Session, enrollment: MarketingEnrollment, facts: customers.Facts) -> str:
    flow = flow_for(enrollment.flow)
    lead = enrollment.lead
    if flow is None or not enrollment.flow.active:
        _finish(db, enrollment, "Régua desligada")
        return "fim"
    reason = _should_stop(flow, lead, facts, db, enrollment.started_at, enrollment.entry_trigger)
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
    try:
        return _walk(db, enrollment, flow, lead, facts)
    except LookupError:  # o desenho mudou e o caminho guardado não existe mais
        _finish(db, enrollment, "A régua mudou")
        return "fim"


def _walk(db: Session, enrollment: MarketingEnrollment, flow: Flow, lead: MarketingLead,
          facts: customers.Facts) -> str:
    frames = _frames(enrollment.path)

    def bump() -> None:
        if frames:
            frames[-1][2] += 1
        else:
            enrollment.step += 1

    def stop(result: str) -> str:
        enrollment.path = _dump(frames)
        return result

    while True:
        seq, prefix = _level(flow, frames)
        index = frames[-1][2] if frames else enrollment.step
        if index >= len(seq):
            if not frames:
                break
            frames.pop()  # fim do ramo: volta para a linha de cima, no passo seguinte ao Sim/Não
            continue
        step = seq[index]
        key = child_key(prefix, index)
        if isinstance(step, Until):
            happened = _happened(db, step.cond, lead, facts, enrollment.started_at)
            if not happened:
                deadline = aware(enrollment.until_at)
                if deadline is None:
                    deadline = enrollment.until_at = now() + timedelta(days=step.days)
                if deadline > now():
                    enrollment.next_run_at = min(deadline, now() + UNTIL_CHECK)
                    return stop("espera")
            enrollment.until_at = None
            bump()
            frames.append([index, "s" if happened else "n", 0])
            continue
        bump()
        if isinstance(step, Wait):
            if step.trial_day is not None:
                start = aware(lead.stage_changed_at) or now()
                target = start + timedelta(days=step.trial_day)
                if target > now():
                    enrollment.next_run_at = target
                    return stop("espera")
                continue
            enrollment.next_run_at = now() + timedelta(days=step.days)
            return stop("espera")
        if isinstance(step, If):
            answer = _condition(db, step.cond, lead, facts)
            frames.append([index, "s" if answer else "n", 0])
            continue
        if isinstance(step, Split):
            frames.append([index, pick_group(step, f"{lead.id}:{flow.key}:{key}"), 0])
            continue
        if isinstance(step, Act) and step.do == "regua":
            if _move(db, enrollment, flow, lead, step.value, facts):
                return "fim"
            continue
        if isinstance(step, Act):
            try:
                _do(db, lead, step, flow)
            except ValueError:
                pass  # etiqueta inválida ou pessoa com etiquetas demais: a régua segue
            continue
        if isinstance(step, Msg):
            if step.off:
                continue  # desligado no editor: segue para o próximo passo
            message = _prepare(db, enrollment, flow, step, lead, key)
            if message is not None:
                # pendente: volta a andar quando a mensagem for decidida; automático: segue no próximo passo
                waits = message.status == "pendente" and not (step.channel == "equipe" and step.nowait)
                enrollment.next_run_at = None if waits else now()
                return stop("mensagem")
    enrollment.path = None
    _finish(db, enrollment, "Chegou ao fim da régua")
    return "fim"


def step_text(row: MarketingFlow, key: str, step: Msg) -> tuple[str, str]:
    """Assunto e texto do passo, com os ajustes aprovados (o catálogo é o ponto de partida)."""
    override = (row.overrides or {}).get(key) or {}
    return override.get("subject") or step.subject, override.get("body") or step.body


def step_design(row: MarketingFlow, key: str, step: Msg | None = None, db: Session | None = None) -> dict:
    """Opções visuais (pré-cabeçalho, banner, cartão, ajustes mobile) do passo: o que foi salvo nele ou,
    se nunca foi personalizado, o visual padrão do e-mail pronto (LOOKS)."""
    override = (row.overrides or {}).get(key) or {}
    design = override.get("design")
    if isinstance(design, dict):
        return dict(design)
    if step is None or step.channel != "email" or not step.look:
        return {}
    return default_design(step.look, db)


def default_design(look: str, db: Session | None = None) -> dict:
    from app.models.marketing import MarketingBanner, MarketingCard
    from app.services.marketing import library

    spec = LOOKS.get(look) or {}
    out: dict = {"preheader": spec["preheader"]} if spec.get("preheader") else {}
    for kind, model, defaults in (("banner", MarketingBanner, library.DEFAULT_BANNERS),
                                  ("card", MarketingCard, library.DEFAULT_CARDS)):
        name = spec.get(kind)
        if not name:
            continue
        row = db.scalar(select(model).where(model.key == name)) if db is not None else None
        if row is not None:
            out[kind + "_id"] = row.id
        else:
            item = next((x for x in defaults if x["key"] == name), None)
            if item:
                out[kind] = {k: v for k, v in item.items() if k != "key"}
    return out


def step_cta(row: MarketingFlow, key: str, step: Msg) -> tuple[str | None, str | None]:
    """Botão do passo, respeitando personalização salva em overrides."""
    override = (row.overrides or {}).get(key) or {}
    default_label = step.cta[0] if step.cta else None
    default_dest = step.cta[1] if step.cta else None
    label = override.get("cta_label") if "cta_label" in override else default_label
    dest = override.get("cta_destination") if "cta_destination" in override else default_dest
    return (label or None), (dest or default_dest)


def find_step(flow: Flow, key: str) -> Msg | None:
    for candidate_key, step in iter_messages(flow):
        if candidate_key == key:
            return step
    return None


def save_step_override(db: Session, flow_key: str, step_key: str, data: dict) -> MarketingFlow:
    """Salva texto e visual personalizados para um passo de qualquer régua (pronta ou própria)."""
    from app.services.marketing import library
    from app.services.marketing.common import DESTINATIONS

    row = ensure(db).get(flow_key)
    flow = flow_for(row)
    if row is None or flow is None:
        raise ValueError("Régua não encontrada.")
    step = find_step(flow, step_key)
    if step is None:
        raise ValueError("Passo não encontrado nesta régua.")
    subject = " ".join(str(data.get("subject") or "").split())[:200] if step.channel != "whatsapp" else ""
    body = str(data.get("body") or "").strip()[:4000]
    if step.channel != "equipe":
        issues = checks.problems(subject, body, step.channel, template=True)
        if issues:
            raise ValueError(issues[0])
    cta_label = " ".join(str(data.get("cta_label") or "").split())[:60] or None
    cta_dest = data.get("cta_destination") if data.get("cta_destination") in DESTINATIONS else (step.cta[1] if step.cta else "inicio")
    raw_design = data.get("design") if isinstance(data.get("design"), dict) else {
        "preheader": data.get("preheader"),
        "badge": data.get("badge"),
        "banner_id": data.get("banner_id"),
        "card_id": data.get("card_id"),
        "mobile": data.get("mobile"),
    }
    design = library.normalize_design(raw_design) if step.channel == "email" else {}
    set_override(
        row,
        step_key,
        subject=subject or None,
        body=body or None,
        cta_label=cta_label,
        cta_destination=cta_dest if cta_label else None,
        design=design,
    )
    db.flush()
    return row


def subject_b(row: MarketingFlow, key: str) -> str | None:
    return ((row.overrides or {}).get(key) or {}).get("subject_b") if row.level == "piloto" else None


def set_override(row: MarketingFlow, key: str, **values) -> None:
    data = {k: dict(v) for k, v in (row.overrides or {}).items()}
    current = data.setdefault(key, {})
    for name, value in values.items():
        if value is None:
            current.pop(name, None)
        else:
            current[name] = value
    row.overrides = {k: v for k, v in data.items() if v}


def iter_messages(flow: Flow):
    """(chave do passo, Msg) de todos os envios da régua, inclusive os de dentro dos ramos."""
    for key, step, _depth in walk(flow.steps):
        if isinstance(step, Msg):
            yield key, step


def branch_messages(step, key: str, side: str) -> list:
    """(chave, Msg) dos envios de um lado de um Sim/Não ou "esperar até" (lista de réguas)."""
    return [(k, st) for k, st, _d in walk(dict(sides(step)).get(side, ()), key + side)
            if isinstance(st, Msg)]


def set_level(db: Session, key: str, level: str, *, by_email: str | None) -> MarketingFlow:
    from app.services.marketing.common import ENABLED_LEVELS

    if level not in ENABLED_LEVELS:
        raise ValueError("Escolha Sugere, Automática ou Piloto.")
    row = ensure(db).get(key)
    if row is None or flow_for(row) is None:
        raise ValueError("Régua não encontrada.")
    row.level = level
    row.approved_at, row.approved_by_email = now(), by_email
    if level != "piloto":
        for step_key in list((row.overrides or {}).keys()):
            set_override(row, step_key, subject_b=None)
    db.flush()
    return row


def _prepare(db: Session, enrollment: MarketingEnrollment, flow: Flow, step: Msg, lead: MarketingLead,
             key: str = "") -> MarketingMessage | None:
    if step.channel == "email" and not lead.email:
        lead_svc.record(db, lead, "ia", f"Pulou um e-mail da régua {flow.name}", "A pessoa não tem e-mail", signal=False)
        return None
    if step.channel == "whatsapp" and not lead.phone:
        lead_svc.record(db, lead, "ia", f"Pulou um WhatsApp da régua {flow.name}", "A pessoa não tem telefone",
                        signal=False)
        return None
    from app.services.marketing import library

    row = enrollment.flow
    values = personal_values(lead)
    subject, body = step_text(row, key, step)
    cta_label, cta_dest = step_cta(row, key, step)
    raw_design = step_design(row, key, step, db) if step.channel == "email" else {}
    resolved_design = library.resolve_design(db, raw_design, values) if raw_design else None
    variant = None
    alternative = subject_b(row, key) if step.channel == "email" else None
    if alternative:
        variant = "B" if lead.id % 2 else "A"
        subject = alternative if variant == "B" else subject
    message = MarketingMessage(
        lead_id=lead.id, flow_id=enrollment.flow_id, enrollment_id=enrollment.id, channel=step.channel,
        subject=subject.format_map(values)[:200], body=body.format_map(values),
        cta_label=cta_label, cta_destination=cta_dest, design=resolved_design,
        status="pendente", token=secrets.token_urlsafe(18), created_at=now(), step_key=key or None, variant=variant,
    )
    if step.channel == "equipe":
        message.assignee = step.who or None
        message.due_at = now() + timedelta(days=step.due) if step.due else None
        if step.nowait:
            message.enrollment_id = None  # a régua segue; a tarefa fica para a equipe mesmo se a régua acabar
    if row.level in ("auto", "piloto") and step.channel != "equipe":
        issues = checks.problems(message.subject, message.body, step.channel)
        if issues:
            message.hold_reason = ("A IA segurou para você conferir: " + issues[0])[:160]
        else:
            message.status = "agendada"
            message.scheduled_for = next_send(db, message, now(), step)
            message.decided_by_email = "IA · " + ("Piloto" if row.level == "piloto" else "Automática")
            message.decided_at = now()
    db.add(message)
    db.flush()
    return message


class _Defaults(dict):
    def __missing__(self, key):
        return ""


def personal_values(lead: MarketingLead) -> _Defaults:
    from app.services.marketing.common import first_name

    return _Defaults(nome=first_name(lead.name) or "tudo bem", cidade=lead.city or "sua região",
                     fazenda=lead.farm_name or "sua fazenda")


def next_send(db: Session, message: MarketingMessage, moment, step: Msg | None = None):
    """Quando a mensagem pode sair: no horário próprio do passo, se tiver; senão no horário geral."""
    if step is None and message.flow_id and message.step_key:
        row = db.get(MarketingFlow, message.flow_id)
        flow = flow_for(row)
        step = find_step(flow, message.step_key) if flow is not None else None
    if step is not None and step.window:
        return next_step_window(moment, step.window)
    return next_window(moment)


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


# ---------- atividade por passo (editor da régua) ----------

def _after(value, since) -> bool:
    """value >= since. O SQLite guarda a hora local sem fuso; o PostgreSQL guarda com fuso."""
    if value is None:
        return True
    if value.tzinfo is None:
        return value >= since.astimezone(now().tzinfo).replace(tzinfo=None)
    return value >= since


def activity(db: Session, row: MarketingFlow, days: int | None = None) -> dict:
    """Números da régua desde a última edição (ou dos últimos `days` dias, se for depois dela): quem entrou, quem está
    em cada passo, o que cada envio rendeu e quem saiu em cada passo."""
    from datetime import datetime, timedelta

    since = None
    edited = (row.definition or {}).get("edited_at")
    if edited:
        try:
            since = aware(datetime.fromisoformat(edited))
        except ValueError:
            since = None
    if days:
        recent = now() - timedelta(days=days)
        since = recent if since is None or recent > since else since
    enrollments = db.scalars(select(MarketingEnrollment).where(MarketingEnrollment.flow_id == row.id)).all()
    if since is not None:
        enrollments = [e for e in enrollments if _after(e.started_at, since)]
    flow = flow_for(row)
    here: dict[str, int] = {}
    left: dict[str, int] = {}
    people: dict[str, list] = {}
    totals = {"entraram": len(enrollments), "agora": 0, "fim": 0, "sairam": 0, "aguardam": 0,
              "meta": 0, "meta_depois": 0, "meta_ja": 0}
    goals: dict[str, int] = {}  # quem chegou à meta, pelo ponto da régua em que estava
    for e in enrollments:
        if e.goal_step == "ja":
            totals["meta_ja"] += 1
        elif e.goal_at is not None:
            totals["meta"] += 1
            if e.goal_step == "depois":
                totals["meta_depois"] += 1
            else:
                goals[e.goal_step or ""] = goals.get(e.goal_step or "", 0) + 1
        if e.status == "ativa":
            totals["agora"] += 1
            key = position_key(flow, e) if flow is not None else str(max(0, (e.step or 0) - 1))
            here[key] = here.get(key, 0) + 1
            if len(people.setdefault(key, [])) < 50 and e.lead is not None:
                people[key].append({"id": e.lead.id, "name": e.lead.name,
                                    "next": aware(e.next_run_at).isoformat() if e.next_run_at else None})
        elif e.stop_reason == "Chegou ao fim da régua":
            totals["fim"] += 1
        else:
            totals["sairam"] += 1
            if flow is not None:
                try:
                    key = position_key(flow, e)
                except (LookupError, IndexError, ValueError):
                    key = ""
                left[key] = left.get(key, 0) + 1
    query = select(MarketingMessage).where(MarketingMessage.flow_id == row.id)
    steps: dict[str, dict] = {}
    for m in db.scalars(query):
        if since is not None and not _after(m.created_at, since):
            continue
        item = steps.setdefault(m.step_key or "", {"enviadas": 0, "abriram": 0, "clicaram": 0, "responderam": 0,
                                                   "aguardam": 0})
        item["enviadas"] += m.status == "enviada"
        item["abriram"] += m.opened_at is not None
        item["clicaram"] += m.clicked_at is not None
        item["responderam"] += m.replied_at is not None
        item["aguardam"] += m.status == "pendente"
        totals["aguardam"] += m.status == "pendente"
    report = []
    if flow is not None:
        last, owner = "", {}  # quem saiu num "esperar" conta no envio que veio antes dele
        for key, step, _depth in walk(flow.steps):
            if isinstance(step, Msg):
                last = key
            owner[key] = last
        by_msg: dict[str, int] = {}
        for key, n in left.items():
            if owner.get(key):
                by_msg[owner[key]] = by_msg.get(owner[key], 0) + n
        left = by_msg
        by_goal: dict[str, int] = {}
        for key, n in goals.items():
            mine = owner.get(key, "")
            by_goal[mine] = by_goal.get(mine, 0) + n
        totals["meta_antes"] = by_goal.pop("", 0)  # antes do primeiro envio
        for key, msg in iter_messages(flow):
            item = steps.get(key, {})
            report.append({"key": key, "channel": msg.channel, "name": msg.subject or msg.body[:80],
                           "off": msg.off, "enviadas": item.get("enviadas", 0), "abriram": item.get("abriram", 0),
                           "clicaram": item.get("clicaram", 0), "responderam": item.get("responderam", 0),
                           "sairam": left.get(key, 0), "meta": by_goal.get(key, 0)})
    goal = goal_of(flow) if flow is not None else ""
    return {"since": since.isoformat() if since else None, "days": days, "totals": totals, "here": here,
            "people": people, "steps": steps, "left": left, "report": report, "goals": goals,
            "goal": goal, "goal_label": goal_label(goal) if goal else "",
            "splits": split_stats(db, row, flow) if flow is not None else {}}


def split_stats(db: Session, row: MarketingFlow, flow: Flow) -> dict:
    """Placar de cada "Dividir em grupos": envios e a taxa escolhida por grupo, quem está na frente e quantos
    dias faltam para escolher o vencedor (contados desde que a régua foi ligada ou editada)."""
    from datetime import datetime

    splits = [(key, step) for key, step, _d in walk(flow.steps) if isinstance(step, Split)]
    if not splits or row.id is None:
        return {}
    start = aware(row.approved_at)
    edited = (row.definition or {}).get("edited_at")
    if edited:
        try:
            moment = aware(datetime.fromisoformat(edited))
            start = moment if start is None or moment > start else start
        except ValueError:
            pass
    rows = db.scalars(select(MarketingMessage).where(MarketingMessage.flow_id == row.id,
                                                     MarketingMessage.status == "enviada")).all()
    rows = [m for m in rows if start is None or _after(m.created_at, start)]
    out = {}
    for key, step in splits:
        groups = []
        for letter, name, pct, _steps in step.groups:
            mine = [m for m in rows if (m.step_key or "").startswith(key + letter)]
            hit = sum(1 for m in mine if getattr(m, f"{'opened' if step.by == 'abriram' else 'clicked' if step.by == 'clicaram' else 'replied'}_at") is not None)
            groups.append({"letter": letter, "name": name, "pct": pct, "enviadas": len(mine),
                           "rate": round(100 * hit / len(mine)) if mine else None})
        ranked = sorted((g for g in groups if g["rate"] is not None), key=lambda g: g["rate"], reverse=True)
        leader = ranked[0]["letter"] if len(ranked) > 1 and ranked[0]["rate"] > ranked[1]["rate"] else None
        elapsed = (now() - start).days if start is not None else 0
        out[key] = {"by": step.by, "days": step.days, "left": max(0, step.days - elapsed) if start else step.days,
                    "started": start is not None, "chosen": step.chosen, "leader": leader, "groups": groups}
    return out


def set_split_choice(row: MarketingFlow, key: str, letter: str | None) -> None:
    """Grava o vencedor de um "Dividir em grupos" na definição (vale para quem entrar daqui em diante)."""
    import copy

    definition = copy.deepcopy(row.definition or {})
    target = _definition_step(definition.get("steps") or [], "", key)
    if target is None or target.get("type") != "dividir":
        raise ValueError("Esta divisão não existe mais na régua.")
    letters = SPLIT_LETTERS[:len(target.get("groups") or [])]
    if letter is not None and letter not in letters:
        raise ValueError("Grupo não encontrado.")
    target["chosen"] = letter
    row.definition = definition


def _definition_step(steps: list, prefix: str, key: str):
    for index, raw in enumerate(steps):
        here = child_key(prefix, index)
        if here == key:
            return raw
        if not isinstance(raw, dict):
            continue
        letters = ("yes", "s"), ("no", "n")
        if raw.get("type") == "dividir":
            letters = tuple((letter, letter) for letter in SPLIT_LETTERS)
        for field_name, suffix in letters:
            inner = raw.get(field_name)
            if isinstance(inner, dict):
                inner = [inner]
            if inner and key.startswith(here + suffix):
                found = _definition_step(inner, here + suffix, key)
                if found is not None:
                    return found
    return None
