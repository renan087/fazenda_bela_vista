"""A IA que escreve: textos de campanha e assuntos alternativos para o nível Piloto.

Usa o mesmo provedor do Pezinho (ASSISTANT_PROVIDER=anthropic|openai). Sem IA configurada, nada quebra: a campanha
pede o texto à pessoa e o Piloto não testa assuntos novos. Todo texto da IA passa por checks.problems antes de valer.
"""

from __future__ import annotations

import json
import logging
import os
import re

from app.services.marketing import checks

logger = logging.getLogger(__name__)

PRODUCT = (
    "O SiSFarm é um sistema de gestão para fazendas de café (web e celular). Tem hoje: cadastro de fazendas e "
    "talhões; agenda e lançamento de adubações e pulverizações; estoque de insumos que baixa sozinho a cada "
    "aplicação; colheita por talhão; custos por hectare e por saca; vendas com emissão de nota fiscal (NF-e); chuva; "
    "equipe e diárias; e o Pezinho, assistente que ajuda pelo site e pelo WhatsApp. Há teste grátis de 14 dias."
)
RULES = (
    "Escreva em português do Brasil, linguagem simples de produtor rural, frases curtas, tom cordial e direto. "
    "Foque primeiro no assunto pedido em 'O que dizer' — pode falar normalmente de mercado, cotação, preço da saca de "
    "café, clima, safra ou rotina da fazenda. O que você NUNCA pode fazer é inventar preço, valor, desconto, promoção "
    "ou promessa garantida dos planos/assinatura do SiSFarm. "
    "Não despeje a lista inteira de funções do SiSFarm: conecte o tema pedido com apenas 1 ou 2 recursos da lista acima "
    "que façam sentido para o assunto. "
    "Use {nome} para o primeiro nome da pessoa e, se fizer sentido, {cidade} e {fazenda}. "
    "Em e-mails, pode usar **negrito** e listas curtas com '- ' quando ajudar na leitura. Sem emojis em excesso."
)


class WriterUnavailable(ValueError):
    pass


def available() -> bool:
    from app.services.stock_assistant import assistant_available

    return assistant_available()


def _complete(system: str, user: str) -> str:
    """Uma resposta de texto do provedor configurado (erros viram ValueError com mensagem clara)."""
    from app.services.stock_assistant import assistant_provider

    if not available():
        raise WriterUnavailable("A IA ainda não está configurada no servidor. Escreva o texto à mão.")
    messages = [{"role": "system", "content": system}, {"role": "user", "content": user}]
    try:
        if assistant_provider() == "anthropic":
            import anthropic

            from app.services.anthropic_adapter import DEFAULT_MODEL, AnthropicChatClient

            client = AnthropicChatClient(anthropic.Anthropic(api_key=os.getenv("ANTHROPIC_API_KEY", "").strip(),
                                                             timeout=60, max_retries=1))
            model = (os.getenv("ANTHROPIC_ASSISTANT_MODEL") or DEFAULT_MODEL).strip()
        else:
            from openai import OpenAI

            from app.core.config import get_settings

            client = OpenAI(api_key=os.getenv("OPENAI_API_KEY") or get_settings().openai_api_key, timeout=60,
                            max_retries=1)
            model = (os.getenv("OPENAI_ASSISTANT_MODEL") or get_settings().openai_assistant_model).strip()
        response = client.chat.completions.create(model=model, messages=messages)
        return (response.choices[0].message.content or "").strip()
    except Exception:
        logger.exception("Falha da IA ao escrever texto de marketing")
        raise ValueError("A IA não conseguiu escrever agora. Tente de novo em instantes ou escreva à mão.") from None


def _json(text: str) -> dict:
    match = re.search(r"\{.*\}", text or "", re.DOTALL)
    try:
        return json.loads(match.group(0)) if match else {}
    except ValueError:
        return {}


def campaign_text(intent: str, channel: str, audience_label: str) -> dict:
    """Assunto, texto e botão de uma campanha a partir do que a pessoa quer dizer."""
    intent = " ".join((intent or "").split())
    if len(intent) < 10:
        raise ValueError("Conte em uma ou duas frases o que você quer dizer.")
    size = "até 600 letras, sem assunto" if channel == "whatsapp" else "até 900 letras, com assunto de até 70 letras"
    reply = _complete(
        f"Você escreve mensagens de marketing do SiSFarm. {PRODUCT} {RULES}",
        f"Canal: {'WhatsApp' if channel == 'whatsapp' else 'e-mail'} ({size}). Para: {audience_label}.\n"
        f"O que dizer (assunto principal obrigatório): {intent}\n\nResponda só com JSON: "
        '{"subject": "...", "body": "...", "cta_label": "texto curto do botão"}. '
        'O texto começa com "Oi, {nome}!" e aborda diretamente o que foi pedido em "O que dizer".',
    )
    data = _json(reply)
    result = {"subject": str(data.get("subject") or "")[:120] if channel == "email" else "",
              "body": str(data.get("body") or "").strip(), "cta_label": str(data.get("cta_label") or "")[:40]}
    issues = checks.problems(result["subject"], result["body"], channel, template=True)
    if issues:
        raise ValueError("A IA escreveu um texto fora dos limites (" + issues[0].rstrip(".").lower()
                         + "). Peça outra versão.")
    return result


MARKUP = (
    "O texto usa marcações simples que precisam ser mantidas: linhas com '# ' (título), '## ' (subtítulo), "
    "'^ ' (letra pequena), '-> ' (centralizado), '- ' (lista), '1. ' (lista numerada), '> ' (quadro de dica), "
    "'---' (linha); e no meio do texto **negrito**, *itálico*, __sublinhado__, ==destaque==, [cor=verde]…[/cor], "
    "[marca=amarelo]…[/marca] e [texto](https://link). Parágrafos separados por uma linha em branco. "
    "No WhatsApp: *negrito*, _itálico_, ~tachado~ e tudo num parágrafo só."
)
ADJUST = {
    "melhorar": "Melhore o texto: mais claro e convidativo, mantendo o assunto, o tamanho parecido e a estrutura.",
    "curto": "Deixe o texto bem mais curto (no máximo metade), mantendo o essencial e a chamada.",
    "acolhedor": "Deixe o texto mais acolhedor e próximo do produtor, sem ficar longo.",
    "corrigir": "Só corrija erros de português (ortografia, acentos, concordância). Não mude mais nada.",
}


def adjust_text(body: str, channel: str, how: str) -> str:
    """Reescreve um texto já pronto (melhorar, encurtar, acolher ou corrigir), mantendo as marcações."""
    body = (body or "").strip()
    if len(body) < 10:
        raise ValueError("Escreva um pouco do texto antes de pedir para a IA ajustar.")
    task = ADJUST.get(how)
    if not task:
        raise ValueError("Escolha o que a IA deve fazer com o texto.")
    reply = _complete(
        f"Você ajusta mensagens de marketing do SiSFarm. {PRODUCT} {RULES} {MARKUP}",
        f"Canal: {'WhatsApp' if channel == 'whatsapp' else 'e-mail'}.\nTarefa: {task}\n\nTexto atual:\n{body}\n\n"
        'Responda só com JSON: {"body": "..."}',
    )
    text = str(_json(reply).get("body") or "").strip()
    if not text:
        raise ValueError("A IA não conseguiu ajustar agora. Tente de novo.")
    issues = checks.problems("Assunto", text, channel, template=True)
    if issues:
        raise ValueError("A IA escreveu fora dos limites (" + issues[0].rstrip(".").lower() + "). Tente de novo.")
    return text


def subject_variant(subject: str, body: str) -> str | None:
    """Outro assunto para testar contra o atual (nível Piloto). None se não der."""
    try:
        reply = _complete(
            f"Você melhora assuntos de e-mail do SiSFarm. {PRODUCT} {RULES}",
            f"Assunto atual: {subject}\nTexto do e-mail: {body[:800]}\n\nEscreva UM assunto diferente, até 70 "
            'letras, que faça o produtor querer abrir. Responda só com JSON: {"subject": "..."}',
        )
    except ValueError:
        return None
    proposed = " ".join(str(_json(reply).get("subject") or "").split())[:120]
    if not proposed or proposed.lower() == subject.lower() or checks.problems(proposed, body, "email", template=True):
        return None
    return proposed


def complete(system: str, user: str) -> str:
    return _complete(system, user)


def parse_json(text: str) -> dict:
    return _json(text)
