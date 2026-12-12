"""Modelos de IA usados no SiSFarm: padrões, preços e parâmetros que cada família aceita.

Um só lugar para trocar modelo descontinuado e atualizar custo. Preços conferidos em 11/12/2026 nas páginas
oficiais (developers.openai.com/api/docs/pricing e a referência de modelos da Anthropic), em US$ por 1M de tokens.
"""
from __future__ import annotations

# Padrões (cada um pode ser trocado por variável de ambiente onde é usado).
OPENAI_ASSISTANT_DEFAULT = "gpt-6-luna"  # sucessor oficial do gpt-4o-mini (desliga em 14/01/2027)
OPENAI_RECOMMENDATION_DEFAULT = "gpt-6.1-terra"  # sucessor oficial do gpt-5-mini (desligado em 11/12/2026)
OPENAI_FAST_DEFAULT = "gpt-6-luna"
OPENAI_STRONG_DEFAULT = "gpt-6.1-terra"  # gpt-4o (desliga em 14/01/2027) → terra: lê melhor e custa menos que o 4o
OPENAI_TRANSCRIBE_DEFAULT = "gpt-transcribe"  # sucessor oficial do whisper-1 (desliga em 26/02/2027)
ANTHROPIC_FAST_DEFAULT = "claude-haiku-5-5"
ANTHROPIC_STRONG_DEFAULT = "claude-sonnet-5-5"  # claude-sonnet-4-5 foi aposentado em 30/11/2026
ANTHROPIC_OPUS_DEFAULT = "claude-opus-5-5"

# (entrada, saída) — da chave mais longa para a mais curta, porque a busca é por prefixo.
PRICING_PER_1M: dict[str, tuple[float, float]] = {
    "gpt-6.2-sol": (2.00, 10.00),
    "gpt-6.1-terra": (1.00, 5.00),
    "gpt-6-luna": (0.10, 0.50),
    "gpt-4o-mini": (0.15, 0.60),
    "gpt-4o": (2.50, 10.00),
    "claude-haiku-5-5": (0.10, 0.50),
    "claude-haiku-4-5": (1.00, 5.00),
    "claude-sonnet-5-5": (2.00, 10.00),
    "claude-opus-5-5": (4.00, 20.00),
    "claude-opus-4-6": (5.00, 25.00),
    "claude-fable-5-2": (8.00, 40.00),
}
DEFAULT_RATES = (1.00, 5.00)


def rates(model: str) -> tuple[float, float]:
    m = (model or "").lower()
    for key in sorted(PRICING_PER_1M, key=len, reverse=True):
        if m.startswith(key):
            return PRICING_PER_1M[key]
    return DEFAULT_RATES


def estimate_cost(model: str, input_tokens: int, output_tokens: int) -> float:
    in_rate, out_rate = rates(model)
    return round((input_tokens * in_rate + output_tokens * out_rate) / 1_000_000.0, 6)


def is_reasoning_model(model: str) -> bool:
    """Modelos da OpenAI que raciocinam: não aceitam temperature diferente do padrão."""
    return (model or "").startswith(("gpt-6", "gpt-5", "o1", "o3", "o4"))


def openai_sampling(model: str, *, tools: bool, temperature: float, effort: str = "low") -> dict:
    """Parâmetros de amostragem aceitos pelo modelo no /v1/chat/completions.

    - gpt-4o e anteriores: temperature.
    - gpt-6 com ferramentas: no Chat Completions só com reasoning_effort "none" (o 6.2-sol não aceita "none").
    - Raciocínio sem ferramentas: esforço pedido para quem já usava (gpt-5/o*), padrão do modelo no gpt-6.
    """
    if not is_reasoning_model(model):
        return {"temperature": temperature}
    if model.startswith("gpt-6"):
        if tools and not model.startswith(("gpt-6.2-sol", "gpt-6-astra", "gpt-6.2-astra")):
            return {"reasoning_effort": "none"}
        return {"reasoning_effort": effort} if tools else {}
    return {"reasoning_effort": effort} if tools else {}


def anthropic_forced_tool_ok(model: str) -> bool:
    """Opus 5.5, Sonnet 5.5 e Fable/Mythos 5.1+ recusam tool_choice forçado (400): usam "auto" + instrução."""
    return not (model or "").startswith(("claude-opus-5-5", "claude-sonnet-5-5", "claude-fable-5-1", "claude-fable-5-2",
                                          "claude-mythos-5"))


def anthropic_tool_choice(model: str, name: str) -> dict:
    return {"type": "tool", "name": name} if anthropic_forced_tool_ok(model) else {"type": "auto"}
