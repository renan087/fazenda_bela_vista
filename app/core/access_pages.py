"""Acessos por página do menu (Sem acesso / Só ver / Ver e editar) e exclusão por grupo.

Códigos guardados no banco:
- ``pg.<chave>``: ver a página;  ``pg.<chave>.edit``: ver e editar;
- ``del.<grupo>``: pode excluir registros nas páginas do grupo;
- ``billing.manage``: Assinatura do SiSFarm (só administradores).

Os códigos antigos (``page.*``, ``write.*``, ``data.delete``) continuam valendo: quem ainda
usa os papéis antigos ganha as páginas equivalentes, e quem usa o acesso por página ganha
os códigos antigos derivados (APIs, Pezinho e regras das telas seguem funcionando).
"""

from __future__ import annotations



class _Codes:
    """Códigos antigos usados aqui (texto puro: o catálogo importa este módulo)."""

    PAGE_DASHBOARD = "page.dashboard"
    PAGE_PRODUCTIVE_UNIT = "page.productive_unit"
    PAGE_OPERATIONS = "page.operations"
    PAGE_INPUTS = "page.inputs"
    PAGE_AGENDA = "page.agenda"
    PAGE_ASSETS = "page.assets"
    PAGE_FINANCE = "page.finance"
    PAGE_PRODUCTION = "page.production"
    PAGE_VARIETIES = "page.varieties"
    PAGE_IRRIGATION = "page.irrigation"
    PAGE_RAINFALL = "page.rainfall"
    PAGE_PESTS = "page.pests"
    PAGE_SOIL = "page.soil"
    PAGE_MAP = "page.map"
    PAGE_MOBILE = "page.mobile"
    PAGE_TEAM = "page.team"
    WRITE_MOBILE = "write.mobile"
    TEAM_VALUES = "team.values"
    TEAM_PERSONAL = "team.personal"
    TEAM_ADVANCES = "team.advances"
    TEAM_SETTLE = "team.settle"
    TEAM_PAY = "team.pay"
    DATA_DELETE = "data.delete"

    @staticmethod
    def write_permission_for_page(code):
        from app.core.permissions_catalog import write_permission_for_page

        return write_permission_for_page(code)


perms = _Codes

PAGE_PREFIX = "pg."
EDIT_SUFFIX = ".edit"
DELETE_PREFIX = "del."
BILLING_MANAGE = "billing.manage"

# (grupo, rótulo, [(chave, rótulo, prefixos de URL, código antigo do módulo)])
ACCESS_GROUPS: tuple[tuple[str, str, tuple[tuple[str, str, tuple[str, ...], str | None], ...]], ...] = (
    ("inicio", "Início e agenda", (
        ("inicio", "Início", ("/dashboard", "/meu-perfil", "/contexto", "/pecuaria"), perms.PAGE_DASHBOARD),
        ("agenda", "Agenda", ("/fertilizacao/agendamentos",), perms.PAGE_AGENDA),
        ("mapa", "Mapa da fazenda", ("/mapa",), perms.PAGE_MAP),
    )),
    ("propriedade", "Propriedade", (
        ("fazendas", "Fazendas", ("/fazendas", "/primeiros-passos"), perms.PAGE_PRODUCTIVE_UNIT),
        ("safras", "Safras", ("/safras",), perms.PAGE_PRODUCTIVE_UNIT),
        ("setores", "Setores e talhões", ("/setores", "/talhoes"), perms.PAGE_PRODUCTIVE_UNIT),
        ("variedades", "Variedades", ("/variedades",), perms.PAGE_VARIETIES),
        ("equipe", "Equipe e diárias", ("/equipe",), perms.PAGE_TEAM),
        ("sisgeo", "SiSGeo (análise de área)", ("/analise-area",), None),
    )),
    ("lavoura", "Lavoura", (
        ("lavoura", "Visão geral", ("/lavoura", "/operacoes"), perms.PAGE_OPERATIONS),
        ("adubacao", "Adubação", ("/fertilizacao", "/insumos/recomendacao"), perms.PAGE_OPERATIONS),
        ("solo", "Análise de solo", ("/analise-solo",), perms.PAGE_SOIL),
        ("pragas", "Pragas e pulverizações", ("/pragas",), perms.PAGE_PESTS),
    )),
    ("clima", "Clima e Água", (
        ("balanco", "Balanço e previsão", ("/clima-agua",), perms.PAGE_RAINFALL),
        ("irrigacao", "Irrigação", ("/irrigacao",), perms.PAGE_IRRIGATION),
        ("chuva", "Chuva e alertas", ("/pluviometria",), perms.PAGE_RAINFALL),
    )),
    ("colheita", "Colheita e venda", (
        ("lotes", "Lotes e colheitas", ("/producao",), perms.PAGE_PRODUCTION),
        ("classificacao", "Classificação", ("/producao/classificacao",), perms.PAGE_PRODUCTION),
        ("comercializacao", "Comercialização", ("/producao/comercializacao",), perms.PAGE_PRODUCTION),
        ("notas", "Notas fiscais", ("/notas-fiscais", "/producao/nfe"), perms.PAGE_PRODUCTION),
        ("relatorio", "Relatório da safra", (), None),
    )),
    ("insumos", "Insumos e máquinas", (
        ("insumos", "Visão geral", ("/insumos",), perms.PAGE_INPUTS),
        ("estoque", "Estoque", ("/insumos/estoque",), perms.PAGE_INPUTS),
        ("maquinas", "Máquinas e bens", ("/insumos/patrimonio",), perms.PAGE_ASSETS),
        ("manutencoes", "Manutenções", ("/insumos/patrimonio/manutencoes",), perms.PAGE_ASSETS),
    )),
    ("financeiro", "Financeiro", (
        ("extrato", "Extrato", ("/gestao-financeira",), perms.PAGE_FINANCE),
        ("contas", "Contas a pagar e receber", ("/gestao-financeira/contas",), perms.PAGE_FINANCE),
        ("financiamentos", "Financiamentos rurais", ("/gestao-financeira/financiamentos",), perms.PAGE_FINANCE),
        ("custos", "Custos por setor", ("/custos-por-setor",), perms.PAGE_FINANCE),
    )),
    ("documentos", "Documentos", (
        ("assinatura_docs", "Assinatura de documentos", ("/assinatura-digital",), None),
        ("certificados", "Central de Certificados", ("/certificados-digitais",), None),
    )),
)

SOON_PAGES: frozenset[str] = frozenset({"relatorio"})
# Página criada depois que os perfis já estavam em uso: a falta dela não marca o usuário como "ajustado".
UNCOUNTED_PAGES: frozenset[str] = frozenset({"sisgeo"})
ALWAYS_VISIBLE_PAGES: frozenset[str] = frozenset({"inicio"})

PAGE_GROUP: dict[str, str] = {key: group for group, _, pages in ACCESS_GROUPS for key, *_ in pages}
PAGE_LABEL: dict[str, str] = {key: label for _, _, pages in ACCESS_GROUPS for key, label, *_ in pages}
PAGE_LEGACY: dict[str, str | None] = {key: legacy for _, _, pages in ACCESS_GROUPS for key, _, _, legacy in pages}
GROUP_LABEL: dict[str, str] = {group: label for group, label, _ in ACCESS_GROUPS}
PAGE_KEYS: tuple[str, ...] = tuple(PAGE_GROUP)
GROUP_KEYS: tuple[str, ...] = tuple(GROUP_LABEL)

# Prefixo mais longo primeiro: /producao/comercializacao antes de /producao.
PAGE_PATH_PREFIXES: tuple[tuple[str, str], ...] = tuple(sorted(
    ((prefix, key) for _, _, pages in ACCESS_GROUPS for key, _, prefixes, _ in pages for prefix in prefixes),
    key=lambda item: -len(item[0]),
))

# Equipe e diárias: dinheiro liberado à parte (mesmos códigos de antes).
TEAM_MONEY: tuple[tuple[str, str, str], ...] = (
    (perms.TEAM_VALUES, "Ver valores em R$", "Diárias, salários e totais"),
    (perms.TEAM_PERSONAL, "Ver dados pessoais", "CPF, telefone e Pix"),
    (perms.TEAM_ADVANCES, "Lançar vales", "Adiantamentos, mesmo acima do saldo"),
    (perms.TEAM_SETTLE, "Fazer acertos", "Fechar e cancelar acertos"),
    (perms.TEAM_PAY, "Confirmar pagamentos", "Marcar o que foi pago"),
)
TEAM_MONEY_CODES: tuple[str, ...] = tuple(code for code, _, _ in TEAM_MONEY)


def view_code(key: str) -> str:
    return PAGE_PREFIX + key


def edit_code(key: str) -> str:
    return PAGE_PREFIX + key + EDIT_SUFFIX


def delete_code(group: str) -> str:
    return DELETE_PREFIX + group


def page_for_path(path: str) -> str | None:
    for prefix, key in PAGE_PATH_PREFIXES:
        if path == prefix or path.startswith(prefix + "/"):
            return key
    return None


def access_permission_definitions() -> tuple[tuple[str, str], ...]:
    rows: list[tuple[str, str]] = []
    for _, group_label, pages in ACCESS_GROUPS:
        for key, label, _, _ in pages:
            rows.append((view_code(key), f"Ver a página {label} ({group_label})."))
            rows.append((edit_code(key), f"Editar na página {label} ({group_label})."))
    for group, label, _ in ACCESS_GROUPS:
        rows.append((delete_code(group), f"Excluir registros em {label}."))
    rows.append((BILLING_MANAGE, "Assinatura do SiSFarm: plano, cobranças e pagamento."))
    return tuple(rows)


def uses_page_access(codes) -> bool:
    return any(code.startswith(PAGE_PREFIX) for code in codes)


def expand_access_codes(codes) -> frozenset[str]:
    """Completa os códigos nos dois sentidos (papéis antigos ↔ acesso por página)."""
    result = set(codes)
    if not uses_page_access(result):
        # Papéis antigos: cada módulo libera todas as páginas dele.
        any_page = False
        for key, legacy in PAGE_LEGACY.items():
            if not legacy or legacy not in result:
                continue
            any_page = True
            result.add(view_code(key))
            write = perms.write_permission_for_page(legacy)
            if write and write in result:
                result.add(edit_code(key))
        if perms.PAGE_PRODUCTIVE_UNIT in result:  # quem cuida das fazendas usa o SiSGeo
            result.add(view_code("sisgeo"))
            if edit_code("fazendas") in result:
                result.add(edit_code("sisgeo"))
        if perms.PAGE_IRRIGATION in result and view_code("balanco") not in result:
            result.add(view_code("balanco"))
            any_page = True
        if any_page or perms.PAGE_DASHBOARD in result:
            # Documentos não tinham permissão própria: quem entrava no sistema usava.
            for key in ("assinatura_docs", "certificados"):
                result.update({view_code(key), edit_code(key)})
        if perms.DATA_DELETE in result:
            result.update(delete_code(group) for group in GROUP_KEYS)
        return frozenset(result)
    # Acesso por página: deriva os códigos antigos que o resto do sistema confere.
    has_edit = False
    for key, legacy in PAGE_LEGACY.items():
        if view_code(key) not in result:
            continue
        if legacy:
            result.add(legacy)
        if edit_code(key) in result:
            has_edit = True
            write = perms.write_permission_for_page(legacy) if legacy else None
            if write:
                result.add(write)
    if view_code("inicio") in result:
        result.add(perms.PAGE_MOBILE)
        if has_edit:
            result.add(perms.WRITE_MOBILE)
    if any(code.startswith(DELETE_PREFIX) for code in result):
        result.add(perms.DATA_DELETE)
    return frozenset(result)


# ---- Perfis prontos (ponto de partida; o administrador ajusta página a página) ----
NONE, VIEW, EDIT = 0, 1, 2


def _levels(rule) -> dict[str, int]:
    return {key: rule(PAGE_GROUP[key], key) for key in PAGE_KEYS}


ACCESS_PROFILES: tuple[dict, ...] = (
    {
        "key": "gerente", "label": "Gerente da fazenda",
        "desc": "cuida da fazenda toda, inclusive o dinheiro da equipe",
        "levels": _levels(lambda g, k: EDIT), "team": TEAM_MONEY_CODES,
    },
    {
        "key": "encarregado", "label": "Encarregado de campo",
        "desc": "aponta o dia e registra o manejo, sem ver dinheiro",
        "levels": _levels(lambda g, k: NONE if g in {"colheita", "financeiro", "documentos"} else (
            EDIT if k in {"agenda", "equipe", "adubacao", "pragas", "irrigacao", "chuva"} else VIEW)),
        "team": (),
    },
    {
        "key": "agronomia", "label": "Agronomia",
        "desc": "planeja e acompanha a lavoura, o clima e os setores",
        "levels": _levels(lambda g, k: EDIT if g in {"lavoura", "clima"} or k in {"agenda", "mapa", "setores", "variedades", "sisgeo"} else (
            NONE if g in {"colheita", "financeiro", "documentos"} or k == "equipe" else VIEW)),
        "team": (),
    },
    {
        "key": "colheita", "label": "Colheita e venda",
        "desc": "cuida dos lotes, da classificação e das vendas",
        "levels": _levels(lambda g, k: EDIT if k in {"lotes", "classificacao", "comercializacao"} else (
            VIEW if k in {"notas", "relatorio", "inicio"} else NONE)),
        "team": (),
    },
    {
        "key": "financeiro", "label": "Financeiro",
        "desc": "cuida das contas, das notas e dos pagamentos da equipe",
        "levels": _levels(lambda g, k: EDIT if g == "financeiro" or k == "notas" else (
            VIEW if k in {"inicio", "equipe"} else NONE)),
        "team": (perms.TEAM_VALUES, perms.TEAM_ADVANCES, perms.TEAM_SETTLE, perms.TEAM_PAY),
    },
    {
        "key": "consulta", "label": "Só consulta",
        "desc": "acompanha tudo, sem mudar nada",
        "levels": _levels(lambda g, k: VIEW), "team": (perms.TEAM_VALUES,),
    },
)
PROFILE_BY_KEY: dict[str, dict] = {profile["key"]: profile for profile in ACCESS_PROFILES}
PROFILE_BY_LABEL: dict[str, dict] = {profile["label"]: profile for profile in ACCESS_PROFILES}


def codes_from_access(levels: dict[str, int], team, deletes) -> frozenset[str]:
    """Converte a escolha da tela (nível por página, dinheiro da equipe, exclusão por grupo) em códigos."""
    codes: set[str] = set()
    for key in PAGE_KEYS:
        level = int(levels.get(key, NONE) or 0)
        if key in ALWAYS_VISIBLE_PAGES:
            level = max(level, VIEW)
        if level >= VIEW:
            codes.add(view_code(key))
        if level >= EDIT:
            codes.add(edit_code(key))
    if view_code("equipe") in codes:
        codes.update(code for code in team if code in TEAM_MONEY_CODES)
    for group in deletes:
        if group in GROUP_LABEL and any(
            edit_code(key) in codes for key, g in PAGE_GROUP.items() if g == group
        ):
            codes.add(delete_code(group))
    return frozenset(codes)


def access_from_codes(codes) -> dict:
    """Lê os códigos efetivos de um usuário no formato da tela."""
    codes = expand_access_codes(codes)
    levels = {
        key: EDIT if edit_code(key) in codes else VIEW if view_code(key) in codes else NONE
        for key in PAGE_KEYS
    }
    levels["inicio"] = max(levels["inicio"], VIEW)
    return {
        "levels": levels,
        "team": [code for code in TEAM_MONEY_CODES if code in codes],
        "deletes": [group for group in GROUP_KEYS if delete_code(group) in codes],
    }


def closest_profile(levels: dict[str, int], team) -> tuple[dict, int]:
    """Perfil pronto mais parecido e quantos itens diferem dele."""
    team_set = set(team)

    def diff(profile: dict) -> int:
        return sum(1 for key in PAGE_KEYS if key not in UNCOUNTED_PAGES and levels.get(key, 0) != profile["levels"][key]) + sum(
            1 for code in TEAM_MONEY_CODES if (code in team_set) != (code in profile["team"])
        )

    best = min(ACCESS_PROFILES, key=diff)
    return best, diff(best)
