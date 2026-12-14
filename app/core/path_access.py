"""Mapeamento prefixo de URL -> permissao necessaria (middleware web). Mais especifico primeiro."""

from __future__ import annotations

from app.core.access_pages import BILLING_MANAGE, PAGE_GROUP, delete_code, edit_code, page_for_path, view_code
from app.core.permissions_catalog import (
    BACKUPS_MANAGE,
    DATA_DELETE,
    PAGE_AGENDA,
    PAGE_AGRONOMIC,
    PAGE_ASSETS,
    PAGE_DASHBOARD,
    PAGE_FINANCE,
    PAGE_INPUTS,
    PAGE_IRRIGATION,
    PAGE_MAP,
    PAGE_MOBILE,
    PAGE_OPERATIONS,
    PAGE_PESTS,
    PAGE_PRODUCTION,
    PAGE_PRODUCTIVE_UNIT,
    PAGE_RAINFALL,
    PAGE_SOIL,
    PAGE_TEAM,
    PAGE_VARIETIES,
    USERS_MANAGE,
    write_permission_for_page,
)

# Ordem: primeiro match vence (prefixos mais longos antes).
WEB_PATH_PERMISSION_PREFIXES: tuple[tuple[str, str], ...] = (
    ("/gestao-financeira", PAGE_FINANCE),
    ("/minha-assinatura", PAGE_FINANCE),
    ("/fertilizacao/agendamentos", PAGE_AGENDA),
    ("/fertilizacao", PAGE_OPERATIONS),
    ("/lavoura", PAGE_OPERATIONS),
    ("/operacoes", PAGE_OPERATIONS),
    ("/insumos/recomendacao", PAGE_OPERATIONS),
    ("/insumos/patrimonio", PAGE_ASSETS),
    ("/insumos", PAGE_INPUTS),
    ("/producao/comercializacao", PAGE_PRODUCTION),
    ("/notas-fiscais", PAGE_PRODUCTION),
    ("/producao", PAGE_PRODUCTION),
    ("/fazendas", PAGE_PRODUCTIVE_UNIT),
    ("/primeiros-passos", PAGE_PRODUCTIVE_UNIT),
    ("/safras", PAGE_PRODUCTIVE_UNIT),
    ("/custos-por-setor", PAGE_FINANCE),
    ("/setores", PAGE_PRODUCTIVE_UNIT),
    ("/talhoes", PAGE_PRODUCTIVE_UNIT),
    ("/variedades", PAGE_VARIETIES),
    ("/clima-agua", PAGE_RAINFALL),
    ("/irrigacao", PAGE_IRRIGATION),
    ("/pluviometria", PAGE_RAINFALL),
    ("/pragas", PAGE_PESTS),
    ("/analise-solo", PAGE_SOIL),
    ("/perfil-agronomico", PAGE_AGRONOMIC),
    ("/mapa", PAGE_MAP),
    ("/mobile", PAGE_MOBILE),
    ("/equipe", PAGE_TEAM),
    ("/usuarios", USERS_MANAGE),
    ("/backups", BACKUPS_MANAGE),
    ("/dashboard", PAGE_DASHBOARD),
    ("/meu-perfil", PAGE_DASHBOARD),
    ("/contexto", PAGE_DASHBOARD),
    ("/pecuaria", PAGE_DASHBOARD),
)

WEB_PATH_PUBLIC_PREFIXES: frozenset[str] = frozenset(
    {
        "/static/",
        "/health",
        "/login",
        "/sisgeo/entrar",
        "/logout",
        "/cadastro",
        "/acesso-whatsapp/",
        "/acesso-compartilhado/",
        "/validar",
        "/assinar/",
        "/marca/",  # o cliente desenha a marca a ferro pelo link
        "/termos",
        "/privacidade",
        "/marketing-ai",
        "/auth/",
        "/api/",
        "/docs",
        "/redoc",
        "/openapi",
        "/favicon",
        # Marketing: link rastreável, abertura, clique e saída da lista (públicos por natureza)
        "/l/",
        "/m/",
    }
)


DELETE_PATH_MARKERS: tuple[str, ...] = (
    "/excluir",
    "/remover",
    "/delete",
    "/deletar",
)

EDIT_PATH_MARKERS: tuple[str, ...] = (
    "/editar",
)

EDIT_QUERY_PARAM_NAMES: frozenset[str] = frozenset(
    {
        "edit_id",
        "edit_output_id",
        "edit_farm_id",
        "edit_plot_id",
        "transaction_edit_id",
        "card_edit_id",
        "launch",
        "transaction_launch",
        "card_launch",
    }
)

WRITE_EXEMPT_PREFIXES: frozenset[str] = frozenset(
    {
        "/contexto",
        "/meu-perfil",
        # Equipe: vale, acerto, pagamento e valores têm permissões próprias, conferidas nas regras
        # (app/services/team); quem acerta não precisa poder apontar.
        "/equipe/vales",
        "/equipe/acertos",
        "/equipe/valores",
        "/equipe/custo-fixo",
    }
)

MANAGE_ONLY_PERMISSIONS: frozenset[str] = frozenset({USERS_MANAGE, BACKUPS_MANAGE})


def is_delete_web_path(path: str) -> bool:
    normalized = (path or "").split("?")[0].rstrip("/") or "/"
    return any(marker in normalized for marker in DELETE_PATH_MARKERS)


def is_edit_web_request(path: str, query_params=None) -> bool:
    normalized = (path or "").split("?")[0].rstrip("/") or "/"
    if any(marker in normalized for marker in EDIT_PATH_MARKERS):
        return True
    if not query_params:
        return False
    try:
        readonly_view = str(query_params.get("view") or "").strip().lower() in {"1", "true", "sim", "yes"}
        if readonly_view:
            return False
        return any(name in query_params for name in EDIT_QUERY_PARAM_NAMES)
    except AttributeError:
        return False


def required_permissions_for_web_path(path: str, method: str = "GET", query_params=None) -> tuple[str, ...]:
    if not path:
        return ()
    path = path.split("?")[0]
    if path != "/" and path.endswith("/"):
        path = path.rstrip("/") or "/"
    for prefix, code in WEB_PATH_PERMISSION_PREFIXES:
        if path == prefix or path.startswith(prefix + "/"):
            required = [code]
            normalized_method = (method or "GET").upper()
            requires_write = normalized_method not in {"GET", "HEAD", "OPTIONS"} or is_edit_web_request(
                path,
                query_params,
            )
            if not requires_write or code in MANAGE_ONLY_PERMISSIONS:
                return tuple(required)
            if any(path == exempt or path.startswith(exempt + "/") for exempt in WRITE_EXEMPT_PREFIXES):
                return tuple(required)
            write_code = write_permission_for_page(code)
            if write_code:
                required.append(write_code)
            if is_delete_web_path(path):
                required.append(DATA_DELETE)
            return tuple(required)
    return ()


def _requires_write(path: str, method: str, query_params) -> bool:
    return (method or "GET").upper() not in {"GET", "HEAD", "OPTIONS"} or is_edit_web_request(path, query_params)


def required_access_for_web_path(path: str, method: str = "GET", query_params=None) -> tuple[str, ...]:
    """Permissões que o usuário precisa para abrir/alterar a URL, no acesso por página do menu.

    Páginas do menu pedem ``pg.<chave>`` (e ``pg.<chave>.edit`` / ``del.<grupo>`` ao alterar ou
    excluir). Assinatura do SiSFarm e Usuários são só de administradores. O resto segue a tabela
    antiga por módulo.
    """
    if not path:
        return ()
    path = path.split("?")[0]
    if path != "/" and path.endswith("/"):
        path = path.rstrip("/") or "/"
    if path == "/minha-assinatura" or path.startswith("/minha-assinatura/"):
        return (BILLING_MANAGE,)
    key = page_for_path(path)
    if not key:
        return required_permissions_for_web_path(path, method, query_params)
    required = [view_code(key)]
    if not _requires_write(path, method, query_params):
        return tuple(required)
    if any(path == exempt or path.startswith(exempt + "/") for exempt in WRITE_EXEMPT_PREFIXES):
        return tuple(required)
    required.append(edit_code(key))
    if is_delete_web_path(path):
        required.append(delete_code(PAGE_GROUP[key]))
    return tuple(required)


def required_permission_for_web_path(path: str) -> str | None:
    required = required_permissions_for_web_path(path)
    return required[0] if required else None


def is_public_web_prefix(path: str) -> bool:
    if not path:
        return True
    if path in ("/",):
        return True
    for p in WEB_PATH_PUBLIC_PREFIXES:
        if path.startswith(p):
            return True
    return False
