"""Aplica os direitos do plano nas paginas web: modulos com cadeado e modo somente leitura por inadimplencia."""

from __future__ import annotations

import logging

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, RedirectResponse, Response
from starlette.concurrency import run_in_threadpool

from app.core.admin_access import is_super_admin_email
from app.core.path_access import is_public_web_prefix, required_permission_for_web_path
from app.core.timezone import today_in_app_timezone
from app.db.session import SessionLocal
from app.models import User
from app.services.entitlements import ALWAYS_ALLOWED_PREFIXES, compute_entitlements, feature_for_web_path, plan_module_for_web_path
from app.services.plan_usage import user_exceeds_plan

logger = logging.getLogger(__name__)

SAFE_METHODS = {"GET", "HEAD", "OPTIONS"}
# Alteracoes que continuam permitidas no modo somente leitura (conta, sessao e pagamento).
READ_ONLY_WRITE_ALLOWED = ALWAYS_ALLOWED_PREFIXES + ("/meu-perfil", "/contexto", "/logout", "/login", "/auth", "/notificacoes/lidas")


JSON_PREFIXES = ("/analise-area",)  # telas que enviam tudo por fetch: recebem a mensagem, não outra página


def _json_denied(message: str) -> JSONResponse:
    return JSONResponse({"ok": False, "message": message}, status_code=403)


def _starts_with_any(path: str, prefixes) -> bool:
    return any(path == prefix or path.startswith(prefix + "/") or path.startswith(prefix + "?") for prefix in prefixes)


def upgrade_url(module_code: str | None, feature_code: str | None = None) -> str:
    if feature_code:
        return f"/planos-disponiveis?recurso={feature_code}"
    return f"/planos-disponiveis?modulo={module_code}" if module_code else "/planos-disponiveis"


def _entitlements_for_email(email):
    with SessionLocal() as db:
        user = db.query(User).filter(User.email == email, User.is_active.is_(True)).first()
        entitlements = compute_entitlements(db, user.organization_id if user else None, today_in_app_timezone())
        return entitlements, bool(user and entitlements.max_users is not None and user_exceeds_plan(db, entitlements, user.id))


class SubscriptionEnforcementMiddleware(BaseHTTPMiddleware):
    """Roda dentro do SessionMiddleware. A equipe SiSFarm (super administrador) nunca e limitada."""

    async def dispatch(self, request: Request, call_next) -> Response:
        path = request.url.path or ""
        if path == "/" or is_public_web_prefix(path) or _starts_with_any(path, ALWAYS_ALLOWED_PREFIXES):
            return await call_next(request)
        try:
            email = request.session.get("user_email")
        except AssertionError:
            email = None
        if not email or is_super_admin_email(email):
            return await call_next(request)
        try:
            entitlements, excess_user = await run_in_threadpool(_entitlements_for_email, email)
        except Exception:
            logger.exception("Falha ao verificar o plano da organizacao")
            if request.method not in SAFE_METHODS and not _starts_with_any(path, READ_ONLY_WRITE_ALLOWED):
                return Response("Não foi possível verificar o plano. Tente novamente em instantes.", status_code=503)
            return await call_next(request)
        if entitlements.exempt:
            return await call_next(request)

        module = required_permission_for_web_path(path)
        plan_module = plan_module_for_web_path(path)
        if plan_module and entitlements.module_allowed(module) and not entitlements.module_allowed(plan_module):
            module = plan_module
        if not entitlements.module_allowed(module):
            if request.method in SAFE_METHODS:
                return RedirectResponse(url=upgrade_url(module), status_code=303)
            if _starts_with_any(path, JSON_PREFIXES):
                return _json_denied("O SiSGeo não faz parte do seu plano. Veja os planos em Minha assinatura.")
            request.session["flash"] = {"kind": "error", "message": "Este módulo não faz parte do seu plano."}
            return RedirectResponse(url=upgrade_url(module), status_code=303)

        feature = feature_for_web_path(path)
        if not entitlements.feature_allowed(feature):
            if request.method not in SAFE_METHODS:
                request.session["flash"] = {"kind": "error", "message": "Este recurso não faz parte do seu plano."}
            return RedirectResponse(url=upgrade_url(module, feature), status_code=303)

        blocked_write = request.method not in SAFE_METHODS and not _starts_with_any(path, READ_ONLY_WRITE_ALLOWED)
        if blocked_write and (excess_user or entitlements.read_only) and _starts_with_any(path, JSON_PREFIXES):
            return _json_denied("Sua conta está em modo consulta. Confira a situação do plano em Minha assinatura.")
        if excess_user and request.method not in SAFE_METHODS and not _starts_with_any(path, READ_ONLY_WRITE_ALLOWED):
            request.session["flash"] = {
                "kind": "error",
                "message": "Seu usuário está em modo consulta por exceder o limite do plano.",
            }
            return RedirectResponse(url="/minha-assinatura#regularizacao-plano", status_code=303)

        if entitlements.read_only and request.method not in SAFE_METHODS and not _starts_with_any(path, READ_ONLY_WRITE_ALLOWED):
            request.session["flash"] = {
                "kind": "error",
                "message": "Sistema em modo somente leitura. Confira a situação do plano em Minha assinatura para voltar a cadastrar e editar.",
            }
            referer = request.headers.get("referer") or ""
            target = referer if referer.startswith(str(request.base_url)) else "/minha-assinatura"
            return RedirectResponse(url=target, status_code=303)
        return await call_next(request)
