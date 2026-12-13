"""Bloqueia URLs web quando o usuario autenticado nao tem permissao de modulo."""

from __future__ import annotations

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, RedirectResponse, Response
from starlette.concurrency import run_in_threadpool

from app.core.path_access import is_public_web_prefix, required_access_for_web_path
from app.db.session import SessionLocal
from app.models import User
from app.services.rbac_service import permission_codes_for_user
from app.services.sisgeo_access import HOME as SISGEO_HOME, is_sisgeo_only, path_allowed as sisgeo_path_allowed

SISGEO_ONLY = "sisgeo_only"


def _permissions_for_email(email):
    with SessionLocal() as db:
        row = db.query(User).filter(User.email == email, User.is_active.is_(True)).first()
        if row is not None and is_sisgeo_only(row):
            return SISGEO_ONLY
        return permission_codes_for_user(db, row) if row else None


class WebModulePermissionMiddleware(BaseHTTPMiddleware):
    """Roda dentro do SessionMiddleware (registrar no app depois do Session)."""

    async def dispatch(self, request: Request, call_next) -> Response:
        path = request.url.path or ""
        if request.method == "OPTIONS" or path == "/" or is_public_web_prefix(path):
            return await call_next(request)
        required_permissions = required_access_for_web_path(path, request.method, request.query_params)
        if not required_permissions:
            return await call_next(request)
        try:
            email = request.session.get("user_email")
        except AssertionError:
            email = None
        if not email:
            return await call_next(request)
        permission_codes = await run_in_threadpool(_permissions_for_email, email)
        if permission_codes == SISGEO_ONLY:  # acesso provisório só ao SiSGeo
            if sisgeo_path_allowed(path):
                return await call_next(request)
            return RedirectResponse(url=SISGEO_HOME, status_code=303)
        if permission_codes is None or all(code in permission_codes for code in required_permissions):
            return await call_next(request)
        if request.method != "GET" and sisgeo_path_allowed(path):  # a tela do SiSGeo espera JSON, não outra página
            return JSONResponse({"ok": False, "message": "Você pode ver o SiSGeo, mas não fazer análises. Peça acesso de edição ao administrador da conta."},
                                status_code=403)
        if not permission_codes:
            request.session["flash"] = {
                "kind": "warning",
                "message": "Seu usuario ainda nao possui perfis de acesso configurados.",
            }
            return RedirectResponse(url="/sem-acesso", status_code=303)
        request.session["flash"] = {
            "kind": "error",
            "message": "Voce nao tem permissao para realizar esta acao.",
        }
        return RedirectResponse(url="/dashboard", status_code=303)
