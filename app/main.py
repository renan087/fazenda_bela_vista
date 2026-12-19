import asyncio
import logging
import time
import traceback
from contextlib import asynccontextmanager, suppress
from urllib.parse import quote, urlsplit

from fastapi import FastAPI, Request
from fastapi.openapi.docs import get_redoc_html, get_swagger_ui_html
from fastapi.openapi.utils import get_openapi
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, PlainTextResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.middleware.sessions import SessionMiddleware
from starlette.concurrency import run_in_threadpool

from app.core.admin_access import is_super_admin_email
from app.core.support_session import support_organization_id
from app.core.config import get_settings
from app.core.seo import CRAWLER_FILES, MARKETING_AI_PAGES, PUBLIC_HOST_ALIASES, PUBLIC_PAGES, RENDER_HOST
from app.db.init_db import create_tables
from app.db.migrations import run_migrations
from app.api.mobile.router import router as mobile_api_router
from app.services.mobile.maintenance import run_mobile_maintenance_loop
from app.services.marketing.runner import run_marketing_loop
from app.db.init_db import seed_admin
from app.db.init_db import seed_demo_data
from app.db.session import SessionLocal
from app.services.farm_plan_guard import FarmPlanRestriction
from app.services.rbac_service import seed_rbac_for_all_organizations
from app.models import User
from app.repositories.farm import FarmRepository
from app.routers.asaas_webhook import router as asaas_webhook_router
from app.routers.mercadopago_webhook import router as mercadopago_webhook_router
from app.routers.whatsapp_webhook import router as whatsapp_webhook_router
from app.routers.amazon_ses_webhook import router as amazon_ses_webhook_router
from app.routers.whatsapp_record_access import router as whatsapp_record_access_router
from app.routers.assistant_shared_reports import router as assistant_shared_reports_router
from app.routers.api import router as api_router
from app.routers.scanner import router as scanner_router
from app.routers.sisgeo_digitalizar import router as sisgeo_digitalizar_router
from app.routers.auth import api_router as auth_api_router
from app.routers.auth import router as auth_router
from app.routers.authenticator import router as authenticator_router
from app.services.audit_log_service import append_audit_event, client_ip
from app.services.asaas_environment import app_public_base
from app.services.maintenance import is_render_host_redirect_enabled
from app.services.backup_service import run_backup_automation_loop, run_backup_repository_monitor_loop
from app.services.coffee_quotes import seed_cepea_coffee_quotes_from_bundle
from app.services.coffee_quote_sync_service import run_coffee_quote_sync_loop
from app.services.asaas_card_migration_worker import run_card_migration_loop
from app.services.mercadopago_pix_orders import run_mercadopago_pix_loop
from app.services.mercadopago_subscriptions import run_mercadopago_loop
from app.services.subscription_reconciliation import run_subscription_reconciliation_loop
from app.services.billing_notices import run_billing_notice_loop
from app.services.whatsapp_lifecycle import run_whatsapp_lifecycle_loop
from app.services.data_change_audit import (
    install_data_change_audit_listeners,
    reset_data_change_audit_context,
    set_data_change_audit_context,
)
from app.middleware.web_module_permission import WebModulePermissionMiddleware
from app.middleware.maintenance import MaintenanceMiddleware
from app.middleware.subscription_enforcement import SubscriptionEnforcementMiddleware
from app.services.runtime_memory_monitor import get_current_rss_mb, run_runtime_memory_monitor
from app.web.routes import router as web_router
from app.web.brand_links import router as brand_links_router
from app.web.digital_documents import router as digital_documents_router
from app.web.team import router as team_router
from app.web.livestock import router as livestock_router
from app.web.marketing import router as marketing_router

logger = logging.getLogger(__name__)
req_mem_logger = logging.getLogger("uvicorn.error")
settings = get_settings()


def _skip_http_audit_path(path: str) -> bool:
    path = path or ""
    return (
        path.startswith("/static/")
        or path == "/health"
        or path.startswith("/favicon")
        or path == "/auditoria"
        or path.startswith("/auditoria?")
        or path == "/meu-perfil/avatar"
        or path.startswith("/usuarios/") and path.endswith("/avatar")
    )


def _session_value(request: Request, key: str):
    try:
        if "session" not in request.scope:
            return None
        return request.session.get(key)
    except (AssertionError, RuntimeError, KeyError):
        return None


def _scanner_purge_loop():
    from app.services.scanner_scans import purge_loop

    return purge_loop()


def _sisgeo_cache_loop():
    from app.services.area_cache import run_cache_loop

    return run_cache_loop()


def _sisgeo_jobs_loop():
    from app.services.sisgeo_jobs import run_jobs_loop

    return run_jobs_loop()


def _sisgeo_report_loop():
    from app.services.area_report_jobs import run_report_loop

    return run_report_loop()


@asynccontextmanager
async def lifespan(app: FastAPI):
    from app.services.assistant_audio import audio_retention_loop
    from app.services.purchase_note_uploads import upload_cleanup_loop
    from app.services.dorama_assistant import initialize_access
    create_tables()
    run_migrations()
    with SessionLocal() as db:
        initialize_access(db)
        seed_admin(db)
        seed_rbac_for_all_organizations(db)
        seed_demo_data(db)
        seeded_coffee_quotes = seed_cepea_coffee_quotes_from_bundle(FarmRepository(db))
        if seeded_coffee_quotes:
            logger.info("Serie historica CEPEA de cafe sincronizada a partir do bundle: %s registros.", seeded_coffee_quotes)
        from app.services.rural_financing_rates import seed_rural_financing_reference_tables
        seeded_financing_refs = seed_rural_financing_reference_tables(db)
        if seeded_financing_refs["programs"] or seeded_financing_refs["indexes"]:
            logger.info(
                "Tabelas de credito rural populadas: %s taxas Plano Safra, %s indices BCB.",
                seeded_financing_refs["programs"],
                seeded_financing_refs["indexes"],
            )
    background_tasks: list[asyncio.Task] = [
        asyncio.create_task(audio_retention_loop()),
        asyncio.create_task(upload_cleanup_loop()),
        asyncio.create_task(_scanner_purge_loop()),
        asyncio.create_task(run_backup_automation_loop()),
        asyncio.create_task(run_backup_repository_monitor_loop()),
        asyncio.create_task(run_billing_notice_loop()),
        asyncio.create_task(run_whatsapp_lifecycle_loop()),
        asyncio.create_task(run_mobile_maintenance_loop()),
        asyncio.create_task(run_marketing_loop()),
        asyncio.create_task(_sisgeo_cache_loop()),
        asyncio.create_task(_sisgeo_jobs_loop()),
        asyncio.create_task(_sisgeo_report_loop()),
    ]
    if settings.mercadopago_sandbox or settings.mercadopago_live_enabled:
        background_tasks.append(asyncio.create_task(run_mercadopago_loop()))
    else:
        background_tasks.extend([
            asyncio.create_task(run_card_migration_loop()),
            asyncio.create_task(run_subscription_reconciliation_loop()),
        ])
    if settings.mercadopago_pix_enabled or (settings.mercadopago_pix_test_access_token or "").strip():
        background_tasks.append(asyncio.create_task(run_mercadopago_pix_loop()))
    if settings.coffee_quote_sync_enabled:
        background_tasks.append(asyncio.create_task(run_coffee_quote_sync_loop()))
    if settings.memory_monitor_enabled:
        logger.info(
            "MEM_MONITOR enable requested interval_seconds=%s",
            settings.memory_monitor_interval_seconds,
        )
        background_tasks.append(
            asyncio.create_task(
                run_runtime_memory_monitor(settings.memory_monitor_interval_seconds)
            )
        )
    else:
        logger.info("MEM_MONITOR disabled by configuration")
    try:
        yield
    finally:
        for task in background_tasks:
            task.cancel()
        for task in background_tasks:
            with suppress(asyncio.CancelledError):
                await task


app = FastAPI(
    title=settings.app_name,
    lifespan=lifespan,
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
)
install_data_change_audit_listeners()


def _docs_access_allowed(request: Request) -> bool:
    email = _session_value(request, "user_email")
    if not email:
        return False
    with SessionLocal() as db:
        user = db.query(User).filter(User.email == email, User.is_active.is_(True)).first()
        if not user or not is_super_admin_email(user.email):
            return False
        return bool(user.organization and user.organization.slug == "sisfarm")


def _docs_redirect(request: Request) -> RedirectResponse:
    target = "/dashboard" if _session_value(request, "user_email") else "/login"
    return RedirectResponse(url=target, status_code=303)


def _custom_openapi_schema() -> dict:
    if app.openapi_schema:
        return app.openapi_schema
    app.openapi_schema = get_openapi(
        title=settings.app_name,
        version="1.0.0",
        routes=app.routes,
    )
    return app.openapi_schema


@app.middleware("http")
async def search_engine_indexing(request: Request, call_next):
    """Consolida páginas públicas e exclui a área operacional do índice."""
    path = request.url.path or "/"
    host = request.url.hostname
    public_path = path.rstrip("/") or "/"
    method_is_public = request.method in {"GET", "HEAD"}
    public_base = app_public_base()
    public_host = urlsplit(public_base).hostname
    if method_is_public and (public_path in PUBLIC_PAGES or public_path in MARKETING_AI_PAGES or public_path in CRAWLER_FILES):
        query = f"?{request.url.query}" if request.url.query else ""
        if host in PUBLIC_HOST_ALIASES - {public_host} or (host == public_host and path != public_path):
            return RedirectResponse(f"{public_base}{public_path}{query}", status_code=301)
        if host == RENDER_HOST and host != public_host and await run_in_threadpool(is_render_host_redirect_enabled, SessionLocal):
            return RedirectResponse(f"{public_base}{public_path}{query}", status_code=302, headers={"Cache-Control": "no-store"})

    response = await call_next(request)
    public_signup = path != "/cadastro" or getattr(request.state, "public_signup_page", False)
    public_document = host == public_host and method_is_public and response.status_code == 200 and (
        path in CRAWLER_FILES or path in MARKETING_AI_PAGES or (path in PUBLIC_PAGES and public_signup)
    )
    public_asset = path.startswith("/static/") and not path.startswith(("/static/generated/", "/static/uploads/"))
    if not (public_document or public_asset):
        response.headers.setdefault("X-Robots-Tag", "noindex, nofollow")
    return response


@app.middleware("http")
async def request_memory_diagnostics(request: Request, call_next):
    path = request.url.path or ""
    should_trace = not (path == "/health" or path.startswith("/static/"))
    rss_before = get_current_rss_mb() if should_trace else None
    started = time.perf_counter()
    status_code = 500
    response = None
    try:
        response = await call_next(request)
        status_code = response.status_code
        return response
    finally:
        if should_trace:
            duration_ms = (time.perf_counter() - started) * 1000.0
            rss_after = get_current_rss_mb()
            if rss_before is not None and rss_after is not None:
                delta_mb = rss_after - rss_before
                if abs(delta_mb) >= 0.5 or rss_after >= 280.0 or rss_before >= 280.0:
                    req_mem_logger.info(
                        (
                            "REQ_MEM method=%s path=%s status=%s duration_ms=%.1f "
                            "rss_before_mb=%.2f rss_after_mb=%.2f delta_mb=%.2f"
                        ),
                        request.method,
                        path,
                        status_code,
                        duration_ms,
                        rss_before,
                        rss_after,
                        delta_mb,
                    )


def _audit_actor_for_email(email, support_org_id=None):
    with SessionLocal() as db:
        actor = db.query(User).filter(User.email == email, User.is_active.is_(True)).first()
        if actor:
            payload = {"actor_user_id": actor.id, "actor_email": actor.email, "organization_id": actor.organization_id}
            if support_org_id and is_super_admin_email(actor.email):
                # modo suporte: o que o super admin faz conta para a organização visitada
                payload["organization_id"] = support_org_id
                payload["support_from_organization_id"] = actor.organization_id
            return payload
    return None


def _support_org_from_session(request):
    try:
        return support_organization_id(request)
    except Exception:
        return None


class AuditAuthenticatedHttpMiddleware(BaseHTTPMiddleware):
    """Deve ficar *depois* de SessionMiddleware no stack para existir request.session."""

    async def dispatch(self, request: Request, call_next):
        path = request.url.path or ""
        if _skip_http_audit_path(path):
            return await call_next(request)
        started = time.perf_counter()
        status_code = 500
        audit_token = None
        actor_payload = None
        try:
            try:
                email = request.session.get("user_email")
            except AssertionError:
                email = None
            if email:
                actor_payload = await run_in_threadpool(_audit_actor_for_email, email, _support_org_from_session(request))
                if actor_payload:
                    audit_token = set_data_change_audit_context(
                        **{k: v for k, v in actor_payload.items() if k != "support_from_organization_id"},
                        http_method=request.method,
                        path=path[:500],
                        ip_address=client_ip(request) or None,
                        user_agent=(request.headers.get("user-agent") or "")[:400] or None,
                    )
        except Exception:
            logger.exception("Falha ao preparar contexto de auditoria de dados")
        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        finally:
            reset_data_change_audit_context(audit_token)
            duration_ms = (time.perf_counter() - started) * 1000.0
            try:
                if actor_payload is None:
                    try:
                        email = request.session.get("user_email")
                    except AssertionError:
                        email = None
                    if email:
                        actor_payload = await run_in_threadpool(_audit_actor_for_email, email, _support_org_from_session(request))
                # Nunca use "return" aqui: em finally isso substitui o return do try e devolve None ao Starlette.
                if actor_payload:
                    await run_in_threadpool(
                        append_audit_event,
                        event_type="http.request",
                        outcome="success" if status_code < 400 else "failure",
                        request=request,
                        actor_user_id=actor_payload["actor_user_id"],
                        actor_email=actor_payload["actor_email"],
                        organization_id=actor_payload["organization_id"],
                        status_code=status_code,
                        duration_ms=round(duration_ms, 2),
                        metadata=({"suporte": True, "organizacao_propria": actor_payload["support_from_organization_id"]}
                                  if "support_from_organization_id" in actor_payload else None),
                    )
            except Exception:
                logger.exception("Falha no middleware de auditoria HTTP")


@app.get("/health")
async def health():
    """Resposta mínima para health check (evite usar /login no Render)."""
    return PlainTextResponse("ok", status_code=200)


@app.api_route("/favicon.ico", methods=["GET", "HEAD"], include_in_schema=False)
def favicon():
    return FileResponse("app/static/favicon.ico", media_type="image/x-icon")


@app.get("/docs", include_in_schema=False)
def api_docs(request: Request):
    if not _docs_access_allowed(request):
        return _docs_redirect(request)
    return get_swagger_ui_html(openapi_url="/openapi.json", title=f"{settings.app_name} - API Docs")


@app.get("/redoc", include_in_schema=False)
def api_redoc(request: Request):
    if not _docs_access_allowed(request):
        return _docs_redirect(request)
    return get_redoc_html(openapi_url="/openapi.json", title=f"{settings.app_name} - ReDoc")


@app.get("/openapi.json", include_in_schema=False)
def openapi_json(request: Request):
    if not _docs_access_allowed(request):
        return JSONResponse({"detail": "Acesso negado."}, status_code=403)
    return JSONResponse(_custom_openapi_schema())


@app.exception_handler(FarmPlanRestriction)
async def farm_plan_restriction_handler(request: Request, exc: FarmPlanRestriction):
    session = request.scope.get("session")
    if session is not None and "text/html" in request.headers.get("accept", "") and not request.url.path.startswith("/api/"):
        session["flash"] = {"kind": "error", "message": exc.detail}
        referer = request.headers.get("referer", "")
        target = referer if referer.startswith(str(request.base_url)) else "/dashboard"
        return RedirectResponse(target, status_code=303)
    return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    if isinstance(exc, StarletteHTTPException):
        raise exc
    tb = traceback.format_exc()
    logger.error(
        "ERRO 500 — %s %s\n%s",
        request.method,
        request.url.path,
        tb,
    )
    return HTMLResponse(content="Internal Server Error", status_code=500)


app.add_middleware(AuditAuthenticatedHttpMiddleware)
app.add_middleware(SubscriptionEnforcementMiddleware)
app.add_middleware(WebModulePermissionMiddleware)
app.add_middleware(MaintenanceMiddleware)
app.add_middleware(
    SessionMiddleware,
    secret_key=settings.secret_key,
    session_cookie=settings.session_cookie_name,
    max_age=settings.session_idle_timeout_seconds,
    same_site="lax",
    https_only=settings.is_production,
)


OLD_SISGEO_PATH = "/analise-area"


@app.middleware("http")
async def old_sisgeo_address(request: Request, call_next):
    """O SiSGeo saiu de /analise-area para /sisgeo: favoritos, links salvos e telas já abertas continuam valendo.

    Fica por fora das regras de acesso; quem confere a permissão é o endereço novo. O 308 mantém o método e os dados enviados.
    """
    path = request.url.path
    if path == OLD_SISGEO_PATH or path.startswith(OLD_SISGEO_PATH + "/"):
        query = f"?{request.url.query}" if request.url.query else ""
        target = "/sisgeo" + quote(path[len(OLD_SISGEO_PATH):], safe="/")
        return RedirectResponse(f"{target}{query}", status_code=308, headers={"Cache-Control": "no-store"})
    return await call_next(request)


app.mount("/static", StaticFiles(directory="app/static"), name="static")

app.include_router(auth_router)
app.include_router(authenticator_router)
app.include_router(asaas_webhook_router)
app.include_router(mercadopago_webhook_router)
app.include_router(whatsapp_webhook_router)
app.include_router(amazon_ses_webhook_router)
app.include_router(whatsapp_record_access_router)
app.include_router(assistant_shared_reports_router)
app.include_router(web_router)
app.include_router(digital_documents_router)
app.include_router(brand_links_router)
app.include_router(team_router)
app.include_router(livestock_router)
app.include_router(marketing_router)
app.include_router(auth_api_router)
app.include_router(api_router)
app.include_router(scanner_router)
app.include_router(sisgeo_digitalizar_router)
app.include_router(mobile_api_router)
