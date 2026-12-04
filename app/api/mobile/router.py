"""API do SiSFarm Mobile (``/api/m1``). Respostas sempre em JSON; erros em ``detail.code``/``detail.message``."""

from __future__ import annotations

import hashlib
import logging
import uuid
from datetime import datetime
from typing import Any, Literal

from fastapi import APIRouter, Depends, Query, Request, Response, status
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.core.timezone import utc_now
from app.db.session import get_db
from app.models import CropSeason, Farm, MediaObject, MobileDevice, Plot, User
from app.services import authenticator as mfa
from app.services import login_throttle, media_storage
from app.services.audit_log_service import append_audit_event
from app.services.email_service import send_access_code_email
from app.services.mobile import auth as mobile_auth
from app.services.mobile import sync, tokens
from app.services.mobile.entities import HANDLERS
from app.services.mobile.scope import NoOrganization, compute_scope
from app.api.mobile.deps import NO_STORE, MobileContext, api_error, ensure_app_access, get_mobile_context
from app.core.security import authenticate_user

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/m1", tags=["mobile"])

API_VERSION = 1
MIN_APP_VERSION = "0.1.0"


# --- Esquemas ------------------------------------------------------------------------------------

class DeviceIn(BaseModel):
    installation_id: str = Field(min_length=16, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
    name: str = Field(default="", max_length=120)
    platform: Literal["android", "ios"] = "android"
    os_version: str = Field(default="", max_length=40)
    app_version: str = Field(default="", max_length=40)


class LoginIn(BaseModel):
    email: str = Field(max_length=120)
    password: str = Field(max_length=256)
    device: DeviceIn


class VerifyIn(BaseModel):
    email: str = Field(max_length=120)
    challenge_token: str = Field(max_length=200)
    code: str = Field(max_length=80)
    method: Literal["email", "totp", "recovery"] | None = None
    device: DeviceIn


class ResendIn(BaseModel):
    email: str = Field(max_length=120)
    challenge_token: str = Field(max_length=200)


class RefreshIn(BaseModel):
    refresh_token: str = Field(max_length=200)


class OpModel(BaseModel):
    op_id: uuid.UUID
    entity: str = Field(max_length=40)
    action: Literal["create", "update", "delete"]
    record_uuid: uuid.UUID
    base_version: int | None = None
    payload: dict[str, Any] = Field(default_factory=dict)
    client_created_at: datetime | None = None
    grant_id: uuid.UUID | None = None


class PushIn(BaseModel):
    ops: list[OpModel]


class UploadIn(BaseModel):
    media_id: uuid.UUID
    entity: str = Field(max_length=40)
    record_uuid: uuid.UUID
    content_type: str = Field(max_length=80)
    size_bytes: int = Field(gt=0)
    sha256: str = Field(min_length=64, max_length=64)


# --- Público -------------------------------------------------------------------------------------

@router.get("/health")
def health():
    return {
        "api_version": API_VERSION,
        "min_app_version": MIN_APP_VERSION,
        "server_time": utc_now().isoformat(),
        "grant_public_key": tokens.grant_public_key_b64(),
    }


# --- Autenticação --------------------------------------------------------------------------------

def _client_ip(request: Request) -> str | None:
    forwarded = request.headers.get("x-forwarded-for", "")
    return forwarded.split(",")[0].strip() or (request.client.host if request.client else None)


def _device_info(device: DeviceIn) -> mobile_auth.DeviceInfo:
    return mobile_auth.DeviceInfo(**device.model_dump())


def _session_payload(db: Session, user: User, session: mobile_auth.Session_) -> dict:
    scope = compute_scope(db, user)
    organization = user.organization
    return {
        "status": "authenticated",
        "access_token": session.access_token,
        "expires_in": session.expires_in,
        "refresh_token": session.refresh_token,
        "device_id": str(session.device.id),
        "vault_key": session.vault_key,
        "grant": session.grant_token,
        "grant_public_key": tokens.grant_public_key_b64(),
        "user": {"id": user.id, "name": user.display_name or user.name, "email": user.email},
        "organization": {"id": scope.organization_id, "name": getattr(organization, "name", "")},
        "server_time": utc_now().isoformat(),
    }


def _authenticated(db: Session, request: Request, user: User, device: DeviceIn) -> dict:
    ensure_app_access(user)
    try:
        session = mobile_auth.complete_login(db, user, _device_info(device))
    except NoOrganization:
        db.rollback()
        raise api_error(status.HTTP_403_FORBIDDEN, "no_organization", "Seu usuário não está vinculado a uma organização.") from None
    append_audit_event(db=db, request=request, actor_user=user, event_type="auth.mobile.login.success",
                       metadata={"device_id": str(session.device.id), "platform": device.platform})
    db.commit()
    return _session_payload(db, user, session)


def _challenge_reply(user: User, token: str, stage: str) -> dict:
    methods = ["email"] if stage == "email" else ["totp", "recovery"]
    return {"status": "challenge", "challenge_token": token, "stage": stage, "methods": methods,
            "email_hint": mobile_auth.mask_email(user.email)}


def _mfa_error(error: mfa.AuthenticatorError):
    headers = {"Retry-After": str(error.retry_after)} if error.retry_after else None
    exc = api_error(error.status_code, error.code, str(error))
    if headers:
        exc.headers = {**exc.headers, **headers}
    return exc


@router.post("/auth/login")
def login(body: LoginIn, request: Request, db: Session = Depends(get_db)):
    email, ip = body.email.strip().lower(), _client_ip(request)
    wait = login_throttle.blocked_for(email, ip)
    if wait:
        exc = api_error(429, "rate_limited", "Muitas tentativas. Aguarde alguns minutos e tente novamente.")
        exc.headers = {**exc.headers, "Retry-After": str(wait)}
        raise exc
    user = db.query(User).filter(User.email == email).first()
    if not authenticate_user(user, body.password):
        login_throttle.register_failure(email, ip)
        append_audit_event(db=db, request=request, actor_user=user, actor_email=email, event_type="auth.mobile.login.failure",
                           outcome="failure", metadata={"reason": "invalid_credentials"})
        db.commit()
        raise api_error(status.HTTP_401_UNAUTHORIZED, "invalid_credentials", "E-mail ou senha não conferem.")
    login_throttle.register_success(email)
    ensure_app_access(user)  # só depois da senha certa: não revela quem está na lista
    stage = mobile_auth.first_stage(db, user, _device_info(body.device))
    if stage is None:
        return _authenticated(db, request, user, body.device)
    locked = mfa.lock_user(db, user.id)
    try:
        mfa.check_attempts(locked, utc_now())
        token, email_code = mobile_auth.start_challenge(db, locked, stage)
        if email_code is not None:
            send_access_code_email(locked.email, email_code)
    except mfa.AuthenticatorError as error:
        db.rollback()
        raise _mfa_error(error) from None
    except (RuntimeError, OSError):
        db.rollback()
        raise api_error(503, "delivery_failed", "Não foi possível enviar o código de acesso. Tente novamente.") from None
    db.commit()
    return _challenge_reply(locked, token, stage)


@router.post("/auth/verify")
def verify(body: VerifyIn, request: Request, db: Session = Depends(get_db)):
    user = db.query(User).filter(User.email == body.email.strip().lower()).first()
    if not user or not user.is_active:
        raise api_error(409, "challenge_expired", "A verificação expirou. Entre novamente.")
    user = mfa.lock_user(db, user.id)
    try:
        challenge = mobile_auth.read_challenge(db, user, body.challenge_token)
        if challenge.stage == "email":
            if body.method not in (None, "email"):
                raise mfa.AuthenticatorError("wrong_stage", "Use o código enviado por e-mail.", 409)
            mfa.verify_challenge_email(user, challenge, "".join(ch for ch in body.code if ch.isdigit())[:6])
            if mobile_auth.needs_second_stage(user):
                db.commit()
                return _challenge_reply(user, body.challenge_token, "totp")
        else:
            if body.method == "email":
                raise mfa.AuthenticatorError("wrong_stage", "Use o aplicativo autenticador.", 409)
            mfa.verify_active_factor(db, user, method=body.method or "totp", code=body.code)
    except mfa.AuthenticatorError as error:
        append_audit_event(db=db, request=request, actor_user=user, event_type="auth.mobile.2fa.failure",
                           outcome="failure", metadata={"code": error.code})
        db.commit()  # guarda a contagem de tentativas e a auditoria
        raise _mfa_error(error) from None
    db.delete(challenge)
    return _authenticated(db, request, user, body.device)


@router.post("/auth/resend")
def resend(body: ResendIn, db: Session = Depends(get_db)):
    user = db.query(User).filter(User.email == body.email.strip().lower()).first()
    if not user:
        raise api_error(409, "challenge_expired", "A verificação expirou. Entre novamente.")
    user = mfa.lock_user(db, user.id)
    try:
        challenge = mobile_auth.read_challenge(db, user, body.challenge_token)
        if challenge.stage != "email":
            raise mfa.AuthenticatorError("wrong_stage", "O e-mail está indisponível nesta etapa.", 409)
        mfa.check_attempts(user, utc_now())
        code = mfa.generate_challenge_email_code(challenge)
        send_access_code_email(user.email, code)
    except mfa.AuthenticatorError as error:
        db.rollback()
        raise _mfa_error(error) from None
    except (RuntimeError, OSError):
        db.rollback()
        raise api_error(503, "delivery_failed", "Não foi possível reenviar o código.") from None
    db.commit()
    return {"status": "sent"}


@router.post("/auth/refresh")
def refresh(body: RefreshIn, request: Request, db: Session = Depends(get_db)):
    try:
        device, new_refresh = tokens.rotate_refresh_token(db, body.refresh_token)
    except tokens.RefreshRejected as rejected:
        db.rollback()
        if rejected.reason == "reused":
            append_audit_event(db=db, request=request, event_type="auth.mobile.refresh.reused", outcome="failure")
            db.commit()
        raise api_error(401, f"refresh_{rejected.reason}", "Sessão expirada. Entre novamente.") from None
    user = db.get(User, device.user_id)
    if not user or not user.is_active:
        db.rollback()
        raise api_error(401, "user_inactive", "Usuário desativado. Fale com o administrador da fazenda.")
    if not mobile_auth.access_allowed(user):
        db.rollback()  # o refresh token atual continua valendo se a conta for liberada de novo
        ensure_app_access(user)
    if device.credential_stamp != mobile_auth.credential_stamp(user):
        tokens.revoke_device_tokens(db, device)
        db.commit()
        raise api_error(401, "credentials_changed", "Sua senha ou verificação em duas etapas mudou. Entre novamente.")
    try:
        scope = compute_scope(db, user)
    except NoOrganization:
        db.rollback()
        raise api_error(403, "no_organization", "Seu usuário não está vinculado a uma organização.") from None
    access, expires_in = tokens.create_access_token(user, device)
    grant = tokens.issue_offline_grant(db, device, scope)
    device.last_seen_at = utc_now()
    db.commit()
    return {"access_token": access, "expires_in": expires_in, "refresh_token": new_refresh, "grant": grant.token,
            "server_time": utc_now().isoformat()}


@router.post("/auth/logout")
def logout(ctx: MobileContext = Depends(get_mobile_context), db: Session = Depends(get_db)):
    """Encerra a sessão do aparelho. A chave do cofre continua no servidor: o mesmo usuário recupera
    os registros pendentes guardados no aparelho ao entrar de novo."""
    tokens.revoke_device_tokens(db, ctx.device)
    db.commit()
    return {"status": "signed_out"}


# --- Conta e aparelhos ---------------------------------------------------------------------------

@router.get("/me")
def me(ctx: MobileContext = Depends(get_mobile_context), db: Session = Depends(get_db)):
    grant = tokens.issue_offline_grant(db, ctx.device, ctx.scope)
    db.commit()
    e = ctx.scope.entitlements
    return {
        "user": {"id": ctx.user.id, "name": ctx.user.display_name or ctx.user.name, "email": ctx.user.email,
                 "avatar": _avatar_tag(ctx.user)},
        "organization_id": ctx.scope.organization_id,
        "modules": ctx.scope.modules(),
        "read_only": ctx.scope.read_only,
        "billing_state": e.billing_state,
        "plan_name": e.plan_name,
        "grant": grant.token,
        "server_time": utc_now().isoformat(),
    }


@router.get("/devices")
def list_devices(ctx: MobileContext = Depends(get_mobile_context), db: Session = Depends(get_db)):
    rows = db.query(MobileDevice).filter(MobileDevice.user_id == ctx.user.id).order_by(MobileDevice.created_at).all()
    return {"devices": [
        {"id": str(d.id), "name": d.name, "platform": d.platform, "app_version": d.app_version,
         "last_seen_at": d.last_seen_at.isoformat() if d.last_seen_at else None,
         "revoked": d.revoked_at is not None, "current": d.id == ctx.device.id}
        for d in rows
    ]}


@router.post("/devices/{device_id}/revoke")
def revoke_device(device_id: uuid.UUID, request: Request, ctx: MobileContext = Depends(get_mobile_context),
                  db: Session = Depends(get_db)):
    device = db.get(MobileDevice, device_id)
    if not device or device.user_id != ctx.user.id:
        raise api_error(404, "not_found", "Aparelho não encontrado.")
    device.revoked_at = utc_now()
    device.revoked_reason = "revogado pelo usuário"
    device.vault_key_encrypted = None  # dados guardados naquele aparelho ficam ilegíveis
    tokens.revoke_device_tokens(db, device)
    append_audit_event(db=db, request=request, actor_user=ctx.user, event_type="auth.mobile.device.revoked",
                       metadata={"device_id": str(device.id)})
    db.commit()
    return {"status": "revoked"}


# --- Dados de referência (fazendas, talhões, safras) ---------------------------------------------

@router.get("/reference")
def reference(ctx: MobileContext = Depends(get_mobile_context), db: Session = Depends(get_db)):
    from app.services.mobile.reference import build_reference

    return {**build_reference(db, ctx.user, ctx.scope), "server_time": utc_now().isoformat()}


# --- Sincronização -------------------------------------------------------------------------------

@router.get("/sync/watermark")
def sync_watermark(ctx: MobileContext = Depends(get_mobile_context), db: Session = Depends(get_db)):
    del ctx
    return {"cursor": sync.encode_cursor({"w": sync.current_watermark(db)})}


@router.get("/sync/snapshot")
def sync_snapshot(
    entity: str,
    farm_ids: list[int] = Query(default=[]),
    after: int = Query(default=0, ge=0),
    limit: int = Query(default=500, ge=1, le=1000),
    ctx: MobileContext = Depends(get_mobile_context),
    db: Session = Depends(get_db),
):
    return sync.snapshot(db, ctx.scope, farm_ids or sorted(ctx.scope.farm_ids), entity, after, limit)


@router.get("/sync/pull")
def sync_pull(
    cursor: str = Query(max_length=120),
    limit: int = Query(default=500, ge=1, le=1000),
    ctx: MobileContext = Depends(get_mobile_context),
    db: Session = Depends(get_db),
):
    try:
        result = sync.pull(db, ctx.scope, cursor, limit)
    except ValueError:
        raise api_error(400, "invalid_cursor", "Cursor inválido. Refaça a carga inicial.") from None
    result["farm_ids"] = sorted(ctx.scope.farm_ids)
    result["entities"] = sync.readable_entities(ctx.scope)
    result["modules"] = ctx.scope.modules()
    result["read_only"] = ctx.scope.read_only
    return result


@router.post("/sync/push")
def sync_push(body: PushIn, ctx: MobileContext = Depends(get_mobile_context), db: Session = Depends(get_db)):
    from app.core.config import get_settings

    if len(body.ops) > get_settings().mobile_sync_max_ops_per_push:
        raise api_error(413, "too_many_ops", "Lote grande demais. Envie em partes menores.")
    ops = [sync.OpIn(**op.model_dump()) for op in body.ops]
    return {"results": sync.push(db, ctx.user, ctx.device, ctx.scope, ops), "server_time": utc_now().isoformat()}


# --- Anexos (R2) ---------------------------------------------------------------------------------

def _record_farm(db: Session, handler, record_uuid: uuid.UUID) -> int | None:
    """Fazenda dona do registro (direto na tabela ou por regra da entidade, ex.: observação → foco)."""
    if hasattr(handler, "media_farm"):
        return handler.media_farm(db, record_uuid)
    if getattr(handler, "model", None) is None:
        return None
    record = db.query(handler.model).filter(handler.model.uuid == record_uuid).first()
    return record.farm_id if record is not None else None


AVATAR_TYPES = {"image/jpeg", "image/png", "image/webp"}
AVATAR_MAX_BYTES = 2 * 1024 * 1024


def _avatar_tag(user: User) -> str | None:
    """Marca curta do conteúdo da foto: o app só baixa de novo quando ela muda."""
    return hashlib.sha256(user.avatar_data).hexdigest()[:16] if user.avatar_data else None


@router.get("/me/avatar")
def get_avatar(known: str | None = Query(default=None, max_length=32), ctx: MobileContext = Depends(get_mobile_context)):
    """Com `known` igual à marca atual, responde 204: o aparelho já tem essa foto."""
    tag = _avatar_tag(ctx.user)
    if tag is None:
        raise api_error(404, "not_found", "Você ainda não tem foto de perfil.")
    if known == tag:
        return Response(status_code=204, headers={**NO_STORE, "X-Avatar-Tag": tag})
    return Response(content=ctx.user.avatar_data, media_type=ctx.user.avatar_content_type or "image/jpeg",
                    headers={**NO_STORE, "X-Avatar-Tag": tag})


@router.put("/me/avatar")
async def put_avatar(request: Request, ctx: MobileContext = Depends(get_mobile_context), db: Session = Depends(get_db)):
    """A mesma foto de perfil do SiSFarm Web; o corpo da requisição é a imagem."""
    content_type = (request.headers.get("content-type") or "").split(";")[0].strip().lower()
    if content_type not in AVATAR_TYPES:
        raise api_error(415, "invalid_image", "Envie uma foto em JPG, PNG ou WebP.")
    declared = request.headers.get("content-length")
    if declared and declared.isdigit() and int(declared) > AVATAR_MAX_BYTES:
        raise api_error(413, "too_large", "A foto é grande demais. Escolha uma menor.")
    data = await request.body()
    if not data:
        raise api_error(422, "invalid_image", "A foto veio vazia. Tente de novo.")
    if len(data) > AVATAR_MAX_BYTES:
        raise api_error(413, "too_large", "A foto é grande demais. Escolha uma menor.")
    ctx.user.avatar_data = data
    ctx.user.avatar_content_type = content_type
    ctx.user.avatar_filename = f"perfil.{content_type.split('/')[1].replace('jpeg', 'jpg')}"
    db.commit()
    return {"avatar": _avatar_tag(ctx.user)}


@router.delete("/me/avatar")
def delete_avatar(ctx: MobileContext = Depends(get_mobile_context), db: Session = Depends(get_db)):
    ctx.user.avatar_data = None
    ctx.user.avatar_content_type = None
    ctx.user.avatar_filename = None
    db.commit()
    return {"avatar": None}


def _media_for(db: Session, ctx: MobileContext, media_id: uuid.UUID) -> MediaObject:
    media = db.get(MediaObject, media_id)
    if not media or media.organization_id != ctx.scope.organization_id or (media.farm_id and media.farm_id not in ctx.scope.farm_ids):
        raise api_error(404, "not_found", "Arquivo não encontrado.")
    return media


@router.post("/media/uploads")
def reserve_upload(body: UploadIn, ctx: MobileContext = Depends(get_mobile_context), db: Session = Depends(get_db)):
    handler = HANDLERS.get(body.entity)
    if handler is None or not ctx.scope.can_write(handler.module):
        raise api_error(403, "forbidden", "Sem permissão para anexar arquivos neste módulo.")
    if ctx.scope.read_only:
        raise api_error(402, "billing", "Assinatura com pagamento pendente: os arquivos ficam guardados no aparelho.")
    farm_id = _record_farm(db, handler, body.record_uuid)
    if farm_id is None or farm_id not in ctx.scope.farm_ids:
        raise api_error(409, "record_not_synced", "Sincronize o registro antes de enviar os arquivos.")
    try:
        ticket = media_storage.reserve_upload(
            db, media_id=body.media_id, organization_id=ctx.scope.organization_id, farm_id=farm_id,
            user_id=ctx.user.id, device_id=ctx.device.id, entity=body.entity, record_uuid=body.record_uuid,
            content_type=body.content_type, size_bytes=body.size_bytes, sha256=body.sha256,
        )
    except media_storage.MediaError as error:
        db.rollback()
        raise api_error(error.status_code, error.code, error.message) from None
    db.commit()
    return {"media_id": ticket.media_id, "upload_url": ticket.upload_url, "headers": ticket.headers,
            "expires_in": ticket.expires_in, "already_uploaded": ticket.already_uploaded}


@router.post("/media/uploads/{media_id}/complete")
def complete_upload(media_id: uuid.UUID, ctx: MobileContext = Depends(get_mobile_context), db: Session = Depends(get_db)):
    media = _media_for(db, ctx, media_id)
    try:
        media_storage.complete_upload(db, media)
    except media_storage.MediaError as error:
        db.commit()
        raise api_error(error.status_code, error.code, error.message) from None
    db.commit()
    return {"media_id": str(media.id), "status": media.status}


@router.get("/media")
def list_media(entity: str = Query(max_length=40), record_uuid: uuid.UUID = Query(),
               ctx: MobileContext = Depends(get_mobile_context), db: Session = Depends(get_db)):
    """Fotos prontas de um registro (inclusive as enviadas por outros aparelhos)."""
    handler = HANDLERS.get(entity)
    if handler is None or not ctx.scope.can_read(handler.module):
        raise api_error(403, "forbidden", "Sem permissão para ver arquivos neste módulo.")
    farm_id = _record_farm(db, handler, record_uuid)
    if farm_id is None or farm_id not in ctx.scope.farm_ids:
        return {"items": []}
    rows = (db.query(MediaObject)
            .filter(MediaObject.organization_id == ctx.scope.organization_id, MediaObject.entity == entity,
                    MediaObject.record_uuid == record_uuid, MediaObject.status == "ready")
            .order_by(MediaObject.created_at).all())
    return {"items": [{"media_id": str(m.id), "content_type": m.content_type, "size_bytes": m.size_bytes,
                       "sha256": m.sha256, "created_at": m.created_at.isoformat() if m.created_at else None} for m in rows]}


@router.get("/media/{media_id}/url")
def media_url(media_id: uuid.UUID, ctx: MobileContext = Depends(get_mobile_context), db: Session = Depends(get_db)):
    media = _media_for(db, ctx, media_id)
    try:
        return {"url": media_storage.download_url(media), "content_type": media.content_type}
    except media_storage.MediaError as error:
        raise api_error(error.status_code, error.code, error.message) from None


@router.delete("/media/{media_id}")
def delete_media(media_id: uuid.UUID, ctx: MobileContext = Depends(get_mobile_context), db: Session = Depends(get_db)):
    media = _media_for(db, ctx, media_id)
    handler = HANDLERS.get(media.entity)
    if handler is None or not ctx.scope.can_write(handler.module):
        raise api_error(403, "forbidden", "Sem permissão para remover arquivos neste módulo.")
    if ctx.scope.read_only:
        raise api_error(402, "billing", "Assinatura com pagamento pendente: não é possível remover agora.")
    try:
        media_storage.delete_media(db, media)
    except media_storage.MediaError as error:
        raise api_error(error.status_code, error.code, error.message) from None
    db.commit()
    return {"media_id": str(media.id), "status": "deleted"}
