"""Credenciais do app: access token curto, refresh token rotativo por aparelho, chave do cofre local
e autorização offline assinada (Ed25519).

Decisões:
- Access token (JWT HS256, 15 min) com ``typ=m_access`` e o aparelho (``did``): tokens da API v1 não
  servem aqui, e vice-versa (o ``sub`` é o id do usuário, não o e-mail).
- Refresh token opaco, guardado só como hash. Cada uso gera outro na mesma família; reutilizar um
  token já usado revoga a família inteira (indício de roubo).
- Chave do cofre: 32 bytes aleatórios por aparelho+usuário, cifrados com AES-GCM no servidor.
  O app só a recebe depois do login completo (com 2FA). Revogar o aparelho apaga a chave e torna
  ilegíveis os dados guardados nele (destruição criptográfica).
- Autorização offline: documento assinado com Ed25519 que o app confere sem internet (detecta
  adulteração local). O servidor guarda cada emissão para julgar operações feitas offline.
"""

from __future__ import annotations

import base64
import hashlib
import json
import secrets
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import lru_cache

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from jose import JWTError, jwt
from sqlalchemy import update
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.core.security import hash_persistent_token
from app.core.session import authenticator_session_version
from app.core.timezone import utc_now
from app.models import MobileDevice, MobileOfflineGrant, MobileOrganizationSettings, MobileRefreshToken, User
from app.services.mobile.scope import MobileScope

ALGORITHM = "HS256"
ACCESS_TYPE = "m_access"


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64decode(value: str) -> bytes:
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


def _derive(info: bytes) -> bytes:
    secret = get_settings().secret_key.encode("utf-8")
    return HKDF(algorithm=hashes.SHA256(), length=32, salt=b"sisfarm-mobile", info=info).derive(secret)


# --- Access token -------------------------------------------------------------------------------

def create_access_token(user: User, device: MobileDevice) -> tuple[str, int]:
    minutes = get_settings().mobile_access_token_minutes
    now = utc_now()
    payload = {
        "sub": str(user.id),
        "typ": ACCESS_TYPE,
        "did": str(device.id),
        "mfa": authenticator_session_version(user),
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(minutes=minutes)).timestamp()),
    }
    return jwt.encode(payload, get_settings().secret_key, algorithm=ALGORITHM), minutes * 60


def decode_access_token(token: str) -> dict | None:
    try:
        payload = jwt.decode(token, get_settings().secret_key, algorithms=[ALGORITHM])
    except JWTError:
        return None
    if payload.get("typ") != ACCESS_TYPE or not payload.get("sub") or not payload.get("did"):
        return None
    return payload


# --- Refresh token ------------------------------------------------------------------------------

def issue_refresh_token(db: Session, device: MobileDevice, family_id: uuid.UUID | None = None) -> str:
    token = secrets.token_urlsafe(48)
    now = utc_now()
    db.add(
        MobileRefreshToken(
            device_id=device.id,
            family_id=family_id or uuid.uuid4(),
            token_hash=hash_persistent_token(token),
            issued_at=now,
            expires_at=now + timedelta(days=get_settings().mobile_refresh_token_days),
        )
    )
    return token


class RefreshRejected(Exception):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def rotate_refresh_token(db: Session, token: str) -> tuple[MobileDevice, str]:
    """Troca o refresh token por outro. Bloqueia a linha para que dois usos simultâneos não passem."""
    now = utc_now()
    row = (
        db.query(MobileRefreshToken)
        .filter(MobileRefreshToken.token_hash == hash_persistent_token(token))
        .with_for_update()
        .first()
    )
    if not row:
        raise RefreshRejected("unknown")
    if row.revoked_at is not None:
        raise RefreshRejected("revoked")
    if row.used_at is not None:
        # Reuso: alguém tem uma cópia antiga. Revoga a família toda.
        db.execute(
            update(MobileRefreshToken)
            .where(MobileRefreshToken.family_id == row.family_id, MobileRefreshToken.revoked_at.is_(None))
            .values(revoked_at=now)
        )
        db.commit()
        raise RefreshRejected("reused")
    if _aware(row.expires_at) <= now:
        raise RefreshRejected("expired")
    device = db.get(MobileDevice, row.device_id)
    if not device or device.revoked_at is not None:
        raise RefreshRejected("device_revoked")
    row.used_at = now
    return device, issue_refresh_token(db, device, row.family_id)


def revoke_device_tokens(db: Session, device: MobileDevice) -> None:
    db.execute(
        update(MobileRefreshToken)
        .where(MobileRefreshToken.device_id == device.id, MobileRefreshToken.revoked_at.is_(None))
        .values(revoked_at=utc_now())
    )


def _aware(value: datetime) -> datetime:
    from datetime import timezone

    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


# --- Chave do cofre local -----------------------------------------------------------------------

def _vault_cipher() -> AESGCM:
    return AESGCM(_derive(b"sisfarm-mobile-vault-v1"))


def ensure_vault_key(device: MobileDevice) -> str:
    """Devolve a chave do cofre (base64url). Cria uma na primeira vez."""
    aad = f"{device.id}:{device.user_id}".encode()
    if device.vault_key_encrypted:
        nonce_ct = _b64decode(device.vault_key_encrypted)
        return _b64(_vault_cipher().decrypt(nonce_ct[:12], nonce_ct[12:], aad))
    key = secrets.token_bytes(32)
    nonce = secrets.token_bytes(12)
    device.vault_key_encrypted = _b64(nonce + _vault_cipher().encrypt(nonce, key, aad))
    return _b64(key)


# --- Autorização offline ------------------------------------------------------------------------

@lru_cache(maxsize=4)
def _signing_key(configured: str | None, secret_marker: str) -> Ed25519PrivateKey:
    del secret_marker  # só invalida o cache quando o SECRET_KEY muda
    seed = bytes.fromhex(configured) if configured else _derive(b"sisfarm-mobile-grant-v1")
    return Ed25519PrivateKey.from_private_bytes(seed)


def grant_private_key() -> Ed25519PrivateKey:
    settings = get_settings()
    marker = hashlib.sha256(settings.secret_key.encode()).hexdigest()
    return _signing_key(settings.mobile_grant_signing_key, marker)


def grant_public_key_b64() -> str:
    raw = grant_private_key().public_key().public_bytes(
        encoding=serialization.Encoding.Raw, format=serialization.PublicFormat.Raw
    )
    return _b64(raw)


def offline_days_for(db: Session, organization_id: int) -> int:
    settings = get_settings()
    row = db.get(MobileOrganizationSettings, organization_id)
    days = row.offline_days if row else settings.mobile_offline_default_days
    return max(1, min(int(days), settings.mobile_offline_max_days))


@dataclass(frozen=True)
class SignedGrant:
    grant: MobileOfflineGrant
    token: str


def issue_offline_grant(db: Session, device: MobileDevice, scope: MobileScope) -> SignedGrant:
    now = utc_now()
    days = offline_days_for(db, scope.organization_id)
    modules = scope.modules()
    row = MobileOfflineGrant(
        id=uuid.uuid4(),
        device_id=device.id,
        user_id=scope.user_id,
        organization_id=scope.organization_id,
        issued_at=now,
        expires_at=now + timedelta(days=days),
        permissions_json=json.dumps(modules, sort_keys=True),
        farm_ids_json=json.dumps(sorted(scope.farm_ids)),
        read_only=scope.read_only,
    )
    db.add(row)
    payload = {
        "v": 1,
        "gid": str(row.id),
        "uid": scope.user_id,
        "oid": scope.organization_id,
        "did": str(device.id),
        "iat": int(now.timestamp()),
        "exp": int(row.expires_at.timestamp()),
        "offline_days": days,
        "farms": sorted(scope.farm_ids),
        "modules": modules,
        "read_only": scope.read_only,
    }
    body = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    signature = grant_private_key().sign(body)
    return SignedGrant(grant=row, token=f"{_b64(body)}.{_b64(signature)}")
