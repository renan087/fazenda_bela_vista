"""Integração REAL com o Cloudflare R2 de desenvolvimento (bucket sisfarm-media-dev).

Só roda com SISFARM_R2_INTEGRATION=1 e credenciais de desenvolvimento no .env. Recusa qualquer outro
bucket. Cada execução usa um prefixo próprio (itest/<uuid>/) e apaga tudo no final, conferindo que
não sobrou nenhum objeto. Nada de credencial é impresso.
"""

from __future__ import annotations

import hashlib
import os
import time
import uuid
from datetime import timedelta

import httpx
import pytest

from app.core.config import get_settings
from app.core.timezone import utc_now
from app.models import MediaObject, RainfallRecord
from app.services import media_storage
from tests.mobile.conftest import auth, login

DEV_BUCKET = "sisfarm-media-dev"
pytestmark = pytest.mark.skipif(os.environ.get("SISFARM_R2_INTEGRATION") != "1",
                                reason="integração real com o R2: defina SISFARM_R2_INTEGRATION=1")

# Guardado na importação, antes do bloqueio de rede do conftest (liberado só nestes testes opcionais).
_REAL_SEND = httpx.Client.send

JPEG = b"\xff\xd8\xff\xe0" + os.urandom(64 * 1024) + b"\xff\xd9"


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def r2(monkeypatch):
    settings = get_settings()
    if not media_storage.r2_configured() or settings.r2_bucket_name != DEV_BUCKET:
        pytest.skip("R2 de desenvolvimento não configurado (bucket precisa ser sisfarm-media-dev).")
    monkeypatch.setattr(httpx.Client, "send", _REAL_SEND)
    prefix = f"itest/{uuid.uuid4()}"
    monkeypatch.setattr(settings, "media_key_prefix", prefix)
    client = media_storage._client()
    yield client
    # Limpeza obrigatória: tudo que este teste criou some do bucket.
    listed = client.list_objects_v2(Bucket=DEV_BUCKET, Prefix=prefix + "/")
    for obj in listed.get("Contents", []):
        client.delete_object(Bucket=DEV_BUCKET, Key=obj["Key"])
    assert client.list_objects_v2(Bucket=DEV_BUCKET, Prefix=prefix + "/").get("KeyCount", 0) == 0


def _record(client, s, world, farm="f1"):
    record = str(uuid.uuid4())
    op = {"op_id": str(uuid.uuid4()), "entity": "rainfall", "action": "create", "record_uuid": record,
          "payload": {"farm_id": world.ids[farm], "rainfall_date": "2026-11-30", "millimeters": "10"}}
    assert client.post("/api/m1/sync/push", json={"ops": [op]}, headers=auth(s)).json()["results"][0]["status"] == "applied"
    return record


def _reserve(client, s, record, data=JPEG, *, size=None, content_type="image/jpeg", media_id=None, digest=None):
    return client.post("/api/m1/media/uploads", headers=auth(s), json={
        "media_id": str(media_id or uuid.uuid4()), "entity": "rainfall", "record_uuid": record,
        "content_type": content_type, "size_bytes": size or len(data), "sha256": digest or sha(data)})


def _put(ticket, data, headers=None):
    return httpx.put(ticket["upload_url"], content=data, headers=headers or ticket["headers"], timeout=60)


def _exists(r2, world, media_id) -> bool:
    with world.session() as db:
        key = db.get(MediaObject, uuid.UUID(media_id)).object_key
    try:
        r2.head_object(Bucket=DEV_BUCKET, Key=key)
        return True
    except Exception:
        return False


def test_upload_download_and_delete(client, world, r2):
    s = login(client)
    record = _record(client, s, world)
    ticket = _reserve(client, s, record).json()
    assert "itest/" in ticket["upload_url"] and "X-Amz-Signature" in ticket["upload_url"]
    assert _put(ticket, JPEG).status_code == 200
    done = client.post(f"/api/m1/media/uploads/{ticket['media_id']}/complete", headers=auth(s))
    assert done.json()["status"] == "ready"
    url = client.get(f"/api/m1/media/{ticket['media_id']}/url", headers=auth(s)).json()["url"]
    downloaded = httpx.get(url, timeout=60)
    assert downloaded.status_code == 200 and sha(downloaded.content) == sha(JPEG)
    assert client.delete(f"/api/m1/media/{ticket['media_id']}", headers=auth(s)).json()["status"] == "deleted"
    assert not _exists(r2, world, ticket["media_id"])
    assert httpx.get(url, timeout=60).status_code == 404  # URL antiga não serve um objeto apagado
    assert client.get(f"/api/m1/media/{ticket['media_id']}/url", headers=auth(s)).status_code == 409


def test_signed_urls_expire(client, world, r2, monkeypatch):
    monkeypatch.setattr(get_settings(), "media_presign_seconds", 2)
    s = login(client)
    record = _record(client, s, world)
    ticket = _reserve(client, s, record).json()
    time.sleep(4)
    assert _put(ticket, JPEG).status_code == 403  # envio com URL vencida
    fresh = _reserve(client, s, record, media_id=ticket["media_id"]).json()  # reenvio da reserva = URL nova
    assert _put(fresh, JPEG).status_code == 200
    client.post(f"/api/m1/media/uploads/{ticket['media_id']}/complete", headers=auth(s))
    url = client.get(f"/api/m1/media/{ticket['media_id']}/url", headers=auth(s)).json()["url"]
    assert httpx.get(url, timeout=60).status_code == 200
    time.sleep(4)
    assert httpx.get(url, timeout=60).status_code == 403  # download com URL vencida


def test_integrity_type_and_size_are_enforced(client, world, r2):
    s = login(client)
    record = _record(client, s, world)
    ticket = _reserve(client, s, record).json()
    tampered = bytearray(JPEG)
    tampered[100] ^= 0xFF
    assert _put(ticket, bytes(tampered)).status_code == 400  # o R2 confere o SHA-256
    assert _put(ticket, JPEG, {"Content-Type": "application/pdf",
                               "x-amz-checksum-sha256": ticket["headers"]["x-amz-checksum-sha256"]}).status_code == 403
    assert _put(ticket, JPEG, {"Content-Type": "image/jpeg"}).status_code == 403  # sem o checksum assinado
    assert not _exists(r2, world, ticket["media_id"])
    # Tamanho declarado diferente do real: o servidor descobre na conclusão e apaga.
    lying = _reserve(client, s, record, size=len(JPEG) - 10, digest=sha(JPEG + b"x")).json()
    assert _put(lying, JPEG + b"x").status_code == 200
    r = client.post(f"/api/m1/media/uploads/{lying['media_id']}/complete", headers=auth(s))
    assert r.json()["detail"]["code"] == "checksum_mismatch"
    assert not _exists(r2, world, lying["media_id"])
    for kwargs, code in (({"content_type": "application/x-msdownload"}, "type_not_allowed"),
                         ({"size": 7 * 1024 * 1024}, "too_large")):
        assert _reserve(client, s, record, **kwargs).json()["detail"]["code"] == code


def test_interrupted_upload_leaves_nothing_and_can_resume(client, world, r2):
    s = login(client)
    record = _record(client, s, world)
    ticket = _reserve(client, s, record).json()

    def broken_body():
        yield JPEG[: len(JPEG) // 2]
        raise ConnectionError("sinal caiu no meio do envio")

    with pytest.raises(Exception):
        httpx.put(ticket["upload_url"], content=broken_body(),
                  headers={**ticket["headers"], "Content-Length": str(len(JPEG))}, timeout=30)
    assert not _exists(r2, world, ticket["media_id"])
    r = client.post(f"/api/m1/media/uploads/{ticket['media_id']}/complete", headers=auth(s))
    assert r.json()["detail"]["code"] == "not_uploaded"
    again = _reserve(client, s, record, media_id=ticket["media_id"]).json()
    assert _put(again, JPEG).status_code == 200
    assert client.post(f"/api/m1/media/uploads/{ticket['media_id']}/complete", headers=auth(s)).json()["status"] == "ready"


def test_no_duplicates_and_idempotent_retries(client, world, r2):
    s = login(client)
    record = _record(client, s, world)
    first = _reserve(client, s, record).json()
    assert _put(first, JPEG).status_code == 200
    assert _put(first, JPEG).status_code == 200  # reenvio do mesmo arquivo: mesma chave
    client.post(f"/api/m1/media/uploads/{first['media_id']}/complete", headers=auth(s))
    client.post(f"/api/m1/media/uploads/{first['media_id']}/complete", headers=auth(s))
    dup = _reserve(client, s, record).json()  # outro media_id, mesmo conteúdo
    assert dup["media_id"] == first["media_id"] and dup["already_uploaded"] is True
    with world.session() as db:
        assert db.query(MediaObject).count() == 1
    prefix = get_settings().media_key_prefix
    assert r2.list_objects_v2(Bucket=DEV_BUCKET, Prefix=prefix + "/")["KeyCount"] == 1


def test_isolation_between_organizations(client, world, r2):
    s1 = login(client)
    s2 = login(client, "bia@dois.test", "aparelho-teste-0002")
    record = _record(client, s1, world)
    ticket = _reserve(client, s1, record).json()
    _put(ticket, JPEG)
    client.post(f"/api/m1/media/uploads/{ticket['media_id']}/complete", headers=auth(s1))
    assert client.get(f"/api/m1/media/{ticket['media_id']}/url", headers=auth(s2)).status_code == 404
    assert client.delete(f"/api/m1/media/{ticket['media_id']}", headers=auth(s2)).status_code == 404
    assert client.post(f"/api/m1/media/uploads/{ticket['media_id']}/complete", headers=auth(s2)).status_code == 404
    assert _reserve(client, s2, record).json()["detail"]["code"] == "record_not_synced"
    hijack = _reserve(client, s2, _record(client, s2, world, "f2"), media_id=ticket["media_id"])
    assert hijack.status_code == 409  # media_id de outra organização não é reaproveitado
    assert _exists(r2, world, ticket["media_id"])


def test_quotas_with_real_storage(client, world, r2, monkeypatch):
    settings = get_settings()
    s = login(client)
    record = _record(client, s, world)
    ticket = _reserve(client, s, record).json()
    _put(ticket, JPEG)
    client.post(f"/api/m1/media/uploads/{ticket['media_id']}/complete", headers=auth(s))
    monkeypatch.setattr(settings, "media_org_monthly_upload_mb", 0)
    assert _reserve(client, s, record, os.urandom(10)).json()["detail"]["code"] == "monthly_limit"
    monkeypatch.setattr(settings, "media_org_monthly_upload_mb", 2048)
    monkeypatch.setattr(settings, "media_max_uploads_per_user_day", 1)
    assert _reserve(client, s, record, os.urandom(10)).json()["detail"]["code"] == "daily_limit"
    monkeypatch.setattr(settings, "media_max_uploads_per_user_day", 300)
    monkeypatch.setattr(settings, "media_global_storage_mb", 0)
    assert _reserve(client, s, record, os.urandom(10)).json()["detail"]["code"] == "storage_limit"


def test_orphan_cleanup(client, world, r2, monkeypatch):
    monkeypatch.setattr(media_storage, "ORPHAN_GRACE", timedelta(seconds=-60))
    monkeypatch.setattr(media_storage, "PENDING_TTL", timedelta(seconds=-60))
    monkeypatch.setattr(get_settings(), "media_orphan_sweep_enabled", True)
    s = login(client)
    prefix = get_settings().media_key_prefix
    # 1) objeto no bucket sem registro no banco
    stray = f"{prefix}/org/{world.ids['org1']}/rainfall/2026/12/{uuid.uuid4()}.jpg"
    r2.put_object(Bucket=DEV_BUCKET, Key=stray, Body=b"orfao")
    # 2) reserva abandonada com envio parcial concluído no R2
    record = _record(client, s, world)
    stale = _reserve(client, s, record).json()
    _put(stale, JPEG)
    # 3) anexo pronto de um registro que foi excluído
    other = _record(client, s, world)
    kept = _reserve(client, s, other, os.urandom(20)).json()
    data = None
    with world.session() as db:
        data_media = db.get(MediaObject, uuid.UUID(kept["media_id"]))
        data = data_media.sha256
    assert data
    with world.session() as db:
        media = db.get(MediaObject, uuid.UUID(kept["media_id"]))
        media.status = "ready"
        media.created_at = utc_now() - timedelta(days=2)
        r2.put_object(Bucket=DEV_BUCKET, Key=media.object_key, Body=b"anexo")
        db.query(RainfallRecord).filter(RainfallRecord.uuid == uuid.UUID(other)).delete()
        db.commit()
    with world.session() as db:
        assert media_storage.cleanup_stale_uploads(db) == 1
        assert media_storage.cleanup_detached_media(db) == 1
        assert media_storage.sweep_orphan_objects(db) == 1
        statuses = {str(m.id): m.status for m in db.query(MediaObject)}
    assert statuses[stale["media_id"]] == "deleted" and statuses[kept["media_id"]] == "deleted"
    assert r2.list_objects_v2(Bucket=DEV_BUCKET, Prefix=prefix + "/").get("KeyCount", 0) == 0
