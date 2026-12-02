"""Anexos no R2: cotas, idempotência, conferência do arquivo enviado e isolamento (R2 simulado)."""

from __future__ import annotations

import hashlib
import uuid

import pytest

from app.core.config import get_settings
from app.models import MediaObject, MediaUsageMonthly
from app.services import media_storage
from tests.mobile.conftest import auth, login

SHA = hashlib.sha256(b"foto").hexdigest()
SHA_B64 = media_storage.sha256_b64(SHA)


class FakeR2:
    def __init__(self):
        self.objects: dict[str, dict] = {}
        self.deleted: list[str] = []

    def generate_presigned_url(self, op, Params, ExpiresIn):
        return f"https://r2.example.test/{Params['Key']}?op={op}&exp={ExpiresIn}"

    def head_object(self, Bucket, Key, **kwargs):
        if Key not in self.objects:
            raise RuntimeError("404")
        return self.objects[Key]

    def delete_object(self, Bucket, Key):
        self.deleted.append(Key)
        self.objects.pop(Key, None)


@pytest.fixture
def r2(monkeypatch):
    fake = FakeR2()
    settings = get_settings()
    for key, value in {"r2_access_key_id": "id", "r2_secret_access_key": "segredo", "r2_endpoint_url": "https://r2.example.test",
                       "r2_bucket_name": "sisfarm-media-dev"}.items():
        monkeypatch.setattr(settings, key, value)
    monkeypatch.setattr(media_storage, "_client", lambda: fake)
    return fake


def _record(client, s, world):
    record = str(uuid.uuid4())
    op = {"op_id": str(uuid.uuid4()), "entity": "rainfall", "action": "create", "record_uuid": record,
          "payload": {"farm_id": world.ids["f1"], "rainfall_date": "2026-11-30", "millimeters": "10"}}
    assert client.post("/api/m1/sync/push", json={"ops": [op]}, headers=auth(s)).json()["results"][0]["status"] == "applied"
    return record


def _reserve(client, s, record, size=2048, content_type="image/jpeg", media_id=None, sha=SHA):
    return client.post("/api/m1/media/uploads", headers=auth(s), json={
        "media_id": str(media_id or uuid.uuid4()), "entity": "rainfall", "record_uuid": record,
        "content_type": content_type, "size_bytes": size, "sha256": sha})


def test_full_upload_flow_is_idempotent_and_counts_usage(client, world, r2):
    s = login(client)
    record = _record(client, s, world)
    media_id = uuid.uuid4()
    ticket = _reserve(client, s, record, media_id=media_id).json()
    assert ticket["upload_url"].startswith("https://r2.example.test/org/") and "segredo" not in ticket["upload_url"]
    assert ticket["headers"]["x-amz-checksum-sha256"] == SHA_B64
    assert _reserve(client, s, record, media_id=media_id).status_code == 200  # reenvio da reserva
    not_yet = client.post(f"/api/m1/media/uploads/{media_id}/complete", headers=auth(s))
    assert not_yet.status_code == 409 and not_yet.json()["detail"]["code"] == "not_uploaded"
    with world.session() as db:
        key = db.get(MediaObject, media_id).object_key
    r2.objects[key] = {"ContentLength": 2048, "ChecksumSHA256": SHA_B64}
    done = client.post(f"/api/m1/media/uploads/{media_id}/complete", headers=auth(s))
    assert done.json()["status"] == "ready"
    assert client.post(f"/api/m1/media/uploads/{media_id}/complete", headers=auth(s)).json()["status"] == "ready"
    assert _reserve(client, s, record, media_id=media_id).json()["already_uploaded"] is True
    with world.session() as db:
        usage = db.query(MediaUsageMonthly).one()
        assert usage.uploaded_bytes == 2048 and usage.upload_count == 1
    url = client.get(f"/api/m1/media/{media_id}/url", headers=auth(s)).json()["url"]
    assert "op=get_object" in url


def test_corrupted_upload_is_deleted(client, world, r2):
    s = login(client)
    record = _record(client, s, world)
    media_id = uuid.uuid4()
    _reserve(client, s, record, media_id=media_id)
    with world.session() as db:
        key = db.get(MediaObject, media_id).object_key
    r2.objects[key] = {"ContentLength": 100, "ChecksumSHA256": SHA_B64}
    r = client.post(f"/api/m1/media/uploads/{media_id}/complete", headers=auth(s))
    assert r.json()["detail"]["code"] == "checksum_mismatch" and key in r2.deleted


@pytest.mark.parametrize("kwargs,code", [
    ({"size": 7 * 1024 * 1024}, "too_large"),
    ({"content_type": "application/x-msdownload"}, "type_not_allowed"),
    ({"sha": "x" * 64}, "invalid_checksum"),
])
def test_limits_on_each_file(client, world, r2, kwargs, code):
    s = login(client)
    record = _record(client, s, world)
    r = _reserve(client, s, record, **kwargs)
    assert r.json()["detail"]["code"] == code


def test_limits_per_record_and_month_and_kill_switch(client, world, r2, monkeypatch):
    settings = get_settings()
    s = login(client)
    record = _record(client, s, world)
    monkeypatch.setattr(settings, "media_max_files_per_record", 2)
    other_sha = hashlib.sha256(b"outra").hexdigest()
    third_sha = hashlib.sha256(b"terceira").hexdigest()
    assert _reserve(client, s, record).status_code == 200
    assert _reserve(client, s, record, sha=other_sha).status_code == 200
    assert _reserve(client, s, record, sha=third_sha).json()["detail"]["code"] == "too_many_files"
    other = _record(client, s, world)
    monkeypatch.setattr(settings, "media_org_storage_mb", 0)
    assert _reserve(client, s, other).json()["detail"]["code"] == "storage_limit"
    monkeypatch.setattr(settings, "media_uploads_enabled", False)
    assert _reserve(client, s, other).json()["detail"]["code"] == "uploads_disabled"


def test_media_of_other_organization_is_not_found(client, world, r2):
    s1 = login(client)
    s2 = login(client, "bia@dois.test", "aparelho-teste-0002")
    record = _record(client, s1, world)
    media_id = uuid.uuid4()
    _reserve(client, s1, record, media_id=media_id)
    assert client.get(f"/api/m1/media/{media_id}/url", headers=auth(s2)).status_code == 404
    assert _reserve(client, s2, record).json()["detail"]["code"] == "record_not_synced"


def test_unconfigured_storage_fails_clearly(client, world, monkeypatch):
    monkeypatch.setattr(get_settings(), "r2_bucket_name", None)
    s = login(client)
    record = _record(client, s, world)
    r = _reserve(client, s, record)
    assert r.status_code == 503 and r.json()["detail"]["code"] == "storage_unavailable"


def test_same_content_on_same_record_is_not_duplicated(client, world, r2):
    s = login(client)
    record = _record(client, s, world)
    first = _reserve(client, s, record).json()
    second = _reserve(client, s, record).json()  # outro media_id, mesmo conteúdo
    assert second["media_id"] == first["media_id"]
    with world.session() as db:
        assert db.query(MediaObject).count() == 1


def test_validation_runs_before_reusing_a_reservation(client, world, r2):
    s = login(client)
    record = _record(client, s, world)
    assert _reserve(client, s, record).status_code == 200
    # Mesmo conteúdo, mas tipo/tamanho inválidos: precisa recusar, não devolver a reserva existente.
    assert _reserve(client, s, record, content_type="application/x-msdownload").json()["detail"]["code"] == "type_not_allowed"
    assert _reserve(client, s, record, size=7 * 1024 * 1024).json()["detail"]["code"] == "too_large"


def test_list_media_of_a_record_is_scoped(client, world, r2):
    s1 = login(client)
    s2 = login(client, "bia@dois.test", "aparelho-teste-0002")
    record = _record(client, s1, world)
    media_id = uuid.uuid4()
    _reserve(client, s1, record, media_id=media_id)
    with world.session() as db:
        key = db.get(MediaObject, media_id).object_key
    r2.objects[key] = {"ContentLength": 2048, "ChecksumSHA256": SHA_B64}
    client.post(f"/api/m1/media/uploads/{media_id}/complete", headers=auth(s1))
    params = {"entity": "rainfall", "record_uuid": record}
    items = client.get("/api/m1/media", params=params, headers=auth(s1)).json()["items"]
    assert [i["media_id"] for i in items] == [str(media_id)]
    assert client.get("/api/m1/media", params=params, headers=auth(s2)).json()["items"] == []


def test_cleanup_covers_every_entity_and_orphan_sweep_is_off_by_default(client, world, monkeypatch):
    """Roda sem R2 real: a limpeza não pode quebrar em entidade sem tabela, nem varrer o bucket por padrão."""
    from app.services import media_storage

    monkeypatch.setattr(media_storage, "r2_configured", lambda: True)

    def no_network(*_args, **_kwargs):
        raise AssertionError("não deveria falar com o bucket")

    monkeypatch.setattr(media_storage, "_client", no_network)
    with world.session() as db:
        assert media_storage.cleanup_detached_media(db) == 0
        assert media_storage.sweep_orphan_objects(db) == 0
