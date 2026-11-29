from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import sessionmaker

import app.models  # noqa: F401
from app.db.base import Base
from app.models.purchase_note_upload import PurchaseNoteUpload
from app.models.purchased_input_attachment import PurchasedInputAttachment
from app.services import purchase_note_uploads as up

SCOPE = up.UploadScope(organization_id=1, farm_id=2, user_id=3)


@pytest.fixture
def db(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'uploads.sqlite'}")
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        yield session
    engine.dispose()


def _store(db, data=b"%PDF-1.4 nota", scope=SCOPE, name="nota.pdf"):
    return up.store_upload(db, raw_bytes=data, filename=name, content_type="application/pdf", scope=scope)


def _count(db, model):
    return len(db.execute(select(model.id)).all())


def test_token_is_single_use_and_moves_file_in_one_transaction(db):
    token = _store(db)
    assert token and db.scalar(select(PurchaseNoteUpload.token_hash)) != token  # só o hash é gravado
    upload_id = up.claim_upload(db, token, SCOPE)
    assert upload_id
    assert up.claim_upload(db, token, SCOPE) is None  # reservado: não vale de novo
    assert up.attach_upload(db, upload_id, purchased_input_id=7) is True
    row = db.execute(select(PurchasedInputAttachment.purchased_input_id, PurchasedInputAttachment.filename,
                            PurchasedInputAttachment.file_data)).one()
    assert row == (7, "nota.pdf", b"%PDF-1.4 nota")
    assert _count(db, PurchaseNoteUpload) == 0
    assert up.claim_upload(db, token, SCOPE) is None
    assert up.attach_upload(db, upload_id, purchased_input_id=7) is False  # nada a copiar: sem duplicar
    assert _count(db, PurchasedInputAttachment) == 1


@pytest.mark.parametrize("other", [
    up.UploadScope(1, 2, 99), up.UploadScope(1, 99, 3), up.UploadScope(99, 2, 3), up.UploadScope(None, 2, 3),
])
def test_token_only_works_for_same_org_farm_and_user(db, other):
    token = _store(db)
    assert up.claim_upload(db, token, other) is None
    assert up.claim_upload(db, token, SCOPE)


def test_release_lets_the_same_purchase_try_again(db):
    token = _store(db)
    upload_id = up.claim_upload(db, token, SCOPE)
    up.release_upload(db, upload_id)
    assert up.claim_upload(db, token, SCOPE) == upload_id


def test_invalid_or_oversized_inputs_are_ignored(db):
    assert up.claim_upload(db, "", SCOPE) is None
    assert up.claim_upload(db, "x" * 300, SCOPE) is None
    assert up.store_upload(db, raw_bytes=b"", filename="a.pdf", content_type="application/pdf", scope=SCOPE) is None
    big = b"0" * (up.MAX_FILE_BYTES + 1)
    assert up.store_upload(db, raw_bytes=big, filename="a.pdf", content_type="application/pdf", scope=SCOPE) is None


def test_same_file_read_again_reuses_row_and_retires_old_token(db):
    first = _store(db)
    second = _store(db)
    assert first != second
    assert _count(db, PurchaseNoteUpload) == 1
    assert up.claim_upload(db, first, SCOPE) is None
    assert up.claim_upload(db, second, SCOPE)


def test_per_user_limits_evict_oldest_first(db, monkeypatch):
    tokens = [_store(db, data=f"arquivo {i}".encode()) for i in range(up.MAX_FILES_PER_USER + 2)]
    assert _count(db, PurchaseNoteUpload) == up.MAX_FILES_PER_USER
    assert up.claim_upload(db, tokens[0], SCOPE) is None
    assert up.claim_upload(db, tokens[-1], SCOPE)
    # Outro usuário não é afetado pelos limites deste.
    assert _store(db, data=b"outro", scope=up.UploadScope(1, 2, 4))

    monkeypatch.setattr(up, "MAX_BYTES_PER_USER", 25)
    a = _store(db, data=b"a" * 10, scope=up.UploadScope(1, 2, 5))
    b = _store(db, data=b"b" * 10, scope=up.UploadScope(1, 2, 5))
    c = _store(db, data=b"c" * 10, scope=up.UploadScope(1, 2, 5))
    scope5 = up.UploadScope(1, 2, 5)
    assert up.claim_upload(db, a, scope5) is None
    assert up.claim_upload(db, b, scope5) and up.claim_upload(db, c, scope5)


def test_cleanup_removes_expired_and_abandoned_claims_without_reading_content(db):
    expired, stale, alive = _store(db, b"1"), _store(db, b"2"), _store(db, b"3")
    now = datetime.now(timezone.utc)
    rows = {r.file_sha256: r for r in db.scalars(select(PurchaseNoteUpload))}
    ids = sorted(rows.values(), key=lambda r: r.id)
    ids[0].expires_at = now - timedelta(minutes=1)
    ids[1].claimed_at = now - up.CLAIM_TIMEOUT - timedelta(minutes=1)
    db.commit()
    db.expire_all()

    statements = []
    event.listen(db.get_bind(), "before_cursor_execute", lambda *a: statements.append(a[2]))
    assert up.delete_expired_uploads(db, batch=1) == 2
    assert not [s for s in statements if "file_data" in s]
    assert up.claim_upload(db, alive, SCOPE)
    assert up.claim_upload(db, expired, SCOPE) is None and up.claim_upload(db, stale, SCOPE) is None


def test_control_queries_never_select_file_content(db):
    statements = []
    event.listen(db.get_bind(), "before_cursor_execute", lambda *a: statements.append(a[2]))
    for i in range(3):
        _store(db, data=f"x{i}".encode())
    token = _store(db, data=b"final")
    up.release_upload(db, up.claim_upload(db, token, SCOPE))
    selects = [s for s in statements if s.lstrip().upper().startswith("SELECT")]
    assert selects and not [s for s in selects if "file_data" in s]
