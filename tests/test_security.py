"""Segurança — senha e tokens."""

from datetime import timedelta

import pytest

from app.core.security import (
    authenticate_user,
    create_access_token,
    decode_token,
    get_password_hash,
    verify_password,
)
from app.models import User

pytestmark = pytest.mark.suite_security


def test_password_hash_roundtrip() -> None:
    hashed = get_password_hash("senha-forte-123")
    assert hashed != "senha-forte-123"
    assert verify_password("senha-forte-123", hashed)
    assert not verify_password("outra-senha", hashed)


def test_authenticate_user_respects_active_flag() -> None:
    user = User(
        name="Teste",
        email="teste@example.com",
        hashed_password=get_password_hash("abc"),
        is_active=True,
    )
    assert authenticate_user(user, "abc")
    user.is_active = False
    assert not authenticate_user(user, "abc")


def test_jwt_create_and_decode() -> None:
    token = create_access_token("user@example.com", expires_delta=timedelta(minutes=5))
    payload = decode_token(token)
    assert payload is not None
    assert payload.get("sub") == "user@example.com"


def test_new_user_starts_with_two_factor_disabled() -> None:
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    import app.models  # noqa: F401
    from app.db.base import Base
    from app.repositories.farm import FarmRepository
    from app.services.forms import create_user

    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    with Session(engine) as db:
        repo = FarmRepository(db)
        created = create_user(
            repo,
            {
                "name": "Novo Usuario",
                "email": "novo@fazenda.com.br",
                "password": "senha-segura-123",
            },
        )
        assert created.is_two_factor_enabled is False

        direct = User(
            name="Direto",
            email="direto@fazenda.com.br",
            hashed_password=get_password_hash("senha-segura-123"),
        )
        db.add(direct)
        db.commit()
        db.refresh(direct)
        assert direct.is_two_factor_enabled is False
    engine.dispose()
