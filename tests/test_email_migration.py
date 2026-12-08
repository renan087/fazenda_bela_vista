"""Todos os e-mails do SiSFarm pelo Amazon SES: categorias, salvaguarda do SMTP e isolamento do Marketing."""

from __future__ import annotations

from contextlib import nullcontext
from datetime import timedelta
from unittest.mock import Mock

import pytest
from botocore.exceptions import ReadTimeoutError
from sqlalchemy import select

from app.core.config import get_settings
from app.models import EmailDelivery
from app.services import email_delivery, email_service
from app.services.marketing import email_controls, runner
from app.services.marketing.common import now
from tests.test_amazon_ses import _client_error, _raw, ses  # noqa: F401 (fixtures)
from tests.test_marketing import db, sessions  # noqa: F401 (fixtures)


@pytest.fixture
def all_ses(ses, sessions, monkeypatch):
    monkeypatch.setattr(get_settings(), "email_provider", "ses")
    monkeypatch.setattr(email_delivery, "SESSION_FACTORY", sessions)
    return ses


@pytest.fixture
def smtp(monkeypatch):
    s = get_settings()
    monkeypatch.setattr(s, "smtp_host", "smtp.exemplo.test")
    monkeypatch.setattr(s, "smtp_from_email", "sisfarm@exemplo.test")
    transport = Mock()
    monkeypatch.setattr(email_service.smtplib, "SMTP", lambda *a, **k: nullcontext(transport))
    return transport


@pytest.mark.parametrize(("context", "expected"), [
    ("two_factor", "seguranca"), ("password_reset", "seguranca"), ("codigo de cadastro", "seguranca"),
    ("document_signing", "seguranca"), ("document_signing_electronic_otp", "seguranca"),
    ("welcome", "transacional"), ("aviso de cobrança", "transacional"), ("backup_failure", "transacional"),
])
def test_category_comes_from_the_kind_of_email(context, expected):
    assert email_service.email_category(context) == expected
    assert email_service.email_category(context, "marketing") == "marketing"


@pytest.mark.parametrize("sender", [
    lambda: email_service.send_access_code_email("maria@cafe.test", "123456"),
    lambda: email_service.send_password_reset_email("maria@cafe.test", "https://app.sisfarm.com.br/r/x", 30),
    lambda: email_service.send_password_change_code_email("maria@cafe.test", "123456", 10),
])
def test_security_emails_go_through_ses_tagged(all_ses, sessions, sender):
    sender()
    call = all_ses.calls[-1]
    assert {"Name": "categoria", "Value": "seguranca"} in call["EmailTags"]
    assert call["ConfigurationSetName"] == "my-first-configuration-set"
    assert "List-Unsubscribe" not in _raw(call)
    with sessions() as s:
        assert s.scalar(select(EmailDelivery.category)) == "seguranca"


def test_system_notice_goes_through_ses(all_ses):
    email_service.send_plain_email("maria@cafe.test", "Aviso", "Seu plano vence amanhã.", "aviso de cobrança")
    assert {"Name": "categoria", "Value": "transacional"} in all_ses.calls[-1]["EmailTags"]


@pytest.mark.parametrize("code", ["AccountSendingPausedException", "SendingPausedException", "MessageRejected",
                                  "LimitExceededException", "MailFromDomainNotVerifiedException",
                                  "AccessDeniedException"])
def test_ses_restrictions_are_never_bypassed(all_ses, smtp, code):
    all_ses.script = [_client_error(code)]
    with pytest.raises(RuntimeError):
        email_service._send_email("maria@cafe.test", "Seu código", "Código 123456", "two_factor")
    assert smtp.send_message.call_count == 0  # restrição do SES: nada sai por outro caminho


def test_ses_configuration_failure_falls_back_to_smtp(all_ses, smtp, sessions):
    all_ses.script = [_client_error("InvalidClientTokenId")]
    result = email_service._send_email("maria@cafe.test", "Seu código", "Código 123456", "two_factor")
    assert result.provider == "smtp" and smtp.send_message.call_count == 1
    with sessions() as s:
        assert s.scalar(select(EmailDelivery)) is None  # nada saiu pelo SES


def test_ses_without_configuration_falls_back_to_smtp(all_ses, smtp, monkeypatch):
    monkeypatch.setattr(get_settings(), "aws_access_key_id", None)
    assert email_service._send_email("maria@cafe.test", "Código", "123456", "two_factor").provider == "smtp"
    assert all_ses.calls == []


def test_uncertain_ses_answer_never_falls_back(all_ses, smtp):
    all_ses.script = [ReadTimeoutError(endpoint_url="https://email.us-east-1.amazonaws.com")]
    with pytest.raises(RuntimeError):
        email_service._send_email("maria@cafe.test", "Seu código", "Código", "two_factor")
    assert len(all_ses.calls) == 1 and smtp.send_message.call_count == 0  # pode ter saído: não manda de novo


def test_fallback_can_be_turned_off(all_ses, smtp, monkeypatch):
    monkeypatch.setattr(get_settings(), "email_smtp_fallback", False)
    all_ses.script = [_client_error("InvalidClientTokenId")]
    with pytest.raises(RuntimeError):
        email_service._send_email("maria@cafe.test", "Seu código", "Código", "two_factor")
    assert smtp.send_message.call_count == 0


def test_marketing_never_falls_back(all_ses, smtp, monkeypatch):
    monkeypatch.setattr(get_settings(), "marketing_email_provider", "ses")
    all_ses.script = [_client_error("InvalidClientTokenId")]
    with pytest.raises(email_delivery.EmailSendError):
        email_service._send_email("maria@cafe.test", "Oferta", "Texto", "marketing", category="marketing")
    monkeypatch.setattr(get_settings(), "aws_access_key_id", None)
    with pytest.raises(email_delivery.EmailNotConfigured):
        email_service._send_email("maria@cafe.test", "Oferta", "Texto", "marketing", category="marketing")
    assert smtp.send_message.call_count == 0


def test_marketing_blocks_never_hold_security_emails(db, all_ses, monkeypatch):
    config = runner.settings(db)
    config.email_suspended_reason = "3 devoluções em 100 envios"
    config.email_daily_limit, config.email_monthly_limit = 1, 1
    monkeypatch.setattr(get_settings(), "aws_ses_daily_quota", 1)
    assert email_controls.block_reason(db, config)  # o Marketing está parado...
    email_service.send_access_code_email("maria@cafe.test", "654321")
    email_service.send_plain_email("maria@cafe.test", "Aviso", "Texto do aviso.", "aviso de cobrança")
    assert len(all_ses.calls) == 2  # ...e os e-mails do sistema saem


def test_system_bounces_do_not_count_in_marketing_reputation(db):
    for i, category in enumerate(("seguranca", "transacional", "marketing")):
        db.add(EmailDelivery(provider="ses", provider_message_id=f"r-{i}", category=category,
                             recipient="x@cafe.test", status="devolvido", status_rank=5))
    db.add(EmailDelivery(provider="ses", provider_message_id="r-teste", category="marketing",
                         context="marketing-teste", recipient="eu@cafe.test", status="devolvido", status_rank=5,
                         created_at=now() - timedelta(minutes=1)))
    db.flush()
    stats = email_controls.health(db)
    assert stats["sent"] == 1 and stats["bounces"] == 1  # só o Marketing de verdade


def test_mobile_new_device_check_follows_the_email_provider(all_ses, monkeypatch):
    from app.services.mobile import auth as mobile_auth

    s = get_settings()
    monkeypatch.setattr(s, "mobile_new_device_email_check", True)
    monkeypatch.setattr(s, "smtp_host", None)
    assert mobile_auth.new_device_check_enabled() is True  # SES pronto basta
    monkeypatch.setattr(s, "aws_access_key_id", None)
    assert mobile_auth.new_device_check_enabled() is False
