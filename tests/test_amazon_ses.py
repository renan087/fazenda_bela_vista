"""Amazon SES: camada de envio, Marketing pelo SES, controles de volume e webhook do SNS (assinatura real)."""

from __future__ import annotations

import base64
import email
import json
from datetime import datetime, timedelta, timezone
from email import policy

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError, ReadTimeoutError
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from cryptography.x509.oid import NameOID
from fastapi import FastAPI
from sqlalchemy import select

from app.core.config import get_settings
from app.models.email_delivery import EmailDelivery, EmailSuppression, EmailWebhookEvent
from app.models.marketing import MarketingMessage
from app.services import email_delivery, email_events
from app.services.marketing import email_controls, messages, runner
from app.services.marketing.common import now
from tests.test_marketing import LocalTestClient, _lead, client, db, sessions  # noqa: F401 (fixtures)

TOPIC = "arn:aws:sns:us-east-1:123456789012:sisfarm-ses-notifications"
CERT_URL = "https://sns.us-east-1.amazonaws.com/SimpleNotificationService-abc123.pem"
BASE = "https://app.sisfarm.com.br"


# ---------------------------------------------------------------- utilidades


@pytest.fixture
def ses(monkeypatch):
    """SES configurado (credenciais falsas) e cliente falso que grava cada chamada."""
    s = get_settings()
    for name, value in {
        "email_provider": "smtp", "marketing_email_provider": "ses", "aws_access_key_id": "AKIATESTE",
        "aws_secret_access_key": "segredo-de-teste", "aws_region": "us-east-1",
        "aws_ses_from_email": "noreply@sisfarm.com.br", "aws_ses_from_name": "SiSFarm",
        "aws_ses_configuration_set": "my-first-configuration-set", "aws_ses_max_send_rate": 1000.0,
        "aws_ses_marketing_max_rate": 1000.0, "aws_ses_sns_topic_arn": TOPIC,
    }.items():
        monkeypatch.setattr(s, name, value)
    monkeypatch.setattr(email_delivery.time, "sleep", lambda *_: None)

    class FakeSes:
        def __init__(self):
            self.calls, self.script = [], []

        def send_email(self, **kwargs):
            self.calls.append(kwargs)
            step = self.script.pop(0) if self.script else None
            if isinstance(step, Exception):
                raise step
            return {"MessageId": f"ses-{len(self.calls)}"}

    fake = FakeSes()
    monkeypatch.setattr(email_delivery, "ses_client", lambda: fake)
    return fake


def _client_error(code):
    return ClientError({"Error": {"Code": code, "Message": code}}, "SendEmail")


def _raw(call) -> email.message.EmailMessage:
    return email.message_from_bytes(call["Content"]["Raw"]["Data"], policy=policy.default)


def _html(call) -> str:
    return _raw(call).get_body(("html",)).get_content()


def _ready(db, token="tok-ses", **lead_kw):
    lead = _lead(db, **lead_kw)
    message = MarketingMessage(lead_id=lead.id, channel="email", subject="Café com dados",
                               body="Oi, Carlos! Veja o resumo da sua safra no SiSFarm.", cta_label="Ver",
                               cta_destination="inicio", status="agendada", token=token,
                               scheduled_for=now() - timedelta(minutes=1))
    db.add(message)
    db.flush()
    config = runner.settings(db)
    config.email_mode = "real"
    return lead, message, config


# ---------------------------------------------------------------- provedor e configuração


def test_provider_choice_is_configuration_only(monkeypatch):
    s = get_settings()
    monkeypatch.setattr(s, "email_provider", "smtp")
    monkeypatch.setattr(s, "marketing_email_provider", None)
    assert email_delivery.provider_for("transacional") == "smtp" == email_delivery.provider_for("marketing")
    monkeypatch.setattr(s, "marketing_email_provider", "ses")
    assert email_delivery.provider_for("marketing") == "ses" and email_delivery.provider_for() == "smtp"
    monkeypatch.setattr(s, "email_provider", "qualquer")
    assert email_delivery.provider_for() == "smtp"  # valor desconhecido nunca liga outro provedor


def test_ses_client_uses_explicit_credentials_and_no_botocore_retry(monkeypatch):
    s = get_settings()
    monkeypatch.setattr(s, "aws_access_key_id", "AKIACHAVE")
    monkeypatch.setattr(s, "aws_secret_access_key", "segredo")
    monkeypatch.setattr(s, "aws_region", "us-east-1")
    email_delivery._ses_client_for.cache_clear()
    client = email_delivery.ses_client()
    assert client.meta.region_name == "us-east-1" and client.meta.service_model.service_name == "sesv2"
    assert client._request_signer._credentials.access_key == "AKIACHAVE"
    assert client.meta.config.retries["total_max_attempts"] == 1
    email_delivery._ses_client_for.cache_clear()


def test_r2_storage_keeps_its_own_credentials(monkeypatch):
    """As variáveis AWS_* do SES não podem vazar para o cliente S3 do Cloudflare R2."""
    from app.services import media_storage

    s = get_settings()
    monkeypatch.setattr(s, "aws_access_key_id", "AKIASES")
    monkeypatch.setattr(s, "r2_access_key_id", "r2-chave")
    monkeypatch.setattr(s, "r2_secret_access_key", "r2-segredo")
    media_storage._client_for.cache_clear()
    client = media_storage._client_for("https://conta.r2.cloudflarestorage.com", "r2-chave", "bucket")
    assert client._request_signer._credentials.access_key == "r2-chave"
    assert client.meta.endpoint_url == "https://conta.r2.cloudflarestorage.com"
    media_storage._client_for.cache_clear()


def test_ses_request_keeps_links_and_configuration_set(ses):
    html = (f'<p><a href="{BASE}/m/c/abc">Ver</a></p><img src="{BASE}/m/img/banner1">'
            f'<img src="{BASE}/m/a/abc.gif">')
    out = email_delivery.OutgoingEmail(
        to="carlos@fazenda.test", subject="Safra 2026 — resumo", text=f"Ver: {BASE}/m/c/abc", html=html,
        reply_to="contato@sisfarm.com.br", category="marketing", context="marketing", reference="abc",
        headers={"List-Unsubscribe": f"<{BASE}/m/sair/abc/um-clique>", "List-Unsubscribe-Post":
                 "List-Unsubscribe=One-Click", "X-Injetado": "a\r\nBcc: ataque@x.test", "Bcc": "x@y.test"})
    request = email_delivery.ses_request(out)
    assert request["ConfigurationSetName"] == "my-first-configuration-set"
    assert request["FromEmailAddress"] == "noreply@sisfarm.com.br"
    assert {"Name": "sisfarm_ref", "Value": "abc"} in request["EmailTags"]
    raw = email.message_from_bytes(request["Content"]["Raw"]["Data"], policy=policy.default)
    body = raw.get_body(("html",)).get_content()
    assert f'href="{BASE}/m/c/abc"' in body and f'src="{BASE}/m/img/banner1"' in body  # intactos
    assert raw["List-Unsubscribe"] == f"<{BASE}/m/sair/abc/um-clique>"
    assert raw["List-Unsubscribe-Post"] == "List-Unsubscribe=One-Click"
    assert raw["Reply-To"] == "contato@sisfarm.com.br" and raw["Bcc"] is None
    assert raw["X-Injetado"] == "a Bcc: ataque@x.test"  # quebra de linha removida: sem injeção de cabeçalho
    assert not list(raw.iter_attachments())


def test_smtp_does_not_forward_unsubscribe_headers():
    out = email_delivery.OutgoingEmail(to="a@b.test", subject="x", text="y",
                                       headers={"List-Unsubscribe": "<https://x>", "X-Ok": "1"})
    mime = email_delivery.build_mime(out, from_email="n@s.test", from_name="SiSFarm", provider="smtp")
    assert mime["List-Unsubscribe"] is None and mime["X-Ok"] == "1"


def test_attachments_go_in_raw_message(ses):
    out = email_delivery.OutgoingEmail(to="a@b.test", subject="Nota", text="Segue.", html="<p>Segue.</p>",
                                       attachments=[email_delivery.Attachment("nota.pdf", b"%PDF-1", "application/pdf")])
    raw = email.message_from_bytes(email_delivery.ses_request(out)["Content"]["Raw"]["Data"], policy=policy.default)
    files = list(raw.iter_attachments())
    assert [f.get_filename() for f in files] == ["nota.pdf"] and files[0].get_content() == b"%PDF-1"


def test_ses_retries_only_when_safe(ses):
    out = email_delivery.OutgoingEmail(to="a@b.test", subject="x", text="y", context="teste")
    ses.script = [_client_error("TooManyRequestsException"), None]
    assert email_delivery._send_ses(out).message_id == "ses-2" and len(ses.calls) == 2
    ses.calls.clear()
    ses.script = [EndpointConnectionError(endpoint_url="https://email.us-east-1.amazonaws.com"), None]
    assert email_delivery._send_ses(out).message_id == "ses-2"
    ses.calls.clear()
    ses.script = [ReadTimeoutError(endpoint_url="https://email.us-east-1.amazonaws.com")]
    with pytest.raises(email_delivery.EmailSendUncertain):
        email_delivery._send_ses(out)
    assert len(ses.calls) == 1  # resposta inconclusiva: nunca repete
    ses.calls.clear()
    ses.script = [_client_error("MessageRejected")]
    with pytest.raises(email_delivery.EmailSendError, match="recusou"):
        email_delivery._send_ses(out)
    assert len(ses.calls) == 1
    ses.calls.clear()
    ses.script = [_client_error("ThrottlingException")] * 3
    with pytest.raises(email_delivery.EmailSendError):
        email_delivery._send_ses(out)
    assert len(ses.calls) == email_delivery.MAX_ATTEMPTS


def test_transactional_email_via_ses_records_message_id(ses, sessions, monkeypatch):
    from app.services.email_service import _send_email

    monkeypatch.setattr(get_settings(), "email_provider", "ses")
    monkeypatch.setattr(email_delivery, "SESSION_FACTORY", sessions)
    result = _send_email("maria@cafe.test", "Seu código", "Código 123456", "access_code",
                         html_body="<p>Código <b>123456</b></p>")
    assert result.provider == "ses" and result.message_id == "ses-1"
    assert ses.calls[0]["ConfigurationSetName"] == "my-first-configuration-set"
    assert "List-Unsubscribe" not in _raw(ses.calls[0])  # transacional não leva descadastro
    with sessions() as s:
        row = s.scalar(select(EmailDelivery))
        assert row.provider_message_id == "ses-1" and row.category == "transacional" and row.recipient == "maria@cafe.test"
    ses.script = [_client_error("MessageRejected")]
    with pytest.raises(RuntimeError) as err:
        _send_email("maria@cafe.test", "Seu código", "Código", "access_code")
    assert not isinstance(err.value, email_delivery.EmailSendError)  # chamadores antigos continuam vendo RuntimeError


def test_ses_not_configured_is_clear(monkeypatch):
    monkeypatch.setattr(get_settings(), "email_provider", "ses")
    monkeypatch.setattr(get_settings(), "aws_access_key_id", None)
    with pytest.raises(RuntimeError, match="nao configurado"):
        email_delivery.send(email_delivery.OutgoingEmail(to="a@b.test", subject="x", text="y"))


# ---------------------------------------------------------------- Marketing pelo SES


def test_marketing_sends_through_ses_with_native_tracking(db, ses):
    lead, message, config = _ready(db)
    summary = messages.send_due(db, config, BASE)
    assert summary["enviadas"] == 1 and message.status == "enviada" and message.simulated is False
    assert message.provider_id == "ses-1"
    call = ses.calls[0]
    html, raw = _html(call), _raw(call)
    assert f"{BASE}/m/c/tok-ses" in html and f"{BASE}/m/a/tok-ses.gif" in html and f"{BASE}/m/sair/tok-ses" in html
    assert "sendibt" not in html and "awstrack" not in html
    assert raw["List-Unsubscribe"] == f"<{BASE}/m/sair/tok-ses/um-clique>"
    assert {"Name": "categoria", "Value": "marketing"} in call["EmailTags"]
    row = db.scalar(select(EmailDelivery))
    assert row.marketing_message_id == message.id and row.category == "marketing"
    assert config.email_warmup_start == now().date()
    # o clique continua passando pelo rastreio do SiSFarm
    target = messages.mark_click(db, message)
    assert message.clicked_at is not None and target.startswith("/")


def test_uncertain_send_is_never_repeated_automatically(db, ses):
    _, message, config = _ready(db)
    ses.script = [ReadTimeoutError(endpoint_url="https://email.us-east-1.amazonaws.com")]
    assert messages.send_due(db, config, BASE).get("incertas") == 1
    assert message.status == "incerta"
    messages.send_due(db, config, BASE)
    assert len(ses.calls) == 1  # segunda rodada não reenviou
    # o evento "Send" do SES confirma depois, pela etiqueta sisfarm_ref
    event = {"eventType": "Send", "mail": {"messageId": "ses-tardio", "timestamp": "2026-12-07T10:00:00Z",
                                         "destination": ["carlos@fazenda.test"],
                                         "tags": {"sisfarm_ref": ["tok-ses"], "categoria": ["marketing"]}}}
    email_events.apply_ses_event(db, event)
    assert message.status == "enviada" and message.provider_id == "ses-tardio"


def test_stuck_sending_becomes_uncertain(db, ses):
    _, message, config = _ready(db)
    message.status, message.sent_at, message.simulated = "enviando", now() - timedelta(hours=1), False
    messages.send_due(db, config, BASE)
    assert message.status == "incerta" and not ses.calls


def test_rejected_send_is_kept_as_failure(db, ses):
    _, message, config = _ready(db)
    ses.script = [_client_error("MessageRejected")]
    assert messages.send_due(db, config, BASE)["falharam"] == 1
    assert message.status == "falhou" and "recusou" in message.hold_reason and message.sent_at is None


def test_suppressed_address_is_not_sent(db, ses):
    lead, message, config = _ready(db)
    email_controls.suppress(db, "CARLOS@fazenda.test", "devolucao_permanente")
    messages.send_due(db, config, BASE)
    assert message.status == "cancelada" and "bloqueado" in message.hold_reason and not ses.calls


def test_daily_limit_holds_marketing(db, ses):
    _, message, config = _ready(db)
    config.email_daily_limit = 1
    db.add(MarketingMessage(lead_id=message.lead_id, channel="email", subject="Antes", body="Já saiu hoje.",
                            status="enviada", simulated=False, token="ja-saiu", sent_at=now()))
    db.flush()
    messages.send_due(db, config, BASE)
    assert message.status == "segurada" and "Limite do dia" in message.hold_reason and not ses.calls


def _history(db, lead_id, *, yesterday: int, delivered: int, bounced: int = 0, complained: int = 0, pending: int = 0):
    """Envios de ontem (Marketing) e eventos do SES dos últimos dias."""
    moment = now() - timedelta(days=1)
    for i in range(yesterday):
        db.add(MarketingMessage(lead_id=lead_id, channel="email", subject="x", body="y", status="enviada",
                                simulated=False, token=f"h-{i}", sent_at=moment))
    plan = [("entregue", 3)] * delivered + [("devolvido", 5)] * bounced + [("reclamacao", 6)] * complained
    plan += [("enviado", 1)] * pending
    for i, (status, rank) in enumerate(plan):
        db.add(EmailDelivery(provider="ses", provider_message_id=f"h-{i}", category="marketing",
                             recipient=f"p{i}@x.test", status=status, status_rank=rank, created_at=moment))
    db.flush()


def test_warmup_follows_real_deliverability(db, ses):
    lead = _lead(db)
    config = runner.settings(db)
    config.email_daily_limit, config.email_warmup_initial = 1000, 50
    assert email_controls.advance_warmup(db, config).startswith("Começou com 50")
    assert email_controls.daily_cap(config) == 50
    assert email_controls.advance_warmup(db, config) is None  # uma avaliação por dia
    yesterday = now().date() - timedelta(days=1)

    config.email_warmup_checked_on = yesterday  # pouco uso ontem: não sobe
    _history(db, lead.id, yesterday=10, delivered=10)
    assert "Mantido em 50" in email_controls.advance_warmup(db, config) and config.email_warmup_level == 50


def test_warmup_does_not_rise_without_delivery_events(db, ses):
    lead = _lead(db)
    config = runner.settings(db)
    config.email_warmup_level, config.email_warmup_checked_on = 50, now().date() - timedelta(days=1)
    _history(db, lead.id, yesterday=50, delivered=0, pending=50)  # webhook parado: só "enviado"
    assert "sem confirmações de entrega" in email_controls.advance_warmup(db, config)
    assert config.email_warmup_level == 50


def test_warmup_rises_only_with_good_numbers(db, ses):
    lead = _lead(db)
    config = runner.settings(db)
    config.email_daily_limit = 80
    config.email_warmup_level, config.email_warmup_checked_on = 50, now().date() - timedelta(days=1)
    _history(db, lead.id, yesterday=45, delivered=100)
    assert email_controls.advance_warmup(db, config).startswith("Subiu para 80")  # dobra, mas respeita o limite
    assert config.email_warmup_level == 80 and email_controls.daily_cap(config) == 80


def test_warmup_drops_when_reputation_worsens(db, ses):
    lead = _lead(db)
    config = runner.settings(db)
    config.email_warmup_initial = 50
    config.email_warmup_level, config.email_warmup_checked_on = 400, now().date() - timedelta(days=1)
    _history(db, lead.id, yesterday=400, delivered=97, bounced=3)  # 3% de devoluções
    assert email_controls.advance_warmup(db, config).startswith("Reduzido para 200")
    config.email_warmup_checked_on = now().date() - timedelta(days=1)
    assert email_controls.advance_warmup(db, config).startswith("Reduzido para 100")


def test_warmup_only_applies_on_ses(db, monkeypatch):
    monkeypatch.setattr(get_settings(), "marketing_email_provider", "smtp")
    monkeypatch.setattr(get_settings(), "email_provider", "smtp")
    config = runner.settings(db)
    config.email_warmup_level = 10
    assert email_controls.advance_warmup(db, config) is None and email_controls.daily_cap(config) == 300


def test_ses_quota_is_reserved_for_transactional(db, ses, monkeypatch):
    config = runner.settings(db)
    monkeypatch.setattr(get_settings(), "aws_ses_daily_quota", 10)
    for i in range(9):
        db.add(EmailDelivery(provider="ses", provider_message_id=f"q-{i}", category="transacional",
                             recipient=f"q{i}@x.test", created_at=now()))
    db.flush()
    assert "Cota de 24 h" in email_controls.block_reason(db, config)


def test_monthly_limit_and_cost_estimate(db):
    config = runner.settings(db)
    lead = _lead(db)
    db.add(MarketingMessage(lead_id=lead.id, channel="email", subject="x", body="y", status="enviada",
                            simulated=False, token="mes-1", sent_at=now()))
    db.flush()
    assert email_controls.block_reason(db, config) is None
    config.email_monthly_limit = 1
    assert "Limite do mês" in email_controls.block_reason(db, config)
    assert email_controls.cost_usd(120_000) == 12.0 and email_controls.money(12.0) == "US$ 12,00"
    assert email_controls.money(email_controls.cost_usd(30)) == "< US$ 0,01"


def test_high_bounce_rate_suspends_marketing(db, ses):
    lead, message, config = _ready(db)
    for i in range(50):  # 1 em 50 = 2%: já pausa
        db.add(EmailDelivery(provider="ses", provider_message_id=f"old-{i}", category="marketing",
                             recipient=f"p{i}@x.test", status="devolvido" if i < 1 else "entregue",
                             status_rank=5 if i < 1 else 3, created_at=now()))
    db.flush()
    messages.send_due(db, config, BASE)
    assert config.email_suspended_reason and "2,0%" in config.email_suspended_reason
    assert message.status == "segurada" and "suspenso" in message.hold_reason and not ses.calls
    email_controls.resume(config)
    assert config.email_suspended_reason is None


def test_transactional_is_never_held_by_marketing_limits(db, ses, monkeypatch, sessions):
    from app.services.email_service import _send_email

    config = runner.settings(db)
    config.email_suspended_reason = "teste"
    monkeypatch.setattr(get_settings(), "email_provider", "ses")
    monkeypatch.setattr(email_delivery, "SESSION_FACTORY", sessions)
    assert _send_email("maria@cafe.test", "Redefinir senha", "Link", "password_reset").message_id == "ses-1"


def test_settings_page_and_save_limits(client, ses):
    from tests.test_marketing import _login

    headers = _login(client)
    page = client.get("/marketing/configuracoes").text
    assert "Amazon SES pronto" in page and "Volume e custo do e-mail" in page
    r = client.post("/marketing/configuracoes", headers=headers, json={
        "email_mode": "simulado", "whatsapp_mode": "simulado", "weekly_limit": 3,
        "email_daily_limit": "100", "email_monthly_limit": "50", "email_warmup_initial": "20"})
    assert r.status_code == 400 and "mês" in r.json()["error"]
    r = client.post("/marketing/configuracoes", headers=headers, json={
        "email_mode": "real", "whatsapp_mode": "simulado", "weekly_limit": 3,
        "email_daily_limit": "100", "email_monthly_limit": "2000", "email_warmup_initial": "20"})
    assert r.status_code == 200
    with client.sessions() as s:
        config = runner.settings(s)
        assert (config.email_daily_limit, config.email_monthly_limit, config.email_warmup_initial) == (100, 2000, 20)
        config.email_suspended_reason = "2 reclamações"
        s.commit()
    assert "Envio pausado por segurança" in client.get("/marketing/configuracoes").text
    assert client.post("/marketing/configuracoes/retomar-email", headers=headers).status_code == 200
    with client.sessions() as s:
        assert runner.settings(s).email_suspended_reason is None


def test_volume_card_shows_reputation_and_warmup_steps(client, ses):
    from app.models import EmailDelivery
    from app.services.marketing.common import now
    from tests.test_marketing import _login

    _login(client)
    with client.sessions() as s:
        config = runner.settings(s)
        config.email_daily_limit, config.email_warmup_initial, config.email_warmup_level = 300, 50, 100
        config.email_warmup_checked_on = now().date()
        config.email_warmup_note = "Subiu para 100: 99,0% entregues"
        for i in range(40):
            s.add(EmailDelivery(provider="ses", provider_message_id=f"v-{i}", category="marketing",
                                recipient="x@ex.com", status="devolvido" if i == 0 else "entregue"))
        s.commit()
    page = client.get("/marketing/configuracoes").text
    assert "subiu hoje" in page and "Subiu para 100" in page
    assert page.count('class="is-done"') == 1 and page.count('class="is-now"') == 1  # 50 ✓ → 100 hoje
    assert "40 envios em 7 dias" in page and "2,5%" in page and "Pede atenção" in page
    assert "mk-vol-dot is-err" in page  # devoluções acima de 2% ficam na faixa vermelha


# ---------------------------------------------------------------- descadastro com um clique


def test_one_click_unsubscribe_without_csrf(client):
    with client.sessions() as s:
        lead = _lead(s)
        s.add(MarketingMessage(lead_id=lead.id, channel="email", subject="x", body="y", status="enviada",
                               token="tok-1c"))
        s.commit()
    page = client.get("/m/sair/tok-1c/um-clique")
    assert page.status_code == 200 and "Sair da lista?" in page.text
    with client.sessions() as s:
        assert s.scalar(select(MarketingMessage).where(MarketingMessage.token == "tok-1c")).lead.unsubscribed_at is None
    r = client.post("/m/sair/tok-1c/um-clique", data={"List-Unsubscribe": "One-Click"})
    assert r.status_code == 200
    with client.sessions() as s:
        assert s.scalar(select(MarketingMessage).where(MarketingMessage.token == "tok-1c")).lead.unsubscribed_at
    assert client.post("/m/sair/nao-existe/um-clique").status_code == 200  # nada revela se o token existe


# ---------------------------------------------------------------- webhook do SNS (assinatura de verdade)


@pytest.fixture
def signer(monkeypatch):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "sns.amazonaws.com")])
    moment = datetime.now(timezone.utc)
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
            .serial_number(x509.random_serial_number()).not_valid_before(moment - timedelta(days=1))
            .not_valid_after(moment + timedelta(days=1)).sign(key, hashes.SHA256()))
    pem = cert.public_bytes(serialization.Encoding.PEM)
    fetched = []

    def fake_fetch(url, *, limit):
        fetched.append(url)
        if url == CERT_URL:
            return pem
        if "Action=ConfirmSubscription" in url:
            return b"<ConfirmSubscriptionResponse/>"
        raise AssertionError(f"URL inesperada: {url}")

    monkeypatch.setattr(email_events, "FETCH", fake_fetch)
    monkeypatch.setattr(get_settings(), "aws_ses_sns_topic_arn", TOPIC)
    email_events._cert_cache.clear()

    def sign(payload: dict, version: str = "2") -> dict:
        payload = {"TopicArn": TOPIC, "SigningCertURL": CERT_URL, "SignatureVersion": version,
                   "Timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z"), **payload}
        algorithm = hashes.SHA1() if version == "1" else hashes.SHA256()
        payload["Signature"] = base64.b64encode(
            key.sign(email_events.string_to_sign(payload), padding.PKCS1v15(), algorithm)).decode()
        return payload

    sign.fetched = fetched
    yield sign
    email_events._cert_cache.clear()


def _notification(sign, event: dict, sns_id="sns-1", version="2"):
    return sign({"Type": "Notification", "MessageId": sns_id, "Message": json.dumps(event)}, version)


def _ses_event(kind, message_id="ses-1", **section):
    event = {"eventType": kind, "mail": {"messageId": message_id, "timestamp": "2026-12-07T10:00:00Z",
                                       "destination": ["carlos@fazenda.test"]}}
    key = {"Bounce": "bounce", "Complaint": "complaint", "Delivery": "delivery", "Send": "send",
           "Reject": "reject", "DeliveryDelay": "deliveryDelay", "Rendering Failure": "failure",
           "Subscription": "subscription"}[kind]
    event[key] = section
    return event


@pytest.fixture
def sent(db, ses):
    lead, message, config = _ready(db)
    messages.send_due(db, config, BASE)
    return lead, message


def test_signature_verification(signer):
    good = _notification(signer, _ses_event("Delivery"))
    assert email_events.verify(good, message_type_header="Notification") is good
    assert email_events.verify(_notification(signer, _ses_event("Delivery"), version="1"))
    for change, match in [
        ({"Message": "{}"}, "Assinatura inválida"),
        ({"TopicArn": "arn:aws:sns:us-east-1:999999999999:outro"}, "Tópico"),
        ({"SignatureVersion": "3"}, "Versão"),
        ({"Timestamp": "2020-01-01T00:00:00.000Z"}, "prazo"),
    ]:
        with pytest.raises(email_events.SnsVerificationError, match=match):
            email_events.verify({**good, **change})
    with pytest.raises(email_events.SnsVerificationError, match="Cabeçalho"):
        email_events.verify(good, message_type_header="SubscriptionConfirmation")


@pytest.mark.parametrize("url", [
    "https://evil.example.com/cert.pem", "http://sns.us-east-1.amazonaws.com/c.pem",
    "https://sns.us-east-1.amazonaws.com.evil.com/c.pem", "https://sns.sa-east-1.amazonaws.com/c.pem",
    "https://user:pw@sns.us-east-1.amazonaws.com/c.pem", "https://sns.us-east-1.amazonaws.com:8443/c.pem",
    "https://sns.us-east-1.amazonaws.com/c.txt", "https://169.254.169.254/latest/meta-data",
])
def test_certificate_url_is_never_fetched_outside_sns(signer, url):
    payload = _notification(signer, _ses_event("Delivery"))
    payload["SigningCertURL"] = url
    with pytest.raises(email_events.SnsVerificationError):
        email_events.verify(payload)
    assert signer.fetched == []  # nenhuma requisição saiu


def test_subscription_confirmed_only_after_verification(db, signer):
    url = f"https://sns.us-east-1.amazonaws.com/?Action=ConfirmSubscription&TopicArn={TOPIC}&Token=abc"
    payload = signer({"Type": "SubscriptionConfirmation", "MessageId": "sub-1", "Token": "abc",
                      "Message": "Confirme", "SubscribeURL": url})
    email_events.verify(payload)
    assert email_events.handle(db, payload) == "inscricao_confirmada" and url in signer.fetched
    for bad in ["https://evil.example.com/?Action=ConfirmSubscription",
                f"https://sns.us-east-1.amazonaws.com/?Action=Unsubscribe&TopicArn={TOPIC}",
                "https://sns.us-east-1.amazonaws.com/?Action=ConfirmSubscription&TopicArn=arn:aws:sns:us-east-1:1:x"]:
        forged = signer({"Type": "SubscriptionConfirmation", "MessageId": "sub-2", "Token": "abc",
                         "Message": "Confirme", "SubscribeURL": bad})
        with pytest.raises(email_events.SnsVerificationError):
            email_events.verify(forged)


def test_events_are_idempotent_and_ordered(db, sent, signer):
    lead, message = sent
    bounce = _notification(signer, _ses_event("Bounce", bounceType="Permanent", bounceSubType="General",
                                              bouncedRecipients=[{"emailAddress": "carlos@fazenda.test",
                                                                  "diagnosticCode": "550 5.1.1 user unknown"}],
                                              timestamp="2026-12-07T10:05:00Z"), "sns-b")
    assert email_events.handle(db, bounce) == "aplicado"
    assert email_events.handle(db, bounce) == "duplicado"
    late_delivery = _notification(signer, _ses_event("Delivery", timestamp="2026-12-07T10:01:00Z"), "sns-d")
    assert email_events.handle(db, late_delivery) == "sem_mudanca"  # fora de ordem: não desfaz a devolução
    row = db.scalar(select(EmailDelivery))
    assert row.status == "devolvido" and row.bounce_type == "Permanent/General" and "550" in row.detail
    assert message.delivery_status == "devolvido"
    supp = db.scalar(select(EmailSuppression))
    assert supp.email == "carlos@fazenda.test" and supp.reason == "devolucao_permanente"
    assert db.scalar(select(EmailWebhookEvent).where(EmailWebhookEvent.sns_message_id == "sns-b")).outcome == "aplicado"
    assert any(e.title == "E-mail devolvido" for e in lead.events)


def test_transient_bounce_does_not_suppress(db, sent, signer):
    email_events.handle(db, _notification(signer, _ses_event(
        "Bounce", bounceType="Transient", bounceSubType="MailboxFull",
        bouncedRecipients=[{"emailAddress": "carlos@fazenda.test"}]), "sns-t"))
    assert db.scalar(select(EmailSuppression)) is None
    assert db.scalar(select(EmailDelivery)).status == "devolucao_temporaria"
    email_events.handle(db, _notification(signer, _ses_event("Delivery"), "sns-d2"))
    assert db.scalar(select(EmailDelivery)).status == "entregue"


def test_complaint_unsubscribes_and_suppresses(db, sent, signer):
    lead, message = sent
    pending = MarketingMessage(lead_id=lead.id, channel="email", subject="Próxima", body="Texto da próxima.",
                               status="agendada", token="tok-next", scheduled_for=now() + timedelta(days=1))
    db.add(pending)
    db.flush()
    email_events.handle(db, _notification(signer, _ses_event(
        "Complaint", complainedRecipients=[{"emailAddress": "carlos@fazenda.test"}],
        complaintFeedbackType="abuse"), "sns-c"))
    assert lead.unsubscribed_at is not None and pending.status == "cancelada"
    assert db.scalar(select(EmailSuppression)).reason == "reclamacao"
    assert db.scalar(select(EmailDelivery)).status == "reclamacao"


def test_reject_and_rendering_failure_recorded(db, sent, signer):
    email_events.handle(db, _notification(signer, _ses_event("Reject", reason="Bad content"), "sns-r"))
    row = db.scalar(select(EmailDelivery))
    assert row.status == "rejeitado" and row.detail == "Bad content"


def test_subscription_event_unsubscribes(db, sent, signer):
    lead, _ = sent
    email_events.handle(db, _notification(signer, _ses_event(
        "Subscription", newTopicPreferences={"unsubscribeAll": True}), "sns-s"))
    assert lead.unsubscribed_at is not None


def _without_destination(event):
    event["mail"].pop("destination")
    return event


def test_unknown_message_is_ignored_safely(db, signer):
    event = _without_destination(_ses_event("Delivery", "nao-existe"))
    assert email_events.handle(db, _notification(signer, event, "sns-x")) == "sem_envio"
    # envio do SES sem registro local (ex.: o registro falhou): o evento assinado recria a linha
    assert email_events.handle(db, _notification(signer, _ses_event("Delivery", "sem-registro"), "sns-y")) == "aplicado"
    row = db.scalar(select(EmailDelivery).where(EmailDelivery.provider_message_id == "sem-registro"))
    assert row.category == "transacional" and row.status == "entregue"
    assert email_events.handle(db, _notification(signer, {"eventType": "Open"}, "sns-o")) == "ignorado"


def test_webhook_route(sessions, signer, monkeypatch):
    from app.routers import amazon_ses_webhook

    monkeypatch.setattr(amazon_ses_webhook, "SESSION_FACTORY", sessions)
    app = FastAPI()
    app.include_router(amazon_ses_webhook.router)
    web = LocalTestClient(app)
    payload = _notification(signer, _without_destination(_ses_event("Delivery", "sem-registro")), "sns-route")
    headers = {"x-amz-sns-message-type": "Notification", "content-type": "text/plain; charset=UTF-8"}
    r = web.post("/api/webhooks/amazon-ses", content=json.dumps(payload), headers=headers)
    assert r.status_code == 200 and r.json()["resultado"] == "sem_envio"
    r = web.post("/api/webhooks/amazon-ses", content=json.dumps(payload), headers=headers)
    assert r.json()["resultado"] == "duplicado"
    forged = {**payload, "Message": json.dumps(_ses_event("Complaint")), "MessageId": "sns-forjada"}
    assert web.post("/api/webhooks/amazon-ses", content=json.dumps(forged), headers=headers).status_code == 403
    assert web.post("/api/webhooks/amazon-ses", content=b"nao-json", headers=headers).status_code == 400
    monkeypatch.setattr(get_settings(), "aws_ses_sns_topic_arn", "")
    assert web.post("/api/webhooks/amazon-ses", content=json.dumps(payload), headers=headers).status_code == 503


def test_shared_rate_limit_in_postgres(monkeypatch):
    """Vazão no banco: dois "workers" (dois limitadores) dividem a mesma fila de vezes."""
    import os

    from sqlalchemy import create_engine, text

    url = os.environ.get("SISFARM_TEST_PG_URL", "postgresql+psycopg://localhost/sisfarm_test")
    engine = create_engine(url)
    try:
        with engine.begin() as conn:
            conn.execute(text("CREATE TABLE IF NOT EXISTS email_rate_slots (bucket VARCHAR(20) PRIMARY KEY, "
                              "next_at TIMESTAMPTZ NOT NULL DEFAULT now())"))
            conn.execute(text("DELETE FROM email_rate_slots WHERE bucket = 'teste'"))
    except Exception as exc:  # sem PostgreSQL local
        pytest.skip(f"PostgreSQL indisponível: {type(exc).__name__}")
    monkeypatch.setattr(email_delivery, "RATE_ENGINE", engine)
    waits = []
    monkeypatch.setattr(email_delivery.time, "sleep", waits.append)
    worker_a = email_delivery._RateLimiter("teste", lambda: 2.0)  # 1 envio a cada 0,5 s
    worker_b = email_delivery._RateLimiter("teste", lambda: 2.0)
    worker_a.acquire()
    worker_b.acquire()
    worker_a.acquire()
    assert len(waits) == 2 and 0.3 < waits[0] <= 0.5 and 0.8 < waits[1] <= 1.0  # fila única entre processos
    with engine.begin() as conn:
        assert conn.execute(text("SELECT count(*) FROM email_rate_slots WHERE bucket = 'teste'")).scalar() == 1
        conn.execute(text("DELETE FROM email_rate_slots WHERE bucket = 'teste'"))
    engine.dispose()
