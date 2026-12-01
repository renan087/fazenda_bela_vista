"""Login enviado pela página (X-SF-Fetch): o servidor diz o destino em JSON em vez de redirecionar,
para a animação "entrando na fazenda" só aparecer quando não falta o código."""
from app.models.user import User
from tests.test_authenticator import EMAIL, PASSWORD, LocalTestClient, csrf, env  # noqa: F401

FETCH = {"X-SF-Fetch": "1"}


def _login(client, headers=None, password=PASSWORD):
    return client.post("/login", data={"csrf_token": csrf(client), "email": EMAIL, "password": password},
                       headers=headers or {}, follow_redirects=False)


def test_login_fetch_points_to_code_step_when_two_factor_is_on(env):  # noqa: F811
    app, sessions, *_ = env
    with sessions() as db:
        db.get(User, 1).is_two_factor_enabled = True
        db.commit()
    client = LocalTestClient(app)
    reply = _login(client, FETCH)
    assert reply.status_code == 200 and reply.json()["redirect"] == "/login/verificacao"


def test_login_without_header_keeps_redirect_and_wrong_password_keeps_page(env):  # noqa: F811
    app, *_ = env
    client = LocalTestClient(app)
    assert _login(client).status_code == 303
    wrong = _login(client, FETCH, password="senha-errada")
    assert "text/html" in wrong.headers["content-type"] and "não conferem" in wrong.text
