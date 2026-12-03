"""Contas a pagar e receber: lançar, pagar, desfazer, repetir, e o que a tela recebe."""

from __future__ import annotations

from datetime import date, timedelta
from io import BytesIO

import httpx
import pytest
from fastapi import FastAPI, Request
from openpyxl import load_workbook
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool
from starlette.middleware.sessions import SessionMiddleware

from app.core.csrf import ensure_csrf_token
from app.core.timezone import app_now, today_in_app_timezone
from app.db.base import Base
from app.db.session import get_db
from app.models import (
    AgriculturalOperation, CoffeeCommercializationRecord, InputCatalog, PurchasedInput,
    CropSeason, EquipmentAsset, EquipmentMaintenance, Farm, FinanceAccount, FinanceCreditCard, FinanceRecurrence, FinanceTransaction, FinanceTransactionAttachment,
    FinanceTransactionInstallment, Organization, Plot, User,
)
from app.services import finance_payables as fp
from app.services.finance_overview import build_finance_extract_rows
from app.services.finance_payables_state import build_payables_state
from app.services.finance_ready_accounts import farm_uf, ready_accounts
from app.web import routes
from fastapi.staticfiles import StaticFiles
from fastapi.testclient import TestClient


class LocalTestClient(TestClient):
    send = httpx.Client.send


T = date(2026, 12, 2)
OPERATIONAL = set(routes.FINANCE_TRANSACTION_OPERATIONAL_EXPENSE_CATEGORIES)
BANKS = routes._finance_builtin_bank_codes()


@pytest.fixture
def sessions():
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    event.listen(engine, "connect", lambda c, _: c.execute("PRAGMA foreign_keys=ON"))
    Base.metadata.create_all(engine)
    make = sessionmaker(bind=engine, autoflush=False)
    with make() as db:
        org = Organization(name="Org", slug="org", is_active=True)
        db.add(org)
        db.flush()
        for name in ("Boa Vista", "Vizinha"):
            farm = Farm(organization_id=org.id, name=name, location="Patrocínio, MG", total_area=10)
            db.add(farm)
            db.flush()
            db.add_all([
                FinanceAccount(farm_id=farm.id, account_name=f"Banco {n}", bank_code="001", bank_name="BB", initial_balance=1000,
                               initial_balance_date=date(2026, 1, 1), is_default=n == 1, created_at=app_now())
                for n in (1, 2)
            ])
            db.add(Plot(farm_id=farm.id, name=f"Talhão {name}", area_hectares=1, plant_count=100))
        db.add_all([
            CropSeason(farm_id=1, name="25/26", start_date=date(2025, 7, 1), end_date=date(2026, 6, 30), cultivated_area=1, status="ativa"),
            CropSeason(farm_id=1, name="26/27", start_date=date(2026, 7, 1), end_date=date(2027, 6, 30), cultivated_area=1, status="ativa"),
            FinanceCreditCard(farm_id=1, card_name="Agro", issuer="Nubank", closing_day=3, due_day=10, credit_limit=5000, payment_account_id=1,
                              is_default=True, is_active=True, created_at=app_now()),
            User(email="produtor@fazenda.test", name="Produtor", hashed_password="x", is_active=True, is_admin=True, organization_id=org.id, active_farm_id=1),
        ])
        db.commit()
    yield make
    engine.dispose()


@pytest.fixture
def db(sessions):
    with sessions() as session:
        yield session


def entry(**over) -> fp.EntryData:
    base = {"kind": "out", "title": "Conta de luz", "amount": 100.0, "category": "Energia Elétrica", "when": "due",
            "launch_date": T, "first_date": T + timedelta(days=5), "account_id": 1}
    return fp.EntryData(**{**base, **over})


def opts(data: fp.EntryData, today: date = T) -> dict:
    kind = "receita" if data.kind == "in" else "despesa"
    return {"categories": routes._finance_transaction_category_options(kind), "operational": OPERATIONAL, "season_id": 2, "today": today}


def create(db, today: date = T, **over) -> FinanceTransaction:
    data = entry(**over)
    return fp.create_entry(db, 1, data, **opts(data, today))


def pay(db, rows, amount=None, **over):
    total = round(sum(float(r.amount) for r in rows), 2)
    args = {"paid_on": T, "account_id": 1, "amount": total if amount is None else amount, "expected": total, "today": T}
    return fp.pay(db, 1, [r.id for r in rows], **{**args, **over})


def state(db) -> dict:
    return build_payables_state(db, 1, BANKS)


def balance(db, account_id: int = 1) -> float:
    return next(a["bal"] for a in state(db)["accs"] if a["id"] == account_id)


def sums_match(db) -> None:
    db.expire_all()
    for tx in db.query(FinanceTransaction):
        if tx.installments:
            assert round(sum(float(i.amount) for i in tx.installments), 2) == float(tx.amount)


def test_parcelas_fecham_com_o_total_e_a_tela_recebe_o_mesmo(db):
    tx = create(db, amount=100.0, plan="n", times=3)
    assert [float(i.amount) for i in tx.installments] == [33.34, 33.33, 33.33]
    assert [i.due_date for i in tx.installments] == [date(2026, 12, 7), date(2027, 1, 7), date(2027, 2, 7)]
    t = state(db)["tx"][0]
    assert (t["kind"], t["src"], [r["of"] for r in t["rows"]]) == ("out", "", [3, 3, 3])
    assert balance(db) == 1000


def test_vencimento_no_dia_31_volta_para_31(db):
    tx = create(db, plan="n", times=3, first_date=date(2027, 1, 31))
    assert [i.due_date.day for i in tx.installments] == [31, 28, 31]


@pytest.mark.parametrize("over, text", [
    ({"amount": 0}, "valor"), ({"title": " "}, "o que é"), ({"category": "Inventada"}, "categoria"),
    ({"when": "paid", "launch_date": T + timedelta(days=1)}, "depois de hoje"), ({"first_date": T - timedelta(days=1)}, "antes da compra"),
    ({"account_id": 3}, "desta fazenda"), ({"when": "card", "card_id": 99}, "cartão"), ({"plan": "n", "times": 1}, "2 a 120"),
    ({"kind": "in", "when": "card", "category": "Venda Agrícola"}, "pagamento"),
])
def test_dados_errados_nao_gravam_nada(db, over, text):
    with pytest.raises(ValueError, match=text):
        create(db, **over)
    db.rollback()
    assert db.query(FinanceTransaction).count() == 0


def test_compra_no_cartao_cai_na_fatura_certa_e_so_sai_do_saldo_ao_pagar(db):
    create(db, when="card", card_id=1, launch_date=date(2026, 12, 2))
    tx = create(db, when="card", card_id=1, launch_date=date(2026, 12, 2), plan="n", times=2, amount=50)
    assert [i.due_date for i in tx.installments] == [date(2026, 12, 10), date(2027, 1, 10)]
    assert balance(db) == 1000
    rows = db.query(FinanceTransactionInstallment).filter_by(due_date=date(2026, 12, 10)).all()
    pay(db, rows, account_id=2)
    assert (balance(db), balance(db, 2)) == (1000, 875)
    assert fp.undo_invoice(db, 1, 1, date(2026, 12, 10)) == 2
    assert balance(db, 2) == 1000
    card = db.get(FinanceCreditCard, 1)
    assert fp.card_due_date(card, date(2026, 12, 4)) == date(2027, 1, 10)


def test_ja_paguei_sai_do_saldo_e_desfazer_volta_para_em_aberto(db):
    tx = create(db, when="paid", launch_date=T)
    assert balance(db) == 900
    row = state(db)["tx"][0]["rows"][0]
    assert row["id"] == -tx.id and row["paid"]["val"] == 100
    fp.undo(db, 1, -tx.id)
    assert balance(db) == 1000
    row = state(db)["tx"][0]["rows"][0]
    assert row["id"] > 0 and row["paid"] is None


def test_juros_desconto_e_parte_no_extrato(db):
    tx = create(db, amount=300, plan="n", times=3)
    a, b, c = sorted(tx.installments, key=lambda i: i.due_date)
    pay(db, [a], 110)  # juros
    pay(db, [b], 95, reason="disc", account_id=2)
    with pytest.raises(ValueError, match="menos"):
        pay(db, [c], 40)
    db.rollback()
    pay(db, [c], 40, reason="part")
    assert (balance(db), balance(db, 2)) == (850, 905)
    sums_match(db)
    rest = db.query(FinanceTransactionInstallment).filter_by(is_remainder=True).one()
    assert (float(rest.amount), rest.status, rest.installment_number) == (60, "pendente", c.installment_number)
    from app.repositories.farm import FarmRepository

    extract, _ = build_finance_extract_rows(FarmRepository(db), farm_id=1)
    assert sorted(r["debit"] for r in extract if r["debit"]) == [40, 95, 110]


def test_nao_paga_duas_vezes_nem_com_valor_velho_nem_de_outra_fazenda(db):
    row = create(db).installments[0]
    with pytest.raises(ValueError, match="mudou"):
        pay(db, [row], expected=99)
    db.rollback()
    with pytest.raises(ValueError, match="até hoje"):
        pay(db, [row], paid_on=T + timedelta(days=1))
    db.rollback()
    with pytest.raises(ValueError, match="desta fazenda"):
        pay(db, [row], account_id=3)
    db.rollback()
    with pytest.raises(ValueError, match="nesta fazenda"):
        fp.pay(db, 2, [row.id], paid_on=T, account_id=3, amount=100, expected=100, today=T)
    db.rollback()
    pay(db, [row])
    with pytest.raises(ValueError, match="já foi paga"):
        pay(db, [row])
    db.rollback()
    assert balance(db) == 900
    fp.undo(db, 1, row.id)
    with pytest.raises(ValueError, match="já foi desfeito"):
        fp.undo(db, 1, row.id)
    assert (row.paid_account_id, row.paid_amount, row.paid_at) == (None, None, None)


def test_recorrente_sem_prazo_mantem_tres_meses_e_cai_na_safra_certa(db):
    tx = create(db, plan="rep", first_date=date(2026, 12, 15), plot_id=1, category="Energia Elétrica")
    dues = lambda: sorted(i.due_date for i in db.query(FinanceTransactionInstallment))  # noqa: E731
    assert dues() == [date(2026, 12, 15), date(2027, 1, 15), date(2027, 2, 15)]
    t = state(db)["tx"]
    assert len(t) == 1 and t[0]["rec"] == {"st": 1, "first": "2026-12-15", "end": False} and len(t[0]["ids"]) == 3
    assert fp.roll_recurrences(db, 1, T) == 0
    assert fp.roll_recurrences(db, 1, date(2027, 1, 20)) == 2
    assert fp.roll_recurrences(db, 1, date(2027, 1, 20)) == 0
    assert dues()[-1] == date(2027, 4, 15)
    assert {x.launch_date for x in db.query(FinanceTransaction)} == set(dues())
    assert tx.recurrence_seq == 1


def test_mudar_valor_encerrar_e_retomar(db):
    tx = create(db, plan="rep", first_date=date(2026, 12, 15))
    first, second, third = [t.installments[0] for t in fp.family(db, tx)]
    pay(db, [first])
    fp.change_amount(db, 1, tx.id, second.id, 130, only_this=False)
    fp.change_amount(db, 1, tx.id, third.id, 99, only_this=True)
    assert [float(i.amount) for i in (first, second, third)] == [100, 130, 99]
    sums_match(db)
    assert [h["val"] for h in state(db)["tx"][0]["hist"]] == [100, 130]
    fp.end_recurrence(db, 1, tx.id, 0, T)
    assert db.query(FinanceTransaction).count() == 1
    assert fp.roll_recurrences(db, 1, date(2027, 6, 1)) == 0
    fp.resume_recurrence(db, 1, tx.id, date(2027, 6, 1))
    created = sorted(i.due_date for i in db.query(FinanceTransactionInstallment) if i.status != "pago")
    assert created == [date(2027, 6, 15), date(2027, 7, 15), date(2027, 8, 15)]
    assert {float(i.amount) for i in db.query(FinanceTransactionInstallment) if i.status != "pago"} == {130}


def test_preco_mudou_ao_pagar_vale_para_as_proximas(db):
    tx = create(db, plan="rep", limited=True, times=4, first_date=T)
    rows = [t.installments[0] for t in fp.family(db, tx)]
    assert len(rows) == 4
    pay(db, [rows[0]], 120, reason="new")
    assert [float(r.amount) for r in rows] == [120] * 4 and balance(db) == 880
    sums_match(db)
    assert state(db)["tx"][0]["rep"] is True


def test_editar_sem_pagamento_refaz_e_com_pagamento_trava_valores(db):
    tx = create(db, plan="rep", first_date=date(2026, 12, 15), attachments=[("a.pdf", "application/pdf", b"1")])
    data = entry(title="Luz da sede", amount=90, plan="n", times=2)
    again = fp.update_entry(db, 1, tx.id, data, **opts(data))
    assert again.id == tx.id and db.query(FinanceTransaction).count() == 1 and db.query(FinanceRecurrence).count() == 0
    assert db.query(FinanceTransactionAttachment).count() == 1
    first = sorted(again.installments, key=lambda i: i.due_date)[0]
    pay(db, [first])
    data = entry(title="Luz do terreiro", amount=999, plan="one")
    fp.update_entry(db, 1, tx.id, data, **opts(data))
    assert (again.product_service, float(again.amount), len(again.installments)) == ("Luz do terreiro", 90, 2)
    with pytest.raises(ValueError, match="pagamento"):
        fp.delete_entry(db, 1, tx.id)
    fp.delete_entry(db, 1, tx.id, aware=True)
    assert db.query(FinanceTransactionInstallment).count() == 0 and balance(db) == 1000


def test_o_que_veio_de_outro_modulo_so_muda_na_origem(db):
    tx = create(db, when="paid")
    tx.source = "Patrimônio"
    db.add(EquipmentAsset(farm_id=1, name="Trator", category="Máquina", finance_transaction_id=tx.id))
    db.commit()
    data = entry()
    for action in (lambda: fp.delete_entry(db, 1, tx.id, aware=True), lambda: fp.update_entry(db, 1, tx.id, data, **opts(data)), lambda: fp.undo(db, 1, -tx.id)):
        with pytest.raises(ValueError, match="outro módulo"):
            action()
        db.rollback()
    t = state(db)["tx"][0]
    assert t["src"] == "Patrimônio" and "lost" not in t


def test_lancamento_sem_cadastro_de_origem_pode_ser_excluido(db):
    lost, entrada, venda = (create(db, when="card", card_id=1), create(db), create(db))
    for tx in (lost, entrada, venda):
        tx.source = "Patrimônio"
    # Entrada do financiamento e venda do bem têm dono: não são sobra.
    db.add(EquipmentAsset(farm_id=1, name="Trator", category="Máquina", down_payment_transaction_id=entrada.id, disposal_transaction_id=venda.id))
    db.commit()
    assert [t["id"] for t in state(db)["tx"] if t.get("lost")] == [lost.id]
    with pytest.raises(ValueError, match="outro módulo"):
        fp.delete_entry(db, 1, entrada.id)
    fp.delete_entry(db, 1, lost.id)
    assert {t["id"] for t in state(db)["tx"]} == {entrada.id, venda.id}


def test_grafias_antigas_de_categoria_continuam_valendo(db):
    assert fp.category_label("Amortizaçao de Empréstimos") == "Amortização de Empréstimos"
    tx = create(db, category="Comunicação (Telefone, Intenert)")
    assert tx.category == "Comunicação (Telefone, Internet)"


def test_lista_pronta_por_estado():
    assert [farm_uf(x) for x in ("MG", "Patrocínio, MG", "Franca - SP", "Sítio", "", None)] == ["MG", "MG", "SP", "", "", ""]
    luz = lambda place: [x[2] for x in ready_accounts(place) if x[1] == "Conta de luz"]  # noqa: E731
    assert luz("Patrocínio, MG") == ["Cemig", "Energisa"]
    assert luz("Sítio") == [""] and luz("Palmas, TO") == [""]
    cats = {fp.category_label(c) for k in ("receita", "despesa") for c in routes._finance_transaction_category_options(k)}
    assert all(x[3] in cats for x in ready_accounts("MG"))


# ---------------------------------------------------------------- pela tela


@pytest.fixture
def client(sessions):
    def db_dep():
        with sessions() as session:
            yield session

    app = FastAPI()
    app.add_middleware(SessionMiddleware, secret_key="test-payables")
    app.dependency_overrides[get_db] = db_dep
    app.mount("/static", StaticFiles(directory="app/static"), name="static")
    app.include_router(routes.router)

    @app.post("/test-session")
    def set_session(request: Request):
        request.session["user_email"] = "produtor@fazenda.test"
        return {"csrf": ensure_csrf_token(request)}

    with LocalTestClient(app, follow_redirects=False) as c:
        c.csrf = c.post("/test-session").json()["csrf"]
        yield c


URL = "/gestao-financeira/contas"


def send(client, path: str, **data):
    return client.post(URL + path, data={"csrf_token": client.csrf, "farm_id": "1", **data}, headers={"X-Requested-With": "fetch"})


def test_fluxo_completo_pela_tela(client, sessions):
    today = today_in_app_timezone().isoformat()
    page = client.get(URL)
    assert page.status_code == 200 and 'id="cp-data"' in page.text
    form = {"kind": "out", "title": "=Adubo", "amount": "15050", "category": "Fertilizantes", "when": "due", "date": today,
            "first": today, "plan": "one", "times": "2", "account_id": "1", "method": "PIX", "plot_id": "1"}
    saved = client.post(URL + "/lancamentos/salvar", data={"csrf_token": client.csrf, "farm_id": "1", **form},
                        files=[("attachments", ("nota.pdf", b"%PDF-1", "application/pdf"))]).json()
    assert saved["ok"], saved
    t = saved["state"]["tx"][0]
    assert t["rows"][0]["val"] == 150.5 and t["files"][0]["n"] == "nota.pdf"
    assert client.get(f"{URL}/lancamentos/anexos/{t['files'][0]['id']}").content == b"%PDF-1"
    row = str(t["rows"][0]["id"])
    bad = send(client, "/pagar", row_id=row, date=today, account_id="1", amount="150,50", expected="15050")
    assert bad.status_code == 422 and not bad.json()["ok"]
    paid = send(client, "/pagar", row_id=row, date=today, account_id="2", amount="15050", expected="15050").json()
    assert paid["ok"] and [a["bal"] for a in paid["state"]["accs"]] == [1000, 849.5]
    for model in ("out", "in", "paid", "lan", "cx", "acc", "fat", "car"):
        preview = client.get(f"{URL}/relatorio/previa?m={model}").json()
        assert preview["pages"] >= 1 and preview["thumb"]["title"]
        assert client.get(f"{URL}/relatorio.pdf?m={model}").content.startswith(b"%PDF")
        book = load_workbook(BytesIO(client.get(f"{URL}/relatorio.xlsx?m={model}").content))
        assert book.worksheets
        assert not any(str(c.value).startswith("=") for s in book for r in s.iter_rows() for c in r if c.value is not None)
    assert send(client, "/desfazer", row_id=row).json()["state"]["accs"][1]["bal"] == 1000
    assert send(client, f"/lancamentos/{t['id']}/excluir").json()["state"]["tx"] == []


def test_abrir_origem_leva_ao_cadastro_de_cada_modulo(client, sessions):
    with sessions() as db:
        ids = {}
        for source in ("Patrimônio", "Insumos", "Manutenção de Patrimônio", "Comercialização", "Operações Agrícolas", "Sobra"):
            tx = create(db, when="paid")
            tx.source = "Patrimônio" if source == "Sobra" else source
            ids[source] = tx.id
        asset = EquipmentAsset(farm_id=1, name="Semeadora", category="Máquina", subtype="adubadeira", finance_transaction_id=ids["Patrimônio"])
        catalog = InputCatalog(organization_id=1, name="Ureia", normalized_name="ureia", item_type="insumo_agricola", default_unit="kg")
        db.add_all([asset, catalog])
        db.flush()
        item = PurchasedInput(farm_id=1, input_id=catalog.id, name="Ureia", quantity_purchased=1, package_size=1, package_unit="kg", unit_price=1,
                              total_quantity=1, total_cost=1, purchase_date=T, finance_transaction_id=ids["Insumos"])
        fix = EquipmentMaintenance(asset_id=asset.id, finance_transaction_id=ids["Manutenção de Patrimônio"], maintenance_type="corretiva",
                                   maintenance_date=T, description="Troca")
        op = AgriculturalOperation(plot_id=1, operation_type="capina", operation_date=T, responsible_name="Zé", finance_transaction_id=ids["Operações Agrícolas"])
        sale = CoffeeCommercializationRecord(farm_id=1, sale_date=T, buyer_name="Coop", lot_label="L1", quantity_sold=1, unit_price=1, total_value=1,
                                             sale_unit="sc_60", equivalent_sacks=1, finance_transaction_id=ids["Comercialização"])
        db.add_all([item, fix, op, sale])
        db.commit()
        want = {"Patrimônio": f"/insumos/patrimonio?bem={asset.id}", "Insumos": f"&mov=c-{item.id}", "Manutenção de Patrimônio": f"manutencoes?id={fix.id}",
                "Comercialização": f"comercializacao?edit_id={sale.id}", "Operações Agrícolas": f"/operacoes?edit_id={op.id}",
                "Sobra": f"payables_transaction_id={ids['Sobra']}"}
    for source, part in want.items():
        answer = client.get(f"{URL}/lancamentos/{ids[source]}/origem")
        assert answer.status_code == 303 and answer.headers["location"].endswith(part), (source, answer.headers.get("location"))
        if source != "Comercialização":
            assert client.get(answer.headers["location"]).status_code == 200, source


def test_protecoes_da_tela(client):
    assert client.post(URL + "/desfazer", data={"csrf_token": "errado", "farm_id": "1"}).status_code == 403
    other = client.post(URL + "/desfazer", data={"csrf_token": client.csrf, "farm_id": "2", "row_id": "1"})
    assert other.status_code == 422 and "fazenda ativa mudou" in other.json()["error"]
    blocked = send(client, "/bancos/1/excluir").json()
    assert "lançamentos ou cartão" in blocked["error"]
    assert send(client, "/bancos/2/excluir").json()["ok"]
    cash = send(client, "/bancos/salvar", name="Caixa da sede", bank="000", amount="-5000", date="2026-01-01", default="1").json()
    assert [(a["bank"], a["ini"], a["def"]) for a in cash["state"]["accs"]][-1] == ("000", -50.0, True)
    assert sum(a["def"] for a in cash["state"]["accs"]) == 1
    card = send(client, "/cartoes/salvar", name="Diesel", issuer="Nubank", brand="", limit="0", close="31", due="5", active="1").json()
    new = card["state"]["cards"][-1]["id"]
    assert send(client, "/cadastros/ajustar", list="cards", id=str(new), action="up").json()["state"]["cards"][0]["id"] == new
    assert "principal" in send(client, "/cadastros/ajustar", list="cards", id="1", action="off").json()["error"]
    assert send(client, f"/cartoes/{new}/excluir").json()["ok"]


def test_atalhos_de_outras_telas(client):
    for query in ("?finance_tab=receivables&receivables_status=overdue", "?finance_tab=transactions&transaction_edit_id=9", "?transaction_launch=1"):
        assert client.get(URL + query).status_code == 200
    assert '"st": "late"' in client.get(URL + "?finance_tab=payables&payables_status=overdue").text
