import json
from datetime import datetime, timedelta, timezone
from io import BytesIO

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.db.base import Base
from app.models.nfe_draft import (
    NfeClientFiscalConfig,
    NfeDraft,
    NfeDraftDetails,
    NfeDraftTechnicalData,
    NfeFiscalOperation,
    NfeIssuerProfile,
    NfeTaxProfile,
)
from app.services import nfe_fiscal_setup as setup
from app.services import nfe_notes as notes
from tests.test_nfe_xml_builder import _sample_inputs

ORG, FARM, USER = 1, 10, 5


def _db():
    engine = create_engine('sqlite://')
    Base.metadata.create_all(engine)
    return Session(engine)


def _seed(db, *, env='teste_ficticio'):
    from app.core.timezone import today_in_app_timezone
    snapshot, issuer, details, technical, _ident, _extra = _sample_inputs(cst='40')
    technical = {**technical, 'emission_date': today_in_app_timezone().isoformat()}
    snapshot = {**snapshot, 'origem_ids': [1, 2], 'payment_method': 'PIX', 'freight_value': '0'}
    db.add(NfeIssuerProfile(id='i' * 32, organization_id=ORG, farm_id=FARM, **vars(issuer)))
    db.add(NfeClientFiscalConfig(id='c' * 32, organization_id=ORG, farm_id=FARM, person_type='pf', document=issuer.cpf,
                                 state_registration='123456', crt='3', state='BA', environment=env, default_series=920,
                                 next_number=1, updated_by=USER))
    draft = NfeDraft(id='d' * 32, organization_id=ORG, farm_id=FARM, sale_code='V-0001', created_by=USER,
                     snapshot_json=json.dumps(snapshot))
    db.add(draft)
    db.add(NfeDraftDetails(draft_id=draft.id, organization_id=ORG, farm_id=FARM, updated_by=USER, data_json=json.dumps(details)))
    db.add(NfeDraftTechnicalData(draft_id=draft.id, organization_id=ORG, farm_id=FARM, updated_by=USER,
                                 data_json=json.dumps(technical)))
    db.commit()
    return draft


def test_operation_activation_requires_user_responsibility_and_versions():
    db = _db()
    op = setup.save_operation(db, organization_id=ORG, farm_id=FARM, user_id=USER,
                              data={'name': 'Venda de produção', 'nature': 'Venda de produção do estabelecimento',
                                    'cfop_in': '5.101', 'cfop_out': '6101', 'funrural': 'retido_comprador'})
    assert op.status == 'rascunho' and op.cfop_in == '5101'
    with pytest.raises(ValueError, match='confirmação'):
        setup.activate_operation(db, organization_id=ORG, farm_id=FARM, user_id=USER, operation_id=op.id, accepted=False)
    with pytest.raises(ValueError, match='situação do ICMS'):
        setup.activate_operation(db, organization_id=ORG, farm_id=FARM, user_id=USER, operation_id=op.id, accepted=True)
    op = setup.save_operation(db, organization_id=ORG, farm_id=FARM, user_id=USER, operation_id=op.id,
                              data={'name': 'Venda de produção', 'nature': 'Venda de produção do estabelecimento',
                                    'cfop_in': '5101', 'cfop_out': '6101', 'icms_cst': '41'})
    setup.activate_operation(db, organization_id=ORG, farm_id=FARM, user_id=USER, operation_id=op.id, accepted=True)
    assert op.status == 'ativa' and op.activated_by == USER and op.activated_at is not None

    # Editar uma ativa cria a versão 2 em rascunho; a v1 continua valendo até ativar a v2.
    v2 = setup.save_operation(db, organization_id=ORG, farm_id=FARM, user_id=USER, operation_id=op.id,
                              data={'name': 'Venda de produção', 'nature': 'Venda de produção do estabelecimento',
                                    'cfop_in': '5101', 'icms_cst': '90'})
    assert v2.id != op.id and v2.version == 2 and v2.status == 'rascunho' and op.icms_cst == '41'
    setup.activate_operation(db, organization_id=ORG, farm_id=FARM, user_id=USER, operation_id=v2.id, accepted=True)
    db.refresh(op)
    assert op.status == 'substituida' and len(setup.active_operations(db, organization_id=ORG, farm_id=FARM)) == 1
    assert setup.choose_cfop(op, buyer_state='SP', issuer_state='BA') == '6101'
    with pytest.raises(ValueError, match='começa com 5'):
        setup.clean_operation_input({'name': 'X', 'cfop_in': '6101'})
    # Isolamento: outra fazenda não enxerga a operação.
    assert setup.active_operations(db, organization_id=ORG, farm_id=FARM + 1) == []
    db.close()


def test_products_link_lot_stages_once_and_suggest_by_stage():
    db = _db()
    a = setup.create_product_from_template(db, organization_id=ORG, farm_id=FARM, user_id=USER, key='arabica')
    c = setup.create_product_from_template(db, organization_id=ORG, farm_id=FARM, user_id=USER, key='coco')
    assert a.is_default and not c.is_default and setup.product_is_complete(a) and not setup.product_is_complete(c)
    assert setup.suggest_product(db, organization_id=ORG, farm_id=FARM, lot_stage='tulha').id == c.id
    assert setup.suggest_product(db, organization_id=ORG, farm_id=FARM, lot_stage='outro').id == a.id
    with pytest.raises(ValueError, match='já está ligado'):
        setup.save_product(db, organization_id=ORG, farm_id=FARM, user_id=USER, product_id=c.id,
                           data={'name': 'Café em coco', 'ncm': '', 'lot_stages': ['beneficiado']})
    with pytest.raises(ValueError, match='8 dígitos'):
        setup.clean_product_input({'name': 'X', 'ncm': '0901'})
    db.close()


def test_apply_setup_converts_taxable_unit_and_fills_info():
    db = _db()
    draft = _seed(db)
    product = setup.create_product_from_template(db, organization_id=ORG, farm_id=FARM, user_id=USER, key='arabica')
    op = setup.save_operation(db, organization_id=ORG, farm_id=FARM, user_id=USER,
                              data={'name': 'Venda', 'nature': 'Venda de produção do estabelecimento', 'cfop_in': '5101',
                                    'icms_cst': '41', 'info': 'ICMS diferido.', 'funrural': 'retido_comprador'})
    setup.activate_operation(db, organization_id=ORG, farm_id=FARM, user_id=USER, operation_id=op.id, accepted=True)
    setup.apply_setup_to_draft(db, draft=draft, product=product, operation=op, buyer=None, issuer_state='BA', user_id=USER)
    tech = json.loads(db.query(NfeDraftTechnicalData).filter_by(draft_id=draft.id).first().data_json)
    item = tech['items'][0]
    assert item['commercial_unit'] == 'SC' and item['tax_unit'] == 'KG'
    assert item['tax_quantity'] == '60.0000' and item['icms_cst'] == '41'
    details = json.loads(db.query(NfeDraftDetails).filter_by(draft_id=draft.id).first().data_json)
    assert details['operation_cfop'] == '5101' and details['product_ncm'] == '09011110'
    sources = setup.draft_sources(db, draft=draft)
    assert sources['operation'].id == op.id and sources['product'].id == product.id
    from app.models.nfe_draft import NfeDraftExtraData
    extra = json.loads(db.query(NfeDraftExtraData).filter_by(draft_id=draft.id).first().data_json)
    assert 'ICMS diferido.' in extra['additional_info'] and 'Funrural' in extra['additional_info']
    db.close()


def test_emission_cancellation_and_status_flow_in_test_environment():
    db = _db()
    draft = _seed(db)
    note = notes.load_note(db, draft, issuer=db.query(NfeIssuerProfile).first())
    assert note['status'] == 'rascunho' and note['can_delete'] and note['title'] == 'Rascunho'

    notes.confirm_emission(db, draft=draft, user_id=USER)
    note = notes.load_note(db, draft, issuer=db.query(NfeIssuerProfile).first())
    assert note['status'] == 'autorizada' and note['number'] == '000001' and len(note['access_key']) == 44
    assert note['can_cancel'] and not note['can_delete']
    with pytest.raises(ValueError, match='já foi enviada'):
        notes.confirm_emission(db, draft=draft, user_id=USER)
    with pytest.raises(ValueError, match='15 a 255'):
        notes.cancel_note(db, draft=draft, user_id=USER, reason='curto')
    late = datetime.now(timezone.utc) + timedelta(hours=25)
    with pytest.raises(ValueError, match='24 horas'):
        notes.cancel_note(db, draft=draft, user_id=USER, reason='Quantidade informada errada', now=late)
    notes.cancel_note(db, draft=draft, user_id=USER, reason='Quantidade informada errada')
    note = notes.load_note(db, draft, issuer=db.query(NfeIssuerProfile).first())
    assert note['status'] == 'cancelada' and note['cancel_reason'] == 'Quantidade informada errada'
    titles = [h['title'] for h in notes.history(db, draft=draft)]
    assert titles[0] == 'Nota cancelada' and 'Enviada e autorizada (teste)' in titles
    summary = notes.summarize([note], month_prefix=note['emission_day'][:7])  # mês da própria nota (emitida agora)
    assert summary['cancelled_month'] == 1
    db.close()


def test_emission_is_blocked_outside_test_environment_and_pending_drafts():
    db = _db()
    draft = _seed(db, env='homologacao')
    with pytest.raises(ValueError, match='ambiente de teste'):
        notes.confirm_emission(db, draft=draft, user_id=USER)
    db2 = _db()
    d2 = _seed(db2)
    row = db2.query(NfeDraftDetails).first()
    row.data_json = json.dumps({**json.loads(row.data_json), 'product_ncm': ''})
    db2.commit()
    assert notes.load_note(db2, d2, issuer=db2.query(NfeIssuerProfile).first())['status'] == 'pendente'
    with pytest.raises(ValueError, match='pendências'):
        notes.confirm_emission(db2, draft=d2, user_id=USER)
    notes.delete_draft(db2, draft=d2)
    assert db2.query(NfeDraft).count() == 0
    db.close(); db2.close()


def test_logo_accepts_only_real_images_and_reencodes_png():
    from PIL import Image
    db = _db()
    with pytest.raises(ValueError, match='PNG ou JPG'):
        setup.save_logo(db, organization_id=ORG, farm_id=FARM, user_id=USER, raw=b'GIF89a....')
    with pytest.raises(ValueError, match='Não foi possível ler'):
        setup.save_logo(db, organization_id=ORG, farm_id=FARM, user_id=USER, raw=b'\x89PNG\r\n\x1a\nlixo')
    buf = BytesIO()
    Image.new('RGB', (1200, 400), (68, 106, 54)).save(buf, format='JPEG')
    logo = setup.save_logo(db, organization_id=ORG, farm_id=FARM, user_id=USER, raw=buf.getvalue())
    assert logo.data.startswith(b'\x89PNG') and logo.content_type == 'image/png'
    assert setup.get_logo(db, organization_id=ORG, farm_id=FARM + 1) is None
    db.close()


def test_legacy_profiles_convert_once_into_product_and_draft_operation():
    db = _db()
    db.add(NfeTaxProfile(id='p' * 32, organization_id=ORG, name='Café · BA', status='aprovado_teste', created_by=USER,
                         rules_json=json.dumps({'product_description': 'Café arábica', 'product_ncm': '09011110',
                                                'operation_nature': 'Venda de produção', 'operation_cfop': '5101',
                                                'icms_cst': '41', 'unit': 'SC'})))
    db.commit()
    assert setup.convert_legacy_profiles(db, organization_id=ORG, farm_id=FARM, user_id=USER) == 1
    assert setup.convert_legacy_profiles(db, organization_id=ORG, farm_id=FARM, user_id=USER) == 0
    op = db.query(NfeFiscalOperation).first()
    assert op.status == 'rascunho' and op.cfop_in == '5101' and op.icms_cst == '41'
    db.close()


# ---------------------------------------------------------------- rotas e telas

def _routes_env(monkeypatch):
    from app.web import routes
    from tests.test_stock_assistant import _route_env
    _, db, user, scope, *_ = _route_env(monkeypatch, [])
    monkeypatch.setattr(routes, 'validate_csrf', lambda *args: None)
    monkeypatch.setattr(routes, '_launch_scope_or_redirect', lambda *args, **kw: (scope, None))
    flashes = []
    monkeypatch.setattr(routes, '_flash', lambda request, kind, msg: flashes.append((kind, msg)))
    from app.core.timezone import today_in_app_timezone
    farm_id = scope['active_farm_id']
    snapshot, issuer, details, technical, _i, _e = _sample_inputs(cst='40')
    technical = {**technical, 'emission_date': today_in_app_timezone().isoformat()}
    snapshot = {**snapshot, 'origem_ids': [1, 2], 'payment_method': 'PIX', 'freight_value': '0'}
    db.add(NfeIssuerProfile(id='i' * 32, organization_id=user.organization_id, farm_id=farm_id, **vars(issuer)))
    db.add(NfeClientFiscalConfig(id='c' * 32, organization_id=user.organization_id, farm_id=farm_id, person_type='pf',
                                 document=issuer.cpf, crt='3', state='BA', environment='teste_ficticio', default_series=920,
                                 next_number=1, updated_by=user.id))
    draft = NfeDraft(id='r' * 32, organization_id=user.organization_id, farm_id=farm_id, sale_code='V-0001',
                     created_by=user.id, snapshot_json=json.dumps(snapshot))
    db.add(draft)
    db.add(NfeDraftDetails(draft_id=draft.id, organization_id=user.organization_id, farm_id=farm_id, updated_by=user.id,
                           data_json=json.dumps(details)))
    db.add(NfeDraftTechnicalData(draft_id=draft.id, organization_id=user.organization_id, farm_id=farm_id,
                                 updated_by=user.id, data_json=json.dumps(technical)))
    db.commit()
    return routes, db, user, scope, draft, flashes


def _render(name, **ctx):
    from jinja2 import ChoiceLoader, DictLoader
    from app.web import routes
    env = routes.templates.env.overlay(loader=ChoiceLoader([
        DictLoader({'base.html': '{% block content %}{% endblock %}'}), routes.templates.env.loader]))
    return env.get_template(name).render(csrf_token='x', can_write_page=True, **ctx)


def test_routes_emit_cancel_and_isolate_other_organizations(monkeypatch):
    from types import SimpleNamespace
    from fastapi import HTTPException
    routes, db, user, scope, draft, flashes = _routes_env(monkeypatch)
    req = SimpleNamespace(query_params={})

    resp = routes.fiscal_confirm_emission_action(draft.id, req, 'x', '', db, user)
    assert resp.status_code == 303 and 'etapa=conferir' in resp.headers['location'] and flashes[-1][0] == 'error'
    resp = routes.fiscal_confirm_emission_action(draft.id, req, 'x', '1', db, user)
    assert resp.status_code == 303 and resp.headers['location'].endswith('?etapa=enviada')
    assert notes.load_note(db, draft, issuer=db.query(NfeIssuerProfile).first())['status'] == 'autorizada'

    xml = routes.fiscal_note_xml(draft.id, req, db, user)
    assert xml.body.startswith(b'<') and b'nfeProc' in xml.body
    pdf = routes.fiscal_note_danfe(draft.id, req, db, user)
    assert pdf.body.startswith(b'%PDF-')

    resp = routes.fiscal_note_cancel(draft.id, req, 'x', 'curto', db, user)
    assert 'cancelar=1' in resp.headers['location'] and '15 a 255' in flashes[-1][1]
    routes.fiscal_note_cancel(draft.id, req, 'x', 'Quantidade informada errada', db, user)
    assert notes.load_note(db, draft, issuer=db.query(NfeIssuerProfile).first())['status'] == 'cancelada'
    cancel_xml = routes.fiscal_note_xml(draft.id, SimpleNamespace(query_params={'tipo': 'cancelamento'}), db, user)
    assert b'110111' in cancel_xml.body

    other = NfeDraft(id='z' * 32, organization_id=user.organization_id + 99, farm_id=scope['active_farm_id'],
                     sale_code='V-9', created_by=user.id, snapshot_json='{"itens": []}')
    db.add(other)
    db.commit()
    for call in (lambda: routes.fiscal_note_xml(other.id, req, db, user),
                 lambda: routes.fiscal_note_cancel(other.id, req, 'x', 'Motivo bem explicado aqui', db, user),
                 lambda: routes.fiscal_note_delete(other.id, req, 'x', db, user)):
        with pytest.raises(HTTPException) as exc:
            call()
        assert exc.value.status_code == 404
    db.close()


def test_list_detail_emission_and_config_templates_render(monkeypatch):
    routes, db, user, scope, draft, flashes = _routes_env(monkeypatch)
    notes.confirm_emission(db, draft=draft, user_id=user.id)
    issuer = db.query(NfeIssuerProfile).first()
    loaded = notes.load_note(db, draft, issuer=issuer)
    public = routes._nf_public(loaded)
    assert public['actions']['primary']['label'] == 'Baixar DANFE (PDF)'
    assert any(t.get('soon') for t in public['actions']['tiles'])
    summary = notes.summarize([loaded], month_prefix='2026-11')
    html = _render('notas_fiscais.html', notes=[loaded], notes_public=[public], summary=summary, month_name='novembro',
                   farm=SimpleFarm(), season_label='2026/27', env_test=True, buyers=['DESTINATARIO'], setup_ready=False,
                   today_iso='2026-11-22')
    assert 'Notas Fiscais' in html and 'data-nx-kpi="pendente,rejeitada"' in html and 'Falta configurar' in html
    assert 'class="dt-check"' in html and '000001' in html

    detail = _render('nota_fiscal.html', note=loaded, pub=public, issuer=issuer, buyer=None,
                     events=notes.history(db, draft=draft), sources={'operation': None, 'product': None},
                     open_cancel=True, freight_labels={'9': 'Sem transporte'})
    assert 'Cancelar a NF-e 000001?' in detail and 'data-nx-autoopen' in detail and 'Enviada e autorizada (teste)' in detail

    cfg_html = _render('nfe_farm_config.html', issuer=issuer, cfg=None, readiness={'config': None}, certificates=[],
                       master_key_configured=True, can_manage_cert=True, allowed_environments=[], allowed_credential_statuses=[],
                       allowed_crts=[], section='oper', item='novo', product_views=[], operations=[],
                       setup_steps=[{'key': 'emit', 'title': 'Emitente', 'ok': True, 'text': 'ok'}], finalities=setup.FINALITIES,
                       funrural_options=setup.FUNRURAL_OPTIONS, units=setup.UNITS, origins=setup.ORIGINS,
                       operation_missing=setup.operation_missing, operation_templates=setup.OPERATION_TEMPLATES)
    assert 'a responsabilidade pelas informações fiscais é minha' in cfg_html
    assert 'Contador responsável' not in cfg_html and 'data-nx-gated="activate"' in cfg_html
    db.close()


class SimpleFarm:
    name = 'Fazenda Bela Vista'


def test_config_routes_create_activate_and_apply_to_draft(monkeypatch):
    import asyncio
    from types import SimpleNamespace
    routes, db, user, scope, draft, flashes = _routes_env(monkeypatch)

    class Form(dict):
        def getlist(self, key):
            v = self.get(key)
            return v if isinstance(v, list) else ([v] if v else [])

    def req(data):
        class R:
            query_params = {}
            async def form(self):
                return Form(data)
        return R()

    asyncio.run(routes.nfe_config_product_save(req({'csrf_token': 'x', 'template': 'arabica'}), db, user))
    resp = asyncio.run(routes.nfe_config_operation_save(req({'csrf_token': 'x', 'template': 'venda'}), db, user))
    op = db.query(NfeFiscalOperation).first()
    assert 'secao=oper' in resp.headers['location'] and op.status == 'rascunho'
    asyncio.run(routes.nfe_config_operation_save(req({'csrf_token': 'x', 'operation_id': op.id, 'name': op.name,
                                                     'nature': op.nature, 'cfop_in': '5101', 'icms_cst': '41',
                                                     'activate': '1'}), db, user))
    db.refresh(op)
    assert op.status == 'rascunho' and 'confirmação' in flashes[-1][1]
    asyncio.run(routes.nfe_config_operation_save(req({'csrf_token': 'x', 'operation_id': op.id, 'name': op.name,
                                                     'nature': op.nature, 'cfop_in': '5101', 'icms_cst': '41',
                                                     'activate': '1', 'accept': '1'}), db, user))
    db.refresh(op)
    assert op.status == 'ativa' and op.activated_by == user.id
    from app.models.nfe_draft import NfeFiscalProduct
    product = db.query(NfeFiscalProduct).first()
    resp = routes.fiscal_draft_pick_product(draft.id, SimpleNamespace(query_params={}), 'x', product.id, '', db, user)
    assert resp.status_code == 303
    sources = setup.draft_sources(db, draft=draft)
    assert sources['operation'].id == op.id and sources['product'].id == product.id
    db.close()


def test_operation_rates_calculate_item_taxes_and_new_version_resyncs_draft():
    db = _db()
    draft = _seed(db)
    product = setup.create_product_from_template(db, organization_id=ORG, farm_id=FARM, user_id=USER, key='arabica')
    with pytest.raises(ValueError, match='alíquota de CBS'):
        setup.clean_operation_input({'name': 'X', 'cbs_rate': '150'})
    op = setup.save_operation(db, organization_id=ORG, farm_id=FARM, user_id=USER,
                              data={'name': 'Venda', 'nature': 'Venda de produção', 'cfop_in': '5101', 'icms_cst': '00',
                                    'icms_rate': '18', 'ibs_cbs_cst': '000', 'ibs_cbs_class': '000001',
                                    'cbs_rate': '0,9', 'ibs_uf_rate': '0,1'})
    assert op.cbs_rate == '0.9' and op.icms_rate == '18'
    setup.activate_operation(db, organization_id=ORG, farm_id=FARM, user_id=USER, operation_id=op.id, accepted=True)
    setup.apply_setup_to_draft(db, draft=draft, product=product, operation=op, buyer=None, issuer_state='BA', user_id=USER)
    snapshot = json.loads(draft.snapshot_json)
    gross = sum(float(i['valor_bruto']) for i in snapshot['itens'][:1])
    item = json.loads(db.query(NfeDraftTechnicalData).filter_by(draft_id=draft.id).first().data_json)['items'][0]
    assert item['icms_rate'] == '18' and float(item['icms_value']) == round(gross * 0.18, 2)
    assert float(item['cbs_value']) == round(gross * 0.009, 2) and item['ibs_municipal_rate'] == '0'

    # ICMS fora da situação 00 não guarda alíquota; nova versão ativa vale para o rascunho ao ressincronizar.
    v2 = setup.save_operation(db, organization_id=ORG, farm_id=FARM, user_id=USER, operation_id=op.id,
                              data={'name': 'Venda', 'nature': 'Venda de produção', 'cfop_in': '5101', 'icms_cst': '41',
                                    'icms_rate': '18'})
    assert v2.icms_rate == ''
    setup.activate_operation(db, organization_id=ORG, farm_id=FARM, user_id=USER, operation_id=v2.id, accepted=True)
    assert setup.resync_draft(db, draft=draft, buyer=None, issuer_state='BA', user_id=USER)
    item = json.loads(db.query(NfeDraftTechnicalData).filter_by(draft_id=draft.id).first().data_json)['items'][0]
    assert item['icms_cst'] == '41' and item['icms_value'] == '' and item['cbs_value'] == ''
    assert setup.draft_sources(db, draft=draft)['operation'].id == v2.id
    with pytest.raises(ValueError, match='situação do ICMS da lista'):
        setup.clean_operation_input({'name': 'X', 'icms_cst': '51'})
    db.close()


def test_complete_product_and_always_use_for_lot_stage():
    db = _db()
    coco = setup.create_product_from_template(db, organization_id=ORG, farm_id=FARM, user_id=USER, key='coco')
    arabica = setup.create_product_from_template(db, organization_id=ORG, farm_id=FARM, user_id=USER, key='arabica')
    with pytest.raises(ValueError, match='8 dígitos'):
        setup.complete_product(db, product=coco, data={'ncm': '0901'})
    setup.complete_product(db, product=coco, data={'ncm': '0901.11.10'})
    assert coco.ncm == '09011110' and setup.product_is_complete(coco)
    setup.link_product_to_stage(db, product=arabica, stage='tulha')
    assert 'tulha' in json.loads(arabica.lot_stages_json) and 'tulha' not in json.loads(coco.lot_stages_json)
    assert setup.suggest_product(db, organization_id=ORG, farm_id=FARM, lot_stage='tulha').id == arabica.id
    db.close()


def test_save_route_keeps_fiscal_data_from_setup(monkeypatch):
    import asyncio
    from types import SimpleNamespace
    routes, db, user, scope, draft, flashes = _routes_env(monkeypatch)
    product = setup.create_product_from_template(db, organization_id=user.organization_id, farm_id=scope['active_farm_id'],
                                                 user_id=user.id, key='arabica')
    op = setup.save_operation(db, organization_id=user.organization_id, farm_id=scope['active_farm_id'], user_id=user.id,
                              data={'name': 'Venda', 'nature': 'Venda de produção', 'cfop_in': '5101', 'icms_cst': '41'})
    setup.activate_operation(db, organization_id=user.organization_id, farm_id=scope['active_farm_id'], user_id=user.id,
                             operation_id=op.id, accepted=True)
    setup.apply_setup_to_draft(db, draft=draft, product=product, operation=op, buyer=None, issuer_state='BA', user_id=user.id)

    from app.core.timezone import today_in_app_timezone
    today_iso = today_in_app_timezone().isoformat()

    class R:
        query_params = {}
        async def form(self):
            return {'csrf_token': 'x', 'recipient_name': 'Comprador', 'freight_mode': '9', 'emission_date': today_iso,
                    'product_ncm': '11111111', 'item_1_icms_cst': '00'}
    resp = asyncio.run(routes.fiscal_draft_save_all(draft.id, R(), db, user))
    assert resp.status_code == 303
    details = json.loads(db.query(NfeDraftDetails).filter_by(draft_id=draft.id).first().data_json)
    item = json.loads(db.query(NfeDraftTechnicalData).filter_by(draft_id=draft.id).first().data_json)['items'][0]
    assert details['product_ncm'] == '09011110' and details['recipient_name'] == 'Comprador'
    assert item['icms_cst'] == '41'
    db.close()


def test_emit_form_maps_freight_cards_species_and_municipality():
    from types import SimpleNamespace
    from app.web import routes
    data = {'freight_kind': 'transp', 'freight_payer': '0', 'carrier_name': 'Transportes X', 'vehicle_plate': 'ABC1D23',
            'volume_species': '__outra', 'volume_species_other': 'Tambores', 'recipient_city': 'Cidade Inexistente',
            'recipient_state': 'BA', 'recipient_municipality_code': ''}
    routes._nf_map_form(data, {'recipient_city': 'Cidade Inexistente', 'recipient_municipality_code': '2900000'})
    assert data['freight_mode'] == '0' and data['carrier_name'] == 'Transportes X' and data['volume_species'] == 'Tambores'
    assert data['recipient_municipality_code'] == '2900000'
    data = {'freight_kind': 'sem', 'carrier_name': 'X', 'vehicle_plate': 'ABC1D23', 'vehicle_uf': 'BA'}
    routes._nf_map_form(data, {})
    assert data['freight_mode'] == '9' and not data['carrier_name'] and not data['vehicle_plate']
    data = {'freight_kind': 'busca', 'carrier_name': 'X'}
    routes._nf_map_form(data, {})
    assert data['freight_mode'] == '4' and data['carrier_name'] == ''

    product = SimpleNamespace(commercial_unit='SC', kg_per_unit='60')
    snapshot = {'itens': [{'quantidade_sacas': '80'}, {'quantidade_sacas': '40'}]}
    cargo = routes._nf_cargo_defaults(snapshot, {}, product)
    assert cargo['volume_quantity'] == '120' and cargo['volume_species'] == 'Sacas'
    assert cargo['net_weight_kg'] == '7200.000' and cargo['gross_weight_kg'] == '7260.000'


def test_emit_template_shows_buyer_card_modal_and_freight_cards():
    snapshot = {'venda': 'V-1', 'comprador': 'Ana', 'data_venda': '2026-11-20', 'valor_bruto': '100',
                'itens': [{'lote': 'L1', 'quantidade_sacas': '2', 'valor_bruto': '100'}]}
    html = _render('nfe_draft.html', draft=type('D', (), {'id': 'x'})(), issuer=None,
                   details={'recipient_name': 'Ana Souza', 'recipient_cpf': '52998224725', 'recipient_city': 'Lugar Nenhum'},
                   technical={'freight_mode': '1'}, technical_items={}, snapshot=snapshot, extra_data={},
                   cargo_defaults={'volume_quantity': '2', 'volume_species': 'Sacas', 'net_weight_kg': '120.000', 'gross_weight_kg': '121.000'})
    assert 'Dados do comprador' in html and 'Completar dados' in html and 'CPF 529.982.247-25' in html
    assert 'name="recipient_municipality_code" maxlength="7"' in html  # município fora da lista: pede o código
    assert 'value="transp" checked' in html and 'Quem paga o frete?' in html
    assert 'value="120"' in html and 'Restaurar valores calculados' in html
    assert 'Tributos calculados pela operação' not in html


def test_history_groups_repeated_saves_and_keeps_milestones_apart():
    from datetime import datetime, timedelta, timezone
    from app.models.nfe_draft import NfeDraftEvent
    from app.services.nfe_snapshots import record_draft_event
    db = _db()
    draft = _seed(db)
    db.query(NfeDraftEvent).delete()
    base = datetime(2026, 11, 22, 16, 0, tzinfo=timezone.utc)
    plan = [('rascunho_criado', 'Rascunho criado.'), ('detalhes_salvos', 'Produto fiscal “A” aplicado.'),
            ('detalhes_salvos', 'Operação fiscal “B” (v1) aplicada.'), ('complementos_salvos', 'Rascunho salvo na tela de emissão.'),
            ('complementos_salvos', 'Rascunho salvo na tela de emissão.'), ('snapshot_congelado', 'Congelado.'),
            ('complementos_salvos', 'Rascunho salvo na tela de emissão.')]
    for kind, summary in plan:
        record_draft_event(db, draft_id=draft.id, organization_id=ORG, farm_id=FARM, event_type=kind,
                           summary=summary, user_id=USER, commit=True)
    for minute, row in enumerate(db.query(NfeDraftEvent).filter_by(draft_id=draft.id).all()):  # ordem de inserção
        row.created_at = base + timedelta(minutes=minute)
    db.commit()
    items = notes.history(db, draft=draft)
    assert [i['title'] for i in items] == ['Transporte e pagamento salvos', 'Conferida e confirmada', 'Rascunho editado',
                                           'Dados fiscais aplicados', 'Rascunho criado']
    edit = items[2]
    assert edit['count'] == 2 and len(edit['items']) == 2 and edit['first'] == '13:03'
    assert items[3]['count'] == 2 and 'Produto fiscal “A”' in items[3]['text'] and 'Operação fiscal “B”' in items[3]['text']
    db.close()


def test_authorized_note_invoices_sale_and_cancel_returns_it(monkeypatch):
    from app.services.coffee_sales import group_sales, sale_records
    routes, db, user, scope, draft, flashes = _routes_env(monkeypatch)
    from datetime import date
    from app.models.coffee_commercialization import CoffeeCommercializationRecord
    db.add(CoffeeCommercializationRecord(farm_id=draft.farm_id, sale_code=draft.sale_code, sale_date=date(2026, 11, 20),
                                         buyer_name='Comprador', lot_label='L1', quantity_sold=2, equivalent_sacks=2,
                                         unit_price=100, total_value=200, status='negociado'))
    db.commit()
    notes.confirm_emission(db, draft=draft, user_id=user.id)
    records = sale_records(db, draft.farm_id, draft.sale_code)
    assert records and all(r.status == 'faturado' for r in records)
    group = group_sales(records)[0]
    assert group['status_label'] == 'Faturada' and group['step'] == 0  # ainda falta entregar
    notes.cancel_note(db, draft=draft, user_id=user.id, reason='Quantidade informada errada')
    assert all(r.status == 'negociado' for r in sale_records(db, draft.farm_id, draft.sale_code))
    db.close()


def test_note_buyer_modal_can_update_buyer_register_and_production_lists_nf_pending(monkeypatch):
    import asyncio
    from datetime import date
    from app.models.coffee_buyer import CoffeeBuyer
    from app.models.coffee_commercialization import CoffeeCommercializationRecord
    from app.services.coffee_sales import group_sales, sale_records
    routes, db, user, scope, draft, flashes = _routes_env(monkeypatch)
    buyer = CoffeeBuyer(organization_id=user.organization_id, person_type='pf', name='Ana', document='52998224725')
    db.add(buyer)
    db.commit()
    snap = json.loads(draft.snapshot_json)
    snap['comprador_id'] = buyer.id
    draft.snapshot_json = json.dumps(snap)
    db.commit()

    class R:
        query_params = {}
        async def form(self):
            return {'csrf_token': 'x', 'recipient_name': 'Ana Souza', 'recipient_cpf': '52998224725', 'recipient_postal_code': '45020560',
                    'recipient_street': 'Rua Lourival Cairo', 'recipient_number': '80', 'recipient_district': 'Recreio',
                    'recipient_city': 'Vitória da Conquista', 'recipient_state': 'BA', 'save_to_buyer': '1', 'next': ''}
    asyncio.run(routes.fiscal_draft_save_all(draft.id, R(), db, user))
    db.refresh(buyer)
    assert buyer.street == 'Rua Lourival Cairo' and buyer.district == 'Recreio' and buyer.postal_code == '45020560'
    assert 'cadastro de Ana Souza' in flashes[-1][1]

    # Venda entregue sem nota aparece no "Precisa de atenção"
    db.add(CoffeeCommercializationRecord(farm_id=scope['active_farm_id'], sale_code='V-9', sale_date=date(2026, 11, 20),
                                         buyer_name='Ana', lot_label='L1', quantity_sold=2, equivalent_sacks=2,
                                         unit_price=100, total_value=200, status='entregue'))
    db.commit()
    groups = group_sales(sale_records(db, scope['active_farm_id'], 'V-9'))
    items = routes._nf_attention(db, user, scope['active_farm_id'], groups)
    assert items and items[0]['title'] == '1 venda entregue sem nota' and 'V-9' in items[0]['detail']
    db.close()


def test_emission_date_is_always_current_date_on_setup_and_emission():
    from app.core.timezone import today_in_app_timezone
    today = today_in_app_timezone()
    past_iso = (today - timedelta(days=5)).isoformat()

    db = _db()
    draft = _seed(db)
    # Mesmo que a venda e o rascunho tenham data antiga, ao emitir a data gravada é sempre a de hoje
    snap = json.loads(draft.snapshot_json)
    snap['data_venda'] = past_iso
    draft.snapshot_json = json.dumps(snap)
    tech_row = db.query(NfeDraftTechnicalData).filter_by(draft_id=draft.id).first()
    tech_data = json.loads(tech_row.data_json)
    tech_data['emission_date'] = past_iso
    tech_row.data_json = json.dumps(tech_data)
    db.commit()

    # Ao aplicar setup fiscal em rascunho com data antiga, atualiza automaticamente para hoje
    product = setup.create_product_from_template(db, organization_id=ORG, farm_id=FARM, user_id=USER, key='arabica')
    op = setup.save_operation(db, organization_id=ORG, farm_id=FARM, user_id=USER,
                              data={'name': 'Venda', 'nature': 'Venda de produção', 'cfop_in': '5101', 'icms_cst': '41'})
    setup.activate_operation(db, organization_id=ORG, farm_id=FARM, user_id=USER, operation_id=op.id, accepted=True)
    setup.apply_setup_to_draft(db, draft=draft, product=product, operation=op, buyer=None, issuer_state='BA', user_id=USER)
    updated_tech = json.loads(db.query(NfeDraftTechnicalData).filter_by(draft_id=draft.id).first().data_json)
    assert updated_tech['emission_date'] == today.isoformat()

    # Mesmo se o rascunho ficasse parado e tivesse data antiga no banco, confirm_emission grava a data atual
    tech_row = db.query(NfeDraftTechnicalData).filter_by(draft_id=draft.id).first()
    tech_data = json.loads(tech_row.data_json)
    tech_data['emission_date'] = past_iso
    tech_row.data_json = json.dumps(tech_data)
    db.commit()
    notes.confirm_emission(db, draft=draft, user_id=USER)
    emitted_tech = json.loads(db.query(NfeDraftTechnicalData).filter_by(draft_id=draft.id).first().data_json)
    assert emitted_tech['emission_date'] == today.isoformat()
    db.close()


def test_correction_letter_flow_limits_routes_and_isolation(monkeypatch):
    from types import SimpleNamespace
    from fastapi import HTTPException

    routes, db, user, scope, draft, flashes = _routes_env(monkeypatch)
    req = SimpleNamespace(query_params={})

    # Rascunho não pode receber CC-e
    with pytest.raises(ValueError, match='nota autorizada'):
        notes.issue_correction_letter(db, draft=draft, user_id=user.id, correction_text='Corrigir placa do veículo para ABC1D23.')

    # Autoriza a nota
    notes.confirm_emission(db, draft=draft, user_id=user.id)

    # Texto curto ou muito longo é rejeitado
    with pytest.raises(ValueError, match='15 a 1.000'):
        notes.issue_correction_letter(db, draft=draft, user_id=user.id, correction_text='curto demais')
    with pytest.raises(ValueError, match='15 a 1.000'):
        notes.issue_correction_letter(db, draft=draft, user_id=user.id, correction_text='x' * 1001)

    # Fora do prazo de 30 dias é rejeitado
    too_late = datetime.now(timezone.utc) + timedelta(days=31)
    with pytest.raises(ValueError, match='30 dias'):
        notes.issue_correction_letter(db, draft=draft, user_id=user.id,
                                      correction_text='Corrigir placa do veículo para ABC1D23.', now=too_late)

    # Emissão via rota POST (#1 e #2)
    resp1 = routes.fiscal_note_correction_letter(
        draft.id, req, 'x', 'Corrigir a placa do veículo transportador para ABC1D23.', db, user
    )
    assert resp1.status_code == 303 and resp1.headers['location'] == f'/notas-fiscais/{draft.id}'
    assert '#1' in flashes[-1][1]

    resp2 = routes.fiscal_note_correction_letter(
        draft.id, req, 'x', 'Corrigir a placa do veículo para ABC1D23 e peso bruto para 6.030 kg.', db, user
    )
    assert resp2.status_code == 303 and '#2' in flashes[-1][1]

    issuer = db.query(NfeIssuerProfile).first()
    loaded = notes.load_note(db, draft, issuer=issuer)
    assert loaded['cce_count'] == 2 and loaded['cce_next_seq'] == 3 and loaded['can_cce'] is True
    assert loaded['correction_letters'][0]['seq'] == 2 and loaded['correction_letters'][0]['is_current'] is True
    assert loaded['correction_letters'][1]['seq'] == 1 and loaded['correction_letters'][1]['is_current'] is False

    # Download XML e PDF da CC-e
    xml_resp = routes.fiscal_note_xml(draft.id, SimpleNamespace(query_params={'tipo': 'cce', 'seq': '2'}), db, user)
    assert b'110110' in xml_resp.body and b'6.030 kg' in xml_resp.body
    pdf_resp = routes.fiscal_note_cce_pdf(draft.id, SimpleNamespace(query_params={'seq': '2'}), db, user)
    assert pdf_resp.body.startswith(b'%PDF-')

    # Template renderiza cartão, menu Carta de correção (PDF) e modal de CC-e
    public = routes._nf_public(loaded)
    assert any(t['label'] == 'Carta de correção (PDF)' and t['href'].endswith('/cce.pdf') for t in public['actions']['tiles'])
    html = _render('nota_fiscal.html', note=loaded, pub=public, issuer=issuer, buyer=None,
                   events=notes.history(db, draft=draft), sources={'operation': None, 'product': None},
                   open_cancel=False, open_cce=True, freight_labels={'9': 'Sem transporte'})
    assert 'Cartas de correção' in html and 'CC-e #2' in html and 'id="nx-cce"' in html
    assert 'Carta de correção (PDF)' in html
    assert 'Copiar texto da carta #2' in html

    # Limite de 20 cartas bloqueia a 21ª
    for i in range(3, 21):
        notes.issue_correction_letter(db, draft=draft, user_id=user.id,
                                      correction_text=f'Correção sequencial número {i} para teste de limite.')
    with pytest.raises(ValueError, match='limite máximo de 20'):
        notes.issue_correction_letter(db, draft=draft, user_id=user.id,
                                      correction_text='Tentativa de emitir a vigésima primeira carta.')

    # Isolamento multi-tenant
    other = NfeDraft(id='y' * 32, organization_id=user.organization_id + 99, farm_id=scope['active_farm_id'],
                     sale_code='V-88', created_by=user.id, snapshot_json='{"itens": []}')
    db.add(other)
    db.commit()
    for call in (
        lambda: routes.fiscal_note_correction_letter(other.id, req, 'x', 'Correção não autorizada em outra org.', db, user),
        lambda: routes.fiscal_note_cce_pdf(other.id, req, db, user),
    ):
        with pytest.raises(HTTPException) as exc:
            call()
        assert exc.value.status_code == 404
    db.close()


def test_monthly_nfe_quota_blocks_emission_after_limit(monkeypatch):
    from types import SimpleNamespace
    from app.services import monthly_quotas
    routes, db, user, scope, draft, flashes = _routes_env(monkeypatch)
    monkeypatch.setattr(routes, "_entitlements_for", lambda *a: SimpleNamespace(max_nfe_per_month=1))
    monthly_quotas.register(db, user.organization_id, monthly_quotas.NFE)
    db.commit()
    resp = routes.fiscal_confirm_emission_action(draft.id, SimpleNamespace(query_params={}), 'x', '1', db, user)
    assert 'etapa=conferir' in resp.headers['location'] and 'notas fiscais do seu plano' in flashes[-1][1]
    assert notes.load_note(db, draft, issuer=db.query(NfeIssuerProfile).first())['status'] != 'autorizada'

    monkeypatch.setattr(routes, "_entitlements_for", lambda *a: SimpleNamespace(max_nfe_per_month=5))
    resp = routes.fiscal_confirm_emission_action(draft.id, SimpleNamespace(query_params={}), 'x', '1', db, user)
    assert resp.headers['location'].endswith('?etapa=enviada')
    assert monthly_quotas.used(db, user.organization_id, monthly_quotas.NFE) == 2
