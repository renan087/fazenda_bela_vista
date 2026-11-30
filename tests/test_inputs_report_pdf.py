"""PDFs de Insumos e máquinas no padrão pdf_kit (compras, estoque, suprimentos e patrimônio)."""
from datetime import date, timedelta

import pypdfium2

from app.models.stock_output import StockOutput
from tests.test_coffee_sales import env  # noqa: F401
from tests.test_inputs_hub import hub  # noqa: F401


def _text(pdf: bytes) -> str:
    doc = pypdfium2.PdfDocument(pdf)
    return "\n".join(doc[i].get_textpage().get_text_range() for i in range(len(doc)))


def _pdfs(env, x):
    r = env.routes
    farm_id = str(env.scope["active_farm_id"])
    env.db.add(StockOutput(input_id=x["kcl"].id, farm_id=env.scope["active_farm_id"], plot_id=x["plot"].id,
                           movement_date=date.today() - timedelta(days=2), quantity=2, unit="sc", origin="Aplicação",
                           total_cost=380, notes="Adubação de cobertura"))
    env.db.commit()
    req = env.request
    return {
        "compras": r.export_purchased_inputs_pdf(req("/insumos/comprados/exportar.pdf"), farm_id=farm_id, item_type=None,
                                                 input_id=None, start_date=None, end_date=None, db=env.db, user=env.user),
        "estoque": r.export_stock_extract_pdf(req("/insumos/estoque/exportar.pdf?stock_tab=extract"), farm_id=farm_id, input_id=None,
                                              start_date=None, end_date=None, movement_type="all", item_type=None,
                                              stock_search=None, db=env.db, user=env.user),
        "saidas": r.export_stock_extract_pdf(req("/insumos/estoque/exportar.pdf?stock_tab=outputs"), farm_id=farm_id, input_id=None,
                                             start_date=None, end_date=None, movement_type="saida", item_type=None,
                                             stock_search=None, db=env.db, user=env.user),
        "suprimentos": r.export_supplies_extract_pdf(req("/insumos/suprimentos/exportar.pdf"), farm_id=farm_id, input_id=None,
                                                     category=None, start_date=None, end_date=None, movement_type="all",
                                                     db=env.db, user=env.user),
        "patrimonio": r.export_equipment_assets_pdf(req("/insumos/patrimonio/exportar.pdf"), farm_id=farm_id, status=None,
                                                    assets_search=None, db=env.db, user=env.user),
    }


def test_pdfs_de_insumos_e_maquinas_no_novo_padrao(hub):
    env, x = hub
    pdfs = _pdfs(env, x)
    for name, resp in pdfs.items():
        assert resp.media_type == "application/pdf" and resp.body.startswith(b"%PDF-"), name
        assert "Página 1 de" in _text(resp.body), name
    assert "Cloreto de potássio" in _text(pdfs["compras"].body)
    assert "SALDO" in _text(pdfs["estoque"].body)
    saidas = _text(pdfs["saidas"].body)
    assert "Adubação de cobertura" in saidas and "Diesel S10" not in saidas
    assert "Luva nitrílica" in _text(pdfs["suprimentos"].body)
    bens = _text(pdfs["patrimonio"].body)
    assert "Máquinas e bens" in bens and "Trator 4x4" in bens and "Galpão" in bens


def test_pdf_de_maquinas_respeita_o_filtro_da_lista(hub):
    env, x = hub
    r = env.routes
    farm_id = str(env.scope["active_farm_id"])
    from app.models.equipment_asset import EquipmentAsset
    trator = next(a for a in env.db.query(EquipmentAsset).all() if "Trator" in (a.name or ""))
    resp = r.export_equipment_assets_pdf(env.request("/insumos/patrimonio/exportar.pdf"), farm_id=farm_id, status=None,
                                         assets_search=None, ids=str(trator.id), filtro="Máquinas",
                                         db=env.db, user=env.user)
    bens = _text(resp.body)
    assert "Trator 4x4" in bens and "Galpão" not in bens and "Máquinas" in bens
