"""PDFs de irrigação, chuva, adubação e agendamentos no padrão pdf_kit."""
from datetime import date, timedelta

import pypdfium2

from app.models.fertilization import FertilizationRecord
from app.models.fertilization_item import FertilizationItem
from app.models.fertilization_schedule import FertilizationSchedule
from app.models.irrigation import IrrigationRecord
from app.models.rainfall import RainfallRecord
from tests.test_coffee_sales import env  # noqa: F401
from tests.test_inputs_hub import hub  # noqa: F401


def _text(pdf: bytes) -> str:
    doc = pypdfium2.PdfDocument(pdf)
    return "\n".join(doc[i].get_textpage().get_text_range() for i in range(len(doc)))


def field_pdfs(env, x):
    db, farm_id, plot = env.db, env.scope["active_farm_id"], x["plot"]
    day = date.today() - timedelta(days=3)
    db.add(IrrigationRecord(plot_id=plot.id, irrigation_date=day, volume_liters=12500, duration_minutes=95, notes="Gotejo setor norte"))
    db.add(RainfallRecord(farm_id=farm_id, rainfall_date=day, millimeters=32.5, source="Pluviômetro sede"))
    record = FertilizationRecord(plot_id=plot.id, application_date=day, product="Ureia", dose="-", cost=980,
                                 application_method="fertirrigacao", notes="Cobertura")
    db.add(record)
    db.flush()
    db.add(FertilizationItem(fertilization_record_id=record.id, name="Ureia", unit="kg", quantity_per_hectare=40, total_quantity=272))
    db.add(FertilizationSchedule(plot_id=plot.id, scheduled_date=env.routes.today_in_app_timezone() - timedelta(days=5), status="scheduled",
                                 application_method="fertirrigacao", notes="Aplicar cedo"))
    db.commit()
    r, req, u = env.routes, env.request, env.user
    return {
        "irrigacao": r.export_irrigation_pdf(req("/irrigacao/exportar.pdf"), db=db, user=u),
        "chuva": r.export_rainfall_pdf(req("/pluviometria/exportar.pdf"), db=db, user=u),
        "adubacao": r.export_fertilization_pdf(req("/fertilizacao/exportar.pdf"), search=None, db=db, user=u),
        "agendamentos": r.export_fertilization_schedules_pdf(req("/fertilizacao/agendamentos/exportar.pdf"),
                                                             schedule_tab="active", search=None, db=db, user=u),
    }


def test_pdfs_de_campo_no_novo_padrao(hub):
    env, x = hub
    pdfs = field_pdfs(env, x)
    for name, resp in pdfs.items():
        assert resp.media_type == "application/pdf" and "Página 1 de" in _text(resp.body), name
    assert "Gotejo setor norte" in _text(pdfs["irrigacao"].body)
    assert "32,5 mm" in _text(pdfs["chuva"].body)
    assert "Ureia (272,00 kg)" in _text(pdfs["adubacao"].body)
    agenda = _text(pdfs["agendamentos"].body)
    assert "Adubações agendadas" in agenda and "Atrasado" in agenda and "Aplicar cedo" in agenda
