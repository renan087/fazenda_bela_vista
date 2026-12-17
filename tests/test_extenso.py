from app.services.extenso import reais


def test_reais_por_extenso():
    assert reais(820480) == "oitocentos e vinte mil quatrocentos e oitenta reais"
    assert reais(1520.5) == "mil quinhentos e vinte reais e cinquenta centavos"
    assert reais(1001) == "mil e um reais" and reais(100) == "cem reais" and reais(1) == "um real"
    assert reais(2_000_000) == "dois milhões de reais" and reais(2_500_000) == "dois milhões e quinhentos mil reais"
    assert reais(0.01) == "um centavo" and reais(16000.4) == "dezesseis mil reais e quarenta centavos"
