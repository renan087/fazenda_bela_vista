"""Insumos comuns na cafeicultura, sugeridos na busca da compra quando a organização ainda não os cadastrou.

Nada é gravado sozinho: o item só entra no catálogo da organização quando o produtor confirma a compra.
Os nomes das fontes de adubo seguem os do Motor Agronômico (app/services/agronomy/products.py), para que a
recomendação e a compra falem do mesmo produto.
"""

from __future__ import annotations

# (nome, tipo do assistente de compra, categoria, unidade preferida)
REFERENCE_INPUTS: tuple[tuple[str, str, str, str], ...] = (
    # Fertilizantes (nitrogênio, fósforo, potássio, secundários e micros)
    ("Ureia", "fert", "Fertilizantes", "kg"),
    ("Sulfato de amônio", "fert", "Fertilizantes", "kg"),
    ("Nitrato de amônio", "fert", "Fertilizantes", "kg"),
    ("Nitrato de cálcio", "fert", "Fertilizantes", "kg"),
    ("Nitrato de potássio", "fert", "Fertilizantes", "kg"),
    ("Cloreto de potássio", "fert", "Fertilizantes", "kg"),
    ("Sulfato de potássio", "fert", "Fertilizantes", "kg"),
    ("Superfosfato simples", "fert", "Fertilizantes", "kg"),
    ("Superfosfato triplo", "fert", "Fertilizantes", "kg"),
    ("MAP (fosfato monoamônico)", "fert", "Fertilizantes", "kg"),
    ("Sulfato de magnésio", "fert", "Fertilizantes", "kg"),
    ("Ácido bórico", "fert", "Fertilizantes", "kg"),
    ("Sulfato de zinco", "fert", "Fertilizantes", "kg"),
    ("Sulfato de cobre", "fert", "Fertilizantes", "kg"),
    ("Sulfato de manganês", "fert", "Fertilizantes", "kg"),
    ("NPK 20-00-20", "fert", "Fertilizantes", "kg"),
    ("NPK 20-05-20", "fert", "Fertilizantes", "kg"),
    ("NPK 25-00-25", "fert", "Fertilizantes", "kg"),
    ("NPK 04-14-08", "fert", "Fertilizantes", "kg"),
    ("Esterco bovino curtido", "fert", "Fertilizantes", "t"),
    ("Cama de frango", "fert", "Fertilizantes", "t"),
    # Corretivos
    ("Calcário dolomítico", "fert", "Corretivos de Solo", "t"),
    ("Calcário calcítico", "fert", "Corretivos de Solo", "t"),
    ("Calcário magnesiano", "fert", "Corretivos de Solo", "t"),
    ("Gesso agrícola", "fert", "Corretivos de Solo", "t"),
    # Defensivos (pelo ingrediente ativo; a marca o produtor ajusta no nome)
    ("Oxicloreto de cobre", "def", "Fungicida", "kg"),
    ("Hidróxido de cobre", "def", "Fungicida", "kg"),
    ("Azoxistrobina + ciproconazol", "def", "Fungicida", "L"),
    ("Piraclostrobina + epoxiconazol", "def", "Fungicida", "L"),
    ("Tebuconazol", "def", "Fungicida", "L"),
    ("Ciproconazol + tiametoxam", "def", "Inseticida", "kg"),
    ("Clorantraniliprole", "def", "Inseticida", "L"),
    ("Ciantraniliprole", "def", "Inseticida", "L"),
    ("Beauveria bassiana (biológico)", "def", "Inseticida", "kg"),
    ("Glifosato", "def", "Herbicida", "L"),
    ("Glufosinato de amônio", "def", "Herbicida", "L"),
    ("Espalhante adesivo", "def", "Adjuvante", "L"),
    ("Óleo mineral", "def", "Adjuvante", "L"),
    # Combustíveis e lubrificantes
    ("Óleo diesel S10", "comb", "Combustíveis", "L"),
    ("Óleo diesel S500", "comb", "Combustíveis", "L"),
    ("Gasolina comum", "comb", "Combustíveis", "L"),
    ("Óleo lubrificante 15W40", "comb", "Lubrificantes", "L"),
    ("Graxa", "comb", "Lubrificantes", "kg"),
    # EPIs
    ("Luvas nitrílicas", "sup", "EPIs", "par"),
    ("Máscara respiratória com filtro", "sup", "EPIs", "un"),
    ("Macacão hidrorrepelente", "sup", "EPIs", "un"),
    ("Botas de borracha", "sup", "EPIs", "par"),
)
