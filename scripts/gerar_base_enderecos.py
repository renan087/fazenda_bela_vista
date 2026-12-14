"""Monta app/data/enderecos_br.sqlite.gz, a base própria de ruas e CEPs do Brasil usada na busca de endereço.

Fonte: https://github.com/edumartinsrib/cep-geodata-br (pasta data/ceps), que junta o CNEFE do Censo 2022 (IBGE)
e o CEP Aberto (Eduardo Mucelli Rezende Oliveira). A base derivada segue a mesma licença, ODbL 1.0: ver app/data/ENDERECOS.md.

Para atualizar: baixe o repositório, rode `python scripts/gerar_base_enderecos.py <pasta>/data/ceps` e os testes."""

from __future__ import annotations

import gzip
import json
import re
import shutil
import sqlite3
import sys
import tempfile
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.services.address_search import _norm  # noqa: E402
from app.services.ibge_municipalities import list_brazil_states, list_municipalities_by_uf, resolve_municipality_coords  # noqa: E402

OUT = ROOT / "app" / "data" / "enderecos_br.sqlite.gz"
SMALL = {"de", "da", "do", "das", "dos", "e"}
SKIP = SMALL | {"a", "o"}


ACCENTS: dict[str, str] = {}  # "jose" -> "José", aprendido nos nomes que já vêm escritos direito


def learn(items) -> None:
    seen: dict[str, Counter] = defaultdict(Counter)
    for text in items:
        for word in text.split():
            if word != word.upper() and word[:1].isupper() and word.isalpha():
                seen[_norm(word)][word] += 1
    ACCENTS.update({key: found.most_common(1)[0][0] for key, found in seen.items()})


def nice(text: str | None) -> str:
    """Nome que só existe no Censo vem em maiúsculas e sem acento: "RUA SAO JOSE" vira "Rua São José"."""
    text = " ".join(str(text or "").split())
    if not text or text != text.upper():
        return text
    words = [w if re.search(r"\d", w) or re.fullmatch(r"[IVX]+", w) else w.lower() if w.lower() in SMALL else ACCENTS.get(_norm(w), w.capitalize()) for w in text.split()]
    return " ".join(words)[:1].upper() + " ".join(words)[1:]


def main(source: Path) -> None:
    cities: dict[tuple[str, str], list] = {}
    for state in list_brazil_states():
        for city in list_municipalities_by_uf(state["uf"]):
            lat, lng = resolve_municipality_coords(f"{city}, {state['uf']}") or (None, None)
            cities[(state["uf"], _norm(city))] = [len(cities) + 1, city, state["uf"], lat, lng]

    parts = sorted(source.glob("*.json"))
    learn(t for path in parts for i in json.loads(path.read_text(encoding="utf-8")).values() for t in (i.get("logradouro"), i.get("bairro")) if t)

    names: dict[str, int] = {}
    districts: dict[str, int] = {"": 0}
    rows, general, people, lost = [], defaultdict(list), defaultdict(int), defaultdict(int)
    for path in parts:
        for cep, item in json.loads(path.read_text(encoding="utf-8")).items():
            city = cities.get((item.get("uf"), _norm(item.get("cidade"))))
            if not city or not re.fullmatch(r"\d{8}", cep):
                lost[(item.get("uf"), item.get("cidade"))] += 1
                continue
            street, size = nice(item.get("logradouro")), item.get("n_enderecos") or 0
            # Um CEP com dezenas de ruas é o CEP geral do lugar: o nome mais comum do Censo não vale para ele.
            if (item.get("n_logradouros") or 0) > 12 and "cepaberto" not in str((item.get("origem") or {}).get("logradouro")):
                street = ""
            people[city[0]] += size
            if not street and int(cep[5:]) < 900:
                general[city[0]].append((size, int(cep)))
            rows.append((int(cep), city[0], names.setdefault(street, len(names) + 1) if street else None,
                         districts.setdefault(nice(item.get("bairro")), len(districts)), nice(item.get("complemento")) or None))

    with tempfile.TemporaryDirectory() as folder:
        target = Path(folder) / "base.sqlite"
        db = sqlite3.connect(target)
        db.executescript("""
            PRAGMA page_size=4096; PRAGMA journal_mode=OFF;
            CREATE TABLE city (id INTEGER PRIMARY KEY, name TEXT, uf TEXT, lat REAL, lng REAL, cep INTEGER, size INTEGER);
            CREATE TABLE street (id INTEGER PRIMARY KEY, name TEXT);
            CREATE TABLE district (id INTEGER PRIMARY KEY, name TEXT);
            CREATE TABLE word (word TEXT, street INTEGER, PRIMARY KEY (word, street)) WITHOUT ROWID;
            CREATE TABLE cep (cep INTEGER PRIMARY KEY, city INTEGER, street INTEGER, district INTEGER, extra TEXT);
        """)
        for number, name, uf, lat, lng in cities.values():
            size, cep = max(general[number], default=(0, None))
            db.execute("INSERT INTO city VALUES (?,?,?,?,?,?,?)", (number, name, uf, lat, lng, cep if cep and size >= people[number] * 0.3 else None, people[number]))
        db.executemany("INSERT INTO street VALUES (?,?)", ((i, n) for n, i in names.items()))
        db.executemany("INSERT INTO district VALUES (?,?)", ((i, n) for n, i in districts.items()))
        db.executemany("INSERT OR IGNORE INTO word VALUES (?,?)", sorted((w, i) for n, i in names.items() for w in set(_norm(n).split()) - SKIP))
        db.executemany("INSERT INTO cep VALUES (?,?,?,?,?)", rows)
        db.execute("CREATE INDEX cep_street ON cep (street, city)")
        db.commit()
        db.execute("VACUUM")
        one = db.execute("SELECT COUNT(*) FROM city WHERE cep IS NOT NULL").fetchone()[0]
        db.close()
        with target.open("rb") as raw, gzip.GzipFile(OUT, "wb", compresslevel=9, mtime=0) as packed:
            shutil.copyfileobj(raw, packed)
        print(f"{len(rows)} CEPs, {len(names)} nomes de rua, {one} cidades com CEP geral, {sum(lost.values())} fora (município não reconhecido)")
        print(f"aberta: {target.stat().st_size / 1e6:.0f} MB, guardada: {OUT.stat().st_size / 1e6:.1f} MB", dict(list(lost.items())[:12]))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
