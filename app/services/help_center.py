"""Catálogo editorial usado pela Central de Ajuda e pelos canais do Pezinho."""
from difflib import SequenceMatcher
from functools import lru_cache
from pathlib import Path
import re
import unicodedata

import yaml

from app.core.path_access import required_permission_for_web_path

HELP_ROOT = Path(__file__).resolve().parents[2] / "docs" / "ajuda"
PILOT = ("selecionar-fazenda-e-safra", "cadastrar-talhao", "registrar-colheita", "conferir-lote")
_STOP = set("como onde para com uma que qual quero posso faco pelo minha meu encontro quais quando sobre estao nao por dos das nos consigo esta".split())


@lru_cache(maxsize=1)
def articles():
    entries = []
    for file in sorted((HELP_ROOT / "artigos").glob("*.md")):
        _, front, body = file.read_text(encoding="utf-8").split("---\n", 2)
        entry = yaml.safe_load(front)
        if not all(entry.get(key) for key in ("category", "question", "path")) or not re.fullmatch(r"/[a-z0-9/-]+(?:\?novo=1)?", entry["path"]):
            raise ValueError(f"Artigo de ajuda inválido: {file.name}")
        parts = re.split(r"^## (.+)$", body, flags=re.M)
        sections = dict(zip(parts[1::2], (part.strip() for part in parts[2::2])))
        questions = re.split(r"^### (.+)$", sections.get("Perguntas frequentes", ""), flags=re.M)
        entry.update(slug=file.stem, url=f"/ajuda/artigos/{file.stem}", answer=parts[0].strip(),
                     before=sections.get("Antes de começar", ""), result=sections.get("Resultado", ""),
                     steps=[re.sub(r"^\d+\.\s+", "", line) for line in sections.get("Passo a passo", "").splitlines() if line],
                     faq=[(q, a.strip()) for q, a in zip(questions[1::2], questions[2::2])])
        entries.append(entry)
    slugs = {a["slug"] for a in entries}
    if not set(PILOT) <= slugs or any(set(a["related"]) - slugs for a in entries):
        raise ValueError("Referência a artigo de ajuda inexistente")
    return tuple(entries)


def visible_articles(allowed, can_write=None):
    visible = []
    for article in articles():
        code = required_permission_for_web_path(article["path"])
        if code and not allowed(code):
            continue
        write = article.get("write")
        action_allowed = not write or (can_write or allowed)(write)
        visible.append({**article, "action_path": article["path"] if action_allowed else None})
    return visible


def _words(value):
    value = unicodedata.normalize("NFKD", value.casefold())
    plain = "".join(ch for ch in value if not unicodedata.combining(ch))
    return set(re.findall(r"[a-z0-9]{3,}", plain)) - _STOP


def ranked_articles(query, entries):
    terms = _words(str(query or "")[:200])
    if not terms:
        return []
    matches = []
    for entry in entries:
        title = _words(entry["question"] + " " + " ".join(entry["aliases"]))
        body = _words(" ".join([entry["answer"], *entry["steps"], *(q for q, _ in entry["faq"])]))
        score = 5 * len(terms & title) + 2 * len(terms & body)
        for term in terms - title - body:
            if len(term) >= 5 and any(abs(len(term) - len(t)) <= 2 and SequenceMatcher(None, t, term).ratio() >= .84 for t in title):
                score += 2
        if score:
            matches.append((score, entry))
    matches.sort(key=lambda item: -item[0])
    return [entry for _, entry in matches]


def related_articles(article, by_slug):
    if article["related"]:
        return [by_slug[slug] for slug in article["related"] if slug in by_slug]
    return [other for other in by_slug.values()
            if other["category"] == article["category"] and other["slug"] != article["slug"]][:3]


def search_articles(query, allowed, can_write=None):
    matches = ranked_articles(query, visible_articles(allowed, can_write))
    return {"artigos": matches[:5], "orientacao": "Use os passos documentados e indique o tutorial. Se faltar uma orientação pertinente, informe isso."}


def assistant_results(query, allowed, can_write, base_url):
    entries = visible_articles(allowed, can_write)
    by_slug = {entry["slug"]: entry for entry in entries}
    matches = ranked_articles(query, entries)[:5]
    # Somente referências já autorizadas entram no contexto enviado ao modelo.
    records = []
    for item in matches:
        record = {k: item[k] for k in ("question", "answer", "before", "steps", "result", "faq")}
        record["url"] = base_url.rstrip("/") + item["url"]
        if item["action_path"]:
            record["pagina"] = base_url.rstrip("/") + item["action_path"]
        record["relacionados"] = [{"titulo": other["question"], "url": base_url.rstrip("/") + other["url"]}
                                  for other in related_articles(item, by_slug)]
        records.append(record)
    return {"artigos": records, "orientacao": "Indique os links documentados. Se faltar uma orientação pertinente, informe isso."}
