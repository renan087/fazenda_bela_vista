"""Catálogo editorial e motor de busca usados pela Central de Ajuda e pelo Pezinho."""
from __future__ import annotations

from difflib import SequenceMatcher
from functools import lru_cache
from pathlib import Path
import re
import unicodedata

import yaml

from app.core.path_access import required_permission_for_web_path

HELP_ROOT = Path(__file__).resolve().parents[2] / "docs" / "ajuda"

PILOT = (
    "selecionar-fazenda-e-safra",
    "cadastrar-talhao",
    "registrar-colheita",
    "conferir-lote",
)

JOURNEYS: tuple[dict[str, str], ...] = (
    {
        "id": "primeiros-passos",
        "step": "1",
        "title": "Começar no SiSFarm",
        "subtitle": "Navegação, fazenda, safra, talhões e mapa",
        "icon": "farm",
    },
    {
        "id": "lavoura",
        "step": "2",
        "title": "Cuidar da lavoura",
        "subtitle": "Adubação, solo com IA, pragas, chuva e irrigação",
        "icon": "leaf",
    },
    {
        "id": "colheita-venda",
        "step": "3",
        "title": "Colher e vender café",
        "subtitle": "Colheitas, lotes, classificação, vendas e NF-e",
        "icon": "bean",
    },
    {
        "id": "financeiro",
        "step": "4",
        "title": "Estoque e financeiro",
        "subtitle": "Compras, estoque, máquinas, extrato e custos",
        "icon": "coin",
    },
    {
        "id": "avancado",
        "step": "5",
        "title": "Pezinho, documentos e conta",
        "subtitle": "WhatsApp, assinatura digital, equipe e segurança",
        "icon": "sparkles",
    },
)

MODULES: tuple[dict[str, str], ...] = (
    {
        "id": "Primeiros passos e propriedade",
        "short": "Propriedade",
        "description": "Fazendas, safras, setores/talhões, mapa e variedades de café.",
        "icon": "farm",
    },
    {
        "id": "Lavoura e clima",
        "short": "Lavoura e clima",
        "description": "Adubação, agenda, análise de solo com IA, pragas, chuva e irrigação.",
        "icon": "leaf",
    },
    {
        "id": "Colheita e venda",
        "short": "Colheita e venda",
        "description": "Colheitas, lotes, beneficiamento, classificação, vendas e notas fiscais.",
        "icon": "bean",
    },
    {
        "id": "Insumos e máquinas",
        "short": "Insumos e máquinas",
        "description": "Compras de insumos, estoque FIFO, máquinas e manutenções.",
        "icon": "box",
    },
    {
        "id": "Financeiro",
        "short": "Financeiro",
        "description": "Extrato, contas a pagar e receber e custos por setor.",
        "icon": "coin",
    },
    {
        "id": "Pezinho e WhatsApp",
        "short": "Pezinho e WhatsApp",
        "description": "Assistente por voz e texto no sistema e no WhatsApp.",
        "icon": "chat",
    },
    {
        "id": "Documentos digitais",
        "short": "Documentos",
        "description": "Assinatura eletrônica/digital de documentos e certificados.",
        "icon": "doc",
    },
    {
        "id": "Conta, equipe e assinatura",
        "short": "Conta e equipe",
        "description": "Perfil, 2FA/Autenticador, usuários, permissões e plano.",
        "icon": "user",
    },
)

POPULAR_QUERIES: tuple[str, ...] = (
    "registrar colheita",
    "lançar chuva",
    "importar laudo de solo",
    "registrar venda de café",
    "contas a pagar",
    "falar com o Pezinho no WhatsApp",
    "assinar documento digital",
    "botão desativado",
)

_STOP = frozenset(
    "como onde para com uma que qual quero posso faco fazer pelo pela minha meu "
    "encontro quais quando sobre estao nao por dos das nos nas consigo esta este "
    "essa esse isso aqui tudo mais menos tem ter ver saber preciso precisa ajuda "
    "me ensina ensinar guia guiar passo".split()
)

_SHORT_KEEP = frozenset({"nf", "ia", "ph", "ha", "sc", "2fa", "car", "pix", "kml", "pdf", "xml", "cep", "nfe", "sca", "otp"})

# Sinônimos do vocabulário real do produtor rural para expandir buscas.
_SYNONYMS: dict[str, tuple[str, ...]] = {
    "roca": ("talhao", "setor", "lavoura"),
    "gleba": ("talhao", "setor"),
    "quadra": ("talhao", "setor"),
    "talhao": ("setor", "talhoes"),
    "talhoes": ("talhao", "setor"),
    "setor": ("talhao", "setores"),
    "setores": ("setor", "talhao"),
    "apanha": ("colheita", "lote"),
    "colher": ("colheita", "lote"),
    "colhi": ("colheita", "lote"),
    "colheita": ("lote", "producao", "litros", "sacas"),
    "beneficio": ("beneficiamento", "lote", "sacas"),
    "beneficiar": ("beneficiamento", "lote"),
    "vender": ("venda", "comercializacao", "comprador"),
    "vendi": ("venda", "comercializacao"),
    "venda": ("comercializacao", "sacas", "comprador"),
    "bebida": ("classificacao", "sensorial", "sca", "peneira"),
    "peneira": ("classificacao", "cafe"),
    "defeito": ("classificacao", "cafe"),
    "sca": ("classificacao", "sensorial"),
    "adubo": ("adubacao", "fertilizacao", "insumo"),
    "adubar": ("adubacao", "fertilizacao"),
    "fertilizante": ("adubacao", "fertilizacao", "insumo"),
    "veneno": ("pulverizacao", "pragas", "defensivo"),
    "defensivo": ("pulverizacao", "pragas", "insumo"),
    "agrotoxico": ("pulverizacao", "pragas"),
    "pulverizar": ("pulverizacao", "pragas"),
    "doenca": ("pragas", "pulverizacao"),
    "ferrugem": ("pragas", "pulverizacao"),
    "broca": ("pragas", "pulverizacao"),
    "bicho": ("pragas", "pulverizacao"),
    "laudo": ("solo", "analise", "pdf", "ia"),
    "calagem": ("solo", "recomendacao"),
    "calcario": ("solo", "recomendacao"),
    "ph": ("solo", "analise"),
    "choveu": ("chuva", "pluviometria", "clima"),
    "chuva": ("pluviometria", "clima", "agua"),
    "pluviometro": ("chuva", "pluviometria"),
    "agua": ("irrigacao", "clima", "chuva"),
    "molhar": ("irrigacao",),
    "irrigar": ("irrigacao",),
    "diesel": ("estoque", "compra", "combustivel", "consumo"),
    "oleo": ("estoque", "combustivel", "manutencao"),
    "baixa": ("estoque", "consumo", "saida"),
    "gastei": ("estoque", "consumo", "financeiro"),
    "usei": ("estoque", "consumo"),
    "comprar": ("compra", "insumo", "estoque"),
    "comprei": ("compra", "insumo", "estoque"),
    "trator": ("maquinas", "patrimonio", "manutencao"),
    "maquina": ("maquinas", "patrimonio", "manutencao"),
    "equipamento": ("maquinas", "patrimonio"),
    "conserto": ("manutencao", "patrimonio"),
    "boleto": ("contas", "pagar", "financeiro"),
    "pagar": ("contas", "financeiro", "parcela"),
    "receber": ("contas", "financeiro", "venda"),
    "despesa": ("contas", "extrato", "financeiro"),
    "receita": ("extrato", "financeiro", "venda"),
    "caixa": ("extrato", "financeiro"),
    "custo": ("custos", "setor", "saca"),
    "gasto": ("custos", "extrato", "contas"),
    "nota": ("notas", "fiscais", "nfe"),
    "nf": ("notas", "fiscais", "nfe"),
    "nfe": ("notas", "fiscais"),
    "xml": ("notas", "fiscais", "nfe"),
    "zap": ("whatsapp", "pezinho"),
    "wpp": ("whatsapp", "pezinho"),
    "voz": ("pezinho", "assistente", "whatsapp"),
    "audio": ("pezinho", "assistente", "whatsapp"),
    "assinar": ("assinatura", "digital", "documento"),
    "contrato": ("assinatura", "digital", "documento"),
    "certificado": ("certificados", "digitais", "assinatura"),
    "senha": ("acesso", "recuperar", "login"),
    "entrar": ("acesso", "recuperar", "login"),
    "2fa": ("perfil", "seguranca", "autenticador", "acesso"),
    "google": ("perfil", "seguranca", "login"),
    "autenticador": ("perfil", "seguranca", "2fa"),
    "equipe": ("usuario", "permissoes"),
    "funcionario": ("usuario", "permissoes"),
    "permissao": ("usuario", "botao", "indisponivel"),
    "bloqueado": ("botao", "indisponivel", "assinatura", "somente"),
    "cinza": ("botao", "indisponivel"),
    "plano": ("assinatura", "pagamento", "pix"),
    "cartao": ("assinatura", "contas", "compra"),
    "pix": ("assinatura", "pagamento"),
    "car": ("fazenda", "mapa", "kml"),
    "kml": ("fazenda", "mapa", "perimetro"),
    "perimetro": ("fazenda", "mapa", "talhao"),
    "variedade": ("variedades", "cultivar", "cafe"),
    "cultivar": ("variedades", "cafe"),
    "lembrete": ("agenda", "pezinho"),
    "agendar": ("agenda", "adubacao"),
}

_IMG_RE = re.compile(r"!\[([^\]]*)\]\(([^)\s]+)\)")
_STEP_HEADING_RE = re.compile(r"^###\s+(?:(\d+)\.\s*)?(.+)$", re.M)


def _strip_accents(value: str) -> str:
    normalized = unicodedata.normalize("NFKD", (value or "").casefold())
    return "".join(ch for ch in normalized if not unicodedata.combining(ch))


def _stem(word: str) -> str:
    """Radicalização leve em PT-BR para aproximar verbos e plurais sem exagerar."""
    if len(word) <= 4:
        return word
    for suffix, repl in (
        ("acoes", "ac"),
        ("icoes", "ic"),
        ("acao", "ac"),
        ("icao", "ic"),
        ("oes", "ao"),
        ("aes", "ao"),
        ("eis", "el"),
        ("mentos", "ment"),
        ("mento", "ment"),
        ("ando", ""),
        ("endo", ""),
        ("indo", ""),
        ("ados", ""),
        ("adas", ""),
        ("ado", ""),
        ("ada", ""),
        ("ar", ""),
        ("er", ""),
        ("ir", ""),
    ):
        if word.endswith(suffix) and len(word) - len(suffix) >= 3:
            return word[: -len(suffix)] + repl
    if word.endswith("s") and len(word) >= 5 and not word.endswith(("ss", "is")):
        return word[:-1]
    return word


def _words(value: str) -> set[str]:
    plain = _strip_accents(value)
    tokens = re.findall(r"[a-z0-9]+", plain)
    return {
        tok
        for tok in tokens
        if (len(tok) >= 3 or tok in _SHORT_KEEP) and tok not in _STOP
    }


def _stems(words: set[str]) -> set[str]:
    return {_stem(w) for w in words}


def _expand_query(words: set[str]) -> set[str]:
    expanded = set(words)
    for w in words:
        for syn in _SYNONYMS.get(w, ()):
            expanded.add(syn)
    return expanded


def _parse_steps(section_text: str) -> tuple[list[dict], list[str]]:
    """Parseia '## Passo a passo' em passos ricos (com imagens inline) e lista plana."""
    section_text = (section_text or "").strip()
    if not section_text:
        return [], []

    rich: list[dict] = []
    flat: list[str] = []

    if _STEP_HEADING_RE.search(section_text):
        parts = _STEP_HEADING_RE.split(section_text)
        # parts: [preamble, num1, title1, body1, num2, title2, body2, ...]
        idx = 1
        step_num = 1
        while idx + 2 < len(parts):
            raw_num, title, body = parts[idx], parts[idx + 1].strip(), parts[idx + 2].strip()
            images: list[dict[str, str]] = []

            def _collect(match):
                images.append({"caption": match.group(1).strip(), "file": match.group(2).strip()})
                return ""

            clean_body = _IMG_RE.sub(_collect, body).strip()
            paragraphs = [p.strip() for p in re.split(r"\n\s*\n", clean_body) if p.strip()]
            num = int(raw_num) if raw_num and raw_num.isdigit() else step_num
            rich.append(
                {
                    "number": num,
                    "title": title,
                    "paragraphs": paragraphs,
                    "text": " ".join(paragraphs),
                    "images": images,
                }
            )
            flat.append(f"{title}: {' '.join(paragraphs)}" if paragraphs else title)
            step_num += 1
            idx += 3
    else:
        for i, line in enumerate(section_text.splitlines(), 1):
            clean = re.sub(r"^\d+\.\s+", "", line.strip())
            if not clean:
                continue
            rich.append({"number": i, "title": "", "paragraphs": [clean], "text": clean, "images": []})
            flat.append(clean)

    return rich, flat


def _parse_bullets(section_text: str) -> list[str]:
    items = []
    for line in (section_text or "").splitlines():
        clean = re.sub(r"^\s*[-•*]\s+", "", line).strip()
        if clean:
            items.append(clean)
    return items


@lru_cache(maxsize=1)
def organization() -> dict:
    """Assuntos, títulos simples, dúvidas frequentes e contatos do suporte (docs/ajuda/organizacao.yml)."""
    data = yaml.safe_load((HELP_ROOT / "organizacao.yml").read_text(encoding="utf-8")) or {}
    placement: dict[str, dict] = {}
    for topic in data.get("assuntos") or ():
        for slug, (sub, simple) in (topic.get("tutoriais") or {}).items():
            placement[slug] = {"topic": topic["id"], "topic_name": topic["nome"], "sub": sub, "simple_title": simple}
    data["placement"] = placement
    return data


@lru_cache(maxsize=1)
def articles() -> tuple[dict, ...]:
    entries: list[dict] = []
    for file in sorted((HELP_ROOT / "artigos").glob("*.md")):
        raw = file.read_text(encoding="utf-8")
        _, front, body = raw.split("---\n", 2)
        entry = yaml.safe_load(front) or {}
        title = entry.get("title") or entry.get("question")
        if (
            not title
            or not entry.get("category")
            or not entry.get("path")
            or not re.fullmatch(r"/[a-z0-9/-]+(?:\?[a-z0-9_=&-]+)?", entry["path"])
        ):
            raise ValueError(f"Artigo de ajuda inválido: {file.name}")

        parts = re.split(r"^## (.+)$", body, flags=re.M)
        sections = dict(zip(parts[1::2], (part.strip() for part in parts[2::2])))
        faq_raw = sections.get("Problemas comuns") or sections.get("Perguntas frequentes") or ""
        questions = re.split(r"^### (.+)$", faq_raw, flags=re.M)
        steps_rich, steps_flat = _parse_steps(sections.get("Passo a passo", ""))
        tips = _parse_bullets(sections.get("O que vale saber", ""))

        prereqs = entry.get("prerequisites") or []
        if isinstance(prereqs, str):
            prereqs = [prereqs]
        before = sections.get("Antes de começar", "") or "; ".join(prereqs)
        result = sections.get("Como conferir o resultado") or sections.get("Resultado") or ""
        answer = (entry.get("summary") or parts[0]).strip()

        # Reúne todas as mídias referenciadas no artigo (frontmatter + demo_gif + inline nos passos)
        media_list: list[dict[str, str]] = []
        seen_files: set[str] = set()
        for m in entry.get("media") or []:
            if isinstance(m, dict) and m.get("file") and m["file"] not in seen_files:
                media_list.append({"file": m["file"], "caption": m.get("caption", "")})
                seen_files.add(m["file"])
        demo_gif = entry.get("demo_gif")
        if isinstance(demo_gif, dict) and demo_gif.get("file") and demo_gif["file"] not in seen_files:
            media_list.append({"file": demo_gif["file"], "caption": demo_gif.get("caption", "")})
            seen_files.add(demo_gif["file"])
        for st in steps_rich:
            for img in st["images"]:
                if img["file"] not in seen_files:
                    media_list.append(img)
                    seen_files.add(img["file"])

        # Mídias avulsas do frontmatter que NÃO estão inline nos passos nem são demo_gif
        inline_files = {img["file"] for st in steps_rich for img in st["images"]}
        gif_file = demo_gif.get("file") if isinstance(demo_gif, dict) else None
        extra_media = [m for m in media_list if m["file"] not in inline_files and m["file"] != gif_file]

        entry.update(
            slug=file.stem,
            url=f"/ajuda/artigos/{file.stem}",
            title=title,
            question=title,
            answer=answer,
            summary=answer,
            journey=entry.get("journey", "primeiros-passos"),
            level=entry.get("level", "essencial"),
            read_time=int(entry.get("read_time", 2)),
            menu_path=entry.get("menu_path", ""),
            pezinho_can_execute=bool(entry.get("pezinho_can_execute", False)),
            prerequisites=prereqs,
            before=before,
            steps=steps_flat,
            steps_rich=steps_rich,
            tips=tips,
            result=result,
            faq=[(q.strip(), a.strip()) for q, a in zip(questions[1::2], questions[2::2])],
            aliases=list(entry.get("aliases") or []),
            related=list(entry.get("related") or []),
            redirect_from=list(entry.get("redirect_from") or []),
            demo_gif=demo_gif if isinstance(demo_gif, dict) and demo_gif.get("file") else None,
            media=media_list,
            extra_media=extra_media,
        )
        place = organization()["placement"].get(file.stem)
        if not place:
            raise ValueError(f"Tutorial sem assunto em organizacao.yml: {file.name}")
        entry.update(place)
        if place["simple_title"] not in entry["aliases"]:
            entry["aliases"].append(place["simple_title"])
        entries.append(entry)

    slugs = {a["slug"] for a in entries}
    org = organization()
    referenced = set(org["placement"]) | set(org.get("mais_procurados_padrao") or ()) | {
        f["tutorial"] for f in org.get("duvidas_frequentes") or ()
    }
    if not set(PILOT) <= slugs or any(set(a["related"]) - slugs for a in entries) or referenced - slugs:
        raise ValueError("Referência a artigo de ajuda inexistente")
    return tuple(entries)


@lru_cache(maxsize=1)
def redirect_map() -> dict[str, str]:
    mapping: dict[str, str] = {}
    for article in articles():
        for old_slug in article.get("redirect_from") or ():
            mapping[old_slug] = article["slug"]
    return mapping


def resolve_slug(slug: str) -> str:
    return redirect_map().get(slug, slug)


def visible_articles(allowed, can_write=None) -> list[dict]:
    visible = []
    for article in articles():
        code = required_permission_for_web_path(article["path"])
        if code and not allowed(code):
            continue
        write = article.get("write")
        action_allowed = not write or (can_write or allowed)(write)
        visible.append({**article, "action_path": article["path"] if action_allowed else None})
    return visible


def ranked_articles(query: str, entries: list[dict] | tuple[dict, ...]) -> list[dict]:
    raw_terms = _words(str(query or "")[:200])
    if not raw_terms:
        return []
    expanded = _expand_query(raw_terms)
    raw_stems = _stems(raw_terms)
    exp_stems = _stems(expanded)
    raw_plain = _strip_accents(str(query or "")[:200]).strip()

    matches = []
    for entry in entries:
        title_str = entry["question"] + " " + " ".join(entry.get("aliases") or ())
        title_words = _words(title_str)
        title_stems = _stems(title_words)
        menu_words = _words(entry.get("menu_path", "") + " " + entry.get("category", ""))
        body_words = _words(
            " ".join(
                [
                    entry.get("answer", ""),
                    entry.get("before", ""),
                    entry.get("result", ""),
                    *(entry.get("steps") or ()),
                    *(entry.get("tips") or ()),
                    *(f"{q} {a}" for q, a in (entry.get("faq") or ())),
                ]
            )
        )
        body_stems = _stems(body_words)

        score = 0
        # Match exato de frase no título/aliases ganha bônus forte
        if len(raw_plain) >= 4 and raw_plain in _strip_accents(title_str):
            score += 12

        # Termos originais do usuário valem mais que sinônimos expandidos
        score += 6 * len(raw_terms & title_words)
        score += 4 * len((raw_stems - title_words) & title_stems)
        score += 4 * len(raw_terms & menu_words)
        score += 2 * len(raw_terms & body_words)
        score += 1 * len((raw_stems - body_words) & body_stems)

        # Sinônimos expandidos ajudam a encontrar quando o usuário usa termos da roça
        syn_only = expanded - raw_terms
        if syn_only:
            score += 3 * len(syn_only & title_words)
            score += 2 * len(_stems(syn_only) & title_stems)
            score += 1 * len(syn_only & (body_words | menu_words))

        # Fuzzy match para erros de digitação (ex.: "colheta" -> "colheita")
        unmatched = raw_terms - title_words - body_words - menu_words
        for term in unmatched:
            if len(term) >= 4 and any(
                abs(len(term) - len(t)) <= 2 and SequenceMatcher(None, t, term).ratio() >= 0.80
                for t in title_words
            ):
                score += 3

        if score:
            matches.append((score, entry))

    matches.sort(key=lambda item: (-item[0], item[1]["slug"]))
    return [entry for _, entry in matches]


def related_articles(article: dict, by_slug: dict[str, dict]) -> list[dict]:
    if article.get("related"):
        found = [by_slug[slug] for slug in article["related"] if slug in by_slug]
        if found:
            return found
    return [
        other
        for other in by_slug.values()
        if other["category"] == article["category"] and other["slug"] != article["slug"]
    ][:3]


def grouped_by_module(entries: list[dict]) -> list[dict]:
    by_cat: dict[str, list[dict]] = {}
    for entry in entries:
        by_cat.setdefault(entry["category"], []).append(entry)
    result = []
    known_ids = set()
    for mod in MODULES:
        items = by_cat.get(mod["id"])
        if items:
            result.append({**mod, "articles": items})
            known_ids.add(mod["id"])
    for cat, items in by_cat.items():
        if cat not in known_ids:
            result.append({"id": cat, "short": cat, "description": "", "icon": "doc", "articles": items})
    return result


def grouped_by_journey(entries: list[dict]) -> list[dict]:
    by_j: dict[str, list[dict]] = {}
    for entry in entries:
        by_j.setdefault(entry.get("journey", "primeiros-passos"), []).append(entry)
    return [{**j, "articles": by_j.get(j["id"], [])} for j in JOURNEYS if by_j.get(j["id"])]


def common_faqs(entries: list[dict], limit: int = 8) -> list[dict]:
    """Seleciona dúvidas práticas para a seção de resolução rápida na home."""
    out = []
    seen = set()
    for entry in entries:
        for q, a in entry.get("faq") or ():
            if q not in seen:
                out.append({"question": q, "answer": a, "article_url": entry["url"], "article_title": entry["title"]})
                seen.add(q)
                break
        if len(out) >= limit:
            break
    return out


def support() -> dict:
    return dict(organization().get("suporte") or {})


def topics(entries: list[dict]) -> list[dict]:
    """Assuntos da Central de Ajuda com os tutoriais visíveis agrupados por subassunto."""
    result = []
    for topic in organization().get("assuntos") or ():
        groups: list[dict] = []
        for slug in topic.get("tutoriais") or {}:
            entry = next((e for e in entries if e["slug"] == slug), None)
            if not entry:
                continue
            group = next((g for g in groups if g["name"] == entry["sub"]), None)
            if not group:
                group = {"name": entry["sub"], "articles": []}
                groups.append(group)
            group["articles"].append(entry)
        if groups:
            result.append({
                "id": topic["id"],
                "name": topic["nome"],
                "description": topic.get("descricao", ""),
                "icon": topic.get("icone", "doc"),
                "groups": groups,
                "count": sum(len(g["articles"]) for g in groups),
            })
    return result


def site_faqs(entries: list[dict]) -> list[dict]:
    """Dúvidas frequentes da página inicial, só com tutoriais que o usuário pode abrir."""
    by_slug = {e["slug"]: e for e in entries}
    return [
        {"question": f["pergunta"], "answer": f["resposta"], "article": by_slug[f["tutorial"]]}
        for f in organization().get("duvidas_frequentes") or ()
        if f["tutorial"] in by_slug
    ]


def default_popular_slugs() -> list[str]:
    return list(organization().get("mais_procurados_padrao") or ())


def search_articles(query: str, allowed, can_write=None) -> dict:
    matches = ranked_articles(query, visible_articles(allowed, can_write))
    return {
        "artigos": matches[:5],
        "orientacao": "Use os passos documentados e indique o tutorial. Se faltar uma orientação pertinente, informe isso.",
    }


def assistant_catalog_summary(allowed, can_write=None) -> str:
    """Resumo compacto dos módulos e tópicos autorizados para orientar o Pezinho."""
    entries = visible_articles(allowed, can_write)
    if not entries:
        return ""
    lines = []
    for topic in topics(entries):
        titles = ", ".join(a["simple_title"] for g in topic["groups"] for a in g["articles"])
        lines.append(f"- {topic['name']}: {titles}")
    faqs = site_faqs(entries)
    if faqs:
        lines.append("Dúvidas frequentes da Central de Ajuda:")
        lines.extend(f"- {f['question']} {f['answer']}" for f in faqs)
    contact = support()
    if contact:
        lines.append(
            f"Suporte: {contact.get('observacao', '')} E-mail {contact.get('email', '')}; "
            f"Pezinho no WhatsApp {contact.get('pezinho_whatsapp', '')}."
        )
    return "\n".join(lines)


def assistant_results(query: str, allowed, can_write, base_url: str) -> dict:
    entries = visible_articles(allowed, can_write)
    by_slug = {entry["slug"]: entry for entry in entries}
    matches = ranked_articles(query, entries)[:5]
    base = base_url.rstrip("/")

    # Somente referências já autorizadas entram no contexto enviado ao modelo.
    records = []
    for item in matches:
        record = {
            "question": item["question"],
            "titulo_simples": item["simple_title"],
            "assunto": f"{item['topic_name']} › {item['sub']}",
            "answer": item["answer"],
            "categoria": item["category"],
            "caminho_menu": item["menu_path"],
            "before": item["before"],
            "pre_requisitos": item["prerequisites"],
            "steps": item["steps"],
            "regras_importantes": item["tips"],
            "result": item["result"],
            "faq": item["faq"],
            "pezinho_pode_executar": item["pezinho_can_execute"],
            "url": base + item["url"],
            "relacionados": [
                {"titulo": other["question"], "url": base + other["url"]}
                for other in related_articles(item, by_slug)
            ],
        }
        if item["action_path"]:
            record["pagina"] = base + item["action_path"]
        records.append(record)

    matched = {item["slug"] for item in matches}
    query_words = _stems(_words(str(query or "")[:200]))
    faqs = [
        {"pergunta": f["question"], "resposta": f["answer"], "tutorial": base + f["article"]["url"]}
        for f in site_faqs(entries)
        if f["article"]["slug"] in matched or len(query_words & _stems(_words(f["question"]))) >= 2
    ]
    payload: dict = {
        "artigos": records,
        "duvidas_frequentes": faqs,
        "suporte": support(),
        "orientacao": (
            "Guie o usuário com clareza usando caminho_menu, pre_requisitos, steps e regras_importantes. "
            "Sempre inclua os links recebidos (pagina para abrir a tela e url para o tutorial completo com imagens). "
            "Se pezinho_pode_executar for true, explique o caminho na tela e ofereça fazer direto pelo chat. "
            "Se não encontrar orientação pertinente, diga isso com sinceridade e não invente telas."
        ),
    }
    if not records and entries:
        payload["modulos_disponiveis"] = [t["name"] for t in topics(entries)]
    return payload
