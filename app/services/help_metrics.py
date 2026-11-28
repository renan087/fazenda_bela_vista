"""Métricas reais da Central de Ajuda: acessos, buscas e avaliações dos tutoriais."""
from __future__ import annotations

from datetime import timedelta
import re
import unicodedata

from sqlalchemy import case, func, select
from sqlalchemy.orm import Session

from app.core.timezone import utc_now
from app.models.help_center_activity import HelpArticleRating, HelpCenterEvent

WINDOW_DAYS = 60
VIEW_DEDUP_MINUTES = 30
REASONS = {
    "faltou": "Faltou informação",
    "dificil": "Difícil de entender",
    "tela": "Minha tela está diferente",
    "nao_resolveu": "Não resolveu meu problema",
}


def normalize_query(query: str) -> str:
    plain = unicodedata.normalize("NFKD", str(query or "")).encode("ascii", "ignore").decode().lower()
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9 ]", " ", plain)).strip()[:200]


def _org(user) -> int | None:
    return getattr(user, "organization_id", None)


def record_view(db: Session, user, slug: str) -> None:
    """Conta a abertura de um tutorial, ignorando recargas da mesma pessoa em 30 minutos."""
    now = utc_now()
    recent = db.scalar(
        select(HelpCenterEvent.id).where(
            HelpCenterEvent.kind == "view",
            HelpCenterEvent.user_id == user.id,
            HelpCenterEvent.article_slug == slug,
            HelpCenterEvent.created_at >= now - timedelta(minutes=VIEW_DEDUP_MINUTES),
        ).limit(1)
    )
    if recent:
        return
    db.add(HelpCenterEvent(kind="view", article_slug=slug, user_id=user.id, organization_id=_org(user), created_at=now))
    db.commit()


def record_search(db: Session, user, query: str, results_count: int, clicked_slug: str | None = None) -> None:
    normalized = normalize_query(query)
    if len(normalized) < 2:
        return
    db.add(HelpCenterEvent(
        kind="search_click" if clicked_slug else "search",
        article_slug=clicked_slug,
        query=normalized,
        results_count=max(0, int(results_count or 0)),
        user_id=user.id,
        organization_id=_org(user),
        created_at=utc_now(),
    ))
    db.commit()


def popular_slugs(db: Session, allowed_slugs: set[str], fallback: list[str], limit: int = 6) -> list[str]:
    """Tutoriais mais abertos nos últimos 60 dias (abertura pela busca vale o dobro)."""
    since = utc_now() - timedelta(days=WINDOW_DAYS)
    weight = func.sum(case((HelpCenterEvent.kind == "search_click", 2), else_=1))
    rows = db.execute(
        select(HelpCenterEvent.article_slug, weight.label("score"))
        .where(
            HelpCenterEvent.kind.in_(("view", "search_click")),
            HelpCenterEvent.article_slug.is_not(None),
            HelpCenterEvent.created_at >= since,
        )
        .group_by(HelpCenterEvent.article_slug)
        .order_by(weight.desc(), HelpCenterEvent.article_slug)
    ).all()
    ranked = [slug for slug, _ in rows if slug in allowed_slugs]
    for slug in fallback:
        if slug in allowed_slugs and slug not in ranked:
            ranked.append(slug)
    return ranked[:limit]


def popular_queries(db: Session, fallback: list[str], limit: int = 4) -> list[str]:
    """Buscas que mais trouxeram resultado nos últimos 60 dias."""
    since = utc_now() - timedelta(days=WINDOW_DAYS)
    rows = db.execute(
        select(HelpCenterEvent.query, func.count().label("n"))
        .where(
            HelpCenterEvent.kind.in_(("search", "search_click")),
            HelpCenterEvent.query.is_not(None),
            HelpCenterEvent.results_count > 0,
            HelpCenterEvent.created_at >= since,
        )
        .group_by(HelpCenterEvent.query)
        .having(func.count() >= 2)
        .order_by(func.count().desc(), HelpCenterEvent.query)
        .limit(limit)
    ).all()
    found = [query for query, _ in rows]
    for query in fallback:
        if len(found) >= limit:
            break
        if normalize_query(query) not in found:
            found.append(query)
    return found[:limit]


def save_rating(db: Session, user, slug: str, helpful: bool, reason: str = "", comment: str = "") -> HelpArticleRating:
    now = utc_now()
    rating = db.scalar(select(HelpArticleRating).where(
        HelpArticleRating.user_id == user.id, HelpArticleRating.article_slug == slug))
    if not rating:
        rating = HelpArticleRating(article_slug=slug, user_id=user.id, created_at=now, helpful=helpful)
        db.add(rating)
    rating.helpful = bool(helpful)
    rating.reason = None if helpful else (reason if reason in REASONS else None)
    rating.comment = None if helpful else ((comment or "").strip()[:1000] or None)
    rating.organization_id = _org(user)
    rating.updated_at = now
    db.commit()
    return rating


def user_rating(db: Session, user, slug: str) -> HelpArticleRating | None:
    return db.scalar(select(HelpArticleRating).where(
        HelpArticleRating.user_id == user.id, HelpArticleRating.article_slug == slug))


def report(db: Session, titles: dict[str, str]) -> dict:
    """Resumo para acompanhar o que precisa melhorar: avaliações, comentários e buscas sem resposta."""
    since = utc_now() - timedelta(days=WINDOW_DAYS)
    rating_rows = db.execute(
        select(
            HelpArticleRating.article_slug,
            func.sum(case((HelpArticleRating.helpful.is_(True), 1), else_=0)),
            func.count(),
        ).group_by(HelpArticleRating.article_slug)
    ).all()
    views = dict(db.execute(
        select(HelpCenterEvent.article_slug, func.count())
        .where(HelpCenterEvent.kind == "view", HelpCenterEvent.created_at >= since)
        .group_by(HelpCenterEvent.article_slug)
    ).all())
    articles = []
    for slug, yes, total in rating_rows:
        yes = int(yes or 0)
        articles.append({
            "slug": slug, "title": titles.get(slug, slug), "yes": yes, "no": total - yes, "total": total,
            "pct": round(100 * yes / total) if total else 0, "views": views.get(slug, 0),
        })
    articles.sort(key=lambda a: (a["pct"], -a["no"], a["title"]))
    comments = [
        {"title": titles.get(r.article_slug, r.article_slug), "slug": r.article_slug,
         "reason": REASONS.get(r.reason or "", ""), "comment": r.comment or "", "when": r.updated_at}
        for r in db.scalars(
            select(HelpArticleRating).where(HelpArticleRating.helpful.is_(False))
            .order_by(HelpArticleRating.updated_at.desc()).limit(30)
        )
    ]
    unanswered = [
        {"query": q, "count": n}
        for q, n in db.execute(
            select(HelpCenterEvent.query, func.count())
            .where(HelpCenterEvent.kind == "search", HelpCenterEvent.results_count == 0, HelpCenterEvent.created_at >= since)
            .group_by(HelpCenterEvent.query)
            .order_by(func.count().desc(), HelpCenterEvent.query)
            .limit(20)
        ).all()
    ]
    return {"articles": articles, "comments": comments, "unanswered": unanswered, "days": WINDOW_DAYS}
