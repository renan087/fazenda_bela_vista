"""Equipe no Pezinho: consultas e rascunhos de dia de trabalho, medição de empreita e vale.

A IA só consulta e monta rascunhos. Cada rascunho vira um cartão no chat e só é gravado quando o usuário toca em
Confirmar; aí as mesmas regras da tela de Equipe rodam de novo (permissões, dia repetido, saldo, previsto).
Quem não tem a permissão de valores nunca recebe R$ nas respostas.
"""

from __future__ import annotations

import json
import re
import unicodedata
from datetime import date, datetime, timezone

from sqlalchemy.orm import Session

from app.models import Plot
from app.models.assistant_action_draft import AssistantActionDraft
from app.models.team import LaborContract, LaborEntry, LaborService, TeamWorker
from app.services import finance_payables
from app.services.assistant_action_drafts import claim_action, prepare_action
from app.services.team import advances, contracts, entries
from app.services.team import allocation as alloc
from app.services.team.access import TeamAccess, require
from app.services.team.ledger import balance

KINDS = {"team_day", "team_measure", "team_advance"}
DRAFT_REPLY = "Preparei o lançamento abaixo. Confira e toque em Confirmar para registrar."
MAX_ROWS = 40
_PERSON = {"type": "object", "additionalProperties": False, "required": ["nome", "tipo", "quantidade"], "properties": {
    "nome": {"type": "string", "description": "Nome ou apelido como está na equipe."},
    "tipo": {"type": ["string", "null"], "enum": ["diaria", "meia", "hora", "producao", None],
             "description": "diaria (padrão), meia (meia diária), hora ou producao. null usa o padrão do serviço."},
    "quantidade": {"type": ["number", "null"], "description": "Horas (tipo hora) ou quantidade produzida (tipo producao). null nos demais."},
}}


def _norm(value) -> str:
    text = unicodedata.normalize("NFD", str(value or "").lower())
    text = "".join(c for c in text if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]+", " ", text).strip()


def _tool(name, description, properties=None, required=None):
    properties = properties or {}
    return {"type": "function", "function": {"name": name, "description": description, "parameters": {
        "type": "object", "additionalProperties": False, "required": list(required if required is not None else properties),
        "properties": properties}}}


def _brl(value) -> str:
    txt = f"{abs(float(value)):,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return ("−" if float(value) < 0 else "") + "R$ " + txt


def _qty(value) -> str:
    v = float(value or 0)
    return (f"{v:,.2f}".rstrip("0").rstrip(".") if v % 1 else f"{v:,.0f}").replace(",", "X").replace(".", ",").replace("X", ".")


def _day(value, label="a data") -> date:
    try:
        return date.fromisoformat(str(value))
    except (TypeError, ValueError):
        raise ValueError(f"Informe {label} no formato AAAA-MM-DD.") from None


def _pick(options, name, what, label):
    """Acha um registro pelo nome; ambíguo ou ausente vira pergunta para o usuário."""
    q = _norm(name)
    if not q:
        raise ValueError(f"Pergunte qual {what}.")
    exact = [o for o in options if q in {_norm(x) for x in label(o)}]
    if len(exact) == 1:
        return exact[0]
    words = q.split()
    found = exact or [o for o in options if all(any(w == t or t.startswith(w) for t in " ".join(_norm(x) for x in label(o)).split()) for w in words)]
    if len(found) == 1:
        return found[0]
    names = ", ".join(label(o)[0] for o in (found or options)[:12])
    if found:
        raise ValueError(f"Tem mais de um {what} parecido com “{name}”: {names}. Pergunte ao usuário qual é.")
    raise ValueError(f"Não achei {what} “{name}”. Opções: {names or 'nenhuma cadastrada'}. Confirme com o usuário.")


class TeamPezinho:
    def __init__(self, db: Session, *, user, farm, season, thread_id: str, codes, today: date, can_prepare: bool = True):
        self.db, self.user, self.farm, self.season, self.thread_id, self.today = db, user, farm, season, thread_id, today
        self.org = user.organization_id
        self.access = TeamAccess.from_codes(codes)
        self.can_prepare = can_prepare
        self.card: dict | None = None

    # ------------------------------------------------------------ cadastros
    def _workers(self):
        return (self.db.query(TeamWorker).filter(TeamWorker.organization_id == self.org, TeamWorker.is_active.is_(True))
                .order_by(TeamWorker.name).all())

    def _services(self):
        return (self.db.query(LaborService).filter(LaborService.organization_id == self.org, LaborService.is_active.is_(True))
                .order_by(LaborService.name).all())

    def _plots(self):
        return self.db.query(Plot).filter(Plot.farm_id == self.farm.id).order_by(Plot.name).all()

    def _open_contracts(self):
        return (self.db.query(LaborContract).filter(LaborContract.farm_id == self.farm.id, LaborContract.status == "aberta")
                .order_by(LaborContract.name).all())

    def _worker(self, name):
        return _pick(self._workers(), name, "pessoa", lambda w: [w.display_name, w.name, w.nickname or w.name, w.name.split()[0]])

    def _plot_list(self, names):
        names = [n for n in (names or []) if str(n or "").strip()]
        if not names or any(_norm(n) in {"geral", "geral da fazenda", "fazenda"} for n in names):
            return []
        plots = self._plots()
        out = []
        for n in names:
            alias = _norm(n).replace("talhao ", "").replace("setor ", "")
            p = next((p for p in plots if _norm(p.name) in {_norm(n), alias} or _norm(p.name).replace("talhao ", "") == alias), None)
            out.append(p or _pick(plots, n, "talhão", lambda p: [p.name]))
        return list({p.id: p for p in out}.values())

    def _money(self, value):
        return round(float(value or 0), 2) if self.access.values else None

    # ------------------------------------------------------------ ferramentas
    def tools(self):
        if not self.access.view:
            return []
        out = [
            (_tool("equipe_listar", "Equipe e diárias: lista as pessoas ativas, os serviços, os talhões e as empreitas "
                   "abertas. Use para achar os nomes certos antes de consultar ou preparar um lançamento da equipe."), self.listar),
            (_tool("equipe_consultar_dia", "Equipe: quem trabalhou num dia, em qual serviço e onde.",
                   {"data": {"type": "string", "description": "AAAA-MM-DD"}}), self.consultar_dia),
            (_tool("equipe_consultar_periodo", "Equipe: resumo de um período (ex.: esta semana, este mês) por pessoa e por "
                   "talhão; pode filtrar por pessoa e por talhão. Com permissão de valores traz o custo por talhão.",
                   {"inicio": {"type": "string", "description": "AAAA-MM-DD"}, "fim": {"type": "string", "description": "AAAA-MM-DD"},
                    "pessoa": {"type": ["string", "null"]}, "talhao": {"type": ["string", "null"]}}), self.consultar_periodo),
            (_tool("equipe_consultar_empreitas", "Equipe: andamento das empreitas (medido, previsto, % e medições). "
                   "Sem nome traz as abertas.", {"nome": {"type": ["string", "null"]}}), self.consultar_empreitas),
        ]
        if self.access.values:
            out.append((_tool("equipe_saldo", "Equipe: quanto uma pessoa tem a receber (trabalhado a acertar menos vales). "
                              "Sem pessoa, lista quem tem saldo a receber e quem está devendo vale.",
                              {"pessoa": {"type": ["string", "null"]}}), self.saldo))
        if self.can_prepare and self.access.write:
            out.append((_tool(
                "equipe_preparar_dia", "Prepara o registro de um dia de trabalho da equipe para o usuário conferir num "
                "cartão. Não grava nada. Use os nomes de equipe_listar. Sem talhão, o custo vai para o geral da fazenda.",
                {"data": {"type": "string", "description": "AAAA-MM-DD"}, "servico": {"type": "string"},
                 "pessoas": {"type": "array", "minItems": 1, "maxItems": 60, "items": _PERSON},
                 "talhoes": {"type": "array", "items": {"type": "string"}},
                 "observacao": {"type": ["string", "null"]}}), self.preparar_dia))
            out.append((_tool(
                "equipe_preparar_medicao", "Prepara uma medição de empreita para o usuário conferir num cartão. Não grava. "
                "Empreita de um empreiteiro: use quantidade. Empreita paga a cada pessoa: use por_pessoa. Valor fechado: "
                "quantidade em % do serviço que ficou pronto.",
                {"empreita": {"type": "string"}, "data": {"type": "string", "description": "AAAA-MM-DD"},
                 "quantidade": {"type": ["number", "null"]},
                 "por_pessoa": {"type": ["array", "null"], "items": {"type": "object", "additionalProperties": False,
                                "required": ["nome", "quantidade"], "properties": {"nome": {"type": "string"}, "quantidade": {"type": "number"}}}},
                 "quem_mediu": {"type": ["string", "null"]}}), self.preparar_medicao))
        if self.can_prepare and self.access.advances:
            out.append((_tool(
                "equipe_preparar_vale", "Prepara um vale (adiantamento) para uma pessoa da equipe, para o usuário conferir "
                "num cartão. Não grava. O vale sai do caixa e é abatido no próximo acerto.",
                {"pessoa": {"type": "string"}, "valor": {"type": "number"}, "data": {"type": "string", "description": "AAAA-MM-DD"},
                 "forma": {"type": "string", "enum": ["PIX", "Dinheiro", "Transferência"]}}), self.preparar_vale))
        return out

    def listar(self):
        return {
            "pessoas": [{"nome": w.display_name, "tipo": w.kind} for w in self._workers()][:200],
            "servicos": [{"nome": s.name, "unidade": s.unit + (f" ({s.unit_label})" if s.unit_label else "")} for s in self._services()],
            "talhoes": [p.name for p in self._plots()],
            "empreitas_abertas": [c.name for c in self._open_contracts()],
            "voce_ve_valores": self.access.values,
        }

    def _entries(self, start, end):
        return (self.db.query(LaborEntry).filter(LaborEntry.farm_id == self.farm.id, LaborEntry.status != "cancelado",
                                                 LaborEntry.work_date >= start, LaborEntry.work_date <= end)
                .order_by(LaborEntry.work_date, LaborEntry.id).all())

    def _plot_names(self):
        return {p.id: p.name for p in self._plots()}

    def consultar_dia(self, data):
        day = _day(data)
        names = self._plot_names()
        rows = [{"pessoa": e.worker.display_name if e.worker else "", "servico": e.service.name if e.service else (e.notes or ""),
                 "forma": entries.KINDS.get(e.kind, e.kind), "quantidade": _qty(e.quantity) + (f" {e.unit_label}" if e.unit_label else ""),
                 "onde": ", ".join(names.get(a.plot_id, "Geral da fazenda") for a in e.allocations),
                 "valor": self._money(e.amount)} for e in self._entries(day, day)]
        return {"data": day.strftime("%d/%m/%Y"), "lancamentos": rows[:MAX_ROWS], "total": len(rows),
                "custo_do_dia": self._money(sum(float(e.amount) for e in self._entries(day, day)))}

    def consultar_periodo(self, inicio, fim, pessoa=None, talhao=None):
        start, end = _day(inicio, "o início"), _day(fim, "o fim")
        if end < start or (end - start).days > 400:
            raise ValueError("Confira o período (até um ano).")
        worker = self._worker(pessoa) if pessoa else None
        plot = self._plot_list([talhao])[0] if talhao and self._plot_list([talhao]) else None
        names = self._plot_names()
        people, per_plot = {}, {}
        for e in self._entries(start, end):
            if worker and e.worker_id != worker.id:
                continue
            allocs = [a for a in e.allocations if not plot or a.plot_id == plot.id]
            if plot and not allocs:
                continue
            p = people.setdefault(e.worker_id, {"pessoa": e.worker.display_name if e.worker else "", "dias": set(), "servicos": set(),
                                                "onde": set(), "valor": 0.0})
            p["dias"].add(e.work_date)
            p["servicos"].add(e.service.name if e.service else "outro")
            for a in allocs:
                where = names.get(a.plot_id, "Geral da fazenda")
                p["onde"].add(where)
                p["valor"] += float(a.amount)
                per_plot[where] = per_plot.get(where, 0.0) + float(a.amount)
        rows = [{"pessoa": p["pessoa"], "dias_trabalhados": len(p["dias"]), "servicos": sorted(p["servicos"]),
                 "onde": sorted(p["onde"]), "valor": self._money(p["valor"])} for p in people.values()]
        rows.sort(key=lambda r: -r["dias_trabalhados"])
        out = {"periodo": f"{start:%d/%m/%Y} a {end:%d/%m/%Y}", "pessoas": rows[:MAX_ROWS], "total_pessoas": len(rows)}
        if self.access.values:
            out["custo_por_talhao"] = {k: round(v, 2) for k, v in sorted(per_plot.items(), key=lambda x: -x[1])}
            out["custo_total"] = round(sum(per_plot.values()), 2)
        return out

    def consultar_empreitas(self, nome=None):
        rows = contracts.contracts_state(self.db, self.access, self.farm.id)
        if nome:
            q = _norm(nome)
            rows = [r for r in rows if q in _norm(r["name"]) or all(w in _norm(r["name"]) for w in q.split())]
        else:
            rows = [r for r in rows if r["status"] == "aberta"]
        return {"empreitas": [{
            "nome": r["name"], "situacao": r["status"], "servico": r["service"],
            "quem": r["contractor"]["name"] if r["contractor"] else ", ".join(p["name"] for p in r["people"]),
            "medido": r["done_txt"], "previsto": r["plan_txt"], "percentual": r["pct"], "falta": max(0.0, round(r["plan"] - r["done"], 3)),
            "onde": ", ".join(r["plots"]) or "Geral da fazenda", "valor_previsto": r["total"], "a_pagar": r["due"],
            "medicoes": [{"data": m["date"], "quantidade": m["qty_txt"], "situacao": m["state"], "valor": m["amount"]}
                         for m in r["measurements"][:8]],
        } for r in rows[:15]]}

    def saldo(self, pessoa=None):
        require(self.access, "values")
        if pessoa:
            w = self._worker(pessoa)
            b = balance(self.db, self.org, w.id)
            return {"pessoa": w.display_name, "trabalhado_a_acertar": round(b.worked_open, 2), "vales_em_aberto": round(b.advances_open, 2),
                    "a_receber": max(0.0, b.to_receive), "devendo": b.debt}
        rows = []
        for w in self._workers():
            b = balance(self.db, self.org, w.id)
            if abs(b.to_receive) >= 0.01:
                rows.append({"pessoa": w.display_name, "a_receber": max(0.0, b.to_receive), "devendo": b.debt})
        rows.sort(key=lambda r: -(r["a_receber"] + r["devendo"]))
        return {"pessoas": rows[:MAX_ROWS]}

    # ------------------------------------------------------------ rascunhos
    def _save(self, kind, payload, card):
        draft = prepare_action(self.db, user=self.user, farm=self.farm, season=self.season, thread_id=self.thread_id,
                               kind=kind, payload=payload)
        self.card = {"id": draft.id, "kind": kind, "state": "pending", **card}
        return {"aguardando_confirmacao": True, "resumo": card["title"], "linhas": card["lines"]}

    def _day_draft(self, p) -> entries.DayDraft:
        plots = {pl.id: pl for pl in self._plots()}
        targets = [alloc.Target(pid, area=float(plots[pid].area_hectares or 0)) for pid in p["plot_ids"] if pid in plots] or [alloc.Target(None)]
        return entries.DayDraft(
            farm_id=self.farm.id, day=date.fromisoformat(p["day"]), service_id=p["service_id"], targets=targets,
            people=[entries.Person(x["worker_id"], x["kind"], x["quantity"]) for x in p["people"]], notes=p.get("notes") or "",
        )

    def preparar_dia(self, data, servico, pessoas, talhoes=None, observacao=None):
        day = _day(data)
        if day > self.today:
            raise ValueError("O dia de trabalho não pode ser no futuro.")
        svc = _pick(self._services(), servico, "serviço", lambda s: [s.name])
        if svc.unit == "empreita":
            raise ValueError("Esse serviço é de empreita: registre como medição da empreita (equipe_preparar_medicao).")
        plots = self._plot_list(talhoes)
        people, seen = [], set()
        for x in pessoas or []:
            w = self._worker((x or {}).get("nome"))
            if w.id in seen:
                continue
            seen.add(w.id)
            kind = (x.get("tipo") or "").strip() or None
            if not kind:
                kind = "fixo" if w.kind == "fixo" else {"hora": "hora", "producao": "producao"}.get(svc.unit, "diaria")
            if kind not in {"diaria", "meia", "hora", "producao", "fixo"}:
                raise ValueError("Tipo de trabalho inválido.")
            qty = x.get("quantidade")
            if kind in {"hora", "producao"} and not qty:
                raise ValueError(f"Pergunte {'quantas horas' if kind == 'hora' else 'quanto'} {w.display_name} fez.")
            people.append({"worker_id": w.id, "kind": kind, "quantity": float(qty) if kind in {"hora", "producao"} else 1.0})
        if not people:
            raise ValueError("Pergunte quem trabalhou.")
        payload = {"day": day.isoformat(), "service_id": svc.id, "plot_ids": [p.id for p in plots], "people": people,
                   "notes": (observacao or "").strip()[:300]}
        pv = entries.preview_day(self.db, self.access, self.org, self._day_draft(payload))
        payload["expected_total"] = pv.total
        lines = [["Dia", day.strftime("%d/%m/%Y")], ["Serviço", svc.name], ["Onde", ", ".join(p.name for p in plots) or "Geral da fazenda"]]
        for ln in pv.lines:
            how = entries.KINDS.get(ln.kind, ln.kind) + (f" · {_qty(ln.quantity)} {ln.unit_label or ''}".rstrip() if ln.kind in {"hora", "producao"} else "")
            lines.append([ln.worker.display_name, how + (f" · {_brl(ln.amount)}" if self.access.values else "")])
        impact = [f"Custo do dia: {_brl(pv.total)}" + (f", dividido entre {len(plots)} talhões" if len(plots) > 1 else "")] if self.access.values else []
        impact.append("Entra no próximo acerto de cada pessoa.")
        card = {"title": f"Dia de trabalho · {len(pv.lines)} {'pessoa' if len(pv.lines) == 1 else 'pessoas'}", "lines": lines,
                "impact": impact, "warn": "; ".join(pv.warnings) or None, "ok_label": "Confirmar dia"}
        return self._save("team_day", payload, card)

    def preparar_medicao(self, empreita, data, quantidade=None, por_pessoa=None, quem_mediu=None):
        day = _day(data)
        c = _pick(self._open_contracts(), empreita, "empreita aberta", lambda c: [c.name])
        per = None
        if c.mode != "global":
            if not por_pessoa:
                raise ValueError("Esta empreita paga cada pessoa pelo que fez: pergunte quanto cada uma fez.")
            per = {}
            for x in por_pessoa:
                w = self._worker(x.get("nome"))
                per[str(w.id)] = float(x.get("quantidade") or 0)
        r = contracts.measure(self.db, self.access, self.org, self.farm.id, c.id, day=day, quantity=quantidade,
                              per_person=per, measured_by=quem_mediu or "", preview=True)
        unit = contracts.PCT if c.pay_mode == "fechado" else c.unit
        plan = r["plan"] if c.pay_mode == "medida" else 100
        pct = min(100, round(r["after"] / plan * 100)) if plan else 0
        lines = [["Empreita", c.name], ["Dia", day.strftime("%d/%m/%Y")], ["Medido agora", contracts.fmt_qty(r["quantity"], unit)],
                 ["Andamento", f"{contracts.fmt_qty(r['before'], unit)} → {contracts.fmt_qty(r['after'], unit)} ({pct}%)"]]
        if quem_mediu:
            lines.append(["Quem mediu", quem_mediu.strip()[:120]])
        for p in r["people"]:
            lines.append([p["name"], contracts.fmt_qty(p["quantity"], unit) + (f" · {_brl(p['amount'])}" if self.access.values else "")])
        impact = ([f"Valor desta medição: {_brl(r['amount'])}"] if self.access.values else []) + ["Entra no próximo acerto e no custo do talhão."]
        warn = None
        if r["over"]:
            warn = (f"Passa {contracts.fmt_qty(r['after'] - plan, unit)} do previsto. Ao confirmar, o previsto sobe para "
                    f"{contracts.fmt_qty(r['after'], unit)}.")
        payload = {"contract_id": c.id, "day": day.isoformat(), "quantity": quantidade, "per_person": per,
                   "measured_by": (quem_mediu or "").strip()[:120], "over": bool(r["over"])}
        return self._save("team_measure", payload, {"title": "Medição de empreita", "lines": lines, "impact": impact,
                                                    "warn": warn, "ok_label": "Confirmar medição"})

    def preparar_vale(self, pessoa, valor, data, forma="PIX"):
        day = _day(data)
        if day > self.today:
            raise ValueError("O vale não pode ser de um dia que ainda não chegou.")
        w = self._worker(pessoa)
        amount = round(float(valor or 0), 2)
        if not 0 < amount <= advances.MAX_ADVANCE:
            raise ValueError("Pergunte o valor do vale.")
        check = advances.check_advance(self.db, self.access, self.org, w.id, amount)
        account = finance_payables._default_account(self.db, self.farm.id)
        lines = [["Pessoa", w.display_name], ["Valor", _brl(amount)], ["Dia", day.strftime("%d/%m/%Y")],
                 ["Forma", forma], ["Sai da conta", account.account_name]]
        impact = [f"Saldo a receber: {_brl(check.balance_now)} → {_brl(check.balance_after)}",
                  "Sai do caixa agora e é abatido no próximo acerto."]
        warn = (f"O vale passa do saldo: {w.display_name} fica devendo {_brl(-check.balance_after)} para os próximos acertos."
                if check.over else None)
        payload = {"worker_id": w.id, "amount": amount, "day": day.isoformat(), "method": forma, "account_id": account.id,
                   "over": check.over}
        return self._save("team_advance", payload, {"title": "Vale para conferir", "lines": lines, "impact": impact,
                                                    "warn": warn, "ok_label": "Confirmar vale"})

    # ------------------------------------------------------------ confirmar
    def resolve(self, row: AssistantActionDraft, action: str) -> str:
        """Confirma ou descarta o rascunho. As regras da Equipe rodam de novo aqui."""
        if row.kind not in KINDS:
            raise ValueError("Este lançamento não está disponível nesta conversa.")
        status = "confirmed" if action == "confirmar" else "discarded"
        if not claim_action(self.db, draft_id=row.id, user=self.user, farm=self.farm, season=self.season,
                            thread_id=self.thread_id, status=status):
            raise ValueError("Este lançamento já foi processado ou passou do prazo de 30 minutos. Peça de novo ao Pezinho.")
        if status == "discarded":
            return "Tudo bem, descartei. Nada foi registrado."
        p = json.loads(row.payload_json)
        if row.kind == "team_day":
            saved = entries.confirm_day(self.db, self.access, self.org, self._day_draft(p), user_id=self.user.id,
                                        expected_total=p.get("expected_total") if self.access.values else None)
            return f"Dia registrado: {len(saved)} {'lançamento' if len(saved) == 1 else 'lançamentos'} em {date.fromisoformat(p['day']):%d/%m/%Y}."
        if row.kind == "team_measure":
            r = contracts.measure(self.db, self.access, self.org, self.farm.id, p["contract_id"], day=date.fromisoformat(p["day"]),
                                  quantity=p.get("quantity"), per_person=p.get("per_person"), measured_by=p.get("measured_by") or "",
                                  confirm_over=bool(p.get("over")), user_id=self.user.id)
            return "Medição registrada." + (" A empreita ficou completa." if r.get("complete") else "")
        advances.create_advance(self.db, self.access, organization_id=self.org, farm_id=self.farm.id, worker_id=p["worker_id"],
                                amount=p["amount"], day=date.fromisoformat(p["day"]), today=self.today, method=p.get("method") or "PIX",
                                account_id=p.get("account_id"), confirm_over_balance=bool(p.get("over")), user_id=self.user.id)
        return "Vale lançado. Ele será abatido no próximo acerto."


def card_state(db: Session, card: dict) -> str:
    """Estado atual do cartão: pendente, registrado, descartado ou expirado."""
    state = card.get("state") or "pending"
    if state != "pending":
        return state
    row = (db.query(AssistantActionDraft.status, AssistantActionDraft.expires_at)
           .filter(AssistantActionDraft.id == card.get("id")).first())
    if not row:
        return "expired"
    if row.status != "pending":
        return row.status if row.status in {"confirmed", "discarded"} else "expired"
    expires = row.expires_at if row.expires_at.tzinfo else row.expires_at.replace(tzinfo=timezone.utc)
    return "pending" if expires > datetime.now(timezone.utc) else "expired"

