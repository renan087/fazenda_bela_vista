/* Financiamentos rurais: a tela é desenhada a partir dos moldes em partials/rural_financings_view.html.
   `View` liga os moldes aos dados; `Component` guarda o estado e as regras da página. */
(function () {
'use strict';
const dataEl = document.getElementById('fr-data');
if (!dataEl) return;
const DATA = JSON.parse(dataEl.textContent), URL0 = '/gestao-financeira/financiamentos';

/* ---- ligação entre molde e dados ---- */
const READY = [];
const read = (scope, path) => path.split('.').reduce((o, k) => (o == null ? undefined : o[k]), scope);
const BIND = /\{\{\s*([\w.]+)\s*\}\}/g;
const fill = (scope, text) => text.replace(BIND, (m, p) => { const v = read(scope, p); return v == null ? '' : v; });
const sub = (scope, key, val) => { const o = Object.create(scope); o[key] = val; return o; };
function each(make, parent, before, list, as) {
  const mark = document.createComment(''), items = []; parent.insertBefore(mark, before);
  return { up(scope) { const l = read(scope, list) || []; while (items.length > l.length) items.pop().forEach((x) => x.rm()); l.forEach((v, i) => { const s = sub(scope, as, v); if (items[i]) items[i].forEach((x) => x.up(s)); else items[i] = make(mark, s); }); }, rm() { items.forEach((x) => x.forEach((y) => y.rm())); mark.remove(); } };
}
function kids(tpl, parent, before, scope) { const out = []; tpl.childNodes.forEach((n) => { const x = mount(n, parent, before, scope); if (x) out.push(x); }); return out; }
function element(tpl, parent, before, scope) {
  const el = tpl.cloneNode(false), dyn = []; let cur = scope, ref;
  Array.from(tpl.attributes).forEach((a) => {
    if (a.name[0] === '@') { el.removeAttribute(a.name); const p = a.value.replace(/[{}\s]/g, ''); el.addEventListener(a.name.slice(1), (e) => { const f = read(cur, p); if (f) f(e); }); }
    else if (a.name === 'ref') { el.removeAttribute('ref'); ref = a.value.replace(/[{}\s]/g, ''); }
    else if (a.name === 'x-for' || a.name === 'x-as') el.removeAttribute(a.name);
    else if (a.value.includes('{{')) { el.removeAttribute(a.name); dyn.push({ n: a.name, v: a.value, one: /^\{\{[^}]*\}\}$/.test(a.value), p: a.value.replace(/[{}\s]/g, ''), was: undefined }); }
  });
  parent.insertBefore(el, before); const inner = kids(tpl, el, null, scope);
  const me = {
    up(s) {
      cur = s; inner.forEach((x) => x.up(s));
      dyn.forEach((d) => {
        const v = d.one ? read(s, d.p) : fill(s, d.v);
        if (d.n === 'value' && 'value' in el && el.tagName !== 'OPTION' && el.tagName !== 'BUTTON') { const t = v == null ? '' : String(v); if (el.value !== t) el.value = t; return; }
        if (d.n === 'checked') { el.checked = !!v; return; }
        if (v === d.was) return; d.was = v;
        if (d.n === 'disabled' || d.n === 'multiple') el[d.n] = !!v; else if (v == null || (v === '' && d.n.startsWith('data-'))) el.removeAttribute(d.n); else el.setAttribute(d.n, String(v));
      });
    },
    rm() { inner.forEach((x) => x.rm()); if (ref) { const f = read(cur, ref); if (f) f(null); } el.remove(); }
  };
  me.up(scope); if (ref) { const f = read(scope, ref); if (f) READY.push(() => f(el)); }
  return me;
}
function mount(n, parent, before, scope) {
  if (n.nodeType === 3) {
    const raw = n.nodeValue; if (!raw.trim() && raw.includes('\n')) return null; const t = document.createTextNode(''); parent.insertBefore(t, before); const live = raw.includes('{{');
    const x = { up(s) { const v = live ? fill(s, raw) : raw; if (t.nodeValue !== v) t.nodeValue = v; }, rm() { t.remove(); } }; x.up(scope); return x;
  }
  if (n.nodeType !== 1) return null;
  if (n.localName === 'sc-if') {
    const mark = document.createComment(''), p = n.getAttribute('value').replace(/[{}\s]/g, ''); let on = null; parent.insertBefore(mark, before);
    const x = { up(s) { if (read(s, p)) { if (on) on.forEach((k) => k.up(s)); else on = kids(n, mark.parentNode, mark, s); } else if (on) { on.forEach((k) => k.rm()); on = null; } }, rm() { if (on) on.forEach((k) => k.rm()); mark.remove(); } }; x.up(scope); return x;
  }
  let x = null;
  if (n.localName === 'sc-for') x = each((mark, s) => kids(n, mark.parentNode, mark, s), parent, before, n.getAttribute('list').replace(/[{}\s]/g, ''), n.getAttribute('as'));
  else if (n.hasAttribute('x-for')) x = each((mark, s) => [element(n, mark.parentNode, mark, s)], parent, before, n.getAttribute('x-for'), n.getAttribute('x-as'));
  if (x) { x.up(scope); return x; }
  return element(n, parent, before, scope);
}
class View {
  setState(o) { Object.assign(this.state, typeof o === 'function' ? o(this.state) : o); if (this.due) return; this.due = true; queueMicrotask(() => this.draw()); }
  draw() {
    this.due = false; const v = this.renderVals();
    if (this.parts) this.parts.forEach((x) => x.up(v));
    else this.parts = ['fr-page', 'fr-layer'].reduce((l, id) => l.concat(kids(document.getElementById(id).content, document.getElementById(id + '-root'), null, v)), []);
    document.querySelectorAll('.fr').forEach((x) => x.toggleAttribute('data-busy', !!this.state.busy)); READY.splice(0).forEach((f) => f());
    document.documentElement.classList.toggle('fr-lock', !!document.querySelector('#fr-layer-root [aria-modal]')); this.componentDidUpdate();
  }
}

const TODAY = DATA.today;
const r2 = (n) => Math.round((n + Number.EPSILON) * 100) / 100;
const nf = (n) => r2(n).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const R = (n) => (n < 0 ? '- ' : '') + 'R$ ' + nf(Math.abs(n));
const P = (s) => Number(String(s || '').replace(/\D/g, '')) / 100;
const M = (s) => nf(P(String(s).slice(0, 18)));
const D = (s) => (s ? s.split('-').reverse().join('/') : 'sem data');
const days = (a, b) => Math.round((Date.parse(b) - Date.parse(a)) / 864e5) || 0;
const addM = (s, m) => { const [y, mo, d] = s.split('-').map(Number); const t = new Date(Date.UTC(y, mo - 1 + m, 1)); const l = new Date(Date.UTC(t.getUTCFullYear(), t.getUTCMonth() + 1, 0)).getUTCDate(); t.setUTCDate(Math.min(d, l)); return t.toISOString().slice(0, 10); };
const STEP = { mensal: 1, trimestral: 3, semestral: 6, anual: 12, unica: 0 };
const BANK = DATA.banks.reduce((o, b) => Object.assign(o, { [b.id]: b.name }), {});
const bankOf = (c) => BANK[c.bank] || c.bankName;
const HINT = { pronamp_custeio: 'Custeio da safra', funcafe: 'Só para café', moderfrota: 'Trator e máquinas', pronaf: 'Agricultura familiar', pca_inovagro: 'Irrigação e obras', cpr_livre: 'Dinheiro de giro' };
const LINES = DATA.refs.plano_safra.presets.map((p) => [p.short, HINT[p.key] || p.hint, p.purpose, p.default_frequency, p.default_installments, p.instrument, p.resource_origin, p.default_amortization, p.default_grace_months, p.key]).concat([['Outra linha', 'Preencho tudo', 'Custeio', 'anual', 1, DATA.instrs[0], DATA.origins[0], 'sac', 12, 'outro']]);
const OUTRA = LINES.length - 1;
/* taxas do Plano Safra e índices do dia da contratação */
const REFS = { [TODAY]: DATA.refs }; let IDX = {};
const useIdx = (b) => { IDX = {}; b.indexes.forEach((x) => { if (x.id !== 'Prefixada') IDX[x.id] = Number(x.rate_annual); }); };
useIdx(DATA.refs);
const rateOf = (dt, i) => { const b = REFS[dt], p = b && i < OUTRA && b.plano_safra.presets[i]; return p ? nf(p.rate_annual) : null; };
const eff4 = (rate, ix) => Math.round((ix > 0 ? ((1 + ix / 100) * (1 + rate / 100) - 1) * 100 : rate) * 1e4) / 1e4;
const effOf = (rate, idx) => eff4(rate, IDX[idx] || 0);
const rateT = (rate, idx) => nf(rate) + '% ao ano' + (idx ? ' + ' + idx : '');
const FREQ = { mensal: 'Todo mês', trimestral: 'A cada 3 meses', semestral: 'A cada 6 meses', anual: 'Todo ano', unica: 'Uma vez só' }, AMT = { sac: 'Vão diminuindo (SAC)', price: 'Quase iguais (Price)', bullet: 'Tudo no final', custom: 'Digitadas uma a uma' };
const dur = (m) => { const y = Math.floor(m / 12), k = m % 12, a = y ? y + (y > 1 ? ' anos' : ' ano') : '', b = k ? k + (k > 1 ? ' meses' : ' mês') : ''; return a && b ? a + ' e ' + b : a || b || '–'; };
const yf = (a, b) => { let t = 0, c = a; while (c < b) { const y = Number(c.slice(0, 4)), nx = String(y + 1).padStart(4, '0') + '-01-01', e = nx < b ? nx : b; t += days(c, e) / (y % 4 === 0 && (y % 100 !== 0 || y % 400 === 0) ? 366 : 365); c = e; } return t; };
const facOf = (a, b, rate) => Math.pow(1 + rate / 100, yf(a, b)) - 1;
const termsOf = (freq, base, rows) => { const g = rows.filter((r) => r.grace), l = rows[rows.length - 1]; return { g: g.length ? dur(g.length * STEP[freq]) : 'Sem carência', t: l ? dur(Math.max(1, Math.round(days(base, l.due) / 30.4375))) : '–', end: g.length ? g[g.length - 1].due : '' }; };
let uid = 100;
const sched = (o) => {
  const out = []; if (!(o.P > 0) || !o.first || !o.base) return out;
  const st = STEP[o.freq], n = o.freq === 'unica' ? 1 : Math.max(1, Math.min(120, o.n || 1)), i = o.rate / 100;
  const fac = (a, b) => facOf(a, b, o.rate);
  let cur = o.base, g0 = o.base, rem = o.P; const gr = [];
  if (st) for (let k = 1; k <= 60; k++) { const c = addM(o.first, -k * st); if (c <= o.base) break; if (days(o.base, c) >= Math.max(25, st * 15)) gr.unshift(c); }
  gr.forEach((g) => { const v = o.payGrace ? r2(rem * fac(cur, g)) : 0; out.push({ id: ++uid, grace: true, due: g, prin: 0, int: v, total: v }); if (o.payGrace) { cur = g; g0 = g; } });
  if (gr.length && !o.payGrace && o.mode === 'integral') { cur = gr[gr.length - 1]; rem = r2(rem * (1 + fac(o.base, cur))); }
  out.bal = rem;
  if (o.amort === 'bullet' || o.freq === 'unica') { const v = r2(rem * fac(cur, o.first)); out.push({ id: ++uid, k: 1, of: 1, due: o.first, prin: rem, int: v, total: r2(rem + v) }); return out; }
  const B = rem, rp = Math.pow(1 + i, st / 12) - 1, pmt = rp > 0 ? B * rp / (1 - Math.pow(1 + rp, -n)) : B / n;
  for (let k = 0; k < n; k++) {
    let due = addM(o.first, k * st); const last = k === n - 1; let int = r2(rem * fac(cur, due));
    let pr = last ? rem : o.amort === 'price' && o.mode !== 'proporcional' ? Math.max(0, pmt - int) : B / n;
    pr = r2(Math.min(rem, pr));
    if (o.mode === 'proporcional') int = r2(pr * fac(g0, due));
    if (o.amort === 'custom' && o.custom && o.custom[k] != null) pr = r2(Math.max(0, P(o.custom[k]) - int));
    if (o.amort === 'custom' && o.cdue && o.cdue[k]) due = o.cdue[k];
    out.push({ id: ++uid, k: k + 1, of: n, due, prin: pr, int, total: r2(pr + int) }); rem = Math.max(0, r2(rem - pr)); cur = due;
  }
  return out;
};
const recalc = (c) => {
  const rel = c.disb.filter((x) => x.done).map((x) => x.date).sort()[0]; let cur = rel || c.date, g0 = cur;
  const f = (a, b) => facOf(a, b, c.eff);
  let rem = r2(c.rows.reduce((s, r) => s + r.prin, 0));
  c.rows.forEach((r) => {
    if (r.paid) { rem = r2(rem - r.prin); cur = r.paidAt; if (r.grace) g0 = cur; return; }
    if (r.grace && !c.payGrace) { if (c.mode === 'integral') cur = r.due; return; }
    r.int = r2(c.mode === 'proporcional' && !r.grace ? r.prin * f(g0, r.due) : rem * f(cur, r.due));
    r.total = r2(r.prin + r.int); rem = r2(rem - r.prin); cur = r.due; if (r.grace) g0 = cur;
  });
};
const feeOf = (x) => r2((x.fee || 0));
const isRel = (c) => c.disb.some((x) => x.done);
const openR = (c) => c.rows.filter((r) => !r.paid && r.total > 0);
const owe = (c) => r2(openR(c).reduce((s, r) => s + r.total, 0));
const paidOf = (c) => r2(c.rows.filter((r) => r.paid).reduce((s, r) => s + r.total, 0) + (c.extra || 0));
const rowName = (r) => (r.grace ? 'Carência' : 'Parcela ' + r.k);
const when = (s) => { const n = days(TODAY, s); return n < 0 ? 'Atrasada, venceu ' + D(s) : n === 0 ? 'Vence hoje' : n <= 60 ? 'Vence em ' + n + (n === 1 ? ' dia' : ' dias') + ', ' + D(s) : 'Vence em ' + D(s); };
const status = (c) => !openR(c).length && c.disb.every((x) => x.done) ? ['done', 'Quitado'] : !isRel(c) ? ['info', 'Aguardando banco'] : openR(c).some((r) => r.due < TODAY) ? ['err', 'Parcela atrasada'] : c.disb.some((x) => !x.done) ? ['am', 'Liberado em parte'] : ['ok', 'Em dia'];
const autoT = (dt) => { const [y, m] = (dt || TODAY).split('-').map(Number), a = m >= 7 ? y : y - 1; return 'Financiamento ' + a + '/' + (a + 1); };
const blankW = () => ({ line: 0, cdue: {}, rateEd: false, principal: '0,00', rate: rateOf(TODAY, 0) || '0,00', date: TODAY, bank: '001', title: autoT(TODAY), titleEd: false, acc: (DATA.accs[0] || {}).id || 0, purpose: 'Custeio', number: '', instr: DATA.instrs[0], season: DATA.seasons[0], origin: DATA.origins[0], rel: 'liberado', relDate: TODAY, part: '0,00', nextDate: addM(TODAY, 1), pro: '0,00', iof: '0,00', tac: '0,00', feeMode: 'sep', freq: 'anual', n: '1', first: addM(TODAY, 12), payGrace: true, amort: 'sac', mode: 'integral', idx: '', custom: {}, guar: DATA.guars[0], ins: '', obs: '', files: [] });
const PFM = [['div', 'Quanto devo', 'Cada contrato com o valor pago e o que falta.', 'Proprietário e gestão', 'M4 20V11M10 20V5M16 20v-6M21 20H3'], ['par', 'Parcelas a vencer', 'O que vence no período, ano por ano.', 'Quem paga as contas', 'M4 6h16v14H4zM4 10h16M8 3v4M16 3v4'], ['pag', 'Pagamentos feitos', 'Tudo o que já foi pago ao banco, com a data e a conta.', 'Contador', 'M9 3h6v3H9zM8 4.5H5V21h14V4.5h-3M9 13.5l2 2 4-4'], ['con', 'Ficha de um contrato', 'Dados da cédula e todas as parcelas.', 'Banco e contador', 'M6 3h8l4 4v14H6zM14 3v4h4M9 12h6M9 16h6'], ['all', 'Relatório completo', 'Indicadores, gráfico, contratos, parcelas e pagamentos.', 'Gestão e proprietário', 'M12 3a9 9 0 1 0 9 9h-9zM16 3.6A9 9 0 0 1 20.4 8H16z']];
const PFD = { mod: 'div', scope: 'ab', cid: 0, per: '12', perP: 'ano', de: '', ate: '', split: true, sig: false, view: false, xls: false, only: false };
const perSaved = () => { try { const n = Number(localStorage.getItem('fr-per-page')); return [10, 30, 50, 100].includes(n) ? n : 10; } catch (e) { return 10; } };
const TABS = { parcelas: 'par', liberacoes: 'din', dinheiro: 'din', documentos: 'doc', cadastro: 'dad' }, TABU = { par: '', din: '?tab=dinheiro', doc: '?tab=documentos', dad: '?tab=cadastro' };
const formOf = (o) => { const f = new FormData(); f.append('csrf_token', DATA.csrf); Object.keys(o).forEach((k) => (Array.isArray(o[k]) ? o[k] : [o[k]]).forEach((v) => { if (v != null) f.append(k, v); })); return f; };
const send = async (url, o) => {
  let res, body = null;
  try { res = await fetch(URL0 + url, { method: 'POST', body: formOf(o), headers: { 'X-Requested-With': 'fetch', Accept: 'application/json' }, credentials: 'same-origin' }); } catch (e) { throw new Error('Sem conexão com a internet. Nada foi registrado, tente de novo.'); }
  try { body = await res.json(); } catch (e) { body = null; }
  if (!res.ok || !body || body.ok === false) throw new Error((body && body.error) || (res.status === 403 ? 'Você não tem permissão para isso ou a página ficou aberta muito tempo. Recarregue e tente de novo.' : 'Não deu para salvar agora. Recarregue a página e confira antes de tentar de novo.'));
  return body;
};
class Component extends View {
  constructor() { super(); const bt = DATA.boot; this.state = Object.assign({ cs: DATA.cs, ext: DATA.ext, accs: DATA.accs }, { busy: false, scr: bt.scr, cid: bt.cid || 0, tab: TABS[bt.tab] || 'par', filter: bt.filter || 'todos', purp: '', q: bt.q || '', pg: 1, per: perSaved(), menu: false, dr: null, f: {}, w: blankW(), step: 1, er: {}, toast: '', simM: 'simple', simL: false, cat: DATA.cats[0], prev: null, catO: '', catErr: '', sv: null, yBig: false, drag: false, ySel: 0, pdf: null }); this.sbar = (el) => { if (!el || !el.addEventListener) return; let t; const off = () => { clearTimeout(t); el.removeAttribute('data-mv'); }, on = () => { el.setAttribute('data-mv', ''); clearTimeout(t); t = setTimeout(off, 1000); }; el.addEventListener('scroll', on, { passive: true }); el.addEventListener('pointermove', on, { passive: true }); el.addEventListener('pointerleave', off); }; this.yrRef = (el) => { this.yrEl = el; }; this.yrRef2 = (el) => { this.yrEl2 = el; }; this.yrBtn = (el) => { this.yrB = el; }; this.foc = (el) => { if (el) el.focus(); this.dw = el; }; this.focM2 = (el) => { if (el) el.focus({ preventScroll: true }); }; this.focM = (el) => { this.md = el; if (el) { el.focus({ preventScroll: true }); this.zoom(true); } }; this.scM = (el) => { this.sc = el; if (el && el.animate) el.animate([{ opacity: 0 }, { opacity: 1 }], { duration: 380, easing: 'ease-out' }); }; }
  zoom(open, done) {
    const el = this.md; if (!el || !el.animate) { if (done) done(); return; }
    const calm = window.matchMedia('(prefers-reduced-motion: reduce)').matches, o = this.from || { x: 0, y: 0 };
    const small = calm ? { opacity: 0 } : { opacity: 0, transform: 'translate(calc(-50% + ' + o.x + 'px), calc(-50% + ' + o.y + 'px)) scale(.16)' };
    const big = calm ? { opacity: 1 } : { opacity: 1, transform: 'translate(-50%, -50%) scale(1)' };
    const fr = open ? (calm ? [small, big] : [small, { opacity: 1, offset: 0.3 }, big]) : [big, small];
    const a = el.animate(fr, { duration: calm ? 120 : open ? 560 : 320, easing: open ? 'cubic-bezier(.32,.72,0,1)' : 'cubic-bezier(.4,0,.2,1)', fill: open ? 'none' : 'forwards' });
    if (done) a.onfinish = done;
  }
  openList(e) { this.shutting = false; const b = e.currentTarget.getBoundingClientRect(); this.from = { x: Math.round(b.left + b.width / 2 - window.innerWidth / 2), y: Math.round(b.top + b.height / 2 - window.innerHeight / 2) }; this.setState({ simL: true }); }
  openBig(e) {
    if (this.state.yBig) return; this.shutting = false; const el = e.currentTarget.closest('.fr-sum>div') || e.currentTarget, b = el.getBoundingClientRect();
    this.from = { x: Math.round(b.left + b.width / 2 - window.innerWidth / 2), y: Math.round(b.top + b.height / 2 - window.innerHeight / 2) }; this.setState({ yBig: true });
  }
  shutList() {
    if (this.shutting) return; this.shutting = true;
    if (this.sc && this.sc.animate) this.sc.animate([{ opacity: 1 }, { opacity: 0 }], { duration: 300, easing: 'ease-in', fill: 'forwards' });
    this.zoom(false, () => { this.shutting = false; const big = this.state.yBig; this.setState({ simL: false, yBig: false }); const el = big ? this.yrB : this.dw; if (el) el.focus({ preventScroll: true }); });
  }
  componentDidUpdate() {
    const y = this.state.ySel, was = this.yWas || 0; if (y === was) return; this.yWas = y;
    const el = this.yrEl2 || this.yrEl; if (!el || !el.animate || window.matchMedia('(prefers-reduced-motion: reduce)').matches) return;
    el.animate([{ opacity: 0.2, transform: 'translateX(' + (y > was ? 14 : -14) + 'px)' }, { opacity: 1, transform: 'none' }], { duration: 340, easing: 'cubic-bezier(.32,.72,0,1)' });
  }
  say(t) { clearTimeout(this.tm); this.setState({ toast: t }); this.tm = setTimeout(() => this.setState({ toast: '' }), 4500); }
  // envia ao servidor e troca os dados da tela pelos que voltaram
  async post(url, o) { this.setState({ busy: true }); try { const b = await send(url, o); if (b.state) this.setState(b.state); return b; } finally { this.setState({ busy: false }); } }
  loadRefs(dt) {
    const put = (b) => { if (this.state.w.date !== dt) return; useIdx(b); this.setState((z) => { const w = Object.assign({}, z.w), v = rateOf(dt, w.line); if (!w.rateEd && v) w.rate = v; return { w }; }); };
    if (REFS[dt]) { put(REFS[dt]); return; } clearTimeout(this.rfT);
    this.rfT = setTimeout(() => fetch(URL0 + '/api/referencias?data=' + dt, { credentials: 'same-origin' }).then((x) => x.json()).then((b) => { REFS[dt] = b; put(b); }).catch(() => {}), 350);
  }
  data() { const s = this.state; return JSON.parse(JSON.stringify({ cs: s.cs, ext: s.ext, accs: s.accs })); }
  apply(type, d, f) {
    const s = this.data(), c = s.cs.find((x) => x.id === d.cid), a = (id) => s.accs.find((x) => x.id === id), v = P(f.val);
    const r = c.rows.find((x) => x.id === d.rid), x = c.disb.find((y) => y.id === d.did);
    const log = (o) => s.ext.push(Object.assign({ id: ++uid, cid: c.id }, o));
    if (type === 'pay') { Object.assign(r, { paid: true, paidAt: f.date, acc: f.acc, was: r.total, total: v }); a(f.acc).bal -= v; log({ key: 'p' + r.id, date: f.date, title: c.title + ', ' + rowName(r), acc: f.acc, amt: -v, kind: 'pay', obs: f.obs }); recalc(c); }
    if (type === 'undo') { a(r.acc).bal += r.total; s.ext = s.ext.filter((e) => e.key !== 'p' + r.id); r.paid = false; r.total = r2(r.prin + r.int); recalc(c); }
    if (type === 'rel') { if (!isRel(c)) { c.base = f.date; if (c.amort !== 'custom' && !c.extra && !c.rows.some((q) => q.paid)) c.rows = sched({ P: c.principal, rate: c.eff, freq: c.freq, n: c.n, first: c.first, amort: c.amort, base: f.date, payGrace: c.payGrace, mode: c.mode }); } x.done = true; x.date = f.date; const fee = feeOf(x); a(f.acc).bal += x.amt - fee; const net = c.feeMode === 'net'; log({ date: f.date, title: 'Dinheiro do financiamento, ' + c.title, acc: f.acc, amt: net ? x.amt - fee : x.amt, kind: 'loan' }); if (fee && !net) log({ date: f.date, title: 'Taxas e seguro, ' + c.title, acc: f.acc, amt: -fee, kind: 'fee' }); }
    if (type === 'extra') { let m = v; for (let i = c.rows.length - 1; i >= 0 && m > 0; i--) { const q = c.rows[i]; if (q.paid || q.grace) continue; const t = Math.min(m, q.prin); q.prin = r2(q.prin - t); m = r2(m - t); } c.rows = c.rows.filter((q) => q.paid || q.grace || q.prin > 0); if (!c.rows.some((q) => !q.paid && !q.grace)) c.rows = c.rows.filter((q) => q.paid); c.extra = r2(c.extra + v); a(f.acc).bal -= v; log({ date: f.date, title: 'Adiantamento, ' + c.title, acc: f.acc, amt: -v, kind: 'pay', obs: f.obs }); recalc(c); }
    if (type === 'del') { s.ext.filter((e) => e.cid === c.id).forEach((e) => { a(e.acc).bal -= e.amt; }); s.ext = s.ext.filter((e) => e.cid !== c.id); s.cs = s.cs.filter((y) => y.id !== c.id); }
    s.accs.forEach((y) => { y.bal = r2(y.bal); }); return s;
  }
  open(type, o) { const c = this.state.cs.find((x) => x.id === (o && o.cid)); this.setState({ menu: false, dr: Object.assign({ type }, o), cid: c ? c.id : this.state.cid, f: Object.assign({ date: TODAY, acc: c ? c.acc : 1, val: '0,00', desc: false, name: '', bank: '', ag: '', num: '', obs: '', err: '' }, o && o.f) }); }
  pay(c, r) { if (DATA.can) this.open('pay', { cid: c.id, rid: r.id, f: { val: nf(r.total) } }); }
  go(scr, o) { const back = o && o.back; this.setState(Object.assign({ scr, dr: null, menu: false, yBig: false, er: {} }, o, { back: undefined })); const s = this.state, url = URL0 + (scr === 'det' ? '/' + s.cid + (TABU[s.tab] || '') : scr === 'edit' ? '/' + s.cid + '/editar' : scr === 'wiz' ? '/novo' : ''); if (!back && url !== location.pathname + location.search) history.pushState({}, '', url); const c = s.cs.find((x) => x.id === s.cid); const tt = { list: 'Financiamentos rurais', wiz: 'Novo financiamento', edit: 'Editar contrato' }[scr] || (c && c.title) || 'Financiamento', hd = document.querySelector('.hd-title h2'); document.title = tt; if (hd) hd.textContent = tt; window.scrollTo(0, 0); }
  // endereço aberto direto ou pelos botões voltar e avançar do navegador
  route() {
    const p = location.pathname.slice(URL0.length).split('/').filter(Boolean), c = this.state.cs.find((x) => String(x.id) === p[0]), tab = TABS[new URLSearchParams(location.search).get('tab')] || 'par';
    if (p[0] === 'novo' && DATA.can) this.go('wiz', { w: blankW(), step: 1, back: true });
    else if (c && p[1] === 'editar' && DATA.can) { this.go('edit', { cid: c.id, w: this.toW(c), back: true }); this.loadRefs(c.date); }
    else if (c) this.go('det', { cid: c.id, tab, back: true }); else this.go('list', { back: true });
  }
  fees(w) { return r2(P(w.pro) + P(w.iof) + P(w.tac)); }
  effW(w) { const s = w.snap; return s && s.idx === w.idx && s.date === w.date ? eff4(P(w.rate), s.r) : effOf(P(w.rate), w.idx); }
  wOpts(w) { return { P: P(w.principal), rate: this.effW(w), freq: w.freq, n: parseInt(w.n, 10) || 0, first: w.first, base: w.rel === 'aguardando' ? w.date : w.relDate, payGrace: w.payGrace, mode: w.mode, amort: w.amort, custom: w.custom, cdue: w.cdue }; }
  take(e) {
    e.preventDefault(); const l = Array.from((e.dataTransfer ? e.dataTransfer.files : e.target.files) || []), ok = l.filter((x) => x.size <= 15728640 && (/^image\//.test(x.type) || /\.(pdf|xlsx?|jpe?g|png|webp|heic)$/i.test(x.name)));
    this.setState({ drag: false }); const other = this.state.cat === 'Outro', ds = this.state.catO.trim(); if (e.target && e.target.type === 'file') e.target.value = '';
    if (other && !ds && l.length) { this.setState({ catErr: 'Escreva do que se trata e anexe o arquivo de novo.' }); return []; }
    if (ok.length < l.length) this.say('Alguns arquivos ficaram de fora. Use PDF, foto ou Excel de até 15 MB.');
    return ok.map((x) => ({ file: x, n: x.name, cat: other ? ds : this.state.cat }));
  }
  info(c, accN) {
    const t = termsOf(c.freq, c.base || c.date, c.rows), np = c.rows.filter((r) => !r.grace).length;
    return [['Nome', c.title || 'Sem nome'], ['Linha de crédito', c.line], ['Banco', bankOf(c)], ['Conta usada no SiSFarm', accN], ['Assinado em', D(c.date)], ['Valor contratado', R(c.principal)], ['Taxa', rateT(c.rate, c.idx)], ['Taxa com o índice', nf(c.eff) + '% ao ano'], ['Finalidade', c.purpose], ['Número do contrato', c.number || 'Não informado'], ['Tipo de documento', c.instr], ['Origem dos recursos', c.origin], ['Safra', c.season || 'Não informada'], ['Parcelas', np + (np === 1 ? ' parcela' : ' parcelas')], ['Vencimentos', FREQ[c.freq]], ['Primeira parcela', D(c.first)], ['Carência', t.g], ['Juros na carência', t.end ? (c.payGrace ? 'Pagos durante a carência' : 'Somados às parcelas') : 'Não se aplica'], ['Prazo total', t.t], ['Cobrança dos juros', c.mode === 'integral' ? 'Sobre tudo que falta pagar' : 'Proporcional à parcela'], ['Como são as parcelas', AMT[c.amort]], ['Garantia', c.guar || 'Não informada'], ['Seguro ou Proagro', c.ins || 'Não informado'], ['Observação', c.obs || 'Nenhuma']].map(([l, v]) => ({ l, v }));
  }
  relNow(w) { return w.rel === 'liberado' ? P(w.principal) : w.rel === 'parte' ? P(w.part) : 0; }
  check(step) {
    const w = this.state.w, e = {};
    if (step === 1) { if (!w.date) e.date = 'Escolha o dia da assinatura.'; if (!(P(w.principal) > 0)) e.principal = 'Digite o valor que está na cédula.'; if (!w.acc) e.acc = 'Escolha ou cadastre uma conta.'; }
    if (step === 2) { if (w.rel !== 'aguardando' && (!w.relDate || w.relDate < w.date)) e.relDate = 'O dinheiro não pode ter caído antes da assinatura (' + D(w.date) + ').'; if (w.rel === 'parte' && !(P(w.part) > 0 && P(w.part) < P(w.principal))) e.part = 'Digite um valor menor que o total financiado.'; if (this.fees(w) > 0 && this.fees(w) >= (w.rel === 'aguardando' ? P(w.principal) : this.relNow(w))) e.fee = 'As taxas não podem passar do valor liberado.'; }
    if (step === 3) { if (w.freq !== 'unica' && !((parseInt(w.n, 10) || 0) >= 1 && parseInt(w.n, 10) <= 120)) e.n = 'Use um número de 1 a 120.'; if (!w.first || w.first <= this.wOpts(w).base) e.first = 'Escolha uma data depois de ' + D(this.wOpts(w).base) + '.'; const rows = sched(this.wOpts(w)), dif = r2((rows.bal || 0) - rows.reduce((s, r) => s + r.prin, 0)); if (w.amort === 'custom' && Math.abs(dif) >= 0.01) e.sum = (dif > 0 ? 'Faltam ' : 'Sobram ') + R(Math.abs(dif)) + ' para fechar o valor financiado. Ajuste os totais.'; }
    this.setState({ er: e }); return !Object.keys(e).length;
  }
  save() {
    if (this.state.sv) return;
    for (let i = 1; i <= 3; i++) if (!this.check(i)) { this.setState({ step: i }); return; }
    const w = this.state.w, n = sched(this.wOpts(w)).filter((r) => r.total > 0).length, got = this.relNow(w) > 0, ps = n + (n === 1 ? ' parcela' : ' parcelas');
    const sv = { n: 0, out: false, name: w.title.trim() || autoT(w.date), steps: ['Guardando o contrato', got ? 'Lançando o dinheiro no Extrato' : 'Anotando a previsão do banco', got ? 'Colocando ' + ps + ' no Contas a pagar' : 'Montando ' + ps + (n === 1 ? ' prevista' : ' previstas')] };
    const up = (o) => this.setState((z) => (z.sv ? { sv: Object.assign({}, z.sv, o) } : {})), wait = (ms) => new Promise((ok) => setTimeout(ok, ms));
    this.setState({ sv });
    (async () => {
      const t0 = Date.now(), req = send('', Object.assign(this.fields(w), { release_status: { liberado: 'liberado', parte: 'tranches', aguardando: 'aguardando' }[w.rel], release_date: w.rel === 'aguardando' ? w.nextDate : w.relDate, tranche1_amount: w.rel === 'parte' ? w.part : '', tranche2_date: w.nextDate, fee_proagro: w.pro, fee_iof: w.iof, fee_tac: w.tac, fee_mode: w.feeMode === 'net' ? 'net' : 'separate', attachments: w.files.map((x) => x.file), doc_categories_json: JSON.stringify(w.files.map((x) => x.cat)) }));
      let b, live = true; [[850, 1], [1700, 2]].forEach(([ms, n]) => setTimeout(() => { if (live) up({ n }); }, ms));
      try { b = await req; } catch (e) { live = false; this.setState({ sv: null, er: { save: e.message } }); this.say(e.message); return; }
      await wait(Math.max(0, 2550 - (Date.now() - t0))); up({ n: 3 }); await wait(1450);
      this.setState(Object.assign({ pg: 1 }, b.state)); DATA.accs = b.state.accs; this.go('det', { cid: b.id, tab: 'par', w: blankW(), step: 1 }); up({ out: true }); await wait(500); this.setState({ sv: null });
    })();
  }
  // campos iguais no cadastro e na edição
  fields(w) {
    const l = LINES[w.line];
    return { title: w.title.trim(), line_key: l[9], line_name: w.lineName || l[0], resource_origin: w.origin, purpose: w.purpose, instrument: w.instr, contract_number: w.number.trim(), contract_bank_code: w.bank, finance_account_id: w.acc || '', season_label: w.season, contract_date: w.date, principal: w.principal, rate_annual: w.rate, indexer: w.idx || 'Prefixada', frequency: w.freq, installments_count: parseInt(w.n, 10) || 1, first_due_date: w.first, amortization: w.amort === 'custom' ? 'personalizado' : w.amort, interest_during_grace: w.payGrace ? '1' : '0', interest_calc_mode: w.mode, guarantee_type: w.guar, guarantee_detail: w.obs.trim(), insurance_info: w.ins.trim(),
      custom_schedule_json: w.amort === 'custom' && w.freq !== 'unica' ? JSON.stringify(sched(this.wOpts(w)).filter((x) => !x.grace).map((x) => ({ due_date: x.due, amount: x.total }))) : '' };
  }
  locked(c) { return c.locked; }
  toW(c) {
    const rel = c.disb.filter((x) => x.done).map((x) => x.date).sort()[0], w = Object.assign(blankW(), { line: Math.max(0, LINES.findIndex((l) => l[9] === c.lineKey)), lineName: c.lineName, snap: { idx: c.idx, date: c.date, r: c.idxR }, rateEd: true, titleEd: true, title: c.title, principal: nf(c.principal), rate: nf(c.rate), rel: rel ? 'liberado' : 'aguardando', relDate: rel || c.date, files: [], n: String(c.n || 1), ins: c.ins });
    ['date', 'bank', 'acc', 'purpose', 'number', 'instr', 'season', 'origin', 'idx', 'freq', 'first', 'payGrace', 'mode', 'amort', 'guar', 'obs'].forEach((k) => { w[k] = c[k]; });
    if (c.amort === 'custom') c.rows.filter((r) => !r.grace).forEach((r) => { w.custom[r.k - 1] = nf(r.total); w.cdue[r.k - 1] = r.due; }); return w;
  }
  eW(w, c) { const o = this.toW(c); return Object.assign({}, w, { rel: o.rel, relDate: o.rel === 'liberado' ? o.relDate : w.date }); }
  moneyCh(w, c) { const o = this.toW(c), k = ['principal', 'rate', 'idx', 'date', 'freq', 'n', 'first', 'payGrace', 'mode', 'amort', 'custom', 'cdue']; return !this.locked(c) && k.some((x) => JSON.stringify(o[x]) !== JSON.stringify(w[x])); }
  editErr(w0, c) {
    const e = {}; if (!this.moneyCh(w0, c)) return e;
    const w = this.eW(w0, c), o = this.wOpts(w), got = c.disb.filter((x) => x.done), pend = c.disb.filter((x) => !x.done), last = pend.length ? pend[pend.length - 1] : got[got.length - 1], rest = r2(c.principal - last.amt + feeOf(last));
    if (!(o.P > 0)) e.principal = 'Digite o valor que está na cédula.'; else if (o.P <= rest) e.principal = 'O valor precisa ser maior que ' + R(rest) + ', já comprometido com o que foi liberado e com taxas.';
    if (!w.date) e.date = 'Escolha o dia da assinatura.'; else if (got.length && w.date > w.relDate) e.date = 'Não pode ser depois do dia em que o dinheiro caiu (' + D(w.relDate) + ').';
    if (w.freq !== 'unica' && !(o.n >= 1 && o.n <= 120)) e.n = 'Use um número de 1 a 120.';
    if (!w.first || w.first <= o.base) e.first = 'Escolha uma data depois de ' + D(o.base) + '.';
    const rows = sched(o), dif = r2((rows.bal || 0) - rows.reduce((t, x) => t + x.prin, 0)); if (w.amort === 'custom' && Math.abs(dif) >= 0.01) e.sum = (dif > 0 ? 'Faltam ' : 'Sobram ') + R(Math.abs(dif)) + ' para fechar o valor financiado. Ajuste os totais.';
    return e;
  }
  edited(w0, cid) {
    const s = this.data(), c = s.cs.find((x) => x.id === cid), money = this.moneyCh(w0, c), w = this.eW(w0, c);
    ['bank', 'acc', 'purpose', 'number', 'instr', 'season', 'origin', 'guar', 'obs'].forEach((k) => { c[k] = w[k]; });
    c.title = w.title.trim() || autoT(w.date || c.date); if (LINES[w.line][9] !== c.lineKey) c.line = LINES[w.line][0]; c.ins = w.ins;
    if (money) {
      const o = this.wOpts(w), diff = r2(o.P - c.principal), pend = c.disb.filter((x) => !x.done), last = pend.length ? pend[pend.length - 1] : c.disb[c.disb.length - 1];
      if (diff) { last.amt = r2(last.amt + diff); if (last.done) { const e = s.ext.filter((x) => x.cid === cid && x.kind === 'loan' && x.date === last.date).pop(); if (e) { e.amt = r2(e.amt + diff); const a = s.accs.find((x) => x.id === e.acc); a.bal = r2(a.bal + diff); } } }
      pend.forEach((x) => { if (w.date && x.date < w.date) x.date = w.date; });
      ['date', 'idx', 'freq', 'first', 'payGrace', 'mode', 'amort'].forEach((k) => { c[k] = w[k]; });
      Object.assign(c, { principal: o.P, eff: o.rate, rate: P(w.rate), n: o.n, base: o.base, rows: sched(o) });
    }
    return s;
  }
  editImp(w, c) {
    const s = this.edited(w, c.id), z = s.cs.find((x) => x.id === c.id), an = (x) => (s.accs.find((a) => a.id === x.acc) || {}).name, A = this.info(c, an(c)), B = this.info(z, an(z)), out = [];
    A.forEach((x, i) => { if (x.v !== B[i].v && !(x.l === 'Taxa com o índice' && !c.idx && !z.idx)) out.push({ l: x.l, a: x.v, b: B[i].v }); });
    if (owe(c) !== owe(z)) out.push({ l: 'Falta pagar neste contrato', a: R(owe(c)), b: R(owe(z)) });
    s.accs.forEach((a) => { const b = this.state.accs.find((x) => x.id === a.id); if (b.bal !== a.bal) out.push({ l: 'Saldo, ' + a.name, a: R(b.bal), b: R(a.bal) }); });
    return out;
  }
  view(c) {
    const st = status(c), o = openR(c), n = o[0], rel = isRel(c), done = c.rows.filter((r) => r.paid && r.total > 0).length, tot = done + o.length, pd = paidOf(c), ow = owe(c);
    return { id: c.id, code: c.bank, title: c.title, sub: bankOf(c) + ', ' + c.line + (c.number ? ', ' + c.number : ''), tone: st[0], status: st[1], nextVal: n ? R(n.total) : 'Nada a pagar', nextWhen: n ? (rel ? when(n.due) : 'Previsto para ' + D(n.due)) : 'Tudo pago', owe: R(ow), oweT: rel ? 'Falta pagar' : 'Previsão a pagar', oweLabel: ow > 0 ? (rel ? 'Falta ' : 'Previsto ') + R(ow) : 'Quitado', prog: done + ' de ' + tot + ' pagas', pct: pd + ow > 0 ? Math.round(pd / (pd + ow) * 100) : 100 };
  }
  // prévia do relatório, montada no servidor com os mesmos dados do arquivo
  preview(qs) {
    if (this.pvQ === qs) return; this.pvQ = qs; clearTimeout(this.pvT);
    this.pvT = setTimeout(() => fetch(URL0 + '/relatorio/previa?' + qs, { credentials: 'same-origin' }).then((x) => { if (!x.ok) throw new Error(); return x.json(); }).catch(() => ({ error: 'Não deu para montar a prévia. Confira a internet.' })).then((b) => { if (this.pvQ === qs) this.setState({ prev: Object.assign({ qs }, b) }); }), 220);
  }
  renderVals() {
    const s = this.state, w = s.w, f = s.f, set = (o) => this.setState(o), setW = (o) => this.setState((z) => ({ w: Object.assign({}, z.w, o), er: {} })), setF = (o) => this.setState((z) => ({ f: Object.assign({}, z.f, o, { err: '' }) }));
    const is = {}; ['list', 'det', 'wiz', 'edit'].forEach((x) => { is[x] = s.scr === x; });
    const live = s.cs.filter(isRel), all = [];
    live.forEach((c) => openR(c).forEach((r) => all.push({ c, r }))); all.sort((a, b) => (a.r.due < b.r.due ? -1 : 1));
    const oweT = r2(live.reduce((t, c) => t + owe(c), 0)), paidT = r2(live.reduce((t, c) => t + paidOf(c), 0)), nx = all[0], ym = {};
    all.forEach(({ r }) => { const y = r.due.slice(0, 4); ym[y] = ym[y] || [0, 0]; ym[y][0] += r.prin; ym[y][1] += r.int; });
    const mx = Math.max(1, ...Object.values(ym).map((v) => v[0] + v[1]));
    const wait = []; s.cs.forEach((c) => c.disb.forEach((x) => { if (!x.done && days(TODAY, x.date) <= 15) wait.push({ amt: R(x.amt), title: c.title, date: D(x.date), go: () => this.open('rel', { cid: c.id, did: x.id }) }); }));
    const yk = Object.keys(ym).map(Number), ys = []; if (yk.length) for (let y = Math.min(...yk); y <= Math.max(...yk); y++) ys.push(y);
    const yi = Math.max(0, ys.indexOf(s.ySel)), sy = ys[yi], yv = (y) => ym[y] || [0, 0], N = ys.length, posY = (q) => 'clamp(24px, ' + ((q + 0.5) / N * 100).toFixed(2) + '%, calc(100% - 24px))', pickY = (q) => { const y = ys[Math.max(0, Math.min(N - 1, q))]; if (y !== sy) set({ ySel: y }); };
    const yr = { has: N > 0, y: sy ? 'Vence em ' + sy : 'Nada a vencer', n: sy, t: R(yv(sy)[0] + yv(sy)[1]), a: R(yv(sy)[0]), b: R(yv(sy)[1]), i: yi, max: Math.max(0, N - 1), pos: posY(yi), say: sy + ', ' + R(yv(sy)[0] + yv(sy)[1]), key: (e) => pickY(Number(e.target.value)), move: (e) => { const b = e.currentTarget.getBoundingClientRect(); pickY(Math.floor((e.clientX - b.left) / b.width * N)); },
      ticks: ys.map((y, q) => ({ y, pos: posY(q), q })).filter((x) => N <= 6 || ([0, Math.floor((N - 1) / 2), N - 1].includes(x.q) && Math.abs(x.q - yi) / N > 0.15)) };
    const yl = all.filter((x) => Number(x.r.due.slice(0, 4)) === sy), pk = ys.reduce((b, y) => (yv(y)[0] + yv(y)[1] > yv(b)[0] + yv(b)[1] ? y : b), ys[0]), yT = yv(sy)[0] + yv(sy)[1];
    Object.assign(yr, { open: (e) => { if (N) this.openBig(e); }, shut: () => this.shutList(), esc: (e) => { if (e.key === 'Escape') this.shutList(); }, enter: (e) => { if (e.key === 'Enter') this.openBig(e); }, drag: (e) => { if (e.buttons) yr.move(e); },
      peak: pk === sy ? 'É o ano mais pesado' : 'Ano mais pesado: ' + pk, share: oweT ? nf(yT / oweT * 100) + '%' : '0,00%', left: R(all.filter((x) => Number(x.r.due.slice(0, 4)) > sy).reduce((t, x) => t + x.r.prin, 0)), listT: yl.length === 0 ? 'Nenhuma parcela neste ano' : yl.length === 1 ? '1 parcela neste ano' : yl.length + ' parcelas neste ano',
      list: yl.map(({ c: a, r }) => ({ code: a.bank, title: a.title, sub: rowName(r) + ', vence em ' + D(r.due), val: R(r.total), open: () => this.go('det', { cid: a.id, tab: 'par' }) })) });
    const years = ys.map((y) => ({ on: y === sy ? 'on' : '', a: yv(y)[0] / mx * 96, b: yv(y)[1] / mx * 96 }));
    const k = { owe: R(oweT), paid: R(paidT), pct: oweT + paidT ? Math.round(paidT / (oweT + paidT) * 100) : 0, hasNext: !!nx, noNext: !nx, nextVal: nx ? R(nx.r.total) : '', nextWhen: nx ? when(nx.r.due) + '.' : '', nextName: nx ? nx.c.title : '', nextPay: () => nx && this.pay(nx.c, nx.r), wait, years, yr };
    const FT = { todos: () => true, and: (c) => isRel(c) && status(c)[1] !== 'Quitado', lib: (c) => c.disb.some((x) => !x.done), qui: (c) => status(c)[1] === 'Quitado' };
    const filters = [['todos', 'Todos'], ['and', 'Em andamento'], ['lib', 'A liberar'], ['qui', 'Quitados']].map(([id, label]) => ({ label, n: s.cs.filter(FT[id]).length, on: s.filter === id, pick: () => set({ filter: id, pg: 1 }) }));
    const found = s.cs.filter((c) => FT[s.filter](c) && (!s.purp || c.purpose === s.purp) && (c.title + ' ' + c.line + ' ' + bankOf(c) + ' ' + c.number).toLowerCase().includes(s.q.trim().toLowerCase()));
    const pgN = Math.max(1, Math.ceil(found.length / s.per)), pgC = Math.min(Math.max(1, s.pg), pgN), pg0 = (pgC - 1) * s.per, toPg = (n) => () => set({ pg: n });
    const pgL = []; Array.from({ length: pgN }, (_, i) => i + 1).filter((n) => pgN <= 7 || n === 1 || n === pgN || Math.abs(n - pgC) <= 1).forEach((n, i, a) => { if (i && n - a[i - 1] > 1) pgL.push({ gap: true, btn: false }); pgL.push({ gap: false, btn: true, n, cls: n === pgC ? 'now' : '', cur: n === pgC ? 'page' : 'false', say: 'Página ' + n, pick: toPg(n) }); });
    const pgr = { has: found.length > 0, many: pgN > 1, range: (pg0 + 1) + '–' + Math.min(pg0 + s.per, found.length), total: found.length + (found.length === 1 ? ' contrato' : ' contratos'), first: pgC === 1, last: pgC === pgN, prev: toPg(pgC - 1), next: toPg(pgC + 1), nums: pgL, size: String(s.per), setSize: (e) => { const per = Number(e.target.value); try { localStorage.setItem('fr-per-page', String(per)); } catch (x) { /* sem armazenamento */ } set({ per, pg: 1 }); } };
    const rows = found.slice(pg0, pg0 + s.per).map((c) => Object.assign(this.view(c), { sel: s.dr && s.dr.type === 'peek' && s.cid === c.id ? 'sel' : '', peek: () => this.open('peek', { cid: c.id }) }));
    const acc = (id) => s.accs.find((a) => a.id === id) || { name: 'Conta não informada', bal: 0 };
    const c = s.cs.find((x) => x.id === s.cid); let d = { rows: [], disb: [], ext: [], docs: [], info: [] };
    const extV = (e) => ({ title: e.title, sub: D(e.date) + ', ' + acc(e.acc).name + (e.obs ? ', ' + e.obs : ''), val: (e.amt > 0 ? '+ ' : '') + R(e.amt), fin: !!e.cid, open: () => this.go('det', { cid: e.cid, tab: 'din' }) });
    if (c) {
      const rel = isRel(c), n = openR(c)[0], pend = c.disb.find((x) => !x.done), ex = s.ext.filter((e) => e.cid === c.id).sort((a, b) => (a.date < b.date ? 1 : -1));
      d = Object.assign(this.view(c), { principal: R(c.principal), released: R(c.disb.filter((x) => x.done).reduce((t, x) => t + x.amt, 0)), interest: R(c.rows.reduce((t, r) => t + r.int, 0)), rate: rateT(c.rate, c.idx), grace: termsOf(c.freq, c.date, c.rows).g, acc: acc(c.acc).name,
        canPay: DATA.can && rel && !!n, canRel: DATA.can && !!pend && (!rel || days(TODAY, pend.date) <= 15), pay: () => n && this.pay(c, n), rel: () => pend && this.open('rel', { cid: c.id, did: pend.id }), extra: () => this.open('extra', { cid: c.id }), noExtra: !rel || !n, del: () => this.open('del', { cid: c.id }), full: () => this.go('det', { tab: 'par' }),
        payNote: rel ? 'Pagou aqui ou no Contas a pagar, vale nos dois lugares.' : 'Previsão. Entra no Contas a pagar quando o dinheiro cair na conta.',
        rows: c.rows.map((r, i) => ({ bal: R(c.rows.slice(i + 1).reduce((t, x) => t + x.prin, 0) + (r.paid ? c.extra || 0 : 0)), label: rowName(r), due: D(r.due), prin: r.prin > 0 ? R(r.prin) : '–', int: R(r.int), total: R(r.total), cls: n && rel && r.id === n.id ? 'nx' : '', canPay: DATA.can && rel && !r.paid && r.total > 0, paid: !!r.paid, paidAt: D(r.paidAt), info: r.paid ? '' : !rel ? 'Previsto' : r.total > 0 ? (DATA.can ? '' : 'A vencer') : 'Sem cobrança', pay: () => this.pay(c, r), undo: () => this.open('undo', { cid: c.id, rid: r.id }) })),
        disb: c.disb.map((x) => ({ label: x.label, when: x.done ? 'Caiu na conta em ' + D(x.date) : 'Previsto para ' + D(x.date), amt: R(x.amt), fee: R(feeOf(x)), net: R(x.amt - feeOf(x)), wait: DATA.can && !x.done, go: () => this.open('rel', { cid: c.id, did: x.id }) })),
        ext: ex.map(extV), noExt: !ex.length, docs: c.docs.map((x2) => ({ n: x2.n, cat: x2.cat, href: URL0 + '/documentos/' + x2.id, rm: () => this.open('rmdoc', { cid: c.id, doc: x2 }) })), noDocs: !c.docs.length,
        info: this.info(c, acc(c.acc).name) });
    }
    const opt = (key, arr) => arr.map(([id, label, hint]) => ({ label, hint, on: w[key] === id, pick: () => setW({ [key]: id }) }));
    const on = {}; Object.keys(w).forEach((key) => { on[key] = (e) => { let v = e.target.value; if (['principal', 'rate', 'part', 'pro', 'iof', 'tac'].includes(key)) v = M(v); if (key === 'n') v = v.replace(/\D/g, '').slice(0, 3); const o = { [key]: key === 'line' ? Number(v) : v }; if (key === 'rate') o.rateEd = true; if (key === 'title') o.titleEd = !!v.trim(); if (key === 'date' && v && !w.titleEd) o.title = autoT(v);
      if (key === 'date' && v) { if (w.relDate === w.date || w.relDate < v) o.relDate = v; if (w.nextDate < v) o.nextDate = v; if (!w.rateEd && rateOf(v, w.line)) o.rate = rateOf(v, w.line); }
      if (['amort', 'n', 'first'].includes(key)) { o.custom = {}; o.cdue = {}; } setW(o); if (key === 'date' && v) this.loadRefs(v); }; });
    const isSim = !!s.dr && s.dr.type === 'sim', full = s.simM === 'full', ew = isSim && !full ? Object.assign({}, w, { date: TODAY, relDate: TODAY, idx: '', mode: 'integral', amort: 'sac' }) : s.scr === 'edit' && c ? this.eW(w, c) : w;
    const pr = P(w.principal), rw = sched(this.wOpts(ew)), fee = this.fees(w), now = this.relNow(w), sumT = rw.reduce((t, r) => t + r.total, 0), pb = rw.filter((r) => r.total > 0), wa = acc(w.acc), tm = termsOf(ew.freq, this.wOpts(ew).base, rw), sumI = Math.max(0, sumT - pr), cp = rw.filter((r) => !r.grace), g1 = rw.find((r) => r.grace && r.total > 0), efr = this.effW(ew);
    const pv = { rate: rateT(P(ew.rate), ew.idx), effR: nf(efr) + '% ao ano', eff: ew.idx ? 'Com o índice desta data: ' + nf(efr) + '% ao ano.' : 'Deixe assim se a cédula só tem a taxa.', grace: tm.g, term: tm.t,
      part: P(w.part) > 0 && pr > 0 ? nf(P(w.part) / pr * 100) + '% do total. Faltam ' + R(Math.max(0, pr - P(w.part))) + '.' : 'O resto fica para depois.',
      cap1: cp[0] ? R(cp[0].total) : '–', cap1s: cp[0] ? D(cp[0].due) + (cp.length > 1 ? ', última de ' + R(cp[cp.length - 1].total) : '') : 'Confira o valor e a data', capN: cp.length + (cp.length === 1 ? ' parcela' : ' parcelas'), g1: g1 ? R(g1.total) + ' em ' + D(g1.due) : '', intS: R(sumI) + ' de juros', pa: sumT > 0 ? Math.max(2, (sumT - sumI) / sumT * 100) : 0, pb: sumT > 0 ? sumI / sumT * 100 : 0,
      title: w.title.trim() || autoT(w.date), principal: R(pr), now: R(now > 0 ? now - fee : 0), fees: R(fee), nTxt: String(pb.length), last: rw.length ? D(rw[rw.length - 1].due) : '–', int: R(sumI), total: R(sumT), acc: wa.name, before: R(wa.bal), after: R(wa.bal + (now > 0 ? now - fee : 0)), afterL: now > 0 ? 'Saldo depois' : 'Saldo não muda agora', inV: now > 0 ? '+ ' + R(w.feeMode === 'net' ? now - fee : now) : R(0), inS: now > 0 ? 'Em ' + D(w.relDate) : 'Quando o banco liberar', feeS: !fee ? 'Nenhuma cobrança' : w.feeMode === 'net' ? 'Já descontadas' : now > 0 ? 'Saem em ' + D(w.relDate) : 'Na liberação', payV: pb.length + (pb.length === 1 ? ' parcela' : ' parcelas'), payS: !pb.length ? '' : now > 0 ? 'Primeira em ' + D(pb[0].due) : 'Entram após a liberação',
      ed: ew.amort === 'custom' && w.freq !== 'unica' ? 'ed' : '', rows: rw.map((r, i) => ({ bal: R(Math.max(0, (rw.bal || 0) - rw.slice(0, i + 1).reduce((t, x) => t + x.prin, 0))), label: rowName(r), due: D(r.due), prin: r.prin > 0 ? R(r.prin) : '–', int: R(r.int), total: R(r.total), edit: ew.amort === 'custom' && w.freq !== 'unica' && !r.grace, fix: !(ew.amort === 'custom' && w.freq !== 'unica' && !r.grace), rawD: r.due, setD: (e) => setW({ cdue: Object.assign({}, w.cdue, { [r.k - 1]: e.target.value }) }), raw: w.custom[r.k - 1] != null ? w.custom[r.k - 1] : nf(r.total), set: (e) => setW({ custom: Object.assign({}, w.custom, { [r.k - 1]: M(e.target.value) }) }) })) };
    const setF2 = (err) => this.setState((z) => ({ f: Object.assign({}, z.f, { err }) }));
    const run = (url, o, then) => { if (s.busy) return; this.post(url, o).then((b) => { set({ dr: null }); if (then) then(); this.say(b.message); }).catch((e) => { setF2(e.message); if (t === 'del') this.say(e.message); }); };
    const goStep = (n) => { for (let i = s.step; i < n; i++) if (!this.check(i)) { set({ step: i }); return; } set({ step: n, er: {} }); };
    const t = s.dr ? s.dr.type : '', dx = { open: false, accs: [] }, dr = { open: !!s.dr && t !== 'del', title: '', sub: '', imp: [], noL: 'Cancelar', okC: 'p' }; if (t) dr[t] = true;
    if (t === 'sim') Object.assign(dr, { title: 'Simular parcelas', sub: 'Só uma conta. Nada é salvo.', wide: full ? 'wide' : '', ok: 'Usar no cadastro', noL: 'Fechar', go: () => this.go('wiz', { w: Object.assign({}, ew, ew.titleEd ? {} : { title: autoT(ew.date) }), step: 1, er: {} }) });
    if (t === 'conta') Object.assign(dr, { title: 'Nova conta', sub: 'Fica salva no Financeiro e já vem escolhida aqui.', ok: 'Salvar e usar', err: f.err, go: () => { if (!f.name.trim()) { set({ f: Object.assign({}, f, { err: 'Escreva o nome da conta.' }) }); return; } if (!f.bank) { set({ f: Object.assign({}, f, { err: 'Escolha o banco da conta.' }) }); return; } if (s.busy) return; this.post('/conta-rapida', { nome: f.name.trim(), bank_code: f.bank, agencia: f.ag, numero: f.num, saldo: f.val, saldo_em: f.date }).then((b) => { const accs = this.state.accs.concat({ id: b.id, name: b.name, bal: b.balance }); DATA.accs = accs; set({ accs, w: Object.assign({}, this.state.w, { acc: b.id }), er: {}, dr: null }); }).catch((e) => setF2(e.message)); } });
    if (c && t === 'rmdoc') Object.assign(dr, { title: 'Remover este documento?', sub: s.dr.doc.n, okC: 'd', ok: 'Remover', note: 'O arquivo é apagado e não dá para recuperar.', err: f.err, go: () => run('/' + c.id + '/documentos/' + s.dr.doc.id + '/excluir', {}) });
    if (c && t === 'peek') { const pend = c.disb.find((x) => !x.done); Object.assign(dr, { title: d.title, sub: d.sub, noL: 'Fechar' }); if (d.canPay) { dr.ok = 'Registrar pagamento'; dr.go = d.pay; } if (pend && d.canRel) { dr.ok = 'Confirmar dinheiro'; dr.go = d.rel; } }
    if (c && ['pay', 'undo', 'rel', 'extra', 'del'].includes(t)) {
      const r = c.rows.find((x) => x.id === s.dr.rid), x = c.disb.find((y) => y.id === s.dr.did), v = P(f.val), left = r2(c.rows.filter((q) => !q.paid).reduce((a, q) => a + q.prin, 0));
      let bad = ''; dr.form = ['pay', 'rel', 'extra'].includes(t);
      if (t === 'pay') { Object.assign(dr, { title: 'Registrar pagamento', sub: c.title + ', ' + rowName(r) + ', ' + D(r.due), hasVal: true, valL: 'Quanto você pagou?', dateL: 'Dia do pagamento', accL: 'De qual conta saiu?', ok: 'Confirmar pagamento', less: !r.paid && v > 0 && v < r.total, note: 'O SiSFarm só registra. O pagamento é feito no banco.' }); if (!(v > 0)) bad = 'Digite o valor pago.'; else if (v < r.total && !f.desc) bad = 'Confirme o desconto ou corrija o valor.'; }
      if (t === 'rel') Object.assign(dr, { title: 'O dinheiro caiu na conta?', sub: c.title + ', ' + x.label + ', ' + R(x.amt), dateL: 'Dia em que caiu', accL: 'Em qual conta?', ok: 'Confirmar', note: 'Os juros passam a contar a partir deste dia.' });
      if (t === 'extra') { Object.assign(dr, { title: 'Adiantar parte da dívida', sub: 'Abate as últimas parcelas e diminui os juros.', hasVal: true, valL: 'Quanto quer adiantar?', dateL: 'Dia do pagamento', accL: 'De qual conta saiu?', ok: 'Confirmar adiantamento', note: 'O máximo é ' + R(left) + ', o valor emprestado que ainda falta.' }); if (!(v > 0)) bad = 'Digite o valor.'; else if (v > left) bad = 'O valor passa do que falta: ' + R(left) + '.'; }
      if (t === 'undo') Object.assign(dr, { title: 'Desfazer pagamento?', sub: c.title + ', ' + rowName(r), ok: 'Desfazer pagamento', note: 'A parcela volta a ficar em aberto no Contas a pagar.' });
      if (t === 'del') Object.assign(dr, { title: 'Excluir este contrato?', sub: c.title });
      if (dr.form && !bad) { if (!f.date) bad = 'Escolha o dia.'; else if (f.date < c.date) bad = 'O dia não pode ser antes da assinatura do contrato (' + D(c.date) + ').'; }
      if (dr.form && !bad && !f.acc) bad = 'Escolha a conta.';
      if (!bad) { const z = this.apply(t, s.dr, f), zc = z.cs.find((y) => y.id === c.id); z.accs.forEach((a) => { const b = acc(a.id); if (b.bal !== a.bal) dr.imp.push({ l: 'Saldo, ' + a.name, a: R(b.bal), b: R(a.bal) }); }); const o0 = owe(c), o1 = zc ? owe(zc) : 0; if (o0 !== o1) dr.imp.push({ l: 'Falta pagar neste contrato', a: R(o0), b: R(o1) }); const pc = (y, q) => (y && isRel(y) ? openR(y).length : 0); if (pc(c) !== pc(zc)) dr.imp.push({ l: 'Parcelas no Contas a pagar', a: String(pc(c)), b: String(pc(zc)) }); }
      if (t === 'del') {
        const mine = s.ext.filter((e) => e.cid === c.id), n1 = mine.filter((e) => e.kind === 'pay').length, n2 = isRel(c) ? openR(c).length : 0, n3 = c.docs.length, need = c.hasExt, z = this.apply('del', s.dr, f);
        Object.assign(dx, { open: true, one: !f.two, two: !!f.two, back: f.back ? 'bk2' : '', name: c.title, n1, n2, n3, z1: n1 ? '' : 'z', z2: n2 ? '' : 'z', z3: n3 ? '' : 'z', l1: n1 === 1 ? 'pagamento feito' : 'pagamentos feitos', l2: n2 === 1 ? 'parcela a pagar' : 'parcelas a pagar', l3: n3 === 1 ? 'documento' : 'documentos',
          accs: z.accs.filter((a) => acc(a.id).bal !== a.bal).map((a) => ({ name: a.name, a: R(acc(a.id).bal), b: R(a.bal), cls: a.bal < 0 ? 'neg' : '' })), need, ok: !!f.ok, wc: f.ok ? 'on' : '', lock: need && !f.ok,
          say: (n1 ? 'Os pagamentos também somem do Extrato.' : 'O dinheiro recebido some do Extrato.') + ' O saldo pode não bater com o banco.', tg: (e) => setF({ ok: e.target.checked }), next: () => { if (!need || f.ok) setF({ two: true }); }, prev: () => setF({ two: false, back: true }), go: () => { if (f.two && (!need || f.ok)) dr.go(); } }, { err: f.err });
        dx.hasAcc = dx.accs.length > 0;
      }
      dr.hasImp = dr.imp.length > 0; dr.err = f.err;
      dr.go = () => { if (bad) { set({ f: Object.assign({}, f, { err: bad }) }); return; } const U = '/' + c.id;
        if (t === 'pay') run(U + '/parcelas/' + s.dr.rid + '/quitar', { paid_at: f.date, paid_amount: f.val, paid_account_id: f.acc, payment_notes: f.obs, accept_discount: f.desc ? '1' : null });
        if (t === 'undo') run(U + '/parcelas/' + s.dr.rid + '/estornar', {});
        if (t === 'rel') run(U + '/liberacoes/' + s.dr.did + '/confirmar', { released_date: f.date, account_id: f.acc });
        if (t === 'extra') run(U + '/amortizacao-extra', { payment_date: f.date, amount: f.val, account_id: f.acc, notes: f.obs });
        if (t === 'del') run(U + '/excluir', { ciente: f.ok ? '1' : null }, () => this.go('list')); };
    }
    const ask = (x) => set({ menu: false, pdf: Object.assign({}, PFD, { cid: (s.cs[0] || {}).id }, x) }), one = { only: true, cid: s.cid, mod: 'con', per: 'tudo', perP: 'tudo' };
    const pf = { on: false, view: false, open: () => ask({}), sheet: () => ask({ xls: true }), openC: () => ask(one), sheetC: () => ask(Object.assign({ xls: true }, one)) };
    if (s.pdf) {
      const o = s.pdf, up = (x) => this.setState((z) => ({ pdf: Object.assign({}, z.pdf, x) })), mk3 = (key, a) => a.map(([id, label]) => ({ label, on: o[key] === id, pick: () => up({ [key]: id }) })), fut = o.mod === 'par', pk = fut ? 'per' : 'perP', pv0 = o[pk], hasPer = fut || o.mod === 'pag';
      const rg = !hasPer ? ['', ''] : pv0 === 'datas' ? [o.de, o.ate] : pv0 === 'tudo' ? ['', ''] : fut ? ['', pv0 === '12' ? addM(TODAY, 12) : String(Number(TODAY.slice(0, 4)) + 1) + '-12-31'] : pv0 === 'ano' ? [TODAY.slice(0, 4) + '-01-01', TODAY] : [addM(TODAY, -12), TODAY];
      const dErr = hasPer && pv0 === 'datas' ? (!o.de || !o.ate ? 'Escolha as duas datas.' : o.ate < o.de ? 'A data final vem antes da inicial.' : '') : '', pq = { modelo: o.mod, contratos: o.scope, contrato: o.only || o.mod === 'con' ? o.cid || '' : '', unico: o.only ? '1' : '0', periodo: hasPer ? pv0 : 'tudo', de: rg[0] && pv0 === 'datas' ? o.de : '', ate: pv0 === 'datas' ? o.ate : '', separar: o.split ? '1' : '0', assinatura: o.sig && !o.xls ? '1' : '0' }, qs = new URLSearchParams(pq).toString(); if (!dErr) this.preview(qs);
      const doc = s.prev || {}, load = !dErr && doc.qs !== qs, err = dErr || (!load && doc.error) || '', n = doc.pages || 1, gl = doc.lines || 0, shut = () => { this.pvQ = null; set({ pdf: null, prev: null }); }, file = URL0 + '/relatorio.' + (o.xls ? 'xlsx' : 'pdf') + '?' + qs;
      Object.assign(pf, { on: true, load: load ? '1' : '', close: shut, esc: (e) => { if (e.key === 'Escape') shut(); }, title: o.only && o.mod === 'con' ? 'Ficha do contrato' : PFM.find((x) => x[0] === o.mod)[1], fix: o.only, isPdf: !o.xls, isXls: o.xls, head: (o.xls ? 'Gerar planilha ' : 'Gerar relatório ') + (o.only ? 'do contrato' : 'dos financiamentos'), lead: o.only ? 'Só com os dados deste contrato.' : o.xls ? 'Escolha o que a planilha deve trazer.' : 'Escolha o relatório certo para quem vai receber.', btn: o.xls ? 'Gerar planilha' : 'Gerar PDF',
        mods: PFM.filter((x) => !o.only || ['con', 'par', 'pag'].includes(x[0])).sort((a, b) => (o.only ? (b[0] === 'con') - (a[0] === 'con') : 0)).map((x) => ({ title: o.only && x[0] === 'con' ? 'Ficha do contrato' : x[1], desc: x[2], who: x[3], icon: x[4], on: o.mod === x[0], pick: () => up({ mod: x[0] }) })),
        hasScope: o.mod === 'div', scopesL: 'Quais contratos', scopes: mk3('scope', [['ab', 'Em aberto'], ['qui', 'Quitados'], ['tudo', 'Todos']]), hasCon: o.mod === 'con' && !o.only, cons: s.cs.map((x) => ({ label: x.title, st: status(x)[1], on: o.cid === x.id, pick: () => up({ cid: x.id }) })),
        hasPer, persL: 'Período', pers: mk3(pk, fut ? [['12', 'Próximos 12 meses'], ['ano2', 'Até o fim de ' + (Number(TODAY.slice(0, 4)) + 1)], ['tudo', 'Todas'], ['datas', 'Escolher datas']] : [['ano', 'Este ano'], ['12m', 'Últimos 12 meses'], ['tudo', 'Todos'], ['datas', 'Escolher datas']]), dates: hasPer && pv0 === 'datas', de: o.de, ate: o.ate, setDe: (e) => up({ de: e.target.value }), setAte: (e) => up({ ate: e.target.value }),
        hasSplit: o.mod !== 'div', split: o.split, tgsplit: (e) => up({ split: e.target.checked }), sig: o.sig, tgsig: (e) => up({ sig: e.target.checked }), thumb: doc.thumb ? [doc.thumb] : [], pages: !doc.thumb ? 'Montando a prévia' : n === 1 ? '1 página' : n + ' páginas', grid: doc.grid || [], lines: gl === 1 ? '1 linha' : gl + ' linhas', err, bad: !!err || load, ok: !err, day: D(TODAY), gen: () => { if (err || load) return; if (o.xls) location.assign(file); else window.open(file, '_blank', 'noopener'); shut(); } });
    }
    const ed = { imp: [], lock: false, free: true, open: () => { if (!c) return; this.go('edit', { w: this.toW(c), er: {} }); this.loadRefs(c.date); }, cancel: () => this.go('det') };
    if (s.scr === 'edit' && c) {
      const lock = this.locked(c), bad = this.editErr(w, c), isBad = Object.keys(bad).length > 0; Object.assign(ed, { lock, free: !lock, imp: isBad ? [] : this.editImp(w, c), why: 'Por isso o valor, a data, os juros e as parcelas não podem mudar.' + (c.extra > 0 ? '' : ' Se o pagamento foi lançado errado, desfaça na aba Parcelas.') });
      ed.none = !ed.imp.length;
      ed.save = () => { set({ er: bad }); if (isBad) { this.say('Confira os campos marcados em vermelho.'); return; } if (!ed.imp.length) { this.say('Nada foi alterado.'); return; } this.setState({ dr: { type: 'edc' }, f: {} }); };
      if (t === 'edc') Object.assign(dr, { title: 'Confirmar alterações?', sub: c.title, imp: ed.imp, hasImp: true, noL: 'Voltar', ok: 'Confirmar alterações', note: w.acc !== c.acc ? 'O que já foi pago ou recebido continua em ' + acc(c.acc).name + '. As próximas parcelas saem de ' + acc(w.acc).name + '.' : '', err: f.err, go: () => run('/' + c.id + '/editar', this.fields(Object.assign({}, w, w.title.trim() ? {} : { title: autoT(w.date) })), () => this.go('det', { tab: 'dad', w: blankW() })) });
    }
    const close = () => set({ dr: null }), optsOf = (l, v) => (v != null && !l.includes(v) ? [v].concat(l) : l).map((x) => ({ v: x, t: x || 'Não informado' }));
    return { can: DATA.can, farm: DATA.farm, hasAny: s.cs.length > 0, noneYet: !s.cs.length, banks: DATA.banks, idxs: Object.keys(IDX).map((id) => ({ id, label: id + ' ' + nf(w.snap && w.snap.idx === id && w.snap.date === w.date ? w.snap.r : IDX[id]) + '%' })), instrs: optsOf(DATA.instrs, w.instr), origins: optsOf(DATA.origins, w.origin), seasons: optsOf(DATA.seasons, w.season), guars: optsOf(DATA.guars, w.guar), cats: optsOf(DATA.cats.concat('Outro')), is, k, filters, rows, d, w, on, f, er: s.er, pv, dr, dx, pf, sbar: this.sbar, close, foc: this.foc, autoName: autoT(w.date), nameBlur: (e) => { if (!e.target.value.trim()) setW({ title: autoT(w.date), titleEd: false }); }, focM2: this.focM2, sv: s.sv ? { open: true, cls: (s.sv.n === 3 ? 'done' : '') + (s.sv.out ? ' out' : ''), ring: 264 * (1 - [0.12, 0.42, 0.74, 1][s.sv.n]), title: s.sv.n === 3 ? 'Financiamento cadastrado' : 'Cadastrando seu financiamento', name: s.sv.name, steps: s.sv.steps.map((t, i) => ({ t, cls: i < s.sv.n ? 'ok' : i === s.sv.n ? 'on' : '' })) } : { open: false, steps: [] },
      ed, yrRef: this.yrRef, yrRef2: this.yrRef2, yrBtn: this.yrBtn, yBig: s.yBig, focM: this.focM, scM: this.scM, toast: s.toast, menu: s.menu, q: s.q, purp: s.purp, noRows: s.cs.length > 0 && !rows.length,
      goList: () => this.go('list'), goExt: () => location.assign('/gestao-financeira'), goPag: () => location.assign('/gestao-financeira/contas'), newW: () => { useIdx(DATA.refs); this.go('wiz', { w: blankW(), step: 1, er: {} }); }, openSim: () => { set({ simL: false, w: Object.assign(blankW(), { principal: '300.000,00', rate: '8,00', rateEd: true, line: OUTRA, n: '6', first: addM(TODAY, 36) }) }); this.open('sim'); }, openAcc: () => this.open('conta'), 
      pgr, setQ: (e) => set({ q: e.target.value, pg: 1 }), setPurp: (e) => set({ purp: e.target.value, pg: 1 }), clearF: () => set({ q: '', purp: '', filter: 'todos', pg: 1 }), tgMenu: () => set({ menu: !s.menu }), escMenu: (e) => { if (e.key === 'Escape') set({ menu: false }); }, esc: (e) => { if (e.key === 'Escape') close(); },
      tabs: [['par', 'Parcelas'], ['din', 'Dinheiro recebido'], ['doc', 'Documentos'], ['dad', 'Dados do contrato']].map(([id, label]) => ({ label, on: s.tab === id, pick: () => { set({ tab: id }); history.replaceState({}, '', URL0 + '/' + s.cid + TABU[id]); } })), tab: { par: s.tab === 'par', din: s.tab === 'din', doc: s.tab === 'doc', dad: s.tab === 'dad' },
      addDoc: (e) => { const n = this.take(e); if (n.length && c && !s.busy) this.post('/' + c.id + '/documentos', { category: n[0].cat, attachments: n.map((x) => x.file) }).then((b) => this.say(b.message)).catch((x) => this.say(x.message)); }, wDoc: (e) => { const n = this.take(e); if (n.length) setW({ files: w.files.concat(n) }); }, wFiles: w.files.map((x, i) => ({ n: x.n, cat: x.cat, rm: () => setW({ files: w.files.filter((_, j) => j !== i) }) })),
      cat: s.cat, setCat: (e) => set({ cat: e.target.value, catO: '', catErr: '' }), catOther: s.cat === 'Outro', catO: s.catO, catErr: s.catErr, setCatO: (e) => set({ catO: e.target.value, catErr: '' }), dzc: s.drag ? 'over' : '', dzOver: (e) => { e.preventDefault(); if (!s.drag) set({ drag: true }); }, dzOut: () => set({ drag: false }),
      sim: { full, simple: !full, cols: full ? 'two' : '', toFull: () => set({ simM: 'full' }), toSimple: () => set({ simM: 'simple' }), list: isSim && s.simL, tgList: (e) => (s.simL ? this.shutList() : this.openList(e)), esc: (e) => { if (e.key === 'Escape') this.shutList(); }, listL: 'Ver todas as parcelas (' + rw.length + ')' },
      ps: w.line === OUTRA ? 'Preencha conforme a cédula.' : 'Taxa, prazo e tipo de cédula já vêm preenchidos' + (REFS[w.date] ? ' pelo Plano Safra ' + REFS[w.date].plano_safra.cycle : '') + '. Você pode mudar tudo.',
      st: { s1: s.step === 1, s2: s.step === 2, s3: s.step === 3, s4: s.step === 4 }, steps: ['Contrato', 'Dinheiro', 'Parcelas', 'Conferir'].map((label, i) => ({ label, n: i + 1, cls: s.step === i + 1 ? 'on' : s.step > i + 1 ? 'ok' : '', go: () => goStep(i + 1) })),
      back: () => (s.step === 1 ? this.go('list') : set({ step: s.step - 1, er: {} })), backL: s.step === 1 ? 'Cancelar' : 'Voltar', next: () => (s.step === 4 ? this.save() : goStep(s.step + 1)), nextL: s.step === 4 ? 'Confirmar e cadastrar' : 'Continuar',
      lines: LINES.map((l, i) => ({ i, label: l[0], hint: l[1], on: w.line === i, pick: () => setW({ line: i, purpose: l[2], freq: l[3], n: String(l[4]), first: addM(w.date || TODAY, Math.max(STEP[l[3]], l[8])), instr: l[5], origin: l[6], amort: l[7], custom: {}, cdue: {}, rateEd: false, rate: rateOf(w.date, i) || w.rate }) })),
      wAccs: s.accs.map((a) => ({ name: a.name, bal: R(a.bal), on: w.acc === a.id, pick: () => setW({ acc: a.id }) })), fAccs: s.accs.map((a) => ({ name: a.name, bal: R(a.bal), on: f.acc === a.id, pick: () => setF({ acc: a.id }) })),
      purps: opt('purpose', ['Custeio', 'Investimento', 'Comercialização', 'Capital de Giro'].map((x) => [x, x])), rels: opt('rel', [['liberado', 'Sim, caiu tudo', 'Entra no Extrato'], ['parte', 'Caiu só uma parte', 'O resto vem depois'], ['aguardando', 'Ainda não', 'Só guardar o contrato']]), rl: { paid: w.rel !== 'aguardando', part: w.rel === 'parte', later: w.rel !== 'liberado', none: w.rel === 'aguardando' },
      feeModes: opt('feeMode', [['sep', 'Cobrou à parte', now > 0 && fee > 0 ? 'Caíram ' + R(now) + ' e depois saíram ' + R(fee) : 'O valor caiu inteiro e as taxas saíram depois'], ['net', 'Já descontou do dinheiro', now > 0 && fee > 0 ? 'Caíram só ' + R(now - fee) : 'Caiu um valor menor, sem as taxas']]), freqs: opt('freq', [['mensal', 'Mês'], ['trimestral', '3 meses'], ['semestral', '6 meses'], ['anual', 'Ano'], ['unica', 'Única']]), multi: w.freq !== 'unica' && ew.amort !== 'bullet', hasGrace: rw.some((r) => r.grace), tgGrace: (e) => setW({ payGrace: e.target.checked }),
      amorts: opt('amort', [['sac', 'Vão diminuindo', 'Tabela SAC'], ['price', 'Quase iguais', 'Tabela Price'], ['bullet', 'Tudo no final', 'Uma parcela só'], ['custom', 'Digitar cada uma', 'Copie da cédula']]), modes: opt('mode', [['integral', 'Sobre tudo que falta', 'O mais comum'], ['proporcional', 'Proporcional à parcela', 'Contado desde a liberação']]),
      onF: { val: (e) => setF({ val: M(e.target.value), desc: false }), date: (e) => setF({ date: e.target.value }), name: (e) => setF({ name: e.target.value }), bank: (e) => setF({ bank: e.target.value }), ag: (e) => setF({ ag: e.target.value }), num: (e) => setF({ num: e.target.value }), obs: (e) => setF({ obs: e.target.value }) }, tgDesc: (e) => setF({ desc: e.target.checked }) };
  }
}

const app = new Component();
if (DATA.boot.scr === 'wiz' || DATA.boot.scr === 'edit') app.route(); else app.draw();
window.addEventListener('popstate', () => app.route());
// menu fecha ao tocar fora; no painel aberto o Tab não escapa para a página
document.addEventListener('pointerdown', (e) => { if (app.state.menu && !e.target.closest('.fr-menu')) app.setState({ menu: false }); });
document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape' && app.state.menu) app.setState({ menu: false });
  if (e.key !== 'Tab') return; const all = document.querySelectorAll('#fr-layer-root [aria-modal]'), box = all[all.length - 1]; if (!box) return;
  const l = Array.from(box.querySelectorAll('button,a[href],input,select,textarea,[tabindex="0"]')).filter((x) => !x.disabled && x.offsetParent !== null); if (!l.length) { e.preventDefault(); return; }
  const a = document.activeElement, out = !box.contains(a) || a === box;
  if (e.shiftKey ? out || a === l[0] : out || a === l[l.length - 1]) { e.preventDefault(); l[e.shiftKey ? l.length - 1 : 0].focus(); }
});
})();
