// Editor visual da régua: paleta fixa (Gatilhos, Regras, Ações) que vira painel do passo, desenho vertical com
// arrastar e soltar (e + entre os passos, para o celular), abas Configurações e Atividade, e Testar com 1 pessoa.
(() => {
  const root = document.querySelector('[data-re]');
  if (!root) return;
  const $ = (s, el = document) => el.querySelector(s);
  const $$ = (s, el = document) => Array.from(el.querySelectorAll(s));
  const MK = window.MK || {};
  const say = (t, e) => (MK.toast ? MK.toast(t, e) : null);
  const reduce = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const A = (el, k, o) => (!el || !el.animate || reduce ? null : el.animate(k, Object.assign({ duration: 220, easing: 'cubic-bezier(.2,.8,.2,1)' }, o)));
  const esc = (t) => String(t ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const small = () => matchMedia('(max-width: 1023px)').matches;
  const P = {
    email: 'M3 5h18v14H3zM3 7l9 6 9-6', whatsapp: 'M21 11.5a8.4 8.4 0 0 1-12.6 7.3L3 21l2.2-5.4A8.4 8.4 0 1 1 21 11.5z',
    equipe: 'M18 8a6 6 0 0 0-12 0c0 7-3 9-3 9h18s-3-2-3-9M13.7 21a2 2 0 0 1-3.4 0', esperar: 'M12 22a10 10 0 1 0 0-20a10 10 0 0 0 0 20zM12 6v6l4 2',
    se: 'M6 3v12M18 9a3 3 0 1 0 0-6a3 3 0 0 0 0 6zM6 21a3 3 0 1 0 0-6a3 3 0 0 0 0 6zM18 9a9 9 0 0 1-9 9', trig: 'M16 21v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2M9 11a4 4 0 1 0 0-8a4 4 0 0 0 0 8zM19 8v6M22 11h-6',
    plus: 'M12 5v14M5 12h14', x: 'M18 6 6 18M6 6l12 12', more: 'M12 5h.01M12 12h.01M12 19h.01', grip: 'M9 5h.01M9 12h.01M9 19h.01M15 5h.01M15 12h.01M15 19h.01',
    search: 'M11 19a8 8 0 1 0 0-16a8 8 0 0 0 0 16zM21 21l-4.3-4.3', check: 'M20 6 9 17l-5-5', alert: 'M12 9v4M12 17h.01M10.3 3.9 1.8 18a2 2 0 0 0 1.7 3h17a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z',
    exit: 'M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4M16 17l5-5-5-5M21 12H9', eye: 'M1 12s4-8 11-8 11 8 11 8-4 8-11 8S1 12 1 12zM12 15a3 3 0 1 0 0-6a3 3 0 0 0 0 6z',
    swap: 'M17 1l4 4-4 4M3 11V9a4 4 0 0 1 4-4h14M7 23l-4-4 4-4M21 13v2a4 4 0 0 1-4 4H3', lock: 'M5 11h14v10H5zM8 11V7a4 4 0 0 1 8 0v4',
    pencil: 'M12 20h9M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4z', copy: 'M9 9h11v11H9zM5 15H4V4h11v1', up: 'M18 15l-6-6-6 6', down: 'M6 9l6 6 6-6',
    trash: 'M3 6h18M8 6V4h8v2M6 6l1 14h10l1-14', flask: 'M9 3h6M10 3v6L4 20h16L14 9V3', save: 'M19 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11l5 5v11a2 2 0 0 1-2 2zM17 21v-8H7v8M7 3v5h8',
    power: 'M18.4 6.6a9 9 0 1 1-12.7 0M12 2v10', flow: 'M6 3h12v6H6zM6 15h12v6H6zM12 9v6', sliders: 'M4 21v-7M4 10V3M12 21v-9M12 8V3M20 21v-5M20 12V3M1 14h6M9 8h6M17 16h6',
    activity: 'M22 12h-4l-3 9L9 3l-3 9H2', hour: 'M6 2h12M6 22h12M7 2c0 5 10 5 10 10S7 17 7 22M17 2c0 5-10 5-10 10s10 5 10 10', arrow: 'M5 12h14M12 5l7 7-7 7',
    tag: 'M20.6 13.4 13.4 20.6a2 2 0 0 1-2.8 0L2 12V2h10l8.6 8.6a2 2 0 0 1 0 2.8zM7 7h.01', ready: 'M4 4h16v16H4zM4 9h16M9 9v11', info: 'M12 22a10 10 0 1 0 0-20a10 10 0 0 0 0 20zM12 16v-4M12 8h.01',
    split: 'M16 3h5v5M8 3H3v5M12 22v-8.3a4 4 0 0 0-1.2-2.9L3 3M15 9l6-6',
    users: 'M17 21v-2a4 4 0 0 0-4-4H5a4 4 0 0 0-4 4v2M9 11a4 4 0 1 0 0-8a4 4 0 0 0 0 8zM23 21v-2a4 4 0 0 0-3-3.9M16 3.1a4 4 0 0 1 0 7.8',
  };
  const ic = (k, cls = '') => `<svg class="re-i ${cls}" viewBox="0 0 24 24" aria-hidden="true"><path d="${P[k] || k}"/></svg>`;
  const kb = (kind, icon, lg) => `<span class="re-k re-k-${kind}${lg ? ' is-lg' : ''}">${ic(icon)}</span>`;
  const LABEL = { email: 'E-mail', whatsapp: 'WhatsApp', equipe: 'Avisar a equipe', esperar: 'Esperar', se: 'Pergunta Sim / Não', ate: 'Esperar até acontecer', etapa: 'Mudar etapa do lead', etiqueta: 'Etiqueta' };
  const KIND = { email: 'acao', whatsapp: 'acao', equipe: 'acao', esperar: 'regra', se: 'regra', ate: 'regra' };
  const SAMPLE = { nome: 'Pedro', fazenda: 'Fazenda Boa Vista', cidade: 'Cacoal' };
  const PRICE = /r\$\s*\d|\d+\s*%\s*(de\s+)?(off|desconto)|desconto|promo[çc][ãa]o|gr[áa]tis para sempre|pre[çc]o\s+(d[oa]s?\s+)?(plano|assinatura|sisfarm|sistema)/i;

  const cfg = JSON.parse($('[data-rb-config]').textContent || '{}');
  const def = JSON.parse(JSON.stringify(cfg.definition || {}));
  def.steps = def.steps || [];
  // Gatilhos, perguntas e "esperar até" que levam uma escolha: "usou:colheita", "nao_usou:nfe:7", "etapa:assinante",
  // "etiqueta:Interessado em NF-e". Os nomes seguem as mesmas regras do servidor (flows.trigger_info e cia.).
  const U = cfg.uses || {};
  const SG = cfg.stages || {};
  const TAGS = cfg.tags || [];
  // Meta da régua (aba Configurações; números na Atividade). Sem escolha, vale a meta padrão do gatilho.
  const GOALS = cfg.goals || {};
  const defaultGoal = (t) => { const p = parts(t); if ((cfg.goalByTrigger || {})[t]) return cfg.goalByTrigger[t]; if (p[0] === 'nao_usou' && U[p[1]]) return `usou:${p[1]}`; if (['campanha', 'origem', 'link'].includes(p[0])) return 'teste'; return 'clicou'; };
  const goalLabel = (k) => { const p = parts(k); return p[0] === 'usou' && U[p[1]] ? U[p[1]][0] : (GOALS[k] || ''); };
  const parts = (k) => { const s0 = String(k || ''); const i = s0.indexOf(':'); if (i < 0) return [s0]; const rest = s0.slice(i + 1); const j = rest.indexOf(':'); return j < 0 ? [s0.slice(0, i), rest] : [s0.slice(0, i), rest.slice(0, j), rest.slice(j + 1)]; };
  // "link:N" fica na mesma família de "origem:X" (Lead novo de uma origem ou link)
  const fam = (k) => { const p = parts(k)[0]; if (parts(k).length < 2) return null; if (p === 'link') return 'origem'; return ['usou', 'nao_usou', 'etapa', 'etiqueta', 'data', 'campanha', 'origem', 'respondeu', 'filtro'].includes(p) ? p : null; };
  const CAMP = cfg.campaigns || [];
  const LINKS = cfg.links || [];
  const SRC = cfg.sources || {};
  const nameOf = (k) => {
    const p = parts(k);
    const list = p[0] === 'campanha' || (p[0] === 'respondeu' && p[1] !== 'qualquer') ? CAMP : p[0] === 'link' ? LINKS : null;
    if (!list) return null;
    const hit = list.find((c) => String(c[0]) === p[1]);
    return hit ? hit[1] : ((def.names || {})[k] || null);
  };
  // "Atende a um filtro": os critérios ficam em def.filter (uma régua tem um filtro só)
  const FKEY = 'filtro:1';
  const FBLANK = () => ({ states: [], coffee: [], stages: [], sources: [], tags: [], area_min: null, area_max: null });
  const numBR = (n) => String(n).replace('.', ',');
  const flabel = (f) => {
    if (!f) return '';
    const out = [];
    if ((f.states || []).length) out.push(f.states.join(', '));
    if ((f.coffee || []).length) out.push(`café ${f.coffee.join(' ou ')}`);
    const lo = f.area_min; const hi = f.area_max; const has = (v) => v !== null && v !== undefined && v !== '';
    if (has(lo) && has(hi)) out.push(`${numBR(lo)} a ${numBR(hi)} ha`); else if (has(lo)) out.push(`${numBR(lo)} ha ou mais`); else if (has(hi)) out.push(`até ${numBR(hi)} ha`);
    if ((f.stages || []).length) out.push(f.stages.map((x) => (SG[x] || x).toLowerCase()).join(' ou '));
    if ((f.sources || []).length) out.push(`de ${f.sources.map((x) => SRC[x] || x).join(' ou ')}`);
    if ((f.tags || []).length) out.push(`etiqueta ${f.tags.map((t) => `“${t}”`).join(' ou ')}`);
    return out.join(' · ');
  };
  const low1 = (t) => t.charAt(0).toLowerCase() + t.slice(1);
  const cap1 = (t) => t.charAt(0).toUpperCase() + t.slice(1);
  const dias = (n) => `${n} dia${Number(n) === 1 ? '' : 's'}`;
  const tinfo = (k) => {
    if (cfg.triggers[k]) return cfg.triggers[k];
    const p = parts(k);
    if (p[0] === 'usou' && U[p[1]]) return [`${U[p[1]][0]} pela primeira vez`, 'Pediu para sair da lista'];
    if (p[0] === 'nao_usou' && U[p[1]] && Number(p[2]) >= 1) return [`${dias(p[2])} de conta sem ${U[p[1]][1]}`, `${U[p[1]][0]} ou a conta parou`];
    if (p[0] === 'etapa' && SG[p[1]]) return [`Passou para a etapa ${SG[p[1]]}`, `Saiu da etapa ${SG[p[1]]}`];
    if (p[0] === 'campanha' && p[1]) return [nameOf(k) ? `Clicou no link da campanha “${nameOf(k)}”` : 'Clicou no link de uma campanha', 'Pediu para sair da lista'];
    if (p[0] === 'origem' && SRC[p[1]]) return [`Lead novo vindo de ${SRC[p[1]]}`, 'Pediu para sair da lista'];
    if (p[0] === 'link' && p[1]) return [nameOf(k) ? `Lead novo pelo link “${nameOf(k)}”` : 'Lead novo por um link rastreável', 'Pediu para sair da lista'];
    if (p[0] === 'respondeu' && p[1]) return [p[1] === 'qualquer' ? 'Respondeu no WhatsApp' : (nameOf(k) ? `Respondeu no WhatsApp à campanha “${nameOf(k)}”` : 'Respondeu no WhatsApp a uma campanha'), 'Pediu para sair da lista'];
    if (k === FKEY) { const l = flabel(def.filter); return [l ? `Atende ao filtro: ${l}` : 'Atende a um filtro', 'Deixou de atender ao filtro']; }
    if (k === 'data:aniversario') return ['Aniversário da conta no SiSFarm (todo ano)', 'Cancelou a assinatura'];
    if (p[0] === 'data' && p[1] === 'fim_teste' && Number(p[2]) >= 1) return [`Falta${Number(p[2]) === 1 ? '' : 'm'} ${dias(p[2])} para o teste grátis acabar`, 'Assinou ou o teste acabou'];
    return null;
  };
  const clabel = (c) => {
    if (cfg.conditions[c]) return cfg.conditions[c];
    const p = parts(c);
    if (p[0] === 'usou' && U[p[1]]) return `Já ${low1(U[p[1]][0])}?`;
    if (p[0] === 'etapa' && SG[p[1]]) return `Está na etapa ${SG[p[1]]}?`;
    if (p[0] === 'etiqueta') return p[1] ? `Tem a etiqueta “${p[1]}”?` : 'Tem a etiqueta …? (escreva qual)';
    return 'Pergunta';
  };
  const ulabel = (c) => {
    if (cfg.until[c]) return cfg.until[c];
    const p = parts(c);
    if (p[0] === 'usou' && U[p[1]]) return cap1(U[p[1]][1]);
    if (p[0] === 'etapa' && SG[p[1]]) return `Passar para a etapa ${SG[p[1]]}`;
    if (p[0] === 'etiqueta') return p[1] ? `Ganhar a etiqueta “${p[1]}”` : 'Ganhar a etiqueta …';
    return '';
  };
  // famílias: [chave, nome, chave padrão]
  const TFAM = [['usou', 'Fez algo no SiSFarm', 'Primeira vez: talhão, colheita, NF-e…', 'usou:talhao'], ['nao_usou', 'Não fez algo no SiSFarm', 'Conta com N dias sem fazer', 'nao_usou:talhao:3'], ['etapa', 'Passou para uma etapa', 'Lead, em teste, assinante…', 'etapa:assinante'], ['data', 'Data importante', 'Teste acabando ou aniversário da conta', 'data:fim_teste:2'], ['campanha', 'Clicou no link de uma campanha', CAMP.length ? 'Até 7 dias depois do clique' : 'Envie uma campanha primeiro', CAMP.length ? `campanha:${CAMP[0][0]}` : null], ['origem', 'Lead novo de uma origem ou link', 'Instagram, feira, indicação, link rastreável…', 'origem:instagram'], ['respondeu', 'Respondeu no WhatsApp', 'Até 7 dias depois da resposta', 'respondeu:qualquer'], ['filtro', 'Atende a um filtro', 'Estado, café, área, etapa, origem, etiqueta', FKEY]].filter((f) => f[3] || f[0] === 'campanha');
  const CFAM = [['usou', 'Já fez algo no SiSFarm?', 'usou:talhao'], ['etapa', 'Está numa etapa?', 'etapa:assinante'], ['etiqueta', 'Tem uma etiqueta?', `etiqueta:${TAGS[0] || ''}`]];
  const UFAM = [['usou', 'Fazer algo no SiSFarm', 'usou:colheita'], ['etapa', 'Passar para uma etapa', 'etapa:assinante'], ['etiqueta', 'Ganhar uma etiqueta', `etiqueta:${TAGS[0] || ''}`]];
  const ACTS = { etapa: 'arrow', etiqueta: 'tag', teste: 'hour', regua: 'swap' };
  const isAct = (x) => !!x && !!ACTS[x.type];
  const flowName = (k) => ((cfg.flows || []).find((f) => f[0] === k) || [])[1];
  const actName = (x) => {
    if (x.type === 'etapa') return `Mudar a etapa para ${SG[x.stage] || '…'}`;
    if (x.type === 'teste') return `Estender o teste grátis em ${dias(x.days)}`;
    if (x.type === 'regua') return x.flow ? `Passar para a régua ${flowName(x.flow) || x.name || x.flow}` : 'Passar para outra régua …';
    return `${x.remove ? 'Tirar' : 'Colocar'} a etiqueta ${x.tag ? `“${x.tag}”` : '…'}`;
  };

  // Sim/Não e "esperar até" guardam uma lista de passos em cada lado (o formato antigo tinha uma mensagem só)
  const side0 = (v) => (Array.isArray(v) ? v : v ? [v] : []);
  const LET = ['a', 'b', 'c'];
  const sidesOf = (x) => (x && x.type === 'dividir' ? LET.slice(0, (x.groups || []).length) : ['yes', 'no']);
  const norm = (arr) => arr.forEach((x) => { if (x && (x.type === 'se' || x.type === 'ate' || x.type === 'dividir')) sidesOf(x).forEach((b) => { x[b] = side0(x[b]); norm(x[b]); }); });
  norm(def.steps);
  def.trigger = def.trigger || 'lead_novo';
  def.also = (def.also || []).filter((k) => k !== def.trigger && tinfo(k));
  def.settings = Object.assign({ exits: [], reentry: false, reentry_days: 30 }, def.settings || {});
  def.filter = Object.assign(FBLANK(), def.filter || {});
  if (!def.settings.reentry_days) def.settings.reentry_days = 30;
  const cat = !!cfg.catalog; // régua pronta do SiSFarm: só para ver, com "Fazer uma cópia"
  const ro = !!cfg.active || cat;
  const st = {
    mode: ro ? 'ativ' : 'editor', panel: ro ? 'ativ' : 'pal', ptab: def.steps.length ? 'acoes' : 'acoes', q: '', sel: null, draft: null,
    insert: null, level: cfg.level || 'sugere', zoom: 1, test: null, testLead: null, leads: [], drag: null, menu: null, moving: null, fcount: null, allUf: false,
    saving: false, drawer: false, period: 'tudo', loading: false, people: null, pick: null, pSel: null, leaving: false,
    compact: (() => { try { return localStorage.getItem('reCompact') === '1'; } catch (_) { return false; } })(),
  };
  // desfazer / refazer: fotos do desenho a cada mudança
  const hist = { list: [], at: -1, busy: false };
  if (ro) root.classList.add('is-ro');

  // ---------- definição ----------
  const isMsg = (x) => x && ['email', 'whatsapp', 'equipe'].includes(x.type);
  const clone = (x) => JSON.parse(JSON.stringify(x));
  const payload = () => {
    const d = JSON.parse(JSON.stringify(def, (k, v) => (k === '_new' ? undefined : v)));
    const names = {};
    [d.trigger, ...(d.also || [])].forEach((k) => { const n = nameOf(k); if (n) names[k] = n; });
    if (Object.keys(names).length) d.names = names; else delete d.names;
    return d;
  };
  const snap = () => JSON.stringify([payload(), st.level]);
  let baseline = cfg.key ? snap() : '';
  // Caminho de um passo: "2" na linha principal; "2.no.1" é o 2º passo do Não do passo 2 (e assim por diante).
  // Lista: "" é a linha principal; "2.no" é o lado Não do passo 2.
  const isBr = (x) => !!x && (x.type === 'se' || x.type === 'ate' || x.type === 'dividir');
  const listAt = (lp) => {
    let arr = def.steps;
    if (!lp) return arr;
    const s = String(lp).split('.');
    for (let k = 0; k < s.length; k += 2) { const node = arr && arr[Number(s[k])]; arr = node ? node[s[k + 1]] : null; }
    return arr || [];
  };
  const splitPath = (path) => { const s = String(path).split('.'); const i = Number(s.pop()); return [s.join('.'), i]; };
  const pathIn = (lp, i) => (lp ? `${lp}.${i}` : String(i));
  const get = (path) => { const [lp, i] = splitPath(path); return listAt(lp)[i]; };
  const put = (path, v) => { const [lp, i] = splitPath(path); listAt(lp)[i] = v; };
  const depthOf = (lp) => (lp ? String(lp).split('.').length / 2 : 0);
  const keyOf = (path) => {
    const s = String(path).split('.');
    let key = s[0];
    for (let k = 1; k < s.length; k += 2) { const prefix = key + (s[k] === 'yes' ? 's' : s[k] === 'no' ? 'n' : s[k]); const j = Number(s[k + 1]); key = j === 0 ? prefix : `${prefix}${j}`; }
    return key;
  };
  const grpOf = (x, b) => (x.groups || [])[LET.indexOf(b)] || {};
  const sideName = (x, b) => {
    if (x && x.type === 'dividir') { const g = grpOf(x, b); return `Grupo ${b.toUpperCase()}${g.label ? ` · ${g.label}` : ''} · ${g.pct || 0}%`; }
    return x && x.type === 'ate' ? (b === 'yes' ? 'Aconteceu' : 'Passou o prazo') : (b === 'yes' ? 'Sim' : 'Não');
  };
  const sideTone = (x, b) => (x.type === 'dividir' ? (x.chosen && x.chosen !== b ? 'is-grp is-lost' : 'is-grp') : b === 'yes' ? 'is-yes' : x.type === 'ate' ? 'is-wait' : 'is-no');
  const walkAll = (fn, arr = def.steps, lp = '') => arr.forEach((x, i) => { const p = pathIn(lp, i); fn(x, p); if (isBr(x)) sidesOf(x).forEach((b) => walkAll(fn, x[b], `${p}.${b}`)); });
  const total = () => { let n = 0; walkAll(() => { n += 1; }); return n; };
  const parseIns = (v) => { const [lp, at] = String(v).split('|'); return { list: lp || '', at: Number(at) || 0 }; };
  const remember = () => {
    if (ro || hist.busy) return;
    const cur = JSON.stringify(payload());
    if (cur === hist.list[hist.at]) { histBtns(); return; }
    hist.list = hist.list.slice(0, hist.at + 1);
    hist.list.push(cur);
    if (hist.list.length > 80) hist.list.shift();
    hist.at = hist.list.length - 1;
    histBtns();
  };
  const histBtns = () => {
    const u = $('[data-undo]'); const r = $('[data-redo]');
    if (u) u.disabled = ro || hist.at <= 0;
    if (r) r.disabled = ro || hist.at >= hist.list.length - 1;
    const c = $('[data-compact]'); if (c) c.setAttribute('aria-pressed', String(st.compact));
  };
  const travel = (dir) => {
    const to = hist.at + dir;
    if (ro || to < 0 || to >= hist.list.length) return;
    leaveStep(() => {
      hist.at = to;
      const snapDef = JSON.parse(hist.list[to]);
      Object.keys(def).forEach((k) => { delete def[k]; });
      Object.assign(def, snapDef);
      st.sel = null; st.draft = null; st.insert = null; st.menu = null;
      hist.busy = true; paint(); hist.busy = false; histBtns();
      say(dir < 0 ? 'Desfeito.' : 'Refeito.');
    });
  };
  const fit = () => {
    const box = $('[data-re-flow]'); const cvEl = $('[data-re-cv]');
    box.style.zoom = 1;
    // a folga em volta (para arrastar o desenho) não conta no encaixe
    const cs = getComputedStyle(box); const px = (k) => parseFloat(cs[k]) || 0;
    const w = box.scrollWidth - px('paddingLeft') - px('paddingRight') + 32; const h = box.scrollHeight - px('paddingBottom') + 96;
    const z = Math.min(1, (cvEl.clientWidth - 24) / w, (cvEl.clientHeight - 24) / h);
    st.zoom = Math.max(0.4, Math.floor(z * 20) / 20);
    paintFlow();
    cvEl.scrollTo({ left: Math.max(0, (cvEl.scrollWidth - cvEl.clientWidth) / 2), top: 0, behavior: reduce ? 'auto' : 'smooth' });
  };
  const blank = (type) => {
    if (type === 'esperar') return { type, days: 2 };
    if (type === 'se') return { type, cond: Object.keys(cfg.conditions)[0], yes: [], no: [] };
    if (type === 'etapa') return { type, stage: 'lead' };
    if (type === 'teste') return { type, days: 7 };
    if (type === 'regua') return { type, flow: '', name: '' };
    if (type === 'etiqueta') return { type, tag: TAGS[0] || '', remove: false };
    if (type === 'ate') return { type, cond: cfg.untilOrder[0], days: 3, yes: [], no: [] };
    if (type === 'dividir') return { type, groups: [{ label: '', pct: 50 }, { label: '', pct: 50 }], a: [], b: [], days: 14, by: 'clicaram', chosen: null };
    if (type === 'equipe') return { type, subject: 'Ligar para {nome}', body: '', _new: true };
    return { type, subject: type === 'email' ? '{nome}, ' : '', body: '', cta_label: type === 'email' ? 'Ver como funciona' : 'Ver o SiSFarm', cta_destination: 'inicio', _new: true };
  };
  const fill = (t) => String(t || '').replace(/\{(nome|fazenda|cidade)\}/g, (_, k) => SAMPLE[k]);
  const plain = (t) => String(t || '').replace(/\[(novo|check)\]/g, '').replace(/[#>*=_-]+/g, ' ').replace(/\s+/g, ' ').trim();
  const heading = (m) => { const h = String(m.body || '').split('\n').find((l) => /^##\s/.test(l)); return h ? h.replace(/^##\s*/, '') : m.subject; };
  const trig = () => tinfo(def.trigger) || ['', ''];
  const draftDirty = () => !!(st.draft && st.sel && JSON.stringify(st.draft) !== JSON.stringify(get(st.sel)));
  const view = (path) => (st.draft && st.sel === path ? st.draft : get(path));
  const where = (path) => {
    const s = String(path).split('.');
    let out = `Passo ${Number(s[0]) + 1}`;
    let arr = def.steps; let node = arr[Number(s[0])];
    for (let k = 1; k < s.length; k += 2) { out += ` · ${sideName(node, s[k])} · ${Number(s[k + 1]) + 1}º`; arr = node ? node[s[k]] : []; node = arr[Number(s[k + 1])]; }
    return out;
  };
  const pending = () => {
    const out = [];
    walkAll((x, p) => { if (isMsg(x) && x._new) out.push(`${where(p)} · ${LABEL[x.type]}`); });
    if (draftDirty() && !out.some((t) => t.startsWith(where(st.sel)))) out.unshift(`${where(st.sel)} · mudanças no painel`);
    return out;
  };
  const dirty = () => !ro && (!cfg.key || snap() !== baseline || draftDirty());
  const msgCount = () => { let n = 0; walkAll((x) => { if (isMsg(x)) n += 1; }); return n; };
  const days = () => def.steps.reduce((a, x) => a + (x.type === 'esperar' ? Number(x.days) || 0 : 0), 0);

  const room = (lp, n = 1, type = '') => {
    if (!lp && def.steps.length + n > cfg.max) { say(`Use no máximo ${cfg.max} passos na linha principal. Dá para colocar mais dentro do Sim e do Não.`, true); return false; }
    if (total() + n > cfg.maxTotal) { say(`Use no máximo ${cfg.maxTotal} passos ao todo.`, true); return false; }
    if ((type === 'se' || type === 'ate' || type === 'dividir') && depthOf(lp) >= cfg.maxDepth) { say(`No máximo ${cfg.maxDepth} perguntas ou divisões uma dentro da outra.`, true); return false; }
    return true;
  };
  const addStep = (lp, at, type) => {
    const arr = listAt(lp);
    // "Passar para outra régua" é sempre o último: o que vier depois entra antes dele
    if (at > 0 && at === arr.length && arr[at - 1] && arr[at - 1].type === 'regua') { at -= 1; if (type === 'regua') { say('Já há um “Passar para outra régua” no fim deste caminho.', true); return null; } }
    const items = [blank(type)];
    if (isMsg(items[0]) && isMsg(arr[at - 1])) items.unshift(blank('esperar'));
    if (isMsg(items[0]) && isMsg(arr[at])) items.push(blank('esperar'));
    if (!room(lp, items.length, type)) return null;
    arr.splice(at, 0, ...items);
    if (items.length > 1) say('Coloquei uma espera de 2 dias entre as duas mensagens. Ajuste se quiser.');
    return pathIn(lp, at + items.findIndex((x) => x.type === type));
  };
  const moveStep = (lp, from, to) => {
    const arr = listAt(lp);
    if (to === from || to === from + 1) return;
    const [x] = arr.splice(from, 1);
    arr.splice(to > from ? to - 1 : to, 0, x);
  };
  // Quantos níveis de pergunta/divisão o passo leva junto (0 = não é pergunta nem divisão)
  const levels = (x) => (isBr(x) ? 1 + Math.max(0, ...sidesOf(x).flatMap((b) => (x[b] || []).map(levels))) : 0);
  const inside = (lp, path) => lp === String(path) || String(lp).startsWith(`${path}.`);
  // Leva um passo (com o que tiver dentro) para outro ponto da régua, inclusive outro caminho. Devolve o novo caminho.
  const relocate = (path, lp, at) => {
    const [slp, si] = splitPath(path);
    const x = get(path);
    if (!x) return null;
    if (inside(lp, path)) { say('Não dá para pôr um passo dentro dele mesmo.', true); return null; }
    if (slp === lp) { moveStep(lp, si, at); return pathIn(lp, at > si ? at - 1 : at); }
    if (!lp && def.steps.length + 1 > cfg.max) { say(`Use no máximo ${cfg.max} passos na linha principal.`, true); return null; }
    if (levels(x) && depthOf(lp) + levels(x) > cfg.maxDepth) { say(`No máximo ${cfg.maxDepth} perguntas ou divisões uma dentro da outra.`, true); return null; }
    const dest = listAt(lp); // a lista de destino continua a mesma mesmo se a origem mudar de posição
    if (x.type === 'regua') {
      if (dest.length && dest[dest.length - 1].type === 'regua') { say('Já há um “Passar para outra régua” no fim desse caminho.', true); return null; }
      at = dest.length; // passar para outra régua é sempre o último
    } else if (at > 0 && at === dest.length && dest[at - 1] && dest[at - 1].type === 'regua') at -= 1;
    const src = listAt(slp);
    src.splice(si, 1);
    dest.splice(at, 0, x);
    let found = null; walkAll((y, p) => { if (y === x) found = p; });
    const owner = slp ? get(slp.slice(0, slp.lastIndexOf('.'))) : null;
    if (owner && owner.type === 'se' && !sidesOf(owner).some((b) => (owner[b] || []).length)) say('A pergunta ficou sem passos no Sim e no Não: coloque um passo nela ou apague antes de salvar.', true);
    else if (isMsg(x) && found !== null) { const [nl, ni] = splitPath(found); const arr = listAt(nl); if (isMsg(arr[ni - 1]) || isMsg(arr[ni + 1])) say('Ficaram duas mensagens seguidas: ponha uma espera entre elas.'); }
    return found;
  };

  // ---------- topo ----------
  const paintTop = () => {
    const s = $('[data-re-status]');
    const lv = (cfg.levels[st.level] || ['Sugere'])[0];
    if (cat) { s.className = `re-pill${cfg.active ? ' is-on' : ''}`; s.innerHTML = `${ic('ready', 'is-sm')}Pronta do SiSFarm · ${cfg.active ? 'Ligada' : 'Desligada'}`; }
    else if (cfg.active) { s.className = 're-pill is-on'; s.innerHTML = `${ic('power', 'is-sm')}Ligada · ${esc(lv)}`; }
    else if (cfg.origin === 'ia' && !cfg.approved) { s.className = 're-pill is-ia'; s.textContent = 'Sugerida pela IA'; }
    else { s.className = 're-pill'; s.textContent = cfg.key ? 'Desligada' : 'Nova, ainda não salva'; }
    $('[data-re-dirty]').hidden = !(cfg.key && dirty());
    $('[data-re-title]').textContent = (def.name || '').trim() || 'Nova régua';
    $('[data-re-rename]').hidden = ro;
    $('[data-re-tabs]').innerHTML = [['editor', 'flow', 'Editor'], ['config', 'sliders', 'Configurações'], ['ativ', 'activity', 'Atividade']]
      .map(([k, i, l]) => `<button type="button" class="re-tab${st.mode === k ? ' is-on' : ''}" data-mode="${k}"${st.mode === k ? ' aria-current="page"' : ''}>${ic(i, 'is-sm')}${l}</button>`).join('');
    const ban = $('[data-re-ban]');
    if (ban) ban.hidden = !cat || st.mode === 'config';
    $('[data-re-acts]').innerHTML = cat
      ? `<button type="button" class="re-btn" data-act="test">${ic('flask', 'is-sm')}Testar</button><button type="button" class="re-btn is-pri" data-act="copy">${ic('copy', 'is-sm')}Fazer uma cópia para mudar</button>`
      : ro
      ? `<button type="button" class="re-btn" data-act="test">${ic('flask', 'is-sm')}Testar</button><button type="button" class="re-btn" data-act="off">${ic('power', 'is-sm')}Desligar para editar</button>`
      : `<button type="button" class="re-btn" data-act="test">${ic('flask', 'is-sm')}Testar</button><button type="button" class="re-btn" data-act="save"${st.saving ? ' disabled' : ''}>${ic('save', 'is-sm')}Salvar régua</button><button type="button" class="re-btn is-pri" data-act="on"${st.saving ? ' disabled' : ''}>${ic('power', 'is-sm')}Ligar régua</button>`;
    document.title = `${(def.name || '').trim() || 'Nova régua'} · SiSFarm Marketing`;
  };

  // ---------- desenho ----------
  const thumb = (m) => {
    if (m.type === 'whatsapp') return `<div class="re-bub">${esc(fill(m.body) || 'Escreva a mensagem do WhatsApp.')}</div>`;
    if (m.type === 'equipe') return `<span>Tarefa: <strong>${esc(fill(m.subject) || 'diga o que a equipe deve fazer')}</strong></span>${m.who || m.due ? `<span class="re-hint">${[m.who ? `Para ${esc(m.who)}` : '', m.due ? `prazo de ${dias(m.due)}` : ''].filter(Boolean).join(' · ')}</span>` : ''}`;
    const first = plain(fill(String(m.body || '').split('\n').find((l) => l.trim() && !/^##/.test(l)) || ''));
    return `<div class="re-thumb"><div class="re-thumb-cap">${esc(plain(fill(heading(m))) || 'Assunto do e-mail')}</div><div class="re-thumb-b">${first ? `<span class="re-thumb-t">${esc(first)}</span>` : '<div class="re-ln" style="width:90%"></div>'}<div class="re-ln" style="width:78%"></div>${m.cta_label ? `<span class="re-tbtn">${esc(m.cta_label)}</span>` : ''}</div></div>`;
  };
  const title = (m) => {
    if (m.type === 'email') return `E-mail · ${fill(m.subject) || 'sem assunto'}`;
    if (m.type === 'whatsapp') return 'WhatsApp';
    return 'Avisar a equipe';
  };
  const DAYS = ['S', 'T', 'Q', 'Q', 'S', 'S', 'D'];
  const DAYN = ['seg', 'ter', 'qua', 'qui', 'sex', 'sáb', 'dom'];
  const hm = (t) => { const [h, m] = String(t).split(':'); return Number(m) ? `${Number(h)}h${m}` : `${Number(h)}h`; };
  const tags = (x) => {
    const out = [];
    if (x.off) out.push(`<span class="re-res is-no">${ic('power', 'is-sm')}Desligado · pulado</span>`);
    if (x.window) out.push(`<span class="re-res is-time">${ic('esperar', 'is-sm')}${hm(x.window.from)} às ${hm(x.window.to)}</span>`);
    return out.length ? `<div class="re-tags">${out.join('')}</div>` : '';
  };
  const testBadge = (path) => {
    if (!st.test) return '';
    if (path === 'trig') { const [tone] = st.test.entry; return `<span class="re-res ${tone === 'ok' ? 'is-ok' : 'is-skip'}">${ic(tone === 'ok' ? 'check' : 'alert', 'is-sm')}${tone === 'ok' ? 'Entraria' : 'Hoje não entraria'}</span>`; }
    const key = keyOf(path);
    const s = st.test.steps.find((x) => x.key === key);
    if (!s) return `<span class="re-res is-no">${ic('arrow', 'is-sm')}Não passa aqui</span>`;
    const x = get(path);
    if (isBr(x)) return `<span class="re-res is-ok">${ic('check', 'is-sm')}${esc(x.type === 'dividir' ? `Cai no Grupo ${String(s.answer || '').toUpperCase()}` : sideName(x, s.answer ? 'yes' : 'no'))}</span>`;
    if (s.skip || s.warn) return `<span class="re-res is-skip">${ic('alert', 'is-sm')}${esc(s.skip ? 'Pulado' : 'Seguraria')}</span>`;
    return `<span class="re-res is-ok">${ic('check', 'is-sm')}${esc(s.when)}</span>`;
  };
  const band = (path) => {
    const a = cfg.activity;
    if (st.mode !== 'ativ' || !a) return '';
    if (path === 'trig') return `<button type="button" class="re-band" data-people="trig"><span><b>${a.totals.entraram}</b> entraram</span><span><b>${a.totals.sairam}</b> saíram antes</span>${a.goal ? `<span class="re-band-goal">${ic('check', 'is-sm')}<b>${a.totals.meta}</b> na meta</span>` : ''}</button>`;
    const key = keyOf(path);
    const here = a.here[key] || 0;
    const s = a.steps[key];
    const parts = [`<span>Agora aqui <b>${here}</b></span>`];
    const g = (a.goals || {})[key]; if (g) parts.push(`<span class="re-band-goal">${ic('check', 'is-sm')}Meta <b>${g}</b></span>`);
    if (s) {
      parts.push(`<span>Enviadas <b>${s.enviadas}</b></span>`);
      if (s.enviadas) parts.push(`<span>Abriram <b>${Math.round((100 * s.abriram) / s.enviadas)}%</b></span>`, `<span>Cliques <b>${Math.round((100 * s.clicaram) / s.enviadas)}%</b></span>`);
      if (s.aguardam) parts.push(`<span>Aguardam você <b>${s.aguardam}</b></span>`);
    }
    return `<button type="button" class="re-band" data-people="${path}">${parts.join('')}</button>`;
  };
  const menu = (path) => {
    if (st.menu !== path) return '';
    const [lp, i] = splitPath(path);
    const n = listAt(lp).length;
    const x = get(path);
    const items = [['edit', 'pencil', 'Editar'], ...(isMsg(x) ? [['off', 'power', x.off ? 'Ligar passo' : 'Desligar passo']] : []), ['dup', 'copy', 'Duplicar'], ['up', 'up', 'Subir', i === 0], ['down', 'down', 'Descer', i === n - 1], ['move', 'swap', 'Mover para outro ponto'], ['del', 'trash', 'Apagar']];
    return `<div class="re-menu" role="menu" data-menu>${items.map(([k, icon, l, off]) => `<button type="button" role="menuitem" class="re-mi${k === 'del' ? ' is-danger' : ''}" data-mi="${k}:${path}"${off ? ' disabled' : ''}>${ic(icon, 'is-sm')}${l}</button>`).join('')}</div>`;
  };
  const card = (path) => {
    const x = view(path);
    const sel = st.sel === path;
    const top = !String(path).includes('.');
    const pend = !ro && (x._new || (sel && draftDirty()));
    const drag = !ro && st.mode === 'editor' ? ' draggable="true"' : '';
    const dots = !ro && st.mode === 'editor' ? `<button type="button" class="re-ib is-sm" data-dots="${path}" aria-label="Mais ações do passo" aria-haspopup="menu" aria-expanded="${st.menu === path}">${ic('more', 'is-dot')}</button>` : '';
    const cls = `re-card${sel ? ' is-sel' : ''}${pend ? ' is-pend' : ''}${top ? '' : ' is-sm'}${x.off ? ' is-off' : ''}`;
    if (x.type === 'esperar' || isBr(x) || isAct(x)) {
      const label = stepName(path);
      const tb = testBadge(path);
      return `<div class="${cls} is-pill" data-card="${path}"${drag}><div class="re-card-h"><button type="button" class="re-open" data-open="${path}">${isAct(x) ? kb('acao', ACTS[x.type]) : kb('regra', x.type === 'ate' ? 'hour' : x.type === 'dividir' ? 'split' : x.type)}<b>${esc(label)}</b></button>${dots}</div>${tb ? `<div class="re-card-b" style="padding-top:0">${tb}</div>` : ''}${band(path)}${menu(path)}</div>`;
    }
    return `<div class="${cls}" data-card="${path}"${drag}><div class="re-card-h"><button type="button" class="re-open" data-open="${path}">${kb('acao', x.type)}<b>${esc(title(x))}</b></button>${dots}</div><div class="re-card-b">${pend ? `<span class="re-pend">${ic('alert', 'is-sm')}Defina e salve este passo</span>` : ''}${tags(x)}${thumb(x)}${testBadge(path)}</div>${band(path)}${menu(path)}</div>`;
  };
  const conn = (lp, at, h = 48) => {
    if (st.moving) {
      const [mlp, mi] = splitPath(st.moving);
      const same = mlp === lp && (at === mi || at === mi + 1);
      const ok = !same && !inside(lp, st.moving);
      return `<div class="re-conn" style="height:${h}px">${ok ? `<button type="button" class="re-drop is-pick" data-plus="${lp}|${at}">${ic('plus', 'is-sm')}Pôr aqui</button>` : ''}</div>`;
    }
    const on = st.insert && st.insert.list === lp && st.insert.at === at;
    const plus = !ro && st.mode === 'editor' ? `<button type="button" class="re-plus${on ? ' is-on' : ''}" data-plus="${lp}|${at}" aria-label="Colocar um passo aqui"><span>${ic('plus', 'is-sm')}</span></button><span class="re-drop">${ic('plus', 'is-sm')}Solte o passo aqui</span>` : '';
    return `<div class="re-conn" style="height:${h}px" data-drop="${lp}|${at}">${plus}</div>`;
  };
  const seqHtml = (lp) => {
    const arr = listAt(lp);
    const h0 = lp ? 30 : 48;
    let h = '';
    arr.forEach((x, i) => {
      const p = pathIn(lp, i);
      h += conn(lp, i, h0) + card(p);
      if (isBr(x)) { const sd = sidesOf(x); h += `<div class="re-conn" style="height:14px"></div><div class="re-br${sd.length === 3 ? ' is-3' : ''}">${sd.map((b) => branch(p, b)).join('')}</div>`; }
    });
    return h + conn(lp, arr.length, h0);
  };
  const branch = (path, b) => {
    const lp = `${path}.${b}`;
    const x = get(path);
    const on = st.insert && st.insert.list === lp;
    const body = listAt(lp).length ? seqHtml(lp) : (ro || st.mode !== 'editor'
      ? '<div class="re-slot" style="cursor:default">Sem passos: segue a régua</div>'
      : `<button type="button" class="re-slot${on ? ' is-hot' : ''}" data-plus="${lp}|0" data-drop="${lp}|0">${ic('plus', 'is-sm')}<b>Sem passos</b><span>Solte ou clique para pôr um passo</span></button>`);
    const tone = sideTone(x, b);
    return `<div class="re-br-c"><span class="re-br-l ${tone}">${esc(sideName(x, b))}</span>${listAt(lp).length ? '' : '<div class="re-conn" style="height:22px"></div>'}${body}</div>`;
  };
  const paintFlow = () => {
    const box = $('[data-re-flow]');
    const t = trig();
    const tsel = st.sel === 'trig';
    let h = `<div class="re-card${tsel ? ' is-sel' : ''}" data-card="trig" data-trigdrop><div class="re-card-h"><button type="button" class="re-open" data-open="trig">${kb('trig', 'trig')}<b>Quando começa</b></button></div><div class="re-card-b"><span><strong>${esc(t[0])}</strong></span>${def.trigger === 'calendario' && def.season ? `<span>${esc(season())}</span>` : ''}<span class="re-hint">Sai sozinho quando: ${esc((t[1] || '').toLowerCase())}</span>${testBadge('trig')}</div>${band('trig')}</div>`;
    const canAdd = !ro && st.mode === 'editor' && def.trigger !== 'calendario' && def.also.length < 2;
    if (def.also.length || canAdd) {
      const edit = !ro && st.mode === 'editor';
      const extras = def.also.map((k) => `<span class="re-or" aria-hidden="true">OU</span><div class="re-card re-trig-x${tsel ? ' is-sel' : ''}" data-trigx="${k}"><div class="re-card-h"><button type="button" class="re-open" data-open="trig">${kb('trig', 'trig')}<b>Quando começa</b></button>${edit ? `<button type="button" class="re-ib is-sm" data-trigdel="${k}" aria-label="Tirar o gatilho ${esc(tinfo(k)[0])}">${ic('x', 'is-sm')}</button>` : ''}</div><div class="re-card-b"><span><strong>${esc(tinfo(k)[0])}</strong></span><span class="re-hint">Sai sozinho quando: ${esc(tinfo(k)[1].toLowerCase())}</span></div></div>`).join('');
      const add = canAdd ? `<button type="button" class="re-trig-add" data-trigadd>${ic('plus', 'is-sm')}<b>Solte outro gatilho</b><span>Vale um OU outro</span></button>` : '';
      h = `<div class="re-trigs">${h}${extras}${add}</div>${def.also.length ? '<span class="re-or-note">OU · basta um deles</span>' : ''}`;
    }
    if (!def.steps.length) {
      h += `<div class="re-conn" style="height:36px"></div><div class="re-empty" data-drop="|0"><b>A régua ainda não tem passos</b><p>${ro ? 'Sem passos.' : 'Arraste um envio da paleta para cá, ou clique para escolher. A primeira mensagem sai assim que a pessoa entra.'}</p>${ro ? '' : `<button type="button" class="re-btn is-sm" data-plus="|0">${ic('plus', 'is-sm')}Colocar o primeiro passo</button>`}</div>`;
    } else {
      h += seqHtml('');
    }
    h += `${def.steps.length ? '' : '<div class="re-conn" style="height:28px"></div>'}<span class="re-exit">${ic('exit', 'is-sm')}Saída</span>`;
    box.innerHTML = h;
    const mb = $('[data-re-move]');
    if (mb) { const was = !mb.hidden; mb.hidden = !st.moving; if (st.moving) { $('[data-re-movename]').textContent = `“${stepName(st.moving)}”`; if (!was) A(mb, [{ opacity: 0, transform: 'translateY(-6px)' }, { opacity: 1, transform: 'none' }], { duration: 180 }); } }
    root.classList.toggle('is-moving', !!st.moving);
    if (st.moving) $(`[data-card="${st.moving}"]`, box)?.classList.add('is-movesrc');
    box.style.zoom = st.zoom;
    box.classList.toggle('is-compact', st.compact);
    $('[data-re-zoomv]').textContent = `${Math.round(st.zoom * 100)}%`;
    remember();
    const mn = $('[data-menu]', box);
    if (mn) { const r = mn.getBoundingClientRect(); const cv = $('[data-re-cv]').getBoundingClientRect(); if (r.bottom > cv.bottom - 8) mn.classList.add('is-up'); A(mn, [{ opacity: 0, transform: 'translateY(-4px)' }, { opacity: 1, transform: 'none' }], { duration: 140 }); }
  };
  const season = () => {
    const s = def.season || {};
    const m = cfg.months[(s.month || 1) - 1] || '';
    const stages = (s.stages || []).map((k) => (cfg.stages[k] || k).toLowerCase()).join(' e ');
    return `${s.from || 1} a ${s.to || 15} de ${m} · ${stages}${s.coffee ? ` · café ${s.coffee}` : ''}`;
  };

  // ---------- painel lateral ----------
  const head = (kind, icon, h2, p, close = true) => `<div class="re-ph">${kind ? kb(kind, icon, true) : ''}<div><h2>${h2}</h2>${p ? `<p>${p}</p>` : ''}</div>${close ? `<button type="button" class="re-ib" data-close aria-label="Fechar painel">${ic('x')}</button>` : ''}</div>`;
  const PALETTE = {
    gatilhos: () => [...Object.entries(cfg.triggers).map(([k, [l, stop]]) => ({ kind: 'trig', key: k, icon: 'trig', label: l, sub: `Sai quando: ${stop.toLowerCase()}`, cur: def.trigger === k || def.also.includes(k) })),
      ...TFAM.map(([f, l, sub, k]) => (k ? { kind: 'trig', key: k, icon: 'trig', label: l, sub, cur: fam(def.trigger) === f || def.also.some((x) => fam(x) === f) } : { soon: true, soonText: 'Sem campanha', icon: 'trig', label: l }))],
    regras: () => [{ kind: 'regra', key: 'esperar', icon: 'esperar', label: 'Esperar', sub: 'De 1 a 60 dias' }, { kind: 'regra', key: 'se', icon: 'se', label: 'Pergunta Sim / Não', sub: 'Clicou? Usou o SiSFarm? Tem etiqueta?' }, { kind: 'regra', key: 'ate', icon: 'hour', label: 'Esperar até acontecer', sub: 'Uso do SiSFarm, clique, etapa ou etiqueta' }, { kind: 'regra', key: 'dividir', icon: 'split', label: 'Dividir em grupos', sub: 'Teste A/B: cada pessoa cai num grupo' }],
    acoes: () => [{ kind: 'acao', key: 'email', icon: 'email', label: 'Enviar e-mail' }, { kind: 'acao', key: 'whatsapp', icon: 'whatsapp', label: 'Enviar WhatsApp' }, { kind: 'acao', key: 'equipe', icon: 'equipe', label: 'Avisar a equipe', sub: 'Vira tarefa no Relatório da IA' }, { kind: 'acao', key: 'etapa', icon: 'arrow', label: 'Mudar etapa do lead', sub: 'Só de quem ainda não tem conta' }, { kind: 'acao', key: 'etiqueta', icon: 'tag', label: 'Colocar ou tirar etiqueta', sub: 'Separa interesses para perguntas e filtros' }, { kind: 'acao', key: 'teste', icon: 'hour', label: 'Estender o teste grátis', sub: 'Mais dias para quem ainda não usou' }, { kind: 'acao', key: 'regua', icon: 'swap', label: 'Passar para outra régua', sub: 'Último passo: a outra régua continua' }],
  };
  const palItem = (it) => (it.soon
    ? `<div class="re-pal is-off" aria-disabled="true">${kb('off', it.icon)}<span>${esc(it.label)}</span><span class="re-soon">${esc(it.soonText || 'Em breve')}</span></div>`
    : `<button type="button" class="re-pal${it.cur ? ' is-cur' : ''}" draggable="true" data-pal="${it.kind}:${it.key}"${it.cur ? ' aria-current="true"' : ''}>${kb(it.kind, it.icon)}<span>${esc(it.label)}${it.sub ? `<small>${esc(it.sub)}</small>` : ''}</span><span class="re-grip">${ic('grip', 'is-dot is-sm')}</span></button>`);
  const panelPal = () => {
    const q = st.q.trim().toLowerCase();
    const tabs = [['gatilhos', 'trig', 'Gatilhos'], ['regras', 'esperar', 'Regras'], ['acoes', 'email', 'Ações']];
    let list;
    if (q) list = tabs.flatMap(([k]) => PALETTE[k]()).filter((it) => it.label.toLowerCase().includes(q));
    else list = PALETTE[st.ptab]();
    const insTxt = () => {
      const { list: lp, at } = st.insert;
      if (at > 0) return `Colocando depois de <b>${esc(stepName(pathIn(lp, at - 1)))}</b>`;
      if (!lp) return 'Colocando no <b>começo</b> da régua';
      const [owner, b] = [lp.slice(0, lp.lastIndexOf('.')), lp.slice(lp.lastIndexOf('.') + 1)];
      return `Colocando no começo do <b>${esc(sideName(get(owner), b))}</b> de “${esc(stepName(owner))}”`;
    };
    const ins = st.insert ? `<div class="re-where"><span>${insTxt()}</span><button type="button" class="re-btn is-sm" data-noinsert>Cancelar</button></div>` : '';
    const help = { gatilhos: 'Quando a pessoa entra na régua. Clique para trocar; arraste para o lado do gatilho do desenho para valer um OU outro.', regras: 'Esperas e perguntas deixam a régua no ritmo certo.', acoes: 'O que a régua faz: manda mensagem, avisa a equipe, muda a etapa, põe etiqueta, estende o teste ou passa para outra régua.' }[st.ptab];
    return `${small() ? head('', '', 'Blocos', 'Toque num bloco para colocar na régua') : ''}<div class="re-pb">${ins}
      <label class="re-search">${ic('search', 'is-sm')}<input type="search" placeholder="Buscar bloco" value="${esc(st.q)}" data-q aria-label="Buscar bloco"></label>
      ${q ? '' : `<div class="re-ptabs" role="tablist">${tabs.map(([k, i, l]) => `<button type="button" class="re-ptab${st.ptab === k ? ' is-on' : ''}" role="tab" aria-selected="${st.ptab === k}" data-ptab="${k}">${ic(i, 'is-sm')}${l}</button>`).join('')}</div><p class="re-hint">${help}</p>`}
      ${list.map(palItem).join('') || '<p class="re-hint">Nenhum bloco com esse nome.</p>'}
      <div class="re-grp is-soft" style="margin-top:auto"><span class="re-hint">${ic('info', 'is-sm')} ${small() ? 'Toque no + entre os passos para escolher onde entra.' : 'Arraste para o desenho ou clique para colocar no fim. Clique num passo para mudar.'}</span></div></div>`;
  };
  const stepName = (path) => {
    const x = get(path); if (!x) return '';
    if (x.type === 'esperar') return `Esperar ${x.days} dia${Number(x.days) === 1 ? '' : 's'}`;
    if (x.type === 'se') return clabel(x.cond);
    if (isAct(x)) return actName(x);
    if (x.type === 'ate') return `Esperar até: ${low1(ulabel(x.cond))} · no máx. ${x.days} dia${Number(x.days) === 1 ? '' : 's'}`;
    if (x.type === 'dividir') return x.chosen ? `Dividir em grupos · todos pelo Grupo ${x.chosen.toUpperCase()}` : `Dividir em grupos · ${(x.groups || []).map((g) => `${g.pct}%`).join(' / ')}`;
    return title(x);
  };
  const tokens = (f) => `<div class="re-chips">${['nome', 'fazenda', 'cidade'].map((k) => `<button type="button" class="re-tok" data-tok="${f}:${k}">+ ${k}</button>`).join('')}</div>`;
  const panelMsg = () => {
    const m = st.draft;
    const dis = ro ? ' disabled' : '';
    const subj = m.type === 'whatsapp' ? '' : `<div><label class="re-lbl" for="re-subj">${m.type === 'equipe' ? 'O que a equipe deve fazer' : 'Assunto'}</label><input id="re-subj" class="re-in" maxlength="200" data-f="subject" value="${esc(m.subject)}"${dis}>${m.type === 'email' && !ro ? tokens('subject') : ''}</div>`;
    const body = `<div><label class="re-lbl" for="re-body">${m.type === 'equipe' ? 'Detalhes (opcional)' : 'Mensagem'}</label><textarea id="re-body" class="re-in" rows="${m.type === 'equipe' ? 3 : 7}" maxlength="2000" data-f="body"${dis}>${esc(m.body)}</textarea>${m.type !== 'equipe' && !ro ? tokens('body') : ''}${m.type === 'email' ? '<p class="re-hint" style="margin-top:6px">Use ## para título, **negrito** e - para lista. Capa e quadros: ajuste em “Ver e ajustar texto” na régua depois de salvar.</p>' : ''}</div>`;
    const cta = m.type === 'equipe' ? '' : `<div class="re-grid2"><div><label class="re-lbl" for="re-cta">Texto do botão</label><input id="re-cta" class="re-in" maxlength="60" data-f="cta_label" value="${esc(m.cta_label || '')}"${dis}></div><div><label class="re-lbl" for="re-dest">Leva para</label><select id="re-dest" class="re-in" data-f="cta_destination"${dis}>${cfg.dests.map(([k, l]) => `<option value="${k}"${k === (m.cta_destination || 'inicio') ? ' selected' : ''}>${esc(l)}</option>`).join('')}</select></div></div>`;
    const tools = m.type === 'equipe' ? '' : `<div class="re-chips">${m.type === 'email' ? `<button type="button" class="re-btn is-sm" data-preview>${ic('eye', 'is-sm')}Ver prévia</button>` : ''}${ro ? '' : `<button type="button" class="re-btn is-sm" data-pick>${ic('swap', 'is-sm')}Usar modelo</button>`}</div>`;
    const where2 = where(st.sel);
    return `${head('acao', m.type, LABEL[m.type], esc(where2))}<div class="re-pb"><div>${thumb(m)}</div>${tools}${subj}${body}${cta}
      ${stepBox(m)}</div>
      ${ro ? '' : `<div class="re-pf">${draftDirty() ? '<span class="re-hint" style="color:#8A5A00">Alterações não salvas</span>' : ''}<button type="button" class="re-btn" data-cancel>Cancelar</button><button type="button" class="re-btn is-pri" data-savestep>Salvar passo</button></div>`}`;
  };
  const stepBox = (m) => {
    const dis = ro ? ' disabled' : '';
    const w = m.window;
    const sw = `<div class="re-grp"><div class="re-row"><button type="button" class="re-sw${m.off ? '' : ' is-on'}" role="switch" aria-checked="${!m.off}" data-stoff aria-label="Passo ligado"${dis}></button><b class="re-grow">${m.off ? 'Passo desligado' : 'Passo ligado'}</b></div><span class="re-hint">${m.off ? 'A régua pula este passo e segue para o próximo. Nada é apagado: ligue de novo quando quiser.' : 'Desligado, a pessoa passa direto para o próximo passo. Nada é apagado.'}</span></div>`;
    if (m.type === 'equipe') {
      const due = Number(m.due) || 0;
      return `<div class="re-grp"><h3>Quem cuida e até quando</h3>
        <div><label class="re-lbl" for="re-who">Responsável (opcional)</label><input id="re-who" class="re-in" maxlength="40" placeholder="Ex.: Renan, time de vendas" data-f="who" value="${esc(m.who || '')}"${dis}></div>
        <span class="re-lbl">Prazo</span><div class="re-chips">${[0, 1, 2, 3, 7].map((d) => chip(due === d, 'data-edue', d, d ? dias(d) : 'Sem prazo')).join('')}</div>
        <span class="re-hint">O prazo conta a partir do dia em que a tarefa aparece no Relatório da IA. Atrasada fica em vermelho.</span></div>
        <div class="re-grp"><div class="re-row"><button type="button" class="re-sw${m.nowait ? '' : ' is-on'}" role="switch" aria-checked="${!m.nowait}" data-enowait aria-label="Esperar a tarefa ser feita"${dis}></button><b class="re-grow">${m.nowait ? 'A régua segue sem esperar' : 'A régua espera a tarefa ser feita'}</b></div><span class="re-hint">${m.nowait ? 'A tarefa fica no Relatório da IA e a régua anda para o próximo passo na hora.' : 'A pessoa só anda para o próximo passo depois que você marcar a tarefa como feita.'}</span></div>${sw}`;
    }
    const opt = (on, val, label, sub) => `<button type="button" class="re-opt${on ? ' is-on' : ''}" role="radio" aria-checked="${on}" data-win="${val}"${dis}><span class="re-radio"></span><span><b>${label}</b>${sub ? `<small>${esc(sub)}</small>` : ''}</span></button>`;
    const own = w ? `<div class="re-time"><label class="re-lbl" for="re-wf" style="margin:0">Das</label><input id="re-wf" class="re-in" type="time" value="${esc(w.from)}" data-wf="from"${dis}><label class="re-lbl" for="re-wt" style="margin:0">às</label><input id="re-wt" class="re-in" type="time" value="${esc(w.to)}" data-wf="to"${dis}></div>
      <div class="re-wdays" role="group" aria-label="Dias da semana">${DAYS.map((d, i) => `<button type="button" class="re-day${w.days.includes(i) ? ' is-on' : ''}" aria-pressed="${w.days.includes(i)}" aria-label="${DAYN[i]}" data-wday="${i}"${dis}>${d}</button>`).join('')}</div>` : '';
    return `${sw}<div class="re-grp"><h3>Horário de envio</h3><div class="re-opts" role="radiogroup" aria-label="Horário de envio">${opt(!w, 0, 'Igual ao da régua', cfg.windows.join(' ou '))}${opt(!!w, 1, 'Só neste passo', 'Ex.: hora do almoço, quando o produtor olha o celular')}</div>${own}
      <span class="re-hint">${ic('info', 'is-sm')} Nunca mais de ${cfg.weekly} mensagens por semana para a mesma pessoa, em qualquer horário.</span></div>`;
  };
  const famOpt = (on, attr, k, l, sub) => `<button type="button" class="re-opt${on ? ' is-on' : ''}" role="radio" aria-checked="${on}" ${attr}="${esc(k)}"${ro ? ' disabled' : ''}><span class="re-radio"></span><span><b>${esc(l)}</b>${sub ? `<small>${esc(sub)}</small>` : ''}</span></button>`;
  const chip = (on, attr, v, l) => `<button type="button" class="re-chip${on ? ' is-on' : ''}" aria-pressed="${on}" ${attr}="${esc(v)}"${ro ? ' disabled' : ''}>${on ? ic('check', 'is-sm') : ''}${esc(l)}</button>`;
  const tagList = () => `<datalist id="re-tags">${TAGS.map((t) => `<option value="${esc(t)}">`).join('')}</datalist>`;
  // Escolhas de uma chave com família (slot: "cond" = passo aberto; "main" ou 0/1 = gatilhos)
  const famBox = (k, slot) => {
    const f = fam(k); if (!f) return '';
    const p = parts(k);
    const what = (f === 'usou' || f === 'nao_usou') ? `<span class="re-lbl">O que no SiSFarm</span><div class="re-chips">${Object.entries(U).map(([u, [past]]) => chip(p[1] === u, 'data-kp', `${slot}|${f}:${u}${f === 'nao_usou' ? `:${p[2]}` : ''}`, past)).join('')}</div>` : '';
    const days = f === 'nao_usou' ? `<span class="re-lbl">Depois de quantos dias de conta</span><div class="re-chips">${[3, 7, 14, 30].map((d) => chip(Number(p[2]) === d, 'data-kp', `${slot}|nao_usou:${p[1]}:${d}`, dias(d))).join('')}</div>` : '';
    const camp = f === 'campanha' ? `<span class="re-lbl">Qual campanha</span><div class="re-chips">${CAMP.map(([id, n]) => chip(p[1] === String(id), 'data-kp', `${slot}|campanha:${id}`, n)).join('')}</div>` : '';
    const orig = f === 'origem' ? `<span class="re-lbl">De onde veio</span><div class="re-chips">${Object.entries(SRC).filter(([sk]) => sk !== 'direto').map(([sk, sl]) => chip(p[0] === 'origem' && p[1] === sk, 'data-kp', `${slot}|origem:${sk}`, sl)).join('')}</div>${LINKS.length ? `<span class="re-lbl">Ou por um link rastreável</span><div class="re-chips">${LINKS.map(([id, n, src]) => chip(p[0] === 'link' && p[1] === String(id), 'data-kp', `${slot}|link:${id}`, `${n} · ${src}`)).join('')}</div>` : ''}` : '';
    const date = f === 'data' ? `<span class="re-lbl">Qual data</span><div class="re-chips">${chip(p[1] === 'fim_teste', 'data-kp', `${slot}|data:fim_teste:${p[2] || 2}`, 'Teste grátis acabando')}${chip(p[1] === 'aniversario', 'data-kp', `${slot}|data:aniversario`, 'Aniversário da conta')}</div>${p[1] === 'fim_teste' ? `<span class="re-lbl">Quantos dias antes de acabar</span><div class="re-chips">${[1, 2, 3, 5, 7].map((d) => chip(Number(p[2]) === d, 'data-kp', `${slot}|data:fim_teste:${d}`, dias(d))).join('')}</div>` : ''}` : '';
    const stage = f === 'etapa' ? `<span class="re-lbl">Qual etapa</span><div class="re-chips">${Object.entries(SG).map(([sk, sl]) => chip(p[1] === sk, 'data-kp', `${slot}|etapa:${sk}`, sl)).join('')}</div>` : '';
    const tag = f === 'etiqueta' ? `<label class="re-lbl" for="re-ktag">Qual etiqueta</label><input id="re-ktag" class="re-in" maxlength="30" placeholder="Ex.: Interessado em NF-e" list="re-tags" value="${esc(p[1] || '')}" data-ktag="${slot}"${ro ? ' disabled' : ''}>${tagList()}${TAGS.length ? `<div class="re-chips">${TAGS.slice(0, 8).map((t) => chip(p[1] === t, 'data-kp', `${slot}|etiqueta:${t}`, t)).join('')}</div>` : ''}` : '';
    const resp = f === 'respondeu' ? `<span class="re-lbl">A qual mensagem</span><div class="re-chips">${chip(p[1] === 'qualquer', 'data-kp', `${slot}|respondeu:qualquer`, 'Qualquer mensagem')}${CAMP.map(([id, n]) => chip(p[1] === String(id), 'data-kp', `${slot}|respondeu:${id}`, n)).join('')}</div><span class="re-hint">Entra quem responder no WhatsApp (até 7 dias depois). Na resposta, as outras réguas param e a conversa vira tarefa da equipe; esta começa depois, para seguir o contato.</span>` : '';
    const filt = f === 'filtro' ? filterBox() : '';
    if (resp || filt) return `<div class="re-grp is-soft re-fam">${resp}${filt}</div>`;
    const note = f === 'usou' && slot !== 'cond' ? '<span class="re-hint">Entra quem fizer pela primeira vez a partir de agora (até 7 dias depois). Quem já fazia antes não entra.</span>'
      : f === 'nao_usou' ? '<span class="re-hint">Vale para quem está em teste ou é assinante. Sai assim que fizer.</span>'
      : f === 'etapa' && slot !== 'cond' ? '<span class="re-hint">Entra quem mudar de etapa (até 7 dias depois). Sai se mudar de novo.</span>' : '';
    const dnote = f === 'data' ? `<span class="re-hint">${p[1] === 'aniversario' ? 'Assinantes, na semana em que a conta faz 1, 2, 3… anos. Volta todo ano.' : 'Quem está em teste grátis, quando faltar isso ou menos para acabar. Sai se assinar.'}</span>` : '';
    const cnote = f === 'campanha' ? '<span class="re-hint">Entra quem clicar no botão da campanha (até 7 dias depois do clique). Só aparecem campanhas já enviadas.</span>' : f === 'origem' ? '<span class="re-hint">Entra o lead novo (até 7 dias depois de chegar) que veio dessa origem ou desse link.</span>' : '';
    return `<div class="re-grp is-soft re-fam">${what}${days}${camp}${orig}${date}${stage}${tag}${note}${dnote}${cnote}</div>`;
  };
  const filterBox = () => {
    const f = def.filter;
    const on = (field, v) => (f[field] || []).includes(v);
    const fx = (field, v, l) => chip(on(field, v), 'data-fx', `${field}|${v}`, l);
    const area = (k, l) => `<label class="re-farea"><span>${l}</span><input class="re-in" inputmode="decimal" maxlength="9" placeholder="—" value="${esc(f[k] ?? '')}" data-farea="${k}"${ro ? ' disabled' : ''}><span>ha</span></label>`;
    if ((st.fcount === null || st.fcount === undefined) && flabel(f)) { st.fcount = '…'; countFilter(); }
    const ufs = cfg.ufs || [];
    const main = ['MG', 'ES', 'SP', 'BA', 'RO', 'PR', 'GO', 'RJ'].filter((u) => ufs.includes(u));
    const rest = ufs.filter((u) => !main.includes(u));
    return `<span class="re-lbl">Estado</span><div class="re-chips re-uf">${main.map((u) => fx('states', u, u)).join('')}${st.allUf ? rest.map((u) => fx('states', u, u)).join('') : `<button type="button" class="re-chip" data-allufs${ro ? ' disabled' : ''}>Outros estados</button>`}</div>
      <span class="re-lbl">Café</span><div class="re-chips">${(cfg.filterCoffees || []).map((c) => fx('coffee', c, c)).join('')}</div>
      <span class="re-lbl">Área</span><div class="re-row">${area('area_min', 'De')}${area('area_max', 'até')}</div>
      <span class="re-lbl">Etapa</span><div class="re-chips">${Object.entries(SG).map(([k, l]) => fx('stages', k, l)).join('')}</div>
      <span class="re-lbl">Origem</span><div class="re-chips">${Object.entries(SRC).map(([k, l]) => fx('sources', k, l)).join('')}</div>
      ${TAGS.length ? `<span class="re-lbl">Etiqueta</span><div class="re-chips">${TAGS.slice(0, 12).map((t) => fx('tags', t, t)).join('')}</div>` : ''}
      <div class="re-fcount" data-fcount aria-live="polite">${st.fcount === null || st.fcount === undefined ? 'Escolha pelo menos um critério.' : st.fcount}</div>
      <span class="re-hint">Dentro de cada item vale qualquer opção marcada; entre os itens, todos precisam valer. Ao ligar a régua, entra todo mundo que atende hoje; depois, quem passar a atender. Sai quem deixar de atender.</span>`;
  };
  let fTimer = null;
  const countFilter = () => {
    clearTimeout(fTimer);
    fTimer = setTimeout(async () => {
      const box = $('[data-fcount]');
      try {
        const r = await MK.post('/marketing/reguas/filtro/contar', { filter: def.filter });
        st.fcount = `<b>${r.count.toLocaleString('pt-BR')}</b> lead${r.count === 1 ? ' atende' : 's atendem'} hoje`;
      } catch (ex) { st.fcount = esc(ex.message || 'Escolha pelo menos um critério.'); }
      const b2 = $('[data-fcount]'); if (b2 || box) (b2 || box).innerHTML = st.fcount;
    }, 250);
  };
  // outra escolha da mesma família, para não repetir o gatilho principal
  const altKey = (k) => {
    const p = parts(k);
    if (p[0] === 'etapa') return `etapa:${Object.keys(SG).find((x) => x !== p[1])}`;
    if (p[0] === 'data') return p[1] === 'aniversario' ? 'data:fim_teste:2' : 'data:aniversario';
    if (p[0] === 'campanha') { const c = CAMP.find((x) => String(x[0]) !== p[1]); return c ? `campanha:${c[0]}` : k; }
    if (p[0] === 'respondeu') { const c = CAMP.find((x) => String(x[0]) !== p[1]); return p[1] !== 'qualquer' ? 'respondeu:qualquer' : c ? `respondeu:${c[0]}` : k; }
    if (k === FKEY) return k;
    if (p[0] === 'origem' || p[0] === 'link') return `origem:${Object.keys(SRC).find((x) => x !== p[1] && x !== 'direto')}`;
    const u = Object.keys(U).find((x) => x !== p[1]);
    return p[0] === 'nao_usou' ? `nao_usou:${u}:${p[2]}` : `usou:${u}`;
  };
  const setKey = (slot, k) => {
    if (slot === 'cond') { get(st.sel).cond = k; paint(); return; }
    if (slot === 'main') { if (def.also.includes(k)) { say('Esse gatilho já está na régua.'); return; } def.trigger = k; paint(); return; }
    const i = Number(slot);
    if (k === def.trigger || def.also.some((x, j) => j !== i && x === k)) { say('Esse gatilho já está na régua.'); return; }
    def.also[i] = k; paint();
  };
  const panelAct = (x) => {
    const dis = ro ? ' disabled' : '';
    if (x.type === 'teste') return `${head('acao', 'hour', 'Estender o teste grátis', esc(where(st.sel)))}<div class="re-pb">
      <div><span class="re-lbl">Quantos dias a mais</span><div class="re-chips">${[3, 5, 7, 14].map((d) => chip(Number(x.days) === d, 'data-adays', d, dias(d))).join('')}</div></div>
      <div class="re-grp is-tip">${ic('info', 'is-sm')} Vale para quem está em teste grátis: o fim do teste anda os dias escolhidos, igual a prorrogar a liberação à mão, e fica registrado na auditoria. Quem não está em teste só ganha uma anotação na linha do tempo.</div></div>`;
    if (x.type === 'regua') {
      const list = cfg.flows || [];
      return `${head('acao', 'swap', 'Passar para outra régua', esc(where(st.sel)))}<div class="re-pb">
      <div><span class="re-lbl">Para qual régua</span><div class="re-opts" role="radiogroup" aria-label="Régua de destino">${list.map(([k, n, on]) => famOpt(x.flow === k, 'data-aflow', k, n, on ? 'Ligada' : 'Desligada')).join('') || '<p class="re-hint">Ainda não há outra régua.</p>'}</div></div>
      <div class="re-grp is-tip">${ic('info', 'is-sm')} Esta régua termina aqui e a pessoa começa a outra do primeiro passo, sem esperar o gatilho dela. Por isso é sempre o último passo do caminho. Se a outra estiver desligada, a pessoa segue nesta. Quem já passou pela outra régua não entra de novo.</div></div>`;
    }
    if (x.type === 'etapa') return `${head('acao', 'arrow', 'Mudar etapa do lead', esc(where(st.sel)))}<div class="re-pb">
      <div><span class="re-lbl">Para qual etapa</span><div class="re-chips">${Object.entries(SG).map(([k, l]) => chip(x.stage === k, 'data-astage', k, l)).join('')}</div></div>
      <div class="re-grp is-tip">${ic('info', 'is-sm')} Vale para quem ainda não tem conta no SiSFarm. Quem tem conta segue a etapa da assinatura: a régua só anota na linha do tempo e segue.</div></div>`;
    return `${head('acao', 'tag', 'Etiqueta', esc(where(st.sel)))}<div class="re-pb">
      <div class="re-opts" role="radiogroup" aria-label="O que fazer">${famOpt(!x.remove, 'data-aremove', '0', 'Colocar a etiqueta')}${famOpt(!!x.remove, 'data-aremove', '1', 'Tirar a etiqueta')}</div>
      <div><label class="re-lbl" for="re-atag">Etiqueta</label><input id="re-atag" class="re-in" maxlength="30" placeholder="Ex.: Interessado em NF-e" list="re-tags" value="${esc(x.tag || '')}" data-atag${dis}>${tagList()}</div>
      ${TAGS.length ? `<div class="re-chips">${TAGS.slice(0, 10).map((t) => chip(x.tag === t, 'data-atagset', t, t)).join('')}</div>` : ''}
      <div class="re-grp is-tip">${ic('info', 'is-sm')} A etiqueta aparece na ficha do lead. Use depois numa Pergunta Sim / Não (“Tem a etiqueta?”) ou no “Esperar até acontecer”.</div></div>`;
  };
  const panelWait = (x) => `${head('regra', 'esperar', 'Esperar', esc(where(st.sel)))}<div class="re-pb">
      <div><label class="re-lbl" for="re-days">Quantos dias</label><input id="re-days" class="re-in" type="number" inputmode="numeric" min="1" max="60" value="${esc(x.days)}" data-days style="width:120px"${ro ? ' disabled' : ''}></div>
      ${ro ? '' : `<div class="re-chips">${[1, 2, 3, 7, 14].map((d) => `<button type="button" class="re-chip${Number(x.days) === d ? ' is-on' : ''}" data-dset="${d}" aria-pressed="${Number(x.days) === d}">${d} dia${d > 1 ? 's' : ''}</button>`).join('')}</div>`}
      <div class="re-grp is-tip">Receita que funciona: uma mensagem na hora, esperar 2 ou 3 dias e perguntar se a pessoa agiu antes de mandar a próxima.</div></div>`;
  const sideBox = (x, b) => {
    const lp = `${st.sel}.${b}`;
    const n = x[b].length;
    const names = x[b].slice(0, 3).map((_, i) => esc(stepName(pathIn(lp, i)))).join(' → ');
    return `<div class="re-grp"><div class="re-row"><span class="re-br-l ${sideTone(x, b)}">${esc(sideName(x, b))}</span><span class="re-grow re-hint">${n ? `${n} passo${n > 1 ? 's' : ''}` : 'Sem passos: segue a régua'}</span></div>${n ? `<span class="re-hint">${names}${n > 3 ? ' …' : ''}</span>` : ''}${ro ? '' : `<div class="re-chips"><button type="button" class="re-btn is-sm" data-plus="${lp}|${n}">${ic('plus', 'is-sm')}Colocar passo ${n ? 'no fim' : 'aqui'}</button></div>`}</div>`;
  };
  const panelIf = (x) => `${head('regra', 'se', 'Pergunta Sim / Não', esc(where(st.sel)))}<div class="re-pb">
      <div><span class="re-lbl">O que a régua pergunta</span><div class="re-opts" role="radiogroup" aria-label="Pergunta">${Object.entries(cfg.conditions).map(([k, l]) => `<button type="button" class="re-opt${x.cond === k ? ' is-on' : ''}" role="radio" aria-checked="${x.cond === k}" data-cond="${k}"${ro ? ' disabled' : ''}><span class="re-radio"></span><span><b>${esc(l)}</b></span></button>`).join('')}${CFAM.map(([f, l, k]) => famOpt(fam(x.cond) === f, 'data-cond', k, l)).join('')}</div>${famBox(x.cond, 'cond')}</div>
      ${sideBox(x, 'yes')}${sideBox(x, 'no')}<p class="re-hint">A resposta é vista no dia em que a régua chega aqui. Cada lado aceita vários passos, até outra pergunta. Depois dos dois caminhos, a régua segue igual para todos.</p></div>`;
  const panelUntil = (x) => `${head('regra', 'hour', 'Esperar até acontecer', esc(where(st.sel)))}<div class="re-pb">
      <div><span class="re-lbl">O que esperar</span><div class="re-opts" role="radiogroup" aria-label="O que esperar">${cfg.untilOrder.map((k) => [k, cfg.until[k]]).map(([k, l]) => `<button type="button" class="re-opt${x.cond === k ? ' is-on' : ''}" role="radio" aria-checked="${x.cond === k}" data-ucond="${k}"${ro ? ' disabled' : ''}><span class="re-radio"></span><span><b>${esc(l)}</b></span></button>`).join('')}${UFAM.map(([f, l, k]) => famOpt(fam(x.cond) === f, 'data-ucond', k, l)).join('')}</div>${famBox(x.cond, 'cond')}</div>
      <div><label class="re-lbl" for="re-udays">Esperar no máximo (dias)</label><input id="re-udays" class="re-in" type="number" inputmode="numeric" min="1" max="30" value="${esc(x.days)}" data-udays style="width:120px"${ro ? ' disabled' : ''}></div>
      ${ro ? '' : `<div class="re-chips">${[1, 2, 3, 5, 7].map((d) => `<button type="button" class="re-chip${Number(x.days) === d ? ' is-on' : ''}" data-uset="${d}" aria-pressed="${Number(x.days) === d}">${d} dia${d > 1 ? 's' : ''}</button>`).join('')}</div>`}
      ${sideBox(x, 'yes')}${sideBox(x, 'no')}
      <div class="re-grp is-tip">A pessoa anda assim que acontece, sem esperar o prazo inteiro. Quem não fizer em ${esc(x.days)} dia${Number(x.days) === 1 ? '' : 's'} segue pelo “Passou o prazo”.</div></div>`;
  const panelSplit = (x) => {
    const dis = ro ? ' disabled' : '';
    const n = x.groups.length;
    const sum = x.groups.reduce((a, g) => a + (Number(g.pct) || 0), 0);
    const by = cfg.splitBy || {};
    const live = ((cfg.activity || {}).splits || {})[keyOf(st.sel)];
    let now = '';
    if (x.chosen) now = `<div class="re-grp is-ok"><b>Todo mundo novo vai pelo Grupo ${x.chosen.toUpperCase()}.</b><span class="re-hint">Quem já estava num grupo continua nele.</span>${cat ? '' : `<div class="re-chips"><button type="button" class="re-btn is-sm" data-schoose="">${ic('split', 'is-sm')}Voltar a dividir</button></div>`}</div>`;
    else if (live && live.groups.some((g) => g.enviadas)) {
      const lead = live.groups.find((g) => g.letter === live.leader);
      const word = (by[x.by] || 'Cliques').toLowerCase();
      const others = live.groups.filter((g) => g !== lead).map((g) => `${g.rate ?? 0}%`).join(' e ');
      now = `<div class="re-grp is-tip">${lead ? `Agora: o Grupo ${lead.letter.toUpperCase()} está na frente, com ${lead.rate}% de ${word} contra ${others}.` : 'Agora: os grupos estão empatados.'} ${live.left ? `Ainda é cedo: falta${live.left === 1 ? '' : 'm'} ${live.left} dia${live.left === 1 ? '' : 's'}.` : 'O prazo já passou.'}${lead && cfg.active && !cat ? `<div class="re-chips" style="margin-top:8px"><button type="button" class="re-btn is-sm" data-schoose="${lead.letter}">${ic('check', 'is-sm')}Usar só o Grupo ${lead.letter.toUpperCase()}</button></div>` : ''}</div>`;
    }
    const rows = x.groups.map((g, i) => `<div class="re-gr"><span class="re-gl">${LET[i].toUpperCase()}</span><input class="re-in" maxlength="30" placeholder="Nome" aria-label="Nome do Grupo ${LET[i].toUpperCase()}" value="${esc(g.label || '')}" data-glabel="${i}"${dis}><label class="re-pct"><input class="re-in" type="number" inputmode="numeric" min="1" max="99" aria-label="Porcentagem do Grupo ${LET[i].toUpperCase()}" value="${esc(g.pct)}" data-gpct="${i}"${dis}><span>%</span></label>${!ro && n > 2 ? `<button type="button" class="re-ib is-sm" data-gdel="${i}" aria-label="Tirar o Grupo ${LET[i].toUpperCase()}">${ic('x', 'is-sm')}</button>` : ''}</div>`).join('');
    return `${head('regra', 'split', 'Dividir em grupos', `${esc(where(st.sel))} · cada pessoa cai num grupo, por sorteio`)}<div class="re-pb">
      <div class="re-grp"><h3>Grupos</h3>${rows}${!ro && n < 3 ? `<div class="re-chips"><button type="button" class="re-btn is-sm" data-gadd>${ic('plus', 'is-sm')}Grupo C</button></div>` : ''}<span class="re-hint" data-gsum${sum !== 100 ? ' style="color:#B42318"' : ''}>${sum !== 100 ? `A soma está em ${sum}%: precisa dar 100%.` : 'Até 3 grupos. A soma precisa dar 100%.'}</span></div>
      ${sidesOf(x).map((b) => sideBox(x, b)).join('')}
      <div class="re-grp"><h3>Escolher o vencedor</h3>
        <span class="re-lbl">Depois de</span><div class="re-chips">${[7, 14, 21, 30].map((d) => `<button type="button" class="re-chip${Number(x.days) === d ? ' is-on' : ''}" aria-pressed="${Number(x.days) === d}" data-sdays="${d}"${dis}>${d} dias</button>`).join('')}</div>
        <span class="re-lbl">Pelo que teve mais</span><div class="re-chips">${Object.entries(by).map(([k, l]) => `<button type="button" class="re-chip${x.by === k ? ' is-on' : ''}" aria-pressed="${x.by === k}" data-sby="${k}"${dis}>${esc(l)}</button>`).join('')}</div>
        <span class="re-hint">O SiSFarm avisa quem ganhou no Relatório da IA. Só depois que você confirmar todo mundo novo vai pelo vencedor.</span></div>
      ${now}</div>`;
  };
  const panelTrig = () => {
    const cal = def.trigger === 'calendario';
    const s = def.season || {};
    const dis = ro ? ' disabled' : '';
    const others = Object.entries(cfg.triggers).filter(([k]) => k !== def.trigger && k !== 'calendario');
    const famAlso = TFAM.filter((f) => f[3]).map(([f, l, , k]) => { const on = def.also.some((x) => fam(x) === f); const off = !on && def.also.length >= 2; return `<button type="button" class="re-chip${on ? ' is-on' : ''}" aria-pressed="${on}" data-alsof="${f}|${k}"${dis || (off ? ' disabled' : '')}>${on ? ic('check', 'is-sm') : ic('plus', 'is-sm')}${esc(l)}</button>`; }).join('');
    const alsoParams = def.also.map((k, i) => (fam(k) ? `<div class="re-grp"><h3>${esc(tinfo(k)[0])} <span class="re-or is-in">OU</span></h3>${famBox(k, String(i))}</div>` : '')).join('');
    const alsoBox = cal ? '' : `<div class="re-grp"><h3>Também começa quando <span class="re-or is-in">OU</span></h3><span class="re-hint">Basta um deles. Quem se encaixar em mais de um recebe a régua uma vez só, e cada gatilho traz a sua saída.</span><div class="re-chips">${others.map(([k, [l]]) => { const on = def.also.includes(k); const off = !on && def.also.length >= 2; return `<button type="button" class="re-chip${on ? ' is-on' : ''}" aria-pressed="${on}" data-also="${k}"${dis || (off ? ' disabled' : '')}>${on ? ic('check', 'is-sm') : ic('plus', 'is-sm')}${esc(l)}</button>`; }).join('')}${famAlso}</div></div>${alsoParams}`;
    return `${head('trig', 'trig', 'Quando começa', 'A pessoa entra quando isto acontece')}<div class="re-pb">
      <div class="re-opts" role="radiogroup" aria-label="Quando começa">${Object.entries(cfg.triggers).map(([k, [l, stop]]) => `<button type="button" class="re-opt${def.trigger === k ? ' is-on' : ''}" role="radio" aria-checked="${def.trigger === k}" data-trig="${k}"${dis}><span class="re-radio"></span><span><b>${esc(l)}</b><small>Sai quando: ${esc(stop.toLowerCase())}</small></span></button>`).join('')}${TFAM.filter((f) => f[3]).map(([f, l, sub, k]) => famOpt(fam(def.trigger) === f, 'data-trig', fam(def.trigger) === f ? def.trigger : k, l, fam(def.trigger) === f ? `${tinfo(def.trigger)[0]} · sai quando: ${tinfo(def.trigger)[1].toLowerCase()}` : sub)).join('')}</div>
      ${famBox(def.trigger, 'main')}
      ${alsoBox}
      ${cal ? `<div class="re-grp"><h3>Datas e para quem</h3><div class="re-grid2"><div><label class="re-lbl" for="re-m">Mês</label><select id="re-m" class="re-in" data-sf="month"${dis}>${cfg.months.map((m, i) => `<option value="${i + 1}"${Number(s.month) === i + 1 ? ' selected' : ''}>${m.charAt(0).toUpperCase() + m.slice(1)}</option>`).join('')}</select></div><div class="re-grid2"><div><label class="re-lbl" for="re-f">Do dia</label><input id="re-f" class="re-in" inputmode="numeric" maxlength="2" data-sf="from" value="${esc(s.from)}"${dis}></div><div><label class="re-lbl" for="re-t">Até</label><input id="re-t" class="re-in" inputmode="numeric" maxlength="2" data-sf="to" value="${esc(s.to)}"${dis}></div></div></div>
        <span class="re-lbl">Em que fase a pessoa está</span><div class="re-chips">${Object.entries(cfg.stages).map(([k, l]) => `<button type="button" class="re-chip${(s.stages || []).includes(k) ? ' is-on' : ''}" aria-pressed="${(s.stages || []).includes(k)}" data-stage="${k}"${dis}>${(s.stages || []).includes(k) ? ic('check', 'is-sm') : ''}${esc(l)}</button>`).join('')}</div>
        <span class="re-lbl">Tipo de café</span><div class="re-chips">${[['', 'Todos'], ...cfg.coffees.map((c) => [c, c])].map(([k, l]) => `<button type="button" class="re-chip${(s.coffee || '') === k ? ' is-on' : ''}" aria-pressed="${(s.coffee || '') === k}" data-coffee="${k}"${dis}>${(s.coffee || '') === k ? ic('check', 'is-sm') : ''}${esc(l)}</button>`).join('')}</div></div>` : `<div class="re-grp is-soft"><span class="re-hint">${ic('users', 'is-sm')} Entra quem: ${esc(trig()[0].toLowerCase())}. Quem pediu para sair da lista nunca entra.</span></div>`}
      </div>`;
  };
  const panelTest = () => {
    const t = st.test;
    const lead = st.testLead;
    let res = '';
    if (t) {
      const tone = { ok: 'is-ok', warn: 'is-skip', err: 'is-skip', info: 'is-no' }[t.entry[0]] || 'is-no';
      res = `<div class="re-grp"><span class="re-res ${tone}">${ic(t.entry[0] === 'ok' ? 'check' : 'alert', 'is-sm')}${esc(t.entry[1])}</span><div class="re-steps">${t.steps.map((s) => `<div class="re-step"><span class="re-res ${s.skip || s.warn ? 'is-skip' : 'is-ok'}" style="padding:2px 5px">${ic(s.skip || s.warn ? 'alert' : 'check', 'is-sm')}</span><span><b>${esc(s.channel ? `${s.channel}${s.subject ? ` · ${s.subject}` : ''}` : s.title)}</b><small>${esc(s.when)}${s.branch ? ` · ${esc(s.branch)}` : ''}${s.note ? ` · ${esc(s.note)}` : ''}</small></span></div>`).join('') || '<p class="re-hint">A régua não tem passos ainda.</p>'}</div></div>${t.notes.map((n) => `<div class="re-grp is-warn">${esc(n)}</div>`).join('')}`;
    }
    const list = st.leads.map((l) => `<button type="button" class="re-lead${lead && lead.id === l.id ? ' is-on' : ''}" data-lead="${l.id}"><span class="re-av">${esc(initials(l.name))}</span><span><b>${esc(l.name)}</b><small>${esc(l.detail || '')}</small></span></button>`).join('');
    return `${head('regra', 'flask', 'Testar com 1 pessoa', 'Nada é enviado nem gravado. Vale o que está no editor, mesmo sem salvar.')}<div class="re-pb">
      <label class="re-search">${ic('search', 'is-sm')}<input type="search" placeholder="Buscar pessoa pelo nome, fazenda ou cidade" data-lq aria-label="Buscar pessoa"></label>
      ${list ? `<div class="re-leads">${list}</div>` : ''}${res || (list ? '' : '<p class="re-hint">Busque um lead para ver o caminho dele, passo a passo: o que sairia, quando, e o que seria pulado.</p>')}</div>
      <div class="re-pf"><button type="button" class="re-btn" data-close>Fechar teste</button></div>`;
  };
  const initials = (n) => String(n || '?').split(/\s+/).filter(Boolean).slice(0, 2).map((p) => p[0]).join('').toUpperCase();
  const PERIODS = [['7', '7 dias'], ['30', '30 dias'], ['tudo', cat ? 'Tudo' : 'Desde a edição']];
  const pct = (n, d) => (d ? `${Math.round((100 * n) / d)}%` : '—');
  const num = (n) => Number(n || 0).toLocaleString('pt-BR');
  const CHN = { email: 'E-mail', whatsapp: 'WhatsApp', equipe: 'Equipe' };
  const report = (a) => {
    const rows = (a.report || []);
    if (!rows.length) return '';
    return `<div class="re-grp"><div class="re-row"><b class="re-grow">Relatório por passo</b><a class="re-btn is-sm" href="/marketing/reguas/${encodeURIComponent(cfg.key)}/atividade.csv?dias=${st.period}" download>${ic('down', 'is-sm')}Baixar planilha</a></div>
      <div class="re-rep" role="table" aria-label="Relatório por passo"><div class="re-rep-r is-h" role="row"><span role="columnheader">Passo</span><span role="columnheader" title="Enviadas">Env.</span><span role="columnheader" title="Abriram">Abr.</span><span role="columnheader" title="Clicaram">Clic.</span><span role="columnheader" title="Responderam">Resp.</span><span role="columnheader">Saíram</span><span role="columnheader" title="Chegaram à meta logo depois deste envio">Meta</span></div>
      ${rows.map((r) => `<div class="re-rep-r${r.off ? ' is-off' : ''}" role="row"><span role="cell" title="${esc(`${CHN[r.channel] || ''} · ${fill(r.name)}`)}">${ic(r.channel, 'is-sm')}<i>${esc(fill(r.name))}</i></span><span role="cell">${num(r.enviadas)}</span><span role="cell">${r.channel === 'email' ? pct(r.abriram, r.enviadas) : '—'}</span><span role="cell">${r.channel === 'equipe' ? '—' : pct(r.clicaram, r.enviadas)}</span><span role="cell">${r.channel === 'whatsapp' ? pct(r.responderam, r.enviadas) : '—'}</span><span role="cell">${num(r.sairam)}</span><span role="cell"${r.meta ? ' class="is-goal"' : ''}>${num(r.meta)}</span></div>`).join('')}</div></div>`;
  };
  const goalCard = (a) => {
    const k = a.totals;
    if (!a.goal) return `<div class="re-grp is-soft"><b>Sem meta</b><span class="re-hint">Escolha em Configurações o resultado que a régua busca para ver quantos chegam lá.</span></div>`;
    const base = Math.max(0, (k.entraram || 0) - (k.meta_ja || 0));
    const rate = base ? Math.round((100 * (k.meta || 0)) / base) : 0;
    const extra = [k.meta_antes ? `${num(k.meta_antes)} antes do primeiro envio` : '', k.meta_depois ? `${num(k.meta_depois)} depois de sair da régua` : '', k.meta_ja ? `${num(k.meta_ja)} já tinha${k.meta_ja === 1 ? '' : 'm'} feito ao entrar (fora da conta)` : ''].filter(Boolean);
    return `<div class="re-goal"><div class="re-row"><span class="re-goal-i">${ic('check', 'is-sm')}</span><span class="re-grow"><small>Meta</small><b>${esc(a.goal_label)}</b></span><strong>${base ? `${rate}%` : '—'}</strong></div>
      <div class="re-goal-bar" role="img" aria-label="${rate}% chegaram à meta"><i style="width:${rate}%"></i></div>
      <span class="re-hint"><b>${num(k.meta)}</b> de ${num(base)} chegaram lá${extra.length ? ` · ${extra.join(' · ')}` : ''}.</span></div>`;
  };
  const panelAtiv = () => {
    const a = cfg.activity;
    if (!a || (!a.totals.entraram && !cfg.active && !cat)) {
      return `${head('', '', 'Como a régua está', '', false)}<div class="re-pb"><div class="re-grp is-soft"><b>Ainda sem números</b><span class="re-hint">${cfg.key ? 'Ligue a régua para começar a ver quem entra e o que cada envio rende.' : 'Salve e ligue a régua para começar a ver os números.'}</span><button type="button" class="re-btn is-sm" data-mode="editor">Voltar para o editor</button></div></div>`;
    }
    const since = a.since ? new Date(a.since).toLocaleDateString('pt-BR') : '';
    const sub = cat ? (cfg.since ? `Pronta do SiSFarm · ligada desde ${new Date(cfg.since).toLocaleDateString('pt-BR')}` : 'Pronta do SiSFarm · desligada')
      : st.period === 'tudo' ? (since ? `Desde a última edição, em ${since}` : 'Desde que a régua foi criada') : `Desde ${since}`;
    const k = a.totals;
    const chips = `<div class="re-seg" role="group" aria-label="Período">${PERIODS.map(([v, l]) => `<button type="button" class="re-seg-b${st.period === v ? ' is-on' : ''}" aria-pressed="${st.period === v}" data-period="${v}"${st.loading ? ' disabled' : ''}>${l}</button>`).join('')}</div>`;
    return `${head('', '', 'Como a régua está', sub, false)}<div class="re-pb${st.loading ? ' is-busy' : ''}">${chips}
      <div class="re-kpis"><div class="re-kpi"><span>Entraram</span><b>${num(k.entraram)}</b></div><div class="re-kpi"><span>Na régua agora</span><b>${num(k.agora)}</b></div><div class="re-kpi"><span>Chegaram ao fim</span><b>${num(k.fim)}</b></div><div class="re-kpi"><span>Saíram antes</span><b>${num(k.sairam)}</b></div></div>
      ${goalCard(a)}
      ${k.aguardam ? `<div class="re-grp is-warn"><b>${k.aguardam} mensage${k.aguardam === 1 ? 'm aguarda' : 'ns aguardam'} você</b><a href="/marketing/ia" style="color:#5C3D00;font-weight:600">Abrir o Relatório da IA</a></div>` : ''}
      ${report(a)}
      ${st.people !== null ? peopleList() : '<p class="re-hint">Clique na faixa de um passo para ver quem está ali agora.</p>'}</div>`;
  };
  const loadPeriod = async (v) => {
    if (!cfg.key || st.loading || v === st.period) return;
    st.period = v; st.loading = true; paintPanel();
    try {
      const r = await fetch(`/marketing/reguas/${encodeURIComponent(cfg.key)}/atividade?dias=${v}`, { credentials: 'same-origin' });
      const j = await r.json();
      if (!r.ok || !j.ok) throw new Error(j.error || 'Não deu para carregar os números. Tente de novo.');
      cfg.activity = j.activity;
    } catch (ex) { say(ex.message || 'Não deu para carregar os números. Tente de novo.', true); }
    st.loading = false; paintFlow(); paintPanel();
    A($('.re-kpis'), [{ opacity: .4 }, { opacity: 1 }], { duration: 200 });
  };
  const peopleList = () => {
    const key = st.people;
    const list = key === 'trig' ? [] : ((cfg.activity.people || {})[keyOf(key)] || []);
    const name = key === 'trig' ? 'Quando começa' : stepName(key);
    return `<div class="re-grp"><div class="re-row"><b class="re-grow">${esc(name)}</b><button type="button" class="re-ib is-sm" data-people-close aria-label="Fechar lista">${ic('x', 'is-sm')}</button></div>${list.length ? `<ul class="re-people">${list.map((p) => `<li><span class="re-av">${esc(initials(p.name))}</span><span class="re-grow">${esc(p.name)}</span><small class="re-hint">${p.next ? `segue em ${new Date(p.next).toLocaleDateString('pt-BR')}` : 'aguarda aprovação'}</small></li>`).join('')}</ul>` : `<span class="re-hint">${key === 'trig' ? 'Veja na faixa de cada passo quem está em cada ponto.' : 'Ninguém parado neste passo agora.'}</span>`}</div>`;
  };
  const paintPanel = () => {
    const box = $('[data-re-panel]');
    let h;
    if (st.mode === 'ativ' && st.panel !== 'test' && !st.sel) h = panelAtiv();
    else if (st.panel === 'test') h = panelTest();
    else if (st.sel === 'trig') h = panelTrig();
    else if (st.sel) { const x = view(st.sel); h = x.type === 'esperar' ? panelWait(x) : x.type === 'se' ? panelIf(x) : x.type === 'ate' ? panelUntil(x) : x.type === 'dividir' ? panelSplit(x) : isAct(x) ? panelAct(x) : panelMsg(); }
    else h = panelPal();
    box.innerHTML = h;
  };
  const paint = () => {
    $('[data-re-cfg]').hidden = st.mode !== 'config';
    $('.re-side').hidden = st.mode === 'config';
    $('[data-re-cv]').hidden = st.mode === 'config';
    root.classList.toggle('is-drawer', st.drawer && small() && st.mode !== 'config');
    $('[data-re-shade]').hidden = !(st.drawer && small());
    paintTop();
    if (st.mode === 'config') paintCfg(); else { paintFlow(); paintPanel(); }
  };
  const repaintKeepFocus = () => {
    const a = document.activeElement;
    const sel = a && a.matches && (a.matches('[data-q]') ? '[data-q]' : a.matches('[data-lq]') ? '[data-lq]' : null);
    const pos = sel ? a.selectionStart : null;
    paint();
    if (sel) { const n = $(sel); if (n) { n.focus(); try { n.setSelectionRange(pos, pos); } catch (_) { /* ok */ } } }
  };

  // ---------- aba Configurações ----------
  const paintCfg = () => {
    const s = def.settings;
    const dis = ro ? ' disabled' : '';
    const ck = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M20 6 9 17l-5-5"/></svg>';
    $('[data-re-cfg]').innerHTML = `<div class="re-cfg-w"><div class="re-cfg-c">
      <section class="re-sec"><h2>Sobre a régua</h2><div class="re-grid2"><div><label class="re-lbl" for="re-nm">Nome</label><input id="re-nm" class="re-in" maxlength="80" data-def="name" value="${esc(def.name || '')}" placeholder="Ex.: Teste com talhão: conhecer a nota"${dis}></div><div><label class="re-lbl" for="re-ds">Para que serve <small>(aparece na lista)</small></label><input id="re-ds" class="re-in" maxlength="200" data-def="description" value="${esc(def.description || '')}" placeholder="Ex.: Mostra a nota fiscal para quem já usa"${dis}></div></div></section>
      <section class="re-sec"><h2>Quando a pessoa sai da régua</h2><p>Vale em qualquer passo. As mensagens que estavam esperando são canceladas.</p>
        <div class="re-fixed">${ic('lock', 'is-sm')}<span><b>${esc(trig()[1])}</b> · vem de “Quando começa”</span></div>
        <div class="re-fixed">${ic('lock', 'is-sm')}<span><b>Respondeu a uma mensagem</b> · vale em todas as réguas</span></div>
        <div class="re-fixed">${ic('lock', 'is-sm')}<span><b>Pediu para sair da lista</b> · vale em todas as réguas</span></div>
        <span class="re-lbl" style="margin:8px 0 0">Também sai quando</span>
        ${Object.entries(cfg.exits).filter(([k]) => ![def.trigger, ...def.also].some((tg) => ((cfg.exitsSkip || {})[tg] || []).includes(k))).map(([k, l]) => `<label class="re-chk"><input type="checkbox" data-exit="${k}"${s.exits.includes(k) ? ' checked' : ''}${dis}><i>${ck}</i><span>${esc(l)}</span></label>`).join('')}</section>
      <section class="re-sec"><h2>Meta da régua</h2><p>O resultado que a régua busca. A Atividade conta quantos chegaram lá e em que passo estavam.</p>
        <label class="re-lbl" for="re-goal">Conta como meta quando a pessoa</label>
        <select id="re-goal" class="re-in" data-goal${dis}>${(() => { const cur = s.goal === undefined || s.goal === null ? defaultGoal(def.trigger) : s.goal; const o = (k, l) => `<option value="${esc(k)}"${k === cur ? ' selected' : ''}>${esc(l)}</option>`; return `<optgroup label="Resultado">${Object.entries(GOALS).map(([k, l]) => o(k, l)).join('')}</optgroup><optgroup label="Fez no SiSFarm">${Object.entries(U).map(([k, v]) => o(`usou:${k}`, v[0])).join('')}</optgroup>${o('', 'Sem meta')}`; })()}</select>
        <p>Quem já tinha feito isso ao entrar não conta. Quem faz até 14 dias depois de sair conta como “depois de sair”.</p></section>
      <section class="re-sec"><h2>Pode entrar de novo?</h2>
        <div class="re-row"><button type="button" class="re-sw" role="switch" aria-checked="${!!s.reentry}" aria-label="Permitir entrar de novo" data-reentry${dis}></button><span>${s.reentry ? 'Sim, se voltar a cumprir “Quando começa”' : 'Não: cada pessoa passa uma vez só'}</span></div>
        ${s.reentry ? `<div class="re-days"><label for="re-rd">Depois de</label><input id="re-rd" class="re-in" inputmode="numeric" maxlength="3" data-rdays value="${esc(s.reentry_days)}"${dis}><span>dias da saída</span></div>` : ''}
        <p>${def.trigger === 'calendario' ? 'Sem reentrada, a régua do calendário volta para a mesma pessoa no ano seguinte.' : 'Desligado, quem já passou pela régua não entra mais.'}</p></section>
      <section class="re-sec"><h2>Como a IA ajuda nesta régua</h2><div class="re-levels" role="radiogroup" aria-label="Nível da IA">${Object.entries(cfg.levels).map(([k, [l, d]]) => `<button type="button" class="re-opt${st.level === k ? ' is-on' : ''}" role="radio" aria-checked="${st.level === k}" data-level="${k}"${dis}><span class="re-radio"></span><span><b>${esc(l)}</b><small>${esc(d)}</small></span></button>`).join('')}</div></section>
    </div>
    <aside class="re-sec"><h2>Sempre valem</h2>
      <div class="re-row">${ic('esperar', 'is-sm')}<span>Envio só ${esc(cfg.windows.join(' e '))}</span></div>
      <div class="re-row">${ic('email', 'is-sm')}<span>No máximo <b>${cfg.weekly} mensagens por semana</b> por pessoa, somando todas as réguas</span></div>
      <div class="re-row">${ic('exit', 'is-sm')}<span>Quem pede para sair nunca recebe mais nada</span></div>
      <div class="re-row">${ic('check', 'is-sm')}<span>Textos sem preço, desconto ou promessa</span></div>
      <a class="re-hint" href="/marketing/configuracoes" style="color:#446A36;font-weight:600">Mudar em Marketing › Configurações</a></aside></div>`;
  };
  const cfgBox = $('[data-re-cfg]');
  cfgBox.addEventListener('input', (e) => {
    const t = e.target;
    if (t.matches('[data-def]')) { def[t.dataset.def] = t.value; paintTop(); }
    if (t.matches('[data-rdays]')) { def.settings.reentry_days = Number(t.value.replace(/\D/g, '')) || ''; paintTop(); }
  });
  cfgBox.addEventListener('change', (e) => {
    const t = e.target;
    if (t.matches('[data-goal]')) { def.settings.goal = t.value; paintTop(); }
    if (t.matches('[data-exit]')) { const k = t.dataset.exit; const s = def.settings; s.exits = t.checked ? [...new Set([...s.exits, k])] : s.exits.filter((x) => x !== k); paintTop(); }
  });
  cfgBox.addEventListener('click', (e) => {
    const t = e.target;
    const sw = t.closest('[data-reentry]'); if (sw && !ro) { def.settings.reentry = !def.settings.reentry; paint(); if (def.settings.reentry) $('[data-rdays]')?.focus(); return; }
    const lv = t.closest('[data-level]'); if (lv && !ro) { st.level = lv.dataset.level; paint(); }
  });

  // ---------- ações sobre o desenho ----------
  const select = (path) => {
    st.menu = null; st.people = null;
    if (st.panel === 'test') st.panel = 'pal';
    st.sel = path; st.insert = null;
    const x = path && path !== 'trig' ? get(path) : null;
    st.draft = x && isMsg(x) ? clone(x) : null;
    if (path) st.drawer = true;
    paint();
    const pb = $('.re-side-in'); A(pb, [{ opacity: 0, transform: 'translateX(-10px)' }, { opacity: 1, transform: 'none' }]);
  };
  const leaveStep = (then) => {
    if (!draftDirty()) { then(); return; }
    confirmDlg({ icon: 'alert', tone: 'warn', title: 'Descartar as mudanças do passo?', text: `${where(st.sel)} tem mudanças no painel que ainda não foram salvas.`, ok: 'Descartar', cancel: 'Continuar editando', danger: true }).then((yes) => { if (yes) { st.draft = null; then(); } });
  };
  const insertAt = (lp, at, type) => {
    const path = addStep(lp, at, type);
    if (path === null) return;
    st.insert = null;
    select(path);
    const c = $(`[data-card="${path}"]`); A(c, [{ opacity: 0, transform: 'translateY(-8px) scale(.98)' }, { opacity: 1, transform: 'none' }], { duration: 260 });
    c?.scrollIntoView({ block: 'nearest', behavior: reduce ? 'auto' : 'smooth' });
  };
  const askInsert = (v) => { leaveStep(() => { st.insert = parseIns(v); st.sel = null; st.draft = null; st.ptab = 'acoes'; st.drawer = true; st.menu = null; st.panel = 'pal'; paint(); }); };
  const addAlso = (k) => {
    if (k === def.trigger || def.also.includes(k)) { say('Esse gatilho já está na régua.'); return; }
    if (k === 'calendario' || def.trigger === 'calendario') { say('O calendário do café não junta com outros gatilhos.', true); return; }
    if (def.also.length >= 2) { say('Use no máximo 3 gatilhos na mesma régua.', true); return; }
    def.also.push(k); select('trig');
    A($(`[data-trigx="${k}"]`), [{ opacity: 0, transform: 'translateX(-8px)' }, { opacity: 1, transform: 'none' }], { duration: 240 });
  };
  const removeAlso = (k) => { def.also = def.also.filter((x) => x !== k); paint(); say('Gatilho tirado. Desfaça com Ctrl+Z.'); };
  const setTrigger = (k) => {
    def.trigger = k;
    def.also = def.also.filter((x) => x !== k);
    if (k === 'calendario') def.also = [];
    if (k === 'calendario') def.season = def.season || { month: new Date().getMonth() + 1, from: 1, to: 15, coffee: null, stages: ['lead', 'teste'] };
    else delete def.season;
    select('trig');
  };
  const usePal = (kind, key) => {
    if (kind === 'trig') { leaveStep(() => setTrigger(key)); return; }
    leaveStep(() => {
      if (st.insert) { insertAt(st.insert.list, st.insert.at, key); return; }
      insertAt('', def.steps.length, key);
    });
  };

  const side = $('[data-re-side]');
  side.addEventListener('click', (e) => {
    const t = e.target;
    if (t.closest('[data-close]')) { leaveStep(() => { st.sel = null; st.draft = null; if (st.panel === 'test') { st.panel = st.mode === 'ativ' ? 'ativ' : 'pal'; st.test = null; } st.drawer = false; paint(); }); return; }
    const pt = t.closest('[data-ptab]'); if (pt) { st.ptab = pt.dataset.ptab; paintPanel(); return; }
    const pl = t.closest('[data-pal]'); if (pl && !ro) { const v = pl.dataset.pal; const i = v.indexOf(':'); usePal(v.slice(0, i), v.slice(i + 1)); return; }
    if (t.closest('[data-noinsert]')) { st.insert = null; paint(); return; }
    const tk = t.closest('[data-tok]'); if (tk && st.draft) { const [f, k] = tk.dataset.tok.split(':'); const el = $(`[data-f="${f}"]`); const s0 = el.selectionStart ?? el.value.length; const s1 = el.selectionEnd ?? s0; el.value = `${el.value.slice(0, s0)}{${k}}${el.value.slice(s1)}`; st.draft[f] = el.value; el.focus(); const p = s0 + k.length + 2; el.setSelectionRange(p, p); refreshDraft(); return; }
    if (t.closest('[data-cancel]')) { const x = get(st.sel); st.draft = clone(x); paint(); return; }
    if (t.closest('[data-savestep]')) { saveStep(); return; }
    if (t.closest('[data-pick]')) { openPick(); return; }
    if (t.closest('[data-preview]')) { preview(); return; }
    const op = t.closest('[data-open]'); if (op) { leaveStep(() => select(op.dataset.open)); return; }
    const ds = t.closest('[data-dset]'); if (ds) { get(st.sel).days = Number(ds.dataset.dset); paint(); return; }
    const cd = t.closest('[data-cond]'); if (cd && !ro) { const x = get(st.sel); if (!fam(cd.dataset.cond) || fam(cd.dataset.cond) !== fam(x.cond)) { x.cond = cd.dataset.cond; paint(); } return; }
    const fxb = t.closest('[data-fx]'); if (fxb && !ro) { const [field, v] = fxb.dataset.fx.split('|'); const list = def.filter[field] || []; def.filter[field] = list.includes(v) ? list.filter((x) => x !== v) : [...list, v]; paint(); countFilter(); return; }
    if (t.closest('[data-allufs]') && !ro) { st.allUf = true; paint(); return; }
    const kp = t.closest('[data-kp]'); if (kp && !ro) { const v = kp.dataset.kp; const i = v.indexOf('|'); setKey(v.slice(0, i), v.slice(i + 1)); return; }
    const ad = t.closest('[data-adays]'); if (ad && !ro) { get(st.sel).days = Number(ad.dataset.adays); paint(); return; }
    const afl = t.closest('[data-aflow]'); if (afl && !ro) { const x = get(st.sel); x.flow = afl.dataset.aflow; x.name = flowName(x.flow) || ''; paint(); return; }
    const ed = t.closest('[data-edue]'); if (ed && st.draft && !ro) { const v = Number(ed.dataset.edue); if (v) st.draft.due = v; else delete st.draft.due; paintPanel(); refreshDraft(); return; }
    if (t.closest('[data-enowait]') && st.draft && !ro) { st.draft.nowait = !st.draft.nowait; if (!st.draft.nowait) delete st.draft.nowait; paintPanel(); refreshDraft(); return; }
    const as = t.closest('[data-astage]'); if (as && !ro) { get(st.sel).stage = as.dataset.astage; paint(); return; }
    const ar = t.closest('[data-aremove]'); if (ar && !ro) { get(st.sel).remove = ar.dataset.aremove === '1'; paint(); return; }
    const at = t.closest('[data-atagset]'); if (at && !ro) { get(st.sel).tag = at.dataset.atagset; paint(); return; }
    const af = t.closest('[data-alsof]'); if (af && !ro) { const [f, k] = af.dataset.alsof.split('|'); const has = def.also.find((x) => fam(x) === f); if (has) removeAlso(has); else addAlso(k === def.trigger ? altKey(k) : k); return; }
    const ins = t.closest('[data-plus]'); if (ins && !ro) { askInsert(ins.dataset.plus); return; }
    if (t.closest('[data-stoff]') && st.draft && !ro) { st.draft.off = !st.draft.off; if (!st.draft.off) delete st.draft.off; paintPanel(); refreshDraft(); return; }
    const wn = t.closest('[data-win]'); if (wn && st.draft && !ro) { if (wn.dataset.win === '1') st.draft.window = st.draft.window || { from: '12:00', to: '13:30', days: [0, 1, 2, 3, 4, 5] }; else delete st.draft.window; paintPanel(); refreshDraft(); return; }
    const wd = t.closest('[data-wday]'); if (wd && st.draft && st.draft.window && !ro) { const d = Number(wd.dataset.wday); const w = st.draft.window; w.days = w.days.includes(d) ? w.days.filter((x) => x !== d) : [...w.days, d].sort(); paintPanel(); refreshDraft(); return; }
    const uc = t.closest('[data-ucond]'); if (uc && !ro) { const x = get(st.sel); if (!fam(uc.dataset.ucond) || fam(uc.dataset.ucond) !== fam(x.cond)) { x.cond = uc.dataset.ucond; paint(); } return; }
    const us = t.closest('[data-uset]'); if (us) { get(st.sel).days = Number(us.dataset.uset); paint(); return; }
    const tr = t.closest('[data-trig]'); if (tr && !ro) { if (tr.dataset.trig !== def.trigger) setTrigger(tr.dataset.trig); return; }
    const al = t.closest('[data-also]'); if (al && !ro) { const k = al.dataset.also; if (def.also.includes(k)) removeAlso(k); else addAlso(k); return; }
    const ga = t.closest('[data-gadd]'); if (ga && !ro) { const x = get(st.sel); if (x.groups.length < 3) { x.groups.push({ label: '', pct: 0 }); x.c = []; [34, 33, 33].forEach((v, i) => { x.groups[i].pct = v; }); paint(); } return; }
    const gd = t.closest('[data-gdel]'); if (gd && !ro) { dropGroup(Number(gd.dataset.gdel)); return; }
    const sd = t.closest('[data-sdays]'); if (sd && !ro) { get(st.sel).days = Number(sd.dataset.sdays); paint(); return; }
    const sb = t.closest('[data-sby]'); if (sb && !ro) { get(st.sel).by = sb.dataset.sby; paint(); return; }
    const sc = t.closest('[data-schoose]'); if (sc && !cat) { chooseGroup(sc.dataset.schoose || null); return; }
    const sg = t.closest('[data-stage]'); if (sg && !ro) { const s = def.season; const k = sg.dataset.stage; s.stages = s.stages.includes(k) ? s.stages.filter((x) => x !== k) : [...s.stages, k]; if (!s.stages.length) { s.stages = [k]; say('Deixe pelo menos uma fase marcada.', true); } paint(); return; }
    const cf = t.closest('[data-coffee]'); if (cf && !ro) { def.season.coffee = cf.dataset.coffee || null; paint(); return; }
    const ld = t.closest('[data-lead]'); if (ld) { runTest(Number(ld.dataset.lead)); return; }
    const mo = t.closest('[data-mode]'); if (mo) { setMode(mo.dataset.mode); return; }
    const pr = t.closest('[data-period]'); if (pr) { loadPeriod(pr.dataset.period); return; }
    if (t.closest('[data-people-close]')) { st.people = null; paintPanel(); }
  });
  const dropGroup = async (i) => {
    const x = get(st.sel);
    const lists = sidesOf(x).map((b) => x[b]);
    if (lists[i].length) {
      const yes = await confirmDlg({ icon: 'trash', tone: 'red', title: `Tirar o Grupo ${LET[i].toUpperCase()}?`, text: `Os ${lists[i].length} passo${lists[i].length > 1 ? 's' : ''} dele saem junto. Dá para desfazer com Ctrl+Z.`, ok: 'Tirar grupo', cancel: 'Manter', danger: true });
      if (!yes) return;
    }
    x.groups.splice(i, 1); lists.splice(i, 1);
    LET.forEach((b) => { delete x[b]; });
    lists.forEach((l, k) => { x[LET[k]] = l; });
    x.groups.forEach((g) => { g.pct = 50; });
    if (x.chosen) x.chosen = null;
    paint();
  };
  const chooseGroup = async (letter) => {
    const x = get(st.sel);
    if (!cfg.active) { x.chosen = letter; paint(); say(letter ? `Todo mundo novo vai pelo Grupo ${letter.toUpperCase()} quando você salvar.` : 'A régua volta a dividir quando você salvar.'); return; }
    const ok = await confirmDlg({ icon: 'split', title: letter ? `Mandar todo mundo novo pelo Grupo ${letter.toUpperCase()}?` : 'Voltar a dividir as pessoas?', text: letter ? 'Quem já está num grupo continua nele. Dá para voltar a dividir depois.' : 'Quem entrar daqui em diante volta a cair num grupo por sorteio.', ok: letter ? `Usar o Grupo ${letter.toUpperCase()}` : 'Voltar a dividir', cancel: 'Cancelar' });
    if (!ok) return;
    try { const r = await MK.post(`/marketing/reguas/${cfg.key}/grupo`, { step: keyOf(st.sel), group: letter }); x.chosen = letter; baseline = snap(); say(r.message); paint(); } catch (ex) { say(ex.message, true); }
  };
  const refreshDraft = () => {
    const c = $(`[data-card="${st.sel}"]`);
    if (c) { const tmp = document.createElement('div'); tmp.innerHTML = card(st.sel); c.replaceWith(tmp.firstElementChild); }
    const th = $('.re-pb > div:first-child', side); if (th && st.draft) th.innerHTML = thumb(st.draft);
    const pf = $('.re-pf', side); if (pf && !ro) { const h = pf.querySelector('.re-hint'); if (draftDirty() && !h) pf.insertAdjacentHTML('afterbegin', '<span class="re-hint" style="color:#8A5A00">Alterações não salvas</span>'); if (!draftDirty() && h) h.remove(); }
    paintTop();
  };
  let lqTimer = null;
  side.addEventListener('input', (e) => {
    const t = e.target;
    if (t.matches('[data-q]')) { st.q = t.value; repaintKeepFocus(); return; }
    if (t.matches('[data-glabel]')) { get(st.sel).groups[Number(t.dataset.glabel)].label = t.value; paintFlow(); paintTop(); return; }
    if (t.matches('[data-gpct]')) {
      const x = get(st.sel); x.groups[Number(t.dataset.gpct)].pct = Math.max(0, Math.min(99, Number(t.value) || 0));
      const sum = x.groups.reduce((a, g) => a + g.pct, 0); const el = $('[data-gsum]', side);
      if (el) { el.textContent = sum !== 100 ? `A soma está em ${sum}%: precisa dar 100%.` : 'Até 3 grupos. A soma precisa dar 100%.'; el.style.color = sum !== 100 ? '#B42318' : ''; }
      paintFlow(); paintTop(); return;
    }
    if (t.matches('[data-wf]') && st.draft && st.draft.window) { st.draft.window[t.dataset.wf] = t.value; refreshDraft(); return; }
    if (t.matches('[data-f]') && st.draft) { st.draft[t.dataset.f] = t.value; refreshDraft(); return; }
    if (t.matches('[data-udays]')) { const v = Math.max(1, Math.min(30, Number(t.value) || 1)); get(st.sel).days = v; paintFlow(); paintTop(); return; }
    if (t.matches('[data-atag]')) { get(st.sel).tag = t.value.replace(/:/g, ' ').replace(/\s+/g, ' ').trimStart().slice(0, 30); paintFlow(); paintTop(); return; }
    if (t.matches('[data-farea]')) { const v = t.value.replace(/[^\d,.]/g, ''); if (v !== t.value) t.value = v; def.filter[t.dataset.farea] = v === '' ? null : Number(v.replace(',', '.')); paintFlow(); paintTop(); countFilter(); return; }
    if (t.matches('[data-ktag]')) { const v = t.value.replace(/:/g, ' ').replace(/\s+/g, ' ').trimStart().slice(0, 30); if (t.dataset.ktag === 'cond') get(st.sel).cond = `etiqueta:${v}`; paintFlow(); paintTop(); return; }
    if (t.matches('[data-days]')) { const v = Math.max(1, Math.min(60, Number(t.value) || 1)); get(st.sel).days = v; paintFlow(); paintTop(); return; }
    if (t.matches('[data-sf]')) { const k = t.dataset.sf; def.season[k] = Number(t.value) || t.value; paintFlow(); paintTop(); return; }
    if (t.matches('[data-lq]')) {
      clearTimeout(lqTimer);
      const q = t.value.trim();
      lqTimer = setTimeout(async () => {
        if (q.length < 2) { st.leads = []; repaintKeepFocus(); return; }
        try { const r = await fetch(`/marketing/leads/busca?q=${encodeURIComponent(q)}`, { credentials: 'same-origin' }); const j = await r.json(); st.leads = j.leads || []; } catch (_) { st.leads = []; }
        repaintKeepFocus();
      }, 250);
    }
  });
  side.addEventListener('change', (e) => { if (e.target.matches('select[data-f]') && st.draft) { st.draft[e.target.dataset.f] = e.target.value; refreshDraft(); } });
  const saveStep = () => {
    const m = st.draft;
    const fail = (t) => { say(t, true); };
    if (m.type === 'email' && (m.subject || '').trim().length < 4) { fail('Escreva o assunto do e-mail.'); $('[data-f="subject"]')?.focus(); return; }
    if (m.type === 'equipe' && (m.subject || '').trim().length < 4) { fail('Diga o que a equipe deve fazer.'); $('[data-f="subject"]')?.focus(); return; }
    if (m.type !== 'equipe' && (m.body || '').trim().length < 10) { fail('Escreva a mensagem (pelo menos uma frase).'); $('[data-f="body"]')?.focus(); return; }
    if (PRICE.test(`${m.subject || ''} ${m.body || ''}`)) { fail('Tire preço ou desconto do texto: não podem ir na régua.'); return; }
    if (m.window) {
      if (!m.window.from || !m.window.to || m.window.to <= m.window.from) { fail('No horário deste passo, o fim precisa ser depois do começo.'); return; }
      if (!m.window.days.length) { fail('Marque pelo menos um dia para o envio.'); return; }
    }
    const x = clone(m); delete x._new;
    put(st.sel, x);
    st.draft = clone(x);
    say('Passo salvo. Salve a régua para guardar tudo.');
    paint();
  };

  // ---------- desenho: cliques ----------
  const cv = $('[data-re-cv]');
  // Ctrl/⌘ + rolagem (e o gesto de pinça do trackpad, que chega igual) = atalho do + e − do zoom.
  // Aproxima em volta do ponteiro: o ponto debaixo do mouse fica parado.
  const ZMIN = 0.4; const ZMAX = 1.2;
  let wheelZ = null; // zoom sem arredondar: o gesto de pinça manda passos bem pequenos
  cv.addEventListener('wheel', (e) => {
    if (!(e.ctrlKey || e.metaKey) || st.mode === 'config') return;
    e.preventDefault();
    const d = Math.max(-60, Math.min(60, e.deltaY * (e.deltaMode === 1 ? 16 : e.deltaMode === 2 ? 400 : 1)));
    if (wheelZ === null || Math.abs(wheelZ - st.zoom) > 0.01) wheelZ = st.zoom;
    wheelZ = Math.max(ZMIN, Math.min(ZMAX, wheelZ * Math.exp(-d * 0.002)));
    const nz = Math.round(wheelZ * 100) / 100; const old = st.zoom;
    if (nz === old) return;
    const box = $('[data-re-flow]');
    const r0 = box.getBoundingClientRect();
    const lx = (e.clientX - r0.left) / old; const ly = (e.clientY - r0.top) / old;
    st.zoom = nz; box.style.zoom = nz;
    $('[data-re-zoomv]').textContent = `${Math.round(nz * 100)}%`;
    const r1 = box.getBoundingClientRect();
    cv.scrollLeft += r1.left + lx * nz - e.clientX;
    cv.scrollTop += r1.top + ly * nz - e.clientY;
  }, { passive: false });
  // Arrastar o fundo (clicar, segurar e mover) leva o desenho para qualquer lado, como num quadro.
  // Só com o mouse e fora dos cartões e botões; no toque, o dedo já rola o desenho.
  const PAN_SKIP = '.re-card, button, a, input, select, textarea, label, [draggable="true"], [data-trigadd], .re-menu, .re-move';
  let pan = null; let panned = false;
  cv.addEventListener('pointerdown', (e) => {
    if (e.pointerType !== 'mouse' || e.button !== 0 || st.mode === 'config' || e.target.closest(PAN_SKIP)) return;
    pan = { id: e.pointerId, x: e.clientX, y: e.clientY, l: cv.scrollLeft, t: cv.scrollTop, on: false };
  });
  cv.addEventListener('pointermove', (e) => {
    if (!pan || e.pointerId !== pan.id) return;
    const dx = e.clientX - pan.x; const dy = e.clientY - pan.y;
    if (!pan.on) {
      if (Math.abs(dx) + Math.abs(dy) < 4) return;
      pan.on = true; cv.classList.add('is-panning'); try { cv.setPointerCapture(e.pointerId); } catch (_) { /* ok */ }
      const sl = getSelection(); if (sl && sl.removeAllRanges) sl.removeAllRanges();
    }
    e.preventDefault();
    cv.scrollLeft = pan.l - dx; cv.scrollTop = pan.t - dy;
  });
  const panEnd = (e) => {
    if (!pan || (e && e.pointerId !== pan.id)) return;
    panned = pan.on; pan = null; cv.classList.remove('is-panning');
    if (panned) setTimeout(() => { panned = false; }, 0);
  };
  cv.addEventListener('pointerup', panEnd); cv.addEventListener('pointercancel', panEnd); cv.addEventListener('lostpointercapture', panEnd);
  // o clique que fecha um arrasto não conta como clique no fundo
  cv.addEventListener('click', (e) => { if (panned) { e.stopPropagation(); e.preventDefault(); panned = false; } }, true);
  cv.addEventListener('click', (e) => {
    const t = e.target;
    const dt = t.closest('[data-dots]'); if (dt) { st.menu = st.menu === dt.dataset.dots ? null : dt.dataset.dots; paintFlow(); return; }
    const td = t.closest('[data-trigdel]'); if (td && !ro) { removeAlso(td.dataset.trigdel); return; }
    if (t.closest('[data-trigadd]') && !ro) { leaveStep(() => { st.ptab = 'gatilhos'; st.sel = null; st.draft = null; st.insert = null; st.panel = 'pal'; st.drawer = true; paint(); say('Arraste um gatilho até “Solte outro gatilho”, ou marque em “Também começa quando”.'); }); return; }
    const mi = t.closest('[data-mi]'); if (mi) { const [k, path] = mi.dataset.mi.split(/:(.+)/); menuAct(k, path); return; }
    const pl = t.closest('[data-plus]'); if (pl) { if (st.moving) { const { list: lp2, at: at2 } = parseIns(pl.dataset.plus); finishMove(st.moving, lp2, at2); return; } askInsert(pl.dataset.plus); return; }
    if (t.closest('[data-movecancel]')) { st.moving = null; paintFlow(); say('Movimento cancelado.'); return; }
    const pp = t.closest('[data-people]'); if (pp) { st.people = pp.dataset.people; st.sel = null; st.drawer = true; paint(); return; }
    const op = t.closest('[data-open]'); if (op) { leaveStep(() => select(op.dataset.open)); return; }
    const cd = t.closest('[data-card]'); if (cd && !t.closest('button, a, input, select, textarea, label')) { leaveStep(() => select(cd.dataset.card)); return; }
    if (t.closest('[data-undo]')) { travel(-1); return; }
    if (t.closest('[data-redo]')) { travel(1); return; }
    if (t.closest('[data-fit]')) { fit(); return; }
    if (t.closest('[data-compact]')) { st.compact = !st.compact; try { localStorage.setItem('reCompact', st.compact ? '1' : '0'); } catch (_) { /* ok */ } paintFlow(); return; }
    const z = t.closest('[data-zoom]'); if (z) { st.zoom = Math.max(ZMIN, Math.min(ZMAX, Math.round((st.zoom + Number(z.dataset.zoom) * 0.1) * 10) / 10)); paintFlow(); return; }
    if (t.closest('[data-re-fab]')) { st.sel = null; st.draft = null; st.insert = null; st.drawer = true; paint(); return; }
    if (!t.closest('.re-card, .re-menu') && st.menu) { st.menu = null; paintFlow(); }
  });
  const menuAct = (k, path) => {
    st.menu = null;
    const [lp, i] = splitPath(path);
    const arr = listAt(lp);
    if (k === 'edit') { leaveStep(() => select(path)); return; }
    if (k === 'move') { leaveStep(() => { st.moving = path; st.sel = null; st.draft = null; st.insert = null; st.drawer = false; paint(); }); return; }
    if (k === 'off') {
      leaveStep(() => {
        const x = arr[i]; x.off = !x.off; if (!x.off) delete x.off;
        if (st.sel === path) st.draft = clone(x);
        paint(); say(x.off ? 'Passo desligado: a régua pula sem apagar. Salve a régua para valer.' : 'Passo ligado de novo.');
      });
      return;
    }
    if (k === 'dup') {
      let n = 0; walkAll(() => { n += 1; }, [arr[i]]);
      if (!room(lp, n)) { paintFlow(); return; }
      arr.splice(i + 1, 0, clone(arr[i])); select(pathIn(lp, i + 1)); return;
    }
    if (k === 'up' || k === 'down') { const j = k === 'up' ? i - 1 : i + 1; [arr[i], arr[j]] = [arr[j], arr[i]]; st.sel = null; st.draft = null; paint(); const c = $(`[data-card="${pathIn(lp, j)}"]`); A(c, [{ transform: `translateY(${k === 'up' ? 24 : -24}px)` }, { transform: 'none' }], { duration: 240 }); return; }
    if (k === 'del') {
      const x = get(path);
      let inner = 0; if (isBr(x)) walkAll(() => { inner += 1; }, sidesOf(x).flatMap((b) => x[b]));
      const extra = inner ? ` Os ${inner} passo${inner > 1 ? 's' : ''} de dentro dos caminhos também saem.` : '';
      confirmDlg({ icon: 'trash', tone: 'red', title: 'Apagar este passo?', text: `${where(path)} · ${x.type === 'esperar' || isBr(x) || isAct(x) ? stepName(path) : LABEL[x.type]}.${extra} Dá para colocar de novo pela paleta.`, ok: 'Apagar passo', cancel: 'Cancelar', danger: true }).then((yes) => {
        if (!yes) return;
        const c = $(`[data-card="${path}"]`);
        const done = () => { arr.splice(i, 1); st.sel = null; st.draft = null; paint(); };
        const a = A(c, [{ opacity: 1 }, { opacity: 0, transform: 'scale(.96)' }], { duration: 170, fill: 'forwards' }); if (a) a.onfinish = done; else done();
      });
    }
  };

  // ---------- arrastar e soltar ----------
  const startDrag = (e, data) => {
    st.drag = data;
    try { e.dataTransfer.setData('text/plain', JSON.stringify(data)); e.dataTransfer.effectAllowed = 'copyMove'; } catch (_) { /* ok */ }
    requestAnimationFrame(() => root.classList.add('is-dragging'));
  };
  const finishMove = (path, lp, at) => {
    st.moving = null;
    const to = relocate(path, lp, at);
    st.sel = null; st.draft = null; paint();
    if (to === null) return;
    const c = $(`[data-card="${to}"]`);
    A(c, [{ opacity: 0.4, transform: 'scale(.97)' }, { opacity: 1, transform: 'none' }], { duration: 240 });
    c?.scrollIntoView({ block: 'nearest', behavior: reduce ? 'auto' : 'smooth' });
  };
  const endDrag = () => { st.drag = null; root.classList.remove('is-dragging'); $$('.is-hot', root).forEach((x) => x.classList.remove('is-hot')); $$('.is-drag', root).forEach((x) => x.classList.remove('is-drag')); };
  side.addEventListener('dragstart', (e) => { const pl = e.target.closest('[data-pal]'); if (!pl || ro) { e.preventDefault(); return; } const v = pl.dataset.pal; const kind = v.slice(0, v.indexOf(':')); const key = v.slice(v.indexOf(':') + 1); pl.classList.add('is-drag'); startDrag(e, { from: 'pal', kind, key }); });
  cv.addEventListener('dragstart', (e) => { const c = e.target.closest('[data-card][draggable="true"]'); if (!c) return; if (draftDirty()) { e.preventDefault(); say('Salve ou cancele o passo aberto antes de mover.', true); return; } c.classList.add('is-drag'); e.stopPropagation(); startDrag(e, { from: 'move', path: c.dataset.card }); });
  document.addEventListener('dragend', endDrag);
  const target = (e) => {
    const d = st.drag; if (!d) return null;
    if (d.kind === 'trig') return e.target.closest('[data-trigdrop],[data-trigadd]');
    return e.target.closest('[data-drop]');
  };
  cv.addEventListener('dragover', (e) => {
    const tg = target(e);
    $$('.is-hot', cv).forEach((x) => { if (x !== tg) x.classList.remove('is-hot'); });
    if (!tg) return;
    e.preventDefault();
    tg.classList.add('is-hot');
    try { e.dataTransfer.dropEffect = st.drag.from === 'move' ? 'move' : 'copy'; } catch (_) { /* ok */ }
  });
  cv.addEventListener('dragleave', (e) => { const tg = e.target.closest('.is-hot'); if (tg && !tg.contains(e.relatedTarget)) tg.classList.remove('is-hot'); });
  cv.addEventListener('drop', (e) => {
    const tg = target(e); const d = st.drag;
    endDrag();
    if (!tg || !d) return;
    e.preventDefault();
    leaveStep(() => {
      if (d.kind === 'trig') { if (tg.matches('[data-trigadd]')) addAlso(d.key); else setTrigger(d.key); return; }
      const { list: lp, at } = parseIns(tg.dataset.drop);
      if (d.from === 'move') { finishMove(d.path, lp, at); return; }
      insertAt(lp, at, d.key);
    });
  });

  // ---------- modelo da Biblioteca por cima ----------
  const pickBd = $('[data-rb-pickbd]');
  const models = () => (cfg.models || []).filter((x) => st.draft && x.channel === st.draft.type);
  const paintPick = () => {
    const list = models();
    $('[data-rb-plist]').innerHTML = list.map((m) => `<button type="button" class="cp-pi${m.id === st.pSel ? ' is-on' : ''}" role="option" aria-selected="${m.id === st.pSel}" data-pm="${m.id}"><span class="lb-kind lb-k-model">${ic('ready')}</span><span><b>${esc(m.name)}</b><small>${esc(m.subject || m.body.slice(0, 50))}</small></span></button>`).join('')
      || '<p class="lb-hint cp-pick-empty">Nenhum modelo para esse canal ainda. Salve uma campanha como modelo na Biblioteca, ou escreva aqui mesmo.</p>';
    const m = list.find((x) => x.id === st.pSel);
    $('[data-rb-ppv]').innerHTML = m ? `<small class="lb-hint">Prévia para Pedro</small><div class="lb-mail is-big">${m.subject ? `<b>${esc(fill(m.subject))}</b>` : ''}<p>${esc(fill(m.body))}</p>${m.cta_label ? `<span class="lb-btn-mock is-sm">${esc(m.cta_label)}</span>` : ''}</div>` : '';
    $('[data-rb-pickuse]').disabled = !m;
  };
  const openPick = () => { st.pSel = (models()[0] || {}).id || null; paintPick(); pickBd.hidden = false; A($('[data-rb-pick]'), [{ opacity: 0, transform: 'translateY(12px) scale(.98)' }, { opacity: 1, transform: 'none' }], { duration: 240 }); $('[data-rb-pickuse]').focus(); };
  const closePick = () => { pickBd.hidden = true; };
  pickBd.addEventListener('click', (e) => {
    const t = e.target;
    if (t === pickBd || t.closest('[data-rb-pickclose]')) { closePick(); return; }
    const pm = t.closest('[data-pm]'); if (pm) { st.pSel = Number(pm.dataset.pm); paintPick(); return; }
    if (t.closest('[data-rb-pickuse]')) {
      const tpl = models().find((x) => x.id === st.pSel); if (!tpl || !st.draft) return;
      Object.assign(st.draft, { subject: st.draft.type === 'whatsapp' ? '' : tpl.subject, body: tpl.body, cta_label: tpl.cta_label || st.draft.cta_label, cta_destination: tpl.cta_destination || 'inicio' });
      closePick(); paint(); say(`Modelo “${tpl.name}” no passo. Ajuste e clique em Salvar passo.`);
    }
  });
  pickBd.addEventListener('dblclick', (e) => { if (e.target.closest('[data-pm]')) $('[data-rb-pickuse]').click(); });

  // ---------- janelas ----------
  const dlgBd = $('[data-re-dlgbd]');
  const dlg = $('[data-re-dlg]');
  let dlgDone = null;
  const openDlg = (html, wide) => {
    dlg.className = `re-dlg${wide ? ' is-wide' : ''}`;
    dlg.innerHTML = html; dlgBd.hidden = false;
    A(dlg, [{ opacity: 0, transform: 'translateY(12px) scale(.98)' }, { opacity: 1, transform: 'none' }], { duration: 220 });
    setTimeout(() => (dlg.querySelector('[data-dok]') || dlg.querySelector('button'))?.focus(), 30);
  };
  const closeDlg = (v) => { dlgBd.hidden = true; dlg.innerHTML = ''; const f = dlgDone; dlgDone = null; if (f) f(v); };
  const confirmDlg = ({ icon, tone, title: t, text, ok, cancel, danger, extra }) => new Promise((resolve) => {
    dlgDone = resolve;
    openDlg(`<div class="re-dlg-h"><span class="re-dlg-ic${tone ? ` is-${tone}` : ''}">${ic(icon)}</span><div><h2 id="re-dlg-t">${esc(t)}</h2>${text ? `<p>${esc(text)}</p>` : ''}</div></div>${extra || ''}<div class="re-dlg-f"><button type="button" class="re-btn" data-dno>${esc(cancel)}</button><button type="button" class="re-btn ${danger ? 'is-danger' : 'is-pri'}" data-dok>${esc(ok)}</button></div>`);
  });
  dlgBd.addEventListener('click', (e) => {
    const t = e.target;
    if (t === dlgBd || t.closest('[data-dno]')) { closeDlg(false); return; }
    if (t.closest('[data-dok]')) { closeDlg(true); return; }
    const alt = t.closest('[data-dalt]'); if (alt) closeDlg(alt.dataset.dalt);
  });
  const preview = async () => {
    const m = st.draft;
    openDlg(`<div class="re-dlg-h"><span class="re-dlg-ic">${ic('eye')}</span><div><h2 id="re-dlg-t">Prévia do e-mail</h2><p>Como chega para o Pedro, de Cacoal.</p></div></div><div class="re-frame" data-frame aria-busy="true"></div><div class="re-dlg-f"><button type="button" class="re-btn is-pri" data-dno>Fechar</button></div>`, true);
    try {
      const r = await MK.post('/marketing/previa-email', { subject: m.subject, body: m.body, cta_label: m.cta_label });
      const box = $('[data-frame]', dlg); if (!box) return;
      const fr = document.createElement('iframe'); fr.className = 're-frame'; fr.title = 'Prévia do e-mail'; fr.setAttribute('sandbox', ''); fr.srcdoc = r.html; box.replaceWith(fr);
    } catch (ex) { const box = $('[data-frame]', dlg); if (box) box.outerHTML = `<p class="re-hint">${esc(ex.message)}</p>`; }
  };

  // ---------- testar com 1 pessoa ----------
  const openTest = () => { leaveStep(() => { st.panel = 'test'; st.sel = null; st.draft = null; st.insert = null; st.drawer = true; if (st.mode === 'config') st.mode = ro ? 'ativ' : 'editor'; paint(); $('[data-lq]')?.focus(); }); };
  const runTest = async (id) => {
    const lead = st.leads.find((l) => l.id === id); st.testLead = lead || { id };
    try {
      const r = await MK.post('/marketing/reguas/testar-rascunho', { definition: payload(), level: st.level, key: cfg.key || '', lead: id });
      st.test = r; st.leads = [];
      paint();
    } catch (ex) { say(ex.message, true); }
  };

  // ---------- salvar, ligar, desligar, sair ----------
  const errBox = $('[data-re-err]');
  const showErr = (t) => { errBox.textContent = t; errBox.hidden = false; clearTimeout(showErr.tm); showErr.tm = setTimeout(() => { errBox.hidden = true; }, 7000); };
  const save = async () => {
    if (draftDirty()) { showErr(`Salve ou cancele o ${where(st.sel).toLowerCase()} antes de salvar a régua.`); return null; }
    const pend = pending();
    if (pend.length) { showErr(`Defina e salve antes: ${pend.join('; ')}. Ou apague o passo.`); return null; }
    if ((def.name || '').trim().length < 3) { showErr('Dê um nome para a régua (no topo ou em Configurações).'); return null; }
    st.saving = true; paintTop();
    try {
      const r = cfg.key ? await MK.post(`/marketing/reguas/${cfg.key}/salvar`, payload()) : await MK.post('/marketing/reguas', payload());
      if (!cfg.key || st.level !== cfg.level) { await MK.post(`/marketing/reguas/${r.key}/nivel`, { level: st.level }); cfg.level = st.level; }
      if (!cfg.key) { cfg.key = r.key; try { history.replaceState(null, '', `/marketing/reguas/${r.key}/editar`); } catch (_) { /* ok */ } $('[data-re-back]').href = `/marketing/reguas?regua=${r.key}`; }
      baseline = snap();
      errBox.hidden = true;
      return r;
    } catch (ex) { showErr(ex.message); return null; } finally { st.saving = false; paintTop(); }
  };
  const turnOn = async () => {
    const n = msgCount(); const d = days(); const lv = (cfg.levels[st.level] || [''])[0];
    const extra = `<div class="re-grp is-soft"><div class="re-row"><span class="re-grow">Mensagens</span><b>${n} em ${d ? `até ${d} dia${d > 1 ? 's' : ''}` : 'um dia'}</b></div><div class="re-row"><span class="re-grow">Começa quando</span><b>${esc(trig()[0])}</b></div><div class="re-row"><span class="re-grow">Nível da IA</span><b>${esc(lv)}</b></div></div>`;
    const yes = await confirmDlg({ icon: 'power', title: `Ligar “${(def.name || '').trim() || 'Nova régua'}”?`, text: st.level === 'sugere' ? 'Ligar é aprovar. Cada mensagem vai esperar você no Relatório da IA.' : 'Ligar é aprovar. As mensagens que passarem na conferência saem sozinhas no horário de envio.', ok: 'Sim, ligar', cancel: 'Ainda não', extra });
    if (!yes) return;
    const r = dirty() || !cfg.key ? await save() : { key: cfg.key };
    if (!r) return;
    try { const x = await MK.post(`/marketing/reguas/${r.key}/ligar`, {}); say(x.message); st.leaving = true; try { sessionStorage.setItem('mkNav', 'back'); } catch (_) { /* ok */ } setTimeout(() => { window.location.href = `/marketing/reguas?regua=${r.key}`; }, 450); } catch (ex) { showErr(ex.message); }
  };
  const turnOff = async () => {
    const people = cfg.activity ? cfg.activity.totals.agora : 0;
    const yes = await confirmDlg({ icon: 'power', tone: 'warn', title: 'Desligar a régua para editar?', text: `${people ? `${people} pessoa${people > 1 ? 's saem' : ' sai'} da régua agora` : 'Ninguém está na régua agora'} e as mensagens que esperavam são canceladas. Depois de editar, ligue de novo.`, ok: 'Desligar', cancel: 'Cancelar', danger: true });
    if (!yes) return;
    try { await MK.post(`/marketing/reguas/${cfg.key}/desligar`, {}); st.leaving = true; window.location.reload(); } catch (ex) { showErr(ex.message); }
  };
  const leave = async (href) => {
    if (!dirty()) { st.leaving = true; try { sessionStorage.setItem('mkNav', 'back'); } catch (_) { /* ok */ } window.location.href = href; return; }
    const pend = pending();
    const list = [...pend, ...(snap() !== baseline || !cfg.key ? [cfg.key ? 'Mudanças na régua (passos, nome ou configurações)' : 'A régua nova inteira'] : [])];
    dlgDone = async (v) => {
      if (v === 'go') { st.leaving = true; window.location.href = href; }
      if (v === true) { const r = await save(); if (r) { st.leaving = true; window.location.href = href === $('[data-re-back]').href ? `/marketing/reguas?regua=${r.key}` : href; } }
    };
    openDlg(`<div class="re-dlg-h"><span class="re-dlg-ic is-warn">${ic('alert')}</span><div><h2 id="re-dlg-t">Sair sem salvar?</h2><p>Estas mudanças ainda não foram salvas e vão se perder:</p></div></div><div class="re-grp is-soft">${list.map((t) => `<div class="re-row">${ic('pencil', 'is-sm')}<span>${esc(t)}</span></div>`).join('')}</div><div class="re-dlg-f"><button type="button" class="re-btn" data-dno>Continuar editando</button><button type="button" class="re-btn is-danger" data-dalt="go">Sair sem salvar</button>${pend.length || draftDirty() ? '' : '<button type="button" class="re-btn is-pri" data-dok>Salvar e sair</button>'}</div>`);
  };
  $('[data-re-back]').addEventListener('click', (e) => { e.preventDefault(); leave($('[data-re-back]').href); });
  // Qualquer link da página (menu, cabeçalho...) com mudanças não salvas: a janela do SiSFarm no lugar do aviso do navegador.
  // O aviso do navegador fica só para fechar a aba ou recarregar, que a página não consegue trocar.
  document.addEventListener('click', (e) => {
    const a = e.target.closest && e.target.closest('a[href]');
    if (!a || e.defaultPrevented || st.leaving || a.matches('[data-re-back]') || !dirty()) return;
    if (e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey || a.target === '_blank' || a.hasAttribute('download')) return;
    const url = new URL(a.href, window.location.href);
    if (url.origin !== window.location.origin || (url.pathname === window.location.pathname && url.hash)) return;
    e.preventDefault(); e.stopImmediatePropagation();
    leave(url.href);
  }, true);
  window.addEventListener('beforeunload', (e) => { if (!st.leaving && dirty()) { e.preventDefault(); e.returnValue = ''; } });

  const setMode = (m) => {
    if (m === st.mode) return;
    leaveStep(() => {
      st.mode = m; st.sel = null; st.draft = null; st.insert = null; st.menu = null; st.people = null;
      st.panel = m === 'ativ' ? 'ativ' : 'pal'; st.drawer = false;
      paint();
      A(m === 'config' ? $('[data-re-cfg]') : $('.re-body'), [{ opacity: 0 }, { opacity: 1 }], { duration: 200 });
    });
  };
  $('.re-top').addEventListener('click', async (e) => {
    const t = e.target;
    const mo = t.closest('[data-mode]'); if (mo) { setMode(mo.dataset.mode); return; }
    const ac = t.closest('[data-act]'); if (!ac || st.saving) return;
    const k = ac.dataset.act;
    if (k === 'test') openTest();
    if (k === 'save') { const r = await save(); if (r) { say(r.message || 'Régua salva.'); paint(); } }
    if (k === 'on') turnOn();
    if (k === 'off') turnOff();
    if (k === 'copy') copyFlow();
  });
  const copyFlow = () => { try { sessionStorage.setItem('mkNav', 'fwd'); } catch (_) { /* ok */ } window.location.href = `/marketing/reguas/nova?de=${encodeURIComponent(cfg.key)}`; };
  $('[data-re-ban]')?.addEventListener('click', (e) => { if (e.target.closest('[data-copy]')) copyFlow(); });
  $('[data-re-rename]').addEventListener('click', () => {
    const b = $('[data-re-title]');
    const inp = document.createElement('input');
    inp.className = 're-in'; inp.maxLength = 80; inp.value = def.name || ''; inp.setAttribute('aria-label', 'Nome da régua');
    b.replaceWith(inp); inp.focus(); inp.select();
    let done = false;
    const end = (keep) => { if (done) return; done = true; if (keep) def.name = inp.value; const nb = document.createElement('b'); nb.dataset.reTitle = ''; inp.replaceWith(nb); paintTop(); };
    inp.addEventListener('keydown', (e) => { if (e.key === 'Enter') end(true); if (e.key === 'Escape') { e.stopPropagation(); end(false); } });
    inp.addEventListener('blur', () => end(true));
  });
  $('[data-re-shade]').addEventListener('click', () => leaveStep(() => { st.drawer = false; st.sel = null; st.draft = null; st.insert = null; paint(); }));

  // menus e janelas fecham ao clicar fora e com Esc
  document.addEventListener('pointerdown', (e) => { if (st.menu && !e.target.closest('[data-menu],[data-dots]')) { st.menu = null; paintFlow(); } });
  document.addEventListener('keydown', (e) => {
    const k = e.key.toLowerCase();
    if ((e.ctrlKey || e.metaKey) && (k === 'z' || k === 'y') && st.mode === 'editor' && !ro) {
      if (e.target.closest && e.target.closest('input, textarea, select, [contenteditable]')) return; // nos campos vale o desfazer do próprio campo
      if (!dlgBd.hidden || !pickBd.hidden) return;
      e.preventDefault();
      travel(k === 'y' || e.shiftKey ? 1 : -1);
      return;
    }
    if (e.key !== 'Escape') return;
    if (!dlgBd.hidden) { closeDlg(false); return; }
    if (!pickBd.hidden) { closePick(); return; }
    if (st.menu) { st.menu = null; paintFlow(); return; }
    if (st.moving) { st.moving = null; paintFlow(); say('Movimento cancelado.'); return; }
    if (st.insert) { st.insert = null; paint(); return; }
    if (st.drawer && small()) { leaveStep(() => { st.drawer = false; st.sel = null; st.draft = null; paint(); }); }
  });
  matchMedia('(max-width: 1023px)').addEventListener('change', () => paint());

  paint();
  // no celular a régua abre centrada na linha principal; os ramos largos ficam para arrastar de lado
  { const cvEl = $('[data-re-cv]'); if (cvEl && cvEl.scrollWidth > cvEl.clientWidth) cvEl.scrollLeft = (cvEl.scrollWidth - cvEl.clientWidth) / 2; }
  if (!def.steps.length && !ro) { st.insert = null; }
})();
