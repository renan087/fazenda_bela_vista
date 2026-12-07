// Réguas: janela "Nova régua" (pronta, pedir à IA ou do zero) e o construtor em 5 passos
// (quando começa, para quem, passos, nível e horários, conferir e ligar).
(() => {
  const $ = (s, el = document) => el.querySelector(s);
  const $$ = (s, el = document) => Array.from(el.querySelectorAll(s));
  const MK = window.MK || {};
  const say = (t, e) => (MK.toast ? MK.toast(t, e) : null);
  const reduce = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const A = (el, k, o) => (!el || !el.animate || reduce ? null : el.animate(k, Object.assign({ duration: 240, easing: 'cubic-bezier(.2,.8,.2,1)' }, o)));
  const esc = (t) => String(t ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const ic = (d, cls = '') => `<svg class="lb-i ${cls}" viewBox="0 0 24 24" aria-hidden="true"><path d="${d}"/></svg>`;
  const fwd = (href) => { try { sessionStorage.setItem('mkNav', 'fwd'); } catch (_) { /* ok */ } window.location.href = href; };
  const P = {
    email: 'M3 5h18v14H3zM3 7l9 6 9-6', whatsapp: 'M21 11.5a8.4 8.4 0 0 1-12.6 7.3L3 20l1.3-5.1A8.4 8.4 0 1 1 21 11.5z',
    equipe: 'M16 21v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2M9 11a4 4 0 1 0 0-8a4 4 0 0 0 0 8M22 21v-2a4 4 0 0 0-3-3.9M16 3.1a4 4 0 0 1 0 7.8',
    esperar: 'M12 22a10 10 0 1 0 0-20a10 10 0 0 0 0 20zM12 6v6l4 2', se: 'M9.1 9a3 3 0 0 1 5.8 1c0 2-3 3-3 3M12 17h.01M12 22a10 10 0 1 0 0-20a10 10 0 0 0 0 20z',
    ready: 'M4 4h16v16H4zM4 9h16M9 9v11', ia: 'M12 3l1.9 5.1L19 10l-5.1 1.9L12 17l-1.9-5.1L5 10l5.1-1.9z', zero: 'M12 20h9M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4z',
    del: 'M3 6h18M8 6V4h8v2M6 6l1 14h10l1-14', plus: 'M12 5v14M5 12h14', flag: 'M4 22V4M4 4h13l-2 4 2 4H4', stop: 'M6 6h12v12H6z', check: 'M20 6 9 17l-5-5',
    up: 'M18 15l-6-6-6 6', down: 'M6 9l6 6 6-6',
  };
  const LABEL = { email: 'E-mail', whatsapp: 'WhatsApp', equipe: 'Avisar a equipe', esperar: 'Esperar', se: 'Pergunta' };

  // =============== janela "Nova régua" (lista de réguas) ===============
  const rnDlg = $('[data-rn-dlg]');
  if (rnDlg) {
    const rc = JSON.parse($('[data-rn-config]').textContent || '{}');
    const ready = rc.ready || [];
    const s = { start: 'ready', key: (ready.find((r) => r.key === 'teste_gratis') || ready[0] || {}).key };
    const IDEAS = ['Para quem começou o teste e não cadastrou talhão, mostrar como é fácil e oferecer ajuda.',
      'Antes da colheita do Conilon, lembrar de registrar a produção por talhão e a nota de venda.',
      'Para assinantes que ficaram 10 dias sem entrar, perguntar se precisam de ajuda.'];
    const paint = () => {
      $('[data-rn-starts]').innerHTML = [['ready', 'Pronta da SiSFarm', 'Uma régua que já funciona. Você só ajusta.', P.ready, 'Recomendado'],
        ['ia', 'Pedir à IA', rc.writerOn ? 'Conte o que quer e a IA monta os passos e os textos.' : 'A IA não está configurada no servidor.', P.ia, ''],
        ['zero', 'Do zero', 'Você monta passo a passo.', P.zero, '']].map(([k, l, sub, d, tag]) => `<button type="button" class="cp-opt rn-opt${s.start === k ? ' is-on' : ''}" role="radio" aria-checked="${s.start === k}" data-start="${k}"${k === 'ia' && !rc.writerOn ? ' disabled' : ''}>${ic(d)}<span><b>${l}${tag ? ` <em class="rn-tag">${tag}</em>` : ''}</b><small>${sub}</small></span></button>`).join('');
      $('[data-rn-ready]').innerHTML = ready.map((r) => `<button type="button" class="cp-pi${r.key === s.key ? ' is-on' : ''}" role="option" aria-selected="${r.key === s.key}" data-rkey="${r.key}"><span class="lb-kind lb-k-model">${ic(P.ready)}</span><span><b>${esc(r.name)}</b><small>${esc(r.trigger)} · ${r.messages} ${r.messages === 1 ? 'mensagem' : 'mensagens'}</small></span></button>`).join('');
      $('[data-rn-ideas]').innerHTML = '<span class="lb-hint">Ideias:</span>' + IDEAS.map((t, i) => `<button type="button" class="mc-pill rn-idea" data-idea="${i}">${esc(t.split(',')[0])}</button>`).join('');
      $$('[data-rn-pane]').forEach((p) => { p.hidden = p.dataset.rnPane !== s.start; });
      $('[data-rn-go]').textContent = s.start === 'ia' ? 'Montar com a IA →' : 'Continuar →';
    };
    const open = () => { $('[data-rn-err]').hidden = true; paint(); rnDlg.showModal(); };
    const close = () => { const a = A($('.cp-dlg-box', rnDlg), [{ opacity: 1 }, { opacity: 0, transform: 'translateY(10px) scale(.98)' }], { duration: 160, fill: 'forwards' }); const d = () => { rnDlg.close(); if (a) a.cancel(); }; if (a) a.onfinish = d; else d(); };
    $$('[data-rn-open]').forEach((b) => b.addEventListener('click', open));
    rnDlg.addEventListener('cancel', (e) => { e.preventDefault(); close(); });
    rnDlg.addEventListener('click', (e) => {
      const t = e.target;
      if (t === rnDlg || t.closest('[data-rn-close]')) { close(); return; }
      const st = t.closest('[data-start]'); if (st && !st.disabled) { s.start = st.dataset.start; paint(); const p = $(`[data-rn-pane="${s.start}"]`); A(p, [{ opacity: 0, transform: 'translateY(6px)' }, { opacity: 1, transform: 'none' }]); setTimeout(() => (s.start === 'ia' ? $('[data-rn-ia]') : s.start === 'zero' ? $('[data-rn-name]') : null)?.focus(), 30); return; }
      const rk = t.closest('[data-rkey]'); if (rk) { s.key = rk.dataset.rkey; paint(); return; }
      const idea = t.closest('[data-idea]'); if (idea) { $('[data-rn-ia]').value = IDEAS[Number(idea.dataset.idea)]; $('[data-rn-ia]').focus(); }
    });
    rnDlg.addEventListener('dblclick', (e) => { const rk = e.target.closest('[data-rkey]'); if (rk) fwd(`/marketing/reguas/nova?de=${encodeURIComponent(rk.dataset.rkey)}`); });
    $('[data-rn-form]').addEventListener('submit', async (e) => {
      e.preventDefault();
      const err = $('[data-rn-err]'); err.hidden = true;
      const fail = (m) => { err.textContent = m; err.hidden = false; };
      if (s.start === 'ready') { if (!s.key) { fail('Escolha uma régua pronta.'); return; } fwd(`/marketing/reguas/nova?de=${encodeURIComponent(s.key)}`); return; }
      if (s.start === 'zero') { const n = $('[data-rn-name]').value.trim(); if (n.length < 3) { fail('Dê um nome para a régua (pelo menos 3 letras).'); $('[data-rn-name]').focus(); return; } fwd(`/marketing/reguas/nova?nome=${encodeURIComponent(n)}`); return; }
      const req = $('[data-rn-ia]').value.trim();
      if (req.length < 15) { fail('Conte em uma ou duas frases para quem é a régua e o que ela deve fazer.'); return; }
      const btn = $('[data-rn-go]'); btn.disabled = true; btn.textContent = 'A IA está montando…';
      try { const r = await MK.post('/marketing/reguas/pedir-ia', { request: req }); fwd(`/marketing/reguas/${r.key}/editar`); }
      catch (ex) { fail(ex.message); btn.disabled = false; btn.textContent = 'Montar com a IA →'; }
    });
    if (new URLSearchParams(window.location.search).get('nova') === '1') open();
  }

  // =============== construtor da régua ===============
  const root = $('[data-rb]');
  if (!root) return;
  const cfg = JSON.parse($('[data-rb-config]').textContent || '{}');
  const def = JSON.parse(JSON.stringify(cfg.definition || {}));
  def.steps = def.steps || [];
  def.trigger = def.trigger || 'lead_novo';
  const st = { step: 0, done: def.name ? 0 : -1, level: cfg.level || 'sugere', menu: null, open: null, pick: null, pSel: null, saving: false };
  const STEPS = [['gat', 'Quando começa'], ['quem', 'Para quem'], ['passos', 'Passos'], ['nivel', 'Nível e horários'], ['conferir', 'Conferir e ligar']];
  const TRIG_IC = { lead_novo: 'M16 21v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2M9 11a4 4 0 1 0 0-8a4 4 0 0 0 0 8M19 8v6M22 11h-6', teste: 'M12 22a10 10 0 1 0 0-20a10 10 0 0 0 0 20zM12 6v6l4 2', teste_sem_talhao: 'M3 21h18M5 21V10l7-5 7 5v11', cobranca: 'M2 5h20v14H2zM2 10h20', risco: 'M12 9v4M12 17h.01M10.3 3.9 1.8 18a2 2 0 0 0 1.7 3h17a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z', cancelou_90: 'M3 12a9 9 0 1 0 3-6.7L3 8M3 3v5h5', calendario: 'M3 5h18v16H3zM16 3v4M8 3v4M3 10h18' };
  const PRICE = /r\$\s*\d|\d+\s*%\s*(de\s+)?(off|desconto)|desconto|promo[çc][ãa]o|gr[áa]tis para sempre|pre[çc]o\s+(d[oa]s?\s+)?(plano|assinatura|sisfarm|sistema)/i;
  const blank = (type) => {
    if (type === 'esperar') return { type, days: 2 };
    if (type === 'se') return { type, cond: Object.keys(cfg.conditions)[0], yes: null, no: null };
    if (type === 'equipe') return { type, subject: 'Ligar para {nome}', body: '' };
    return { type, subject: '', body: '', cta_label: type === 'email' ? 'Ver como funciona' : 'Ver o SiSFarm', cta_destination: 'inicio', _new: true };
  };
  const isMsg = (x) => x && ['email', 'whatsapp', 'equipe'].includes(x.type);
  const trig = () => cfg.triggers[def.trigger] || ['', ''];

  // ---------- 1. quando começa ----------
  const F = (k) => $(`[data-rb-f="${k}"]`);
  F('month').innerHTML = cfg.months.map((m, i) => `<option value="${i + 1}">${m.charAt(0).toUpperCase() + m.slice(1)}</option>`).join('');
  const season = () => { def.season = def.season || { month: new Date().getMonth() + 1, from: 1, to: 15, coffee: null, stages: ['lead', 'teste'] }; return def.season; };
  const paintTrig = () => {
    $('[data-rb-trigs]').innerHTML = Object.entries(cfg.triggers).map(([k, [l, stop]]) => `<button type="button" class="cp-opt rb-trig${def.trigger === k ? ' is-on' : ''}" role="radio" aria-checked="${def.trigger === k}" data-trig="${k}">${ic(TRIG_IC[k] || P.flag)}<span><b>${esc(l)}</b><small>Para quando: ${esc(stop.charAt(0).toLowerCase() + stop.slice(1))}</small></span></button>`).join('');
    const cal = def.trigger === 'calendario';
    $('[data-rb-season]').hidden = !cal;
    if (cal) { const s = season(); F('month').value = s.month; F('from').value = s.from; F('to').value = s.to; }
  };
  $('[data-rb-trigs]').addEventListener('click', (e) => { const b = e.target.closest('[data-trig]'); if (!b) return; def.trigger = b.dataset.trig; if (def.trigger !== 'calendario') delete def.season; paintTrig(); paintSide(); if (def.trigger === 'calendario') A($('[data-rb-season]'), [{ opacity: 0 }, { opacity: 1 }]); });
  ['month', 'from', 'to'].forEach((k) => F(k).addEventListener('input', () => { season()[k] = Number(F(k).value) || F(k).value; paintSide(); }));
  F('name').value = def.name || ''; F('description').value = def.description || '';
  F('name').addEventListener('input', () => { def.name = F('name').value; $('[data-rb-title]').textContent = def.name.trim() || 'Nova régua'; });
  F('description').addEventListener('input', () => { def.description = F('description').value; });

  // ---------- 2. para quem ----------
  const paintWho = () => {
    const cal = def.trigger === 'calendario';
    $('[data-rb-filters]').hidden = !cal;
    $('[data-rb-quem-p]').textContent = cal ? 'Deixe como está para todos, ou afunile por fase e tipo de café.' : `Entra quem: ${trig()[0].toLowerCase()}. A régua para sozinha quando: ${trig()[1].toLowerCase()}.`;
    if (cal) {
      const s = season();
      $('[data-rb-stages]').innerHTML = Object.entries(cfg.stages).map(([k, l]) => `<button type="button" class="rb-chip${s.stages.includes(k) ? ' is-on' : ''}" aria-pressed="${s.stages.includes(k)}" data-stage="${k}">${s.stages.includes(k) ? ic(P.check) : ''}${esc(l)}</button>`).join('');
      $('[data-rb-coffees]').innerHTML = [['', 'Todos'], ...cfg.coffees.map((c) => [c, c])].map(([k, l]) => `<button type="button" class="rb-chip${(s.coffee || '') === k ? ' is-on' : ''}" aria-pressed="${(s.coffee || '') === k}" data-coffee="${k}">${(s.coffee || '') === k ? ic(P.check) : ''}${esc(l)}</button>`).join('');
    }
    $('[data-rb-who]').innerHTML = [`Nunca recebem: quem pediu para sair da lista`, `No máximo ${cfg.weekly} mensagens por semana para a mesma pessoa, somando todas as réguas`, 'Se a pessoa responder, a régua para para ela'].map((t) => `<li>${ic(P.check)}<span>${esc(t)}</span></li>`).join('');
  };
  $('[data-rb-sec="quem"]').addEventListener('click', (e) => {
    const s = def.season; if (!s) return;
    const sb = e.target.closest('[data-stage]'); if (sb) { const k = sb.dataset.stage; s.stages = s.stages.includes(k) ? s.stages.filter((x) => x !== k) : [...s.stages, k]; if (!s.stages.length) { s.stages = [k]; say('Deixe pelo menos uma fase marcada.', true); } paintWho(); return; }
    const cb = e.target.closest('[data-coffee]'); if (cb) { s.coffee = cb.dataset.coffee || null; paintWho(); }
  });

  // ---------- 3. passos ----------
  const destSel = (v, path) => `<select class="mk-input" data-p="${path}.cta_destination">${cfg.dests.map(([k, l]) => `<option value="${k}"${k === (v || 'inicio') ? ' selected' : ''}>${esc(l)}</option>`).join('')}</select>`;
  const msgBody = (m, path) => {
    if (m._new && !m.body) {
      return `<div class="rb-choose"><button type="button" class="rb-ch" data-pick="${path}">${ic(P.ready)}<span><b>Usar um modelo</b><small>Da Biblioteca, já pronto</small></span></button><button type="button" class="rb-ch" data-zero="${path}">${ic(P.zero)}<span><b>Escrever do zero</b><small>Você escreve aqui mesmo</small></span></button></div>`;
    }
    const subj = m.type === 'whatsapp' ? '' : `<label class="mk-field"><span>${m.type === 'equipe' ? 'O que a equipe deve fazer' : 'Assunto'}</span><input class="mk-input" maxlength="200" data-p="${path}.subject" value="${esc(m.subject)}"></label>`;
    const body = `<label class="mk-field"><span>${m.type === 'equipe' ? 'Detalhes (opcional)' : 'Mensagem'}</span><textarea class="mk-input" rows="${m.type === 'equipe' ? 2 : 4}" maxlength="2000" data-p="${path}.body">${esc(m.body)}</textarea></label>`;
    const cta = m.type === 'equipe' ? '' : `<div class="rb-grid2"><label class="mk-field"><span>Texto do botão</span><input class="mk-input" maxlength="60" data-p="${path}.cta_label" value="${esc(m.cta_label || '')}"></label><label class="mk-field"><span>Leva para</span>${destSel(m.cta_destination, path)}</label></div>`;
    const tools = m.type === 'equipe' ? '' : `<div class="rb-mtools"><button type="button" class="mk-link-btn" data-pick="${path}">${ic(P.ready)}Trocar modelo</button><span class="lb-hint">Use {nome}, {fazenda} e {cidade}. Capa, quadro e formatação: ajuste em “Ver e ajustar texto” na régua depois de salvar.</span></div>`;
    return subj + body + cta + tools;
  };
  const get = (path) => path.split('.').reduce((o, k) => (o == null ? o : o[k]), def.steps);
  const set = (path, v) => { const ks = path.split('.'); const last = ks.pop(); const o = ks.reduce((a, k) => a[k], def.steps); o[last] = v; };
  const summary = (m) => (m ? (m.type === 'whatsapp' ? m.body : m.subject || m.body) || 'Sem texto ainda' : '');
  const card = (x, i) => {
    const open = st.open === i;
    const head = (label, sub) => `<div class="rb-card-h"><button type="button" class="rb-card-t" data-toggle="${i}" aria-expanded="${open}"><span class="rb-ic rb-ic-${x.type}">${ic(P[x.type])}</span><span class="rb-card-tt"><b>${label}</b><small>${esc(sub)}</small></span></button>
      <span class="rb-card-a"><button type="button" class="mk-icon-btn" data-mv="${i}:-1" aria-label="Subir passo"${i === 0 ? ' disabled' : ''}>${ic(P.up)}</button><button type="button" class="mk-icon-btn" data-mv="${i}:1" aria-label="Descer passo"${i === def.steps.length - 1 ? ' disabled' : ''}>${ic(P.down)}</button><button type="button" class="mk-icon-btn is-danger" data-del="${i}" aria-label="Tirar passo">${ic(P.del)}</button></span></div>`;
    if (x.type === 'esperar') return `<div class="rb-card is-wait">${head('Esperar', `${x.days} dia${x.days > 1 ? 's' : ''}`)}${open ? `<div class="rb-card-b"><label class="mk-field rb-days"><span>Quantos dias</span><input class="mk-input" type="number" min="1" max="60" data-p="${i}.days" value="${x.days}"></label></div>` : ''}</div>`;
    if (x.type === 'se') {
      const branch = (k, l) => { const m = x[k]; return `<div class="rb-branch"><div class="rb-branch-h"><b>${l}</b>${m ? `<span class="rb-ic rb-ic-${m.type} is-sm">${ic(P[m.type])}</span><span class="lb-hint">${LABEL[m.type]}</span><button type="button" class="mk-link-btn is-danger" data-nob="${i}.${k}">Sem mensagem</button>` : `<button type="button" class="mk-link-btn" data-addb="${i}.${k}.email">+ E-mail</button><button type="button" class="mk-link-btn" data-addb="${i}.${k}.whatsapp">+ WhatsApp</button><button type="button" class="mk-link-btn" data-addb="${i}.${k}.equipe">+ Avisar a equipe</button>`}</div>${m ? msgBody(m, `${i}.${k}`) : '<p class="lb-hint">Segue sem mensagem.</p>'}</div>`; };
      return `<div class="rb-card is-if">${head('Pergunta', cfg.conditions[x.cond] || '')}${open ? `<div class="rb-card-b"><label class="mk-field"><span>O que a régua pergunta</span><select class="mk-input" data-p="${i}.cond">${Object.entries(cfg.conditions).map(([k, l]) => `<option value="${k}"${k === x.cond ? ' selected' : ''}>${esc(l)}</option>`).join('')}</select></label>${branch('yes', 'Se sim')}${branch('no', 'Se não')}</div>` : ''}</div>`;
    }
    return `<div class="rb-card">${head(LABEL[x.type], summary(x))}${open ? `<div class="rb-card-b">${msgBody(x, String(i))}</div>` : ''}</div>`;
  };
  const plusBtn = (at) => `<li class="rb-plus"><button type="button" class="rb-plus-b" data-plus="${at}" aria-haspopup="menu" aria-expanded="${st.menu === at}" aria-label="Colocar passo aqui">${ic(P.plus)}</button>${st.menu === at ? `<div class="lb-menu rb-menu" role="menu">${['email', 'whatsapp', 'esperar', 'se', 'equipe'].map((k) => `<button type="button" role="menuitem" class="lb-mi" data-add="${at}:${k}"><span class="rb-ic rb-ic-${k} is-sm">${ic(P[k])}</span><span>${k === 'se' ? 'Pergunta (se… então…)' : k === 'esperar' ? 'Esperar alguns dias' : LABEL[k]}</span></button>`).join('')}</div>` : ''}</li>`;
  const paintFlow = () => {
    const box = $('[data-rb-flow]');
    let h = `<li class="rb-node">${ic(P.flag)}<span><small>COMEÇA QUANDO</small><b>${esc(trig()[0])}</b></span></li>`;
    if (!def.steps.length) {
      h += `<li class="rb-empty"><b>A régua ainda não tem passos</b><p>Comece pela primeira mensagem. Ela sai assim que a pessoa entrar.</p><div><button type="button" class="mk-btn" data-add="0:email">${ic(P.email)}Começar com e-mail</button><button type="button" class="mk-btn mk-btn-2" data-add="0:whatsapp">${ic(P.whatsapp)}Começar com WhatsApp</button></div></li>`;
    } else {
      h += plusBtn(0);
      def.steps.forEach((x, i) => { h += `<li class="rb-item" data-i="${i}">${card(x, i)}</li>${plusBtn(i + 1)}`; });
    }
    h += `<li class="rb-node is-end">${ic(P.stop)}<span><small>PARA SOZINHA QUANDO</small><b>${esc(trig()[1])}</b></span></li>`;
    box.innerHTML = h;
    const menu = $('.rb-menu', box);
    if (menu) { const r = menu.getBoundingClientRect(); menu.classList.toggle('is-up', r.bottom > window.innerHeight - 12); A(menu, [{ opacity: 0, transform: 'translateY(-4px) scale(.98)' }, { opacity: 1, transform: 'none' }], { duration: 160 }); }
  };
  const flowEl = $('[data-rb-flow]');
  const addStep = (at, type) => {
    if (def.steps.length >= cfg.max) { say(`Use no máximo ${cfg.max} passos.`, true); return; }
    const prev = def.steps[at - 1];
    const items = [blank(type)];
    if (isMsg(items[0]) && isMsg(prev)) items.unshift(blank('esperar')); // duas mensagens seguidas: espera no meio
    const next = def.steps[at];
    if (isMsg(items[0]) && isMsg(next)) items.push(blank('esperar'));
    def.steps.splice(at, 0, ...items);
    st.menu = null; st.open = at + items.findIndex((x) => x.type === type);
    paintFlow(); paintSide();
    const li = $(`[data-i="${st.open}"]`); A(li, [{ opacity: 0, transform: 'translateY(-6px)' }, { opacity: 1, transform: 'none' }], { duration: 260 });
    li?.scrollIntoView({ block: 'nearest', behavior: reduce ? 'auto' : 'smooth' });
    if (items.length > 1) say('Coloquei uma espera de 2 dias entre as duas mensagens. Ajuste se quiser.');
  };
  flowEl.addEventListener('click', (e) => {
    const t = e.target;
    const pl = t.closest('[data-plus]'); if (pl) { const at = Number(pl.dataset.plus); st.menu = st.menu === at ? null : at; paintFlow(); return; }
    const ad = t.closest('[data-add]'); if (ad) { const [at, k] = ad.dataset.add.split(':'); addStep(Number(at), k); return; }
    const tg = t.closest('[data-toggle]'); if (tg) { const i = Number(tg.dataset.toggle); st.open = st.open === i ? null : i; st.menu = null; paintFlow(); return; }
    const dl = t.closest('[data-del]'); if (dl) { const i = Number(dl.dataset.del); const li = $(`[data-i="${i}"]`); const done = () => { def.steps.splice(i, 1); st.open = null; paintFlow(); paintSide(); }; const a = A(li, [{ opacity: 1 }, { opacity: 0, transform: 'scale(.97)' }], { duration: 180, fill: 'forwards' }); if (a) a.onfinish = done; else done(); return; }
    const mv = t.closest('[data-mv]'); if (mv) { const [i, d] = mv.dataset.mv.split(':').map(Number); const j = i + d; [def.steps[i], def.steps[j]] = [def.steps[j], def.steps[i]]; st.open = j; paintFlow(); paintSide(); return; }
    const z = t.closest('[data-zero]'); if (z) { const m = get(z.dataset.zero); m._new = false; m.body = m.type === 'whatsapp' ? '' : 'Oi, {nome}! '; m.subject = m.type === 'email' ? '{nome}, ' : m.subject; paintFlow(); $(`[data-p="${z.dataset.zero}.body"]`)?.focus(); return; }
    const pk = t.closest('[data-pick]'); if (pk) { openPick(pk.dataset.pick); return; }
    const ab = t.closest('[data-addb]'); if (ab) { const [i, k, ty] = ab.dataset.addb.split('.'); def.steps[i][k] = blank(ty); paintFlow(); paintSide(); return; }
    const nb = t.closest('[data-nob]'); if (nb) { const [i, k] = nb.dataset.nob.split('.'); def.steps[i][k] = null; paintFlow(); paintSide(); }
  });
  flowEl.addEventListener('input', (e) => {
    const f = e.target.closest('[data-p]'); if (!f) return;
    const v = f.dataset.p.endsWith('.days') ? Math.max(1, Math.min(60, Number(f.value) || 1)) : f.value;
    set(f.dataset.p, v);
    const m = get(f.dataset.p.split('.').slice(0, -1).join('.')); if (m) m._new = false;
    const head = f.closest('.rb-card')?.querySelector('.rb-card-tt small');
    const x = def.steps[Number(f.dataset.p.split('.')[0])];
    if (head && x) head.textContent = x.type === 'esperar' ? `${x.days} dia${x.days > 1 ? 's' : ''}` : x.type === 'se' ? (cfg.conditions[x.cond] || '') : summary(x);
    paintSide();
  });
  flowEl.addEventListener('change', (e) => { if (e.target.matches('select[data-p$=".cond"]')) paintFlow(); });

  // modelo da Biblioteca por cima, sem sair do passo
  const pickBd = $('[data-rb-pickbd]');
  const models = () => { const m = get(st.pick); return (cfg.models || []).filter((x) => !m || x.channel === m.type); };
  const paintPick = () => {
    const list = models();
    $('[data-rb-plist]').innerHTML = list.map((m) => `<button type="button" class="cp-pi${m.id === st.pSel ? ' is-on' : ''}" role="option" aria-selected="${m.id === st.pSel}" data-pm="${m.id}"><span class="lb-kind lb-k-model">${ic(P.ready)}</span><span><b>${esc(m.name)}</b><small>${esc(m.subject || m.body.slice(0, 50))}</small></span></button>`).join('')
      || '<p class="lb-hint cp-pick-empty">Nenhum modelo para esse canal ainda. Salve uma campanha como modelo na Biblioteca, ou escreva do zero.</p>';
    const m = list.find((x) => x.id === st.pSel);
    $('[data-rb-ppv]').innerHTML = m ? `<small class="lb-hint">Prévia para Pedro Lacerda</small><div class="lb-mail is-big">${m.subject ? `<b>${esc(m.subject.replace(/\{nome\}/g, 'Pedro'))}</b>` : ''}<p>${esc(m.body.replace(/\{nome\}/g, 'Pedro').replace(/\{cidade\}/g, 'Cacoal').replace(/\{fazenda\}/g, 'Fazenda Boa Vista'))}</p>${m.cta_label ? `<span class="lb-btn-mock is-sm">${esc(m.cta_label)}</span>` : ''}</div>` : '';
    $('[data-rb-pickuse]').disabled = !m;
  };
  const openPick = (path) => { st.pick = path; st.pSel = (models()[0] || {}).id || null; paintPick(); pickBd.hidden = false; A($('[data-rb-pick]'), [{ opacity: 0, transform: 'translateY(12px) scale(.98)' }, { opacity: 1, transform: 'none' }], { duration: 240 }); };
  const closePick = () => { pickBd.hidden = true; st.pick = null; };
  pickBd.addEventListener('click', (e) => {
    const t = e.target;
    if (t === pickBd || t.closest('[data-rb-pickclose]')) { closePick(); return; }
    const pm = t.closest('[data-pm]'); if (pm) { st.pSel = Number(pm.dataset.pm); paintPick(); return; }
    if (t.closest('[data-rb-pickzero]')) { const path = st.pick; closePick(); const m = get(path); m._new = false; if (!m.body) m.body = m.type === 'whatsapp' ? '' : 'Oi, {nome}! '; paintFlow(); $(`[data-p="${path}.body"]`)?.focus(); return; }
    if (t.closest('[data-rb-pickuse]')) {
      const tpl = models().find((x) => x.id === st.pSel); if (!tpl) return;
      const m = get(st.pick); Object.assign(m, { subject: m.type === 'whatsapp' ? '' : tpl.subject, body: tpl.body, cta_label: tpl.cta_label || m.cta_label, cta_destination: tpl.cta_destination || 'inicio', _new: false });
      closePick(); paintFlow(); paintSide(); say(`Modelo “${tpl.name}” no passo. Ajuste o que quiser.`);
    }
  });
  pickBd.addEventListener('dblclick', (e) => { if (e.target.closest('[data-pm]')) $('[data-rb-pickuse]').click(); });

  // ---------- 4. nível e horários ----------
  const paintLevel = () => {
    $('[data-rb-levels]').innerHTML = Object.entries(cfg.levels).map(([k, [l, d]]) => `<button type="button" class="cp-opt rb-level${st.level === k ? ' is-on' : ''}" role="radio" aria-checked="${st.level === k}" data-level="${k}">${ic(k === 'sugere' ? P.check : k === 'auto' ? P.esperar : P.ia)}<span><b>${esc(l)}${k === 'sugere' ? ' <em class="rn-tag">Para começar</em>' : ''}</b><small>${esc(d)}</small></span></button>`).join('');
    $('[data-rb-hours]').innerHTML = cfg.windows.map((w, i) => `<span class="rb-hour">${ic(P.esperar)}${i === 0 ? 'Manhã' : 'Fim do dia'} · ${esc(w)}</span>`).join('');
    $('[data-rb-always]').innerHTML = [`No máximo ${cfg.weekly} mensagens por semana para a mesma pessoa`, 'Quem pediu para sair nunca recebe', 'Textos sem preço, desconto ou promessa', 'Se a pessoa responder, a régua para para ela'].map((t) => `<li>${ic(P.check)}<span>${esc(t)}</span></li>`).join('');
  };
  $('[data-rb-levels]').addEventListener('click', (e) => { const b = e.target.closest('[data-level]'); if (b) { st.level = b.dataset.level; paintLevel(); } });

  // ---------- 5. conferir ----------
  const timeline = () => {
    const out = []; let day = 0;
    def.steps.forEach((x) => {
      if (x.type === 'esperar') { day += Number(x.days) || 0; return; }
      if (x.type === 'se') { out.push({ day, kind: 'se', text: cfg.conditions[x.cond] || '', yes: x.yes, no: x.no }); return; }
      out.push({ day, kind: x.type, text: summary(x), m: x });
    });
    return { out, days: day };
  };
  const dayLabel = (d) => { if (!d) return 'Hoje'; const dt = new Date(); dt.setDate(dt.getDate() + d); return `${dt.toLocaleDateString('pt-BR', { weekday: 'short' }).replace('.', '')}, ${dt.getDate()}/${dt.getMonth() + 1}`; };
  const checks = () => {
    const list = []; const add = (ok, a, b) => list.push({ ok, t: ok ? a : b });
    const msgs = []; def.steps.forEach((x) => { if (isMsg(x)) msgs.push(x); if (x.type === 'se') { if (x.yes) msgs.push(x.yes); if (x.no) msgs.push(x.no); } });
    add((def.name || '').trim().length >= 3, 'Nome da régua', 'Dê um nome para a régua (passo 1)');
    add(!!msgs.length, `${msgs.length} mensage${msgs.length === 1 ? 'm' : 'ns'} na régua`, 'Coloque pelo menos uma mensagem (passo 3)');
    const empty = msgs.filter((m) => m.type !== 'equipe' && (m.body || '').trim().length < 10);
    add(!empty.length, 'Todas as mensagens têm texto', `Escreva o texto de ${empty.length} mensagem(ns) (passo 3)`);
    const noSubj = msgs.filter((m) => m.type === 'email' && (m.subject || '').trim().length < 4);
    add(!noSubj.length, 'E-mails com assunto', `Falta o assunto em ${noSubj.length} e-mail(s)`);
    const bad = msgs.find((m) => PRICE.test(`${m.subject || ''} ${m.body || ''}`));
    add(!bad, 'Sem preço, desconto ou promessa', 'Tire preço ou desconto dos textos: não podem ir na régua');
    return list;
  };
  const paintConf = () => {
    const { out } = timeline();
    $('[data-rb-sim]').innerHTML = out.map((o) => `<li><span class="rb-sim-d">${dayLabel(o.day)}${o.kind === 'se' ? '' : `, ${cfg.windows[1] ? cfg.windows[1].split(' ')[0] : '18h'}`}</span><span class="rb-ic rb-ic-${o.kind} is-sm">${ic(P[o.kind])}</span><span class="rb-sim-t">${o.kind === 'se' ? `<b>Pergunta: ${esc(o.text)}</b><small>Se sim: ${o.yes ? esc(LABEL[o.yes.type] + ' · ' + summary(o.yes)) : 'segue sem mensagem'} · Se não: ${o.no ? esc(LABEL[o.no.type] + ' · ' + summary(o.no)) : 'segue sem mensagem'}</small>` : `<b>${LABEL[o.kind]}</b><small>${esc(o.text.replace(/\{nome\}/g, 'Pedro').replace(/\{cidade\}/g, 'Cacoal').replace(/\{fazenda\}/g, 'Fazenda Boa Vista'))}</small>`}</span></li>`).join('')
      || '<li class="lb-hint">Sem mensagens ainda.</li>';
    const list = checks(); const bad = list.filter((k) => !k.ok).length;
    $('[data-rb-checks]').innerHTML = list.map((k) => `<li class="${k.ok ? '' : 'is-bad'}"><b>${k.ok ? '✓' : '✕'}</b><span>${esc(k.t)}</span></li>`).join('');
    $('[data-rb-ask]').hidden = !!bad;
    if (!bad) A($('[data-rb-ask]'), [{ opacity: 0, transform: 'translateY(6px)' }, { opacity: 1, transform: 'none' }], { duration: 280 });
  };

  // ---------- lateral: como a régua fica ----------
  const paintSide = () => {
    const { out, days } = timeline();
    $('[data-rb-tl]').innerHTML = `<li class="is-start">${ic(P.flag)}<span>${esc(trig()[0])}</span></li>` + out.map((o) => `<li><span class="rb-tl-d">${o.day ? `Dia ${o.day}` : 'Na hora'}</span><span class="rb-ic rb-ic-${o.kind} is-sm">${ic(P[o.kind])}</span><span class="rb-tl-t">${esc(o.kind === 'se' ? o.text : o.text)}</span></li>`).join('') + `<li class="is-end">${ic(P.stop)}<span>${esc(trig()[1])}</span></li>`;
    let n = 0; def.steps.forEach((x) => { if (isMsg(x)) n += 1; if (x.type === 'se') n += (x.yes ? 1 : 0) + (x.no ? 1 : 0); });
    $('[data-rb-n-msgs]').textContent = n;
    $('[data-rb-n-days]').textContent = out.length ? (days ? `${days} dia${days > 1 ? 's' : ''}` : 'no mesmo dia') : '—';
  };

  // ---------- etapas ----------
  const err = $('[data-rb-err]');
  const valid = (i) => {
    if (i === 0) { if ((def.name || '').trim().length < 3) return 'Dê um nome para a régua.'; if (def.trigger === 'calendario') { const s = season(); if (!(s.from >= 1 && s.to <= 31 && s.from <= s.to)) return 'Confira os dias do calendário.'; } }
    if (i === 2 && !def.steps.some((x) => isMsg(x) || (x.type === 'se' && (x.yes || x.no)))) return 'Coloque pelo menos uma mensagem.';
    return '';
  };
  const paintSteps = () => {
    $('[data-rb-steps]').innerHTML = STEPS.map(([k, l], i) => { const on = i === st.step, ok = i <= st.done && !on; return `<li><button type="button" class="mc-step${on ? ' is-on' : ''}${ok ? ' is-done' : ''}" data-go="${i}"${on ? ' aria-current="step"' : ''}><span class="mc-step-n">${ok ? '✓' : i + 1}</span><span class="mc-step-t"><b>${l}</b></span></button></li>`; }).join('');
    $('[data-rb-prev]').disabled = st.step === 0;
    $('[data-rb-next]').hidden = st.step === STEPS.length - 1;
    $('[data-rb-foot]').textContent = `Passo ${st.step + 1} de 5`;
  };
  const go = (n) => {
    n = Math.max(0, Math.min(4, n));
    if (n > st.step) { for (let i = st.step; i < n; i += 1) { const m = valid(i); if (m) { err.textContent = m; err.hidden = false; if (i !== st.step) { st.step = i; } paintAll(); return; } } }
    err.hidden = true;
    const dir = n >= st.step ? 1 : -1;
    st.done = Math.max(st.done, n - 1); st.step = n; st.menu = null;
    $$('[data-rb-sec]').forEach((s) => { s.hidden = s.dataset.rbSec !== STEPS[n][0]; });
    A($(`[data-rb-sec="${STEPS[n][0]}"]`), [{ opacity: 0, transform: `translateX(${dir * 24}px)` }, { opacity: 1, transform: 'none' }], { duration: 280 });
    paintAll();
    window.scrollTo({ top: 0, behavior: reduce ? 'auto' : 'smooth' });
  };
  const paintAll = () => {
    $$('[data-rb-sec]').forEach((s) => { s.hidden = s.dataset.rbSec !== STEPS[st.step][0]; });
    paintSteps(); paintTrig(); paintWho(); paintFlow(); paintLevel(); paintConf(); paintSide();
  };
  $('[data-rb-steps]').addEventListener('click', (e) => { const b = e.target.closest('[data-go]'); if (b) go(Number(b.dataset.go)); });
  $('[data-rb-prev]').addEventListener('click', () => go(st.step - 1));
  $('[data-rb-next]').addEventListener('click', () => go(st.step + 1));

  // ---------- salvar e ligar ----------
  const clean = () => JSON.parse(JSON.stringify(def, (k, v) => (k === '_new' ? undefined : v)));
  $$('[data-rb-save]').forEach((b) => b.addEventListener('click', async () => {
    if (st.saving) return;
    const on = b.dataset.rbSave === 'on';
    st.saving = true; $$('[data-rb-save]').forEach((x) => { x.disabled = true; });
    try {
      const r = cfg.key ? await MK.post(`/marketing/reguas/${cfg.key}/salvar`, clean()) : await MK.post('/marketing/reguas', clean());
      if (st.level !== (cfg.key ? cfg.level : 'sugere') || !cfg.key) await MK.post(`/marketing/reguas/${r.key}/nivel`, { level: st.level });
      let msg = r.message;
      if (on) { const x = await MK.post(`/marketing/reguas/${r.key}/ligar`, {}); msg = x.message; }
      say(msg);
      try { sessionStorage.setItem('mkNav', 'back'); } catch (_) { /* ok */ }
      setTimeout(() => { window.location.href = `/marketing/reguas?regua=${r.key}`; }, 500);
    } catch (ex) {
      err.textContent = ex.message; err.hidden = false; st.saving = false; $$('[data-rb-save]').forEach((x) => { x.disabled = false; });
    }
  }));

  document.addEventListener('pointerdown', (e) => { if (st.menu !== null && !e.target.closest('.rb-menu,[data-plus]')) { st.menu = null; paintFlow(); } });
  document.addEventListener('keydown', (e) => { if (e.key !== 'Escape') return; if (!pickBd.hidden) closePick(); else if (st.menu !== null) { st.menu = null; paintFlow(); } });

  if (def.steps.length && def.name) st.done = 2;
  paintAll();
})();
