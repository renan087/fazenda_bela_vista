/* SiSFarm Pecuária (etapa 1): Pastos e piquetes, Animais e lotes, ficha do animal e entrada por planilha.
 * As telas da etapa 2 (curral, pesagens, sanidade) ficam em pecuaria-curral.js e usam window.PK.
 * Toda ação que mexe no rebanho mostra a prévia (antes → depois) e só grava ao confirmar. */
(function () {
  'use strict';
  const page = document.querySelector('[data-pk-page]');
  if (!page) return;
  const KIND = page.dataset.pkPage;
  const CSRF = page.dataset.csrf || '';
  const stateEl = document.getElementById('pk-state');
  const S = stateEl ? JSON.parse(stateEl.textContent || '{}') : {};
  const today = S.today || new Date().toISOString().slice(0, 10);
  const reduce = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  // ------------------------------------------------------------ utilidades
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const $ = (sel, root) => (root || document).querySelector(sel);
  const $$ = (sel, root) => Array.from((root || document).querySelectorAll(sel));
  const ICON = {
    x: '<path d="M6 6l12 12M18 6 6 18"/>', check: '<path d="m5 12 5 5 9-10"/>', alert: '<path d="M12 4 2.5 20h19z"/><path d="M12 10v4M12 17h.01"/>',
    baby: '<circle cx="12" cy="8" r="4"/><path d="M6 21a6 6 0 0 1 12 0"/>', cross: '<path d="M12 3v18M7 8h10"/>', move: '<path d="M5 12h14M13 6l6 6-6 6"/>',
    tag: '<path d="M3 12V4h8l10 10-8 8z"/><circle cx="7.5" cy="8.5" r="1.5"/>', swap: '<path d="M4 8h14l-4-4M20 16H6l4 4"/>',
    search: '<circle cx="11" cy="11" r="7"/><path d="m20 20-3.5-3.5"/>', chev: '<path d="m9 6 6 6-6 6"/>', pen: '<path d="M4 20h4L19 9l-4-4L4 16v4z"/><path d="m13.5 6.5 4 4"/>',
    idcard: '<rect x="3" y="5" width="18" height="14" rx="2"/><circle cx="9" cy="11" r="2"/><path d="M6 16a3 3 0 0 1 6 0M14 10h4M14 14h3"/>',
    pin: '<path d="M12 21s7-6.2 7-12a7 7 0 0 0-14 0c0 5.8 7 12 7 12z"/><circle cx="12" cy="9" r="2.5"/>',
    family: '<circle cx="8" cy="8" r="3"/><circle cx="17" cy="10" r="2.2"/><path d="M3 20a5 5 0 0 1 10 0M14 20a3.5 3.5 0 0 1 7 0"/>',
    cow: '<path d="M5 8c-1.5 0-3-1-3-3 2 0 3 .5 4 1.5M19 8c1.5 0 3-1 3-3-2 0-3 .5-4 1.5"/><path d="M6 7.5C6 6 8.7 5 12 5s6 1 6 2.5V14c0 3.3-2.7 6-6 6s-6-2.7-6-6z"/><path d="M9.5 15.5h5"/><circle cx="9.5" cy="10.5" r=".6"/><circle cx="14.5" cy="10.5" r=".6"/>',
    syringe: '<path d="m18 2 4 4M17 7l3-3M19 9 8.7 19.3a2.4 2.4 0 0 1-3.4 0l-.6-.6a2.4 2.4 0 0 1 0-3.4L15 5"/><path d="m9 11 4 4M5 19l-3 3M14 4l6 6"/>',
    scale: '<path d="M12 3v18M5 21h14M5 7h14M5 7l-3 7a3 3 0 0 0 6 0zM19 7l-3 7a3 3 0 0 0 6 0z"/>',
    box: '<path d="m21 8-9-5-9 5v8l9 5 9-5z"/><path d="m3 8 9 5 9-5M12 13v8"/>', target: '<circle cx="12" cy="12" r="9"/><circle cx="12" cy="12" r="5"/><circle cx="12" cy="12" r="1"/>',
    back: '<path d="m15 6-6 6 6 6"/>',
    list: '<path d="M8 6h13M8 12h13M8 18h13M3 6h.01M3 12h.01M3 18h.01"/>',
    map: '<path d="M9 4 3 6v14l6-2 6 2 6-2V4l-6 2z"/><path d="M9 4v14M15 6v14"/>', layers: '<path d="m12 3 9 5-9 5-9-5z"/><path d="m3 13 9 5 9-5"/>',
    upload: '<path d="M12 16V4M7 9l5-5 5 5"/><path d="M4 16v3a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2v-3"/>', sheet: '<rect x="4" y="3" width="16" height="18" rx="2"/><path d="M4 9h16M4 15h16M10 3v18"/>',
  };
  const ic = (name, size = 16) => `<svg width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${ICON[name] || ''}</svg>`;
  const fmtInt = (n) => Number(n || 0).toLocaleString('pt-BR');
  /* Máscara do SiSFarm para decimais (preenche da direita: 220 → 2,20); vale para toda a Pecuária. */
  document.addEventListener('input', (e) => {
    const m = e.target.dataset && e.target.dataset.mask;
    if (m !== 'dec1' && m !== 'dec2') return;
    const dg = m === 'dec1' ? 1 : 2;
    const digits = e.target.value.replace(/\D/g, '').replace(/^0+(?=\d)/, '').slice(0, 11);
    e.target.value = digits ? (parseInt(digits, 10) / 10 ** dg).toLocaleString('pt-BR', { minimumFractionDigits: dg, maximumFractionDigits: dg }) : '';
  }, true);
  const brDate = (iso) => (iso ? iso.split('-').reverse().join('/') : '');

  async function api(url, body) {
    const res = await fetch(url, {
      method: 'POST', credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': CSRF },
      body: JSON.stringify(body || {}),
    });
    let data = {};
    try { data = await res.json(); } catch (e) { data = {}; }
    if (!res.ok || data.ok === false) throw new Error(data.error || 'Não foi possível salvar agora. Confira a internet e tente de novo.');
    return data;
  }

  function toast(msg) {
    const old = $('.pk-toast');
    if (old) old.remove();
    const t = document.createElement('div');
    t.className = 'pk-toast';
    t.setAttribute('role', 'status');
    t.textContent = msg;
    document.body.appendChild(t);
    setTimeout(() => t.remove(), 4200);
  }
  /* Relê os dados da página (lotes com contagem, pastos, animais) sem recarregar, para a janela continuar aberta com números certos. */
  async function refreshState() {
    try {
      const html = await fetch(window.location.href, { credentials: 'same-origin', headers: { Accept: 'text/html' } }).then((r) => (r.ok ? r.text() : ''));
      const el = html && new DOMParser().parseFromString(html, 'text/html').getElementById('pk-state');
      if (!el) return;
      const fresh = JSON.parse(el.textContent || '{}');
      Object.keys(fresh).forEach((k) => { S[k] = fresh[k]; });
    } catch (e) { /* sem rede: segue com os dados de antes */ }
  }
  function reloadWith(msg, url) {
    try { sessionStorage.setItem('pk-toast', msg || ''); } catch (e) { /* sem sessionStorage */ }
    if (url) window.location.href = url; else window.location.reload();
  }
  try {
    const pending = sessionStorage.getItem('pk-toast');
    if (pending) { sessionStorage.removeItem('pk-toast'); toast(pending); }
  } catch (e) { /* sem sessionStorage */ }

  // ------------------------------------------------------------ janela (no meio da tela) e gaveta (consulta)
  /* Cadastrar e registrar abrem em janela no meio da tela (size s, m, l, xl); consultar um item abre em gaveta (as: 'drawer').
     No celular as duas viram painel de baixo para cima. Clique fora e Esc perguntam antes de descartar o que foi preenchido. */
  let open = null;
  function closeDrawer() {
    if (!open) return;
    const { scrim, drawer, onClose, back } = open;
    open = null;
    scrim.remove();
    drawer.remove();
    document.documentElement.classList.remove('pk-noscroll');
    if (onClose) onClose();
    if (back && back.focus) back.focus();
  }
  function softClose() {
    if (!open) return;
    const d = open.drawer;
    if (!d.classList.contains('pk-modal') || d.dataset.dirty !== '1') { closeDrawer(); return; }
    const foot = $('.pk-df', d);
    if ($('.pk-discard', foot)) { closeDrawer(); return; }
    const bar = document.createElement('div');
    bar.className = 'pk-discard';
    bar.setAttribute('role', 'alert');
    bar.innerHTML = '<span>Descartar o que você preencheu?</span><button type="button" class="sf-btn sf-btn-secondary sf-btn-sm" data-keep>Continuar preenchendo</button><button type="button" class="sf-btn sf-btn-sm pk-btn-danger" data-drop>Descartar</button>';
    foot.prepend(bar);
    $('[data-keep]', bar).addEventListener('click', () => bar.remove());
    $('[data-drop]', bar).addEventListener('click', closeDrawer);
    $('[data-keep]', bar).focus();
  }
  function drawer({ title, sub, body, foot, label, onClose, as, size, icon, bodyClass, left }) {
    closeDrawer();
    const modal = as !== 'drawer';
    const back = document.activeElement;
    const scrim = document.createElement('div');
    scrim.className = 'pk-scrim';
    const d = document.createElement('div');
    d.className = modal ? `pk-drawer pk-modal pk-m-${size || 'm'}` : 'pk-drawer';
    d.setAttribute('role', 'dialog');
    d.setAttribute('aria-modal', 'true');
    d.setAttribute('aria-label', label || title);
    d.innerHTML = `<div class="pk-dh">${modal ? `<span class="pk-mico">${ic(icon || 'check', 22)}</span>` : ''}<div><h2>${esc(title)}</h2>${sub ? `<p>${esc(sub)}</p>` : ''}</div><button type="button" class="pk-x" data-pk-close aria-label="Fechar">${ic('x', 20)}</button></div>
      <div class="pk-db${bodyClass ? ` ${bodyClass}` : ''}">${body}</div><div class="pk-df">${left ? `<span class="pk-df-left">${left}</span>` : ''}${foot || ''}</div>`;
    document.body.append(scrim, d);
    document.documentElement.classList.add('pk-noscroll'); // trava a rolagem da página de trás (pk-lock já é o cadeado de carência)
    scrim.addEventListener('click', softClose);
    $$('[data-pk-close]', d).forEach((b) => b.addEventListener('click', closeDrawer));
    const dirty = (e) => { if (e.isTrusted && !e.target.closest('.pk-df')) d.dataset.dirty = '1'; };
    d.addEventListener('input', dirty);
    d.addEventListener('change', dirty);
    open = { scrim, drawer: d, onClose, back };
    setTimeout(() => { const f = $('input:not([type=hidden]):not([type=checkbox]), select, textarea', $('.pk-db', d)); if (f && window.innerWidth > 639) f.focus(); }, reduce ? 0 : 80);
    return d;
  }
  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape' && open) { e.preventDefault(); softClose(); }
  });

  function impactHTML(res) {
    const lines = (res.lines || []).map((l) => `<div>${esc(l.label)}<b>${esc(l.value)}</b></div>`).join('');
    const warns = (res.warnings || []).map((w) => `<div class="pk-note t-warn">${ic('alert')}<span>${esc(w)}</span></div>`).join('');
    return (lines ? `<p class="pk-lab" style="margin:0">O que muda</p><div class="pk-imp">${lines}</div>` : '') + warns;
  }

  /* "O que muda" em cartões: rótulo com ícone, antes → depois em destaque, variação e aviso. */
  const ARW = '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M5 12h14M13 6l6 6-6 6"/></svg>';
  const num = (t) => { const m = /^-?[\d.]+(,\d+)?$/.test(t) ? Number(t.replace(/\./g, '').replace(',', '.')) : NaN; return m; };
  function impactCards(res) {
    const icon = (label, unit) => (/^Mãe/.test(label) ? 'family' : /^Bezerr/.test(label) ? 'baby' : /^Lote/.test(label) ? 'tag'
      : /UA\/ha/.test(unit) ? 'pin' : /(Vacas|Novilhas|Garrotes|Bois|Touros|Rebanho)/.test(label) ? 'cow' : 'pin');
    const cards = (res.lines || []).map((l) => {
      const parts = String(l.value).split(' · ');
      const main = parts.shift();
      const tail = parts.join(' · ');
      let inner;
      let delta = '';
      let unit = '';
      if (main.includes('→')) {
        const [a, b] = main.split('→').map((x) => x.trim());
        const um = b.match(/^([-\d.,]+)\s*(.*)$/);
        const am = a.match(/^([-\d.,]+)\s*(.*)$/);
        const after = um ? um[1] : b;
        unit = um ? um[2] : '';
        const before = am ? am[1] : a;
        const x = num(before); const y = num(after);
        if (!Number.isNaN(x) && !Number.isNaN(y) && Number.isInteger(x) && Number.isInteger(y) && x !== y && !/UA/.test(unit)) {
          const dd = y - x;
          delta = `<span class="pk-ir-d ${dd > 0 ? 'is-up' : 'is-dn'}">${dd > 0 ? '+' : '−'}${Math.abs(dd)}</span>`;
        }
        inner = `<s>${esc(before)}</s><span class="pk-ir-ar">${ARW}</span><b>${esc(after)}</b>${unit ? `<u>${esc(unit)}</u>` : ''}`;
      } else {
        inner = `<span class="pk-ir-t">${esc(main)}</span>`;
      }
      return `<div class="pk-ir"><div class="pk-ir-h"><span class="pk-ir-i">${ic(icon(l.label, unit), 14)}</span><small>${esc(l.label)}</small>${delta}</div>
        <div class="pk-ir-v">${inner}</div>${tail ? `<span class="pk-ir-bd">${esc(tail)}</span>` : ''}</div>`;
    }).join('');
    const warns = (res.warnings || []).map((w) => `<div class="pk-ir-warn">${ic('alert', 15)}<span>${esc(w)}</span></div>`).join('');
    return cards + warns;
  }

  /* Prévia automática: a cada mudança chama a ação com confirm:false; o botão só confirma uma prévia válida. */
  function livePreview(d, url, build, done, render) {
    const box = $('[data-pk-impact]', d);
    const err = $('[data-pk-err]', d);
    const ok = $('[data-pk-ok]', d);
    let seq = 0;
    let ready = false;
    let timer = null;
    const run = async () => {
      const mine = ++seq;
      ready = false;
      ok.disabled = true;
      let payload;
      try { payload = build(); } catch (e) { box.innerHTML = ''; err.textContent = e.message; return; }
      if (!payload) { box.innerHTML = ''; err.textContent = ''; return; }
      try {
        const res = await api(url, { ...payload, confirm: false });
        if (mine !== seq) return;
        box.innerHTML = (render || impactHTML)(res);
        err.textContent = '';
        ready = true;
        ok.disabled = false;
      } catch (e) {
        if (mine !== seq) return;
        box.innerHTML = '';
        err.textContent = e.message;
      }
    };
    const schedule = () => { clearTimeout(timer); timer = setTimeout(run, 250); };
    d.addEventListener('input', schedule);
    d.addEventListener('change', schedule);
    d.addEventListener('pk-refresh', schedule);
    ok.addEventListener('click', async () => {
      if (!ready) return;
      ok.disabled = true;
      const label = ok.textContent;
      ok.textContent = 'Gravando…';
      try {
        const res = await api(url, { ...build(), confirm: true });
        done(res);
      } catch (e) {
        err.textContent = e.message;
        ok.textContent = label;
        ok.disabled = false;
      }
    });
    run();
    return schedule;
  }

  const options = (list, sel, empty) => (empty ? `<option value="">${esc(empty)}</option>` : '') + list.map((o) => `<option value="${esc(o.id)}"${String(o.id) === String(sel) ? ' selected' : ''}>${esc(o.name)}</option>`).join('');
  const seg = (name, list, sel) => `<div class="pk-seg${list.length <= 3 ? ' pk-seg-track' : ''}" data-pk-seg="${name}">${list.map(([v, l]) => `<button type="button" class="pk-opt${v === sel ? ' is-on' : ''}" data-v="${esc(v)}" aria-pressed="${v === sel}">${esc(l)}</button>`).join('')}</div>`;
  function wireSegs(d) {
    $$('[data-pk-seg]', d).forEach((g) => g.addEventListener('click', (e) => {
      const b = e.target.closest('.pk-opt');
      if (!b) return;
      $$('.pk-opt', g).forEach((x) => { x.classList.toggle('is-on', x === b); x.setAttribute('aria-pressed', String(x === b)); });
      g.dataset.value = b.dataset.v;
      g.dispatchEvent(new Event('change', { bubbles: true }));
    }));
    $$('[data-pk-seg]', d).forEach((g) => { const on = $('.pk-opt.is-on', g); g.dataset.value = on ? on.dataset.v : ''; });
  }
  const segVal = (d, name) => ($(`[data-pk-seg="${name}"]`, d) || {}).dataset?.value || '';

  /* Busca de animal pelo brinco (lista do próprio rebanho, sem sair da gaveta). */
  function animalCombo(d, name, filter, onPick) {
    const wrap = $(`[data-pk-combo="${name}"]`, d);
    if (!wrap) return;
    const input = $('input', wrap);
    const list = document.createElement('div');
    list.className = 'pk-combo-list';
    list.hidden = true;
    wrap.appendChild(list);
    const show = () => {
      const q = input.value.trim().toLowerCase();
      const found = (S.animals || []).filter((a) => (!filter || filter(a)) && (!q || a.tag.toLowerCase().includes(q))).slice(0, 8);
      list.innerHTML = found.length ? found.map((a) => `<button type="button" data-id="${a.id}">${esc(a.tag_text)}<span>${esc(a.cat_label)} · ${esc(a.pasture)}</span></button>`).join('') : '<button type="button" disabled>Nenhum animal com esse brinco</button>';
      list.hidden = false;
    };
    input.addEventListener('focus', show);
    input.addEventListener('input', () => { wrap.dataset.id = ''; show(); });
    list.addEventListener('click', (e) => {
      const b = e.target.closest('button[data-id]');
      if (!b) return;
      const a = (S.animals || []).find((x) => String(x.id) === b.dataset.id);
      wrap.dataset.id = b.dataset.id;
      input.value = a ? a.tag_text : '';
      list.hidden = true;
      if (onPick) onPick(a);
      d.dispatchEvent(new Event('pk-refresh'));
    });
    document.addEventListener('click', (e) => { if (!wrap.contains(e.target)) list.hidden = true; });
    input.addEventListener('keydown', (e) => { if (e.key === 'Escape' && !list.hidden) { e.stopPropagation(); list.hidden = true; } });
  }

  // ------------------------------------------------------------ registrar movimento
  const KINDS = [
    ['nascimento', 'Nascimento', 'ok', 'baby'], ['morte', 'Morte', 'err', 'cross'],
    ['troca_pasto', 'Troca de pasto', 'info', 'move'], ['troca_lote', 'Troca de lote', 'mute', 'tag'],
    ['transferencia', 'Transferência', 'brown', 'swap'],
  ];

  /* ctx: { kind, animal_ids, lot_id, mother_id, who, lockKind } */
  function openMovement(ctx = {}) {
    let kind = ctx.kind || 'nascimento';
    const fixed = (ctx.animal_ids && ctx.animal_ids.length) ? ctx.animal_ids : null;
    let savedCount = 0;
    const kinds = ctx.lockKind ? KINDS.filter((k) => k[0] === kind) : KINDS.filter((k) => !fixed || k[0] !== 'nascimento');
    if (fixed && kind === 'nascimento') kind = 'troca_pasto';
    const body = `
      ${ctx.lockKind ? '' : `<div class="pk-mkinds" role="group" aria-label="Tipo de movimento">${kinds.map(([k, l, t, i]) => `<button type="button" class="pk-mk${k === kind ? ' is-on' : ''}" data-kind="${k}" aria-pressed="${k === kind}"><span class="pk-kind-ic t-${t}">${ic(i, 17)}</span><span>${l}</span></button>`).join('')}</div>`}
      <div class="pk-msplit">
        <div class="pk-mform"><div data-pk-fields></div><p class="pk-err" data-pk-err role="alert"></p></div>
        <aside class="pk-mimp" aria-live="polite"><div class="pk-mst">${ic('list', 15)}O que muda</div><div data-pk-impact></div>
          <div class="pk-mtip"><b>Nada foi gravado ainda</b><span><i class="pk-live"></i>A prévia acompanha o que você preenche. Só vale quando você confirmar.</span></div></aside>
      </div>`;
    const titles = { nascimento: 'Registrar nascimento', morte: 'Registrar morte', troca_pasto: 'Mover de pasto', troca_lote: 'Trocar de lote', transferencia: 'Transferir animais' };
    const d = drawer({
      title: ctx.lockKind ? titles[kind] : 'Registrar movimento', sub: 'Escolha o tipo, preencha e confira o que muda.', body,
      icon: 'swap', size: 'l', bodyClass: 'pk-db-flush',
      left: (fixed ? '' : '<label class="pk-swrow pk-more"><input type="checkbox" class="pk-switch" data-pk-more checked> Registrar outro depois deste</label>') + '<span data-pk-sum></span>',
      onClose: () => {
        if (!savedCount) return;
        const u = new URL(window.location.href);
        u.searchParams.delete('registrar');
        reloadWith(savedCount === 1 ? '1 movimento registrado.' : `${savedCount} movimentos registrados.`, u.pathname + u.search);
      },
      foot: `<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-ok disabled>${ic('check', 16)} Confirmar</button>`,
    });
    const okHTML = $('[data-pk-ok]', d).innerHTML;
    const fields = $('[data-pk-fields]', d);
    const sec = (icon, title, inner) => `<section class="pk-msec"><div class="pk-mst">${ic(icon, 15)}${title}</div>${inner}</section>`;
    const whoBlock = () => {
      if (fixed) return sec('cow', 'Quem', `<div class="pk-in" style="display:flex;align-items:center">${esc(ctx.who || `${fixed.length} animais selecionados`)}</div>`);
      const lots = (S.lots || []).filter((l) => l.heads > 0);
      const mode = ctx.lot_id || (kind !== 'morte' && kind !== 'troca_lote' && lots.length) ? 'lote' : 'animal';
      return sec('cow', 'Quem', `<div class="pk-field">${seg('who', [['lote', 'Um lote inteiro'], ['animal', 'Um animal']], mode)}</div>
        <div class="pk-field" data-who="lote"${mode === 'lote' ? '' : ' hidden'}><label class="pk-lab" for="pk-mv-lot">Lote</label><select id="pk-mv-lot" class="pk-in" name="lot_id">${options(lots.map((l) => ({ id: l.id, name: `${l.name} · ${l.heads} cab · ${l.pasture}` })), ctx.lot_id, lots.length ? '' : 'Nenhum lote com animais')}</select></div>
        <div class="pk-field" data-who="animal"${mode === 'animal' ? '' : ' hidden'}><label class="pk-lab" for="pk-mv-an">Brinco</label><div class="pk-combo" data-pk-combo="animal"><input id="pk-mv-an" class="pk-in" autocomplete="off" placeholder="Digite o brinco"></div></div>`);
    };
    const dateField = `<div class="pk-field"><label class="pk-lab" for="pk-mv-date">Data</label><input id="pk-mv-date" type="date" class="pk-in" name="date" value="${today}" max="${today}"></div>`;
    const render = () => {
      let html = '';
      if (kind === 'nascimento') {
        html = sec('family', 'Mãe', `<div class="pk-field"><div class="pk-combo" data-pk-combo="mother"><input id="pk-mv-mae" class="pk-in" autocomplete="off" placeholder="Digite o brinco da mãe" aria-label="Brinco da mãe"></div></div>`)
          + sec('baby', 'Bezerro', `<div class="pk-g2"><div class="pk-field"><span class="pk-lab">Sexo</span>${seg('sex', [['M', 'Macho'], ['F', 'Fêmea']], '')}</div>${dateField}
          <div class="pk-field"><label class="pk-lab" for="pk-mv-tag">Brinco ${optTag}</label><input id="pk-mv-tag" class="pk-in" name="tag" placeholder="Depois, na brincagem"></div>
          <div class="pk-field"><label class="pk-lab" for="pk-mv-pai">Pai ${optTag}</label><input id="pk-mv-pai" class="pk-in" name="father" placeholder="Touro ou sêmen"></div></div>`);
      } else if (kind === 'morte') {
        html = whoBlock() + sec('alert', 'O que houve', `<div class="pk-field"><span class="pk-lab">Causa</span>${seg('cause', (S.causes || []).map((c) => [c, c]), '')}</div>
          <div class="pk-g2">${dateField}<div class="pk-field"><label class="pk-lab" for="pk-mv-obs">Observação ${optTag}</label><input id="pk-mv-obs" class="pk-in" name="notes"></div></div>`);
      } else if (kind === 'troca_pasto') {
        html = whoBlock() + sec('pin', 'Para onde', `<div class="pk-g2"><div class="pk-field"><label class="pk-lab" for="pk-mv-to">Vai para o pasto</label><select id="pk-mv-to" class="pk-in" name="to_pasture_id">${options(S.pastures || [], ctx.to_pasture_id, 'Escolha')}</select></div>${dateField}</div>`);
      } else if (kind === 'troca_lote') {
        html = whoBlock() + sec('tag', 'Para qual lote', `<div class="pk-g2"><div class="pk-field"><label class="pk-lab" for="pk-mv-tl">Vai para o lote</label><select id="pk-mv-tl" class="pk-in" name="to_lot_id">${options(S.lots || [], '', 'Escolha')}</select><span class="pk-help">Se o lote tiver pasto, o animal vai junto.</span></div>${dateField}</div>`);
      } else {
        const farms = S.farms || [];
        html = whoBlock() + sec('swap', 'Para onde', `<div class="pk-field"><label class="pk-lab" for="pk-mv-farm">Fazenda de destino</label><select id="pk-mv-farm" class="pk-in" name="to_farm_id">${options(farms, '', '')}<option value="fora">Fora da conta (outra propriedade)</option></select></div>
          <div class="pk-field" data-pk-dest hidden><label class="pk-lab" for="pk-mv-dest">Nome da propriedade de destino</label><input id="pk-mv-dest" class="pk-in" name="destination"></div>
          <div class="pk-g2"><div class="pk-field"><label class="pk-lab" for="pk-mv-gta">Número da GTA</label><input id="pk-mv-gta" class="pk-in" name="gta_number" placeholder="Ex.: MG 123456"><span class="pk-help">Para venda use Vendas e GTA.</span></div>${dateField}</div>`);
      }
      fields.innerHTML = `<div class="pk-fade">${html}</div>`;
      wireSegs(fields);
      const whoSeg = $('[data-pk-seg="who"]', fields);
      if (whoSeg) whoSeg.addEventListener('change', () => $$('[data-who]', fields).forEach((x) => { x.hidden = x.dataset.who !== whoSeg.dataset.value; }));
      animalCombo(fields, 'animal', null);
      animalCombo(fields, 'mother', (a) => a.sex === 'F' && (a.months == null || a.months >= 12));
      if (ctx.mother_id) {
        const m = (S.animals || []).find((a) => a.id === ctx.mother_id);
        const w = $('[data-pk-combo="mother"]', fields);
        if (m && w) { w.dataset.id = m.id; $('input', w).value = m.tag_text; }
      }
      if (ctx.father && $('#pk-mv-pai', fields) && !$('#pk-mv-pai', fields).value) $('#pk-mv-pai', fields).value = ctx.father;
      const farmSel = $('[name="to_farm_id"]', fields);
      if (farmSel) {
        const sync = () => { $('[data-pk-dest]', fields).hidden = farmSel.value !== 'fora'; };
        farmSel.addEventListener('change', sync);
        if (!(S.farms || []).length) farmSel.value = 'fora';
        sync();
      }
    };
    render();
    $$('[data-kind]', d).forEach((b) => b.addEventListener('click', () => {
      kind = b.dataset.kind;
      $$('[data-kind]', d).forEach((x) => { x.classList.toggle('is-on', x === b); x.setAttribute('aria-pressed', String(x === b)); });
      render();
      d.dispatchEvent(new Event('pk-refresh'));
    }));
    const val = (n) => { const el = $(`[name="${n}"]`, fields); return el ? el.value.trim() : ''; };
    const build = () => {
      const p = { kind, date: val('date') || today };
      if (kind === 'nascimento') {
        const m = $('[data-pk-combo="mother"]', fields).dataset.id;
        if (!m) return null;
        if (!segVal(fields, 'sex')) throw new Error('Escolha o sexo do bezerro.');
        return { ...p, mother_id: Number(m), sex: segVal(fields, 'sex'), tag: val('tag'), father: val('father') };
      }
      if (fixed) p.animal_ids = fixed;
      else if (segVal(fields, 'who') === 'lote') { if (!val('lot_id')) return null; p.lot_id = Number(val('lot_id')); }
      else { const a = ($('[data-pk-combo="animal"]', fields) || {}).dataset?.id; if (!a) return null; p.animal_ids = [Number(a)]; }
      if (kind === 'morte') { if (!segVal(fields, 'cause')) throw new Error('Escolha a causa (pode ser Não sei).'); p.cause = segVal(fields, 'cause'); p.notes = val('notes'); }
      if (kind === 'troca_pasto') { if (!val('to_pasture_id')) return null; p.to_pasture_id = Number(val('to_pasture_id')); }
      if (kind === 'troca_lote') { if (!val('to_lot_id')) return null; p.to_lot_id = Number(val('to_lot_id')); }
      if (kind === 'transferencia') {
        const f = val('to_farm_id');
        if (f === 'fora') { if (!val('destination')) return null; p.destination = val('destination'); } else if (f) p.to_farm_id = Number(f); else return null;
        p.gta_number = val('gta_number');
      }
      return p;
    };
    const optText = (n) => { const el = $(`[name="${n}"]`, fields); return el && el.value ? el.selectedOptions[0].textContent : ''; };
    const summary = () => {
      const who = fixed ? (ctx.who || `${fixed.length} animais`) : (segVal(fields, 'who') === 'animal' ? ($('#pk-mv-an', fields) || {}).value : (optText('lot_id').split(' · ')[0] || ''));
      const to = { troca_pasto: optText('to_pasture_id'), troca_lote: optText('to_lot_id'), transferencia: val('to_farm_id') === 'fora' ? val('destination') : optText('to_farm_id') }[kind];
      let t = '';
      if (kind === 'nascimento') { const m = ($('#pk-mv-mae', fields) || {}).value; t = m ? `Bezerro da ${m}` : ''; }
      else if (kind === 'morte') t = [who, segVal(fields, 'cause')].filter(Boolean).join(' · ');
      else t = who && to ? `${who} → ${to}` : who;
      $('[data-pk-sum]', d).textContent = t;
    };
    d.addEventListener('input', summary);
    d.addEventListener('change', summary);
    d.addEventListener('click', () => setTimeout(summary, 0));
    summary();
    livePreview(d, '/pecuaria/movimentos', build, async (res) => {
      const more = $('[data-pk-more]', d);
      if (more && more.checked) {
        /* Registrar outro: mesmo tipo e mesma data; o resto volta em branco, com a contagem dos lotes já atualizada. */
        savedCount += 1;
        const dt = val('date');
        await refreshState();
        render();
        const dateEl = $('[name="date"]', fields);
        if (dateEl && dt) dateEl.value = dt;
        d.removeAttribute('data-dirty');
        $('[data-pk-ok]', d).innerHTML = okHTML;
        summary();
        toast(`${res.message} Pode registrar o próximo.`);
        d.dispatchEvent(new Event('pk-refresh'));
        const first = $('input:not([type="hidden"]):not([type="date"]), select', fields);
        if (first) first.focus();
        return;
      }
      reloadWith(res.message, ctx.after);
    }, impactCards);
  }

  // ------------------------------------------------------------ cadastro do animal
  function guessCategory(sex, birth, hint, calved, breeder) {
    if (!birth) return hint || '';
    const b = new Date(birth + 'T12:00:00');
    const t = new Date(today + 'T12:00:00');
    let m = (t.getFullYear() - b.getFullYear()) * 12 + t.getMonth() - b.getMonth() - (t.getDate() < b.getDate() ? 1 : 0);
    m = Math.max(m, 0);
    let c;
    if (sex === 'F') c = calved ? 'Vaca' : (m < 12 ? 'Bezerra' : 'Novilha');
    else if (sex === 'M') c = breeder && m >= 12 ? 'Touro' : (m < 12 ? 'Bezerro' : (m < 24 ? 'Garrote' : 'Boi'));
    else return '';
    const age = m < 36 ? `${m} ${m === 1 ? 'mês' : 'meses'}` : `${Math.floor(m / 12)} anos`;
    return `${c} (${age})`;
  }

  const CATS = { vaca: 'Vaca', novilha: 'Novilha', bezerro: 'Bezerro(a)', garrote: 'Garrote', boi: 'Boi', touro: 'Touro' };
  const CAT_SEX = { vaca: 'F', novilha: 'F', garrote: 'M', boi: 'M', touro: 'M' };
  const optTag = '<em class="pk-optag">opcional</em>';
  const grp = (icon, title, sub, inner) => `<section class="pk-mgrp"><header><span class="pk-gico">${ic(icon, 17)}</span><div><b>${title}</b>${sub ? `<small>${sub}</small>` : ''}</div></header>${inner}</section>`;

  function openAnimal(a) {
    const edit = !!(a && a.id);
    a = a || {};
    const lots = S.lots || [];
    let catAuto = !a.category_fixed;
    const body = `
      <div class="pk-prev" data-pk-prev><span class="pk-avatar">${ic('cow', 26)}</span><div><b data-pk-prev-t></b><span data-pk-prev-s></span></div><span class="pk-prev-badge" data-pk-prev-b></span></div>
      ${grp('idcard', 'Identificação', 'Brinco, sexo e idade', `
        <div class="pk-g3">
          <div class="pk-field"><label class="pk-lab" for="pk-an-tag">Brinco</label><input id="pk-an-tag" class="pk-in" name="tag" value="${esc(a.tag)}" placeholder="Ex.: 0512"><span class="pk-help">Vazio se ainda não tem</span></div>
          <div class="pk-field"><label class="pk-lab" for="pk-an-sis">SISBOV / PNIB ${optTag}</label><input id="pk-an-sis" class="pk-in" name="sisbov" value="${esc(a.sisbov)}" placeholder="Nº do SISBOV"></div>
          <div class="pk-field"><span class="pk-lab">Sexo</span>${seg('sex', [['F', 'Fêmea'], ['M', 'Macho']], a.sex || '')}</div>
        </div>
        <div class="pk-g2">
          <div class="pk-field"><label class="pk-lab" for="pk-an-birth">Nascimento</label><input id="pk-an-birth" type="date" class="pk-in" name="birth_date" value="${esc(a.birth_iso)}" max="${today}">
            <label class="pk-swrow pk-swrow-sm"><input type="checkbox" class="pk-switch pk-sw-sm" name="birth_estimated"${a.birth_estimated ? ' checked' : ''}>Data aproximada</label></div>
          <div class="pk-field"><span class="pk-lab">Categoria <button type="button" class="pk-lablink" data-pk-catmode></button></span>
            <div class="pk-in pk-auto" data-pk-catauto></div>
            <select class="pk-in" name="category_hint" data-pk-catsel aria-label="Categoria"><option value="">Escolha</option>${Object.entries(CATS).map(([k, l]) => `<option value="${k}"${a.category_hint === k ? ' selected' : ''}>${l}</option>`).join('')}</select>
            <span class="pk-help" data-pk-cathelp></span></div>
        </div>
        <label class="pk-swcard" data-pk-flag="M"><span class="pk-prod-t"><b>É reprodutor (touro)</b><br><span class="pk-help">Conta como touro a partir de 12 meses</span></span><input type="checkbox" class="pk-switch" name="is_breeder"${a.is_breeder ? ' checked' : ''}></label>
        <label class="pk-swcard" data-pk-flag="F"><span class="pk-prod-t"><b>Já pariu</b><br><span class="pk-help">Passa a contar como vaca</span></span><input type="checkbox" class="pk-switch" name="has_calved"${a.has_calved ? ' checked' : ''}></label>`)}
      ${edit ? '' : grp('pin', 'Onde fica', 'Lote, pasto e de onde veio', `
        <div class="pk-g3">
          <div class="pk-field"><label class="pk-lab" for="pk-an-lot">Lote</label><select id="pk-an-lot" class="pk-in" name="lot_id">${options(lots, '', 'Sem lote')}</select></div>
          <div class="pk-field"><label class="pk-lab" for="pk-an-pz">Pasto</label><select id="pk-an-pz" class="pk-in" name="pasture_id">${options(S.pastures || [], '', 'Sem pasto')}</select><span class="pk-help">Vem do lote, se ele tiver pasto</span></div>
          <div class="pk-field"><label class="pk-lab" for="pk-an-or">Origem</label><select id="pk-an-or" class="pk-in" name="origin"><option value="existente">Já estava na fazenda</option><option value="nascido">Nascido na fazenda</option><option value="comprado">Comprado</option></select></div>
        </div>
        <span class="pk-help">Gado comprado com nota e GTA: use Compras de gado.</span>`)}
      ${grp('family', 'Família e sinais', 'Tudo opcional', `
        <div class="pk-g2">
          <div class="pk-field"><label class="pk-lab" for="pk-an-breed">Raça</label><input id="pk-an-breed" class="pk-in" name="breed" value="${esc(a.breed)}" list="pk-breeds" placeholder="Ex.: Nelore"><datalist id="pk-breeds"><option>Nelore</option><option>Angus x Nelore</option><option>Guzerá</option><option>Tabapuã</option><option>Brahman</option><option>Senepol</option><option>Girolando</option><option>Mestiço</option></datalist></div>
          <div class="pk-field"><label class="pk-lab" for="pk-an-mae">Mãe (brinco)</label><div class="pk-combo" data-pk-combo="mother"${a.mother ? ` data-id="${a.mother.id}"` : ''}><input id="pk-an-mae" class="pk-in" name="mother_tag" autocomplete="off" value="${esc(a.mother ? a.mother.tag : a.mother_tag)}" placeholder="Digite o brinco"></div></div>
          <div class="pk-field"><label class="pk-lab" for="pk-an-pai">Pai</label><input id="pk-an-pai" class="pk-in" name="father" value="${esc(a.father)}" placeholder="Touro ou sêmen"></div>
          <div class="pk-field"><label class="pk-lab" for="pk-an-marks">Pelagem e sinais</label><input id="pk-an-marks" class="pk-in" name="marks" value="${esc(a.marks)}" placeholder="Ex.: branca, mancha na testa"></div>
        </div>`)}
      <p class="pk-err" data-pk-err role="alert"></p>`;
    let savedCount = 0;
    const d = drawer({
      title: edit ? `Editar ${a.tag_text || 'animal'}` : 'Novo animal', icon: 'cow', size: 'm', bodyClass: 'pk-an',
      sub: edit ? 'Lote e pasto mudam por movimento, para ficar no histórico.' : 'Para muitos de uma vez, use a entrada por planilha.', body,
      left: edit ? 'Nada é gravado antes de você salvar.' : '<label class="pk-swrow pk-more"><input type="checkbox" class="pk-switch" data-pk-more checked> Cadastrar outro depois deste</label>',
      onClose: () => { if (savedCount) reloadWith(savedCount === 1 ? '1 animal cadastrado.' : `${savedCount} animais cadastrados.`); },
      foot: `<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-save>${ic('check', 16)} ${edit ? 'Salvar' : 'Salvar animal'}</button>`,
    });
    wireSegs(d);
    animalCombo(d, 'mother', (x) => x.sex === 'F' && x.id !== a.id && (x.months == null || x.months >= 12));
    const v = (n) => { const el = $(`[name="${n}"]`, d); return el ? (el.type === 'checkbox' ? el.checked : el.value.trim()) : ''; };
    const catSel = $('[data-pk-catsel]', d);
    const sync = () => {
      const sex = segVal(d, 'sex');
      $$('[data-pk-flag]', d).forEach((x) => { x.hidden = x.dataset.pkFlag !== sex; });
      $$('option', catSel).forEach((o) => { o.hidden = !!(o.value && sex && CAT_SEX[o.value] && CAT_SEX[o.value] !== sex); });
      if (catSel.selectedOptions[0] && catSel.selectedOptions[0].hidden) catSel.value = '';
      const g = guessCategory(sex, v('birth_date'), '', v('has_calved'), v('is_breeder'));
      const auto = catAuto && !!v('birth_date');
      $('[data-pk-catauto]', d).hidden = !auto;
      catSel.hidden = auto;
      $('[data-pk-catauto]', d).innerHTML = g ? `${esc(g)}<em>automática</em>` : '<span style="color:#7A857E;font-weight:500">Escolha o sexo</span>';
      const link = $('[data-pk-catmode]', d);
      link.hidden = !v('birth_date');
      link.textContent = catAuto ? 'Escolher eu mesmo' : 'Voltar ao automático';
      $('[data-pk-cathelp]', d).textContent = !v('birth_date') ? 'Sem data de nascimento, escolha a categoria.' : (catAuto ? 'Muda sozinha com a idade.' : 'Fica fixa: não muda com a idade.');
      const catTxt = auto ? g.replace(/ \(.*/, '') : (catSel.value ? catSel.selectedOptions[0].textContent : '');
      $('[data-pk-prev-t]', d).textContent = v('tag') ? `Brinco ${v('tag')}` : 'Animal sem brinco';
      $('[data-pk-prev-s]', d).textContent = [catTxt, v('breed'), ($('[name="lot_id"]', d) || {}).selectedOptions?.[0]?.value ? $('[name="lot_id"]', d).selectedOptions[0].textContent : ''].filter(Boolean).join(' · ') || 'Preencha para ver a ficha';
      $('[data-pk-prev-b]', d).textContent = sex === 'F' ? 'Fêmea' : (sex === 'M' ? 'Macho' : 'Sexo?');
    };
    $('[data-pk-catmode]', d).addEventListener('click', () => {
      catAuto = !catAuto;
      if (!catAuto && !catSel.value) {
        const g = guessCategory(segVal(d, 'sex'), v('birth_date'), '', v('has_calved'), v('is_breeder')).replace(/ \(.*/, '').toLowerCase();
        catSel.value = g === 'bezerra' ? 'bezerro' : (CATS[g] ? g : '');
      }
      sync();
      if (!catAuto) catSel.focus();
    });
    d.addEventListener('change', sync);
    d.addEventListener('input', sync);
    sync();
    const lotSel = $('[name="lot_id"]', d);
    if (lotSel) lotSel.addEventListener('change', () => {
      const l = lots.find((x) => String(x.id) === lotSel.value);
      if (l && l.pasture_id) $('[name="pasture_id"]', d).value = String(l.pasture_id);
    });
    $('[data-pk-save]', d).addEventListener('click', async (e) => {
      const btn = e.currentTarget;
      const mother = $('[data-pk-combo="mother"]', d).dataset.id;
      const manual = !catAuto && !!v('birth_date');
      const payload = {
        id: a.id || null, tag: v('tag'), sisbov: v('sisbov'), sex: segVal(d, 'sex'), birth_date: v('birth_date'), birth_estimated: v('birth_estimated'),
        category_hint: (v('birth_date') && !manual) ? '' : v('category_hint'), category_mode: manual ? 'manual' : 'auto', breed: v('breed'), mother_id: mother ? Number(mother) : null,
        mother_tag: mother ? '' : v('mother_tag'), father: v('father'), marks: v('marks'), lot_id: v('lot_id') || null,
        pasture_id: v('pasture_id') || null, origin: v('origin') || 'existente', is_breeder: v('is_breeder'), has_calved: v('has_calved'),
      };
      btn.disabled = true;
      try {
        const res = await api('/pecuaria/animais', payload);
        const more = $('[data-pk-more]', d);
        if (!edit && more && more.checked) {
          /* Cadastrar outro: mantém sexo, nascimento, raça, lote, pasto e origem; limpa o resto e sugere o próximo brinco. */
          savedCount += 1;
          const tag = v('tag');
          const m = tag.match(/^(.*?)(\d+)$/);
          $('[name="tag"]', d).value = m ? m[1] + String(Number(m[2]) + 1).padStart(m[2].length, '0') : '';
          ['sisbov', 'mother_tag', 'father', 'marks'].forEach((n) => { const el = $(`[name="${n}"]`, d); if (el) el.value = ''; });
          $('[data-pk-combo="mother"]', d).removeAttribute('data-id');
          $$('input.pk-switch[name]', d).forEach((x) => { if (x.name !== 'birth_estimated') x.checked = false; });
          $('[data-pk-err]', d).textContent = '';
          d.removeAttribute('data-dirty');
          sync();
          toast(`${res.message} Pode cadastrar o próximo.`);
          $('[name="tag"]', d).focus();
          $('[name="tag"]', d).select();
          btn.disabled = false;
          return;
        }
        reloadWith(res.message, edit ? null : `/pecuaria/animais/${res.id}`);
      } catch (err) {
        $('[data-pk-err]', d).textContent = err.message;
        btn.disabled = false;
      }
    });
  }

  function openLot(l) {
    const edit = !!(l && l.id);
    l = l || {};
    const d = drawer({
      title: edit ? `Editar lote ${l.name}` : 'Novo lote', icon: 'layers', size: 's', sub: 'Lote é o grupo que anda junto de pasto em pasto.',
      body: `<div class="pk-field"><label class="pk-lab" for="pk-lt-n">Nome</label><input id="pk-lt-n" class="pk-in" name="name" value="${esc(l.name)}" placeholder="Ex.: Recria 1"></div>
        <div class="pk-field"><label class="pk-lab" for="pk-lt-d">Descrição (opcional)</label><input id="pk-lt-d" class="pk-in" name="description" value="${esc(l.description)}" placeholder="Ex.: garrotes de 12 a 18 meses"></div>
        ${edit ? '' : `<div class="pk-field"><label class="pk-lab" for="pk-lt-p">Pasto</label><select id="pk-lt-p" class="pk-in" name="pasture_id">${options(S.pastures || [], '', 'Sem pasto por enquanto')}</select></div>`}
        <p class="pk-err" data-pk-err role="alert"></p>`,
      foot: '<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-save>Salvar lote</button>',
    });
    $('[data-pk-save]', d).addEventListener('click', async (e) => {
      const btn = e.currentTarget;
      btn.disabled = true;
      const val = (n) => ($(`[name="${n}"]`, d) || {}).value || '';
      try {
        const res = await api('/pecuaria/lotes', { id: l.id || null, name: val('name'), description: val('description'), pasture_id: val('pasture_id') || l.pasture_id || null });
        reloadWith(res.message, '/pecuaria/animais?aba=lotes');
      } catch (err) { $('[data-pk-err]', d).textContent = err.message; btn.disabled = false; }
    });
  }

  // ------------------------------------------------------------ Animais e lotes
  function initMoveFilter() {
    const list = $('[data-pk-mvlist]');
    const chips = $$('[data-pk-mvf]');
    if (!list || !chips.length) return;
    chips.forEach((c) => c.addEventListener('click', () => {
      const g = c.dataset.pkMvf;
      chips.forEach((x) => { const on = x === c; x.classList.toggle('is-on', on); x.setAttribute('aria-pressed', String(on)); });
      $$('.pk-sd-mv', list).forEach((r) => { r.hidden = g !== 'todos' && r.dataset.group !== g; });
      $$('[data-pk-day]', list).forEach((h) => {
        let n = h.nextElementSibling;
        let any = false;
        while (n && n.classList.contains('pk-sd-mv')) { if (!n.hidden) any = true; n = n.nextElementSibling; }
        h.hidden = !any;
      });
      $('[data-pk-mvnone]', list).hidden = $$('.pk-sd-mv', list).some((r) => !r.hidden);
    }));
  }

  function initAnimals() {
    initMoveFilter();
    const params = new URLSearchParams(location.search);
    const st = { tab: ({ lotes: 'L', movimentos: 'M' })[params.get('aba')] || 'A', cat: params.get('categoria') || '', lot: params.get('lote') || '', pasture: params.get('pasto') || '', q: '', page: 1, sel: new Set() };
    const PER = 50;
    const tabs = $$('[data-pk-tab]');
    const panes = $$('[data-pk-pane]');
    const showTab = (t) => {
      st.tab = t;
      tabs.forEach((b) => { const on = b.dataset.pkTab === t; b.classList.toggle('is-on', on); b.setAttribute('aria-selected', String(on)); });
      panes.forEach((p) => { p.hidden = p.dataset.pkPane !== t; });
    };
    tabs.forEach((b) => b.addEventListener('click', () => showTab(b.dataset.pkTab)));
    showTab(st.tab);

    const chips = $('[data-pk-chips]');
    const lotF = $('[data-pk-flot]');
    const pzF = $('[data-pk-fpasture]');
    const qF = $('[data-pk-q]');
    const tbody = $('[data-pk-rows]');
    const foot = $('[data-pk-foot]');
    const selbar = $('[data-pk-selbar]');
    if (lotF) lotF.innerHTML = options(S.lots || [], st.lot, 'Todos os lotes');
    if (pzF) pzF.innerHTML = options(S.pastures || [], st.pasture, 'Todos os pastos');
    const filtered = () => (S.animals || []).filter((a) => (!st.cat || a.cat === st.cat) && (!st.lot || String(a.lot_id) === st.lot)
      && (!st.pasture || String(a.pasture_id) === st.pasture) && (!st.q || (a.tag + ' ' + a.sisbov).toLowerCase().includes(st.q)));
    const draw = () => {
      if (!tbody) return;
      const total = (S.animals || []).length;
      chips.innerHTML = `<button type="button" class="pk-chip${st.cat ? '' : ' is-on'}" data-cat="" aria-pressed="${!st.cat}">Todos <small>${fmtInt(total)}</small></button>`
        + (S.categories || []).filter((c) => c.count).map((c) => `<button type="button" class="pk-chip${st.cat === c.key ? ' is-on' : ''}" data-cat="${c.key}" aria-pressed="${st.cat === c.key}">${esc(c.label)} <small>${fmtInt(c.count)}</small></button>`).join('');
      const list = filtered();
      const pages = Math.max(1, Math.ceil(list.length / PER));
      st.page = Math.min(st.page, pages);
      const slice = list.slice((st.page - 1) * PER, st.page * PER);
      tbody.innerHTML = slice.length ? slice.map((a) => `<tr class="${st.sel.has(a.id) ? 'is-sel' : ''}">
          <td><span class="dt-chk"><input type="checkbox" class="dt-check" data-sel="${a.id}"${st.sel.has(a.id) ? ' checked' : ''} aria-label="Selecionar ${esc(a.tag_text)}"></span></td>
          <td><a class="pk-tag${a.tag ? '' : ' is-none'}" href="/pecuaria/animais/${a.id}">${esc(a.tag_text)}</a></td>
          <td>${esc(a.cat_label)}</td><td class="pk-hide-sm">${esc(a.breed)}</td><td class="pk-hide-sm">${esc(a.age)}</td><td>${esc(a.lot)}</td><td class="pk-hide-sm">${esc(a.pasture)}</td>
          <td style="text-align:right"><a href="/pecuaria/animais/${a.id}" aria-label="Abrir a ficha de ${esc(a.tag_text)}" style="color:#7A857E;display:inline-flex">${ic('chev')}</a></td></tr>`).join('')
        : `<tr><td colspan="8" style="text-align:center;padding:28px;color:#5B6660">Nenhum animal com esses filtros.</td></tr>`;
      foot.innerHTML = `<span>${list.length === total ? `${fmtInt(total)} animais` : `${fmtInt(list.length)} de ${fmtInt(total)} animais`}</span>`
        + (pages > 1 ? `<span class="pk-pager"><button type="button" class="sf-btn sf-btn-secondary sf-btn-sm" data-pg="-1"${st.page === 1 ? ' disabled' : ''}>Anterior</button><span style="align-self:center">Página ${st.page} de ${pages}</span><button type="button" class="sf-btn sf-btn-secondary sf-btn-sm" data-pg="1"${st.page === pages ? ' disabled' : ''}>Próxima</button></span>` : '');
      const n = st.sel.size;
      selbar.hidden = !n;
      $('[data-pk-seltxt]', selbar).textContent = `${n} ${n === 1 ? 'animal selecionado' : 'animais selecionados'}`;
      const all = $('[data-pk-all]');
      if (all) all.checked = slice.length > 0 && slice.every((a) => st.sel.has(a.id));
    };
    if (chips) chips.addEventListener('click', (e) => { const b = e.target.closest('[data-cat]'); if (!b) return; st.cat = b.dataset.cat; st.page = 1; draw(); });
    if (lotF) lotF.addEventListener('change', () => { st.lot = lotF.value; st.page = 1; draw(); });
    if (pzF) pzF.addEventListener('change', () => { st.pasture = pzF.value; st.page = 1; draw(); });
    if (qF) qF.addEventListener('input', () => { st.q = qF.value.trim().toLowerCase(); st.page = 1; draw(); });
    if (tbody) tbody.addEventListener('change', (e) => {
      const c = e.target.closest('[data-sel]');
      if (!c) return;
      const id = Number(c.dataset.sel);
      if (c.checked) st.sel.add(id); else st.sel.delete(id);
      draw();
    });
    const all = $('[data-pk-all]');
    if (all) all.addEventListener('change', () => {
      const list = filtered().slice((st.page - 1) * PER, st.page * PER);
      list.forEach((a) => (all.checked ? st.sel.add(a.id) : st.sel.delete(a.id)));
      draw();
    });
    if (foot) foot.addEventListener('click', (e) => { const b = e.target.closest('[data-pg]'); if (!b) return; st.page += Number(b.dataset.pg); draw(); window.scrollTo({ top: tbody.closest('section').offsetTop - 20, behavior: reduce ? 'auto' : 'smooth' }); });
    if (selbar) selbar.addEventListener('click', (e) => {
      const b = e.target.closest('[data-selact]');
      if (!b) return;
      if (b.dataset.selact === 'limpar') { st.sel.clear(); draw(); return; }
      const ids = Array.from(st.sel);
      openMovement({ kind: b.dataset.selact, animal_ids: ids, lockKind: true, who: `${ids.length} ${ids.length === 1 ? 'animal selecionado' : 'animais selecionados'}` });
    });
    draw();

    $$('[data-pk-new-animal]').forEach((b) => b.addEventListener('click', () => openAnimal()));
    $$('[data-pk-register]').forEach((b) => b.addEventListener('click', () => openMovement({ kind: b.dataset.pkRegister || undefined })));
    $$('[data-pk-new-lot]').forEach((b) => b.addEventListener('click', () => openLot()));
    document.addEventListener('click', (e) => {
      const b = e.target.closest('[data-lot-act]');
      if (!b) return;
      const l = (S.lots || []).find((x) => String(x.id) === b.dataset.lot);
      if (!l) return;
      if (b.dataset.lotAct === 'mover') openMovement({ kind: 'troca_pasto', lot_id: l.id, lockKind: true, after: '/pecuaria/animais?aba=lotes' });
      if (b.dataset.lotAct === 'editar') openLot(l);
      if (b.dataset.lotAct === 'ver') { st.lot = String(l.id); if (lotF) lotF.value = st.lot; st.cat = ''; st.page = 1; showTab('A'); draw(); }
    });
    if (params.get('registrar') === 'nascimento' && params.get('mae')) {
      openMovement({ kind: 'nascimento', mother_id: Number(params.get('mae')), father: params.get('pai') || '', lockKind: true,
        after: params.get('volta') === 'partos' ? '/pecuaria/partos' : undefined });
    } else if (params.get('registrar')) openMovement({ kind: params.get('registrar') === '1' ? undefined : params.get('registrar') });
    if (params.get('novo')) openAnimal();
  }

  // ------------------------------------------------------------ Ficha do animal
  function initAnimal() {
    const a = S.animal;
    const tabs = $$('[data-pk-tab]');
    tabs.forEach((b) => b.addEventListener('click', () => {
      tabs.forEach((x) => { const on = x === b; x.classList.toggle('is-on', on); x.setAttribute('aria-selected', String(on)); });
      $$('[data-pk-pane]').forEach((p) => { p.hidden = p.dataset.pkPane !== b.dataset.pkTab; });
    }));
    const who = `${a.tag_text} · ${a.cat_label}`;
    $$('[data-pk-act]').forEach((b) => b.addEventListener('click', () => {
      const act = b.dataset.pkAct;
      if (act === 'editar') openAnimal(a);
      else if (act === 'parto') openMovement({ kind: 'nascimento', mother_id: a.id, lockKind: true });
      else openMovement({ kind: act, animal_ids: [a.id], lockKind: true, who });
    }));
  }

  // ------------------------------------------------------------ Pastos e piquetes
  function initPastures() {
    const P = S.pastures || [];
    const params = new URLSearchParams(location.search);
    let sel = Number(params.get('pasto')) || (P[0] && P[0].id) || null;
    const side = $('[data-pk-side]');
    const rows = $('[data-pk-prows]');
    const TONE = { ok: '#1F7A3A', warn: '#D18A00', info: '#1F5FA8' };
    let map = null;
    const layers = {};

    const drawSide = () => {
      const p = P.find((x) => x.id === sel);
      if (!side) return;
      if (!p) { side.innerHTML = '<p class="pk-muted" style="margin:0">Escolha um pasto no mapa ou na lista.</p>'; return; }
      const lots = (S.lots || []).filter((l) => l.pasture_id === p.id);
      side.innerHTML = `<div class="pk-fade" style="display:flex;flex-direction:column;gap:14px">
        <div style="display:flex;align-items:flex-start;gap:10px"><div style="flex:1;min-width:0"><h2 class="pk-h2" style="font-size:18px">${esc(p.name)}</h2><span class="pk-muted">${esc(p.grass)} · ${esc(p.area_text)}</span></div><span class="pk-pill t-${p.tone}">${esc(p.status)}</span></div>
        <div><div style="display:flex;justify-content:space-between;gap:8px" class="pk-muted"><span>Lotação agora</span><b style="color:inherit">${esc(p.rate_text)} de ${esc(p.capacity_text)}</b></div>
        <div class="pk-bar" style="margin-top:6px"><i class="${p.over ? 'is-warn' : 'is-ok'}" style="width:${Math.round((p.fill || 0) * 100)}%"></i></div></div>
        <dl><dt>Gado no pasto</dt><dd>${esc(p.heads ? (p.lots === 'Animais avulsos' ? `${p.heads} cabeças sem lote` : p.lots) : 'Sem gado')}</dd>
        <dt>${p.heads ? 'Entrou em' : 'Saiu em'}</dt><dd>${esc(p.heads ? `${p.since}${p.when ? ' · ' + p.when : ''}` : `${p.rest_from}${p.when ? ' · ' + p.when : ''}`)}</dd>
        <dt>Água</dt><dd>${esc(p.water)}</dd>${p.notes ? `<dt>Observação</dt><dd>${esc(p.notes)}</dd>` : ''}</dl>
        ${p.over ? `<div class="pk-note t-warn">${ic('alert')}<span>Acima da capacidade: pense em tirar parte do gado ou encurtar a ocupação.</span></div>` : ''}
        <div class="pk-side-acts">
          <button type="button" class="sf-btn sf-btn-secondary sf-btn-sm" data-side="mover">${ic('move')}${lots.length ? 'Mover lote' : 'Trazer gado'}</button>
          <a class="sf-btn sf-btn-secondary sf-btn-sm" href="/pecuaria/animais?pasto=${p.id}">Ver animais</a>
          <button type="button" class="sf-btn sf-btn-secondary sf-btn-sm" data-side="editar">${ic('pen')}Editar</button>
          <button type="button" class="sf-btn sf-btn-secondary sf-btn-sm" data-side="arquivar">Tirar da lista</button>
        </div></div>`;
    };
    const drawRows = () => {
      if (!rows) return;
      rows.innerHTML = P.map((p) => `<tr class="is-click${p.id === sel ? ' is-sel' : ''}" data-pid="${p.id}" tabindex="0">
        <td><b>${esc(p.name)}</b></td><td class="pk-hide-sm">${esc(p.grass)}</td><td class="pk-num">${esc(p.area_text)}</td>
        <td><span class="pk-pill t-${p.tone}">${esc(p.status)}</span></td><td class="pk-hide-sm">${esc(p.heads ? p.lots : (p.when || '—'))}</td><td class="pk-num">${esc(p.rate_text)}</td></tr>`).join('');
    };
    const pick = (id, pan) => {
      sel = id;
      drawRows();
      drawSide();
      Object.entries(layers).forEach(([pid, layer]) => layer.setStyle({ weight: Number(pid) === sel ? 4 : 1.5, color: Number(pid) === sel ? '#fff' : 'rgba(255,255,255,.7)', fillOpacity: Number(pid) === sel ? 0.7 : 0.5 }));
      if (pan && map && layers[id]) map.fitBounds(layers[id].getBounds(), { maxZoom: 16, padding: [30, 30] });
    };
    if (rows) {
      rows.addEventListener('click', (e) => { const tr = e.target.closest('[data-pid]'); if (tr) pick(Number(tr.dataset.pid), true); });
      rows.addEventListener('keydown', (e) => { if (e.key === 'Enter') { const tr = e.target.closest('[data-pid]'); if (tr) pick(Number(tr.dataset.pid), true); } });
    }
    if (side) side.addEventListener('click', async (e) => {
      const b = e.target.closest('[data-side]');
      if (!b) return;
      const p = P.find((x) => x.id === sel);
      if (!p) return;
      if (b.dataset.side === 'editar') openPasture(p);
      if (b.dataset.side === 'mover') {
        const lots = (S.lots || []).filter((l) => l.pasture_id === p.id);
        openMovement({ kind: 'troca_pasto', lot_id: lots.length === 1 ? lots[0].id : undefined, to_pasture_id: lots.length ? undefined : p.id, lockKind: true, after: `/pecuaria/pastos?pasto=${p.id}` });
      }
      if (b.dataset.side === 'arquivar') {
        const yes = window.sfConfirm ? await window.sfConfirm({ title: `Tirar ${p.name} da lista?`, text: 'O histórico continua guardado. O pasto precisa estar sem gado.', ok: 'Tirar da lista' }) : window.confirm(`Tirar ${p.name} da lista?`);
        if (!yes) return;
        try { const res = await api('/pecuaria/pastos/arquivar', { id: p.id }); reloadWith(res.message, '/pecuaria/pastos'); } catch (err) { toast(err.message); }
      }
    });
    drawRows();
    drawSide();

    const el = $('[data-pk-map]');
    if (el && window.L) {
      map = L.map(el, { scrollWheelZoom: false, zoomControl: true });
      L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}', { attribution: 'Imagens &copy; Esri', maxZoom: 19 }).addTo(map);
      const bounds = [];
      const add = (geom, style) => { try { const l = L.geoJSON(geom, { style }).addTo(map); bounds.push(l.getBounds()); return l; } catch (e) { return null; } };
      if (S.farm && S.farm.boundary) add(S.farm.boundary, { color: '#fff', weight: 2, dashArray: '6 6', fill: false });
      (S.plots || []).forEach((g) => add(g, { color: '#9BCB6B', weight: 1, fillColor: '#9BCB6B', fillOpacity: 0.18 }));
      P.forEach((p) => {
        if (!p.geometry) return;
        const layer = add(p.geometry, { color: 'rgba(255,255,255,.7)', weight: 1.5, fillColor: TONE[p.tone] || '#1F5FA8', fillOpacity: 0.5 });
        if (!layer) return;
        layer.on('click', () => pick(p.id, false));
        layer.bindTooltip(p.name, { permanent: true, direction: 'center', className: 'pk-maplabel' });
        layers[p.id] = layer;
      });
      const valid = bounds.filter((b) => b && b.isValid && b.isValid());
      if (valid.length) { let all = valid[0]; valid.slice(1).forEach((b) => { all = all.extend(b); }); map.fitBounds(all, { padding: [20, 20] }); }
      else map.setView([-15.8, -47.9], 4);
      const empty = $('[data-pk-mapempty]');
      if (empty) empty.hidden = Object.keys(layers).length > 0;
      pick(sel, false);
      setTimeout(() => map.invalidateSize(), 200);
    }

    $$('[data-pk-new-pasture]').forEach((b) => b.addEventListener('click', () => openPasture()));
    $$('[data-pk-move]').forEach((b) => b.addEventListener('click', () => openMovement({ kind: 'troca_pasto', lockKind: true, after: '/pecuaria/pastos' })));
    if (params.get('novo')) openPasture();
  }

  const CAPACITY = { 'Braquiária (Marandu)': '2,2', 'Braquiária (Decumbens)': '1,8', 'Braquiária (Piatã)': '2,2', 'Mombaça': '3,0', 'Tanzânia': '2,8', 'Tifton': '3,0', 'Coast-cross': '2,8', 'Capim nativo': '0,8' };
  function openPasture(p) {
    const edit = !!(p && p.id);
    p = p || {};
    const num = (v, dig) => (v ? Number(v).toLocaleString('pt-BR', { minimumFractionDigits: dig, maximumFractionDigits: dig }) : '');
    const d = drawer({
      title: edit ? `Editar ${p.name}` : 'Novo pasto', sub: 'Desenhe no mapa: a área é calculada sozinha.',
      icon: 'map', size: 'xl', bodyClass: 'pk-db-flush',
      body: `<div class="pk-mmap"><div class="pk-drawmapwrap"><div class="pk-drawmap" id="pk-draw-map" aria-label="Mapa para desenhar o pasto"></div>
        <div class="pk-drawbar pk-drawfloat"><span data-pk-drawinfo>Toque no mapa para marcar os cantos do pasto.</span>
          <button type="button" class="sf-btn sf-btn-secondary sf-btn-sm" data-draw-undo style="margin-left:auto">Desfazer</button><button type="button" class="sf-btn sf-btn-secondary sf-btn-sm" data-draw-clear>Limpar</button></div></div>
        <div class="pk-mform">
        <input type="hidden" data-pk-geo value="${esc(p.geometry ? JSON.stringify(p.geometry) : '')}">
        <div class="pk-field"><label class="pk-lab" for="pk-pz-n">Nome</label><input id="pk-pz-n" class="pk-in" name="name" value="${esc(p.name)}" placeholder="Ex.: Piquete 8"></div>
        <div class="pk-g2">
          <div class="pk-field"><label class="pk-lab" for="pk-pz-c">Capim</label><select id="pk-pz-c" class="pk-in" name="grass"><option value="">Escolha</option>${(S.grasses || []).map((g) => `<option${g === p.grass ? ' selected' : ''}>${esc(g)}</option>`).join('')}</select></div>
          <div class="pk-field"><label class="pk-lab" for="pk-pz-a">Área (ha)</label><input id="pk-pz-a" class="pk-in" name="area_ha" inputmode="numeric" data-mask="dec2" value="${num(p.area, 2)}"><span class="pk-help" data-pk-areahelp>Calculada pelo desenho, se houver</span></div>
        </div>
        <div class="pk-g2">
          <div class="pk-field"><label class="pk-lab" for="pk-pz-u">Capacidade (UA/ha)</label><input id="pk-pz-u" class="pk-in" name="capacity_ua_ha" inputmode="numeric" data-mask="dec1" value="${num(p.capacity, 1)}"><span class="pk-help" data-pk-caphelp>Quantas unidades animais o pasto aguenta por hectare</span></div>
          <div class="pk-field"><label class="pk-lab" for="pk-pz-w">Água</label><select id="pk-pz-w" class="pk-in" name="water"><option value="">Escolha</option>${(S.waters || []).map((w) => `<option${w === p.water ? ' selected' : ''}>${esc(w)}</option>`).join('')}</select></div>
        </div>
        <div class="pk-field"><label class="pk-lab" for="pk-pz-o">Observação ${optTag}</label><textarea id="pk-pz-o" class="pk-in" name="notes" rows="2">${esc(p.notes)}</textarea></div>
        <p class="pk-err" data-pk-err role="alert"></p></div></div>`,
      left: 'A área vem do desenho; dá para ajustar à mão.',
      foot: `<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-save>${ic('check', 16)} Salvar pasto</button>`,
      onClose: () => { if (editor && editor.destroy) editor.destroy(); },
    });
    let editor = null;
    const geo = $('[data-pk-geo]', d);
    const area = $('[name="area_ha"]', d);
    let areaTouched = edit;
    area.addEventListener('input', () => { areaTouched = true; });
    const grass = $('[name="grass"]', d);
    const cap = $('[name="capacity_ua_ha"]', d);
    grass.addEventListener('change', () => {
      const s = CAPACITY[grass.value];
      $('[data-pk-caphelp]', d).textContent = s ? `Sugestão para ${grass.value}: ${s} UA/ha nas águas` : 'Quantas unidades animais o pasto aguenta por hectare';
      if (s && !cap.value) cap.value = s;
    });
    if (typeof window.initFarmBoundaryEditor === 'function') {
      let initial = null;
      try { initial = geo.value ? JSON.parse(geo.value) : null; } catch (e) { initial = null; }
      const ctxGeoms = (S.plots || []).concat((S.pastures || []).filter((x) => x.id !== p.id && x.geometry).map((x) => x.geometry));
      window.initFarmBoundaryEditor({
        containerId: 'pk-draw-map', hiddenInput: geo, initialGeometry: initial, referenceBoundaryGeometry: S.farm ? S.farm.boundary : null,
        contextPlotGeometries: ctxGeoms, clipToReference: !!(S.farm && S.farm.boundary), satellite: true,
        undoButton: $('[data-draw-undo]', d), clearButton: $('[data-draw-clear]', d),
        onStats: (st) => {
          const info = $('[data-pk-drawinfo]', d);
          if (!info) return;
          if (st.vertices >= 3) {
            info.textContent = `Desenho com ${st.vertices} cantos · ${Number(st.area).toLocaleString('pt-BR', { maximumFractionDigits: 2 })} ha`;
            if (!areaTouched || !area.value) { area.value = Number(st.area).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 }); areaTouched = false; }
          } else info.textContent = 'Toque no mapa para marcar os cantos do pasto.';
        },
      }).then((ed) => { editor = ed; setTimeout(() => ed && ed.invalidate && ed.invalidate(), 300); }).catch(() => {
        $('#pk-draw-map', d).innerHTML = '<p class="pk-muted" style="padding:16px">O mapa não abriu agora. Informe a área à mão; dá para desenhar depois.</p>';
      });
    }
    $('[data-pk-save]', d).addEventListener('click', async (e) => {
      const btn = e.currentTarget;
      if (editor && editor.syncToHidden) editor.syncToHidden();
      const val = (n) => ($(`[name="${n}"]`, d) || {}).value || '';
      btn.disabled = true;
      try {
        const res = await api('/pecuaria/pastos', { id: p.id || null, name: val('name'), grass: val('grass'), area_ha: val('area_ha'), capacity_ua_ha: val('capacity_ua_ha'), water: val('water'), notes: val('notes'), boundary_geojson: geo.value || null });
        reloadWith(res.message, `/pecuaria/pastos?pasto=${res.id}`);
      } catch (err) { $('[data-pk-err]', d).textContent = err.message; btn.disabled = false; }
    });
  }

  // ------------------------------------------------------------ Entrada por planilha
  function initImport() {
    let data = null;
    let step = 1;
    const box = $('[data-pk-step-box]');
    const steps = $$('[data-pk-step]');
    const setStep = (n) => {
      step = n;
      steps.forEach((s) => {
        const k = Number(s.dataset.pkStep);
        s.classList.toggle('is-on', k === n);
        s.classList.toggle('is-done', k < n);
        $('i', s).innerHTML = k < n ? ic('check', 14) : String(k);
        if (k === n) s.setAttribute('aria-current', 'step'); else s.removeAttribute('aria-current');
      });
      $$('[data-pk-stage]').forEach((x) => { x.hidden = Number(x.dataset.pkStage) !== n; });
    };
    const drop = $('[data-pk-drop]');
    const file = $('[data-pk-file]');
    const err1 = $('[data-pk-err1]');
    const send = async (f) => {
      if (!f) return;
      err1.textContent = '';
      const fd = new FormData();
      fd.append('arquivo', f);
      drop.classList.add('is-over');
      $('[data-pk-droptxt]').textContent = `Lendo ${f.name}…`;
      try {
        const res = await fetch('/pecuaria/entrada/ler', { method: 'POST', body: fd, credentials: 'same-origin', headers: { 'X-CSRF-Token': CSRF } });
        const j = await res.json().catch(() => ({}));
        if (!res.ok || !j.ok) throw new Error(j.error || 'Não foi possível ler a planilha.');
        data = j;
        drawRows();
        setStep(2);
      } catch (e) {
        err1.textContent = e.message;
      } finally {
        drop.classList.remove('is-over');
        $('[data-pk-droptxt]').textContent = 'Arraste a planilha aqui';
        file.value = '';
      }
    };
    file.addEventListener('change', () => send(file.files[0]));
    ['dragenter', 'dragover'].forEach((ev) => drop.addEventListener(ev, (e) => { e.preventDefault(); drop.classList.add('is-over'); }));
    ['dragleave', 'drop'].forEach((ev) => drop.addEventListener(ev, (e) => { e.preventDefault(); drop.classList.remove('is-over'); }));
    drop.addEventListener('drop', (e) => send(e.dataTransfer.files[0]));

    const tbody = $('[data-pk-irows]');
    const issuesOf = (r) => {
      const left = [];
      if (r.skip) return left;
      if (r.sex !== 'F' && r.sex !== 'M') left.push('sex');
      if (!r.birth && !r.category) left.push('category');
      if (r.pasture_name && !r.pasture_id && !r.pasture_none) left.push('pasture');
      return left;
    };
    const fixHTML = (r, i) => {
      const parts = [];
      const codes = r.issues.map((x) => x.code);
      if (codes.includes('tag_exists')) {
        const ex = r.issues.find((x) => x.code === 'tag_exists');
        parts.push(`<span class="pk-pill t-warn">Brinco já existe</span><a class="pk-link" href="/pecuaria/animais/${ex.animal_id}" target="_blank" rel="noopener">ver ficha</a>`);
      }
      if (codes.includes('tag_twice')) parts.push(`<span class="pk-pill t-warn">${esc(r.issues.find((x) => x.code === 'tag_twice').text)}</span>`);
      if (codes.includes('empty')) parts.push('<span class="pk-pill t-warn">Sem brinco e sem lote</span>');
      if (codes.includes('sex') || (r.sex !== 'F' && r.sex !== 'M')) parts.push(`<span class="pk-pill t-warn">Sexo vazio</span><span class="pk-fix"><button type="button" class="pk-mini${r.sex === 'F' ? ' is-on' : ''}" data-fix="sex" data-v="F" data-i="${i}">F</button><button type="button" class="pk-mini${r.sex === 'M' ? ' is-on' : ''}" data-fix="sex" data-v="M" data-i="${i}">M</button></span>`);
      if (codes.includes('birth') || codes.includes('category')) parts.push(`<span class="pk-pill t-warn">${esc((r.issues.find((x) => x.code === 'birth') || {}).text || 'Sem nascimento')}</span><span class="pk-fix"><select data-fix="category" data-i="${i}" aria-label="Categoria da linha ${r.line}"><option value="">Categoria</option>${['vaca', 'novilha', 'bezerro', 'garrote', 'boi', 'touro'].map((k) => `<option value="${k}"${r.category === k ? ' selected' : ''}>${k}</option>`).join('')}</select></span>`);
      if (codes.includes('pasture')) parts.push(`<span class="pk-pill t-warn">Pasto não encontrado</span><span class="pk-fix"><select data-fix="pasture" data-i="${i}" aria-label="Pasto da linha ${r.line}"><option value="">Escolha</option><option value="none"${r.pasture_none ? ' selected' : ''}>Deixar sem pasto</option>${(data.pastures || []).map((p) => `<option value="${p.id}"${Number(r.pasture_id) === p.id ? ' selected' : ''}>${esc(p.name)}</option>`).join('')}</select></span>`);
      const canToggle = r.issues.length;
      if (canToggle) parts.push(`<button type="button" class="pk-mini${r.skip ? ' is-on' : ''}" data-fix="skip" data-i="${i}">${r.skip ? 'Pulada' : 'Pular linha'}</button>`);
      return parts.length ? `<span class="pk-fix">${parts.join('')}</span>` : '<span class="pk-pill t-ok">Pronta</span>';
    };
    const drawRows = () => {
      data.rows.forEach((r) => {
        if (r.pasture_suggestion && !r.pasture_id && !r.touched) r.pasture_id = r.pasture_suggestion;
      });
      const ordered = data.rows.map((r, i) => [r, i]).sort((x, y) => (y[0].issues.length > 0) - (x[0].issues.length > 0) || x[0].line - y[0].line);
      const shown = ordered.slice(0, 300);
      tbody.innerHTML = shown.map(([r, i]) => {
        const pend = issuesOf(r).length > 0;
        const pz = r.pasture_id ? ((data.pastures || []).find((p) => p.id === Number(r.pasture_id)) || {}).name : (r.pasture_none ? 'Sem pasto' : r.pasture_name);
        return `<tr class="${r.skip ? 'is-skip' : (pend || r.issues.length ? 'is-issue' : '')}"><td>${r.line}</td><td><b>${esc(r.tag || '—')}</b></td><td>${esc(r.sex || '?')}</td>
          <td class="pk-hide-sm">${esc(r.birth ? brDate(r.birth) + (r.approx ? ' (aprox.)' : '') : (r.birth_text || '—'))}</td><td>${esc(r.lot_name || '—')}${r.new_lot ? ' <span class="pk-pill t-brown">novo</span>' : ''}</td>
          <td class="pk-hide-sm">${esc(pz || '—')}</td><td>${fixHTML(r, i)}</td></tr>`;
      }).join('') + (ordered.length > shown.length ? `<tr><td colspan="7" class="pk-muted" style="text-align:center">E mais ${fmtInt(ordered.length - shown.length)} linhas prontas.</td></tr>` : '');
      const pending = data.rows.filter((r) => issuesOf(r).length).length;
      const skipped = data.rows.filter((r) => r.skip).length;
      const ready = data.rows.length - pending - skipped;
      $('[data-pk-fname]').textContent = data.filename;
      $('[data-pk-fsum]').textContent = `${fmtInt(data.total)} linhas lidas · ${fmtInt(ready)} prontas${pending ? ` · ${fmtInt(pending)} para resolver` : ''}${skipped ? ` · ${fmtInt(skipped)} ${skipped === 1 ? 'pulada' : 'puladas'}` : ''}`;
      $('[data-pk-missing]').textContent = data.missing_columns.length ? `Colunas que não vieram: ${data.missing_columns.join(', ')}.` : '';
      $('[data-pk-next]').disabled = pending > 0 || ready === 0;
      $('[data-pk-nexthelp]').textContent = pending ? `Resolva ${pending === 1 ? 'a linha marcada' : `as ${pending} linhas marcadas`} (ou pule) para seguir.` : (ready ? '' : 'Nenhuma linha vai entrar.');
    };
    tbody.addEventListener('click', (e) => {
      const b = e.target.closest('button[data-fix]');
      if (!b) return;
      const r = data.rows[Number(b.dataset.i)];
      if (b.dataset.fix === 'sex') r.sex = b.dataset.v;
      if (b.dataset.fix === 'skip') r.skip = !r.skip;
      drawRows();
    });
    tbody.addEventListener('change', (e) => {
      const s = e.target.closest('select[data-fix]');
      if (!s) return;
      const r = data.rows[Number(s.dataset.i)];
      if (s.dataset.fix === 'category') { r.category = s.value; if (!r.sex && ['vaca', 'novilha'].includes(s.value)) r.sex = 'F'; if (!r.sex && ['garrote', 'boi', 'touro'].includes(s.value)) r.sex = 'M'; }
      if (s.dataset.fix === 'pasture') { r.touched = true; r.pasture_none = s.value === 'none'; r.pasture_id = s.value && s.value !== 'none' ? Number(s.value) : null; }
      drawRows();
    });
    $$('[data-pk-goto]').forEach((b) => b.addEventListener('click', () => setStep(Number(b.dataset.pkGoto))));

    const stage3 = $('[data-pk-stage="3"]');
    const payload = (confirm) => ({ rows: data.rows, filename: data.filename, origin: segVal(stage3, 'origin') || 'existente', date: ($('[name="entry_date"]', stage3) || {}).value || today, confirm });
    const preview = async () => {
      const err = $('[data-pk-err3]');
      err.textContent = '';
      $('[data-pk-confirm]').disabled = true;
      try {
        const res = await api('/pecuaria/entrada/confirmar', payload(false));
        $('[data-pk-impact3]').innerHTML = impactHTML(res);
        $('[data-pk-count3]').textContent = `${fmtInt(res.count)} ${res.count === 1 ? 'animal' : 'animais'} vão entrar${res.skipped ? ` (${res.skipped} ${res.skipped === 1 ? 'linha pulada' : 'linhas puladas'})` : ''}.`;
        $('[data-pk-confirm]').disabled = false;
      } catch (e) { err.textContent = e.message; }
    };
    wireSegs(stage3);
    stage3.addEventListener('change', preview);
    $('[data-pk-next]').addEventListener('click', () => { setStep(3); preview(); });
    $('[data-pk-confirm]').addEventListener('click', async (e) => {
      const btn = e.currentTarget;
      btn.disabled = true;
      btn.textContent = 'Gravando…';
      try {
        const res = await api('/pecuaria/entrada/confirmar', payload(true));
        $('[data-pk-donetxt]').textContent = res.message;
        setStep(4);
      } catch (err) { $('[data-pk-err3]').textContent = err.message; btn.disabled = false; }
      btn.textContent = 'Confirmar entrada';
    });
    $('[data-pk-again]').addEventListener('click', () => { data = null; setStep(1); });
    setStep(1);
  }

  if (KIND === 'animais') initAnimals();
  if (KIND === 'animal') initAnimal();
  if (KIND === 'pastos') initPastures();
  if (KIND === 'entrada') initImport();
  window.pkOpenMovement = openMovement;
  // Usado pelas telas da etapa 2 (pecuaria-curral.js): mesma gaveta, prévia e avisos.
  window.PK = { S, CSRF, today, reduce, esc, $, $$, ic, ICON, fmtInt, brDate, api, toast, reloadWith, drawer, closeDrawer, impactHTML,
    livePreview, options, seg, wireSegs, segVal, animalCombo, openMovement };
})();
