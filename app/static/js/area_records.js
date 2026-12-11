/* Análise de área · Imóveis, clientes e laudos salvos */
(() => {
  const root = document.querySelector('[data-ar]');
  if (!root) return;
  const $ = (s, el = root) => el.querySelector(s);
  const $$ = (s, el = root) => Array.from(el.querySelectorAll(s));
  const VIEW = root.dataset.view;
  const csrf = root.dataset.csrf;
  const reduce = matchMedia('(prefers-reduced-motion: reduce)').matches;
  let data = JSON.parse(document.getElementById('ar-data').textContent || '{}');
  data.reports = data.reports || [];
  const params = new URLSearchParams(location.search);
  const ui = { tab: params.get('aba') === 'clientes' ? 'clientes' : 'imoveis', q: '', client: params.get('cliente') || '', prop: params.get('imovel') || '' };

  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const norm = (v) => String(v || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase();
  const fmtHa = (n) => `${Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 })} ha`;
  const initials = (name) => String(name || '?').trim().split(/\s+/).filter((w) => w.length > 2 || /^[A-ZÀ-Ú]/.test(w)).slice(0, 2).map((w) => w[0]).join('').toUpperCase() || '?';
  const P = {
    map: 'M9 4 3 6v14l6-2 6 2 6-2V4l-6 2-6-2zM9 4v14M15 6v14',
    dots: 'M12 6h.01M12 12h.01M12 18h.01',
    edit: 'M4 20h4L19 9l-4-4L4 16v4zM13.5 6.5l4 4',
    doc: 'M7 3h7l4 4v14H7zM14 3v4h4M10 12h5M10 16h5',
    trash: 'M4 7h16M10 11v6M14 11v6M6 7l1 13h10l1-13M9 7V4h6v3',
    down: 'M12 4v11M7 10l5 5 5-5M5 20h14',
    eye: 'M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12zM12 15a3 3 0 1 0 0-6 3 3 0 0 0 0 6z',
    home: 'M3 10.5 12 3l9 7.5V21H3zM9 21v-6h6v6',
    user: 'M12 12a4 4 0 1 0 0-8 4 4 0 0 0 0 8zM4 21c0-4 3.6-6 8-6s8 2 8 6',
    up: 'M12 20V9M7 14l5-5 5 5M5 4h14',
    check: 'M5 12.5 10 17l9-10',
    alert: 'M12 9v4M12 17h.01M10.3 3.9 2.4 18a2 2 0 0 0 1.7 3h15.8a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z',
    back: 'M15 18l-6-6 6-6',
  };
  const ic = (k, s = 18, sw = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${sw}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;

  // ------------------------------------------------------------ avisos
  const toastEl = $('[data-ar-toast]');
  let toastT;
  const toast = (msg, warn) => {
    toastEl.textContent = msg;
    toastEl.classList.toggle('is-warn', !!warn);
    toastEl.classList.add('is-on');
    clearTimeout(toastT);
    toastT = setTimeout(() => toastEl.classList.remove('is-on'), warn ? 6000 : 3200);
  };

  const post = async (url, fields) => {
    const body = new FormData();
    body.append('csrf_token', csrf);
    Object.entries(fields || {}).forEach(([k, v]) => { if (v != null) body.append(k, v); });
    let res;
    try { res = await fetch(url, { method: 'POST', body, credentials: 'same-origin' }); } catch { throw new Error('Sem conexão com o servidor. Confira a internet e tente de novo.'); }
    const out = await res.json().catch(() => ({}));
    if (!res.ok || !out.ok) throw new Error(out.message || 'Não consegui salvar agora. Tente de novo em alguns minutos.');
    if (out.data) data = { ...out.data, reports: out.data.reports || [] };
    return out;
  };

  // ------------------------------------------------------------ filtros
  const fClient = $('[data-ar-f-client]');
  const fProp = $('[data-ar-f-prop]');
  const fillFilters = () => {
    const opt = (v, t, sel) => `<option value="${esc(v)}"${sel ? ' selected' : ''}>${esc(t)}</option>`;
    fClient.innerHTML = opt('', 'Todos os clientes') + data.clients.map((c) => opt(c.id, c.name, String(c.id) === ui.client)).join('');
    if (fProp) fProp.innerHTML = opt('', 'Todos os imóveis') + data.properties.map((p) => opt(p.id, p.name, String(p.id) === ui.prop)).join('');
    if (ui.client && !data.clients.some((c) => String(c.id) === ui.client)) ui.client = '';
    if (fProp && ui.prop && !data.properties.some((p) => String(p.id) === ui.prop)) ui.prop = '';
    show(fClient, VIEW === 'laudos' || ui.tab === 'imoveis');
  };
  const show = (el, on) => { if (el) el.hidden = !on; };
  $('[data-ar-q]').addEventListener('input', (e) => { ui.q = norm(e.target.value); renderList(); });
  fClient.addEventListener('change', () => { ui.client = fClient.value; renderList(); });
  if (fProp) fProp.addEventListener('change', () => { ui.prop = fProp.value; renderList(); });
  const match = (...vals) => !ui.q || vals.some((v) => norm(v).includes(ui.q));

  // ------------------------------------------------------------ resumo
  const renderSummary = () => {
    const cell = (b, s) => `<div><b>${esc(b)}</b><span>${esc(s)}</span></div>`;
    const props = data.properties;
    let html;
    if (VIEW === 'imoveis') {
      const ha = props.reduce((t, p) => t + (p.area_ha || 0), 0);
      const without = props.filter((p) => !p.has_geometry).length;
      html = cell(props.length, props.length === 1 ? 'imóvel cadastrado' : 'imóveis cadastrados') + cell(data.clients.length, data.clients.length === 1 ? 'cliente' : 'clientes')
        + cell(fmtHa(ha), 'de área com perímetro') + cell(without, without === 1 ? 'imóvel sem perímetro' : 'imóveis sem perímetro');
    } else {
      const r = data.reports;
      const farms = new Set(r.map((x) => x.property_id || x.property_name)).size;
      const clients = new Set(r.filter((x) => x.client_id || x.client_name).map((x) => x.client_id || x.client_name)).size;
      html = cell(r.length, r.length === 1 ? 'laudo salvo' : 'laudos salvos') + cell(farms, farms === 1 ? 'fazenda' : 'fazendas')
        + cell(clients, clients === 1 ? 'cliente' : 'clientes') + cell(r.length ? r[0].created_at : '—', 'último laudo');
    }
    $('[data-ar-sum]').innerHTML = html;
    $$('[data-ar-count]').forEach((b) => { b.textContent = b.dataset.arCount === 'imoveis' ? props.length : data.clients.length; });
  };

  // ------------------------------------------------------------ listas
  const list = $('[data-ar-list]');
  const empty = (icon, title, text, btn) => `<div class="ar-empty"><span class="ic">${ic(icon, 24)}</span><b>${esc(title)}</b><p>${esc(text)}</p>${btn || ''}</div>`;
  const kebab = (kind, id, label) => `<button type="button" class="ar-ib" data-ar-kebab="${kind}" data-id="${id}" aria-label="Mais ações de ${esc(label)}" aria-haspopup="menu" aria-expanded="false">${ic('dots', 20, 2.6)}</button>`;

  const rowProp = (p) => {
    const per = p.has_geometry ? `<span class="ar-chip is-ok">${ic('check', 13, 2.4)}${esc(p.area_label)}</span>` : '<span class="ar-chip is-warn">Sem perímetro</span>';
    const sub = [p.location, p.car_number ? `CAR ${p.car_number.slice(0, 7)}…${p.car_number.slice(-4)}` : ''].filter(Boolean).join(' · ') || 'Sem município';
    const go = p.has_geometry || p.car_number
      ? `<a class="ar-ib is-go" href="/analise-area?imovel=${p.id}" aria-label="Analisar ${esc(p.name)} no mapa" title="Analisar no mapa">${ic('map', 18)}</a>` : '';
    return `<div class="ar-row" role="listitem"><div class="ar-name"><span class="ar-av">${esc(initials(p.name))}</span><span class="ar-name-tx"><b>${esc(p.name)}</b><small>${esc(sub)}</small></span></div>
      <div class="ar-cell">${p.client_name ? esc(p.client_name) : '<span class="ar-muted">Sem cliente</span>'}</div><div class="ar-cell">${per}</div>
      <div class="ar-cell">${p.reports ? `${p.reports} ${p.reports === 1 ? 'laudo' : 'laudos'}` : '<span class="ar-muted">Nenhum laudo</span>'}</div>
      <div class="ar-acts">${go}${kebab('prop', p.id, p.name)}</div></div>`;
  };
  const rowClient = (c) => {
    const sub = [c.document_label, c.phone, c.email].filter(Boolean).join(' · ') || 'Sem contato';
    return `<div class="ar-row" role="listitem"><div class="ar-name"><span class="ar-av">${esc(initials(c.name))}</span><span class="ar-name-tx"><b>${esc(c.name)}</b><small>${esc(sub)}</small></span></div>
      <div class="ar-cell">${c.properties ? `${c.properties} ${c.properties === 1 ? 'imóvel' : 'imóveis'}` : '<span class="ar-muted">Nenhum imóvel</span>'}</div>
      <div class="ar-cell">${c.reports ? `${c.reports} ${c.reports === 1 ? 'laudo' : 'laudos'}` : '<span class="ar-muted">Nenhum laudo</span>'}</div><div class="ar-cell"></div>
      <div class="ar-acts">${kebab('client', c.id, c.name)}</div></div>`;
  };
  const rowReport = (r) => {
    const sub = [`Nº ${r.number}`, r.location, r.purpose].filter(Boolean).join(' · ');
    return `<div class="ar-row" role="listitem"><div class="ar-name"><span class="ar-av is-doc">${ic('doc', 19)}</span><span class="ar-name-tx"><b>${esc(r.property_name || 'Imóvel sem nome')}</b><small>${esc(sub)}</small></span></div>
      <div class="ar-cell">${r.client_name ? esc(r.client_name) : '<span class="ar-muted">Sem cliente</span>'}</div><div class="ar-cell">${r.area_ha != null ? esc(r.area_label) : ''}</div>
      <div class="ar-cell">${esc(r.created_at)}</div>
      <div class="ar-acts"><a class="ar-ib is-go" href="/analise-area/laudos/${r.id}/pdf" download aria-label="Baixar o laudo ${esc(r.number)}" title="Baixar PDF">${ic('down', 18)}</a>${kebab('report', r.id, `laudo ${r.number}`)}</div></div>`;
  };
  const head = (cols) => `<div class="ar-row is-head" aria-hidden="true">${cols.map((c) => `<div>${esc(c)}</div>`).join('')}<div></div></div>`;

  const renderList = () => {
    closeMenu();
    let html = '';
    if (VIEW === 'laudos') {
      const rows = data.reports.filter((r) => (!ui.client || String(r.client_id) === ui.client) && (!ui.prop || String(r.property_id) === ui.prop)
        && match(r.property_name, r.client_name, r.location, r.car_number, r.number, r.purpose));
      if (!data.reports.length) html = empty('doc', 'Nenhum laudo salvo ainda', 'Faça uma análise e, ao gerar o laudo, deixe marcado “Salvar o laudo no SiSFarm”. Ele aparece aqui para baixar de novo ou reabrir no mapa.', '<a class="ar-btn is-primary" href="/analise-area">Nova análise</a>');
      else if (!rows.length) html = empty('doc', 'Nenhum laudo com esse filtro', 'Troque o cliente, o imóvel ou a busca.');
      else html = head(['Imóvel', 'Cliente', 'Área', 'Data']) + rows.map(rowReport).join('');
    } else if (ui.tab === 'clientes') {
      const rows = data.clients.filter((c) => match(c.name, c.document, c.document_label, c.phone, c.email));
      if (!data.clients.length) html = empty('user', 'Nenhum cliente cadastrado', 'Cadastre os produtores ou empresas para quem você faz os laudos. Assim os imóveis e laudos ficam organizados por cliente.', '<button type="button" class="ar-btn is-primary" data-ar-new-client>Novo cliente</button>');
      else if (!rows.length) html = empty('user', 'Nenhum cliente com essa busca', 'Confira o nome ou o documento.');
      else html = head(['Cliente', 'Imóveis', 'Laudos', '']) + rows.map(rowClient).join('');
    } else {
      const rows = data.properties.filter((p) => (!ui.client || String(p.client_id) === ui.client) && match(p.name, p.client_name, p.location, p.car_number, p.registration));
      if (!data.properties.length) html = empty('home', 'Nenhum imóvel cadastrado', 'Cadastre a fazenda com o número do CAR ou o arquivo do mapa. Depois é só tocar em analisar, sem buscar tudo de novo.', '<button type="button" class="ar-btn is-primary" data-ar-new-prop>Novo imóvel</button>');
      else if (!rows.length) html = empty('home', 'Nenhum imóvel com esse filtro', 'Troque o cliente ou a busca.');
      else html = head(['Imóvel', 'Cliente', 'Perímetro', 'Laudos']) + rows.map(rowProp).join('');
    }
    list.innerHTML = html;
  };
  const renderAll = () => { fillFilters(); renderSummary(); renderList(); };

  $$('[data-ar-tab]').forEach((t) => t.addEventListener('click', () => {
    ui.tab = t.dataset.arTab;
    $$('[data-ar-tab]').forEach((b) => { b.classList.toggle('is-on', b === t); b.setAttribute('aria-selected', String(b === t)); });
    $('[data-ar-q]').placeholder = ui.tab === 'clientes' ? 'Buscar por nome, CPF/CNPJ ou telefone' : 'Buscar por nome, município ou CAR';
    renderAll();
  }));

  // ------------------------------------------------------------ menu ⋯
  let menu = null;
  let menuBtn = null;
  function closeMenu() {
    if (!menu) return;
    const m = menu;
    m.classList.remove('is-on');
    setTimeout(() => m.remove(), reduce ? 0 : 150);
    if (menuBtn) menuBtn.setAttribute('aria-expanded', 'false');
    menu = null;
  }
  const menuItems = (kind, id) => {
    const item = (icon, label, act, cls = '') => `<button type="button" class="ar-mi ${cls}" role="menuitem" data-act="${act}" data-id="${id}">${ic(icon, 17)}${esc(label)}</button>`;
    const link = (icon, label, href, extra = '') => `<a class="ar-mi" role="menuitem" href="${href}"${extra}>${ic(icon, 17)}${esc(label)}</a>`;
    const sep = '<div class="ar-mi-sep" role="separator"></div>';
    if (kind === 'prop') {
      const p = data.properties.find((x) => x.id === id) || {};
      return (p.has_geometry || p.car_number ? link('map', 'Analisar no mapa', `/analise-area?imovel=${id}`) : '') + item('edit', 'Editar', 'edit-prop')
        + link('doc', 'Ver laudos', `/analise-area/laudos?imovel=${id}`) + sep + item('trash', 'Excluir', 'del-prop', 'is-danger');
    }
    if (kind === 'client') {
      return item('edit', 'Editar', 'edit-client') + item('home', 'Ver imóveis', 'client-props') + link('doc', 'Ver laudos', `/analise-area/laudos?cliente=${id}`)
        + sep + item('trash', 'Excluir', 'del-client', 'is-danger');
    }
    const r = data.reports.find((x) => x.id === id) || {};
    return link('eye', 'Ver o PDF', `/analise-area/laudos/${id}/pdf?ver=1`, ' target="_blank" rel="noopener"') + link('down', 'Baixar PDF', `/analise-area/laudos/${id}/pdf`, ' download')
      + (r.has_geometry ? link('map', 'Reabrir no mapa', `/analise-area?laudo=${id}`) : '') + sep + item('trash', 'Excluir', 'del-report', 'is-danger');
  };
  const openMenu = (btn) => {
    if (menu && menuBtn === btn) { closeMenu(); return; }
    closeMenu();
    menuBtn = btn;
    menu = document.createElement('div');
    menu.className = 'ar-menu';
    menu.setAttribute('role', 'menu');
    menu.innerHTML = menuItems(btn.dataset.arKebab, Number(btn.dataset.id));
    root.appendChild(menu);
    const r = btn.getBoundingClientRect();
    const h = menu.offsetHeight;
    const w = menu.offsetWidth;
    const up = r.bottom + h + 12 > innerHeight && r.top - h - 8 > 0;
    menu.classList.toggle('is-up', up);
    menu.style.top = `${up ? r.top - h - 6 : r.bottom + 6}px`;
    menu.style.left = `${Math.max(8, Math.min(innerWidth - w - 8, r.right - w))}px`;
    btn.setAttribute('aria-expanded', 'true');
    requestAnimationFrame(() => menu && menu.classList.add('is-on'));
    const first = menu.querySelector('.ar-mi');
    if (first) first.focus({ preventScroll: true });
  };
  document.addEventListener('click', (e) => {
    const k = e.target.closest('[data-ar-kebab]');
    if (k) { openMenu(k); return; }
    if (menu && !menu.contains(e.target)) closeMenu();
  });
  root.addEventListener('scroll', closeMenu, { passive: true });
  addEventListener('resize', closeMenu);

  // ------------------------------------------------------------ confirmação
  const dlg = $('[data-ar-dlg]');
  const confirmDel = (title, text) => new Promise((resolve) => {
    $('[data-ar-dlg-t]').textContent = title;
    $('[data-ar-dlg-p]').textContent = text;
    const last = document.activeElement;
    dlg.hidden = false;
    requestAnimationFrame(() => dlg.classList.add('is-on'));
    const yes = $('[data-ar-dlg-yes]');
    const no = $('[data-ar-dlg-no]');
    setTimeout(() => no.focus(), 30);
    const done = (v) => {
      dlg.classList.remove('is-on');
      setTimeout(() => { dlg.hidden = true; }, reduce ? 0 : 180);
      yes.onclick = null; no.onclick = null; dlg.onclick = null; document.removeEventListener('keydown', onKey);
      if (last) last.focus({ preventScroll: true });
      resolve(v);
    };
    const onKey = (e) => { if (e.key === 'Escape') { e.stopPropagation(); done(false); } };
    yes.onclick = () => done(true);
    no.onclick = () => done(false);
    dlg.onclick = (e) => { if (e.target === dlg) done(false); };
    document.addEventListener('keydown', onKey);
  });
  const runDelete = async (url, title, text, ok) => {
    if (!(await confirmDel(title, text))) return;
    try { const out = await post(url); renderAll(); toast(out.message || ok); } catch (err) { toast(err.message, true); }
  };

  root.addEventListener('click', (e) => {
    const a = e.target.closest('[data-act]');
    if (!a) {
      if (e.target.closest('[data-ar-new-prop]')) openProp(null);
      else if (e.target.closest('[data-ar-new-client]')) openClient(null);
      return;
    }
    const id = Number(a.dataset.id);
    closeMenu();
    const p = data.properties.find((x) => x.id === id);
    const c = data.clients.find((x) => x.id === id);
    const r = data.reports.find((x) => x.id === id);
    switch (a.dataset.act) {
      case 'edit-prop': openProp(p); break;
      case 'edit-client': openClient(c); break;
      case 'client-props':
        ui.client = String(id);
        $('[data-ar-tab="imoveis"]').click();
        break;
      case 'del-prop':
        runDelete(`/analise-area/imoveis/${id}/excluir`, `Excluir ${p.name}?`, p.reports ? `O cadastro e o perímetro saem da lista. Os ${p.reports} laudo(s) já salvos continuam em Laudos.` : 'O cadastro e o perímetro saem da lista. Isso não pode ser desfeito.', 'Imóvel excluído.');
        break;
      case 'del-client':
        runDelete(`/analise-area/clientes/${id}/excluir`, `Excluir ${c.name}?`, c.properties ? `Os ${c.properties} imóvel(is) dele ficam sem cliente, mas continuam cadastrados. Os laudos continuam salvos.` : 'O cliente sai da lista. Isso não pode ser desfeito.', 'Cliente excluído.');
        break;
      case 'del-report':
        runDelete(`/analise-area/laudos/${id}/excluir`, `Excluir o laudo nº ${r.number}?`, 'O PDF salvo é apagado do SiSFarm. O código de verificação impresso continua válido. Isso não pode ser desfeito.', 'Laudo excluído.');
        break;
      default:
    }
  });

  // ------------------------------------------------------------ painel lateral
  const panel = $('[data-ar-panel]');
  const scrim = $('[data-ar-scrim]');
  const form = $('[data-ar-form]');
  const pBody = $('[data-ar-p-body]');
  const saveBtn = $('[data-ar-save]');
  let pState = null;
  let pLast = null;
  const openPanel = () => {
    if (panel.hidden) {
      pLast = document.activeElement;
      panel.hidden = false; scrim.hidden = false;
      requestAnimationFrame(() => { panel.classList.add('is-on'); scrim.classList.add('is-on'); });
    }
    setTimeout(() => { const f = pBody.querySelector('input:not([type=file]):not([type=checkbox]),select'); if (f) f.focus(); }, 80);
  };
  const closePanel = () => {
    if (panel.hidden || saveBtn.disabled) return;
    if (pState && pState.kind === 'client' && pState.back) { pState.back(); return; }
    panel.classList.remove('is-on'); scrim.classList.remove('is-on');
    setTimeout(() => { panel.hidden = true; scrim.hidden = true; }, reduce ? 0 : 240);
    pState = null;
    if (pLast) pLast.focus({ preventScroll: true });
  };
  $$('[data-ar-close]').forEach((b) => b.addEventListener('click', closePanel));
  scrim.addEventListener('click', closePanel);
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    if (menu) { closeMenu(); if (menuBtn) menuBtn.focus(); return; }
    if (!dlg.hidden) return;
    if (pState && pState.kind === 'client' && pState.back) { pState.back(); return; }
    closePanel();
  });
  const setPanelError = (msg) => {
    let el = pBody.querySelector('.ar-error');
    if (!msg) { if (el) el.remove(); return; }
    if (!el) { el = document.createElement('div'); el.className = 'ar-error'; el.setAttribute('role', 'alert'); pBody.prepend(el); }
    el.textContent = msg;
    pBody.scrollTop = 0;
  };
  const busy = (on, label) => {
    saveBtn.disabled = on;
    saveBtn.textContent = on ? 'Salvando…' : label;
  };
  const field = (name, label, value, attrs = '', req = false, hint = '') => `<div class="ar-field"><label for="ar-${name}">${esc(label)}${req ? ' <i>*</i>' : ''}</label>
    <input class="ar-input" id="ar-${name}" name="${name}" value="${esc(value || '')}" ${attrs}>${hint ? `<span class="ar-hint">${esc(hint)}</span>` : ''}</div>`;
  const clientOptions = (sel) => `<option value="">Sem cliente</option>${data.clients.map((c) => `<option value="${c.id}"${String(c.id) === String(sel || '') ? ' selected' : ''}>${esc(c.name)}</option>`).join('')}`;

  // imóvel ------------------------------------------------------------
  let propDraft = null;
  function openProp(p, keep) {
    const v = keep || p || {};
    pState = { kind: 'prop', id: p ? p.id : (keep && keep.id) || null };
    $('[data-ar-p-title]').textContent = pState.id ? 'Editar imóvel' : 'Novo imóvel';
    $('[data-ar-p-sub]').textContent = pState.id ? 'Mudanças valem para as próximas análises.' : 'Com o perímetro salvo, a análise abre com um toque.';
    const src = data.properties.find((x) => x.id === pState.id) || {};
    const per = src.has_geometry
      ? `<div class="ar-per"><span class="ic">${ic('check', 18, 2.4)}</span><div><b>Perímetro salvo · ${esc(src.area_label)}</b><span>${esc(src.geometry_source || 'Mapa do imóvel')}</span></div></div>`
      : `<div class="ar-per is-none"><span class="ic">${ic('alert', 18)}</span><div><b>Ainda sem perímetro</b><span>Busque pelo CAR ou envie o arquivo do mapa.</span></div></div>`;
    pBody.innerHTML = `
      ${field('name', 'Nome do imóvel', v.name, 'maxlength="160" required placeholder="Ex.: Fazenda Boa Vista" autocomplete="off"', true)}
      <div class="ar-field"><label for="ar-client">Cliente</label>
        <div class="ar-inline"><select class="ar-input" id="ar-client" name="client_id">${clientOptions(v.client_id)}</select>
        <button type="button" class="ar-btn" data-ar-sub-client>${ic('user', 16)}Novo</button></div></div>
      <div class="ar-grid2">
        ${field('location', 'Município / UF', v.location, 'maxlength="160" placeholder="Ex.: Patrocínio · MG"')}
        ${field('registration', 'Matrícula', v.registration, 'maxlength="120" placeholder="Opcional"')}
      </div>
      ${field('car_number', 'Número do CAR', v.car_number, 'maxlength="80" spellcheck="false" autocomplete="off" placeholder="Ex.: MG-3148004-…"')}
      <div class="ar-sec">Perímetro</div>
      ${per}
      <label class="ar-check"><span class="dt-chk"><input type="checkbox" class="dt-check" name="buscar_car" data-ar-buscar ${!src.has_geometry ? 'checked' : ''}></span><span>${src.has_geometry ? 'Buscar de novo no CAR ao salvar' : 'Buscar o perímetro no CAR ao salvar'}</span></label>
      <label class="ar-file">${ic('up', 18)}<span data-ar-file-name>Ou envie o arquivo do mapa (KML, KMZ, GeoJSON ou .zip)</span>
        <input type="file" name="arquivo" accept=".kml,.kmz,.geojson,.json,.zip" class="sr-only" data-ar-file></label>
      <div class="ar-field"><label for="ar-notes">Observações</label><textarea class="ar-input" id="ar-notes" name="notes" maxlength="1500" placeholder="Opcional">${esc(v.notes || '')}</textarea></div>`;
    const file = pBody.querySelector('[data-ar-file]');
    file.addEventListener('change', () => {
      const f = file.files[0];
      pBody.querySelector('[data-ar-file-name]').textContent = f ? f.name : 'Ou envie o arquivo do mapa (KML, KMZ, GeoJSON ou .zip)';
      if (f) pBody.querySelector('[data-ar-buscar]').checked = false;
    });
    pBody.querySelector('[data-ar-sub-client]').addEventListener('click', () => {
      propDraft = { ...readForm(), id: pState.id, file: file.files[0] || null };
      openClient(null, (newId) => {
        if (newId) propDraft.client_id = newId;
        const keepFile = propDraft.file;
        openProp(propDraft.id ? data.properties.find((x) => x.id === propDraft.id) : null, propDraft);
        if (keepFile) {
          const dt = new DataTransfer(); dt.items.add(keepFile);
          const inp = pBody.querySelector('[data-ar-file]'); inp.files = dt.files; inp.dispatchEvent(new Event('change'));
        }
      });
    });
    busy(false, 'Salvar imóvel');
    openPanel();
  }
  const readForm = () => {
    const out = {};
    Array.from(form.elements).forEach((el) => {
      if (!el.name || el.type === 'file') return;
      out[el.name] = el.type === 'checkbox' ? (el.checked ? '1' : '') : el.value;
    });
    return out;
  };

  // cliente ------------------------------------------------------------
  function openClient(c, onBack) {
    const v = c || {};
    const nested = typeof onBack === 'function';
    pState = { kind: 'client', id: c ? c.id : null, back: nested ? () => onBack(null) : null, onSaved: nested ? onBack : null };
    $('[data-ar-p-title]').textContent = c ? 'Editar cliente' : 'Novo cliente';
    $('[data-ar-p-sub]').textContent = nested ? 'Depois de salvar, você volta para o imóvel.' : 'Produtor ou empresa para quem você faz os laudos.';
    pBody.innerHTML = `
      ${nested ? `<button type="button" class="ar-back" data-ar-back>${ic('back', 16, 2.2)}Voltar ao imóvel</button>` : ''}
      ${field('name', 'Nome', v.name, 'maxlength="160" required placeholder="Nome completo ou razão social" autocomplete="off"', true)}
      ${field('document', 'CPF ou CNPJ', v.document_label, 'inputmode="numeric" maxlength="18" placeholder="Opcional" data-ar-doc')}
      <div class="ar-grid2">
        ${field('phone', 'Telefone', v.phone, 'type="tel" maxlength="30" placeholder="(00) 00000-0000"')}
        ${field('email', 'E-mail', v.email, 'type="email" maxlength="160" placeholder="Opcional"')}
      </div>
      <div class="ar-field"><label for="ar-notes">Observações</label><textarea class="ar-input" id="ar-notes" name="notes" maxlength="1500" placeholder="Opcional">${esc(v.notes || '')}</textarea></div>`;
    const back = pBody.querySelector('[data-ar-back]');
    if (back) back.addEventListener('click', () => pState.back());
    const doc = pBody.querySelector('[data-ar-doc]');
    doc.addEventListener('input', () => {
      const d = doc.value.replace(/\D/g, '').slice(0, 14);
      doc.value = d.length <= 11
        ? d.replace(/(\d{3})(\d)/, '$1.$2').replace(/(\d{3})(\d)/, '$1.$2').replace(/(\d{3})(\d{1,2})$/, '$1-$2')
        : d.replace(/^(\d{2})(\d)/, '$1.$2').replace(/^(\d{2})\.(\d{3})(\d)/, '$1.$2.$3').replace(/\.(\d{3})(\d)/, '.$1/$2').replace(/(\d{4})(\d)/, '$1-$2');
    });
    busy(false, 'Salvar cliente');
    openPanel();
  }

  form.addEventListener('submit', async (e) => {
    e.preventDefault();
    if (!pState || saveBtn.disabled) return;
    const f = readForm();
    if (!String(f.name || '').trim()) { setPanelError(pState.kind === 'prop' ? 'Informe o nome do imóvel.' : 'Informe o nome do cliente.'); form.elements.name.focus(); return; }
    setPanelError('');
    const label = saveBtn.textContent;
    busy(true, label);
    try {
      if (pState.kind === 'client') {
        const out = await post('/analise-area/clientes/salvar', { ...f, id: pState.id || '' });
        busy(false, label);
        if (pState.onSaved) { toast('Cliente salvo e escolhido no imóvel.'); pState.onSaved(out.id); renderAll(); return; }
        renderAll(); closePanel(); toast(out.message || 'Cliente salvo.');
      } else {
        const fileEl = pBody.querySelector('[data-ar-file]');
        const fields = { ...f, id: pState.id || '' };
        if (fileEl && fileEl.files[0]) fields.arquivo = fileEl.files[0];
        if (!fields.car_number) fields.buscar_car = '';
        saveBtn.textContent = fields.buscar_car || fields.arquivo ? 'Lendo o perímetro…' : 'Salvando…';
        const out = await post('/analise-area/imoveis/salvar', fields);
        busy(false, label);
        renderAll(); closePanel(); toast(out.message || 'Imóvel salvo.', out.warn);
      }
    } catch (err) {
      busy(false, label);
      setPanelError(err.message);
    }
  });

  renderAll();
  if (VIEW === 'imoveis' && ui.tab === 'clientes') $('[data-ar-tab="clientes"]').click();
})();
