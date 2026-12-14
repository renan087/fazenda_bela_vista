/* Análise de área · Imóveis, clientes e laudos salvos (lista + painel de detalhes, padrão SiSFarm) */
(() => {
  const root = document.querySelector('[data-ri]');
  if (!root) return;
  const $ = (s, el = root) => el.querySelector(s);
  const $$ = (s, el = root) => Array.from(el.querySelectorAll(s));
  const VIEW = root.dataset.view;
  const csrf = root.dataset.csrf;
  const reduce = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const wide = () => matchMedia('(min-width: 1024px)').matches;
  let data = JSON.parse(document.getElementById('ri-data').textContent || '{}');
  data.reports = data.reports || [];
  const params = new URLSearchParams(location.search);
  const ui = { tab: params.get('aba') === 'clientes' ? 'clientes' : 'imoveis', q: '', client: params.get('cliente') || '', prop: params.get('imovel') || '', sel: null };

  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const norm = (v) => String(v || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase();
  const fmtHa = (n) => `${Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 })} ha`;
  const plural = (n, one, many) => `${n} ${n === 1 ? one : many}`;
  const initials = (name) => String(name || '?').trim().split(/\s+/).filter((w) => w.length > 2).slice(0, 2).map((w) => w[0]).join('').toUpperCase() || String(name || '?')[0].toUpperCase();
  const P = {
    map: 'M9 4 3 6v14l6-2 6 2 6-2V4l-6 2-6-2zM9 4v14M15 6v14',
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
    copy: 'M9 9h10v10H9zM5 15V5h10',
    plus: 'M12 5v14M5 12h14',
    x: 'm6 6 12 12M18 6 6 18',
    dots: 'M5 12h.01M12 12h.01M19 12h.01',
    search: 'M10.5 17a6.5 6.5 0 1 0 0-13 6.5 6.5 0 0 0 0 13zM15.5 15.5 20 20',
    area: 'M5 6l9-2 5 7-3 8-10 1zM5 6h.01M14 4h.01M19 11h.01M16 19h.01M6 20h.01',
    chev: 'm9 6 6 6-6 6',
    gleba: 'M3 10 12 4l9 6M5 10v8M10 10v8M14 10v8M19 10v8M3 20h18',
  };
  const ic = (k, s = 18, sw = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${sw}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  const byId = (list, id) => list.find((x) => String(x.id) === String(id));

  // ------------------------------------------------------------ avisos
  const toastEl = $('[data-ri-toast]');
  let toastT;
  // arquivo solto fora da área de envio não abre no navegador (perderia o formulário)
  document.addEventListener('dragover', (e) => { if (e.dataTransfer && [...e.dataTransfer.types].includes('Files')) e.preventDefault(); });
  document.addEventListener('drop', (e) => { if (!e.target.closest || !e.target.closest('[data-solta]')) e.preventDefault(); });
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
  const show = (el, on) => { if (el) el.hidden = !on; };

  // ------------------------------------------------------------ filtros
  const fClient = $('[data-ri-f-client]');
  const fProp = $('[data-ri-f-prop]');
  const qEl = $('[data-ri-q]');
  const fillFilters = () => {
    const opt = (v, t, sel) => `<option value="${esc(v)}"${sel ? ' selected' : ''}>${esc(t)}</option>`;
    if (ui.client && !byId(data.clients, ui.client)) ui.client = '';
    if (ui.prop && !byId(data.properties, ui.prop)) ui.prop = '';
    fClient.innerHTML = opt('', 'Todos os clientes') + data.clients.map((c) => opt(c.id, c.name, String(c.id) === ui.client)).join('');
    if (fProp) fProp.innerHTML = opt('', 'Todas as fazendas') + data.properties.map((p) => opt(p.id, p.name, String(p.id) === ui.prop)).join('');
    show(fClient, VIEW === 'laudos' || ui.tab === 'imoveis');
  };
  qEl.addEventListener('input', () => { ui.q = norm(qEl.value); renderList(); });
  fClient.addEventListener('change', () => { ui.client = fClient.value; renderList(); });
  if (fProp) fProp.addEventListener('change', () => { ui.prop = fProp.value; renderList(); });
  const match = (...vals) => !ui.q || vals.some((v) => norm(v).includes(ui.q));

  // ------------------------------------------------------------ resumo
  const renderSummary = () => {
    const kpi = (label, value, note, warn) => `<div class="ri-kpi"><div class="ri-kpi-l">${esc(label)}</div><div class="ri-kpi-v ri-num">${esc(value)}</div><div class="ri-kpi-n${warn ? ' is-warn' : ''}">${esc(note)}</div></div>`;
    const props = data.properties;
    const reps = data.reports;
    let html;
    if (VIEW === 'imoveis') {
      const withGeo = props.filter((p) => p.has_geometry);
      const ha = withGeo.reduce((t, p) => t + (p.area_ha || 0), 0);
      const without = props.length - withGeo.length;
      const noClient = props.filter((p) => !p.client_id).length;
      html = kpi('Imóveis', props.length, noClient ? `${noClient} sem cliente` : 'todos com cliente')
        + kpi('Clientes', data.clients.length, data.clients.length ? plural(data.clients.filter((c) => c.properties).length, 'com imóvel', 'com imóveis') : 'nenhum ainda')
        + kpi('Área com perímetro', fmtHa(ha), plural(withGeo.length, 'imóvel pronto para analisar', 'imóveis prontos para analisar'))
        + kpi('Sem perímetro', without, without ? 'informe o CAR ou o arquivo' : 'tudo pronto', without > 0);
    } else {
      const farms = new Set(reps.map((r) => r.property_id || r.property_name)).size;
      const clients = new Set(reps.filter((r) => r.client_id || r.client_name).map((r) => r.client_id || r.client_name)).size;
      const month = new Date().toISOString().slice(0, 7);
      const thisMonth = reps.filter((r) => (r.created_iso || '').slice(0, 7) === month).length;
      html = kpi('Laudos salvos', reps.length, thisMonth ? `${thisMonth} neste mês` : 'nenhum neste mês')
        + kpi('Fazendas', farms, 'com laudo salvo') + kpi('Clientes', clients, 'atendidos')
        + kpi('Último laudo', reps.length ? reps[0].created_at : '—', reps.length ? reps[0].property_name : 'faça uma análise');
    }
    $('[data-ri-sum]').innerHTML = html;
    $$('[data-ri-count]').forEach((b) => { b.textContent = b.dataset.riCount === 'imoveis' ? props.length : data.clients.length; });
  };

  // ------------------------------------------------------------ lista
  const list = $('[data-ri-list]');
  const empty = (icon, title, text, btn) => `<div class="ri-empty"><span class="ic">${ic(icon, 24)}</span><b>${esc(title)}</b><p>${esc(text)}</p>${btn || ''}</div>`;
  const kind = () => (VIEW === 'laudos' ? 'report' : ui.tab === 'clientes' ? 'client' : 'prop');
  const isOn = (k, id) => ui.sel && ui.sel.kind === k && ui.sel.id === id;

  const rowProp = (p) => {
    const sub = [p.client_name || 'Sem cliente', p.location].filter(Boolean).join(' · ');
    const per = p.has_geometry ? `<span class="ri-pill is-ok">${ic('check', 12, 2.6)}${esc(p.area_label)}</span>` : '<span class="ri-pill is-warn">Sem perímetro</span>';
    const go = p.has_geometry || p.car_number
      ? `<a class="ri-ib" href="/sisgeo?imovel=${p.id}" aria-label="Analisar ${esc(p.name)} no mapa" title="Analisar no mapa" data-stop>${ic('map', 18)}</a>` : '<span style="width:40px"></span>';
    return `<div class="ri-row${isOn('prop', p.id) ? ' is-on' : ''}" role="listitem" tabindex="0" data-row="prop" data-id="${p.id}" aria-label="${esc(p.name)}">
      <span class="ri-av">${esc(initials(p.name))}</span>
      <div class="ri-row-t"><div class="ri-row-title">${esc(p.name)}</div><div class="ri-row-sub">${esc(sub)}</div>${p.analysis ? `<div class="ri-row-sub ri-num">Análise de ${esc(p.analysis.date)}</div>` : ''}</div>
      <div class="ri-row-end">${per}<span>${p.reports ? plural(p.reports, 'laudo', 'laudos') : 'Nenhum laudo'}</span></div>${go}</div>`;
  };
  const rowClient = (c) => {
    const sub = [c.document_label, c.phone].filter(Boolean).join(' · ') || 'Sem documento';
    return `<div class="ri-row${isOn('client', c.id) ? ' is-on' : ''}" role="listitem" tabindex="0" data-row="client" data-id="${c.id}" aria-label="${esc(c.name)}">
      <span class="ri-av is-user">${esc(initials(c.name))}</span>
      <div class="ri-row-t"><div class="ri-row-title">${esc(c.name)}</div><div class="ri-row-sub">${esc(sub)}</div></div>
      <div class="ri-row-end"><span class="ri-pill">${plural(c.properties, 'imóvel', 'imóveis')}</span><span>${c.reports ? plural(c.reports, 'laudo', 'laudos') : 'Nenhum laudo'}</span></div>
      <span class="ri-ib is-plain" aria-hidden="true">${ic('chev', 18)}</span></div>`;
  };
  const rowReport = (r) => {
    const sub = [r.client_name || 'Sem cliente', r.created_at].filter(Boolean).join(' · ');
    return `<div class="ri-row${isOn('report', r.id) ? ' is-on' : ''}" role="listitem" tabindex="0" data-row="report" data-id="${r.id}" aria-label="Laudo ${esc(r.number)} · ${esc(r.property_name)}">
      <span class="ri-av is-doc">${ic('doc', 19)}</span>
      <div class="ri-row-t"><div class="ri-row-title">${esc(r.property_name || 'Imóvel sem nome')}</div><div class="ri-row-sub">${esc(sub)}</div></div>
      <div class="ri-row-end"><span class="ri-pill is-info ri-num">Nº ${esc(r.number)}</span><span class="ri-num">${r.area_ha != null ? esc(r.area_label) : ''}</span></div>
      <a class="ri-ib" href="/sisgeo/laudos/${r.id}/pdf" download aria-label="Baixar o laudo ${esc(r.number)}" title="Baixar PDF" data-stop>${ic('down', 18)}</a></div>`;
  };

  const visible = () => {
    if (VIEW === 'laudos') {
      return data.reports.filter((r) => (!ui.client || String(r.client_id) === ui.client) && (!ui.prop || String(r.property_id) === ui.prop)
        && match(r.property_name, r.client_name, r.location, r.car_number, r.number, r.purpose));
    }
    if (ui.tab === 'clientes') return data.clients.filter((c) => match(c.name, c.document, c.document_label, c.phone, c.email));
    return data.properties.filter((p) => (!ui.client || String(p.client_id) === ui.client) && match(p.name, p.client_name, p.location, p.car_number, p.registration));
  };

  const renderList = () => {
    const rows = visible();
    const k = kind();
    const total = { report: data.reports.length, client: data.clients.length, prop: data.properties.length }[k];
    $('[data-ri-list-title]').innerHTML = `${{ report: 'Laudos', client: 'Clientes', prop: 'Imóveis' }[k]}<span class="ri-num">${rows.length === total ? total : `${rows.length} de ${total}`}</span>`;
    let html;
    if (!total) {
      html = {
        report: empty('doc', 'Nenhum laudo salvo ainda', 'Ao gerar um laudo na análise, deixe marcado “Salvar o laudo no SiSFarm”. Ele aparece aqui para baixar de novo ou reabrir no mapa.', '<a class="ri-btn is-primary" href="/sisgeo">Nova análise</a>'),
        client: empty('user', 'Nenhum cliente cadastrado', 'Cadastre os produtores ou empresas para quem você faz os laudos.', '<button type="button" class="ri-btn is-primary" data-ri-new-client>Novo cliente</button>'),
        prop: empty('home', 'Nenhum imóvel cadastrado', 'Cadastre a fazenda com o número do CAR ou o arquivo do mapa. Depois é só tocar em analisar.', '<a class="ri-btn is-primary" href="/sisgeo/imoveis/novo">Novo imóvel</a>'),
      }[k];
    } else if (!rows.length) {
      html = empty(k === 'report' ? 'doc' : k === 'client' ? 'user' : 'home', 'Nada com esse filtro', 'Troque a busca ou os filtros.');
    } else {
      html = rows.map({ report: rowReport, client: rowClient, prop: rowProp }[k]).join('');
    }
    list.innerHTML = html;
    // no computador o painel sempre mostra um item (o escolhido ou o primeiro da lista)
    if (wide()) {
      if (!ui.sel || ui.sel.kind !== k || !rows.some((x) => x.id === ui.sel.id)) ui.sel = rows.length ? { kind: k, id: rows[0].id } : null;
      $$('[data-row]').forEach((r) => r.classList.toggle('is-on', !!ui.sel && Number(r.dataset.id) === ui.sel.id));
      renderSide();
    }
  };
  const renderAll = () => { fillFilters(); renderSummary(); renderList(); if (!wide() && sideOpen) renderSide(); };

  const setTab = (t) => {
    ui.tab = t;
    $$('[data-ri-tab]').forEach((b) => b.setAttribute('aria-selected', String(b.dataset.riTab === t)));
    qEl.placeholder = t === 'clientes' ? 'Buscar por nome, CPF/CNPJ ou telefone' : 'Buscar por nome, município ou CAR';
  };
  $$('[data-ri-tab]').forEach((t) => t.addEventListener('click', () => { setTab(t.dataset.riTab); renderAll(); }));

  // ------------------------------------------------------------ painel de detalhes
  const side = $('[data-ri-side]');
  const sideIn = $('[data-ri-side-in]');
  const sideScrim = $('[data-ri-side-scrim]');
  let sideOpen = false;
  let sideLast = null;
  const kv = (label, value, raw) => (value ? `<div class="ri-kv"><span>${esc(label)}</span><b>${raw ? value : esc(value)}</b></div>` : '');
  const copyBtn = (text, label) => `<button type="button" class="ri-copy" data-copy="${esc(text)}" aria-label="Copiar ${esc(label)}">${esc(text)}${ic('copy', 15)}</button>`;
  const miniReports = (reps) => (reps.length
    ? `<div class="ri-mini">${reps.slice(0, 6).map((r) => `<a class="ri-mini-it" href="/sisgeo/laudos/${r.id}/pdf" download><span><b>Nº ${esc(r.number)} · ${esc(r.property_name)}</b><small>${esc([r.created_at, r.purpose].filter(Boolean).join(' · '))}</small></span><span class="ri-ib is-plain" style="flex:none">${ic('down', 17)}</span></a>`).join('')}</div>`
    : '<div class="ri-mini-none">Nenhum laudo salvo ainda.</div>');
  const head = (av, avCls, title, sub) => `<div class="ri-side-head"><span class="ri-av ${avCls}">${av}</span><div class="ri-side-tt"><h3>${esc(title)}</h3>${sub ? `<p>${esc(sub)}</p>` : ''}</div>
    <button type="button" class="ri-ib is-plain ri-side-x" data-side-close aria-label="Fechar">${ic('x', 18, 2)}</button></div>`;

  const copyIcon = (text, name) => `<button type="button" class="ri-cp" data-copy="${esc(text)}" data-copy-name="${esc(name)}" aria-label="Copiar ${esc(name)}" title="Copiar"><span>${ic('copy', 15)}</span><span>${ic('check', 15, 2.6)}</span></button>`;
  const ha = (n) => (n ? fmtHa(n) : '');
  // linha da ficha: "Não informado" quando vazio e ícone de copiar quando pedido
  const row = (label, value, o = {}) => `<div class="ri-fx${o.mono && value ? ' is-code' : ''}${String(value || '').length > 34 && !o.mono ? ' is-long' : ''}"><span>${esc(label)}</span><div><b class="${value ? '' : 'is-no'}">${value ? o.html || esc(value) : esc(o.none || 'Não informado')}</b>${value && o.copy !== false ? copyIcon(value, label) : ''}</div></div>`;
  const block = (title, rows) => `<section class="ri-bl"><h4>${title}</h4>${rows}</section>`;
  // menu de três pontinhos do imóvel: o que não é do dia a dia sai da frente da ficha
  const menuProp = (p, reps, canGo) => {
    const bt = (act, icon, t, cls = '', extra = '') => `<button type="button" role="menuitem" class="${cls}" data-act="${act}" data-id="${p.id}"${extra}>${ic(icon, 17)}${t}</button>`;
    const go = (href, icon, t) => `<a role="menuitem" href="${href}">${ic(icon, 17)}${t}</a>`;
    return `<div class="ri-menu" data-menu><button type="button" class="ri-ib is-plain" data-menu-b aria-haspopup="menu" aria-expanded="false" aria-label="Mais ações de ${esc(p.name)}" title="Mais ações">${ic('dots', 20, 3)}</button>
      <div class="ri-menu-p" role="menu" data-menu-p hidden>${canGo ? go(`/sisgeo?imovel=${p.id}&gerar=laudo`, 'doc', 'Gerar laudo') : ''}${reps.length ? go(`/sisgeo/laudos?imovel=${p.id}`, 'eye', 'Ver laudos') : ''}${go(`/sisgeo/imoveis/${p.id}/glebas`, 'gleba', 'Glebas para o banco')}
        ${bt('edit-prop', 'search', 'Buscar dados pelo CAR', '', ' data-part="imovel" data-buscar')}${bt('edit-prop', 'area', p.has_geometry ? 'Trocar o perímetro' : 'Informar o perímetro', '', ' data-part="perimetro"')}
        <hr>${bt('del-prop', 'trash', 'Excluir imóvel', 'is-danger')}</div></div>`;
  };
  const ccirBlock = (p) => {
    const cli = p.client_id ? byId(data.clients, p.client_id) : null;
    const doc = p.ccir_doc;
    const codeDigits = String(p.ccir_number || '').replace(/\D+/g, '');
    const cliDoc = cli && cli.document_label ? cli.document_label : '';
    const statusPill = doc
      ? `<span class="ri-pill is-ok">${doc.year_ref ? `CCIR ${esc(doc.year_ref)}` : 'PDF anexado'}</span>`
      : '<span class="ri-pill is-ok">Grátis · INCRA</span>';
    const helperRows = [
      p.ccir_number ? kv('Código INCRA', copyBtn(codeDigits || p.ccir_number, 'código do imóvel (INCRA)'), true) : '',
      p.location ? kv('Município / UF', p.location) : '',
      cliDoc ? kv('CPF/CNPJ titular', copyBtn(String(cli.document || '').replace(/\D+/g, '') || cliDoc, 'CPF/CNPJ do titular'), true) : '',
    ].filter(Boolean).join('');
    return `<div class="ri-bl"><h4>CCIR — Certificado do INCRA</h4>
      <div class="ri-caf" data-ccir-box="${p.id}">
        <div class="ri-caf-head"><b>Emissão gratuita (SNCR)</b>${statusPill}</div>
        ${helperRows ? `<div class="ri-kvs">${helperRows}</div>` : '<div class="ri-caf-meta">Informe o código INCRA (13 dígitos) no cadastro do imóvel para agilizar a emissão no portal.</div>'}
        ${doc ? `<div class="ri-caf-meta">Anexado em ${esc(doc.uploaded_at || '')} · 0 créditos</div>
        <a class="ri-btn is-sm is-primary" href="/sisgeo/imoveis/${p.id}/ccir/pdf" download>${ic('down', 15)}Baixar CCIR (PDF)</a>` : '<div class="ri-caf-meta">Emita grátis no portal oficial do INCRA/SERPRO e anexe o PDF aqui para o dossiê do imóvel.</div>'}
        <div style="display:flex;flex-wrap:wrap;gap:6px;margin-top:4px">
          <button type="button" class="ri-btn is-sm" data-act="ccir-portal" data-id="${p.id}">Emitir CCIR grátis (INCRA)</button>
          <button type="button" class="ri-btn is-sm" data-act="ccir-upload-pick" data-id="${p.id}">${doc ? 'Substituir PDF' : 'Anexar PDF do CCIR'}</button>
          <input type="file" accept="application/pdf,.pdf" data-ccir-file="${p.id}" hidden>
        </div>
        <div class="ri-caf-err" data-ccir-err="${p.id}" role="alert" hidden></div>
      </div></div>`;
  };
  const sideProp = (p) => {
    const reps = data.reports.filter((r) => r.property_id === p.id);
    const canGo = p.has_geometry || p.car_number;
    return `<div class="ri-fixo"><div class="ri-side-head"><span class="ri-av">${esc(initials(p.name))}</span><div class="ri-side-tt"><div class="ri-side-nm"><h3>${esc(p.name)}</h3>${copyIcon(p.name, 'Nome do imóvel')}</div><p>${esc([p.location || 'Município não informado', ha(p.total_area_ha)].filter(Boolean).join(' · '))}</p></div>${menuProp(p, reps, canGo)}
      <button type="button" class="ri-ib is-plain ri-side-x" data-side-close aria-label="Fechar">${ic('x', 18, 2)}</button></div>
      <div class="ri-acts is-two">
        ${canGo ? `<a class="ri-btn is-primary" href="/sisgeo?imovel=${p.id}">${ic('map', 17)}Analisar</a>`
    : `<button type="button" class="ri-btn is-primary" data-act="edit-prop" data-part="perimetro" data-id="${p.id}">${ic('up', 17)}Informar perímetro</button>`}
        <button type="button" class="ri-btn" data-act="edit-prop" data-part="imovel" data-id="${p.id}">${ic('edit', 16)}Editar imóvel</button>
      </div></div>
      ${block('Identificação', row('Cliente', p.client_name, { none: 'Sem cliente', html: `<a href="#" data-act="go-client" data-id="${p.client_id}">${esc(p.client_name)}</a>` }) + row('Atividades', p.activities_label, { copy: false }))}
      ${block('Registros do imóvel', row('CCIR', p.ccir_number) + row('ITR / NIRF / CIB', p.itr_number) + row('Matrícula', p.registration) + row('Cartório', p.registry_office))}
      ${ccirBlock(p)}
      ${block('CAR', row('Número do CAR', p.car_number, { mono: true }) + row('Reserva legal', ha(p.legal_reserve_ha), { copy: false }) + row('APP', ha(p.app_ha), { copy: false }))}
      ${block('Perímetro', row('Área no mapa', p.has_geometry ? p.area_label : '', { copy: false, none: 'Sem perímetro' }) + (p.has_geometry ? row('Origem', p.geometry_source, { copy: false }) : '') + (p.analysis ? row('Última análise', `${p.analysis.date}${p.analysis.fresh ? '' : ' · será refeita'}`, { copy: false }) : ''))}
      ${p.has_geometry ? block('Glebas para o banco', row('Cadastradas', p.glebas ? plural(p.glebas, 'gleba', 'glebas') : '', { copy: false, none: 'Nenhuma ainda' }) + `<a class="ri-btn ri-glebas" href="/sisgeo/imoveis/${p.id}/glebas">${ic('gleba', 17)}${p.glebas ? 'Abrir glebas' : 'Criar gleba'}</a>`) : ''}
      ${p.notes ? `<div class="ri-note">${esc(p.notes)}</div>` : ''}
      <p class="ri-sec">Laudos <span>${reps.length}</span></p>
      ${miniReports(reps)}`;
  };
  // edição: um modal com o cadastro inteiro, ou só o do perímetro
  const openPart = (part, p, buscar) => window.SisgeoImovel.abrir(part, {
    csrf, buscar, centro: true, imovel: p, clientes: data.clients, avisa: toast,
    aoMudarClientes: (c) => { data.clients = c; renderAll(); },
    aoSalvar: (out) => { data = { ...out.data, reports: out.data.reports || [] }; ui.sel = { kind: 'prop', id: p.id }; renderAll(); toast('Imóvel atualizado.'); },
  });
  let cafSvc = null;
  let cafSvcLoading = false;
  const ensureCafStatus = () => {
    if (!data.caf_configured || cafSvc !== null || cafSvcLoading) return;
    cafSvcLoading = true;
    fetch('/sisgeo/caf/status', { headers: { Accept: 'application/json' }, credentials: 'same-origin' })
      .then((r) => r.json().catch(() => ({})))
      .then((out) => {
        if (out && out.ok && out.data) {
          cafSvc = out.data;
          if (ui.sel && ui.sel.kind === 'client') renderSide();
        }
      })
      .catch(() => {})
      .finally(() => { cafSvcLoading = false; });
  };
  const cafSvcNotice = () => {
    if (!cafSvc || !cafSvc.message) return '';
    if (cafSvc.status === 'indisponivel') return `<div class="ri-caf-err" role="status">${esc(cafSvc.message)}</div>`;
    if (cafSvc.status === 'instavel') return `<div class="ri-caf-meta" style="color:#8A5A00">${esc(cafSvc.message)}</div>`;
    return '';
  };
  const cafBlock = (c) => {
    const digits = String(c.document || '').replace(/\D+/g, '');
    if (digits.length !== 11) {
      return `<div class="ri-bl"><h4>CAF — Agricultura Familiar</h4><div class="ri-mini-none">${digits.length === 14 ? 'O CAF (UFPA) é consultado por CPF de pessoa física.' : 'Informe o CPF do cliente para consultar o CAF (MDA).'}</div></div>`;
    }
    ensureCafStatus();
    const svcDown = !!(cafSvc && cafSvc.status === 'indisponivel');
    const caf = c.caf;
    if (caf && caf.status === 'encontrado' && caf.ufpa) {
      const u = caf.ufpa;
      const info = u.informacoes_ufpa || {};
      const sit = (caf.situacao || '').toUpperCase();
      const pillCls = sit.includes('ATIV') ? 'is-ok' : 'is-warn';
      const membros = (u.composicao_familiar || []).map((m) => `${m.nome}${m.parentesco ? ` (${m.parentesco})` : ''}`).filter(Boolean);
      return `<div class="ri-bl"><h4>CAF — Agricultura Familiar</h4>
        <div class="ri-caf">
          <div class="ri-caf-head"><b>Extrato UFPA</b><span class="ri-pill ${pillCls}">${esc(caf.situacao || 'Encontrado')}</span></div>
          <div class="ri-kvs">
            ${kv('Nº UFPA', caf.numero_ufpa ? copyBtn(caf.numero_ufpa, 'número do CAF') : '', true)}
            ${kv('Enquadramento', caf.enquadramento_pronaf || '—')}
            ${kv('Validade', caf.data_validade || '—')}
            ${kv('Atividade', u.atividade_principal || '—')}
            ${kv('Posse', info.condicao_posse || '—')}
            ${kv('Estabelecimento', info.tamanho_imovel_principal || (info.total_estabelecimento_ha ? `${info.total_estabelecimento_ha} ha` : '—'))}
            ${kv('Município', info.municipio_uf || '—')}
            ${membros.length ? kv('Composição', membros.slice(0, 4).join(', ') + (membros.length > 4 ? ` (+${membros.length - 4})` : '')) : ''}
          </div>
          <div class="ri-caf-meta">Consultado em ${esc(caf.consulted_at || '')}${caf.from_cache ? ' · em cache' : ''} · MDA/CAF</div>
          ${caf.has_receipt ? `<a class="ri-btn is-sm" href="/sisgeo/clientes/${c.id}/caf/comprovante" download>${ic('down', 15)}Baixar Extrato CAF</a>` : ''}
          ${cafSvcNotice()}
          ${data.caf_configured && !svcDown ? `<label class="ri-caf-lgpd"><input type="checkbox" data-caf-consent="${c.id}"><span>Confirmo autorização do titular (LGPD) para atualizar esta consulta.</span></label>
          <button type="button" class="ri-btn is-sm" data-act="consult-caf" data-id="${c.id}" data-force="1" disabled>Atualizar CAF</button>` : ''}
          <div class="ri-caf-err" data-caf-err="${c.id}" role="alert" hidden></div>
        </div></div>`;
    }
    if (caf && caf.status === 'nao_encontrado') {
      return `<div class="ri-bl"><h4>CAF — Agricultura Familiar</h4>
        <div class="ri-caf">
          <div class="ri-caf-head"><b>Sem inscrição no CAF</b><span class="ri-pill">Não encontrado</span></div>
          <div class="ri-caf-meta">CPF ${esc(caf.cpf_masked || '')} consultado em ${esc(caf.consulted_at || '')}${caf.from_cache ? ' · em cache' : ''}.</div>
          ${cafSvcNotice()}
          ${data.caf_configured && !svcDown ? `<label class="ri-caf-lgpd"><input type="checkbox" data-caf-consent="${c.id}"><span>Confirmo autorização do titular (LGPD) para consultar novamente.</span></label>
          <button type="button" class="ri-btn is-sm" data-act="consult-caf" data-id="${c.id}" data-force="1" disabled>Consultar novamente</button>` : ''}
          <div class="ri-caf-err" data-caf-err="${c.id}" role="alert" hidden></div>
        </div></div>`;
    }
    if (!data.caf_configured) {
      return `<div class="ri-bl"><h4>CAF — Agricultura Familiar</h4><div class="ri-mini-none">Consulta automática ao CAF não ativada neste ambiente.</div></div>`;
    }
    const badge = svcDown ? '<span class="ri-pill is-err">Indisponível</span>'
      : (cafSvc && cafSvc.status === 'instavel') ? '<span class="ri-pill is-warn">Instável</span>'
      : '<span class="ri-pill is-info">Sob demanda</span>';
    return `<div class="ri-bl"><h4>CAF — Agricultura Familiar</h4>
      <div class="ri-caf">
        <div class="ri-caf-head"><b>Consulta oficial (MDA)</b>${badge}</div>
        ${cafSvcNotice()}
        ${svcDown ? '' : `<label class="ri-caf-lgpd"><input type="checkbox" data-caf-consent="${c.id}"><span>Confirmo que possuo autorização do titular (LGPD) para consultar o CPF no CAF/MDA.</span></label>
        <button type="button" class="ri-btn is-sm is-primary" data-act="consult-caf" data-id="${c.id}" disabled>Consultar CAF (MDA)</button>`}
        <div class="ri-caf-err" data-caf-err="${c.id}" role="alert" hidden></div>
      </div></div>`;
  };
  const ibamaBlock = (c) => {
    const digits = String(c.document || '').replace(/\D+/g, '');
    if (digits.length !== 11 && digits.length !== 14) {
      return `<div class="ri-bl"><h4>IBAMA — Embargos e CNE</h4><div class="ri-mini-none">Informe o CPF ou CNPJ do cliente para consultar embargos no IBAMA.</div></div>`;
    }
    const free = c._ibamaFree;
    const cne = c.ibama_cne;
    const balance = Number(data.credits_balance || 0);
    const cost = Math.max(1, Number(data.ibama_cne_cost || 1));
    const hasCredits = balance >= cost;
    const costLabel = plural(cost, 'crédito', 'créditos');
    const balLabel = plural(balance, 'crédito disponível', 'créditos disponíveis');

    let freeHtml = '';
    if (free) {
      const ok = free.status === 'nada_consta';
      const pill = ok ? '<span class="ri-pill is-ok">Nada consta</span>'
        : `<span class="ri-pill is-err">${plural(free.total || 0, 'embargo', 'embargos')}</span>`;
      const items = (free.embargos || []).slice(0, 4).map((em) => {
        const meta = [em.municipio && em.uf ? `${em.municipio}/${em.uf}` : (em.municipio || em.uf), em.area_embargada_ha ? `${Number(em.area_embargada_ha).toLocaleString('pt-BR', { maximumFractionDigits: 2 })} ha` : '', em.dat_embargo].filter(Boolean).join(' · ');
        return `<div class="ri-caf-meta" style="color:var(--ri-ink)"><b>TAD ${esc(em.num_tad || '—')}</b>${meta ? ` · ${esc(meta)}` : ''}${em.descricao ? `<br><span style="color:var(--ri-sub)">${esc(em.descricao.slice(0, 120))}</span>` : ''}</div>`;
      }).join('');
      freeHtml = `<div class="ri-caf-head"><b>Triagem gratuita</b>${pill}</div>
        ${items}
        <div class="ri-caf-meta">${esc(free.summary || 'Consulta indicativa · base pública IBAMA · 0 créditos.')}</div>`;
    } else {
      freeHtml = `<div class="ri-caf-head"><b>Triagem gratuita</b><span class="ri-pill is-ok">0 créditos</span></div>
        <div class="ri-caf-meta">Consulta direta na base pública do IBAMA (PAMGIA) por ${digits.length === 14 ? 'CNPJ' : 'CPF'}.</div>`;
    }

    let cneHtml = '';
    if (cne) {
      const isNeg = cne.status === 'negativa';
      const pill = isNeg ? '<span class="ri-pill is-ok">Negativa</span>' : '<span class="ri-pill is-err">Constam embargos</span>';
      const showInt = cne.interessado && String(cne.interessado).trim().toUpperCase() !== 'N/A';
      const originLabel = cne.manual_upload ? 'anexada manualmente · 0 créditos' : (cne.from_cache ? 'em cache' : 'via Infosimples');
      cneHtml = `<div class="ri-caf-head" style="margin-top:8px;padding-top:8px;border-top:1px solid var(--ri-line2)"><b>CNE oficial (PDF)</b>${pill}</div>
        <div class="ri-kvs">
          ${cne.numero_certidao ? kv('Nº Certidão', copyBtn(cne.numero_certidao, 'número da CNE'), true) : ''}
          ${kv('Emissão', cne.emissao_data || '—')}
          ${kv('Validade', cne.validade_data || '—')}
          ${showInt ? kv('Interessado', cne.interessado) : ''}
        </div>
        ${cne.mensagem ? `<div class="ri-caf-meta">${esc(cne.mensagem)}</div>` : ''}
        <div class="ri-caf-meta">${cne.manual_upload ? 'Anexada' : 'Emitida'} em ${esc(cne.consulted_at || '')} · ${originLabel}${data.ibama_cne_configured ? ` · ${balLabel}` : ''}</div>
        ${cne.has_pdf ? `<a class="ri-btn is-sm is-primary" href="/sisgeo/clientes/${c.id}/ibama/cne/pdf" download>${ic('down', 15)}Baixar CNE oficial (PDF)</a>` : ''}`;
    } else {
      cneHtml = `<div class="ri-caf-head" style="margin-top:8px;padding-top:8px;border-top:1px solid var(--ri-line2)"><b>CNE oficial (PDF)</b><span class="ri-pill is-ok">Grátis ou ${esc(costLabel)}</span></div>
        <div class="ri-caf-meta">Emita grátis no portal oficial do IBAMA e anexe o PDF aqui (0 créditos)${data.ibama_cne_configured ? `, ou emita em 1 clique usando créditos (saldo: <b>${esc(balLabel)}</b>).` : '.'}</div>`;
    }

    const manualControls = `<div style="display:flex;flex-wrap:wrap;gap:6px;margin-top:4px">
        <button type="button" class="ri-btn is-sm" data-act="ibama-portal" data-id="${c.id}">Emitir grátis no IBAMA</button>
        <button type="button" class="ri-btn is-sm" data-act="ibama-upload-pick" data-id="${c.id}">${cne && cne.has_pdf ? 'Substituir PDF' : 'Anexar PDF da CNE'}</button>
        <input type="file" accept="application/pdf,.pdf" data-ibama-file="${c.id}" hidden>
      </div>`;

    let emitControls = '';
    if (data.ibama_cne_configured) {
      if (!hasCredits) {
        emitControls = `<div class="ri-caf-meta" style="margin-top:4px">Emissão automática em 1 clique requer ${esc(costLabel)} (saldo atual: ${esc(balLabel)}). Você pode usar o botão <b>Emitir grátis no IBAMA</b> acima sem custo.</div>`;
      } else {
        const btnTxt = cne ? `Atualizar em 1 clique (${costLabel})` : `Emitir em 1 clique (PDF · ${costLabel})`;
        emitControls = `<label class="ri-caf-lgpd"><input type="checkbox" data-ibama-consent="${c.id}"><span>Confirmo autorização do titular (LGPD) e o uso de ${esc(costLabel)} para emissão automática.</span></label>
          <button type="button" class="ri-btn is-sm${cne ? '' : ' is-primary'}" data-act="ibama-cne" data-id="${c.id}"${cne ? ' data-force="1"' : ''} disabled>${esc(btnTxt)}</button>`;
      }
    }

    return `<div class="ri-bl"><h4>IBAMA — Embargos e CNE</h4>
      <div class="ri-caf" data-ibama-box="${c.id}">
        ${freeHtml}
        <button type="button" class="ri-btn is-sm" data-act="ibama-free" data-id="${c.id}">${free ? 'Refazer triagem gratuita' : 'Triagem gratuita (IBAMA)'}</button>
        ${cneHtml}
        ${manualControls}
        ${emitControls}
        <div class="ri-caf-err" data-ibama-err="${c.id}" role="alert" hidden></div>
      </div></div>`;
  };
  const sideClient = (c) => {
    const props = data.properties.filter((p) => p.client_id === c.id);
    const reps = data.reports.filter((r) => r.client_id === c.id);
    return `<div class="ri-fixo">${head(esc(initials(c.name)), 'is-user', c.name, c.document_label || 'Sem CPF/CNPJ')}
      <div class="ri-acts">
        <a class="ri-btn is-primary" href="/sisgeo/imoveis/novo?cliente=${c.id}">${ic('plus', 17, 2.2)}Novo imóvel deste cliente</a>
        <button type="button" class="ri-btn" data-act="edit-client" data-id="${c.id}">${ic('edit', 16)}Editar</button>
        <a class="ri-btn" href="/sisgeo/laudos?cliente=${c.id}">${ic('doc', 16)}Laudos</a>
      </div></div>
      <div class="ri-kvs">
        ${kv('CPF/CNPJ', c.document_label ? copyBtn(c.document_label, 'documento') : '', true)}
        ${kv('Telefone', c.phone ? `<a href="tel:${esc(c.phone.replace(/[^\d+]/g, ''))}">${esc(c.phone)}</a>` : '', true)}
        ${kv('Endereço', c.address_label ? copyBtn(c.address_label, 'endereço') : '', true)}
        ${kv('E-mail', c.email ? `<a href="mailto:${esc(c.email)}">${esc(c.email)}</a>` : '', true)}
      </div>
      ${c.notes ? `<div class="ri-note">${esc(c.notes)}</div>` : ''}
      ${cafBlock(c)}
      ${ibamaBlock(c)}
      <p class="ri-sec">Imóveis <span>${props.length}</span></p>
      ${props.length ? `<div class="ri-mini">${props.map((p) => `<button type="button" class="ri-mini-it" data-act="go-prop" data-id="${p.id}"><span><b>${esc(p.name)}</b><small>${esc([p.location, p.has_geometry ? p.area_label : 'Sem perímetro'].filter(Boolean).join(' · '))}</small></span><span class="ri-ib is-plain" style="flex:none">${ic('chev', 17)}</span></button>`).join('')}</div>` : '<div class="ri-mini-none">Nenhum imóvel deste cliente.</div>'}
      <p class="ri-sec">Laudos <span>${reps.length}</span></p>
      ${miniReports(reps)}
      <button type="button" class="ri-link is-danger" data-act="del-client" data-id="${c.id}">${ic('trash', 16)}Excluir cliente</button>`;
  };
  const sideReport = (r) => `<div class="ri-fixo">${head(ic('doc', 22), 'is-doc', r.property_name || 'Imóvel sem nome', `Laudo nº ${r.number} · ${r.created_at}`)}
      <div class="ri-acts">
        <a class="ri-btn is-primary" href="/sisgeo/laudos/${r.id}/pdf" download>${ic('down', 17)}Baixar PDF</a>
        <a class="ri-btn" href="/sisgeo/laudos/${r.id}/pdf?ver=1" target="_blank" rel="noopener">${ic('eye', 16)}Ver</a>
        ${r.has_geometry ? `<a class="ri-btn" href="/sisgeo?laudo=${r.id}">${ic('map', 16)}Reabrir no mapa</a>` : ''}
      </div></div>
      <div class="ri-kvs">
        ${kv('Fazenda', r.property_id ? `<a href="/sisgeo/imoveis?imovel=${r.property_id}">${esc(r.property_name)}</a>` : r.property_name, !!r.property_id)}
        ${kv('Cliente', r.client_name || 'Sem cliente')}
        ${kv('Município', r.location)}
        ${kv('Área', r.area_ha != null ? r.area_label : '')}
        ${kv('Finalidade', r.purpose)}
        ${kv('CAR', r.car_number ? copyBtn(r.car_number, 'número do CAR') : '', true)}
        ${kv('Emitido em', r.created_at)}
      </div>
      <button type="button" class="ri-link is-danger" data-act="del-report" data-id="${r.id}">${ic('trash', 16)}Excluir laudo</button>`;

  function renderSide() {
    const s = ui.sel;
    const item = s && byId({ prop: data.properties, client: data.clients, report: data.reports }[s.kind] || [], s.id);
    const html = item ? { prop: sideProp, client: sideClient, report: sideReport }[s.kind](item)
      : `<div class="ri-side-empty">${{ report: 'Escolha um laudo na lista para ver os detalhes.', client: 'Escolha um cliente na lista para ver os imóveis e laudos dele.', prop: 'Escolha um imóvel na lista para ver os detalhes.' }[kind()]}</div>`;
    if (reduce || !wide()) { sideIn.innerHTML = html; temMais(); return; }
    sideIn.classList.add('is-swap');
    setTimeout(() => { sideIn.innerHTML = html; sideIn.classList.remove('is-swap'); sideIn.scrollTop = 0; temMais(); }, 90);
  }
  // sem barra de rolagem: um esmaecido no pé mostra que a ficha continua
  // e uma linha sob o cabeçalho, que fica fixo, mostra que há conteúdo por trás dele
  function temMais() {
    sideIn.classList.toggle('is-mais', sideIn.scrollHeight - sideIn.clientHeight - sideIn.scrollTop > 4);
    sideIn.classList.toggle('is-rolou', sideIn.scrollTop > 2);
  }
  sideIn.addEventListener('scroll', temMais, { passive: true });

  // menu de três pontinhos: fecha ao clicar fora, com Esc e ao escolher
  const fechaMenu = (foco) => {
    const b = sideIn.querySelector('[data-menu-b][aria-expanded="true"]');
    if (!b) return false;
    const p = b.nextElementSibling;
    b.setAttribute('aria-expanded', 'false');
    p.classList.remove('is-on');
    setTimeout(() => { if (b.getAttribute('aria-expanded') === 'false') p.hidden = true; }, reduce ? 0 : 150);
    if (foco) b.focus({ preventScroll: true });
    return true;
  };
  document.addEventListener('click', (e) => {
    const b = e.target.closest('[data-menu-b]');
    const abre = b && b.getAttribute('aria-expanded') !== 'true';
    if (!e.target.closest('[data-menu-p] hr')) fechaMenu();
    if (!abre) return;
    const p = b.nextElementSibling;
    b.setAttribute('aria-expanded', 'true');
    p.hidden = false;
    p.getBoundingClientRect();
    p.classList.add('is-on');
    if (!e.detail) p.querySelector('[role=menuitem]').focus({ preventScroll: true }); // aberto pelo teclado
  });
  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape' && fechaMenu(true)) { e.stopImmediatePropagation(); return; }
    const p = e.target.closest && e.target.closest('[data-menu-p]');
    if (!p || !['ArrowDown', 'ArrowUp'].includes(e.key)) return;
    e.preventDefault();
    const it = [...p.querySelectorAll('[role=menuitem]')];
    it[(it.indexOf(document.activeElement) + (e.key === 'ArrowDown' ? 1 : -1) + it.length) % it.length].focus();
  });
  const openSheet = () => {
    if (wide()) return;
    sideLast = document.activeElement;
    sideOpen = true;
    sideIn.scrollTop = 0;
    sideScrim.hidden = false;
    requestAnimationFrame(() => { temMais(); side.classList.add('is-open'); sideScrim.classList.add('is-on'); });
    setTimeout(() => { const x = sideIn.querySelector('[data-side-close]'); if (x) x.focus({ preventScroll: true }); }, 60);
  };
  const closeSheet = () => {
    if (!sideOpen) return;
    sideOpen = false;
    side.classList.remove('is-open');
    sideScrim.classList.remove('is-on');
    setTimeout(() => { sideScrim.hidden = true; }, reduce ? 0 : 220);
    if (sideLast && document.contains(sideLast)) sideLast.focus({ preventScroll: true });
  };
  sideScrim.addEventListener('click', closeSheet);
  const select = (k, id, sheet = true) => {
    ui.sel = { kind: k, id };
    $$('[data-row]').forEach((r) => r.classList.toggle('is-on', r.dataset.row === k && Number(r.dataset.id) === id));
    renderSide();
    if (sheet) openSheet();
  };
  list.addEventListener('click', (e) => {
    if (e.target.closest('[data-stop]')) return;
    const row = e.target.closest('[data-row]');
    if (row) select(row.dataset.row, Number(row.dataset.id));
  });
  list.addEventListener('keydown', (e) => {
    const row = e.target.closest('[data-row]');
    if (!row || e.target !== row) return;
    if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); select(row.dataset.row, Number(row.dataset.id)); }
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      e.preventDefault();
      const sib = e.key === 'ArrowDown' ? row.nextElementSibling : row.previousElementSibling;
      if (sib && sib.dataset.row) { sib.focus(); if (wide()) select(sib.dataset.row, Number(sib.dataset.id), false); }
    }
  });
  addEventListener('resize', () => {
    if (wide() && sideOpen) { sideOpen = false; side.classList.remove('is-open'); sideScrim.classList.remove('is-on'); sideScrim.hidden = true; }
    if (wide() && !sideIn.innerHTML) renderList();
    temMais();
  });

  // ------------------------------------------------------------ janelinha flutuante (Document PiP + fallback)
  let pipWinRef = null;
  const splitCityUf = (loc) => {
    const raw = String(loc || '').trim();
    if (!raw) return { city: '', uf: '' };
    const m = raw.match(/^(.*?)\s*[-/,]\s*([A-Za-z]{2})$/);
    if (m) return { city: m[1].trim(), uf: m[2].toUpperCase() };
    return { city: raw, uf: '' };
  };
  const renderHelperDoc = (doc, win, { title, subtitle, footer, items }) => {
    doc.title = title;
    const style = doc.createElement('style');
    style.textContent = `
      *{box-sizing:border-box}
      body{margin:0;font-family:Inter,system-ui,-apple-system,sans-serif;background:#fff;color:#16201A;display:flex;flex-direction:column;min-height:100vh}
      .hd{background:#294127;color:#fff;padding:12px 14px}
      .hd-t{margin:0;font-size:14px;font-weight:700;letter-spacing:-.01em}
      .hd-s{margin:3px 0 0;font-size:11.5px;color:rgba(255,255,255,.8);white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
      .bd{flex:1;padding:6px 14px}
      .it{display:flex;align-items:center;justify-content:space-between;gap:10px;padding:10px 0;border-bottom:1px solid #EEF1ED}
      .it:last-child{border-bottom:0}
      .it-tx{min-width:0}
      .it-l{font-size:11px;font-weight:600;color:#5B6660;text-transform:uppercase;letter-spacing:.03em}
      .it-v{margin-top:2px;font-size:14px;font-weight:600;color:#16201A;font-variant-numeric:tabular-nums;word-break:break-word}
      .cp{flex:none;min-height:32px;padding:0 12px;border:0;border-radius:9px;background:#446A36;color:#fff;font:600 12.5px/1 Inter,system-ui,sans-serif;cursor:pointer;transition:background-color .15s,color .15s}
      .cp:hover{background:#3A5C2E}
      .cp.is-ok{background:#E6F4E2;color:#1F7A3A}
      .ft{padding:9px 14px;background:#F6F8F5;border-top:1px solid #EEF1ED;font-size:11px;color:#5B6660;text-align:center}
    `;
    doc.head.innerHTML = '';
    doc.head.appendChild(style);
    const rowsHtml = items.map((it, idx) => `
      <div class="it">
        <div class="it-tx"><div class="it-l">${esc(it.label)}</div><div class="it-v">${esc(it.display)}</div></div>
        <button type="button" class="cp" data-cp="${idx}">Copiar</button>
      </div>`).join('');
    doc.body.innerHTML = `
      <div class="hd"><p class="hd-t">${esc(title)}</p><p class="hd-s">${esc(subtitle)}</p></div>
      <div class="bd">${rowsHtml || '<div class="it"><div class="it-v" style="color:#5B6660;font-weight:500">Cadastre o documento ou código INCRA para copiar daqui.</div></div>'}</div>
      <div class="ft">${esc(footer)}</div>`;
    doc.body.addEventListener('click', (ev) => {
      const btn = ev.target.closest('[data-cp]');
      if (!btn) return;
      const item = items[Number(btn.dataset.cp)];
      if (!item) return;
      const val = String(item.copy || '');
      const done = () => {
        btn.textContent = 'Copiado ✓';
        btn.classList.add('is-ok');
        setTimeout(() => { btn.textContent = 'Copiar'; btn.classList.remove('is-ok'); }, 1800);
      };
      const copyApi = (win.navigator && win.navigator.clipboard) || navigator.clipboard;
      if (copyApi && copyApi.writeText) {
        copyApi.writeText(val).then(done).catch(() => {
          try {
            const ta = doc.createElement('textarea');
            ta.value = val; ta.style.position = 'fixed'; ta.style.opacity = '0';
            doc.body.appendChild(ta); ta.select(); doc.execCommand('copy'); ta.remove();
            done();
          } catch {}
        });
      }
    });
  };
  const openFloatingHelper = async (cfg, portalUrl) => {
    const openPortal = () => {
      if (portalUrl) window.open(portalUrl, '_blank', 'noopener,noreferrer');
    };
    if (!wide() && innerWidth <= 639) {
      openPortal();
      return;
    }
    const height = Math.min(460, Math.max(230, 118 + (cfg.items.length || 1) * 62));
    if (window.documentPictureInPicture && typeof window.documentPictureInPicture.requestWindow === 'function') {
      try {
        if (pipWinRef && !pipWinRef.closed) pipWinRef.close();
        const pipWin = await window.documentPictureInPicture.requestWindow({ width: 340, height });
        pipWinRef = pipWin;
        renderHelperDoc(pipWin.document, pipWin, cfg);
      } catch {
        const pop = window.open('', 'sisgeo_helper_win', `width=350,height=${height},resizable=yes,scrollbars=yes`);
        if (pop) renderHelperDoc(pop.document, pop, cfg);
      }
      // Abre a aba do portal POR ÚLTIMO para que o foco fique na aba do INCRA/IBAMA (e não volte ao SiSGeo)
      openPortal();
      return;
    }
    const pop = window.open('', 'sisgeo_helper_win', `width=350,height=${height},resizable=yes,scrollbars=yes`);
    if (pop) renderHelperDoc(pop.document, pop, cfg);
    openPortal();
  };

  // ------------------------------------------------------------ confirmação
  const dlg = $('[data-ri-dlg]');
  const confirmDel = (title, text) => new Promise((resolve) => {
    $('[data-ri-dlg-t]').textContent = title;
    $('[data-ri-dlg-p]').textContent = text;
    const last = document.activeElement;
    dlg.hidden = false;
    requestAnimationFrame(() => dlg.classList.add('is-on'));
    const yes = $('[data-ri-dlg-yes]');
    const no = $('[data-ri-dlg-no]');
    setTimeout(() => no.focus(), 30);
    const onKey = (e) => { if (e.key === 'Escape') { e.stopImmediatePropagation(); done(false); } };
    function done(v) {
      dlg.classList.remove('is-on');
      setTimeout(() => { dlg.hidden = true; }, reduce ? 0 : 180);
      yes.onclick = null; no.onclick = null; dlg.onclick = null;
      document.removeEventListener('keydown', onKey, true);
      if (last && document.contains(last)) last.focus({ preventScroll: true });
      resolve(v);
    }
    yes.onclick = () => done(true);
    no.onclick = () => done(false);
    dlg.onclick = (e) => { if (e.target === dlg) done(false); };
    document.addEventListener('keydown', onKey, true);
  });
  const runDelete = async (url, title, text) => {
    if (!(await confirmDel(title, text))) return;
    try { const out = await post(url); closeSheet(); ui.sel = null; renderAll(); toast(out.message || 'Excluído.'); } catch (err) { toast(err.message, true); }
  };

  root.addEventListener('click', async (e) => {
    const cp = e.target.closest('[data-copy]');
    if (cp) {
      try {
        await navigator.clipboard.writeText(cp.dataset.copy);
        toast(`${cp.dataset.copyName || 'Texto'}: copiado.`);
        cp.classList.add('is-ok');
        setTimeout(() => cp.classList.remove('is-ok'), 1600);
      } catch { toast('Não consegui copiar. Selecione e copie à mão.', true); }
      return;
    }
    if (e.target.closest('[data-side-close]')) { closeSheet(); return; }
    const a = e.target.closest('[data-act]');
    if (!a) {
      if (e.target.closest('[data-ri-new-client]')) openClient(null);
      return;
    }
    e.preventDefault();
    const id = Number(a.dataset.id);
    const p = byId(data.properties, id);
    const c = byId(data.clients, id);
    const r = byId(data.reports, id);
    switch (a.dataset.act) {
      case 'edit-prop': openPart(a.dataset.part, p, 'buscar' in a.dataset); break;
      case 'edit-client': openClient(c); break;
      case 'go-client':
        closeSheet();
        setTab('clientes');
        ui.sel = { kind: 'client', id };
        renderAll();
        if (!wide()) select('client', id);
        break;
      case 'go-prop':
        closeSheet();
        ui.client = '';
        setTab('imoveis');
        ui.sel = { kind: 'prop', id };
        renderAll();
        if (!wide()) select('prop', id);
        break;
      case 'del-prop':
        runDelete(`/sisgeo/imoveis/${id}/excluir`, `Excluir ${p.name}?`, `O cadastro e o perímetro saem da lista.${p.glebas ? ` ${plural(p.glebas, 'gleba será apagada', 'glebas serão apagadas')} junto.` : ''} ${p.reports ? `${plural(p.reports, 'laudo já salvo continua', 'laudos já salvos continuam')} em Laudos.` : 'Isso não pode ser desfeito.'}`);
        break;
      case 'del-client':
        runDelete(`/sisgeo/clientes/${id}/excluir`, `Excluir ${c.name}?`, c.properties ? `${plural(c.properties, 'imóvel fica', 'imóveis ficam')} sem cliente, mas continuam cadastrados. Os laudos continuam salvos.` : 'O cliente sai da lista. Isso não pode ser desfeito.');
        break;
      case 'del-report':
        runDelete(`/sisgeo/laudos/${id}/excluir`, `Excluir o laudo nº ${r.number}?`, 'O PDF salvo é apagado do SiSFarm. O código de verificação impresso continua válido. Isso não pode ser desfeito.');
        break;
      case 'consult-caf': {
        if (!c || a.disabled) break;
        const box = a.closest('.ri-caf');
        const chk = box && box.querySelector(`[data-caf-consent="${id}"]`);
        const errBox = box && box.querySelector(`[data-caf-err="${id}"]`);
        if (!chk || !chk.checked) {
          if (errBox) { errBox.textContent = 'Marque a autorização do titular (LGPD) antes de consultar.'; errBox.hidden = false; }
          break;
        }
        if (errBox) { errBox.textContent = ''; errBox.hidden = true; }
        const prevTxt = a.textContent;
        a.disabled = true;
        a.textContent = 'Consultando…';
        try {
          const fd = new FormData();
          fd.set('csrf_token', csrf);
          fd.set('client_id', String(id));
          fd.set('consent', '1');
          if (a.dataset.force === '1') fd.set('force', '1');
          const res = await fetch('/sisgeo/caf/consultar', { method: 'POST', body: fd, headers: { Accept: 'application/json' } });
          const out = await res.json().catch(() => ({}));
          if (!res.ok || !out.ok) throw new Error(out.message || 'Não foi possível consultar o CAF agora.');
          c.caf = out.data;
          renderSide();
          toast(out.data.cooldown_notice || (out.data.from_cache ? 'CAF carregado do cache.' : 'CAF consultado com sucesso.'));
        } catch (err) {
          a.disabled = false;
          a.textContent = prevTxt;
          if (errBox) { errBox.textContent = err.message || 'Falha na consulta ao CAF.'; errBox.hidden = false; }
        }
        break;
      }
      case 'ibama-free': {
        if (!c || a.disabled) break;
        const box = a.closest('[data-ibama-box]');
        const errBox = box && box.querySelector(`[data-ibama-err="${id}"]`);
        if (errBox) { errBox.textContent = ''; errBox.hidden = true; }
        const prevTxt = a.textContent;
        a.disabled = true;
        a.textContent = 'Consultando IBAMA…';
        try {
          const fd = new FormData();
          fd.set('csrf_token', csrf);
          fd.set('client_id', String(id));
          const res = await fetch('/sisgeo/ibama/triagem', { method: 'POST', body: fd, headers: { Accept: 'application/json' } });
          const out = await res.json().catch(() => ({}));
          if (!res.ok || !out.ok) throw new Error(out.message || 'Não foi possível consultar o IBAMA agora.');
          c._ibamaFree = out.data;
          renderSide();
          toast(out.data.status === 'nada_consta' ? 'Triagem IBAMA: nada consta (0 créditos).' : `Triagem IBAMA: ${out.data.total} embargo(s) encontrado(s).`);
        } catch (err) {
          a.disabled = false;
          a.textContent = prevTxt;
          if (errBox) { errBox.textContent = err.message || 'Falha na triagem do IBAMA.'; errBox.hidden = false; }
        }
        break;
      }
      case 'ibama-portal': {
        if (!c) break;
        const docDigits = String(c.document || '').replace(/\D+/g, '');
        if (docDigits && navigator.clipboard) {
          navigator.clipboard.writeText(docDigits).catch(() => {});
        }
        const docLabel = docDigits.length === 14 ? 'CNPJ' : 'CPF';
        const items = [];
        if (docDigits) items.push({ label: `${docLabel} do produtor`, display: c.document_label || docDigits, copy: docDigits });
        if (c.name) items.push({ label: 'Nome / Razão social', display: c.name, copy: c.name });
        const url = data.ibama_portal_url || 'https://servicos.ibama.gov.br/ctf/publico/areasembargadas/ConsultaPublicaAreasEmbargadas.php';
        await openFloatingHelper({
          title: 'Dados para a CNE · SiSGeo',
          subtitle: `${c.name || 'Cliente'} · sempre no topo`,
          footer: 'Fica visível sobre a aba do IBAMA · 0 créditos',
          items,
        }, url);
        toast(`${docLabel} copiado! Use a janelinha flutuante sobre o portal do IBAMA.`);
        break;
      }
      case 'ibama-upload-pick': {
        if (!c) break;
        const box = a.closest('[data-ibama-box]');
        const inp = box && box.querySelector(`[data-ibama-file="${id}"]`);
        if (inp) { inp.value = ''; inp.click(); }
        break;
      }
      case 'ccir-portal': {
        if (!p) break;
        const code = String(p.ccir_number || '').replace(/\D+/g, '');
        if (code && navigator.clipboard) {
          navigator.clipboard.writeText(code).catch(() => {});
        }
        const cli = p.client_id ? byId(data.clients, p.client_id) : null;
        const cliDigits = cli ? String(cli.document || '').replace(/\D+/g, '') : '';
        const loc = splitCityUf(p.location);
        const items = [];
        if (p.ccir_number) items.push({ label: 'Código INCRA (13 dígitos)', display: p.ccir_number, copy: code || p.ccir_number });
        if (loc.uf) items.push({ label: 'UF Sede', display: loc.uf, copy: loc.uf });
        if (loc.city) items.push({ label: 'Município Sede', display: loc.city, copy: loc.city });
        if (cliDigits) {
          items.push({
            label: cliDigits.length === 14 ? 'CNPJ do titular' : 'CPF do titular',
            display: cli.document_label || cliDigits,
            copy: cliDigits,
          });
        }
        const url = data.incra_ccir_portal_url || 'https://sncr.serpro.gov.br/ccir/emissao';
        await openFloatingHelper({
          title: 'Dados para o CCIR · SiSGeo',
          subtitle: `${p.name || 'Imóvel'} · sempre no topo`,
          footer: 'Fica visível sobre a aba do INCRA · 0 créditos',
          items,
        }, url);
        toast(code ? 'Código INCRA copiado! Use a janelinha flutuante sobre o portal do SNCR.' : 'Portal do INCRA aberto com a janelinha de dados.');
        break;
      }
      case 'ccir-upload-pick': {
        if (!p) break;
        const box = a.closest('[data-ccir-box]');
        const inp = box && box.querySelector(`[data-ccir-file="${id}"]`);
        if (inp) { inp.value = ''; inp.click(); }
        break;
      }
      case 'ibama-cne': {
        if (!c || a.disabled) break;
        const box = a.closest('[data-ibama-box]');
        const chk = box && box.querySelector(`[data-ibama-consent="${id}"]`);
        const errBox = box && box.querySelector(`[data-ibama-err="${id}"]`);
        if (!chk || !chk.checked) {
          if (errBox) { errBox.textContent = 'Marque a autorização do titular (LGPD) antes de emitir a CNE.'; errBox.hidden = false; }
          break;
        }
        if (errBox) { errBox.textContent = ''; errBox.hidden = true; }
        const prevTxt = a.textContent;
        a.disabled = true;
        a.textContent = 'Emitindo CNE…';
        try {
          const fd = new FormData();
          fd.set('csrf_token', csrf);
          fd.set('client_id', String(id));
          fd.set('consent', '1');
          if (a.dataset.force === '1') fd.set('force', '1');
          const res = await fetch('/sisgeo/ibama/cne/emitir', { method: 'POST', body: fd, headers: { Accept: 'application/json' } });
          const out = await res.json().catch(() => ({}));
          if (!res.ok || !out.ok) throw new Error(out.message || 'Não foi possível emitir a CNE agora.');
          c.ibama_cne = out.data;
          if (typeof out.data.credits_balance === 'number') data.credits_balance = out.data.credits_balance;
          renderSide();
          toast(out.data.from_cache ? 'CNE carregada do cache (0 créditos).' : 'CNE oficial emitida com sucesso.');
        } catch (err) {
          a.disabled = false;
          a.textContent = prevTxt;
          if (errBox) { errBox.textContent = err.message || 'Falha na emissão da CNE.'; errBox.hidden = false; }
        }
        break;
      }
      default:
    }
  });
  root.addEventListener('change', (e) => {
    const chk = e.target.closest('[data-caf-consent]');
    if (chk) {
      const box = chk.closest('.ri-caf');
      const btn = box && box.querySelector('[data-act="consult-caf"]');
      if (btn) btn.disabled = !chk.checked;
      return;
    }
    const ibChk = e.target.closest('[data-ibama-consent]');
    if (ibChk) {
      const box = ibChk.closest('[data-ibama-box]');
      const btn = box && box.querySelector('[data-act="ibama-cne"]');
      if (btn) btn.disabled = !ibChk.checked;
      return;
    }
    const ibFile = e.target.closest('[data-ibama-file]');
    if (ibFile && ibFile.files && ibFile.files[0]) {
      const id = Number(ibFile.dataset.ibamaFile);
      const c = byId(data.clients, id);
      if (!c) return;
      const box = ibFile.closest('[data-ibama-box]');
      const errBox = box && box.querySelector(`[data-ibama-err="${id}"]`);
      const pickBtn = box && box.querySelector('[data-act="ibama-upload-pick"]');
      if (errBox) { errBox.textContent = ''; errBox.hidden = true; }
      const prevTxt = pickBtn ? pickBtn.textContent : '';
      if (pickBtn) { pickBtn.disabled = true; pickBtn.textContent = 'Enviando PDF…'; }
      const fd = new FormData();
      fd.set('csrf_token', csrf);
      fd.set('client_id', String(id));
      fd.set('arquivo', ibFile.files[0]);
      fetch('/sisgeo/ibama/cne/upload', { method: 'POST', body: fd, headers: { Accept: 'application/json' } })
        .then((res) => res.json().catch(() => ({})).then((out) => ({ ok: res.ok && out.ok, out })))
        .then(({ ok, out }) => {
          if (!ok) throw new Error((out && out.message) || 'Não foi possível anexar o PDF da CNE.');
          c.ibama_cne = out.data;
          renderSide();
          toast('PDF da CNE anexado com sucesso (0 créditos).');
        })
        .catch((err) => {
          if (pickBtn) { pickBtn.disabled = false; pickBtn.textContent = prevTxt; }
          if (errBox) { errBox.textContent = err.message || 'Falha ao anexar o PDF da CNE.'; errBox.hidden = false; }
        });
      return;
    }
    const ccirFile = e.target.closest('[data-ccir-file]');
    if (ccirFile && ccirFile.files && ccirFile.files[0]) {
      const id = Number(ccirFile.dataset.ccirFile);
      const p = byId(data.properties, id);
      if (!p) return;
      const box = ccirFile.closest('[data-ccir-box]');
      const errBox = box && box.querySelector(`[data-ccir-err="${id}"]`);
      const pickBtn = box && box.querySelector('[data-act="ccir-upload-pick"]');
      if (errBox) { errBox.textContent = ''; errBox.hidden = true; }
      const prevTxt = pickBtn ? pickBtn.textContent : '';
      if (pickBtn) { pickBtn.disabled = true; pickBtn.textContent = 'Enviando PDF…'; }
      const fd = new FormData();
      fd.set('csrf_token', csrf);
      fd.set('arquivo', ccirFile.files[0]);
      fetch(`/sisgeo/imoveis/${id}/ccir/upload`, { method: 'POST', body: fd, headers: { Accept: 'application/json' } })
        .then((res) => res.json().catch(() => ({})).then((out) => ({ ok: res.ok && out.ok, out })))
        .then(({ ok, out }) => {
          if (!ok) throw new Error((out && out.message) || 'Não foi possível anexar o PDF do CCIR.');
          p.ccir_doc = out.data;
          renderSide();
          toast('PDF do CCIR anexado com sucesso (0 créditos).');
        })
        .catch((err) => {
          if (pickBtn) { pickBtn.disabled = false; pickBtn.textContent = prevTxt; }
          if (errBox) { errBox.textContent = err.message || 'Falha ao anexar o PDF do CCIR.'; errBox.hidden = false; }
        });
    }
  });

  document.addEventListener('keydown', (e) => { if (e.key === 'Escape' && dlg.hidden) closeSheet(); });

  // ------------------------------------------------------------ cliente (janela em sisgeo_imovel.js)
  function openClient(c) {
    window.SisgeoImovel.abrir('cliente', {
      csrf, cliente: c,
      aoSalvar: (out) => {
        data = { ...data, ...out.data };
        ui.sel = { kind: 'client', id: out.id };
        renderAll(); toast(out.message || 'Cliente salvo.');
      },
    });
  }

  // abre já no item pedido pela URL (?imovel=ID na página de Imóveis)
  if (VIEW === 'imoveis' && ui.prop && byId(data.properties, ui.prop)) { ui.sel = { kind: 'prop', id: Number(ui.prop) }; ui.prop = ''; }
  if (VIEW === 'imoveis') setTab(ui.tab);
  renderAll();
  if (VIEW === 'imoveis' && params.get('salvo') && ui.sel) {
    toast('Imóvel salvo.');
    history.replaceState(null, '', `/sisgeo/imoveis?imovel=${ui.sel.id}`);
    if (!wide()) select('prop', ui.sel.id);
  }
})();
