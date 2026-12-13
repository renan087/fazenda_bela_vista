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
    chev: 'm9 6 6 6-6 6',
  };
  const ic = (k, s = 18, sw = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${sw}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  const byId = (list, id) => list.find((x) => String(x.id) === String(id));

  // ------------------------------------------------------------ avisos
  const toastEl = $('[data-ri-toast]');
  let toastT;
  // arquivo solto fora da área de envio não abre no navegador (perderia o formulário)
  document.addEventListener('dragover', (e) => { if (e.dataTransfer && [...e.dataTransfer.types].includes('Files')) e.preventDefault(); });
  document.addEventListener('drop', (e) => { if (!e.target.closest || !e.target.closest('[data-ri-drop]')) e.preventDefault(); });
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
        prop: empty('home', 'Nenhum imóvel cadastrado', 'Cadastre a fazenda com o número do CAR ou o arquivo do mapa. Depois é só tocar em analisar.', '<button type="button" class="ri-btn is-primary" data-ri-new-prop>Novo imóvel</button>'),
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

  const sideProp = (p) => {
    const reps = data.reports.filter((r) => r.property_id === p.id);
    const canGo = p.has_geometry || p.car_number;
    const per = p.has_geometry ? `<span class="ri-pill is-ok">${ic('check', 12, 2.6)}Perímetro salvo</span>` : '<span class="ri-pill is-warn">Sem perímetro</span>';
    return `${head(esc(initials(p.name)), '', p.name, p.location || 'Município não informado')}
      <div>${per}</div>
      <div class="ri-acts">
        ${canGo ? `<a class="ri-btn is-primary" href="/sisgeo?imovel=${p.id}">${ic('map', 17)}Analisar no mapa</a>` : `<button type="button" class="ri-btn is-primary" data-act="edit-prop" data-id="${p.id}">${ic('up', 17)}Informar o perímetro</button>`}
        <button type="button" class="ri-btn" data-act="edit-prop" data-id="${p.id}">${ic('edit', 16)}Editar</button>
        <a class="ri-btn" href="/sisgeo/laudos?imovel=${p.id}">${ic('doc', 16)}Laudos</a>
      </div>
      <div class="ri-kvs">
        ${p.analysis ? kv('Última análise', `${p.analysis.date}${p.analysis.fresh ? '' : ' · será refeita ao abrir'}`) : ''}
        ${kv('Cliente', p.client_name ? `<a href="#" data-act="go-client" data-id="${p.client_id}">${esc(p.client_name)}</a>` : '<span style="color:var(--ri-mut);font-weight:500">Sem cliente</span>', true)}
        ${kv('Área', p.area_ha ? fmtHa(p.area_ha) : '')}
        ${kv('CAR', p.car_number ? copyBtn(p.car_number, 'número do CAR') : '', true)}
        ${kv('Matrícula', p.registration)}
        ${kv('Perímetro de', p.geometry_source)}
      </div>
      ${p.notes ? `<div class="ri-note">${esc(p.notes)}</div>` : ''}
      <p class="ri-sec">Laudos <span>${reps.length}</span></p>
      ${miniReports(reps)}
      <button type="button" class="ri-link is-danger" data-act="del-prop" data-id="${p.id}">${ic('trash', 16)}Excluir imóvel</button>`;
  };
  const sideClient = (c) => {
    const props = data.properties.filter((p) => p.client_id === c.id);
    const reps = data.reports.filter((r) => r.client_id === c.id);
    return `${head(esc(initials(c.name)), 'is-user', c.name, c.document_label || 'Sem CPF/CNPJ')}
      <div class="ri-acts">
        <button type="button" class="ri-btn is-primary" data-act="new-prop-for" data-id="${c.id}">${ic('plus', 17, 2.2)}Novo imóvel deste cliente</button>
        <button type="button" class="ri-btn" data-act="edit-client" data-id="${c.id}">${ic('edit', 16)}Editar</button>
        <a class="ri-btn" href="/sisgeo/laudos?cliente=${c.id}">${ic('doc', 16)}Laudos</a>
      </div>
      <div class="ri-kvs">
        ${kv('CPF/CNPJ', c.document_label ? copyBtn(c.document_label, 'documento') : '', true)}
        ${kv('Telefone', c.phone ? `<a href="tel:${esc(c.phone.replace(/[^\d+]/g, ''))}">${esc(c.phone)}</a>` : '', true)}
        ${kv('E-mail', c.email ? `<a href="mailto:${esc(c.email)}">${esc(c.email)}</a>` : '', true)}
      </div>
      ${c.notes ? `<div class="ri-note">${esc(c.notes)}</div>` : ''}
      <p class="ri-sec">Imóveis <span>${props.length}</span></p>
      ${props.length ? `<div class="ri-mini">${props.map((p) => `<button type="button" class="ri-mini-it" data-act="go-prop" data-id="${p.id}"><span><b>${esc(p.name)}</b><small>${esc([p.location, p.has_geometry ? p.area_label : 'Sem perímetro'].filter(Boolean).join(' · '))}</small></span><span class="ri-ib is-plain" style="flex:none">${ic('chev', 17)}</span></button>`).join('')}</div>` : '<div class="ri-mini-none">Nenhum imóvel deste cliente.</div>'}
      <p class="ri-sec">Laudos <span>${reps.length}</span></p>
      ${miniReports(reps)}
      <button type="button" class="ri-link is-danger" data-act="del-client" data-id="${c.id}">${ic('trash', 16)}Excluir cliente</button>`;
  };
  const sideReport = (r) => `${head(ic('doc', 22), 'is-doc', r.property_name || 'Imóvel sem nome', `Laudo nº ${r.number} · ${r.created_at}`)}
      <div class="ri-acts">
        <a class="ri-btn is-primary" href="/sisgeo/laudos/${r.id}/pdf" download>${ic('down', 17)}Baixar PDF</a>
        <a class="ri-btn" href="/sisgeo/laudos/${r.id}/pdf?ver=1" target="_blank" rel="noopener">${ic('eye', 16)}Ver</a>
        ${r.has_geometry ? `<a class="ri-btn" href="/sisgeo?laudo=${r.id}">${ic('map', 16)}Reabrir no mapa</a>` : ''}
      </div>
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
    if (reduce || !wide()) { sideIn.innerHTML = html; return; }
    sideIn.classList.add('is-swap');
    setTimeout(() => { sideIn.innerHTML = html; sideIn.classList.remove('is-swap'); sideIn.scrollTop = 0; }, 90);
  }
  const openSheet = () => {
    if (wide()) return;
    sideLast = document.activeElement;
    sideOpen = true;
    sideIn.scrollTop = 0;
    sideScrim.hidden = false;
    requestAnimationFrame(() => { side.classList.add('is-open'); sideScrim.classList.add('is-on'); });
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
  });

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
      try { await navigator.clipboard.writeText(cp.dataset.copy); toast('Copiado.'); } catch { toast('Não consegui copiar. Selecione e copie à mão.', true); }
      return;
    }
    if (e.target.closest('[data-side-close]')) { closeSheet(); return; }
    const a = e.target.closest('[data-act]');
    if (!a) {
      if (e.target.closest('[data-ri-new-prop]')) openProp(null);
      else if (e.target.closest('[data-ri-new-client]')) openClient(null);
      return;
    }
    e.preventDefault();
    const id = Number(a.dataset.id);
    const p = byId(data.properties, id);
    const c = byId(data.clients, id);
    const r = byId(data.reports, id);
    switch (a.dataset.act) {
      case 'edit-prop': openProp(p); break;
      case 'edit-client': openClient(c); break;
      case 'new-prop-for': openProp(null, { client_id: id }); break;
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
        runDelete(`/sisgeo/imoveis/${id}/excluir`, `Excluir ${p.name}?`, p.reports ? `O cadastro e o perímetro saem da lista. ${plural(p.reports, 'laudo já salvo continua', 'laudos já salvos continuam')} em Laudos.` : 'O cadastro e o perímetro saem da lista. Isso não pode ser desfeito.');
        break;
      case 'del-client':
        runDelete(`/sisgeo/clientes/${id}/excluir`, `Excluir ${c.name}?`, c.properties ? `${plural(c.properties, 'imóvel fica', 'imóveis ficam')} sem cliente, mas continuam cadastrados. Os laudos continuam salvos.` : 'O cliente sai da lista. Isso não pode ser desfeito.');
        break;
      case 'del-report':
        runDelete(`/sisgeo/laudos/${id}/excluir`, `Excluir o laudo nº ${r.number}?`, 'O PDF salvo é apagado do SiSFarm. O código de verificação impresso continua válido. Isso não pode ser desfeito.');
        break;
      default:
    }
  });

  // ------------------------------------------------------------ gaveta de formulário
  const panel = $('[data-ri-panel]');
  const scrim = $('[data-ri-scrim]');
  const form = $('[data-ri-form]');
  const pBody = $('[data-ri-p-body]');
  const saveBtn = $('[data-ri-save]');
  let pState = null;
  let pLast = null;
  const openPanel = () => {
    if (panel.hidden) {
      pLast = document.activeElement;
      panel.hidden = false; scrim.hidden = false;
      requestAnimationFrame(() => { panel.classList.add('is-on'); scrim.classList.add('is-on'); });
    }
    pBody.scrollTop = 0;
    setTimeout(() => { const f = pBody.querySelector('input:not([type=file]):not([type=checkbox]),select'); if (f) f.focus(); }, 80);
  };
  const closePanel = () => {
    if (panel.hidden || saveBtn.disabled) return;
    if (pState && pState.kind === 'client' && pState.back) { pState.back(); return; }
    panel.classList.remove('is-on'); scrim.classList.remove('is-on');
    setTimeout(() => { panel.hidden = true; scrim.hidden = true; }, reduce ? 0 : 240);
    pState = null;
    if (pLast && document.contains(pLast)) pLast.focus({ preventScroll: true });
  };
  $$('[data-ri-close]').forEach((b) => b.addEventListener('click', closePanel));
  scrim.addEventListener('click', closePanel);
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape' || !dlg.hidden) return;
    if (!panel.hidden) { closePanel(); return; }
    closeSheet();
  });
  const setPanelError = (msg) => {
    let el = pBody.querySelector('.ri-error');
    if (!msg) { if (el) el.remove(); return; }
    if (!el) { el = document.createElement('div'); el.className = 'ri-error'; el.setAttribute('role', 'alert'); pBody.prepend(el); }
    el.textContent = msg;
    pBody.scrollTop = 0;
  };
  const busy = (on, label) => { saveBtn.disabled = on; saveBtn.textContent = on ? 'Salvando…' : label; };
  const field = (name, label, value, attrs = '', req = false) => `<div class="ri-field"><label for="ri-${name}">${esc(label)}${req ? ' <i>*</i>' : ''}</label>
    <input class="ri-in" id="ri-${name}" name="${name}" value="${esc(value || '')}" ${attrs}></div>`;
  const UFS = ['AC', 'AL', 'AP', 'AM', 'BA', 'CE', 'DF', 'ES', 'GO', 'MA', 'MT', 'MS', 'MG', 'PA', 'PB', 'PR', 'PE', 'PI', 'RJ', 'RN', 'RS', 'RO', 'RR', 'SC', 'SP', 'SE', 'TO'];
  const FILE_TXT = 'Arraste o arquivo do mapa aqui ou toque para escolher (KML, KMZ, GeoJSON ou .zip)';
  const FILE_OK = /\.(kml|kmz|geojson|json|zip)$/i;
  const splitLocation = (text) => {
    const t = String(text || '').trim();
    const m = t.match(/^(.*?)[\s,·\-/|(]+([A-Za-z]{2})\)?$/);
    if (m && UFS.includes(m[2].toUpperCase())) return { uf: m[2].toUpperCase(), city: m[1].trim() };
    if (UFS.includes(t.toUpperCase())) return { uf: t.toUpperCase(), city: '' };
    return { uf: '', city: t };
  };
  const joinLocation = (uf, city) => [String(city || '').trim(), uf].filter(Boolean).join(', ');
  const cityCache = {};
  const loadCities = async (uf, list) => {
    list.innerHTML = '';
    if (!uf) return;
    try {
      if (!cityCache[uf]) {
        const res = await fetch(`/sisgeo/municipios?uf=${encodeURIComponent(uf)}`, { credentials: 'same-origin' });
        cityCache[uf] = res.ok ? ((await res.json()).municipalities || []) : [];
      }
      list.innerHTML = cityCache[uf].map((c) => `<option value="${esc(c)}"></option>`).join('');
    } catch { /* sem a lista, o município continua livre para digitar */ }
  };
  const clientOptions = (sel) => `<option value="">Sem cliente</option>${data.clients.map((c) => `<option value="${c.id}"${String(c.id) === String(sel || '') ? ' selected' : ''}>${esc(c.name)}</option>`).join('')}`;
  const readForm = () => {
    const out = {};
    Array.from(form.elements).forEach((el) => {
      if (!el.name || el.type === 'file') return;
      out[el.name] = el.type === 'checkbox' ? (el.checked ? '1' : '') : el.value;
    });
    return out;
  };

  let propDraft = null;
  function openProp(p, keep) {
    const v = { ...(p || {}), ...(keep || {}) };
    pState = { kind: 'prop', id: p ? p.id : (keep && keep.id) || null };
    $('[data-ri-p-title]').textContent = pState.id ? 'Editar imóvel' : 'Novo imóvel';
    $('[data-ri-p-sub]').textContent = pState.id ? 'Mudanças valem para as próximas análises.' : 'Com o perímetro salvo, a análise abre com um toque.';
    const src = byId(data.properties, pState.id) || {};
    const per = src.has_geometry
      ? `<div class="ri-per"><span class="ic">${ic('check', 18, 2.4)}</span><div><b>Perímetro salvo · ${esc(src.area_label)}</b><span>${esc(src.geometry_source || 'Mapa do imóvel')}</span></div></div>`
      : `<div class="ri-per is-none"><span class="ic">${ic('alert', 18)}</span><div><b>Ainda sem perímetro</b><span>Busque pelo CAR ou envie o arquivo do mapa.</span></div></div>`;
    const loc = v.uf !== undefined || v.municipio !== undefined ? { uf: v.uf || '', city: v.municipio || '' } : splitLocation(v.location);
    pBody.innerHTML = `
      ${field('name', 'Nome do imóvel', v.name, 'maxlength="160" required placeholder="Ex.: Fazenda Boa Vista" autocomplete="off"', true)}
      <div class="ri-field"><label for="ri-client">Cliente</label>
        <div class="ri-inline"><select class="ri-in" id="ri-client" name="client_id">${clientOptions(v.client_id)}</select>
        <button type="button" class="ri-btn" data-ri-sub-client>${ic('user', 16)}Novo</button></div></div>
      <div class="ri-grid2">
        <div class="ri-field"><label for="ri-uf">Estado</label>
          <select class="ri-in" id="ri-uf" name="uf" data-ri-uf><option value="">Escolha</option>${UFS.map((u) => `<option value="${u}"${u === loc.uf ? ' selected' : ''}>${u}</option>`).join('')}</select></div>
        ${field('municipio', 'Município', loc.city, `maxlength="120" autocomplete="off" list="ri-cities" placeholder="${loc.uf ? 'Digite o município' : 'Escolha o estado antes'}" data-ri-city`)}
      </div>
      <datalist id="ri-cities" data-ri-cities></datalist>
      ${field('car_number', 'Número do CAR', v.car_number, 'maxlength="80" spellcheck="false" autocomplete="off" placeholder="Cole aqui o número do recibo" data-ri-car')}
      ${field('registration', 'Matrícula', v.registration, 'maxlength="120" placeholder="Opcional"')}
      <p class="ri-sec" style="margin-top:6px">Perímetro</p>
      ${per}
      <label class="ri-check"><span class="dt-chk"><input type="checkbox" class="dt-check" name="buscar_car" data-ri-buscar ${!src.has_geometry ? 'checked' : ''}></span><span>${src.has_geometry ? 'Buscar de novo no CAR ao salvar' : 'Buscar o perímetro no CAR ao salvar'}</span></label>
      <label class="ri-file" data-ri-drop>${ic('up', 18)}<span data-ri-file-name>${FILE_TXT}</span>
        <input type="file" name="arquivo" accept=".kml,.kmz,.geojson,.json,.zip" class="sr-only" data-ri-file></label>
      <div class="ri-field"><label for="ri-notes">Observações</label><textarea class="ri-in" id="ri-notes" name="notes" maxlength="1500" placeholder="Opcional">${esc(v.notes || '')}</textarea></div>`;
    const file = pBody.querySelector('[data-ri-file]');
    const drop = pBody.querySelector('[data-ri-drop]');
    file.addEventListener('change', () => {
      const f = file.files[0];
      pBody.querySelector('[data-ri-file-name]').textContent = f ? f.name : FILE_TXT;
      drop.classList.toggle('has-file', !!f);
      if (f) pBody.querySelector('[data-ri-buscar]').checked = false;
    });
    let dragDepth = 0;
    drop.addEventListener('dragenter', (e) => { e.preventDefault(); dragDepth += 1; drop.classList.add('is-drag'); });
    drop.addEventListener('dragover', (e) => { e.preventDefault(); e.dataTransfer.dropEffect = 'copy'; });
    drop.addEventListener('dragleave', () => { dragDepth = Math.max(0, dragDepth - 1); if (!dragDepth) drop.classList.remove('is-drag'); });
    drop.addEventListener('drop', (e) => {
      e.preventDefault();
      dragDepth = 0;
      drop.classList.remove('is-drag');
      const f = e.dataTransfer.files && e.dataTransfer.files[0];
      if (!f) return;
      if (!FILE_OK.test(f.name)) { toast('Esse arquivo não serve. Use KML, KMZ, GeoJSON ou .zip do shapefile.', 'err'); return; }
      const dt = new DataTransfer(); dt.items.add(f);
      file.files = dt.files;
      file.dispatchEvent(new Event('change'));
    });
    const ufSel = pBody.querySelector('[data-ri-uf]');
    const city = pBody.querySelector('[data-ri-city]');
    const cities = pBody.querySelector('[data-ri-cities]');
    ufSel.addEventListener('change', () => {
      city.placeholder = ufSel.value ? 'Digite o município' : 'Escolha o estado antes';
      loadCities(ufSel.value, cities);
    });
    loadCities(ufSel.value, cities);
    pBody.querySelector('[data-ri-car]').addEventListener('input', (e) => {
      const m = e.target.value.trim().toUpperCase().match(/^([A-Z]{2})-/);
      if (m && UFS.includes(m[1]) && !ufSel.value) { ufSel.value = m[1]; ufSel.dispatchEvent(new Event('change')); }
    });
    pBody.querySelector('[data-ri-sub-client]').addEventListener('click', () => {
      propDraft = { ...readForm(), id: pState.id, file: file.files[0] || null };
      openClient(null, (newId) => {
        if (newId) propDraft.client_id = newId;
        const keepFile = propDraft.file;
        openProp(propDraft.id ? byId(data.properties, propDraft.id) : null, propDraft);
        if (keepFile) {
          const dt = new DataTransfer(); dt.items.add(keepFile);
          const inp = pBody.querySelector('[data-ri-file]'); inp.files = dt.files; inp.dispatchEvent(new Event('change'));
        }
      });
    });
    busy(false, 'Salvar imóvel');
    openPanel();
  }

  function openClient(c, onBack) {
    const v = c || {};
    const nested = typeof onBack === 'function';
    pState = { kind: 'client', id: c ? c.id : null, back: nested ? () => onBack(null) : null, onSaved: nested ? onBack : null };
    $('[data-ri-p-title]').textContent = c ? 'Editar cliente' : 'Novo cliente';
    $('[data-ri-p-sub]').textContent = nested ? 'Depois de salvar, você volta para o imóvel.' : 'Produtor ou empresa para quem você faz os laudos.';
    pBody.innerHTML = `
      ${nested ? `<button type="button" class="ri-back" data-ri-back>${ic('back', 16, 2.2)}Voltar ao imóvel</button>` : ''}
      ${field('name', 'Nome', v.name, 'maxlength="160" required placeholder="Nome completo ou razão social" autocomplete="off"', true)}
      ${field('document', 'CPF ou CNPJ', v.document_label, 'inputmode="numeric" maxlength="18" placeholder="Opcional" data-ri-doc')}
      <div class="ri-grid2">
        ${field('phone', 'Telefone', v.phone, 'type="tel" inputmode="tel" maxlength="15" placeholder="(00) 00000-0000" autocomplete="tel" data-ri-phone')}
        ${field('email', 'E-mail', v.email, 'type="email" maxlength="160" placeholder="Opcional"')}
      </div>
      <div class="ri-field"><label for="ri-notes">Observações</label><textarea class="ri-in" id="ri-notes" name="notes" maxlength="1500" placeholder="Opcional">${esc(v.notes || '')}</textarea></div>`;
    const back = pBody.querySelector('[data-ri-back]');
    if (back) back.addEventListener('click', () => pState.back());
    const phone = pBody.querySelector('[data-ri-phone]');
    const maskPhone = () => {
      const d = phone.value.replace(/\D/g, '').slice(0, 11);
      if (!d) { phone.value = ''; return; }
      if (d.length <= 2) { phone.value = `(${d}`; return; }
      const rest = d.slice(2);
      const cut = d.length === 11 ? 5 : 4;
      phone.value = `(${d.slice(0, 2)}) ${rest.length > cut ? `${rest.slice(0, cut)}-${rest.slice(cut)}` : rest}`;
    };
    phone.addEventListener('input', maskPhone);
    maskPhone();
    const doc = pBody.querySelector('[data-ri-doc]');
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
        const out = await post('/sisgeo/clientes/salvar', { ...f, id: pState.id || '' });
        busy(false, label);
        if (pState.onSaved) { toast('Cliente salvo e escolhido no imóvel.'); pState.onSaved(out.id); renderAll(); return; }
        ui.sel = { kind: 'client', id: out.id };
        renderAll(); closePanel(); toast(out.message || 'Cliente salvo.');
      } else {
        const fileEl = pBody.querySelector('[data-ri-file]');
        const fields = { ...f, id: pState.id || '', location: joinLocation(f.uf, f.municipio) };
        delete fields.uf; delete fields.municipio;
        if (fileEl && fileEl.files[0]) fields.arquivo = fileEl.files[0];
        if (!fields.car_number) fields.buscar_car = '';
        saveBtn.textContent = fields.buscar_car || fields.arquivo ? 'Lendo o perímetro…' : 'Salvando…';
        const wasId = pState.id;
        const before = new Set(data.properties.map((p) => p.id));
        const out = await post('/sisgeo/imoveis/salvar', fields);
        busy(false, label);
        const created = data.properties.find((p) => !before.has(p.id));
        if (VIEW === 'imoveis') { setTab('imoveis'); ui.sel = { kind: 'prop', id: wasId || (created && created.id) }; }
        renderAll(); closePanel(); toast(out.message || 'Imóvel salvo.', out.warn);
      }
    } catch (err) {
      busy(false, label);
      setPanelError(err.message);
    }
  });

  // abre já no item pedido pela URL (?imovel=ID na página de Imóveis)
  if (VIEW === 'imoveis' && ui.prop && byId(data.properties, ui.prop)) { ui.sel = { kind: 'prop', id: Number(ui.prop) }; ui.prop = ''; }
  if (VIEW === 'imoveis') setTab(ui.tab);
  renderAll();
})();
