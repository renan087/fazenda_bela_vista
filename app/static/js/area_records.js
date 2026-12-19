/* SiSGeo · clientes, imóveis e laudos salvos (lista + painel de detalhes, padrão SiSFarm) */
(() => {
  // CCIR fica só com os números no banco; a pontuação é só da tela (000.000.000.000-0)
  const fmtCcir = (v) => { const d = String(v || '').replace(/\D+/g, ''); return d.length === 13 ? `${d.slice(0, 3)}.${d.slice(3, 6)}.${d.slice(6, 9)}.${d.slice(9, 12)}-${d[12]}` : String(v || ''); };
  const root = document.querySelector('[data-ri]');
  if (!root) return;
  const $ = (s, el = root) => el.querySelector(s);
  const $$ = (s, el = root) => Array.from(el.querySelectorAll(s));
  const VIEW = root.dataset.view;
  const csrf = root.dataset.csrf;
  const reduce = matchMedia('(prefers-reduced-motion: reduce)').matches;
  // Imóveis de um cliente: faixa de imóveis no alto e a ficha inteira embaixo (sem lista ao lado)
  const FICHA = root.classList.contains('ci');
  // páginas do Menu do cliente que desenham sozinhas: Documentos, Contratos e Análises no mapa
  const DONO_PAG = !!root.dataset.dono; // Laudos do cliente desenha sozinha; a lista geral de laudos segue a de sempre
  const PAG = { documentos: 'SisgeoClienteDocs', contratos: 'SisgeoClienteContratos', analises: 'SisgeoClienteAnalises', laudos: DONO_PAG ? 'SisgeoClienteLaudos' : '' }[VIEW];
  const wide = () => FICHA || matchMedia('(min-width: 1024px)').matches;
  let data = JSON.parse(document.getElementById('ri-data').textContent || '{}');
  data.reports = data.reports || [];
  // página dos imóveis ou dos laudos de um cliente: o que volta do servidor depois de salvar também fica só com os dele
  const DONO = Number(root.dataset.dono) || 0;
  const recebe = (d) => { data = { ...data, ...d, reports: d.reports || [] }; if (DONO) { data.properties = data.properties.filter((x) => usa(x, DONO)); data.reports = data.reports.filter((x) => x.client_id === DONO); } };
  // o imóvel é do cliente, em condomínio com ele ou cedido a ele por contrato em vigor
  const usa = (p, id) => p.client_id === id || (p.owner_ids || []).includes(id) || (p.lessee_ids || []).includes(id);
  const glebasDe = (id) => `/sisgeo/clientes/${id}/glebas`;
  const laudosDe = (id, im) => `/sisgeo/clientes/${id}/laudos${im ? `?imovel=${im}` : ''}`;
  const imoveisDe = (id, im) => `/sisgeo/clientes/${id}/imoveis${im ? `?imovel=${im}` : ''}`;
  const params = new URLSearchParams(location.search);
  const ui = { f: '', q: '', client: params.get('cliente') || '', prop: params.get('imovel') || '', sel: null };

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
    boi: 'M6 8C4 8 3 6.5 3 5c2 0 3.5.5 4.5 2h9C17.5 5.5 19 5 21 5c0 1.5-1 3-3 3M7 8c0 5 1 8 2 10 .6 1.3 1.7 2 3 2s2.4-.7 3-2c1-2 2-5 2-10M9.5 11h.01M14.5 11h.01',
    poli: 'M4 7 11 4l9 5-3 10-10 1zM4 7h.01M11 4h.01M20 9h.01',
    banco: 'M3 21h18M5 21V10M10 21V10M14 21V10M19 21V10M12 3 3 8h18z',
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
    balanca: 'M12 3v18M5 7h14M5 7l-3 7a3 3 0 0 0 6 0zM19 7l-3 7a3 3 0 0 0 6 0zM8 21h8',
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
  // o envio pela área de arrastar acontece sem clique em botão da ficha: a chave e o aviso já vão de início
  if (window.SisgeoDocumentos) window.SisgeoDocumentos.configura({ csrf, avisa: toast });
  const post = async (url, fields) => {
    const body = new FormData();
    body.append('csrf_token', csrf);
    Object.entries(fields || {}).forEach(([k, v]) => { if (v != null) body.append(k, v); });
    let res;
    try { res = await fetch(url, { method: 'POST', body, credentials: 'same-origin' }); } catch { throw new Error('Sem conexão com o servidor. Confira a internet e tente de novo.'); }
    const out = await res.json().catch(() => ({}));
    if (!res.ok || !out.ok) throw new Error(out.message || 'Não consegui salvar agora. Tente de novo em alguns minutos.');
    if (out.data) recebe(out.data);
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
    if (!fClient && !fProp) return;
    if (fClient) fClient.innerHTML = opt('', 'Todos os clientes') + data.clients.map((c) => opt(c.id, c.name, String(c.id) === ui.client)).join('');
    if (fProp && DONO) fProp.hidden = data.properties.length < 2 && !ui.prop; // com um imóvel só não há o que escolher
    if (fProp) fProp.innerHTML = opt('', 'Todas as fazendas') + data.properties.map((p) => opt(p.id, p.name, String(p.id) === ui.prop)).join('');
  };
  qEl.addEventListener('input', () => { ui.q = norm(qEl.value); ui.pag = 1; renderList(); });
  if (fClient) fClient.addEventListener('change', () => { ui.client = fClient.value; renderList(); });
  if (fProp) fProp.addEventListener('change', () => { ui.prop = fProp.value; renderList(); });
  const match = (...vals) => !ui.q || vals.some((v) => norm(v).includes(ui.q));

  // ------------------------------------------------------------ situação dos documentos: CCIR e ITR são do imóvel; o resto, do cliente
  const DOCS = { caf: 'CAF', cnd_cpf: 'CND Federal', emb: 'Embargos do IBAMA', ccir: 'CCIR', cnd_itr: 'Certidão do ITR' };
  const ORDEM = { falta: 0, vence: 1, livre: 2, ok: 3 };
  const FILTROS = [['', 'Todos'], ['novo', 'Sem imóvel'], ['falta', 'Falta documento'], ['vence', 'Vence em 30 dias'], ['ok', 'Em dia']];
  const propsOf = (c) => data.properties.filter((p) => usa(p, c.id));
  const estados = (ks, item) => ks.map((k) => { const e = window.SisgeoCertidoes.estado(k, item, data); return e && { ...e, k, id: item.id, nome: DOCS[k] }; }).filter(Boolean);
  const pendImovel = (p) => estados(['ccir', 'cnd_itr'], p).filter((d) => ORDEM[d.st] < 2);
  const situacao = (c) => {
    const props = propsOf(c);
    const docs = estados(['caf', 'cnd_cpf', 'emb'], c).sort((a, b) => ORDEM[a.st] - ORDEM[b.st]); // os pendentes primeiro
    const pend = props.flatMap((p) => pendImovel(p).map((d) => ({ ...d, im: p.name }))); // na ficha do cliente, só o aviso
    const alvo = props.length ? [...docs, ...pend].filter((d) => ORDEM[d.st] < 2).sort((a, b) => ORDEM[a.st] - ORDEM[b.st])[0] : null;
    const st = !props.length ? 'novo' : alvo ? alvo.st : 'ok';
    const pill = { novo: ['is-info', 'Sem imóvel'], falta: ['is-err', alvo && alvo.editar ? 'Sem CPF ou CNPJ' : alvo && alvo.im ? 'Falta no imóvel' : alvo && alvo.ruim ? alvo.selo : 'Falta documento'], vence: ['is-warn', 'Vence em breve'], ok: ['is-ok', 'Em dia'] }[st];
    return { st, props, docs, pend, alvo, pill, ha: props.reduce((s, p) => s + (p.area_ha || p.total_area_ha || 0), 0) };
  };
  const renderFilters = () => {
    const box = $('[data-cl-tabs]') || $('[data-ri-sum]');
    const st = data.clients.map((c) => situacao(c).st);
    if (!box.children.length) {
      box.innerHTML = FILTROS.map(([k, t]) => `<button type="button" class="cl-f" data-cl-f="${k}" aria-pressed="false"><span>${k ? `<i class="is-${k}"></i>` : ''}${t}</span><strong class="ri-num"></strong></button>`).join('');
      box.addEventListener('click', (e) => {
        const b = e.target.closest('[data-cl-f]');
        if (b) { ui.f = b.dataset.clF; ui.pag = 1; renderFilters(); renderList(); }
      });
    }
    $$('[data-cl-f]').forEach((b) => {
      b.setAttribute('aria-pressed', String(b.dataset.clF === ui.f));
      b.querySelector('strong').textContent = b.dataset.clF ? st.filter((x) => x === b.dataset.clF).length : st.length;
    });
    root.classList.toggle('is-vazia', !st.length); // primeiro acesso: só o convite para cadastrar
  };

  // ------------------------------------------------------------ resumo
  const renderSummary = () => {
    const kpi = (label, value, note, warn) => `<div class="ri-kpi"><div class="ri-kpi-l">${esc(label)}</div><div class="ri-kpi-v ri-num">${esc(value)}</div><div class="ri-kpi-n${warn ? ' is-warn' : ''}">${esc(note)}</div></div>`;
    const props = data.properties;
    const reps = data.reports;
    let html;
    if (VIEW === 'clientes') { renderFilters(); if (window.SisgeoPainel) window.SisgeoPainel.render($('[data-pn]'), { data, situacao, propsOf }); return; }
    if (FICHA) { celTopo(); celModo(); return; }
    if (PAG) return;
    if (VIEW === 'glebas') {
      const gs = data.glebas;
      const env = gs.filter((g) => g.sent_at).length;
      const rever = gs.filter((g) => !g.sent_at && !g.fits).length;
      html = kpi('Glebas', gs.length, gs.length ? `em ${plural(new Set(gs.map((g) => g.property_id)).size, 'imóvel', 'imóveis')}` : 'nenhuma ainda')
        + kpi('Área em glebas', fmtHa(gs.reduce((t, g) => t + g.area_ha, 0)), `${fmtHa(gs.reduce((t, g) => t + g.area_ha - g.uncultivated_ha, 0))} financiáveis`)
        + kpi('Enviadas ao banco', env, gs.length - env ? plural(gs.length - env, 'ainda não enviada', 'ainda não enviadas') : gs.length ? 'todas enviadas' : 'nenhuma ainda')
        + kpi('Rever o contorno', rever, rever ? 'o perímetro do imóvel mudou' : gs.length ? 'tudo certo' : 'nenhuma ainda', rever > 0);
    } else if (VIEW === 'imoveis') {
      const withGeo = props.filter((p) => p.has_geometry);
      const ha = withGeo.reduce((t, p) => t + (p.area_ha || 0), 0);
      const without = props.length - withGeo.length;
      const noClient = props.filter((p) => !p.client_id).length;
      const pend = props.reduce((n, p) => n + pendImovel(p).length, 0);
      html = DONO ? kpi('Imóveis', props.length, 'deste cliente') + kpi('Área total', fmtHa(props.reduce((t, p) => t + (p.area_ha || p.total_area_ha || 0), 0)), 'somando os imóveis')
        + kpi('CCIR e ITR', pend ? plural(pend, 'pendência', 'pendências') : props.length ? 'Em dia' : '—', pend ? 'toque no imóvel para enviar' : props.length ? 'documentos guardados' : 'nenhum imóvel ainda', pend > 0)
        + kpi('Sem perímetro', without, without ? 'informe o CAR ou o arquivo' : props.length ? 'tudo pronto' : 'nenhum imóvel ainda', without > 0)
        : kpi('Imóveis', props.length, noClient ? `${noClient} sem cliente` : 'todos com cliente')
        + kpi('Clientes', data.clients.length, data.clients.length ? plural(data.clients.filter((c) => c.properties).length, 'com imóvel', 'com imóveis') : 'nenhum ainda')
        + kpi('Área com perímetro', fmtHa(ha), plural(withGeo.length, 'imóvel pronto para analisar', 'imóveis prontos para analisar'))
        + kpi('Sem perímetro', without, without ? 'informe o CAR ou o arquivo' : 'tudo pronto', without > 0);
    } else {
      const farms = new Set(reps.map((r) => r.property_id || r.property_name)).size;
      const clients = new Set(reps.filter((r) => r.client_id || r.client_name).map((r) => r.client_id || r.client_name)).size;
      const month = new Date().toISOString().slice(0, 7);
      const thisMonth = reps.filter((r) => (r.created_iso || '').slice(0, 7) === month).length;
      html = kpi('Laudos salvos', reps.length, thisMonth ? `${thisMonth} neste mês` : 'nenhum neste mês')
        + (DONO ? kpi('Imóveis com laudo', props.filter((p) => reps.some((r) => r.property_id === p.id)).length, `de ${plural(props.length, 'imóvel', 'imóveis')}`)
          + kpi('Área com laudo', fmtHa(props.filter((p) => reps.some((r) => r.property_id === p.id)).reduce((s, p) => s + (p.area_ha || p.total_area_ha || 0), 0)), 'somando os imóveis')
          : kpi('Fazendas', farms, 'com laudo salvo') + kpi('Clientes', clients, 'atendidos'))
        + kpi('Último laudo', reps.length ? reps[0].created_at : '—', reps.length ? reps[0].property_name : 'faça uma análise');
    }
    $('[data-ri-sum]').innerHTML = html;
  };

  // ------------------------------------------------------------ lista
  const list = $('[data-ri-list]');
  const empty = (icon, title, text, btn) => `<div class="ri-empty"><span class="ic">${ic(icon, 24)}</span><b>${esc(title)}</b><p>${esc(text)}</p>${btn || ''}</div>`;
  const kind = () => (VIEW === 'glebas' ? 'gleba' : VIEW === 'laudos' ? 'report' : VIEW === 'clientes' ? 'client' : 'prop');
  const isOn = (k, id) => ui.sel && ui.sel.kind === k && ui.sel.id === id;

  // "Falta CCIR e Certidão do ITR" ou "Certidão do ITR: vence 20/12"
  const avisoProp = (p) => {
    const d = pendImovel(p);
    const falta = d.filter((x) => x.st === 'falta' && !x.ruim).map((x) => x.nome);
    const t = [falta.length && `Falta ${falta.join(' e ')}`, ...d.filter((x) => x.st === 'vence' || x.ruim).map((x) => `${x.nome}: ${x.selo.toLowerCase()}`)].filter(Boolean).join(' · ');
    return t ? `<div class="ri-row-sub ${d.some((x) => x.st === 'falta') ? 'is-falta' : 'is-vence'}">${esc(t)}</div>` : '';
  };
  // celular (desenho aprovado): lista de imóveis primeiro; tocar abre a ficha, com seta para voltar
  const CEL = () => FICHA && matchMedia('(max-width: 639px)').matches;
  const seloCel = (p) => { const n = pendImovel(p).length; const [c, t] = !p.has_geometry ? ['is-warn', 'Sem perímetro'] : n ? ['is-warn', plural(n, 'pendência', 'pendências')] : ['is-ok', 'Tudo em dia']; return `<span class="ci-im-s ${c}">${t}</span>`; };
  let celLista = FICHA && !params.get('imovel') && !params.get('salvo');
  const celModo = () => { if (FICHA) root.classList.toggle('is-lista', CEL() && celLista); };
  const celTopo = () => {
    if (!FICHA) return;
    let box = $('[data-ci-cel]');
    if (!box) { box = document.createElement('div'); box.className = 'ci-cel'; box.dataset.ciCel = ''; $('.ri-body').prepend(box); }
    const props = data.properties;
    const pend = props.reduce((n, p) => n + pendImovel(p).length + (p.has_geometry ? 0 : 1), 0);
    const comPend = props.filter((p) => pendImovel(p).length || !p.has_geometry).length;
    box.innerHTML = `<div class="ci-cel-k"><div><span>Imóveis</span><b>${props.length}</b></div><div><span>Área total</span><b>${fmtHa(props.reduce((t, p) => t + (p.area_ha || p.total_area_ha || 0), 0))}</b></div><div><span>Pendências</span><b${pend ? ' class="is-warn"' : ''}>${pend}</b></div></div>
      <div class="ci-cel-b"><a class="ri-btn is-primary" href="/sisgeo/imoveis/novo?cliente=${DONO}">${ic('plus', 17, 2.2)}Novo imóvel</a><a class="ri-btn" href="/sisgeo/clientes/${DONO}/analises">${ic('map', 17)}Análises no mapa</a></div>
      ${props.length > 1 ? `<div class="ci-cel-f" role="group" aria-label="Mostrar"><button type="button" data-ci-f="" aria-pressed="${!ui.celPend}">Todos</button><button type="button" data-ci-f="1" aria-pressed="${!!ui.celPend}">Com pendência${comPend ? ` (${comPend})` : ''}</button></div>` : ''}`;
    root.classList.toggle('is-so-pend', !!ui.celPend);
  };
  const rowProp = (p) => {
    if (FICHA) {
      const st = p.has_geometry ? p.area_label : 'Sem perímetro';
      return `<button type="button" role="tab" class="ci-im${isOn('prop', p.id) ? ' is-on' : ''}${pendImovel(p).length || !p.has_geometry ? ' is-pend' : ''}" aria-selected="${isOn('prop', p.id)}" data-row="prop" data-id="${p.id}">
        <span class="ci-im-ic${p.has_geometry ? '' : ' is-sem'}">${ic(p.has_geometry ? 'area' : 'home', 20)}</span><span class="ci-im-t"><b>${esc(p.name)}</b><small>${esc([st, p.location].filter(Boolean).join(' · '))}</small>${seloCel(p)}</span><span class="ci-im-v" aria-hidden="true">${ic('chev', 18)}</span></button>`;
    }
    const sub = [DONO ? '' : p.client_name || 'Sem cliente', p.location || (DONO ? 'Município não informado' : '')].filter(Boolean).join(' · ');
    const per = p.has_geometry ? `<span class="ri-pill is-ok">${ic('check', 12, 2.6)}${esc(p.area_label)}</span>` : '<span class="ri-pill is-warn">Sem perímetro</span>';
    const go = p.has_geometry || p.car_number
      ? `<a class="ri-ib" href="/sisgeo?imovel=${p.id}" aria-label="Analisar ${esc(p.name)} no mapa" title="Analisar no mapa" data-stop>${ic('map', 18)}</a>` : '<span style="width:40px"></span>';
    return `<div class="ri-row${isOn('prop', p.id) ? ' is-on' : ''}" role="listitem" tabindex="0" data-row="prop" data-id="${p.id}" aria-label="${esc(p.name)}">
      <span class="ri-av">${esc(initials(p.name))}</span>
      <div class="ri-row-t"><div class="ri-row-title">${esc(p.name)}</div><div class="ri-row-sub">${esc(sub)}</div>${p.analysis ? `<div class="ri-row-sub ri-num">Análise de ${esc(p.analysis.date)}</div>` : ''}${avisoProp(p)}</div>
      <div class="ri-row-end">${per}<span>${p.reports ? plural(p.reports, 'laudo', 'laudos') : 'Nenhum laudo'}</span></div>${go}</div>`;
  };
  const rowClient = (c) => {
    const s = situacao(c);
    const sub = [c.document_label || 'Sem CPF ou CNPJ', cidade(c, s.props)].filter(Boolean).join(' · ');
    return `<div class="ri-row cl-row${isOn('client', c.id) ? ' is-on' : ''}" role="link" tabindex="0" data-row="client" data-id="${c.id}" aria-label="${esc(c.name)}, ${esc(s.pill[1])}. Abrir os imóveis" title="Abrir os imóveis de ${esc(c.name)}">
      <span class="ri-av">${esc(initials(c.name))}</span>
      <div class="ri-row-t"><div class="ri-row-title">${esc(c.name)}</div><div class="ri-row-sub">${esc(sub)}</div></div>
      <div class="ri-row-t cl-im"><div class="ri-row-title">${s.props.length ? plural(s.props.length, 'imóvel', 'imóveis') : 'Nenhum imóvel'}</div><div class="ri-row-sub ri-num">${s.props.length ? (s.ha ? fmtHa(s.ha) : 'Área não informada') : 'Cadastre o primeiro'}</div></div>
      <span class="cl-st"><span class="ri-pill ${s.pill[0]}">${esc(s.pill[1])}</span>${s.alvo ? `<small>${esc([s.alvo.nome, s.alvo.im].filter(Boolean).join(' · '))}</small>` : ''}</span>
      <span class="cl-ld ri-num">${esc(ultimoLaudo(c.id) || 'Nenhum')}</span>
      <span class="cl-ch" aria-hidden="true">${ic('chev', 18)}</span></div>`;
  };
  const ultimoLaudo = (id) => (data.reports.filter((r) => r.client_id === id && r.created_iso).sort((a, b) => (a.created_iso < b.created_iso ? 1 : -1))[0] || {}).created_at || '';
  const cidade = (c, props) => (c.city ? [c.city, c.state].filter(Boolean).join(', ') : ((props.find((p) => p.location) || {}).location || ''));
  const rowReport = (r) => {
    const sub = [DONO ? r.purpose : r.client_name || 'Sem cliente', r.created_at].filter(Boolean).join(' · ');
    return `<div class="ri-row${isOn('report', r.id) ? ' is-on' : ''}" role="listitem" tabindex="0" data-row="report" data-id="${r.id}" aria-label="Laudo ${esc(r.number)} · ${esc(r.property_name)}">
      <span class="ri-av is-doc">${ic('doc', 19)}</span>
      <div class="ri-row-t"><div class="ri-row-title">${esc(r.property_name || 'Imóvel sem nome')}</div><div class="ri-row-sub">${esc(sub)}</div></div>
      <div class="ri-row-end"><span class="ri-pill is-info ri-num">Nº ${esc(r.number)}</span><span class="ri-num">${r.area_ha != null ? esc(r.area_label) : ''}</span></div>
      <a class="ri-ib" href="/sisgeo/laudos/${r.id}/pdf" download aria-label="Baixar o laudo ${esc(r.number)}" title="Baixar PDF" data-stop>${ic('down', 18)}</a></div>`;
  };

  const seloGleba = (g) => (g.sent_at ? ['is-info', 'Enviada ao banco'] : g.fits ? ['is-ok', 'Pronta'] : ['is-warn', 'Rever o contorno']);
  const mapaGleba = (g) => `/sisgeo/imoveis/${g.property_id}/glebas?de=glebas&gleba=${g.id}`;
  const rowGleba = (g) => {
    const [cor, selo] = seloGleba(g);
    return `<div class="ri-row${isOn('gleba', g.id) ? ' is-on' : ''}" role="listitem" tabindex="0" data-row="gleba" data-id="${g.id}" aria-label="${esc(g.name)}, ${selo}">
      <span class="ri-av">${ic('poli', 19)}</span>
      <div class="ri-row-t"><div class="ri-row-title">${esc(g.name)}</div><div class="ri-row-sub ri-num">${fmtHa(g.area_ha)} · ${esc(g.description)}</div>${!g.fits && !g.sent_at ? '<div class="ri-row-sub is-vence">O perímetro do imóvel mudou</div>' : ''}</div>
      <div class="ri-row-end"><span class="ri-pill ${cor}">${selo}</span></div>
      <a class="ri-ib" href="${mapaGleba(g)}" aria-label="Abrir ${esc(g.name)} no mapa" title="Abrir no mapa" data-stop>${ic('map', 18)}</a></div>`;
  };
  // um título por imóvel, com o "Nova gleba" dele; procurando, só aparecem os que têm resultado
  const gruposGleba = (rows) => data.properties.filter((p) => (!ui.prop || String(p.id) === ui.prop) && (!ui.q || rows.some((g) => g.property_id === p.id))).map((p) => {
    const dele = rows.filter((g) => g.property_id === p.id);
    const sub = !p.has_geometry ? 'Sem perímetro: a gleba é marcada dentro dele' : [p.area_label, dele.length ? `${plural(dele.length, 'gleba', 'glebas')}, ${fmtHa(dele.reduce((t, g) => t + g.area_ha, 0))}` : 'nenhuma gleba ainda'].join(' · ');
    const bt = p.has_geometry ? `<a class="ri-btn" href="/sisgeo/imoveis/${p.id}/glebas?de=glebas&nova=1" aria-label="Nova gleba em ${esc(p.name)}">${ic('plus', 16, 2.2)}Nova gleba</a>`
      : `<a class="ri-btn" href="${imoveisDe(DONO, p.id)}" aria-label="Informar o perímetro de ${esc(p.name)}">${ic('area', 16)}Informar</a>`;
    return `<div class="ri-gr" role="listitem"><div><b>${esc(p.name)}</b><small>${esc(sub)}</small></div>${bt}</div>${dele.map(rowGleba).join('')}`;
  }).join('');

  const visible = () => {
    if (VIEW === 'glebas') return data.properties.flatMap((p) => data.glebas.filter((g) => g.property_id === p.id && (!ui.prop || String(p.id) === ui.prop) && match(g.name, g.description, p.name)));
    if (VIEW === 'laudos') {
      return data.reports.filter((r) => (!ui.client || String(r.client_id) === ui.client) && (!ui.prop || String(r.property_id) === ui.prop)
        && match(r.property_name, r.client_name, r.location, r.car_number, r.number, r.purpose));
    }
    if (VIEW === 'clientes') {
      return data.clients.filter((c) => (!ui.f || situacao(c).st === ui.f)
        && match(c.name, c.document, c.document_label, c.phone, c.email, c.city, ...propsOf(c).flatMap((p) => [p.name, p.location, p.car_number])));
    }
    return data.properties.filter((p) => (!ui.client || String(p.client_id) === ui.client) && match(p.name, p.client_name, p.location, p.car_number, p.registration));
  };

  const renderList = (parado) => {
    if (PAG) { window[PAG].render($('[data-pag]'), { data, dono: DONO, csrf, avisa: toast, recebe: (d) => { recebe(d); renderList(true); }, imovel: (id) => data.properties.find((p) => p.id === id) }); return; }
    const rows = visible();
    const k = kind();
    const total = { gleba: (data.glebas || []).length, report: data.reports.length, client: data.clients.length, prop: data.properties.length }[k];
    $('[data-ri-list-title]').innerHTML = `${{ gleba: 'Glebas', report: 'Laudos', client: 'Clientes', prop: 'Imóveis' }[k]}<span class="ri-num">${rows.length === total ? total : `${rows.length} de ${total}`}</span>`;
    let html;
    if (k === 'gleba' && data.properties.length && (rows.length || !ui.q)) {
      html = gruposGleba(rows);
    } else if (!total && !(k === 'gleba' && data.properties.length)) {
      html = {
        gleba: empty('poli', 'Cadastre um imóvel primeiro', 'A gleba é marcada dentro do imóvel. Cadastre o primeiro deste cliente e volte aqui.', `<a class="ri-btn is-primary" href="/sisgeo/imoveis/novo?cliente=${DONO}">Novo imóvel</a>`),
        report: DONO ? empty('doc', 'Nenhum laudo deste cliente', 'Analise um imóvel dele e, ao gerar o laudo, deixe marcado “Salvar o laudo no SiSFarm”. Ele aparece aqui.', `<a class="ri-btn is-primary" href="${imoveisDe(DONO)}">Escolher o imóvel</a>`) : empty('doc', 'Nenhum laudo salvo ainda', 'Ao gerar um laudo na análise, deixe marcado “Salvar o laudo no SiSFarm”. Ele aparece aqui para baixar de novo ou reabrir no mapa.', '<a class="ri-btn is-primary" href="/sisgeo?nova=1">Nova análise</a>'),
        client: '',
        prop: empty('home', 'Nenhum imóvel cadastrado', 'Cadastre a fazenda com o número do CAR ou o arquivo do mapa. Depois é só tocar em analisar.', `<a class="ri-btn is-primary" href="/sisgeo/imoveis/novo${DONO ? `?cliente=${DONO}` : ''}">Novo imóvel</a>`),
      }[k];
    } else if (!rows.length) {
      html = empty(k === 'report' ? 'doc' : k === 'client' ? 'user' : 'home', k === 'client' ? 'Nenhum cliente encontrado' : 'Nada com esse filtro', k === 'client' ? 'Confira a busca ou toque em Todos.' : 'Troque a busca ou os filtros.');
    } else {
      html = (k === 'client' ? pagina(rows) : rows).map({ report: rowReport, client: rowClient, prop: rowProp }[k]).join('');
    }
    list.innerHTML = html;
    if (k === 'client') paginador(rows.length);
    // no computador o painel sempre mostra um item (o escolhido ou o primeiro da lista)
    if (wide() && k !== 'client') { // Clientes: a linha abre o cliente; não há painel ao lado
      if (!ui.sel || ui.sel.kind !== k || !rows.some((x) => x.id === ui.sel.id)) ui.sel = rows.length ? { kind: k, id: rows[0].id } : null;
      $$('[data-row]').forEach((r) => r.classList.toggle('is-on', !!ui.sel && Number(r.dataset.id) === ui.sel.id));
      renderSide(parado === true);
    }
  };
  // ------------------------------------------------------------ paginação da lista de clientes (mesma do Estoque e das Máquinas)
  const pgBox = $('[data-cl-pg]');
  const porPag = () => ui.por || 10;
  const nPags = (n) => Math.max(1, Math.ceil(n / porPag()));
  const pagina = (rows) => { ui.pag = Math.min(Math.max(1, ui.pag || 1), nPags(rows.length)); return rows.slice((ui.pag - 1) * porPag(), ui.pag * porPag()); };
  const numsPag = (total, atual) => {
    if (total <= 7) return Array.from({ length: total }, (_, i) => i + 1);
    const out = [1];
    for (let n = Math.max(2, atual - 1); n <= Math.min(total - 1, atual + 1); n += 1) out.push(n);
    out.push(total);
    return out.flatMap((n, i) => (i && n - out[i - 1] > 1 ? [0, n] : [n]));
  };
  const paginador = (total) => {
    if (!pgBox) return;
    pgBox.hidden = !total;
    if (!total) return;
    const pags = nPags(total);
    const ini = (ui.pag - 1) * porPag();
    pgBox.querySelector('[data-cl-pg-info]').innerHTML = `Mostrando <b>${ini + 1}–${Math.min(ini + porPag(), total)}</b> de <b>${plural(total, 'cliente', 'clientes')}</b>`;
    const nums = pgBox.querySelector('[data-cl-pg-nums]');
    nums.hidden = pags <= 1;
    nums.innerHTML = pags <= 1 ? '' : [
      `<button type="button" data-cl-pg-ir="${ui.pag - 1}" aria-label="Página anterior"${ui.pag === 1 ? ' disabled' : ''}>‹</button>`,
      ...numsPag(pags, ui.pag).map((n) => (n === 0 ? '<span class="is-gap" aria-hidden="true">…</span>'
        : `<button type="button" data-cl-pg-ir="${n}"${n === ui.pag ? ' class="is-on" aria-current="page"' : ''} aria-label="Página ${n}">${n}</button>`)),
      `<button type="button" data-cl-pg-ir="${ui.pag + 1}" aria-label="Próxima página"${ui.pag === pags ? ' disabled' : ''}>›</button>`,
    ].join('');
  };
  if (pgBox) {
    pgBox.addEventListener('click', (e) => {
      const b = e.target.closest('[data-cl-pg-ir]');
      if (!b || b.disabled) return;
      ui.pag = Number(b.dataset.clPgIr);
      renderList();
      list.closest('.ri-card').scrollIntoView({ block: 'start', behavior: reduce ? 'auto' : 'smooth' });
    });
    pgBox.querySelector('[data-cl-pg-size]').addEventListener('change', (e) => { ui.por = Number(e.target.value) || 10; ui.pag = 1; renderList(); });
  }
  const renderAll = () => { fillFilters(); renderSummary(); renderList(); if (!wide() && sideOpen) renderSide(); };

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
  const ha = (n) => (n ? `${Number(n).toLocaleString('pt-BR', { minimumFractionDigits: 4, maximumFractionDigits: 4 })} ha` : ''); // imóvel: 4 casas, como no cartório
  // linha da ficha: "Não informado" quando vazio e ícone de copiar quando pedido
  const row = (label, value, o = {}) => `<div class="ri-fx${o.mono && value ? ' is-code' : ''}${String(value || '').length > 34 && !o.mono ? ' is-long' : ''}"><span>${esc(label)}</span><div><b class="${value ? '' : 'is-no'}">${value ? o.html || esc(value) : esc(o.none || 'Não informado')}</b>${value && o.copy !== false ? copyIcon(value, label) : ''}</div></div>`;
  const block = (title, rows, acao = '') => `<section class="ri-bl">${acao ? `<div class="ri-bl-h"><h4>${title}</h4>${acao}</div>` : `<h4>${title}</h4>`}${rows}</section>`;
  // menu de três pontinhos do imóvel: o que não é do dia a dia sai da frente da ficha
  const menuProp = (p, reps, canGo) => {
    const bt = (act, icon, t, cls = '', extra = '') => `<button type="button" role="menuitem" class="${cls}" data-act="${act}" data-id="${p.id}"${extra}>${ic(icon, 17)}${t}</button>`;
    const go = (href, icon, t) => `<a role="menuitem" href="${href}">${ic(icon, 17)}${t}</a>`;
    return `<div class="ri-menu" data-menu><button type="button" class="ri-ib is-plain" data-menu-b aria-haspopup="menu" aria-expanded="false" aria-label="Mais ações de ${esc(p.name)}" title="Mais ações">${ic('dots', 20, 3)}</button>
      <div class="ri-menu-p" role="menu" aria-label="${esc(p.name)}" data-menu-p hidden>${canGo ? go(`/sisgeo?imovel=${p.id}&gerar=laudo`, 'doc', 'Gerar laudo') : ''}${reps.length ? go(DONO ? laudosDe(DONO, p.id) : `/sisgeo/laudos?imovel=${p.id}`, 'eye', 'Ver laudos') : ''}${go(`/sisgeo/imoveis/${p.id}/avaliacao`, 'balanca', 'Avaliação do imóvel')}${go(`/sisgeo/imoveis/${p.id}/glebas${DONO ? '?de=cliente' : ''}`, 'gleba', 'Glebas para o banco')}
        ${bt('edit-prop', 'search', 'Buscar dados pelo CAR', '', ' data-part="imovel" data-buscar')}${bt('edit-prop', 'area', p.has_geometry ? 'Trocar o perímetro' : 'Informar o perímetro', '', ' data-part="perimetro"')}
        <hr>${bt('del-prop', 'trash', 'Excluir imóvel', 'is-danger')}</div></div>`;
  };
  // linha de documento ou consulta: o estado fica na ficha, o resto acontece na janela
  const docRow = (k, label, item) => {
    const r = window.SisgeoCertidoes.resumo(k, item, data);
    const e = window.SisgeoCertidoes.estado(k, item, data);
    const pill = e && ORDEM[e.st] < 2 && !e.ruim ? `<span class="ri-pill ${e.st === 'falta' ? 'is-err' : 'is-warn'}">${esc(e.selo)}</span>` : r.selo ? `<span class="ri-pill ${r.cor || ''}">${esc(r.selo)}</span>` : '';
    const tx = `<span class="ri-li-t"><b>${esc(label)}</b><small>${esc(r.texto)}</small></span>${pill}`;
    if (r.parada) return `<div class="ri-li is-parada">${tx}</div>`;
    return r.editar ? `<button type="button" class="ri-li" data-act="edit-client" data-id="${item.id}">${tx}${ic('chev', 17, 2)}</button>`
      : `<button type="button" class="ri-li" aria-haspopup="dialog" data-act="doc" data-kind="${k}" data-id="${item.id}">${tx}${ic('chev', 17, 2)}</button>`;
  };
  // nome de cartório costuma ser enorme: nome curto numa linha; município e CNS na outra. O texto inteiro aparece ao passar o mouse e vai na cópia.
  const cartorio = (txt) => {
    const t = String(txt || '').replace(/\s+/g, ' ').trim();
    if (!t) return row('Cartório', '');
    const CNS = /\(?\s*\bCNS\b\s*[:nº°.]*\s*(\d[\d.\-\s]*\d)\s*\)?/gi;
    const cns = [...t.matchAll(CNS)].map((m) => m[1].replace(/\s+/g, ''));
    let l1 = '';
    let l2 = '';
    if (cns.length > 1) {
      const it = t.split(';').map((x) => { const m = [...x.matchAll(CNS)][0]; return { lugar: x.replace(CNS, '').replace(/\s+e mais \d+\s*$/, '').trim(), cns: m ? m[1].trim() : '' }; });
      const um = (x) => [x.lugar, x.cns && `CNS ${x.cns}`].filter(Boolean).join(' · ');
      const resto = (Number((t.match(/ e mais (\d+)\s*$/) || [])[1]) || 0) + it.length - 2;
      l1 = esc(um(it[0]));
      l2 = `${esc(um(it[1]))}${resto > 0 ? ` e mais ${resto}` : ''}`;
    } else {
      let nome = t.replace(CNS, '').replace(/[\s,;–—-]+$/, '').trim();
      let lugar = '';
      const m = nome.match(/\s*,?\s*(?:d[aeo]\s+)?Comarca\s+d[aeo]\s+(.+)$/i) || nome.match(/\s+[–—-]\s+([^–—]+?,\s*[A-Z]{2})$/);
      if (m) { lugar = m[1].trim(); nome = nome.slice(0, m.index).trim(); }
      if (nome.length > 34) {
        nome = nome.replace(/^Cart[óo]rio\s+d[eo]\s+/i, '').replace(/^Of[íi]cio\s+d[eo]\s+/i, '').replace(/Registros? de Im[óo]veis/gi, 'Reg. de Imóveis').replace(/T[íi]tulos e Documentos/gi, 'Títulos e Doc.')
          .replace(/Pessoas Jur[íi]dicas/gi, 'P. Jurídicas').replace(/Pessoas Naturais/gi, 'P. Naturais').replace(/Tabelionato de/gi, 'Tab. de').replace(/Registro Civil/gi, 'Reg. Civil');
      }
      l1 = esc(nome || t);
      l2 = [esc(lugar), cns[0] && `<span class="ri-num">CNS ${esc(cns[0])}</span>`].filter(Boolean).join(' · ');
    }
    return `<div class="ri-fx ri-cart"><span>Cartório</span><div><div class="ri-cart-t" tabindex="0" aria-label="${esc(t)}"><b>${l1}</b>${l2 ? `<small>${l2}</small>` : ''}<span class="ri-dica" aria-hidden="true">${esc(t)}</span></div>${copyIcon(t, 'Cartório')}</div></div>`;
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
      ${block('Documentos do imóvel', docRow('ccir', 'Certificado do INCRA (CCIR)', p) + docRow('cnd_itr', 'Certidão do ITR', p) + window.SisgeoDocumentos.bloco(p), window.SisgeoDocumentos.botao(p))}
      ${window.SisgeoCessao.blocos(p)}
      ${block('Identificação', row('Cliente', p.client_name, { none: 'Sem cliente', html: `<a href="#" data-act="go-client" data-id="${p.client_id}">${esc(p.client_name)}</a>` }) + row('Atividades', p.activities_label, { copy: false }))}
      ${block('Registros do imóvel', row('CCIR', fmtCcir(p.ccir_number)) + row('ITR / NIRF / CIB', p.itr_number) + row('Matrícula', p.registration) + (p.registration_book || p.registration_sheet ? row('Livro e folha', [p.registration_book && `Livro ${p.registration_book}`, p.registration_sheet && `fl. ${p.registration_sheet}`].filter(Boolean).join(' · ')) : '') + (p.registration_date ? row('Data do registro', p.registration_date) : '') + cartorio(p.registry_office))}
      ${block('CAR', row('Número do CAR', p.car_number, { mono: true }) + row('Reserva legal', ha(p.legal_reserve_ha), { copy: false }) + row('APP', ha(p.app_ha), { copy: false }))}
      ${block('Perímetro', row('Área no mapa', p.has_geometry ? p.area_label : '', { copy: false, none: 'Sem perímetro' }) + (p.has_geometry ? row('Origem', p.geometry_source, { copy: false }) : '') + (p.analysis ? row('Última análise', `${p.analysis.date}${p.analysis.fresh ? '' : ' · será refeita'}`, { copy: false }) : ''))}
      ${p.has_geometry ? block('Glebas para o banco', row('Cadastradas', p.glebas ? plural(p.glebas, 'gleba', 'glebas') : '', { copy: false, none: 'Nenhuma ainda' }) + `<a class="ri-btn ri-glebas" href="/sisgeo/imoveis/${p.id}/glebas${DONO ? '?de=cliente' : ''}">${ic('gleba', 17)}${p.glebas ? 'Abrir glebas' : 'Criar gleba'}</a>`) : ''}
      ${block('Avaliação do imóvel', `<p class="ri-av-tx">Terra nua, benfeitorias e o laudo de avaliação para o banco.</p><a class="ri-btn ri-glebas" href="/sisgeo/imoveis/${p.id}/avaliacao">${ic('balanca', 17)}Abrir avaliação</a>`)}
      ${p.notes ? `<div class="ri-note">${esc(p.notes)}</div>` : ''}
      <p class="ri-sec">Laudos <span>${reps.length}</span></p>
      ${miniReports(reps)}`;
  };
  // ------------------------------------------------------------ ficha do imóvel (página de imóveis do cliente)
  const n2 = (n) => Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const tile = (attrs, icon, cor, selo, nome, sub, tag = 'button') => `<${tag} ${tag === 'button' ? 'type="button" ' : ''}class="ci-tile" ${attrs}>
      <span class="ci-tile-top"><span class="ci-tile-ic is-${cor}">${ic(icon, 18)}</span><span class="ri-pill is-${cor === 'ok' ? 'ok' : cor === 'err' ? 'err' : cor === 'warn' ? 'warn' : 'info'}">${esc(selo)}</span></span>
      <b>${esc(nome)}</b><small>${esc(sub)}</small></${tag}>`;
  const tileDoc = (k, nome, p) => {
    const r = window.SisgeoCertidoes.resumo(k, p, data);
    const e = window.SisgeoCertidoes.estado(k, p, data);
    const cor = !e ? 'info' : e.st === 'falta' || e.ruim ? 'err' : e.st === 'vence' ? 'warn' : 'ok';
    const selo = e ? e.selo : r.selo || 'Ver';
    return tile(`aria-haspopup="dialog" data-act="doc" data-kind="${k}" data-id="${p.id}"`, 'doc', cor, selo, nome, r.texto || '');
  };
  const fichaProp = (p) => {
    const reps = data.reports.filter((r) => r.property_id === p.id);
    const canGo = p.has_geometry || p.car_number;
    const total = p.total_area_ha || p.area_ha || 0;
    const rl = p.legal_reserve_ha || 0;
    const app = p.app_ha || 0;
    const prod = Math.max(total - rl - app, 0);
    const pc = (v) => (total ? Math.max(0, Math.min(100, (v / total) * 100)) : 0);
    const geo = (data.geometries || {})[String(p.id)];
    const acao = canGo ? `<a class="ri-btn is-primary" href="/sisgeo?imovel=${p.id}">${ic('map', 17)}${p.analysis ? 'Ver análise' : 'Analisar'}</a>`
      : `<button type="button" class="ri-btn is-primary" data-act="edit-prop" data-part="perimetro" data-id="${p.id}">${ic('up', 17)}Informar perímetro</button>`;
    const laudo = canGo ? `<a class="ri-btn" href="/sisgeo?imovel=${p.id}&gerar=laudo">${ic('doc', 16)}Gerar laudo</a>`
      : `<button type="button" class="ri-btn" data-act="edit-prop" data-part="imovel" data-buscar data-id="${p.id}">${ic('search', 16)}Buscar pelo CAR</button>`;
    return `<article class="ci-hero" aria-label="${esc(p.name)}">
        <div class="ci-mapa">${geo ? `<div class="ci-map" data-ci-map data-id="${p.id}" role="img" aria-label="Mapa com o contorno de ${esc(p.name)}"></div>`
    : `<div class="ci-map-sem">${ic('area', 30, 1.6)}<b>Sem perímetro</b><span>Informe o CAR ou envie o arquivo do mapa para ver o contorno aqui.</span></div>`}
          ${canGo ? `<a class="ci-mapbt" href="/sisgeo?imovel=${p.id}">${ic('map', 16)}Abrir no mapa</a>` : ''}</div>
        <div class="ci-info">
          <div class="ci-info-h"><div style="flex:1;min-width:0"><p class="ci-kick">${esc([p.location || 'Município não informado', p.activities_label].filter(Boolean).join(' · '))}</p>
            <div class="ri-side-nm"><h2 class="ci-nome">${esc(p.name)}</h2>${copyIcon(p.name, 'Nome do imóvel')}</div></div>${menuProp(p, reps, canGo)}</div>
          <div class="ci-area"><b class="ri-num">${total ? n2(total) : '—'}</b><span>hectares</span></div>
          ${total && (rl || app) ? `<div class="ci-barra" role="img" aria-label="Para produzir ${n2(prod)} ha, reserva legal ${n2(rl)} ha, APP ${n2(app)} ha"><i style="width:${pc(prod)}%;background:#9BCB6B"></i><i style="width:${pc(rl)}%;background:#294127"></i><i style="width:${pc(app)}%;background:#1F5FA8"></i></div>
          <dl class="ci-uso"><div><dt><i style="background:#9BCB6B"></i>Para produzir</dt><dd class="ri-num">${n2(prod)} ha</dd></div><div><dt><i style="background:#294127"></i>Reserva legal</dt><dd class="ri-num">${rl ? `${n2(rl)} ha` : '—'}</dd></div><div><dt><i style="background:#1F5FA8"></i>APP</dt><dd class="ri-num">${app ? `${n2(app)} ha` : '—'}</dd></div></dl>` : ''}
          <div class="ci-acts">${acao}${laudo}</div>
          <button type="button" class="ci-lk" data-act="edit-prop" data-part="imovel" data-id="${p.id}">${ic('edit', 15)}Editar imóvel</button>
        </div>
      </article>
      <section class="ci-sit" aria-label="Situação do imóvel">
        ${tileDoc('ccir', 'CCIR', p)}${tileDoc('cnd_itr', 'Certidão do ITR', p)}
        ${canGo ? tile(`href="/sisgeo?imovel=${p.id}"`, 'map', p.analysis ? (p.analysis.fresh ? 'ok' : 'warn') : 'warn', p.analysis ? (p.analysis.fresh ? 'Em dia' : 'Refazer') : 'Falta', 'Uso do solo', p.analysis ? `Análise de ${p.analysis.date}` : 'Ainda não analisado', 'a')
    : tile(`data-act="edit-prop" data-part="perimetro" data-id="${p.id}"`, 'map', 'warn', 'Falta', 'Uso do solo', 'Informe o perímetro primeiro')}
        ${p.has_geometry ? tile(`href="/sisgeo/imoveis/${p.id}/glebas?de=cliente"`, 'gleba', p.glebas ? 'ok' : 'info', p.glebas ? plural(p.glebas, 'gleba', 'glebas') : 'Nenhuma', 'Glebas', p.glebas ? 'Para o banco' : 'Marque as áreas financiadas', 'a')
    : tile(`href="/sisgeo/imoveis/${p.id}/avaliacao"`, 'balanca', 'info', 'Abrir', 'Avaliação', 'Terra nua e benfeitorias', 'a')}
      </section>
      <div class="ci-cards">
        <div class="ci-col is-main">
          <section class="ci-card ci-dados is-o1" aria-label="Dados do imóvel"><div class="ci-par">${block('Registros do imóvel', row('Matrícula', p.registration) + (p.registration_book || p.registration_sheet ? row('Livro e folha', [p.registration_book && `Livro ${p.registration_book}`, p.registration_sheet && `fl. ${p.registration_sheet}`].filter(Boolean).join(' · ')) : '') + (p.registration_date ? row('Data do registro', p.registration_date) : '') + cartorio(p.registry_office) + row('CCIR', fmtCcir(p.ccir_number)) + row('ITR / NIRF / CIB', p.itr_number))}${block('CAR e áreas', row('Número do CAR', p.car_number, { mono: true }) + row('Reserva legal', ha(p.legal_reserve_ha), { copy: false }) + row('APP', ha(p.app_ha), { copy: false }) + row('Área no mapa', p.has_geometry ? p.area_label : '', { copy: false, none: 'Sem perímetro' }) + (p.has_geometry ? row('Origem do contorno', p.geometry_source, { copy: false }) : ''))}</div></section>
          ${window.SisgeoCessao.blocos(p) ? `<section class="ci-card is-o3">${window.SisgeoCessao.blocos(p)}</section>` : ''}
          ${p.notes ? `<section class="ci-card is-o5"><div class="ri-note">${esc(p.notes)}</div></section>` : ''}
        </div>
        <div class="ci-col is-side">
          <section class="ci-card is-o2">${block('Documentos do imóvel', docRow('ccir', 'Certificado do INCRA (CCIR)', p) + docRow('cnd_itr', 'Certidão do ITR', p) + window.SisgeoDocumentos.bloco(p), window.SisgeoDocumentos.botao(p))}</section>
          <section class="ci-card ci-avl is-o4">${block('Avaliação e laudos', `<p class="ri-av-tx">Terra nua, benfeitorias e o laudo de avaliação para o banco.</p><a class="ri-btn ri-glebas" href="/sisgeo/imoveis/${p.id}/avaliacao">${ic('balanca', 17)}Abrir avaliação</a>`)}<p class="ri-sec">Laudos emitidos <span>${reps.length}</span></p>${miniReports(reps)}</section>
        </div>
      </div>`;
  };
  // mapa da ficha: foto de satélite com o contorno guardado
  const ESRI = 'https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}';
  let mapa = null;
  function mapaFicha() {
    if (!FICHA) return;
    if (mapa) { mapa.remove(); mapa = null; }
    const el = sideIn.querySelector('[data-ci-map]');
    if (ui.sel && window.SisgeoClienteMenu) window.SisgeoClienteMenu.imovel(ui.sel.id);
    if (!el || !window.L) return;
    const g = (data.geometries || {})[el.dataset.id];
    if (!g) return;
    mapa = L.map(el, { zoomControl: false, scrollWheelZoom: false, doubleClickZoom: false, boxZoom: false, keyboard: false, dragging: false, touchZoom: false });
    mapa.attributionControl.setPrefix('').setPosition('bottomleft');
    L.tileLayer(ESRI, { maxNativeZoom: 17, maxZoom: 19, attribution: 'Imagens &copy; Esri' }).addTo(mapa);
    const camada = L.geoJSON(g, { style: { color: '#FFFFFF', weight: 2.5, fillColor: '#9BCB6B', fillOpacity: 0.22 } }).addTo(mapa);
    mapa.fitBounds(camada.getBounds(), { padding: [28, 28] });
  }
  // edição: um modal com o cadastro inteiro, ou só o do perímetro
  const openPart = (part, p, buscar) => window.SisgeoImovel.abrir(part, {
    csrf, buscar, centro: true, imovel: p, clientes: data.clients, avisa: toast,
    aoMudarClientes: (c) => { data.clients = c; renderAll(); },
    aoSalvar: (out) => { recebe(out.data); ui.sel = { kind: 'prop', id: p.id }; renderAll(); toast('Imóvel atualizado.'); },
  });
  // abre a janela do documento; o cadastro vem sempre da lista atual
  const abreDoc = (k, item) => window.SisgeoCertidoes.abrir(k, {
    item, dados: data, csrf, avisa: toast, onde: root, foco: `[data-act="doc"][data-kind="${k}"][data-id="${item.id}"]`,
    aoMudar: () => { renderSummary(); renderList(true); if (!wide()) renderSide(true); }, site: (qual) => abreSite(qual, item),
  });
  const menuClient = (c) => `<div class="ri-menu" data-menu><button type="button" class="ri-ib is-plain" data-menu-b aria-haspopup="menu" aria-expanded="false" aria-label="Mais ações de ${esc(c.name)}" title="Mais ações">${ic('dots', 20, 3)}</button>
      <div class="ri-menu-p" role="menu" data-menu-p hidden><button type="button" role="menuitem" data-act="edit-client" data-id="${c.id}">${ic('edit', 17)}Editar cliente</button><a role="menuitem" href="/sisgeo/imoveis/novo?cliente=${c.id}">${ic('plus', 17, 2.2)}Novo imóvel</a>
        <hr><button type="button" role="menuitem" class="is-danger" data-act="del-client" data-id="${c.id}">${ic('trash', 17)}Excluir cliente</button></div></div>`;
  // o que fazer agora com este cliente: um só botão, conforme a situação
  const passo = (c, s) => {
    const card = (cls, t, what, btn) => `<div class="cl-np ${cls}"><small>${t}</small><b>${esc(what)}</b>${btn}</div>`;
    const go = (href, t) => `<a class="ri-btn is-primary" href="${href}">${t}</a>`;
    const d = s.alvo;
    const what = d && [d.nome, d.im].filter(Boolean).join(' · ');
    const abre = (t) => (d.editar ? `<button type="button" class="ri-btn is-primary" data-act="edit-client" data-id="${c.id}">Completar cadastro</button>`
      : `<button type="button" class="ri-btn is-primary" data-act="doc" data-kind="${d.k}" data-id="${d.id}">${t}</button>`);
    if (s.st === 'novo') return card('is-info', 'Próximo passo', 'Cadastrar o primeiro imóvel', go(`/sisgeo/imoveis/novo?cliente=${c.id}`, 'Cadastrar imóvel'));
    if (s.st === 'falta' && d.editar) return card('is-err', 'Próximo passo', 'Informar o CPF ou CNPJ do cliente', abre());
    // o documento é do imóvel: daqui só leva até lá
    if (d && d.im) return card(s.st === 'vence' ? 'is-warn' : 'is-err', s.st === 'vence' ? 'Perto de vencer no imóvel' : d.ruim ? 'Precisa de atenção no imóvel' : 'Falta um documento do imóvel', d.ruim || s.st === 'vence' ? `${what}: ${d.selo.toLowerCase()}` : what, go(imoveisDe(c.id, d.id), 'Abrir o imóvel'));
    if (s.st === 'falta') return d.ruim ? card('is-err', 'Precisa de atenção', `${what}: ${d.selo.toLowerCase()}`, abre('Abrir documento')) : card('is-err', 'Falta um documento', what, abre('Consultar ou enviar PDF'));
    if (s.st === 'vence') return card('is-warn', 'Perto de vencer', `${what} · ${d.selo.toLowerCase()}`, abre('Renovar'));
    const p = s.props[0];
    if (s.props.length > 1) return card('is-ok', 'Documentos em dia', 'Pronto para uma nova análise', go(imoveisDe(c.id), 'Escolher o imóvel'));
    return p.has_geometry || p.car_number ? card('is-ok', 'Documentos em dia', 'Pronto para uma nova análise', go(`/sisgeo?imovel=${p.id}`, 'Analisar área'))
      : card('is-ok', 'Documentos em dia', `Falta o perímetro de ${p.name}`, go(imoveisDe(c.id, p.id), 'Abrir o imóvel'));
  };
  // documentos pessoais guardados (CNH, RG, comprovante): tocar abre; nos três pontinhos, baixar, trocar e excluir
  const guardados = (c) => block('Documentos guardados', c.files.map((f) => {
    const url = `/sisgeo/clientes/${c.id}/documentos/${f.id}`;
    const dia = f.saved_at ? new Date(`${f.saved_at.slice(0, 19)}Z`).toLocaleDateString('pt-BR') : '';
    const it = (act, icon, t, cls = '') => `<button type="button" role="menuitem" class="${cls}" data-act="${act}" data-id="${c.id}" data-file="${f.id}">${ic(icon, 17)}${t}</button>`;
    return `<div class="cl-ar"><a class="ri-li cl-tr" href="${url}?ver=1" target="_blank" rel="noopener" aria-label="Ver ${esc(f.name)}"><span class="cl-ic">${ic('doc', 18)}</span><span class="ri-li-t"><b>${esc(f.name)}</b><small>${[f.pdf ? 'PDF' : 'Foto', window.SisgeoImovel.tamanho(f.size), dia].filter(Boolean).join(' · ')}</small></span></a>
      <div class="ri-menu" data-menu><button type="button" class="ri-ib is-plain" data-menu-b aria-haspopup="menu" aria-expanded="false" aria-label="Mais ações de ${esc(f.name)}" title="Mais ações">${ic('dots', 20, 3)}</button>
        <div class="ri-menu-p" role="menu" data-menu-p hidden><a role="menuitem" href="${url}?ver=1" target="_blank" rel="noopener">${ic('eye', 17)}Ver</a><a role="menuitem" href="${url}" download>${ic('down', 17)}Baixar</a>${it('file-edit', 'edit', 'Trocar nome ou arquivo')}<hr>${it('file-del', 'trash', 'Excluir', 'is-danger')}</div></div></div>`;
  }).join('') + `<button type="button" class="ri-li cl-tr" data-act="file-new" data-id="${c.id}"><span class="cl-ic">${ic('plus', 18, 2.2)}</span><span class="ri-li-t"><b>Guardar documento</b><small>CNH, RG, comprovante de residência</small></span></button>`);
  const sideClient = (c) => {
    const s = situacao(c);
    const reps = data.reports.filter((r) => r.client_id === c.id);
    const doc = String(c.document || '').replace(/\D+/g, '');
    const tel = c.phone ? `<a href="tel:${esc(c.phone.replace(/[^\d+]/g, ''))}">${esc(c.phone)}</a>` : '';
    const mail = c.email ? `<a href="mailto:${esc(c.email)}">${esc(c.email)}</a>` : '';
    const glebas = s.props.reduce((n, p) => n + (p.glebas || 0), 0);
    const um1 = s.props.length === 1 && s.props[0];
    const lista = imoveisDe(c.id);
    const tr = (href, icon, t, sub, selo = '') => `<a class="ri-li cl-tr" href="${href}"><span class="cl-ic">${ic(icon, 18)}</span><span class="ri-li-t"><b>${t}</b><small>${esc(sub)}</small></span>${selo}${ic('chev', 17, 2)}</a>`;
    const PILL = { falta: 'is-err', vence: 'is-warn', ok: 'is-ok', livre: '' };
    const dr = (d) => `<button type="button" class="ri-li cl-dc" data-id="${d.id}" ${d.editar ? 'data-act="edit-client"' : `aria-haspopup="dialog" data-act="doc" data-kind="${d.k}"`}><span class="ri-li-t"><b>${d.nome}</b></span><span class="ri-pill ${PILL[d.st]}">${esc(d.selo)}</span>${ic('chev', 16, 2)}</button>`;
    return `<div class="ri-fixo"><div class="ri-side-head"><span class="ri-av">${esc(initials(c.name))}</span><div class="ri-side-tt"><div class="ri-side-nm"><h3>${esc(c.name)}</h3>${copyIcon(c.name, 'Nome do cliente')}</div><p>${esc([c.document_label || 'Sem CPF ou CNPJ', cidade(c, s.props)].filter(Boolean).join(' · '))}</p></div>${menuClient(c)}
      <button type="button" class="ri-ib is-plain ri-side-x" data-side-close aria-label="Fechar">${ic('x', 18, 2)}</button></div></div>
      ${passo(c, s)}
      ${block('Trabalhos', tr(s.props.length ? lista : `/sisgeo/imoveis/novo?cliente=${c.id}`, 'home', 'Imóveis', s.props.length ? [plural(s.props.length, 'imóvel', 'imóveis'), s.ha ? fmtHa(s.ha) : ''].filter(Boolean).join(' · ') : 'Cadastre o primeiro', s.pend.length ? `<span class="ri-pill ${s.pend.some((d) => d.st === 'falta') ? 'is-err' : 'is-warn'}">${plural(s.pend.length, 'pendência', 'pendências')}</span>` : '')
    + tr(laudosDe(c.id), 'doc', 'Análises e laudos', reps.length ? plural(reps.length, 'laudo salvo', 'laudos salvos') : 'Nenhum laudo ainda')
    + (s.props.length ? tr(glebasDe(c.id), 'poli', 'Glebas', glebas ? plural(glebas, 'gleba', 'glebas') : 'Nenhuma ainda') : '')
    + tr(`/sisgeo/clientes/${c.id}/semoventes?de=cliente`, 'boi', 'Semoventes', c.livestock ? `${plural(c.livestock.animals, 'animal', 'animais')} em ${plural(c.livestock.places, 'imóvel', 'imóveis')}` : 'Relação ainda não montada')
    + `<div class="ri-li cl-tr is-breve" aria-disabled="true"><span class="cl-ic">${ic('banco', 18)}</span><span class="ri-li-t"><b>Projeto de crédito</b><small>Proposta para o banco</small></span><span class="ri-pill is-warn">Em breve</span></div>`)}
      ${window.SisgeoCessao.doCliente(c, data.properties, (pid) => imoveisDe(c.id, pid))}
      ${s.docs.length ? block('Documentos do cliente', s.docs.map(dr).join('')) : ''}
      ${guardados(c)}
      ${block('Contato', row(doc.length === 14 ? 'CNPJ' : 'CPF', c.document_label) + (c.birth_date_label ? row('Nascimento', c.birth_date_label) : '') + window.SisgeoImovel.linhasDoc(c).map(([a, b]) => row(a, b)).join('') + row('Telefone', c.phone, { html: tel }) + row('E-mail', c.email, { html: mail }) + row('Endereço', c.address_label))}
      ${c.notes ? `<div class="ri-note">${esc(c.notes)}</div>` : ''}`;
  };
  const sideReport = (r) => `<div class="ri-fixo">${head(ic('doc', 22), 'is-doc', r.property_name || 'Imóvel sem nome', `Laudo nº ${r.number} · ${r.created_at}`)}
      <div class="ri-acts">
        <a class="ri-btn is-primary" href="/sisgeo/laudos/${r.id}/pdf" download>${ic('down', 17)}Baixar PDF</a>
        <a class="ri-btn" href="/sisgeo/laudos/${r.id}/pdf?ver=1" target="_blank" rel="noopener">${ic('eye', 16)}Ver</a>
        ${r.has_geometry ? `<a class="ri-btn" href="/sisgeo?laudo=${r.id}">${ic('map', 16)}Reabrir no mapa</a>` : ''}
      </div></div>
      <div class="ri-kvs">
        ${kv('Fazenda', r.property_id ? `<a href="${DONO ? imoveisDe(DONO, r.property_id) : `/sisgeo/imoveis?imovel=${r.property_id}`}">${esc(r.property_name)}</a>` : r.property_name, !!r.property_id)}
        ${kv('Cliente', r.client_name || 'Sem cliente')}
        ${kv('Município', r.location)}
        ${kv('Área', r.area_ha != null ? r.area_label : '')}
        ${kv('Finalidade', r.purpose)}
        ${kv('CAR', r.car_number ? copyBtn(r.car_number, 'número do CAR') : '', true)}
        ${kv('Emitido em', r.created_at)}
      </div>
      <button type="button" class="ri-link is-danger" data-act="del-report" data-id="${r.id}">${ic('trash', 16)}Excluir laudo</button>`;

  const sideGleba = (g) => {
    const p = byId(data.properties, g.property_id);
    const [cor, selo] = seloGleba(g);
    const rever = !g.fits && !g.sent_at;
    return `<div class="ri-fixo">${head(ic('poli', 22), '', g.name, [p.name, g.description].join(' · '))}
      <div class="ri-acts is-two"><a class="ri-btn is-primary" href="${mapaGleba(g)}">${ic('map', 17)}${rever ? 'Rever no mapa' : 'Abrir no mapa'}</a>${rever ? '' : `<a class="ri-btn" href="/sisgeo/glebas/${g.id}/kml" download>${ic('down', 17)}Baixar KML</a>`}</div></div>
      ${rever ? '<div class="ri-note">O perímetro do imóvel mudou e esta gleba ficou fora da margem. Abra no mapa e ajuste o contorno.</div>' : ''}
      ${block('Gleba', `<div class="ri-fx"><span>Situação</span><div><span class="ri-pill ${cor}">${selo}</span></div></div>` + (g.sent_at ? row('Enviada em', g.sent_at, { copy: false }) : '') + row('Tipo', g.kind === 'cerca' ? 'Cerca' : 'Área', { copy: false })
    + row('Área', fmtHa(g.area_ha), { copy: false }) + row('Não cultivada', fmtHa(g.uncultivated_ha), { copy: false }) + row('Financiável', fmtHa(g.area_ha - g.uncultivated_ha), { copy: false }) + row('Margem', `${g.margin_m} m`, { copy: false }))}
      ${block('Dados para o banco', row('Beneficiário', g.beneficiary_name) + row('CPF ou CNPJ', g.beneficiary_label) + row('Código do INCRA', g.incra_code))}
      ${block('Imóvel', row('Nome', p.name, { copy: false, html: `<a href="${imoveisDe(DONO, p.id)}">${esc(p.name)}</a>` }) + row('Município', p.location, { copy: false }))}`;
  };

  function renderSide(parado) {
    if (PAG) return;
    const s = ui.sel;
    const item = s && byId({ gleba: data.glebas, prop: data.properties, client: data.clients, report: data.reports }[s.kind] || [], s.id);
    const html = item ? (FICHA ? `<button type="button" class="ci-volta" data-ci-volta>${ic('back', 18, 2.2)}Todos os imóveis</button>` : '') + { gleba: sideGleba, prop: FICHA ? fichaProp : sideProp, client: sideClient, report: sideReport }[s.kind](item)
      : FICHA ? '' : `<div class="ri-side-empty">${{ gleba: data.properties.length ? 'As glebas aparecem aqui. Toque em “Nova gleba” no imóvel para marcar a primeira.' : 'Os detalhes da gleba aparecem aqui.', report: 'Escolha um laudo na lista para ver os detalhes.', client: 'Escolha um cliente na lista para ver os imóveis e laudos dele.', prop: 'Escolha um imóvel na lista para ver os detalhes.' }[kind()]}</div>`;
    if (parado) { const y = sideIn.scrollTop; sideIn.innerHTML = html; sideIn.scrollTop = y; temMais(); mapaFicha(); return; }
    if (reduce || !wide()) { sideIn.innerHTML = html; temMais(); mapaFicha(); return; }
    sideIn.classList.add('is-swap');
    setTimeout(() => { sideIn.innerHTML = html; sideIn.classList.remove('is-swap'); sideIn.scrollTop = 0; temMais(); mapaFicha(); }, FICHA ? 140 : 90);
  }
  // sem barra de rolagem: um esmaecido no pé mostra que a ficha continua
  // e uma linha sob o cabeçalho, que fica fixo, mostra que há conteúdo por trás dele
  function temMais() {
    sideIn.classList.toggle('is-mais', sideIn.scrollHeight - sideIn.clientHeight - sideIn.scrollTop > 4);
    sideIn.classList.toggle('is-rolou', sideIn.scrollTop > 2);
  }
  sideIn.addEventListener('scroll', () => { temMais(); if (!wide()) fechaMenu(); }, { passive: true });

  // menu de três pontinhos: fecha ao clicar fora, com Esc e ao escolher
  const fechaMenu = (foco) => {
    const b = document.querySelector('[data-menu-b][aria-expanded="true"]'); // na ficha do imóvel e na página Documentos do cliente
    if (!b) return false;
    const p = b.nextElementSibling;
    b.setAttribute('aria-expanded', 'false');
    p.classList.remove('is-on');
    setTimeout(() => { if (b.getAttribute('aria-expanded') === 'false') { p.hidden = true; p.removeAttribute('style'); } }, reduce ? 0 : 150);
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
    // perto do pé da ficha o menu abre para cima, para não ficar cortado
    const rb = b.getBoundingClientRect(); const h = p.offsetHeight + 12;
    if (wide()) {
      // painel ao lado: sobe só perto do pé da ficha e se em cima houver mais espaço
      const lim = sideIn.getBoundingClientRect();
      const embaixo = Math.min(lim.bottom, innerHeight) - rb.bottom; const emcima = rb.top - Math.max(lim.top, 0);
      p.classList.toggle('is-cima', embaixo < h && emcima > embaixo);
    } else {
      // gaveta do tablet e do celular: o menu sai preso à tela, por cima da gaveta, sem ser cortado pela borda dela
      const cima = innerHeight - rb.bottom < h && rb.top > innerHeight - rb.bottom;
      p.classList.toggle('is-cima', cima);
      const w = p.offsetWidth;
      Object.assign(p.style, { position: 'fixed', zIndex: '1300', right: 'auto', bottom: 'auto',
        left: `${Math.max(8, Math.min(rb.right - w, innerWidth - w - 8))}px`,
        top: `${cima ? Math.max(8, rb.top - p.offsetHeight - 4) : rb.bottom + 4}px` });
    }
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
    // Clientes: tocar no cliente já abre a página de Imóveis dele
    if (row && row.dataset.row === 'client') { row.classList.add('is-indo'); location.href = imoveisDe(row.dataset.id); return; }
    if (row) { if (CEL() && celLista) { celLista = false; celModo(); scrollTo({ top: 0, behavior: reduce ? 'auto' : 'smooth' }); } select(row.dataset.row, Number(row.dataset.id)); }
  });
  if (FICHA) {
    root.addEventListener('click', (e) => {
      const f = e.target.closest('[data-ci-f]');
      if (f) { ui.celPend = !!f.dataset.ciF; celTopo(); return; }
      if (e.target.closest('[data-ci-volta]')) { celLista = true; celModo(); scrollTo({ top: 0 }); const r = $('.ci-im.is-on'); if (r) r.focus({ preventScroll: true }); }
    });
    addEventListener('resize', celModo);
  }
  list.addEventListener('keydown', (e) => {
    const row = e.target.closest('[data-row]');
    if (!row || e.target !== row) return;
    if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); if (row.dataset.row === 'client') { location.href = imoveisDe(row.dataset.id); return; } select(row.dataset.row, Number(row.dataset.id)); }
    if (['ArrowDown', 'ArrowUp', 'ArrowLeft', 'ArrowRight'].includes(e.key)) {
      e.preventDefault();
      const sib = ['ArrowDown', 'ArrowRight'].includes(e.key) ? row.nextElementSibling : row.previousElementSibling;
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
      <div class="bd">${rowsHtml || '<div class="it"><div class="it-v" style="color:#5B6660;font-weight:500">Complete o cadastro para copiar os dados daqui.</div></div>'}</div>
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

  // abre o site do INCRA, Receita Federal ou IBAMA com o documento copiado e a janelinha de dados ao lado
  const abreSite = async (qual, x) => {
    const items = [];
    const add = (label, display, copy) => { if (display) items.push({ label, display, copy: copy || display }); };
    const dono = qual === 'ccir' ? (x.client_id ? byId(data.clients, x.client_id) : null) : x;
    const doc = String((dono && dono.document) || '').replace(/\D+/g, '');
    const docNome = doc.length === 14 ? 'CNPJ' : 'CPF';
    let copiado = doc;
    let site = 'do IBAMA';
    let url = data.ibama_portal_url || 'https://servicos.ibama.gov.br/ctf/publico/areasembargadas/ConsultaPublicaAreasEmbargadas.php';
    let copiadoLabel = docNome;
    if (qual === 'ccir') {
      copiado = String(x.ccir_number || '').replace(/\D+/g, '');
      copiadoLabel = 'Código do imóvel';
      site = 'do INCRA';
      url = data.incra_ccir_portal_url || 'https://sncr.serpro.gov.br/ccir/emissao';
      const loc = splitCityUf(x.location);
      add('Código do imóvel', fmtCcir(x.ccir_number), copiado);
      add('UF', loc.uf);
      add('Município', loc.city);
      add(`${docNome} do titular`, dono && dono.document_label, doc);
    } else if (qual === 'cnd_itr') {
      copiado = String(x.itr_number || '').replace(/[^0-9a-z]+/gi, '').toUpperCase(); // os CIB novos têm letras
      copiadoLabel = 'Número do imóvel';
      site = 'da Receita Federal';
      url = data.rfb_cnd_itr_portal_url || 'https://servicos.receitafederal.gov.br/servico/certidoes/#/home/cib';
      add('CIB / NIRF', x.itr_number, copiado);
      add('Imóvel', x.name);
      add('Município / UF', x.location);
    } else if (qual === 'cnd_cpf') {
      copiado = doc;
      copiadoLabel = 'CPF';
      site = 'da Receita Federal';
      url = data.rfb_cnd_cpf_portal_url || 'https://servicos.receitafederal.gov.br/servico/certidoes/#/home/cpf';
      add('CPF do titular', x.document_label, doc);
      add('Data de nascimento', x.birth_date_label);
      add('Nome', x.name);
    } else if (qual === 'caf') {
      copiado = doc;
      copiadoLabel = 'CPF';
      site = 'do MDA (CAF)';
      url = data.mda_caf_portal_url || 'https://caf.mda.gov.br/consulta-publica/ufpa';
      add('CPF do agricultor', x.document_label, doc);
      add('Nome', x.name);
    } else {
      add(docNome, x.document_label, doc);
      add('Nome', x.name);
    }
    if (copiado && navigator.clipboard) navigator.clipboard.writeText(copiado).catch(() => {});
    await openFloatingHelper({ title: `Dados para o site ${site}`, subtitle: x.name || '', footer: `Esta janelinha fica ao lado do site ${site}`, items }, url);
    toast(copiado ? `${copiadoLabel} copiado. É só colar no site.` : `Site ${site} aberto em outra aba.`);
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
      case 'file-new': case 'file-edit':
        window.SisgeoImovel.abrir('documento', {
          csrf, cliente: c, doc: byId(c.files, Number(a.dataset.file)),
          aoSalvar: (out) => { recebe(out.data); renderSide(true); toast(out.message); },
        });
        break;
      case 'file-del': {
        const f = byId(c.files, Number(a.dataset.file));
        if (!(await confirmDel(`Excluir ${f.name}?`, `O arquivo sai da ficha de ${c.name}. Isso não pode ser desfeito.`))) break;
        try { const out = await post(`/sisgeo/clientes/${id}/documentos/${f.id}/excluir`); renderSide(true); toast(out.message); } catch (err) { toast(err.message, true); }
        break;
      }
      case 'go-client':
        location.href = `/sisgeo/clientes?ficha=${id}`;
        break;
      case 'del-prop':
        runDelete(`/sisgeo/imoveis/${id}/excluir`, `Excluir ${p.name}?`, `O cadastro e o perímetro saem da lista.${p.glebas ? ` ${plural(p.glebas, 'gleba será apagada', 'glebas serão apagadas')} junto.` : ''} ${p.reports ? `${plural(p.reports, 'laudo já salvo continua', 'laudos já salvos continuam')} em Laudos.` : 'Isso não pode ser desfeito.'}`);
        break;
      case 'del-client':
        runDelete(`/sisgeo/clientes/${id}/excluir`, `Excluir ${c.name}?`, c.properties ? `${plural(c.properties, 'imóvel fica', 'imóveis ficam')} sem cliente, mas continuam cadastrados. Os laudos continuam salvos.${c.livestock ? ' A relação de semoventes é apagada.' : ''}${c.files.length ? ` ${plural(c.files.length, 'documento guardado é apagado', 'documentos guardados são apagados')} junto.` : ''}` : `O cliente sai da lista.${c.livestock ? ' A relação de semoventes é apagada junto.' : ''}${c.files.length ? ` ${plural(c.files.length, 'documento guardado é apagado', 'documentos guardados são apagados')} junto.` : ''} Isso não pode ser desfeito.`);
        break;
      case 'del-report':
        runDelete(`/sisgeo/laudos/${id}/excluir`, `Excluir o laudo nº ${r.number}?`, 'O PDF salvo é apagado do SiSFarm. O código de verificação impresso continua válido. Isso não pode ser desfeito.');
        break;
      case 'cessao': {
        window.SisgeoCessao.acao(a, p, {
          csrf, data, avisa: toast, confirma: confirmDel,
          aoMudar: (d, msg) => { if (d) recebe(d); fillFilters(); renderSummary(); renderList(true); renderSide(true); if (msg) toast(msg); },
        });
        break;
      }
      case 'dx': window.SisgeoDocumentos.acao(a, p, { csrf, avisa: toast }); break;
      case 'doc': abreDoc(a.dataset.kind, (a.dataset.kind === 'ccir' || a.dataset.kind === 'cnd_itr') ? p : c); break;
      default:
    }
  });
  document.addEventListener('keydown', (e) => { if (e.key === 'Escape' && dlg.hidden) closeSheet(); });

  // ------------------------------------------------------------ cliente (janela em sisgeo_imovel.js)
  function openClient(c) {
    window.SisgeoImovel.abrir('cliente', {
      csrf, cliente: c,
      aoSalvar: (out) => {
        recebe(out.data);
        ui.sel = { kind: 'client', id: out.id };
        if (!c) { ui.f = ''; ui.q = ''; qEl.value = ''; } // o recém-cadastrado aparece mesmo com um filtro ligado
        renderAll(); toast(out.message || 'Cliente salvo.');
      },
    });
  }

  // abre já no item pedido pela URL (?imovel=ID na página de Imóveis)
  if (VIEW === 'imoveis' && ui.prop && byId(data.properties, ui.prop)) { ui.sel = { kind: 'prop', id: Number(ui.prop) }; ui.prop = ''; }
  const ficha = params.get('ficha');
  if (VIEW === 'clientes' && ficha && byId(data.clients, ficha)) ui.sel = { kind: 'client', id: Number(ficha) };
  const laudo = params.get('laudo');
  if (VIEW === 'laudos' && laudo && byId(data.reports, laudo)) ui.sel = { kind: 'report', id: Number(laudo) };
  const pediu = ui.sel;
  renderAll();
  if ((ficha || laudo || params.get('imovel')) && pediu && !wide()) select(pediu.kind, pediu.id);
  // vindo do menu ⋯ do resumo do cliente: já abre a edição ou a confirmação de exclusão
  if (VIEW === 'clientes' && ficha && byId(data.clients, ficha) && (params.has('editar') || params.has('excluir'))) {
    const quer = params.has('editar') ? 'edit-client' : 'del-client';
    history.replaceState(null, '', `/sisgeo/clientes?ficha=${ficha}`);
    const b = document.createElement('button');
    b.type = 'button'; b.hidden = true; b.dataset.act = quer; b.dataset.id = ficha;
    root.append(b); b.click(); b.remove();
  }
  if (VIEW === 'clientes' && params.has('novo')) { history.replaceState(null, '', '/sisgeo/clientes'); openClient(null); }
  if (VIEW === 'imoveis' && params.get('salvo') && ui.sel) {
    toast('Imóvel salvo.');
    history.replaceState(null, '', `${location.pathname}?imovel=${ui.sel.id}`);
  }
})();
