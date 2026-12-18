/* SiSGeo · Configurações › Contratos padrão.
   Um contrato padrão por tipo de cessão: a versão em uso, o rascunho e o histórico em linha do tempo, com o painel da versão
   escolhida. Aprovar, voltar a usar e excluir pedem confirmação; a única versão de um tipo não pode ser excluída. */
(() => {
  const root = document.querySelector('[data-cfc]');
  const raw = document.querySelector('[data-cfc-data]');
  if (!root || !raw) return;
  const csrf = root.dataset.csrf || '';
  let P = JSON.parse(raw.textContent);
  const S = { kind: P.kind || 'comodato', sel: null, filter: 'todas', menu: null, busy: false, toast: null };
  const reduz = () => matchMedia('(prefers-reduced-motion: reduce)').matches;
  const phone = () => matchMedia('(max-width: 639px)').matches;
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const pl = (n, one, many) => `${n} ${n === 1 ? one : many}`;
  const I = {
    rs: 'M12 3v18M16 7.5c-.8-1.5-2.3-2-4-2-2.2 0-4 1.2-4 3s1.8 2.6 4 3 4 1.2 4 3-1.8 3-4 3c-1.8 0-3.4-.7-4.2-2.2',
    boi: 'M6 8C4 8 3 6.5 3 5c2 0 3.5.5 4.5 2h9C17.5 5.5 19 5 21 5c0 1.5-1 3-3 3M7 8c0 5 1 8 2 10 .6 1.3 1.7 2 3 2s2.4-.7 3-2c1-2 2-5 2-10',
    cfg: 'M12 15a3 3 0 1 0 0-6 3 3 0 0 0 0 6zM19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06A1.65 1.65 0 0 0 4.68 15a1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06A1.65 1.65 0 0 0 9 4.68a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06A1.65 1.65 0 0 0 19.4 9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z',
    doc: 'M14 3H6a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V9zM14 3v6h6M8 13h8M8 17h8',
    laudo: 'M7 3h7l4 4v14H7zM14 3v4h4M10 12h5M10 16h5',
    emp: 'M4 21V5a2 2 0 0 1 2-2h7a2 2 0 0 1 2 2v16M15 9h3a2 2 0 0 1 2 2v10M2 21h20',
    selo: 'M12 2l2.4 2.2 3.2-.4.9 3.1 2.8 1.6-1 3 1 3-2.8 1.6-.9 3.1-3.2-.4L12 22l-2.4-2.2-3.2.4-.9-3.1L2.7 15.5l1-3-1-3 2.8-1.6.9-3.1 3.2.4zM8.5 12l2.5 2.5 4.5-5',
    lapis: 'M12 20h9M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4z',
    arq: 'M3 4h18v4H3zM5 8v12h14V8M10 12h4',
    folha: 'M11 20A7 7 0 0 1 4 13c0-6 7-10 16-10 0 9-4 16-10 16zM4 21c3-5 6-8 10-10',
    hist: 'M3 12a9 9 0 1 0 3-6.7L3 8M3 3v5h5M12 7v5l3 2',
    eye: 'M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12zM12 15a3 3 0 1 0 0-6 3 3 0 0 0 0 6z',
    dots: 'M12 6h.01M12 12h.01M12 18h.01',
    ok: 'M20 6 9 17l-5-5',
    volta: 'M3 12a9 9 0 1 0 3-6.7L3 8M3 3v5h5',
    copia: 'M9 9h11v11H9zM5 15H4V4h11v1',
    lixo: 'M3 6h18M8 6V4h8v2M6 6l1 14h10l1-14',
    x: 'M6 6l12 12M18 6 6 18',
    info: 'M12 22a10 10 0 1 0 0-20 10 10 0 0 0 0 20zM12 16v-4M12 8h.01',
    planilha: 'M4 4h16v16H4zM4 10h16M4 15h16M10 4v16',
    lock: 'M5 11h14v10H5zM8 11V7a4 4 0 0 1 8 0v4',
  };
  const ic = (k, s = 18, w = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${I[k]}"/></svg>`;

  const K = () => P.kinds.find((k) => k.kind === S.kind) || P.kinds[0];
  const phase = (v) => (v.status === 'rascunho' ? ['draft', 'lapis', 'is-draft', 'Rascunho'] : v.status === 'ativo' ? ['live', 'selo', 'is-live', 'Padrão em uso']
    : v.sisgeo ? ['base', 'folha', 'is-base', 'Modelo do SiSGeo'] : ['old', 'arq', 'is-old', 'Anterior']);
  const initials = (name) => (name === 'SiSGeo' ? 'S' : String(name || '?').trim().charAt(0).toUpperCase());
  const editUrl = () => `/sisgeo/configuracoes/contratos/${S.kind}/editar`;
  const pdfUrl = (v) => `/sisgeo/configuracoes/contratos/versoes/${v.id}/pdf`;
  const selected = () => {
    const k = K();
    return k.versions.find((v) => v.id === S.sel) || k.active || k.versions[0];
  };

  // ------------------------------------------------------------------ desenho
  const header = () => {
    const k = K();
    return `<div class="cfc-head"><div class="cfc-head-t"><span class="cfc-hic">${ic('cfg', 24, 1.8)}</span><div><small>Empresa · Configurações</small><h1>Contratos padrão</h1></div></div>
      <div class="cfc-head-a">${k.active ? `<a class="cfc-btn cfc-hide-m" href="${pdfUrl(k.active)}" target="_blank" rel="noopener">${ic('eye', 17)}Ver padrão em PDF</a>` : ''}
        <a class="cfc-btn is-primary" href="${editUrl()}">${ic('lapis', 17)}${k.draft ? 'Continuar rascunho' : 'Editar contrato padrão'}</a></div></div>
      <nav class="cfc-sec" aria-label="Seções das configurações"><span class="is-on" aria-current="page">${ic('doc', 17)}Contratos</span><a href="/sisgeo/configuracoes/planilhas">${ic('planilha', 17)}Planilhas</a><a href="/sisgeo/configuracoes/pastos-rebanho">${ic('boi', 17)}Pastos e rebanho</a><a href="/sisgeo/configuracoes/valor-animais">${ic('rs', 17)}Valor dos animais</a><a href="/sisgeo/configuracoes/laudos">${ic('laudo', 17)}Laudos</a><a href="/sisgeo/empresa">${ic('emp', 17)}Dados da empresa</a></nav>`;
  };
  const kpis = () => {
    const k = K();
    const a = k.active;
    return `<div class="cfc-kpis">
      <div class="cfc-kpi"><i style="background:#446A36;color:#fff">${ic('selo', 20, 2)}</i><span><small>Padrão em uso</small><b>${a ? `Versão ${a.number}` : '—'}</b></span></div>
      <div class="cfc-kpi"><i style="background:#EEF3EB;color:#294127">${ic('doc', 20)}</i><span><small>Contratos com ele</small><b>${k.with_active} <em>de ${k.contracts}</em></b></span></div>
      <div class="cfc-kpi"><i style="background:#FFF6E5;color:#D18A00">${ic('lapis', 20)}</i><span><small>Rascunho</small><b>${k.draft ? `Versão ${k.draft.number}` : 'Nenhum'}</b>${k.draft ? '<em>falta aprovar</em>' : ''}</span></div>
      <div class="cfc-kpi"><i style="background:#EEF1ED;color:#5B6660">${ic('hist', 20)}</i><span><small>Versões guardadas</small><b>${k.versions.filter((v) => v.status !== 'rascunho').length}</b></span></div></div>`;
  };
  const menuItems = (v) => {
    const k = K();
    const only = v.status === 'ativo' && !k.versions.some((x) => x.status === 'anterior');
    const items = [];
    if (v.status === 'rascunho') {
      items.push(`<a class="cfc-mi" role="menuitem" href="${editUrl()}">${ic('lapis')}Continuar editando</a>`);
      items.push(`<button type="button" class="cfc-mi" role="menuitem" data-approve>${ic('ok', 18, 2.2)}Aprovar como padrão</button>`);
      items.push('<div class="cfc-sep"></div>');
      items.push(`<button type="button" class="cfc-mi is-red" role="menuitem" data-discard>${ic('x')}Descartar o rascunho</button>`);
      return items.join('');
    }
    items.push(`<a class="cfc-mi" role="menuitem" href="${pdfUrl(v)}" target="_blank" rel="noopener">${ic('eye')}Ver como fica no PDF</a>`);
    if (v.status === 'anterior') items.push(`<button type="button" class="cfc-mi" role="menuitem" data-use="${v.id}">${ic('volta')}Voltar a usar esta versão</button>`);
    items.push(`<button type="button" class="cfc-mi" role="menuitem" data-from="${v.id}">${ic('copia')}${v.status === 'ativo' && !k.draft ? `Editar (cria a versão ${Math.max(...k.versions.map((x) => x.number)) + 1})` : 'Começar rascunho a partir desta'}</button>`);
    items.push('<div class="cfc-sep"></div>');
    items.push(only ? `<button type="button" class="cfc-mi" role="menuitem" disabled>${ic('lock')}<span>Excluir<small>É o único contrato padrão de ${esc(k.label.toLowerCase())}, por isso não pode ser excluído.</small></span></button>`
      : `<button type="button" class="cfc-mi is-red" role="menuitem" data-del="${v.id}">${ic('lixo')}Excluir a versão ${v.number}</button>`);
    return items.join('');
  };
  const event = (v, i, all) => {
    const [, icon, cls, label] = phase(v);
    const sel = selected();
    const d = v.diff || {};
    const dif = [d.added ? `<span class="is-add">+${pl(d.added, 'cláusula', 'cláusulas')}${v.status === 'rascunho' ? ' nova' + (d.added > 1 ? 's' : '') : ''}</span>` : '',
      d.changed ? `<span class="is-mod">${pl(d.changed, 'alterada', 'alteradas')}</span>` : '', d.removed ? `<span class="is-del">−${pl(d.removed, 'retirada', 'retiradas')}</span>` : '',
      `<span class="is-n">${pl(v.count, 'cláusula', 'cláusulas')}</span>`, v.status !== 'rascunho' ? `<span class="is-n">${pl(v.used, 'contrato', 'contratos')}</span>` : ''].join('');
    const up = i >= all.length - 2 && all.length > 2;
    return `<div class="cfc-ev${sel && sel.id === v.id ? ' is-sel' : ''}" data-sel="${v.id}" style="animation-delay:${reduz() ? 0 : i * 30}ms">
      <span class="cfc-node ${cls}">${ic(icon, 21, 2)}</span>
      <div class="cfc-evb"><div class="cfc-evh"><b>Versão ${v.number}</b><span class="cfc-chip ${cls}">${label}</span>${v.sisgeo && v.status === 'ativo' ? '<span class="cfc-chip is-base">Modelo do SiSGeo</span>' : ''}</div>
        <div class="cfc-evm"><span class="cfc-av${v.by === 'SiSGeo' ? ' is-base' : ''}" aria-hidden="true">${esc(initials(v.by))}</span><span>${esc(v.by)} · ${esc(v.when)}</span></div>
        ${v.note && !phone() ? `<div class="cfc-note">“${esc(v.note)}”</div>` : ''}<div class="cfc-dif">${dif}</div></div>
      <div class="cfc-menu"><button type="button" class="cfc-ib" data-menu="${v.id}" aria-haspopup="menu" aria-expanded="${S.menu === v.id && !phone()}" aria-label="Mais ações da versão ${v.number}">${ic('dots', 20, 2.6)}</button>
        ${S.menu === v.id && !phone() ? `<div class="cfc-pop${up ? ' is-up' : ''}" role="menu">${menuItems(v)}</div>` : ''}</div></div>`;
  };
  const list = () => {
    const k = K();
    const vs = k.versions.filter((v) => S.filter === 'todas' || (S.filter === 'rascunho' ? v.status === 'rascunho' : v.status !== 'rascunho'));
    const f = (key, label) => `<button type="button" data-filter="${key}" aria-pressed="${S.filter === key}">${label}</button>`;
    return `<section class="cfc-card cfc-list" aria-label="Histórico de versões">
      <div class="cfc-kinds" role="tablist">${P.kinds.map((x) => `<button type="button" role="tab" data-kind="${x.kind}" aria-selected="${x.kind === S.kind}">${ic('doc', 17)}${esc(x.label)}<u>${x.versions.length}</u></button>`).join('')}</div>
      ${k.draft ? `<div class="cfc-draft"><span class="cfc-node is-draft">${ic('lapis', 21, 2)}</span><span class="cfc-tx"><b>Rascunho da versão ${k.draft.number}</b><small>Só passa a valer depois de aprovado. Até lá, os contratos novos usam a versão ${k.active ? k.active.number : ''}.</small></span>
        <div class="cfc-draft-a"><button type="button" class="cfc-btn" data-discard>${ic('x', 16)}Descartar</button><a class="cfc-btn" href="${editUrl()}">${ic('lapis', 16)}Editar</a><button type="button" class="cfc-btn is-primary" data-approve>${ic('ok', 17, 2.4)}Aprovar</button></div></div>` : ''}
      <div class="cfc-lh"><span><b>Histórico de versões</b><small>As versões ficam guardadas até alguém excluir.</small></span><div class="cfc-fch">${f('todas', 'Todas')}${f('aprovadas', 'Aprovadas')}${f('rascunho', 'Rascunho')}</div></div>
      <div class="cfc-legend" aria-hidden="true"><span><i style="background:#446A36"></i>Em uso</span><span><i style="background:#F2C46B"></i>Rascunho</span><span><i style="background:#C9D2C6"></i>Anterior</span><span><i style="background:#8DB3E2"></i>Modelo do SiSGeo</span></div>
      <div class="cfc-tl">${vs.length ? vs.map(event).join('') : `<div class="cfc-empty">${S.filter === 'rascunho' ? 'Não há rascunho agora. Use “Editar contrato padrão” para começar um.' : 'Nenhuma versão aqui.'}</div>`}</div></section>`;
  };
  const panel = () => {
    const v = selected();
    if (!v) return '';
    const [, icon, cls, label] = phase(v);
    const color = { 'is-live': '#1F7A3A', 'is-draft': '#8A5A00', 'is-base': '#1F5FA8', 'is-old': '#5B6660' }[cls];
    const acts = v.status === 'rascunho'
      ? `<a class="cfc-btn" href="${editUrl()}">${ic('lapis', 16)}Continuar editando</a><button type="button" class="cfc-btn is-primary" data-approve>${ic('ok', 17, 2.4)}Aprovar</button>`
      : `<a class="cfc-btn" href="${pdfUrl(v)}" target="_blank" rel="noopener">${ic('eye', 17)}Ver PDF</a><button type="button" class="cfc-btn" data-from="${v.id}">${ic('copia', 16)}Rascunho a partir desta</button>`;
    return `<aside class="cfc-card cfc-pan" aria-label="Versão escolhida" data-pan="${v.id}">
      <div class="cfc-ph"><div class="cfc-ph-t"><span class="cfc-node ${cls}">${ic(icon, 20, 2)}</span><span class="cfc-tx"><small style="color:${color}">${label}</small><b>${esc(K().label)} · versão ${v.number}</b></span></div>
        <div class="cfc-facts"><div><small>${v.status === 'rascunho' ? 'Em edição por' : 'Aprovada por'}</small><b>${esc(v.by)}</b></div><div><small>${v.status === 'rascunho' ? 'Cláusulas' : 'Contratos feitos com ela'}</small><b>${v.status === 'rascunho' ? v.count : pl(v.used, 'contrato', 'contratos')}</b></div></div></div>
      <div class="cfc-pb"><b>CLÁUSULAS · ${v.count}</b><div style="margin-top:6px">${v.clauses.map((c, i) => `<div class="cfc-cl"><i>${i + 1}</i><span><b>${esc(c.title)}</b>${c.origin ? `<small>${esc(c.origin)}</small>` : ''}</span></div>`).join('')}</div></div>
      <div class="cfc-pf">${acts}</div></aside>`;
  };
  const render = () => {
    root.innerHTML = `${header()}${kpis()}<div class="cfc-grid">${list()}${panel()}</div><div data-layer></div><div data-toast-box></div>`;
    drawToast();
  };
  const drawToast = () => {
    const box = root.querySelector('[data-toast-box]');
    if (box) box.innerHTML = S.toast ? `<div class="cfc-toast${S.toast.err ? ' is-err' : ''}" role="${S.toast.err ? 'alert' : 'status'}">${esc(S.toast.text)}</div>` : '';
  };
  let toastTimer;
  const say = (text, err = false) => {
    S.toast = { text, err };
    drawToast();
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => { S.toast = null; drawToast(); }, 4200);
  };

  // ------------------------------------------------------------------ janelas
  let back = null;
  const layer = () => root.querySelector('[data-layer]');
  const close = () => {
    const l = layer();
    if (!l || !l.innerHTML) return;
    l.innerHTML = '';
    if (back && document.contains(back)) back.focus();
  };
  const dialog = (title, text, body, okLabel, okClass, onOk) => {
    back = document.activeElement;
    layer().innerHTML = `<div class="cfc-shade" data-x></div><div class="cfc-dlg" role="dialog" aria-modal="true" aria-labelledby="cfc-dt">
      <header><div style="flex:1"><h2 id="cfc-dt">${esc(title)}</h2>${text ? `<p>${esc(text)}</p>` : ''}</div><button type="button" class="cfc-ib" data-x aria-label="Fechar">${ic('x', 18, 2)}</button></header>
      <div class="cfc-dlg-b">${body}</div>
      <footer><button type="button" class="cfc-btn" data-x>Cancelar</button><button type="button" class="cfc-btn ${okClass}" data-ok>${okLabel}</button></footer></div>`;
    const dlg = layer().querySelector('.cfc-dlg');
    (dlg.querySelector('textarea,input:checked') || dlg.querySelector('[data-ok]')).focus();
    dlg.querySelector('[data-ok]').addEventListener('click', () => onOk(dlg));
  };
  const sheet = (v) => {
    back = document.activeElement;
    const [, icon, cls, label] = phase(v);
    layer().innerHTML = `<div class="cfc-shade" data-x></div><div class="cfc-sheet" role="dialog" aria-modal="true" aria-label="Ações da versão ${v.number}"><span class="cfc-sheet-g" aria-hidden="true"></span>
      <div class="cfc-sheet-h"><span class="cfc-node ${cls}" style="width:40px;height:40px">${ic(icon, 20, 2)}</span><span class="cfc-tx"><b>Versão ${v.number} · ${label}</b><small>${esc(v.by)} · ${esc(v.when)}</small></span></div>
      ${v.note ? `<div class="cfc-note" style="margin:0 12px 8px">“${esc(v.note)}”</div>` : ''}${menuItems(v)}</div>`;
    const first = layer().querySelector('.cfc-mi:not(:disabled)');
    if (first) first.focus();
  };

  const post = async (url, data) => {
    const body = new URLSearchParams({ csrf_token: csrf, ...data });
    try {
      const r = await fetch(url, { method: 'POST', body, headers: { Accept: 'application/json' }, credentials: 'same-origin' });
      return await r.json();
    } catch (x) {
      return { ok: false, message: 'Não consegui falar com o servidor. Confira a internet e tente de novo.' };
    }
  };
  const run = async (url, data, after) => {
    if (S.busy) return;
    S.busy = true;
    const btn = root.querySelector('[data-ok]');
    if (btn) { btn.disabled = true; btn.textContent = 'Aguarde…'; }
    const out = await post(url, data);
    S.busy = false;
    if (!out.ok) {
      if (btn) { btn.disabled = false; btn.textContent = 'Tentar de novo'; }
      say(out.message || 'Não deu certo agora. Tente de novo.', true);
      return;
    }
    close();
    if (out.page) { P = { ...out.page, kind: S.kind }; }
    S.menu = null;
    if (after) { after(out); return; }
    S.sel = null;
    render();
    say(out.message);
  };

  const approve = () => {
    const k = K();
    const d = k.draft;
    if (!d) return;
    const drafts = k.versions.length ? '' : '';
    dialog(`Aprovar a versão ${d.number} como contrato padrão?`, `Ela passa a ser a base dos contratos de ${k.label.toLowerCase()} novos.${k.active ? ` A versão ${k.active.number} vai para o histórico e pode voltar a ser usada quando quiser.` : ''}`,
      `<label class="cfc-fld">O que mudou <em>(opcional, aparece no histórico)</em><textarea maxlength="300" data-note placeholder="Ex.: Cláusula nova de cercas e porteiras."></textarea></label>
       <div class="cfc-imp"><span style="color:#1F7A3A">${ic('ok', 18, 2.4)}</span><span><b>Contratos em rascunho</b> que seguem o padrão em uso, sem cláusulas mudadas, passam a usar a versão ${d.number}.</span></div>
       <div class="cfc-imp"><span style="color:#5B6660">${ic('lock', 18)}</span><span><b>Contratos emitidos e assinados</b> não mudam. Contrato que teve as cláusulas editadas também fica como está.</span></div>${drafts}`,
      `${ic('ok', 17, 2.4)}Aprovar versão ${d.number}`, 'is-primary',
      (dlg) => run(`/sisgeo/configuracoes/contratos/${S.kind}/aprovar`, { note: dlg.querySelector('[data-note]').value }));
  };
  const discard = () => {
    const d = K().draft;
    if (!d) return;
    dialog(`Descartar o rascunho da versão ${d.number}?`, 'As mudanças desse rascunho se perdem. O contrato padrão em uso não muda.', '', `${ic('x', 17)}Descartar`, 'is-danger',
      () => run(`/sisgeo/configuracoes/contratos/${S.kind}/descartar`, {}));
  };
  const useVersion = (id) => {
    const k = K();
    const v = k.versions.find((x) => x.id === id);
    dialog(`Voltar a usar a versão ${v.number}?`, `Ela volta a ser o padrão dos contratos de ${k.label.toLowerCase()} novos.${k.active ? ` A versão ${k.active.number} vai para o histórico.` : ''}`,
      `<div class="cfc-imp"><span style="color:#5B6660">${ic('lock', 18)}</span><span>Contratos emitidos e assinados não mudam.</span></div>`,
      `${ic('volta', 17)}Usar a versão ${v.number}`, 'is-primary', () => run(`/sisgeo/configuracoes/contratos/versoes/${id}/usar`, {}));
  };
  const fromVersion = (id) => {
    const k = K();
    const v = k.versions.find((x) => x.id === id);
    const go = () => run(`/sisgeo/configuracoes/contratos/versoes/${id}/rascunho`, {}, () => { location.href = editUrl(); });
    if (!k.draft) { go(); return; }
    dialog(`Trocar o rascunho pelo texto da versão ${v.number}?`, `Já existe o rascunho da versão ${k.draft.number}. O conteúdo dele vai ser trocado pelo da versão ${v.number}.`, '',
      `${ic('copia', 17)}Trocar e editar`, 'is-primary', go);
  };
  const remove = (id) => {
    const k = K();
    const v = k.versions.find((x) => x.id === id);
    const keep = v.used ? ` Os ${pl(v.used, 'contrato feito', 'contratos feitos')} com ela não mudam: cada um guarda a sua cópia das cláusulas.` : '';
    if (v.status === 'ativo') {
      const others = k.versions.filter((x) => x.status === 'anterior');
      dialog(`Excluir a versão ${v.number}, que está em uso?`, `Sempre precisa haver um contrato padrão de ${k.label.toLowerCase()}. Escolha qual versão passa a valer no lugar dela.`,
        `${others.map((o, i) => `<label class="cfc-rad"><input type="radio" name="cfc-repl" value="${o.id}"${i === 0 ? ' checked' : ''}><span class="cfc-tx"><b>Versão ${o.number}</b><small>${esc(o.by)} · ${esc(o.when)}</small></span></label>`).join('')}
         <div class="cfc-imp is-red"><span style="color:#B42318">${ic('info', 18)}</span><span>A exclusão <b>não pode ser desfeita</b>.${esc(keep)}</span></div>`,
        `${ic('lixo', 17)}Excluir e usar a escolhida`, 'is-danger',
        (dlg) => run(`/sisgeo/configuracoes/contratos/versoes/${id}/excluir`, { replacement: (dlg.querySelector('input[name="cfc-repl"]:checked') || {}).value || '' }));
      return;
    }
    dialog(`Excluir a versão ${v.number}?`, 'Ela sai do histórico.', `<div class="cfc-imp is-red"><span style="color:#B42318">${ic('info', 18)}</span><span>A exclusão <b>não pode ser desfeita</b>.${esc(keep)}</span></div>`,
      `${ic('lixo', 17)}Excluir a versão ${v.number}`, 'is-danger', () => run(`/sisgeo/configuracoes/contratos/versoes/${id}/excluir`, {}));
  };

  // ------------------------------------------------------------------ cliques e teclado
  root.addEventListener('click', (e) => {
    if (e.target.closest('[data-x]')) { close(); return; }
    const t = e.target.closest('button,a,[data-sel]');
    if (!t) { if (S.menu) { S.menu = null; render(); } return; }
    const d = t.dataset;
    if (t.tagName === 'A') return;
    if (d.menu) {
      const id = Number(d.menu);
      if (phone()) { const v = K().versions.find((x) => x.id === id); S.menu = null; sheet(v); return; }
      S.menu = S.menu === id ? null : id;
      render();
      const first = root.querySelector('.cfc-pop .cfc-mi:not(:disabled)');
      if (first) first.focus();
      return;
    }
    const hadMenu = S.menu;
    S.menu = null;
    if (d.kind) { S.kind = d.kind; S.sel = null; history.replaceState(null, '', `?tipo=${S.kind}`); render(); return; }
    if (d.filter) { S.filter = d.filter; render(); return; }
    if ('approve' in d) { close(); render(); approve(); return; }
    if ('discard' in d) { close(); render(); discard(); return; }
    if (d.use) { close(); render(); useVersion(Number(d.use)); return; }
    if (d.from) { close(); render(); fromVersion(Number(d.from)); return; }
    if (d.del) { close(); render(); remove(Number(d.del)); return; }
    if (d.sel && !e.target.closest('.cfc-menu')) {
      const id = Number(d.sel);
      if (phone()) { sheet(K().versions.find((x) => x.id === id)); return; }
      S.sel = id;
      render();
      return;
    }
    if (hadMenu) render();
  });
  document.addEventListener('click', (e) => { if (S.menu && e.target.isConnected && !root.contains(e.target)) { S.menu = null; render(); } });
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    if (layer() && layer().innerHTML) { close(); return; }
    if (S.menu) { const id = S.menu; S.menu = null; render(); const b = root.querySelector(`[data-menu="${id}"]`); if (b) b.focus(); }
  });

  render();
})();
