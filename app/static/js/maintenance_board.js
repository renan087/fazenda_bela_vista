/* Manutenções — lista com filtros, paginação e painel lateral (canvas "Manutenções — nova página").
   Os dados vêm prontos do servidor (data-mt-data); aqui só filtra, pagina, seleciona e desenha o painel. */
(function () {
  'use strict';
  const root = document.querySelector('[data-mt-root]');
  const dataEl = document.querySelector('[data-mt-data]');
  // menu "Mais opções" do topo fecha ao clicar fora e com Esc
  const headMenu = document.querySelector('[data-mt-head-menu]');
  if (headMenu) {
    document.addEventListener('click', (e) => { if (headMenu.open && !headMenu.contains(e.target)) headMenu.open = false; });
    document.addEventListener('keydown', (e) => { if (e.key === 'Escape' && headMenu.open) headMenu.open = false; });
  }
  if (!root || !dataEl) return;
  const ROWS = JSON.parse(dataEl.textContent || '[]');
  const byId = Object.fromEntries(ROWS.map((r) => [String(r.id), r]));
  const $ = (s, el) => (el || document).querySelector(s);
  const $$ = (s, el) => Array.from((el || document).querySelectorAll(s));
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const panel = $('[data-mt-panel]');
  const search = $('[data-mt-search]');
  const machineSel = $('[data-mt-machine]');
  const typeSel = $('[data-mt-type]');
  const empty = $('[data-mt-empty]');
  const narrow = window.matchMedia('(max-width: 1023px)');
  const OPEN = new Set(['late', 'soon', 'doing', 'todo']);
  let filter = 'todo';
  let selected = null;
  let tab = 'det';

  const matches = (row) => {
    const b = row.dataset.bucket;
    if (filter === 'todo' && !OPEN.has(b)) return false;
    if (filter !== 'todo' && filter !== 'all' && b !== filter) return false;
    if (machineSel && machineSel.value && row.dataset.asset !== machineSel.value) return false;
    if (typeSel && typeSel.value && row.dataset.type !== typeSel.value) return false;
    return true;
  };

  // ---- paginação (10, 30, 50 ou 100; a escolha fica salva neste navegador)
  const pager = $('[data-mt-pager]');
  const pgInfo = $('[data-mt-pg-info]');
  const pgNums = $('[data-mt-pg-nums]');
  const pgSize = $('[data-mt-pg-size]');
  const SIZES = [10, 30, 50, 100];
  let perPage = 10;
  try { const saved = Number(localStorage.getItem('mt-per-page')); if (SIZES.includes(saved)) perPage = saved; } catch (e) { /* sem armazenamento */ }
  if (pgSize) pgSize.value = String(perPage);
  let page = 1;
  let matched = [];
  const pageNumbers = (total, cur) => {
    if (total <= 7) return Array.from({ length: total }, (_, i) => i + 1);
    const list = [...new Set([1, total, cur - 1, cur, cur + 1])].filter((n) => n >= 1 && n <= total).sort((a, b) => a - b);
    const out = [];
    list.forEach((n, i) => { if (i && n - list[i - 1] > 1) out.push(0); out.push(n); });
    return out;
  };
  function paginate() {
    const total = matched.length;
    const pages = Math.max(1, Math.ceil(total / perPage));
    page = Math.min(Math.max(1, page), pages);
    const start = (page - 1) * perPage;
    $$('[data-mt-row]', root).forEach((row) => { row.hidden = true; });
    matched.slice(start, start + perPage).forEach((row) => { row.hidden = false; });
    if (!pager) return;
    pager.hidden = total === 0;
    if (pgInfo) pgInfo.innerHTML = `Mostrando <b>${start + 1}–${Math.min(start + perPage, total)}</b> de <b>${total} ${total === 1 ? 'manutenção' : 'manutenções'}</b>`;
    if (pgNums) {
      pgNums.hidden = pages <= 1;
      pgNums.innerHTML = pages <= 1 ? '' : [
        `<button type="button" data-mt-pg="${page - 1}" aria-label="Página anterior"${page === 1 ? ' disabled' : ''}>‹</button>`,
        ...pageNumbers(pages, page).map((n) => (n === 0 ? '<span class="is-gap" aria-hidden="true">…</span>'
          : `<button type="button" data-mt-pg="${n}" aria-label="Página ${n}"${n === page ? ' class="is-on" aria-current="page"' : ''}>${n}</button>`)),
        `<button type="button" data-mt-pg="${page + 1}" aria-label="Próxima página"${page === pages ? ' disabled' : ''}>›</button>`,
      ].join('');
    }
  }
  function pickFirstIfNeeded() {
    const current = selected && $(`[data-mt-row="${selected}"]`, root);
    if (!narrow.matches && (!current || current.hidden)) {
      const first = $$('[data-mt-row]', root).find((r) => !r.hidden);
      if (first) select(first.dataset.mtRow);
      else if (panel) { panel.innerHTML = '<div class="mb-p-body"><p class="mb-muted">Escolha uma manutenção na lista para ver os detalhes.</p></div>'; selected = null; }
    }
  }
  pgNums?.addEventListener('click', (e) => {
    const b = e.target.closest('[data-mt-pg]');
    if (!b || b.disabled) return;
    page = Number(b.dataset.mtPg);
    paginate();
    pickFirstIfNeeded();
    $('.mb-list', root)?.scrollIntoView({ behavior: 'smooth', block: 'start' });
  });
  pgSize?.addEventListener('change', () => {
    const firstOnPage = matched[(page - 1) * perPage];
    perPage = SIZES.includes(Number(pgSize.value)) ? Number(pgSize.value) : 10;
    try { localStorage.setItem('mt-per-page', String(perPage)); } catch (e) { /* sem armazenamento */ }
    page = firstOnPage ? Math.floor(matched.indexOf(firstOnPage) / perPage) + 1 : 1;
    paginate();
    pickFirstIfNeeded();
  });

  const EMPTY = {
    todo: 'Nada a fazer agora. Quando uma revisão do plano se aproximar, ela aparece aqui.',
    late: 'Nenhuma manutenção vencida. Bom trabalho!',
    soon: 'Nenhuma manutenção chegando nos próximos dias.',
    doing: 'Nenhuma máquina em conserto agora.',
    done: 'Nenhuma manutenção feita ainda com estes filtros.',
    all: 'Nenhuma manutenção com estes filtros.',
  };
  function applyFilter(keepPage) {
    const q = (search?.value || '').trim().toLowerCase();
    matched = $$('[data-mt-row]', root).filter((row) => matches(row) && (!q || row.dataset.search.includes(q)));
    if (!keepPage) page = 1;
    paginate();
    if (empty) {
      empty.hidden = matched.length > 0;
      const t = $('[data-mt-empty-t]', empty);
      if (t) t.textContent = q || machineSel?.value || typeSel?.value ? 'Tente outro filtro ou limpe a busca.' : EMPTY[filter];
    }
    $$('[data-mt-filter]', root).forEach((b) => {
      const on = b.dataset.mtFilter === filter;
      b.classList.toggle('is-on', on);
      b.setAttribute('aria-pressed', on ? 'true' : 'false');
    });
    pickFirstIfNeeded();
  }
  $$('[data-mt-filter]', root).forEach((b) => b.addEventListener('click', () => { filter = b.dataset.mtFilter; applyFilter(); }));
  $$('[data-mt-filter-go]', root).forEach((b) => b.addEventListener('click', () => {
    filter = b.dataset.mtFilterGo; applyFilter();
    $('.mb-list', root)?.scrollIntoView({ behavior: 'smooth', block: 'start' });
  }));
  search?.addEventListener('input', () => applyFilter());
  machineSel?.addEventListener('change', () => applyFilter());
  typeSel?.addEventListener('change', () => applyFilter());

  // ---- painel
  const svg = (d, size = 14) => `<svg width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${d}"/></svg>`;
  const TABS = [['det', 'Detalhes'], ['parts', 'Peças e custos'], ['hist', 'Histórico da máquina']];
  const kv = (k, v) => (v ? `<div class="mb-kv"><span>${esc(k)}</span><strong>${esc(v)}</strong></div>` : '');
  const tonePill = (r) => `t-${r.tone === 'gray' ? 'mut' : r.tone}`;

  function tabDet(r) {
    const notes = r.notes ? `<div class="mt-note"><span>Observações</span><p>${esc(r.notes)}</p></div>` : '';
    const files = r.attachments.length
      ? `<div><div class="mb-row2"><strong>Anexos</strong></div>${r.attachments.map((a) => `<a class="mt-file" href="/insumos/patrimonio/manutencoes/anexos/${a.id}" target="_blank" rel="noopener">${svg('M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8zM14 3v5h5')}<span>${esc(a.name)}</span></a>`).join('')}</div>` : '';
    return `<div class="mb-p-body">
      <div class="mb-kpis">
        <div><span>${r.bucket === 'done' ? 'Feita em' : 'Quando'}</span><strong class="mt-kpi-sm">${esc(r.date_label || '—')}</strong><small>${esc(r.bucket === 'doing' ? 'ainda em andamento' : r.when)}</small></div>
        <div><span>Uso da máquina agora</span><strong class="mt-kpi-sm">${esc(r.machine_meter)}</strong><small>${r.meter ? `na manutenção: ${esc(r.meter)}` : (r.due ? `vence em ${esc(r.due)}` : '')}</small></div>
      </div>
      <div>${kv('Tipo', r.type_label)}${kv('Plano', r.plan)}${kv('Quem fez', r.supplier || r.responsible)}${kv('Contato', r.contact)}${r.supplier && r.responsible ? kv('Acompanhou', r.responsible) : ''}${kv('Próxima', r.bucket === 'done' ? r.due : '')}${r.stopped ? kv('Máquina', 'Parada enquanto estiver em conserto') : ''}</div>
      ${notes}${files}
      <sf-field-photos src="/insumos/patrimonio/manutencoes/${r.id}/fotos" data-title="${esc(r.service)}"></sf-field-photos>
    </div>`;
  }
  function tabParts(r) {
    const rows = r.parts.length
      ? r.parts.map((p) => `<div class="mb-tl" style="grid-template-columns:28px minmax(0,1fr) auto"><span class="mb-tl-ic ${p.source === 'estoque' ? 'is-fuel' : 'is-buy'}">${svg(p.source === 'estoque' ? 'M3 7l9-4 9 4-9 4zM3 7v10l9 4 9-4V7' : 'M6 2l-2 4v14a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V6l-2-4zM4 6h16')}</span><span class="mb-tl-t"><strong>${esc(p.description)}</strong><small>${esc(p.qty_label)} · ${p.source === 'estoque' ? (p.out ? 'saiu do estoque' : 'vai sair do estoque ao começar') : 'comprada fora'}</small></span><span class="mb-tl-v"><strong>${esc(p.total_label)}</strong></span></div>`).join('')
      : '<p class="mb-muted">Nenhuma peça informada.</p>';
    const fin = r.fin
      ? `<div class="mt-fin">${svg('M3 6h18v12H3zM3 10h18', 16)}<span><strong>${esc(r.fin.label)}</strong><small>${esc(r.fin.amount)}</small></span><a class="mb-link" href="${r.fin.link}">Ver ›</a></div>`
      : `<p class="mb-muted">${r.bucket === 'done' ? 'Nada lançado no Financeiro.' : 'Ao concluir, o serviço e as peças compradas fora podem virar conta a pagar.'} Peças do estoque não geram despesa: já foram pagas na compra.</p>`;
    return `<div class="mb-p-body is-list">${rows}
      <div class="mt-tot">${kv('Serviço / mão de obra', r.service_cost)}<div class="mb-kv is-total"><span>Custo total</span><strong>${esc(r.cost_label)}</strong></div></div>
      ${fin}</div>`;
  }
  function tabHist(r) {
    if (!r.history.length) return '<div class="mb-p-body"><p class="mb-muted">Esta é a primeira manutenção registrada desta máquina.</p></div>';
    return `<div class="mb-p-body is-list">${r.history.map((h) => `<div class="mb-tl"><span class="mb-tl-ic is-maint">${svg('M14.7 6.3a4 4 0 0 0-5.4 5.4L3 18l3 3 6.3-6.3a4 4 0 0 0 5.4-5.4l-2.5 2.5-2.4-.6-.6-2.4z')}</span><span class="mb-tl-t"><strong>${esc(h.service)}</strong><small>${esc(h.type)}${h.meter ? ` · ${esc(h.meter)}` : ''}</small></span><span class="mb-tl-v"><strong>${esc(h.cost)}</strong><small>${esc(h.date)}</small></span></div>`).join('')}
      <a class="mb-link mt-hist-link" href="/insumos/patrimonio/${r.asset_id}/ficha">Abrir ficha da máquina ›</a></div>`;
  }
  const RENDER = { det: tabDet, parts: tabParts, hist: tabHist };

  function render() {
    const r = byId[selected];
    if (!panel || !r) return;
    const open = OPEN.has(r.bucket);
    const main = r.bucket === 'doing' ? 'Concluir conserto' : 'Registrar que foi feita';
    panel.innerHTML = `
      <div class="mb-p-head">
        <div class="mb-p-title"><h2>${esc(r.service)}</h2><p>${esc(r.asset)} · ${esc(r.type_label)}</p>
          <div class="mb-tags"><em class="mb-pill ${tonePill(r)}">${esc(r.when)}</em>${r.bucket !== 'done' && r.bucket !== 'cancel' ? `<em class="mb-pill t-mut">${esc(r.status_label)}</em>` : ''}</div></div>
        <div class="mb-more">
          <button type="button" class="mb-ghost" aria-label="Mais ações" aria-expanded="false" data-mt-more>${svg('M5 12h.01M12 12h.01M19 12h.01', 18)}</button>
          <div class="mb-menu" role="menu" hidden data-mt-menu>
            <a role="menuitem" href="/insumos/patrimonio/manutencoes/${r.id}/editar">Editar</a>
            ${r.plan_id ? `<a role="menuitem" href="/insumos/patrimonio/manutencoes/planos?editar=${r.plan_id}">Ver plano preventivo</a>` : ''}
            <a role="menuitem" href="/insumos/patrimonio/${r.asset_id}/ficha">Ficha da máquina</a>
            <button type="button" role="menuitem" class="is-danger" data-mt-open="delete">Excluir manutenção</button>
          </div>
        </div>
        <button type="button" class="mb-ghost mb-p-close" aria-label="Fechar" data-mt-panel-close>${svg('M6 6l12 12M18 6L6 18', 16)}</button>
      </div>
      ${open ? `<div class="mb-p-actions">
        <a class="io-btn is-primary mt-main" href="/insumos/patrimonio/manutencoes/${r.id}/editar?concluir=1">${main}</a>
        <a class="io-btn" href="/insumos/patrimonio/manutencoes/${r.id}/editar">Editar</a>
        <button type="button" class="io-btn" data-mt-open="resched">Reagendar</button>
      </div>` : ''}
      <div class="mb-tabs" role="tablist">${TABS.map(([k, l]) => `<button type="button" role="tab" class="mb-tab${k === tab ? ' is-on' : ''}" aria-selected="${k === tab}" data-mt-tab="${k}">${l}</button>`).join('')}</div>
      ${RENDER[tab](r)}`;
  }

  function select(id, { open = false } = {}) {
    selected = String(id);
    $$('[data-mt-row]', root).forEach((row) => {
      const on = row.dataset.mtRow === selected;
      row.classList.toggle('is-sel', on);
      row.setAttribute('aria-pressed', on ? 'true' : 'false');
    });
    render();
    if (open && narrow.matches) {
      panel.classList.add('is-open');
      document.body.style.overflow = 'hidden';
      $('[data-mt-panel-close]', panel)?.focus();
    }
  }
  const closePanel = () => { panel.classList.remove('is-open'); document.body.style.overflow = ''; };
  narrow.addEventListener?.('change', () => { if (!narrow.matches) { closePanel(); pickFirstIfNeeded(); } });
  $$('[data-mt-row]', root).forEach((row) => row.addEventListener('click', () => select(row.dataset.mtRow, { open: true })));

  panel?.addEventListener('click', (e) => {
    const t = e.target.closest('[data-mt-tab]');
    if (t) { tab = t.dataset.mtTab; render(); return; }
    if (e.target.closest('[data-mt-panel-close]')) { closePanel(); return; }
    const more = e.target.closest('[data-mt-more]');
    if (more) {
      const menu = $('[data-mt-menu]', panel);
      menu.hidden = !menu.hidden;
      more.setAttribute('aria-expanded', menu.hidden ? 'false' : 'true');
      return;
    }
    const opener = e.target.closest('[data-mt-open]');
    if (opener) openDrawer(opener.dataset.mtOpen);
  });
  document.addEventListener('click', (e) => {
    const menu = panel && $('[data-mt-menu]', panel);
    if (menu && !menu.hidden && !e.target.closest('.mb-more')) { menu.hidden = true; $('[data-mt-more]', panel)?.setAttribute('aria-expanded', 'false'); }
  });
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    const menu = panel && $('[data-mt-menu]', panel);
    if (menu && !menu.hidden) { menu.hidden = true; return; }
    const dw = $$('[data-mt-drawer]').find((d) => !d.hidden);
    if (dw) { closeDrawer(dw); return; }
    if (panel?.classList.contains('is-open')) closePanel();
  });

  // ---- gavetas: reagendar e excluir
  let drawerOpener = null;
  function openDrawer(kind) {
    const r = byId[selected];
    const dw = $(`[data-mt-drawer="${kind}"]`);
    if (!dw || !r) return;
    drawerOpener = document.activeElement;
    const menu = $('[data-mt-menu]', panel);
    if (menu) menu.hidden = true;
    const form = $('form', dw);
    $('[data-mt-dw-sub]', dw).textContent = `${r.service} · ${r.asset}`;
    if (kind === 'resched') {
      form.action = `/insumos/patrimonio/manutencoes/${r.id}/reagendar`;
      $('[data-mt-rs-date]', dw).value = r.date || '';
    } else {
      form.action = `/insumos/patrimonio/manutencoes/${r.id}/excluir`;
      const lines = [];
      if (r.parts.some((p) => p.out)) lines.push('As peças que saíram do estoque voltam para o estoque.');
      if (r.fin) lines.push(`A conta a pagar ligada (${esc(r.fin.amount)}) também é excluída do Financeiro.`);
      lines.push('Não dá para desfazer.');
      $('[data-mt-del-body]', dw).innerHTML = lines.map((l) => `<p>${l}</p>`).join('');
    }
    dw.hidden = false;
    document.body.style.overflow = 'hidden';
    $('input:not([type=hidden]), button[type=submit]', dw)?.focus();
  }
  function closeDrawer(dw) {
    dw.hidden = true;
    if (!panel.classList.contains('is-open')) document.body.style.overflow = '';
    drawerOpener?.focus?.();
  }
  $$('[data-mt-drawer]').forEach((dw) => dw.addEventListener('click', (e) => { if (e.target.closest('[data-mt-close]')) closeDrawer(dw); }));

  // ---- início: abre a manutenção pedida no endereço (?id=) ou a primeira da lista
  const wanted = new URLSearchParams(location.search).get('id');
  if (wanted && byId[wanted]) {
    const b = byId[wanted].bucket;
    filter = OPEN.has(b) ? 'todo' : 'all';
    applyFilter();
    const idx = matched.findIndex((r) => r.dataset.mtRow === wanted);
    if (idx >= 0) { page = Math.floor(idx / perPage) + 1; paginate(); }
    select(wanted, { open: true });
  } else {
    applyFilter();
  }
}());
