/* Máquinas e bens — lista com filtros e painel lateral (canvas "Máquinas e bens — nova página").
   Os dados vêm prontos do servidor (data-mb-data); aqui só filtra, seleciona e desenha o painel. */
(function () {
  'use strict';
  const root = document.querySelector('[data-mb-root]');
  const dataEl = document.querySelector('[data-mb-data]');
  if (!root || !dataEl) return;
  const ROWS = JSON.parse(dataEl.textContent || '[]');
  const byId = Object.fromEntries(ROWS.map((r) => [String(r.id), r]));
  const $ = (s, el) => (el || document).querySelector(s);
  const $$ = (s, el) => Array.from((el || document).querySelectorAll(s));
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const panel = $('[data-mb-panel]');
  const search = $('[data-mb-search]');
  const empty = $('[data-mb-empty]');
  const narrow = window.matchMedia('(max-width: 1023px)');
  let filter = 'todos';
  let selected = null;
  let tab = 'resumo';

  // ---- filtros e busca
  const matches = (row) => {
    const group = row.dataset.group;
    if (filter === 'baixa') return group === 'baixa';
    if (group === 'baixa') return false;
    if (filter === 'aten') return row.dataset.attention === '1';
    return filter === 'todos' || group === filter;
  };
  // ---- paginação (10, 30, 50 ou 100 por página; a escolha fica salva neste navegador)
  const pager = $('[data-mb-pager]');
  const pgInfo = $('[data-mb-pg-info]');
  const pgNums = $('[data-mb-pg-nums]');
  const pgSize = $('[data-mb-pg-size]');
  const SIZES = [10, 30, 50, 100];
  let perPage = 10;
  try { const saved = Number(localStorage.getItem('mb-per-page')); if (SIZES.includes(saved)) perPage = saved; } catch (e) { /* sem armazenamento */ }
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
    $$('[data-mb-row]', root).forEach((row) => { row.hidden = true; });
    matched.slice(start, start + perPage).forEach((row) => { row.hidden = false; });
    if (!pager) return;
    pager.hidden = total === 0;
    if (pgInfo) pgInfo.innerHTML = `Mostrando <b>${start + 1}–${Math.min(start + perPage, total)}</b> de <b>${total} ${total === 1 ? 'bem' : 'bens'}</b>`;
    if (pgNums) {
      pgNums.hidden = pages <= 1;
      pgNums.innerHTML = pages <= 1 ? '' : [
        `<button type="button" data-mb-pg="${page - 1}" aria-label="Página anterior"${page === 1 ? ' disabled' : ''}>‹</button>`,
        ...pageNumbers(pages, page).map((n) => (n === 0 ? '<span class="is-gap" aria-hidden="true">…</span>'
          : `<button type="button" data-mb-pg="${n}" aria-label="Página ${n}"${n === page ? ' class="is-on" aria-current="page"' : ''}>${n}</button>`)),
        `<button type="button" data-mb-pg="${page + 1}" aria-label="Próxima página"${page === pages ? ' disabled' : ''}>›</button>`,
      ].join('');
    }
  }
  function goToRow(id) {
    const idx = matched.findIndex((r) => r.dataset.mbRow === String(id));
    if (idx >= 0) { page = Math.floor(idx / perPage) + 1; paginate(); }
  }
  function pickFirstIfNeeded() {
    const current = selected && $(`[data-mb-row="${selected}"]`, root);
    if (!narrow.matches && (!current || current.hidden)) {
      const first = $$('[data-mb-row]', root).find((r) => !r.hidden);
      if (first) select(first.dataset.mbRow);
    }
  }
  pgNums?.addEventListener('click', (e) => {
    const b = e.target.closest('[data-mb-pg]');
    if (!b || b.disabled) return;
    page = Number(b.dataset.mbPg);
    paginate();
    pickFirstIfNeeded();
    $('.mb-list', root)?.scrollIntoView({ behavior: 'smooth', block: 'start' });
  });
  pgSize?.addEventListener('change', () => {
    const firstOnPage = matched[(page - 1) * perPage];
    perPage = SIZES.includes(Number(pgSize.value)) ? Number(pgSize.value) : 10;
    try { localStorage.setItem('mb-per-page', String(perPage)); } catch (e) { /* sem armazenamento */ }
    page = firstOnPage ? Math.floor(matched.indexOf(firstOnPage) / perPage) + 1 : 1;
    paginate();
    pickFirstIfNeeded();
  });

  function applyFilter() {
    const q = (search?.value || '').trim().toLowerCase();
    matched = $$('[data-mb-row]', root).filter((row) => matches(row) && (!q || row.dataset.search.includes(q)));
    const shown = matched.length;
    page = 1;
    paginate();
    if (empty) empty.hidden = shown > 0;
    $$('[data-mb-filter]', root).forEach((b) => {
      const on = b.dataset.mbFilter === filter;
      b.classList.toggle('is-on', on);
      b.setAttribute('aria-pressed', on ? 'true' : 'false');
    });
    pickFirstIfNeeded();
    syncExport(q);
  }
  // PDF e planilha saem com os bens que a lista está mostrando (chip + busca).
  function syncExport(q) {
    const chip = $(`[data-mb-filter="${filter}"]`, root);
    const label = [filter === 'todos' ? '' : (chip?.firstChild?.textContent || '').trim(), q ? `Busca: ${q}` : ''].filter(Boolean).join(' · ');
    $$('[data-mb-export]').forEach((a) => {
      const url = new URL(a.getAttribute('href'), window.location.origin);
      url.searchParams.set('ids', matched.map((row) => row.dataset.mbRow).join(','));
      if (label) url.searchParams.set('filtro', label); else url.searchParams.delete('filtro');
      a.setAttribute('href', url.pathname + url.search);
    });
  }
  $$('[data-mb-filter]', root).forEach((b) => b.addEventListener('click', () => { filter = b.dataset.mbFilter; applyFilter(); }));
  $$('[data-mb-filter-go]', root).forEach((b) => b.addEventListener('click', () => { filter = b.dataset.mbFilterGo; applyFilter(); $('.mb-list', root)?.scrollIntoView({ behavior: 'smooth', block: 'start' }); }));
  search?.addEventListener('input', applyFilter);

  // ---- painel
  const ICON = {
    fuel: 'M3 22V5a2 2 0 0 1 2-2h8a2 2 0 0 1 2 2v17M2 22h14M15 10h2a2 2 0 0 1 2 2v5a1.5 1.5 0 0 0 3 0V8l-3-3',
    maint: 'M14.7 6.3a4 4 0 0 0-5.4 5.4L3 18l3 3 6.3-6.3a4 4 0 0 0 5.4-5.4l-2.5 2.5-2.4-.6-.6-2.4z',
    op: 'M4 20l6-14 4 9 2-4 4 9',
    meter: 'M12 12l4-3M3 12a9 9 0 1 1 18 0',
    buy: 'M6 2l-2 4v14a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V6l-2-4zM4 6h16M16 10a4 4 0 0 1-8 0',
    sale: 'M20 12V8H6a2 2 0 0 1 0-4h12v4M4 6v12a2 2 0 0 0 2 2h14v-4M18 12a2 2 0 0 0 0 4h4v-4z',
  };
  const TABS = [['resumo', 'Resumo'], ['hist', 'Histórico'], ['docs', 'Documentos'], ['fin', 'Financeiro']];
  const svg = (d, size = 14) => `<svg width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${d}"/></svg>`;

  function tabResumo(r) {
    const mix = r.mix || [0, 0, 0];
    const plots = r.plots.length
      ? r.plots.map((p) => `<div class="mb-plot"><span>${esc(p.name)}</span><span class="mb-bar"><i style="width:${p.pct}%;background:#9BCB6B"></i></span><strong>${esc(p.hours)}</strong></div>`).join('')
      : '<p class="mb-muted">Nenhuma operação de campo com este bem nesta safra.</p>';
    return `<div class="mb-p-body">
      <div class="mb-kpis">
        <div><span>Custo por ${r.unit === 'km' ? 'km' : 'hora'}</span><strong>${esc(r.per_unit)}</strong><small>${esc(r.per_unit_hint)}</small></div>
        <div><span>${esc(r.meter_label)}</span><strong>${esc(r.use)}</strong><small>${esc(r.use_sub)}</small></div>
      </div>
      <div><div class="mb-row2"><span>De onde vem o custo</span><span class="mb-muted">combustível · manutenção · depreciação</span></div>
        <div class="mb-mix is-sm"><span style="width:${mix[0]}%;background:#446A36"></span><span style="width:${mix[1]}%;background:#D18A00"></span><span style="width:${mix[2]}%;background:#9BB3C9"></span>${mix.every((m) => !m) ? '<span style="width:100%;background:#EEF1ED"></span>' : ''}</div>
        <small class="mb-muted">${esc(r.mix_text)}</small></div>
      <div><div class="mb-row2"><span>Valor do bem</span><strong>${esc(r.book)} <small class="mb-muted">de ${esc(r.bought)}</small></strong></div>
        <span class="mb-bar is-lg"><i style="width:${r.dep_pct_left}%;background:#446A36"></i></span>
        <small class="mb-muted">${esc(r.dep_text)}</small></div>
      ${r.towed_by ? `<div class="mb-row2"><span>Puxado por</span><strong>${esc(r.towed_by)}</strong></div>` : ''}
      <div class="mb-box"><div class="mb-row2"><strong>Onde trabalhou nesta safra</strong><span class="mb-muted">das operações de campo</span></div>${plots}</div>
    </div>`;
  }
  function tabHist(r) {
    if (!r.history.length) return '<div class="mb-p-body"><p class="mb-muted">Sem histórico ainda. Abastecimentos, manutenções e operações aparecem aqui.</p></div>';
    return `<div class="mb-p-body is-list">${r.history.map((h) => `<div class="mb-tl"><span class="mb-tl-ic is-${h.kind}">${svg(ICON[h.kind] || ICON.op)}</span><span class="mb-tl-t"><strong>${esc(h.title)}</strong><small>${esc(h.detail)}</small></span><span class="mb-tl-v"><strong>${esc(h.value)}</strong><small>${esc(h.date)}</small></span></div>`).join('')}</div>`;
  }
  function tabDocs(r) {
    const list = r.docs.length
      ? r.docs.map((d) => {
        const title = d.attachment_id ? `<a href="/insumos/patrimonio/anexos/${d.attachment_id}" target="_blank" rel="noopener">${esc(d.title)}</a>` : esc(d.title);
        const removeUrl = d.attachment_id ? `/insumos/patrimonio/${r.id}/anexos/${d.attachment_id}/excluir` : (d.id ? `/insumos/patrimonio/${r.id}/documentos/${d.id}/excluir` : '');
        const x = removeUrl && !r.disposed ? `<button type="button" class="mb-doc-x" aria-label="Remover ${esc(d.title)}" data-mb-remove="${removeUrl}" data-mb-remove-name="${esc(d.title)}">${svg('M6 6l12 12M18 6L6 18')}</button>` : '';
        return `<div class="mb-tl" style="grid-template-columns:28px minmax(0,1fr) auto auto"><span class="mb-tl-ic">${svg('M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8zM14 3v5h5')}</span><span class="mb-tl-t"><strong>${title}</strong><small>${esc(d.detail)}</small></span><em class="mb-pill t-${d.tone}">${esc(d.when)}</em>${x}</div>`;
      }).join('')
      : '<p class="mb-muted">Nenhum documento. Cadastre seguro, garantia, CRLV ou IPVA para ser avisado do vencimento.</p>';
    return `<div class="mb-p-body is-list">${list}${r.disposed ? '' : '<button type="button" class="io-btn mb-wide" data-mb-open="doc">Adicionar documento</button>'}</div>`;
  }
  function tabFin(r) {
    const f = r.fin;
    return `<div class="mb-p-body"><div class="mb-kpi1"><span>${esc(f.title)}</span><strong>${esc(f.main)}</strong>
      <span class="mb-bar is-lg"><i style="width:${f.pct}%;background:#446A36"></i></span><small>${esc(f.sub)}</small></div>
      <div>${f.rows.map((x) => `<div class="mb-kv"><span>${esc(x.k)}</span><strong>${esc(x.v)}</strong></div>`).join('')}</div>
      ${f.href ? `<a class="mb-link" href="${esc(f.href)}">Ver no Financeiro →</a>` : ''}</div>`;
  }
  const RENDER = { resumo: tabResumo, hist: tabHist, docs: tabDocs, fin: tabFin };

  function render() {
    const r = byId[selected];
    if (!panel || !r) return;
    panel.innerHTML = `
      <div class="mb-p-head">
        <span class="mb-ico is-lg mb-k-${esc(r.kind)}${r.disposed ? ' is-off' : ''}" aria-hidden="true"></span>
        <div class="mb-p-title"><h2><a href="/insumos/patrimonio/${r.id}/ficha" title="Abrir ficha completa">${esc(r.name)}</a></h2><p>${esc(r.model)}</p>
          <div class="mb-tags"><em class="mb-pill t-${r.status_tone}">${esc(r.status)}</em>${r.code ? `<em class="mb-pill t-mut">${esc(r.code)}</em>` : ''}</div></div>
        <div class="mb-more">
          <button type="button" class="mb-ghost" aria-label="Mais ações" aria-expanded="false" data-mb-more>${svg('M5 12h.01M12 12h.01M19 12h.01', 18)}</button>
          <div class="mb-menu" role="menu" hidden data-mb-menu>
            <a role="menuitem" href="/insumos/patrimonio/${r.id}/ficha">Abrir ficha completa</a>
            ${r.disposed ? '' : `<a role="menuitem" href="/insumos/patrimonio/${r.id}/editar">Editar cadastro</a>`}
            ${r.stopped ? '<button type="button" role="menuitem" data-mb-open="ok">Marcar como operacional</button>' : ''}
            ${r.disposed ? '' : '<button type="button" role="menuitem" data-mb-open="doc">Adicionar documento</button><button type="button" role="menuitem" data-mb-open="sale">Vender ou dar baixa</button>'}
            <button type="button" role="menuitem" class="is-danger" data-mb-open="delete">Excluir bem</button>
          </div>
        </div>
        <button type="button" class="mb-ghost mb-p-close" aria-label="Fechar" data-mb-panel-close>${svg('M6 6l12 12M18 6L6 18', 16)}</button>
      </div>
      ${r.disposed ? '' : `<div class="mb-p-actions">
        ${r.uses_fuel ? `<button type="button" class="io-btn" data-io-open="fuel" data-io-machine="${r.id}">Abastecer</button>` : ''}
        <a class="io-btn" href="/insumos/patrimonio/manutencoes?novo=1&amp;asset_id=${r.id}">Manutenção</a>
        ${r.meter_label && r.group !== 'inst' ? `<button type="button" class="io-btn is-meter" data-mb-open="meter">Atualizar ${r.unit === 'km' ? 'hodômetro' : 'horímetro'}</button>` : ''}
      </div>`}
      <div class="mb-tabs" role="tablist">${TABS.map(([k, l]) => `<button type="button" role="tab" class="mb-tab${k === tab ? ' is-on' : ''}" aria-selected="${k === tab}" data-mb-tab="${k}">${l}</button>`).join('')}</div>
      ${RENDER[tab](r)}`;
  }

  function select(id, { open = false } = {}) {
    selected = String(id);
    $$('[data-mb-row]', root).forEach((row) => {
      const on = row.dataset.mbRow === selected;
      row.classList.toggle('is-sel', on);
      row.setAttribute('aria-pressed', on ? 'true' : 'false');
    });
    render();
    if (open && narrow.matches) {
      panel.classList.add('is-open');
      document.body.style.overflow = 'hidden';
      $('[data-mb-panel-close]', panel)?.focus();
    }
  }
  const closePanel = () => { panel.classList.remove('is-open'); document.body.style.overflow = ''; };

  $$('[data-mb-row]', root).forEach((row) => row.addEventListener('click', () => select(row.dataset.mbRow, { open: true })));

  panel?.addEventListener('click', (e) => {
    const t = e.target.closest('[data-mb-tab]');
    if (t) { tab = t.dataset.mbTab; render(); return; }
    if (e.target.closest('[data-mb-panel-close]')) { closePanel(); return; }
    const more = e.target.closest('[data-mb-more]');
    if (more) {
      const menu = $('[data-mb-menu]', panel);
      menu.hidden = !menu.hidden;
      more.setAttribute('aria-expanded', menu.hidden ? 'false' : 'true');
      return;
    }
    const opener = e.target.closest('[data-mb-open]');
    if (opener) openDrawer(opener.dataset.mbOpen);
    const rm = e.target.closest('[data-mb-remove]');
    if (rm) {
      const q = `Remover “${rm.dataset.mbRemoveName}”? Não dá para desfazer.`;
      (window.sfConfirm ? window.sfConfirm({ title: q }) : Promise.resolve(window.confirm(q))).then((yes) => {
        if (!yes) return;
        const f = document.querySelector('[data-mb-remove-form]');
        f.action = rm.dataset.mbRemove;
        f.submit();
      });
    }
  });
  // menus fecham ao clicar fora e com Esc
  document.addEventListener('click', (e) => {
    const menu = panel && $('[data-mb-menu]', panel);
    if (menu && !menu.hidden && !e.target.closest('.mb-more')) { menu.hidden = true; $('[data-mb-more]', panel)?.setAttribute('aria-expanded', 'false'); }
  });
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    const menu = panel && $('[data-mb-menu]', panel);
    if (menu && !menu.hidden) { menu.hidden = true; return; }
    const dw = $$('[data-mb-drawer]').find((d) => !d.hidden);
    if (dw) { closeDrawer(dw); return; }
    if (panel?.classList.contains('is-open')) closePanel();
  });

  // ---- gavetas: documento e venda/baixa
  let drawerOpener = null;
  const money = (n) => `R$ ${Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
  const parseMoney = (v) => Number(String(v || '0').replace(/\./g, '').replace(',', '.')) || 0;
  function syncSale() {
    const form = $('[data-mb-form="sale"]');
    const r = byId[selected];
    if (!form || !r) return;
    const reason = (form.querySelector('[data-mb-reason]:checked') || {}).value || 'venda';
    const isSale = reason === 'venda' || reason === 'troca';
    $$('[data-mb-sale-only]', form).forEach((el) => { el.hidden = !isSale; });
    const value = isSale ? parseMoney($('[data-mb-sale-value]', form).value) : 0;
    const gain = value - Number(r.book_raw || 0);
    $('[data-mb-sale-calc]', form).innerHTML = `
      <div class="mb-kv"><span>Valor de compra</span><strong>${esc(r.bought)}</strong></div>
      <div class="mb-kv"><span>Valor contábil hoje</span><strong>${esc(r.book)}</strong></div>
      <div class="mb-kv is-total"><span>${gain >= 0 ? 'Ganho' : 'Perda'}${isSale ? ' na venda' : ''}</span><strong class="t-${gain >= 0 ? 'ok' : 'red'}">${gain >= 0 ? '+' : '−'} ${money(Math.abs(gain))}</strong></div>
      <p class="mb-muted">${isSale ? 'A receita entra no Financeiro (se escolher a conta), ' : ''}o bem sai da lista ativa e os planos de manutenção param. O histórico continua na ficha.</p>`;
    $('[data-mb-sale-submit]', form).textContent = reason === 'venda' ? 'Confirmar venda' : 'Confirmar baixa';
  }
  function openDrawer(kind) {
    const dw = $(`[data-mb-drawer="${kind}"]`);
    const r = byId[selected];
    if (!dw || !r) return;
    const form = $('form', dw);
    form.action = { doc: `/insumos/patrimonio/${r.id}/documentos`, sale: `/insumos/patrimonio/${r.id}/baixa`, meter: `/insumos/patrimonio/${r.id}/horimetro`, ok: `/insumos/patrimonio/${r.id}/operacional`, delete: `/insumos/patrimonio/${r.id}/excluir` }[kind];
    resetDrops(dw);
    if (kind === 'delete') {
      const del = r.delete || { items: [] };
      $('[data-mb-del-body]', dw).innerHTML = del.block
        ? `<p class="io-note io-tone-amber">${esc(del.block)}</p>`
        : `<p style="margin:0">Use só para um bem cadastrado por engano. Se ele foi vendido ou saiu de uso, prefira “Vender ou dar baixa”, que mantém o histórico.</p>
           ${del.items.length ? `<p style="margin:0;font-weight:600">Também sai:</p><ul class="mb-del-list">${del.items.map((i) => `<li>${esc(i)}</li>`).join('')}</ul>` : ''}
           <p class="mb-muted" style="margin:0">Não dá para desfazer.</p>`;
      $('[data-mb-del-submit]', dw).disabled = !!del.block;
    }
    if (kind === 'meter') {
      $('[data-mb-meter-unit]', dw).textContent = r.unit === 'km' ? 'km' : 'h';
      $('[data-mb-meter-last]', dw).textContent = r.use && r.use !== '—' ? `Última leitura: ${r.use}` : 'Ainda sem leitura';
    }
    $('[data-mb-dw-sub]', dw).textContent = r.name;
    drawerOpener = document.activeElement;
    $('[data-mb-menu]', panel)?.setAttribute('hidden', '');
    dw.hidden = false;
    document.body.style.overflow = 'hidden';
    if (kind === 'sale') syncSale();
    setTimeout(() => form.querySelector('input:not([type=hidden]), select')?.focus(), 30);
  }
  function closeDrawer(dw) {
    dw.hidden = true;
    if (!panel?.classList.contains('is-open')) document.body.style.overflow = '';
    drawerOpener?.focus?.();
  }
  $$('[data-mb-drawer]').forEach((dw) => $$('[data-mb-close]', dw).forEach((b) => b.addEventListener('click', () => closeDrawer(dw))));
  const saleForm = $('[data-mb-form="sale"]');
  saleForm?.addEventListener('change', syncSale);
  saleForm?.addEventListener('input', syncSale);
  // máscara decimal do SiSFarm: digitar 100 mostra 1,00
  $$('[data-mb-drawer] [data-mask="decimal"]').forEach((el) => el.addEventListener('input', () => {
    const d = el.value.replace(/\D/g, '').replace(/^0+/, '').slice(0, 13).padStart(3, '0');
    el.value = `${d.slice(0, -2).replace(/\B(?=(\d{3})+(?!\d))/g, '.')},${d.slice(-2)}`;
  }));

  // ---- arquivo com arrastar e soltar ([data-df])
  const MAX_FILE = 10 * 1024 * 1024;
  function showDrop(box, file) {
    const input = $('[data-df-input]', box);
    const title = $('[data-df-title]', box);
    const sub = $('[data-df-sub]', box);
    box.dataset.hint = box.dataset.hint || sub.textContent;
    box.classList.remove('is-bad', 'has-file');
    if (!file) { title.textContent = 'Arraste o arquivo aqui ou clique para escolher'; sub.textContent = box.dataset.hint; return; }
    const okType = /pdf$/i.test(file.type) || /^image\//i.test(file.type) || /\.(pdf|jpe?g|png|webp|heic)$/i.test(file.name);
    if (!okType || file.size > MAX_FILE) {
      input.value = '';
      box.classList.add('is-bad');
      title.textContent = file.name;
      sub.textContent = okType ? 'Arquivo maior que 10 MB. Escolha outro.' : 'Envie um PDF ou uma foto.';
      return;
    }
    box.classList.add('has-file');
    title.textContent = file.name;
    sub.textContent = `${(file.size / 1024 / 1024).toLocaleString('pt-BR', { maximumFractionDigits: 1 })} MB · clique para trocar`;
  }
  function resetDrops(scope) { $$('[data-df]', scope).forEach((box) => { const i = $('[data-df-input]', box); if (i) i.value = ''; showDrop(box, null); }); }
  $$('[data-df]').forEach((box) => {
    const input = $('[data-df-input]', box);
    input.addEventListener('change', () => showDrop(box, input.files[0]));
    ['dragenter', 'dragover'].forEach((ev) => box.addEventListener(ev, (e) => { e.preventDefault(); box.classList.add('is-over'); }));
    ['dragleave', 'drop'].forEach((ev) => box.addEventListener(ev, () => box.classList.remove('is-over')));
    box.addEventListener('drop', (e) => {
      e.preventDefault();
      const file = e.dataTransfer && e.dataTransfer.files[0];
      if (!file) return;
      try { const dt = new DataTransfer(); dt.items.add(file); input.files = dt.files; } catch (err) { /* navegador antigo */ }
      showDrop(box, file);
    });
  });

  narrow.addEventListener?.('change', () => { if (!narrow.matches) closePanel(); });
  applyFilter();
  // Vindo da ficha completa: abre o bem e, se pedido, a gaveta de documento.
  const params = new URLSearchParams(window.location.search);
  if (params.get('bem') && byId[params.get('bem')]) {
    goToRow(params.get('bem'));
    select(params.get('bem'), { open: true });
    if (params.get('acao') === 'documento') { tab = 'docs'; render(); openDrawer('doc'); }
  }
  if (!narrow.matches && !selected) {
    const first = $$('[data-mb-row]', root).find((r) => !r.hidden);
    if (first) select(first.dataset.mbRow);
  }
})();
