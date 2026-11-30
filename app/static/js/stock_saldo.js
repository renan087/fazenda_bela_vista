/* Estoque — aba Saldo (canvas "Estoque SiSFarm").
   Os itens vêm prontos do servidor; aqui só filtra, pagina, troca lista/painel e mostra os detalhes. */
(function () {
  'use strict';
  const root = document.querySelector('[data-es-root]');
  if (!root) return;
  const $ = (s, el) => (el || root).querySelector(s);
  const $$ = (s, el) => Array.from((el || root).querySelectorAll(s));
  const rows = $$('[data-es-row]');
  const list = $('[data-es-list]');
  const side = $('[data-es-side]');
  const backdrop = $('[data-es-backdrop]');
  const search = $('[data-es-search]');
  const empty = $('[data-es-empty]');
  const narrow = window.matchMedia('(max-width: 1023px)');
  const store = (k, v) => { try { if (v === undefined) return localStorage.getItem(k); localStorage.setItem(k, v); } catch (e) { /* sem armazenamento */ } return null; };
  let group = 'todos';
  let status = null;
  let selected = (rows.find((r) => r.classList.contains('is-on')) || {}).dataset?.esRow || null;

  // ---- paginação (mesmo modelo de Máquinas: 10, 30, 50 ou 100; a escolha fica salva neste navegador)
  const pager = $('[data-es-pager]');
  const pgInfo = $('[data-es-pg-info]');
  const pgNums = $('[data-es-pg-nums]');
  const pgSize = $('[data-es-pg-size]');
  const SIZES = [10, 30, 50, 100];
  let perPage = 10;
  const saved = Number(store('es-per-page'));
  if (SIZES.includes(saved)) perPage = saved;
  if (pgSize) pgSize.value = String(perPage);
  let page = 1;
  let matched = [];
  const pageNumbers = (total, cur) => {
    if (total <= 7) return Array.from({ length: total }, (_, i) => i + 1);
    const l = [...new Set([1, total, cur - 1, cur, cur + 1])].filter((n) => n >= 1 && n <= total).sort((a, b) => a - b);
    const out = [];
    l.forEach((n, i) => { if (i && n - l[i - 1] > 1) out.push(0); out.push(n); });
    return out;
  };
  function paginate() {
    const total = matched.length;
    const pages = Math.max(1, Math.ceil(total / perPage));
    page = Math.min(Math.max(1, page), pages);
    const start = (page - 1) * perPage;
    rows.forEach((r) => { r.hidden = true; });
    matched.slice(start, start + perPage).forEach((r) => { r.hidden = false; });
    $$('[data-es-sec]').forEach((sec) => {
      const inSec = matched.filter((r) => sec.contains(r)).length;
      const count = $('[data-es-count]', sec);
      if (count) count.textContent = String(inSec);
      sec.hidden = !$$('[data-es-row]', sec).some((r) => !r.hidden);
    });
    if (!pager) return;
    pager.hidden = total === 0;
    if (pgInfo) pgInfo.innerHTML = `Mostrando <b>${start + 1}–${Math.min(start + perPage, total)}</b> de <b>${total} ${total === 1 ? 'item' : 'itens'}</b>`;
    if (pgNums) {
      pgNums.hidden = pages <= 1;
      pgNums.innerHTML = pages <= 1 ? '' : [
        `<button type="button" data-es-pg="${page - 1}" aria-label="Página anterior"${page === 1 ? ' disabled' : ''}>‹</button>`,
        ...pageNumbers(pages, page).map((n) => (n === 0 ? '<span class="is-gap" aria-hidden="true">…</span>'
          : `<button type="button" data-es-pg="${n}" aria-label="Página ${n}"${n === page ? ' class="is-on" aria-current="page"' : ''}>${n}</button>`)),
        `<button type="button" data-es-pg="${page + 1}" aria-label="Próxima página"${page === pages ? ' disabled' : ''}>›</button>`,
      ].join('');
    }
  }
  function pickFirstIfNeeded() {
    if (narrow.matches) return;
    const cur = selected && rows.find((r) => r.dataset.esRow === selected);
    if (!cur || cur.hidden) {
      const first = rows.find((r) => !r.hidden);
      if (first) select(first.dataset.esRow, false);
    }
  }
  pgNums?.addEventListener('click', (e) => {
    const b = e.target.closest('[data-es-pg]');
    if (!b || b.disabled) return;
    page = Number(b.dataset.esPg);
    paginate();
    pickFirstIfNeeded();
    list?.scrollIntoView({ behavior: reduced() ? 'auto' : 'smooth', block: 'start' });
  });
  pgSize?.addEventListener('change', () => {
    const firstOnPage = matched[(page - 1) * perPage];
    perPage = SIZES.includes(Number(pgSize.value)) ? Number(pgSize.value) : 10;
    store('es-per-page', String(perPage));
    page = firstOnPage ? Math.floor(matched.indexOf(firstOnPage) / perPage) + 1 : 1;
    paginate();
    pickFirstIfNeeded();
  });
  const reduced = () => window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  // ---- filtros: tipo, situação (cartões do resumo) e busca
  function matches(r) {
    if (group !== 'todos' && r.dataset.group !== group) return false;
    if (status === 'exp') return r.dataset.exp === '1';
    if (status && r.dataset.status !== status) return false;
    return true;
  }
  function applyFilter() {
    const q = (search?.value || '').trim().toLowerCase();
    matched = rows.filter((r) => matches(r) && (!q || (r.dataset.search || '').includes(q)));
    page = 1;
    paginate();
    if (empty) empty.hidden = matched.length > 0;
    $$('[data-es-group]').forEach((b) => { const on = b.dataset.esGroup === group; b.classList.toggle('is-on', on); b.setAttribute('aria-pressed', on ? 'true' : 'false'); });
    $$('[data-es-status]').forEach((b) => { const on = b.dataset.esStatus === status; b.classList.toggle('is-on', on); b.setAttribute('aria-pressed', on ? 'true' : 'false'); });
    pickFirstIfNeeded();
  }
  $$('[data-es-group]').forEach((b) => b.addEventListener('click', () => { group = b.dataset.esGroup; applyFilter(); }));
  $$('[data-es-status]').forEach((b) => b.addEventListener('click', () => {
    status = status === b.dataset.esStatus ? null : b.dataset.esStatus;
    applyFilter();
    if (status) list?.scrollIntoView({ behavior: reduced() ? 'auto' : 'smooth', block: 'start' });
  }));
  search?.addEventListener('input', applyFilter);
  $('[data-es-clear]')?.addEventListener('click', () => { group = 'todos'; status = null; if (search) search.value = ''; applyFilter(); });

  // ---- lista ou painel (fica salvo neste navegador)
  function setView(v) {
    const grid = v === 'painel';
    list?.classList.toggle('is-grid', grid);
    $$('[data-es-view]').forEach((b) => { const on = b.dataset.esView === v; b.classList.toggle('is-on', on); b.setAttribute('aria-pressed', on ? 'true' : 'false'); });
    store('es-view', v);
  }
  $$('[data-es-view]').forEach((b) => b.addEventListener('click', () => setView(b.dataset.esView)));
  if (store('es-view') === 'painel') setView('painel');

  // ---- detalhes do item: ao lado no computador, gaveta inferior no celular/tablet
  let lastFocus = null;
  function openDrawer() {
    if (!side || !narrow.matches) return;
    lastFocus = document.activeElement;
    side.classList.add('is-open');
    backdrop?.classList.add('is-open');
    document.body.style.overflow = 'hidden';
    const panel = $(`[data-es-panel="${selected}"]`);
    setTimeout(() => $('[data-es-close]', panel || side)?.focus(), 30);
  }
  function closeDrawer() {
    if (!side?.classList.contains('is-open')) return;
    side.classList.remove('is-open');
    backdrop?.classList.remove('is-open');
    document.body.style.overflow = '';
    if (lastFocus && typeof lastFocus.focus === 'function') lastFocus.focus();
  }
  function select(id, open) {
    selected = String(id);
    rows.forEach((r) => { const on = r.dataset.esRow === selected; r.classList.toggle('is-on', on); r.setAttribute('aria-pressed', on ? 'true' : 'false'); });
    $$('[data-es-panel]').forEach((p) => { p.hidden = p.dataset.esPanel !== selected; });
    try { const u = new URL(window.location.href); u.searchParams.set('item', selected); window.history.replaceState(null, '', u); } catch (e) { /* ignora */ }
    if (open) openDrawer();
  }
  rows.forEach((r) => r.addEventListener('click', () => select(r.dataset.esRow, true)));
  backdrop?.addEventListener('click', closeDrawer);
  $$('[data-es-close]').forEach((b) => b.addEventListener('click', closeDrawer));
  document.addEventListener('keydown', (e) => { if (e.key === 'Escape') closeDrawer(); });
  side?.addEventListener('click', (e) => { if (e.target.closest('[data-io-open]')) closeDrawer(); });
  narrow.addEventListener?.('change', () => { if (!narrow.matches) closeDrawer(); });

  // ---- arquivar item que a fazenda não usa mais (só com saldo zerado; nada é apagado)
  const archList = $('[data-es-arch]');
  const archSw = $('[data-es-show-arch]');
  archSw?.addEventListener('change', () => {
    if (!archList) return;
    archList.hidden = !archSw.checked;
    if (archSw.checked) archList.scrollIntoView({ behavior: reduced() ? 'auto' : 'smooth', block: 'nearest' });
  });
  const openDialog = (dlg) => { if (dlg && typeof dlg.showModal === 'function') dlg.showModal(); };
  const archDlg = $('[data-es-arch-dialog]');
  $$('[data-es-archive]').forEach((b) => b.addEventListener('click', () => {
    if (!archDlg) return;
    const menu = b.closest('details');
    if (menu) menu.open = false;
    $('[data-es-arch-id]', archDlg).value = b.dataset.esArchive;
    $('[data-es-arch-name]', archDlg).textContent = b.dataset.name || 'este item';
    closeDrawer();
    openDialog(archDlg);
  }));
  $$('dialog.es-arch-dlg').forEach((dlg) => {
    $$('[data-es-dlg-close]', dlg).forEach((b) => b.addEventListener('click', () => dlg.close()));
    dlg.addEventListener('click', (e) => { if (e.target === dlg) dlg.close(); });
  });

  // aviso "zerados há mais de 6 meses" → revisão em lote com caixas de seleção
  const stale = $('[data-es-stale]');
  const staleDlg = $('[data-es-stale-dialog]');
  const staleItems = staleDlg ? $$('[data-es-stale-item]', staleDlg) : [];
  const staleKey = staleItems.map((c) => c.value).join(',');
  if (stale && staleKey && store('es-stale-hide') === staleKey) stale.hidden = true;
  $('[data-es-stale-close]')?.addEventListener('click', () => { stale.hidden = true; store('es-stale-hide', staleKey); });
  $('[data-es-stale-open]')?.addEventListener('click', () => openDialog(staleDlg));
  function staleSync() {
    if (!staleDlg) return;
    const n = staleItems.filter((c) => c.checked).length;
    const all = $('[data-es-stale-all]', staleDlg);
    if (all) { all.checked = n === staleItems.length; all.indeterminate = n > 0 && n < staleItems.length; }
    const submit = $('[data-es-stale-submit]', staleDlg);
    if (submit) {
      submit.disabled = n === 0;
      submit.textContent = n === 0 ? 'Arquivar' : `Arquivar ${n} ${n === 1 ? 'item' : 'itens'}`;
      const after = $('[data-es-stale-after]', staleDlg);
      if (after) after.textContent = String(Number(submit.dataset.total || 0) - n);
    }
  }
  staleItems.forEach((c) => c.addEventListener('change', staleSync));
  if (staleDlg) $('[data-es-stale-all]', staleDlg)?.addEventListener('change', (e) => { staleItems.forEach((c) => { c.checked = e.target.checked; }); staleSync(); });

  // aviso com Desfazer depois de arquivar
  const undo = document.querySelector('[data-es-undo]');
  undo?.querySelector('[data-es-undo-close]')?.addEventListener('click', () => { undo.hidden = true; });

  // ---- início: aplica filtros e abre a página do item escolhido (?item=)
  matched = rows.slice();
  const idx0 = selected ? matched.findIndex((r) => r.dataset.esRow === selected) : -1;
  page = idx0 >= 0 ? Math.floor(idx0 / perPage) + 1 : 1;
  paginate();
  pickFirstIfNeeded();
})();
