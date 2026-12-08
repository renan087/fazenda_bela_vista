// Safras: lista com painel lateral e painel da safra (menus ⋯).
(() => {
  // Menus ⋯: um aberto por vez; fecham ao clicar fora e com Esc.
  const menus = () => Array.from(document.querySelectorAll('[data-sfz-menu]'));
  document.addEventListener('toggle', (event) => {
    const menu = event.target;
    if (!(menu instanceof HTMLDetailsElement) || !menu.hasAttribute('data-sfz-menu') || !menu.open) return;
    menus().forEach((other) => { if (other !== menu) other.open = false; });
  }, true);
  document.addEventListener('click', (event) => {
    menus().forEach((menu) => { if (menu.open && !menu.contains(event.target)) menu.open = false; });
  });

  const page = document.querySelector('[data-sfz-page]');
  const panel = document.querySelector('[data-sfz-panel]');
  const scrim = document.querySelector('[data-sfz-scrim]');
  const mobile = window.matchMedia('(max-width: 1279px)');

  const closeDrawer = () => {
    panel?.classList.remove('is-open');
    scrim?.classList.remove('is-open');
  };

  document.addEventListener('keydown', (event) => {
    if (event.key !== 'Escape' || document.querySelector('dialog[open]')) return;
    let closed = false;
    menus().forEach((menu) => {
      if (menu.open) { menu.open = false; menu.querySelector('summary')?.focus(); closed = true; }
    });
    if (!closed && panel?.classList.contains('is-open')) closeDrawer();
  });

  if (!page) return;
  const rows = Array.from(page.querySelectorAll('[data-sfz-row]'));
  const rowsBox = page.querySelector('[data-sfz-rows]');
  const search = page.querySelector('[data-sfz-search]');
  const filters = Array.from(page.querySelectorAll('[data-sfz-filter]'));
  const sort = page.querySelector('[data-sfz-sort]');
  const none = page.querySelector('[data-sfz-none]');
  const count = page.querySelector('[data-sfz-count]');
  let status = '';

  const select = (id, open) => {
    rows.forEach((row) => row.setAttribute('aria-pressed', row.dataset.sfzRow === id ? 'true' : 'false'));
    page.querySelectorAll('[data-sfz-detail]').forEach((detail) => { detail.hidden = detail.dataset.sfzDetail !== id; });
    if (open && mobile.matches) {
      panel?.classList.add('is-open');
      scrim?.classList.add('is-open');
      panel?.scrollTo?.(0, 0);
    }
  };
  rows.forEach((row) => row.addEventListener('click', () => select(row.dataset.sfzRow, true)));
  scrim?.addEventListener('click', closeDrawer);
  panel?.querySelector('[data-sfz-close]')?.addEventListener('click', closeDrawer);

  page.addEventListener('click', (event) => {
    const tab = event.target instanceof Element ? event.target.closest('[data-sfz-tab]') : null;
    if (!tab) return;
    const detail = tab.closest('[data-sfz-detail]');
    detail.querySelectorAll('[data-sfz-tab]').forEach((t) => t.setAttribute('aria-selected', t === tab ? 'true' : 'false'));
    detail.querySelectorAll('[data-sfz-pane]').forEach((pane) => { pane.hidden = pane.dataset.sfzPane !== tab.dataset.sfzTab; });
  });

  const norm = (value) => (value || '').toString().normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase().trim();
  const apply = () => {
    const query = norm(search?.value);
    let visible = 0;
    rows.forEach((row) => {
      const show = (!status || row.dataset.status === status) && (!query || norm(row.dataset.search).includes(query));
      row.hidden = !show;
      if (show) visible += 1;
    });
    if (none) none.hidden = !rows.length || visible > 0;
    if (count) count.textContent = visible === rows.length ? `${rows.length} safra${rows.length === 1 ? '' : 's'}` : `Mostrando ${visible} de ${rows.length} safras`;
  };
  const applySort = () => {
    if (!rowsBox || !sort) return;
    const mode = sort.value;
    rows.slice().sort((a, b) => {
      if (mode === 'nome') return a.dataset.name.localeCompare(b.dataset.name, 'pt-BR');
      if (mode === 'area') return (parseFloat(b.dataset.area) || 0) - (parseFloat(a.dataset.area) || 0);
      const diff = (a.dataset.start || '').localeCompare(b.dataset.start || '');
      return mode === 'antigas' ? diff : -diff;
    }).forEach((row) => rowsBox.appendChild(row));
  };
  filters.forEach((button) => button.addEventListener('click', () => {
    status = button.dataset.sfzFilter || '';
    filters.forEach((other) => other.setAttribute('aria-pressed', other === button ? 'true' : 'false'));
    apply();
  }));
  search?.addEventListener('input', apply);
  sort?.addEventListener('change', applySort);
  applySort();
  apply();
  // Ao escolher uma ação do menu, ele fecha (a confirmação abre por cima)
  document.addEventListener('click', (e) => {
    const item = e.target.closest && e.target.closest('details[data-sfz-menu] button[type="submit"]');
    if (item) item.closest('details[data-sfz-menu]').open = false;
  }, true);
})();
