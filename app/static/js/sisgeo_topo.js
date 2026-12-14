/* SiSGeo · cabeçalho: menus (Novo, Avisos, conta) e busca de imóvel, cliente ou laudo (⌘K) */
(() => {
  const tp = document.querySelector('[data-tp]');
  if (!tp) return;
  // ---- menus suspensos: um por vez; fecham com Esc, clique fora ou ao escolher
  const boxes = Array.from(tp.querySelectorAll('[data-tp-box]'));
  const set = (box, on) => { box.classList.toggle('is-on', on); box.querySelector('[data-tp-bt]').setAttribute('aria-expanded', String(on)); };
  const closeAll = (except) => boxes.forEach((b) => { if (b !== except && b.classList.contains('is-on')) set(b, false); });
  boxes.forEach((box) => {
    box.querySelector('[data-tp-bt]').addEventListener('click', () => { const on = !box.classList.contains('is-on'); closeAll(box); set(box, on); });
    box.addEventListener('click', (e) => { if (e.target.closest('a')) set(box, false); });
  });
  document.addEventListener('pointerdown', (e) => boxes.forEach((b) => { if (b.classList.contains('is-on') && !b.contains(e.target)) set(b, false); }));
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    const open = boxes.find((b) => b.classList.contains('is-on'));
    if (open) { set(open, false); open.querySelector('[data-tp-bt]').focus(); }
  });
  // "Novo cliente" na própria página de Clientes abre a janela sem recarregar
  tp.querySelector('[data-tp-cliente]')?.addEventListener('click', (e) => {
    const here = document.querySelector('[data-ri-new-client]');
    if (here) { e.preventDefault(); here.click(); }
  });

  // ---- busca
  const cmd = document.querySelector('[data-tp-cmd]');
  const input = cmd.querySelector('input');
  const list = cmd.querySelector('[data-tp-list]');
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const norm = (v) => String(v || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase();
  const ICON = {
    casa: 'M3 10.5 12 3l9 7.5V21H3zM9 21v-6h6v6', doc: 'M7 3h7l4 4v14H7zM14 3v4h4M10 12h5M10 16h5',
    gente: 'M12 12a4 4 0 1 0 0-8 4 4 0 0 0 0 8ZM4 21a8 8 0 0 1 16 0', mais: 'M12 5v14M5 12h14',
  };
  const svg = (d) => `<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${d}"/></svg>`;
  const plural = (n, one, many) => `${n} ${n === 1 ? one : many}`;
  let base = null;
  let state = '';
  let lastFocus = null;
  // Usa a lista que a página já tem; nas outras, lê a mesma lista da página de Imóveis.
  const load = async () => {
    if (base || state === 'lendo') return;
    state = 'lendo';
    try {
      let raw = document.getElementById('ri-data');
      if (!raw || document.querySelector('[data-ri][data-dono]')) { // a página de um cliente só tem os imóveis dele
        const res = await fetch('/sisgeo/imoveis', { credentials: 'same-origin' });
        raw = new DOMParser().parseFromString(await res.text(), 'text/html').getElementById('ri-data');
      }
      const d = JSON.parse(raw.textContent);
      base = [
        { t: 'Imóveis', ic: ICON.casa, l: (d.properties || []).map((p) => ({ t: p.name, s: [p.client_name, p.location, p.has_geometry ? p.area_label : ''].filter(Boolean).join(' · '), q: [p.car_number, p.registration].join(' '), h: `/sisgeo/imoveis?imovel=${p.id}` })) },
        { t: 'Clientes', ic: ICON.gente, l: (d.clients || []).map((c) => ({ t: c.name, s: plural(c.properties, 'imóvel', 'imóveis'), q: [c.document, c.document_label, c.phone, c.email].join(' '), h: `/sisgeo/clientes?ficha=${c.id}` })) },
        { t: 'Laudos', ic: ICON.doc, l: (d.reports || []).map((r) => ({ t: `Laudo ${r.number}`, s: [r.property_name, r.client_name, r.created_at].filter(Boolean).join(' · '), q: r.car_number, h: `/sisgeo/laudos?laudo=${r.id}` })) },
      ];
      state = '';
    } catch { state = 'erro'; }
    paint();
  };
  const GO = { t: 'Ir para', ic: ICON.mais, l: [{ t: 'Nova análise', s: 'Analisar uma área no mapa', h: '/sisgeo?nova=1' }, { t: 'Novo imóvel', s: 'Cadastrar uma fazenda', h: '/sisgeo/imoveis/novo' }] };
  let on = 0;
  const mark = (n) => {
    const all = Array.from(list.querySelectorAll('.tp-re'));
    if (!all.length) { input.removeAttribute('aria-activedescendant'); return; }
    on = (n + all.length) % all.length;
    all.forEach((a, i) => { a.classList.toggle('is-on', i === on); a.setAttribute('aria-selected', String(i === on)); });
    input.setAttribute('aria-activedescendant', all[on].id);
    all[on].scrollIntoView({ block: 'nearest' });
  };
  const paint = () => {
    const q = norm(input.value.trim());
    const groups = [...(base || []), GO].map((g) => ({ ...g, l: g.l.filter((r) => !q || norm([r.t, r.s, r.q].join(' ')).includes(q)).slice(0, q ? 5 : 3) })).filter((g) => g.l.length);
    let n = 0;
    const msg = state === 'erro' ? 'Não consegui carregar os cadastros agora. Feche e tente de novo.' : state === 'lendo' ? 'Carregando seus cadastros…' : q && !groups.length ? 'Nada encontrado. Confira o nome ou tente o município.' : '';
    list.innerHTML = (msg ? `<p class="tp-nada" role="status">${msg}</p>` : '')
      + groups.map((g) => `<div role="group" aria-label="${g.t}"><p class="tp-pl" aria-hidden="true">${g.t}</p>${g.l.map((r) => `<a class="tp-re" role="option" id="tp-r${n++}" tabindex="-1" href="${r.h}"><span class="tp-ri">${svg(g.ic)}</span><span><b>${esc(r.t)}</b><small>${esc(r.s)}</small></span></a>`).join('')}</div>`).join('');
    mark(0);
  };
  const open = () => {
    if (!cmd.hidden) return;
    closeAll();
    lastFocus = document.activeElement;
    if (state === 'erro') state = '';
    cmd.hidden = false;
    void cmd.offsetWidth;
    cmd.classList.add('is-on');
    input.value = '';
    paint();
    input.focus();
    load().then(paint);
  };
  const close = () => {
    if (cmd.hidden || !cmd.classList.contains('is-on')) return;
    cmd.classList.remove('is-on');
    setTimeout(() => { cmd.hidden = true; }, matchMedia('(prefers-reduced-motion: reduce)').matches ? 0 : 180);
    if (lastFocus && lastFocus.focus) lastFocus.focus({ preventScroll: true });
  };
  tp.querySelectorAll('[data-tp-busca]').forEach((b) => b.addEventListener('click', open));
  cmd.addEventListener('pointerdown', (e) => { if (e.target === cmd) close(); });
  cmd.querySelector('[data-tp-x]').addEventListener('click', close);
  input.addEventListener('input', paint);
  cmd.addEventListener('keydown', (e) => {
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') { e.preventDefault(); mark(on + (e.key === 'ArrowDown' ? 1 : -1)); }
    else if (e.key === 'Enter' && e.target === input) { const a = list.querySelector('.tp-re.is-on'); if (a) { e.preventDefault(); a.click(); } }
    else if (e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); close(); }
    else if (e.key === 'Tab') { e.preventDefault(); (document.activeElement === input ? cmd.querySelector('[data-tp-x]') : input).focus(); }
  });
  document.addEventListener('keydown', (e) => {
    if ((e.metaKey || e.ctrlKey) && !e.altKey && !e.shiftKey && e.key.toLowerCase() === 'k') {
      if (document.querySelector('[aria-modal="true"]:not([hidden])') && cmd.hidden) return; // não abre por cima de outra janela
      e.preventDefault(); cmd.hidden ? open() : close();
    }
  });
  if (!/Mac|iPhone|iPad/.test(navigator.platform || '')) tp.querySelectorAll('kbd').forEach((k) => { k.textContent = 'Ctrl K'; });
})();
