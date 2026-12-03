/* Planos preventivos: recolher por máquina, paginação (10/30/50/100) e gaveta de novo/editar plano. */
(function () {
  'use strict';
  const root = document.querySelector('[data-pl-root]');
  const dataEl = document.querySelector('[data-pl-data]');
  if (!root || !dataEl) return;
  const D = JSON.parse(dataEl.textContent || '{}');
  const $ = (s, el) => (el || document).querySelector(s);
  const $$ = (s, el) => Array.from((el || document).querySelectorAll(s));
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const intOnly = (v) => String(v || '').replace(/\D/g, '').slice(0, 7);
  const fmt = (n) => Number(n || 0).toLocaleString('pt-BR', { maximumFractionDigits: 2 });
  const dateBr = (iso) => (iso ? iso.split('-').reverse().join('/') : '');
  const addDays = (iso, k) => { const t = new Date(`${iso}T12:00:00`); t.setDate(t.getDate() + Number(k || 0)); return t.toISOString().slice(0, 10); };

  // ---- recolher por máquina (lembra neste navegador)
  let closed = {};
  try { closed = JSON.parse(localStorage.getItem('pl-closed') || '{}') || {}; } catch (e) { closed = {}; }
  const saveClosed = () => { try { localStorage.setItem('pl-closed', JSON.stringify(closed)); } catch (e) { /* */ } };
  function setOpen(grp, open) {
    const btn = $('[data-pl-toggle]', grp);
    btn.setAttribute('aria-expanded', open ? 'true' : 'false');
    $('[data-pl-body]', grp).hidden = !open;
    grp.classList.toggle('is-closed', !open);
    if (open) delete closed[grp.dataset.plGrp]; else closed[grp.dataset.plGrp] = 1;
  }
  $$('[data-pl-grp]', root).forEach((grp) => {
    setOpen(grp, !closed[grp.dataset.plGrp]);
    $('[data-pl-toggle]', grp).addEventListener('click', () => { setOpen(grp, grp.classList.contains('is-closed')); saveClosed(); });
  });
  $$('[data-pl-all]', root).forEach((b) => b.addEventListener('click', () => {
    const open = b.dataset.plAll === 'open';
    $$('[data-pl-grp]', root).forEach((grp) => setOpen(grp, open));
    saveClosed();
  }));

  // ---- paginação por máquina
  const groups = $$('[data-pl-grp]', root);
  const pager = $('[data-pl-pager]');
  const pgInfo = $('[data-pl-pg-info]');
  const pgNums = $('[data-pl-pg-nums]');
  const pgSize = $('[data-pl-pg-size]');
  const SIZES = [10, 30, 50, 100];
  let perPage = 10;
  try { const saved = Number(localStorage.getItem('pl-per-page')); if (SIZES.includes(saved)) perPage = saved; } catch (e) { /* */ }
  if (pgSize) pgSize.value = String(perPage);
  let page = 1;
  function paginate() {
    const total = groups.length;
    const pages = Math.max(1, Math.ceil(total / perPage));
    page = Math.min(Math.max(1, page), pages);
    const start = (page - 1) * perPage;
    groups.forEach((g, i) => { g.hidden = i < start || i >= start + perPage; });
    if (!pager) return;
    pager.hidden = total === 0;
    pgInfo.innerHTML = `Mostrando <b>${start + 1}–${Math.min(start + perPage, total)}</b> de <b>${total} ${total === 1 ? 'máquina' : 'máquinas'}</b>`;
    pgNums.hidden = pages <= 1;
    pgNums.innerHTML = pages <= 1 ? '' : [
      `<button type="button" data-pl-pg="${page - 1}" aria-label="Página anterior"${page === 1 ? ' disabled' : ''}>‹</button>`,
      ...Array.from({ length: pages }, (_, k) => k + 1).map((n) => `<button type="button" data-pl-pg="${n}" aria-label="Página ${n}"${n === page ? ' class="is-on" aria-current="page"' : ''}>${n}</button>`),
      `<button type="button" data-pl-pg="${page + 1}" aria-label="Próxima página"${page === pages ? ' disabled' : ''}>›</button>`,
    ].join('');
  }
  pgNums?.addEventListener('click', (e) => { const b = e.target.closest('[data-pl-pg]'); if (!b || b.disabled) return; page = Number(b.dataset.plPg); paginate(); root.scrollIntoView({ behavior: 'smooth', block: 'start' }); });
  pgSize?.addEventListener('change', () => { perPage = SIZES.includes(Number(pgSize.value)) ? Number(pgSize.value) : 10; try { localStorage.setItem('pl-per-page', String(perPage)); } catch (e) { /* */ } page = 1; paginate(); });
  paginate();

  // ---- menus "⋯" (fecham ao clicar fora e com Esc)
  const closeMenus = (except) => $$('.mb-menu', root).forEach((m) => { if (m !== except) { m.hidden = true; m.previousElementSibling?.setAttribute('aria-expanded', 'false'); } });
  root.addEventListener('click', (e) => {
    const more = e.target.closest('[data-pl-more]');
    if (more) { const menu = more.nextElementSibling; closeMenus(menu); menu.hidden = !menu.hidden; more.setAttribute('aria-expanded', menu.hidden ? 'false' : 'true'); return; }
    const edit = e.target.closest('[data-pl-edit]');
    if (edit) { closeMenus(); openDrawer(Number(edit.dataset.plEdit)); return; }
    if (e.target.closest('[data-pl-new]')) openDrawer(null);
  });
  document.addEventListener('click', (e) => { if (!e.target.closest('.mb-more')) closeMenus(); });

  // ---- gaveta novo/editar
  const dw = $('[data-pl-drawer]');
  const form = $('[data-pl-form]');
  if (!dw || !form) return;
  const plansById = {};
  (D.groups || []).forEach((g) => g.plans.forEach((p) => { plansById[p.id] = p; }));
  let parts = [];
  let opener = null;
  const assetSel = $('[data-pl-asset]', form);
  const unitOf = () => assetSel.selectedOptions[0]?.dataset.unit || 'h';
  function syncUnit() {
    const u = unitOf();
    $('[data-pl-unit]', form).textContent = u === 'km' ? 'km' : 'horas';
    $('[data-pl-unit2]', form).textContent = u;
    $('[data-pl-unit3]', form).textContent = u;
    $('[data-pl-unit4]', form).textContent = u === 'km' ? 'km' : 'horas';
    const meter = Number(assetSel.selectedOptions[0]?.dataset.meter || 0);
    $('[data-pl-last-meter]', form).placeholder = meter ? String(Math.round(meter)) : '0';
  }
  function renderParts() {
    $('[data-pl-parts]', form).innerHTML = parts.map((p, i) => `<div class="pl-part"><span>${esc(p.description)}</span><span class="vw-affix"><input inputmode="numeric" value="${esc(p.quantity)}" aria-label="Quantidade de ${esc(p.description)}" data-pl-pq="${i}"><span>${esc(p.unit)}</span></span><button type="button" class="mf-x" aria-label="Remover ${esc(p.description)}" data-pl-prm="${i}">✕</button></div>`).join('');
    preview();
  }
  let suggested = '';
  function compute() {
    const lastDate = $('[data-pl-last-date]', form).value;
    const lastMeter = Number(intOnly($('[data-pl-last-meter]', form).value) || 0);
    const days = Number(intOnly(form.interval_days.value) || 0);
    const hours = Number(intOnly(form.interval_hours.value) || 0);
    if (lastDate && days) form.next_due_date.value = addDays(lastDate, days);
    // A data sugerida ao abrir só vale para plano por dias.
    if (suggested && form.next_due_date.value === suggested && hours && !days) form.next_due_date.value = '';
    if (suggested && !form.next_due_date.value && days) form.next_due_date.value = suggested;
    if (lastMeter && hours) form.next_due_hours.value = String(lastMeter + hours);
    preview();
  }
  function preview() {
    const u = unitOf();
    const next = [form.next_due_hours.value ? `${fmt(form.next_due_hours.value)} ${u}` : '', form.next_due_date.value ? dateBr(form.next_due_date.value) : ''].filter(Boolean).join(' ou ');
    $('[data-pl-preview]', form).innerHTML = next ? `<strong>Próxima:</strong> ${esc(next)}. Aparece em Manutenções e no calendário do painel.` : '';
  }
  function openDrawer(planId) {
    opener = document.activeElement;
    const p = planId ? plansById[planId] : null;
    const e = p ? p.edit : null;
    form.reset();
    suggested = '';
    form.action = p ? `/insumos/patrimonio/manutencoes/planos/${p.id}/editar` : '/insumos/patrimonio/manutencoes/planos';
    $('[data-pl-title]', form).textContent = p ? 'Editar plano preventivo' : 'Novo plano preventivo';
    if (e) {
      assetSel.value = String(e.asset_id);
      assetSel.disabled = true;
      ['description', 'next_due_date', 'supplier_name', 'responsible_name', 'notes'].forEach((k) => { form[k].value = e[k] || ''; });
      ['interval_hours', 'interval_days', 'next_due_hours', 'warn_hours', 'warn_days'].forEach((k) => { form[k].value = e[k] ? String(Math.round(Number(e[k]))) : ''; });
      $('[data-pl-type]', form).value = e.maintenance_type || 'preventiva';
      parts = (e.parts || []).map((x) => ({ ...x, quantity: String(x.quantity || '') }));
    } else {
      assetSel.disabled = false;
      if (D.new_for) assetSel.value = String(D.new_for);
      suggested = addDays(D.today, 180);
      form.next_due_date.value = suggested;
      parts = [];
    }
    syncUnit();
    renderParts();
    $('[data-pl-error]', form).classList.add('io-hidden');
    dw.hidden = false;
    document.body.style.overflow = 'hidden';
    form.description.focus();
  }
  const closeDrawer = () => { dw.hidden = true; document.body.style.overflow = ''; opener?.focus?.(); };
  dw.addEventListener('click', (e) => { if (e.target.closest('[data-pl-close]')) closeDrawer(); });
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    if (!dw.hidden) { closeDrawer(); return; }
    closeMenus();
  });
  assetSel.addEventListener('change', () => { syncUnit(); preview(); });
  form.addEventListener('input', (e) => {
    const t = e.target;
    if (t.matches('[data-pl-int], [data-pl-last-meter]')) t.value = intOnly(t.value);
    if (t.matches('[data-pl-pq]')) { t.value = t.value.replace(/[^\d,]/g, '').slice(0, 9); parts[Number(t.dataset.plPq)].quantity = t.value; return; }
    if (t.matches('[data-pl-last-date], [data-pl-last-meter], [name=interval_days], [name=interval_hours]')) compute(); else preview();
  });
  form.addEventListener('change', (e) => {
    const t = e.target;
    if (t.matches('[data-pl-last-date]')) compute();
    if (t.matches('[data-pl-addstock]') && t.value) {
      const [id, unit] = t.value.split('|');
      parts.push({ source: 'estoque', input_id: Number(id), unit, description: t.selectedOptions[0].dataset.name, quantity: '1' });
      t.value = '';
      renderParts();
    }
  });
  form.addEventListener('click', (e) => { const b = e.target.closest('[data-pl-prm]'); if (b) { parts.splice(Number(b.dataset.plPrm), 1); renderParts(); } });
  form.addEventListener('submit', (e) => {
    const errEl = $('[data-pl-error]', form);
    const fail = (m) => { e.preventDefault(); errEl.textContent = m; errEl.classList.remove('io-hidden'); };
    if (!form.description.value.trim()) return fail('Informe o serviço.');
    if (!form.interval_days.value && !form.interval_hours.value) return fail('Informe de quanto em quanto tempo ou uso repetir.');
    if (!form.next_due_date.value && form.interval_days.value) return fail('Informe a data da próxima revisão.');
    if (!form.next_due_date.value && !form.next_due_hours.value) return fail('Informe a data ou o uso da próxima revisão.');
    if (parts.some((p) => !(Number(String(p.quantity).replace(',', '.')) > 0))) return fail('Informe a quantidade de cada peça.');
    assetSel.disabled = false;
    $('[data-pl-parts-json]', form).value = JSON.stringify(parts.map((p) => ({ ...p, quantity: Number(String(p.quantity).replace(',', '.')) })));
    $('[data-pl-submit]', form).disabled = true;
    return undefined;
  });
  if (D.open && plansById[D.open]) openDrawer(D.open);
  else if (D.new_for) openDrawer(null);
}());
