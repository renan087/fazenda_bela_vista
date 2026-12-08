/* Usuários: lista, painel lateral, janela de edição (Dados e segurança + Acessos) e confirmações. */
(function () {
  'use strict';
  const page = document.querySelector('[data-us-page]');
  const dataEl = document.getElementById('us-data');
  if (!page || !dataEl) return;
  const DATA = JSON.parse(dataEl.textContent || '{}');
  const PEOPLE = DATA.people || [];
  const CAT = DATA.catalog || { groups: [], profiles: [], team: [] };
  const byId = new Map(PEOPLE.map((p) => [String(p.id), p]));
  const $ = (sel, root) => (root || document).querySelector(sel);
  const $$ = (sel, root) => Array.from((root || document).querySelectorAll(sel));
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const norm = (v) => String(v || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase();
  const plural = (n, one, many) => n + ' ' + (n === 1 ? one : many);
  const firstName = (name) => (String(name || '').trim().split(/\s+/)[0]) || 'a pessoa';
  const mobile = () => window.matchMedia('(max-width: 1023px)').matches;
  const LBL = ['Sem acesso', 'Só ver', 'Ver e editar'];
  const PAGES = [];
  CAT.groups.forEach((g, gi) => g.pages.forEach((p) => PAGES.push(Object.assign({ group: g.key, gi }, p))));
  const LIVE = PAGES.filter((p) => !p.soon);

  /* ---------- Popovers (⋯ e Ordenar): fecham ao clicar fora e com Esc ---------- */
  const closePops = (except) => $$('[data-us-pop-wrap]').forEach((w) => {
    if (w === except) return;
    const pop = $('[data-us-pop]', w); const btn = $('[data-us-pop-btn]', w);
    if (pop && !pop.hidden) { pop.hidden = true; if (btn) btn.setAttribute('aria-expanded', 'false'); }
  });
  document.addEventListener('click', (e) => {
    const btn = e.target.closest('[data-us-pop-btn]');
    if (btn) {
      const wrap = btn.closest('[data-us-pop-wrap]'); const pop = $('[data-us-pop]', wrap);
      closePops(wrap);
      pop.hidden = !pop.hidden; btn.setAttribute('aria-expanded', String(!pop.hidden));
      if (!pop.hidden) { const first = $('[role^="menuitem"]', pop); if (first) first.focus(); }
      return;
    }
    if (!e.target.closest('[data-us-pop]')) closePops();
  });
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    const open = $$('[data-us-pop]').find((p) => !p.hidden);
    if (open) { const btn = $('[data-us-pop-btn]', open.closest('[data-us-pop-wrap]')); closePops(); if (btn) btn.focus(); e.preventDefault(); return; }
    if (panel.classList.contains('is-sheet')) closeSheet();
  });

  /* ---------- Lista: busca, filtros, ordenação ---------- */
  const rowsBox = $('[data-us-rows]', page);
  const rows = $$('[data-us-row]', page);
  const search = $('[data-us-search]', page);
  const count = $('[data-us-count]', page);
  const empty = $('[data-us-empty]', page);
  const panel = $('[data-us-panel]', page);
  const scrim = $('[data-us-scrim]', page);
  let filter = 'todos'; let sort = 'acesso'; let sel = null;
  const match = (r, f) => {
    const d = r.dataset;
    if (f === 'ativos') return d.active === '1';
    if (f === 'inativos') return d.active === '0';
    if (f === 'adm') return d.admin === '1';
    if (f === 'sem') return d.tfa === '0' && d.blocked === '0';
    if (f === 'bloq') return d.blocked === '1';
    return true;
  };
  $$('[data-us-filter]', page).forEach((chip) => {
    const n = rows.filter((r) => match(r, chip.dataset.usFilter)).length;
    $('[data-us-chip-n]', chip).textContent = n;
  });
  const applyList = () => {
    const q = norm(search.value.trim());
    let shown = 0;
    rows.forEach((r) => {
      const ok = match(r, filter) && (!q || norm(r.dataset.search).includes(q));
      r.hidden = !ok; if (ok) shown += 1;
    });
    const sorted = rows.slice().sort((a, b) => {
      if (sort === 'nome') return a.dataset.name.localeCompare(b.dataset.name, 'pt-BR');
      if (sort === 'perfil') return a.dataset.profile.localeCompare(b.dataset.profile, 'pt-BR') || a.dataset.name.localeCompare(b.dataset.name, 'pt-BR');
      return (+b.dataset.last) - (+a.dataset.last) || a.dataset.name.localeCompare(b.dataset.name, 'pt-BR');
    });
    sorted.forEach((r) => rowsBox.appendChild(r));
    count.textContent = shown === rows.length ? plural(rows.length, 'pessoa', 'pessoas') : shown + ' de ' + rows.length;
    empty.hidden = shown > 0;
  };
  const setFilter = (f) => {
    filter = f;
    $$('[data-us-filter]', page).forEach((c) => { const on = c.dataset.usFilter === f; c.classList.toggle('is-on', on); c.setAttribute('aria-pressed', String(on)); });
    applyList();
  };
  search.addEventListener('input', applyList);
  $$('[data-us-filter]', page).forEach((c) => c.addEventListener('click', () => setFilter(c.dataset.usFilter)));
  $('[data-us-clear]', page).addEventListener('click', () => { search.value = ''; setFilter('todos'); search.focus(); });
  $$('[data-us-sort]', page).forEach((b) => b.addEventListener('click', () => {
    sort = b.dataset.usSort;
    $$('[data-us-sort]', page).forEach((x) => x.setAttribute('aria-checked', String(x === b)));
    $('[data-us-sort-label]', page).textContent = b.textContent.trim().toLowerCase();
    closePops(); applyList();
  }));
  const kpiBloq = $('[data-us-filter-go]', page);
  kpiBloq.addEventListener('click', () => {
    search.value = ''; setFilter('bloq');
    const first = rows.find((r) => !r.hidden); if (first) select(first.dataset.usRow, true);
  });

  /* ---------- Painel lateral (gaveta no celular) ---------- */
  // A gaveta vai para o <body>: dentro do layout, um ancestral com transform prende o position:fixed.
  const panelHome = panel.parentNode; const panelNext = panel.nextSibling;
  const openSheet = () => {
    document.body.appendChild(scrim); document.body.appendChild(panel);
    panel.classList.add('is-sheet'); scrim.hidden = false; document.body.classList.add('us-noscroll');
    const c = $('[data-us-detail]:not([hidden]) [data-us-close-panel]', panel); if (c) c.focus();
  };
  function closeSheet() {
    panel.classList.remove('is-sheet'); scrim.hidden = true; document.body.classList.remove('us-noscroll');
    if (panel.parentNode !== panelHome) { panelHome.insertBefore(scrim, panelNext); panelHome.insertBefore(panel, panelNext); }
    const r = rows.find((x) => x.dataset.usRow === sel); if (r && mobile()) r.focus();
  }
  window.matchMedia('(max-width: 1023px)').addEventListener('change', (e) => { if (!e.matches) closeSheet(); });
  scrim.addEventListener('click', closeSheet);
  $$('[data-us-close-panel]', panel).forEach((b) => b.addEventListener('click', closeSheet));
  function select(id, fromUser) {
    sel = String(id);
    rows.forEach((r) => { const on = r.dataset.usRow === sel; r.classList.toggle('is-sel', on); r.setAttribute('aria-current', on ? 'true' : 'false'); });
    $$('[data-us-detail]', page).forEach((d) => { d.hidden = d.dataset.usDetail !== sel; });
    $('[data-us-none]', page).hidden = !!byId.get(sel);
    closePops();
    if (fromUser && mobile()) openSheet();
  }
  rows.forEach((r) => r.addEventListener('click', () => select(r.dataset.usRow, true)));

  /* ---------- Confirmação genérica ---------- */
  const cf = $('[data-us-confirm]');
  let cfOk = null;
  function confirmBox(o) {
    $('[data-us-cf-title]', cf).textContent = o.title;
    $('[data-us-cf-text]', cf).textContent = o.text || '';
    $('[data-us-cf-strip]', cf).style.background = o.tone === 'bad' ? '#B42318' : '#446A36';
    const ok = $('[data-us-cf-ok]', cf);
    ok.textContent = o.ok || 'Confirmar';
    ok.className = 'sf-btn ' + (o.tone === 'bad' ? 'us-btn-solid-bad' : 'sf-btn-primary');
    $('[data-us-cf-cancel]', cf).textContent = o.cancel || 'Cancelar';
    const list = o.changes || [];
    $('[data-us-cf-list-wrap]', cf).hidden = !list.length;
    $('[data-us-cf-count]', cf).textContent = o.countText || 'O que muda';
    $('[data-us-cf-list]', cf).innerHTML = list.slice(0, 6).map((c) => '<div class="us-cf-row"><b>' + esc(c.p) + '</b><s>' + esc(c.a) + '</s><span aria-hidden="true">→</span><b>' + esc(c.b) + '</b></div>').join('')
      + (list.length > 6 ? '<div class="us-cf-more">e mais ' + plural(list.length - 6, 'alteração', 'alterações') + '</div>' : '');
    const note = $('[data-us-cf-note]', cf); note.hidden = !o.note; note.textContent = o.note || '';
    cfOk = o.onOk;
    cf.showModal();
    ok.focus();
  }
  $('[data-us-cf-cancel]', cf).addEventListener('click', () => cf.close());
  $('[data-us-cf-ok]', cf).addEventListener('click', () => { const fn = cfOk; cfOk = null; cf.close(); if (fn) fn(); });
  cf.addEventListener('click', (e) => { if (e.target === cf) cf.close(); });

  const actionForm = $('[data-us-action-form]');
  $$('[data-us-toggle-active]', page).forEach((b) => b.addEventListener('click', () => {
    const p = byId.get(b.dataset.usToggleActive); closePops();
    const turnOn = !p.is_active;
    confirmBox({
      title: turnOn ? 'Devolver o acesso de ' + p.name + '?' : 'Desativar o acesso de ' + p.name + '?',
      text: turnOn ? firstName(p.name) + ' volta a entrar no SiSFarm com os mesmos acessos de antes.' : firstName(p.name) + ' não consegue mais entrar. Os acessos e os registros ficam guardados para quando voltar.',
      ok: turnOn ? 'Reativar acesso' : 'Desativar acesso', tone: turnOn ? '' : 'bad',
      onOk: () => { actionForm.action = '/usuarios/' + p.id + '/ativo'; $('[data-us-action-active]', actionForm).value = turnOn ? 'true' : ''; actionForm.submit(); },
    });
  }));
  $$('[data-us-delete]', page).forEach((b) => b.addEventListener('click', () => {
    const p = byId.get(b.dataset.usDelete); closePops();
    confirmBox({
      title: 'Excluir o usuário ' + p.name + '?', text: 'A pessoa perde o acesso ao SiSFarm. Não dá para desfazer.',
      note: 'Os registros que essa pessoa fez continuam no sistema.', ok: 'Excluir', tone: 'bad',
      onOk: () => { actionForm.action = '/usuarios/' + p.id + '/excluir'; actionForm.submit(); },
    });
  }));

  /* ---------- Janela de edição ---------- */
  const dlg = $('[data-us-dialog]');
  const form = $('[data-us-form]', dlg);
  const F = {}; $$('[data-us-f]', form).forEach((el) => { F[el.dataset.usF] = el; });
  const saveBtn = $('[data-us-save]', form);
  const footT = $('[data-us-foot]', form);
  let cur = null; // pessoa em edição (null = novo)
  let base = null; let acc = null; let tab = 'dados';
  let pend2fa = { asked: false, ok: false };
  let groupsOpen = []; let teamOpen = false; let pageQ = '';
  const pvKey = 'sf-us-preview';

  const cloneAcc = (a) => ({ levels: Object.assign({}, a.levels), team: (a.team || []).slice(), deletes: (a.deletes || []).slice(), profile: a.profile || 'encarregado' });
  const profile = (key) => CAT.profiles.find((p) => p.key === key) || CAT.profiles[0];
  const personName = () => (F.name.value.trim() || (cur && cur.name) || '');
  const who = () => firstName(personName());

  function profDiff(a, p) {
    let n = 0;
    PAGES.forEach((pg) => { if ((a.levels[pg.key] || 0) !== (p.levels[pg.key] || 0)) n += 1; });
    CAT.team.forEach((t) => { if (a.team.includes(t.code) !== p.team.includes(t.code)) n += 1; });
    return n;
  }
  const groupHasEdit = (a, gkey) => PAGES.some((pg) => pg.group === gkey && (a.levels[pg.key] || 0) === 2);

  function openEditor(id, which) {
    cur = id ? byId.get(String(id)) : null;
    const a = cloneAcc(cur ? cur.access : DATA.newAccess);
    base = {
      name: cur ? cur.name : '', email: cur ? cur.email : '', is_active: cur ? cur.is_active : true,
      is_admin: cur ? cur.is_admin : false, is_two_factor_enabled: cur ? cur.two_factor : false, acc: cloneAcc(a),
    };
    acc = a; pend2fa = { asked: false, ok: false }; pageQ = ''; teamOpen = false;
    groupsOpen = CAT.groups.map((g, gi) => gi === 1);
    form.action = cur ? '/usuarios/' + cur.id + '/editar' : '/usuarios';
    F.name.value = base.name; F.email.value = base.email; F.password.value = ''; setEye(false);
    F.is_active.checked = base.is_active; F.is_admin.checked = base.is_admin; F.is_two_factor_enabled.checked = base.is_two_factor_enabled;
    const superAdmin = !!(cur && cur.is_super_admin);
    const self = !!(cur && cur.is_self);
    F.is_active.disabled = superAdmin || self; F.is_admin.disabled = superAdmin || self;
    $$('[data-us-locked]', form).forEach((el) => el.remove());
    if (F.is_active.disabled && base.is_active) form.insertAdjacentHTML('afterbegin', '<input type="hidden" name="is_active" value="true" data-us-locked>');
    if (F.is_admin.disabled && base.is_admin) form.insertAdjacentHTML('afterbegin', '<input type="hidden" name="is_admin" value="true" data-us-locked>');
    F.password.placeholder = cur ? 'Deixe vazio para manter' : 'Mínimo de 8 caracteres';
    $('[data-us-pw-label]', form).innerHTML = cur ? 'Nova senha <em>(opcional)</em>' : 'Senha';
    $('[data-us-dh-title]', form).textContent = cur ? 'Editar ' + cur.name : 'Novo usuário';
    const av = $('[data-us-dh-av]', form); av.textContent = cur ? cur.initials : '+';
    $('[data-us-2fa-panel]', form).hidden = true;
    if (cur && DATA.editId === cur.id && DATA.pending2fa) { pend2fa = { asked: true, ok: !!DATA.pending2faOk }; F.is_two_factor_enabled.checked = !pend2fa.ok; show2fa(); }
    $('[data-us-page-search]', form).value = '';
    const pv = $('[data-us-pv]', form); pv.classList.toggle('is-open', localStorage.getItem(pvKey) !== '0');
    setTab(which || 'dados');
    refresh();
    if (!dlg.open) { dlg.showModal(); animateOpen(); }
    clearErrors();
    (tab === 'dados' ? F.name : $('[role="tab"].is-on', form)).focus();
  }
  const calm = () => window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  let sizeAnim = null;
  // Troca de aba: a janela cresce/encolhe suave até o novo tamanho e o conteúdo entra com um leve fade.
  function animateSize(change) {
    if (!dlg.open || calm() || mobile()) { change(); return; }
    if (sizeAnim) sizeAnim.cancel();
    const from = dlg.getBoundingClientRect().height;
    change();
    const to = dlg.getBoundingClientRect().height;
    const pane = $('[data-us-pane]:not([hidden])', form);
    if (pane) pane.animate([{ opacity: 0, transform: 'translateY(6px)' }, { opacity: 1, transform: 'none' }], { duration: 260, delay: 60, easing: 'ease-out', fill: 'backwards' });
    if (Math.abs(from - to) < 2) return;
    sizeAnim = dlg.animate([{ height: from + 'px', minHeight: '0px' }, { height: to + 'px', minHeight: '0px' }], { duration: 340, easing: 'cubic-bezier(.2,.8,.2,1)' });
    sizeAnim.onfinish = sizeAnim.oncancel = () => { sizeAnim = null; };
  }
  // Abertura: a janela nasce baixa e se expande suave até o tamanho da aba, com o fundo escurecendo junto.
  function animateOpen() {
    if (calm()) return;
    if (sizeAnim) sizeAnim.cancel();
    const to = dlg.getBoundingClientRect().height;
    const ease = 'cubic-bezier(.2,.8,.2,1)';
    if (mobile()) {
      dlg.animate([{ transform: 'translateY(24px)', opacity: 0.4 }, { transform: 'none', opacity: 1 }], { duration: 260, easing: ease });
      return;
    }
    const from = Math.min(to, 140);
    sizeAnim = dlg.animate([
      { height: from + 'px', minHeight: '0px', opacity: 0, transform: 'translateY(10px) scale(.98)' },
      { height: to + 'px', minHeight: '0px', opacity: 1, transform: 'none' },
    ], { duration: 380, easing: ease });
    sizeAnim.onfinish = sizeAnim.oncancel = () => { sizeAnim = null; };
    const pane = $('[data-us-pane]:not([hidden])', form);
    if (pane) pane.animate([{ opacity: 0, transform: 'translateY(6px)' }, { opacity: 1, transform: 'none' }], { duration: 280, delay: 120, easing: 'ease-out', fill: 'backwards' });
    dlg.animate([{ opacity: 0 }, { opacity: 1 }], { duration: 300, easing: 'ease-out', pseudoElement: '::backdrop' });
  }
  function setTab(t) {
    const changed = t !== tab;
    const apply = () => {
      tab = t;
      $$('[data-us-tab]', form).forEach((b) => { const on = b.dataset.usTab === t; b.classList.toggle('is-on', on); b.setAttribute('aria-selected', String(on)); b.tabIndex = on ? 0 : -1; });
      $$('[data-us-pane]', form).forEach((p) => { p.hidden = p.dataset.usPane !== t; });
      dlg.classList.toggle('is-wide', t === 'acessos');
      refresh();
    };
    if (changed) animateSize(apply); else apply();
  }
  $$('[data-us-tab]', form).forEach((b) => {
    b.addEventListener('click', () => setTab(b.dataset.usTab));
    b.addEventListener('keydown', (e) => {
      if (e.key !== 'ArrowRight' && e.key !== 'ArrowLeft') return;
      const next = b.dataset.usTab === 'dados' ? 'acessos' : 'dados'; setTab(next); $('[data-us-tab="' + next + '"]', form).focus();
    });
  });
  document.addEventListener('click', (e) => {
    const b = e.target.closest('[data-us-edit]'); if (b) { closePops(); openEditor(b.dataset.usEdit, b.dataset.tab === 'acessos' ? 'acessos' : 'dados'); }
  });
  $('[data-us-new]', page).addEventListener('click', () => openEditor(null, 'dados'));
  $$('[data-us-cancel]', form).forEach((b) => b.addEventListener('click', () => closeEditor()));
  dlg.addEventListener('cancel', (e) => { e.preventDefault(); closeEditor(); });
  let closing = false;
  function closeEditor() {
    if (closing || !dlg.open) return;
    if (cur && cur.is_super_admin && pend2fa.asked) post2fa('cancelar-desabilitar-2fa').catch(() => {});
    if (calm()) { dlg.close(); return; }
    closing = true;
    if (sizeAnim) sizeAnim.cancel();
    const ease = 'cubic-bezier(.4,0,.6,1)';
    const from = dlg.getBoundingClientRect().height;
    const frames = mobile()
      ? [{ transform: 'none', opacity: 1 }, { transform: 'translateY(24px)', opacity: 0 }]
      : [{ height: from + 'px', minHeight: '0px', opacity: 1, transform: 'none' }, { height: Math.min(from, 140) + 'px', minHeight: '0px', opacity: 0, transform: 'translateY(10px) scale(.98)' }];
    const a = dlg.animate(frames, { duration: mobile() ? 220 : 300, easing: ease, fill: 'forwards' });
    dlg.animate([{ opacity: 1 }, { opacity: 0 }], { duration: 300, easing: ease, fill: 'forwards', pseudoElement: '::backdrop' });
    const done = () => { a.onfinish = a.oncancel = null; dlg.close(); dlg.getAnimations({ subtree: true }).forEach((x) => x.cancel()); closing = false; };
    a.onfinish = done; a.oncancel = done;
  }
  const eyeBtn = $('[data-us-eye]', form);
  function setEye(show) {
    F.password.type = show ? 'text' : 'password';
    eyeBtn.setAttribute('aria-pressed', String(show));
    eyeBtn.setAttribute('aria-label', show ? 'Esconder senha' : 'Mostrar senha');
    $('[data-us-eye-on]', eyeBtn).toggleAttribute('hidden', show);
    $('[data-us-eye-off]', eyeBtn).toggleAttribute('hidden', !show);
    $('[data-us-eye-label]', eyeBtn).textContent = show ? 'Esconder' : 'Mostrar';
  }
  eyeBtn.addEventListener('click', () => { setEye(F.password.type === 'password'); F.password.focus({ preventScroll: true }); });
  ['name', 'email', 'password'].forEach((k) => F[k].addEventListener('input', () => { F[k].closest('.us-field').classList.remove('is-err'); refresh(); }));
  ['is_active', 'is_admin'].forEach((k) => F[k].addEventListener('change', refresh));

  /* 2FA do super administrador: desligar pede o código enviado ao e-mail de quem está editando. */
  async function post2fa(action, extra) {
    const body = new FormData(); body.append('csrf_token', DATA.csrf);
    Object.entries(extra || {}).forEach(([k, v]) => body.append(k, v));
    const r = await fetch('/usuarios/' + cur.id + '/' + action, { method: 'POST', body, credentials: 'same-origin', headers: { 'X-Requested-With': 'fetch' } });
    const d = await r.json().catch(() => ({}));
    if (!r.ok || d.ok === false) throw new Error(d.message || 'Não foi possível concluir agora. Tente de novo.');
    return d;
  }
  function show2fa(msg) {
    const box = $('[data-us-2fa-panel]', form);
    box.hidden = !pend2fa.asked;
    $('[data-us-2fa-prompt]', box).hidden = pend2fa.ok;
    $('[data-us-2fa-ok]', box).hidden = !pend2fa.ok;
    if (msg) $('[data-us-2fa-msg]', box).textContent = msg;
  }
  F.is_two_factor_enabled.addEventListener('change', async () => {
    const sa = cur && cur.is_super_admin && base.is_two_factor_enabled;
    if (!sa) { refresh(); return; }
    if (F.is_two_factor_enabled.checked) {
      if (pend2fa.asked) { post2fa('cancelar-desabilitar-2fa').catch(() => {}); pend2fa = { asked: false, ok: false }; show2fa(); }
      refresh(); return;
    }
    if (pend2fa.ok) { refresh(); return; }
    F.is_two_factor_enabled.checked = true;
    pend2fa = { asked: true, ok: false }; show2fa('Enviando o código para o seu e-mail…');
    try { const d = await post2fa('iniciar-desabilitar-2fa'); show2fa(d.message); $('[data-us-2fa-code]', form).focus(); }
    catch (err) { pend2fa = { asked: false, ok: false }; show2fa(); showErr(F.is_two_factor_enabled, err.message); }
    refresh();
  });
  $('[data-us-2fa-confirm]', form).addEventListener('click', async () => {
    const input = $('[data-us-2fa-code]', form);
    const code = input.value.replace(/\D/g, '').slice(0, 6);
    if (code.length !== 6) { $('[data-us-2fa-msg]', form).textContent = 'Informe os 6 números do código.'; input.focus(); return; }
    try { await post2fa('confirmar-desabilitar-2fa', { code }); pend2fa.ok = true; F.is_two_factor_enabled.checked = false; show2fa(); }
    catch (err) { $('[data-us-2fa-msg]', form).textContent = err.message; input.focus(); }
    refresh();
  });

  /* ---------- Aba Acessos ---------- */
  const SVG_PROF = [
    '<path d="M4 8h16v11H4z"/><path d="M9 8V5h6v3"/>',
    '<rect x="6" y="4" width="12" height="17" rx="2"/><path d="M9 4h6v3H9zM9 12h6M9 16h4"/>',
    '<path d="M5 19c0-8 6-14 14-14 0 8-6 14-14 14z"/><path d="M5 19 13 11"/>',
    '<ellipse cx="12" cy="12" rx="6" ry="8"/><path d="M12 4c-2 4-2 12 0 16"/>',
    '<circle cx="12" cy="12" r="8"/><path d="M14.5 9.5c-.5-1-1.5-1.5-2.5-1.5-1.5 0-2.5.8-2.5 2s1 1.6 2.5 2 2.5.8 2.5 2-1 2-2.5 2c-1.2 0-2.2-.6-2.6-1.6M12 6.5V8M12 16v1.5"/>',
    '<path d="M2 12s4-7 10-7 10 7 10 7-4 7-10 7S2 12 2 12z"/><circle cx="12" cy="12" r="3"/>',
  ];
  const CHK = '<svg width="11" height="11" viewBox="0 0 24 24" fill="none" stroke="#fff" stroke-width="3.4" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M5 12l5 5L20 7"/></svg>';
  const sq = (lv) => (lv.every((v) => v === 2) ? 'is-edit' : lv.some((v) => v === 2) ? 'is-mix' : lv.some((v) => v === 1) ? 'is-view' : '');
  const groupLevels = (levels, g) => g.pages.filter((p) => !p.soon).map((p) => levels[p.key] || 0);
  const seg = (name, value, attrs) => '<span class="us-seg" role="radiogroup" aria-label="' + esc(name) + '">' + LBL.map((t, k) =>
    '<button type="button" role="radio" class="us-seg-b' + (value === k ? ' is-on is-' + k : '') + '" aria-checked="' + (value === k) + '" ' + attrs + ' data-v="' + k + '">' + t + '</button>').join('') + '</span>';

  function renderProfiles() {
    const box = $('[data-us-profiles]', form);
    box.innerHTML = CAT.profiles.map((p, i) => {
      const on = acc.profile === p.key; const src = on ? acc.levels : p.levels;
      return '<button type="button" role="radio" aria-checked="' + on + '" class="us-prof' + (on ? ' is-on' : '') + '" data-us-prof="' + p.key + '">'
        + '<span class="us-prof-ic"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + SVG_PROF[i % 6] + '</svg></span>'
        + '<span class="us-prof-t">' + esc(p.label) + '</span>'
        + '<span class="us-prof-strip" aria-hidden="true">' + CAT.groups.map((g) => '<i class="' + sq(groupLevels(src, g)) + '"></i>').join('') + '</span>'
        + (on ? '<span class="us-prof-ok">' + CHK + '</span>' : '') + '</button>';
    }).join('');
    const P = profile(acc.profile); const diff = profDiff(acc, P);
    $('[data-us-pdesc]', form).innerHTML = '<b>' + esc(P.label) + ':</b> ' + esc(P.desc);
    $('[data-us-adjusted]', form).hidden = diff === 0;
    return diff;
  }
  function renderGroups() {
    const q = norm(pageQ.trim());
    const box = $('[data-us-groups]', form);
    let html = ''; let any = false;
    CAT.groups.forEach((g, gi) => {
      const gmatch = !q || norm(g.label).includes(q);
      const pages = g.pages.filter((p) => gmatch || norm(p.label).includes(q));
      const teamMatch = g.key === 'propriedade' && (acc.levels.equipe || 0) >= 1 && (!q || gmatch || 'equipe e diarias dinheiro'.includes(q));
      if (!pages.length) return;
      any = true;
      const lv = groupLevels(acc.levels, g); const open = q ? true : groupsOpen[gi];
      const gv = lv.every((v) => v === lv[0]) ? lv[0] : -1;
      const nv = lv.filter((v) => v >= 1).length; const ne = lv.filter((v) => v === 2).length;
      const summ = nv === 0 ? plural(lv.length, 'página', 'páginas') + ' · sem acesso' : 'vê ' + nv + ' de ' + lv.length + (ne ? ' · edita ' + ne : ' · só ver');
      const canDel = groupHasEdit(acc, g.key); const del = canDel && acc.deletes.includes(g.key);
      html += '<div class="us-grp' + (open ? ' is-open' : '') + '">'
        + '<div class="us-grp-h"><button type="button" class="us-grp-t" aria-expanded="' + open + '" data-us-gopen="' + gi + '"><span class="us-chev" aria-hidden="true"><svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round"><path d="m9 6 6 6-6 6"/></svg></span><b>' + esc(g.label) + '</b><small>' + summ + '</small></button>'
        + '<label class="us-del' + (canDel ? '' : ' is-off') + '" title="' + (canDel ? 'Pode excluir registros nas páginas que edita neste grupo' : 'Libere a edição de alguma página do grupo para permitir exclusões') + '"><span class="dt-chk"><input type="checkbox" class="dt-check" data-us-gdel="' + g.key + '"' + (del ? ' checked' : '') + (canDel ? '' : ' disabled') + '></span>Pode excluir</label>'
        + '<span class="us-grp-all"><small>Grupo todo:</small>' + seg('Acesso a todas as páginas de ' + g.label, gv, 'data-us-gset="' + gi + '"') + '<em>' + (gv === -1 ? 'misto' : '') + '</em></span></div>';
      if (open) {
        html += '<div class="us-grp-b">' + pages.map((p) => {
          const v = acc.levels[p.key] || 0;
          const note = p.key === 'inicio' ? ' · sempre liberado' : p.soon ? ' · em breve' : (p.key === 'equipe' && v === 2 ? ' · aponta o dia' : '');
          return '<div class="us-pg' + (v ? '' : ' is-none') + '"><span class="us-pg-n">' + esc(p.label) + '<small>' + note + '</small></span>' + seg('Acesso a ' + p.label, v, 'data-us-pset="' + p.key + '"') + '</div>';
        }).join('');
        if (teamMatch) {
          const n = acc.team.length;
          html += '<div class="us-team"><button type="button" class="us-team-t" aria-expanded="' + teamOpen + '" data-us-team-toggle><span class="us-chev' + (teamOpen ? ' is-open' : '') + '" aria-hidden="true"><svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round"><path d="m9 6 6 6-6 6"/></svg></span>'
            + '<span class="us-team-tt"><b>Dinheiro em Equipe e diárias</b><small>Quem aponta o dia não vê valores. Ligue só o que essa pessoa precisa.</small></span><em class="' + (n ? 'is-on' : '') + '">' + (n ? n + ' de ' + CAT.team.length + ' ligados' : 'Nenhum ligado') + '</em></button>';
          if (teamOpen) {
            html += '<div class="us-team-g">' + CAT.team.map((t) => '<label class="us-sw us-sw-flat"><input type="checkbox" data-us-team="' + t.code + '"' + (acc.team.includes(t.code) ? ' checked' : '') + '><span class="us-sw-track" aria-hidden="true"></span><span><b>' + esc(t.label) + '</b><small>' + esc(t.sub) + '</small></span></label>').join('') + '</div>';
          }
          html += '</div>';
        }
        html += '</div>';
      }
      html += '</div>';
    });
    box.innerHTML = html;
    $('[data-us-groups-empty]', form).hidden = any;
  }
  function renderPreview() {
    $('[data-us-pv-menu]', form).innerHTML = CAT.groups.map((g) => {
      const lv = g.pages.map((p) => acc.levels[p.key] || 0);
      const hidden = lv.every((v) => v === 0);
      if (hidden) return '<p class="us-pv-g is-off">' + esc(g.label) + '</p>';
      return '<p class="us-pv-g">' + esc(g.label) + '</p>' + g.pages.map((p) => {
        const v = acc.levels[p.key] || 0;
        if (!v) return '<div class="us-pv-i is-off">' + esc(p.label) + '</div>';
        return '<div class="us-pv-i is-' + (v === 2 ? 'edit' : 'view') + '">' + esc(p.label) + '<i aria-hidden="true">' + (v === 2
          ? '<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M12 20h9"/><path d="M16.5 3.5a2.1 2.1 0 1 1 3 3L7 19l-4 1 1-4Z"/></svg>'
          : '<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M2 12s4-7 10-7 10 7 10 7-4 7-10 7S2 12 2 12z"/><circle cx="12" cy="12" r="3"/></svg>') + '</i></div>';
      }).join('');
    }).join('');
  }

  function counts(a) {
    const ver = LIVE.filter((p) => (a.levels[p.key] || 0) >= 1).length;
    const alt = LIVE.filter((p) => (a.levels[p.key] || 0) === 2).length;
    const dels = CAT.groups.filter((g) => a.deletes.includes(g.key) && groupHasEdit(a, g.key)).length;
    return { ver, alt, dels, off: LIVE.length - ver };
  }
  function changes() {
    const out = [];
    const yn = (v) => (v ? 'Sim' : 'Não');
    if (!cur) {
      out.push({ p: 'Novo usuário', a: '—', b: personName() || '(sem nome)' });
    } else {
      if (F.name.value.trim() !== base.name) out.push({ p: 'Nome', a: base.name, b: F.name.value.trim() || '(vazio)' });
      if (F.email.value.trim().toLowerCase() !== base.email) out.push({ p: 'E-mail', a: base.email, b: F.email.value.trim() || '(vazio)' });
      if (F.password.value) out.push({ p: 'Senha', a: 'atual', b: 'nova senha' });
    }
    [['is_active', 'Acesso ativo'], ['is_admin', 'Administrador'], ['is_two_factor_enabled', 'Verificação em 2 etapas']].forEach(([k, t]) => {
      const now = k === 'is_two_factor_enabled' && pend2fa.ok ? false : F[k].checked;
      if (now !== base[k]) out.push({ p: t, a: yn(base[k]), b: yn(now) });
    });
    if (!F.is_admin.checked) {
      const b = base.acc;
      PAGES.forEach((pg) => { const x = b.levels[pg.key] || 0; const y = acc.levels[pg.key] || 0; if (x !== y) out.push({ p: pg.label + ' · ' + CAT.groups[pg.gi].label, a: LBL[x], b: LBL[y] }); });
      CAT.team.forEach((t) => { const x = b.team.includes(t.code); const y = acc.team.includes(t.code); if (x !== y) out.push({ p: t.label, a: x ? 'Ligado' : 'Desligado', b: y ? 'Ligado' : 'Desligado' }); });
      CAT.groups.forEach((g) => {
        const x = b.deletes.includes(g.key) && groupHasEdit(b, g.key); const y = acc.deletes.includes(g.key) && groupHasEdit(acc, g.key);
        if (x !== y) out.push({ p: 'Pode excluir · ' + g.label, a: yn(x), b: yn(y) });
      });
    }
    return out;
  }
  function refresh() {
    if (!acc) return;
    const admin = F.is_admin.checked;
    $$('[data-us-first-name]', form).forEach((el) => { el.textContent = who(); });
    $('[data-us-admin-note]', form).hidden = !(admin && !base.is_admin);
    $('[data-us-admin-lock]', form).hidden = !admin;
    $('[data-us-acc-editable]', form).hidden = admin;
    $('[data-us-pv]', form).hidden = admin;
    const k = counts(acc);
    $('[data-us-tab-badge]', form).textContent = admin ? 'tudo' : plural(k.ver, 'página', 'páginas');
    let diff = 0;
    if (!admin && tab === 'acessos') {
      diff = renderProfiles();
      renderGroups();
      renderPreview();
      $('[data-us-acc-sum]', form).innerHTML = '<b>Vê ' + plural(k.ver, 'página', 'páginas') + '</b> · edita ' + k.alt + ' · ' + (k.dels ? 'exclui em ' + plural(k.dels, 'grupo', 'grupos') : 'não exclui nada') + ' · ' + plural(k.off, 'oculta', 'ocultas');
    } else if (!admin) {
      diff = profDiff(acc, profile(acc.profile));
    }
    const P = profile(acc.profile);
    footT.textContent = tab === 'acessos' && !admin ? (diff ? 'Mudou ' + plural(diff, 'item', 'itens') + ' em relação ao perfil ' + P.label : 'Igual ao perfil ' + P.label) : '';
    const n = changes().length;
    const blocked2fa = cur && cur.is_super_admin && pend2fa.asked && !pend2fa.ok;
    const disabled = (cur && n === 0) || blocked2fa;
    saveBtn.setAttribute('aria-disabled', String(!!disabled));
    saveBtn.title = blocked2fa ? 'Confirme o código antes de salvar' : disabled ? 'Nada foi alterado ainda' : '';
    saveBtn.textContent = cur ? 'Salvar alterações' : 'Cadastrar usuário';
  }

  // Interações da aba Acessos (delegadas)
  form.addEventListener('click', (e) => {
    const t = e.target;
    const prof = t.closest('[data-us-prof]');
    if (prof) return pickProfile(prof.dataset.usProf);
    const gopen = t.closest('[data-us-gopen]');
    if (gopen) { const gi = +gopen.dataset.usGopen; groupsOpen[gi] = !groupsOpen[gi]; refresh(); return; }
    const gset = t.closest('[data-us-gset]');
    if (gset) return askGroup(+gset.dataset.usGset, +gset.dataset.v);
    const pset = t.closest('[data-us-pset]');
    if (pset) { setLevel(pset.dataset.usPset, +pset.dataset.v); return; }
    if (t.closest('[data-us-team-toggle]')) { teamOpen = !teamOpen; refresh(); return; }
    if (t.closest('[data-us-pv-toggle]')) {
      const pv = $('[data-us-pv]', form); pv.classList.toggle('is-open'); localStorage.setItem(pvKey, pv.classList.contains('is-open') ? '1' : '0');
    }
  });
  form.addEventListener('change', (e) => {
    const t = e.target;
    if (t.matches('[data-us-team]')) { acc.team = acc.team.filter((c) => c !== t.dataset.usTeam); if (t.checked) acc.team.push(t.dataset.usTeam); refresh(); }
    if (t.matches('[data-us-gdel]')) { acc.deletes = acc.deletes.filter((g) => g !== t.dataset.usGdel); if (t.checked) acc.deletes.push(t.dataset.usGdel); refresh(); }
  });
  $('[data-us-page-search]', form).addEventListener('input', (e) => { pageQ = e.target.value; renderGroups(); });

  const fixLevel = (key, v) => (key === 'inicio' && v === 0 ? 1 : v);
  function setLevel(key, v) {
    acc.levels[key] = fixLevel(key, v);
    if (key === 'equipe' && !acc.levels.equipe) acc.team = [];
    refresh();
    const btn = $('[data-us-pset="' + key + '"][data-v="' + v + '"]', form); if (btn) btn.focus();
  }
  function askGroup(gi, v) {
    const g = CAT.groups[gi];
    const ch = g.pages.map((p) => ({ p: p.label, a: LBL[acc.levels[p.key] || 0], b: LBL[fixLevel(p.key, v)], same: (acc.levels[p.key] || 0) === fixLevel(p.key, v) })).filter((x) => !x.same);
    if (!ch.length) return;
    const pg = plural(ch.length, 'página', 'páginas'); const nm = who();
    const T = [
      ['Fechar a porteira de ' + g.label + '?', nm + ' deixa de ver ' + pg + '. Elas somem do menu e da busca.', 'Tirar acesso', 'bad'],
      ['Só olhar, sem mexer em ' + g.label + '?', nm + ' continua vendo as páginas, mas os botões de salvar, editar e excluir somem em ' + pg + '.', 'Deixar só ver', ''],
      ['Abrir a porteira de ' + g.label + '?', nm + ' vai poder criar, mudar e salvar registros em ' + pg + ' deste grupo.', 'Liberar edição', ''],
    ][v];
    confirmBox({ title: T[0], text: T[1], ok: T[2], tone: T[3], changes: ch, onOk: () => {
      g.pages.forEach((p) => { acc.levels[p.key] = fixLevel(p.key, v); });
      if (g.key === 'propriedade' && !acc.levels.equipe) acc.team = [];
      groupsOpen[gi] = true; refresh();
    } });
  }
  function applyProfile(key) {
    const p = profile(key);
    acc.profile = p.key; acc.levels = Object.assign({}, p.levels); acc.team = p.team.slice();
    refresh();
  }
  function pickProfile(key) {
    const P = profile(acc.profile); const diff = profDiff(acc, P);
    if (key === acc.profile && !diff) return;
    if (!diff) return applyProfile(key);
    const NP = profile(key);
    const sum = (lv) => { const v = lv.filter((x) => x >= 1).length; const e = lv.filter((x) => x === 2).length; return v === 0 ? 'Sem acesso' : e ? 'vê ' + v + ' · edita ' + e : 'vê ' + v + ', só ver'; };
    const ch = CAT.groups.map((g) => ({ p: g.label, a: sum(groupLevels(acc.levels, g)), b: sum(groupLevels(NP.levels, g)) })).filter((x) => x.a !== x.b);
    if (acc.team.slice().sort().join() !== NP.team.slice().sort().join()) ch.push({ p: 'Dinheiro da Equipe', a: acc.team.length + ' de ' + CAT.team.length, b: NP.team.length + ' de ' + CAT.team.length });
    confirmBox({
      title: (key === acc.profile ? 'Voltar ' + who() + ' ao perfil ' : 'Trocar ' + who() + ' para ') + NP.label + '?',
      text: (diff === 1 ? 'O ajuste feito à mão no perfil ' : 'Os ' + diff + ' ajustes feitos à mão no perfil ') + P.label + ' se perdem, e as páginas seguem o ' + (key === acc.profile ? 'perfil original.' : 'novo perfil.'),
      ok: key === acc.profile ? 'Desfazer ajustes' : 'Trocar perfil', changes: ch, onOk: () => applyProfile(key),
    });
  }

  /* ---------- Salvar: confere, mostra o que muda e só então envia ---------- */
  function clearErrors() { $$('.us-field.is-err', form).forEach((f) => f.classList.remove('is-err')); $$('.us-err', form).forEach((x) => x.remove()); }
  function showErr(input, msg) {
    const field = input.closest('.us-field') || input.closest('.us-sw');
    if (!field) return;
    field.classList.add('is-err');
    const old = $('.us-err', field); if (old) old.remove();
    field.insertAdjacentHTML('beforeend', '<span class="us-err" role="alert">' + esc(msg) + '</span>');
  }
  function validate() {
    clearErrors();
    let bad = null;
    if (!F.name.value.trim()) { showErr(F.name, 'Informe o nome.'); bad = bad || F.name; }
    if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(F.email.value.trim())) { showErr(F.email, 'Confira o e-mail.'); bad = bad || F.email; }
    if (!cur && F.password.value.length < 8) { showErr(F.password, 'A senha precisa ter pelo menos 8 caracteres.'); bad = bad || F.password; }
    if (cur && F.password.value && F.password.value.length < 8) { showErr(F.password, 'A nova senha precisa ter pelo menos 8 caracteres.'); bad = bad || F.password; }
    if (bad) { setTab('dados'); bad.focus(); return false; }
    return true;
  }
  function fillHidden() {
    const box = $('[data-us-hidden-access]', form);
    let html = '';
    PAGES.forEach((p) => { html += '<input type="hidden" name="lv_' + p.key + '" value="' + (acc.levels[p.key] || 0) + '">'; });
    acc.team.forEach((c) => { html += '<input type="hidden" name="team" value="' + esc(c) + '">'; });
    acc.deletes.forEach((g) => { if (groupHasEdit(acc, g)) html += '<input type="hidden" name="del" value="' + esc(g) + '">'; });
    box.innerHTML = html;
    $('[data-us-profile-input]', form).value = acc.profile;
    if (pend2fa.ok) F.is_two_factor_enabled.checked = false;
  }
  saveBtn.addEventListener('click', () => {
    if (saveBtn.getAttribute('aria-disabled') === 'true') return;
    if (!validate()) return;
    const ch = changes();
    const nm = personName();
    confirmBox({
      title: cur ? 'Salvar as alterações de ' + who() + '?' : 'Cadastrar ' + nm + '?',
      text: cur ? 'Confira o que muda. ' + who() + ' vê tudo assim no próximo acesso.' : (F.is_admin.checked ? nm + ' entra como administrador, com acesso a tudo.' : nm + ' entra com o perfil ' + profile(acc.profile).label + (profDiff(acc, profile(acc.profile)) ? ', ajustado à mão.' : '.')),
      countText: cur ? plural(ch.length, 'alteração', 'alterações') : 'Resumo',
      changes: cur ? ch : [{ p: 'E-mail', a: '', b: F.email.value.trim() }, { p: 'Acesso', a: '', b: F.is_admin.checked ? 'Administrador' : plural(counts(acc).ver, 'página', 'páginas') + ' · edita ' + counts(acc).alt }],
      ok: cur ? 'Salvar' : 'Cadastrar', cancel: 'Voltar e revisar',
      onOk: () => { fillHidden(); saveBtn.setAttribute('aria-disabled', 'true'); HTMLFormElement.prototype.submit.call(form); },
    });
  });
  form.addEventListener('submit', (e) => e.preventDefault());

  /* ---------- Início ---------- */
  applyList();
  const params = new URLSearchParams(window.location.search);
  const want = params.get('sel') || (DATA.editId ? String(DATA.editId) : '');
  const firstVisible = rows.find((r) => !r.hidden);
  if (want && byId.get(want)) select(want, false);
  else if (firstVisible && !mobile()) select(firstVisible.dataset.usRow, false);
  if (DATA.editId && byId.get(String(DATA.editId))) openEditor(DATA.editId, 'dados');
  const toast = $('[data-us-toast]');
  if (toast) setTimeout(() => toast.classList.add('is-gone'), 4200);
})();
