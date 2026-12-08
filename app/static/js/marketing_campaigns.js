// Painel de Campanhas: resumo clicável, lista com filtros, painel por situação (funil e ações) e "Nova campanha"
// (nome, grupo, canal e começo do zero ou de um modelo escolhido por cima, sem sair da janela).
(() => {
  const root = document.querySelector('[data-cp]');
  if (!root) return;
  const cfg = JSON.parse(root.querySelector('[data-cp-config]').textContent || '{}');
  const $ = (s, el = document) => el.querySelector(s);
  const $$ = (s, el = document) => Array.from(el.querySelectorAll(s));
  const MK = window.MK || {};
  const say = (t, e) => (MK.toast ? MK.toast(t, e) : null);
  const reduce = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const A = (el, k, o) => (!el || !el.animate || reduce ? null : el.animate(k, Object.assign({ duration: 240, easing: 'cubic-bezier(.2,.8,.2,1)' }, o)));
  const esc = (t) => String(t ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const ic = (d, cls = '') => `<svg class="lb-i ${cls}" viewBox="0 0 24 24" aria-hidden="true"><path d="${d}"/></svg>`;
  const fill = (t) => String(t || '').replace(/\{nome\}/g, 'Pedro').replace(/\{fazenda\}/g, 'Fazenda Boa Vista').replace(/\{cidade\}/g, 'Cacoal');
  const P = {
    mail: 'M3 5h18v14H3zM3 7l9 6 9-6', zap: 'M21 11.5a8.4 8.4 0 0 1-12.6 7.3L3 20l1.3-5.1A8.4 8.4 0 1 1 21 11.5z',
    more: 'M5 12h.01M12 12h.01M19 12h.01', dup: 'M9 9h11v11H9zM5 15H4V4h11v1', del: 'M3 6h18M8 6V4h8v2M6 6l1 14h10l1-14M10 11v5M14 11v5',
    send: 'M22 2 11 13M22 2l-7 20-4-9-9-4z', stop: 'M6 6h12v12H6z', tpl: 'M4 4h16v16H4zM4 9h16M9 9v11', eye: 'M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12zM12 15a3 3 0 1 0 0-6a3 3 0 1 0 0 6',
    edit: 'M12 20h9M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4z', x: 'M18 6 6 18M6 6l12 12', zero: 'M12 20h9M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4z',
    all: 'M4 6h16M4 12h16M4 18h16',
  };
  const ST = {
    rascunho: ['Rascunho', 'is-draft'], agendada: ['Agendada', 'is-sched'], enviando: ['Enviando agora', 'is-sending'],
    enviada: ['Enviada', 'is-sent'], cancelada: ['Cancelada', 'is-cancel'],
  };
  const rows = cfg.rows || [];
  const st = { status: cfg.status || 'all', ch: cfg.channel || 'all', q: cfg.q || '', sel: cfg.sel ? String(cfg.sel) : (rows[0] ? String(rows[0].id) : ''), menu: false, sheet: false };
  const cur = () => rows.find((r) => String(r.id) === st.sel);
  const chName = (c) => (c === 'whatsapp' ? 'WhatsApp' : 'E-mail');
  const chIc = (c) => `<span class="cp-ch cp-ch-${c}" title="${chName(c)}">${ic(c === 'whatsapp' ? P.zap : P.mail)}</span>`;

  // ---------- resumo, filtros e lista ----------
  const paintSum = () => {
    const c = cfg.counts || {};
    const box = (label, v, sub, k, tone = '') => `<button type="button" class="lb-sum-it${st.status === k ? ' is-on' : ''}" ${k ? `data-sum="${k}"` : 'disabled'}><span>${label}</span><b class="${tone}">${esc(v)}</b><small>${esc(sub)}</small></button>`;
    $('[data-cp-sum]').innerHTML = box('Rascunhos', c.rascunho || 0, 'esperando você', 'rascunho', c.rascunho ? 'is-warn' : '')
      + box('Agendadas', c.agendada || 0, 'saem no horário do produtor', 'agendada', 'is-info')
      + box('Enviando agora', c.enviando || 0, c.enviando ? 'vai aos poucos' : 'nenhuma agora', 'enviando', 'is-info')
      + box('Enviadas', c.enviada || 0, 'até hoje', 'enviada')
      + box('Clicaram (média)', cfg.avg_click == null ? '—' : `${cfg.avg_click}%`, `${cfg.trials || 0} testes gerados`, '', 'is-good');
  };
  const list = () => {
    const q = st.q.trim().toLowerCase();
    return rows.filter((r) => (st.status === 'all' || r.status === st.status) && (st.ch === 'all' || r.channel === st.ch)
      && (!q || `${r.name} ${r.subject}`.toLowerCase().includes(q)));
  };
  const paintTabs = () => {
    const n = (k) => (k === 'all' ? rows.length : rows.filter((r) => r.status === k).length);
    const tabs = [['all', 'Todas'], ['rascunho', 'Rascunhos'], ['agendada', 'Agendadas'], ['enviando', 'Enviando'], ['enviada', 'Enviadas'], ['cancelada', 'Canceladas']]
      .filter(([k]) => k === 'all' || n(k) || st.status === k);
    $('[data-cp-tabs]').innerHTML = tabs.map(([k, l]) => `<button type="button" class="lb-tab${st.status === k ? ' is-on' : ''}" data-tab="${k}" aria-pressed="${st.status === k}">${l}<span>${n(k)}</span></button>`).join('');
  };
  const res = (r) => (r.status === 'rascunho' ? '—' : r.clicked == null ? (r.status === 'agendada' ? `${r.people} pessoas` : '—') : `${r.clicked}% clicaram`);
  const paintList = (anim) => {
    const out = list();
    const box = $('[data-cp-list]');
    box.innerHTML = out.length ? `<div class="cp-tr cp-th" aria-hidden="true"><span>Campanha</span><span>Canal</span><span>Situação</span><span>Quando</span><span>Resultado</span></div>`
      + out.map((r) => `<button type="button" class="cp-tr${String(r.id) === st.sel ? ' is-on' : ''}" role="option" aria-selected="${String(r.id) === st.sel}" data-sel="${r.id}">
          <span class="cp-name"><b>${esc(r.name)}</b><small>${esc(r.group)} · ${r.people ? `${r.people} pessoas` : 'grupo a definir'}</small></span>
          <span class="cp-chcell">${chIc(r.channel)}<span class="cp-chl">${chName(r.channel)}</span></span>
          <span><span class="cp-st ${ST[r.status][1]}">${ST[r.status][0]}</span></span>
          <span class="cp-when">${esc(r.when)}</span>
          <span class="cp-res">${res(r)}</span></button>`).join('')
      : `<div class="lb-empty"><p>Nenhuma campanha com esse filtro. Limpe a busca ou escolha outra situação.</p>${rows.length ? '<button type="button" class="mk-btn mk-btn-2 mk-btn-sm" data-clear>Limpar filtros</button>' : '<button type="button" class="mk-btn mk-btn-sm" data-cp-new>Criar a primeira campanha</button>'}</div>`;
    if (anim) $$('.cp-tr:not(.cp-th)', box).forEach((t, i) => A(t, [{ opacity: 0, transform: 'translateY(6px)' }, { opacity: 1, transform: 'none' }], { duration: 240, delay: Math.min(i, 12) * 18, fill: 'backwards' }));
  };

  // ---------- painel da campanha ----------
  const actions = (r) => ({
    rascunho: [{ k: 'dup', l: 'Duplicar', d: P.dup }, { k: 'del', l: 'Apagar rascunho', d: P.del, danger: true }],
    agendada: [{ k: 'test', l: 'Enviar teste para mim', d: P.send }, { k: 'dup', l: 'Duplicar', d: P.dup }, { k: 'cancel', l: 'Cancelar o envio', d: P.stop, danger: true }],
    enviando: [{ k: 'dup', l: 'Duplicar', d: P.dup }, { k: 'cancel', l: 'Parar o que falta sair', d: P.stop, danger: true }],
    enviada: [{ k: 'tpl', l: 'Salvar como modelo', d: P.tpl }, { k: 'dup', l: 'Duplicar', d: P.dup }, { k: 'view', l: 'Ver e-mail como saiu', d: P.eye }],
    cancelada: [{ k: 'dup', l: 'Duplicar', d: P.dup }, { k: 'view', l: 'Ver a mensagem', d: P.eye }],
  }[r.status] || []);
  const main = (r) => ({
    rascunho: ['edit', 'Continuar escrevendo', P.edit], agendada: ['view', 'Ver a mensagem', P.eye], enviando: ['view', 'Ver a mensagem', P.eye],
    enviada: ['dup', 'Repetir para outro grupo', P.dup], cancelada: ['dup', 'Duplicar e ajustar', P.dup],
  }[r.status]);
  const funnel = (r) => {
    const steps = [['Receberam', r.sent, 100], ['Abriram', r.opened == null ? '—' : `${r.opened}%`, r.opened || 0], ['Clicaram', r.clicked == null ? '—' : `${r.clicked}%`, r.clicked || 0],
      ['Testaram', r.trials, r.sent ? (r.trials * 100) / r.sent : 0], ['Assinaram', r.signups, r.sent ? (r.signups * 100) / r.sent : 0]];
    if (r.channel === 'whatsapp') steps[1][0] = 'Leram';
    return `<ul class="cp-fun">${steps.map(([l, v, w]) => `<li><span>${l}</span><span class="cp-bar"><i style="width:${Math.max(2, Math.min(100, w))}%"></i></span><b>${esc(v)}</b></li>`).join('')}</ul>`;
  };
  const note = (r) => ({
    rascunho: 'Ainda não sai para ninguém. Termine a mensagem e confira antes de enviar.',
    agendada: `Sai ${r.when || 'no próximo horário'}, no horário em que o produtor lê. Dá para cancelar até sair.`,
    enviando: 'Vai aos poucos para não cair no spam.',
    enviada: '', cancelada: 'Cancelada. O que não saiu não vai sair.',
  }[r.status]);
  const paintSide = (anim) => {
    const r = cur(); const side = $('[data-cp-side]');
    if (!r) { side.innerHTML = '<div class="lb-side-empty"><p>Escolha uma campanha para ver o resultado e as ações.</p></div>'; return; }
    const m = main(r); const acts = actions(r);
    const prog = r.status === 'enviando' ? `<div class="cp-prog"><div class="cp-prog-t"><span>Enviadas até agora</span><b>${r.sent} de ${r.people}</b></div><span class="cp-bar is-lg"><i style="width:${r.people ? (r.sent * 100) / r.people : 0}%"></i></span></div>` : '';
    side.innerHTML = `<div class="lb-side-in">
      <header class="lb-side-h">${chIc(r.channel)}
        <span class="lb-side-t"><span class="cp-st ${ST[r.status][1]}">${ST[r.status][0]}</span><b>${esc(r.name)}</b><small>${chName(r.channel)} · ${esc(r.group)}</small></span>
        ${acts.length ? `<span class="lb-more"><button type="button" class="mk-icon-btn" aria-label="Mais ações" aria-haspopup="menu" aria-expanded="${st.menu}" data-more>${ic(P.more, 'is-dots')}</button>
          <div class="lb-menu" role="menu" data-moremenu ${st.menu ? '' : 'hidden'}>${acts.map((a) => `<button type="button" role="menuitem" class="lb-mi${a.danger ? ' is-danger' : ''}" data-act="${a.k}">${ic(a.d)}<span>${a.l}</span></button>`).join('')}</div></span>` : ''}
        <button type="button" class="mk-icon-btn lb-close" aria-label="Fechar" data-closeside>${ic(P.x)}</button>
      </header>
      ${note(r) ? `<p class="cp-note">${esc(note(r))}</p>` : ''}${prog}
      ${r.status === 'enviada' || r.status === 'enviando' ? `<h3 class="lb-h3">Como foi</h3>${funnel(r)}` : ''}
      <h3 class="lb-h3">Mensagem</h3>
      <div class="cp-msg">${r.channel === 'email' ? `<small>Assunto</small><b>${esc(fill(r.subject) || 'Sem assunto ainda')}</b>` : ''}<p>${esc(fill(r.body) || 'Ainda sem texto.')}</p>${r.cta_label ? `<span class="lb-btn-mock is-sm">${esc(r.cta_label)}</span>` : ''}</div>
      <dl class="cp-dl"><div><dt>Para</dt><dd>${esc(r.group)}${r.people ? ` · ${r.people} pessoas` : ''}</dd></div><div><dt>Quando</dt><dd>${esc(r.when || '—')}</dd></div></dl>
      <div class="lb-side-act"><button type="button" class="mk-btn" data-act="${m[0]}">${ic(m[2])}${m[1]}</button></div></div>`;
    if (anim) A($('.lb-side-in', side), [{ opacity: 0, transform: 'translateX(14px)' }, { opacity: 1, transform: 'none' }], { duration: 260 });
    if (!reduce) $$('.cp-bar i', side).forEach((b) => A(b, [{ transform: 'scaleX(0)' }, { transform: 'none' }], { duration: 600, easing: 'cubic-bezier(.2,.8,.2,1)' }));
  };
  const openSheet = () => { if (matchMedia('(max-width: 1023px)').matches) { st.sheet = true; root.classList.add('is-sheet'); A($('[data-cp-side]'), [{ transform: 'translateY(40px)', opacity: 0 }, { transform: 'none', opacity: 1 }], { duration: 280 }); } };
  const closeSheet = () => { st.sheet = false; root.classList.remove('is-sheet'); };
  const paintMenu = () => {
    const mm = $('[data-moremenu]'); if (!mm) return;
    mm.hidden = !st.menu; $('[data-more]').setAttribute('aria-expanded', String(st.menu));
    if (st.menu) A(mm, [{ opacity: 0, transform: 'translateY(-4px) scale(.98)' }, { opacity: 1, transform: 'none' }], { duration: 160 });
  };

  // ---------- ações ----------
  const fwd = (href) => { try { sessionStorage.setItem('mkNav', 'fwd'); } catch (_) { /* ok */ } window.location.href = href; };
  const reloadSel = (id) => { const u = new URL(window.location.href); u.search = ''; if (id) u.searchParams.set('ver', id); setTimeout(() => { window.location.href = u.toString(); }, 600); };
  const run = async (k, r) => {
    try {
      if (k === 'edit') return fwd(`/marketing/campanhas/nova?campanha=${r.id}`);
      if (k === 'view') return window.open(`/marketing/campanhas/${r.id}/previa`, '_blank', 'noopener');
      if (k === 'dup') { const x = await MK.post(`/marketing/campanhas/${r.id}/duplicar`, {}); say('Cópia criada como rascunho.'); return fwd(`/marketing/campanhas/nova?campanha=${x.id}`); }
      if (k === 'test') { const x = await MK.post('/marketing/campanhas/teste', { channel: r.channel, subject: r.subject, body: r.body_raw, cta_label: r.cta_label, cta_destination: r.cta_destination, design: r.design }); return say(x.message); }
      if (k === 'tpl') { const x = await MK.post('/marketing/modelos', { campaign_id: r.id, name: r.name }); return say(`${x.message} Use em “Nova campanha → De um modelo”.`); }
      if (k === 'del' || k === 'cancel') {
        const del = k === 'del';
        const ok = await (MK.confirm ? MK.confirm({ title: del ? `Apagar o rascunho “${r.name}”?` : `Cancelar o envio de “${r.name}”?`, text: del ? 'Ele some da lista. Não dá para desfazer.' : 'O que ainda não saiu não vai sair. O que já saiu não volta.', ok: del ? 'Apagar rascunho' : 'Cancelar o envio', tone: 'danger' }) : Promise.resolve(window.confirm('Confirmar?')));
        if (!ok) return;
        const x = await MK.post(`/marketing/campanhas/${r.id}/${del ? 'apagar' : 'cancelar'}`, {});
        say(x.message); reloadSel(del ? '' : r.id);
      }
    } catch (err) { say(err.message, true); }
    return null;
  };

  // ---------- nova campanha ----------
  const dlg = $('[data-cp-dlg]'), form = $('[data-cp-form]');
  const models = cfg.models || [];
  const nw = { ch: 'email', start: 'zero', model: null, pSel: null, pq: '' };
  $('[data-cp-aud]').innerHTML = (cfg.audiences || []).map(([k, l]) => `<option value="${k}">${esc(l)}</option>`).join('');
  const card = (grp, k, on, d, l, sub, dis) => `<button type="button" class="cp-opt${on ? ' is-on' : ''}" role="radio" aria-checked="${on}" data-${grp}="${k}"${dis ? ' disabled' : ''}>${ic(d)}<span><b>${l}</b><small>${sub}</small></span></button>`;
  const paintNew = () => {
    $('[data-cp-chans]').innerHTML = card('ch', 'email', nw.ch === 'email', P.mail, 'E-mail', 'Com capa, quadro e botão') + card('ch', 'whatsapp', nw.ch === 'whatsapp', P.zap, 'WhatsApp', 'Curto, com link');
    $('[data-cp-starts]').innerHTML = card('st', 'zero', nw.start === 'zero', P.zero, 'Do zero', 'Você ou a IA escrevem')
      + card('st', 'model', nw.start === 'model', P.tpl, 'De um modelo', models.length ? 'Escolher modelo da biblioteca' : 'Nenhum modelo salvo ainda', !models.length);
    const m = models.find((x) => x.id === nw.model);
    const box = $('[data-cp-model]');
    box.hidden = nw.start !== 'model';
    box.innerHTML = m ? `<span class="lb-kind lb-k-model">${ic(P.tpl)}</span><span class="cp-model-t"><b>${esc(m.name)}</b><small>${chName(m.channel)} · ${m.use_count ? `usado ${m.use_count}×` : 'ainda não usado'}</small></span><button type="button" class="mk-btn mk-btn-2 mk-btn-sm" data-cp-pick>Trocar</button>`
      : '<button type="button" class="mk-btn mk-btn-2" data-cp-pick>Escolher modelo da biblioteca</button><small class="mk-small">Abre a lista aqui mesmo. O que você já preencheu continua.</small>';
    $('[data-cp-go]').textContent = nw.start === 'model' ? 'Usar o modelo e ajustar →' : 'Escrever a mensagem →';
  };
  let reachT = null;
  const reach = () => {
    clearTimeout(reachT);
    reachT = setTimeout(async () => {
      const box = $('[data-cp-reach]');
      try {
        const r = await MK.post('/marketing/campanhas/publico', { audience: form.audience.value, channel: nw.ch, subject: 'Prévia', body: 'Prévia do grupo', name: 'Prévia do grupo' });
        box.innerHTML = `<div class="is-main"><span>Vão receber</span><b>${r.count}</b>${r.cost ? `<small>custo estimado ${esc(r.cost)}</small>` : ''}</div><div><span>Ficam de fora</span><b>${r.held}</b><small>já receberam 3 na semana</small></div><div><span>Sem contato</span><b>${r.no_contact}</b><small>${nw.ch === 'email' ? 'sem e-mail' : 'sem telefone'}</small></div>`;
        A($('.is-main b', box), [{ opacity: 0, transform: 'translateY(4px)' }, { opacity: 1, transform: 'none' }], { duration: 220 });
      } catch (_) { box.innerHTML = ''; }
    }, 200);
  };
  const view = (v) => {
    $$('[data-cp-view]').forEach((x) => { x.hidden = x.dataset.cpView !== v; });
    const on = $(`[data-cp-view="${v}"]`);
    A(on, [{ opacity: 0, transform: `translateX(${v === 'pick' ? 24 : -24}px)` }, { opacity: 1, transform: 'none' }], { duration: 240 });
    if (v === 'pick') { nw.pSel = nw.model || (models[0] && models[0].id); paintPick(); setTimeout(() => $('[data-cp-pq]').focus(), 40); }
  };
  const paintPick = () => {
    const q = nw.pq.trim().toLowerCase();
    const out = models.filter((m) => !q || `${m.name} ${m.subject}`.toLowerCase().includes(q));
    $('[data-cp-plist]').innerHTML = out.map((m) => `<button type="button" class="cp-pi${m.id === nw.pSel ? ' is-on' : ''}" role="option" aria-selected="${m.id === nw.pSel}" data-pm="${m.id}">${chIc(m.channel)}<span><b>${esc(m.name)}</b><small>${esc(fill(m.subject) || m.body.slice(0, 60))}</small></span></button>`).join('')
      || '<p class="lb-hint cp-pick-empty">Nenhum modelo com esse nome.</p>';
    const m = models.find((x) => x.id === nw.pSel);
    $('[data-cp-ppv]').innerHTML = m ? `<small class="lb-hint">Prévia para Pedro</small><div class="lb-mail is-big"><span class="lb-mail-ch">${chName(m.channel)}</span>${m.subject ? `<b>${esc(fill(m.subject))}</b>` : ''}<p>${esc(fill(m.body))}</p>${m.cta_label ? `<span class="lb-btn-mock is-sm">${esc(m.cta_label)}</span>` : ''}</div>` : '';
  };
  const useModel = () => {
    const m = models.find((x) => x.id === nw.pSel); if (!m) return;
    nw.model = m.id; nw.ch = m.channel; if (!form.name.value.trim()) form.name.value = m.name;
    paintNew(); reach(); view('form');
  };
  const openNew = () => {
    st.menu = false; form.reset(); Object.assign(nw, { ch: 'email', start: 'zero', model: null, pq: '' });
    $('[data-cp-err]').hidden = true; paintNew(); view('form'); dlg.showModal(); reach(); setTimeout(() => form.name.focus(), 30);
  };
  const closeDlg = () => {
    const a = A($('.cp-dlg-box'), [{ opacity: 1, transform: 'none' }, { opacity: 0, transform: 'translateY(10px) scale(.98)' }], { duration: 160, fill: 'forwards' });
    const done = () => { dlg.close(); if (a) a.cancel(); };
    if (a) a.onfinish = done; else done();
  };
  dlg.addEventListener('click', (e) => {
    if (e.target === dlg) { closeDlg(); return; }
    const t = e.target;
    if (t.closest('[data-cp-close]')) { closeDlg(); return; }
    if (t.closest('[data-cp-back]')) { view('form'); return; }
    if (t.closest('[data-cp-pick]')) { view('pick'); return; }
    if (t.closest('[data-cp-usemodel]')) { useModel(); return; }
    const ch = t.closest('[data-ch]'); if (ch) { nw.ch = ch.dataset.ch; if (nw.model && (models.find((m) => m.id === nw.model) || {}).channel !== nw.ch) nw.model = null; paintNew(); reach(); return; }
    const s = t.closest('[data-st]'); if (s && !s.disabled) { nw.start = s.dataset.st; paintNew(); if (nw.start === 'model' && !nw.model) view('pick'); return; }
    const pm = t.closest('[data-pm]'); if (pm) { nw.pSel = Number(pm.dataset.pm); paintPick(); }
  });
  dlg.addEventListener('dblclick', (e) => { const pm = e.target.closest('[data-pm]'); if (pm) { nw.pSel = Number(pm.dataset.pm); useModel(); } });
  dlg.addEventListener('cancel', (e) => { e.preventDefault(); if (!$('[data-cp-view="pick"]').hidden) view('form'); else closeDlg(); });
  $('[data-cp-pq]').addEventListener('input', (e) => { nw.pq = e.target.value; paintPick(); });
  form.audience.addEventListener('change', reach);
  form.addEventListener('submit', async (e) => {
    e.preventDefault();
    const err = $('[data-cp-err]'); err.hidden = true;
    const name = form.name.value.trim();
    if (name.length < 3) { err.textContent = 'Dê um nome para a campanha (pelo menos 3 letras).'; err.hidden = false; form.name.focus(); A(form.name, [{ transform: 'translateX(-5px)' }, { transform: 'translateX(5px)' }, { transform: 'none' }], { duration: 260 }); return; }
    if (nw.start === 'model' && !nw.model) { view('pick'); return; }
    const btn = $('[data-cp-go]'); btn.disabled = true;
    try {
      const r = nw.start === 'model'
        ? await MK.post(`/marketing/modelos/${nw.model}/usar`, { name, audience: form.audience.value })
        : await MK.post('/marketing/campanhas', { name, audience: form.audience.value, channel: nw.ch, subject: '', body: '', cta_label: nw.ch === 'email' ? 'Ver como funciona' : 'Ver o SiSFarm', cta_destination: 'inicio', confirm: false });
      fwd(`/marketing/campanhas/nova?campanha=${r.id}`);
    } catch (ex) { err.textContent = ex.message; err.hidden = false; btn.disabled = false; }
  });

  // ---------- cliques ----------
  root.addEventListener('click', (e) => {
    const t = e.target;
    if (t.closest('[data-cp-new]')) { openNew(); return; }
    const s = t.closest('[data-sel]'); if (s) { if (st.sel !== s.dataset.sel) { st.sel = s.dataset.sel; st.menu = false; $$('.cp-tr[data-sel]').forEach((x) => { const on = x.dataset.sel === st.sel; x.classList.toggle('is-on', on); x.setAttribute('aria-selected', String(on)); }); paintSide(true); } openSheet(); return; }
    const tb = t.closest('[data-tab]'); if (tb) { st.status = tb.dataset.tab; paintTabs(); paintSum(); paintList(true); return; }
    const sm = t.closest('[data-sum]'); if (sm) { st.status = st.status === sm.dataset.sum ? 'all' : sm.dataset.sum; paintTabs(); paintSum(); paintList(true); return; }
    if (t.closest('[data-clear]')) { st.q = ''; st.status = 'all'; st.ch = 'all'; $('[data-cp-q]').value = ''; $('[data-cp-ch]').value = 'all'; paintTabs(); paintSum(); paintList(true); return; }
    if (t.closest('[data-more]')) { st.menu = !st.menu; paintMenu(); return; }
    if (t.closest('[data-closeside]')) { closeSheet(); return; }
    const a = t.closest('[data-act]'); if (a && cur()) { st.menu = false; paintMenu(); run(a.dataset.act, cur()); }
  });
  document.addEventListener('pointerdown', (e) => { if (st.menu && !e.target.closest('[data-moremenu],[data-more]')) { st.menu = false; paintMenu(); } });
  document.addEventListener('keydown', (e) => { if (e.key !== 'Escape' || dlg.open) return; if (st.menu) { st.menu = false; paintMenu(); } else if (st.sheet) closeSheet(); });
  $('[data-cp-q]').addEventListener('input', (e) => { st.q = e.target.value; paintList(); });
  $('[data-cp-ch]').addEventListener('change', (e) => { st.ch = e.target.value; paintList(true); });

  $('[data-cp-q]').value = st.q; $('[data-cp-ch]').value = st.ch;
  if (!cur() && rows[0]) st.sel = String(rows[0].id);
  paintSum(); paintTabs(); paintList(true); paintSide();
  if (cfg.sel) { $(`[data-sel="${cfg.sel}"]`)?.scrollIntoView({ block: 'nearest' }); openSheet(); }
  if (new URLSearchParams(window.location.search).get('nova') === '1') openNew();
})();
