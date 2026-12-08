// Réguas: janela "Nova régua" (pronta, pedir à IA ou do zero). O editor da régua fica em marketing_regua_editor.js.
(() => {
  const $ = (s, el = document) => el.querySelector(s);
  const $$ = (s, el = document) => Array.from(el.querySelectorAll(s));
  const MK = window.MK || {};
  const say = (t, e) => (MK.toast ? MK.toast(t, e) : null);
  const reduce = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const A = (el, k, o) => (!el || !el.animate || reduce ? null : el.animate(k, Object.assign({ duration: 240, easing: 'cubic-bezier(.2,.8,.2,1)' }, o)));
  const esc = (t) => String(t ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const ic = (d, cls = '') => `<svg class="lb-i ${cls}" viewBox="0 0 24 24" aria-hidden="true"><path d="${d}"/></svg>`;
  const fwd = (href) => { try { sessionStorage.setItem('mkNav', 'fwd'); } catch (_) { /* ok */ } window.location.href = href; };
  const P = {
    email: 'M3 5h18v14H3zM3 7l9 6 9-6', whatsapp: 'M21 11.5a8.4 8.4 0 0 1-12.6 7.3L3 20l1.3-5.1A8.4 8.4 0 1 1 21 11.5z',
    equipe: 'M16 21v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2M9 11a4 4 0 1 0 0-8a4 4 0 0 0 0 8M22 21v-2a4 4 0 0 0-3-3.9M16 3.1a4 4 0 0 1 0 7.8',
    esperar: 'M12 22a10 10 0 1 0 0-20a10 10 0 0 0 0 20zM12 6v6l4 2', se: 'M9.1 9a3 3 0 0 1 5.8 1c0 2-3 3-3 3M12 17h.01M12 22a10 10 0 1 0 0-20a10 10 0 0 0 0 20z',
    ready: 'M4 4h16v16H4zM4 9h16M9 9v11', ia: 'M12 3l1.9 5.1L19 10l-5.1 1.9L12 17l-1.9-5.1L5 10l5.1-1.9z', zero: 'M12 20h9M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4z',
    del: 'M3 6h18M8 6V4h8v2M6 6l1 14h10l1-14', plus: 'M12 5v14M5 12h14', flag: 'M4 22V4M4 4h13l-2 4 2 4H4', stop: 'M6 6h12v12H6z', check: 'M20 6 9 17l-5-5',
    up: 'M18 15l-6-6-6 6', down: 'M6 9l6 6 6-6',
  };
  const LABEL = { email: 'E-mail', whatsapp: 'WhatsApp', equipe: 'Avisar a equipe', esperar: 'Esperar', se: 'Pergunta' };

  // =============== janela "Nova régua" (lista de réguas) ===============
  const rnDlg = $('[data-rn-dlg]');
  if (rnDlg) {
    const rc = JSON.parse($('[data-rn-config]').textContent || '{}');
    const ready = rc.ready || [];
    const s = { start: 'ready', group: '', key: (ready.find((r) => r.key === 'boas_vindas') || ready[0] || {}).key };
    const GROUPS = [['', 'Todos'], ['atrair', 'Atrair'], ['teste', 'Teste grátis'], ['cobranca', 'Cobrança'], ['voltar', 'Voltar a usar'], ['calendario', 'Calendário do café']];
    const CH = { email: ['e-mail', 'e-mails'], whatsapp: ['WhatsApp', 'WhatsApp'], equipe: ['aviso à equipe', 'avisos à equipe'] };
    const plural = (n, a, b) => `${n} ${n === 1 ? a : b}`;
    const LP = { email: P.email, whatsapp: P.whatsapp, equipe: P.equipe, esperar: P.esperar, se: P.se, ate: P.flag };
    const preview = (r) => {
      if (!r) return '<p class="lb-hint">Escolha um modelo para ver os passos.</p>';
      const chips = Object.entries(r.counts || {}).map(([k, n]) => `<span class="rn-chip is-${k}">${ic(LP[k] || P.email)}${plural(n, ...(CH[k] || [k, k]))}</span>`).join('');
      const lines = (r.lines || []).map((l) => l.k === 'lado'
        ? `<li class="rn-ln is-side is-${l.s}" style="--d:${l.d}"><span>${esc(l.t)}</span></li>`
        : `<li class="rn-ln is-${l.k}" style="--d:${l.d}">${ic(LP[l.k] || P.email)}<span>${esc(l.t)}</span></li>`).join('');
      return `<div class="rn-pv-h"><b>${esc(r.name)}</b><small>Começa quando: ${esc(r.trigger)}</small><div class="rn-chips">${chips}</div></div>
        <ol class="rn-lines"><li class="rn-ln is-start" style="--d:0">${ic(P.flag)}<span>${esc(r.trigger)}</span></li>${lines}</ol>`;
    };
    const IDEAS = ['Para quem começou o teste e não cadastrou talhão, mostrar como é fácil e oferecer ajuda.',
      'Antes da colheita do Conilon, lembrar de registrar a produção por talhão e a nota de venda.',
      'Para assinantes que ficaram 10 dias sem entrar, perguntar se precisam de ajuda.'];
    const paint = () => {
      $('[data-rn-starts]').innerHTML = [['ready', 'Pronta da SiSFarm', 'Uma régua que já funciona. Você só ajusta.', P.ready, 'Recomendado'],
        ['ia', 'Pedir à IA', rc.writerOn ? 'Conte o que quer e a IA monta os passos e os textos.' : 'A IA não está configurada no servidor.', P.ia, ''],
        ['zero', 'Do zero', 'Você monta passo a passo.', P.zero, '']].map(([k, l, sub, d, tag]) => `<button type="button" class="cp-opt rn-opt${s.start === k ? ' is-on' : ''}" role="radio" aria-checked="${s.start === k}" data-start="${k}"${k === 'ia' && !rc.writerOn ? ' disabled' : ''}>${ic(d)}<span><b>${l}${tag ? ` <em class="rn-tag">${tag}</em>` : ''}</b><small>${sub}</small></span></button>`).join('');
      const shown = ready.filter((r) => !s.group || r.group === s.group);
      if (shown.length && !shown.some((r) => r.key === s.key)) s.key = shown[0].key;
      $('[data-rn-groups]').innerHTML = GROUPS.filter(([k]) => !k || ready.some((r) => r.group === k)).map(([k, l]) => `<button type="button" class="rn-grp${s.group === k ? ' is-on' : ''}" aria-pressed="${s.group === k}" data-grp="${k}">${l}</button>`).join('');
      $('[data-rn-ready]').innerHTML = shown.map((r) => `<button type="button" class="rn-card${r.key === s.key ? ' is-on' : ''}" role="option" aria-selected="${r.key === s.key}" data-rkey="${r.key}"><b>${esc(r.name)}</b><small>${esc(r.description)}</small><em>${plural(r.messages, 'mensagem', 'mensagens')} · ${plural(r.days, 'dia', 'dias')}</em></button>`).join('');
      $('[data-rn-pv]').innerHTML = preview(ready.find((r) => r.key === s.key));
      rnDlg.classList.toggle('is-wide', s.start === 'ready');
      $('[data-rn-ideas]').innerHTML = '<span class="lb-hint">Ideias:</span>' + IDEAS.map((t, i) => `<button type="button" class="mc-pill rn-idea" data-idea="${i}">${esc(t.split(',')[0])}</button>`).join('');
      $$('[data-rn-pane]').forEach((p) => { p.hidden = p.dataset.rnPane !== s.start; });
      $('[data-rn-go]').textContent = s.start === 'ia' ? 'Montar com a IA →' : s.start === 'ready' ? 'Usar este modelo →' : 'Continuar →';
    };
    const open = () => { $('[data-rn-err]').hidden = true; paint(); rnDlg.showModal(); };
    const close = () => { const a = A($('.cp-dlg-box', rnDlg), [{ opacity: 1 }, { opacity: 0, transform: 'translateY(10px) scale(.98)' }], { duration: 160, fill: 'forwards' }); const d = () => { rnDlg.close(); if (a) a.cancel(); }; if (a) a.onfinish = d; else d(); };
    $$('[data-rn-open]').forEach((b) => b.addEventListener('click', open));
    rnDlg.addEventListener('cancel', (e) => { e.preventDefault(); close(); });
    rnDlg.addEventListener('click', (e) => {
      const t = e.target;
      if (t === rnDlg || t.closest('[data-rn-close]')) { close(); return; }
      const st = t.closest('[data-start]'); if (st && !st.disabled) { s.start = st.dataset.start; paint(); const p = $(`[data-rn-pane="${s.start}"]`); A(p, [{ opacity: 0, transform: 'translateY(6px)' }, { opacity: 1, transform: 'none' }]); setTimeout(() => (s.start === 'ia' ? $('[data-rn-ia]') : s.start === 'zero' ? $('[data-rn-name]') : null)?.focus(), 30); return; }
      const gp = t.closest('[data-grp]'); if (gp) { s.group = gp.dataset.grp; paint(); A($('[data-rn-ready]'), [{ opacity: 0 }, { opacity: 1 }], { duration: 180 }); return; }
      const rk = t.closest('[data-rkey]'); if (rk) { s.key = rk.dataset.rkey; paint(); A($('[data-rn-pv]'), [{ opacity: 0, transform: 'translateY(4px)' }, { opacity: 1, transform: 'none' }], { duration: 200 }); $(`[data-rkey="${s.key}"]`)?.focus(); return; }
      const idea = t.closest('[data-idea]'); if (idea) { $('[data-rn-ia]').value = IDEAS[Number(idea.dataset.idea)]; $('[data-rn-ia]').focus(); }
    });
    rnDlg.addEventListener('dblclick', (e) => { const rk = e.target.closest('[data-rkey]'); if (rk) fwd(`/marketing/reguas/nova?de=${encodeURIComponent(rk.dataset.rkey)}`); });
    $('[data-rn-form]').addEventListener('submit', async (e) => {
      e.preventDefault();
      const err = $('[data-rn-err]'); err.hidden = true;
      const fail = (m) => { err.textContent = m; err.hidden = false; };
      if (s.start === 'ready') { if (!s.key) { fail('Escolha uma régua pronta.'); return; } fwd(`/marketing/reguas/nova?de=${encodeURIComponent(s.key)}`); return; }
      if (s.start === 'zero') { const n = $('[data-rn-name]').value.trim(); if (n.length < 3) { fail('Dê um nome para a régua (pelo menos 3 letras).'); $('[data-rn-name]').focus(); return; } fwd(`/marketing/reguas/nova?nome=${encodeURIComponent(n)}`); return; }
      const req = $('[data-rn-ia]').value.trim();
      if (req.length < 15) { fail('Conte em uma ou duas frases para quem é a régua e o que ela deve fazer.'); return; }
      const btn = $('[data-rn-go]'); btn.disabled = true; btn.textContent = 'A IA está montando…';
      try { const r = await MK.post('/marketing/reguas/pedir-ia', { request: req }); fwd(`/marketing/reguas/${r.key}/editar`); }
      catch (ex) { fail(ex.message); btn.disabled = false; btn.textContent = 'Montar com a IA →'; }
    });
    if (new URLSearchParams(window.location.search).get('nova') === '1') open();
  }
})();
