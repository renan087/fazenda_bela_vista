/* SiSFarm Pecuária (etapa 4): Rodízio de pastos (para mover, pastos, calendário, mover lote, medir o capim, tempos do pasto)
 * e Suplementação no cocho (para abastecer, por lote, abastecimentos, plano e abastecer). Usa window.PK (pecuaria.js).
 * Mover lote e abastecer mostram a prévia antes de gravar. */
(function () {
  'use strict';
  const P = window.PK;
  const page = document.querySelector('[data-pk-page]');
  if (!P || !page) return;
  const KIND = page.dataset.pkPage;
  const { S, esc, $, $$, api, toast, reloadWith, drawer, closeDrawer, livePreview } = P;
  const ICON = {
    chev: '<path d="m9 6 6 6-6 6"/>', check: '<path d="m5 12 5 5 9-10"/>', alert: '<path d="M12 4 2.5 20h19z"/><path d="M12 10v4M12 17h.01"/>',
    clock: '<circle cx="12" cy="12" r="8.5"/><path d="M12 7.5V12l3 2"/>', arrow: '<path d="M5 12h14M13 6l6 6-6 6"/>',
    ruler: '<path d="M3 17 17 3l4 4L7 21z"/><path d="m7 13 2 2M10 10l2 2M13 7l2 2"/>', lock: '<rect x="5" y="11" width="14" height="10" rx="2"/><path d="M8 11V8a4 4 0 0 1 8 0v3"/>',
    swap: '<path d="M7 7h13l-3-3M17 17H4l3 3"/>', grass: '<path d="M3 20h18"/><path d="M6 20c0-4 1-7 3-9M10 20c0-5 1.5-9 4-12M15 20c0-3 1-6 3-8"/>',
    calendar: '<rect x="3.5" y="5" width="17" height="15" rx="2.5"/><path d="M3.5 10h17M8 3v4M16 3v4"/>', cow: '<path d="M7 7h10l-.8 6.5M7 7l.8 6.5"/><rect x="7" y="13" width="10" height="7" rx="3.5"/>',
    map: '<path d="m3 6 6-2 6 2 6-2v14l-6 2-6-2-6 2z"/><path d="M9 4v14M15 6v14"/>', pen: '<path d="M4 20h4L19 9l-4-4L4 16z"/>',
    bucket: '<path d="M4 7h16l-2 13H6z"/><path d="M4 7c0-2 3.6-3 8-3s8 1 8 3"/>', box: '<path d="M3 7.5 12 3l9 4.5v9L12 21l-9-4.5v-9z"/><path d="M3 7.5 12 12l9-4.5M12 12v9"/>',
    trend: '<path d="m3 17 6-6 4 4 8-8"/><path d="M15 7h6v6"/>', coin: '<circle cx="12" cy="12" r="9"/><path d="M15 9.2c-.6-1-1.7-1.6-3-1.6-1.8 0-3 .9-3 2.2 0 3 6 1.6 6 4.6 0 1.3-1.3 2.2-3 2.2-1.4 0-2.6-.6-3.2-1.7M12 6v1.6M12 16.6V18"/>',
    leaf: '<path d="M5 19c0-8 6-14 15-14 0 9-6 15-14 15"/><path d="M5 19 13 11"/>', drop: '<path d="M12 3s6 6.4 6 11a6 6 0 0 1-12 0c0-4.6 6-11 6-11z"/>',
    cart: '<circle cx="9" cy="20" r="1.5"/><circle cx="17" cy="20" r="1.5"/><path d="M3 4h2l2.4 11h11l2-8H6.2"/>', info: '<circle cx="12" cy="12" r="9"/><path d="M12 11v5M12 8h.01"/>',
    list: '<path d="M8 6h13M8 12h13M8 18h13M3 6h.01M3 12h.01M3 18h.01"/>', x: '<path d="M6 6l12 12M18 6 6 18"/>', move: '<path d="M5 12h14M13 6l6 6-6 6"/>',
  };
  const ic = (n, s = 16) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${ICON[n] || ''}</svg>`;
  const ARW = ic('arrow', 14);
  const dr = (o) => { const d = drawer(o); const m = $('.pk-mico', d); if (m && ICON[o.icon]) m.innerHTML = ic(o.icon, 22); return d; };
  const narrow = () => window.matchMedia('(max-width: 1023px)').matches;
  const reduce = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const fade = (box) => { box.classList.remove('pk-fade'); void box.offsetWidth; box.classList.add('pk-fade'); };
  const toPanel = () => { if (narrow()) $('[data-pk-panel]').scrollIntoView({ behavior: reduce ? 'auto' : 'smooth', block: 'start' }); };
  const today = S.today;
  const tabs = (onChange) => $$('[data-pk-tab]').forEach((b) => b.addEventListener('click', () => {
    $$('[data-pk-tab]').forEach((x) => { const on = x === b; x.classList.toggle('is-on', on); x.setAttribute('aria-selected', String(on)); });
    $$('[data-pk-pane]').forEach((x) => { x.hidden = x.dataset.pkPane !== b.dataset.pkTab; });
    onChange(b.dataset.pkTab);
  }));
  const queue = (t, i, sel) => `<button type="button" class="pkc-q${sel ? ' is-sel' : ''}" data-q="${i}">
    <span class="pkc-av">${esc(t.av)}</span><span class="pkc-qt"><b>${esc(t.title)}</b><span>${esc(t.sub)}</span>
    <span class="pkc-why">${t.why.map((w) => `<span class="${esc(w.tone)}">${ic(w.icon, 12)}${esc(w.text)}</span>`).join('')}</span></span>
    <span class="pkc-when"><b class="${t.tone ? 'is-' + esc(t.tone) : ''}">${esc(t.when)}</b>${esc(t.when_sub || '')}</span><span class="pkc-go">${ic('chev', 15)}</span></button>`;
  const impact = (lines) => `<div class="pk-mst">${ic('list', 15)}O que muda</div><div class="pkg-imp">${lines.map((l) => `<div class="pkg-ir"><span class="pkc-ico t-${esc(l.tone || 'mute')}">${ic(l.icon, 16)}</span>
    <div><b>${esc(l.label)}</b><small>${esc(l.sub || '')}</small></div><div class="pkg-ba">${l.before !== undefined ? `<s>${esc(l.before)}</s>${ARW}` : ''}<strong>${esc(l.value)}</strong>${l.unit ? `<u>${esc(l.unit)}</u>` : ''}</div></div>`).join('')}</div>`;
  const field = (label, html, help) => `<div class="pk-field"><span class="pk-lab">${label}</span>${html}${help ? `<span class="pk-help">${help}</span>` : ''}</div>`;
  const choice = (name, items, on) => `<div class="pkg-chs" role="group">${items.map((it) => `<button type="button" class="pkr-model${it.key === on ? ' is-on' : ''}" data-${name}="${esc(it.key)}" aria-pressed="${it.key === on}"><b>${esc(it.label)}</b>${it.sub ? `<small>${esc(it.sub)}</small>` : ''}</button>`).join('')}</div>`;
  const pickOne = (d, name, cb) => d.addEventListener('click', (e) => {
    const b = e.target.closest(`[data-${name}]`);
    if (!b) return;
    $$(`[data-${name}]`, d).forEach((x) => { const on = x === b; x.classList.toggle('is-on', on); x.setAttribute('aria-pressed', String(on)); });
    cb(b.dataset[name.replace(/-([a-z])/g, (m, c) => c.toUpperCase())]);
    d.dispatchEvent(new Event('pk-refresh'));
  });

  // ============================================================ RODÍZIO
  function initRotation() {
    let tab = 'mover';
    let selQ = S.todo.length ? 0 : -1;
    let selP = 0;
    const byId = {};
    S.pastures.forEach((p) => { byId[p.id] = p; });

    function drawTodo() {
      $('[data-pk-todo]').innerHTML = S.todo.map((t, i) => queue(t, i, i === selQ)).join('');
      $('[data-pk-todoempty]').hidden = S.todo.length > 0;
    }
    function drawPastures() {
      $('[data-pk-prows]').innerHTML = S.pastures.map((p, i) => `<tr data-p="${i}" tabindex="0" class="${i === selP ? 'is-sel' : ''}">
        <td><b>${esc(p.name)}</b><small>${esc(p.grass)} · ${esc(p.area_text)}</small></td>
        <td><span class="pkg-st"><i style="background:${esc(p.color)}"></i>${esc(p.label)}</span><small>${esc(p.sub)}</small>
          <span class="pkg-bar"><i style="width:${p.pct}%;background:${esc(p.color)}"></i>${p.mark ? `<u style="left:${p.mark}%"></u>` : ''}</span></td>
        <td class="pk-hide-sm">${esc(p.lot)}</td><td class="n"><b class="${p.rate_tone ? 'pks-' + esc(p.rate_tone) : ''}">${esc(p.rate_text)}</b><small>${esc(p.cap_text)}</small></td>
        <td class="n pk-hide-sm">${esc(p.height)}<small>${esc(p.height_day)}</small></td></tr>`).join('');
      $('[data-pk-pempty]').hidden = S.pastures.length > 0;
    }
    function drawCal() {
      const c = S.calendar;
      $('[data-pk-cal]').innerHTML = `<div class="pkg-gh"><span>Pasto</span><div class="days">${c.labels.map((l) => `<span>${esc(l)}</span>`).join('')}</div></div>`
        + c.rows.map((r) => `<div class="pkg-gr"><div><b>${esc(r.name)}</b><small>${esc(r.sub)}</small></div><div class="pkg-tl">${r.segs.map((s) => `<i class="${esc(s.k)}" style="left:${s.l}%;width:${s.w}%" title="${esc(s.t)}">${esc(s.w > 9 ? s.t : '')}</i>`).join('')}<span class="now" style="left:${c.now}%"></span></div></div>`).join('');
    }
    function pastureHTML(p) {
      const pan = p.pan;
      const cycle = pan.cycle.length ? `<div class="pkc-ps"><h3>Ciclo do pasto</h3><div class="pkg-cy">${pan.cycle.map((c) => `<div class="pkg-cr"><span>${esc(c.label)}</span><span class="pkg-bar"><i style="width:${c.pct}%;background:${esc(c.color)}"></i>${c.mark ? `<u style="left:${c.mark}%"></u>` : ''}</span><em class="${c.tone ? 'is-' + esc(c.tone) : ''}">${esc(c.text)}</em></div>`).join('')}</div></div>` : '';
      const heights = pan.heights.length ? `<div class="pkc-ps"><h3>Altura do capim</h3><div class="pkg-h">${pan.heights.map((h) => `<div class="${h.bad ? 'is-bad' : ''}"><small>${esc(h.label)}</small><b>${esc(h.value)}<u>cm</u></b></div>`).join('')}</div></div>` : '';
      const mini = pan.mini.length ? `<div class="pkc-ps"><h3>Lotação</h3><div class="pkc-mini">${pan.mini.map((m) => `<div><small>${esc(m.label)}</small><b>${esc(m.value)}</b></div>`).join('')}</div></div>` : '';
      const sug = pan.sug ? `<div class="pkc-ps"><h3>Para onde ir</h3><div class="pkg-sug"><span class="pkc-ico t-ok">${ic('arrow', 18)}</span><div><b>${esc(pan.sug.name)}</b><span>${esc(pan.sug.sub)}</span>
        <div class="pkg-chips">${pan.sug.chips.map((c) => `<span>${esc(c)}</span>`).join('')}</div></div></div></div>` : '';
      const due = pan.due ? `<div class="pkc-ps"><div class="pkc-due"><span class="pkc-ico t-${esc(pan.due.tone)}">${ic(pan.due.icon, 16)}</span><div><b>${esc(pan.due.title)}</b><span>${esc(pan.due.sub)}</span></div></div></div>` : '';
      const fits = pan.fits && pan.fits.length ? `<div class="pkc-ps"><h3>Quem cabe aqui</h3><div class="pks-lots">${pan.fits.map((f) => `<div class="pks-lot"><span>${esc(f.name)}</span><span class="pks-hb"><i style="width:${f.pct}%${f.over ? ';background:#D18A00' : ''}"></i></span><em>${esc(f.text)}</em></div>`).join('')}</div><p class="pk-muted" style="margin:8px 0 0;font-size:12.5px">${esc(pan.cap_note || '')}</p></div>` : '';
      const hist = pan.history.length ? `<div class="pkc-ps"><h3>Últimos ciclos</h3>${pan.history.map((h) => `<div class="pks-ln"><small>${esc(h.when)}</small><div>${esc(h.lot)}<span>${esc(h.sub)}</span></div><em class="${h.tone ? 'pks-' + esc(h.tone) : ''}">${h.tone ? 'baixo' : ''}</em></div>`).join('')}</div>` : '';
      const main = pan.sug ? `<button type="button" class="sf-btn sf-btn-primary" data-go-move="${pan.sug.lot_id}" data-go-to="${pan.sug.id}">${ic('move')}Mover para o ${esc(pan.sug.name)}</button>`
        : (p.key === 'pronto' || p.key === 'descanso' ? `<button type="button" class="sf-btn sf-btn-primary" data-go-move="" data-go-to="${p.id}">${ic('move')}Trazer um lote para cá</button>` : '');
      return `<div class="pkc-ph2"><small>Pasto</small><h2>${esc(p.name)} · ${esc(p.grass)}</h2><p>${esc(pan.head)}</p></div>${due}${cycle}${heights}${mini}${sug}${fits}${hist}
        <div class="pkc-pf2">${main}<button type="button" class="sf-btn sf-btn-secondary" data-pk-measure="${p.id}">${ic('ruler', 15)}Medir o capim</button><button type="button" class="sf-btn sf-btn-secondary" data-pk-times="${p.id}">${ic('pen', 15)}Tempos do pasto</button></div>`;
    }
    function planHTML() {
      const pl = S.plan;
      return `<div class="pkc-ph2"><small>Plano dos próximos 30 dias</small><h2>${pl.length} ${pl.length === 1 ? 'troca de pasto' : 'trocas de pasto'}</h2><p>Sugerido pelo tempo de cada capim · cada troca é confirmada na hora</p></div>
        <div class="pkc-ps">${pl.length ? pl.map((x) => `<div class="pks-ln"><small>${esc(x.day)}</small><div><b>${esc(x.title)}</b><span>${esc(x.sub)}</span></div><em></em></div>`).join('') : '<p class="pk-muted" style="margin:0">Nenhuma troca prevista: os lotes ainda têm tempo nos pastos.</p>'}</div>
        <div class="pkc-ps"><div class="pks-note"><span class="pkc-ico t-info">${ic('info', 14)}</span><span>Cada troca aparece em Para mover no dia certo. Mudou o plano? É só mover outro lote: o calendário se refaz.</span></div></div>
        ${pl.find((x) => x.today && x.to_id) ? `<div class="pkc-pf2"><button type="button" class="sf-btn sf-btn-primary" data-go-move="${pl.find((x) => x.today && x.to_id).lot_id}" data-go-to="${pl.find((x) => x.today && x.to_id).to_id}">${ic('move')}Fazer a troca de hoje</button></div>` : ''}`;
    }
    function drawPanel() {
      const box = $('[data-pk-panel]');
      let html = '';
      if (tab === 'mover' && S.todo[selQ]) html = pastureHTML(byId[S.todo[selQ].pasture_id]);
      if (tab === 'pastos' && S.pastures[selP]) html = pastureHTML(S.pastures[selP]);
      if (tab === 'cal') html = planHTML();
      box.innerHTML = html || `<div class="pkc-panempty"><span class="pkc-ico t-mute">${ic('grass', 18)}</span><b>Escolha um pasto</b><p>O painel mostra o ciclo, a altura do capim e para onde levar o lote.</p></div>`;
      fade(box);
    }
    $('[data-pk-todo]').addEventListener('click', (e) => { const b = e.target.closest('[data-q]'); if (!b) return; selQ = Number(b.dataset.q); drawTodo(); drawPanel(); toPanel(); });
    $('[data-pk-prows]').addEventListener('click', (e) => { const tr = e.target.closest('[data-p]'); if (!tr) return; selP = Number(tr.dataset.p); drawPastures(); drawPanel(); toPanel(); });
    $('[data-pk-prows]').addEventListener('keydown', (e) => { if (e.key === 'Enter') e.target.click(); });
    tabs((t) => { tab = t; drawPanel(); });

    page.addEventListener('click', (e) => {
      const mv = e.target.closest('[data-go-move]');
      if (mv) { openMove(Number(mv.dataset.goMove) || null, Number(mv.dataset.goTo) || null); return; }
      if (e.target.closest('[data-pk-move]')) { openMove(null, null); return; }
      const me = e.target.closest('[data-pk-measure]');
      if (me) { openMeasure(Number(me.dataset.pkMeasure) || null); return; }
      const tm = e.target.closest('[data-pk-times]');
      if (tm) openTimes(byId[Number(tm.dataset.pkTimes)]);
    });

    function openMove(lotId, toId) {
      if (!S.lots.length) { toast('Nenhum lote com animais para mover.'); return; }
      let lot = S.lots.find((l) => l.id === lotId) || S.lots.find((l) => (S.todo.find((t) => t.kind === 'sair') || {}).lot_id === l.id) || S.lots[0];
      let to = toId;
      const dests = () => `<div class="pkg-dest">${lot.dest.length ? lot.dest.map((x) => `<button type="button" class="pkg-d${x.id === to ? ' is-on' : ''}${x.off ? ' is-off' : ''}" data-dest="${x.id}" ${x.off ? 'disabled' : ''} aria-pressed="${x.id === to}">
        <span class="rd"></span><span><b>${esc(x.name)}</b><small>${esc(x.sub)}</small><span class="tags">${x.tags.map((t) => `<span class="${esc(t.tone)}">${esc(t.text)}</span>`).join('')}</span></span>
        <em>${x.off ? ic('lock', 16) : `<b>${esc(x.rate_text)}</b>${esc(x.cap_text)}`}</em></button>`).join('') : '<p class="pk-muted">Nenhum outro pasto livre. Cadastre ou libere um pasto em Pastos e piquetes.</p>'}</div>`;
      if (!to || !lot.dest.find((x) => x.id === to)) to = (lot.dest.find((x) => x.best) || {}).id || null;
      const lotsHTML = () => `<div class="pkg-lots">${S.lots.map((l) => `<button type="button" class="pkg-lot${l.id === lot.id ? ' is-on' : ''}" data-mlot="${l.id}" aria-pressed="${l.id === lot.id}"><b>${esc(l.name)}</b><span>${esc(l.sub)}</span><strong>${l.heads}<u>${l.heads === 1 ? 'cabeça' : 'cabeças'}</u></strong></button>`).join('')}</div>`;
      const body = `<div class="pk-msplit"><div class="pk-mform">
        <section class="pk-msec"><div class="pk-mst">${ic('cow', 15)}Qual lote</div><div data-lots>${lotsHTML()}</div></section>
        <section class="pk-msec"><div class="pk-mst">${ic('grass', 15)}Para onde</div><p class="pk-help" style="margin:-4px 0 8px">Em ordem: pronto, cabe o lote e tem água</p><div data-dests>${dests()}</div></section>
        <section class="pk-msec"><div class="pk-mst">${ic('calendar', 15)}Quando e como saiu o capim</div><div class="pk-g2">
          ${field('Data', `<input class="pk-in" type="date" name="date" value="${esc(today)}" max="${esc(today)}">`)}
          ${field('Altura do capim na saída', `<span class="pks-pct"><input class="pk-in" inputmode="decimal" name="height_cm" placeholder="opcional"><i>cm</i></span>`, 'régua ou bota · ajuda a acertar o próximo ciclo')}</div></section>
        <p class="pk-err" data-pk-err role="alert"></p></div>
        <aside class="pk-mimp" aria-live="polite"><div data-pk-impact></div><div class="pk-mtip"><b>A troca vai para a ficha de cada animal</b><span>O pasto que fica vazio entra em descanso pelo tempo do capim.</span></div></aside></div>`;
      const d = dr({ title: 'Mover lote', sub: 'Os pastos prontos e o que muda em cada um', icon: 'move', size: 'xl', bodyClass: 'pk-db-flush', left: '<span data-pk-sum></span>', body,
        foot: `<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-ok disabled>${ic('check', 16)} Mover</button>` });
      const sum = () => {
        const dd = lot.dest.find((x) => x.id === to);
        $('[data-pk-sum]', d).textContent = `${lot.heads} ${lot.heads === 1 ? 'cabeça' : 'cabeças'}${dd ? ` → ${dd.name}` : ''}`;
        $('[data-pk-ok]', d).innerHTML = `${ic('check', 16)} Mover ${lot.heads} ${lot.heads === 1 ? 'cabeça' : 'cabeças'}`;
      };
      d.addEventListener('click', (e) => {
        const l = e.target.closest('[data-mlot]');
        if (l) { lot = S.lots.find((x) => x.id === Number(l.dataset.mlot)); to = (lot.dest.find((x) => x.best) || {}).id || null; $('[data-lots]', d).innerHTML = lotsHTML(); $('[data-dests]', d).innerHTML = dests(); sum(); d.dispatchEvent(new Event('pk-refresh')); return; }
        const b = e.target.closest('[data-dest]');
        if (b && !b.disabled) { to = Number(b.dataset.dest); $('[data-dests]', d).innerHTML = dests(); sum(); d.dispatchEvent(new Event('pk-refresh')); }
      });
      sum();
      livePreview(d, '/pecuaria/rodizio/mover', () => {
        if (!to) throw new Error('Escolha o pasto de destino.');
        return { lot_id: lot.id, to_pasture_id: to, date: $('[name=date]', d).value, height_cm: $('[name=height_cm]', d).value };
      }, (res) => { closeDrawer(); reloadWith(res.message); }, (res) => impact(res.impact || []) + (res.warnings || []).map((w) => `<div class="pk-note t-warn">${ic('alert')}<span>${esc(w)}</span></div>`).join(''));
      d.dispatchEvent(new Event('pk-refresh'));
    }

    function openMeasure(pid) {
      const opts = S.pasture_choices.map((p) => `<option value="${p.id}"${p.id === pid ? ' selected' : ''}>${esc(p.name)}</option>`).join('');
      const d = dr({ title: 'Medir o capim', sub: 'Altura média em alguns pontos do pasto', icon: 'ruler', size: 's',
        body: `${field('Pasto', `<select class="pk-in" name="pasture_id">${opts}</select>`)}
          <div class="pk-g2">${field('Altura', `<span class="pks-pct"><input class="pk-in" inputmode="decimal" name="height_cm" placeholder="0"><i>cm</i></span>`, 'do chão até a curva da folha')}
          ${field('Data', `<input class="pk-in" type="date" name="date" value="${esc(today)}" max="${esc(today)}">`)}</div><p class="pk-err" data-pk-err role="alert"></p>`,
        foot: `<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-save>${ic('check', 16)} Salvar medida</button>` });
      $('[data-save]', d).addEventListener('click', async () => {
        try { const res = await api('/pecuaria/rodizio/medir', { pasture_id: $('[name=pasture_id]', d).value, height_cm: $('[name=height_cm]', d).value, date: $('[name=date]', d).value }); closeDrawer(); reloadWith(res.message); }
        catch (err) { $('[data-pk-err]', d).textContent = err.message; }
      });
    }

    function openTimes(p) {
      if (!p) return;
      const d = dr({ title: `Tempos do ${p.name}`, sub: `${p.grass_name}: ${p.occ} dias com gado e ${p.rest} de descanso`, icon: 'pen', size: 's',
        body: `<div class="pk-g2">${field('Dias com gado', `<input class="pk-in" inputmode="numeric" name="occupation_days" value="${p.custom ? p.occ : ''}" placeholder="${p.occ} (do capim)">`)}
          ${field('Dias de descanso', `<input class="pk-in" inputmode="numeric" name="rest_days" value="${p.custom ? p.rest : ''}" placeholder="${p.rest} (do capim)">`)}</div>
          <label class="pkg-check"><span class="dt-chk"><input type="checkbox" class="dt-check" name="continuous" ${p.continuous ? 'checked' : ''}><span></span></span><span><b>Pastejo contínuo</b><small>o gado fica direto (ex.: maternidade); sai do rodízio</small></span></label>
          ${field('Vedado para a seca até', `<input class="pk-in" type="date" name="deferred_until" value="${esc(p.deferred)}" min="${esc(today)}">`, 'vazio: não está vedado · vedado não aparece como destino')}
          <p class="pk-err" data-pk-err role="alert"></p>`,
        foot: `<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-save>${ic('check', 16)} Salvar</button>` });
      $('[data-save]', d).addEventListener('click', async () => {
        try {
          const res = await api('/pecuaria/rodizio/tempos', { pasture_id: p.id, occupation_days: $('[name=occupation_days]', d).value, rest_days: $('[name=rest_days]', d).value,
            continuous: $('[name=continuous]', d).checked, deferred_until: $('[name=deferred_until]', d).value });
          closeDrawer(); reloadWith(res.message);
        } catch (err) { $('[data-pk-err]', d).textContent = err.message; }
      });
    }

    drawTodo(); drawPastures(); drawCal(); drawPanel();
    const q = new URLSearchParams(window.location.search);
    if (q.get('aba')) { const b = $(`[data-pk-tab="${q.get('aba')}"]`); if (b) b.click(); }
    if (q.get('mover') === '1') openMove(Number(q.get('lote')) || null, null);
  }

  // ============================================================ COCHO
  function initFeeding() {
    let tab = 'todo';
    let selQ = S.todo.length ? 0 : -1;
    let selL = 0;
    const lotById = {};
    S.lots.forEach((l) => { lotById[l.id] = l; });

    function drawTodo() {
      $('[data-pk-todo]').innerHTML = S.todo.map((t, i) => queue(t, i, i === selQ)).join('');
      $('[data-pk-todoempty]').hidden = S.todo.length > 0;
    }
    function drawLots() {
      $('[data-pk-lrows]').innerHTML = S.lots.map((l, i) => `<tr data-l="${i}" tabindex="0" class="${i === selL ? 'is-sel' : ''}"><td><b>${esc(l.name)}</b><small>${esc(l.sub)}</small></td>
        <td class="pk-hide-sm">${esc(l.product)}</td><td class="n">${esc(l.plan)}${l.plan_sub ? `<small>${esc(l.plan_sub)}</small>` : ''}</td>
        <td class="n"><b class="${l.tone ? 'pks-' + esc(l.tone) : ''}">${esc(l.now_text)}</b><small>${esc(l.now_sub)}</small></td><td class="n pk-hide-sm">${esc(l.cost_day)}</td></tr>`).join('')
        || '<tr><td colspan="5" class="pk-muted">Nenhum lote com animais.</td></tr>';
    }
    function drawHist() {
      $('[data-pk-hist]').innerHTML = S.history.map((h) => `<div class="pks-ln pkg-hl"><small>${esc(h.day)}</small><div><b>${esc(h.lot)}</b> · ${esc(h.product)}<span>${esc(h.qty)} · ${esc(h.kg)} · ${h.heads} cab${h.left ? ' · ' + esc(h.left) : ''}</span></div>
        <em>${esc(h.cost)}<button type="button" class="pkr-stbtn" data-undo="${h.id}">desfazer</button></em></div>`).join('');
      $('[data-pk-hempty]').hidden = S.history.length > 0;
    }
    function lotHTML(l) {
      const max = Math.max(...l.bars.map((b) => b.kg), l.goal || 0, 0.001) * 1.15;
      const bars = l.bars.length ? `<div class="pkg-cons">${l.goal ? `<span class="goal" style="bottom:${Math.round((l.goal / max) * 130 + 24)}px"><span>meta ${esc(l.goal_text)}</span></span>` : ''}${l.bars.map((b) => `<div><i class="${l.goal && b.kg > l.goal * 1.15 ? 'hi' : l.goal && b.kg < l.goal * 0.7 ? 'lo' : ''}" style="height:${Math.max(4, Math.round((b.kg / max) * 130))}px" title="${esc(b.text)}"></i><small>${esc(b.day)}</small></div>`).join('')}</div>`
        : '<p class="pk-muted" style="margin:0">Abasteça pelo menos duas vezes para ver o consumo por cabeça.</p>';
      return `<div class="pkc-ph2"><small>Lote</small><h2>${esc(l.name)} · ${esc(l.product)}</h2><p>${esc(l.sub)} · ${esc(l.avg)}</p></div>
        <div class="pkc-ps"><h3>Plano</h3>${l.plan_id ? `<div class="pkc-due"><span class="pkc-ico t-green">${ic('leaf', 16)}</span><div><b>${esc(l.product)} · ${esc(l.plan)}</b><span>${l.plan_sub ? esc(l.plan_sub) + ' por cabeça · ' : ''}desde ${esc(l.plan_since)}</span></div></div>`
          : '<p class="pk-muted" style="margin:0">Sem plano: diga o produto e quanto cada animal come para o SiSFarm avisar quando abastecer.</p>'}</div>
        <div class="pkc-ps"><h3>Consumo por cabeça por dia</h3>${bars}</div>
        <div class="pkc-ps"><div class="pkc-mini"><div><small>Custo por cab/dia</small><b>${esc(l.cost_day)}</b></div><div><small>No estoque</small><b>${esc(l.stock)}</b></div><div><small>Próximo</small><b>${esc(l.due_text)}</b></div></div></div>
        <div class="pkc-ps"><div class="pks-note"><span class="pkc-ico t-info">${ic('coin', 14)}</span><span>Cada abastecimento dá baixa no estoque e entra sozinho em <b>Custos do gado › Nutrição</b> do lote, sem rateio.</span></div></div>
        <div class="pkc-pf2"><button type="button" class="sf-btn sf-btn-primary" data-go-feed="${l.id}">${ic('bucket')}Abastecer o cocho</button><button type="button" class="sf-btn sf-btn-secondary" data-go-plan="${l.id}">${ic('pen', 15)}${l.plan_id ? 'Mudar o plano' : 'Fazer o plano'}</button></div>`;
    }
    function drawPanel() {
      const box = $('[data-pk-panel]');
      let l = null;
      if (tab === 'todo' && S.todo[selQ]) l = lotById[S.todo[selQ].lot_id];
      if (tab === 'lotes') l = S.lots[selL];
      if (tab === 'hist') l = S.lots[selL];
      if (tab === 'todo' && S.todo[selQ] && !l) {
        const t = S.todo[selQ];
        box.innerHTML = `<div class="pkc-ph2"><small>Estoque</small><h2>${esc(t.title)}</h2><p>${esc(t.sub)}</p></div><div class="pkc-ps"><div class="pks-note"><span class="pkc-ico t-warn">${ic('cart', 14)}</span><span>Lance a compra em Insumos: o saldo entra no estoque e o cocho continua a dar baixa.</span></div></div>
          <div class="pkc-pf2"><a class="sf-btn sf-btn-primary" href="/insumos/comprados/nova">${ic('cart')}Lançar a compra</a></div>`;
      } else {
        box.innerHTML = l ? lotHTML(l) : `<div class="pkc-panempty"><span class="pkc-ico t-mute">${ic('bucket', 18)}</span><b>Escolha um lote</b><p>O painel mostra o plano, o consumo por cabeça e o estoque.</p></div>`;
      }
      fade(box);
    }
    $('[data-pk-todo]').addEventListener('click', (e) => { const b = e.target.closest('[data-q]'); if (!b) return; selQ = Number(b.dataset.q); drawTodo(); drawPanel(); toPanel(); });
    $('[data-pk-lrows]').addEventListener('click', (e) => { const tr = e.target.closest('[data-l]'); if (!tr) return; selL = Number(tr.dataset.l); drawLots(); drawPanel(); toPanel(); });
    $('[data-pk-lrows]').addEventListener('keydown', (e) => { if (e.key === 'Enter') e.target.click(); });
    tabs((t) => { tab = t; drawPanel(); });

    page.addEventListener('click', async (e) => {
      const f = e.target.closest('[data-go-feed]');
      if (f) { openFeed(Number(f.dataset.goFeed)); return; }
      if (e.target.closest('[data-pk-feed]')) { openFeed(((S.todo.find((t) => t.lot_id) || {}).lot_id) || null); return; }
      const p = e.target.closest('[data-go-plan]');
      if (p) { openPlan(Number(p.dataset.goPlan)); return; }
      if (e.target.closest('[data-pk-plan]')) { openPlan(null); return; }
      const u = e.target.closest('[data-undo]');
      if (u) {
        const ok = window.sfConfirm ? await window.sfConfirm({ title: 'Desfazer o abastecimento?', text: 'O produto volta ao estoque e o custo sai da Nutrição do lote.', ok: 'Desfazer' }) : window.confirm('Desfazer o abastecimento?');
        if (!ok) return;
        try { const res = await api('/pecuaria/cocho/desfazer', { id: Number(u.dataset.undo) }); reloadWith(res.message); } catch (err) { toast(err.message); }
      }
    });

    const prodOpts = (sel) => (S.products || []).map((p) => `<option value="${p.input_id}"${p.input_id === sel ? ' selected' : ''}>${esc(p.name)} · tem ${esc(p.available_text)}</option>`).join('');

    function openFeed(lotId) {
      const lots = S.lots.filter((l) => l.heads);
      if (!lots.length) { toast('Nenhum lote com animais.'); return; }
      if (!(S.products || []).length) { toast('Nenhum sal, proteinado ou ração no estoque. Lance a compra em Insumos.'); return; }
      let lot = lots.find((l) => l.id === lotId) || lots[0];
      let left = 'vazio';
      const lotsHTML = () => `<div class="pkg-lots">${lots.map((l) => `<button type="button" class="pkg-lot${l.id === lot.id ? ' is-on' : ''}" data-flot="${l.id}" aria-pressed="${l.id === lot.id}"><b>${esc(l.name)}</b><span>${esc(l.product)} · ${esc(l.due_text === 'Hoje' ? 'hoje' : l.due_text)}</span><strong>${l.heads}<u>${l.heads === 1 ? 'cabeça' : 'cabeças'}</u></strong></button>`).join('')}</div>`;
      const unitOf = (id) => ((S.products || []).find((p) => p.input_id === Number(id)) || {}).unit || '';
      const needsPack = (id) => !((S.products || []).find((p) => p.input_id === Number(id)) || {}).kg;
      const body = `<div class="pk-msplit"><div class="pk-mform">
        <section class="pk-msec"><div class="pk-mst">${ic('cow', 15)}Qual lote</div><div data-lots>${lotsHTML()}</div></section>
        <section class="pk-msec"><div class="pk-mst">${ic('leaf', 15)}O que foi no cocho</div>
          ${field('Produto do estoque', `<select class="pk-in" name="input_id">${prodOpts(lot.input_id)}</select>`, 'já vem o produto do plano do lote')}
          <div class="pk-g2" style="margin-top:10px">${field('Quantidade', `<span class="pks-pct"><input class="pk-in" inputmode="decimal" data-mask="dec2" name="quantity" placeholder="0,00"><i data-unit>${esc(unitOf(lot.input_id || (S.products[0] || {}).input_id))}</i></span>`)}
          ${field('Data', `<input class="pk-in" type="date" name="date" value="${esc(today)}" max="${esc(today)}">`)}</div>
          <div data-pack ${needsPack(lot.input_id || (S.products[0] || {}).input_id) ? '' : 'hidden'} style="margin-top:10px">${field('Peso de cada saco (kg)', `<input class="pk-in" inputmode="decimal" name="pack_kg" value="${lot.pack_kg || ''}" placeholder="ex.: 25">`, 'o estoque é em sacos: precisa do peso para contar o consumo')}</div></section>
        <section class="pk-msec"><div class="pk-mst">${ic('bucket', 15)}Como estava o cocho</div>${choice('left', S.leftovers.map((x) => ({ key: x.key, label: x.label })), left)}</section>
        <p class="pk-err" data-pk-err role="alert"></p></div>
        <aside class="pk-mimp" aria-live="polite"><div data-pk-impact></div><div class="pk-mtip"><b>Vai direto para o custo do lote</b><span>Custos do gado › Nutrição, sem rateio. Dá para desfazer em Abastecimentos.</span></div></aside></div>`;
      const d = dr({ title: 'Abastecer cocho', sub: 'Dá baixa no estoque e conta o consumo do lote', icon: 'bucket', size: 'xl', bodyClass: 'pk-db-flush', left: '<span data-pk-sum></span>', body,
        foot: `<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-ok disabled>${ic('check', 16)} Registrar abastecimento</button>` });
      const syncUnit = () => { const id = $('[name=input_id]', d).value; $('[data-unit]', d).textContent = unitOf(id); $('[data-pack]', d).hidden = !needsPack(id); };
      d.addEventListener('change', (e) => { if (e.target.name === 'input_id') syncUnit(); });
      d.addEventListener('click', (e) => {
        const b = e.target.closest('[data-flot]');
        if (!b) return;
        lot = lots.find((l) => l.id === Number(b.dataset.flot));
        $('[data-lots]', d).innerHTML = lotsHTML();
        if (lot.input_id) $('[name=input_id]', d).value = String(lot.input_id);
        if (lot.pack_kg) $('[name=pack_kg]', d).value = lot.pack_kg;
        syncUnit();
        d.dispatchEvent(new Event('pk-refresh'));
      });
      pickOne(d, 'left', (v) => { left = v; });
      livePreview(d, '/pecuaria/cocho/abastecer', () => {
        const q = $('[name=quantity]', d).value;
        if (!q) return null;
        return { lot_id: lot.id, input_id: $('[name=input_id]', d).value, quantity: q, date: $('[name=date]', d).value, pack_kg: $('[name=pack_kg]', d).value, leftover: left };
      }, (res) => { closeDrawer(); reloadWith(res.message); }, (res) => { $('[data-pk-sum]', d).textContent = `${res.kg} · ${res.cost}`; return impact(res.impact || []); });
    }

    function openPlan(lotId) {
      const lots = S.lots.filter((l) => l.heads);
      if (!lots.length) { toast('Nenhum lote com animais.'); return; }
      let lot = lots.find((l) => l.id === lotId) || lots[0];
      let mode = lot.mode || 'g_cab';
      const lotsHTML = () => `<div class="pkg-lots">${lots.map((l) => `<button type="button" class="pkg-lot${l.id === lot.id ? ' is-on' : ''}" data-plot="${l.id}" aria-pressed="${l.id === lot.id}"><b>${esc(l.name)}</b><span>${esc(l.plan_id ? l.product + ' · ' + l.plan : 'sem plano')}</span><strong>${l.heads}<u>${l.heads === 1 ? 'cabeça' : 'cabeças'}</u></strong></button>`).join('')}</div>`;
      const needsPack = (id) => !((S.products || []).find((p) => p.input_id === Number(id)) || {}).kg;
      const form = () => `${field('Produto do estoque', `<select class="pk-in" name="input_id"><option value="">Escolha</option>${prodOpts(lot.input_id)}</select>`)}
        <div style="margin-top:10px">${choice('mode', [{ key: 'g_cab', label: 'Gramas por dia', sub: 'sal mineral: 60 a 100 g' }, { key: 'g_kg', label: 'Gramas por kg de peso', sub: 'proteinado: 1 a 2 g por kg' }], mode)}</div>
        <div class="pk-g2" style="margin-top:10px">${field('Quanto cada animal come', `<span class="pks-pct"><input class="pk-in" inputmode="decimal" name="amount" ${mode === 'g_kg' ? 'data-mask="dec1"' : ''} value="${lot.amount ? (mode === 'g_kg' ? Number(lot.amount).toLocaleString('pt-BR', { minimumFractionDigits: 1 }) : lot.amount) : ''}" placeholder="0"><i data-mu>${mode === 'g_kg' ? 'g/kg' : 'g'}</i></span>`)}
        <div data-pack ${needsPack(lot.input_id) ? '' : 'hidden'}>${field('Peso de cada saco (kg)', `<input class="pk-in" inputmode="decimal" name="pack_kg" value="${lot.pack_kg || ''}" placeholder="ex.: 25">`)}</div></div>`;
      const d = dr({ title: 'Plano do cocho', sub: 'O que cada lote come e quanto', icon: 'list', size: 'm',
        body: `<section class="pk-msec"><div class="pk-mst">${ic('cow', 15)}Lote</div><div data-lots>${lotsHTML()}</div></section><section class="pk-msec"><div class="pk-mst">${ic('leaf', 15)}Suplemento</div><div data-form>${form()}</div></section><p class="pk-err" data-pk-err role="alert"></p>`,
        foot: `<button type="button" class="sf-btn sf-btn-secondary" data-remove>${ic('x', 15)}Sem plano</button><button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-save>${ic('check', 16)} Salvar plano</button>` });
      d.addEventListener('click', (e) => {
        const b = e.target.closest('[data-plot]');
        if (b) { lot = lots.find((l) => l.id === Number(b.dataset.plot)); mode = lot.mode || 'g_cab'; $('[data-lots]', d).innerHTML = lotsHTML(); $('[data-form]', d).innerHTML = form(); }
      });
      d.addEventListener('change', (e) => { if (e.target.name === 'input_id') $('[data-pack]', d).hidden = !needsPack(e.target.value); });
      pickOne(d, 'mode', (v) => { mode = v; $('[data-mu]', d).textContent = v === 'g_kg' ? 'g/kg' : 'g'; const a = $('[name=amount]', d); a.value = ''; if (v === 'g_kg') a.dataset.mask = 'dec1'; else delete a.dataset.mask; });
      const send = async (extra) => {
        try {
          const res = await api('/pecuaria/cocho/plano', { lot_id: lot.id, input_id: $('[name=input_id]', d).value, mode, amount: $('[name=amount]', d).value, pack_kg: $('[name=pack_kg]', d) ? $('[name=pack_kg]', d).value : '', ...extra });
          closeDrawer(); reloadWith(res.message);
        } catch (err) { $('[data-pk-err]', d).textContent = err.message; }
      };
      $('[data-save]', d).addEventListener('click', () => send({}));
      $('[data-remove]', d).addEventListener('click', () => send({ remove: true }));
    }

    drawTodo(); drawLots(); drawHist(); drawPanel();
    const q = new URLSearchParams(window.location.search);
    if (q.get('aba')) { const b = $(`[data-pk-tab="${q.get('aba')}"]`); if (b) b.click(); }
    if (q.get('abastecer') === '1') openFeed(Number(q.get('lote')) || null);
  }

  if (KIND === 'rodizio') initRotation();
  if (KIND === 'cocho') initFeeding();
})();
