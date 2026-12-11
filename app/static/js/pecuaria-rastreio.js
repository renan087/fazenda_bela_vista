/* SiSFarm Pecuária (etapa 7): Identificação e brincos (para identificar, animais, brincos, colocar brincos, faixas, ficha)
 * e Equipamentos (bastão em modo teclado, balança pela porta serial/USB do Chrome ou Edge, arquivo da balança).
 * window.PKScale liga a balança e também é usado no Manejo no curral. Tudo que grava mostra a prévia antes. */
(function () {
  'use strict';

  // ------------------------------------------------------------ balança (Web Serial): peso estável por N segundos
  const PKScale = {
    supported: () => 'serial' in navigator,
    port: null,
    async connect(opts) {
      const { stableSecs = 2, onWeight, onState } = opts || {};
      if (!this.supported()) throw new Error('Este navegador não liga na balança. Use o Chrome ou o Edge no computador, ou digite o peso.');
      const port = await navigator.serial.requestPort();
      await port.open({ baudRate: opts && opts.baud ? opts.baud : 9600 });
      this.port = port;
      if (onState) onState('on');
      const dec = new TextDecoderStream();
      port.readable.pipeTo(dec.writable).catch(() => {});
      const reader = dec.readable.getReader();
      this.reader = reader;
      let buf = '';
      let last = null;
      let since = 0;
      let sent = null;
      (async () => {
        try {
          for (;;) {
            const { value, done } = await reader.read();
            if (done) break;
            buf += value;
            const parts = buf.split(/[\r\n]+/);
            buf = parts.pop();
            parts.forEach((line) => {
              const m = line.replace(/\s+/g, ' ').match(/(-?\d{1,5}(?:[.,]\d{1,2})?)\s*(?:kg)?\s*$/i) || line.match(/(-?\d{1,5}(?:[.,]\d{1,2})?)/);
              if (!m) return;
              const kg = Number(m[1].replace(',', '.'));
              if (!Number.isFinite(kg)) return;
              const now = Date.now();
              if (last === null || Math.abs(kg - last) > 0.5) { last = kg; since = now; sent = null; }
              const stable = kg > 5 && now - since >= stableSecs * 1000;
              if (onWeight) onWeight({ kg, stable, fresh: stable && sent !== kg });
              if (stable) sent = kg;
              if (kg <= 5) sent = null;
            });
          }
        } catch (e) { /* desligou */ }
        if (onState) onState('off');
      })();
    },
    async disconnect() {
      try { if (this.reader) await this.reader.cancel(); } catch (e) { /* já fechado */ }
      try { if (this.port) await this.port.close(); } catch (e) { /* já fechado */ }
      this.port = null; this.reader = null;
    },
  };
  window.PKScale = PKScale;

  const P = window.PK;
  const page = document.querySelector('[data-pk-page]');
  if (!P || !page) return;
  const KIND = page.dataset.pkPage;
  if (KIND !== 'rastreio' && KIND !== 'equipamentos') return;
  const { S, esc, $, $$, api, toast, reloadWith, drawer, closeDrawer, livePreview } = P;
  const ICON = {
    chev: '<path d="m9 6 6 6-6 6"/>', check: '<path d="m5 12 5 5 9-10"/>', alert: '<path d="M12 4 2.5 20h19z"/><path d="M12 10v4M12 17h.01"/>',
    arrow: '<path d="M5 12h14M13 6l6 6-6 6"/>', tag: '<path d="M3 12V4h8l10 10-8 8z"/><circle cx="7.5" cy="8.5" r="1.5"/>',
    shield: '<path d="M12 3 4 6v6c0 4.4 3.4 8.1 8 9 4.6-.9 8-4.6 8-9V6z"/><path d="m9 12 2 2 4-4"/>', box: '<path d="M3 7.5 12 3l9 4.5v9L12 21l-9-4.5v-9z"/><path d="M3 7.5 12 12l9-4.5M12 12v9"/>',
    truck: '<path d="M3 6h11v10H3zM14 10h4l3 3v3h-7"/><circle cx="7" cy="18" r="1.8"/><circle cx="17" cy="18" r="1.8"/>', baby: '<circle cx="12" cy="8" r="4"/><path d="M6 21a6 6 0 0 1 12 0"/>',
    link: '<path d="M10 14a4 4 0 0 0 5.7 0l3-3a4 4 0 0 0-5.7-5.7l-1 1"/><path d="M14 10a4 4 0 0 0-5.7 0l-3 3a4 4 0 0 0 5.7 5.7l1-1"/>',
    signal: '<path d="M5 12a7 7 0 0 1 14 0M8 12a4 4 0 0 1 8 0"/><circle cx="12" cy="12" r="1.2"/><path d="M12 13v8"/>',
    scale: '<rect x="3" y="4" width="18" height="16" rx="3"/><path d="M8 9a4 4 0 0 1 8 0"/><path d="m12 9 1.5-2"/>', upload: '<path d="M12 16V4M7 9l5-5 5 5"/><path d="M4 16v3a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2v-3"/>',
    plug: '<path d="M9 3v5M15 3v5M6 8h12v3a6 6 0 0 1-12 0zM12 17v4"/>', info: '<circle cx="12" cy="12" r="9"/><path d="M12 11v5M12 8h.01"/>',
    cow: '<path d="M7 7h10l-.8 6.5M7 7l.8 6.5"/><rect x="7" y="13" width="10" height="7" rx="3.5"/>', syringe: '<path d="m18 2 4 4M17 7l3-3M5 19l-3 3M9.5 14.5 4 20M14 4l6 6-9.5 9.5-6-6z"/>',
    move: '<path d="M5 12h14M13 6l6 6-6 6"/>', coin: '<circle cx="12" cy="12" r="9"/><path d="M15 9.2c-.6-1-1.7-1.6-3-1.6-1.8 0-3 .9-3 2.2 0 3 6 1.6 6 4.6 0 1.3-1.3 2.2-3 2.2-1.4 0-2.6-.6-3.2-1.7M12 6v1.6M12 16.6V18"/>',
    download: '<path d="M12 4v12M7 11l5 5 5-5"/><path d="M4 20h16"/>', pen: '<path d="M4 20h4L19 9l-4-4L4 16z"/>', x: '<path d="M6 6l12 12M18 6 6 18"/>',
    list: '<path d="M8 6h13M8 12h13M8 18h13M3 6h.01M3 12h.01M3 18h.01"/>', plus: '<path d="M12 5v14M5 12h14"/>', calendar: '<rect x="3.5" y="5" width="17" height="15" rx="2.5"/><path d="M3.5 10h17M8 3v4M16 3v4"/>',
  };
  const ic = (n, s = 16) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${ICON[n] || ''}</svg>`;
  const ARW = ic('arrow', 14);
  const dr = (o) => { const d = drawer(o); const m = $('.pk-mico', d); if (m && ICON[o.icon]) m.innerHTML = ic(o.icon, 22); return d; };
  const narrow = () => window.matchMedia('(max-width: 1023px)').matches;
  const reduce = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const fade = (box) => { box.classList.remove('pk-fade'); void box.offsetWidth; box.classList.add('pk-fade'); };
  const toPanel = () => { if (narrow()) $('[data-pk-panel]').scrollIntoView({ behavior: reduce ? 'auto' : 'smooth', block: 'start' }); };
  const today = S.today;
  const digits = (v) => String(v || '').replace(/\D/g, '');
  const numHTML = (n) => { const d = digits(n); return d.length === 15 ? `<span class="pkt-num"><i>${d.slice(0, 3)} ${d.slice(3, 7)} ${d.slice(7, 11)} </i>${d.slice(11)}</span>` : `<span class="pkt-num">${esc(n || '—')}</span>`; };
  const tabs = (onChange) => $$('[data-pk-tab]').forEach((b) => b.addEventListener('click', () => {
    $$('[data-pk-tab]').forEach((x) => { const on = x === b; x.classList.toggle('is-on', on); x.setAttribute('aria-selected', String(on)); });
    $$('[data-pk-pane]').forEach((x) => { x.hidden = x.dataset.pkPane !== b.dataset.pkTab; });
    onChange(b.dataset.pkTab);
  }));
  const queue = (t, i, sel) => `<button type="button" class="pkc-q${sel ? ' is-sel' : ''}" data-q="${i}">
    <span class="pkc-av">${esc(t.av)}</span><span class="pkc-qt"><b>${esc(t.title)}</b><span>${esc(t.sub)}</span>
    <span class="pkc-why">${t.why.map((w) => `<span class="${esc(w.tone)}">${ic(w.icon, 12)}${esc(w.text)}</span>`).join('')}</span></span>
    <span class="pkc-when"><b class="${t.tone ? 'is-' + esc(t.tone) : ''}">${esc(t.when)}</b>${esc(t.when_sub || '')}</span><span class="pkc-go">${ic('chev', 15)}</span></button>`;
  const impact = (lines, warns) => `<div class="pk-mst">${ic('list', 15)}O que muda</div><div class="pkg-imp">${lines.map((l) => `<div class="pkg-ir"><span class="pkc-ico t-${esc(l.tone || 'mute')}">${ic(l.icon, 16)}</span>
    <div><b>${esc(l.label)}</b><small>${esc(l.sub || '')}</small></div><div class="pkg-ba">${l.before !== undefined ? `<s>${esc(l.before)}</s>${ARW}` : ''}<strong>${esc(l.value)}</strong>${l.unit ? `<u>${esc(l.unit)}</u>` : ''}</div></div>`).join('')}</div>
    ${(warns || []).map((w) => `<div class="pk-note t-warn">${ic('alert')}<span>${esc(w)}</span></div>`).join('')}`;
  const field = (label, html, help) => `<div class="pk-field"><span class="pk-lab">${label}</span>${html}${help ? `<span class="pk-help">${help}</span>` : ''}</div>`;
  const choice = (name, items, on) => `<div class="pkg-chs" role="group">${items.map((it) => `<button type="button" class="pkr-model${it.key === on ? ' is-on' : ''}" data-${name}="${esc(it.key)}" aria-pressed="${it.key === on}"><b>${esc(it.label)}</b>${it.sub ? `<small>${esc(it.sub)}</small>` : ''}</button>`).join('')}</div>`;
  const pickOne = (d, name, cb) => d.addEventListener('click', (e) => {
    const b = e.target.closest(`[data-${name}]`);
    if (!b) return;
    $$(`[data-${name}]`, d).forEach((x) => { const on = x === b; x.classList.toggle('is-on', on); x.setAttribute('aria-pressed', String(on)); });
    cb(b.dataset[name.replace(/-([a-z])/g, (m, c) => c.toUpperCase())]);
    d.dispatchEvent(new Event('pk-refresh'));
  });
  const DEVS = [{ key: 'brinco_botton', label: 'Brinco + botton', sub: 'eletrônico na orelha' }, { key: 'botton', label: 'Botton', sub: 'só o eletrônico' }, { key: 'brinco', label: 'Brinco eletrônico', sub: 'brinco com chip' }];

  // ============================================================ IDENTIFICAÇÃO E BRINCOS
  function initTrace() {
    let tab = 'todo';
    let selQ = S.todo.length ? 0 : -1;
    let selA = -1;
    let selR = S.ranges.length ? 0 : -1;
    const animals = S.animals;
    const byId = {};
    animals.forEach((a) => { byId[a.id] = a; });
    const filt = { q: '', sit: '' };

    function drawTodo() {
      $('[data-pk-todo]').innerHTML = S.todo.map((t, i) => queue(t, i, i === selQ)).join('');
      $('[data-pk-todoempty]').hidden = S.todo.length > 0;
    }
    const shown = () => animals.filter((a) => (!filt.q || a.q.includes(filt.q)) && (!filt.sit || (filt.sit === 'ok' ? a.tone === 'ok' : filt.sit === 'ver' ? a.tone === 'bad' : a.tone === 'no')));
    function drawAnimals() {
      const rows = shown();
      $('[data-pk-arows]').innerHTML = rows.slice(0, 400).map((a) => `<tr data-a="${a.id}" tabindex="0" class="${a.id === selA ? 'is-sel' : ''}"><td><b>${esc(a.tag)}</b><small>${esc(a.cat)}</small></td>
        <td>${a.number ? numHTML(a.number) : '<span class="pk-muted">—</span>'}</td><td class="pk-hide-sm"><span class="pkt-pill ${esc(a.device_tone)}">${esc(a.device)}</span></td>
        <td class="pk-hide-sm">${esc(a.origin)}<small>${esc(a.origin_sub)}</small></td><td><span class="pkt-pill ${esc(a.tone)}">${a.tone === 'ok' ? ic('check', 12) : a.tone === 'bad' ? ic('alert', 12) : ''}${esc(a.sit)}</span></td></tr>`).join('')
        || '<tr><td colspan="5" class="pk-muted">Nenhum animal com esse filtro.</td></tr>';
    }
    function drawRanges() {
      $('[data-pk-rrows]').innerHTML = S.ranges.map((r, i) => `<tr data-r="${i}" tabindex="0" class="${i === selR ? 'is-sel' : ''}"><td>${numHTML(r.first)}<small>até ${esc(r.last_short)} · ${r.count} brincos</small></td>
        <td class="pk-hide-sm">${esc(r.device)}</td><td class="pk-hide-sm">${esc(r.supplier || '—')}${r.invoice ? `<small>NF ${esc(r.invoice)}</small>` : ''}</td><td class="n pk-hide-sm">${esc(r.received)}</td>
        <td class="n"><b>${r.used}</b><small>sobram ${r.left}</small></td></tr>`).join('')
        || '<tr><td colspan="5" class="pk-muted">Nenhuma faixa registrada. Registre os brincos recebidos para o SiSFarm conferir cada número lido.</td></tr>';
      $('[data-pk-lost]').innerHTML = S.lost.length ? S.lost.map((l) => `<div class="pks-ln"><small>${esc(l.day)}</small><div><b>${esc(l.title)}</b><span>${esc(l.sub)}</span></div><em><span class="pkt-pill ${l.status === 'ok' ? 'ok' : 'bad'}">${l.status === 'ok' ? 'resolvido' : 'aberto'}</span></em></div>`).join('')
        : '<p class="pk-muted" style="margin:0">Nenhum brinco perdido ou trocado.</p>';
    }

    function todoHTML(t) {
      const steps = {
        lote: ['Separe o lote no curral (dá para fazer junto com a pesagem).', 'Passe o bastão no brinco novo e confira o brinco visual.', 'Confira e grave: cada animal ganha o número na ficha.'],
        bezerros: ['Coloque o brinco na desmama ou na próxima vacinação.', 'Passe o bastão: o número fica ligado à mãe e ao nascimento.', 'A origem “nascido aqui” já está na ficha.'],
        perdido: ['Coloque um brinco novo no animal.', 'Leia o novo com o bastão: o antigo fica no histórico como perdido.', 'Não reaproveite o número perdido.'],
        repetido: ['Leia o brinco de cada animal no tronco.', 'Corrija o número que foi digitado errado na ficha dele.', 'O outro continua com o número certo.'],
      }[t.kind] || [];
      const btn = t.kind === 'repetido' ? `<button type="button" class="sf-btn sf-btn-primary" data-go-fix="${t.ids[0]}">${ic('pen')}Corrigir o número</button>`
        : `<button type="button" class="sf-btn sf-btn-primary" data-go-assign="${S.todo.indexOf(t)}">${ic('tag')}Colocar agora</button>`;
      return `<div class="pkc-ph2"><small>Para identificar</small><h2>${esc(t.title)}</h2><p>${esc(t.sub)}</p></div>
        <div class="pkc-ps"><h3>Animais</h3><div class="pkt-eqs">${t.ids.slice(0, 14).map((id) => byId[id] ? `<button type="button" class="pkt-eq off" data-go-animal="${id}">${esc(byId[id].tag)}</button>` : '').join('')}${t.ids.length > 14 ? `<span class="pkt-eq off">+${t.ids.length - 14}</span>` : ''}</div></div>
        <div class="pkc-ps"><h3>Como fazer</h3><ol class="pkt-steps">${steps.map((s, i) => `<li><i>${i + 1}</i><span>${esc(s)}</span></li>`).join('')}</ol></div>
        <div class="pkc-ps"><div class="pks-note"><span class="pkc-ico t-info">${ic('signal', 14)}</span><span>Com o bastão em modo teclado é só encostar no brinco: o número entra sozinho. Sem bastão, digite os 15 números.</span></div></div>
        <div class="pkc-pf2">${btn}<a class="sf-btn sf-btn-secondary" href="/pecuaria/curral">${ic('cow', 15)}Fazer no curral</a></div>`;
    }
    async function animalPanel(a) {
      const box = $('[data-pk-panel]');
      box.innerHTML = `<div class="pkc-ph2"><small>Ficha de rastreabilidade</small><h2>${esc(a.tag)}</h2><p>${esc(a.cat)}</p></div><div class="pkc-ps"><p class="pk-muted" style="margin:0">Carregando…</p></div>`;
      fade(box);
      let f;
      try {
        const r = await fetch(`/pecuaria/rastreabilidade/ficha/${a.id}?formato=json`, { credentials: 'same-origin' });
        f = await r.json();
        if (!f.ok) throw new Error(f.error);
      } catch (e) { box.innerHTML = `<div class="pkc-panempty"><b>Não deu para abrir a ficha</b><p>${esc(e.message || 'Atualize a página e tente de novo.')}</p></div>`; return; }
      if (selA !== a.id) return;
      const lostBtn = a.tone === 'ok' ? `<button type="button" class="sf-btn sf-btn-secondary" data-go-lost="${a.id}">${ic('alert', 15)}Brinco perdido</button>` : '';
      const put = a.sit === 'pôr outro' || !a.number ? `<button type="button" class="sf-btn sf-btn-primary" data-go-one="${a.id}">${ic('tag')}Pôr número</button>`
        : `<button type="button" class="sf-btn sf-btn-secondary" data-go-fix="${a.id}">${ic('pen', 15)}Corrigir número</button>`;
      box.innerHTML = `<div class="pkc-ph2"><small>Ficha de rastreabilidade</small><h2>${esc(f.title)}</h2><p>${numHTML(f.number)} · ${esc(f.lot)}</p></div>
        <div class="pkc-ps"><div class="pkc-mini"><div><small>Origem</small><b>${esc(f.origin)}</b></div><div><small>Fazendas</small><b>${f.farms}</b></div><div><small>Carência</small><b class="${f.carence_tone === 'warn' ? 'pks-warn' : ''}">${esc(f.carence)}</b></div></div></div>
        <div class="pkc-ps"><h3>Linha do tempo</h3><div class="pkt-tl">${f.events.slice().reverse().slice(0, 14).map((e) => `<div class="pkt-ev"><span class="pkc-ico ${esc(e.tone)}">${ic(e.icon, 14)}</span><div><b>${esc(e.title)}</b><span>${esc(e.sub)}</span></div><em>${esc(e.day)}</em></div>`).join('') || '<p class="pk-muted" style="margin:0">Nada registrado ainda.</p>'}</div>
          ${f.events.length > 14 ? `<p class="pk-muted" style="margin:6px 0 0">+ ${f.events.length - 14} registros na ficha completa</p>` : ''}</div>
        <div class="pkc-pf2"><a class="sf-btn sf-btn-primary" href="/pecuaria/rastreabilidade/ficha/${a.id}?imprimir=1" target="_blank" rel="noopener">${ic('download')}Baixar ficha (PDF)</a>${put}${lostBtn}</div>`;
      fade(box);
    }
    function rangeHTML(r) {
      const pct = r.count ? Math.round((r.used / r.count) * 100) : 0;
      return `<div class="pkc-ph2"><small>Faixa de brincos</small><h2>${esc(r.first_short)} a ${esc(r.last_short)} · ${r.count} brincos</h2><p>${esc(r.device)} · ${esc(r.supplier || 'fornecedor não informado')} · recebida em ${esc(r.received)}</p></div>
        <div class="pkc-ps"><div class="pkc-mini"><div><small>Usados</small><b>${r.used}</b></div><div><small>Sobram</small><b>${r.left}</b></div><div><small>Perdidos</small><b>${r.lost}</b></div></div>
          <div class="pkr-tl" style="margin-top:12px" aria-hidden="true"><i style="width:${pct}%"></i></div></div>
        ${r.needs.length ? `<div class="pkc-ps"><h3>Quem ainda precisa</h3>${r.needs.map((n) => `<div class="pks-ln"><div><b>${esc(n.name)}</b></div><em>${n.n} sem número</em></div>`).join('')}</div>` : ''}
        <div class="pkc-ps"><div class="pks-note"><span class="pkc-ico t-green">${ic('coin', 14)}</span><span>${r.unit_cost ? `Cada brinco custa ${esc(r.unit_cost_text)}: ao colocar, o valor entra em <b>Custos do gado › Sanidade</b> do lote.` : 'Informe o custo de cada brinco para ele entrar em Custos do gado.'}</span></div></div>
        <div class="pkc-pf2"><button type="button" class="sf-btn sf-btn-primary" data-pk-assign>${ic('tag')}Colocar brincos</button></div>`;
    }
    function drawPanel() {
      const box = $('[data-pk-panel]');
      if (tab === 'animais') {
        const a = byId[selA];
        if (a) { animalPanel(a); return; }
        box.innerHTML = `<div class="pkc-panempty"><span class="pkc-ico t-mute">${ic('shield', 18)}</span><b>Escolha um animal</b><p>A ficha mostra o número oficial, de onde veio e a linha do tempo: brincos, vacinas, pastos e pesagens.</p></div>`;
      } else if (tab === 'brincos') {
        box.innerHTML = S.ranges[selR] ? rangeHTML(S.ranges[selR]) : `<div class="pkc-panempty"><span class="pkc-ico t-mute">${ic('box', 18)}</span><b>Nenhuma faixa ainda</b><p>Quando os brincos chegarem do fornecedor, registre o primeiro e o último número.</p><button type="button" class="sf-btn sf-btn-primary" data-pk-range>${ic('plus')}Registrar brincos recebidos</button></div>`;
      } else {
        box.innerHTML = S.todo[selQ] ? todoHTML(S.todo[selQ]) : `<div class="pkc-panempty"><span class="pkc-ico t-ok">${ic('check', 18)}</span><b>Nada para identificar</b><p>Todo o rebanho tem número oficial. Os bezerros novos aparecem aqui até a desmama.</p></div>`;
      }
      fade(box);
    }
    $('[data-pk-todo]').addEventListener('click', (e) => { const b = e.target.closest('[data-q]'); if (!b) return; selQ = Number(b.dataset.q); drawTodo(); drawPanel(); toPanel(); });
    const pickA = (id) => { selA = id; drawAnimals(); drawPanel(); toPanel(); };
    $('[data-pk-arows]').addEventListener('click', (e) => { const tr = e.target.closest('[data-a]'); if (tr) pickA(Number(tr.dataset.a)); });
    $('[data-pk-rrows]').addEventListener('click', (e) => { const tr = e.target.closest('[data-r]'); if (!tr) return; selR = Number(tr.dataset.r); drawRanges(); drawPanel(); toPanel(); });
    ['[data-pk-arows]', '[data-pk-rrows]'].forEach((s) => $(s).addEventListener('keydown', (e) => { if (e.key === 'Enter') e.target.click(); }));
    $('[data-pk-q]').addEventListener('input', (e) => { filt.q = e.target.value.trim().toLowerCase().replace(/\s+/g, ''); drawAnimals(); });
    $('[data-pk-fsit]').addEventListener('change', (e) => { filt.sit = e.target.value; drawAnimals(); });
    tabs((t) => { tab = t; drawPanel(); });
    const goTab = (t) => { const b = $(`[data-pk-tab="${t}"]`); if (b) b.click(); };

    page.addEventListener('click', async (e) => {
      if (e.target.closest('[data-pk-assign]')) { openAssign(null); return; }
      if (e.target.closest('[data-pk-range]')) { openRange(); return; }
      if (e.target.closest('[data-pk-phases]')) { openPhases(); return; }
      const ga = e.target.closest('[data-go-assign]');
      if (ga) { openAssign(S.todo[Number(ga.dataset.goAssign)].ids); return; }
      const gn = e.target.closest('[data-go-animal]');
      if (gn) { goTab('animais'); pickA(Number(gn.dataset.goAnimal)); return; }
      const one = e.target.closest('[data-go-one]');
      if (one) { openAssign([Number(one.dataset.goOne)]); return; }
      const fix = e.target.closest('[data-go-fix]');
      if (fix) { openAssign([Number(fix.dataset.goFix)], true); return; }
      const lost = e.target.closest('[data-go-lost]');
      if (lost) {
        const a = byId[Number(lost.dataset.goLost)];
        const ok = window.sfConfirm ? await window.sfConfirm({ title: `Brinco do ${a.tag} perdido?`, text: 'O número antigo fica no histórico e o animal aparece em Para identificar até ganhar outro brinco.', ok: 'Anotar perda' }) : window.confirm('Anotar o brinco como perdido?');
        if (!ok) return;
        try { const res = await api('/pecuaria/rastreabilidade/perdido', { animal_id: a.id }); reloadWith(res.message); } catch (err) { toast(err.message); }
      }
    });

    function openAssign(ids, replace) {
      const groups = S.lot_needs.length ? S.lot_needs : [];
      let pick = ids ? ids.slice() : (groups[0] ? groups[0].ids.slice() : []);
      let groupId = ids ? null : (groups[0] ? groups[0].id : null);
      if (!pick.length) { toast('Todos os animais já têm número oficial. Para corrigir um número, abra a ficha do animal.'); return; }
      let device = 'brinco_botton';
      const nums = {};
      let cur = 0;
      const lotsHTML = () => ids ? `<p class="pk-muted" style="margin:0">${pick.length === 1 ? esc(byId[pick[0]].tag) + (replace ? ' · corrigir o número' : '') : pick.length + ' animais escolhidos'}</p>`
        : `<div class="pkg-lots">${groups.map((g) => `<button type="button" class="pkg-lot${g.id === groupId ? ' is-on' : ''}" data-alot="${g.id}" aria-pressed="${g.id === groupId}"><b>${esc(g.name)}</b><span>sem número oficial</span><strong>${g.n}<u>${g.n === 1 ? 'animal' : 'animais'}</u></strong></button>`).join('')}</div>`;
      const pairsHTML = () => pick.map((id, i) => { const a = byId[id]; return `<div class="pkt-pr${i === cur ? ' now' : ''}" data-pr="${i}"><span class="n">${i + 1}</span><span class="vis" title="${esc(a.tag)}">${esc(a.tag)}</span>${ARW}
        <input class="pk-in" inputmode="numeric" autocomplete="off" maxlength="22" placeholder="076 …" aria-label="Número oficial do ${esc(a.tag)}" data-num="${id}" value="${esc(nums[id] || '')}"></div>`; }).join('');
      const body = `<div class="pk-msplit"><div class="pk-mform">
        <section class="pk-msec"><div class="pk-mst">${ic('cow', 15)}Quais animais</div><div data-lots>${lotsHTML()}</div></section>
        <section class="pk-msec"><div class="pk-mst">${ic('signal', 15)}Ler os brincos</div>
          <div class="pkt-read"><span class="pulse">${ic('signal', 20)}</span><div><b>Encoste o bastão no brinco</b><span>O número entra na linha marcada e passa para a próxima. Sem bastão, digite os 15 números.</span></div></div>
          <div class="pkt-pairs" data-pairs style="margin-top:10px">${pairsHTML()}</div></section>
        <section class="pk-msec"><div class="pk-mst">${ic('calendar', 15)}Quando e qual brinco</div>
          <div class="pk-g2">${field('Data', `<input class="pk-in" type="date" name="date" value="${esc(today)}" max="${esc(today)}">`)}<div></div></div>
          <div style="margin-top:10px">${choice('dev', DEVS, device)}</div></section>
        <p class="pk-err" data-pk-err role="alert"></p></div>
        <aside class="pk-mimp" aria-live="polite"><div data-pk-impact></div><div class="pk-mtip"><b>O número não some</b><span>Se o brinco cair, o número antigo fica no histórico e o animal ganha outro. Nada é enviado ao governo nesta etapa.</span></div></aside></div>`;
      const d = dr({ title: replace ? 'Corrigir número oficial' : 'Colocar brincos', sub: 'Número oficial ao lado do brinco visual de cada animal', icon: 'tag', size: 'xl', bodyClass: 'pk-db-flush', left: '<span data-pk-sum></span>', body,
        foot: `<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-ok disabled>${ic('check', 16)} <span data-oklabel>Gravar</span></button>` });
      const mark = () => $$('.pkt-pr', d).forEach((r) => r.classList.toggle('now', Number(r.dataset.pr) === cur));
      const redraw = () => { $('[data-pairs]', d).innerHTML = pairsHTML(); };
      d.addEventListener('focusin', (e) => { const r = e.target.closest('[data-pr]'); if (r) { cur = Number(r.dataset.pr); mark(); } });
      d.addEventListener('input', (e) => {
        if (!e.target.dataset.num) return;
        nums[e.target.dataset.num] = e.target.value;
        if (digits(e.target.value).length === 15) { const next = $(`[data-pr="${cur + 1}"] input`, d); if (next && !next.value) next.focus(); }
      });
      d.addEventListener('keydown', (e) => {
        if (e.key !== 'Enter' || !e.target.dataset.num) return;
        e.preventDefault();
        const next = $(`[data-pr="${cur + 1}"] input`, d);
        if (next) next.focus(); else e.target.blur();
      });
      d.addEventListener('click', (e) => {
        const b = e.target.closest('[data-alot]');
        if (!b) return;
        groupId = Number(b.dataset.alot);
        pick = (groups.find((g) => g.id === groupId) || { ids: [] }).ids.slice();
        cur = 0;
        $('[data-lots]', d).innerHTML = lotsHTML(); redraw();
        d.dispatchEvent(new Event('pk-refresh'));
      });
      pickOne(d, 'dev', (v) => { device = v; });
      setTimeout(() => { const f = $('[data-num]', d); if (f) f.focus(); }, reduce ? 0 : 120);
      livePreview(d, '/pecuaria/rastreabilidade/colocar', () => {
        const rows = pick.filter((id) => digits(nums[id])).map((id) => ({ animal_id: id, number: nums[id], replace: !!replace }));
        $$('.pkt-pr', d).forEach((r) => { const v = digits(nums[pick[Number(r.dataset.pr)]]); r.classList.toggle('err', !!v && (v.length !== 15 || !v.startsWith('076'))); });
        if (!rows.length) return null;
        return { rows, date: $('[name=date]', d).value, device };
      }, (res) => { closeDrawer(); reloadWith(res.message); }, (res) => { $('[data-pk-sum]', d).textContent = `${res.count} ${res.count === 1 ? 'número' : 'números'}`; const lb = $('[data-oklabel]', d); if (lb) lb.textContent = `Gravar ${res.count} ${res.count === 1 ? 'brinco' : 'brincos'}`; return impact(res.impact || [], res.warnings); });
    }

    function openRange() {
      let device = 'brinco_botton';
      const d = dr({ title: 'Registrar brincos recebidos', sub: 'Primeiro e último número da faixa que chegou', icon: 'box', size: 'm',
        body: `<section class="pk-msec"><div class="pk-g2">${field('Primeiro número', '<input class="pk-in" inputmode="numeric" name="first" placeholder="076 …" maxlength="22">')}${field('Último número', '<input class="pk-in" inputmode="numeric" name="last" placeholder="076 …" maxlength="22">')}</div>
          <div class="pk-help" data-count style="margin-top:6px"></div></section>
          <section class="pk-msec"><div class="pk-mst">${ic('tag', 15)}Tipo</div>${choice('dev', DEVS, device)}</section>
          <section class="pk-msec"><div class="pk-g2">${field('Fornecedor', '<input class="pk-in" name="supplier" maxlength="120" placeholder="Opcional">')}${field('Nota fiscal', '<input class="pk-in" name="invoice" maxlength="40" placeholder="Opcional">')}</div>
          <div class="pk-g2" style="margin-top:10px">${field('Recebido em', `<input class="pk-in" type="date" name="received_on" value="${esc(today)}" max="${esc(today)}">`)}${field('Custo de cada brinco (R$)', '<input class="pk-in" inputmode="numeric" data-mask="dec2" name="unit_cost" placeholder="0,00">', 'entra em Custos do gado ao colocar')}</div></section>
          <p class="pk-err" data-pk-err role="alert"></p>`,
        foot: `<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-save>${ic('check', 16)} Registrar faixa</button>` });
      pickOne(d, 'dev', (v) => { device = v; });
      d.addEventListener('input', () => {
        const a = digits($('[name=first]', d).value); const b = digits($('[name=last]', d).value);
        $('[data-count]', d).textContent = a.length === 15 && b.length === 15 && Number(b) >= Number(a) ? `${(Number(b) - Number(a) + 1).toLocaleString('pt-BR')} brincos nessa faixa` : 'Cada número tem 15 dígitos e começa com 076';
      });
      $('[data-save]', d).addEventListener('click', async () => {
        const v = (n) => $(`[name=${n}]`, d).value;
        try {
          const res = await api('/pecuaria/rastreabilidade/faixa', { first: v('first'), last: v('last'), device, supplier: v('supplier'), invoice: v('invoice'), received_on: v('received_on'), unit_cost: v('unit_cost') });
          closeDrawer(); reloadWith(res.message);
        } catch (err) { $('[data-pk-err]', d).textContent = err.message; }
      });
    }

    function openPhases() {
      dr({ title: 'PNIB em poucas palavras', sub: 'Plano Nacional de Identificação Individual de Bovinos e Búfalos', icon: 'shield', size: 'm',
        body: `<section class="pk-msec"><ol class="pkt-steps">
          <li><i>1</i><span><b>Cada animal com um número único.</b> São 15 dígitos começando por 076 (o código do Brasil), num brinco eletrônico, num botton ou nos dois.</span></li>
          <li><i>2</i><span><b>Exigência por fases até 2032.</b> Começa pelos animais que saem da fazenda (venda, abate, transferência) e vai chegando ao rebanho todo.</span></li>
          <li><i>3</i><span><b>O brinco visual continua.</b> É o número do manejo da fazenda; o oficial fica ao lado dele na ficha.</span></li>
          <li><i>4</i><span><b>Quem já tem SISBOV</b> mantém o número de origem nos animais comprados.</span></li></ol></section>
          <section class="pk-msec"><div class="pks-note"><span class="pkc-ico t-info">${ic('info', 14)}</span><span>O SiSFarm guarda o número, a origem e o histórico de cada animal. Nesta etapa nada é enviado ao sistema do governo: use a planilha de rastreabilidade quando precisar.</span></div></section>`,
        foot: '<button type="button" class="sf-btn sf-btn-primary" data-pk-close>Entendi</button>' });
    }

    drawTodo(); drawAnimals(); drawRanges(); drawPanel();
    const q = new URLSearchParams(window.location.search);
    if (q.get('aba')) goTab(q.get('aba'));
    if (q.get('animal')) { goTab('animais'); pickA(Number(q.get('animal'))); }
  }

  // ============================================================ EQUIPAMENTOS
  function initDevices() {
    let sel = S.devices.length ? 0 : -1;
    const connected = {};
    const serial = PKScale.supported();
    $('[data-pk-browser]').textContent = serial ? 'Liga na balança' : 'Só modo teclado';
    $('[data-pk-browsersub]').textContent = serial ? 'Chrome ou Edge: balança por cabo ou Bluetooth' : 'bastão funciona; balança: digite o peso ou use o arquivo';

    function drawList() {
      $('[data-pk-devs]').innerHTML = S.devices.map((d, i) => {
        const on = d.kind === 'bastao' ? (d.link === 'teclado' ? 'on' : (serial ? 'on' : 'warn')) : d.kind === 'balanca' ? (connected[d.id] ? 'on' : d.link === 'manual' ? 'on' : 'off') : 'on';
        const st = d.kind === 'bastao' ? (d.link === 'teclado' ? 'Pronto' : serial ? 'Pronto' : 'Use o Chrome') : d.kind === 'balanca' ? (connected[d.id] ? 'Ligada' : d.link === 'manual' ? 'Peso digitado' : 'Sem conexão') : 'Por arquivo';
        return `<button type="button" class="pkt-dev${i === sel ? ' is-sel' : ''}" data-d="${i}"><span class="pkc-ico ${d.kind === 'balanca' ? 't-info' : d.kind === 'bastao' ? 't-green' : 't-mute'}">${ic(d.icon, 20)}</span>
          <div><b>${esc(d.name)}</b><span>${esc(d.kind_label)} · ${esc(d.hint)}</span></div><em><span class="pkt-st ${on}"><i></i>${esc(st)}</span><br>${esc(d.reads ? d.reads + ' leituras · ' : '')}${esc(d.last)}</em></button>`;
      }).join('');
      $('[data-pk-devempty]').hidden = S.devices.length > 0;
    }
    function panelHTML(d) {
      let test = '';
      if (d.kind === 'bastao') {
        test = `<div class="pkt-live"><small>Teste agora</small><span class="pkt-num" data-tnum></span><span data-tanimal>Clique no campo e encoste o bastão num brinco</span>
          <input class="pk-in" data-tread autocomplete="off" inputmode="numeric" placeholder="o número aparece aqui" aria-label="Leitura do bastão"></div>`;
      } else if (d.kind === 'balanca' && d.link !== 'manual') {
        test = `<div class="pkt-live"><small>Peso na balança</small><span class="pkt-num" data-tkg>${connected[d.id] ? '…' : '—'}</span><span data-tst>${serial ? (connected[d.id] ? 'Suba um animal na balança' : 'Ligue para testar') : 'Este navegador não liga na balança'}</span></div>
          <div class="pkc-pf2" style="padding:12px 0 0">${serial ? `<button type="button" class="sf-btn ${connected[d.id] ? 'sf-btn-secondary' : 'sf-btn-primary'}" data-tconn>${ic('plug', 15)}${connected[d.id] ? 'Desligar' : 'Ligar a balança'}</button>` : ''}</div>`;
      } else if (d.kind === 'arquivo') {
        test = `<label class="pk-drop" style="min-height:150px" data-tdrop><span class="pk-drop-ic">${ic('upload', 26)}</span><b>Escolher o arquivo da balança</b>
          <span class="pk-muted">CSV ou TXT com o brinco (ou número oficial) e o peso em cada linha</span><input type="file" hidden accept=".csv,.txt,text/csv,text/plain" data-tfile></label>`;
      } else {
        test = '<div class="pks-note"><span class="pkc-ico t-info">' + ic('info', 14) + '</span><span>No curral, digite o peso que aparece no visor da balança.</span></div>';
      }
      const opts = d.kind === 'bastao' ? `<div class="pkc-ps"><h3>Depois de ler o brinco</h3>${choice('after', [{ key: 'peso', label: 'Ir para o peso', sub: 'quando pesa no tronco' }, { key: 'proximo', label: 'Próximo animal', sub: 'só identificar ou vacinar' }], d.after_read)}</div>`
        : d.kind === 'balanca' && d.link !== 'manual' ? `<div class="pkc-ps"><h3>Peso estável por</h3><div class="pk-g2"><span class="pks-pct"><input class="pk-in" inputmode="numeric" data-secs value="${d.stable_secs}" maxlength="2"><i>segundos</i></span><button type="button" class="sf-btn sf-btn-secondary" data-savesecs>${ic('check', 15)}Salvar</button></div><p class="pk-help">O peso entra sozinho quando o visor fica parado esse tempo.</p></div>` : '';
      return `<div class="pkc-ph2"><small>${esc(d.kind_label)}</small><h2>${esc(d.name)}</h2><p>${esc(d.link_label)} · ${esc(d.last)}</p></div>
        <div class="pkc-ps">${test}</div>${opts}
        <div class="pkc-ps"><div class="pkc-mini"><div><small>Leituras</small><b>${d.reads}</b></div><div><small>Como liga</small><b>${esc(d.link_label)}</b></div><div><small>Última</small><b>${esc(d.last_value ? (d.last_value.length > 8 ? '…' + d.last_value.slice(-4) : d.last_value) : '—')}</b></div></div></div>
        <div class="pkc-pf2">${d.kind === 'arquivo' ? '' : `<a class="sf-btn sf-btn-primary" href="/pecuaria/curral">${ic('cow')}Usar no curral</a>`}<button type="button" class="sf-btn sf-btn-secondary" data-remove>${ic('x', 15)}Remover</button></div>`;
    }
    function drawPanel() {
      const box = $('[data-pk-panel]');
      const d = S.devices[sel];
      box.innerHTML = d ? panelHTML(d) : `<div class="pkc-panempty"><span class="pkc-ico t-mute">${ic('plug', 18)}</span><b>Nenhum equipamento</b><p>Adicione o bastão e a balança do curral. O bastão em modo teclado funciona até no iPhone.</p><button type="button" class="sf-btn sf-btn-primary" data-pk-add>${ic('plus')}Adicionar equipamento</button></div>`;
      fade(box);
      if (!d) return;
      const read = $('[data-tread]', box);
      if (read) read.addEventListener('keydown', async (e) => {
        if (e.key !== 'Enter') return;
        e.preventDefault();
        const v = read.value.trim();
        if (!v) return;
        try {
          const res = await api('/pecuaria/equipamentos/leitura', { id: d.id, value: v });
          $('[data-tnum]', box).textContent = res.number || v;
          $('[data-tanimal]', box).textContent = res.animal || 'Leitura recebida';
          d.reads += 1; d.last_value = v; read.value = '';
        } catch (err) { toast(err.message); }
      });
      const conn = $('[data-tconn]', box);
      if (conn) conn.addEventListener('click', async () => {
        if (connected[d.id]) { await PKScale.disconnect(); connected[d.id] = false; drawList(); drawPanel(); return; }
        try {
          await PKScale.connect({ stableSecs: d.stable_secs, onState: (s) => { connected[d.id] = s === 'on'; drawList(); if (s === 'off') drawPanel(); },
            onWeight: (w) => { const k = $('[data-tkg]'); if (!k) return; k.textContent = `${w.kg.toLocaleString('pt-BR', { minimumFractionDigits: 1, maximumFractionDigits: 1 })} kg`; $('[data-tst]').textContent = w.stable ? `estável há ${d.stable_secs} s` : 'esperando parar…'; } });
          drawPanel();
        } catch (err) { if (err && err.name !== 'NotFoundError') toast(err.message || 'Não deu para ligar a balança.'); }
      });
      const secs = $('[data-savesecs]', box);
      if (secs) secs.addEventListener('click', () => save(d, { stable_secs: $('[data-secs]', box).value }));
      const file = $('[data-tfile]', box);
      if (file) {
        file.addEventListener('change', () => { importFile(file.files[0]); file.value = ''; });
        const drop = $('[data-tdrop]', box);
        ['dragenter', 'dragover'].forEach((ev) => drop.addEventListener(ev, (e) => { e.preventDefault(); drop.classList.add('is-over'); }));
        ['dragleave', 'drop'].forEach((ev) => drop.addEventListener(ev, () => drop.classList.remove('is-over')));
        drop.addEventListener('drop', (e) => { e.preventDefault(); if (e.dataTransfer.files[0]) importFile(e.dataTransfer.files[0]); });
      }
      $('[data-remove]', box).addEventListener('click', async () => {
        const ok = window.sfConfirm ? await window.sfConfirm({ title: `Remover ${d.name}?`, text: 'As leituras e pesagens já gravadas continuam.', ok: 'Remover' }) : window.confirm('Remover o equipamento?');
        if (!ok) return;
        try { const res = await api('/pecuaria/equipamentos/remover', { id: d.id }); reloadWith(res.message); } catch (err) { toast(err.message); }
      });
    }
    async function save(d, extra) {
      try { const res = await api('/pecuaria/equipamentos/salvar', { id: d.id, kind: d.kind, link: d.link, name: d.name, stable_secs: d.stable_secs, after_read: d.after_read, ...extra }); Object.assign(d, extra); toast(res.message); } catch (err) { toast(err.message); }
    }

    async function importFile(f) {
      if (!f) return;
      const text = await f.text();
      const find = (k) => { const n = digits(k); return S.animals.find((a) => a.tag && (a.tag.toLowerCase() === String(k).toLowerCase() || digits(a.tag).replace(/^0+/, '') === n.replace(/^0+/, ''))) || (n.length > 6 ? S.animals.find((a) => digits(a.sisbov) === n) : null); };
      const rows = []; const miss = []; const seen = new Set();
      text.split(/\r?\n/).forEach((line) => {
        const cells = line.split(/[;,\t]/).map((c) => c.trim()).filter(Boolean);
        if (cells.length < 2) return;
        const kg = cells.slice(1).map((c) => Number(c.replace(/\s/g, '').replace(',', '.'))).find((n) => Number.isFinite(n) && n > 5 && n < 2000);
        if (!kg) return;
        const a = find(cells[0]);
        if (!a) { miss.push(cells[0]); return; }
        if (seen.has(a.id)) return;
        seen.add(a.id); rows.push({ animal_id: a.id, kg: String(kg).replace('.', ','), tag: a.tag || a.sisbov });
      });
      if (!rows.length) { toast(miss.length ? `Nenhum brinco do arquivo está no rebanho (ex.: ${miss[0]}).` : 'Não achei brinco e peso nas linhas do arquivo.'); return; }
      const d = dr({ title: 'Importar pesagens da balança', sub: `${f.name} · ${rows.length} ${rows.length === 1 ? 'pesagem' : 'pesagens'}`, icon: 'upload', size: 'xl', bodyClass: 'pk-db-flush',
        body: `<div class="pk-msplit"><div class="pk-mform"><section class="pk-msec"><div class="pk-g2">${field('Data da pesagem', `<input class="pk-in" type="date" name="date" value="${esc(today)}" max="${esc(today)}">`)}<div></div></div></section>
          <section class="pk-msec"><div class="pk-mst">${ic('scale', 15)}Pesagens do arquivo</div><div class="pkt-pairs">${rows.slice(0, 200).map((r, i) => `<div class="pkt-pr"><span class="n">${i + 1}</span><span class="vis">${esc(r.tag)}</span>${ARW}<span>${esc(r.kg)} kg</span></div>`).join('')}</div>
          ${miss.length ? `<div class="pk-note t-warn" style="margin-top:10px">${ic('alert')}<span>${miss.length} ${miss.length === 1 ? 'linha ficou' : 'linhas ficaram'} de fora: brinco que não está no rebanho (${esc(miss.slice(0, 4).join(', '))}${miss.length > 4 ? '…' : ''}).</span></div>` : ''}</section>
          <p class="pk-err" data-pk-err role="alert"></p></div><aside class="pk-mimp" aria-live="polite"><div data-pk-impact></div></aside></div>`,
        foot: `<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-ok disabled>${ic('check', 16)} Gravar pesagens</button>` });
      livePreview(d, '/pecuaria/curral/conferir', () => ({ date: $('[name=date]', d).value, actions: ['pesar'], corral: 'Arquivo da balança', rows: rows.map((r) => ({ animal_id: r.animal_id, kg: r.kg })) }),
        (res) => { closeDrawer(); const dv = S.devices[sel]; if (dv) api('/pecuaria/equipamentos/leitura', { id: dv.id, value: f.name, count: rows.length }).catch(() => {}); reloadWith(res.message); });
      d.dispatchEvent(new Event('pk-refresh'));
    }

    function openAdd() {
      let kind = 'bastao';
      let link = 'teclado';
      const LK = { bastao: [{ key: 'teclado', label: 'Modo teclado', sub: 'qualquer navegador, até iPhone' }, { key: 'bluetooth', label: 'Bluetooth', sub: 'Chrome ou Edge no computador' }, { key: 'usb', label: 'Cabo USB', sub: 'Chrome ou Edge no computador' }],
        balanca: [{ key: 'usb', label: 'Cabo USB ou serial', sub: 'Chrome ou Edge no computador' }, { key: 'bluetooth', label: 'Bluetooth', sub: 'pareada no computador' }, { key: 'manual', label: 'Digitar o peso', sub: 'qualquer balança' }],
        arquivo: [{ key: 'arquivo', label: 'Por arquivo', sub: 'CSV ou TXT exportado pela balança' }] };
      const types = () => `<div class="pkt-types">${[['bastao', 'signal', 'Bastão leitor', 'lê o brinco eletrônico'], ['balanca', 'scale', 'Balança', 'manda o peso sozinha'], ['arquivo', 'upload', 'Arquivo da balança', 'pesagens guardadas']].map(([k, i, l, s]) => `<button type="button" class="pkt-type${k === kind ? ' is-on' : ''}" data-tk="${k}" aria-pressed="${k === kind}"><span class="pkc-ico ${k === 'balanca' ? 't-info' : k === 'bastao' ? 't-green' : 't-mute'}">${ic(i, 18)}</span><b>${l}</b><small>${s}</small></button>`).join('')}</div>`;
      const tips = { teclado: 'Pareie o bastão no celular ou computador como teclado (veja o manual dele). No curral, clique no campo do brinco e encoste o bastão.', bluetooth: 'Pareie o equipamento no computador primeiro; depois, no curral, clique em Ligar e escolha a porta dele.', usb: 'Ligue o cabo no computador. No curral, clique em Ligar e escolha a porta do equipamento.', manual: 'No curral você digita o peso que aparece no visor.', arquivo: 'Depois de salvar, envie o arquivo aqui mesmo: cada linha com o brinco e o peso.' };
      const d = dr({ title: 'Adicionar equipamento', sub: 'Bastão, balança ou arquivo da balança', icon: 'plug', size: 'xl', bodyClass: 'pk-db-flush',
        body: `<div class="pk-msplit"><div class="pk-mform"><section class="pk-msec"><div class="pk-mst">${ic('plug', 15)}O que é</div><div data-types>${types()}</div></section>
          <section class="pk-msec"><div class="pk-mst">${ic('link', 15)}Como liga</div><div data-links>${choice('lk', LK[kind], link)}</div></section>
          <section class="pk-msec"><div class="pk-g2">${field('Nome', '<input class="pk-in" name="name" maxlength="80" placeholder="Ex.: Bastão do curral">')}<div data-secbox hidden>${field('Peso estável por', '<span class="pks-pct"><input class="pk-in" inputmode="numeric" name="secs" value="2" maxlength="2"><i>segundos</i></span>')}</div></div></section>
          <p class="pk-err" data-pk-err role="alert"></p></div>
          <aside class="pk-mimp" aria-live="polite"><div class="pk-mst">${ic('info', 15)}Como deixar pronto</div><p class="pk-muted" data-tip style="margin:0 0 12px">${tips[link]}</p>
            <div class="pk-mtip"><b>Sem equipamento também dá</b><span>No curral, o brinco e o peso podem ser digitados.</span></div></aside></div>`,
        foot: `<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-save>${ic('check', 16)} Salvar equipamento</button>` });
      const sync = () => { $('[data-tip]', d).textContent = tips[link]; $('[data-secbox]', d).hidden = !(kind === 'balanca' && link !== 'manual'); };
      d.addEventListener('click', (e) => {
        const t = e.target.closest('[data-tk]');
        if (!t) return;
        kind = t.dataset.tk; link = LK[kind][0].key;
        $('[data-types]', d).innerHTML = types(); $('[data-links]', d).innerHTML = choice('lk', LK[kind], link); sync();
      });
      pickOne(d, 'lk', (v) => { link = v; sync(); });
      $('[data-save]', d).addEventListener('click', async () => {
        try {
          const res = await api('/pecuaria/equipamentos/salvar', { kind, link, name: $('[name=name]', d).value, stable_secs: $('[name=secs]', d).value });
          closeDrawer(); reloadWith(res.message);
        } catch (err) { $('[data-pk-err]', d).textContent = err.message; }
      });
    }

    $('[data-pk-devs]').addEventListener('click', (e) => { const b = e.target.closest('[data-d]'); if (!b) return; sel = Number(b.dataset.d); drawList(); drawPanel(); toPanel(); });
    page.addEventListener('click', (e) => { if (e.target.closest('[data-pk-add]')) openAdd(); });
    $('[data-pk-panel]').addEventListener('click', (e) => {
      const b = e.target.closest('[data-after]');
      if (!b || !S.devices[sel]) return;
      $$('[data-after]').forEach((x) => { const on = x === b; x.classList.toggle('is-on', on); x.setAttribute('aria-pressed', String(on)); });
      save(S.devices[sel], { after_read: b.dataset.after });
    });
    tabs(() => {});
    drawList(); drawPanel();
  }

  if (KIND === 'rastreio') initTrace();
  if (KIND === 'equipamentos') initDevices();
})();
