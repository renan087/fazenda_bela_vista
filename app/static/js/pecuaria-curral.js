/* SiSFarm Pecuária (etapa 2): manejo no curral, pesagens, vacinas e tratamentos, e as abas novas da ficha.
 * Usa as peças de pecuaria.js (window.PK). O manejo fica guardado no navegador enquanto o gado passa no
 * tronco e só vai para o servidor no fim, com prévia (conferir) antes de gravar. */
(function () {
  'use strict';
  const P = window.PK;
  const page = document.querySelector('[data-pk-page]');
  if (!P || !page) return;
  const KIND = page.dataset.pkPage;
  const { S, esc, $, $$, api, toast, reloadWith, drawer, closeDrawer, impactHTML, livePreview, options, seg, wireSegs, segVal, animalCombo, brDate } = P;
  const today = S.today || new Date().toISOString().slice(0, 10);
  const ICON2 = {
    scale: '<path d="M6 7h12l2 13H4L6 7z"/><path d="M9 7a3 3 0 0 1 6 0"/>',
    syringe: '<path d="m18 2 4 4M17 7l3-3M19 9 8.7 19.3a2.4 2.4 0 0 1-3.4 0l-.6-.6a2.4 2.4 0 0 1 0-3.4L15 5"/><path d="m9 11 4 4M14 4l6 6"/>',
    list: '<path d="M8 6h13M8 12h13M8 18h13M3 6h.01M3 12h.01M3 18h.01"/>', tag: '<path d="M3 12V4h8l10 10-8 8z"/><circle cx="7.5" cy="8.5" r="1.5"/>',
    alert: '<path d="M12 4 2.5 20h19z"/><path d="M12 10v4M12 17h.01"/>', check: '<path d="m5 12 5 5 9-10"/>', x: '<path d="M6 6l12 12M18 6 6 18"/>',
    plus: '<path d="M12 5v14M5 12h14"/>', heart: '<path d="M12 20s-7.5-4.4-7.5-10A4.3 4.3 0 0 1 12 7.3 4.3 4.3 0 0 1 19.5 10c0 5.6-7.5 10-7.5 10z"/>',
    shield: '<path d="M12 3 4 6v6c0 4.4 3.4 8.1 8 9 4.6-.9 8-4.6 8-9V6z"/><path d="M9.5 12h5M12 9.5v5"/>', drop: '<path d="M12 3s6 6.4 6 11a6 6 0 0 1-12 0c0-4.6 6-11 6-11z"/>',
    chev: '<path d="m9 6 6 6-6 6"/>', pen: '<path d="M4 20h4L19 9l-4-4L4 16v4z"/><path d="m13.5 6.5 4 4"/>', upload: '<path d="M12 16V4M7 9l5-5 5 5"/><path d="M4 16v3a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2v-3"/>',
  };
  const ic = (n, s = 16) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${ICON2[n] || ''}</svg>`;
  const num = (v, d = 0) => Number(v).toLocaleString('pt-BR', { minimumFractionDigits: d, maximumFractionDigits: d });
  const parseBr = (v) => { let t = String(v == null ? '' : v).trim(); if (!t) return null; if (t.includes(',')) t = t.replace(/\./g, '').replace(',', '.'); const n = parseFloat(t); return Number.isFinite(n) ? n : null; };
  const days = (a, b) => Math.round((new Date(b + 'T12:00') - new Date(a + 'T12:00')) / 86400000);
  /* Máscara decimal do SiSFarm (88 → 8,8), com a quantidade de casas do campo. */
  function maskDec(el, d = 1) {
    const digits = el.value.replace(/\D/g, '').replace(/^0+(?=\d)/, '').slice(0, 7);
    el.value = digits ? (parseInt(digits, 10) / 10 ** d).toLocaleString('pt-BR', { minimumFractionDigits: d, maximumFractionDigits: d }) : '';
  }
  const onlyInt = (el) => { el.value = el.value.replace(/\D/g, '').slice(0, 5); };
  function wireMasks(root) {
    root.addEventListener('input', (e) => {
      if (e.target.matches('[data-mask="dec1"]')) maskDec(e.target, 1);
      else if (e.target.matches('[data-mask="int"]')) onlyInt(e.target);
    });
  }
  const doseText = (v, unit) => `${num(v, v % 1 ? 1 : 0)} ${unit}`;
  function doseFor(p, kg) {
    if (!p || !p.configured || !p.dose_ml) return null;
    if (p.dose_mode === 'peso') return kg && p.dose_per_kg ? Math.round((kg / p.dose_per_kg) * p.dose_ml * 10) / 10 : null;
    return Math.round(p.dose_ml * 10) / 10;
  }
  function tabs(root, first, onShow) {
    const btns = $$('[data-pk-tab]', root);
    const show = (key) => {
      btns.forEach((x) => { const on = x.dataset.pkTab === key; x.classList.toggle('is-on', on); x.setAttribute('aria-selected', String(on)); });
      $$('[data-pk-pane]', root).forEach((p) => { p.hidden = p.dataset.pkPane !== key; });
      if (onShow) onShow(key);
    };
    btns.forEach((b) => b.addEventListener('click', () => show(b.dataset.pkTab)));
    if (first) show(first);
  }

  // ------------------------------------------------------------ gráfico de linhas (peso)
  function lineChart(el, labels, series, opts = {}) {
    if (!el) return;
    const all = series.flatMap((s) => s.points.filter((p) => p != null));
    if (!all.length) { el.innerHTML = '<p class="pk-muted" style="margin:0">Sem pesagens nesse período. Pese no curral para ver a curva de cada lote.</p>'; return; }
    const W = 760; const H = opts.h || 260; const L = 44; const B = 28; const T = 12;
    let lo = Math.min(...all); let hi = Math.max(...all);
    const pad = Math.max(10, (hi - lo) * 0.15); lo = Math.max(0, Math.floor((lo - pad) / 10) * 10); hi = Math.ceil((hi + pad) / 10) * 10;
    const X = (i) => L + (labels.length < 2 ? (W - L - 16) / 2 : (i * (W - L - 24)) / (labels.length - 1));
    const Y = (v) => T + ((hi - v) * (H - B - T)) / (hi - lo || 1);
    const step = Math.max(10, Math.round((hi - lo) / 4 / 10) * 10);
    let g = '';
    for (let v = lo; v <= hi; v += step) g += `<line class="pk-cgrid" x1="${L}" x2="${W - 8}" y1="${Y(v)}" y2="${Y(v)}"/><text class="pk-caxis" x="${L - 8}" y="${Y(v) + 4}" text-anchor="end">${num(v)}</text>`;
    labels.forEach((l, i) => { g += `<text class="pk-caxis" x="${X(i)}" y="${H - 8}" text-anchor="middle">${esc(l)}</text>`; });
    series.forEach((s, k) => {
      const pts = s.points.map((v, i) => (v == null ? null : [X(i), Y(v)])).filter(Boolean);
      if (pts.length > 1) g += `<polyline class="pk-cline pk-s${k % 6}" points="${pts.map((p) => p.join(',')).join(' ')}"/>`;
      pts.forEach((p) => { g += `<circle class="pk-cdot pk-s${k % 6}" cx="${p[0]}" cy="${p[1]}" r="4"/>`; });
      const lastI = s.points.map((v, i) => (v == null ? -1 : i)).filter((i) => i >= 0).pop();
      if (lastI != null && opts.labels !== false) g += `<text class="pk-clabel pk-s${k % 6}" x="${X(lastI) + 6}" y="${Y(s.points[lastI]) - 9}" text-anchor="end">${num(s.points[lastI])} kg</text>`;
    });
    const legend = series.length > 1 ? `<div class="pk-legend">${series.map((s, k) => `<span><i class="pk-lg pk-s${k % 6}"></i>${esc(s.name)}</span>`).join('')}</div>` : '';
    el.innerHTML = `${legend}<svg viewBox="0 0 ${W} ${H}" width="100%" role="img" aria-label="${esc(opts.aria || 'Peso médio por lote')}">${g}</svg>`;
  }

  // ------------------------------------------------------------ produto: dose e carência
  const KIND_OPTS = (S.kinds && S.kinds.length ? S.kinds : [{ key: 'vacina', label: 'Vacina' }, { key: 'vermifugo', label: 'Vermífugo' }, { key: 'remedio', label: 'Remédio' }, { key: 'outro', label: 'Outro' }]).map((k) => [k.key, k.label]);
  function openProduct(p, onSaved) {
    const du = p.dose_unit || 'ml';
    const d = drawer({
      title: `Dose e carência · ${p.name}`, icon: 'syringe', size: 's', sub: 'Fica guardado para os próximos manejos. A carência vem da bula do produto.',
      body: `
        <div class="pk-field"><span class="pk-lab">O que é</span>${seg('kind', KIND_OPTS, p.kind || 'vacina')}</div>
        <div class="pk-field"><span class="pk-lab">Como vai a dose</span>${seg('mode', [['fixa', 'Igual para todos'], ['peso', 'Pelo peso do animal']], p.dose_mode || 'fixa')}</div>
        <div class="pk-g2">
          <label class="pk-field"><span class="pk-lab">Dose (${esc(du)})</span><input class="pk-in" name="dose_ml" inputmode="numeric" data-mask="dec1" value="${p.dose_ml != null ? esc(num(p.dose_ml, 1)) : ''}" placeholder="0,0"></label>
          <label class="pk-field" data-pk-perkg><span class="pk-lab">A cada (kg)</span><input class="pk-in" name="dose_per_kg" inputmode="numeric" data-mask="int" value="${p.dose_per_kg != null ? esc(Math.round(p.dose_per_kg)) : ''}" placeholder="50"></label>
        </div>
        <div class="pk-g2">
          <label class="pk-field"><span class="pk-lab">Carência de abate (dias)</span><input class="pk-in" name="withdrawal_days" inputmode="numeric" data-mask="int" value="${esc(p.withdrawal_days || '')}" placeholder="0"><span class="pk-help">0 se não tiver carência</span></label>
          <label class="pk-field"><span class="pk-lab">Reforço depois de (dias)</span><input class="pk-in" name="booster_days" inputmode="numeric" data-mask="int" value="${esc(p.booster_days || '')}" placeholder="Sem reforço"><span class="pk-help">entra sozinho no calendário</span></label>
        </div>
        <p class="pk-help" data-pk-example style="margin:0"></p>
        <p class="pk-err" data-pk-err role="alert"></p>`,
      foot: '<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-save>Salvar</button>',
    });
    wireSegs(d);
    wireMasks(d);
    const sync = () => {
      const byKg = segVal(d, 'mode') === 'peso';
      $('[data-pk-perkg]', d).hidden = !byKg;
      const dose = parseBr($('[name=dose_ml]', d).value); const per = parseBr($('[name=dose_per_kg]', d).value);
      $('[data-pk-example]', d).textContent = byKg && dose && per ? `Ex.: um boi de 450 kg leva ${doseText(Math.round((450 / per) * dose * 10) / 10, du)}.` : '';
    };
    d.addEventListener('input', sync); d.addEventListener('change', sync); sync();
    $('[data-pk-save]', d).addEventListener('click', async (e) => {
      const btn = e.currentTarget; btn.disabled = true;
      try {
        const res = await api('/pecuaria/sanidade/produto', {
          input_id: p.input_id, kind: segVal(d, 'kind'), dose_mode: segVal(d, 'mode'), dose_ml: $('[name=dose_ml]', d).value,
          dose_per_kg: $('[name=dose_per_kg]', d).value, withdrawal_days: $('[name=withdrawal_days]', d).value, booster_days: $('[name=booster_days]', d).value,
        });
        closeDrawer();
        toast(res.message);
        if (onSaved) onSaved(res.product);
      } catch (err) { $('[data-pk-err]', d).textContent = err.message; btn.disabled = false; }
    });
  }

  function productsHTML(list, action) {
    if (!list.length) return '<div class="pk-empty"><p>Nenhum produto com saldo no estoque desta fazenda. Lance a compra da vacina ou do remédio em Insumos e ele aparece aqui.</p><div class="pk-acts"><a class="sf-btn sf-btn-secondary" href="/insumos/comprados/nova">Lançar compra</a></div></div>';
    return list.map((p) => `<div class="pk-prod${p.configured ? '' : ' is-new'}" data-input="${p.input_id}">
        <span class="pk-kind-ic ${p.kind === 'vacina' ? 't-info' : p.kind === 'vermifugo' ? 't-ok' : p.kind === 'remedio' ? 't-err' : 't-mute'}">${ic('syringe')}</span>
        <span class="pk-prod-t"><b>${esc(p.name)}</b><span>${esc(p.how)}</span></span>
        <span class="pk-pill ${p.available > 0 ? 't-mute' : 't-err'}">${p.available > 0 ? 'tem ' + esc(p.available_text) : 'sem saldo'}</span>
        ${action(p)}</div>`).join('');
  }

  // ------------------------------------------------------------ registrar aplicação (fora do curral)
  function openApply(ctx = {}) {
    const prods = (S.products || []).filter((p) => p.configured);
    const lots = (S.lots || []).filter((l) => l.heads);
    const d = drawer({
      title: 'Registrar aplicação', icon: 'syringe', size: 'm', sub: 'Para algo rápido fora do curral. Nada é gravado antes de você conferir.',
      body: `
        <label class="pk-field"><span class="pk-lab">Produto do estoque</span><select class="pk-in" name="input_id">${prods.length ? prods.map((p) => `<option value="${p.input_id}"${String(p.input_id) === String(ctx.input_id) ? ' selected' : ''}>${esc(p.name)} · tem ${esc(p.available_text)}</option>`).join('') : '<option value="">Nenhum produto com dose cadastrada</option>'}</select>
          <span class="pk-help" data-pk-how></span></label>
        ${ctx.animal_id ? `<input type="hidden" name="animal_id" value="${ctx.animal_id}"><div class="pk-field"><span class="pk-lab">Animal</span><div class="pk-in" style="display:flex;align-items:center">${esc(ctx.who || '')}</div></div>`
          : `<div class="pk-field"><span class="pk-lab">Em quem</span>${seg('who', [['animal', 'Um animal'], ['lote', 'Um lote inteiro']], 'animal')}</div>
        <div class="pk-field pk-combo" data-pk-combo="animal" data-pk-whobox="animal"><span class="pk-lab">Brinco</span><input class="pk-in" type="text" autocomplete="off" placeholder="Digite o brinco"></div>
        <label class="pk-field" data-pk-whobox="lote" hidden><span class="pk-lab">Lote</span><select class="pk-in" name="lot_id">${options(lots.map((l) => ({ id: l.id, name: `${l.name} · ${l.heads} cab.` })), '', 'Escolha o lote')}</select></label>`}
        <div class="pk-g2">
          <label class="pk-field"><span class="pk-lab">Dose por animal</span><input class="pk-in" name="dose" inputmode="numeric" data-mask="dec1" placeholder="Pelo cadastro"><span class="pk-help">deixe vazio para usar a do cadastro</span></label>
          <label class="pk-field"><span class="pk-lab">Data</span><input class="pk-in" type="date" name="date" max="${today}" value="${today}"></label>
        </div>
        <label class="pk-field"><span class="pk-lab">Motivo</span><input class="pk-in" name="reason" maxlength="160" placeholder="Ex.: mancando, bicheira"></label>
        <div data-pk-impact></div><p class="pk-err" data-pk-err role="alert"></p>
        ${(S.products || []).some((p) => !p.configured) ? '<button type="button" class="pk-link" data-pk-cfg style="border:0;background:none;padding:0;text-align:left;cursor:pointer">Outro produto do estoque? Diga a dose e a carência dele</button>' : ''}`,
      foot: '<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-ok disabled>Confirmar</button>',
    });
    wireSegs(d); wireMasks(d);
    animalCombo(d, 'animal');
    const how = () => { const p = prods.find((x) => String(x.input_id) === $('[name=input_id]', d).value); $('[data-pk-how]', d).textContent = p ? p.how : ''; };
    $('[name=input_id]', d).addEventListener('change', how); how();
    d.addEventListener('change', () => { const w = segVal(d, 'who'); $$('[data-pk-whobox]', d).forEach((b) => { b.hidden = w && b.dataset.pkWhobox !== w; }); });
    const cfg = $('[data-pk-cfg]', d);
    if (cfg) cfg.addEventListener('click', () => openPicker((p) => { S.products = S.products.map((x) => (x.input_id === p.input_id ? p : x)); openApply({ ...ctx, input_id: p.input_id }); }, true));
    livePreview(d, '/pecuaria/sanidade/aplicar', () => {
      const body = { input_id: $('[name=input_id]', d).value, dose: $('[name=dose]', d).value, date: $('[name=date]', d).value, reason: $('[name=reason]', d).value };
      if (!body.input_id) throw new Error('Cadastre a dose e a carência de um produto do estoque primeiro.');
      if (ctx.animal_id) return { ...body, animal_ids: [ctx.animal_id] };
      if (segVal(d, 'who') === 'lote') { const l = $('[name=lot_id]', d).value; return l ? { ...body, lot_id: l } : null; }
      const id = ($('[data-pk-combo="animal"]', d) || {}).dataset.id;
      return id ? { ...body, animal_ids: [id] } : null;
    }, (res) => reloadWith(res.message));
  }

  /* Lista de produtos do estoque para escolher (e cadastrar a dose de quem ainda não tem). */
  function openPicker(onPick, onlyConfigure) {
    const d = drawer({
      title: onlyConfigure ? 'Produtos do estoque' : 'Escolher do estoque', icon: 'box', size: 'm', sub: 'Só aparecem produtos com saldo nesta fazenda.',
      body: '<div class="pk-search" style="margin:0;width:100%"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="11" cy="11" r="7"/><path d="m20 20-3.5-3.5"/></svg><input class="pk-in" type="search" placeholder="Buscar produto" data-pk-q></div><div class="pk-prodlist" data-pk-list></div>',
      foot: '<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Fechar</button>',
    });
    const draw = () => {
      const q = $('[data-pk-q]', d).value.trim().toLowerCase();
      const list = (S.products || []).filter((p) => !q || p.name.toLowerCase().includes(q));
      $('[data-pk-list]', d).innerHTML = productsHTML(list, (p) => (p.configured && !onlyConfigure
        ? `<button type="button" class="sf-btn sf-btn-primary sf-btn-sm" data-use="${p.input_id}">Usar</button>`
        : `<button type="button" class="sf-btn sf-btn-secondary sf-btn-sm" data-cfg="${p.input_id}">${p.configured ? 'Editar dose' : 'Dizer dose'}</button>`));
    };
    $('[data-pk-q]', d).addEventListener('input', draw);
    $('[data-pk-list]', d).addEventListener('click', (e) => {
      const use = e.target.closest('[data-use]'); const cfg = e.target.closest('[data-cfg]');
      if (use) { closeDrawer(); onPick((S.products || []).find((p) => String(p.input_id) === use.dataset.use)); }
      if (cfg) {
        const p = (S.products || []).find((x) => String(x.input_id) === cfg.dataset.cfg);
        openProduct(p, (saved) => { S.products = (S.products || []).map((x) => (x.input_id === saved.input_id ? saved : x)); onPick(saved); });
      }
    });
    draw();
  }

  // ------------------------------------------------------------ peso avulso
  function openWeight(ctx = {}) {
    const d = drawer({
      title: 'Peso de um animal', icon: 'scale', size: 's', sub: 'Para pesar um animal fora do manejo do lote.',
      body: `${ctx.animal_id ? `<div class="pk-field"><span class="pk-lab">Animal</span><div class="pk-in" style="display:flex;align-items:center">${esc(ctx.who || '')}</div></div>`
        : '<div class="pk-field pk-combo" data-pk-combo="animal"><span class="pk-lab">Brinco</span><input class="pk-in" type="text" autocomplete="off" placeholder="Digite o brinco"></div>'}
        <div class="pk-g2">
          <label class="pk-field"><span class="pk-lab">Peso (kg)</span><input class="pk-in" name="kg" inputmode="numeric" data-mask="int" placeholder="0"></label>
          <label class="pk-field"><span class="pk-lab">Data</span><input class="pk-in" type="date" name="date" max="${today}" value="${today}"></label>
        </div>
        <div data-pk-impact></div><p class="pk-err" data-pk-err role="alert"></p>`,
      foot: '<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-ok disabled>Confirmar</button>',
    });
    wireMasks(d);
    animalCombo(d, 'animal');
    livePreview(d, '/pecuaria/pesagens/registrar', () => {
      const id = ctx.animal_id || ($('[data-pk-combo="animal"]', d) || {}).dataset.id;
      const kg = $('[name=kg]', d).value;
      return id && kg ? { animal_id: id, kg, date: $('[name=date]', d).value } : null;
    }, (res) => reloadWith(res.message));
  }

  // ------------------------------------------------------------ MANEJO NO CURRAL
  function initCorral() {
    const KEY = `pk-curral-${S.farm.id}`;
    const animals = S.animals || [];
    const byId = new Map(animals.map((a) => [a.id, a]));
    const lotName = new Map((S.lots || []).map((l) => [l.id, l.name]));
    const prodById = () => new Map((S.products || []).map((p) => [p.input_id, p]));
    const QUEUE = S.queue || [];
    const DONE = S.done || [];
    const ACT_IC = { pesar: ['scale', 't-green', 'Peso e ganho por dia'], vacinar: ['syringe', 't-info', 'Vacina do estoque'],
      vermifugar: ['drop', 't-ok', 'Dose pelo peso do animal'], medicar: ['syringe', 't-err', 'Só em quem precisa'],
      brucelose: ['shield', 't-pink', 'Bezerras de 3 a 8 meses'], contar: ['list', 't-mute', 'Confere quem está no lote'],
      lote: ['tag', 't-warn', 'Apartar na saída'], protocolo: ['syringe', 't-warn', 'Implante e hormônios da IATF'],
      inseminar: ['heart', 't-pink', 'Sêmen e escore corporal'], diagnostico: ['heart', 't-pink', 'Prenhe, vazia ou duvidosa'],
      desmama: ['scale', 't-green', 'Bezerros: peso e separação'], brincar: ['tag', 't-info', 'Brinco eletrônico lido no tronco'] };
    const KIND_IC = { vacina: ['syringe', 't-info'], vermifugo: ['drop', 't-ok'], remedio: ['syringe', 't-err'] };
    const STOCK_FACTOR = { l: 1000, lt: 1000, litro: 1000, litros: 1000, kg: 1000 };
    const plural = (n, one, many) => `${num(n)} ${n === 1 ? one : many}`;
    let st = load() || fresh();
    let cur = null; // animal no tronco
    function fresh() { return { step: 1, plan: { lots: [], date: today, corral: localStorage.getItem('pk-curral-nome') || '', actions: ['pesar'], inputs: [], protocol_id: null, step: null }, rows: [] }; }
    function load() { try { return JSON.parse(localStorage.getItem(KEY) || 'null'); } catch (e) { return null; } }
    function save() { try { localStorage.setItem(KEY, JSON.stringify(st)); } catch (e) { /* sem espaço */ } }
    function clear() { try { localStorage.removeItem(KEY); } catch (e) { /* nada */ } }
    const has = (a) => st.plan.actions.includes(a);
    const chosen = () => st.plan.inputs.map((i) => prodById().get(i)).filter(Boolean);
    const inLots = (a) => !st.plan.lots.length || st.plan.lots.includes(a.lot_id || 0);
    const total = () => (st.plan.lots.length ? animals.filter(inLots).length : 0);
    const inProgress = () => st.rows.length > 0;
    const askDiscard = async () => {
      const text = `Os ${plural(st.rows.length, 'animal já passado', 'animais já passados')} saem da lista. Nada foi gravado no sistema.`;
      return window.sfConfirm ? window.sfConfirm({ title: 'Descartar o manejo em andamento?', text, ok: 'Descartar' }) : window.confirm(`Descartar o manejo em andamento? ${text}`);
    };

    // ============ painel do curral
    let tab = new URLSearchParams(window.location.search).get('aba') === 'feitos' ? 'feitos' : 'fila';
    let selQ = -1; let selD = -1;
    const isoMinus = (iso, n) => { const d = new Date(iso + 'T12:00'); d.setDate(d.getDate() - n); return d.toISOString().slice(0, 10); };
    function setTab(t) {
      tab = t;
      $$('[data-pk-tab]').forEach((b) => { const on = b.dataset.pkTab === t; b.classList.toggle('is-on', on); b.setAttribute('aria-selected', String(on)); });
      $$('[data-pk-pane]').forEach((x) => { x.hidden = x.dataset.pkPane !== t; });
      filter();
    }
    function filter() {
      const q = $('[data-pk-qf]').value.trim().toLowerCase(); const h = Number($('[data-pk-qh]').value);
      const showQ = $$('[data-q]').filter((b) => { const ok = (!q || b.dataset.text.includes(q)) && Number(b.dataset.days) <= h; b.hidden = !ok; return ok; });
      $('[data-pk-qempty]').hidden = showQ.length > 0;
      const dq = $('[data-pk-df]').value.trim().toLowerCase(); const dh = Number($('[data-pk-dh]').value); const lim = dh ? isoMinus(today, dh) : '';
      const months = new Set();
      const showD = $$('[data-d]').filter((b) => { const ok = (!dq || b.dataset.text.includes(dq)) && (!lim || b.dataset.iso >= lim); b.hidden = !ok; if (ok) months.add(b.dataset.month); return ok; });
      $$('.pkc-day').forEach((d) => { d.hidden = !months.has(d.dataset.month); });
      $('[data-pk-dempty]').hidden = showD.length > 0;
      if (!showQ.some((b) => Number(b.dataset.q) === selQ)) selQ = showQ.length ? Number(showQ[0].dataset.q) : -1;
      if (!showD.some((b) => Number(b.dataset.d) === selD)) selD = showD.length ? Number(showD[0].dataset.d) : -1;
      drawPanel();
    }
    const dueRow = (w) => `<div class="pkc-due"><span class="pkc-ico ${esc('t-' + w.tone)}">${ic(w.icon, 16)}</span><div><b>${esc(w.label)}</b><span>${esc(w.desc)}</span></div><em class="${w.due_text.startsWith('atrasado') ? 'is-late' : ''}">${esc(w.due_text)}</em></div>`;
    function queuePanel(q) {
      const bars = q.bars.length ? `<div class="pkc-chart">${q.bars.map((x, i) => `<div title="${esc(num(x.kg))} kg"><i style="height:${x.pct}%"${i === q.bars.length - 1 ? ' class="is-last"' : ''}></i><small>${esc(x.label)}</small></div>`).join('')}</div>`
        : '<p class="pk-muted" style="margin:0">Este lote ainda não tem pesagens.</p>';
      return `<div class="pkc-ph2"><small>Lote selecionado</small><h2>${esc(q.name)}</h2><p>${esc(q.sub)}${q.last !== '—' ? ` · última pesagem em ${esc(q.last)}` : ''}</p></div>
        <div class="pkc-ps"><h3>Por que precisa passar</h3>${q.why.map(dueRow).join('')}</div>
        <div class="pkc-ps"><h3>Peso médio do lote</h3>${bars}
          <div class="pkc-mini"><div><small>Último peso</small><b>${esc(q.avg)}</b></div><div><small>Ganho/dia</small><b class="pk-g-${esc(q.gmd_tone || 'none')}">${esc(q.gmd)}</b></div><div><small>Previsto hoje</small><b>${esc(q.prev)}</b></div></div>
          ${q.carence ? `<p class="pkc-carence">${ic('alert', 14)}${plural(q.carence, 'animal está', 'animais estão')} em carência para abate.</p>` : ''}</div>
        <div class="pkc-pf2"><button type="button" class="sf-btn sf-btn-primary" data-pk-planq>${ic('plus')}Planejar manejo deste lote</button><span>Já abre com o lote e o que ele precisa marcados.</span></div>`;
    }
    function donePanel(d) {
      const bins = d.bins.length ? `<div class="pkc-ps"><h3>Como ficou o peso</h3><div class="pkc-dist">${d.bins.map((b) => `<div><span>${esc(b.label)}</span><i style="width:${Math.max(4, b.pct)}%"></i><em>${b.n}</em></div>`).join('')}</div></div>` : '';
      const rows = d.rows.length ? d.rows.map((r) => `<div class="pkc-due"><span class="pkc-ico ${esc('t-' + r.tone)}">${ic(r.icon, 16)}</span><div><b>${esc(r.label)}</b><span>${esc(r.desc)}</span></div><em class="${r.alert ? 'is-late' : ''}">${esc(r.value)}</em></div>`).join('')
        : `<p class="pk-muted" style="margin:0">${esc(d.kg === 'só contagem' ? 'Só contagem: ' + d.heads_text + ' conferidos.' : 'Sem pesagem nem aplicação neste manejo.')}</p>`;
      return `<div class="pkc-ph2"><small>Manejo de ${esc(d.date)}</small><h2>${esc(d.title)}</h2><p>${esc(d.heads_text)}${d.corral ? ' · ' + esc(d.corral) : ''} · registrado por ${esc(d.user)}</p></div>
        <div class="pkc-ps"><div class="pkc-mini"><div><small>Peso médio</small><b>${esc(d.avg)}</b></div><div><small>Ganho/dia</small><b class="pk-g-${esc(d.gmd === '—' ? 'none' : d.gmd_tone)}">${esc(d.gmd)}</b></div><div><small>Custo</small><b>${esc(d.cost)}</b></div></div></div>
        ${bins}<div class="pkc-ps"><h3>O que foi feito</h3>${rows}</div>
        <div class="pkc-pf2 is-row"><a class="sf-btn sf-btn-secondary" href="/pecuaria/pesagens">${ic('scale', 15)}Ver pesagens</a><a class="sf-btn sf-btn-secondary" href="/pecuaria/sanidade">${ic('syringe', 15)}Ver sanidade</a></div>`;
    }
    function drawPanel() {
      $$('[data-q]').forEach((b) => b.classList.toggle('is-sel', Number(b.dataset.q) === selQ));
      $$('[data-d]').forEach((b) => b.classList.toggle('is-sel', Number(b.dataset.d) === selD));
      const box = $('[data-pk-panel]');
      const item = tab === 'fila' ? QUEUE[selQ] : DONE[selD];
      box.innerHTML = item ? (tab === 'fila' ? queuePanel(item) : donePanel(item))
        : `<div class="pkc-panempty"><span class="pkc-ico t-mute">${ic(tab === 'fila' ? 'check' : 'list', 18)}</span><b>${tab === 'fila' ? 'Nada para planejar agora' : 'Escolha um manejo'}</b><p>${tab === 'fila' ? 'Quando um lote precisar passar no tronco, ele aparece aqui com o motivo.' : 'Toque num manejo da lista para ver o resultado.'}</p><button type="button" class="sf-btn sf-btn-primary" data-pk-new>${ic('plus')}Novo manejo</button></div>`;
      box.classList.remove('pk-fade'); void box.offsetWidth; box.classList.add('pk-fade');
    }
    $$('[data-pk-tab]').forEach((b) => b.addEventListener('click', () => setTab(b.dataset.pkTab)));
    ['[data-pk-qf]', '[data-pk-df]'].forEach((k) => $(k).addEventListener('input', filter));
    ['[data-pk-qh]', '[data-pk-dh]'].forEach((k) => $(k).addEventListener('change', filter));
    const narrow = () => window.matchMedia('(max-width: 1023px)').matches;
    $('[data-pk-qlist]').addEventListener('click', (e) => { const b = e.target.closest('[data-q]'); if (!b) return; selQ = Number(b.dataset.q); drawPanel(); if (narrow()) $('[data-pk-panel]').scrollIntoView({ behavior: P.reduce ? 'auto' : 'smooth', block: 'start' }); });
    $('[data-pk-dlist]').addEventListener('click', (e) => { const b = e.target.closest('[data-d]'); if (!b) return; selD = Number(b.dataset.d); drawPanel(); if (narrow()) $('[data-pk-panel]').scrollIntoView({ behavior: P.reduce ? 'auto' : 'smooth', block: 'start' }); });
    page.addEventListener('click', (e) => {
      if (e.target.closest('[data-pk-new]')) startPlan(null);
      if (e.target.closest('[data-pk-planq]')) startPlan(QUEUE[selQ]);
    });
    async function startPlan(q) {
      if (inProgress()) {
        if (!(await askDiscard())) return;
      }
      st = fresh();
      if (q) {
        st.plan.lots = q.lots ? q.lots.slice() : [q.id];
        st.plan.actions = q.acts.length ? q.acts.slice() : ['pesar'];
        st.plan.inputs = (q.inputs || []).filter((i) => prodById().has(i));
        if (q.protocol_id) { st.plan.protocol_id = q.protocol_id; st.plan.step = q.step; }
      }
      save(); drawPlan(); go(1);
    }
    function drawLive() {
      const box = $('[data-pk-live]');
      if (!inProgress()) { box.hidden = true; box.innerHTML = ''; return; }
      const names = st.plan.lots.map((id) => lotName.get(id) || (id === 0 ? 'Animais avulsos' : '')).filter(Boolean);
      const acts = st.plan.actions.map((k) => ((S.actions || []).find((a) => a.key === k) || {}).label).filter(Boolean).join(', ').toLowerCase();
      const tot = total(); const n = st.rows.filter((r) => { const a = byId.get(r.animal_id); return a && inLots(a); }).length;
      box.hidden = false;
      box.innerHTML = `<span class="pkc-pulse">${ic('scale', 20)}</span><div class="pkc-livet"><b>Manejo em andamento${names.length ? ' · ' + esc(names.join(' e ')) : ''}</b><span>${esc(brDate(st.plan.date))}${acts ? ' · ' + esc(acts) : ''} · guardado neste aparelho</span></div>
        <div class="pkc-lbar" aria-hidden="true"><i style="width:${tot ? Math.min(100, Math.round(n / tot * 100)) : 100}%"></i></div><span class="pkc-ln">${num(st.rows.length)}${tot ? ` <small>de ${num(tot)}</small>` : ' <small>passaram</small>'}</span>
        <button type="button" class="sf-btn sf-btn-secondary" data-pk-drop>Descartar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-go>Continuar no tronco${ic('chev', 15)}</button>`;
    }
    $('[data-pk-live]').addEventListener('click', async (e) => {
      if (e.target.closest('[data-pk-go]')) go(st.step >= 2 ? Math.min(st.step, 3) : 2);
      if (e.target.closest('[data-pk-drop]')) { if (!(await askDiscard())) return; st = fresh(); clear(); drawLive(); toast('Manejo em andamento descartado.'); }
    });

    // ============ passo 1: planejar
    function stockNeed(p, n) {
      const sel = animals.filter(inLots).map((a) => a.kg).filter(Boolean);
      const avg = sel.length ? sel.reduce((t, x) => t + x, 0) / sel.length : null;
      const each = doseFor(p, avg);
      if (each == null || !n) return null;
      const need = each * n; const have = p.available * (STOCK_FACTOR[String(p.unit || '').toLowerCase()] || 1);
      return { text: `${p.dose_mode === 'peso' ? '~' : ''}${num(need, need % 1 ? 1 : 0)} ${p.dose_unit}`, short: need > have + 1e-6, cover: each ? Math.floor(have / each) : 0 };
    }
    function drawPlan() {
      const lots = S.lots || [];
      $('[data-pk-lots]').innerHTML = lots.length ? lots.map((l) => { const on = st.plan.lots.includes(l.id);
        return `<button type="button" class="pkc-lot${on ? ' is-on' : ''}${l.heads ? '' : ' is-off'}" data-lot="${l.id}" aria-pressed="${on}"><span class="pkc-chk">${ic('check', 13)}</span><b>${esc(l.name)}</b><span>${esc(l.pasture || 'Sem pasto')}</span><strong>${num(l.heads)}<u>${l.heads === 1 ? 'cabeça' : 'cabeças'}</u></strong></button>`; }).join('')
        : '<p class="pk-muted" style="margin:0">Nenhum lote ainda. Sem lote, qualquer animal pode passar.</p>';
      $('[data-pk-actions]').innerHTML = (S.actions || []).map((a) => { const [icon, tone, sub] = ACT_IC[a.key] || ['list', 't-mute', '']; const on = has(a.key);
        return `<button type="button" class="pkc-do${on ? ' is-on' : ''}" data-act="${a.key}" aria-pressed="${on}"><span class="pkc-chk">${ic('check', 13)}</span><span class="pkc-ico ${tone}">${ic(icon, 18)}</span><span class="pkc-dot"><b>${esc(a.label)}</b><small>${esc(sub)}</small></span></button>`; }).join('');
      const needs = ['vacinar', 'vermifugar', 'medicar', 'brucelose', 'protocolo'].some(has);
      $('[data-pk-prodbox]').hidden = !needs;
      $('[data-pk-b19]').hidden = !has('brucelose');
      const n = total();
      $('[data-pk-chosen]').innerHTML = chosen().map((p) => { const [icon, tone] = KIND_IC[p.kind] || ['syringe', 't-mute']; const need = stockNeed(p, n);
        return `<div class="pkc-prod"><span class="pkc-ico ${tone}">${ic(icon, 17)}</span><div><b>${esc(p.name)}</b><small>${esc(p.how)}</small></div>
          <div class="pkc-need">${need ? `precisa <b>${esc(need.text)}</b><br>` : ''}<span class="${p.available > 0 ? (need && need.short ? 'is-warn' : '') : 'is-late'}">${p.available > 0 ? 'tem ' + esc(p.available_text) : 'sem saldo'}</span></div>
          <button type="button" class="pk-x" style="margin:0" data-rm="${p.input_id}" aria-label="Tirar ${esc(p.name)}">${ic('x', 18)}</button></div>`; }).join('');
      $('[data-pk-date]').value = st.plan.date;
      $('[data-pk-corral]').value = st.plan.corral || '';
      // resumo
      const nl = st.plan.lots.length;
      const lines = st.plan.actions.map((k) => { const [icon, tone] = ACT_IC[k] || ['list', 't-mute']; const label = ((S.actions || []).find((a) => a.key === k) || {}).label || k;
        return `<div class="pkc-li"><span class="pkc-ico ${tone}">${ic(icon, 15)}</span>${esc(label)}<em>${n ? num(n) : '—'}</em></div>`; }).join('');
      const prods = chosen().map((p) => { const need = stockNeed(p, n); const [icon, tone] = KIND_IC[p.kind] || ['syringe', 't-mute'];
        return `<div class="pkc-li"><span class="pkc-ico ${tone}">${ic(icon, 15)}</span>${esc(p.name)}<em class="${p.available <= 0 || (need && need.short) ? 'is-warn' : 'is-ok'}">${need ? esc(need.text) : (p.available > 0 ? 'tem saldo' : 'sem saldo')}</em></div>`; }).join('');
      $('[data-pk-plansum]').innerHTML = `<div class="pkc-big"><b>${num(n)}</b><span>${nl ? `animais em ${plural(nl, 'lote', 'lotes')}` : 'escolha os lotes'}</span></div><div class="pkc-list">${lines || '<p class="pk-muted" style="margin:10px 0">Marque o que vai fazer.</p>'}${prods}</div>`;
      const warns = chosen().map((p) => ({ p, need: stockNeed(p, n) })).filter((x) => x.p.available <= 0 || (x.need && x.need.short));
      $('[data-pk-planwarn]').innerHTML = warns.map(({ p, need }) => `<div class="pk-note t-warn">${ic('alert')}<span><b>${esc(p.name)} ${p.available <= 0 ? 'está sem saldo.' : 'não dá para todos.'}</b> ${p.available <= 0 ? 'Lance a compra em Insumos antes de gravar.' : `O estoque cobre uns ${num(need.cover)} animais. Dá para seguir e o SiSFarm avisa na conferência.`}</span></div>`).join('');
    }
    $('[data-pk-lots]').addEventListener('click', (e) => { const b = e.target.closest('[data-lot]'); if (!b) return; const id = Number(b.dataset.lot);
      st.plan.lots = st.plan.lots.includes(id) ? st.plan.lots.filter((x) => x !== id) : [...st.plan.lots, id]; save(); drawPlan(); });
    $('[data-pk-actions]').addEventListener('click', (e) => { const b = e.target.closest('[data-act]'); if (!b) return; const k = b.dataset.act;
      st.plan.actions = has(k) ? st.plan.actions.filter((x) => x !== k) : [...st.plan.actions, k]; save(); drawPlan(); });
    $('[data-pk-chosen]').addEventListener('click', (e) => { const b = e.target.closest('[data-rm]'); if (!b) return; st.plan.inputs = st.plan.inputs.filter((x) => String(x) !== b.dataset.rm); save(); drawPlan(); });
    $('[data-pk-pick]').addEventListener('click', () => openPicker((p) => { if (p && !st.plan.inputs.includes(p.input_id)) st.plan.inputs.push(p.input_id); save(); drawPlan(); }));
    $('[data-pk-date]').addEventListener('change', (e) => { st.plan.date = e.target.value || today; save(); });
    $('[data-pk-corral]').addEventListener('input', (e) => { st.plan.corral = e.target.value; try { localStorage.setItem('pk-curral-nome', e.target.value); } catch (x) { /* nada */ } save(); });
    $('[data-pk-start]').addEventListener('click', () => {
      const err = $('[data-pk-err1]');
      if (!st.plan.actions.length) { err.textContent = 'Marque o que vai fazer no curral.'; return; }
      if (['vacinar', 'vermifugar', 'medicar', 'brucelose'].some(has) && !chosen().length) { err.textContent = 'Escolha do estoque o produto que vai aplicar.'; return; }
      if (!st.plan.date || st.plan.date > today) { err.textContent = 'Confira a data: não pode ser depois de hoje.'; return; }
      err.textContent = '';
      go(2);
    });

    // ============ passo 2: tronco
    const tagIn = $('[data-pk-tag]'); const kgIn = $('[data-pk-kg]'); const list = $('[data-pk-taglist]');
    const norm = (t) => String(t || '').toLowerCase().replace(/^0+/, '');
    function find(q) {
      const n = norm(q);
      return animals.find((a) => a.tag && (a.tag.toLowerCase() === q.toLowerCase() || norm(a.tag) === n)) || animals.find((a) => a.sisbov && a.sisbov.replace(/\D/g, '') === q.replace(/\D/g, '') && q.replace(/\D/g, '').length > 6);
    }
    function suggest() {
      const q = tagIn.value.trim().toLowerCase();
      if (!q) { list.hidden = true; return; }
      const passed = new Set(st.rows.map((r) => r.animal_id));
      const found = animals.filter((a) => a.tag && (a.tag.toLowerCase().includes(q) || norm(a.tag).startsWith(norm(q))))
        .sort((a, b) => (inLots(b) - inLots(a)) || (passed.has(a.id) - passed.has(b.id)) || a.tag.localeCompare(b.tag)).slice(0, 8);
      list.innerHTML = found.length ? found.map((a) => `<button type="button" data-id="${a.id}">${esc(a.tag_text)}<span>${esc(a.cat_label)} · ${esc(a.lot)}${passed.has(a.id) ? ' · já passou' : ''}</span></button>`).join('') : '<button type="button" disabled>Nenhum animal com esse brinco no rebanho</button>';
      list.hidden = false;
    }
    tagIn.addEventListener('input', () => { if (cur && tagIn.value !== cur.tag_text) setCur(null, true); suggest(); });
    tagIn.addEventListener('focus', suggest);
    tagIn.addEventListener('keydown', (e) => {
      if (e.key === 'Escape' && !list.hidden) { e.stopPropagation(); list.hidden = true; }
      if (e.key !== 'Enter') return;
      e.preventDefault();
      const a = find(tagIn.value.trim()) || (() => { const bt = $$('button[data-id]', list); return bt.length === 1 ? byId.get(Number(bt[0].dataset.id)) : null; })();
      const viaReader = tagIn.value.replace(/\D/g, '').length >= 15;
      if (a) { pick(a); readerHit(viaReader); } else $('[data-pk-err2]').textContent = `Brinco ${tagIn.value.trim()} não está no rebanho. Confira o número ou cadastre o animal em Animais e lotes.`;
    });
    list.addEventListener('click', (e) => { const bt = e.target.closest('button[data-id]'); if (bt) pick(byId.get(Number(bt.dataset.id))); });
    document.addEventListener('click', (e) => { if (!$('[data-pk-tagbox]').contains(e.target)) list.hidden = true; });
    function pick(a) {
      list.hidden = true;
      const old = st.rows.find((r) => r.animal_id === a.id);
      setCur(a);
      if (old) { // já passou: volta para corrigir
        st.rows = st.rows.filter((r) => r !== old); save(); drawPassed();
        kgIn.value = old.kg || ''; $('[data-pk-note]').value = old.note || ''; $('[data-pk-apart]').value = old.to_lot_id || '';
        drawApply(old); if (old.repro) { rep = { ...freshRep(a), ...old.repro }; drawRepro(); } gain(); toast(`Corrigindo o ${a.tag_text}`);
      }
      setTimeout(() => (has('brincar') ? $('[data-pk-eid]') : has('pesar') ? kgIn : $('[data-pk-next]')).focus(), 30);
    }
    function setCur(a, keepText) {
      cur = a || null;
      $('[data-pk-err2]').textContent = '';
      if (!keepText) tagIn.value = a ? a.tag_text : '';
      const info = $('[data-pk-animalinfo]');
      $('[data-pk-tagsrc]').innerHTML = ''; $('[data-pk-kgsrc]').innerHTML = ''; kgIn.classList.remove('pkt-auto');
      if (!a) { info.hidden = true; info.innerHTML = ''; $('[data-pk-rowwarn]').innerHTML = ''; drawApply(); return; }
      info.hidden = false;
      info.innerHTML = `<span class="pkc-tagc">${esc(a.tag_text)}</span><div class="pkc-whot"><b>${esc(a.cat_label)} · ${esc(a.age)}</b><span>${esc(a.lot)} · ${a.kg ? `último peso ${num(a.kg)} kg em ${esc(brDate(a.kg_date).slice(0, 5))}` : 'sem pesagem'}</span>${a.carence ? `<span class="pkc-car">em carência até ${esc(a.carence)}</span>` : ''}${a.repro && (has('inseminar') || has('diagnostico') || has('protocolo')) ? `<span class="pkc-car" style="color:#A3366B">${esc(a.repro)}</span>` : ''}</div><div class="pkc-gain" data-pk-gain></div>`;
      const warns = [];
      if (st.plan.lots.length && !inLots(a)) warns.push(`Este animal é do lote ${a.lot}. Ele passa no manejo e continua no lote dele (para mudar, use Apartar).`);
      if ((has('inseminar') || has('diagnostico')) && a.sex !== 'F') warns.push('Macho: passa sem inseminação nem diagnóstico.');
      if (has('desmama') && a.cat !== 'bezerro') warns.push('Não é bezerro: passa sem desmama.');
      $('[data-pk-rowwarn]').innerHTML = warns.map((w) => `<div class="pk-note t-info">${ic('alert')}<span>${esc(w)}</span></div>`).join('');
      rep = freshRep(a); drawApply(); drawRepro(); gain();
    }
    // ---- reprodução no tronco: inseminar e diagnóstico de prenhez
    let rep = {};
    const prot = () => (S.breeding_protocols || []).find((x) => x.id === st.plan.protocol_id) || null;
    let lastSire = null;
    /* Na inseminação só entra sêmen (o do protocolo primeiro); touro é da monta natural. */
    function semenList() {
      const p = prot();
      const list = (S.sires || []).filter((x) => x.input_id).map((x) => ({ name: x.name, input_id: x.input_id, text: x.text }));
      if (p && p.sire && !list.some((x) => x.name === p.sire)) list.unshift({ name: p.sire, input_id: p.semen_input_id || null, text: 'do protocolo' });
      if (p && p.semen_input_id) list.sort((a, b) => (b.input_id === p.semen_input_id) - (a.input_id === p.semen_input_id));
      return list.length ? list : [{ name: 'Sêmen fora do estoque', input_id: null, text: 'registra sem baixa' }];
    }
    function freshRep(a) {
      const p = prot();
      const sire = lastSire || semenList()[0] || null;
      return { ia: !!(a && a.sex === 'F'), sire: sire ? sire.name : '', semen_input_id: sire ? sire.input_id : null, ecc: null, dg: '', source: a && a.ia_date ? 'iatf' : 'touro', gest_days: '' };
    }
    function drawRepro() {
      const box = $('[data-pk-repro]');
      const show = cur && cur.sex === 'F' && (has('inseminar') || has('diagnostico'));
      box.hidden = !show;
      if (!show) { box.innerHTML = ''; return; }
      const ecc = `<div class="pkc-l">Escore corporal (1 magra · 5 gorda)</div><div class="pkr-eccs" role="group" aria-label="Escore corporal">${['2', '2,5', '3', '3,5', '4', '4,5'].map((v) => `<button type="button" class="${rep.ecc === v ? 'is-on' : ''}" data-ecc="${v}" aria-pressed="${rep.ecc === v}">${v}</button>`).join('')}</div>`;
      let html = '';
      if (has('inseminar')) {
        const p = prot();
        const sires = semenList();
        html += `<div class="pkc-l">Inseminar com</div><div class="pkr-opts">${sires.map((x, i) => `<button type="button" class="pkr-opt${rep.ia && rep.sire === x.name ? ' is-on' : ''}" data-sire="${i}" aria-pressed="${rep.ia && rep.sire === x.name}"><b>${esc(x.name)}</b><small>${esc(x.text || '')}</small></button>`).join('')}
          <button type="button" class="pkr-opt${rep.ia ? '' : ' is-on'}" data-sire="no" aria-pressed="${!rep.ia}"><b>Não inseminar</b><small>passa sem IA</small></button></div>
          ${(S.sires || []).some((x) => x.input_id) ? '' : '<p class="pk-help" style="margin:0">Sem sêmen no estoque: a inseminação fica registrada sem baixa. Cadastre o sêmen em Insumos (unidade: dose).</p>'}`;
        box.dataset.sires = JSON.stringify(sires);
      }
      if (has('diagnostico')) {
        html += `<div class="pkc-l">Resultado do diagnóstico</div><div class="pkr-big3">${[['prenhe', 'Prenhe', cur.ia_date ? 'parto ~' + brDate(addDays(cur.ia_date, 290)).slice(0, 5) : 'vai para Partos'], ['vazia', 'Vazia', 'lista de decisão'], ['duvidosa', 'Duvidosa', 'repetir em 15 dias']].map(([k, l, sub]) => `<button type="button" class="pkr-bb${rep.dg === k ? ' is-on' : ''}" data-dg="${k}" aria-pressed="${rep.dg === k}">${l}<small>${esc(sub)}</small></button>`).join('')}</div>`;
        if (rep.dg === 'prenhe') {
          html += `<div class="pkc-l">De quem é a prenhez</div><div class="pkr-opts">${[['iatf', 'Da IATF', cur.ia_sire ? 'pai: ' + cur.ia_sire : (cur.ia_date ? 'inseminada ' + brDate(cur.ia_date).slice(0, 5) : 'sem inseminação')], ['touro', 'Do touro', 'monta natural'], ['nao_sei', 'Não sei', 'sem pai na ficha']].map(([k, l, sub]) => `<button type="button" class="pkr-opt${rep.source === k ? ' is-on' : ''}" data-src="${k}" aria-pressed="${rep.source === k}"><b>${l}</b><small>${esc(sub)}</small></button>`).join('')}</div>`
            + (rep.source !== 'iatf' ? `<label class="pk-field" style="max-width:260px"><span class="pk-lab">Dias de prenhez <em class="pk-optag">opcional</em></span><input class="pk-in" inputmode="numeric" data-gest value="${esc(rep.gest_days || '')}" placeholder="Ex.: 60"></label>` : '');
        }
      }
      box.innerHTML = html + ecc;
    }
    const addDays = (iso, n) => { const d = new Date(iso + 'T12:00'); d.setDate(d.getDate() + n); return d.toISOString().slice(0, 10); };
    $('[data-pk-repro]').addEventListener('click', (e) => {
      const box = e.currentTarget;
      const s = e.target.closest('[data-sire]');
      if (s) { if (s.dataset.sire === 'no') rep.ia = false; else { const x = JSON.parse(box.dataset.sires || '[]')[Number(s.dataset.sire)]; rep.ia = true; rep.sire = x.name; rep.semen_input_id = x.input_id || null; lastSire = { name: x.name, input_id: x.input_id || null }; } }
      const g = e.target.closest('[data-dg]'); if (g) rep.dg = g.dataset.dg;
      const src = e.target.closest('[data-src]'); if (src) rep.source = src.dataset.src;
      const ec = e.target.closest('[data-ecc]'); if (ec) rep.ecc = rep.ecc === ec.dataset.ecc ? null : ec.dataset.ecc;
      if (s || g || src || ec) drawRepro();
    });
    $('[data-pk-repro]').addEventListener('input', (e) => { if (e.target.matches('[data-gest]')) { e.target.value = e.target.value.replace(/\D/g, '').slice(0, 3); rep.gest_days = e.target.value; } });
    function gain() {
      const el = $('[data-pk-gain]');
      if (!el) return;
      const kg = parseBr(kgIn.value);
      if (!cur || !kg) { el.innerHTML = ''; return; }
      if (kg < 15 || kg > 1500) { el.innerHTML = '<strong class="pk-g-dn">Confira o peso</strong>'; return; }
      if (!cur.kg) { el.innerHTML = '<strong>1ª pesagem</strong><span>deste animal</span>'; drawApply(); return; }
      const dd = days(cur.kg_date, st.plan.date); const diff = kg - cur.kg;
      const per = dd >= 7 ? `${diff < 0 ? '−' : '+'}${num(Math.abs(diff / dd), 2)} kg/dia` : `${diff < 0 ? '−' : '+'}${num(Math.abs(diff))} kg`;
      el.innerHTML = `<strong class="pk-g-${diff < 0 ? 'dn' : 'up'}">${per}</strong><span>${diff < 0 ? '−' : '+'}${num(Math.abs(diff))} kg em ${plural(dd, 'dia', 'dias')}${diff < 0 ? ' · vale apartar e olhar' : ''}</span>`;
      drawApply();
    }
    kgIn.addEventListener('input', () => { onlyInt(kgIn); gain(); });
    kgIn.addEventListener('keydown', (e) => { if (e.key === 'Enter') { e.preventDefault(); next(); } });
    function drawApply(old) {
      const box = $('[data-pk-apply]');
      const prods = chosen();
      $('[data-pk-applybox]').hidden = !prods.length;
      const kg = parseBr(kgIn.value) || (cur && cur.kg) || null;
      const keep = old || readApply();
      box.innerHTML = prods.map((p) => {
        const checked = keep ? keep.apply.includes(p.input_id) : true;
        const auto = doseFor(p, kg);
        const manual = keep && keep.doses && keep.doses[p.input_id] != null ? keep.doses[p.input_id] : null;
        const b19 = /brucel/i.test(p.name) && cur && (cur.sex !== 'F' || cur.months == null || cur.months < 3 || cur.months > 8);
        const [icon, tone] = KIND_IC[p.kind] || ['syringe', 't-mute'];
        return `<label class="pkc-ap"><span class="dt-chk"><input type="checkbox" class="dt-check" data-ap="${p.input_id}" ${checked && !b19 ? 'checked' : ''}><span></span></span>
          <span class="pkc-ico ${tone}">${ic(icon, 16)}</span><span class="pkc-apt"><b>${esc(p.name)}</b><small>${b19 ? 'Só bezerras de 3 a 8 meses' : (auto == null && !manual ? 'sem peso para calcular: informe a dose' : esc(p.dose_mode === 'peso' ? `pelo peso${kg ? ': ' + num(kg) + ' kg' : ''}` : 'dose fixa'))}</small></span>
          <input class="pk-in pkc-dose" data-dose="${p.input_id}" inputmode="numeric" data-mask="dec1" value="${manual != null ? esc(num(manual, 1)) : (auto != null ? esc(num(auto, 1)) : '')}" aria-label="Dose de ${esc(p.name)} (${esc(p.dose_unit)})" data-auto="${manual != null ? '' : '1'}"><span class="pkc-unit">${esc(p.dose_unit)}</span></label>`;
      }).join('');
    }
    function readApply() {
      const boxes = $$('[data-ap]');
      if (!boxes.length) return null;
      const doses = {};
      $$('[data-dose]').forEach((i) => { if (!i.dataset.auto && i.value) doses[Number(i.dataset.dose)] = parseBr(i.value); });
      return { apply: boxes.filter((x) => x.checked).map((x) => Number(x.dataset.ap)), doses };
    }
    $('[data-pk-apply]').addEventListener('input', (e) => { if (e.target.matches('[data-dose]')) { maskDec(e.target, 1); e.target.dataset.auto = ''; } });
    $('[data-pk-more]').addEventListener('click', () => { const x = $('[data-pk-extra]'); x.hidden = !x.hidden; if (!x.hidden) $('[data-pk-note]').focus(); });
    $('[data-pk-apart]').innerHTML = options((S.lots || []).filter((l) => l.id), '', 'Não apartar');
    $('[data-pk-next]').addEventListener('click', next);
    // ---- equipamentos (etapa 7): bastão em modo teclado e balança pela porta serial
    const devs = S.devices || [];
    const reader = devs.find((x) => x.kind === 'bastao');
    const scaleDev = devs.find((x) => x.kind === 'balanca' && x.link !== 'manual');
    let scaleOn = false; let liveKg = null; let reads = 0; let readTimer = null;
    function drawEqs() {
      const box = $('[data-pk-eqs]');
      const chips = [];
      if (reader) chips.push(`<span class="pkt-eq"><i></i>${esc(reader.name)} ligado</span>`);
      if (scaleDev && window.PKScale && window.PKScale.supported()) {
        chips.push(`<button type="button" class="pkt-eq${scaleOn ? '' : ' off'}" data-pk-scale><i></i>${scaleOn ? `${esc(scaleDev.name)} · ${liveKg != null ? num(liveKg) + ' kg' : 'ligada'}` : `Ligar ${esc(scaleDev.name)}`}</button>`);
      }
      box.innerHTML = chips.join('');
      box.hidden = !chips.length;
    }
    function readerHit(via) {
      if (!via) return;
      $('[data-pk-tagsrc]').innerHTML = `${ic('check', 12)}lido pelo bastão`;
      if (!reader) return;
      reads += 1;
      clearTimeout(readTimer);
      readTimer = setTimeout(() => { const n = reads; reads = 0; api('/pecuaria/equipamentos/leitura', { id: reader.id, value: tagIn.value, count: n }).catch(() => {}); }, 4000);
      if (reader.after_read === 'proximo' && !has('pesar') && !has('brincar')) setTimeout(() => $('[data-pk-next]').focus(), 40);
    }
    $('[data-pk-eqs]').addEventListener('click', async (e) => {
      if (!e.target.closest('[data-pk-scale]')) return;
      if (scaleOn) { await window.PKScale.disconnect(); scaleOn = false; liveKg = null; drawEqs(); return; }
      try {
        await window.PKScale.connect({ stableSecs: scaleDev.stable_secs, onState: (s2) => { scaleOn = s2 === 'on'; drawEqs(); },
          onWeight: (w) => {
            liveKg = w.kg; drawEqs();
            if (!w.fresh || !cur || !has('pesar') || (kgIn.value && !kgIn.classList.contains('pkt-auto'))) return;
            kgIn.value = String(Math.round(w.kg)); kgIn.classList.add('pkt-auto');
            $('[data-pk-kgsrc]').innerHTML = `${ic('check', 12)}da balança · estável há ${scaleDev.stable_secs} s`;
            gain();
          } });
      } catch (err) { if (err && err.name !== 'NotFoundError') toast(err.message || 'Não deu para ligar a balança.'); }
    });
    kgIn.addEventListener('input', (e) => { if (e.isTrusted) { kgIn.classList.remove('pkt-auto'); $('[data-pk-kgsrc]').innerHTML = ''; } });
    $('[data-pk-eid]').addEventListener('keydown', (e) => { if (e.key === 'Enter') { e.preventDefault(); if (has('pesar') && !kgIn.value) kgIn.focus(); else next(); } });
    function next() {
      const err = $('[data-pk-err2]');
      if (!cur) { err.textContent = 'Digite o brinco do animal que está no tronco.'; tagIn.focus(); return; }
      const kg = parseBr(kgIn.value);
      if (kg != null && (kg < 15 || kg > 1500)) { err.textContent = 'Confira o peso.'; kgIn.focus(); return; }
      if (has('pesar') && kg == null && !err.dataset.skip) { err.textContent = 'Sem peso. Toque de novo em Gravar e próximo para passar sem pesar.'; err.dataset.skip = '1'; kgIn.focus(); return; }
      const ap = readApply() || { apply: [], doses: {} };
      const kgRef = kg || cur.kg;
      for (const iid of ap.apply) {
        const pr = prodById().get(iid);
        if (ap.doses[iid] == null && doseFor(pr, kgRef) == null) { err.textContent = `Informe a dose de ${pr.name}: sem peso para calcular.`; return; }
      }
      const eid = has('brincar') ? $('[data-pk-eid]').value.replace(/\D/g, '') : '';
      if (eid && (eid.length !== 15 || !eid.startsWith('076'))) { err.textContent = 'Confira o número oficial: 15 dígitos começando com 076.'; $('[data-pk-eid]').focus(); return; }
      if (eid && st.rows.some((r) => r.eid === eid)) { err.textContent = 'Esse número oficial já foi lido em outro animal deste manejo.'; $('[data-pk-eid]').focus(); return; }
      const female = cur.sex === 'F';
      if (has('diagnostico') && female && !rep.dg) { err.textContent = 'Escolha o resultado: Prenhe, Vazia ou Duvidosa.'; return; }
      delete err.dataset.skip;
      const doses = {};
      Object.entries(ap.doses).forEach(([k, v]) => { if (v != null) doses[k] = String(v).replace('.', ','); });
      st.rows.push({ animal_id: cur.id, eid: eid || null, kg: kg != null ? String(kg) : '', apply: ap.apply, doses, note: $('[data-pk-note]').value.trim(), to_lot_id: Number($('[data-pk-apart]').value) || null, at: Date.now(),
        repro: female && (has('inseminar') || has('diagnostico')) ? { ia: has('inseminar') && rep.ia, sire: rep.sire === 'Sêmen fora do estoque' ? '' : rep.sire, semen_input_id: rep.semen_input_id, ecc: rep.ecc ? rep.ecc.replace(',', '.') : null,
          dg: has('diagnostico') ? rep.dg : '', source: rep.source, gest_days: rep.gest_days } : null });
      save();
      kgIn.value = ''; $('[data-pk-eid]').value = ''; $('[data-pk-note]').value = ''; $('[data-pk-apart]').value = ''; $('[data-pk-extra]').hidden = true;
      setCur(null); drawPassed();
      tagIn.focus();
    }
    function rowGain(r) {
      const a = byId.get(r.animal_id); const kg = parseBr(r.kg);
      if (!a || !kg || !a.kg) return null;
      const dd = days(a.kg_date, st.plan.date);
      return dd >= 7 ? (kg - a.kg) / dd : null;
    }
    function drawPassed() {
      const rows = [...st.rows].reverse();
      const pm = prodById();
      $('[data-pk-passed]').innerHTML = rows.length ? rows.map((r, i) => { const a = byId.get(r.animal_id) || { tag_text: '?', lot: '' }; const g = rowGain(r);
        const nap = r.apply.filter((x) => pm.has(x)).length;
        const sub = [a.lot, r.to_lot_id ? `apartado → ${lotName.get(r.to_lot_id) || ''}` : (nap ? plural(nap, 'aplicação', 'aplicações') : ''), r.repro ? [r.repro.ia ? 'IA ' + (r.repro.sire || '') : '', r.repro.dg ? ({ prenhe: 'prenhe', vazia: 'vazia', duvidosa: 'duvidosa' }[r.repro.dg]) : ''].filter(Boolean).join(' · ') : '', st.plan.lots.length && a.lot_id !== undefined && !inLots(a) ? 'fora do plano' : ''].filter(Boolean).join(' · ');
        return `<div class="pkc-row${i === 0 ? ' is-new' : ''}" data-row="${r.animal_id}" role="button" tabindex="0" aria-label="Corrigir ${esc(a.tag_text)}"><span class="pkc-tg">${esc(a.tag_text)}</span><span class="pkc-rs">${esc(sub)}</span>
          <b>${r.kg ? num(parseBr(r.kg)) + ' kg' : '—'}${g != null ? `<small class="pk-g-${g < 0 ? 'dn' : 'up'}">${g < 0 ? '−' : '+'}${num(Math.abs(g), 2)}</small>` : ''}</b>
          <button type="button" class="pk-x" style="margin:0" data-del="${r.animal_id}" aria-label="Tirar ${esc(a.tag_text)} da lista">${ic('x', 16)}</button></div>`; }).join('')
        : '<p class="pkc-none">Ninguém passou ainda. Digite o brinco do primeiro animal.</p>';
      const n = st.rows.length; const tot = total();
      const inPlan = st.rows.filter((r) => { const a = byId.get(r.animal_id); return a && inLots(a); }).length;
      $('[data-pk-count]').innerHTML = tot ? `<b>${num(inPlan)}</b> de ${num(tot)}` : `<b>${num(n)}</b> passaram`;
      $('[data-pk-npassed]').textContent = plural(n, 'animal', 'animais');
      $('[data-pk-progress]').style.width = tot ? `${Math.min(100, Math.round((inPlan / tot) * 100))}%` : (n ? '100%' : '0');
      $('[data-pk-left]').textContent = tot ? (tot - inPlan > 0 ? `Faltam ${num(tot - inPlan)}` : 'Todos do lote passaram') : plural(n, 'animal', 'animais');
      const kgs = st.rows.map((r) => parseBr(r.kg)).filter(Boolean);
      const gs = st.rows.map(rowGain).filter((x) => x != null);
      const doses = st.rows.reduce((t, r) => t + r.apply.filter((x) => pm.has(x)).length, 0);
      $('[data-pk-kpis]').innerHTML = `<div><small>Peso médio</small><b>${kgs.length ? num(kgs.reduce((t, x) => t + x, 0) / kgs.length) + ' kg' : '—'}</b></div>`
        + `<div><small>Ganho/dia</small><b class="pk-g-${gs.length ? (gs.reduce((t, x) => t + x, 0) < 0 ? 'dn' : 'up') : 'none'}">${gs.length ? num(gs.reduce((t, x) => t + x, 0) / gs.length, 2) + ' kg' : '—'}</b></div>`
        + `<div><small>Doses</small><b>${num(doses)}</b></div>`;
    }
    $('[data-pk-passed]').addEventListener('click', (e) => {
      const del = e.target.closest('[data-del]');
      if (del) { e.stopPropagation(); st.rows = st.rows.filter((r) => String(r.animal_id) !== del.dataset.del); save(); drawPassed(); return; }
      const tr = e.target.closest('[data-row]');
      if (tr) pick(byId.get(Number(tr.dataset.row)));
    });
    $('[data-pk-passed]').addEventListener('keydown', (e) => { if (e.key === 'Enter' && e.target.matches('[data-row]')) pick(byId.get(Number(e.target.dataset.row))); });
    $('[data-pk-check]').addEventListener('click', () => { if (!st.rows.length) { $('[data-pk-err2]').textContent = 'Nenhum animal passou ainda.'; return; } go(3); });

    // ============ passo 3: conferir
    const payload = () => ({ date: st.plan.date, corral: st.plan.corral, lot_ids: st.plan.lots, actions: st.plan.actions, input_ids: st.plan.inputs, rows: st.rows,
      protocol_id: st.plan.protocol_id || null, step: st.plan.step == null ? null : st.plan.step });
    async function check() {
      const box = $('[data-pk-impact3]'); const err = $('[data-pk-err3]'); const ok = $('[data-pk-confirm]');
      $('[data-pk-checkwhen]').textContent = brDate(st.plan.date) + (st.plan.corral ? ` · ${st.plan.corral}` : '');
      box.innerHTML = '<p class="pk-muted">Calculando…</p>'; err.textContent = ''; ok.disabled = true;
      try {
        const res = await api('/pecuaria/curral/conferir', { ...payload(), confirm: false });
        box.innerHTML = impactHTML(res);
        const miss = res.missing || [];
        $('[data-pk-missing]').innerHTML = (miss.length ? `<h2>Falta${miss.length === 1 ? '' : 'ram'} ${plural(miss.length, 'animal', 'animais')}</h2><p>Estão no lote, mas não passaram pelo tronco. Ficam para outro dia.</p><div class="pkc-miss">${miss.slice(0, 40).map((m) => `<span title="${esc(m.cat)} · ${esc(m.kg)}">${esc(m.tag)}</span>`).join('')}${miss.length > 40 ? `<span class="is-more">+${miss.length - 40}</span>` : ''}</div>`
          : `<h2>${st.plan.lots.length ? 'Todos do lote passaram' : 'Animais avulsos'}</h2><p>${st.plan.lots.length ? 'Ninguém ficou para trás.' : 'Sem lote escolhido, não há lista de quem faltou.'}</p>`)
          + ((res.apart || []).length ? `<div class="pkc-list">${res.apart.map((x) => `<div class="pkc-li"><span class="pkc-ico t-warn">${ic('tag', 15)}</span>${esc(x.tag)}<em>${esc(x.lot)}</em></div>`).join('')}</div>` : '');
        ok.disabled = !res.ok;
        if (!res.ok) err.textContent = 'Resolva o aviso em vermelho antes de gravar (ex.: lançar a compra do produto em Insumos).';
      } catch (e) { box.innerHTML = ''; err.textContent = e.message; }
    }
    $('[data-pk-backpass]').addEventListener('click', () => go(2));
    $('[data-pk-confirm]').addEventListener('click', async (e) => {
      const btn = e.currentTarget; btn.disabled = true; const label = btn.innerHTML; btn.textContent = 'Gravando…';
      try {
        const res = await api('/pecuaria/curral/conferir', { ...payload(), confirm: true });
        clear();
        const u = new URL(window.location.href); u.searchParams.set('aba', 'feitos'); u.searchParams.delete('novo');
        reloadWith(res.message, u.pathname + u.search);
      } catch (err) { $('[data-pk-err3]').textContent = err.message; btn.disabled = false; btn.innerHTML = label; }
    });

    // ============ navegação
    function go(n) {
      const hub = n === 0;
      if (!hub) { st.step = n; save(); }
      $('[data-pk-stage="0"]').hidden = !hub;
      $('[data-pk-flow]').hidden = hub;
      $$('[data-pk-flow] [data-pk-stage]').forEach((x) => { x.hidden = Number(x.dataset.pkStage) !== n; });
      $$('[data-pk-stepdot]').forEach((x) => { const k = Number(x.dataset.pkStepdot); x.classList.toggle('is-on', k === n); x.classList.toggle('is-done', k < n); x.querySelector('i').textContent = k < n ? '✓' : String(k); });
      $('[data-pk-pause]').hidden = n < 2;
      if (hub) { drawLive(); filter(); }
      if (n === 1) drawPlan();
      if (n === 2) { $('[data-pk-eidbox]').hidden = !has('brincar'); drawEqs(); $('[data-pk-kgbox]').hidden = !has('pesar'); setCur(null); drawPassed(); setTimeout(() => tagIn.focus(), 50); }
      if (n === 3) check();
      window.scrollTo({ top: 0, behavior: P.reduce ? 'auto' : 'smooth' });
    }
    $('[data-pk-home]').addEventListener('click', () => go(0));
    $('[data-pk-pause]').addEventListener('click', () => { go(0); toast('Manejo pausado. Ficou guardado neste aparelho.'); });
    setTab(tab);
    const qs = new URLSearchParams(window.location.search);
    if (qs.get('novo') === '1') {
      const acts = (qs.get('acoes') || '').split(',').filter((k) => (S.actions || []).some((a) => a.key === k));
      const lots = (qs.get('lotes') || '').split(',').filter((x) => x !== '').map(Number).filter((x) => (S.lots || []).some((l) => l.id === x));
      if (acts.length || lots.length) {
        startPlan({ lots, acts, inputs: [], protocol_id: Number(qs.get('protocolo')) || null, step: qs.get('passo') === null ? null : Number(qs.get('passo')) });
        const u = new URL(window.location.href); ['novo', 'acoes', 'lotes', 'protocolo', 'passo'].forEach((k) => u.searchParams.delete(k)); window.history.replaceState(null, '', u.pathname + u.search);
      } else startPlan(null);
    } else go(0);
  }

  // ------------------------------------------------------------ PESAGENS
  function initWeights() {
    tabs(page, 'L');
    lineChart($('[data-pk-chart]'), S.chart.labels, S.chart.series);
    const rows = S.arows || [];
    const sortBox = $('[data-pk-sort]');
    const draw = (mode) => {
      let list = rows.filter((r) => r.gmd != null);
      if (mode === 'low') list.sort((a, b) => a.gmd - b.gmd);
      if (mode === 'high') list.sort((a, b) => b.gmd - a.gmd);
      if (mode === 'drop') list = list.filter((r) => r.gmd < 0).sort((a, b) => a.gmd - b.gmd);
      $('[data-pk-arows]').innerHTML = list.length ? list.slice(0, 200).map((r) => `<tr><td><a class="pk-tag" href="/pecuaria/animais/${r.id}">${esc(r.tag)}</a></td><td>${esc(r.lot)}</td><td class="pk-num">${esc(r.kg_text)}</td><td class="pk-num pk-hide-sm">${esc(r.date)}</td><td class="pk-num"><span class="pk-g-${r.gmd_tone || 'none'}">${esc(r.gmd_text)}</span></td></tr>`).join('')
        : `<tr><td colspan="5" class="pk-muted">${mode === 'drop' ? 'Nenhum animal perdeu peso entre as duas últimas pesagens.' : 'Precisa de duas pesagens do mesmo animal para calcular o ganho por dia.'}</td></tr>`;
    };
    sortBox.addEventListener('click', (e) => { const b = e.target.closest('[data-sort]'); if (!b) return; $$('[data-sort]', sortBox).forEach((x) => x.classList.toggle('is-on', x === b)); draw(b.dataset.sort); });
    draw('low');
    $('[data-pk-one]').addEventListener('click', () => openWeight());
    $('[data-pk-target]').addEventListener('click', openTargets);
    $('[data-pk-scale]').addEventListener('click', openScale);
  }
  function openTargets() {
    const lots = S.lots || [];
    const d = drawer({
      title: 'Meta de abate dos lotes', icon: 'target', size: 's', sub: 'Peso que o lote precisa chegar para ir para o abate. Serve para a previsão.',
      body: lots.length ? lots.map((l) => `<label class="pk-field"><span class="pk-lab">${esc(l.name)}</span><input class="pk-in" inputmode="numeric" data-mask="int" data-lot="${l.id}" value="${l.target ? Math.round(l.target) : ''}" placeholder="Ex.: 540 kg"></label>`).join('') + '<p class="pk-err" data-pk-err role="alert"></p>'
        : '<p class="pk-muted">Nenhum lote ainda.</p>',
      foot: '<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-save>Salvar metas</button>',
    });
    wireMasks(d);
    $('[data-pk-save]', d).addEventListener('click', async (e) => {
      e.currentTarget.disabled = true;
      try {
        for (const inp of $$('[data-lot]', d)) {
          const l = lots.find((x) => String(x.id) === inp.dataset.lot);
          const was = l.target ? String(Math.round(l.target)) : '';
          if (inp.value !== was) await api('/pecuaria/pesagens/meta', { lot_id: l.id, kg: inp.value });
        }
        reloadWith('Metas de abate salvas.');
      } catch (err) { $('[data-pk-err]', d).textContent = err.message; e.currentTarget.disabled = false; }
    });
  }
  function openScale() {
    const d = drawer({
      title: 'Trazer da balança', icon: 'upload', size: 'm', sub: 'Arquivo exportado da balança (CSV ou Excel) com as colunas Brinco e Peso. Data é opcional.',
      body: `<label class="pk-drop" style="min-height:160px" data-pk-drop><span class="pk-drop-ic">${ic('upload', 26)}</span><b>Escolher o arquivo</b><span class="pk-muted">CSV ou Excel, até 8 MB</span><input type="file" accept=".csv,.txt,.xlsx,.xlsm" hidden data-pk-file></label>
        <div data-pk-res></div><p class="pk-err" data-pk-err role="alert"></p>`,
      foot: '<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-ok disabled>Gravar pesagens</button>',
    });
    let rows = null;
    $('[data-pk-file]', d).addEventListener('change', async (e) => {
      const f = e.target.files[0]; if (!f) return;
      const err = $('[data-pk-err]', d); err.textContent = ''; $('[data-pk-res]', d).innerHTML = '<p class="pk-muted">Lendo…</p>';
      const fd = new FormData(); fd.append('arquivo', f);
      try {
        const res = await fetch('/pecuaria/pesagens/balanca', { method: 'POST', body: fd, credentials: 'same-origin', headers: { 'X-CSRF-Token': P.CSRF } });
        const data = await res.json();
        if (!res.ok || !data.ok) throw new Error(data.error || 'Não deu para ler o arquivo.');
        rows = data.rows;
        $('[data-pk-res]', d).innerHTML = `<div class="pk-imp"><div>Pesos encontrados<b>${data.count}</b></div><div>Peso médio<b>${esc(data.avg_text)}</b></div>${data.drops ? `<div>Perderam peso<b>${data.drops}</b></div>` : ''}</div>`
          + (data.problems.length ? `<div class="pk-note t-warn">${ic('alert')}<span>${data.problems.length} linha${data.problems.length === 1 ? '' : 's'} ficam de fora:<br>${data.problems.slice(0, 8).map(esc).join('<br>')}</span></div>` : '');
        $('[data-pk-ok]', d).disabled = false;
      } catch (x) { $('[data-pk-res]', d).innerHTML = ''; err.textContent = x.message; }
    });
    $('[data-pk-ok]', d).addEventListener('click', async (e) => {
      e.currentTarget.disabled = true;
      try { const res = await api('/pecuaria/pesagens/balanca/confirmar', { rows }); reloadWith(res.message); } catch (x) { $('[data-pk-err]', d).textContent = x.message; e.currentTarget.disabled = false; }
    });
  }

  // ------------------------------------------------------------ SANIDADE
  function initHealth() {
    const drawProducts = () => {
      $('[data-pk-prodlist]').innerHTML = productsHTML(S.products || [], (p) => `<button type="button" class="sf-btn sf-btn-secondary sf-btn-sm" data-cfg="${p.input_id}">${p.configured ? 'Editar dose' : 'Dizer dose'}</button>`);
    };
    tabs(page, page.dataset.pkTab0 || 'calendario', (k) => { if (k === 'produtos') drawProducts(); });
    $('[data-pk-prodlist]').addEventListener('click', (e) => {
      const b = e.target.closest('[data-cfg]'); if (!b) return;
      const p = (S.products || []).find((x) => String(x.input_id) === b.dataset.cfg);
      openProduct(p, (saved) => { S.products = S.products.map((x) => (x.input_id === saved.input_id ? saved : x)); drawProducts(); });
    });
    $('[data-pk-apply]').addEventListener('click', () => openApply());
    $('[data-pk-rules]').addEventListener('click', openRules);
    page.addEventListener('click', async (e) => {
      const b = e.target.closest('[data-pk-task]'); if (!b) return;
      b.disabled = true;
      try { const res = await api('/pecuaria/sanidade/tarefa', { id: b.dataset.pkTask, status: b.dataset.status }); reloadWith(res.message); } catch (x) { toast(x.message); b.disabled = false; }
    });
    if (new URLSearchParams(window.location.search).get('registrar') === '1') openApply();
  }
  const MONTHS = ['jan', 'fev', 'mar', 'abr', 'mai', 'jun', 'jul', 'ago', 'set', 'out', 'nov', 'dez'];
  function openRules() {
    const rules = S.rules || [];
    const prods = (S.products || []).filter((p) => p.configured && p.id);
    const d = drawer({
      title: 'Regras do calendário', as: 'drawer', sub: 'O que aplicar todo ano, em quem e em quais meses. Entra no calendário sozinho.',
      body: `${rules.length ? `<div class="pk-prodlist">${rules.map((r) => `<div class="pk-prod"><span class="pk-prod-t"><b>${esc(r.title)}</b><span>${esc(r.who)} · ${esc(r.months_text)} · dia ${r.day}</span></span><button type="button" class="pk-x" style="margin:0" data-del="${r.id}" aria-label="Tirar a regra ${esc(r.title)}">${ic('x', 18)}</button></div>`).join('')}</div>` : '<p class="pk-muted" style="margin:0">Nenhuma regra ainda.</p>'}
        <p class="pk-lab" style="margin:8px 0 0;font-size:15px">Nova regra</p>
        <label class="pk-field"><span class="pk-lab">Nome</span><input class="pk-in" name="title" maxlength="160" placeholder="Ex.: Vermifugação das águas"></label>
        <div class="pk-field"><span class="pk-lab">Meses</span><div class="pk-months" data-pk-months>${MONTHS.map((m, i) => `<button type="button" class="pk-chip" data-m="${i + 1}" aria-pressed="false">${m}</button>`).join('')}</div></div>
        <div class="pk-g2"><label class="pk-field"><span class="pk-lab">Dia do mês</span><input class="pk-in" name="day" inputmode="numeric" data-mask="int" value="1"></label>
          <label class="pk-field"><span class="pk-lab">Produto (opcional)</span><select class="pk-in" name="product_id">${options(prods.map((p) => ({ id: p.id, name: p.name })), '', 'Sem produto')}</select></label></div>
        <div class="pk-field"><span class="pk-lab">Em quem</span>${seg('target', [['todos', 'Todo o rebanho'], ['lotes', 'Lotes'], ['categorias', 'Categorias']], 'todos')}</div>
        <div class="pk-months" data-pk-tv="lotes" hidden>${(S.lots || []).map((l) => `<button type="button" class="pk-chip" data-v="${l.id}" aria-pressed="false">${esc(l.name)}</button>`).join('')}</div>
        <div class="pk-months" data-pk-tv="categorias" hidden>${(S.categories || []).map((c) => `<button type="button" class="pk-chip" data-v="${c.key}" aria-pressed="false">${esc(c.label)}</button>`).join('')}</div>
        <p class="pk-err" data-pk-err role="alert"></p>`,
      foot: '<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Fechar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-save>Salvar regra</button>',
    });
    wireSegs(d); wireMasks(d);
    d.addEventListener('click', async (e) => {
      const chip = e.target.closest('.pk-months .pk-chip');
      if (chip) { const on = !chip.classList.contains('is-on'); chip.classList.toggle('is-on', on); chip.setAttribute('aria-pressed', String(on)); }
      const del = e.target.closest('[data-del]');
      if (del) { try { const res = await api('/pecuaria/sanidade/regra', { id: del.dataset.del, delete: true }); reloadWith(res.message); } catch (x) { $('[data-pk-err]', d).textContent = x.message; } }
    });
    d.addEventListener('change', () => { const t = segVal(d, 'target'); $$('[data-pk-tv]', d).forEach((b) => { b.hidden = b.dataset.pkTv !== t; }); });
    $('[data-pk-save]', d).addEventListener('click', async (e) => {
      const t = segVal(d, 'target');
      const body = { title: $('[name=title]', d).value, day: $('[name=day]', d).value, product_id: $('[name=product_id]', d).value, target: t,
        months: $$('[data-pk-months] .is-on', d).map((b) => Number(b.dataset.m)), target_values: t === 'todos' ? [] : $$(`[data-pk-tv="${t}"] .is-on`, d).map((b) => b.dataset.v) };
      e.currentTarget.disabled = true;
      try { const res = await api('/pecuaria/sanidade/regra', body); reloadWith(res.message); } catch (x) { $('[data-pk-err]', d).textContent = x.message; e.currentTarget.disabled = false; }
    });
  }

  // ------------------------------------------------------------ FICHA (abas novas e ações)
  function initAnimal2() {
    const a = S.animal || {};
    const w = (a.weights && a.weights.points) || [];
    const draw = () => lineChart($('[data-pk-wchart]'), w.map((p) => brDate(p.iso).slice(0, 5)), [{ name: a.tag_text, points: w.map((p) => p.kg) }], { h: 200, aria: `Peso do animal ${a.tag_text}` });
    $$('[data-pk-tab="P"]').forEach((b) => b.addEventListener('click', draw));
    const who = `${a.tag_text} · ${a.cat_label}`;
    $$('[data-pk-act2]').forEach((b) => b.addEventListener('click', () => {
      if (b.dataset.pkAct2 === 'peso') openWeight({ animal_id: a.id, who });
      else openApply({ animal_id: a.id, who });
    }));
  }

  if (KIND === 'curral') initCorral();
  if (KIND === 'pesagens') initWeights();
  if (KIND === 'sanidade') initHealth();
  if (KIND === 'animal') initAnimal2();
})();
