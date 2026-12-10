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
    plus: '<path d="M12 5v14M5 12h14"/>', pen: '<path d="M4 20h4L19 9l-4-4L4 16v4z"/><path d="m13.5 6.5 4 4"/>', upload: '<path d="M12 16V4M7 9l5-5 5 5"/><path d="M4 16v3a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2v-3"/>',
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
    const ACT_IC = { pesar: ['scale', 't-ok', 'Peso e ganho por dia de cada animal'], vacinar: ['syringe', 't-info', 'Vacina do estoque, dose por animal'],
      vermifugar: ['syringe', 't-ok', 'Dose pelo peso do animal'], medicar: ['syringe', 't-err', 'Remédio para quem precisa'],
      brucelose: ['alert', 't-brown', 'Bezerras de 3 a 8 meses, com o veterinário'], contar: ['list', 't-mute', 'Confere quem está no lote'],
      lote: ['tag', 't-brown', 'Apartar para outro lote na saída'] };
    let st = load() || fresh();
    let cur = null; // animal no tronco
    function fresh() { return { step: 1, plan: { lots: [], date: today, corral: localStorage.getItem('pk-curral-nome') || '', actions: ['pesar'], inputs: [] }, rows: [] }; }
    function load() { try { return JSON.parse(localStorage.getItem(KEY) || 'null'); } catch (e) { return null; } }
    function save() { try { localStorage.setItem(KEY, JSON.stringify(st)); } catch (e) { /* sem espaço */ } }
    function clear() { try { localStorage.removeItem(KEY); } catch (e) { /* nada */ } }
    const has = (a) => st.plan.actions.includes(a);
    const chosen = () => st.plan.inputs.map((i) => prodById().get(i)).filter(Boolean);
    const inLots = (a) => !st.plan.lots.length || st.plan.lots.includes(a.lot_id || 0);
    const total = () => (st.plan.lots.length ? animals.filter(inLots).length : 0);

    // ---- passo 1: planejar
    function drawPlan() {
      $('[data-pk-lots]').innerHTML = (S.lots || []).length ? (S.lots || []).map((l) => `<button type="button" class="pk-chip${st.plan.lots.includes(l.id) ? ' is-on' : ''}" data-lot="${l.id}" aria-pressed="${st.plan.lots.includes(l.id)}">${esc(l.name)} <small>${l.heads}</small></button>`).join('')
        : '<span class="pk-muted">Nenhum lote ainda. Sem lote, qualquer animal pode passar.</span>';
      $('[data-pk-actions]').innerHTML = (S.actions || []).map((a) => { const [icon, tone, sub] = ACT_IC[a.key] || ['list', 't-mute', '']; const on = has(a.key);
        return `<button type="button" class="pk-doi${on ? ' is-on' : ''}" data-act="${a.key}" aria-pressed="${on}"><span class="pk-kind-ic ${tone}">${ic(icon)}</span><span class="pk-doi-t"><b>${esc(a.label)}</b><small>${esc(sub)}</small></span><span class="dt-chk" aria-hidden="true"><input type="checkbox" class="dt-check" tabindex="-1" ${on ? 'checked' : ''}><span></span></span></button>`; }).join('');
      const needs = ['vacinar', 'vermifugar', 'medicar', 'brucelose'].some(has);
      $('[data-pk-prodbox]').hidden = !needs;
      $('[data-pk-b19]').hidden = !has('brucelose');
      $('[data-pk-chosen]').innerHTML = chosen().length ? productsHTML(chosen(), (p) => `<button type="button" class="pk-x" style="margin:0" data-rm="${p.input_id}" aria-label="Tirar ${esc(p.name)}">${ic('x', 18)}</button>`) : '<span class="pk-muted">Nenhum produto escolhido.</span>';
      $('[data-pk-date]').value = st.plan.date;
      $('[data-pk-corral]').value = st.plan.corral || '';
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

    // ---- passo 2: tronco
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
      const a = find(tagIn.value.trim()) || (() => { const b = $$('button[data-id]', list); return b.length === 1 ? byId.get(Number(b[0].dataset.id)) : null; })();
      if (a) pick(a); else $('[data-pk-err2]').textContent = `Brinco ${tagIn.value.trim()} não está no rebanho. Confira o número ou cadastre o animal em Animais e lotes.`;
    });
    list.addEventListener('click', (e) => { const b = e.target.closest('button[data-id]'); if (b) pick(byId.get(Number(b.dataset.id))); });
    document.addEventListener('click', (e) => { if (!$('[data-pk-tagbox]').contains(e.target)) list.hidden = true; });
    function pick(a) {
      list.hidden = true;
      const old = st.rows.find((r) => r.animal_id === a.id);
      setCur(a);
      if (old) { // já passou: volta para corrigir
        st.rows = st.rows.filter((r) => r !== old); save(); drawPassed();
        kgIn.value = old.kg || ''; $('[data-pk-note]').value = old.note || ''; $('[data-pk-apart]').value = old.to_lot_id || '';
        drawApply(old); toast(`Corrigindo o ${a.tag_text}`);
      }
      setTimeout(() => (has('pesar') ? kgIn : $('[data-pk-next]')).focus(), 30);
    }
    function setCur(a, keepText) {
      cur = a || null;
      $('[data-pk-err2]').textContent = '';
      if (!keepText) tagIn.value = a ? a.tag_text : '';
      const info = $('[data-pk-animalinfo]');
      if (!a) { info.innerHTML = ''; $('[data-pk-rowwarn]').innerHTML = ''; drawApply(); gain(); return; }
      info.innerHTML = `<span class="pk-pill t-brown">${esc(a.cat_label)} · ${esc(a.age)}</span><span class="pk-pill t-mute">${esc(a.lot)} · ${esc(a.pasture)}</span>`
        + `<span class="pk-pill t-mute">${a.kg ? `último peso ${num(a.kg)} kg em ${esc(brDate(a.kg_date).slice(0, 5))}` : 'sem pesagem'}</span>${a.carence ? `<span class="pk-pill t-warn">em carência até ${esc(a.carence)}</span>` : ''}`;
      const warns = [];
      if (st.plan.lots.length && !inLots(a)) warns.push(`Este animal é do lote ${a.lot}. Ele passa no manejo e continua no lote dele (para mudar, use Apartar).`);
      $('[data-pk-rowwarn]').innerHTML = warns.map((w) => `<div class="pk-note t-warn">${ic('alert')}<span>${esc(w)}</span></div>`).join('');
      drawApply(); gain();
    }
    function gain() {
      const el = $('[data-pk-gain]');
      const kg = parseBr(kgIn.value);
      if (!cur || !kg) { el.textContent = ''; el.className = 'pk-help'; return; }
      if (kg < 15 || kg > 1500) { el.textContent = 'Confira o peso.'; el.className = 'pk-help pk-g-dn'; return; }
      if (!cur.kg) { el.textContent = 'Primeira pesagem deste animal.'; el.className = 'pk-help'; drawApply(); return; }
      const dd = days(cur.kg_date, st.plan.date); const diff = kg - cur.kg;
      el.textContent = `${diff >= 0 ? '+' : '−'}${num(Math.abs(diff))} kg em ${dd} dia${dd === 1 ? '' : 's'}` + (dd >= 7 ? ` · ${diff < 0 ? '−' : ''}${num(Math.abs(diff / dd), 2)} kg por dia` : '') + (diff < 0 ? ' · perdeu peso, vale apartar e olhar' : '');
      el.className = `pk-help ${diff < 0 ? 'pk-g-dn' : 'pk-g-up'}`;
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
        return `<label class="pk-prod pk-applyrow"><span class="dt-chk"><input type="checkbox" class="dt-check" data-ap="${p.input_id}" ${checked && !b19 ? 'checked' : ''}><span></span></span>
          <span class="pk-prod-t"><b>${esc(p.name)}</b><span>${b19 ? 'Só bezerras de 3 a 8 meses' : (auto == null && !manual ? 'sem peso para calcular: informe a dose' : esc(p.dose_mode === 'peso' ? 'pelo peso' : 'dose fixa'))}</span></span>
          <input class="pk-in pk-dose" data-dose="${p.input_id}" inputmode="numeric" data-mask="dec1" value="${manual != null ? esc(num(manual, 1)) : (auto != null ? esc(num(auto, 1)) : '')}" aria-label="Dose de ${esc(p.name)} (${esc(p.dose_unit)})" data-auto="${manual != null ? '' : '1'}"><span class="pk-muted">${esc(p.dose_unit)}</span></label>`;
      }).join('');
    }
    function readApply() {
      const boxes = $$('[data-ap]');
      if (!boxes.length) return null;
      const doses = {};
      $$('[data-dose]').forEach((i) => { if (!i.dataset.auto && i.value) doses[Number(i.dataset.dose)] = parseBr(i.value); });
      return { apply: boxes.filter((b) => b.checked).map((b) => Number(b.dataset.ap)), doses };
    }
    $('[data-pk-apply]').addEventListener('input', (e) => { if (e.target.matches('[data-dose]')) { maskDec(e.target, 1); e.target.dataset.auto = ''; } });
    $('[data-pk-more]').addEventListener('click', () => { const x = $('[data-pk-extra]'); x.hidden = !x.hidden; if (!x.hidden) $('[data-pk-note]').focus(); });
    $('[data-pk-apart]').innerHTML = options((S.lots || []).filter((l) => l.id), '', 'Não apartar');
    $('[data-pk-next]').addEventListener('click', next);
    function next() {
      const err = $('[data-pk-err2]');
      if (!cur) { err.textContent = 'Digite o brinco do animal que está no tronco.'; tagIn.focus(); return; }
      const kg = parseBr(kgIn.value);
      if (kg != null && (kg < 15 || kg > 1500)) { err.textContent = 'Confira o peso.'; kgIn.focus(); return; }
      if (has('pesar') && kg == null && !err.dataset.skip) { err.textContent = 'Sem peso. Toque de novo em Gravar e próximo para passar sem pesar.'; err.dataset.skip = '1'; kgIn.focus(); return; }
      const ap = readApply() || { apply: [], doses: {} };
      const kgRef = kg || cur.kg;
      for (const iid of ap.apply) {
        const p = prodById().get(iid);
        if (ap.doses[iid] == null && doseFor(p, kgRef) == null) { err.textContent = `Informe a dose de ${p.name}: sem peso para calcular.`; return; }
      }
      delete err.dataset.skip;
      const doses = {};
      Object.entries(ap.doses).forEach(([k, v]) => { if (v != null) doses[k] = String(v).replace('.', ','); });
      st.rows.push({ animal_id: cur.id, kg: kg != null ? String(kg) : '', apply: ap.apply, doses, note: $('[data-pk-note]').value.trim(), to_lot_id: Number($('[data-pk-apart]').value) || null, at: Date.now() });
      save();
      kgIn.value = ''; $('[data-pk-note]').value = ''; $('[data-pk-apart]').value = ''; $('[data-pk-extra]').hidden = true;
      setCur(null); drawPassed();
      tagIn.focus();
    }
    function rowGain(r) {
      const a = byId.get(r.animal_id); const kg = parseBr(r.kg);
      if (!a || !kg || !a.kg) return { text: '—', tone: '' };
      const dd = days(a.kg_date, st.plan.date);
      if (dd < 7) return { text: '—', tone: '' };
      const g = (kg - a.kg) / dd;
      return { text: `${g < 0 ? '−' : ''}${num(Math.abs(g), 2)} kg`, tone: g < 0 ? 'dn' : 'up' };
    }
    function drawPassed() {
      const rows = [...st.rows].reverse();
      const pm = prodById();
      $('[data-pk-passed]').innerHTML = rows.length ? rows.map((r) => { const a = byId.get(r.animal_id) || { tag_text: '?' }; const g = rowGain(r);
        const ap = r.apply.map((i) => (pm.get(i) || {}).name).filter(Boolean).join(', ');
        return `<tr class="pk-fade is-click" data-row="${r.animal_id}"><td><b>${esc(a.tag_text)}</b>${r.to_lot_id ? ` <span class="pk-pill t-brown">→ ${esc(lotName.get(r.to_lot_id) || '')}</span>` : ''}</td><td class="pk-num">${r.kg ? num(parseBr(r.kg)) + ' kg' : '—'}</td><td class="pk-num pk-hide-sm"><span class="pk-g-${g.tone || 'none'}">${g.text}</span></td><td class="pk-hide-sm pk-muted">${esc(ap || '—')}</td><td><button type="button" class="pk-x" style="margin:0" data-del="${r.animal_id}" aria-label="Tirar ${esc(a.tag_text)} da lista">${ic('x', 18)}</button></td></tr>`; }).join('')
        : '<tr><td colspan="5" class="pk-muted">Ninguém passou ainda. Digite o brinco do primeiro animal.</td></tr>';
      const n = st.rows.length; const tot = total();
      const inPlan = st.rows.filter((r) => { const a = byId.get(r.animal_id); return a && inLots(a); }).length;
      $('[data-pk-count]').textContent = tot ? `${inPlan} de ${tot} passaram` : `${n} passaram`;
      $('[data-pk-progress]').style.width = tot ? `${Math.min(100, Math.round((inPlan / tot) * 100))}%` : (n ? '100%' : '0');
      $('[data-pk-left]').textContent = tot ? (tot - inPlan > 0 ? `Faltam ${tot - inPlan} do${st.plan.lots.length > 1 ? 's lotes' : ' lote'}` : 'Todos do lote passaram') : `${n} ${n === 1 ? 'animal' : 'animais'}`;
      const kgs = st.rows.map((r) => parseBr(r.kg)).filter(Boolean);
      const gs = st.rows.map((r) => { const a = byId.get(r.animal_id); const kg = parseBr(r.kg); if (!a || !kg || !a.kg) return null; const dd = days(a.kg_date, st.plan.date); return dd >= 7 ? (kg - a.kg) / dd : null; }).filter((x) => x != null);
      $('[data-pk-avg]').textContent = kgs.length ? `média ${num(kgs.reduce((s, x) => s + x, 0) / kgs.length)} kg` + (gs.length ? ` · ganho ${num(gs.reduce((s, x) => s + x, 0) / gs.length, 2)} kg/dia` : '') : '';
    }
    $('[data-pk-passed]').addEventListener('click', (e) => {
      const del = e.target.closest('[data-del]');
      if (del) { e.stopPropagation(); st.rows = st.rows.filter((r) => String(r.animal_id) !== del.dataset.del); save(); drawPassed(); return; }
      const tr = e.target.closest('[data-row]');
      if (tr) pick(byId.get(Number(tr.dataset.row)));
    });
    $('[data-pk-backplan]').addEventListener('click', () => go(1));
    $('[data-pk-check]').addEventListener('click', () => { if (!st.rows.length) { $('[data-pk-err2]').textContent = 'Nenhum animal passou ainda.'; return; } go(3); });

    // ---- passo 3: conferir
    const payload = () => ({ date: st.plan.date, corral: st.plan.corral, lot_ids: st.plan.lots, actions: st.plan.actions, input_ids: st.plan.inputs, rows: st.rows });
    async function check() {
      const box = $('[data-pk-impact3]'); const err = $('[data-pk-err3]'); const ok = $('[data-pk-confirm]');
      box.innerHTML = '<p class="pk-muted">Calculando…</p>'; err.textContent = ''; ok.disabled = true;
      try {
        const res = await api('/pecuaria/curral/conferir', { ...payload(), confirm: false });
        box.innerHTML = impactHTML(res);
        const miss = res.missing || [];
        $('[data-pk-missing]').innerHTML = (miss.length ? `<h2 class="pk-h2">Falta${miss.length === 1 ? '' : 'ram'} ${miss.length} ${miss.length === 1 ? 'animal' : 'animais'}</h2><p class="pk-muted" style="margin:4px 0 8px">Estão no lote, mas não passaram pelo tronco. Ficam para outro dia.</p><div class="pk-missing">${miss.slice(0, 40).map((m) => `<div class="pk-prod"><b>${esc(m.tag)}</b><span class="pk-muted" style="flex:1">${esc(m.cat)} · ${esc(m.kg)}</span></div>`).join('')}${miss.length > 40 ? `<p class="pk-muted">e mais ${miss.length - 40}…</p>` : ''}</div>`
          : `<h2 class="pk-h2">${st.plan.lots.length ? 'Todos do lote passaram' : 'Animais avulsos'}</h2><p class="pk-muted" style="margin:4px 0 0">${st.plan.lots.length ? 'Ninguém ficou para trás.' : 'Sem lote escolhido, não há lista de quem faltou.'}</p>`)
          + ((res.apart || []).length ? `<h2 class="pk-h2" style="margin-top:14px">Apartados</h2>${res.apart.map((a) => `<div class="pk-prod"><b>${esc(a.tag)}</b><span class="pk-muted" style="flex:1">${esc(a.note || '')}</span><span class="pk-pill t-brown">vai para ${esc(a.lot)}</span></div>`).join('')}` : '');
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
        $('[data-pk-donetxt]').textContent = res.message;
        st = fresh();
        go(4, true);
      } catch (err) { $('[data-pk-err3]').textContent = err.message; btn.disabled = false; btn.innerHTML = label; }
    });
    $('[data-pk-again]').addEventListener('click', () => { st = fresh(); save(); drawPlan(); go(1); });

    // ---- navegação entre passos
    function go(n, keepState) {
      if (!keepState) { st.step = n; save(); }
      $$('[data-pk-stage]').forEach((s) => { s.hidden = Number(s.dataset.pkStage) !== n; });
      $$('[data-pk-stepdot]').forEach((s) => { const k = Number(s.dataset.pkStepdot); s.classList.toggle('is-on', k === n); s.classList.toggle('is-done', k < n); s.querySelector('i').textContent = k < n ? '✓' : String(k); });
      $('[data-pk-recentbox]').hidden = n === 2 || n === 3;
      if (n === 2) { $('[data-pk-kgbox]').hidden = !has('pesar'); setCur(null); drawPassed(); setTimeout(() => tagIn.focus(), 50); }
      if (n === 3) check();
      window.scrollTo({ top: 0, behavior: P.reduce ? 'auto' : 'smooth' });
    }
    // ---- retomada de manejo guardado
    if (st.rows.length) {
      const box = $('[data-pk-resume]');
      box.hidden = false;
      box.innerHTML = `<div class="pk-note t-info">${ic('list')}<span style="flex:1">Tem um manejo em andamento de ${esc(brDate(st.plan.date))} com ${st.rows.length} ${st.rows.length === 1 ? 'animal já passado' : 'animais já passados'}. Ele está guardado neste aparelho.</span><button type="button" class="sf-btn sf-btn-primary sf-btn-sm" data-go>Continuar</button><button type="button" class="sf-btn sf-btn-secondary sf-btn-sm" data-drop>Descartar</button></div>`;
      $('[data-go]', box).addEventListener('click', () => { box.hidden = true; go(st.step >= 2 ? Math.min(st.step, 3) : 2); });
      $('[data-drop]', box).addEventListener('click', async () => {
        const yes = window.sfConfirm ? await window.sfConfirm({ title: 'Descartar o manejo em andamento?', text: `Os ${st.rows.length} animais já passados saem da lista. Nada foi gravado no sistema.`, ok: 'Descartar' }) : window.confirm('Descartar o manejo em andamento?');
        if (!yes) return;
        st = fresh(); clear(); box.hidden = true; drawPlan(); go(1, true);
      });
      drawPlan(); go(1, true);
    } else { drawPlan(); go(1, true); }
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
