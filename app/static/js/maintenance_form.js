/* Registrar/editar manutenção em 4 etapas (canvas "Registrar manutenção").
   Rascunho fica neste navegador até salvar; nada vai ao servidor antes de "Salvar manutenção". */
(function () {
  'use strict';
  const form = document.querySelector('[data-mf-form]');
  const dataEl = document.querySelector('[data-mf-data]');
  if (!form || !dataEl) return;
  const D = JSON.parse(dataEl.textContent || '{}');
  const $ = (s, el) => (el || document).querySelector(s);
  const $$ = (s, el) => Array.from((el || document).querySelectorAll(s));
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const plain = (v) => String(v || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase().trim();
  // Máscara decimal do SiSFarm: digitar 100 mostra 1,00. Inteiros ficam sem máscara.
  const maskDec = (raw) => {
    const d = String(raw || '').replace(/\D/g, '').replace(/^0+/, '').slice(0, 13).padStart(3, '0');
    return `${d.slice(0, -2).replace(/\B(?=(\d{3})+(?!\d))/g, '.')},${d.slice(-2)}`;
  };
  const toDec = (n) => (n === null || n === undefined || n === '' ? '' : maskDec(Math.round(Number(n) * 100)));
  const num = (v) => Number(String(v || '0').replace(/\./g, '').replace(',', '.')) || 0;
  const money = (n) => `R$ ${Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
  const fmt = (n, places) => Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: 0, maximumFractionDigits: places == null ? 2 : places });
  const dateBr = (iso) => (iso ? iso.split('-').reverse().join('/') : '');
  const addDays = (iso, k) => { const t = new Date(`${iso}T12:00:00`); t.setDate(t.getDate() + Number(k || 0)); return t.toISOString().slice(0, 10); };
  const INT_UNITS = /^(un|und|unid|unidade|p[cç]|pe[cç]a|kit|jg|jogo|cx)$/i;
  // Telefone: (35) 9 dígitos → (35) 99999-0000; fixo → (35) 3333-0000
  const maskPhone = (value) => {
    const d = String(value || '').replace(/\D/g, '').slice(0, 11);
    if (d.length <= 2) return d ? `(${d}` : '';
    if (d.length <= 6) return `(${d.slice(0, 2)}) ${d.slice(2)}`;
    if (d.length <= 10) return `(${d.slice(0, 2)}) ${d.slice(2, 6)}-${d.slice(6)}`;
    return `(${d.slice(0, 2)}) ${d.slice(2, 7)}-${d.slice(7)}`;
  };
  const qtyMask = (unit, raw) => (INT_UNITS.test(unit || '') ? String(raw || '').replace(/\D/g, '').slice(0, 6) : maskDec(raw));
  const qtyNum = (unit, v) => (INT_UNITS.test(unit || '') ? Number(String(v || '0').replace(/\D/g, '')) || 0 : num(v));

  const MACH = D.machines || [];
  const machById = Object.fromEntries(MACH.map((m) => [String(m.id), m]));
  const STOCK = D.stock || [];
  const stockKey = (id, unit) => `${id}|${unit}`;
  const stockBy = Object.fromEntries(STOCK.map((o) => [stockKey(o.input_id, o.unit), o]));
  const E = D.edit;
  const DRAFT_KEY = 'mf-draft';
  const SITUS = [['concluida', 'Já foi feita'], ['em_andamento', 'Começou, ainda não terminou'], ['agendada', 'Agendar para depois']];
  if (E) SITUS.push(['cancelada', 'Cancelada']);
  const TYPES = [['preventiva', 'Preventiva (revisão)'], ['corretiva', 'Conserto'], ['inspecao', 'Inspeção']];
  const METHODS = ['PIX', 'Boleto', 'Dinheiro', 'TED', 'Cartão de débito'];

  // Peças já baixadas nesta manutenção contam como disponíveis ao editar (voltam e saem de novo).
  const prevOut = {};
  (E?.parts || []).forEach((p) => { if (p.source === 'estoque' && p.out) prevOut[stockKey(p.input_id, p.unit)] = (prevOut[stockKey(p.input_id, p.unit)] || 0) + p.quantity; });

  const blank = () => ({
    step: 1, asset: D.preset_asset ? String(D.preset_asset) : '', q: '', group: 'all', type: 'preventiva', plan: '', description: '',
    status: 'concluida', stopped: false, date: D.today, meter: '', due_meter: '', who: 'equipe', responsible: '', supplier: '', contact: '',
    notes: '', next_date: '', next_meter: '', parts: [], service: '', legacy: null,
    fin: { on: false, mode: 'vista', account: '', method: 'PIX', count: 2, many: '', first: addDays(D.today, 30), card: '' },
  });
  let S = blank();
  if (E) {
    Object.assign(S, {
      asset: String(E.asset_id), type: E.type, plan: E.plan_id ? String(E.plan_id) : (E.type === 'preventiva' ? 'outro' : ''),
      description: E.description, status: E.status, stopped: E.stopped, date: E.date || D.today,
      meter: E.status === 'agendada' ? '' : toDec(E.meter), due_meter: E.status === 'agendada' ? toDec(E.next_hours) : '',
      who: E.who, responsible: E.responsible, supplier: E.supplier, contact: E.contact, notes: E.notes,
      next_date: E.status === 'agendada' ? '' : E.next_date, next_meter: E.status === 'agendada' ? '' : toDec(E.next_hours),
      service: toDec(E.service_cost), legacy: E.legacy_parts_cost,
      parts: E.parts.map((p) => ({ source: p.source, input_id: p.input_id, description: p.description, unit: p.unit,
        quantity: INT_UNITS.test(p.unit) ? String(Math.round(p.quantity)) : toDec(p.quantity), unit_cost: toDec(p.unit_cost) })),
    });
    S.fin.on = !!E.has_finance;
    if (D.preset_done && E.status !== 'concluida') { S.status = 'concluida'; S.date = D.today; S.step = 2; }
  } else {
    try {
      const saved = JSON.parse(localStorage.getItem(DRAFT_KEY) || 'null');
      if (saved && saved.v === 1 && saved.s && !D.preset_asset && !D.preset_plan) {
        S = Object.assign(blank(), saved.s);
        $('[data-mf-restored]')?.classList.remove('io-hidden');
      }
    } catch (e) { /* sem armazenamento */ }
  }
  if (!E && D.preset_plan) {
    const p = (D.plans || []).find((x) => String(x.id) === String(D.preset_plan));
    if (p) { S.asset = String(p.asset_id); pickPlan(p); }
  }
  const acc = (D.accounts || []).find((a) => a.default) || (D.accounts || [])[0];
  if (!S.fin.account && acc) S.fin.account = String(acc.id);
  const card = (D.cards || []).find((c) => c.default) || (D.cards || [])[0];
  if (!S.fin.card && card) S.fin.card = String(card.id);

  const saveDraft = () => { if (E) return; try { localStorage.setItem(DRAFT_KEY, JSON.stringify({ v: 1, s: S })); } catch (e) { /* sem armazenamento */ } };
  $('[data-mf-discard]')?.addEventListener('click', () => { try { localStorage.removeItem(DRAFT_KEY); } catch (e) { /* */ } S = blank(); $('[data-mf-restored]')?.classList.add('io-hidden'); go(1); });

  const machine = () => machById[S.asset];
  const unit = () => machine()?.unit || 'h';
  const plansOf = (assetId) => (D.plans || []).filter((p) => String(p.asset_id) === String(assetId));
  const planSel = () => (D.plans || []).find((p) => String(p.id) === String(S.plan));
  function pickPlan(p) {
    S.plan = String(p.id);
    S.type = p.type || 'preventiva';
    S.description = p.description;
    if (p.supplier) { S.who = 'oficina'; S.supplier = p.supplier; } else if (p.responsible && !S.responsible) S.responsible = p.responsible;
    if (!S.parts.length && p.parts && p.parts.length) {
      S.parts = p.parts.map((x) => ({ source: x.source || (x.input_id ? 'estoque' : 'fora'), input_id: x.input_id || null, description: x.description || '',
        unit: x.unit || 'un', quantity: INT_UNITS.test(x.unit || 'un') ? String(Math.round(x.quantity || 0)) : toDec(x.quantity), unit_cost: toDec(x.unit_cost || 0) }));
    }
  }

  // ---- contas
  const deducts = () => S.status === 'concluida' || S.status === 'em_andamento';
  function costs() {
    let stock = 0; let outside = 0;
    S.parts.forEach((p) => {
      const q = qtyNum(p.unit, p.quantity);
      if (p.source === 'estoque') stock += q * ((stockBy[stockKey(p.input_id, p.unit)] || {}).unit_cost || num(p.unit_cost) || 0);
      else outside += q * num(p.unit_cost);
    });
    const service = num(S.service);
    const legacy = !S.parts.length && S.legacy ? Number(S.legacy) : 0;
    return { stock, outside, service, legacy, total: stock + outside + service + legacy, payable: outside + service + legacy };
  }
  const finAllowed = () => D.can_finance && S.status === 'concluida' && costs().payable > 0;

  // ---- etapa 1
  const GROUPS = D.groups || [];
  function machineList() {
    const q = plain(S.q);
    const vis = MACH.filter((m) => (S.group === 'all' || m.group === S.group) && (!q || plain(`${m.name} ${m.category}`).includes(q)));
    const items = vis.map((m) => {
      const on = String(m.id) === S.asset;
      const pill = m.next ? `<em class="mb-pill t-${m.next.tone === 'green' ? 'ok' : (m.next.tone === 'amber' ? 'am' : 'red')}">${esc(m.next.when)}</em>` : '';
      return `<button type="button" class="mf-mach${on ? ' is-on' : ''}" aria-pressed="${on}" data-mf-mach="${m.id}">
        <span class="mf-mach-t"><strong>${esc(m.name)}</strong><small>${esc([m.category, m.meter ? m.meter_label : '', m.status !== 'Trabalhando' && m.status !== 'Em uso' ? m.status : ''].filter(Boolean).join(' · '))}</small></span>${pill}</button>`;
    }).join('');
    return `${items || '<p class="mb-muted mf-none">Nenhuma máquina encontrada. Confira o nome ou limpe a busca.</p>'}`;
  }
  // Máquina já escolhida: a lista recolhe e fica só o cartão marcado, com "Trocar".
  let pickOpen = false;
  function chosenMachine(m) {
    const pill = m.next ? `<em class="mb-pill t-${m.next.tone === 'green' ? 'ok' : (m.next.tone === 'amber' ? 'am' : 'red')}">${esc(m.next.when)}</em>` : '';
    return `<div class="mf-mach is-on mf-chosen">
      <span class="mf-chk" aria-hidden="true"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"><path d="M5 12l5 5L19 7"/></svg></span>
      <span class="mf-mach-t"><strong>${esc(m.name)}</strong><small>${esc([m.category, m.meter ? m.meter_label : '', m.status !== 'Trabalhando' && m.status !== 'Em uso' ? m.status : ''].filter(Boolean).join(' · '))}</small></span>${pill}
      <button type="button" class="io-btn is-sm mf-change" data-mf-change aria-label="Trocar a máquina escolhida">Trocar</button></div>`;
  }
  function step1() {
    const m = machine();
    const collapsed = !!m && !pickOpen;
    const plans = m ? plansOf(m.id) : [];
    const planOpts = plans.map((p) => {
      const on = String(p.id) === S.plan;
      const rule = [p.interval_hours ? `a cada ${fmt(p.interval_hours, 0)} ${unit()}` : '', p.interval_days ? `a cada ${p.interval_days} dias` : ''].filter(Boolean).join(' ou ');
      return `<button type="button" class="mf-opt" aria-pressed="${on}" data-mf-plan="${p.id}"><span class="mf-radio${on ? ' is-on' : ''}" aria-hidden="true"></span><span><strong>${esc(p.description)}</strong><small>${esc(rule)}${p.parts.length ? ` · ${p.parts.length} peça(s) de costume` : ''}</small></span><em class="mb-muted">${esc([p.next_hours ? `${fmt(p.next_hours, 0)} ${unit()}` : '', p.next_date].filter(Boolean).join(' ou '))}</em></button>`;
    }).join('');
    const showPlans = S.type === 'preventiva' && plans.length;
    return `<div class="cw-pane-head"><h2 class="io-h2" style="font-size:20px;font-weight:800">Qual máquina e o que foi feito?</h2></div>
      <div class="io-fld"><span>Máquina</span>
        ${collapsed ? chosenMachine(m) : `<div class="ew-box mf-mbox">
          <div class="mf-mtools">
            <label class="io-search mf-msearch"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true"><circle cx="11" cy="11" r="7"/><path d="M20 20l-3.5-3.5"/></svg><span class="sr-only">Buscar máquina</span><input type="search" placeholder="Buscar por nome, modelo, placa ou código" value="${esc(S.q)}" data-mf-q></label>
            <div class="ew-seg" role="group" aria-label="Tipo de máquina">${GROUPS.filter(([k]) => k === 'all' || MACH.some((x) => x.group === k)).map(([k, l]) => `<button type="button" class="${S.group === k ? 'is-on' : ''}" aria-pressed="${S.group === k}" data-mf-group="${k}">${esc(l)}</button>`).join('')}</div>
          </div>
          <small class="mb-muted" data-mf-mcount></small>
          <div class="mf-mlist" data-mf-mlist>${machineList()}</div>
        </div>
        <small>As que precisam de atenção aparecem primeiro.</small>`}
      </div>
      <div class="io-fld"><span>Tipo</span><div class="ew-seg" role="group" aria-label="Tipo">${TYPES.map(([k, l]) => `<button type="button" class="${S.type === k ? 'is-on' : ''}" aria-pressed="${S.type === k}" data-mf-type="${k}">${l}</button>`).join('')}</div></div>
      ${showPlans ? `<div class="io-fld"><span>Qual revisão do plano?</span><div class="mf-opts">${planOpts}<button type="button" class="mf-opt" aria-pressed="${S.plan === 'outro'}" data-mf-plan="outro"><span class="mf-radio${S.plan === 'outro' ? ' is-on' : ''}" aria-hidden="true"></span><span><strong>Outro serviço</strong><small>fora do plano</small></span><em></em></button></div><small>Escolher uma revisão do plano já preenche o serviço, as peças de costume e a próxima data.</small></div>` : ''}
      <label class="io-fld"><span>${S.type === 'corretiva' ? 'O que aconteceu e o que foi consertado?' : 'Serviço'}</span><input maxlength="220" value="${esc(S.description)}" placeholder="${S.type === 'corretiva' ? 'Ex.: vazamento na bomba hidráulica' : 'Ex.: troca de óleo e filtros'}" data-mf-f="description"></label>
      <div class="io-fld"><span>Situação</span><div class="ew-seg" role="group" aria-label="Situação">${SITUS.map(([k, l]) => `<button type="button" class="${S.status === k ? 'is-on' : ''}" aria-pressed="${S.status === k}" data-mf-status="${k}">${l}</button>`).join('')}</div></div>
      ${S.status === 'em_andamento' ? `<label class="ew-switch-box mf-stop"><input type="checkbox" class="ew-switch" ${S.stopped ? 'checked' : ''} data-mf-stopped><span>A máquina ficou parada? <small class="mb-muted">Fica como “em manutenção” até concluir.</small></span></label>` : ''}`;
  }

  // ---- etapa 2
  function step2() {
    const u = unit();
    const m = machine();
    const last = m && D.last_reading[String(m.id)] ? `${D.last_reading[String(m.id)]}`.replace(/ em /, ` ${u} em `) : (m && m.meter ? m.meter_label : 'sem leitura');
    const planned = S.status === 'agendada';
    const p = planSel();
    const nextAuto = p && S.status === 'concluida';
    const prev = nextAuto ? [p.interval_hours && num(S.meter) ? `${fmt(num(S.meter) + p.interval_hours, 0)} ${u}` : '', p.interval_days ? dateBr(addDays(S.date, p.interval_days)) : ''].filter(Boolean).join(' ou ') : '';
    return `<div class="cw-pane-head"><h2 class="io-h2" style="font-size:20px;font-weight:800">Quando, uso e quem fez</h2></div>
      <div class="ew-grid">
        <label class="io-fld"><span>${planned ? 'Para quando' : (S.status === 'em_andamento' ? 'Começou em' : 'Feita em')}</span><input type="date" value="${esc(S.date)}" data-mf-f="date" required></label>
        ${planned
          ? `<label class="io-fld"><span>Ou quando chegar em <em>opcional</em></span><span class="vw-affix"><input inputmode="numeric" value="${esc(S.due_meter)}" data-mf-dec="due_meter" placeholder="0,00"><span>${u}</span></span></label>`
          : `<label class="io-fld"><span>${u === 'km' ? 'Hodômetro' : 'Horímetro'} na manutenção <em>opcional</em></span><span class="vw-affix"><input inputmode="numeric" value="${esc(S.meter)}" data-mf-dec="meter" placeholder="0,00"><span>${u}</span></span></label>`}
        <div class="io-fld"><span>Última leitura</span><div class="cw-static">${esc(last)}</div></div>
      </div>
      <div class="io-fld"><span>Quem fez</span><div class="ew-seg" role="group" aria-label="Quem fez"><button type="button" class="${S.who === 'equipe' ? 'is-on' : ''}" aria-pressed="${S.who === 'equipe'}" data-mf-who="equipe">Equipe da fazenda</button><button type="button" class="${S.who === 'oficina' ? 'is-on' : ''}" aria-pressed="${S.who === 'oficina'}" data-mf-who="oficina">Oficina ou prestador</button></div></div>
      ${S.who === 'oficina'
        ? `<div class="ew-grid"><label class="io-fld ew-span2"><span>Oficina ou prestador</span><input maxlength="180" list="mf-suppliers" value="${esc(S.supplier)}" placeholder="Nome da oficina" data-mf-f="supplier"></label><label class="io-fld"><span>Contato <em>opcional</em></span><input type="tel" inputmode="tel" autocomplete="tel" maxlength="15" value="${esc(S.contact)}" placeholder="(00) 00000-0000" data-mf-f="contact"></label></div>
           <datalist id="mf-suppliers">${(D.suppliers || []).map((x) => `<option value="${esc(x)}"></option>`).join('')}</datalist>`
        : `<label class="io-fld mf-half"><span>Quem da equipe <em>opcional</em></span><input maxlength="160" value="${esc(S.responsible)}" placeholder="Ex.: João (tratorista)" data-mf-f="responsible"></label>`}
      <label class="io-fld"><span>Observações <em>opcional</em></span><input maxlength="500" value="${esc(S.notes)}" placeholder="Ex.: completou o nível do hidráulico" data-mf-f="notes"></label>
      ${S.status === 'concluida' ? (nextAuto
        ? `<div class="ew-note"><span>Próxima revisão do plano</span><strong>${esc(prev || 'pela regra do plano')}</strong></div>`
        : `<div class="ew-box"><div class="ew-box-h"><strong>Quando fazer de novo? <span class="mb-muted">opcional</span></strong></div><div class="ew-grid"><label class="io-fld"><span>Data</span><input type="date" value="${esc(S.next_date)}" data-mf-f="next_date"></label><label class="io-fld"><span>Ou com</span><span class="vw-affix"><input inputmode="numeric" value="${esc(S.next_meter)}" data-mf-dec="next_meter" placeholder="0,00"><span>${u}</span></span></label></div><small class="mb-muted">Para repetir sempre, crie um plano preventivo.</small></div>`) : ''}`;
  }

  // ---- etapa 3
  function stockRow(p, i) {
    const opt = stockBy[stockKey(p.input_id, p.unit)];
    const avail = (opt ? opt.available : 0) + (prevOut[stockKey(p.input_id, p.unit)] || 0);
    const q = qtyNum(p.unit, p.quantity);
    const after = avail - q;
    const cost = q * (opt ? opt.unit_cost : num(p.unit_cost));
    const bad = deducts() && after < -0.0001;
    return `<div class="mf-prow${bad ? ' is-bad' : ''}"><strong class="mf-pname">${esc(p.description || opt?.name || 'Peça')}</strong>
      <span class="vw-affix mf-pq"><input inputmode="numeric" value="${esc(p.quantity)}" aria-label="Quantidade de ${esc(p.description)}" data-mf-pq="${i}"><span>${esc(p.unit)}</span></span>
      <span class="mf-pinfo">${deducts() ? `${fmt(avail)} → ${fmt(after)} ${esc(p.unit)}` : `tem ${fmt(avail)} ${esc(p.unit)}`} · ${money(cost)}${bad ? '<br><b>Estoque insuficiente</b>' : ''}</span>
      <button type="button" class="mf-x" aria-label="Remover ${esc(p.description)}" data-mf-prm="${i}">✕</button></div>`;
  }
  function outRow(p, i) {
    return `<div class="mf-prow is-out"><input class="mf-pdesc" maxlength="220" value="${esc(p.description)}" placeholder="Ex.: retentor do eixo" aria-label="Peça" data-mf-pd="${i}">
      <span class="vw-affix mf-pq"><input inputmode="numeric" value="${esc(p.quantity)}" aria-label="Quantidade" data-mf-pq="${i}"><span>${esc(p.unit)}</span></span>
      <span class="vw-affix mf-pv"><span>R$</span><input inputmode="numeric" value="${esc(p.unit_cost)}" placeholder="0,00" aria-label="Valor de cada" data-mf-pv="${i}"></span>
      <button type="button" class="mf-x" aria-label="Remover peça" data-mf-prm="${i}">✕</button></div>`;
  }
  function finBlock() {
    if (!D.can_finance) return '<p class="mb-muted">Para lançar no Financeiro, peça a quem cuida do Financeiro. A manutenção pode ser salva assim mesmo.</p>';
    if (S.status !== 'concluida') return '<p class="mb-muted">Quando a manutenção for feita, o serviço e as peças compradas fora podem virar conta a pagar.</p>';
    const c = costs();
    if (c.payable <= 0) return '<p class="mb-muted">Nada a pagar: peças do estoque já foram pagas na compra.</p>';
    const f = S.fin;
    const accounts = D.accounts || [];
    const cards = D.cards || [];
    let body = '';
    if (f.on) {
      if (!accounts.length) body = '<p class="io-note io-tone-amber">Cadastre uma conta no Financeiro para lançar a conta a pagar. <a href="/gestao-financeira/contas">Abrir Financeiro</a></p>';
      else {
        const counts = Array.from({ length: 11 }, (_, k) => k + 2);
        const parc = f.mode !== 'vista';
        body = `<div class="ew-seg" role="group" aria-label="Forma de pagamento">${[['vista', 'À vista'], ['parc', 'Parcelado'], ['cartao', 'Cartão']].filter(([k]) => k !== 'cartao' || cards.length).map(([k, l]) => `<button type="button" class="${f.mode === k ? 'is-on' : ''}" aria-pressed="${f.mode === k}" data-mf-mode="${k}">${l}</button>`).join('')}</div>
          <div class="ew-grid">
            ${f.mode === 'cartao'
              ? `<label class="io-fld"><span>Cartão</span><select data-mf-fin="card">${cards.map((x) => `<option value="${x.id}"${String(x.id) === f.card ? ' selected' : ''}>${esc(x.name)}</option>`).join('')}</select></label>`
              : `<label class="io-fld"><span>Conta</span><select data-mf-fin="account">${accounts.map((a) => `<option value="${a.id}"${String(a.id) === f.account ? ' selected' : ''}>${esc(a.name)}</option>`).join('')}</select></label>`}
            ${f.mode === 'vista' ? `<label class="io-fld"><span>Como pagou</span><select data-mf-fin="method">${METHODS.map((m) => `<option${m === f.method ? ' selected' : ''}>${m}</option>`).join('')}</select></label>` : ''}
            ${parc || f.mode === 'cartao' ? `<label class="io-fld"><span>Parcelas</span><select data-mf-fin="count"><option value="1"${Number(f.count) === 1 ? ' selected' : ''}>1x</option>${counts.map((n) => `<option value="${n}"${Number(f.count) === n ? ' selected' : ''}>${n}x de ${money(c.payable / n)}</option>`).join('')}<option value="mais"${f.count === 'mais' ? ' selected' : ''}>Mais parcelas…</option></select></label>` : ''}
            ${(parc || f.mode === 'cartao') && f.count === 'mais' ? `<label class="io-fld"><span>Quantas parcelas</span><input inputmode="numeric" maxlength="3" value="${esc(f.many)}" data-mf-fin="many"></label>` : ''}
            ${parc ? `<label class="io-fld"><span>1ª parcela vence</span><input type="date" value="${esc(f.first)}" data-mf-fin="first"></label>` : ''}
          </div>`;
      }
    }
    return `<label class="ew-switch-box"><input type="checkbox" class="ew-switch" ${f.on ? 'checked' : ''} data-mf-finon><span>Lançar no Financeiro <small class="mb-muted">só o que foi pago agora: ${money(c.payable)}</small></span></label>${body}`;
  }
  function step3() {
    const c = costs();
    const used = new Set(S.parts.filter((p) => p.source === 'estoque').map((p) => stockKey(p.input_id, p.unit)));
    const free = STOCK.filter((o) => !used.has(stockKey(o.input_id, o.unit)));
    const stockRows = S.parts.map((p, i) => (p.source === 'estoque' ? stockRow(p, i) : '')).join('');
    const outRows = S.parts.map((p, i) => (p.source !== 'estoque' ? outRow(p, i) : '')).join('');
    return `<div class="cw-pane-head"><h2 class="io-h2" style="font-size:20px;font-weight:800">Peças e custos</h2><p class="io-sub">Peças do estoque saem do estoque e não geram despesa nova: já foram pagas na compra.</p></div>
      <div class="ew-box"><div class="ew-box-h"><strong>Do estoque</strong><span class="mb-muted">${deducts() ? 'quantidade · estoque antes → depois' : 'saem do estoque quando o serviço começar'}</span></div>
        ${stockRows || '<p class="mb-muted">Nenhuma peça do estoque.</p>'}
        ${free.length ? `<label class="io-fld mf-add"><span class="sr-only">Peça do estoque</span><select data-mf-addstock><option value="">+ Peça do estoque</option>${free.map((o) => `<option value="${esc(stockKey(o.input_id, o.unit))}">${esc(o.name)} · tem ${fmt(o.available)} ${esc(o.unit)}</option>`).join('')}</select></label>` : `<small class="mb-muted">${STOCK.length ? 'Todas as peças com saldo já estão na lista.' : 'Nada com saldo no estoque desta fazenda.'}</small>`}
      </div>
      <div class="ew-box"><div class="ew-box-h"><strong>Comprado fora</strong><span class="mb-muted">peças que não estão no estoque</span></div>
        ${outRows || '<p class="mb-muted">Nenhuma peça comprada fora.</p>'}
        <button type="button" class="cw-link mf-addout" data-mf-addout>+ Peça comprada fora</button>
      </div>
      <div class="ew-grid">
        <label class="io-fld"><span>Serviço / mão de obra</span><span class="vw-affix"><span>R$</span><input inputmode="numeric" value="${esc(S.service)}" placeholder="0,00" data-mf-dec="service"></span></label>
        <div class="io-fld ew-span2"><span>Custo total</span><div class="cw-static mf-total"><span class="mb-muted">estoque ${money(c.stock)} + comprado ${money(c.outside)} + serviço ${money(c.service)}${c.legacy ? ` + peças ${money(c.legacy)}` : ''}</span><strong>${money(c.total)}</strong></div></div>
      </div>
      <div class="ew-box" data-mf-finbox>${finBlock()}</div>`;
  }

  // ---- etapa 4
  function step4() {
    const m = machine();
    const u = unit();
    const c = costs();
    const p = planSel();
    const situ = (SITUS.find(([k]) => k === S.status) || [])[1];
    const parts = S.parts.filter((x) => x.source === 'estoque');
    const stockTxt = parts.length
      ? (deducts() ? parts.map((x) => { const o = stockBy[stockKey(x.input_id, x.unit)]; const av = (o ? o.available : 0) + (prevOut[stockKey(x.input_id, x.unit)] || 0); return `${esc(x.description)}: ${fmt(av)} → ${fmt(av - qtyNum(x.unit, x.quantity))} ${esc(x.unit)}`; }).join(' · ')
        : 'As peças ficam reservadas e saem do estoque quando o serviço começar.')
      : 'Nada sai do estoque.';
    const f = S.fin;
    const finOn = f.on && finAllowed();
    const finTxt = finOn ? (f.mode === 'cartao' ? `No cartão ${esc((D.cards.find((x) => String(x.id) === f.card) || {}).name || '')}` : (f.mode === 'parc' ? `Conta a pagar em ${f.count === 'mais' ? f.many : f.count} parcelas, a 1ª em ${dateBr(f.first)}` : `Conta paga à vista (${esc(f.method)}) em ${dateBr(S.date)}`)) : 'Nada lançado no Financeiro.';
    const nextTxt = p && S.status === 'concluida'
      ? [p.interval_hours && num(S.meter) ? `${fmt(num(S.meter) + p.interval_hours, 0)} ${u}` : '', p.interval_days ? dateBr(addDays(S.date, p.interval_days)) : ''].filter(Boolean).join(' ou ')
      : [S.next_meter ? `${S.next_meter} ${u}` : '', S.next_date ? dateBr(S.next_date) : ''].filter(Boolean).join(' ou ');
    const meterTxt = S.meter && m ? `${u === 'km' ? 'Hodômetro' : 'Horímetro'} ${m.meter ? `${fmt(m.meter)} → ` : ''}${S.meter} ${u}` : '';
    const machTxt = [meterTxt, S.status === 'em_andamento' && S.stopped ? 'fica “em manutenção” até concluir' : '', c.total ? `custo + ${money(c.total)}` : ''].filter(Boolean).join(' · ') || 'Sem mudança na máquina.';
    return `<div class="cw-pane-head"><h2 class="io-h2" style="font-size:20px;font-weight:800">Confira antes de salvar</h2><p class="io-sub">É isto que muda no SiSFarm quando você confirmar.</p></div>
      <div>
        <div class="ew-imp"><span class="ew-imp-ic is-pat"></span><div><strong>Manutenção</strong><p class="io-sub">${esc(S.description)} · ${esc(m ? m.name : '')} · ${esc(situ)} ${S.status === 'agendada' ? 'para' : 'em'} ${dateBr(S.date)}</p></div><em class="mb-pill t-${S.status === 'concluida' ? 'ok' : (S.status === 'agendada' ? 'mut' : 'blue')}">${esc(situ)}</em></div>
        <div class="ew-imp"><span class="ew-imp-ic"></span><div><strong>Estoque</strong><p class="io-sub">${stockTxt}</p></div><strong class="ew-imp-v">${parts.length && deducts() ? `− ${money(c.stock)}` : ''}</strong></div>
        <div class="ew-imp"><span class="ew-imp-ic is-fin"></span><div><strong>Financeiro</strong><p class="io-sub">${finTxt}</p></div><strong class="ew-imp-v">${finOn ? money(c.payable) : ''}</strong></div>
        ${nextTxt ? `<div class="ew-imp"><span class="ew-imp-ic is-man"></span><div><strong>${p ? 'Plano preventivo' : 'Próxima'}</strong><p class="io-sub">Próxima em ${esc(nextTxt)}, o que vier primeiro.</p></div></div>` : ''}
        <div class="ew-imp"><span class="ew-imp-ic"></span><div><strong>Máquina</strong><p class="io-sub">${machTxt}</p></div></div>
      </div>`;
  }

  // ---- resumo lateral
  function summary() {
    const m = machine();
    const c = costs();
    const situ = (SITUS.find(([k]) => k === S.status) || [])[1];
    const box = $('[data-mf-summary]');
    if (!box) return;
    box.innerHTML = `<h3 class="io-h2" style="font-size:15px;font-weight:800;margin:0 0 6px">Resumo</h3>
      <div class="cw-sum"><span>Máquina</span><strong>${esc(m ? m.name : '—')}</strong></div>
      <div class="cw-sum"><span>Serviço</span><strong>${esc(S.description || '—')}</strong></div>
      <div class="cw-sum"><span>Situação</span><strong>${esc(situ)}</strong></div>
      <div class="cw-sum"><span>Quem fez</span><strong>${esc(S.who === 'oficina' ? (S.supplier || 'Oficina') : (S.responsible || 'Equipe da fazenda'))}</strong></div>
      <div class="cw-sum is-total"><span>Custo</span><strong>${money(c.total)}</strong></div>
      ${E ? '' : '<p class="mb-muted" style="margin:10px 0 0">Rascunho salvo neste navegador.</p>'}`;
    const nt = $('[data-mf-navtotal]');
    if (nt) nt.innerHTML = S.step >= 3 && c.total ? `Total <strong>${money(c.total)}</strong>` : '';
  }

  // ---- navegação e validação
  const err = $('[data-mf-error]');
  const showErr = (msg) => { if (!err) return; err.textContent = msg || ''; err.classList.toggle('io-hidden', !msg); if (msg) err.scrollIntoView({ behavior: 'smooth', block: 'center' }); };
  function check(n) {
    if (n >= 1) {
      if (!S.asset) return [1, 'Escolha a máquina.'];
      if (!S.description.trim()) return [1, S.type === 'corretiva' ? 'Conte o que aconteceu com a máquina.' : 'Informe o serviço.'];
    }
    if (n >= 2) {
      if (!S.date) return [2, 'Informe a data.'];
      if (S.who === 'oficina' && !S.supplier.trim()) return [2, 'Informe a oficina ou o prestador.'];
    }
    if (n >= 3) {
      for (const p of S.parts) {
        const q = qtyNum(p.unit, p.quantity);
        if (q <= 0) return [3, `Informe a quantidade de “${p.description || 'peça'}”.`];
        if (p.source !== 'estoque' && !p.description.trim()) return [3, 'Descreva a peça comprada fora.'];
        if (p.source === 'estoque' && deducts()) {
          const o = stockBy[stockKey(p.input_id, p.unit)];
          const av = (o ? o.available : 0) + (prevOut[stockKey(p.input_id, p.unit)] || 0);
          if (q - av > 0.0001) return [3, `Estoque insuficiente de ${p.description}: tem ${fmt(av)} ${p.unit}.`];
        }
      }
      if (S.fin.on && finAllowed()) {
        if (S.fin.mode !== 'cartao' && !S.fin.account) return [3, 'Escolha a conta do pagamento.'];
        if (S.fin.mode === 'cartao' && !S.fin.card) return [3, 'Escolha o cartão.'];
        const n2 = S.fin.count === 'mais' ? Number(S.fin.many) : Number(S.fin.count);
        if (S.fin.mode !== 'vista' && (!n2 || n2 < 1 || n2 > 120)) return [3, 'Informe quantas parcelas (até 120).'];
      }
    }
    return null;
  }
  const RENDER = { 1: step1, 2: step2, 3: step3, 4: step4 };
  function render() {
    const pane = $(`[data-mf-step="${S.step}"]`);
    if (S.step === 4) $('[data-mf-review]').innerHTML = step4();
    else pane.innerHTML = RENDER[S.step]();
    $$('[data-mf-step]').forEach((el) => el.classList.toggle('io-hidden', Number(el.dataset.mfStep) !== S.step));
    $$('[data-mf-goto]').forEach((b) => {
      const n = Number(b.dataset.mfGoto);
      b.classList.toggle('is-on', n === S.step);
      b.classList.toggle('is-done', n < S.step);
      if (n === S.step) b.setAttribute('aria-current', 'step'); else b.removeAttribute('aria-current');
      $('span', b).textContent = n < S.step ? '✓' : String(n);
    });
    $('[data-mf-prev]').textContent = S.step === 1 ? 'Cancelar' : 'Voltar';
    $('[data-mf-next]').classList.toggle('io-hidden', S.step === 4);
    $('[data-mf-next]').textContent = ['', 'Continuar', 'Continuar para peças e custos', 'Continuar para conferir'][S.step] || 'Continuar';
    $('[data-mf-submit]').classList.toggle('io-hidden', S.step !== 4);
    if (S.step === 1) updateMachCount();
    summary();
    saveDraft();
  }
  function go(n) {
    if (n > S.step) {
      const bad = check(n - 1);
      if (bad) { S.step = bad[0]; render(); showErr(bad[1]); return; }
    }
    showErr('');
    S.step = Math.max(1, Math.min(4, n));
    render();
    window.scrollTo({ top: 0, behavior: 'smooth' });
  }
  function updateMachCount() {
    const el = $('[data-mf-mcount]');
    if (!el) return;
    const n = $$('[data-mf-mach]').length;
    el.textContent = `${n} de ${MACH.length} ${MACH.length === 1 ? 'máquina' : 'máquinas'}`;
  }
  $$('[data-mf-goto]').forEach((b) => b.addEventListener('click', () => go(Number(b.dataset.mfGoto))));
  $('[data-mf-next]').addEventListener('click', () => go(S.step + 1));
  $('[data-mf-prev]').addEventListener('click', () => {
    if (S.step === 1) { location.href = D.back_url || (E ? `/insumos/patrimonio/manutencoes?id=${E.id}` : '/insumos/patrimonio/manutencoes'); return; }
    go(S.step - 1);
  });

  // ---- eventos (delegação)
  const rerender = () => render();
  form.addEventListener('click', (e) => {
    const t = e.target;
    let b;
    if ((b = t.closest('[data-mf-mach]'))) {
      if (S.asset !== b.dataset.mfMach) { S.asset = b.dataset.mfMach; if (S.plan && S.plan !== 'outro') { S.plan = ''; } }
      pickOpen = false;
      rerender();
      $('[data-mf-change]')?.focus({ preventScroll: true });
      return undefined;
    }
    if (t.closest('[data-mf-change]')) {
      pickOpen = true;
      rerender();
      $('[data-mf-q]')?.focus();
      return undefined;
    }
    if ((b = t.closest('[data-mf-group]'))) { S.group = b.dataset.mfGroup; return rerender(); }
    if ((b = t.closest('[data-mf-type]'))) { S.type = b.dataset.mfType; if (S.type !== 'preventiva') S.plan = ''; if (S.type === 'corretiva' && S.status === 'em_andamento') S.stopped = true; return rerender(); }
    if ((b = t.closest('[data-mf-plan]'))) {
      if (b.dataset.mfPlan === 'outro') { S.plan = 'outro'; } else { const p = (D.plans || []).find((x) => String(x.id) === b.dataset.mfPlan); if (p) pickPlan(p); }
      return rerender();
    }
    if ((b = t.closest('[data-mf-status]'))) {
      S.status = b.dataset.mfStatus;
      if (S.status === 'em_andamento' && S.type === 'corretiva') S.stopped = true;
      if (S.status !== 'concluida') S.fin.on = false;
      return rerender();
    }
    if ((b = t.closest('[data-mf-who]'))) { S.who = b.dataset.mfWho; return rerender(); }
    if ((b = t.closest('[data-mf-prm]'))) { S.parts.splice(Number(b.dataset.mfPrm), 1); return rerender(); }
    if (t.closest('[data-mf-addout]')) { S.parts.push({ source: 'fora', input_id: null, description: '', unit: 'un', quantity: '1', unit_cost: '' }); rerender(); const ins = $$('[data-mf-pd]'); ins[ins.length - 1]?.focus(); return undefined; }
    if ((b = t.closest('[data-mf-mode]'))) { S.fin.mode = b.dataset.mfMode; if (S.fin.mode === 'vista') S.fin.count = 1; else if (Number(S.fin.count) < 2 && S.fin.count !== 'mais') S.fin.count = S.fin.mode === 'cartao' ? 1 : 2; return rerender(); }
    return undefined;
  });
  form.addEventListener('input', (e) => {
    const t = e.target;
    if (t.matches('[data-mf-q]')) { S.q = t.value; const list = $('[data-mf-mlist]'); if (list) list.innerHTML = machineList(); updateMachCount(); return; }
    if (t.matches('[data-mf-f]')) { if (t.dataset.mfF === 'contact') t.value = maskPhone(t.value); S[t.dataset.mfF] = t.value; summary(); saveDraft(); return; }
    if (t.matches('[data-mf-dec]')) { t.value = maskDec(t.value); S[t.dataset.mfDec] = t.value; if (S.step === 3) refresh3(); else { summary(); saveDraft(); } return; }
    if (t.matches('[data-mf-pq]')) { const p = S.parts[Number(t.dataset.mfPq)]; t.value = qtyMask(p.unit, t.value); p.quantity = t.value; refresh3(); return; }
    if (t.matches('[data-mf-pv]')) { const p = S.parts[Number(t.dataset.mfPv)]; t.value = maskDec(t.value); p.unit_cost = t.value; refresh3(); return; }
    if (t.matches('[data-mf-pd]')) { S.parts[Number(t.dataset.mfPd)].description = t.value; saveDraft(); return; }
    if (t.matches('[data-mf-fin="many"]')) { t.value = t.value.replace(/\D/g, '').slice(0, 3); S.fin.many = t.value; saveDraft(); }
  });
  form.addEventListener('change', (e) => {
    const t = e.target;
    if (t.matches('[data-mf-stopped]')) { S.stopped = t.checked; return rerender(); }
    if (t.matches('[data-mf-finon]')) { S.fin.on = t.checked; return rerender(); }
    if (t.matches('[data-mf-addstock]')) {
      const o = stockBy[t.value];
      if (o) S.parts.push({ source: 'estoque', input_id: o.input_id, description: o.name, unit: o.unit, quantity: INT_UNITS.test(o.unit) ? '1' : '', unit_cost: toDec(o.unit_cost) });
      rerender();
      const qs = $$('[data-mf-pq]');
      qs[qs.length - 1]?.focus();
      return undefined;
    }
    if (t.matches('[data-mf-fin]')) { S.fin[t.dataset.mfFin] = t.value; return t.dataset.mfFin === 'count' ? rerender() : saveDraft(); }
    if (t.matches('[data-mf-f]')) { S[t.dataset.mfF] = t.value; if (S.step === 2) rerender(); }
    return undefined;
  });
  // Etapa 3: atualiza números sem perder o foco do campo que está sendo digitado.
  function refresh3() {
    const c = costs();
    const tot = $('.mf-total');
    if (tot) tot.innerHTML = `<span class="mb-muted">estoque ${money(c.stock)} + comprado ${money(c.outside)} + serviço ${money(c.service)}${c.legacy ? ` + peças ${money(c.legacy)}` : ''}</span><strong>${money(c.total)}</strong>`;
    $$('.mf-prow:not(.is-out)').forEach((row) => {
      const i = Number($('[data-mf-pq]', row)?.dataset.mfPq);
      const p = S.parts[i];
      if (!p) return;
      const tmp = document.createElement('div');
      tmp.innerHTML = stockRow(p, i);
      const info = $('.mf-pinfo', tmp);
      $('.mf-pinfo', row).innerHTML = info.innerHTML;
      row.classList.toggle('is-bad', tmp.firstElementChild.classList.contains('is-bad'));
    });
    const fb = $('[data-mf-finbox]');
    if (fb && !fb.contains(document.activeElement)) fb.innerHTML = finBlock();
    summary();
    saveDraft();
  }

  // ---- arquivo com arrastar e soltar
  const MAX_FILE = 10 * 1024 * 1024;
  $$('[data-df]').forEach((box) => {
    const input = $('[data-df-input]', box);
    const title = $('[data-df-title]', box);
    const sub = $('[data-df-sub]', box);
    const hint = sub.textContent;
    const show = (file) => {
      box.classList.remove('is-bad', 'has-file');
      if (!file) { title.textContent = 'Arraste o arquivo aqui ou clique para escolher'; sub.textContent = hint; return; }
      const okType = /pdf$/i.test(file.type) || /^image\//i.test(file.type) || /\.(pdf|jpe?g|png|webp|heic)$/i.test(file.name);
      if (!okType || file.size > MAX_FILE) { input.value = ''; box.classList.add('is-bad'); title.textContent = file.name; sub.textContent = okType ? 'Arquivo maior que 10 MB. Escolha outro.' : 'Envie um PDF ou uma foto.'; return; }
      box.classList.add('has-file');
      title.textContent = file.name;
      sub.textContent = `${(file.size / 1024 / 1024).toLocaleString('pt-BR', { maximumFractionDigits: 1 })} MB · clique para trocar`;
    };
    input.addEventListener('change', () => show(input.files[0]));
    ['dragenter', 'dragover'].forEach((ev) => box.addEventListener(ev, (e) => { e.preventDefault(); box.classList.add('is-over'); }));
    ['dragleave', 'drop'].forEach((ev) => box.addEventListener(ev, (e) => { e.preventDefault(); box.classList.remove('is-over'); }));
    box.addEventListener('drop', (e) => { const f = e.dataTransfer?.files?.[0]; if (!f) return; const dt = new DataTransfer(); dt.items.add(f); input.files = dt.files; show(f); });
  });

  // ---- envio
  let sending = false;
  form.addEventListener('submit', (e) => {
    const bad = check(4);
    if (bad) { e.preventDefault(); S.step = bad[0]; render(); showErr(bad[1]); return; }
    if (sending) { e.preventDefault(); return; }
    const finOn = S.fin.on && finAllowed();
    const count = S.fin.count === 'mais' ? Number(S.fin.many) : Number(S.fin.count);
    const parc = finOn && S.fin.mode !== 'vista' && count > 1;
    const fields = {
      asset_id: S.asset, plan_id: S.plan && S.plan !== 'outro' ? S.plan : '', maintenance_type: S.type, status: S.status,
      description: S.description.trim(), maintenance_date: S.date,
      meter_reading_hours: S.status === 'agendada' ? '' : S.meter,
      who: S.who, responsible_name: S.responsible, supplier_name: S.who === 'oficina' ? S.supplier : '', supplier_contact: S.contact,
      machine_stopped: S.status === 'em_andamento' && S.stopped ? '1' : '', notes: S.notes, service_cost: S.service,
      next_due_date: S.status === 'agendada' ? S.date : (planSel() ? '' : S.next_date),
      next_due_hours: S.status === 'agendada' ? S.due_meter : (planSel() ? '' : S.next_meter),
      legacy_parts_cost: !S.parts.length && S.legacy ? String(S.legacy).replace('.', ',') : '',
      parts_json: JSON.stringify(S.parts.map((p) => ({ source: p.source, input_id: p.input_id, description: p.description, unit: p.unit,
        quantity: qtyNum(p.unit, p.quantity), unit_cost: num(p.unit_cost) }))),
      create_finance_expense: finOn ? '1' : '',
      finance_account_id: finOn ? (S.fin.account || (D.accounts[0] || {}).id || '') : '',
      finance_credit_card_id: finOn && S.fin.mode === 'cartao' ? S.fin.card : '',
      finance_payment_method: finOn ? (S.fin.mode === 'cartao' ? 'Cartão de crédito' : (S.fin.mode === 'vista' ? S.fin.method : 'Boleto')) : '',
      finance_payment_condition: parc ? 'a_prazo' : 'a_vista',
      finance_installment_count: parc ? String(count) : '1',
      finance_installment_frequency: parc ? 'mensal' : '',
      finance_first_installment_date: parc ? (S.fin.mode === 'cartao' ? addDays(S.date, 30) : S.fin.first) : '',
    };
    const box = $('[data-mf-hidden]');
    box.innerHTML = Object.entries(fields).map(([k, v]) => `<input type="hidden" name="${k}" value="${esc(v == null ? '' : v)}">`).join('');
    sending = true;
    const btn = $('[data-mf-submit]');
    btn.disabled = true;
    btn.textContent = 'Salvando…';
    // O rascunho só é apagado quando a lista confirma que salvou (se der erro, nada se perde).
  });
  window.addEventListener('pageshow', (e) => { if (e.persisted) { sending = false; const btn = $('[data-mf-submit]'); btn.disabled = false; btn.textContent = 'Salvar manutenção'; } });

  render();
}());
