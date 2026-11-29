/* Compra em 4 etapas: Nota → Itens → Pagamento → Conferir.
   O rascunho é salvo sozinho neste navegador a cada mudança; nada vai para o servidor antes do "Confirmar compra". */
(function () {
  'use strict';
  const page = document.querySelector('[data-cw-page]');
  const dataEl = document.querySelector('[data-cw-data]');
  const form = document.querySelector('[data-cw-form]');
  if (!page || !dataEl || !form) return;
  const D = JSON.parse(dataEl.textContent || '{}');
  const DRAFT_KEY = 'sisfarm.compra.rascunho';
  const CATALOG = D.catalog || [];
  const REFERENCES = D.references || [];
  const TYPES = D.types || [];
  const TYPE = Object.fromEntries(TYPES.map((t) => [t.key, t]));
  const byName = (name) => CATALOG.find((c) => c.name.toLowerCase() === String(name || '').trim().toLowerCase());
  const $ = (sel, root) => (root || page).querySelector(sel);
  const $$ = (sel, root) => Array.from((root || page).querySelectorAll(sel));

  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const plain = (v) => String(v || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase().trim();
  const num = (raw) => {
    let t = String(raw == null ? '' : raw).replace(/R\$/g, '').trim().replace(/\s/g, '');
    if (!t) return null;
    if (t.includes(',')) t = t.replace(/\./g, '').replace(',', '.');
    else if (/^\d{1,3}(\.\d{3})+$/.test(t)) t = t.replace(/\./g, '');
    const n = Number(t);
    return Number.isFinite(n) ? n : NaN;
  };
  const fmt = (n, p) => Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: p == null ? 0 : p, maximumFractionDigits: p == null ? 2 : p });
  const money = (n) => `R$ ${fmt(n, 2)}`;
  const dateBr = (iso) => (iso ? iso.split('-').reverse().join('/') : '');
  const addMonths = (iso, k) => {
    const [y, m, d] = iso.split('-').map(Number);
    const t = new Date(Date.UTC(y, m - 1 + k, 1));
    const last = new Date(Date.UTC(t.getUTCFullYear(), t.getUTCMonth() + 1, 0)).getUTCDate();
    t.setUTCDate(Math.min(d, last));
    return t.toISOString().slice(0, 10);
  };
  const traceable = (it) => it.item_type === 'insumo_agricola' && it.category !== 'Outros Custos de Insumos';
  const groupLabel = (it) => {
    const known = byName(it.name);
    if (known) return known.group_label;
    const t = TYPE[it.type_key] || TYPES.find((x) => x.item_type === it.item_type && x.categories.includes(it.category));
    return t ? t.group_label : 'escolha o tipo';
  };

  // ------------------------------------------------------------------ estado
  const blank = () => ({
    step: 1,
    note: { supplier: '', invoice: '', date: D.today, notes: '' },
    items: [],
    payment: { mode: 'vista', account_id: String((D.accounts.find((a) => a.default) || D.accounts[0] || {}).id || ''), method: (D.methods || [])[0] || 'PIX', count: '3', first_due: addMonths(D.today, 1), card_id: String((D.cards[0] || {}).id || ''), card_count: '1', installments: null },
    open: null,
  });
  const EDIT = D.edit || null;
  let S = blank();
  let fileName = '';
  if (EDIT) {
    S = { ...blank(), ...EDIT.state, note: { ...blank().note, ...EDIT.state.note }, payment: { ...blank().payment, ...EDIT.state.payment } };
    S.items.forEach((it) => { it.old_total = (num(it.packs) || 0) * (num(it.size) || 0); });
    const title = page.querySelector('.io-title');
    if (title) title.textContent = 'Corrigir compra';
    const sub = page.querySelector('[data-cw-sub]');
    if (sub) sub.textContent = 'Mude o que estiver errado. O que já foi usado do estoque fica como está.';
    const submit = page.querySelector('[data-cw-submit]');
    if (submit) submit.textContent = 'Salvar correção';
  } else try {
    const saved = JSON.parse(localStorage.getItem(DRAFT_KEY) || 'null');
    if (saved && saved.items && (saved.items.length || saved.note.supplier)) {
      S = { ...blank(), ...saved, note: { ...blank().note, ...saved.note }, payment: { ...blank().payment, ...saved.payment } };
      const restored = $('[data-cw-restored]');
      if (restored) restored.classList.remove('io-hidden');
    }
  } catch (e) { /* sem armazenamento: começa do zero */ }
  const save = () => { if (EDIT) return; try { localStorage.setItem(DRAFT_KEY, JSON.stringify(S)); } catch (e) { /* ignora */ } };

  const itemTotal = (it) => (num(it.packs) || 0) * (num(it.price) || 0);
  const total = () => Math.round(S.items.reduce((s, it) => s + itemTotal(it), 0) * 100) / 100;

  // ------------------------------------------------------------------ parcelas
  function buildParcels() {
    const n = Math.max(1, parseInt(S.payment.count, 10) || 1);
    const cents = Math.round(total() * 100);
    const base = Math.floor(cents / n);
    const rest = cents % n;
    return Array.from({ length: n }, (_, i) => ({ due_date: addMonths(S.payment.first_due || D.today, i), amount: fmt((base + (i < rest ? 1 : 0)) / 100, 2) }));
  }
  function parcels() {
    const n = Math.max(1, parseInt(S.payment.count, 10) || 1);
    if (!S.payment.installments || S.payment.installments.length !== n) S.payment.installments = buildParcels();
    return S.payment.installments;
  }
  const parcelSum = () => parcels().reduce((s, p) => s + (num(p.amount) || 0), 0);

  // ------------------------------------------------------------------ validação por etapa
  function problem(step) {
    if (step >= 1) {
      if (!S.note.supplier.trim()) return [1, 'Informe de quem você comprou.'];
      if (!S.note.date) return [1, 'Informe a data da compra.'];
    }
    if (step >= 2) {
      if (!S.items.length) return [2, 'Adicione pelo menos um item da nota.'];
      for (let i = 0; i < S.items.length; i += 1) {
        const it = S.items[i];
        const tag = S.items.length > 1 ? `Item ${i + 1} (${it.name}): ` : '';
        if (!it.item_type || !it.category) return [2, tag + 'escolha o tipo e a categoria do item novo.', i];
        if (!it.unit) return [2, tag + 'escolha a unidade.', i];
        if (!(num(it.packs) > 0)) return [2, tag + 'informe quantas embalagens vieram.', i];
        if (!(num(it.size) > 0)) return [2, tag + 'informe quanto tem cada embalagem.', i];
        if (!(num(it.price) >= 0) || it.price === '') return [2, tag + 'informe o preço por embalagem.', i];
        if (it.manufacture_date && it.expiration_date && it.manufacture_date > it.expiration_date) return [2, tag + 'a fabricação não pode ser depois da validade.', i];
        if (it.used && (num(it.packs) || 0) * (num(it.size) || 0) + 1e-9 < it.used) return [2, tag + `já saíram ${it.used_label} desta compra; a quantidade não pode ficar menor.`, i];
      }
    }
    if (step >= 3) {
      const p = S.payment;
      if (p.mode === 'prazo') {
        if (!p.account_id) return [3, 'Escolha a conta que vai pagar as parcelas.'];
        if (!p.first_due) return [3, 'Informe o primeiro vencimento.'];
        if (parcels().some((x) => !x.due_date || !(num(x.amount) >= 0))) return [3, 'Confira datas e valores das parcelas.'];
        if (Math.abs(parcelSum() - total()) > 0.01) return [3, `A soma das parcelas (${money(parcelSum())}) não bate com a nota (${money(total())}).`];
      }
      if (p.mode === 'cartao' && !p.card_id) return [3, 'Escolha o cartão.'];
    }
    return null;
  }
  function showError(msg) {
    const el = $('[data-cw-error]');
    el.textContent = msg || '';
    el.classList.toggle('io-hidden', !msg);
  }

  // ------------------------------------------------------------------ render
  // máscaras: embalagens inteiras; tamanho, preço e mínimo em centavos (100 → 1,00)
  const maskWhole = (raw) => { const d = String(raw || '').replace(/\D/g, '').replace(/^0+/, '').slice(0, 6); return d ? Number(d).toLocaleString('pt-BR') : ''; };
  const maskCents = (raw) => {
    const d = String(raw || '').replace(/\D/g, '').replace(/^0+/, '').slice(0, 9);
    if (!d) return '';
    const p = d.padStart(3, '0');
    return `${Number(p.slice(0, -2)).toLocaleString('pt-BR')},${p.slice(-2)}`;
  };
  const asCents = (v) => { const n = num(v); return n && !Number.isNaN(n) ? n.toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 }) : ''; };
  const asWhole = (v) => { const n = num(v); return n && !Number.isNaN(n) ? Math.round(n).toLocaleString('pt-BR') : ''; };
  const MASKS = { packs: maskWhole, size: maskCents, price: maskCents, minimum: maskCents };
  S.items.forEach((it) => {
    it.packs = asWhole(it.packs); it.size = asCents(it.size); it.price = asCents(it.price); it.minimum = asCents(it.minimum);
  });
  const missing = (it) => ({ packs: !(num(it.packs) > 0), size: !(num(it.size) > 0), price: !(num(it.price) > 0), type: !it.item_type || !it.category });
  const isDone = (it) => { const m = missing(it); return !m.packs && !m.size && !m.price && !m.type; };
  const calcLine = (it) => {
    const p = num(it.packs) || 0; const sz = num(it.size) || 0; const pr = num(it.price) || 0;
    return {
      qty: p && sz ? `${fmt(p * sz)} ${it.unit || ''}` : '—',
      detail: isDone(it) ? `${money(p * pr)} · ${money(pr / sz)} por ${it.unit}` : 'complete a linha',
    };
  };

  function itemHtml(it, i) {
    const known = byName(it.name);
    const units = known ? [known.unit] : (((TYPE[it.type_key] || TYPES.find((t) => t.item_type === it.item_type && t.categories.includes(it.category))) || {}).units || {})[it.category] || [];
    const m = missing(it);
    const done = isDone(it);
    const c = calcLine(it);
    const typeChips = known ? '' : `<div class="cw-newtype"><span class="cw-lab">Item novo: que tipo é?${m.type ? ' <i>falta</i>' : ''}</span><div class="cw-types">${TYPES.map((t) => `<button type="button" class="cw-type${it.type_key === t.key ? ' is-on' : ''}" data-cw-type="${t.key}">${esc(t.label)}</button>`).join('')}</div>
      ${it.type_key ? `<div class="cw-seg cw-seg-sm"><label class="cw-cell"><span class="cw-lab">Categoria</span><select data-cw-i="category">${TYPE[it.type_key].categories.map((x) => `<option${x === it.category ? ' selected' : ''}>${esc(x)}</option>`).join('')}</select></label>
        <label class="cw-cell"><span class="cw-lab">Unidade</span><select data-cw-i="unit">${(units.length ? units : ['—']).map((u) => `<option${u === it.unit ? ' selected' : ''}>${esc(u)}</option>`).join('')}</select></label></div>` : ''}</div>`;
    const cell = (key, label, input, extraCls) => `<label class="cw-cell${m[key] ? ' is-miss' : ''}${extraCls || ''}"><span class="cw-lab">${label}${m[key] ? ' <i>falta</i>' : ''}</span>${input}</label>`;
    const trace = traceable(it);
    const extraLabel = it.open_extra ? `− Ocultar ${trace ? 'fabricação e aviso de mínimo' : 'aviso de mínimo'}` : `+ ${trace ? 'Fabricação e aviso de mínimo' : 'Aviso de mínimo'}`;
    const removeBtn = it.used
      ? `<span class="io-pill io-tone-amber" title="Já usado: não pode sair da nota">já usado ${esc(it.used_label)}</span>`
      : `<button type="button" class="io-btn is-ghost is-sm cw-remove" data-cw-remove aria-label="Remover ${esc(it.name)}">Remover</button>`;
    return `<article class="cw-item${done ? '' : ' is-todo'}" data-cw-index="${i}" aria-label="Item ${i + 1}: ${esc(it.name)}">
      <div class="cw-ihead">
        <span class="cw-num${done ? ' is-done' : ''}" data-cw-num>${done ? '✓' : i + 1}</span>
        <span class="cw-iname"><strong>${esc(it.name)}</strong><span class="cw-imeta"><span class="io-pill io-tone-green">vai para: ${esc(groupLabel(it))}</span>${known ? `tem ${esc(known.stock)} no estoque` : '<span class="io-pill io-tone-blue">item novo</span>'}</span></span>
        ${removeBtn}
      </div>
      ${typeChips}
      <div class="cw-seg">
        ${cell('packs', 'Embalagens', `<span class="cw-val"><input type="text" inputmode="numeric" data-cw-i="packs" value="${esc(it.packs)}" placeholder="0" autocomplete="off"><b>un.</b></span>`)}
        ${cell('size', 'Cada uma tem', `<span class="cw-val"><input type="text" inputmode="numeric" data-cw-i="size" value="${esc(it.size)}" placeholder="0,00" autocomplete="off"><b data-cw-unit>${esc(it.unit || '')}</b></span>`)}
        ${cell('price', 'Preço de cada', `<span class="cw-val"><b>R$</b><input type="text" inputmode="numeric" data-cw-i="price" value="${esc(it.price)}" placeholder="0,00" autocomplete="off"></span>`)}
        <div class="cw-cell is-out"><span class="cw-lab">Entra no estoque</span><strong data-cw-qty>${esc(c.qty)}</strong><small data-cw-detail>${esc(c.detail)}</small></div>
      </div>
      <div class="cw-extra">
        ${trace ? `<div class="cw-seg cw-seg-sm">
          <label class="cw-cell"><span class="cw-lab">Lote <i class="is-opt">opcional</i></span><input type="text" maxlength="120" data-cw-i="batch" value="${esc(it.batch)}" placeholder="Como está na embalagem"></label>
          <label class="cw-cell"><span class="cw-lab">Validade <i class="is-opt">opcional</i></span><input type="date" data-cw-i="expiration_date" value="${esc(it.expiration_date)}"></label>
          ${it.open_extra ? `<label class="cw-cell"><span class="cw-lab">Fabricação <i class="is-opt">opcional</i></span><input type="date" data-cw-i="manufacture_date" value="${esc(it.manufacture_date)}"></label>` : ''}
        </div>` : ''}
        ${it.open_extra ? `<div class="cw-seg cw-seg-sm cw-seg-min">
          <label class="cw-cell"><span class="cw-lab">Avisar quando tiver menos de <i class="is-opt">opcional</i></span><span class="cw-val"><input type="text" inputmode="numeric" data-cw-i="minimum" value="${esc(it.minimum)}" placeholder="0,00" autocomplete="off"><b>${esc(it.unit || '')}</b></span></label>
          <div class="cw-cell is-hint"><span>O aviso aparece na Visão geral quando o estoque de ${esc(it.name)} chegar nesse ponto.</span></div>
        </div>` : ''}
        <button type="button" class="cw-link-btn" data-cw-extra aria-expanded="${it.open_extra ? 'true' : 'false'}">${extraLabel}</button>
      </div>
    </article>`;
  }

  function renderTodo() {
    const todo = S.items.filter((it) => !isDone(it)).length;
    const box = $('[data-cw-todo]');
    if (box) {
      box.innerHTML = !S.items.length ? '' : todo
        ? `<button type="button" class="io-btn is-sm cw-todo-btn" data-cw-goto-missing>${todo === 1 ? '1 item falta completar' : `${todo} itens faltam completar`} · Ir para o que falta</button>`
        : '<span class="io-pill io-tone-green cw-alldone">✓ Todos os itens completos</span>';
    }
    const count = $('[data-cw-count]');
    if (count) count.textContent = S.items.length ? `${S.items.length} ${S.items.length === 1 ? 'item' : 'itens'} na nota${todo ? ` · ${todo} por completar` : ' · todos completos'}` : '';
    $('[data-cw-total]').textContent = money(total());
  }

  function renderItems() {
    const box = $('[data-cw-items]');
    box.innerHTML = S.items.length ? S.items.map(itemHtml).join('') : '<div class="io-empty" style="padding:18px"><strong>Nenhum item ainda</strong><span>Use a busca acima para adicionar o primeiro.</span></div>';
    renderTodo();
  }
  function refreshItemNumbers(i) {
    const card = $(`[data-cw-index="${i}"]`);
    if (!card) return;
    const it = S.items[i];
    const m = missing(it);
    const done = isDone(it);
    card.classList.toggle('is-todo', !done);
    ['packs', 'size', 'price'].forEach((k) => {
      const el = $(`[data-cw-i="${k}"]`, card);
      const cellEl = el && el.closest('.cw-cell');
      if (!cellEl) return;
      cellEl.classList.toggle('is-miss', m[k]);
      const lab = $('.cw-lab', cellEl);
      const flag = $('i', lab);
      if (m[k] && !flag) lab.insertAdjacentHTML('beforeend', ' <i>falta</i>');
      if (!m[k] && flag) flag.remove();
    });
    const badge = $('[data-cw-num]', card);
    if (badge) { badge.textContent = done ? '✓' : String(i + 1); badge.classList.toggle('is-done', done); }
    const c = calcLine(it);
    $('[data-cw-qty]', card).textContent = c.qty;
    $('[data-cw-detail]', card).textContent = c.detail;
    renderTodo();
  }
  function focusItem(i, selector) {
    const card = $(`[data-cw-index="${i}"]`);
    if (!card) return;
    const target = $(selector || '.cw-cell.is-miss input, .cw-type, [data-cw-i="packs"]', card) || $('[data-cw-i="packs"]', card);
    card.scrollIntoView({ block: 'center', behavior: window.matchMedia('(prefers-reduced-motion: reduce)').matches ? 'auto' : 'smooth' });
    if (target) setTimeout(() => target.focus({ preventScroll: true }), 120);
  }

  function renderPayment() {
    const p = S.payment;
    if (EDIT && EDIT.paid) {
      $$('[data-cw-mode], [data-cw-p], [data-cw-parc], [data-vr-open]').forEach((el) => { el.disabled = true; });
      const nofin = $('[data-cw-nofin]');
      nofin.textContent = `Esta nota já tem ${EDIT.paid} ${EDIT.paid === 1 ? 'parcela paga' : 'parcelas pagas'}: o pagamento e o total não podem mudar aqui. Para isso, estorne o pagamento no Financeiro.`;
      nofin.classList.remove('io-hidden');
    }
    $$('[data-cw-mode]').forEach((b) => { const on = b.dataset.cwMode === p.mode; b.classList.toggle('is-on', on); b.setAttribute('aria-checked', on ? 'true' : 'false'); });
    $$('[data-cw-pay]').forEach((el) => el.classList.toggle('io-hidden', !el.dataset.cwPay.split(' ').includes(p.mode)));
    $$('[data-cw-p]').forEach((el) => { if (p[el.dataset.cwP] != null && el.value !== String(p[el.dataset.cwP])) el.value = p[el.dataset.cwP]; });
    if (!(EDIT && EDIT.paid)) $('[data-cw-nofin]').classList.toggle('io-hidden', !(p.mode === 'vista' && !p.account_id));
    if (p.mode === 'prazo') {
      const rows = parcels();
      const diff = Math.abs(parcelSum() - total()) <= 0.01;
      $('[data-cw-parcels]').innerHTML = `<div class="cw-parc is-head"><span>Parcela</span><span>Vencimento</span><span>Valor (R$)</span></div>` +
        rows.map((r, i) => `<div class="cw-parc"><strong>${i + 1}ª</strong><input type="date" data-cw-parc="${i}" data-k="due_date" value="${esc(r.due_date)}" aria-label="Vencimento da parcela ${i + 1}"><input type="text" inputmode="decimal" data-cw-parc="${i}" data-k="amount" value="${esc(r.amount)}" aria-label="Valor da parcela ${i + 1}"></div>`).join('') +
        `<div class="cw-parc-foot"><span class="${diff ? 'io-txt-green' : 'io-txt-red'}" style="font-weight:600" data-cw-parc-status>${diff ? '✓ Soma das parcelas bate com a nota' : `A soma (${money(parcelSum())}) não bate com a nota`}</span><button type="button" class="cw-link" data-cw-reparc>Dividir igual de novo</button></div>`;
    }
    if (p.mode === 'cartao') {
      const card = D.cards.find((c) => String(c.id) === String(p.card_id));
      $('[data-cw-card-info]').innerHTML = card
        ? `<strong>${esc(card.name)}</strong><br>Fecha dia ${card.closing_day} · vence dia ${card.due_day}. ${p.card_count > 1 ? `${p.card_count} parcelas nas próximas faturas.` : 'Entra na próxima fatura.'}`
        : (D.cards.length ? 'Escolha o cartão.' : 'Cadastre um cartão ao lado para lançar a compra direto na fatura.');
    }
  }

  function payLabel() {
    const p = S.payment;
    if (p.mode === 'prazo') { const r = parcels(); return `${r.length}x · 1ª em ${dateBr(r[0].due_date)}`; }
    if (p.mode === 'cartao') return `Cartão · ${p.card_count}x`;
    return p.account_id ? `À vista · ${p.method}` : 'À vista · fora do Financeiro';
  }
  function renderSummary() {
    const groups = {};
    S.items.forEach((it) => { const g = groupLabel(it); groups[g] = (groups[g] || 0) + itemTotal(it); });
    $('[data-cw-summary]').innerHTML = '<strong style="font-size:16px;margin-bottom:6px">Resumo da nota</strong>' +
      `<div class="cw-sum"><span>Fornecedor</span><strong>${esc(S.note.supplier) || '<span class="io-txt-muted">—</span>'}</strong></div>` +
      `<div class="cw-sum"><span>Nota</span><strong>${esc([S.note.invoice, dateBr(S.note.date)].filter(Boolean).join(' · ')) || '—'}</strong></div>` +
      (S.items.length ? Object.entries(groups).map(([g, v]) => `<div class="cw-sum"><span>${esc(g)}</span><strong>${money(v)}</strong></div>`).join('') : '<div class="cw-sum"><span>Itens</span><strong class="io-txt-muted">ainda nenhum</strong></div>') +
      `<div class="cw-sum"><span>Pagamento</span><strong>${S.step >= 3 ? esc(payLabel()) : '—'}</strong></div>` +
      (fileName ? `<div class="cw-sum cw-sum-file"><span>Anexo</span><strong title="${esc(fileName)}">${esc(fileName)}</strong></div>` : '') +
      `<div class="cw-sum is-total"><span>Total</span><strong>${money(total())}</strong></div>` +
      '<p style="margin:10px 0 0;font-size:12px;color:#7A857E">Nada é gravado antes da etapa 4. O rascunho fica salvo neste aparelho se você sair no meio.</p>';
    const sub = $('[data-cw-sub]');
    if (sub && S.step > 1 && S.note.supplier) sub.textContent = [S.note.invoice && `Nota ${S.note.invoice}`, S.note.supplier, dateBr(S.note.date), S.items.length && `${S.items.length} ${S.items.length === 1 ? 'item' : 'itens'}`].filter(Boolean).join(' · ');
  }

  function renderReview() {
    $('[data-cw-review]').innerHTML = '<div class="cw-rrow is-head"><span>Item</span><span>Estoque</span><span>Custo</span><span style="text-align:right">Subtotal</span></div>' +
      S.items.map((it) => {
        const known = byName(it.name);
        const added = (num(it.packs) || 0) * (num(it.size) || 0) - (it.old_total || 0);
        const before = known ? known.available : 0;
        const unit = it.unit;
        const lot = [it.batch && `lote ${it.batch}`, it.expiration_date && `vence ${dateBr(it.expiration_date)}`].filter(Boolean).join(' · ');
        return `<div class="cw-rrow"><span><strong>${esc(it.name)}</strong><small>${fmt(num(it.packs))} × ${fmt(num(it.size))} ${esc(unit)}${lot ? ' · ' + esc(lot) : ''}${known ? '' : ' · item novo'}</small></span>
          <span><span class="io-txt-muted">${fmt(before)} ${esc(unit)}</span> → <strong class="${added < 0 ? 'io-txt-amber' : 'io-txt-green'}">${fmt(before + added)} ${esc(unit)}</strong></span>
          <span class="io-txt-muted">${num(it.size) ? money((num(it.price) || 0) / num(it.size)) + ' por ' + esc(unit) : '—'}</span>
          <strong style="text-align:right">${money(itemTotal(it))}</strong></div>`;
      }).join('');
    const p = S.payment;
    let fin;
    if (p.mode === 'prazo') {
      const r = parcels();
      const acc = D.accounts.find((a) => String(a.id) === String(p.account_id));
      fin = `No Financeiro: <strong>${r.length} ${r.length === 1 ? 'parcela' : 'parcelas'}</strong> em contas a pagar (${r.map((x) => `${dateBr(x.due_date).slice(0, 5)}: ${money(num(x.amount))}`).join(', ')}), na conta ${esc(acc ? acc.name : '')}, por ${esc(p.method)}.`;
    } else if (p.mode === 'cartao') {
      const card = D.cards.find((c) => String(c.id) === String(p.card_id));
      fin = `No Financeiro: <strong>${money(total())}</strong> no ${esc(card ? card.name : 'cartão')}, em ${p.card_count}x.`;
    } else if (p.account_id) {
      const acc = D.accounts.find((a) => String(a.id) === String(p.account_id));
      fin = `No Financeiro: <strong>${money(total())}</strong> pago à vista em ${dateBr(S.note.date)}, na conta ${esc(acc ? acc.name : '')}, por ${esc(p.method)}.`;
    } else {
      fin = 'Sem conta escolhida: a compra entra no estoque, mas não vai para o Financeiro.';
    }
    $('[data-cw-review-fin]').innerHTML = fin;
    const nt = $('[data-cw-nav-total]');
    nt.innerHTML = `Total <strong>${money(total())}</strong>`;
  }

  function renderStep() {
    $$('[data-cw-step]').forEach((el) => el.classList.toggle('io-hidden', Number(el.dataset.cwStep) !== S.step));
    $$('[data-cw-goto]').forEach((b) => {
      const n = Number(b.dataset.cwGoto);
      b.classList.toggle('is-on', n === S.step);
      b.classList.toggle('is-done', n < S.step);
      if (n === S.step) b.setAttribute('aria-current', 'step'); else b.removeAttribute('aria-current');
      b.querySelector('span').textContent = n < S.step ? '✓' : String(n);
      b.querySelector('b').textContent = ['Nota', 'Itens', 'Pagamento', 'Conferir'][n - 1];
    });
    const last = S.step === 4;
    $('[data-cw-prev]').textContent = S.step === 1 ? 'Cancelar' : 'Voltar';
    $('[data-cw-next]').classList.toggle('io-hidden', last);
    $('[data-cw-next]').textContent = ['Continuar para itens', 'Continuar para pagamento', 'Continuar para conferir'][S.step - 1] || 'Continuar';
    $('[data-cw-submit]').classList.toggle('io-hidden', !last);
    $('[data-cw-nav-total]').classList.toggle('io-hidden', !last);
    if (S.step === 1) $$('[data-cw-note]').forEach((el) => { el.value = S.note[el.dataset.cwNote] || ''; });
    if (S.step === 2) renderItems();
    if (S.step === 3) renderPayment();
    if (S.step === 4) renderReview();
    renderSummary();
    checkDuplicate();
  }

  function go(step) {
    if (step > S.step) {
      const p = problem(step - 1);
      if (p) {
        showError(p[1]);
        if (p[0] !== S.step) { S.step = p[0]; renderStep(); }
        if (p[2] != null) { renderItems(); focusItem(p[2]); }
        return;
      }
    }
    showError('');
    S.step = Math.min(4, Math.max(1, step));
    save();
    renderStep();
    const main = $('.cw-main');
    if (main && main.getBoundingClientRect().top < 0) main.scrollIntoView({ block: 'start', behavior: window.matchMedia('(prefers-reduced-motion: reduce)').matches ? 'auto' : 'smooth' });
  }

  function checkDuplicate() {
    const box = $('[data-cw-dup]');
    if (!box) return;
    const inv = plain(S.note.invoice);
    const hit = inv && (D.notes || []).find((n) => plain(n.invoice) === inv && plain(n.supplier) === plain(S.note.supplier));
    box.textContent = hit ? `Já existe uma compra com a nota ${S.note.invoice} de ${hit.supplier}, lançada em ${hit.date}. Confira antes de continuar.` : '';
    box.classList.toggle('io-hidden', !hit);
  }

  // ------------------------------------------------------------------ busca de itens
  const search = $('[data-cw-search]');
  const sugg = $('[data-cw-sugg]');
  function renderSuggestions() {
    const q = plain(search.value);
    if (!q) { sugg.classList.add('io-hidden'); sugg.innerHTML = ''; return; }
    const inNote = new Set(S.items.map((it) => plain(it.name)));
    const hits = CATALOG.filter((c) => plain(c.name).includes(q) && !inNote.has(plain(c.name))).slice(0, 6);
    // Insumos comuns ainda não cadastrados: já vêm com tipo, categoria e unidade.
    const refs = REFERENCES.filter((r) => plain(r.name).includes(q) && !inNote.has(plain(r.name))).slice(0, Math.max(0, 6 - hits.length));
    const exact = CATALOG.some((c) => plain(c.name) === q) || REFERENCES.some((r) => plain(r.name) === q);
    sugg.innerHTML = hits.map((c) => `<button type="button" role="option" data-cw-pick="${esc(c.name)}">${esc(c.name)} <span>${esc(c.group_label)} · tem ${esc(c.stock)}</span></button>`).join('') +
      refs.map((r) => `<button type="button" role="option" data-cw-ref="${esc(r.name)}">${esc(r.name)} <span>${esc(r.group_label)} · novo no catálogo</span></button>`).join('') +
      (exact ? '' : `<button type="button" role="option" class="is-new" data-cw-new>+ Cadastrar “${esc(search.value.trim())}” como item novo</button>`);
    sugg.classList.remove('io-hidden');
  }
  function addItem(name, isNew) {
    const known = isNew ? null : byName(name);
    const it = { name: known ? known.name : name.trim(), item_type: known ? known.item_type : '', category: known ? known.category : '', unit: known ? known.unit : '', packs: '', size: '', price: '', batch: '', manufacture_date: '', expiration_date: '', minimum: known && known.minimum ? asCents(known.minimum) : '', type_key: '', open_extra: false };
    S.items.unshift(it);
    search.value = '';
    renderSuggestions();
    save();
    renderItems();
    renderSummary();
    focusItem(0, known ? '[data-cw-i="packs"]' : '.cw-type');
  }
  function addReference(name) {
    const ref = REFERENCES.find((r) => r.name === name);
    if (!ref) return;
    S.items.unshift({ name: ref.name, item_type: ref.item_type, category: ref.category, unit: ref.unit, packs: '', size: '', price: '', batch: '', manufacture_date: '', expiration_date: '', minimum: '', type_key: ref.type_key, open_extra: false });
    search.value = '';
    renderSuggestions();
    save();
    renderItems();
    renderSummary();
    focusItem(0, '[data-cw-i="packs"]');
  }
  search.addEventListener('input', renderSuggestions);
  search.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') {
      e.preventDefault();
      const firstBtn = sugg.querySelector('button');
      if (firstBtn) firstBtn.click();
    } else if (e.key === 'Escape') { search.value = ''; renderSuggestions(); }
  });
  sugg.addEventListener('click', (e) => {
    const pick = e.target.closest('[data-cw-pick]');
    const ref = e.target.closest('[data-cw-ref]');
    if (pick) addItem(pick.dataset.cwPick, false);
    else if (ref) addReference(ref.dataset.cwRef);
    else if (e.target.closest('[data-cw-new]')) addItem(search.value, true);
  });

  // ------------------------------------------------------------------ eventos
  $('[data-cw-items]').addEventListener('click', (e) => {
    const card = e.target.closest('[data-cw-index]');
    if (!card) return;
    const i = Number(card.dataset.cwIndex);
    const it = S.items[i];
    if (e.target.closest('[data-cw-remove]')) { S.items.splice(i, 1); save(); renderItems(); renderSummary(); return; }
    if (e.target.closest('[data-cw-extra]')) { it.open_extra = !it.open_extra; save(); renderItems(); if (it.open_extra) focusItem(i, '[data-cw-i="minimum"]'); return; }
    const typeBtn = e.target.closest('[data-cw-type]');
    if (typeBtn) {
      const t = TYPE[typeBtn.dataset.cwType];
      it.type_key = t.key;
      it.item_type = t.item_type;
      it.category = t.categories[0];
      it.unit = (t.units[it.category] || [])[0] || '';
      save(); renderItems(); renderSummary();
      focusItem(i, '[data-cw-i="packs"]');
    }
  });
  page.addEventListener('click', (e) => {
    if (!e.target.closest('[data-cw-goto-missing]')) return;
    const idx = S.items.findIndex((it) => !isDone(it));
    if (idx >= 0) focusItem(idx);
  });
  const onItemInput = (e) => {
    const card = e.target.closest('[data-cw-index]');
    const key = e.target.dataset.cwI;
    if (!card || !key) return;
    const i = Number(card.dataset.cwIndex);
    const it = S.items[i];
    if (MASKS[key]) {
      const masked = MASKS[key](e.target.value);
      if (masked !== e.target.value) e.target.value = masked;
    }
    it[key] = e.target.value;
    if (key === 'category') {
      const units = (TYPE[it.type_key] || { units: {} }).units[it.category] || [];
      if (!units.includes(it.unit)) it.unit = units[0] || '';
      S.payment.installments = null;
      renderItems();
    } else if (key === 'unit') {
      renderItems();
    } else {
      if (key === 'packs' || key === 'price') S.payment.installments = null;
      if (key !== 'minimum' && key !== 'batch') refreshItemNumbers(i);
    }
    save();
    renderSummary();
  };
  $('[data-cw-items]').addEventListener('input', onItemInput);
  $('[data-cw-items]').addEventListener('change', (e) => { if (e.target.tagName === 'SELECT') onItemInput(e); });

  $$('[data-cw-note]').forEach((el) => el.addEventListener('input', () => { S.note[el.dataset.cwNote] = el.value; save(); renderSummary(); checkDuplicate(); }));
  $$('[data-cw-supplier]').forEach((b) => b.addEventListener('click', () => { S.note.supplier = b.dataset.cwSupplier; $('[data-cw-note="supplier"]').value = S.note.supplier; save(); renderSummary(); checkDuplicate(); }));
  function applyExtractedNote(data, src) {
    const n = data.note || {};
    if (n.supplier) {
      S.note.supplier = n.supplier;
      const el = $('[data-cw-note="supplier"]');
      if (el) el.value = n.supplier;
    }
    if (n.invoice) {
      S.note.invoice = n.invoice;
      const el = $('[data-cw-note="invoice"]');
      if (el) el.value = n.invoice;
    }
    if (n.date) {
      S.note.date = n.date;
      const el = $('[data-cw-note="date"]');
      if (el) el.value = n.date;
    }
    if (n.notes && !S.note.notes) {
      S.note.notes = n.notes;
      const el = $('[data-cw-note="notes"]');
      if (el) el.value = n.notes;
    }

    const incoming = Array.isArray(data.items) ? data.items : [];
    if (incoming.length) {
      const existingNames = new Set(S.items.map((it) => plain(it.name)));
      incoming.forEach((raw) => {
        const cleanName = String(raw.name || '').trim();
        if (!cleanName || existingNames.has(plain(cleanName))) return;
        const known = byName(cleanName);
        const item = {
          name: known ? known.name : cleanName,
          item_type: known ? known.item_type : (raw.item_type || ''),
          category: known ? known.category : (raw.category || ''),
          type_key: known ? '' : (raw.type_key || ''),
          unit: known ? known.unit : (raw.unit || ''),
          packs: raw.packs != null ? asWhole(raw.packs) : '',
          size: raw.size != null ? asCents(raw.size) : '',
          price: raw.price != null ? asCents(raw.price) : '',
          batch: raw.batch || '',
          manufacture_date: raw.manufacture_date || '',
          expiration_date: raw.expiration_date || '',
          minimum: known && known.minimum ? asCents(known.minimum) : '',
          open_extra: false,
          src: src || '',
        };
        S.items.push(item);
        existingNames.add(plain(item.name));
      });
    }

    const pay = data.payment || {};
    if (!(EDIT && EDIT.paid)) {
      if (pay.mode && ['vista', 'prazo', 'cartao'].includes(pay.mode)) {
        if (pay.mode !== 'cartao' || (D.cards && D.cards.length)) {
          S.payment.mode = pay.mode;
        }
      }
      if (pay.method && (D.methods || []).includes(pay.method)) {
        S.payment.method = pay.method;
      }
      if (pay.count && pay.count >= 1 && pay.count <= 24) {
        S.payment.count = String(pay.count);
      }
      if (pay.first_due) {
        S.payment.first_due = pay.first_due;
      }
      S.payment.installments = null;
    }

    save();
    renderItems();
    renderPayment();
    renderSummary();
    checkDuplicate();
  }

  // ------------------------------------------------------------------ importar nota fiscal: chave, PDF ou foto num só campo
  // Canvas "Importação de NF-e — Nova Compra". Nada é salvo aqui: só preenche o rascunho para a pessoa conferir.
  const file = $('[data-cw-file]');
  const uploadInput = $('[data-cw-upload-token]');
  const nfi = $('[data-nfi]');
  const frame = $('[data-nfi-frame]');
  const keyInput = $('[data-nfi-key]');
  const keyCount = $('[data-nfi-count]');
  const searchBtn = $('[data-nfi-search]');
  const attachBtn = $('[data-nfi-attach]');
  const hintEl = $('[data-nfi-hint]');
  const HINT_DEFAULT = hintEl ? hintEl.textContent : '';
  const reduced = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const MAX_FILE = 12 * 1024 * 1024;
  const RETRY_WAIT = [3, 6, 12];
  const UF = { 11: 'RO', 12: 'AC', 13: 'AM', 14: 'RR', 15: 'PA', 16: 'AP', 17: 'TO', 21: 'MA', 22: 'PI', 23: 'CE', 24: 'RN', 25: 'PB', 26: 'PE', 27: 'AL', 28: 'SE', 29: 'BA', 31: 'MG', 32: 'ES', 33: 'RJ', 35: 'SP', 41: 'PR', 42: 'SC', 43: 'RS', 50: 'MS', 51: 'MT', 52: 'GO', 53: 'DF' };
  const MES = ['jan', 'fev', 'mar', 'abr', 'mai', 'jun', 'jul', 'ago', 'set', 'out', 'nov', 'dez'];
  const STAGES = {
    key: [['Conferindo a chave', 'Chave conferida'], ['Procurando a nota', 'Nota encontrada'], ['Preenchendo os campos', 'Campos preenchidos']],
    file: [['Enviando o arquivo', 'Arquivo recebido'], ['Procurando a chave na nota', 'Nota identificada'], ['Lendo itens e valores', 'Itens lidos'], ['Preenchendo os campos', 'Campos preenchidos']],
  };
  const ICON = {
    done: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="3.5" stroke-linecap="round" stroke-linejoin="round"><path d="M5 12l5 5L20 7"/></svg>',
    warn: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="3.5" stroke-linecap="round"><path d="M12 7v6M12 17h.01"/></svg>',
  };
  const ORIGIN = { oficial: 'Dados oficiais da nota', ia: 'Leitura por IA · confira os valores' };
  const NOTE_FIELDS = ['supplier', 'invoice', 'date', 'notes'];
  let mode = 'idle';
  let current = null;       // AbortController da consulta em andamento
  let stage = null;         // etapas exibidas durante a leitura
  let fileBefore = '';      // anexo que existia antes de escolher outro arquivo
  let swapAgreed = false;   // "Trocar nota" já foi escolhido: a próxima nota substitui sem perguntar
  let autoTimer = null;
  let retryTimer = null;
  let lastLen = 0;
  let undoState = null;
  let activeFile = null;   // arquivo cuja leitura está valendo

  const cleanKey = (raw) => String(raw || '').replace(/\D/g, '').slice(0, 44);
  const groupKey = (k) => k.replace(/(.{4})/g, '$1 ').trim();
  const dvOk = (k) => {
    if (k.length !== 44) return false;
    let s = 0;
    for (let i = 0; i < 43; i += 1) s += Number(k[42 - i]) * (2 + (i % 8));
    const r = s % 11;
    return (r < 2 ? 0 : 11 - r) === Number(k[43]);
  };
  const parseKey = (k) => ({
    uf: UF[k.slice(0, 2)] || k.slice(0, 2), ano: k.slice(2, 4), mes: MES[Number(k.slice(4, 6)) - 1] || k.slice(4, 6),
    modelo: k.slice(20, 22), serie: String(Number(k.slice(22, 25))), numero: Number(k.slice(25, 34)).toLocaleString('pt-BR'),
  });
  const csrf = () => { const i = form.querySelector('input[name="csrf_token"]'); return i ? i.value : ''; };
  const later = (fn, ms) => setTimeout(fn, reduced ? 0 : ms);

  function setHint(text, tone, html) {
    if (!hintEl) return;
    hintEl.classList.toggle('is-bad', tone === 'bad');
    hintEl.classList.toggle('is-warn', tone === 'warn');
    if (html) hintEl.innerHTML = html; else hintEl.textContent = text;
  }

  function setMode(next) {
    mode = next;
    if (!nfi) return;
    $$('[data-nfi-sec]', nfi).forEach((el) => { el.hidden = el.dataset.nfiSec !== next; });
    nfi.classList.toggle('is-reading', next === 'reading');
    frame.classList.toggle('is-reading', next === 'reading');
    frame.classList.toggle('is-drag', next === 'drag');
    frame.classList.toggle('is-done', next === 'done');
    frame.classList.toggle('is-swap', next === 'confirm');
    if (next !== 'idle') frame.classList.remove('is-ok', 'is-bad');
    if (next === 'idle') syncKey();
    if (next === 'reading') setHint('');
  }

  function syncKey() {
    if (!keyInput) return;
    const d = cleanKey(keyInput.value);
    const full = d.length === 44;
    const info = full ? parseKey(d) : null;
    const ok = full && dvOk(d) && info.modelo === '55';
    keyCount.hidden = !(d.length && !full);
    keyCount.textContent = `${d.length}/44`;
    searchBtn.hidden = !ok;
    attachBtn.hidden = ok;
    frame.classList.toggle('is-ok', ok);
    frame.classList.toggle('is-bad', full && !ok);
    if (!d.length) setHint(HINT_DEFAULT);
    else if (!full) setHint(`Faltam ${44 - d.length} dígitos. A chave fica na parte de cima do DANFE, abaixo do código de barras.`);
    else if (!dvOk(d)) setHint('O último dígito não confere com o restante da chave. Confira a chave — nenhuma consulta foi feita.', 'bad');
    else if (info.modelo !== '55') setHint(`Essa chave é de outro tipo de documento (modelo ${info.modelo}). Use a chave de uma nota fiscal eletrônica.`, 'bad');
    else {
      setHint('', '', `<span class="nfi-chip">✓ Chave válida</span><span class="nfi-chip">NF ${esc(info.numero)} · Série ${esc(info.serie)}</span><span class="nfi-chip">${esc(info.uf)} · ${esc(info.mes)}/${esc(info.ano)}</span>`);
    }
    return ok ? d : '';
  }

  // ---- etapas exibidas enquanto a resposta não chega; a resposta ajusta pela origem real
  function paintStages() {
    if (!stage) return;
    const list = STAGES[stage.kind];
    const items = list.map((s, i) => {
      const mark = stage.marks[i];
      const st = mark ? mark.status : i < stage.idx ? 'done' : i === stage.idx ? 'now' : 'todo';
      return { st, text: mark ? mark.label : (i < stage.idx ? s[1] : s[0]) };
    });
    const cur = items[stage.idx];
    const curText = cur.st === 'now' ? `${list[stage.idx][0]}…` : cur.text;
    $('[data-nfi-now]').textContent = curText;
    $('[data-nfi-sub]').textContent = `${stage.sub} · etapa ${stage.idx + 1} de ${list.length}`;
    $('[data-nfi-list]').innerHTML = items.map((it) => `<li class="is-${it.st}"><span class="nfi-dot ${it.st}" aria-hidden="true">${ICON[it.st] || ''}</span>${esc(it.text)}</li>`).join('');
    $('[data-nfi-tick]').innerHTML = `<span class="nfi-dot ${cur.st}" aria-hidden="true">${ICON[cur.st] || ''}</span><span class="nfi-tick-tx is-${cur.st}">${esc(curText)}</span>`;
    $('[data-nfi-seg]').innerHTML = items.map((it) => `<i class="is-${it.st}"></i>`).join('');
    const doneCount = items.filter((it) => it.st === 'done' || it.st === 'warn').length;
    $('[data-nfi-bar]').style.width = `${Math.min(100, Math.round(((doneCount + 0.5) / list.length) * 100))}%`;
  }
  function stageStart(kind, sub) {
    stageStop();
    stage = { kind, sub, idx: 0, marks: [], timers: [] };
    setMode('reading');
    paintStages();
    // Avança sozinho até a etapa que depende da resposta do servidor.
    const plan = kind === 'key' ? [450] : [900, 2400];
    let at = 0;
    plan.forEach((ms) => { at += ms; stage.timers.push(setTimeout(() => stageMark('done'), reduced ? 0 : at)); });
  }
  function stageClearTimers() { if (stage) { stage.timers.forEach(clearTimeout); stage.timers = []; } }
  function stageStop() { stageClearTimers(); stage = null; }
  // Fecha a etapa atual com ✓ ou ! por um instante e passa para a próxima.
  function stageMark(status, label) {
    const s = stage;
    if (!s) return Promise.resolve();
    const list = STAGES[s.kind];
    s.marks[s.idx] = { status, label: label || (status === 'warn' ? list[s.idx][0] : list[s.idx][1]) };
    paintStages();
    return new Promise((resolve) => {
      later(() => {
        if (stage === s && s.idx < list.length - 1 && status === 'done') { s.idx += 1; paintStages(); }
        resolve();
      }, status === 'warn' ? 700 : 450);
    });
  }
  async function stageFinish(waitLabel) {
    const s = stage;
    if (!s) return;
    stageClearTimers();
    const last = STAGES[s.kind].length - 1;
    while (stage === s && s.idx < last) await stageMark('done', s.idx === last - 1 ? waitLabel : undefined);
    if (stage === s) await stageMark('done');
  }
  async function stageFail() {
    const s = stage;
    if (!s) return;
    stageClearTimers();
    await stageMark('warn');
    if (stage === s) stageStop();
  }

  // ---- Toast da importação (padrão cg-toast, visual renovado)
  let toastTimer = null;
  const TOAST_ICON = {
    ok: ICON.done.replace('stroke-width="3.5"', 'stroke-width="3"'),
    error: ICON.warn.replace('stroke-width="3.5"', 'stroke-width="3"'),
    wait: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.6" stroke-linecap="round"><circle cx="12" cy="12" r="8"/><path d="M12 8v4l3 2"/></svg>',
    info: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"><path d="M9 14l-4-4 4-4M5 10h9a5 5 0 010 10h-2"/></svg>',
  };
  function closeToast() {
    clearTimeout(toastTimer);
    const t = document.querySelector('.cw-nfe-toast');
    if (!t || t.classList.contains('is-out')) return;
    t.classList.add('is-out');
    setTimeout(() => t.remove(), 250);
  }
  function showToast({ kind = 'ok', title, detail = '', origin = '', action = null, ms = 0 }) {
    clearTimeout(toastTimer);
    document.querySelector('.cw-nfe-toast')?.remove();
    const toast = $('[data-cw-nfe-toast]').content.firstElementChild.cloneNode(true);
    toast.classList.add(`is-${kind === 'error' ? 'error' : kind}`);
    if (kind === 'error') toast.setAttribute('role', 'alert');
    $('[data-cg-toast-icon]', toast).innerHTML = TOAST_ICON[kind] || TOAST_ICON.ok;
    $('[data-cw-toast-title]', toast).textContent = title;
    const reason = $('[data-cw-toast-reason]', toast);
    reason.textContent = detail;
    reason.hidden = !detail;
    const src = $('[data-cw-toast-src]', toast);
    src.textContent = ORIGIN[origin] || '';
    src.hidden = !ORIGIN[origin];
    const act = $('[data-cw-toast-act]', toast);
    if (action) {
      act.textContent = action.label;
      act.hidden = false;
      act.addEventListener('click', () => { closeToast(); action.fn(); }, { once: true });
    }
    $('[data-cg-toast-close]', toast).addEventListener('click', closeToast);
    if (ms) {
      // A linha de tempo pausa com o mouse em cima; o fechamento acompanha.
      toast.classList.add('is-timed');
      toast.style.setProperty('--nfi-ms', `${ms}ms`);
      let left = ms;
      let since = Date.now();
      const arm = () => { since = Date.now(); toastTimer = setTimeout(closeToast, left); };
      toast.addEventListener('mouseenter', () => { clearTimeout(toastTimer); left -= Date.now() - since; });
      toast.addEventListener('mouseleave', arm);
      arm();
    }
    document.body.appendChild(toast);
    return toast;
  }

  // ---- preenchimento marcado ("da nota") e Desfazer
  const noteField = (key) => $(`[data-cw-note="${key}"]`);
  function clearFilledMarks() {
    $$('.nfi-from').forEach((tag) => tag.remove());
    $$('.nfi-filled').forEach((el) => el.classList.remove('nfi-filled'));
  }
  function markFilled(keys) {
    clearFilledMarks();
    keys.forEach((key, i) => {
      const el = noteField(key);
      if (!el) return;
      const box = el.closest('.io-fld');
      const label = box && (box.querySelector(':scope > label') || box.querySelector(':scope > span'));
      if (label) label.insertAdjacentHTML('beforeend', '<em class="nfi-from">da nota</em>');
      el.style.animationDelay = `${0.05 + i * 0.12}s`;
      el.classList.add('nfi-filled');
      el.addEventListener('input', () => { el.classList.remove('nfi-filled'); box?.querySelector('.nfi-from')?.remove(); }, { once: true });
    });
  }
  const snapshot = () => JSON.parse(JSON.stringify({
    note: S.note, items: S.items, payment: S.payment, noteSrc: S.noteSrc || null, upload: S.upload || null, fileName,
  }));
  function undoImport() {
    if (!undoState) return;
    const { snap, viaFile } = undoState;
    undoState = null;
    S.note = snap.note; S.items = snap.items; S.payment = snap.payment; S.noteSrc = snap.noteSrc;
    NOTE_FIELDS.forEach((k) => { const el = noteField(k); if (el) el.value = S.note[k] || ''; });
    clearFilledMarks();
    if (file) file.value = '';
    activeFile = null;
    fileName = snap.fileName || '';
    setUpload(snap.upload && snap.upload.token, snap.upload && snap.upload.name);
    if (keyInput) keyInput.value = '';
    save(); renderItems(); renderPayment(); renderSummary(); checkDuplicate();
    if (S.noteSrc) paintDone(); else setMode('idle');
    const back = snap.noteSrc ? 'A nota anterior voltou.' : (viaFile ? 'O anexo foi removido.' : '');
    showToast({ kind: 'info', title: 'Preenchimento desfeito', detail: `Os campos voltaram como estavam. ${back}`.trim(), ms: 3500 });
  }
  function clearFile() {
    if (file) file.value = '';
    activeFile = null;
    fileName = '';
    setUpload(null);
    renderSummary();
  }
  // Arquivo já guardado na leitura: o envio final leva só o código (o arquivo não sobe de novo).
  function setUpload(token, name) {
    if (uploadInput) uploadInput.value = token || '';
    S.upload = token ? { token, name } : null;
    if (token && file) file.value = '';
    save();
  }

  // Identidade da nota: chave quando houver; senão fornecedor + número.
  function noteInfo(payload, ctx) {
    const n = payload.note || {};
    const items = Array.isArray(payload.items) ? payload.items : [];
    const totalRead = items.reduce((acc, it) => acc + (Number(it.packs) || 0) * (Number(it.price) || 0), 0);
    const keyInfo = ctx.key ? parseKey(ctx.key) : null;
    const sup = plain(n.supplier);
    const inv = String(n.invoice || '').replace(/\s/g, '').toLowerCase();
    return {
      id: ctx.key ? `k:${ctx.key}` : `n:${sup}|${inv}`,
      key: ctx.key || '',
      sup, inv,
      label: n.invoice ? `${n.invoice}${n.supplier ? ` (${n.supplier})` : ''}` : (n.supplier || 'sem número'),
      title: n.invoice ? `Nota ${n.invoice}${keyInfo ? ` · Série ${keyInfo.serie}` : ''}` : 'Nota importada',
      sub: [
        n.supplier,
        items.length ? `${items.length} ${items.length === 1 ? 'item' : 'itens'}` : '',
        totalRead > 0 ? money(totalRead) : '',
        n.date ? `emitida em ${dateBr(n.date)}` : '',
      ].filter(Boolean).join(' · '),
      origem: payload.origem || 'oficial',
    };
  }
  const sameNote = (a, b) => (a.key && b.key ? a.key === b.key
    : a.sup === b.sup && (a.inv === b.inv || !a.inv || !b.inv));

  function paintDone() {
    const src = S.noteSrc;
    if (!src) return;
    $('[data-nfi-done-title]').textContent = src.title;
    $('[data-nfi-done-sub]').textContent = src.sub;
    $('[data-nfi-done-src]').textContent = (ORIGIN[src.origem] || ORIGIN.oficial).split(' · ')[0];
    const chip = $('[data-nfi-done-file]');
    chip.hidden = !fileName;
    chip.textContent = fileName ? `${fileName} · anexada` : '';
    setMode('done');
    setHint('Campos marcados com “da nota” vieram da nota. Você pode alterar qualquer um.');
  }

  // Outra nota já está nesta compra: uma pergunta curta dentro do próprio campo.
  function askSwap(prev, incoming) {
    $('[data-nfi-swap-title]').textContent = `Esta compra já tem a nota ${prev.label}.`;
    $('[data-nfi-swap-sub]').textContent = `Trocar pela nota ${incoming.label}?`;
    setMode('confirm');
    const yes = $('[data-nfi-swap-yes]');
    const no = $('[data-nfi-swap-no]');
    yes.focus({ preventScroll: true });
    return new Promise((resolve) => {
      const done = (answer) => {
        yes.removeEventListener('click', onYes); no.removeEventListener('click', onNo);
        document.removeEventListener('keydown', onKey);
        resolve(answer);
      };
      const onYes = () => done(true);
      const onNo = () => done(false);
      const onKey = (e) => { if (e.key === 'Escape') done(false); };
      yes.addEventListener('click', onYes); no.addEventListener('click', onNo);
      document.addEventListener('keydown', onKey);
    });
  }

  async function applyImport(payload, ctx) {
    const incoming = noteInfo(payload, ctx);
    const prev = S.noteSrc || null;
    const swap = !!(prev && !sameNote(prev, incoming));
    const agreed = swapAgreed;
    swapAgreed = false;
    if (swap && !agreed && !(await askSwap(prev, incoming))) {
      // Mantém a nota atual: o arquivo novo não fica anexado.
      if (ctx.viaFile) {
        if (file) file.value = '';
        activeFile = null;
        fileName = (S.upload && S.upload.name) || ctx.fileBefore || '';
        renderSummary();
      }
      paintDone();
      return;
    }
    const snap = snapshot();
    // O nome do arquivo já mudou ao escolher o novo: o Desfazer volta para o anexo anterior.
    if (ctx.viaFile) snap.fileName = ctx.fileBefore || '';
    if (swap) {
      // Uma compra = uma nota: saem os itens e os dados da nota anterior.
      S.items = S.items.filter((it) => it.src !== prev.id);
      S.note.supplier = ''; S.note.invoice = ''; S.note.date = D.today;
    }
    const manualKept = swap ? S.items.filter((it) => !it.src).length : 0;
    const before = { ...S.note };
    applyExtractedNote(payload, prev && !swap ? prev.id : incoming.id);
    if (ctx.viaFile && ctx.upload) setUpload(ctx.upload.token, ctx.upload.name);
    if (!prev || swap) S.noteSrc = incoming;
    save();
    const filled = NOTE_FIELDS.filter((k) => S.note[k] && S.note[k] !== before[k]);
    markFilled(filled);
    undoState = { snap, viaFile: !!ctx.viaFile };
    paintDone();
    const items = Array.isArray(payload.items) ? payload.items.length : 0;
    const count = Number((payload.payment || {}).count) || 0;
    const parts = [
      filled.includes('supplier') && 'Fornecedor', filled.includes('invoice') && 'número', filled.includes('date') && 'data',
      items && `${items} ${items === 1 ? 'item' : 'itens'}`, count > 1 && `${count} vencimentos`,
    ].filter(Boolean);
    const list = parts.length > 1 ? `${parts.slice(0, -1).join(', ')} e ${parts[parts.length - 1]}` : (parts[0] || 'Dados');
    const kept = manualKept ? ` ${manualKept === 1 ? '1 item digitado à mão foi mantido' : `${manualKept} itens digitados à mão foram mantidos`}.` : '';
    showToast({
      kind: 'ok',
      title: swap ? 'Nota trocada' : (payload.origem === 'ia' ? 'Nota lida com IA' : 'Nota importada'),
      detail: `${list.charAt(0).toUpperCase()}${list.slice(1)} ${parts.length > 1 ? 'preenchidos' : 'preenchido'}.${kept || ' Confira antes de continuar.'}`,
      origin: payload.origem,
      action: { label: 'Desfazer', fn: undoImport },
      ms: 6500,
    });
  }

  // 202: a nota ainda não foi liberada. Tenta de novo sozinho (3 s, 6 s, 12 s) e oferece "Tentar agora".
  function scheduleRetry(attempt, run) {
    clearInterval(retryTimer);
    if (attempt >= RETRY_WAIT.length) {
      showToast({ kind: 'error', title: 'A nota ainda não foi liberada', detail: 'Notas emitidas há poucos minutos podem demorar. Tente de novo mais tarde ou preencha à mão.', action: { label: 'Tentar de novo', fn: () => run(0) } });
      return;
    }
    let left = RETRY_WAIT[attempt];
    const toast = showToast({ kind: 'wait', title: 'A nota ainda está sendo liberada', detail: `Vamos tentar de novo sozinhos em ${left} s.`, action: { label: 'Tentar agora', fn: () => { clearInterval(retryTimer); run(attempt + 1); } } });
    toast.addEventListener('click', (e) => { if (e.target.closest('[data-cg-toast-close]')) clearInterval(retryTimer); });
    retryTimer = setInterval(() => {
      left -= 1;
      if (left > 0) { $('[data-cw-toast-reason]', toast).textContent = `Vamos tentar de novo sozinhos em ${left} s.`; return; }
      clearInterval(retryTimer);
      closeToast();
      run(attempt + 1);
    }, 1000);
  }

  function abortCurrent() {
    clearTimeout(autoTimer);
    clearInterval(retryTimer);
    if (current) current.abort();
    current = null;
  }

  async function request(url, fd, ctl) {
    const resp = await fetch(url, { method: 'POST', body: fd, headers: { 'X-Requested-With': 'fetch' }, signal: ctl.signal });
    const payload = await resp.json().catch(() => ({}));
    const relogin = [401, 403].includes(resp.status) || resp.redirected;
    return { resp, payload, message: payload.message || (relogin ? 'Recarregue a página e tente novamente.' : '') };
  }

  async function lookupKey(key, attempt = 0) {
    abortCurrent();
    const ctl = new AbortController();
    current = ctl;
    stageStart('key', `Chave ${key.slice(0, 4)} … ${key.slice(-4)}`);
    const fd = new FormData();
    fd.append('csrf_token', csrf());
    fd.append('access_key', key);
    let r;
    try {
      r = await request('/insumos/comprados/consultar-chave', fd, ctl);
    } catch {
      if (ctl.signal.aborted) return;
      await stageFail(); setMode('idle');
      showToast({ kind: 'error', title: 'A consulta foi interrompida', detail: 'Confira a internet e tente de novo.', action: { label: 'Tentar de novo', fn: () => lookupKey(key) } });
      return;
    }
    if (current !== ctl) return;
    current = null;
    if (r.resp.status === 202) { await stageFail(); setMode('idle'); scheduleRetry(attempt, (n) => lookupKey(key, n)); return; }
    if (!r.resp.ok || !r.payload.ok) {
      await stageFail(); setMode('idle');
      showToast({ kind: 'error', title: 'Não foi possível importar a nota', detail: r.message || 'A consulta está indisponível no momento. Tente de novo ou anexe a foto ou o PDF.', action: r.resp.status >= 500 ? { label: 'Tentar de novo', fn: () => lookupKey(key) } : null });
      return;
    }
    await stageFinish('Nota encontrada');
    if (current) return;
    stageStop();
    applyImport(r.payload, { key });
  }

  async function readNoteFile(chosen, attempt = 0) {
    if (!chosen) return;
    abortCurrent();
    const ctl = new AbortController();
    current = ctl;
    stageStart('file', chosen.name);
    const fd = new FormData();
    fd.append('csrf_token', csrf());
    fd.append('file', chosen);
    if (S.noteSrc && S.noteSrc.key) fd.append('imported_key', S.noteSrc.key);
    const keepHint = () => setHint(`${chosen.name} continua anexado. Preencha à mão ou envie outro arquivo.`, 'warn');
    let r;
    try {
      r = await request('/insumos/comprados/ler-nota', fd, ctl);
    } catch {
      if (ctl.signal.aborted) return;
      await stageFail(); setMode('idle'); keepHint();
      showToast({ kind: 'error', title: 'A leitura foi interrompida', detail: 'Confira a internet e tente de novo, ou preencha os dados à mão.', action: { label: 'Tentar de novo', fn: () => readNoteFile(chosen) } });
      return;
    }
    if (current !== ctl || activeFile !== chosen) return;
    current = null;
    if (r.resp.status === 202) { await stageFail(); setMode('idle'); keepHint(); scheduleRetry(attempt, (n) => readNoteFile(chosen, n)); return; }
    if (!r.resp.ok || !r.payload.ok) {
      await stageFail(); setMode('idle'); keepHint();
      showToast({ kind: 'error', title: 'Não conseguimos ler esta nota', detail: r.message || 'Envie um arquivo mais nítido ou preencha os dados à mão.', action: r.resp.status === 503 ? { label: 'Tentar de novo', fn: () => readNoteFile(chosen) } : null });
      return;
    }
    const upload = r.payload.upload_token ? { token: r.payload.upload_token, name: chosen.name } : null;
    if (r.payload.same_note) {
      if (upload) setUpload(upload.token, upload.name);
      await stageFinish('Mesma nota já importada');
      stageStop();
      paintDone();
      showToast({ kind: 'info', title: 'Arquivo anexado', detail: 'É a mesma nota que você já importou pela chave. Nada foi alterado.', ms: 4500 });
      return;
    }
    await stageFinish(r.payload.origem === 'ia' ? 'Itens lidos com IA' : 'Dados oficiais recebidos');
    if (current) return;
    stageStop();
    applyImport(r.payload, { viaFile: true, upload, fileBefore });
  }

  function chooseFile(chosen) {
    if (!chosen) return;
    const okType = /pdf$/i.test(chosen.type) || /\.pdf$/i.test(chosen.name) || /^image\/(jpeg|png|webp|heic|heif)$/i.test(chosen.type) || /\.(jpe?g|png|webp|heic)$/i.test(chosen.name);
    if (!okType) {
      showToast({ kind: 'error', title: 'Tipo de arquivo não aceito', detail: 'Envie a nota em PDF ou uma foto (JPG, PNG ou WEBP).' });
      return;
    }
    if (chosen.size > MAX_FILE) {
      showToast({ kind: 'error', title: 'Arquivo muito grande', detail: 'Envie um PDF ou uma foto de até 12 MB.' });
      return;
    }
    if (file.files[0] !== chosen) {
      try { const dt = new DataTransfer(); dt.items.add(chosen); file.files = dt.files; } catch (err) { /* navegador antigo: segue só com a leitura */ }
    }
    fileBefore = fileName;
    fileName = chosen.name;
    activeFile = chosen;
    renderSummary();
    readNoteFile(chosen);
  }

  if (nfi && file && keyInput) {
    keyInput.addEventListener('input', (e) => {
      clearTimeout(autoTimer);
      const d = cleanKey(keyInput.value);
      const pasted = (e.inputType || '').startsWith('insertFromPaste') || d.length - lastLen > 8;
      lastLen = d.length;
      if (pasted && d.length === 44) keyInput.value = groupKey(d);
      const ok = syncKey();
      // Colou uma chave válida: busca sozinha.
      if (pasted && ok) autoTimer = setTimeout(() => lookupKey(ok), 600);
    });
    keyInput.addEventListener('keydown', (e) => {
      if (e.key !== 'Enter') return;
      e.preventDefault();
      const ok = syncKey();
      if (ok) lookupKey(ok);
    });
    keyInput.addEventListener('blur', () => { const d = cleanKey(keyInput.value); if (d.length === 44) keyInput.value = groupKey(d); });
    searchBtn.addEventListener('click', () => { const ok = syncKey(); if (ok) lookupKey(ok); });
    attachBtn.addEventListener('click', () => file.click());
    file.addEventListener('change', () => { if (file.files && file.files[0]) chooseFile(file.files[0]); });
    $('[data-nfi-cancel]').addEventListener('click', () => {
      const viaFile = stage && stage.kind === 'file';
      abortCurrent();
      stageStop();
      setMode('idle');
      if (viaFile && fileName) setHint(`${fileName} continua anexado. Preencha à mão ou tente de novo.`, 'warn');
      keyInput.focus();
    });
    $('[data-nfi-reset]').addEventListener('click', () => {
      clearFile();
      swapAgreed = !!S.noteSrc;
      undoState = null;
      keyInput.value = '';
      lastLen = 0;
      setMode('idle');
      keyInput.focus();
    });
    // Arrastar e soltar o PDF ou a foto em cima do campo
    nfi.addEventListener('dragover', (e) => {
      if (!e.dataTransfer || ![...e.dataTransfer.types].includes('Files') || mode === 'reading') return;
      e.preventDefault();
      if (mode !== 'drag') { nfi.dataset.prev = mode; setMode('drag'); }
    });
    nfi.addEventListener('dragleave', (e) => {
      if (mode === 'drag' && !nfi.contains(e.relatedTarget)) setMode(nfi.dataset.prev || 'idle');
    });
    nfi.addEventListener('drop', (e) => {
      if (mode !== 'drag') return;
      e.preventDefault();
      const chosen = e.dataTransfer.files && e.dataTransfer.files[0];
      setMode(nfi.dataset.prev || 'idle');
      chooseFile(chosen);
    });
    document.addEventListener('keydown', (e) => { if (e.key === 'Escape' && document.querySelector('.cw-nfe-toast')) closeToast(); });
    setMode('idle');
    // Rascunho com anexo já guardado: continua valendo depois de recarregar a página.
    if (D.upload_expired || EDIT) S.upload = null;
    if (S.upload && S.upload.token && uploadInput) {
      uploadInput.value = S.upload.token;
      fileName = S.upload.name || 'nota';
      renderSummary();
      setHint(`${fileName} continua anexado.`);
    }
    if (EDIT) S.noteSrc = null;
    if (S.noteSrc) paintDone();
    else if (D.upload_expired) {
      save();
    }
  }

  const showQuickToast = (text) => {
    const t = document.createElement('div');
    t.className = 'sv-toast';
    t.setAttribute('role', 'status');
    t.textContent = text;
    document.body.appendChild(t);
    setTimeout(() => { t.classList.add('is-out'); setTimeout(() => t.remove(), 260); }, 4000);
  };

  // ------------------------------------------------------------------ cadastro rápido de conta / cartão (gaveta)
  const quickDrawers = $$('[data-vr-drawer]');
  let quickOpener = null;
  const quickSelectFor = (kind) => $(`[data-vr-pick="${kind}"]`);
  const openQuickDrawer = (kind, from) => {
    if (EDIT && EDIT.paid) return;
    const dw = $(`[data-vr-drawer="${kind}"]`);
    if (!dw) return;
    quickOpener = from;
    dw.hidden = false;
    document.body.style.overflow = 'hidden';
    const first = dw.querySelector('input:not([type=hidden]), select');
    if (first) first.focus();
  };
  const closeQuickDrawer = (dw) => {
    dw.hidden = true;
    document.body.style.overflow = '';
    if (quickOpener) quickOpener.focus();
  };
  $$('[data-vr-open]').forEach((b) => b.addEventListener('click', () => openQuickDrawer(b.dataset.vrOpen, b)));
  quickDrawers.forEach((dw) => {
    dw.querySelectorAll('[data-vr-close]').forEach((b) => b.addEventListener('click', () => closeQuickDrawer(dw)));
    dw.querySelectorAll('[data-mask="decimal"]').forEach((el) => el.addEventListener('input', () => {
      const d = el.value.replace(/\D/g, '').replace(/^0+(?=\d)/, '').slice(0, 13);
      el.value = d ? (parseInt(d, 10) / 100).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 }) : '';
    }));
    const qform = dw.querySelector('[data-vr-quick]');
    const qerr = qform.querySelector('[data-vr-error]');
    qform.addEventListener('submit', async (e) => {
      e.preventDefault();
      const missingField = Array.from(qform.querySelectorAll('[required]')).find((el) => !el.value.trim());
      if (missingField) {
        const lbl = missingField.closest('.vw-f') && missingField.closest('.vw-f').querySelector('.vr-t');
        qerr.textContent = 'Preencha ' + (lbl ? lbl.textContent.trim() : 'os campos') + '.';
        qerr.hidden = false;
        missingField.focus();
        return;
      }
      const btn = qform.querySelector('[type=submit]');
      btn.disabled = true;
      try {
        const res = await fetch(qform.action, { method: 'POST', body: new FormData(qform), headers: { Accept: 'application/json' } });
        const data = await res.json().catch(() => ({}));
        if (!res.ok || !data.id) {
          qerr.textContent = data.error || 'Não foi possível salvar. Tente de novo.';
          qerr.hidden = false;
          return;
        }
        const kind = qform.dataset.vrQuick;
        const sel = quickSelectFor(kind);
        if (sel) {
          const opt = new Option(data.name, String(data.id), true, true);
          sel.insertBefore(opt, sel.querySelector('option[value="__nova__"]'));
          sel.value = String(data.id);
          sel.hidden = false;
          const addBtn = sel.parentElement && sel.parentElement.querySelector('[data-vr-open]');
          if (addBtn) addBtn.remove();
        }
        if (kind === 'conta') {
          D.accounts.push({ id: data.id, name: data.name, default: !D.accounts.length });
          const cardAccSel = $('[data-vr-card-account]');
          if (cardAccSel) cardAccSel.add(new Option(data.name, String(data.id)));
          S.payment.account_id = String(data.id);
        } else if (kind === 'cartao') {
          D.cards.push({ id: data.id, name: data.name, closing_day: Number(data.closing_day || 0), due_day: Number(data.due_day || 0) });
          S.payment.card_id = String(data.id);
          const sub = $('[data-cw-card-mode-sub]');
          if (sub) sub.textContent = 'Entra na fatura do cartão';
        }
        save();
        renderPayment();
        renderSummary();
        showError('');
        qform.reset();
        qerr.hidden = true;
        closeQuickDrawer(dw);
        quickOpener = sel;
        if (sel) sel.focus();
        showQuickToast(`${kind === 'conta' ? 'Conta' : 'Cartão'} ${data.name} criado e escolhido`);
      } finally {
        btn.disabled = false;
      }
    });
  });
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    const dw = quickDrawers.find((d) => !d.hidden);
    if (dw) closeQuickDrawer(dw);
  });

  $$('[data-cw-mode]').forEach((b) => b.addEventListener('click', () => { if (b.disabled) return; S.payment.mode = b.dataset.cwMode; save(); renderPayment(); renderSummary(); showError(''); }));
  $$('[data-cw-p]').forEach((el) => {
    const handler = () => {
      if (el.value === '__nova__' && el.dataset.vrPick) {
        el.value = String(S.payment[el.dataset.cwP] || '');
        openQuickDrawer(el.dataset.vrPick, el);
        return;
      }
      S.payment[el.dataset.cwP] = el.value;
      if (el.dataset.cwP === 'count' || el.dataset.cwP === 'first_due') S.payment.installments = null;
      save(); renderPayment(); renderSummary();
    };
    el.addEventListener('change', handler);
    if (el.tagName === 'INPUT') el.addEventListener('input', handler);
  });
  page.addEventListener('input', (e) => {
    const p = e.target.closest('[data-cw-parc]');
    if (!p) return;
    parcels()[Number(p.dataset.cwParc)][p.dataset.k] = p.value;
    save();
    const ok = Math.abs(parcelSum() - total()) <= 0.01;
    const st = $('[data-cw-parc-status]');
    if (st) { st.className = ok ? 'io-txt-green' : 'io-txt-red'; st.style.fontWeight = '600'; st.textContent = ok ? '✓ Soma das parcelas bate com a nota' : `A soma (${money(parcelSum())}) não bate com a nota`; }
  });
  page.addEventListener('click', (e) => {
    if (e.target.closest('[data-cw-reparc]')) { S.payment.installments = null; save(); renderPayment(); }
  });

  $$('[data-cw-goto]').forEach((b) => b.addEventListener('click', () => go(Number(b.dataset.cwGoto))));
  $('[data-cw-next]').addEventListener('click', () => go(S.step + 1));
  $('[data-cw-prev]').addEventListener('click', () => { if (S.step === 1) window.location.href = EDIT ? `/insumos/estoque?aba=movimentacoes&tipo=compra&periodo=safra&mov=c-${EDIT.entry_id}` : '/insumos/estoque'; else go(S.step - 1); });
  $('[data-cw-draft]') && $('[data-cw-draft]').addEventListener('click', (e) => { save(); e.currentTarget.textContent = 'Rascunho salvo'; setTimeout(() => { e.currentTarget && (e.currentTarget.textContent = 'Salvar rascunho'); }, 1600); });
  const discard = $('[data-cw-discard]');
  if (discard) discard.addEventListener('click', () => { try { localStorage.removeItem(DRAFT_KEY); } catch (err) { /* ignora */ } S = blank(); fileName = ''; if (uploadInput) uploadInput.value = ''; if (nfi) setMode('idle'); $('[data-cw-restored]').classList.add('io-hidden'); renderStep(); });

  form.addEventListener('submit', (e) => {
    const p = problem(3);
    if (p) { e.preventDefault(); go(p[0]); showError(p[1]); return; }
    const pay = { ...S.payment, count: S.payment.mode === 'cartao' ? S.payment.card_count : (S.payment.mode === 'prazo' ? S.payment.count : '1') };
    if (pay.mode !== 'prazo') delete pay.installments; else pay.installments = parcels().map((x) => ({ due_date: x.due_date, amount: x.amount }));
    $('[data-cw-payload]').value = JSON.stringify({
      edit_of: EDIT ? EDIT.entry_id : null,
      note: S.note,
      payment: pay,
      items: S.items.map((it) => ({ entry_id: it.entry_id || null, name: it.name, item_type: it.item_type, category: it.category, unit: it.unit, packs: it.packs, size: it.size, price: it.price, batch: it.batch, manufacture_date: it.manufacture_date, expiration_date: it.expiration_date, minimum: it.minimum })),
    });
    const btn = $('[data-cw-submit]');
    btn.disabled = true;
    btn.textContent = 'Gravando…';
  });

  if (!S.note.date) S.note.date = D.today;
  renderStep();
}());
