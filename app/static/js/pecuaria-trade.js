/* SiSFarm Pecuária (etapa 3): vendas com GTA e nota, fechamento do abate pelo romaneio e compras de gado.
 * Usa as peças de pecuaria.js (window.PK). Os passos ficam na própria página; nada é gravado antes de conferir. */
(function () {
  'use strict';
  const P = window.PK;
  const page = document.querySelector('[data-pk-page]');
  if (!P || !page) return;
  const KIND = page.dataset.pkPage;
  const { S, esc, $, $$, api, toast, reloadWith, drawer, options, seg, wireSegs, segVal, brDate } = P;
  const DOC_IC = '<path d="M13 3H6a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V10ZM13 3v7h7M8 14h8m-8 3h5"/>';
  const ic = (name, size = 16) => (name === 'list'
    ? `<svg width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${DOC_IC}</svg>`
    : P.ic(name, size));
  const today = S.today || new Date().toISOString().slice(0, 10);
  const num = (v, d = 0) => Number(v).toLocaleString('pt-BR', { minimumFractionDigits: d, maximumFractionDigits: d });
  const money = (v) => 'R$ ' + num(v, 2);
  const parseBr = (v) => { let t = String(v == null ? '' : v).trim(); if (!t) return null; if (t.includes(',')) t = t.replace(/\./g, '').replace(',', '.'); const n = parseFloat(t); return Number.isFinite(n) ? n : null; };
  /* Máscara decimal do SiSFarm (preenche da direita: 32000 → 320,00). */
  function maskDec(el, d) {
    const digits = el.value.replace(/\D/g, '').replace(/^0+(?=\d)/, '').slice(0, 11);
    el.value = digits ? (parseInt(digits, 10) / 10 ** d).toLocaleString('pt-BR', { minimumFractionDigits: d, maximumFractionDigits: d }) : '';
  }
  function wireMasks(root) {
    root.addEventListener('input', (e) => {
      const m = e.target.dataset && e.target.dataset.mask;
      if (m === 'dec2') maskDec(e.target, 2);
      else if (m === 'dec1') maskDec(e.target, 1);
      else if (m === 'int') e.target.value = e.target.value.replace(/\D/g, '').slice(0, 7);
    }, true);
  }
  wireMasks(page);
  const impact = (res) => (res.lines || []).length || (res.warnings || []).length
    ? `<div class="pk-imp">${(res.lines || []).map((l) => `<div>${esc(l.label)}<b>${esc(l.value)}</b></div>`).join('')}</div>`
      + (res.warnings || []).map((w) => `<div class="pk-note t-warn">${ic('alert')}<span>${esc(w)}</span></div>`).join('')
    : '';
  const imp = (rows) => `<div class="pk-imp">${rows.filter(Boolean).map(([l, v]) => `<div>${esc(l)}<b>${esc(v)}</b></div>`).join('')}</div>`;
  const debounce = (fn, ms = 300) => { let t; return (...a) => { clearTimeout(t); t = setTimeout(() => fn(...a), ms); }; };

  async function upload(ownerType, ownerId, kind, file) {
    const fd = new FormData();
    fd.append('owner_type', ownerType); fd.append('owner_id', ownerId); fd.append('kind', kind); fd.append('arquivo', file);
    const res = await fetch('/pecuaria/documentos', { method: 'POST', body: fd, credentials: 'same-origin', headers: { 'X-CSRF-Token': P.CSRF } });
    let data = {};
    try { data = await res.json(); } catch (e) { data = {}; }
    if (!res.ok || !data.ok) throw new Error(data.error || 'Não deu para anexar o arquivo.');
    return data;
  }
  function filePick(input, label, base) {
    input.addEventListener('change', () => { const f = input.files[0]; label.textContent = f ? f.name : base; input.closest('.pk-docpick').classList.toggle('is-on', !!f); });
  }

  /* Detalhe de uma venda ou compra, com os documentos e o anexar. */
  function openDetail(ownerType, row, rows) {
    const docs = (row.docs || []).map((d) => `<a class="pk-doc" href="/pecuaria/documentos/${d.id}" target="_blank" rel="noopener"><span class="pk-kind-ic t-ok">${ic('list')}</span><span class="pk-prod-t"><b>${esc(d.kind)}</b><span>${esc(d.name)}</span></span></a>`).join('');
    const kinds = ownerType === 'venda' ? [['gta', 'GTA'], ['nota', 'Nota'], ['romaneio', 'Romaneio']] : [['gta', 'GTA'], ['nota', 'Nota']];
    const d = drawer({
      as: 'drawer', title: ownerType === 'venda' ? `Venda para ${row.buyer}` : `Compra de ${row.seller}`, sub: `${row.date} · ${row.heads} ${row.heads === 1 ? 'cabeça' : 'cabeças'} · ${row.value}`,
      body: `${imp(rows)}<p class="pk-lab" style="margin:4px 0 0">Documentos</p>${docs || '<p class="pk-muted" style="margin:0">Nenhum documento anexado.</p>'}
        <div class="pk-field"><span class="pk-lab">Anexar</span>${seg('kind', kinds, 'gta')}</div>
        <label class="pk-doc pk-docpick"><span class="pk-kind-ic t-mute">${ic('upload')}</span><span class="pk-prod-t"><b data-pk-fname>Escolher o arquivo</b><span>PDF ou foto, até 8 MB</span></span><input type="file" accept=".pdf,image/*" hidden data-pk-file></label>
        <p class="pk-err" data-pk-err role="alert"></p>`,
      foot: '<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Fechar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-up disabled>Anexar</button>',
    });
    wireSegs(d);
    const input = $('[data-pk-file]', d);
    filePick(input, $('[data-pk-fname]', d), 'Escolher o arquivo');
    input.addEventListener('change', () => { $('[data-pk-up]', d).disabled = !input.files[0]; });
    $('[data-pk-up]', d).addEventListener('click', async (e) => {
      e.currentTarget.disabled = true;
      try { const res = await upload(ownerType, row.id, segVal(d, 'kind'), input.files[0]); reloadWith(res.message); } catch (x) { $('[data-pk-err]', d).textContent = x.message; e.currentTarget.disabled = false; }
    });
  }

  /* Passos dentro da página (lista ⇄ assistente). */
  function stepper(max, onGo) {
    let cur = 'list';
    const go = (n) => {
      cur = n;
      $$('[data-pk-stage]').forEach((s) => { s.hidden = s.dataset.pkStage !== String(n); });
      const wiz = $('[data-pk-wizard]');
      wiz.hidden = n === 'list';
      $$('[data-pk-listonly]').forEach((x) => { x.hidden = n !== 'list'; });
      $$('[data-pk-stepdot]', wiz).forEach((s) => { const k = Number(s.dataset.pkStepdot); s.classList.toggle('is-on', k === n); s.classList.toggle('is-done', n !== 'list' && k < n); s.querySelector('i').textContent = n !== 'list' && k < n ? '✓' : String(k); });
      if (onGo) onGo(n);
      window.scrollTo({ top: 0, behavior: P.reduce ? 'auto' : 'smooth' });
    };
    return { go, get cur() { return cur; } };
  }

  // ============================================================ VENDAS
  function initSales() {
    const animals = S.animals || [];
    const byId = new Map(animals.map((a) => [a.id, a]));
    const st = { lot: null, q: '', sel: new Set(), purpose: 'abate', mode: 'arroba', buyerId: null };
    const avgYield = S.avg_yield || 53;
    const err = (n, msg) => { $(`[data-pk-err${n}]`).textContent = msg || ''; };

    // lista
    const filter = $('[data-pk-filter]');
    if (filter) filter.addEventListener('click', (e) => {
      const b = e.target.closest('[data-f]'); if (!b) return;
      $$('[data-f]', filter).forEach((x) => x.classList.toggle('is-on', x === b));
      $$('tr[data-status]').forEach((tr) => { tr.hidden = b.dataset.f && tr.dataset.status !== b.dataset.f; });
    });
    $$('tr[data-sale]').forEach((tr) => tr.addEventListener('click', (e) => {
      if (e.target.closest('a,button')) return;
      const r = (S.sales || []).find((x) => String(x.id) === tr.dataset.sale);
      if (r) openDetail('venda', r, [['Para', r.purpose], ['Preço', r.price], ['Peso vivo', r.live], ['Funrural retido', r.funrural], ['GTA', r.gta ? `${r.gta}${r.gta_series ? ' · série ' + r.gta_series : ''}` : '—'], ['Nota', r.nfe || '—'], ['Situação', r.label]]);
    }));

    // passo 1: animais
    const blocked = (a) => st.purpose === 'abate' && a.carence;
    const visible = () => animals.filter((a) => (st.lot == null || a.lot_id === st.lot) && (!st.q || a.tag_text.toLowerCase().includes(st.q)));
    function drawChips() {
      const lots = S.lots || [];
      $('[data-pk-lotchips]').innerHTML = `<button type="button" class="pk-chip${st.lot == null ? ' is-on' : ''}" data-lot="">Todos <small>${animals.length}</small></button>`
        + lots.map((l) => `<button type="button" class="pk-chip${st.lot === l.id ? ' is-on' : ''}" data-lot="${l.id}">${esc(l.name)} <small>${l.heads}</small></button>`).join('');
    }
    function drawList() {
      const list = visible();
      $('[data-pk-sel]').innerHTML = list.length ? list.slice(0, 400).map((a) => {
        const off = blocked(a);
        return `<label class="pk-sel${off ? ' is-off' : ''}"><span class="dt-chk"><input type="checkbox" class="dt-check" data-id="${a.id}" ${st.sel.has(a.id) ? 'checked' : ''} ${off ? 'disabled' : ''} aria-label="Vender ${esc(a.tag_text)}"><span></span></span>
          <span style="flex:1;min-width:0"><b>${esc(a.tag_text)}</b><span class="pk-muted" style="display:block">${esc(a.cat)} · ${esc(a.lot)}</span></span>
          <span class="pk-num" style="width:96px">${a.kg ? num(a.kg) + ' kg' : '—'}</span>
          <span style="width:150px" class="pk-hide-sm">${off ? `<span class="pk-lock">${ic('alert', 14)}${esc(a.status)}</span>` : (a.status ? `<span class="pk-pill t-${a.tone}">${esc(a.status)}</span>` : '')}</span></label>`;
      }).join('') + (list.length > 400 ? `<p class="pk-muted pk-pad" style="margin:0">Mostrando 400 de ${list.length}. Use a busca ou o lote.</p>` : '')
        : '<p class="pk-muted pk-pad" style="margin:0">Nenhum animal aqui.</p>';
      const sel = list.filter((a) => !blocked(a));
      const all = $('[data-pk-all]');
      all.checked = sel.length > 0 && sel.every((a) => st.sel.has(a.id));
      all.indeterminate = !all.checked && sel.some((a) => st.sel.has(a.id));
      drawSum();
    }
    function picked() { return [...st.sel].map((id) => byId.get(id)).filter(Boolean); }
    function liveKg() {
      const p = picked();
      const total = parseBr($('[data-pk-totalkg]').value);
      if (total) return { kg: total, missing: 0 };
      return { kg: p.reduce((s, a) => s + (a.kg || 0), 0), missing: p.filter((a) => !a.kg).length };
    }
    function drawSum() {
      const p = picked();
      const { kg, missing } = liveKg();
      $('[data-pk-heads]').textContent = `${p.length} ${p.length === 1 ? 'cabeça' : 'cabeças'}`;
      $('[data-pk-live]').textContent = p.length && kg ? `peso médio ${num(kg / (p.length - missing || 1))} kg · ${num(kg)} kg vivos` : '';
      const out = st.lot != null ? animals.filter((a) => a.lot_id === st.lot && blocked(a)) : animals.filter(blocked);
      $('[data-pk-selsum]').innerHTML = (p.length ? imp([['Arrobas vivas (÷ 30)', `${num(kg / 30, 1)} @`],
        st.mode === 'arroba' ? [`Arrobas de carcaça estimadas (rendimento ${num(avgYield, 1)}%)`, `${num(kg * avgYield / 100 / 15, 1)} @`] : null,
        missing ? ['Sem pesagem', `${missing} — informe o peso total no próximo passo`] : null]) : '')
        + (out.length ? `<div class="pk-note t-warn">${ic('alert')}<span><b>${out.length} ${out.length === 1 ? 'animal em carência ficou' : 'animais em carência ficaram'} de fora</b> (${out.slice(0, 3).map((a) => `${esc(a.tag_text)} até ${esc(a.carence.slice(0, 5))}`).join(', ')}${out.length > 3 ? '…' : ''}). Para abate, o SiSFarm não deixa marcar animal em carência.</span></div>` : '');
    }
    $('[data-pk-lotchips]').addEventListener('click', (e) => { const b = e.target.closest('[data-lot]'); if (!b) return; st.lot = b.dataset.lot ? Number(b.dataset.lot) : null; drawChips(); drawList(); });
    $('[data-pk-q]').addEventListener('input', (e) => { st.q = e.target.value.trim().toLowerCase(); drawList(); });
    $('[data-pk-sel]').addEventListener('change', (e) => { const c = e.target.closest('[data-id]'); if (!c) return; const id = Number(c.dataset.id); if (c.checked) st.sel.add(id); else st.sel.delete(id); drawList(); });
    $('[data-pk-all]').addEventListener('change', (e) => { visible().filter((a) => !blocked(a)).forEach((a) => (e.target.checked ? st.sel.add(a.id) : st.sel.delete(a.id))); drawList(); });

    // passo 2: comprador e preço
    $('[data-pk-purpose]').innerHTML = seg('purpose', Object.entries(S.purposes), 'abate');
    $('[data-pk-mode]').innerHTML = seg('mode', Object.entries(S.modes), 'arroba');
    wireSegs(page);
    $('[data-pk-account]').innerHTML = options(S.accounts || [], (S.accounts[0] || {}).id, 'Não lançar no Financeiro');
    $('[data-pk-yield]').value = num(avgYield, 1);
    $('[data-pk-yieldhelp]').textContent = S.avg_yield ? `média das últimas vendas: ${num(S.avg_yield, 1)}%` : 'o comum é 50% a 55%';
    const buyerIn = $('[data-pk-buyer]'); const buyerList = $('[data-pk-buyerlist]');
    function buyerSuggest() {
      const q = buyerIn.value.trim().toLowerCase();
      const list = (S.buyers || []).filter((b) => !q || b.name.toLowerCase().includes(q)).slice(0, 8);
      buyerList.innerHTML = list.map((b) => `<button type="button" data-id="${b.id}">${esc(b.name)}<span>${esc([b.doc, b.city].filter(Boolean).join(' · '))}</span></button>`).join('');
      buyerList.hidden = !list.length;
    }
    buyerIn.addEventListener('input', () => { st.buyerId = null; buyerSuggest(); });
    buyerIn.addEventListener('focus', buyerSuggest);
    buyerIn.addEventListener('keydown', (e) => { if (e.key === 'Escape' && !buyerList.hidden) { e.stopPropagation(); buyerList.hidden = true; } });
    buyerList.addEventListener('click', (e) => {
      const b = e.target.closest('[data-id]'); if (!b) return;
      const x = S.buyers.find((y) => String(y.id) === b.dataset.id);
      st.buyerId = x.id; buyerIn.value = x.name; $('[data-pk-buyercity]').value = x.city || ''; buyerList.hidden = true; calc();
    });
    document.addEventListener('click', (e) => { if (!$('[data-pk-buyerbox]').contains(e.target)) buyerList.hidden = true; });
    function syncMode() {
      st.purpose = segVal(page, 'purpose') || 'abate';
      st.mode = segVal(page, 'mode') || 'arroba';
      $('[data-pk-yieldbox]').hidden = st.mode !== 'arroba';
      $('[data-pk-pricelab]').textContent = { arroba: 'Preço da arroba', kg: 'Preço do kg vivo', cabeca: 'Preço por cabeça' }[st.mode];
      $('[data-pk-modehelp]').textContent = st.mode === 'arroba' ? 'No abate o frigorífico paga pela carcaça (arroba de 15 kg). O valor final só fecha com o romaneio.' : '';
      [...st.sel].forEach((id) => { const a = byId.get(id); if (a && blocked(a)) st.sel.delete(id); });
    }
    function values() {
      const p = picked(); const { kg } = liveKg();
      const price = parseBr($('[data-pk-price]').value) || 0;
      const y = parseBr($('[data-pk-yield]').value) || 0;
      const fpct = $('[data-pk-funrural]').checked ? (parseBr($('[data-pk-funpct]').value) || 0) : 0;
      const arrobas = st.mode === 'arroba' ? kg * y / 100 / 15 : null;
      const gross = Math.round((st.mode === 'arroba' ? arrobas * price : st.mode === 'kg' ? kg * price : p.length * price) * 100) / 100;
      const fun = Math.round(gross * fpct) / 100;
      return { p, kg, price, y, fpct, arrobas, gross, fun, net: Math.round((gross - fun) * 100) / 100 };
    }
    function calc() {
      syncMode();
      const v = values();
      $('[data-pk-net]').textContent = v.price ? money(v.net) : '—';
      $('[data-pk-netsub]').textContent = st.mode === 'arroba' ? 'estimado, líquido' : 'líquido';
      const pu = { arroba: `${num(v.arrobas || 0, 1)} @ × ${money(v.price)}`, kg: `${num(v.kg)} kg × ${money(v.price)}`, cabeca: `${v.p.length} × ${money(v.price)}` }[st.mode];
      $('[data-pk-calc]').innerHTML = v.price ? imp([[pu, money(v.gross)], v.fun ? [`Funrural retido (${num(v.fpct, 1)}%)`, '− ' + money(v.fun)] : null, v.p.length ? ['Por cabeça', money(v.net / v.p.length)] : null])
        + (st.mode === 'arroba' ? '<p class="pk-muted" style="margin:0">Se o rendimento real vier diferente, o valor é corrigido no fechamento do abate, com o romaneio do frigorífico.</p>' : '') : '';
      $('[data-pk-totalbox]').classList.toggle('is-need', liveKg().missing > 0 && st.mode !== 'cabeca');
    }
    $('[data-pk-stage="2"]').addEventListener('input', calc);
    $('[data-pk-stage="2"]').addEventListener('change', calc);

    // passo 3: GTA e nota
    function gtaData() {
      const p = picked();
      const cats = {};
      p.forEach((a) => { const k = `${a.cat}${a.sex === 'F' ? ' (fêmea)' : ' (macho)'}`.replace(/(Bezerra|Novilha|Vaca) \(fêmea\)/, '$1').replace(/(Boi|Garrote|Touro|Bezerro) \(macho\)/, '$1'); cats[k] = (cats[k] || 0) + 1; });
      return [['Origem', `${S.farm_name}${S.farm_location ? ' · ' + S.farm_location : ''}`], ['Destino', `${buyerIn.value.trim() || '—'}${$('[data-pk-buyercity]').value ? ' · ' + $('[data-pk-buyercity]').value : ''}`],
        ['Finalidade', S.purposes[st.purpose]], ['Data do embarque', brDate($('[data-pk-date]').value)], ...Object.entries(cats).map(([k, n]) => [k, String(n)]), ['Total', `${p.length} ${p.length === 1 ? 'cabeça' : 'cabeças'}`]];
    }
    $('[data-pk-copy]').addEventListener('click', async () => {
      const text = gtaData().map(([k, v]) => `${k}: ${v}`).join('\n');
      try { await navigator.clipboard.writeText(text); toast('Dados da GTA copiados.'); } catch (e) { toast('Não deu para copiar. Selecione o texto e copie.'); }
    });
    filePick($('[data-pk-gtafile]'), $('[data-pk-gtafilename]'), 'Anexar o PDF da GTA');
    filePick($('[data-pk-nfefile]'), $('[data-pk-nfefilename]'), 'Anexar o PDF da nota');

    // passo 4: conferir
    const payload = () => ({
      animal_ids: [...st.sel], date: $('[data-pk-date]').value, buyer_id: st.buyerId, buyer_name: buyerIn.value.trim(), buyer_city: $('[data-pk-buyercity]').value.trim(),
      purpose: st.purpose, price_mode: st.mode, price: $('[data-pk-price]').value, yield_pct: $('[data-pk-yield]').value,
      funrural_pct: $('[data-pk-funrural]').checked ? $('[data-pk-funpct]').value : '0', due_days: $('[data-pk-due]').value, account_id: $('[data-pk-account]').value || null,
      total_kg: $('[data-pk-totalkg]').value, gta_number: $('[data-pk-gta]').value.trim(), gta_series: $('[data-pk-gtaserie]').value.trim(),
      gta_valid_until: $('[data-pk-gtavalid]').value || null, nfe_number: $('[data-pk-nfe]').value.trim(),
    });
    async function check() {
      const box = $('[data-pk-impact]'); const ok = $('[data-pk-confirm]');
      box.innerHTML = '<p class="pk-muted">Calculando…</p>'; err(4); ok.disabled = true;
      try { const res = await api('/pecuaria/vendas/conferir', { ...payload(), confirm: false }); box.innerHTML = impact(res); ok.disabled = false; } catch (e) { box.innerHTML = ''; err(4, e.message); }
    }
    $('[data-pk-confirm]').addEventListener('click', async (e) => {
      const btn = e.currentTarget; btn.disabled = true; const label = btn.innerHTML; btn.textContent = 'Gravando…';
      try {
        const res = await api('/pecuaria/vendas/conferir', { ...payload(), confirm: true });
        const extra = [];
        for (const [kind, sel] of [['gta', '[data-pk-gtafile]'], ['nota', '[data-pk-nfefile]']]) {
          const f = $(sel).files[0];
          if (f) { try { await upload('venda', res.sale_id, kind, f); } catch (x) { extra.push(x.message); } }
        }
        reloadWith(res.message + (extra.length ? ` Atenção: ${extra.join(' ')}` : ''), '/pecuaria/vendas');
      } catch (x) { err(4, x.message); btn.disabled = false; btn.innerHTML = label; }
    });

    const W = stepper(4, (n) => {
      if (n === 1) { drawChips(); drawList(); }
      if (n === 2) calc();
      if (n === 3) $('[data-pk-gtadata]').innerHTML = imp(gtaData());
      if (n === 4) check();
    });
    page.addEventListener('click', (e) => {
      const g = e.target.closest('[data-pk-go]'); if (!g) return;
      const to = Number(g.dataset.pkGo);
      if (to > W.cur) {
        if (W.cur === 1 && !st.sel.size) { err(1, 'Marque os animais da venda.'); return; }
        if (W.cur === 2) {
          calc();
          const v = values();
          if (!buyerIn.value.trim()) { err(2, 'Escolha ou escreva o comprador.'); buyerIn.focus(); return; }
          if (!v.price) { err(2, 'Informe o preço.'); $('[data-pk-price]').focus(); return; }
          if (st.mode === 'arroba' && !(v.y >= 35 && v.y <= 70)) { err(2, 'Informe o rendimento esperado (o comum é 50% a 55%).'); return; }
          if (st.mode !== 'cabeca' && liveKg().missing) { err(2, 'Tem animal sem pesagem: informe o peso total do embarque.'); $('[data-pk-totalkg]').focus(); return; }
        }
      }
      err(1); err(2); err(3);
      W.go(to);
    });
    $('[data-pk-new]').addEventListener('click', () => W.go(1));
    $('[data-pk-cancel]').addEventListener('click', () => W.go('list'));
    if (S.open_new) W.go(1);
  }

  // ============================================================ FECHAR ABATE
  function initClose() {
    const sale = S.sale;
    const items = S.items || [];
    const rows = items.map((it) => ({ item_id: it.id, label: it.tag, live: it.live, carcass: it.carcass, grading: it.grading || '' }));
    const extras = [];
    const tbody = $('[data-pk-rows]');
    const yieldTxt = (c, l) => (c && l ? num(c / l * 100, 1) + '%' : '—');
    function freeItems(except) {
      const used = new Set(extras.filter((x) => x !== except && x.item_id).map((x) => x.item_id));
      return rows.filter((r) => !r.carcass && !used.has(r.item_id));
    }
    function draw() {
      tbody.innerHTML = rows.map((r, i) => `<tr><td><b>${esc(r.label)}</b></td><td class="pk-num pk-hide-sm">${r.live ? num(r.live) + ' kg' : '—'}</td>
          <td class="pk-num"><input class="pk-in pk-dose" data-i="${i}" data-f="carcass" inputmode="numeric" data-mask="dec1" value="${r.carcass ? esc(num(r.carcass, 1)) : ''}" aria-label="Carcaça de ${esc(r.label)}"></td>
          <td class="pk-num pk-hide-sm" data-y="${i}">${yieldTxt(r.carcass, r.live)}</td>
          <td><input class="pk-in" style="height:40px" data-i="${i}" data-f="grading" maxlength="80" value="${esc(r.grading)}" placeholder="Ex.: macho · 2 dentes" aria-label="Tipificação de ${esc(r.label)}"></td><td></td></tr>`).join('')
        + extras.map((x, j) => `<tr class="pk-row-warn"><td><select class="pk-in" style="height:40px;min-width:120px" data-x="${j}" data-f="item" aria-label="Brinco da linha sem brinco"><option value="">Qual brinco?</option>${freeItems(x).concat(x.item_id ? rows.filter((r) => r.item_id === x.item_id) : []).map((r) => `<option value="${r.item_id}"${r.item_id === x.item_id ? ' selected' : ''}>${esc(r.label)}</option>`).join('')}</select></td>
          <td class="pk-hide-sm"></td><td class="pk-num"><input class="pk-in pk-dose" data-x="${j}" data-f="carcass" inputmode="numeric" data-mask="dec1" value="${x.carcass ? esc(num(x.carcass, 1)) : ''}" aria-label="Carcaça da linha sem brinco"></td>
          <td class="pk-hide-sm"></td><td><input class="pk-in" style="height:40px" data-x="${j}" data-f="grading" maxlength="80" value="${esc(x.grading)}" aria-label="Tipificação"></td>
          <td><button type="button" class="pk-x" style="margin:0" data-del="${j}" aria-label="Tirar a linha">${ic('x', 16)}</button></td></tr>`).join('');
      kpis();
    }
    function kpis() {
      const all = rows.concat(extras);
      const total = all.reduce((s, r) => s + (r.carcass || 0), 0);
      const gross = Math.round(total / 15 * sale.price * 100) / 100;
      const fun = Math.round(gross * sale.funrural) / 100;
      $('[data-pk-k1]').textContent = total ? `${num(total, 1)} kg` : '—';
      $('[data-pk-k1s]').textContent = total ? `${num(total / 15, 1)} @ de carcaça` : 'digite ou traga o romaneio';
      $('[data-pk-k2]').textContent = total && sale.live ? `${num(total / sale.live * 100, 1)}%` : '—';
      $('[data-pk-k3]').textContent = total ? money(gross - fun) : '—';
      const diff = gross - fun - sale.estimated;
      $('[data-pk-k3s]').innerHTML = total ? `estimado ${money(sale.estimated)} · <span class="${diff >= 0 ? 'pk-g-up' : 'pk-g-dn'}">${diff >= 0 ? '+' : '−'}${money(Math.abs(diff))}</span>` : 'estimado na venda';
      $('[data-pk-k4]').textContent = total ? money(fun) : '—';
      const matched = rows.filter((r) => r.carcass).length + extras.filter((x) => x.item_id && x.carcass).length;
      $('[data-pk-matched]').textContent = `${matched} de ${sale.heads} com brinco`;
      preview();
    }
    const payload = () => ({
      rows: rows.map((r) => ({ item_id: r.item_id, label: r.label, carcass_kg: r.carcass ? String(r.carcass).replace('.', ',') : '', grading: r.grading }))
        .concat(extras.map((x, j) => ({ item_id: x.item_id || null, label: `Linha sem brinco ${j + 1}`, carcass_kg: x.carcass ? String(x.carcass).replace('.', ',') : '', grading: x.grading }))),
    });
    const ok = $('[data-pk-confirm]');
    const preview = debounce(async () => {
      const box = $('[data-pk-impact]');
      ok.disabled = true;
      if (!rows.concat(extras).some((r) => r.carcass)) { box.innerHTML = '<p class="pk-muted" style="margin:0">Digite a carcaça de cada animal (ou traga a planilha do romaneio) para ver o valor final.</p>'; $('[data-pk-err]').textContent = ''; return; }
      try { const res = await api(`/pecuaria/vendas/${sale.id}/fechar`, { ...payload(), confirm: false }); box.innerHTML = impact(res); $('[data-pk-err]').textContent = ''; ok.disabled = false; } catch (e) { box.innerHTML = ''; $('[data-pk-err]').textContent = e.message; }
    }, 350);
    tbody.addEventListener('input', (e) => {
      const t = e.target; const f = t.dataset.f; if (!f) return;
      const r = t.dataset.i != null ? rows[Number(t.dataset.i)] : extras[Number(t.dataset.x)];
      if (f === 'carcass') { r.carcass = parseBr(t.value); if (t.dataset.i != null) $(`[data-y="${t.dataset.i}"]`).textContent = yieldTxt(r.carcass, r.live); }
      if (f === 'grading') r.grading = t.value;
      kpis();
    });
    tbody.addEventListener('change', (e) => {
      const t = e.target; if (t.dataset.f !== 'item') return;
      const x = extras[Number(t.dataset.x)]; x.item_id = Number(t.value) || null;
      const r = rows.find((y) => y.item_id === x.item_id);
      if (r) { r.carcass = x.carcass; r.grading = x.grading; extras.splice(Number(t.dataset.x), 1); }
      draw();
    });
    tbody.addEventListener('click', (e) => { const b = e.target.closest('[data-del]'); if (b) { extras.splice(Number(b.dataset.del), 1); draw(); } });
    $('[data-pk-addrow]').addEventListener('click', () => { extras.push({ item_id: null, carcass: null, grading: '' }); draw(); });
    $('[data-pk-romfile]').addEventListener('change', async (e) => {
      const f = e.target.files[0]; if (!f) return;
      const fd = new FormData(); fd.append('arquivo', f);
      try {
        const res = await fetch(`/pecuaria/vendas/${sale.id}/romaneio`, { method: 'POST', body: fd, credentials: 'same-origin', headers: { 'X-CSRF-Token': P.CSRF } });
        const data = await res.json();
        if (!res.ok || !data.ok) throw new Error(data.error || 'Não deu para ler o romaneio.');
        rows.forEach((r) => { r.carcass = null; r.grading = ''; });
        extras.length = 0;
        data.rows.forEach((x) => {
          const r = x.item_id && rows.find((y) => y.item_id === x.item_id);
          if (r) { r.carcass = Number(x.carcass_kg); r.grading = x.grading || ''; } else extras.push({ item_id: null, carcass: Number(x.carcass_kg), grading: x.grading || '' });
        });
        draw();
        toast(`${data.rows.length} linhas do romaneio lidas.` + (data.problems.length ? ` ${data.problems.length} com aviso.` : ''));
        if (data.problems.length) $('[data-pk-err]').textContent = data.problems.slice(0, 4).join(' ');
      } catch (x) { $('[data-pk-err]').textContent = x.message; }
      e.target.value = '';
    });
    ok.addEventListener('click', async () => {
      ok.disabled = true; const label = ok.innerHTML; ok.textContent = 'Gravando…';
      try { const res = await api(`/pecuaria/vendas/${sale.id}/fechar`, { ...payload(), confirm: true }); reloadWith(res.message, '/pecuaria/vendas'); } catch (e) { $('[data-pk-err]').textContent = e.message; ok.disabled = false; ok.innerHTML = label; }
    });
    draw();
  }

  // ============================================================ COMPRAS
  function initPurchases() {
    const cats = S.cats || [];
    const groups = [{ cat: 'garrote', heads: '', kg: '' }];
    const err = (n, msg) => { $(`[data-pk-err${n}]`).textContent = msg || ''; };
    $$('tr[data-buy]').forEach((tr) => tr.addEventListener('click', () => {
      const r = (S.purchases || []).find((x) => String(x.id) === tr.dataset.buy);
      if (r) openDetail('compra', r, [['O que veio', r.what], ['Peso médio', r.avg], ['GTA', r.gta || '—'], ['Nota', r.nfe || '—'], ['Situação', r.label]]);
    }));
    function drawGroups() {
      $('[data-pk-groups]').innerHTML = groups.map((g, i) => `<div class="pk-grp">
        <select class="pk-in" data-g="${i}" data-f="cat" aria-label="Categoria">${cats.map((c) => `<option value="${c.key}"${c.key === g.cat ? ' selected' : ''}>${esc(c.label)}</option>`).join('')}</select>
        <input class="pk-in" data-g="${i}" data-f="heads" inputmode="numeric" data-mask="int" value="${esc(g.heads)}" placeholder="Cabeças" aria-label="Cabeças">
        <input class="pk-in" data-g="${i}" data-f="kg" inputmode="numeric" data-mask="int" value="${esc(g.kg)}" placeholder="Peso total (kg)" aria-label="Peso total na chegada (kg)">
        ${groups.length > 1 ? `<button type="button" class="pk-x" style="margin:0" data-delg="${i}" aria-label="Tirar a linha">${ic('x', 16)}</button>` : '<span></span>'}</div>`).join('');
    }
    $('[data-pk-groups]').addEventListener('input', (e) => { const t = e.target; if (t.dataset.g == null) return; groups[Number(t.dataset.g)][t.dataset.f] = t.value; calc(); });
    $('[data-pk-groups]').addEventListener('change', (e) => { const t = e.target; if (t.dataset.g == null) return; groups[Number(t.dataset.g)][t.dataset.f] = t.value; calc(); });
    $('[data-pk-groups]').addEventListener('click', (e) => { const b = e.target.closest('[data-delg]'); if (b) { groups.splice(Number(b.dataset.delg), 1); drawGroups(); calc(); } });
    $('[data-pk-addgroup]').addEventListener('click', () => { groups.push({ cat: 'novilha', heads: '', kg: '' }); drawGroups(); });
    $('[data-pk-mode]').innerHTML = seg('mode', Object.entries(S.modes), 'kg');
    $('[data-pk-tagmode]').innerHTML = seg('tagmode', [['seq', 'Em sequência'], ['later', 'Colocar depois, no curral']], S.next_tag ? 'seq' : 'seq');
    wireSegs(page);
    $('[data-pk-account]').innerHTML = options(S.accounts || [], (S.accounts[0] || {}).id, 'Não lançar no Financeiro');
    $('[data-pk-lot]').innerHTML = '<option value="new">Lote novo</option>' + options(S.lots || [], '', 'Sem lote');
    $('[data-pk-pasture]').innerHTML = options(S.pastures || [], '', 'Escolha o pasto');
    filePick($('[data-pk-gtafile]'), $('[data-pk-gtafilename]'), 'PDF da GTA');
    filePick($('[data-pk-nfefile]'), $('[data-pk-nfefilename]'), 'PDF da nota');
    const heads = () => groups.reduce((s, g) => s + (parseInt(g.heads, 10) || 0), 0);
    function calc() {
      const mode = segVal(page, 'mode') || 'kg';
      $('[data-pk-pricelab]').textContent = { kg: 'Preço do kg', arroba: 'Preço da arroba (viva)', cabeca: 'Preço por cabeça' }[mode];
      const n = heads(); const kg = groups.reduce((s, g) => s + (parseInt(g.kg, 10) || 0), 0);
      const price = parseBr($('[data-pk-price]').value) || 0;
      const fr = parseBr($('[data-pk-freight]').value) || 0; const cm = parseBr($('[data-pk-commission]').value) || 0;
      const val = mode === 'kg' ? kg * price : mode === 'arroba' ? kg / 30 * price : n * price;
      const total = val + fr + cm;
      $('[data-pk-total]').textContent = price && n ? money(total) : '—';
      const pu = { kg: `${num(kg)} kg × ${money(price)}`, arroba: `${num(kg / 30, 1)} @ × ${money(price)}`, cabeca: `${n} × ${money(price)}` }[mode];
      $('[data-pk-calc]').innerHTML = price && n ? imp([[pu, money(val)], fr ? ['Frete', money(fr)] : null, cm ? ['Comissão', money(cm)] : null, ['Por cabeça', money(total / n)], kg ? ['Por arroba viva', money(total / (kg / 30))] : null]) : '';
      const ts = $('[data-pk-tagstart]').value.trim();
      $('[data-pk-tagend]').textContent = /^\d+$/.test(ts) && n ? String(parseInt(ts, 10) + n - 1).padStart(ts.length, '0') : '—';
      $('[data-pk-seqbox]').hidden = segVal(page, 'tagmode') === 'later';
      $('[data-pk-newlot]').hidden = $('[data-pk-lot]').value !== 'new';
      $('[data-pk-headsh]').textContent = n ? `Os ${n} ${n === 1 ? 'animal' : 'animais'}` : 'Os animais';
    }
    $('[data-pk-lot]').addEventListener('change', () => { const l = (S.lots || []).find((x) => String(x.id) === $('[data-pk-lot]').value); if (l && l.pasture_id) $('[data-pk-pasture]').value = l.pasture_id; });
    $('[data-pk-stage="1"]').addEventListener('input', calc);
    $('[data-pk-stage="1"]').addEventListener('change', calc);
    const payload = () => {
      const lot = $('[data-pk-lot]').value;
      return {
        date: $('[data-pk-date]').value, seller_name: $('[data-pk-seller]').value.trim(), seller_city: $('[data-pk-sellercity]').value.trim(),
        groups: groups.map((g) => ({ cat: g.cat, heads: g.heads, kg: g.kg })), price_mode: segVal(page, 'mode') || 'kg', price: $('[data-pk-price]').value,
        freight: $('[data-pk-freight]').value, commission: $('[data-pk-commission]').value, installments: $('[data-pk-inst]').value, first_due: $('[data-pk-firstdue]').value || null,
        account_id: $('[data-pk-account]').value || null, gta_number: $('[data-pk-gta]').value.trim(), gta_series: $('[data-pk-gtaserie]').value.trim(), nfe_number: $('[data-pk-nfe]').value.trim(),
        tag_mode: segVal(page, 'tagmode') || 'seq', tag_start: $('[data-pk-tagstart]').value.trim(), lot_id: lot === 'new' ? null : (lot || null),
        new_lot_name: lot === 'new' ? $('[data-pk-newlot]').value.trim() : '', pasture_id: $('[data-pk-pasture]').value || null, quarantine: $('[data-pk-quar]').checked,
      };
    };
    const side = debounce(async () => {
      const box = $('[data-pk-pastimpact]');
      try { const res = await api('/pecuaria/compras/conferir', { ...payload(), confirm: false }); err(2); box.innerHTML = impact({ lines: res.lines.filter((l) => /UA\/ha|Lote|Brincos|Quarentena/.test(l.label + l.value)), warnings: res.warnings.filter((w) => /aguenta/.test(w)) }) || '<p class="pk-muted" style="margin:0">Sem pasto escolhido.</p>'; } catch (e) { box.innerHTML = ''; err(2, e.message); }
    });
    $('[data-pk-stage="2"]').addEventListener('input', () => { calc(); side(); });
    $('[data-pk-stage="2"]').addEventListener('change', () => { calc(); side(); });
    async function check() {
      const box = $('[data-pk-impact]'); const ok = $('[data-pk-confirm]');
      box.innerHTML = '<p class="pk-muted">Calculando…</p>'; err(3); ok.disabled = true;
      try { const res = await api('/pecuaria/compras/conferir', { ...payload(), confirm: false }); box.innerHTML = impact(res); ok.disabled = false; } catch (e) { box.innerHTML = ''; err(3, e.message); }
    }
    $('[data-pk-confirm]').addEventListener('click', async (e) => {
      const btn = e.currentTarget; btn.disabled = true; const label = btn.innerHTML; btn.textContent = 'Gravando…';
      try {
        const res = await api('/pecuaria/compras/conferir', { ...payload(), confirm: true });
        const extra = [];
        for (const [kind, sel] of [['gta', '[data-pk-gtafile]'], ['nota', '[data-pk-nfefile]']]) {
          const f = $(sel).files[0];
          if (f) { try { await upload('compra', res.purchase_id, kind, f); } catch (x) { extra.push(x.message); } }
        }
        reloadWith(res.message + (extra.length ? ` Atenção: ${extra.join(' ')}` : ''), '/pecuaria/compras');
      } catch (x) { err(3, x.message); btn.disabled = false; btn.innerHTML = label; }
    });
    const W = stepper(3, (n) => { if (n === 1) { drawGroups(); calc(); } if (n === 2) { calc(); side(); } if (n === 3) check(); });
    page.addEventListener('click', (e) => {
      const g = e.target.closest('[data-pk-go]'); if (!g) return;
      const to = Number(g.dataset.pkGo);
      if (to > W.cur && W.cur === 1) {
        if (!$('[data-pk-seller]').value.trim()) { err(1, 'Escreva quem vendeu o gado.'); $('[data-pk-seller]').focus(); return; }
        if (!heads()) { err(1, 'Diga quantas cabeças vieram.'); return; }
        if (!parseBr($('[data-pk-price]').value)) { err(1, 'Informe o preço.'); $('[data-pk-price]').focus(); return; }
        if ((parseInt($('[data-pk-inst]').value, 10) || 1) > 1 && !$('[data-pk-firstdue]').value) { err(1, 'Com mais de uma parcela, informe o primeiro vencimento.'); $('[data-pk-firstdue]').focus(); return; }
      }
      if (to > W.cur && W.cur === 2 && $('[data-pk-lot]').value === 'new' && !$('[data-pk-newlot]').value.trim()) { err(2, 'Dê um nome ao lote novo ou escolha um lote.'); $('[data-pk-newlot]').focus(); return; }
      err(1); err(2);
      W.go(to);
    });
    $('[data-pk-new]').addEventListener('click', () => W.go(1));
    $('[data-pk-cancel]').addEventListener('click', () => W.go('list'));
    if (!$('[data-pk-newlot]').value) $('[data-pk-newlot]').value = `Compra ${brDate(today).slice(0, 5)}`;
    if (S.open_new) W.go(1);
  }

  if (KIND === 'vendas') initSales();
  if (KIND === 'fechar') initClose();
  if (KIND === 'compras') initPurchases();
})();
