/* Cadastrar máquina ou bem em 4 etapas: Nota → Bens → Pagamento → Conferir.
   Canvas "Cadastrar máquina ou bem — pela nota fiscal". O rascunho fica neste navegador;
   nada vai para o servidor antes de "Confirmar cadastro". */
(function () {
  'use strict';
  const page = document.querySelector('[data-ew-page]');
  const dataEl = document.querySelector('[data-ew-data]');
  const form = document.querySelector('[data-ew-form]');
  if (!page || !dataEl || !form) return;
  const D = JSON.parse(dataEl.textContent || '{}');
  const DRAFT_KEY = 'sisfarm.bens.rascunho';
  const PENDING_STOCK_KEY = 'sisfarm.bens.estoque_pendente';
  const $ = (s, el) => (el || page).querySelector(s);
  const $$ = (s, el) => Array.from((el || page).querySelectorAll(s));
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const plain = (v) => String(v || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase().trim();
  const KIND = Object.fromEntries((D.kinds || []).map((k) => [k.key, k]));
  // Máscara decimal do SiSFarm: digitar 100 mostra 1,00. Inteiros ficam sem máscara.
  const maskDec = (raw) => {
    const d = String(raw || '').replace(/\D/g, '').replace(/^0+/, '').slice(0, 13).padStart(3, '0');
    return `${d.slice(0, -2).replace(/\B(?=(\d{3})+(?!\d))/g, '.')},${d.slice(-2)}`;
  };
  const toDec = (n) => maskDec(Math.round(Number(n || 0) * 100));
  const num = (v) => Number(String(v || '0').replace(/\./g, '').replace(',', '.')) || 0;
  const money = (n) => `R$ ${Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
  const dateBr = (iso) => (iso ? iso.split('-').reverse().join('/') : '');
  const addMonths = (iso, k) => {
    const [y, m, d] = iso.split('-').map(Number);
    const t = new Date(Date.UTC(y, m - 1 + k, Math.min(d, 28)));
    return t.toISOString().slice(0, 10);
  };
  // Itens da nota que costumam ser bens (o resto vai para o Estoque de insumos)
  const BEM_WORDS = /\b(trator|colhedora|colheitadeira|pulverizador|adubadeira|ro[cç]adeira|triturador|carreta|grade|arado|subsolador|plantadeira|semeadora|implemento|caminhonete|caminh[aã]o|ve[ií]culo|moto|motobomba|bomba|gerador|secador|lavador|classificador|balan[cç]a|piv[oô]|silo|motor)\b/i;
  const guessKind = (name) => {
    const n = plain(name);
    if (/\b(trator|colhedora|colheitadeira)\b/.test(n)) return { kind: 'maq', subtype: /colhe/.test(n) ? 'colheitadeira' : 'trator' };
    if (/\b(pulverizador)\b/.test(n)) return { kind: 'impl', subtype: 'pulverizador' };
    if (/\b(adubadeira)\b/.test(n)) return { kind: 'impl', subtype: 'adubadeira' };
    if (/\b(rocadeira)\b/.test(n)) return { kind: 'impl', subtype: 'rocadeira' };
    if (/\b(triturador)\b/.test(n)) return { kind: 'impl', subtype: 'triturador' };
    if (/\b(carreta|grade|arado|subsolador|plantadeira|semeadora|implemento)\b/.test(n)) return { kind: 'impl', subtype: 'carreta_agricola' };
    if (/\b(caminhonete)\b/.test(n)) return { kind: 'vei', subtype: 'caminhonete' };
    if (/\b(caminhao)\b/.test(n)) return { kind: 'vei', subtype: 'caminhao' };
    if (/\b(moto)\b/.test(n)) return { kind: 'vei', subtype: 'moto' };
    if (/\b(pivo)\b/.test(n)) return { kind: 'irr', subtype: 'pivo_central' };
    if (/\b(motobomba)\b/.test(n)) return { kind: 'equip', subtype: 'motobomba' };
    if (/\b(gerador)\b/.test(n)) return { kind: 'equip', subtype: 'gerador' };
    if (/\b(secador)\b/.test(n)) return { kind: 'equip', subtype: 'secador' };
    if (/\b(silo)\b/.test(n)) return { kind: 'inst', subtype: 'galpao' };
    return { kind: 'equip', subtype: 'outro_equipamento' };
  };

  // Fabricante e modelo a partir do nome do item ("Trator John Deere 5078E" → John Deere / 5078E)
  const BRANDS = ['John Deere', 'Massey Ferguson', 'New Holland', 'Valtra', 'Case IH', 'Case', 'Jacto', 'Stara', 'Baldan', 'Kuhn', 'Tatu', 'Marchesan',
    'Kamaq', 'Agrale', 'Yanmar', 'LS Tractor', 'Mahindra', 'Fendt', 'Valley', 'Lindsay', 'Toyota', 'Ford', 'Chevrolet', 'Volkswagen', 'Mercedes-Benz',
    'Fiat', 'Mitsubishi', 'Nissan', 'Honda', 'Yamaha', 'Schulz', 'Branco', 'Husqvarna', 'Stihl', 'Pinhalense', 'Palinialves', 'Miac'];
  const splitBrand = (name) => {
    const text = String(name || '');
    const brand = BRANDS.find((b) => new RegExp(`\\b${b.replace(/[-]/g, '[- ]?')}\\b`, 'i').test(text));
    if (!brand) return { manufacturer: '', brand_model: '' };
    const after = text.split(new RegExp(brand.replace(/[-]/g, '[- ]?'), 'i'))[1] || '';
    return { manufacturer: brand, brand_model: after.trim().split(/\s+/).slice(0, 3).join(' ') };
  };
  const blank = () => ({
    step: 1,
    note: { supplier: '', invoice: '', date: D.today, access_key: '' },
    items: [], assets: [], cur: 0, upload: null, noteSrc: null,
    payment: { mode: 'vista', account_id: String((D.accounts.find((a) => a.default) || D.accounts[0] || {}).id || ''), method: (D.methods || [])[0] || 'PIX',
      card_id: String((D.cards[0] || {}).id || ''), count: '1', countFree: false, first_due: addMonths(D.today, 1),
      bank: '', line: 'Moderfrota', rate: '0,00', down: '0,00' },
  });
  let S = blank();
  let fileName = '';
  const EDIT = D.edit || null;   // edição de um bem já cadastrado: só a etapa "Bens"
  const EP = D.edit_purchase || null;  // compra e pagamento atuais do bem em edição
  let paymentChanged = false;
  if (EDIT) {
    S.assets = [EDIT]; S.step = 2;
    if (EP) { S.note = { ...S.note, ...EP.note }; S.payment = { ...S.payment, ...EP.payment }; }
  } else try {
    const saved = JSON.parse(localStorage.getItem(DRAFT_KEY) || 'null');
    if (saved && (saved.assets?.length || saved.items?.length)) {
      S = { ...blank(), ...saved, note: { ...blank().note, ...saved.note }, payment: { ...blank().payment, ...saved.payment } };
      $('[data-ew-restored]')?.classList.remove('io-hidden');
    }
  } catch (e) { /* sem armazenamento: começa do zero */ }
  const save = () => { if (EDIT) return; try { localStorage.setItem(DRAFT_KEY, JSON.stringify(S)); } catch (e) { /* ignora */ } };

  // ------------------------------------------------------------------ bens
  function defaultsFor(category, subtype) { return (D.defaults || {})[`${category}|${subtype}`] || { life: 10, residual_pct: 0, plans: [], fuel: false }; }
  function codeFor(kind) {
    const used = S.assets.filter((a) => a.kind === kind).length;
    const n = (D.codes || {})[kind] || 1;
    return `${(D.prefix || {})[kind] || 'BM'}-${String(n + used).padStart(2, '0')}`;
  }
  function newAsset(data = {}) {
    const guess = data.name ? guessKind(data.name) : { kind: 'maq', subtype: 'trator' };
    const kind = KIND[data.kind] ? data.kind : guess.kind;
    const k = KIND[kind];
    const subtype = data.subtype || (k.subtypes.find((s) => s.value === guess.subtype) || k.subtypes[0] || {}).value || '';
    const def = defaultsFor(k.category, subtype);
    const value = Number(data.value || 0);
    const asset = {
      kind, category: k.category, subtype, name: data.name || '', manufacturer: data.manufacturer || '', brand_model: data.brand_model || '',
      year: data.year || '', serial: data.serial || '', plate: '', code: codeFor(kind), meter: '0,00',
      life: String(def.life), residual: toDec(value * def.residual_pct / 100), value: toDec(value),
      towed_by: '', plans: def.plans.map((p) => ({ ...p, on: true })), from_note: !!data.from_note,
      uses_fuel: !!def.fuel,
    };
    return asset;
  }
  function setKind(asset, kind) {
    const k = KIND[kind];
    asset.kind = kind;
    asset.category = k.category;
    asset.subtype = (k.subtypes[0] || {}).value || '';
    applyDefaults(asset);
  }
  function applyDefaults(asset) {
    const def = defaultsFor(asset.category, asset.subtype);
    asset.life = String(def.life);
    asset.residual = toDec(num(asset.value) * def.residual_pct / 100);
    asset.plans = def.plans.map((p) => ({ ...p, on: true }));
    asset.uses_fuel = !!def.fuel;
  }
  const depMonthly = (a) => Math.max(0, (num(a.value) - num(a.residual)) / (Math.max(1, Number(a.life) || 1) * 12));

  // ------------------------------------------------------------------ importador (o mesmo da Nova compra)
  const file = $('[data-cw-file]');
  const uploadInput = $('[data-cw-upload-token]');
  let undoState = null;
  let swapAgreed = false;
  const importer = window.SisNoteImporter && $('[data-nfi]') ? window.SisNoteImporter({
    root: page,
    file,
    csrf: () => form.querySelector('input[name="csrf_token"]').value,
    hooks: {
      apply: (payload, ctx) => applyImport(payload, ctx),
      sameNote: (upload) => { if (upload) setUpload(upload.token, upload.name); paintDone(); },
      importedKey: () => (S.noteSrc && S.noteSrc.key) || '',
      getFileName: () => fileName,
      setFileName: (name) => { fileName = name; renderSummary(); },
      onReset: () => { importer.forgetFile(); fileName = ''; setUpload(null); swapAgreed = !!S.noteSrc; undoState = null; renderSummary(); },
    },
  }) : null;
  function setUpload(token, name) {
    if (uploadInput) uploadInput.value = token || '';
    S.upload = token ? { token, name } : null;
    if (token && file) file.value = '';
    save();
  }
  function paintDone() {
    if (!S.noteSrc || !importer) return;
    importer.paintDone(S.noteSrc, fileName);
    importer.setHint('Marque abaixo o que desta nota é máquina ou bem.');
  }
  function noteInfo(payload, ctx) {
    const n = payload.note || {};
    const items = Array.isArray(payload.items) ? payload.items : [];
    const total = items.reduce((acc, it) => acc + (Number(it.packs) || 1) * (Number(it.price) || 0), 0);
    const key = ctx.key || payload.access_key || '';
    return {
      key, sup: plain(n.supplier), inv: String(n.invoice || '').toLowerCase(),
      label: n.invoice ? `${n.invoice}${n.supplier ? ` (${n.supplier})` : ''}` : (n.supplier || 'sem número'),
      title: n.invoice ? `Nota ${n.invoice}` : 'Nota importada',
      // "emitida em" vai numa linha própria, abaixo do emissor.
      sub: [[n.supplier, items.length ? `${items.length} ${items.length === 1 ? 'item' : 'itens'}` : '', total ? money(total) : ''].filter(Boolean).join(' · '), n.date ? `emitida em ${dateBr(n.date)}` : ''].filter(Boolean).join('\n'),
      origem: payload.origem || 'oficial',
    };
  }
  async function applyImport(payload, ctx) {
    const incoming = noteInfo(payload, ctx);
    const prev = S.noteSrc;
    const same = prev && ((prev.key && incoming.key) ? prev.key === incoming.key : prev.sup === incoming.sup && prev.inv === incoming.inv);
    if (prev && !same && !swapAgreed && !(await importer.askSwap(`Este cadastro já tem a nota ${prev.label}.`, `Trocar pela nota ${incoming.label}?`))) {
      if (ctx.viaFile) { importer.forgetFile(); fileName = (S.upload && S.upload.name) || ctx.fileBefore || ''; renderSummary(); }
      paintDone();
      return;
    }
    swapAgreed = false;
    const snap = JSON.parse(JSON.stringify({ S, fileName: ctx.viaFile ? (ctx.fileBefore || '') : fileName }));
    const n = payload.note || {};
    S.note = { supplier: n.supplier || '', invoice: n.invoice || '', date: n.date || D.today, access_key: incoming.key, freight: Number(n.freight) || 0 };
    S.items = (payload.items || []).map((it) => {
      const qty = Number(it.packs) || 1;
      const value = qty * (Number(it.price) || 0);
      const bem = BEM_WORDS.test(plain(it.name)) || value >= 5000;
      return { name: String(it.name || '').trim(), qty, value, pick: bem, raw: it };
    }).filter((it) => it.name);
    // Frete, seguro, impostos e descontos da nota divididos pelo valor de cada item.
    const sumItems = S.items.reduce((acc, it) => acc + it.value, 0);
    S.items.forEach((it) => { it.extra = sumItems ? Math.round(S.note.freight * it.value / sumItems * 100) / 100 : 0; });
    S.assets = [];
    S.noteSrc = incoming;
    if (ctx.viaFile && ctx.upload) setUpload(ctx.upload.token, ctx.upload.name);
    syncAssetsFromItems();
    undoState = snap;
    save();
    paintDone();
    renderItems();
    renderSummary();
    const picked = S.items.filter((i) => i.pick).length;
    importer.showToast({
      kind: 'ok', title: prev && !same ? 'Nota trocada' : (payload.origem === 'ia' ? 'Nota lida com IA' : 'Nota importada'),
      detail: `${S.items.length} ${S.items.length === 1 ? 'item lido' : 'itens lidos'}${picked ? `, ${picked} ${picked === 1 ? 'marcado' : 'marcados'} como bem` : ''}. Confira antes de continuar.`,
      origin: payload.origem, action: { label: 'Desfazer', fn: undoImport }, ms: 6500,
    });
  }
  function undoImport() {
    if (!undoState) return;
    S = undoState.S;
    importer.forgetFile();
    fileName = undoState.fileName || '';
    undoState = null;
    setUpload(S.upload && S.upload.token, S.upload && S.upload.name);
    importer.clearKey();
    save();
    if (S.noteSrc) paintDone(); else importer.setMode('idle');
    renderItems(); renderSummary();
    importer.showToast({ kind: 'info', title: 'Importação desfeita', detail: 'O cadastro voltou como estava.', ms: 3500 });
  }
  // Os itens marcados viram bens (mantendo o que a pessoa já ajustou em cada um).
  function syncAssetsFromItems() {
    const kept = Object.fromEntries(S.assets.filter((a) => a.from_note).map((a) => [a.item_name, a]));
    const manual = S.assets.filter((a) => !a.from_note);
    const fromNote = S.items.filter((i) => i.pick).map((i) => kept[i.name] || Object.assign(newAsset({ name: i.name, value: (i.value + (i.extra || 0)) / (i.qty || 1), from_note: true, ...splitBrand(i.name) }), { item_name: i.name }));
    S.assets = [...fromNote, ...manual];
    S.cur = Math.min(S.cur, Math.max(0, S.assets.length - 1));
  }
  function renderItems() {
    const box = $('[data-ew-items]');
    if (!box) return;
    box.hidden = !S.items.length;
    if (!S.items.length) { box.innerHTML = ''; return; }
    const picked = S.items.filter((it) => it.pick).length;
    const all = picked === S.items.length;
    box.innerHTML = `<div class="ew-items-h"><strong>O que desta nota é máquina ou bem?</strong><span class="io-sub">Os outros itens vão para a Nova compra do Estoque para você conferir.</span></div>
      <div class="ew-list">${S.items.length > 1 ? `
        <label class="ew-item is-all">
          <span class="dt-chk"><input type="checkbox" class="dt-check" data-ew-pick-all${all ? ' checked' : ''} aria-label="${all ? 'Limpar todos' : 'Marcar todos'}"></span>
          <span class="ew-item-t"><strong>${all ? 'Limpar todos' : 'Marcar todos'}</strong><small>${picked ? `${picked} de ${S.items.length} marcado${picked === 1 ? '' : 's'}` : `${S.items.length} itens na nota`}</small></span>
        </label>` : ''}${S.items.map((it, i) => `
        <label class="ew-item">
          <span class="dt-chk"><input type="checkbox" class="dt-check" data-ew-pick="${i}"${it.pick ? ' checked' : ''}></span>
          <span class="ew-item-t"><strong>${esc(it.name)}</strong><small>${it.qty > 1 ? `${it.qty} un · ` : ''}${it.pick ? 'Vai virar bem' : 'Vai para o Estoque'}${it.extra ? ` · inclui ${money(it.extra)} de frete e despesas` : ''}</small></span>
          <strong class="ew-item-v">${money(it.value + (it.extra || 0))}</strong>
        </label>`).join('')}</div>
      ${S.note.freight ? `<p class="io-sub" style="margin:0">Frete, impostos e despesas da nota (${money(S.note.freight)}) divididos pelo valor de cada item.</p>` : ''}`;
    const allBox = box.querySelector('[data-ew-pick-all]');
    if (allBox) allBox.indeterminate = picked > 0 && !all;
  }
  page.addEventListener('change', (e) => {
    const pick = e.target.closest('[data-ew-pick]');
    const pickAll = e.target.closest('[data-ew-pick-all]');
    if (!pick && !pickAll) return;
    if (pickAll) {
      const all = S.items.every((it) => it.pick);
      S.items.forEach((it) => { it.pick = !all; });
    } else S.items[Number(pick.dataset.ewPick)].pick = pick.checked;
    syncAssetsFromItems();
    save(); renderItems(); renderSummary();
  });
  $('[data-ew-manual]')?.addEventListener('click', () => {
    S.assets.push(newAsset());
    S.cur = S.assets.length - 1;
    save();
    go(2);
  });

  // ------------------------------------------------------------------ etapa 2: cada bem
  const towOptions = (asset) => {
    const others = S.assets.map((a, i) => ({ a, i })).filter(({ a }) => a !== asset && a.kind === 'maq')
      .map(({ a, i }) => ({ v: `novo:${i}`, label: `${a.name || 'Máquina nova'} (nesta nota)` }));
    return [...others, ...(D.machines || []).map((m) => ({ v: String(m.id), label: m.name }))];
  };
  function renderAssets() {
    const tabs = $('[data-ew-tabs]');
    const box = $('[data-ew-asset]');
    if (!S.assets.length) {
      tabs.innerHTML = '';
      box.innerHTML = '<div class="io-empty"><strong>Nenhum bem ainda</strong><span>Volte e marque um item da nota, ou cadastre à mão.</span><button type="button" class="io-btn is-primary" data-ew-add>Adicionar bem</button></div>';
      return;
    }
    tabs.innerHTML = S.assets.map((a, i) => `<button type="button" role="tab" class="ew-tab${i === S.cur ? ' is-on' : ''}" aria-selected="${i === S.cur}" data-ew-cur="${i}">${esc(a.name || `Bem ${i + 1}`)}</button>`).join('')
      + (EDIT ? '' : '<button type="button" class="ew-tab is-add" data-ew-add aria-label="Adicionar outro bem">+ Bem</button>');
    const a = S.assets[S.cur];
    const k = KIND[a.kind];
    const fromNote = a.from_note ? '<em class="nfi-from">da nota</em>' : '';
    const unit = a.kind === 'vei' ? 'km' : 'h';
    box.innerHTML = `
      <div class="io-fld"><span>Tipo</span>
        <div class="ew-kinds">${D.kinds.map((x) => `<button type="button" class="ew-kind mb-k-${x.key}${x.key === a.kind ? ' is-on' : ''}" aria-pressed="${x.key === a.kind}" data-ew-kind="${x.key}"><i aria-hidden="true"></i>${esc(x.label)}</button>`).join('')}</div></div>
      <div class="ew-grid">
        <label class="io-fld ew-span2"><span>Nome ${fromNote}</span><input data-ew-f="name" maxlength="180" value="${esc(a.name)}" placeholder="Ex.: Trator John Deere 5078E"></label>
        <label class="io-fld"><span>Subtipo</span><select data-ew-f="subtype">${k.subtypes.map((s) => `<option value="${s.value}"${s.value === a.subtype ? ' selected' : ''}>${esc(s.label)}</option>`).join('')}</select></label>
        <label class="io-fld"><span>Fabricante ${a.from_note && a.manufacturer ? fromNote : ''}</span><input data-ew-f="manufacturer" maxlength="180" value="${esc(a.manufacturer)}" placeholder="Ex.: John Deere"></label>
        <label class="io-fld"><span>Modelo ${a.from_note && a.brand_model ? fromNote : ''}</span><input data-ew-f="brand_model" maxlength="180" value="${esc(a.brand_model)}"></label>
        <label class="io-fld"><span>Ano</span><input data-ew-f="year" inputmode="numeric" maxlength="4" value="${esc(a.year)}"></label>
        <label class="io-fld"><span>${a.kind === 'vei' ? 'Chassi' : 'Nº de série'}</span><input data-ew-f="serial" maxlength="120" value="${esc(a.serial)}"></label>
        <label class="io-fld"><span>Código interno</span><input data-ew-f="code" maxlength="120" value="${esc(a.code)}"></label>
        ${(() => {
          const on = !!(a.uses_fuel ?? defaultsFor(a.category, a.subtype).fuel);
          const tip = a.kind === 'impl' ? 'Implemento puxado costuma não usar: o combustível fica no trator.' : 'Aparece em Abastecer e o combustível entra no custo por hora.';
          return `<div class="io-fld"><span class="ew-lab-help"><span id="ew-fuel-l">Usa combustível</span><span class="ew-help" tabindex="0" role="img" aria-label="${tip}" data-tip="${tip}">?</span></span>
          <label class="ew-switch-box"><input type="checkbox" role="switch" class="ew-switch" data-ew-fuel aria-labelledby="ew-fuel-l"${on ? ' checked' : ''}><span data-ew-fuel-t>${on ? 'Sim' : 'Não'}</span></label></div>`;
        })()}
        ${a.kind === 'vei' ? `<label class="io-fld"><span>Placa</span><input data-ew-f="plate" maxlength="20" value="${esc(a.plate)}" style="text-transform:uppercase"></label>` : ''}
        ${['maq', 'impl', 'vei', 'irr'].includes(a.kind) ? `<label class="io-fld"><span>${a.kind === 'vei' ? 'Hodômetro atual' : 'Horímetro atual'}</span><span class="vw-affix"><input data-ew-f="meter" data-ew-dec inputmode="numeric" value="${esc(a.meter)}"><span>${unit}</span></span></label>` : ''}
      </div>
      ${a.kind === 'impl' ? `<div class="ew-grid"><label class="io-fld ew-span2"><span>Normalmente puxado por</span><select data-ew-f="towed_by"><option value="">Escolher depois</option>${towOptions(a).map((o) => `<option value="${o.v}"${o.v === a.towed_by ? ' selected' : ''}>${esc(o.label)}</option>`).join('')}</select></label><p class="io-sub ew-tow-hint">O combustível fica no trator; o implemento soma manutenção e depreciação.</p></div>` : ''}
      <div class="ew-box">
        <div class="ew-box-h"><strong>Acompanhamento</strong><span class="io-sub">Sugerido para ${esc(k.label.toLowerCase())}. Pode mudar depois.</span></div>
        <div class="ew-grid">
          <label class="io-fld"><span>Valor do bem</span><span class="vw-affix"><span>R$</span><input data-ew-f="value" data-ew-dec inputmode="numeric" value="${esc(a.value)}"${EDIT && EP && EP.lock ? ' disabled' : ''}></span></label>
          <label class="io-fld"><span>Vida útil</span><span class="vw-affix"><input data-ew-f="life" inputmode="numeric" maxlength="2" value="${esc(a.life)}"><span>anos</span></span></label>
          <label class="io-fld"><span>Valor residual</span><span class="vw-affix"><span>R$</span><input data-ew-f="residual" data-ew-dec inputmode="numeric" value="${esc(a.residual)}"></span></label>
          <div class="io-fld"><span>Depreciação</span><div class="cw-static" data-ew-dep>${money(depMonthly(a))} por mês</div></div>
        </div>
        <p class="io-sub" style="margin:0">A depreciação entra no custo da safra e no custo por hora. Não vira lançamento no Financeiro.</p>
        ${a.plans.length ? `<div class="ew-plans"><span class="ew-lab">Manutenção preventiva</span>${a.plans.map((p, i) => `
          <label class="ew-plan"><input type="checkbox" role="switch" class="ew-switch" data-ew-plan="${i}"${p.on ? ' checked' : ''}>
          <span>${esc(p.description)} <small class="io-sub">${[p.interval_hours ? `a cada ${Number(p.interval_hours).toLocaleString('pt-BR')} ${unit}` : '', p.interval_days ? `a cada ${p.interval_days} dias` : ''].filter(Boolean).join(' ou ')}</small></span></label>`).join('')}</div>` : ''}
      </div>
      ${!EDIT && (S.assets.length > 1 || !a.from_note) ? `<button type="button" class="cw-link ew-remove" data-ew-remove><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M3 6h18M8 6V4h8v2M19 6l-1 14H6L5 6M10 11v6M14 11v6"/></svg>Não cadastrar</button>` : ''}`;
  }
  page.addEventListener('click', (e) => {
    const cur = e.target.closest('[data-ew-cur]');
    if (cur) { S.cur = Number(cur.dataset.ewCur); save(); renderAssets(); return; }
    if (e.target.closest('[data-ew-add]')) { S.assets.push(newAsset()); S.cur = S.assets.length - 1; save(); renderAssets(); renderSummary(); return; }
    const kind = e.target.closest('[data-ew-kind]');
    if (kind) { setKind(S.assets[S.cur], kind.dataset.ewKind); S.assets[S.cur].code = codeFor(kind.dataset.ewKind); save(); renderAssets(); return; }
    if (e.target.closest('[data-ew-remove]')) {
      const a = S.assets[S.cur];
      if (a.from_note) { const it = S.items.find((i) => i.name === a.item_name); if (it) it.pick = false; }
      S.assets.splice(S.cur, 1);
      S.cur = Math.max(0, S.cur - 1);
      save(); renderAssets(); renderItems(); renderSummary();
    }
  });
  page.addEventListener('input', (e) => {
    const f = e.target.closest('[data-ew-f]');
    if (!f || !S.assets[S.cur]) return;
    const a = S.assets[S.cur];
    if (f.matches('[data-ew-dec]')) f.value = maskDec(f.value);
    if (f.dataset.ewF === 'year' || f.dataset.ewF === 'life') f.value = f.value.replace(/\D/g, '');
    a[f.dataset.ewF] = f.value;
    if (f.dataset.ewF === 'subtype') { applyDefaults(a); save(); renderAssets(); return; }
    if (f.dataset.ewF === 'name') { const tab = $(`[data-ew-cur="${S.cur}"]`); if (tab) tab.textContent = f.value || `Bem ${S.cur + 1}`; }
    const dep = $('[data-ew-dep]');
    if (dep) dep.textContent = `${money(depMonthly(a))} por mês`;
    save(); renderSummary();
  });
  page.addEventListener('change', (e) => {
    const f = e.target.closest('select[data-ew-f]');
    if (f && S.assets[S.cur]) { S.assets[S.cur][f.dataset.ewF] = f.value; if (f.dataset.ewF === 'subtype') applyDefaults(S.assets[S.cur]); save(); renderAssets(); return; }
    const p = e.target.closest('[data-ew-plan]');
    if (p) { S.assets[S.cur].plans[Number(p.dataset.ewPlan)].on = p.checked; save(); return; }
    const fuel = e.target.closest('[data-ew-fuel]');
    if (fuel && S.assets[S.cur]) { S.assets[S.cur].uses_fuel = fuel.checked; const t = $('[data-ew-fuel-t]'); if (t) t.textContent = fuel.checked ? 'Sim' : 'Não'; save(); }
  });

  // ------------------------------------------------------------------ etapa 3: pagamento
  const total = () => S.assets.reduce((acc, a) => acc + num(a.value), 0);
  const P = () => S.payment;
  const countSelect = (key, label) => {
    const n = Number(P()[key]) || 1;
    if (P().countFree) {
      return `<label class="io-fld"><span class="ew-lab-row"><span>${label}</span><button type="button" class="cw-link" data-ew-count-list>Voltar à lista</button></span><span class="vw-affix"><input data-ew-p="${key}" inputmode="numeric" maxlength="3" value="${n}"><span>vezes</span></span></label>`;
    }
    const opts = Array.from({ length: 12 }, (_, i) => i + 1).map((i) => `<option value="${i}"${i === n ? ' selected' : ''}>${i === 1 ? (P().mode === 'cartao' ? '1 vez (à vista)' : '1 vez') : `${i} vezes`}</option>`).join('');
    return `<label class="io-fld"><span>${label}</span><select data-ew-p="${key}">${opts}<option value="mais">Mais parcelas…</option></select></label>`;
  };
  const accountSelect = (label) => `<div class="io-fld ew-span2"><span class="ew-lab-row"><label for="ew-acc">${label}</label><button type="button" class="cw-link" data-vr-open="conta">+ Nova conta</button></span>
    <select id="ew-acc" data-ew-p="account_id" data-vr-pick="conta">${P().mode === 'vista' ? '<option value="">Não lançar no Financeiro</option>' : ''}${D.accounts.map((a) => `<option value="${a.id}"${String(a.id) === P().account_id ? ' selected' : ''}>${esc(a.name)}</option>`).join('')}<option value="__nova__">+ Cadastrar outra conta…</option></select></div>`;
  const parcelPreview = () => {
    const p = P();
    const n = Number(p.count) || 1;
    if (p.mode === 'fin') {
      const principal = total() - num(p.down);
      const rate = num(p.rate);
      const m = rate ? (1 + rate / 100) ** (1 / 12) - 1 : 0;
      const parcel = m ? principal * m / (1 - (1 + m) ** -n) : principal / n;
      return { text: `${n} × ${money(parcel)}${m ? ` · juros ${money(parcel * n - principal)}` : ''}`, parcel };
    }
    return { text: n > 1 ? `${n} × ${money(total() / n)}` : money(total()), parcel: total() / n };
  };
  function renderPayment() {
    const p = P();
    const lock = EDIT && EP && EP.lock;
    $('[data-ew-buy]').innerHTML = `<div class="ew-grid">
      <label class="io-fld ew-span2"><span>Fornecedor</span><input data-ew-n="supplier" maxlength="180" value="${esc(S.note.supplier)}" placeholder="Quem vendeu"></label>
      <label class="io-fld"><span>Número da nota</span><input data-ew-n="invoice" maxlength="40" value="${esc(S.note.invoice)}" placeholder="Opcional"></label>
      <label class="io-fld"><span>Data da compra</span><input type="date" data-ew-n="date" value="${esc(S.note.date)}"></label></div>`;
    $('[data-ew-modes]').hidden = !!lock;
    if (lock) {
      $('[data-ew-values]').innerHTML = `<div class="ew-kv"><span>${esc(S.assets[0].name)}</span><strong>${money(num(S.assets[0].value))}</strong></div>`;
      $('[data-ew-pay]').innerHTML = `<p class="io-note io-tone-amber">${esc(lock)}</p>`;
      return;
    }
    $$('[data-ew-mode]').forEach((b) => { const on = b.dataset.ewMode === p.mode; b.classList.toggle('is-on', on); b.setAttribute('aria-pressed', on ? 'true' : 'false'); });
    $('[data-ew-values]').innerHTML = S.assets.map((a) => `<div class="ew-kv"><span>${esc(a.name || 'Bem sem nome')}</span><strong>${money(num(a.value))}</strong></div>`).join('')
      + `<div class="ew-kv is-total"><span>Total dos bens</span><strong>${money(total())}</strong></div>`;
    let html = '';
    if (p.mode === 'vista') {
      html = `<div class="ew-grid">${accountSelect('Conta que paga')}<label class="io-fld"><span>Como paga</span><select data-ew-p="method">${D.methods.map((m) => `<option${m === p.method ? ' selected' : ''}>${esc(m)}</option>`).join('')}</select></label></div>`;
    } else if (p.mode === 'parc') {
      html = `<div class="ew-grid">${accountSelect('Conta que paga')}${countSelect('count', 'Parcelas')}
        <label class="io-fld"><span>1º vencimento</span><input type="date" data-ew-p="first_due" value="${esc(p.first_due)}"></label>
        <label class="io-fld"><span>Como paga</span><select data-ew-p="method">${D.methods.map((m) => `<option${m === p.method ? ' selected' : ''}>${esc(m)}</option>`).join('')}</select></label></div>
        <div class="ew-note"><span>Parcelas</span><strong>${parcelPreview().text}</strong></div>`;
    } else if (p.mode === 'cartao') {
      html = `<div class="ew-grid"><div class="io-fld ew-span2"><span class="ew-lab-row"><label for="ew-card">Cartão</label><button type="button" class="cw-link" data-vr-open="cartao">+ Novo cartão</button></span>
        <select id="ew-card" data-ew-p="card_id" data-vr-pick="cartao">${D.cards.map((c) => `<option value="${c.id}"${String(c.id) === p.card_id ? ' selected' : ''}>${esc(c.name)}</option>`).join('')}<option value="__nova__">+ Cadastrar outro cartão…</option></select></div>
        ${countSelect('count', 'Parcelas no cartão')}</div>
        <div class="ew-note"><span>${Number(p.count) > 1 ? 'Primeira parcela na próxima fatura do cartão' : 'Entra inteira na próxima fatura do cartão'}</span><strong>${parcelPreview().text}</strong></div>`;
    } else {
      html = `<div class="ew-grid">
        <label class="io-fld"><span>Banco do financiamento</span><input data-ew-p="bank" maxlength="120" value="${esc(p.bank)}" placeholder="Ex.: Banco do Brasil"></label>
        <label class="io-fld"><span>Linha de crédito</span><select data-ew-p="line">${['Moderfrota', 'FINAME', 'Pronaf Mais Alimentos', 'Pronamp', 'Outra'].map((l) => `<option${l === p.line ? ' selected' : ''}>${l}</option>`).join('')}</select></label>
        <label class="io-fld"><span>Taxa de juros</span><span class="vw-affix"><input data-ew-p="rate" data-ew-dec inputmode="numeric" value="${esc(p.rate)}"><span>% ao ano</span></span></label>
        <label class="io-fld"><span>Entrada</span><span class="vw-affix"><span>R$</span><input data-ew-p="down" data-ew-dec inputmode="numeric" value="${esc(p.down)}"></span></label>
        ${countSelect('count', 'Parcelas mensais')}
        <label class="io-fld"><span>1ª parcela</span><input type="date" data-ew-p="first_due" value="${esc(p.first_due)}"></label>
        ${accountSelect('Conta que paga as parcelas')}</div>
        <div class="ew-note"><span>Parcela estimada</span><strong>${parcelPreview().text}</strong></div>`;
    }
    $('[data-ew-pay]').innerHTML = html;
  }
  $$('[data-ew-mode]').forEach((b) => b.addEventListener('click', () => { P().mode = b.dataset.ewMode; if (P().mode === 'vista') { P().count = '1'; P().countFree = false; }
    // Financiamento rural costuma ter dezenas de parcelas: começa em 60 mensais, no campo digitado.
    if (P().mode === 'fin' && Number(P().count) <= 12) { P().count = '60'; P().countFree = true; }
    if (P().mode !== 'fin' && P().countFree && Number(P().count) === 60) { P().count = '1'; P().countFree = false; } paymentChanged = true; save(); renderPayment(); renderSummary(); }));
  page.addEventListener('input', (e) => {
    const f = e.target.closest('[data-ew-n]');
    if (!f) return;
    S.note[f.dataset.ewN] = f.value;
    save(); renderSummary();
  });
  page.addEventListener('change', (e) => {
    const f = e.target.closest('[data-ew-p]');
    if (!f) return;
    if (f.value === '__nova__' && f.dataset.vrPick) { f.value = P()[f.dataset.ewP] || ''; openQuick(f.dataset.vrPick, f); return; }
    if (f.value === 'mais') { P().countFree = true; P()[f.dataset.ewP] = '13'; save(); renderPayment(); $('[data-ew-p="count"]')?.focus(); return; }
    P()[f.dataset.ewP] = f.value;
    paymentChanged = true;
    save(); renderPayment(); renderSummary();
  });
  page.addEventListener('input', (e) => {
    const f = e.target.closest('input[data-ew-p]');
    if (!f) return;
    if (f.matches('[data-ew-dec]')) f.value = maskDec(f.value);
    if (f.dataset.ewP === 'count') f.value = f.value.replace(/\D/g, '').slice(0, 3);
    P()[f.dataset.ewP] = f.value;
    paymentChanged = true;
    save();
    const note = $('.ew-note strong');
    if (note) note.textContent = parcelPreview().text;
    renderSummary();
  });
  page.addEventListener('click', (e) => {
    if (e.target.closest('[data-ew-count-list]')) { P().countFree = false; P().count = String(Math.min(Math.max(Number(P().count) || 1, 1), 12)); save(); renderPayment(); }
  });

  // ------------------------------------------------------------------ gavetas "Nova conta" e "Novo cartão"
  let quickOpener = null;
  function openQuick(kind, from) {
    const dw = document.querySelector(`[data-vr-drawer="${kind}"]`);
    if (!dw) return;
    quickOpener = from;
    dw.hidden = false;
    document.body.style.overflow = 'hidden';
    dw.querySelector('input:not([type=hidden]), select')?.focus();
  }
  function closeQuick(dw) { dw.hidden = true; document.body.style.overflow = ''; quickOpener?.focus?.(); }
  page.addEventListener('click', (e) => { const b = e.target.closest('[data-vr-open]'); if (b) openQuick(b.dataset.vrOpen, b); });
  document.querySelectorAll('[data-vr-drawer]').forEach((dw) => {
    dw.querySelectorAll('[data-vr-close]').forEach((b) => b.addEventListener('click', () => closeQuick(dw)));
    dw.querySelectorAll('[data-mask="decimal"]').forEach((el) => el.addEventListener('input', () => { el.value = maskDec(el.value); }));
    const qform = dw.querySelector('[data-vr-quick]');
    const qerr = qform.querySelector('[data-vr-error]');
    qform.addEventListener('submit', async (e) => {
      e.preventDefault();
      const missing = Array.from(qform.querySelectorAll('[required]')).find((el) => !el.value.trim());
      if (missing) { qerr.textContent = 'Preencha os campos obrigatórios.'; qerr.hidden = false; missing.focus(); return; }
      const btn = qform.querySelector('[type=submit]');
      btn.disabled = true;
      try {
        const res = await fetch(qform.action, { method: 'POST', body: new FormData(qform), headers: { Accept: 'application/json' } });
        const data = await res.json().catch(() => ({}));
        if (!res.ok || !data.id) { qerr.textContent = data.error || 'Não foi possível salvar. Tente de novo.'; qerr.hidden = false; return; }
        if (qform.dataset.vrQuick === 'conta') { D.accounts.push({ id: data.id, name: data.name }); P().account_id = String(data.id); }
        else { D.cards.push({ id: data.id, name: data.name }); P().card_id = String(data.id); }
        save(); renderPayment(); renderSummary();
        qform.reset(); qerr.hidden = true; closeQuick(dw);
        importer?.showToast({ kind: 'ok', title: `${qform.dataset.vrQuick === 'conta' ? 'Conta' : 'Cartão'} ${data.name} criado e escolhido`, ms: 4000 });
      } finally { btn.disabled = false; }
    });
  });
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    const dw = Array.from(document.querySelectorAll('[data-vr-drawer]')).find((d) => !d.hidden);
    if (dw) closeQuick(dw);
  });

  // ------------------------------------------------------------------ etapa 4, resumo, navegação e envio
  const payLabel = () => {
    const p = P(); const n = Number(p.count) || 1;
    return { vista: 'À vista', parc: `Parcelado ${n}×`, cartao: n > 1 ? `Cartão ${n}×` : 'Cartão à vista', fin: `Financiado ${n}×` }[p.mode];
  };
  function renderReview() {
    const p = P();
    const plans = S.assets.reduce((acc, a) => acc + a.plans.filter((x) => x.on).length, 0);
    const dep = S.assets.reduce((acc, a) => acc + depMonthly(a), 0);
    const acc = D.accounts.find((a) => String(a.id) === p.account_id);
    const card = D.cards.find((c) => String(c.id) === p.card_id);
    const pv = parcelPreview();
    const fin = {
      vista: acc ? `Pagamento de ${money(total())} em ${dateBr(S.note.date)} pela conta ${acc.name}` : 'Sem lançamento no Financeiro (nenhuma conta escolhida)',
      parc: `${p.count} parcelas a partir de ${dateBr(p.first_due)}${acc ? ` · conta ${acc.name}` : ''}`,
      cartao: `${Number(p.count) > 1 ? `${p.count} parcelas` : 'Compra à vista'} no cartão ${card ? card.name : ''}`,
      fin: `${num(p.down) ? `Entrada de ${money(num(p.down))} e ` : ''}${p.count} parcelas de ${money(pv.parcel)} (${esc(p.line)}${p.bank ? ` · ${esc(p.bank)}` : ''})`,
    }[p.mode];
    const row = (ic, title, sub, val = '') => `<div class="ew-imp"><span class="ew-imp-ic is-${ic}" aria-hidden="true"></span><div><strong>${title}</strong><p class="io-sub">${sub}</p></div><strong class="ew-imp-v">${val}</strong></div>`;
    $('[data-ew-review]').innerHTML = [
      row('pat', 'Patrimônio', `${S.assets.length} ${S.assets.length === 1 ? 'bem novo' : 'bens novos'}: ${S.assets.map((a) => esc(`${a.name} (${a.code})`)).join(', ')}`, money(total())),
      row('fin', 'Financeiro', fin),
      plans ? row('man', 'Manutenção', `${plans} ${plans === 1 ? 'plano preventivo' : 'planos preventivos'} com aviso pelo uso ou pela data`) : '',
      (() => { const st = S.items.filter((i) => !i.pick); return st.length ? row('est', 'Estoque de insumos', `${st.length} ${st.length === 1 ? 'item vai' : 'itens vão'} para a Nova compra para você conferir: ${st.map((i) => esc(i.name)).join(', ')}`) : ''; })(),
      row('doc', 'Documentos', S.upload || fileName ? `Nota ${esc(S.note.invoice || '')} anexada ${S.assets.length > 1 ? 'a cada bem' : 'ao bem'}` : 'Sem nota anexada'),
      row('cus', 'Custo da safra', `Depreciação de ${money(dep)} por mês a partir de agora`),
    ].join('');
  }
  function renderSummary() {
    const side = $('[data-ew-summary]');
    if (!side) return;
    side.innerHTML = `<h3 class="io-h3">Resumo</h3>
      <div class="cw-sum"><span>Nota</span><strong>${S.note.invoice ? esc(`NF ${S.note.invoice}`) : 'Sem nota'}</strong></div>
      <div class="cw-sum"><span>Fornecedor</span><strong>${esc(S.note.supplier || '—')}</strong></div>
      <div class="cw-sum"><span>Bens</span><strong>${S.assets.length}</strong></div>
      <div class="cw-sum"><span>Pagamento</span><strong>${payLabel()}</strong></div>
      ${fileName ? `<div class="cw-sum cw-sum-file"><span>Anexo</span><strong title="${esc(fileName)}">${esc(fileName)}</strong></div>` : ''}
      <div class="cw-sum is-total"><span>Total</span><strong>${money(total())}</strong></div>
      <p class="io-note io-tone-blue" style="margin-top:12px">Rascunho salvo neste navegador. Nada vai para o Financeiro antes de “Confirmar cadastro”.</p>`;
  }
  const showError = (msg) => { const el = $('[data-ew-error]'); el.textContent = msg; el.classList.toggle('io-hidden', !msg); };
  function validate(step) {
    if (step >= 2 && !S.assets.length) return [1, 'Marque pelo menos um item da nota como bem, ou use “Cadastrar sem nota”.'];
    if (step >= 3) {
      const i = S.assets.findIndex((a) => !a.name.trim() || !num(a.value));
      if (i >= 0) { S.cur = i; return [2, `Preencha nome e valor de ${S.assets[i].name || `Bem ${i + 1}`}.`]; }
      const bad = S.assets.findIndex((a) => num(a.residual) > num(a.value));
      if (bad >= 0) { S.cur = bad; return [2, 'O valor residual não pode passar do valor do bem.']; }
    }
    if (step >= 4) {
      const p = P();
      if ((p.mode === 'parc' || p.mode === 'fin') && !p.account_id) return [3, 'Escolha a conta que paga as parcelas.'];
      if (p.mode === 'cartao' && !p.card_id) return [3, 'Escolha o cartão de crédito.'];
      if ((p.mode !== 'vista') && !(Number(p.count) >= 1)) return [3, 'Informe o número de parcelas.'];
      if (p.mode === 'fin' && num(p.down) >= total()) return [3, 'A entrada precisa ser menor que o valor dos bens.'];
    }
    return null;
  }
  function go(n) {
    if (n > S.step) {
      const err = validate(n);
      if (err) { S.step = err[0]; render(); showError(err[1]); return; }
    }
    S.step = Math.max(1, Math.min(4, n));
    showError('');
    save();
    render();
    page.scrollIntoView({ behavior: 'smooth', block: 'start' });
  }
  function render() {
    $$('[data-ew-step]').forEach((el) => el.classList.toggle('io-hidden', Number(el.dataset.ewStep) !== S.step));
    $$('[data-ew-goto]').forEach((b) => {
      const n = Number(b.dataset.ewGoto);
      b.classList.toggle('is-on', n === S.step);
      b.classList.toggle('is-done', n < S.step);
      if (n === S.step) b.setAttribute('aria-current', 'step'); else b.removeAttribute('aria-current');
      b.querySelector('span').textContent = n < S.step ? '✓' : String(n);
    });
    $('[data-ew-prev]').textContent = S.step === 1 ? 'Cancelar' : 'Voltar';
    $('[data-ew-next]').classList.toggle('io-hidden', S.step === 4);
    $('[data-ew-next]').textContent = ['Continuar para os bens', 'Continuar para pagamento', 'Continuar para conferir'][S.step - 1] || 'Continuar';
    $('[data-ew-submit]').classList.toggle('io-hidden', S.step !== 4);
    if (EDIT) {
      $('[data-ew-prev]').textContent = 'Cancelar';
      $('[data-ew-next]').classList.add('io-hidden');
      $('[data-ew-submit]').classList.remove('io-hidden');
      $('[data-ew-submit]').textContent = 'Salvar alterações';
    }
    if (EDIT) {
      // Edição numa página só: dados do bem e, logo abaixo, compra e pagamento.
      $$('[data-ew-step]').forEach((el) => el.classList.toggle('io-hidden', !['2', '3'].includes(el.dataset.ewStep)));
      renderAssets(); renderPayment();
      return;
    }
    if (S.step === 1) renderItems();
    if (S.step === 2) renderAssets();
    if (S.step === 3) renderPayment();
    if (S.step === 4) renderReview();
    renderSummary();
  }
  $$('[data-ew-goto]').forEach((b) => b.addEventListener('click', () => go(Number(b.dataset.ewGoto))));
  $('[data-ew-next]').addEventListener('click', () => go(S.step + 1));
  $('[data-ew-prev]').addEventListener('click', () => { if (S.step === 1 || EDIT) window.location.href = (EDIT && D.back_url) || '/insumos/patrimonio'; else go(S.step - 1); });
  $('[data-ew-discard]')?.addEventListener('click', () => {
    try { localStorage.removeItem(DRAFT_KEY); } catch (e) { /* ignora */ }
    S = blank(); fileName = ''; if (uploadInput) uploadInput.value = ''; importer?.setMode('idle');
    $('[data-ew-restored]').classList.add('io-hidden');
    render();
  });
  form.addEventListener('submit', (e) => {
    if (EDIT) {
      const a = S.assets[0];
      if (!a.name.trim()) { e.preventDefault(); showError('Dê um nome ao bem.'); return; }
      form.action = `/insumos/patrimonio/${EDIT.id}/atualizar`;
      const p = P();
      if (!(EP && EP.lock) && (p.mode === 'parc' || p.mode === 'fin') && !p.account_id) { e.preventDefault(); showError('Escolha a conta que paga as parcelas.'); return; }
      $('[data-ew-payload]').value = JSON.stringify({
        assets: [{ ...a, value: num(a.value), residual: num(a.residual), meter: num(a.meter) }],
        note: S.note, payment: { ...p, rate: num(p.rate), down: num(p.down) }, payment_changed: paymentChanged,
      });
      $('[data-ew-submit]').disabled = true;
      return;
    }
    const err = validate(4);
    if (err) { e.preventDefault(); S.step = err[0]; render(); showError(err[1]); return; }
    const p = P();
    $('[data-ew-payload]').value = JSON.stringify({
      note: S.note,
      assets: S.assets.map((a) => ({ ...a, value: num(a.value), residual: num(a.residual), meter: num(a.meter) })),
      payment: { ...p, rate: num(p.rate), down: num(p.down), date: S.note.date },
    });
    // Itens que não são bens: rascunho da Nova compra, liberado só depois que o cadastro der certo.
    const stock = S.items.filter((i) => !i.pick && i.raw);
    try {
      if (stock.length) {
        localStorage.setItem(PENDING_STOCK_KEY, JSON.stringify({
          note: { supplier: S.note.supplier, invoice: S.note.invoice, date: S.note.date, notes: '' },
          items: stock.map((i) => {
            const r = i.raw;
            const packs = Number(r.packs) || i.qty || 1;
            const price = (i.value + (i.extra || 0)) / packs;
            return {
              name: i.name, item_type: r.item_type || '', category: r.category || '', type_key: r.type_key || '', unit: r.unit || '',
              packs: String(Math.round(packs)), size: toDec(r.size || 1), price: toDec(price), batch: r.batch || '',
              manufacture_date: r.manufacture_date || '', expiration_date: r.expiration_date || '', minimum: '', open_extra: false,
            };
          }),
        }));
      } else localStorage.removeItem(PENDING_STOCK_KEY);
    } catch (er) { /* sem armazenamento: segue sem o rascunho do estoque */ }
    $('[data-ew-submit]').disabled = true;
  });

  // rascunho com anexo guardado continua valendo depois de recarregar
  if (D.upload_expired) S.upload = null;
  if (S.upload && S.upload.token && uploadInput) { uploadInput.value = S.upload.token; fileName = S.upload.name || 'nota'; }
  if (S.noteSrc) paintDone();
  render();
})();
