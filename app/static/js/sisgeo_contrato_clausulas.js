/* SiSGeo · Editor das cláusulas do contrato de cessão (prefixo ccl-).
   Coluna de cláusulas modelo que se arrastam para o documento; a numeração das cláusulas e dos parágrafos sai da ordem.
   Computador: arrastar e soltar (mouse), + para pôr no fim, setas, editar e tirar. Celular: setas, alça para arrastar com o dedo,
   gaveta "Adicionar cláusula" e "Pôr aqui". Os textos guardam marcas [[chave]] de dados do cadastro, mostradas em verde. */
(() => {
  const root = document.querySelector('[data-ccl]');
  const holder = document.querySelector('[data-ccl-data]');
  if (!root || !holder) return;
  let P = JSON.parse(holder.textContent);
  const csrf = root.dataset.csrf;
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const I = {
    back: 'M19 12H5M12 19l-7-7 7-7', undo: 'M9 14L4 9l5-5M4 9h10.5a5.5 5.5 0 0 1 0 11H11', redo: 'M15 14l5-5-5-5M20 9H9.5a5.5 5.5 0 0 0 0 11H13',
    eye: 'M2 12s4-7 10-7 10 7 10 7-4 7-10 7S2 12 2 12zM12 15a3 3 0 1 0 0-6 3 3 0 0 0 0 6z', ok: 'M5 12l5 5 9-11', plus: 'M12 5v14M5 12h14',
    up: 'M12 19V5M5 12l7-7 7 7', down: 'M12 5v14M19 12l-7 7-7-7', pen: 'M4 20h4L19 9l-4-4L4 16zM14 6l4 4', trash: 'M4 7h16M9 7V4h6v3M6 7l1 13h10l1-13',
    dots: 'M5 12h.01M12 12h.01M19 12h.01', x: 'm6 6 12 12M18 6 6 18', lock: 'M5 11h14v10H5zM8 11V7a4 4 0 0 1 8 0v4', info: 'M12 11v5M12 8h.01M21 12a9 9 0 1 1-18 0 9 9 0 0 1 18 0z',
    search: 'M11 18a7 7 0 1 0 0-14 7 7 0 0 0 0 14zM20 20l-3.5-3.5', move: 'M5 9l-3 3 3 3M9 5l3-3 3 3M15 19l-3 3-3-3M19 9l3 3-3 3M2 12h20M12 2v20',
    reset: 'M3 12a9 9 0 1 0 3-6.7L3 8M3 3v5h5', doc: 'M7 3h7l4 4v14H7zM14 3v4h4M10 12h5M10 16h5',
  };
  const ic = (k, s = 18, w = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${I[k]}"/></svg>`;
  const grip = '<svg width="16" height="16" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true"><circle cx="9" cy="6" r="1.6"/><circle cx="15" cy="6" r="1.6"/><circle cx="9" cy="12" r="1.6"/><circle cx="15" cy="12" r="1.6"/><circle cx="9" cy="18" r="1.6"/><circle cx="15" cy="18" r="1.6"/></svg>';
  const ORD = ['primeira', 'segunda', 'terceira', 'quarta', 'quinta', 'sexta', 'sétima', 'oitava', 'nona'];
  const PAR = ['primeiro', 'segundo', 'terceiro', 'quarto', 'quinto', 'sexto', 'sétimo', 'oitavo', 'nono', 'décimo'];
  const ord = (i) => {
    if (i < 9) return ORD[i];
    const [t, u] = [Math.floor((i + 1) / 10), (i + 1) % 10];
    return ({ 1: 'décima', 2: 'vigésima' }[t] || 'trigésima') + (u ? ` ${ORD[u - 1]}` : '');
  };
  const parLabel = (j, n) => (j === 0 ? '' : n === 2 ? 'Parágrafo único.' : `Parágrafo ${PAR[j - 1] || `${j}º`}.`);
  const reduz = () => matchMedia('(prefers-reduced-motion: reduce)').matches;
  const celular = () => matchMedia('(max-width: 639px)').matches;
  const clone = (x) => JSON.parse(JSON.stringify(x));
  const sig = (items) => JSON.stringify(items.map((c) => ({ key: c.key, title: c.title, paras: c.paras })));
  const plain = (t) => String(t || '').replace(/\[\[([a-z_]+)\]\]/g, (m, k) => P.values[k] || '');
  const ro = () => P.cession.status === 'assinado';
  const tpl = () => P.mode === 'template';

  const S = { items: clone(P.clauses), saved: sig(P.clauses), past: [], future: [], drag: null, over: null, moving: null, sheet: null, menuKey: null,
    flash: null, toast: null, q: '', top: false, busy: false };
  let toastTimer = 0;

  // ------------------------------------------------------------------ texto com dados do cadastro
  const rich = (t) => esc(t).replace(/\[\[([a-z_]+)\]\]/g, (m, k) => {
    const v = P.values[k];
    const tok = P.tokens.find((x) => x.key === k);
    return v ? `<span class="ccl-tok">${esc(v)}</span>` : `<span class="ccl-tok is-empty">${esc(tok ? tok.label : k)}</span>`;
  });
  const chip = (k) => {
    const tok = P.tokens.find((x) => x.key === k);
    return `<span class="ccl-tok${P.values[k] ? '' : ' is-empty'}" contenteditable="false" data-tok="${esc(k)}">${esc(P.values[k] || (tok ? tok.label : k))}</span>`;
  };
  const editable = (t) => esc(t).replace(/\[\[([a-z_]+)\]\]/g, (m, k) => chip(k));

  // ------------------------------------------------------------------ mudanças (com desfazer)
  const commit = (items, text, flash) => {
    S.past.push(S.items);
    if (S.past.length > 60) S.past.shift();
    S.future = [];
    S.items = items;
    S.flash = flash || null;
    S.moving = null;
    say(text, true);
  };
  const say = (text, undo, err) => {
    S.toast = text ? { text, undo, err } : null;
    clearTimeout(toastTimer);
    if (text) toastTimer = setTimeout(() => { S.toast = null; drawToast(); }, err ? 9000 : 7000);
    render();
  };
  const undo = () => {
    if (!S.past.length) return;
    S.future.push(S.items);
    S.items = S.past.pop();
    S.flash = null;
    say('Desfeito.', false);
  };
  const redo = () => {
    if (!S.future.length) return;
    S.past.push(S.items);
    S.items = S.future.pop();
    say('Refeito.', false);
  };
  const fresh = (pay) => {
    const [src, id] = pay.split(':');
    if (src === 'doc') return S.items.find((c) => c.key === id);
    if (src === 'model') return { ...clone(P.model.find((m) => m.key === id)), edited: false, mine: false };
    const m = P.mine.find((x) => String(x.id) === id);
    return { key: `c-${Math.random().toString(16).slice(2, 10)}`, title: m.title, paras: clone(m.paras), edited: false, mine: true, from: m.id };
  };
  const place = (pay, at) => {
    if (!pay.startsWith('doc:') && used(pay)) { S.drag = null; S.moving = null; say('Essa cláusula já está no contrato.', false, true); return; }
    const items = S.items.slice();
    const item = fresh(pay);
    if (!item) return;
    const j = items.indexOf(item);
    if (j > -1) {
      if (j === at || j + 1 === at) { S.drag = null; S.moving = null; render(); return; }
      items.splice(j, 1);
      if (j < at) at -= 1;
    }
    items.splice(at, 0, item);
    const next = items[at + 1];
    commit(items, `${item.title} ${j > -1 ? 'foi para' : 'entrou como'} a Cláusula ${ord(at)}.${next && (j === -1 || j > at) ? ` ${next.title} passou a ser a ${ord(at + 1)}.` : ''}`, item.key);
  };
  const move = (i, d) => {
    const items = S.items.slice();
    const [x] = items.splice(i, 1);
    items.splice(i + d, 0, x);
    commit(items, `${x.title} agora é a Cláusula ${ord(i + d)}. ${items[i].title} passou a ser a ${ord(i)}.`, x.key);
  };
  const remove = (key) => {
    const i = S.items.findIndex((c) => c.key === key);
    if (i < 0) return;
    if (S.items.length === 1) { say('O contrato precisa de pelo menos uma cláusula.', false, true); return; }
    const items = S.items.slice();
    const [x] = items.splice(i, 1);
    commit(items, `${x.title} saiu do contrato.${i < items.length ? ' As cláusulas seguintes foram renumeradas.' : ''}`, null);
  };
  const used = (pay) => {
    const [src, id] = pay.split(':');
    if (src === 'model') return S.items.some((c) => c.key === id);
    const m = P.mine.find((x) => String(x.id) === id);
    return S.items.some((c) => c.from === m.id || (c.mine && c.title === m.title));
  };

  // ------------------------------------------------------------------ desenho
  const pill = () => (P.cession.status === 'assinado' ? '<span class="ccl-pill is-ok">Assinado</span>' : P.cession.status === 'emitido' ? '<span class="ccl-pill is-info">Falta assinar</span>' : '<span class="ccl-pill">Rascunho</span>');
  const palItem = (pay, title, sub, tag) => {
    const on = used(pay);
    return `<div class="ccl-it${on ? ' is-used' : ''}"${on ? '' : ` draggable="true" data-pay="${esc(pay)}"`} data-q="${esc(`${title} ${sub}`.toLowerCase())}"${S.q && !`${title} ${sub}`.toLowerCase().includes(S.q) ? ' hidden' : ''}>
      <span class="ccl-grip">${grip}</span><span class="ccl-it-t"><b>${esc(title)}</b><small>${tag ? `<span style="color:#1F5FA8;font-weight:600">${esc(tag)} · </span>` : ''}${esc(sub)}</small></span>
      ${on ? `<span class="ccl-used">${ic('ok', 14, 2.6)}No contrato</span>` : `<button type="button" class="ccl-ib is-flat" data-add="${esc(pay)}" aria-label="Pôr ${esc(title)} no fim do contrato" style="color:#446A36">${ic('plus', 20, 2.2)}</button>`}</div>`;
  };
  const palette = () => `<aside class="ccl-pal" aria-label="Cláusulas modelo">
      <div><h2>Cláusulas modelo</h2><p class="ccl-pal-p">Arraste para dentro do documento, onde quiser. Ou use o + para pôr no fim.</p></div>
      <label class="ccl-search">${ic('search', 18, 2)}<input type="search" data-q value="${esc(S.q)}" placeholder="Procurar cláusula" aria-label="Procurar cláusula"></label>
      <div class="ccl-cap">${esc(P.base_label || `Modelo do SiSGeo · ${P.cession.kind_label}`)}</div>
      ${P.model.map((m) => palItem(`model:${m.key}`, m.title, plain(m.paras[0]))).join('')}
      <div class="ccl-cap">Minhas cláusulas <span>da sua empresa</span></div>
      ${P.mine.length ? P.mine.map((m) => palItem(`mine:${m.id}`, m.title, plain(m.paras[0]))).join('') : '<p class="ccl-vz">Nenhuma ainda. Ao escrever uma cláusula, marque “Guardar em Minhas cláusulas” para usar em outros contratos.</p>'}
      <button type="button" class="ccl-btn is-dash" data-new>${ic('plus', 18, 2.2)}Escrever cláusula nova</button>
    </aside>`;
  const kv = (k, v, wide) => `<div class="ccl-kv${wide ? ' is-wide' : ''}"><small>${esc(k)}</small>${esc(v || '-')}</div>`;
  const person = (p) => `<div class="ccl-box"><div class="ccl-kv is-wide"><small>Nome completo</small><b>${esc(p.name)}</b></div>${kv('Estado civil', p.civil)}${kv('CPF ou CNPJ', p.doc)}${kv('Endereço', p.address, true)}</div>`;
  const fixed = () => {
    const d = P.doc;
    const parcels = d.property.parcels.length ? d.property.parcels.map((x, i) => kv(`Matrícula ${i + 1}`, [x.registration, x.office].filter(Boolean).join(' · '), true)).join('') : '';
    return `<div class="ccl-fixed"><div class="ccl-lock">${ic('lock', 15, 2)}Itens 1 a 4 · vêm do cadastro do cliente e do imóvel. Para mudar, mude o cadastro.</div>
      <div class="ccl-h"><span>1</span><b>${esc(d.h1)}</b></div><div class="ccl-boxes">${d.grantors.map(person).join('')}</div>
      <div class="ccl-h"><span>2</span><b>${esc(d.h2)}</b></div>${person(d.lessee)}
      <div class="ccl-h"><span>3</span><b>Imóvel</b></div><div class="ccl-box">${kv('Nome do imóvel', d.property.name)}${kv('Endereço', d.property.location ? `Zona rural · ${d.property.location}` : 'Zona rural')}${parcels}</div>
      <div class="ccl-h"><span>4</span><b>${esc(d.h4)}</b></div><div class="ccl-box">${d.relation.map((c) => kv(c.k, c.v, c.span > 1)).join('')}</div></div>`;
  };
  const clause = (c, i) => {
    const n = c.paras.length;
    const flags = c.mine ? '<span class="ccl-tag">Escrita por vocês</span>' : c.edited ? '<span class="ccl-tag is-info">Alterada</span>' : '';
    return `<section class="ccl-cl${S.flash === c.key ? ' is-flash' : ''}${S.moving === `doc:${c.key}` ? ' is-drag' : ''}" data-key="${esc(c.key)}"${ro() ? '' : ' draggable="true"'} aria-label="Cláusula ${ord(i)}">
      <div class="ccl-cl-h"><span class="ccl-grip" data-grip title="Arraste para mudar de lugar">${grip}</span>
        <h3>Cláusula ${ord(i)} · ${esc(c.title)}</h3>${flags}
        <div class="ccl-cl-a">
          <button type="button" class="ccl-ib is-flat" data-up="${i}" aria-label="Subir ${esc(c.title)}"${i === 0 ? ' disabled' : ''}>${ic('up', 18, 2)}</button>
          <button type="button" class="ccl-ib is-flat" data-down="${i}" aria-label="Descer ${esc(c.title)}"${i === S.items.length - 1 ? ' disabled' : ''}>${ic('down', 18, 2)}</button>
          <button type="button" class="ccl-ib is-flat ccl-desk" data-edit="${esc(c.key)}" aria-label="Editar ${esc(c.title)}">${ic('pen')}</button>
          <button type="button" class="ccl-ib is-flat is-danger ccl-desk" data-del="${esc(c.key)}" aria-label="Tirar ${esc(c.title)} do contrato">${ic('trash')}</button>
          <button type="button" class="ccl-ib is-flat ccl-more" data-menu="${esc(c.key)}" aria-label="Mais ações de ${esc(c.title)}">${ic('dots', 20, 3)}</button>
        </div></div>
      <div class="ccl-cl-b">${c.paras.map((t, j) => `<p class="ccl-p">${j ? `<b>${parLabel(j, n)}</b> ` : ''}${rich(t)}</p>`).join('')}</div></section>`;
  };
  const slot = (i) => `<div class="ccl-slot" data-slot="${i}">${ic('plus', 18, 2.2)}<span></span></div>`;
  const put = (i) => {
    const j = S.items.findIndex((c) => `doc:${c.key}` === S.moving);
    if (j > -1 && (i === j || i === j + 1)) return '';
    return `<button type="button" class="ccl-put" data-put="${i}">${ic('plus', 17, 2.2)}Pôr aqui · vira a ${ord(j > -1 && j < i ? i - 1 : i)}</button>`;
  };
  const list = () => {
    const gap = (i) => (S.moving ? put(i) : slot(i));
    if (!S.items.length) return `${gap(0)}<div class="ccl-empty">Arraste uma cláusula da coluna para cá.</div>`;
    return S.items.map((c, i) => gap(i) + clause(c, i)).join('') + gap(S.items.length);
  };
  const doc = () => {
    const d = P.doc;
    return `<article class="ccl-doc" data-doc aria-label="Documento do contrato">
      <div class="ccl-doc-t">${esc(P.cession.doc_title || P.cession.title)}</div><div class="ccl-doc-rule"></div>
      ${fixed()}<p class="ccl-p ccl-intro">${esc(d.intro)}</p>
      <div data-list>${list()}</div>
      <div class="ccl-end"><div class="ccl-lock" style="margin:0">${ic('lock', 15, 2)}Sempre no fim do contrato</div>
        <div><b style="font-size:15px">Foro</b><p class="ccl-p" style="margin-top:4px">${esc(d.foro)}</p></div>
        <p class="ccl-p">${esc(d.close)}<br><b>${esc(d.where)}</b></p>
        <div class="ccl-sign">${d.signers.map((s) => `<div><b>${esc(s.name)}</b>${esc(s.role)}</div>`).join('')}</div>
        <div class="ccl-sign" style="padding-top:8px"><div>Nome:<br>Testemunha · CPF:</div><div>Nome:<br>Testemunha · CPF:</div></div></div>
    </article>`;
  };
  const render = () => {
    const dirty = sig(S.items) !== S.saved;
    const c = P.cession;
    const movingItem = S.moving ? fresh(S.moving) : null;
    root.classList.toggle('ccl-ro', ro());
    root.innerHTML = `<header class="ccl-top">
        <a class="ccl-back" href="${esc(c.back)}" data-back aria-label="${tpl() ? 'Voltar para Configurações' : 'Voltar para Contratos'}">${ic('back', 20, 2)}</a>
        <div class="ccl-name"><small>${esc(c.subtitle || `Contratos de ${c.lessee} · ${c.property}`)}</small><div class="ccl-name-r"><h1>${esc(c.title)}</h1>${pill()}</div></div>
        ${dirty ? '<span class="ccl-dirty"><i></i>Alterações não salvas</span>' : ''}
        <div class="ccl-acts">
          ${ro() ? '' : `<button type="button" class="ccl-ib" data-undo aria-label="Desfazer" title="Desfazer (Ctrl+Z)"${S.past.length ? '' : ' disabled'}>${ic('undo', 19, 2)}</button>`}
          <div class="ccl-menu"><button type="button" class="ccl-ib" data-top aria-haspopup="menu" aria-expanded="${S.top}" aria-label="Mais ações">${ic('dots', 20, 3)}</button>
            ${S.top ? `<div class="ccl-menu-p" role="menu"><button type="button" role="menuitem" data-preview>${ic('eye')}Ver como fica no PDF</button>${ro() ? '' : `<button type="button" role="menuitem" data-reset>${ic('reset')}Voltar às cláusulas do modelo</button>`}</div>` : ''}</div>
          <button type="button" class="ccl-btn ccl-hide-m" data-preview>${ic('eye')}Ver como fica no PDF</button>
          ${ro() ? '' : tpl() ? `<button type="button" class="ccl-btn" data-save${S.busy ? ' disabled' : ''}>${S.busy ? 'Salvando…' : 'Salvar rascunho'}</button><button type="button" class="ccl-btn is-primary" data-approve${S.busy ? ' disabled' : ''}>${ic('ok', 18, 2.2)}<span class="ccl-hide-m">Aprovar como padrão</span><span class="ccl-show-m">Aprovar</span></button>`
            : `<button type="button" class="ccl-btn is-primary" data-save${S.busy ? ' disabled' : ''}>${ic('ok', 18, 2.2)}${S.busy ? 'Salvando…' : 'Salvar'}</button>`}
        </div></header>
      <div class="ccl-body">${ro() ? '' : palette()}
        <main class="ccl-main">
          ${ro() ? `<div class="ccl-tip is-warn">${ic('lock', 18, 2)}<span>Este contrato já está assinado, então as cláusulas não mudam mais. Para um contrato novo, use Renovar o contrato na aba Contratos.</span></div>`
            : tpl() ? `<div class="ccl-tip">${ic('info', 18, 2)}<span>Este é o <b>contrato padrão</b>: a base de todo contrato de ${esc(c.kind_label.toLowerCase())} novo. <span class="ccl-tok">Trechos em verde</span> são dados de exemplo; em cada contrato viram os dados do cadastro. O rascunho só vale depois de aprovado.</span></div>`
            : `<div class="ccl-tip">${ic('info', 18, 2)}<span>A numeração das cláusulas e dos parágrafos se ajusta sozinha. <span class="ccl-tok">Trechos em verde</span> vêm do cadastro e mudam com ele.</span></div>`}
          ${c.status === 'emitido' ? `<div class="ccl-tip is-warn">${ic('info', 18, 2)}<span>Este contrato já foi emitido. Se você salvar mudanças, ele volta para Rascunho e precisa ser conferido e emitido de novo.</span></div>` : ''}
          ${movingItem ? `<div class="ccl-moving" role="status"><span>Onde <b>${esc(movingItem.title)}</b> deve ficar? Toque em “Pôr aqui”.</span><button type="button" data-cancel>Cancelar</button></div>` : ''}
          ${doc()}
        </main></div>
      ${ro() ? '' : `<div class="ccl-bar"><button type="button" class="ccl-btn is-primary" data-pick>${ic('plus', 19, 2.2)}Adicionar cláusula</button></div>`}
      <div data-layer>${sheet()}</div><div data-toast-box></div>`;
    drawToast();
    if (S.flash && !reduz()) setTimeout(() => { S.flash = null; }, 1400);
  };
  const drawToast = () => {
    const box = root.querySelector('[data-toast-box]');
    if (!box) return;
    const t = S.toast;
    box.innerHTML = t ? `<div class="ccl-toast${t.err ? ' is-err' : ''}" role="${t.err ? 'alert' : 'status'}"><span>${esc(t.text)}</span>${t.undo ? '<button type="button" data-undo>Desfazer</button>' : ''}</div>` : '';
  };
  const sheet = () => {
    if (S.sheet === 'pick') {
      const row = (pay, title, sub) => {
        const on = used(pay);
        return `<button type="button" class="ccl-it${on ? ' is-used' : ''}" data-choose="${esc(pay)}"${on ? ' disabled' : ''}><span class="ccl-it-t"><b>${esc(title)}</b><small>${esc(sub)}</small></span>${on ? '<span class="ccl-used">No contrato</span>' : ''}</button>`;
      };
      return `<div class="ccl-shade" data-close></div><div class="ccl-sheet" role="dialog" aria-modal="true" aria-label="Cláusulas modelo"><span class="ccl-sheet-g" aria-hidden="true"></span>
        <div class="ccl-sheet-h"><h2>Cláusulas modelo</h2><button type="button" class="ccl-ib is-flat" data-close aria-label="Fechar" style="width:44px;height:44px">${ic('x', 18, 2)}</button></div>
        <p class="ccl-vz">Escolha uma. Depois toque onde ela entra.</p>
        ${P.model.map((m) => row(`model:${m.key}`, m.title, plain(m.paras[0]))).join('')}
        ${P.mine.length ? `<div class="ccl-cap">Minhas cláusulas</div>${P.mine.map((m) => row(`mine:${m.id}`, m.title, plain(m.paras[0]))).join('')}` : ''}
        <button type="button" class="ccl-btn is-dash" data-new>${ic('plus', 18, 2.2)}Escrever cláusula nova</button></div>`;
    }
    if (S.sheet === 'menu') {
      const c = S.items.find((x) => x.key === S.menuKey);
      if (!c) return '';
      return `<div class="ccl-shade" data-close></div><div class="ccl-sheet" role="dialog" aria-modal="true" aria-label="${esc(c.title)}"><span class="ccl-sheet-g" aria-hidden="true"></span>
        <div class="ccl-sheet-h"><h2>${esc(c.title)}</h2><button type="button" class="ccl-ib is-flat" data-close aria-label="Fechar" style="width:44px;height:44px">${ic('x', 18, 2)}</button></div>
        <button type="button" class="ccl-sheet-a" data-edit="${esc(c.key)}">${ic('pen', 19)}Editar o texto</button>
        <button type="button" class="ccl-sheet-a" data-movekey="${esc(c.key)}">${ic('move', 19)}Mudar de lugar</button>
        <button type="button" class="ccl-sheet-a is-danger" data-del="${esc(c.key)}">${ic('trash', 19)}Tirar do contrato</button></div>`;
    }
    return '';
  };

  // ------------------------------------------------------------------ arrastar e soltar (mouse e dedo)
  const listBox = () => root.querySelector('[data-list]');
  const startDrag = (pay, source) => {
    S.drag = pay;
    S.over = null;
    const box = listBox();
    const j = S.items.findIndex((c) => `doc:${c.key}` === pay);
    box.classList.add('is-dragging');
    box.querySelectorAll('[data-slot]').forEach((el) => {
      const i = Number(el.dataset.slot);
      el.querySelector('span').textContent = j > -1 && (i === j || i === j + 1) ? 'Fica onde está' : `Solte aqui · entra como Cláusula ${ord(j > -1 && j < i ? i - 1 : i)}`;
    });
    if (source) source.classList.add('is-drag');
  };
  const overAt = (target, y) => {
    const box = listBox();
    if (!box || !target || !box.contains(target)) return target && target.closest && target.closest('.ccl-end') ? S.items.length : null;
    const s = target.closest('[data-slot]');
    if (s) return Number(s.dataset.slot);
    const card = target.closest('.ccl-cl');
    if (card) {
      const i = S.items.findIndex((c) => c.key === card.dataset.key);
      const r = card.getBoundingClientRect();
      return y < r.top + r.height / 2 ? i : i + 1;
    }
    return S.items.length;
  };
  const setOver = (i) => {
    if (S.over === i) return;
    S.over = i;
    listBox().querySelectorAll('[data-slot]').forEach((el) => el.classList.toggle('is-on', Number(el.dataset.slot) === i));
  };
  const endDrag = () => {
    const { drag, over } = S;
    S.drag = null;
    S.over = null;
    if (drag && over != null) place(drag, over);
    else render();
  };
  root.addEventListener('dragstart', (e) => {
    if (ro()) return;
    const it = e.target.closest('[data-pay]');
    const card = e.target.closest('.ccl-cl');
    const pay = it ? it.dataset.pay : card ? `doc:${card.dataset.key}` : null;
    if (!pay) return;
    try { e.dataTransfer.setData('text/plain', pay); e.dataTransfer.effectAllowed = 'move'; } catch (x) { /* navegador antigo */ }
    setTimeout(() => startDrag(pay, it || card), 0);
  });
  root.addEventListener('dragover', (e) => {
    if (!S.drag) return;
    const i = overAt(e.target, e.clientY);
    if (i == null) return;
    e.preventDefault();
    setOver(i);
  });
  root.addEventListener('drop', (e) => { if (S.drag) { e.preventDefault(); endDrag(); } });
  root.addEventListener('dragend', () => { if (S.drag) { S.over = null; endDrag(); } });
  // dedo ou caneta: segurar a alça e arrastar
  root.addEventListener('pointerdown', (e) => {
    const g = e.target.closest('[data-grip]');
    if (!g || e.pointerType === 'mouse' || ro()) return;
    const card = g.closest('.ccl-cl');
    e.preventDefault();
    startDrag(`doc:${card.dataset.key}`, card);
    let raf = 0;
    const onMove = (ev) => {
      ev.preventDefault();
      const el = document.elementFromPoint(ev.clientX, ev.clientY);
      const i = overAt(el, ev.clientY);
      if (i != null) setOver(i);
      cancelAnimationFrame(raf);
      const edge = 70;
      const step = ev.clientY < edge ? -12 : ev.clientY > innerHeight - edge ? 12 : 0;
      if (step) { const loop = () => { scrollBy(0, step); raf = requestAnimationFrame(loop); }; raf = requestAnimationFrame(loop); }
    };
    const onUp = () => {
      cancelAnimationFrame(raf);
      removeEventListener('pointermove', onMove);
      removeEventListener('pointerup', onUp);
      removeEventListener('pointercancel', onUp);
      endDrag();
    };
    addEventListener('pointermove', onMove, { passive: false });
    addEventListener('pointerup', onUp);
    addEventListener('pointercancel', onUp);
  });

  // ------------------------------------------------------------------ janela de editar / escrever cláusula
  let lastRange = null;
  document.addEventListener('selectionchange', () => {
    const sel = getSelection();
    const n = sel.rangeCount ? sel.anchorNode : null;
    const el = n && (n.nodeType === 1 ? n : n.parentElement);
    if (el && el.closest('.ccl-ed')) lastRange = sel.getRangeAt(0).cloneRange();
  });
  const serialize = (el) => {
    let out = '';
    el.childNodes.forEach((n) => {
      if (n.nodeType === 3) out += n.textContent;
      else if (n.dataset && n.dataset.tok) out += `[[${n.dataset.tok}]]`;
      else if (n.nodeName === 'BR') out += ' ';
      else out += `${serialize(n)} `;
    });
    return out;
  };
  const cleanText = (t) => t.replace(/ /g, ' ').replace(/\s+/g, ' ').trim();
  let dlgBack = null;
  const openDialog = (key) => {
    const i = S.items.findIndex((c) => c.key === key);
    const c = i > -1 ? S.items[i] : null;
    const model = c && P.model.find((m) => m.key === c.key);
    dlgBack = document.activeElement;
    S.sheet = null;
    render();
    const layer = root.querySelector('[data-layer]');
    const paras = c ? c.paras : [''];
    layer.innerHTML = `<div class="ccl-shade"></div><div class="ccl-dlg" role="dialog" aria-modal="true" aria-labelledby="ccl-dlg-t" data-dlg>
      <header class="ccl-dlg-h"><div><small>${c ? `Cláusula ${ord(i)}` : 'Entra no fim do contrato'}</small><h2 id="ccl-dlg-t">${c ? 'Editar cláusula' : 'Escrever cláusula nova'}</h2></div>
        <button type="button" class="ccl-ib" data-dlg-close aria-label="Fechar">${ic('x', 18, 2)}</button></header>
      <div class="ccl-dlg-b">
        <label class="ccl-field"><span>Nome da cláusula</span><input data-title maxlength="120" value="${esc(c ? c.title : '')}" placeholder="Ex.: Cercas e porteiras"></label>
        <div class="ccl-field"><span style="display:flex;justify-content:space-between;gap:8px;flex-wrap:wrap">Pôr um dado do cadastro no texto<small style="font-weight:400;color:#5B6660">entra onde está o cursor</small></span>
          <div class="ccl-chips">${P.tokens.map((t) => `<button type="button" class="ccl-chip" data-chip="${esc(t.key)}">${esc(t.label)}</button>`).join('')}</div></div>
        <div data-paras style="display:flex;flex-direction:column;gap:10px"></div>
        <button type="button" class="ccl-btn is-dash" data-addp style="width:auto;align-self:flex-start">${ic('plus', 18, 2.2)}Adicionar parágrafo</button>
        <p style="font-size:12px">Com um só parágrafo além do texto principal, ele vira “Parágrafo único”. Os nomes se ajustam sozinhos. Enter cria um parágrafo novo.</p>
        ${model && c.edited ? `<button type="button" class="ccl-btn" data-model style="align-self:flex-start">${ic('reset')}Voltar ao texto do modelo</button>` : ''}
        <label class="ccl-keep"><span class="dt-chk"><input type="checkbox" class="dt-check" data-keep${c ? '' : ' checked'}></span><span><b>Guardar em Minhas cláusulas</b><small>Fica na coluna da esquerda para usar em outros contratos.</small></span></label>
        <p class="ccl-note">${ic('info', 16, 2)}<span>${model ? (tpl() ? 'A mudança entra na nova versão do contrato padrão quando ela for aprovada.' : 'A mudança vale só para este contrato. A cláusula modelo continua igual.') : 'Depois de pronta, arraste para o lugar certo.'}</span></p>
        <p class="ccl-note" data-dlg-err role="alert" hidden style="color:#B42318"></p>
      </div>
      <footer class="ccl-dlg-f"><button type="button" class="ccl-btn" data-dlg-close>Cancelar</button><button type="button" class="ccl-btn is-primary" data-dlg-ok>${ic('ok', 18, 2.2)}Pronto</button></footer></div>`;
    const box = layer.querySelector('[data-paras]');
    const relabel = () => {
      const rows = [...box.children];
      rows.forEach((r, j) => {
        const lab = r.querySelector('.ccl-pr-l');
        lab.textContent = j === 0 ? 'Texto principal' : parLabel(j, rows.length).replace('.', '');
        lab.classList.toggle('is-main', j === 0);
        r.querySelector('.ccl-ed').setAttribute('aria-label', lab.textContent);
        const del = r.querySelector('[data-delp]');
        del.hidden = rows.length === 1;
        del.setAttribute('aria-label', `Tirar o ${lab.textContent.toLowerCase()}`);
      });
    };
    const addRow = (text, after, focus) => {
      const r = document.createElement('div');
      r.className = 'ccl-pr';
      r.innerHTML = `<div class="ccl-pr-l"></div><div class="ccl-ed" contenteditable="true" role="textbox" aria-multiline="true" data-ph="Escreva aqui">${editable(text || '')}</div><button type="button" class="ccl-ib is-flat is-danger" data-delp style="width:44px;height:44px">${ic('trash')}</button>`;
      if (after) after.after(r); else box.append(r);
      relabel();
      if (focus) r.querySelector('.ccl-ed').focus();
      return r;
    };
    paras.forEach((t) => addRow(t));
    const dlg = layer.querySelector('[data-dlg]');
    (c ? dlg.querySelector('.ccl-ed') : dlg.querySelector('[data-title]')).focus();
    dlg.addEventListener('keydown', (e) => {
      const ed = e.target.closest('.ccl-ed');
      if (ed && e.key === 'Enter') { e.preventDefault(); addRow('', ed.closest('.ccl-pr'), true); }
      if (e.key === 'Tab') {
        const f = [...dlg.querySelectorAll('button:not([hidden]),input,[contenteditable="true"]')].filter((x) => x.offsetParent);
        if (e.shiftKey && document.activeElement === f[0]) { e.preventDefault(); f[f.length - 1].focus(); } else if (!e.shiftKey && document.activeElement === f[f.length - 1]) { e.preventDefault(); f[0].focus(); }
      }
    });
    dlg.addEventListener('paste', (e) => {
      if (!e.target.closest('.ccl-ed')) return;
      e.preventDefault();
      document.execCommand('insertText', false, (e.clipboardData || window.clipboardData).getData('text/plain').replace(/\s+/g, ' '));
    });
    dlg.addEventListener('click', (e) => {
      const t = e.target.closest('button');
      if (!t) return;
      if ('dlgClose' in t.dataset) { closeDialog(); return; }
      if ('addp' in t.dataset) { addRow('', box.lastElementChild, true); return; }
      if ('delp' in t.dataset) { const r = t.closest('.ccl-pr'); r.remove(); relabel(); box.querySelector('.ccl-ed').focus(); return; }
      if ('model' in t.dataset) { box.innerHTML = ''; model.paras.forEach((x) => addRow(x)); dlg.querySelector('[data-title]').value = model.title; return; }
      if (t.dataset.chip) {
        const tmp = document.createElement('span');
        tmp.innerHTML = chip(t.dataset.chip);
        const node = tmp.firstChild;
        const space = document.createTextNode(' ');
        let range = lastRange && dlg.contains(lastRange.startContainer) ? lastRange : null;
        if (!range) { const ed = box.querySelector('.ccl-ed'); range = document.createRange(); range.selectNodeContents(ed); range.collapse(false); }
        range.deleteContents();
        range.insertNode(space);
        range.insertNode(node);
        const sel = getSelection(); const after = document.createRange(); after.setStartAfter(space); after.collapse(true); sel.removeAllRanges(); sel.addRange(after);
        node.closest('.ccl-ed').focus();
        sel.removeAllRanges(); sel.addRange(after);
        return;
      }
      if ('dlgOk' in t.dataset) {
        const title = cleanText(dlg.querySelector('[data-title]').value);
        const texts = [...box.querySelectorAll('.ccl-ed')].map((ed) => cleanText(serialize(ed))).filter(Boolean);
        const err = dlg.querySelector('[data-dlg-err]');
        const fail = (m, el) => { err.hidden = false; err.textContent = m; if (el) el.focus(); };
        if (!title) { fail('Dê um nome para a cláusula.', dlg.querySelector('[data-title]')); return; }
        if (!texts.length) { fail('Escreva o texto da cláusula.', box.querySelector('.ccl-ed')); return; }
        const keep = dlg.querySelector('[data-keep]').checked;
        let item;
        if (c) {
          const same = model && title === model.title && JSON.stringify(texts) === JSON.stringify(model.paras);
          item = { ...c, title, paras: texts, edited: !!model && !same };
          const items = S.items.map((x) => (x.key === c.key ? item : x));
          closeDialog(true);
          commit(items, `${title} foi alterada.`, item.key);
        } else {
          item = { key: `c-${Math.random().toString(16).slice(2, 10)}`, title, paras: texts, edited: false, mine: true };
          closeDialog(true);
          commit(S.items.concat([item]), `${title} entrou como a Cláusula ${ord(S.items.length)}. Arraste para o lugar certo.`, item.key);
          setTimeout(() => { const el = root.querySelector(`.ccl-cl[data-key="${item.key}"]`); if (el) el.scrollIntoView({ behavior: reduz() ? 'auto' : 'smooth', block: 'center' }); }, 30);
        }
        if (keep) keepMine(item);
      }
    });
  };
  const closeDialog = (silent) => {
    const layer = root.querySelector('[data-layer]');
    const dlg = layer && layer.querySelector('[data-dlg]');
    if (!dlg) return;
    const done = () => { layer.innerHTML = ''; if (!silent && dlgBack && document.contains(dlgBack)) dlgBack.focus(); };
    if (reduz() || silent) done(); else { dlg.style.transition = 'opacity .15s'; dlg.style.opacity = '0'; setTimeout(done, 150); }
  };
  const post = async (url, data) => {
    const body = new URLSearchParams({ csrf_token: csrf, ...data });
    const r = await fetch(url, { method: 'POST', body, headers: { Accept: 'application/json' }, credentials: 'same-origin' });
    let out = {};
    try { out = await r.json(); } catch (x) { out = { ok: false, message: 'Não consegui falar com o servidor. Confira a internet e tente de novo.' }; }
    return out;
  };
  const keepMine = async (item) => {
    const out = await post('/sisgeo/clausulas/salvar', { title: item.title, paras: JSON.stringify(item.paras), id: item.from || '' });
    if (!out.ok) { say(out.message, false, true); return; }
    P.mine = out.mine;
    item.from = out.id;
    say(`${item.title} foi guardada em Minhas cláusulas.`, false);
  };

  // ------------------------------------------------------------------ salvar e prévia
  const payload = () => JSON.stringify(S.items.map((c) => ({ key: c.key, title: c.title, paras: c.paras, mine: !!c.mine })));
  const confirmBox = (title, text, okLabel, onOk) => {
    const layer = root.querySelector('[data-layer]');
    dlgBack = document.activeElement;
    layer.innerHTML = `<div data-cf><div class="ccl-shade" data-dlg-close></div><div class="ccl-dlg is-sm" role="alertdialog" aria-modal="true" aria-labelledby="ccl-cf-t" data-dlg>
      <header class="ccl-dlg-h"><div><h2 id="ccl-cf-t">${esc(title)}</h2></div><button type="button" class="ccl-ib" data-dlg-close aria-label="Fechar">${ic('x', 18, 2)}</button></header>
      <div class="ccl-dlg-b"><p>${esc(text)}</p></div>
      <footer class="ccl-dlg-f"><button type="button" class="ccl-btn" data-dlg-close>Cancelar</button><button type="button" class="ccl-btn is-primary" data-cf-ok>${esc(okLabel)}</button></footer></div></div>`;
    const dlg = layer.querySelector('[data-dlg]');
    dlg.querySelector('[data-cf-ok]').focus();
    layer.querySelector('[data-cf]').addEventListener('click', (e) => {
      if (e.target.closest('[data-dlg-close]')) closeDialog();
      else if (e.target.closest('[data-cf-ok]')) { closeDialog(true); onOk(); }
    });
  };
  const save = async () => {
    if (S.busy) return;
    S.busy = true;
    render();
    const out = await post(P.urls.save, { clauses: payload() });
    S.busy = false;
    if (!out.ok) { say(out.message || 'Não consegui salvar agora.', false, true); return; }
    P = out.data;
    S.items = clone(P.clauses);
    S.saved = sig(S.items);
    S.past = [];
    S.future = [];
    if (tpl()) { say('Rascunho salvo. Ele só vale depois de aprovado.', false); return; }
    say(out.reopened ? 'Cláusulas salvas. O contrato voltou para Rascunho: confira e emita de novo.' : 'Cláusulas salvas. O PDF já sai com elas.', false);
  };
  const approve = () => {
    const layer = root.querySelector('[data-layer]');
    dlgBack = document.activeElement;
    const n = P.cession.number;
    layer.innerHTML = `<div data-cf><div class="ccl-shade" data-dlg-close></div><div class="ccl-dlg is-sm" role="dialog" aria-modal="true" aria-labelledby="ccl-ap-t" data-dlg>
      <header class="ccl-dlg-h"><div><h2 id="ccl-ap-t">Aprovar a versão ${n} como contrato padrão?</h2><p>Ela passa a ser a base dos contratos de ${esc(P.cession.kind_label.toLowerCase())} novos. A versão em uso vai para o histórico e pode voltar a ser usada quando quiser.</p></div><button type="button" class="ccl-ib" data-dlg-close aria-label="Fechar">${ic('x', 18, 2)}</button></header>
      <div class="ccl-dlg-b"><label class="ccl-field"><span>O que mudou <em style="font-style:normal;font-weight:400;color:#7A857E">(opcional, aparece no histórico)</em></span>
        <textarea maxlength="300" rows="3" data-ap-note placeholder="Ex.: Cláusula nova de cercas e porteiras."></textarea></label>
        <p class="ccl-note">${ic('info', 16, 2)}<span>Contratos em rascunho que seguem o padrão, sem cláusulas mudadas, passam a usar esta versão. Contratos emitidos, assinados ou editados não mudam.</span></p></div>
      <footer class="ccl-dlg-f"><button type="button" class="ccl-btn" data-dlg-close>Cancelar</button><button type="button" class="ccl-btn is-primary" data-cf-ok>${ic('ok', 18, 2.2)}Aprovar versão ${n}</button></footer></div></div>`;
    const box = layer.querySelector('[data-cf]');
    box.querySelector('[data-ap-note]').focus();
    box.addEventListener('click', async (e) => {
      if (e.target.closest('[data-dlg-close]')) { closeDialog(); return; }
      const ok = e.target.closest('[data-cf-ok]');
      if (!ok || S.busy) return;
      S.busy = true;
      ok.disabled = true;
      ok.textContent = 'Aprovando…';
      const out = await post(P.urls.approve, { clauses: payload(), note: box.querySelector('[data-ap-note]').value });
      S.busy = false;
      if (!out.ok) { ok.disabled = false; ok.textContent = 'Tentar de novo'; say(out.message || 'Não consegui aprovar agora.', false, true); return; }
      S.saved = sig(S.items);
      location.href = P.cession.back;
    });
  };
  const preview = () => {
    const f = document.createElement('form');
    f.method = 'post';
    f.action = P.urls.preview;
    f.target = '_blank';
    [['csrf_token', csrf], ['clauses', payload()]].forEach(([n, v]) => { const i = document.createElement('input'); i.type = 'hidden'; i.name = n; i.value = v; f.append(i); });
    document.body.append(f);
    f.submit();
    f.remove();
  };

  // ------------------------------------------------------------------ cliques e teclado
  root.addEventListener('input', (e) => {
    if (!e.target.matches('[data-q]')) return;
    S.q = e.target.value.trim().toLowerCase();
    root.querySelectorAll('.ccl-pal [data-q]').forEach((el) => { if (el.dataset.q !== undefined && el.classList.contains('ccl-it')) el.hidden = !!S.q && !el.dataset.q.includes(S.q); });
  });
  root.addEventListener('click', (e) => {
    const t = e.target.closest('button,a');
    if (!t || t.closest('[data-dlg]')) return;
    const d = t.dataset;
    if ('back' in d && sig(S.items) !== S.saved && !window.confirm('Há mudanças não salvas nas cláusulas. Sair mesmo assim?')) { e.preventDefault(); return; }
    if ('top' in d) { S.top = !S.top; render(); if (S.top) root.querySelector('.ccl-menu-p button').focus(); return; }
    if (S.top) S.top = false;
    if ('undo' in d) { undo(); return; }
    if ('preview' in d) { render(); preview(); return; }
    if ('reset' in d) { commit(P.model.map((m) => ({ ...clone(m), edited: false, mine: false })), tpl() ? 'O rascunho voltou ao texto do modelo do SiSGeo.' : 'O contrato voltou às cláusulas do contrato padrão.', null); return; }
    if ('approve' in d) { approve(); return; }
    if ('save' in d) {
      if (P.cession.status === 'emitido') confirmBox('Salvar e voltar para rascunho?', 'Este contrato já foi emitido. Ao salvar as cláusulas novas, ele volta para Rascunho e precisa ser conferido e emitido de novo. O PDF antigo deixa de valer.', 'Salvar mesmo assim', save);
      else save();
      return;
    }
    if (d.add) { place(d.add, S.items.length); return; }
    if (d.up) { move(Number(d.up), -1); return; }
    if (d.down) { move(Number(d.down), 1); return; }
    if (d.edit) { openDialog(d.edit); return; }
    if ('new' in d) { openDialog(null); return; }
    if (d.del) { S.sheet = null; remove(d.del); return; }
    if (d.menu) { S.sheet = 'menu'; S.menuKey = d.menu; S.toast = null; render(); return; }
    if ('pick' in d) { S.sheet = 'pick'; S.toast = null; render(); return; }
    if ('close' in d) { S.sheet = null; render(); return; }
    if (d.choose) { S.sheet = null; S.moving = d.choose; render(); scrollTo({ top: 0, behavior: reduz() ? 'auto' : 'smooth' }); return; }
    if (d.movekey) { S.sheet = null; S.moving = `doc:${d.movekey}`; render(); return; }
    if ('cancel' in d) { S.moving = null; render(); return; }
    if (d.put) { place(S.moving, Number(d.put)); return; }
    render();
  });
  root.addEventListener('click', (e) => { if (e.target.closest('[data-close]') && e.target.classList.contains('ccl-shade')) { S.sheet = null; render(); } });
  document.addEventListener('click', (e) => { if (S.top && !e.target.closest('.ccl-menu')) { S.top = false; render(); } });
  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') {
      if (root.querySelector('[data-dlg]')) { closeDialog(); return; }
      if (S.top) { S.top = false; render(); root.querySelector('[data-top]').focus(); return; }
      if (S.sheet) { S.sheet = null; render(); return; }
      if (S.moving) { S.moving = null; render(); }
      return;
    }
    const typing = e.target.closest && e.target.closest('input,textarea,[contenteditable="true"]');
    if (typing || root.querySelector('[data-dlg]') || ro()) return;
    if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'z') { e.preventDefault(); if (e.shiftKey) redo(); else undo(); }
  });
  addEventListener('beforeunload', (e) => { if (sig(S.items) !== S.saved) { e.preventDefault(); e.returnValue = ''; } });

  render();
})();
