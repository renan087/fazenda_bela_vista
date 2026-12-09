// Editor de mensagem do Marketing (campanhas e mensagens das réguas): escrita em passos, texto formatado,
// prévia de verdade (o e-mail como sai) e peças da Biblioteca escolhidas por cima, sem sair da tela.
(() => {
  const root = document.querySelector('[data-mc]');
  if (!root) return;
  const cfg = JSON.parse(root.querySelector('[data-mc-config]').textContent || '{}');
  const $ = (sel, el = root) => el.querySelector(sel);
  const $$ = (sel, el = root) => Array.from(el.querySelectorAll(sel));
  const MK = window.MK || {};
  const post = (url, payload) => MK.post(url, payload);
  const say = (t, err) => (MK.toast ? MK.toast(t, err) : null);
  const reduce = window.matchMedia && matchMedia('(prefers-reduced-motion: reduce)').matches;
  const A = (el, k, o) => (!el || !el.animate || reduce ? null : el.animate(k, Object.assign({ duration: 260, easing: 'cubic-bezier(.2,.8,.2,1)' }, o)));
  const esc = (t) => String(t ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const svg = (d) => `<svg class="mc-i" viewBox="0 0 24 24" aria-hidden="true"><path d="${d}"/></svg>`;
  const PATH = {
    check: 'M20 6 9 17l-5-5', plus: 'M12 5v14M5 12h14',
    nome: 'M20 21v-1a5 5 0 0 0-5-5H9a5 5 0 0 0-5 5v1M12 11a4 4 0 1 0 0-8a4 4 0 1 0 0 8',
    fazenda: 'M3 21h18M5 21V10l7-5 7 5v11M10 21v-6h4v6',
    cidade: 'M12 21s-7-6.2-7-11a7 7 0 0 1 14 0c0 4.8-7 11-7 11zM12 12.5a2.5 2.5 0 1 0 0-5a2.5 2.5 0 1 0 0 5',
  };

  // ---------- dados ----------
  const D = cfg.data || {};
  const design = Object.assign({}, D.design || {});
  const lib = { banners: (cfg.lib && cfg.lib.banners) || [], cards: (cfg.lib && cfg.lib.cards) || [], ctas: (cfg.lib && cfg.lib.ctas) || [] };
  const FIELDS = [['nome', 'Nome', 'você'], ['fazenda', 'Fazenda', 'sua fazenda'], ['cidade', 'Cidade', 'sua região']];
  const COLORS = [['Preto', 'preto', '#16201A'], ['Verde', 'verde', '#446A36'], ['Âmbar', 'ambar', '#A86B00'], ['Azul', 'azul', '#1F5FA8'], ['Vermelho', 'vermelho', '#B42318'], ['Cinza', 'cinza', '#5B6660']];
  const MARKS = [['Verde', 'verde', '#E6F4E2'], ['Amarelo', 'amarelo', '#FFF0C7'], ['Azul', 'azul', '#E1EEF9']];
  const EMOJI = ['☕', '🌱', '🌿', '🌾', '🚜', '💧', '☀️', '🌧️', '📈', '💰', '📄', '🧾', '✅', '⭐', '⚡', '📍', '📱', '💡', '🔔', '👋', '🙌', '👍', '🤝', '🎯', '🗓️', '⏱️', '🏡', '📦'];
  const IDEAS = [
    ['🌾', 'Colheita do Conilon', 'Produção por talhão e nota de venda', 'Colheita do Conilon chegando: produção por talhão e nota de venda'],
    ['⏱️', 'Convite para testar', '14 dias sem compromisso', 'Convite para testar o SiSFarm por 14 dias, sem compromisso'],
    ['🌧️', 'Chuva e florada', 'Registro de chuva e dica para a florada', 'Dica de chuva e clima para a florada do café'],
  ];
  const THEMES = [['green', 'Safra verde'], ['coffee', 'Colheita'], ['dark', 'Noite no cafezal'], ['soft', 'Claro']];
  const TONES = [['brand', 'Verde', '#446A36'], ['warm', 'Âmbar', '#D18A00'], ['info', 'Azul', '#1F5FA8'], ['dark', 'Escuro', '#16201A']];
  const TONE_COLOR = Object.fromEntries(TONES.map((t) => [t[0], t[2]]));
  const PRICE = /r\$\s*\d|\d+\s*%\s*(de\s+)?(off|desconto)|desconto|promo[çc][ãa]o|gr[áa]tis para sempre|garanti(mos|do|a)\b|pre[çc]o\s+(d[oa]s?\s+)?(plano|assinatura|sisfarm|sistema)|oferta rel[âa]mpago/i;
  const GREET = /^\s*(oi|olá|ola|bom dia|boa tarde|boa noite)\b/i;
  const greetless = (t) => t.replace(/^\s*(oi|olá|ola|bom dia|boa tarde|boa noite)[^!.\n]{0,40}[!.,]\s*/i, '');
  const DEST_LABEL = Object.fromEntries((cfg.dests || []).map((d) => [d[0], d[1]]));
  const isCamp = cfg.mode === 'campanha';

  const st = {
    ch: cfg.channel === 'whatsapp' ? 'whatsapp' : 'email',
    step: 0, done: -1, mode: 'eu', lead: 0, dev: 'pc', phase: 'msg',
    pop: null, linkPlain: false, lastColor: '#446A36',
    lib: null, libTab: 'cover', libSel: null, libQ: '',
    ncTheme: 'green', nqTone: 'brand', busy: false, savedAt: (cfg.ctx && cfg.ctx.savedAt) ? 'salvo ' + cfg.ctx.savedAt : '',
    subject: D.subject || '', cta: D.cta_label || '', dest: D.cta_destination || 'inicio',
    waLink: cfg.channel === 'whatsapp' ? !!(D.cta_label || '').trim() || !D.body : true,
    intent: D.intent || '', camp: { name: D.name || '', audience: D.audience || 'leads_testes', coffee_type: D.coffee_type || '', state: D.state || '', tag: D.tag || '' },
    id: D.id || null,
  };
  if (st.ch === 'whatsapp' && !st.cta) st.cta = 'Ver o SiSFarm';
  if (st.ch === 'email' && !st.cta && !D.body) st.cta = 'Ver como funciona';
  const leads = (cfg.leads || []).length ? cfg.leads : [{ id: null, label: 'Pessoa de exemplo', nome: 'Renan', cidade: 'Patrocínio', fazenda: 'Fazenda Bela Vista' }];
  const val = (k) => (leads[st.lead] || {})[k] || FIELDS.find((f) => f[0] === k)[2];
  const fill = (s) => String(s || '').replace(/\{(nome|fazenda|cidade)\}/g, (_, k) => val(k));
  const mail = () => st.ch === 'email';
  const STEPS = () => (mail()
    ? [['ideia', 'Ideia', 'A IA escreve'], ['assunto', 'Assunto', 'O que aparece na caixa'], ['texto', 'Texto', 'A mensagem'], ['botao', 'Botão', 'Para onde leva'], ['capa', 'Capa', 'Opcional']]
    : [['ideia', 'Ideia', 'A IA escreve'], ['texto', 'Texto', 'A mensagem'], ['link', 'Link', 'Para onde leva']]);

  // ---------- texto: guardado <-> editor ----------
  const chip = (k) => { const f = FIELDS.find((x) => x[0] === k); return f ? `<span class="mc-chip" contenteditable="false" data-v="${k}">${f[1]}</span>` : `{${k}}`; };
  // O campo não é editável por dentro: sem um texto ao lado o navegador não tem onde pôr o cursor
  // (não dá para escrever depois nem apagar). Um marcador invisível resolve; ele nunca é guardado.
  const fixChips = (ed) => {
    if (!ed) return;
    // marcador que sobrou num texto que já tem letras: sai (sem mexer no lugar do cursor)
    ed.normalize();
    const sl = getSelection();
    const tw = document.createTreeWalker(ed, NodeFilter.SHOW_TEXT); const nodes = []; let tn;
    while ((tn = tw.nextNode())) if (tn.data.includes('\u200b') && tn.data.replace(/\u200b/g, '').length) nodes.push(tn);
    nodes.forEach((n) => {
      const at = sl.rangeCount && sl.anchorNode === n ? sl.anchorOffset : -1;
      const fix = at >= 0 ? at - (n.data.slice(0, at).match(/\u200b/g) || []).length : -1;
      n.data = n.data.replace(/\u200b/g, '');
      if (fix >= 0 && sl.isCollapsed) sl.collapse(n, Math.min(fix, n.data.length));
    });
    ed.querySelectorAll('.mc-chip').forEach((c) => {
      const nx = c.nextSibling; const pv = c.previousSibling;
      if (!nx || nx.nodeType !== 3 || !nx.data.length) c.after(document.createTextNode('\u200b'));
      if (!pv || pv.nodeType !== 3 || !pv.data.length) c.before(document.createTextNode('\u200b'));
    });
  };
  const CMAP = {}, MMAP = {};
  const rgbKey = (hex) => { const v = parseInt(hex.slice(1), 16); return `rgb(${(v >> 16) & 255}, ${(v >> 8) & 255}, ${v & 255})`; };
  COLORS.forEach(([, n, h]) => { CMAP[rgbKey(h)] = n; CMAP[h.toLowerCase()] = n; });
  MARKS.forEach(([, n, h]) => { MMAP[rgbKey(h)] = n; MMAP[h.toLowerCase()] = n; });
  // Negrito com itálico dentro ("***x***") confunde o e-mail: um separador invisível entre as marcas resolve.
  const wrapM = (t, a, b) => {
    const m = t.match(/^(\s*)([\s\S]*?)(\s*)$/); if (!m[2]) return t;
    let x = m[2];
    if (a.endsWith(x[0]) && /[*~_=]/.test(x[0])) x = '\u200b' + x;
    if (b.startsWith(x[x.length - 1]) && /[*~_=]/.test(x[x.length - 1])) x += '\u200b';
    return m[1] + a + x + b + m[3];
  };
  const BLOCKS = new Set(['P', 'DIV', 'H1', 'H2', 'H3', 'H4', 'H5', 'H6', 'LI', 'BLOCKQUOTE', 'UL', 'OL']);

  const lit = (t) => t.replace(/[\\*[]/g, '\\$&').replace(/==|~~|__/g, (m) => '\\' + m);
  // Itálico colado em negrito ("*a***b**") confunde o e-mail: um separador invisível resolve.
  const joinM = (parts) => parts.reduce((acc, x) => (acc && x && acc.endsWith('*') && x.startsWith('*') ? acc + '\u200b' + x : acc + x), '');
  const inlineOf = (node, wa) => joinM(Array.from(node.childNodes).map((n) => {
    if (n.nodeType === 3) { const t = n.textContent.replace(/ /g, ' ').replace(/\u200b/g, ''); return wa ? t : lit(t); }
    if (n.nodeType !== 1) return '';
    if (n.dataset && n.dataset.v) return `{${n.dataset.v}}`;
    const tag = n.tagName;
    if (tag === 'BR') return wa ? ' ' : '\n';
    let t = inlineOf(n, wa);
    if (BLOCKS.has(tag)) return t + (wa ? ' ' : '\n');
    if (!t.trim()) return t;
    if (tag === 'B' || tag === 'STRONG') t = wrapM(t, wa ? '*' : '**', wa ? '*' : '**');
    else if (tag === 'I' || tag === 'EM') t = wrapM(t, wa ? '_' : '*', wa ? '_' : '*');
    else if (tag === 'U') t = wa ? t : wrapM(t, '__', '__');
    else if (tag === 'S' || tag === 'STRIKE' || tag === 'DEL') t = wrapM(t, wa ? '~' : '~~', wa ? '~' : '~~');
    else if (tag === 'A' && !wa) {
      const href = n.getAttribute('href') || '';
      if (/^(https?:|mailto:)/i.test(href)) t = `[${t.trim()}](${href}${n.style && n.style.textDecoration === 'none' ? ' sem-sublinhado' : ''})`;
    }
    if (!wa) {
      const s = n.style || {};
      const bg = (s.backgroundColor || '').toLowerCase();
      const fg = ((s.color || '') || (tag === 'FONT' ? (n.getAttribute('color') || '') : '')).toLowerCase();
      if (bg && MMAP[bg]) t = MMAP[bg] === 'verde' ? wrapM(t, '==', '==') : wrapM(t, `[marca=${MMAP[bg]}]`, '[/marca]');
      if (fg && CMAP[fg] && CMAP[fg] !== 'preto') t = wrapM(t, `[cor=${CMAP[fg]}]`, '[/cor]');
    }
    return t;
  }));
  // Linha que começa como lista, título ou dica sem ser (ex.: "2024. Foi um bom ano") fica como texto.
  const litLine = (x) => (/^(#{1,2} |\^ |> |-> |[-•]\s|\d+\.\s|---$)/.test(x) ? '\\' + x : x);

  const toStored = (el, wa) => {
    if (!el) return '';
    if (wa) return inlineOf(el, true).replace(/\s+/g, ' ').trim();
    const out = [];
    // Texto, campos e negrito soltos na caixa (sem <p> em volta) formam uma só linha, não um parágrafo cada.
    let run = [];
    const flush = () => {
      if (!run.length) return;
      const box = document.createElement('div');
      run.forEach((x) => box.appendChild(x.cloneNode(true)));
      run = [];
      const t = inlineOf(box).split('\n').map((x) => litLine(x.trim())).filter(Boolean).join('\n');
      if (t) out.push(t);
    };
    Array.from(el.childNodes).forEach((n) => {
      const inline = n.nodeType === 3 || (n.nodeType === 1 && !BLOCKS.has(n.tagName) && n.tagName !== 'HR');
      if (inline) { run.push(n); return; }
      flush();
      if (n.nodeType !== 1) return;
      const center = (n.style && n.style.textAlign === 'center') || (n.getAttribute && n.getAttribute('align') === 'center') ? '-> ' : '';
      const tag = n.tagName;
      const t = inlineOf(n).replace(/\n+$/, '').split('\n').map((x) => x.trim()).filter(Boolean).join('\n');
      if (tag === 'HR') out.push('---');
      else if (tag === 'H1' || tag === 'H2') { if (t) out.push(center + '# ' + t.replace(/\n/g, ' ')); }
      else if (tag === 'H3' || tag === 'H4') { if (t) out.push(center + '## ' + t.replace(/\n/g, ' ')); }
      else if (tag === 'H5' || tag === 'H6') { if (t) out.push(center + '^ ' + t.replace(/\n/g, ' ')); }
      else if (tag === 'BLOCKQUOTE') { if (t) out.push('> ' + t.replace(/\n/g, ' ')); }
      else if (tag === 'UL') out.push(Array.from(n.children).map((li) => '- ' + inlineOf(li).replace(/\s+/g, ' ').trim()).filter((x) => x !== '- ').join('\n'));
      else if (tag === 'OL') out.push(Array.from(n.children).map((li, i) => `${i + 1}. ` + inlineOf(li).replace(/\s+/g, ' ').trim()).join('\n'));
      else if (t) out.push(t.split('\n').map((x) => center + litLine(x)).join('\n'));
    });
    flush();
    return out.filter(Boolean).join('\n\n');
  };

  const inlineHTML = (text, wa) => {
    const kept = [];
    let t = esc(wa ? text : String(text).replace(/\\([\s\S])/g, (_, c) => { kept.push(c); return `\ue000${kept.length - 1}\ue001`; }));
    const back = (h) => h.replace(/\ue000(\d+)\ue001/g, (_, i) => esc(kept[+i]));
    t = t.replace(/\{(nome|fazenda|cidade)\}/g, (_, k) => chip(k));
    if (wa) return t.replace(/\*([^*\n]+)\*/g, '<b>$1</b>').replace(/_([^_\n]+)_/g, '<i>$1</i>').replace(/~([^~\n]+)~/g, '<s>$1</s>');
    t = t.replace(/\[([^\]\n]+?)\]\(((?:https?:\/\/|mailto:)[^\s)]+)( sem-sublinhado)?\)/g, (_, a, h, p) => `<a href="${h}"${p ? ' style="text-decoration: none;"' : ''}>${a}</a>`);
    for (let i = 0; i < 3; i += 1) {
      t = t.replace(/\[cor=([a-zâ]+)\]([\s\S]+?)\[\/cor\]/g, (_, c, x) => { const f = COLORS.find((k) => k[1] === c.replace('â', 'a')); return `<span style="color: ${f ? f[2] : '#16201A'};">${x}</span>`; });
      t = t.replace(/\[marca=([a-z]+)\]([\s\S]+?)\[\/marca\]/g, (_, c, x) => { const f = MARKS.find((k) => k[1] === c); return `<span style="background-color: ${f ? f[2] : '#E6F4E2'};">${x}</span>`; });
    }
    return back(t.replace(/==(.+?)==/g, '<span style="background-color: #E6F4E2;">$1</span>')
      .replace(/\*\*(.+?)\*\*/g, '<b>$1</b>').replace(/__(.+?)__/g, '<u>$1</u>')
      .replace(/~~(.+?)~~/g, '<s>$1</s>').replace(/\*(.+?)\*/g, '<i>$1</i>')).replace(/\u200b/g, '');
  };

  const toHTML = (stored, wa) => {
    const text = String(stored || '').trim();
    if (!text) return '';
    if (wa) return inlineHTML(text.replace(/\s*\n+\s*/g, ' '), true);
    const html = [];
    text.split(/\n\s*\n/).forEach((block) => {
      let list = null;
      let para = [];
      const flushP = () => { if (para.length) { html.push(`<p>${para.map((x) => inlineHTML(x)).join('<br>')}</p>`); para = []; } };
      const flushL = () => { if (list) { html.push(`<${list.tag}>${list.items.map((x) => `<li>${inlineHTML(x)}</li>`).join('')}</${list.tag}>`); list = null; } };
      block.split('\n').map((l) => l.trim()).filter(Boolean).forEach((line) => {
        let m;
        if ((m = line.match(/^[-•]\s+(.*)$/))) { flushP(); if (!list || list.tag !== 'ul') { flushL(); list = { tag: 'ul', items: [] }; } list.items.push(m[1]); return; }
        if ((m = line.match(/^\d+\.\s+(.*)$/))) { flushP(); if (!list || list.tag !== 'ol') { flushL(); list = { tag: 'ol', items: [] }; } list.items.push(m[1]); return; }
        flushL();
        if (line === '---') { flushP(); html.push('<hr>'); return; }
        if (line.startsWith('> ')) { flushP(); html.push(`<blockquote>${inlineHTML(line.slice(2))}</blockquote>`); return; }
        const c = line.startsWith('-> ');
        let rest = c ? line.slice(3) : line;
        let tag = 'p';
        if (rest.startsWith('# ')) { tag = 'h2'; rest = rest.slice(2); } else if (rest.startsWith('## ')) { tag = 'h3'; rest = rest.slice(3); } else if (rest.startsWith('^ ')) { tag = 'h6'; rest = rest.slice(2); }
        if (tag === 'p' && !c) { para.push(rest); return; }
        flushP();
        html.push(`<${tag}${c ? ' style="text-align: center;"' : ''}>${inlineHTML(rest)}</${tag}>`);
      });
      flushL(); flushP();
    });
    return html.join('');
  };

  // ---------- elementos ----------
  const edMail = $('[data-mc-ed="email"]');
  const edWa = $('[data-mc-ed="whatsapp"]');
  const cur = () => (mail() ? edMail : edWa);
  if (st.ch === 'email') edMail.innerHTML = toHTML(D.body); else edWa.innerHTML = toHTML(D.body, true);
  try { document.execCommand('defaultParagraphSeparator', false, 'p'); } catch (_) { /* navegador antigo */ }

  // rascunho local das réguas (o texto só vale na régua quando a pessoa guarda)
  const draftKey = cfg.ctx && cfg.ctx.draftKey;
  if (!isCamp && draftKey) {
    try {
      const saved = JSON.parse(localStorage.getItem(draftKey) || 'null');
      if (saved && saved.body !== undefined && saved.body !== (D.body || '')) {
        st.subject = saved.subject || ''; st.cta = saved.cta || st.cta; st.dest = saved.dest || st.dest; st.waLink = saved.waLink !== false;
        Object.assign(design, saved.design || {});
        if (mail()) edMail.innerHTML = toHTML(saved.body); else edWa.innerHTML = toHTML(saved.body, true);
        st.savedAt = 'rascunho de ' + (saved.at || 'antes');
        setTimeout(() => say('Recuperamos o rascunho que você não tinha guardado na régua.'), 300);
      }
    } catch (_) { /* sem rascunho */ }
  }
  fixChips(edMail); fixChips(edWa);
  const hasBody = () => !!toStored(cur(), !mail()).trim();
  st.mode = cfg.writerOn && !hasBody() ? 'ia' : 'eu';
  if (hasBody()) { st.step = 1; st.done = STEPS().length - 1; }

  // ---------- seleção e comandos ----------
  let range = null;
  const restore = () => {
    const ed = cur(); const s = getSelection();
    // o cursor de agora vale mais que o guardado (um clique rápido logo depois de digitar chega antes do aviso de seleção)
    if (s.rangeCount && ed.contains(s.anchorNode) && document.activeElement === ed) { range = s.getRangeAt(0).cloneRange(); return; }
    ed.focus(); if (range) { s.removeAllRanges(); s.addRange(range); }
  };
  const touched = () => { dirty = true; schedule(); };
  // O navegador não formata o que não é editável: durante negrito, cor etc. o campo fica editável e,
  // depois, a formatação que caiu nele vira um invólucro por fora (<b>, <i>, cor...), que é o que se guarda.
  const INLINE = new Set(['bold', 'italic', 'underline', 'strikeThrough', 'foreColor', 'hiliteColor', 'removeFormat']);
  const hoist = (c) => {
    const label = (FIELDS.find((f) => f[0] === c.dataset.v) || [0, c.textContent])[1];
    const wraps = [];
    const st_ = c.style;
    if (st_.color) wraps.push(['span', `color: ${st_.color};`]);
    if (st_.backgroundColor && st_.backgroundColor !== 'transparent' && st_.backgroundColor !== 'rgba(0, 0, 0, 0)') wraps.push(['span', `background-color: ${st_.backgroundColor};`]);
    if (/bold|[6-9]00/.test(st_.fontWeight)) wraps.push(['b']);
    if (st_.fontStyle === 'italic') wraps.push(['i']);
    if (/underline/.test(st_.textDecoration)) wraps.push(['u']);
    if (/line-through/.test(st_.textDecoration)) wraps.push(['s']);
    c.querySelectorAll('*').forEach((x) => {
      const t = x.tagName;
      if (t === 'B' || t === 'STRONG') wraps.push(['b']); else if (t === 'I' || t === 'EM') wraps.push(['i']);
      else if (t === 'U') wraps.push(['u']); else if (t === 'S' || t === 'STRIKE' || t === 'DEL') wraps.push(['s']);
      const col = x.style.color || (t === 'FONT' ? x.getAttribute('color') : '');
      if (col) wraps.unshift(['span', `color: ${col};`]);
      if (t === 'A' && x.getAttribute('href')) wraps.unshift(['a', x.style.textDecoration === 'none' ? 'text-decoration: none;' : '', x.getAttribute('href')]);
      if (x.style.backgroundColor) wraps.unshift(['span', `background-color: ${x.style.backgroundColor};`]);
    });
    c.removeAttribute('style'); c.textContent = label; c.setAttribute('contenteditable', 'false');
    let node = c;
    wraps.reverse().forEach(([tag, css, href]) => { const w = document.createElement(tag); if (css) w.setAttribute('style', css); if (href) w.setAttribute('href', href); node.replaceWith(w); w.appendChild(node); node = w; });
    return node;
  };
  // O navegador às vezes põe lista ou título dentro de um parágrafo (<p><ol>…</ol></p>): separa os blocos.
  const NEST = /^(UL|OL|P|H1|H2|H3|H4|H5|H6|BLOCKQUOTE|DIV)$/;
  const liftNested = (ed) => {
    Array.from(ed.querySelectorAll('p, h1, h2, h3, h4, h5, h6, blockquote')).reverse().forEach((b) => {
      if (!b.isConnected || !Array.from(b.children).some((x) => NEST.test(x.tagName))) return;
      const out = []; let run = null;
      Array.from(b.childNodes).forEach((n) => {
        if (n.nodeType === 1 && NEST.test(n.tagName)) { run = null; out.push(n); return; }
        if (!run) { run = document.createElement(b.tagName); if (b.style.textAlign) run.style.textAlign = b.style.textAlign; out.push(run); }
        run.appendChild(n);
      });
      b.replaceWith(...out.filter((x) => NEST.test(x.tagName) && x.tagName !== b.tagName ? true : (x.textContent.replace(/\u200b/g, '').trim() || x.querySelector('.mc-chip, hr'))));
    });
  };
  // Desfazer/refazer do próprio editor: o do navegador não conhece as arrumações acima (campos, blocos).
  const HIST = new Map();
  const hist = (ed) => { if (!HIST.has(ed)) HIST.set(ed, { list: [ed.innerHTML], at: 0, t: 0 }); return HIST.get(ed); };
  const snap = (ed) => {
    const h = hist(ed); clearTimeout(h.t);
    if (ed.innerHTML === h.list[h.at]) return;
    h.list = h.list.slice(0, h.at + 1); h.list.push(ed.innerHTML);
    if (h.list.length > 120) h.list.shift();
    h.at = h.list.length - 1;
  };
  const histGo = (ed, d) => {
    snap(ed);
    const h = hist(ed); const to = h.at + d;
    if (to < 0 || to >= h.list.length) return;
    h.at = to; ed.innerHTML = h.list[to]; fixChips(ed);
    ed.focus(); const r = document.createRange(); r.selectNodeContents(ed); r.collapse(false);
    const sl = getSelection(); sl.removeAllRanges(); sl.addRange(r); range = r.cloneRange();
    readFmt(); touched();
  };
  const exec = (cmd, v = null) => {
    restore();
    try { document.execCommand('styleWithCSS', false, cmd === 'foreColor' || cmd === 'hiliteColor'); } catch (_) { /* ok */ }
    const ed0 = cur();
    if (cmd === 'undo' || cmd === 'redo') { histGo(ed0, cmd === 'undo' ? -1 : 1); return; }
    snap(ed0);
    if (cmd === 'insertText' || cmd === 'insertHTML') {
      // Escolher emoji, campo ou link com algo selecionado troca a seleção (inclusive um campo inteiro).
      const sl = getSelection(); if (sl.rangeCount && !sl.isCollapsed) document.execCommand('delete');
      document.execCommand(cmd, false, v);
      fixChips(ed0); snap(ed0);
      const s2 = getSelection(); if (s2.rangeCount) range = s2.getRangeAt(0).cloneRange();
      readFmt(); touched(); return;
    }
    // Título, lista, dica e alinhamento também tropeçam no campo: ele fica editável durante qualquer comando.
    const chips = Array.from(ed0.querySelectorAll('.mc-chip'));
    const only = INLINE.has(cmd) && range && !range.collapsed && chips.filter((c) => range.intersectsNode(c)).length === 1
      && range.toString().replace(/\u200b/g, '').trim() === chips.find((c) => range.intersectsNode(c)).textContent.trim();
    chips.forEach((c) => c.removeAttribute('contenteditable'));
    document.execCommand(cmd, false, v);
    liftNested(ed0);
    if (chips.length) {
      let top = null;
      ed0.querySelectorAll('.mc-chip').forEach((c) => { if (c.getAttribute('contenteditable') !== 'false' || c.getAttribute('style') || c.children.length) top = hoist(c); });
      if (only && top) { const r = document.createRange(); r.selectNode(top); const sl = getSelection(); sl.removeAllRanges(); sl.addRange(r); }
      fixChips(ed0);
    }
    snap(ed0);
    const s = getSelection(); if (s.rangeCount) range = s.getRangeAt(0).cloneRange();
    readFmt(); touched();
  };
  const blockOf = () => { const ed = cur(); let n = getSelection().anchorNode; while (n && n.parentNode && n.parentNode !== ed) n = n.parentNode; return n && n.parentNode === ed && n.nodeType === 1 ? n : null; };
  const readFmt = () => {
    const q = (k) => { try { return document.queryCommandState(k); } catch (_) { return false; } };
    const blk = blockOf();
    const on = { bold: q('bold'), italic: q('italic'), underline: q('underline'), strikeThrough: q('strikeThrough'), justifyCenter: q('justifyCenter'), insertUnorderedList: q('insertUnorderedList'), insertOrderedList: q('insertOrderedList'), tip: !!blk && blk.tagName === 'BLOCKQUOTE' };
    on.justifyLeft = !on.justifyCenter;
    $$('[data-cmd]').forEach((b) => { const k = b.dataset.cmd; if (k in on) b.classList.toggle('is-on', !!on[k]); });
    $('[data-mc-style]').textContent = ({ H2: 'Título', H3: 'Subtítulo', H6: 'Letra pequena' })[blk ? blk.tagName : 'P'] || 'Texto normal';
  };
  document.addEventListener('selectionchange', () => {
    const s = getSelection(); const ed = cur();
    if (ed && s.rangeCount && ed.contains(s.anchorNode)) { range = s.getRangeAt(0).cloneRange(); readFmt(); syncLnk(); }
  });
  const linkAt = () => { let n = range ? range.startContainer : null; while (n && n !== cur()) { if (n.nodeName === 'A') return n; n = n.parentNode; } return null; };
  const replaceAll = (el, html) => {
    const sel = getSelection();
    if (el.offsetParent === null) { el.innerHTML = html; fixChips(el); range = null; touched(); return; }
    el.focus(); snap(el);
    const r = document.createRange(); r.selectNodeContents(el); sel.removeAllRanges(); sel.addRange(r);
    document.execCommand('insertHTML', false, html || '<p><br></p>');
    liftNested(el); fixChips(el); snap(el); touched();
  };

  // ---------- pops (menus da barra) ----------
  const tools = $('[data-mc-tools]');
  const setPop = (k, btn) => {
    st.pop = st.pop === k ? null : k;
    $$('[data-pop-box]').forEach((p) => {
      const on = p.dataset.popBox === st.pop;
      p.hidden = !on;
      if (on && btn) {
        const left = Math.max(8, Math.min(btn.offsetLeft, tools.clientWidth - p.offsetWidth - 8));
        p.style.left = left + 'px'; p.style.top = (btn.offsetTop + btn.offsetHeight + 6) + 'px';
      }
    });
    $$('[data-pop]').forEach((b) => b.setAttribute('aria-expanded', String(b.dataset.pop === st.pop)));
    if (st.pop === 'link') {
      hideLnk();
      const a = linkAt();
      $('[data-mc-link]').value = a ? a.getAttribute('href') : '';
      st.linkPlain = a ? a.style.textDecoration === 'none' : false; paintPlain();
      setTimeout(() => $('[data-mc-link]').focus(), 20);
    }
  };
  const closePop = () => { if (st.pop) setPop(st.pop); };
  tools.addEventListener('mousedown', (e) => { if (e.target.closest('button') && !e.target.closest('[data-pop-box="link"]')) e.preventDefault(); });
  tools.addEventListener('click', (e) => {
    const pb = e.target.closest('[data-pop]'); if (pb) { setPop(pb.dataset.pop, pb); return; }
    const cb = e.target.closest('[data-cmd]'); if (!cb) return;
    const c = cb.dataset.cmd;
    if (c === 'tip') { const b = blockOf(); exec('formatBlock', b && b.tagName === 'BLOCKQUOTE' ? '<p>' : '<blockquote>'); return; }
    if (c === 'clear') { exec('removeFormat'); exec('formatBlock', '<p>'); return; }
    exec(c);
  });
  $$('[data-block]').forEach((b) => b.addEventListener('click', () => { closePop(); exec('formatBlock', `<${b.dataset.block}>`); }));
  $('[data-mc-colors]').innerHTML = COLORS.map(([n, , h]) => `<button type="button" class="mc-sw" title="${n}" aria-label="${n}" data-c="${h}" style="background:${h}"></button>`).join('');
  $('[data-mc-marks]').innerHTML = MARKS.map(([n, , h]) => `<button type="button" class="mc-sw" title="${n}" aria-label="${n}" data-m="${h}" style="background:${h}"></button>`).join('')
    + '<button type="button" class="mc-sw" title="Sem marca-texto" aria-label="Sem marca-texto" data-m="transparent" style="background:#FFFFFF">✕</button>';
  $('[data-mc-colors]').addEventListener('click', (e) => { const b = e.target.closest('[data-c]'); if (!b) return; st.lastColor = b.dataset.c; $('[data-mc-lastcolor]').style.background = st.lastColor; closePop(); exec('foreColor', b.dataset.c); });
  $('[data-mc-marks]').addEventListener('click', (e) => { const b = e.target.closest('[data-m]'); if (!b) return; closePop(); exec('hiliteColor', b.dataset.m); });
  $('[data-mc-emojis]').innerHTML = EMOJI.map((x) => `<button type="button" aria-label="${x}">${x}</button>`).join('');
  $('[data-mc-emojis]').addEventListener('click', (e) => { const b = e.target.closest('button'); if (!b) return; closePop(); exec('insertText', b.textContent); });
  const paintFieldPop = () => { $('[data-mc-fields]').innerHTML = FIELDS.map(([k, label]) => `<button type="button" class="mc-it" data-f="${k}">${svg(PATH[k])}<span>${label}</span><small>${esc(val(k))}</small></button>`).join(''); };
  $('[data-mc-fields]').addEventListener('click', (e) => { const b = e.target.closest('[data-f]'); if (!b) return; closePop(); exec('insertHTML', chip(b.dataset.f) + '\u200b'); fixChips(cur()); });
  const paintPlain = () => { const p = $('[data-mc-plain]'); p.setAttribute('aria-checked', String(st.linkPlain)); $('[data-mc-plain-ex]').style.textDecoration = st.linkPlain ? 'none' : 'underline'; };
  $('[data-mc-plain]').addEventListener('click', () => { st.linkPlain = !st.linkPlain; paintPlain(); });
  const linkOk = () => {
    let url = $('[data-mc-link]').value.trim(); if (!url) return;
    if (!/^(https?:\/\/|mailto:)/i.test(url)) url = 'https://' + url;
    closePop();
    if (range && range.collapsed && !linkAt()) exec('insertHTML', `<a href="${esc(url)}"${st.linkPlain ? ' style="text-decoration: none;"' : ''}>${esc(url.replace(/^https?:\/\//, ''))}</a>&nbsp;`);
    else {
      exec('createLink', url);
      cur().querySelectorAll('a').forEach((a) => { if (a.getAttribute('href') === url) a.style.textDecoration = st.linkPlain ? 'none' : ''; });
      touched();
    }
  };
  $('[data-mc-linkok]').addEventListener('click', linkOk);
  $('[data-mc-link]').addEventListener('keydown', (e) => { if (e.key === 'Enter') { e.preventDefault(); linkOk(); } });
  // Balão do link (como no Google Docs e no Gmail): com o cursor no link, mostra o endereço e Editar, Copiar e Tirar.
  const lnk = $('[data-mc-lnk]'); const lnkBox = lnk.parentNode;
  const fullUrl = (h) => (/^(https?:|mailto:|tel:)/i.test(h) ? h : 'https://' + h.replace(/^\/+/, ''));
  const hideLnk = () => { if (st.lnkA) st.lnkA.classList.remove('is-lnk'); st.lnkA = null; lnk.hidden = true; };
  const showLnk = (a) => {
    if (st.lnkA && st.lnkA !== a) st.lnkA.classList.remove('is-lnk');
    const fresh = lnk.hidden || st.lnkA !== a;
    st.lnkA = a; a.classList.add('is-lnk');
    const href = a.getAttribute('href') || '';
    const u = $('[data-mc-lnk-url]'); u.textContent = href.replace(/^https?:\/\//, '').replace(/\/$/, '') || '(sem endereço)'; u.href = fullUrl(href); u.title = `Abrir ${href} em outra aba`;
    lnk.hidden = false;
    const b = lnkBox.getBoundingClientRect(); const r = a.getClientRects()[0] || a.getBoundingClientRect();
    const left = Math.max(8, Math.min(r.left - b.left, lnkBox.clientWidth - lnk.offsetWidth - 8));
    lnk.style.left = left + 'px'; lnk.style.top = (r.bottom - b.top + 6) + 'px';
    if (fresh) A(lnk, [{ opacity: 0, transform: 'translateY(-4px) scale(.97)' }, { opacity: 1, transform: 'none' }], { duration: 160 });
  };
  // O balão só abre com clique no link; se o cursor sai do link (setas, digitação), ele fecha.
  function syncLnk() {
    if (!lnk.hidden && linkAt() !== st.lnkA) hideLnk();
  }
  // Tirar o link: desembrulha o <a> e deixa o texto (o comando do navegador falha com o cursor parado dentro do link).
  const unwrapLink = (a) => {
    const ed = cur(); if (!a || !ed.contains(a)) return false;
    snap(ed);
    const parent = a.parentNode; const first = a.firstChild; const last = a.lastChild;
    while (a.firstChild) parent.insertBefore(a.firstChild, a);
    a.remove();
    if (first) { const r = document.createRange(); r.setStartBefore(first); r.setEndAfter(last); range = r; }
    snap(ed); readFmt(); touched();
    return true;
  };
  const pickLnk = () => { const a = st.lnkA; if (!a) return null; const r = document.createRange(); r.selectNodeContents(a); range = r; return a; };
  lnk.addEventListener('mousedown', (e) => { if (e.target.closest('button')) e.preventDefault(); });
  $('[data-mc-lnk-edit]').addEventListener('click', () => { if (!pickLnk()) return; const r = range; hideLnk(); range = r; setPop('link', $('[data-pop="link"]')); });
  $('[data-mc-lnk-copy]').addEventListener('click', async () => {
    const a = st.lnkA; if (!a) return;
    try { await navigator.clipboard.writeText(fullUrl(a.getAttribute('href') || '')); say('Endereço do link copiado.'); } catch (_) { say('Não deu para copiar. Selecione o endereço e copie.', true); }
  });
  $('[data-mc-lnk-del]').addEventListener('click', () => { const a = st.lnkA; hideLnk(); if (unwrapLink(a)) say('Link tirado. O texto continua.'); });
  // Clique no link do texto também abre o balão (o link nunca navega enquanto se escreve).
  [edMail, edWa].forEach((ed) => ed.addEventListener('click', (e) => {
    const a = e.target.closest('a'); if (!a || !ed.contains(a)) return;
    e.preventDefault(); if (mail()) showLnk(a);
  }));
  document.addEventListener('mousedown', (e) => { if (!lnk.hidden && !lnk.contains(e.target) && !(e.target.closest && e.target.closest('.mc-ed a'))) hideLnk(); });
  document.addEventListener('keydown', (e) => { if (e.key === 'Escape' && !lnk.hidden) hideLnk(); });
  $('[data-mc-unlink]').addEventListener('click', () => { const a = linkAt(); closePop(); if (!unwrapLink(a)) exec('unlink'); });
  document.addEventListener('pointerdown', (e) => { if (st.pop && !e.target.closest('[data-pop-box]') && !e.target.closest('[data-pop]')) closePop(); });

  [edMail, edWa].forEach((ed) => {
    ed.addEventListener('input', touched);
    hist(ed);
    ed.addEventListener('input', () => { if (ed === edMail) liftNested(ed); fixChips(ed); const h = hist(ed); clearTimeout(h.t); h.t = setTimeout(() => snap(ed), 600); });
    ed.addEventListener('mousedown', (e) => {
      const c = e.target.closest('.mc-chip'); if (!c || !ed.contains(c)) return;
      e.preventDefault(); ed.focus();
      let top = c; while (top.parentNode !== ed && !BLOCKS.has(top.parentNode.tagName) && top.parentNode.childNodes.length === 1) top = top.parentNode;
      const r = document.createRange(); r.selectNode(top); const sl = getSelection(); sl.removeAllRanges(); sl.addRange(r);
    });
    ed.addEventListener('paste', (e) => { e.preventDefault(); document.execCommand('insertText', false, (e.clipboardData || window.clipboardData).getData('text/plain')); });
    ed.addEventListener('keydown', (e) => {
      if ((e.metaKey || e.ctrlKey) && !e.altKey && (e.key.toLowerCase() === 'z' || e.key.toLowerCase() === 'y')) {
        e.preventDefault(); histGo(ed, e.key.toLowerCase() === 'y' || e.shiftKey ? 1 : -1); return;
      }
      if ((e.metaKey || e.ctrlKey) && !e.altKey && !e.shiftKey && ed === edMail) {
        const k = { b: 'bold', i: 'italic', u: 'underline' }[e.key.toLowerCase()];
        if (k) { e.preventDefault(); const sl = getSelection(); if (sl.rangeCount) range = sl.getRangeAt(0).cloneRange(); exec(k); return; }
      }
      if (e.key === 'Delete') {
        const sl = getSelection(); const n = sl.anchorNode; const o = sl.anchorOffset;
        if (sl.isCollapsed && n && n.nodeType === 3 && n.data[o] === '\u200b') n.deleteData(o, 1);
      }
      if (e.key === 'Backspace') {
        const sl = getSelection(); const n = sl.anchorNode; const o = sl.anchorOffset;
        if (sl.isCollapsed && n && n.nodeType === 3 && o > 0 && n.data[o - 1] === '\u200b') { n.deleteData(o - 1, 1); sl.collapse(n, o - 1); }
      }
      if (ed === edMail && e.key === 'Enter' && !e.shiftKey) {
        const b = blockOf();
        if (b && b.tagName === 'BLOCKQUOTE') { e.preventDefault(); document.execCommand('insertParagraph'); document.execCommand('formatBlock', false, '<p>'); return; }
      }
      if (ed === edWa && e.key === 'Enter') { e.preventDefault(); document.execCommand('insertText', false, ' '); say('No WhatsApp a mensagem vai num parágrafo só.'); } });
  });

  // ---------- IA ----------
  const iaBusy = (on) => { st.busy = on; $$('[data-mc-adjust]').forEach((b) => { b.disabled = on; }); paintFoot(); A($('[data-mc-pv-in]'), on ? [{ opacity: 1 }, { opacity: .5 }, { opacity: 1 }] : [{ opacity: .6 }, { opacity: 1 }], on ? { duration: 1100, iterations: 3 } : { duration: 200 }); };
  const iaWrite = async () => {
    const intent = $('[data-mc-intent]').value.trim();
    if (intent.length < 10) { say('Conte em uma ou duas frases sobre o que é a mensagem.', true); $('[data-mc-intent]').focus(); return; }
    st.intent = intent; iaBusy(true);
    try {
      const r = await post('/marketing/escrever', { intent, channel: st.ch, para: (cfg.ctx && cfg.ctx.para) || '' });
      if (mail()) { if (r.subject) st.subject = r.subject; if (r.cta_label) st.cta = r.cta_label; replaceAll(edMail, toHTML(r.body)); } else replaceAll(edWa, toHTML(greetless(r.body), true));
      paintFields_(); await saveDraft(true); go(1, true);
      setTimeout(() => say(mail() ? 'A IA escreveu assunto, texto e botão. Confira cada passo e ajuste o que quiser.' : 'A IA escreveu a mensagem. Confira e ajuste o que quiser.'), 50);
    } catch (err) { say(err.message, true); }
    iaBusy(false);
  };
  $$('[data-mc-adjust]').forEach((b) => b.addEventListener('click', async () => {
    iaBusy(true);
    try {
      const r = await post('/marketing/escrever/ajustar', { body: toStored(cur(), !mail()), channel: st.ch, how: b.dataset.mcAdjust });
      replaceAll(cur(), mail() ? toHTML(r.body) : toHTML(greetless(r.body), true)); say(r.message);
    } catch (err) { say(err.message, true); }
    iaBusy(false);
  }));

  // ---------- campos simples ----------
  const subjEl = $('[data-mc-subject]'), preEl = $('[data-mc-pre]'), ctaEl = $('[data-mc-cta]'), destEl = $('[data-mc-dest]'), dest2El = $('[data-mc-dest2]');
  const destOpts = (wa) => (cfg.dests || []).map(([k, l]) => `<option value="${k}">${esc(l)}</option>`).join('');
  destEl.innerHTML = destOpts(); dest2El.innerHTML = destOpts(true);
  const paintFields_ = () => {
    subjEl.value = st.subject; preEl.value = design.preheader || ''; ctaEl.value = st.cta; destEl.value = st.dest; dest2El.value = st.dest;
    $('[data-mc-intent]').value = st.intent;
    $('[data-mc-pre-box]').hidden = !(st.preOn || design.preheader);
    $('[data-mc-pre-toggle]').textContent = !$('[data-mc-pre-box]').hidden ? '− Tirar a frase' : '+ Frase ao lado do assunto';
    $('[data-mc-badge]').value = design.badge || '';
    $('[data-mc-cover-title]').value = design.banner_title || '';
    $('[data-mc-walink]').setAttribute('aria-checked', String(st.waLink));
  };
  subjEl.addEventListener('input', () => { st.subject = subjEl.value; touched(); });
  preEl.addEventListener('input', () => { design.preheader = preEl.value; touched(); });
  $('[data-mc-pre-toggle]').addEventListener('click', () => { const open = $('[data-mc-pre-box]').hidden; st.preOn = open; if (!open) design.preheader = ''; paintFields_(); if (open) preEl.focus(); touched(); });
  $('[data-mc-subj-name]').addEventListener('click', () => { const p = subjEl.selectionStart ?? st.subject.length; st.subject = st.subject.slice(0, p) + '{nome}' + st.subject.slice(p); paintFields_(); subjEl.focus(); touched(); });
  $('[data-mc-subj-ia]')?.addEventListener('click', async (e) => {
    const b = e.currentTarget; b.disabled = true;
    try { const r = await post('/marketing/escrever/assunto', { subject: st.subject, body: toStored(edMail) }); st.subject = r.subject; paintFields_(); A(subjEl, [{ background: '#EEF3EB' }, { background: '#FFFFFF' }], { duration: 700 }); say(r.message); touched(); }
    catch (err) { say(err.message, true); }
    b.disabled = false;
  });
  ctaEl.addEventListener('input', () => { st.cta = ctaEl.value; paintCta(); touched(); });
  destEl.addEventListener('change', () => { st.dest = destEl.value; dest2El.value = st.dest; touched(); });
  dest2El.addEventListener('change', () => { st.dest = dest2El.value; destEl.value = st.dest; touched(); });
  $('[data-mc-walink]').addEventListener('click', () => { st.waLink = !st.waLink; paintFields_(); touched(); });
  $('[data-mc-badge]').addEventListener('input', (e) => { design.badge = e.target.value; touched(); });
  $('[data-mc-cover-title]').addEventListener('input', (e) => { design.banner_title = e.target.value; touched(); });
  $('[data-mc-fixgreet]').addEventListener('click', () => { replaceAll(edWa, toHTML(greetless(toStored(edWa, true)), true)); });

  const paintCta = () => {
    const label = st.cta.trim();
    const saved = !!label && lib.ctas.some((c) => c.label.trim().toLowerCase() === label.toLowerCase());
    $('[data-mc-savecta]').hidden = !label || saved;
    $('[data-mc-savecta-t]').textContent = `Salvar “${label}” na biblioteca`;
    $('[data-mc-ctasaved]').hidden = !saved;
    $('[data-mc-presets]').innerHTML = lib.ctas.slice(0, 8).map((c) => `<button type="button" class="mc-pill" data-preset="${c.id}">${esc(c.label)}</button>`).join('');
  };
  $('[data-mc-presets]').addEventListener('click', (e) => { const b = e.target.closest('[data-preset]'); if (!b) return; const c = lib.ctas.find((x) => String(x.id) === b.dataset.preset); if (c) { st.cta = c.label; st.dest = c.destination || st.dest; paintFields_(); paintCta(); touched(); } });
  $('[data-mc-savecta]').addEventListener('click', async () => {
    try { const r = await post('/marketing/biblioteca/botoes', { label: st.cta.trim(), destination: st.dest }); lib.ctas.unshift(r.cta); paintCta(); say('Botão salvo na biblioteca. Já aparece nos prontos.'); }
    catch (err) { say(err.message, true); }
  });

  // ---------- capa e quadro ----------
  const bannerById = (id) => lib.banners.find((b) => String(b.id) === String(id));
  const cardById = (id) => lib.cards.find((c) => String(c.id) === String(id));
  const covBg = (b) => (b.kind === 'image' || b.theme === 'photo') && b.image_url ? ` style="background-image:linear-gradient(rgba(15,21,19,.35),rgba(15,21,19,.35)),url('${esc(b.image_url)}')"` : '';
  const pick4 = (list, selId) => { const out = list.slice(0, 4); const sel = list.find((x) => String(x.id) === String(selId)); if (sel && !out.includes(sel)) out.push(sel); return out; };
  const paintLook = () => {
    const covers = pick4(lib.banners, design.banner_id);
    $('[data-mc-covers]').innerHTML = `<button type="button" class="mc-th${design.banner_id ? '' : ' is-on'}" data-cov=""><div class="mc-th-cov mc-bg-none">—</div><span class="mc-th-name">Sem capa</span></button>`
      + covers.map((b) => `<button type="button" class="mc-th${String(b.id) === String(design.banner_id) ? ' is-on' : ''}" data-cov="${b.id}"><div class="mc-th-cov mc-bg-${esc(b.theme)}"${covBg(b)}></div><span class="mc-th-name">${esc(b.name)}</span></button>`).join('')
      + `<button type="button" class="mc-th-new" data-mc-newcov aria-expanded="${!$('[data-mc-nc]').hidden}">${svg(PATH.plus)}Nova capa</button>`;
    const cards = pick4(lib.cards, design.card_id);
    $('[data-mc-cards]').innerHTML = `<button type="button" class="mc-th mc-th-card${design.card_id ? '' : ' is-on'}" data-card="" style="border-left-color:#E3E8E2"><b>Sem quadro</b><span>Sem quadro de destaque</span></button>`
      + cards.map((c) => `<button type="button" class="mc-th mc-th-card${String(c.id) === String(design.card_id) ? ' is-on' : ''}" data-card="${c.id}" style="border-left-color:${TONE_COLOR[c.tone] || '#446A36'}"><b>${esc(fill(c.title))}</b><span>${esc(fill(c.body.replace(/\*\*/g, '')))}</span></button>`).join('')
      + `<button type="button" class="mc-th-new" data-mc-newcard aria-expanded="${!$('[data-mc-nq]').hidden}">${svg(PATH.plus)}Novo quadro</button>`;
    const b = bannerById(design.banner_id);
    $('[data-mc-cover-fields]').hidden = !b || b.kind === 'image';
    $('[data-mc-cover-title]').placeholder = b ? b.title : '';
    $('[data-mc-nc-bgs]').innerHTML = THEMES.map(([k, n]) => `<button type="button" class="mc-swb mc-bg-${k}${st.ncTheme === k ? ' is-on' : ''}" aria-label="${n}" title="${n}" data-th="${k}">${st.ncTheme === k ? '✓' : ''}</button>`).join('') + '<span class="mc-hint">ou envie uma foto na Biblioteca</span>';
    $('[data-mc-nq-tones]').innerHTML = TONES.map(([k, n, c]) => `<button type="button" class="mc-swb${st.nqTone === k ? ' is-on' : ''}" aria-label="${n}" title="${n}" data-tone="${k}" style="background:${c}">${st.nqTone === k ? '✓' : ''}</button>`).join('');
  };
  $('[data-mc-sec="capa"]').addEventListener('click', (e) => {
    const cv = e.target.closest('[data-cov]'); if (cv) { design.banner_id = cv.dataset.cov ? Number(cv.dataset.cov) : null; if (!design.banner_id) delete design.banner_title; paintLook(); paintFields_(); touched(); return; }
    const cd = e.target.closest('[data-card]'); if (cd) { design.card_id = cd.dataset.card ? Number(cd.dataset.card) : null; paintLook(); touched(); return; }
    if (e.target.closest('[data-mc-newcov]')) { const nc = $('[data-mc-nc]'); nc.hidden = !nc.hidden; $('[data-mc-nq]').hidden = true; paintLook(); if (!nc.hidden) $('[data-mc-nc-title]').focus(); return; }
    if (e.target.closest('[data-mc-newcard]')) { const nq = $('[data-mc-nq]'); nq.hidden = !nq.hidden; $('[data-mc-nc]').hidden = true; paintLook(); if (!nq.hidden) $('[data-mc-nq-title]').focus(); return; }
    const th = e.target.closest('[data-th]'); if (th) { st.ncTheme = th.dataset.th; paintLook(); return; }
    const tn = e.target.closest('[data-tone]'); if (tn) { st.nqTone = tn.dataset.tone; paintLook(); }
  });
  const shake = (el) => { el.focus(); A(el, [{ transform: 'none' }, { transform: 'translateX(-6px)' }, { transform: 'translateX(6px)' }, { transform: 'none' }], { duration: 300 }); };
  $('[data-mc-nc-cancel]').addEventListener('click', () => { $('[data-mc-nc]').hidden = true; paintLook(); });
  $('[data-mc-nq-cancel]').addEventListener('click', () => { $('[data-mc-nq]').hidden = true; paintLook(); });
  $('[data-mc-nc-save]').addEventListener('click', async (e) => {
    const t = $('[data-mc-nc-title]').value.trim(); if (t.length < 3) { shake($('[data-mc-nc-title]')); say('Escreva o título da capa.', true); return; }
    e.currentTarget.disabled = true;
    try {
      const r = await post('/marketing/biblioteca/banners', { name: t.slice(0, 60), kind: 'text', theme: st.ncTheme, eyebrow: design.badge || '', title: t });
      lib.banners.unshift(r.banner); design.banner_id = r.banner.id; delete design.banner_title;
      $('[data-mc-nc]').hidden = true; $('[data-mc-nc-title]').value = ''; paintLook(); paintFields_(); touched();
      say('Capa salva na biblioteca e já usada no e-mail.');
    } catch (err) { say(err.message, true); }
    e.currentTarget.disabled = false;
  });
  $('[data-mc-nq-save]').addEventListener('click', async (e) => {
    const t = $('[data-mc-nq-title]').value.trim(), body = $('[data-mc-nq-body]').value.trim();
    if (t.length < 3) { shake($('[data-mc-nq-title]')); say('Escreva o título do quadro.', true); return; }
    if (body.length < 6) { shake($('[data-mc-nq-body]')); say('Escreva uma frase curta de descrição.', true); return; }
    e.currentTarget.disabled = true;
    try {
      const r = await post('/marketing/biblioteca/cartoes', { name: t.slice(0, 80), title: t, body, tone: st.nqTone });
      lib.cards.unshift(r.card); design.card_id = r.card.id;
      $('[data-mc-nq]').hidden = true; $('[data-mc-nq-title]').value = ''; $('[data-mc-nq-body]').value = ''; paintLook(); touched();
      say('Quadro salvo na biblioteca e já usado no e-mail.');
    } catch (err) { say(err.message, true); }
    e.currentTarget.disabled = false;
  });

  // ---------- biblioteca por cima (como anexar um arquivo) ----------
  const libBd = $('[data-mc-libbd]');
  const libList = () => {
    const q = st.libQ.trim().toLowerCase();
    const items = st.libTab === 'btn' ? lib.ctas.map((c) => ({ id: c.id, k: 'btn', name: c.label, title: c.label, meta: 'Leva para ' + (DEST_LABEL[c.destination] || 'o SiSFarm') }))
      : st.libTab === 'card' ? lib.cards.map((c) => ({ id: c.id, k: 'card', name: c.name, title: c.title, body: c.body, tone: c.tone, meta: c.eyebrow || 'Quadro de destaque' }))
        : lib.banners.map((b) => ({ id: b.id, k: 'cover', name: b.name, title: b.title, eyebrow: b.eyebrow, theme: b.theme, kind: b.kind, image_url: b.image_url, meta: b.kind === 'image' ? 'Imagem' : 'Capa com texto' }));
    return items.filter((x) => !q || (x.name + ' ' + x.title).toLowerCase().includes(q));
  };
  const paintLib = () => {
    const tabs = st.lib === 'btn' ? [['btn', 'Botões', lib.ctas.length]] : [['cover', 'Capas', lib.banners.length], ['card', 'Quadros', lib.cards.length]];
    $('[data-mc-libtabs]').innerHTML = tabs.map(([k, l, n]) => `<button type="button" data-tab="${k}" class="${st.libTab === k ? 'is-on' : ''}">${l} <span style="opacity:.6">${n}</span></button>`).join('');
    const list = libList();
    const sel = list.find((x) => String(x.id) === String(st.libSel));
    $('[data-mc-libgrid]').innerHTML = list.map((it) => {
      const on = sel && it.id === sel.id;
      const pv = it.k === 'cover'
        ? `<div class="mc-tile-cov mc-bg-${esc(it.theme)}"${covBg(it)}><small>${esc(fill(it.eyebrow || ''))}</small><b>${esc(fill(it.title || it.name))}</b></div>`
        : it.k === 'card' ? `<div class="mc-tile-card" style="border-left-color:${TONE_COLOR[it.tone] || '#446A36'}"><b>${esc(fill(it.title))}</b><span>${esc(fill((it.body || '').replace(/\*\*/g, '')))}</span></div>`
          : `<span class="mc-tile-btn">${esc(it.title)}</span>`;
      return `<button type="button" class="mc-tile${on ? ' is-on' : ''}" role="option" aria-selected="${on ? 'true' : 'false'}" data-it="${it.id}"><div class="mc-tile-pv">${pv}</div><div class="mc-tile-ft"><span><b>${esc(it.name)}</b><small>${esc(it.meta)}</small></span><span class="mc-tile-r">${svg(PATH.check)}</span></div></button>`;
    }).join('') || '<p class="mc-hint mc-lib-empty">Nada com esse nome. Tente outra palavra.</p>';
    $('[data-mc-libhint]').textContent = sel ? `Escolhido: ${sel.name} · dois cliques já usam` : 'Clique numa peça para escolher';
    $('[data-mc-libuse-t]').textContent = st.libTab === 'btn' ? 'Usar este botão' : st.libTab === 'card' ? 'Usar este quadro' : 'Usar esta capa';
  };
  const openLib = (k) => { st.lib = k; st.libTab = k === 'btn' ? 'btn' : 'cover'; st.libQ = ''; st.libSel = null; $('[data-mc-libq]').value = ''; libBd.hidden = false; paintLib(); setTimeout(() => $('[data-mc-libq]').focus(), 60); };
  const closeLib = () => {
    if (libBd.hidden || st.libClosing) return;
    const out = { duration: 180, fill: 'forwards', easing: 'cubic-bezier(.4,0,1,1)' };
    const a = A($('[data-mc-libdlg]'), [{ opacity: 1, transform: 'none' }, { opacity: 0, transform: 'translateY(10px) scale(.97)' }], out);
    A(libBd, [{ opacity: 1 }, { opacity: 0 }], out);
    const done = () => { st.libClosing = false; libBd.hidden = true; st.lib = null; if (a) a.cancel(); };
    st.libClosing = true; if (a) a.onfinish = done; else done();
  };
  const useLib = (it) => {
    if (it.k === 'btn') { st.cta = it.title; const c = lib.ctas.find((x) => x.id === it.id); if (c && c.destination) st.dest = c.destination; say(`Botão “${it.title}” escolhido.`); paintCta(); }
    else if (it.k === 'cover') { design.banner_id = it.id; delete design.banner_title; say(`Capa “${it.name}” no e-mail.`); }
    else { design.card_id = it.id; say(`Quadro “${it.name}” no e-mail.`); }
    paintFields_(); paintLook(); touched(); closeLib();
  };
  $$('[data-mc-lib]').forEach((b) => b.addEventListener('click', () => openLib(b.dataset.mcLib)));
  $$('[data-mc-libclose]').forEach((b) => b.addEventListener('click', closeLib));
  libBd.addEventListener('pointerdown', (e) => { if (!e.target.closest('[data-mc-libdlg]')) closeLib(); });
  $('[data-mc-libtabs]').addEventListener('click', (e) => { const b = e.target.closest('[data-tab]'); if (b) { st.libTab = b.dataset.tab; st.libSel = null; paintLib(); } });
  $('[data-mc-libq]').addEventListener('input', (e) => { st.libQ = e.target.value; paintLib(); });
  const libGrid = $('[data-mc-libgrid]');
  libGrid.addEventListener('click', (e) => { const b = e.target.closest('[data-it]'); if (b) { st.libSel = b.dataset.it; paintLib(); } });
  libGrid.addEventListener('dblclick', (e) => { const b = e.target.closest('[data-it]'); if (b) { const it = libList().find((x) => String(x.id) === b.dataset.it); if (it) useLib(it); } });
  $('[data-mc-libuse]').addEventListener('click', () => { const it = libList().find((x) => String(x.id) === String(st.libSel)); if (it) useLib(it); else say('Escolha uma peça primeiro.', true); });

  // ---------- conferência ----------
  const checksList = () => {
    const list = []; const add = (ok, a, b) => list.push({ ok, t: ok ? a : b });
    if (mail()) {
      const body = toStored(edMail); const plain = edMail.textContent.trim();
      const all = `${st.subject} ${body} ${st.cta}`;
      add(st.subject.trim().length >= 4, 'Assunto preenchido', 'Falta o assunto');
      add(plain.length >= 20, 'Texto preenchido', 'Escreva o texto do e-mail (pelo menos uma frase)');
      add(body.length <= 2000, 'Texto no tamanho certo', `O texto passou de 2000 letras (${body.length})`);
      add(!PRICE.test(all), 'Sem preço, desconto ou promessa', `Tire “${(all.match(PRICE) || [''])[0]}”: preço e desconto não podem ir no texto`);
      add(!!st.cta.trim(), 'Botão com texto', 'Dê um texto ao botão');
      add(true, 'Link para sair da lista no fim', '');
    } else {
      const t = toStored(edWa, true); const n = t.length;
      add(n >= 20, 'Texto preenchido', 'Escreva a mensagem (pelo menos uma frase)');
      add(n <= 700, `Cabe na mensagem (${n} de 700)`, `Passou do limite: ${n} de 700 letras`);
      add(!GREET.test(t), 'Sem cumprimento repetido', 'Começa com “Oi”: o modelo já cumprimenta');
      add(!PRICE.test(t), 'Sem preço, desconto ou promessa', `Tire “${(t.match(PRICE) || [''])[0]}”`);
      add(true, 'Se a pessoa responder, a régua para', '');
    }
    return list;
  };
  const paintChecks = () => {
    const list = checksList(); const bad = list.filter((k) => !k.ok).length;
    $('[data-mc-checks]').innerHTML = list.map((k) => `<li class="${k.ok ? '' : 'is-bad'}"><b>${k.ok ? '✓' : '✕'}</b><span>${esc(k.t)}</span></li>`).join('');
    const s = $('[data-mc-status]');
    s.textContent = bad ? `Falta${bad > 1 ? 'm' : ''} ${bad} coisa${bad > 1 ? 's' : ''}` : 'Pode sair';
    s.classList.toggle('is-bad', !!bad);
    return bad;
  };

  // ---------- prévia ----------
  let pvTimer = null, pvSeq = 0, dirty = false;
  const autoName = () => {
    const t = st.subject.replace(/\{(nome|fazenda|cidade)\}[,!:]?\s*/g, '').replace(/\s+/g, ' ').trim();
    return (t ? t.charAt(0).toUpperCase() + t.slice(1) : 'Nova campanha').slice(0, 80);
  };
  const payload = () => {
    const wa = !mail();
    const body = toStored(cur(), wa);
    const out = {
      channel: st.ch, subject: wa ? '' : st.subject.trim(), body,
      cta_label: wa ? (st.waLink ? (st.cta.trim() || 'Ver o SiSFarm') : '') : st.cta.trim(), cta_destination: st.dest,
      design: wa ? {} : { preheader: design.preheader || '', badge: design.badge || '', banner_id: design.banner_id || '', card_id: design.card_id || '', banner_title: design.banner_title || '', mobile: design.mobile || undefined },
      intent: st.intent,
    };
    if (isCamp) Object.assign(out, { id: st.id, name: st.camp.name.trim() || autoName(), audience: st.camp.audience, coffee_type: st.camp.coffee_type, state: st.camp.state, tag: st.camp.tag });
    return out;
  };
  // Texto corrido (sem marcações) para a linha de prévia da caixa de entrada.
  const plainOf = (t) => fill(t).replace(/\[(?:cor|marca)=[^\]]+\]|\[\/(?:cor|marca)\]/g, '').replace(/\[([^\]]+)\]\([^)]+\)/g, '$1')
    .replace(/^(#{1,2}|\^|->|>|-|\d+\.)\s+/gm, '').replace(/^\\/gm, '').replace(/(?<!\\)(\*\*|__|~~|==|\*)/g, '')
    .replace(/\\([\s\S])/g, '$1').replace(/\u200b/g, '').replace(/\s+/g, ' ').trim();
  const paintPreview = async () => {
    const seq = ++pvSeq;
    $('[data-mc-pv-subj]').textContent = fill(st.subject) || 'Assunto do e-mail';
    $('[data-mc-pv-pre]').textContent = '· ' + (fill(design.preheader || '') || plainOf(toStored(edMail)).slice(0, 90));
    $$('[data-mc-leadname]').forEach((x) => { x.textContent = val('nome'); });
    if (!mail()) {
      const t = esc(fill(greetless(toStored(edWa, true))));
      $('[data-mc-pv-wa]').innerHTML = t.replace(/\*([^*]+)\*/g, '<b>$1</b>').replace(/_([^_]+)_/g, '<i>$1</i>').replace(/~([^~]+)~/g, '<s>$1</s>') || '<span style="color:#7A857E">Seu texto aparece aqui.</span>';
      $('[data-mc-pv-walink]').hidden = !st.waLink;
      return;
    }
    const p = payload();
    try {
      const r = await post('/marketing/previa-email', { subject: p.subject || 'Assunto do e-mail', body: p.body || 'Seu texto aparece aqui.', cta_label: p.cta_label, design: p.design, mobile_preview: st.dev === 'cel', lead_id: leads[st.lead] && leads[st.lead].id });
      if (seq === pvSeq) $('[data-mc-iframe]').srcdoc = r.html || '';
    } catch (_) { /* mantém a última prévia */ }
  };
  // Na prévia o link não navega (abriria uma página em branco dentro do quadro): só diz para onde leva.
  $('[data-mc-iframe]').addEventListener('load', (ev) => {
    let doc = null; try { doc = ev.target.contentDocument; } catch (_) { return; }
    if (!doc) return;
    doc.addEventListener('click', (e) => {
      const a = e.target.closest && e.target.closest('a'); if (!a) return;
      e.preventDefault();
      const h = a.getAttribute('href') || '';
      say(h && h !== '#' ? `Na prévia o link não abre. Ele leva para ${h.replace(/^https?:\/\//, '')}.` : 'Na prévia o botão não abre. No envio ele leva para o destino escolhido.');
    });
  });
  const schedule = () => {
    paintChecks(); paintSide();
    clearTimeout(pvTimer); pvTimer = setTimeout(paintPreview, 380);
    if (!isCamp && draftKey) { clearTimeout(st.ldT); st.ldT = setTimeout(saveLocal, 500); }
  };
  const paintSide = () => {
    const wa = !mail();
    $('[data-mc-greet]').hidden = !(wa && GREET.test(toStored(edWa, true)));
    const n = toStored(edWa, true).length;
    const c = $('[data-mc-wa-count]'); c.textContent = wa ? `${n} de 700 letras` : ''; c.dataset.tone = n > 700 ? 'bad' : n > 600 ? 'warn' : 'ok';
    const sl = fill(st.subject).length; const sc = $('[data-mc-subj-count]');
    sc.textContent = sl <= 60 ? `${sl} letras · bom tamanho` : sl <= 80 ? `${sl} letras · um pouco longo` : `${sl} letras · corta no celular`;
    sc.dataset.tone = sl <= 60 ? 'ok' : sl <= 80 ? 'warn' : 'bad';
  };
  $('[data-mc-lead]').innerHTML = leads.map((l, i) => `<option value="${i}">${esc(l.label)}</option>`).join('');
  $('[data-mc-lead]').addEventListener('change', (e) => { st.lead = Number(e.target.value); paintFieldPop(); paintLook(); paintPreview(); A($('[data-mc-frame]'), [{ opacity: .3 }, { opacity: 1 }], { duration: 280 }); });
  $$('[data-dev]').forEach((b) => b.addEventListener('click', () => {
    st.dev = b.dataset.dev; $$('[data-dev]').forEach((x) => x.classList.toggle('is-on', x === b));
    $('[data-mc-frame]').classList.toggle('is-cel', st.dev === 'cel'); paintPreview();
  }));
  $$('[data-mc-goto]').forEach((el) => el.addEventListener('click', () => { const k = el.dataset.mcGoto; const i = STEPS().findIndex((s) => s[0] === k); if (i >= 0) { go(i); setTimeout(() => (k === 'assunto' ? subjEl : cur()).focus(), 40); } }));

  // ---------- largura da prévia ----------
  const wrap = $('[data-mc-wrap]'), grip = $('[data-mc-grip]');
  const PW_KEY = 'sf-mk-composer-pw';
  let pw = Number(localStorage.getItem(PW_KEY)) || 800;
  const clampW = (w) => Math.round(Math.max(560, Math.min(900, w)));
  const applyW = () => { const room = wrap.clientWidth - 520 - 12; const w = Math.max(420, Math.min(pw, room)); wrap.style.setProperty('--mc-pw', w + 'px'); };
  grip.addEventListener('pointerdown', (e) => {
    const x0 = e.clientX, w0 = parseInt(getComputedStyle(wrap).getPropertyValue('--mc-pw'), 10) || pw;
    grip.classList.add('is-drag'); grip.setPointerCapture(e.pointerId);
    const move = (ev) => { pw = clampW(w0 - (ev.clientX - x0)); applyW(); };
    const up = () => { grip.classList.remove('is-drag'); grip.removeEventListener('pointermove', move); grip.removeEventListener('pointerup', up); try { localStorage.setItem(PW_KEY, String(pw)); } catch (_) { /* ok */ } };
    grip.addEventListener('pointermove', move); grip.addEventListener('pointerup', up);
  });
  grip.addEventListener('dblclick', () => { pw = 800; applyW(); try { localStorage.removeItem(PW_KEY); } catch (_) { /* ok */ } });
  grip.addEventListener('keydown', (e) => { if (e.key === 'ArrowLeft') { pw = clampW(pw + 20); applyW(); } if (e.key === 'ArrowRight') { pw = clampW(pw - 20); applyW(); } });
  if (window.ResizeObserver) new ResizeObserver(applyW).observe(wrap); else window.addEventListener('resize', applyW);
  applyW();

  // ---------- passos ----------
  const secOf = (k) => $(`[data-mc-sec="${k}"]`);
  const paintSteps = () => {
    const steps = STEPS();
    $('[data-mc-steps]').innerHTML = steps.map(([k, label, sub], i) => {
      const on = st.phase === 'msg' && i === st.step, ok = i <= st.done && !on;
      return `<li data-si="${i}"><button type="button" class="mc-step${on ? ' is-on' : ''}${ok ? ' is-done' : ''}" data-go="${i}"${on ? ' aria-current="step"' : ''}><span class="mc-step-n">${ok ? '✓' : i + 1}</span><span class="mc-step-t"><b>${label}</b><small>${ok ? 'Salvo' : sub}</small></span></button></li>`;
    }).join('');
  };
  $('[data-mc-steps]').addEventListener('click', (e) => { const b = e.target.closest('[data-go]'); if (b) go(Number(b.dataset.go)); });
  const paintFoot = () => {
    const steps = STEPS(), last = st.step === steps.length - 1;
    const prev = $('[data-mc-prev]'), next = $('[data-mc-next]');
    if (st.phase === 'conferir') {
      prev.disabled = false; prev.textContent = '← Voltar para a mensagem';
      next.textContent = 'Confirmar envio'; $('[data-mc-foot]').textContent = 'Etapa 3 de 3 · conferir e enviar';
      $('[data-mc-headnext]').textContent = 'Confirmar envio';
      return;
    }
    prev.disabled = st.step === 0; prev.textContent = '← Voltar';
    if (isCamp) $('[data-mc-headnext]').textContent = 'Continuar →';
    next.disabled = st.busy;
    next.textContent = st.step === 0 ? (st.mode === 'ia' ? (st.busy ? 'Escrevendo…' : 'Escrever com a IA →') : 'Começar a escrever →')
      : !last ? 'Salvar e continuar →' : (isCamp ? 'Concluir mensagem →' : 'Guardar na régua');
    $('[data-mc-foot]').textContent = `Passo ${st.step + 1} de ${steps.length} · ${st.savedAt ? 'rascunho ' + st.savedAt.replace(/^rascunho /, '') : 'ainda não salvo'}`;
  };
  const paintSaved = (busy) => {
    const el = $('[data-mc-saved]');
    el.classList.toggle('is-busy', !!busy);
    el.textContent = busy ? 'Salvando…' : (st.savedAt ? `✓ Rascunho ${st.savedAt.replace(/^rascunho /, '')}` : 'Rascunho');
  };
  const paintChannel = () => {
    const m = mail();
    $$('[data-mc-ch]').forEach((b) => b.classList.toggle('is-on', b.dataset.mcCh === st.ch));
    $$('[data-mail-only]').forEach((el) => { el.hidden = !m; });
    $$('[data-mc-wa-only]').forEach((el) => { el.hidden = m; });
    edMail.hidden = !m; edWa.hidden = m;
    $('[data-mc-text-title]').textContent = m ? 'Texto do e-mail' : 'Texto do WhatsApp';
    $('[data-mc-text-hint]').textContent = m ? 'O que você vê aqui é o que a pessoa recebe. Os quadrinhos verdes viram o nome, a cidade ou a fazenda de cada um.' : 'Pular linha não funciona no WhatsApp: a Meta junta tudo num parágrafo, como na prévia.';
    $('[data-mc-iawhat]').textContent = `Conte em poucas palavras. A IA escreve ${m ? 'o assunto, o texto e o botão' : 'a mensagem'}.`;
    $('[data-mc-mailpv]').hidden = !m; $('[data-mc-wapv]').hidden = m; $('[data-mc-dev]').hidden = !m;
    const t = $('[data-mc-test]'); if (t && !m) { t.disabled = true; t.title = 'O teste por WhatsApp ainda não está disponível'; } else if (t && cfg.smtpReady) { t.disabled = false; t.title = ''; }
  };
  const paintModes = () => {
    $$('[data-mc-mode]').forEach((b) => b.setAttribute('aria-checked', String(b.dataset.mcMode === st.mode)));
    $('[data-mc-iabox]').hidden = st.mode !== 'ia';
    $('[data-mc-ideas]').innerHTML = IDEAS.map(([icon, t, sub, intent]) => { const on = st.intent === intent; return `<button type="button" class="mc-idea${on ? ' is-on' : ''}" data-idea="${esc(intent)}"><span class="mc-idea-ic">${icon}</span><span class="mc-idea-t"><b>${t}</b><small>${sub}</small></span><span class="mc-idea-u">${on ? '✓ Escolhido' : 'Usar'}</span></button>`; }).join('');
  };
  $$('[data-mc-mode]').forEach((b) => b.addEventListener('click', () => { st.mode = b.dataset.mcMode; paintModes(); paintFoot(); }));
  $('[data-mc-ideas]').addEventListener('click', (e) => { const b = e.target.closest('[data-idea]'); if (!b) return; st.intent = b.dataset.idea; $('[data-mc-intent]').value = st.intent; paintModes(); });
  $('[data-mc-intent]').addEventListener('input', (e) => { st.intent = e.target.value; });

  const showSec = (k, dir) => {
    $$('[data-mc-sec]').forEach((s) => s.classList.toggle('is-on', s.dataset.mcSec === k));
    const sec = secOf(k);
    A(sec, [{ opacity: 0, transform: `translateX(${dir * 28}px)` }, { opacity: 1, transform: 'none' }], { duration: 300 });
    const f = $('[data-mc-form]'); if (f.scrollTop > 0) f.scrollTop = 0;
  };
  const go = (n, fromNext) => {
    const steps = STEPS();
    n = Math.max(0, Math.min(steps.length - 1, n));
    const dir = st.phase !== 'msg' ? -1 : n > st.step ? 1 : n < st.step ? -1 : 0;
    const prevStep = st.step;
    st.phase = 'msg'; st.step = n; closePop();
    paintSteps(); showSec(steps[n][0], dir); paintFoot(); paintPhase();
    if (fromNext && n > prevStep) A($(`[data-si="${prevStep}"] .mc-step-n`), [{ transform: 'scale(.6)' }, { transform: 'scale(1.18)' }, { transform: 'none' }], { duration: 380 });
  };

  // ---------- salvar ----------
  const hm = () => { const d = new Date(); return String(d.getHours()).padStart(2, '0') + ':' + String(d.getMinutes()).padStart(2, '0'); };
  const saveLocal = () => { try { localStorage.setItem(draftKey, JSON.stringify({ ...payload(), cta: st.cta, dest: st.dest, waLink: st.waLink, at: hm() })); } catch (_) { /* sem espaço */ } };
  const saveDraft = async (quiet) => {
    paintSaved(true);
    try {
      if (isCamp) {
        const r = await post(cfg.urls.save, { ...payload(), confirm: false });
        st.id = r.id; history.replaceState(null, '', `/marketing/campanhas/nova?campanha=${r.id}`);
      } else if (draftKey) saveLocal();
      st.savedAt = 'salvo às ' + hm(); dirty = false;
      st.done = Math.max(st.done, st.step);
      if (!quiet) say(`Rascunho salvo às ${hm()}.`);
      A($('[data-mc-saved]'), [{ opacity: 0, transform: 'translateY(4px)' }, { opacity: 1, transform: 'none' }], { duration: 260 });
      return true;
    } catch (err) { say(err.message, true); return false; }
    finally { paintSaved(false); paintFoot(); }
  };

  // ---------- campanha: para quem, conferir e enviar ----------
  let info = null;
  const paintPhase = () => {
    $$('[data-mc-phase]').forEach((b) => b.classList.toggle('is-on', b.dataset.mcPhase === (st.phase === 'conferir' ? 'conferir' : 'msg')));
  };
  const refreshAudience = async () => {
    if (!isCamp) return;
    try {
      info = await post(cfg.urls.audience, payload());
      const reach = $('[data-mc-reach]');
      ['count', 'held', 'unsubscribed', 'no_contact'].forEach((k) => { $(`[data-k="${k}"]`, reach).textContent = info[k]; });
      $('[data-mc-nocontact]').textContent = mail() ? 'sem e-mail' : 'sem telefone';
      $('[data-r="channel"]').textContent = mail() ? 'E-mail' : 'WhatsApp';
      $('[data-r="when"]').textContent = `${info.when}, no horário em que o produtor lê`;
      $('[data-r="mode"]').textContent = info.real ? 'De verdade' : 'Simulado (ligue o envio real em Configurações de envio)';
      const probs = $('[data-mc-problems]');
      probs.textContent = info.problems.length ? `Antes de confirmar: ${info.problems.join(' ')}` : '';
      probs.hidden = !info.problems.length;
    } catch (err) { say(err.message, true); }
  };
  const toConferir = async (focusName) => {
    if (!isCamp) return;
    st.phase = 'conferir'; closePop(); paintSteps(); showSec('conferir', 1); paintFoot(); paintPhase();
    $$('[data-mc-a]').forEach((el) => { el.value = st.camp[el.dataset.mcA] || ''; });
    refreshAudience();
    if (focusName || !st.camp.name.trim()) setTimeout(() => $('[data-mc-a="name"]').focus(), 60);
  };
  $$('[data-mc-a]').forEach((el) => el.addEventListener(el.tagName === 'SELECT' ? 'change' : 'input', () => {
    st.camp[el.dataset.mcA] = el.value; if (el.dataset.mcA === 'name') $('[data-mc-title]').textContent = el.value.trim() || 'Nova campanha';
    clearTimeout(st.audT); st.audT = setTimeout(refreshAudience, 350);
  }));
  $$('[data-mc-phase]').forEach((b) => b.addEventListener('click', () => { if (b.dataset.mcPhase === 'msg') go(st.step); else toConferir(b.dataset.mcPhase === 'para'); }));
  const confirmSend = async (btn) => {
    if (st.camp.name.trim().length < 3) { say('Dê um nome para a campanha.', true); shake($('[data-mc-a="name"]')); return; }
    if (paintChecks()) { say('Antes de enviar, resolva o que está em vermelho na conferência.', true); return; }
    await refreshAudience();
    if (!info || info.problems.length) return;
    const yes = await (MK.confirm ? MK.confirm({ title: 'Confirmar o envio da campanha?', text: `${info.count} pessoa(s) vão receber ${info.real ? 'de verdade' : '(envio simulado)'}, ${info.when}. Dá para cancelar até sair.`, ok: 'Confirmar envio', tone: 'neutral' }) : Promise.resolve(window.confirm('Confirmar o envio da campanha?')));
    if (!yes) return;
    btn.disabled = true;
    try {
      const r = await post(cfg.urls.save, { ...payload(), confirm: true });
      const done = $('[data-mc-done]'); done.textContent = r.message; done.hidden = false;
      btn.textContent = 'Agendada ✓'; say(r.message);
      setTimeout(() => leave(cfg.urls.back), 1600);
    } catch (err) { say(err.message, true); btn.disabled = false; }
  };

  // ---------- régua: guardar e voltar ----------
  const finishRegua = async (btn) => {
    if (paintChecks()) { say('Resolva o que está em vermelho na conferência antes de guardar na régua.', true); return; }
    if (btn) btn.disabled = true;
    try {
      const p = payload();
      await post(cfg.urls.save, { subject: p.subject, body: p.body, cta_label: p.cta_label, cta_destination: p.cta_destination, design: p.design });
      try { localStorage.removeItem(draftKey); sessionStorage.setItem('mkReturn', 'saved'); } catch (_) { /* ok */ }
      dirty = false; say('Mensagem guardada na régua.');
      setTimeout(() => leave(cfg.urls.back), 350);
    } catch (err) { say(err.message, true); if (btn) btn.disabled = false; }
  };

  // ---------- navegação animada ----------
  const leave = (href) => {
    try { sessionStorage.setItem('mkNav', 'back'); } catch (_) { /* ok */ }
    const a = A(root, [{ opacity: 1, transform: 'none' }, { opacity: 0, transform: 'translateX(48px)' }], { duration: 240, fill: 'forwards', easing: 'cubic-bezier(.4,0,1,1)' });
    const goTo = () => { window.location.href = href; };
    if (a) a.onfinish = goTo; else goTo();
  };
  $('[data-mc-back]').addEventListener('click', async (e) => {
    e.preventDefault();
    if (isCamp && dirty && hasBody()) await saveDraft(true);
    leave(e.currentTarget.getAttribute('href'));
  });

  $('[data-mc-prev]').addEventListener('click', () => { if (st.phase === 'conferir') go(STEPS().length - 1); else go(st.step - 1); });
  $('[data-mc-next]').addEventListener('click', async (e) => {
    const btn = e.currentTarget;
    if (st.phase === 'conferir') { confirmSend(btn); return; }
    const steps = STEPS();
    if (st.step === 0 && st.mode === 'ia') { if (!st.busy) iaWrite(); return; }
    if (st.step === 0) { go(1, true); return; }
    if (st.step < steps.length - 1) { if (await saveDraft(true)) go(st.step + 1, true); return; }
    if (isCamp) { if (await saveDraft(true)) toConferir(); } else finishRegua(btn);
  });
  $('[data-mc-headnext]').addEventListener('click', async (e) => {
    if (isCamp) { if (st.phase === 'conferir') { confirmSend($('[data-mc-next]')); return; } if (await saveDraft(true)) toConferir(); }
    else finishRegua(e.currentTarget);
  });
  $('[data-mc-savetpl]')?.addEventListener('click', async (e) => {
    const b = e.currentTarget;
    if (!hasBody()) { say('Escreva a mensagem antes de salvar como modelo.', true); return; }
    b.disabled = true;
    try {
      if (await saveDraft(true)) {
        const r = await post('/marketing/modelos', { campaign_id: st.id, name: st.camp.name.trim() || autoName() });
        say(r.message + ' Dá para renomear lá.');
        A(b, [{ transform: 'scale(.96)' }, { transform: 'none' }], { duration: 220 });
      }
    } catch (err) { say(err.message, true); }
    b.disabled = false;
  });
  $('[data-mc-test]')?.addEventListener('click', async (e) => {
    const b = e.currentTarget; b.disabled = true;
    try { const r = await post('/marketing/campanhas/teste', payload()); say(r.message); } catch (err) { say(err.message, true); }
    b.disabled = false;
  });
  $$('[data-mc-ch]').forEach((b) => b.addEventListener('click', () => {
    if (b.dataset.mcCh === st.ch) return;
    const body = toStored(cur(), !mail());
    st.ch = b.dataset.mcCh; range = null;
    if (mail()) { if (!edMail.innerHTML.trim()) { edMail.innerHTML = toHTML(body); fixChips(edMail); } }
    else if (!edWa.innerHTML.trim()) edWa.innerHTML = toHTML(body.replace(/^(#{1,2}|\^|->|>)\s+/gm, '').replace(/\*\*(.+?)\*\*/g, '*$1*').replace(/\u200b/g, '').replace(/\\([\s\S])/g, '$1'), true);
    fixChips(cur());
    if (st.ch === 'whatsapp' && !st.cta) st.cta = 'Ver o SiSFarm';
    st.done = hasBody() ? STEPS().length - 1 : -1;
    paintChannel(); go(Math.min(st.step, STEPS().length - 1)); touched();
    A($('[data-mc-pv-in]'), [{ opacity: 0, transform: 'translateY(8px)' }, { opacity: 1, transform: 'none' }], { duration: 300 });
  }));

  root.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    if (!libBd.hidden) { closeLib(); return; }
    if (st.pop) { closePop(); restore(); }
  });

  // ---------- começo ----------
  paintChannel(); paintModes(); paintFields_(); paintFieldPop(); paintLook(); paintCta(); paintSaved(false);
  $('[data-mc-lastcolor]').style.background = st.lastColor;
  go(st.step); schedule(); paintPreview();
  let nav = ''; try { nav = sessionStorage.getItem('mkNav') || ''; sessionStorage.removeItem('mkNav'); } catch (_) { /* ok */ }
  A(root, nav === 'fwd' ? [{ opacity: 0, transform: 'translateX(48px)' }, { opacity: 1, transform: 'none' }] : [{ opacity: 0 }, { opacity: 1 }], { duration: nav === 'fwd' ? 380 : 220 });
})();
