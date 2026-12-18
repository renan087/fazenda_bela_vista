/* SiSGeo · Produção agropecuária (prefixo pr-). Telas na mesma página, escolhidas por data-view (laudos = aba Laudos das Configurações):
   lista (produções do cliente), producao (uma produção: receita e custos, rebanho) e planilhas (Configurações).
   O assistente "Nova produção" tem 4 passos (ano e forma → quantidade → imóveis → conferir) e o resumo fixo à direita;
   a cada informação o servidor refaz a conta (/simular) e nada é gravado sem o "Confirmar produção". */
(() => {
  const root = document.querySelector('[data-pr]');
  const raw = document.querySelector('[data-pr-data]');
  if (!root || !raw) return;
  const csrf = root.dataset.csrf || '';
  const view = root.dataset.view || 'lista';
  let D = JSON.parse(raw.textContent);
  const reduz = () => matchMedia('(prefers-reduced-motion: reduce)').matches;
  const phone = () => matchMedia('(max-width: 639px)').matches;
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const nf = (v, d = 0) => Number(v || 0).toLocaleString('pt-BR', { minimumFractionDigits: d, maximumFractionDigits: d });
  const brl = (v, d = 0) => (v < 0 ? '−' : '') + 'R$ ' + nf(Math.abs(v || 0), d);
  const R = Math.round;
  const I = {
    sobe: 'M3 17l6-6 4 4 8-8M15 7h6v6',
    cal: 'M7 3v3M17 3v3M4 8h16M5 5h14v15H5z',
    lista: 'M8 6h12M8 12h12M8 18h12M4 6h.01M4 12h.01M4 18h.01',
    folha: 'M5 21c0-9 5-15 15-16-1 10-7 15-15 16zM5 21l7-7',
    boi: 'M6 8C4 8 3 6.5 3 5c2 0 3.5.5 4.5 2h9C17.5 5.5 19 5 21 5c0 1.5-1 3-3 3M7 8c0 5 1 8 2 10 .6 1.3 1.7 2 3 2s2.4-.7 3-2c1-2 2-5 2-10',
    broto: 'M12 21V11M12 11C12 7 9 5 5 5c0 4 3 6 7 6ZM12 13c0-3.5 2.5-6 7-6 0 4-3 6-7 6Z',
    mais: 'M12 5v14M5 12h14', menos: 'M5 12h14', x: 'M6 6l12 12M18 6 6 18', ok: 'M20 6 9 17l-5-5', seta: 'm9 6 6 6-6 6', volta: 'm15 6-6 6 6 6',
    baixo: 'm6 9 6 6 6-6', info: 'M12 22a10 10 0 1 0 0-20 10 10 0 0 0 0 20zM12 16v-4M12 8h.01', alerta: 'M12 9v4M12 17h.01M10.3 3.9 1.8 18a2 2 0 0 0 1.7 3h17a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z',
    lapis: 'M12 20h9M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4z', dots: 'M12 6h.01M12 12h.01M12 18h.01', lixo: 'M3 6h18M8 6V4h8v2M6 6l1 14h10l1-14',
    rs: 'M12 3v18M16 7.5c-.8-1.5-2.3-2-4-2-2.2 0-4 1.2-4 3s1.8 2.6 4 3 4 1.2 4 3-1.8 3-4 3c-1.8 0-3.4-.7-4.2-2.2',
    planilha: 'M4 4h16v16H4zM4 10h16M4 15h16M10 4v16', laudo: 'M6 3h9l3 3v15H6zM9 17v-3M12 17v-6M15 17v-4', cfg: 'M12 15a3 3 0 1 0 0-6 3 3 0 0 0 0 6zM19.4 15a1.7 1.7 0 0 0 .3 1.8l.1.1a2 2 0 1 1-2.8 2.8l-.1-.1a1.7 1.7 0 0 0-1.8-.3 1.7 1.7 0 0 0-1 1.5V21a2 2 0 1 1-4 0v-.1A1.7 1.7 0 0 0 9 19.4a1.7 1.7 0 0 0-1.8.3l-.1.1a2 2 0 1 1-2.8-2.8l.1-.1a1.7 1.7 0 0 0 .3-1.8 1.7 1.7 0 0 0-1.5-1H3a2 2 0 1 1 0-4h.1A1.7 1.7 0 0 0 4.6 9a1.7 1.7 0 0 0-.3-1.8l-.1-.1a2 2 0 1 1 2.8-2.8l.1.1a1.7 1.7 0 0 0 1.8.3H9a1.7 1.7 0 0 0 1-1.5V3a2 2 0 1 1 4 0v.1a1.7 1.7 0 0 0 1 1.5 1.7 1.7 0 0 0 1.8-.3l.1-.1a2 2 0 1 1 2.8 2.8l-.1.1a1.7 1.7 0 0 0-.3 1.8V9a1.7 1.7 0 0 0 1.5 1H21a2 2 0 1 1 0 4h-.1a1.7 1.7 0 0 0-1.5 1z',
    doc: 'M14 3H6a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V9zM14 3v6h6M8 13h8M8 17h8', casa: 'M3 10.5 12 3l9 7.5V21H3zM9 21v-6h6v6',
    user: 'M12 12a4 4 0 1 0 0-8 4 4 0 0 0 0 8zM4 21a8 8 0 0 1 16 0', hash: 'M5 9h14M5 15h14M10 3 8 21M16 3l-2 18', rod: 'M4 4h16v16H4zM4 16h16',
    img: 'M4 5h16v14H4zM8 11a2 2 0 1 0 0-4 2 2 0 0 0 0 4zM20 16l-5-5-9 8', lock: 'M6 11h12v9H6zM8 11V8a4 4 0 0 1 8 0v3', mapa: 'M9 4 3 6v14l6-2 6 2 6-2V4l-6 2zM9 4v14M15 6v14',
  };
  const ic = (k, s = 18, w = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${I[k]}"/></svg>`;
  const pl = (n, one, many) => `${nf(n)} ${n === 1 ? one : many}`;
  const toastBox = document.querySelector('[data-pr-toast]');
  let toastT = null;
  const toast = (msg, kind = '') => {
    if (!toastBox) return;
    toastBox.className = 'pr-toast on ' + kind;
    toastBox.textContent = msg;
    clearTimeout(toastT);
    toastT = setTimeout(() => { toastBox.className = 'pr-toast'; }, 3200);
  };
  const post = async (url, fields) => {
    const fd = new FormData();
    fd.append('csrf_token', csrf);
    Object.entries(fields).forEach(([k, v]) => { if (v != null) fd.append(k, typeof v === 'string' ? v : JSON.stringify(v)); });
    let res;
    try {
      res = await fetch(url, { method: 'POST', body: fd, credentials: 'same-origin' });
    } catch (e) {
      return { ok: false, message: 'Sem conexão agora. Confira a internet e tente de novo.' };
    }
    try { return await res.json(); } catch (e) { return { ok: false, message: 'Não consegui fazer isso agora. Tente de novo em alguns minutos.' }; }
  };
  // máscara de decimais: os números entram pela direita (100 → 1,00)
  const maskDec = (input, d) => {
    input.addEventListener('input', () => {
      const dg = input.value.replace(/\D/g, '').replace(/^0+(?=\d)/, '');
      if (!dg) { input.value = ''; return; }
      const v = Number(dg) / 10 ** d;
      input.value = nf(v, d);
    });
  };
  // troca só o que mudou, sem recriar a tela (nada pisca, o foco e a rolagem ficam); data-key diferente recria o bloco
  const morph = (a, b) => {
    const ac = [...a.childNodes], bc = [...b.childNodes];
    bc.forEach((nb, i) => {
      const na = ac[i];
      if (!na) { a.appendChild(nb); return; }
      if (na.nodeType !== nb.nodeType || na.nodeName !== nb.nodeName || (na.nodeType === 1 && na.getAttribute('data-key') !== nb.getAttribute('data-key'))) { a.replaceChild(nb, na); return; }
      if (na.nodeType !== 1) { if (na.nodeValue !== nb.nodeValue) na.nodeValue = nb.nodeValue; return; }
      [...na.attributes].forEach((at) => { if (!nb.hasAttribute(at.name)) na.removeAttribute(at.name); });
      [...nb.attributes].forEach((at) => { if (na.getAttribute(at.name) !== at.value) na.setAttribute(at.name, at.value); });
      if (na.tagName === 'INPUT' || na.tagName === 'TEXTAREA') { if (na !== document.activeElement && na.value !== nb.value) na.value = nb.value; return; }
      morph(na, nb);
    });
    for (let i = ac.length - 1; i >= bc.length; i -= 1) a.removeChild(ac[i]);
  };
  // abas das Configurações do SiSGeo (a mesma lista nas telas daqui e em Contratos)
  const navCfg = (on) => `<nav class="pr-tabs" aria-label="Seções das configurações">${[['contratos', '/sisgeo/configuracoes/contratos', 'doc', 'Contratos'], ['planilhas', '/sisgeo/configuracoes/planilhas', 'planilha', 'Planilhas'], ['rebanho', '/sisgeo/configuracoes/pastos-rebanho', 'boi', 'Pastos e rebanho'], ['valores', '/sisgeo/configuracoes/valor-animais', 'rs', 'Valor dos animais'], ['laudos', '/sisgeo/configuracoes/laudos', 'laudo', 'Laudos'], ['empresa', '/sisgeo/empresa', 'casa', 'Dados da empresa']]
    .map(([k, href, i, t]) => (k === on ? `<span class="on" aria-current="page">${ic(i, 17)}${t}</span>` : `<a href="${href}">${ic(i, 17)}${t}</a>`)).join('')}</nav>`;
  const paint = (el, html) => { const t = document.createElement(el.tagName); t.innerHTML = html; morph(el, t); };
  const parseDec = (s) => { const t = String(s || '').replace(/\./g, '').replace(',', '.'); const v = parseFloat(t); return isFinite(v) ? v : null; };
  // o que falta no cadastro: primeiro a unidade da produção, depois os outros grupos obrigatórios
  const porTabela = (sim) => {
    if (!sim || !sim.tabela || sim.fora_do_pasto) return false;
    const on = sim.imoveis.filter((v) => v.on && !v.sem_analise);
    const alvo = on.length ? on : sim.imoveis.filter((v) => !v.sem_analise);
    return alvo.length > 0 && alvo.every((v) => v.tabela);
  };
  const cadFalta = (sim, f) => {
    if (!sim) return null;
    if (sim.falta_unidade) return { curto: 'Faltam ' + pl(sim.falta_unidade, f.unit, f.units), t: `Faltam ${pl(sim.falta_unidade, f.unit, f.units)} no cadastro` };
    const c = (sim.cadastro || []).find((x) => x.obrigatorio && !x.ok);
    if (!c) return null;
    const n = c.pede - c.tem;
    return { curto: 'Faltam ' + nf(n) + ' animais', t: `Faltam ${nf(n)} ${c.t.charAt(0).toLowerCase() + c.t.slice(1)} no cadastro` };
  };
  const cabs = (n) => (n > 0 && n < 1 ? nf(n, 1) + ' cabeça' : pl(n, 'cabeça', 'cabeças'));
  const situ = (obtida) => `<span class="pr-st ${obtida ? '' : 'az'}">${obtida ? 'Obtida' : 'Prevista'}</span>`;
  const cid = D.client ? D.client.id : null;
  const base = cid ? `/sisgeo/clientes/${cid}/producao` : '';

  // fecha menus e popovers ao clicar fora ou com Esc
  document.addEventListener('click', (e) => {
    document.querySelectorAll('[data-pr-menu].on').forEach((m) => { if (!m.contains(e.target)) { m.classList.remove('on'); m.querySelector('[aria-expanded]')?.setAttribute('aria-expanded', 'false'); } });
  });
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    const open = document.querySelector('[data-pr-menu].on');
    if (open) { open.classList.remove('on'); return; }
    const modal = document.querySelector('.pr-ov.on');
    if (modal) modal.dispatchEvent(new CustomEvent('pr-close'));
  });

  // ------------------------------------------------------------------ janela central (modal)
  const openModal = (html, cls = '') => {
    const ov = document.createElement('div');
    ov.className = 'pr-ov';
    ov.innerHTML = `<div class="pr-mo ${cls}" role="dialog" aria-modal="true">${html}</div>`;
    document.body.appendChild(ov);
    document.body.classList.add('pr-trava');
    requestAnimationFrame(() => ov.classList.add('on'));
    const close = () => {
      ov.classList.remove('on');
      document.body.classList.remove('pr-trava');
      setTimeout(() => ov.remove(), reduz() ? 0 : 200);
    };
    ov.addEventListener('pr-close', close);
    ov.addEventListener('mousedown', (e) => { if (e.target === ov) close(); });
    ov.querySelectorAll('[data-pr-x]').forEach((b) => b.addEventListener('click', close));
    return { ov, mo: ov.firstElementChild, close };
  };
  const confirmBox = (title, text, okLabel, danger) => new Promise((resolve) => {
    const m = openModal(`<div class="pr-mh"><div><h2>${esc(title)}</h2></div><button type="button" class="pr-ib" data-pr-x aria-label="Fechar">${ic('x', 20)}</button></div>
      <div class="pr-mb"><p class="pr-tx">${esc(text)}</p></div>
      <div class="pr-mf"><button type="button" class="pr-btn" data-pr-x>Cancelar</button><button type="button" class="pr-btn ${danger ? 'is-danger' : 'is-primary'}" data-ok>${esc(okLabel)}</button></div>`, 'sm');
    let done = false;
    m.mo.querySelector('[data-ok]').addEventListener('click', () => { done = true; m.close(); resolve(true); });
    m.ov.addEventListener('pr-close', () => { if (!done) resolve(false); });
    m.mo.querySelector('[data-ok]').focus();
  });

  // ------------------------------------------------------------------ planilha aberta (lida na produção e nas Configurações)
  const planilhaHtml = (p, extra = '') => {
    const lin = (l) => l.map((r) => `<li><span><b>${esc(r.t)}</b><small>${r.un === 'L' ? nf(r.q, 0) + ' litros' : nf(r.q, 2) + (r.un === '@' ? ' @' : ' cab')} por ${esc(p.unit)}${r.preco != null ? ' · ' + brl(r.preco, 2) : ' · <i class="pr-falta">falta o preço</i>'}</small></span><em>${brl(r.total, 2)}</em></li>`).join('');
    const cus = p.custos.map((g) => `<section class="pr-cf"><header><h3>${esc(g.t)}</h3><b>${brl(g.total, 2)}</b></header><ul class="pr-li">${g.linhas.map((r) => `<li><span><b>${esc(r.t)}</b><small>${esc(r.q)}${r.preco != null ? ' · ' + brl(r.preco, 2) : ''}</small></span><em>${brl(r.total, 2)}</em></li>`).join('')}</ul></section>`).join('');
    return `<div class="pr-kp3"><div><small>Receita por ${esc(p.unit)}</small><b>${brl(p.receita)}</b></div><div><small>Custo por ${esc(p.unit)}</small><b>${brl(p.custo)}</b></div><div class="lq"><small>Líquida por ${esc(p.unit)}</small><b class="${p.liquida < 0 ? 'ng' : ''}">${brl(p.liquida)}</b></div></div>
      ${p.faltam.length ? `<p class="pr-av w">${ic('alerta', 16, 2)}<span>Falta o preço de ${esc(p.faltam.join(', '))}. A conta fica incompleta até ele ser preenchido.</span></p>` : ''}
      <section class="pr-cf"><header><h3>Produção por ${esc(p.unit)} no ano</h3><small>Rebanho de 100 ${esc(p.unit)}s, dividido por 100</small></header><ul class="pr-li">${lin(p.linhas)}</ul></section>
      ${cus}${extra}`;
  };

  // ------------------------------------------------------------------ assistente: nova produção ou editar
  const W = (() => {
    let S = null;
    let sim = null;
    let m = null;
    let timer = null;
    let seq = 0;
    const F = () => D.wizard.forms;
    const formOf = (k) => F().find((f) => f.key === k);
    const anoAtual = () => D.wizard.ano_atual;
    // forma de exploração a partir da atividade e das fases
    const deduz = (atv, fs, sx, lc) => {
      if (atv === 'leite') return 'leite';
      if (atv === 'repr') return 'repr';
      if (!fs) return null;
      if (fs === 'c') return 'cria';
      if (fs === 'cr') return 'cr';
      if (fs === 'cre' || fs === 'ce') return sx === 'f' ? 'ccv' : 'cc';
      if (fs === 'r') return 'rec';
      if (fs === 're') return sx === 'f' ? 'ref' : 're';
      if (fs === 'e') return sx === 'f' ? 'engf' : lc === 'conf' ? 'conf' : 'eng';
      return null;
    };
    const fromForm = (k) => {
      const f = formOf(k);
      if (!f) return { atv: 'corte', fs: 'cre', sx: 'm', lc: 'pasto' };
      return { atv: f.activity, fs: f.phases === 're' && f.sex === 'f' ? 're' : f.phases, sx: f.sex, lc: f.place };
    };
    const payload = () => ({ ano: S.ano, forma: S.forma, quantidade: S.n, inicio: S.ini, fim: S.fim, imoveis: S.imoveis, nivel: S.nv || 'm', mao_obra: S.mo || 'fam', sistema: S.sis || 'ext', tradicional: !!S.trad });
    const refresh = () => {
      clearTimeout(timer);
      timer = setTimeout(async () => {
        const my = ++seq;
        const r = await post(`${base}/simular`, { dados: payload(), producao: S.id ? String(S.id) : null });
        if (my !== seq) return;
        if (!r.ok) { toast(r.message || 'Não consegui refazer a conta.', 'er'); return; }
        sim = r.sim;
        render();
      }, 180);
    };
    const set = (patch, now) => { Object.assign(S, patch); render(); if (now !== false) refresh(); };

    // ---- passos
    const passo1 = () => {
      const anos = D.wizard.anos.map((a) => `<button type="button" role="radio" aria-checked="${a === S.ano}" class="${a === S.ano ? 'on' : ''}" data-ano="${a}">${a}</button>`).join('');
      const obt = S.ano < anoAtual();
      const curto = (d) => (d.slice(6) === String(S.ano) && S.ini.slice(6) === S.fim.slice(6) ? d.slice(0, 5) : d);
      const atv = [['corte', 'Gado de corte'], ['leite', 'Leite'], ['repr', 'Reprodutores']].map(([k, t]) => `<button type="button" role="radio" aria-checked="${S.atv === k}" class="${S.atv === k ? 'on' : ''}" data-atv="${k}">${t}</button>`).join('');
      const fases = [['c', 'Cria'], ['r', 'Recria'], ['e', 'Engorda']]
        .map(([k, t]) => { const on = S.fs.includes(k); return `<button type="button" role="checkbox" aria-checked="${on}" class="${on ? 'on' : ''}" data-fase="${k}"><span class="pr-fk">${on ? ic('ok', 14, 3) : ''}</span>${t}</button>`; }).join('');
      const temSx = S.atv === 'corte' && S.fs && !S.fs.includes('c') && S.fs !== 'r';
      const temLc = S.atv === 'corte' && S.fs === 'e' && S.sx === 'm';
      const temPr = S.atv === 'corte' && S.fs === 'cre';
      const seg = (attr, cur, ops, lb) => `<div class="pr-seg" role="radiogroup" aria-label="${lb}">${ops.map(([k, t]) => `<button type="button" role="radio" aria-checked="${cur === k}" class="${cur === k ? 'on' : ''}" data-${attr}="${k}">${t}</button>`).join('')}</div>`;
      const opc = temPr ? seg('sx', S.sx, [['m', 'Boi gordo'], ['f', 'Vacas para cria']], 'Produto principal')
        : temLc ? seg('lc', S.lc, [['pasto', 'No pasto'], ['conf', 'No confinamento']], 'Onde engorda') : '';
      const sx = temSx ? seg('sx', S.sx, [['m', 'Machos'], ['f', 'Fêmeas']], 'Animais') : '';
      const f = formOf(S.forma);
      const res = f ? `<div class="pr-fxr"><span class="ib">${ic('boi', 20, 2)}</span><div><b>${esc(f.t)}</b><span>Você informa ${esc(f.units)} · produto principal: ${esc(f.product.toLowerCase())}</span></div>${sx || opc ? `<div class="pr-fxo">${sx}${opc}</div>` : ''}</div>`
        : `<div class="pr-fxr fw" role="status"><span class="ib">${ic('alerta', 20, 2)}</span><div><b>Marque ao menos uma fase</b><span>Por exemplo: só Cria, Recria e engorda, ou Cria, recria e engorda.</span></div></div>`;
      return `<section class="pr-ws"><h4>Ano da produção<em class="pr-st ${obt ? '' : 'az'}">${obt ? 'Obtida' : 'Prevista'}</em></h4>
        <div class="pr-ay"><div class="pr-chips" role="radiogroup" aria-label="Ano da produção">${anos}</div>
        <span class="pr-cyl">Ciclo ${esc(curto(S.ini))} a ${esc(S.fim)}${S.cyc ? '' : `<button type="button" class="pr-lk" data-cyc aria-expanded="false">${ic('lapis', 14, 2)}Alterar</button>`}</span></div>
        ${S.cyc ? `<div class="pr-cy">Ciclo de <input class="pr-in dd" data-ini aria-label="Início do ciclo" value="${esc(S.ini)}" inputmode="numeric" maxlength="10"> a <input class="pr-in dd" data-fim aria-label="Fim do ciclo e da comercialização" value="${esc(S.fim)}" inputmode="numeric" maxlength="10"><span style="flex:1"></span><button type="button" class="pr-lk" data-cyc aria-expanded="true">Pronto</button></div>` : ''}</section>
        <hr class="pr-hr">
        <section class="pr-ws"><h4>O que o produtor faz</h4><div class="pr-seg pr-atv" role="radiogroup" aria-label="Atividade">${atv}</div>
        ${S.atv === 'corte' ? `<div class="pr-fz" role="group" aria-label="Fases que o produtor faz">${fases}</div>` : ''}
        ${res}</section>
        ${sisHtml(f)}`;
    };
    // sistema de exploração: define a lotação do pasto (tabela de apascentamento da empresa)
    const sisHtml = (f) => {
      if (!f) return '';
      const hd = '<hr class="pr-hr"><section class="pr-ws"><h4>Sistema de exploração<small>Define a lotação do pasto</small></h4>';
      if (f.place === 'conf') return `${hd}<p class="pr-nt">${ic('info', 14, 2)}<span>Confinamento: o gado fica no cocho e não entra na conta dos pastos.</span></p></section>`;
      const ops = [['ext', 'Extensivo', 'Só pasto e sal'], ['semi', 'Semi-intensivo', 'Pasto com suplemento'], ['int', 'Intensivo', 'Pasto adubado ou rotacionado, suplemento o ano todo']]
        .map(([k, t, d]) => { const on = (S.sis || 'ext') === k; return `<button type="button" role="radio" aria-checked="${on}" class="${on ? 'on' : ''}" data-sis="${k}"><b>${t}</b><small>${d}</small></button>`; }).join('');
      return `${hd}<div class="pr-sis" role="radiogroup" aria-label="Sistema de exploração">${ops}</div></section>`;
    };
    // cliente tradicional (plantel mínimo): fica no Conferir, junto do cadastro de semoventes
    const tradHtml = () => `<button type="button" role="switch" aria-checked="${!!S.trad}" class="pr-swr" data-trad><span><b>Cliente tradicional</b><small>Com histórico de operações rurais: dispensa os grupos marcados com * no plantel mínimo</small></span><i class="pr-sw ${S.trad ? 'on' : ''}" aria-hidden="true"></i></button>`;
    // nível da planilha (baixa, média, alta) e mão de obra (familiar ou contratada)
    const nivelHtml = (f) => {
      const md = sim && sim.modelo;
      if (!md) return '';
      const nv = S.nv || 'm', mo = S.mo || 'fam';
      const cards = md.niveis.map((v) => `<button type="button" role="radio" aria-checked="${v.k === nv}" class="${v.k === nv ? 'on' : ''}" data-nv="${v.k}" title="${esc(v.s)}"><span class="pr-nvh"><i></i><b>${esc(v.t.replace(/ tecnologia$/i, ''))}</b></span><small>${esc(v.l)}</small><span class="pr-nvr"><b class="${v.liquida < 0 ? 'ng' : ''}">${brl(v.liquida)}</b> líquidos por ${esc(f.unit)} no ano</span></button>`).join('');
      const quem = md.ordenhador ? 'ordenhador' : 'vaqueiro';
      const mos = [['fam', 'Familiar'], ['con', 'Contratada']].map(([k, t]) => `<button type="button" role="radio" aria-checked="${mo === k}" class="${mo === k ? 'on' : ''}" data-mo="${k}">${t}</button>`).join('');
      const tx = mo === 'con' ? `Entra o salário do ${quem}: <b>${brl(md.salario)}</b> no ano.` : `Sem salário fixo: economia de <b>${brl(md.salario)}</b> no ano. As diárias eventuais continuam.`;
      return `<hr class="pr-hr"><section class="pr-ws pr-nvs"><h4>Nível de tecnologia<small>Modelos da planilha</small></h4><div class="pr-nvg" role="radiogroup" aria-label="Nível de tecnologia">${cards}</div></section>
        <section class="pr-ws"><h4>Mão de obra</h4><div class="pr-mob"><div class="pr-seg" role="radiogroup" aria-label="Mão de obra">${mos}</div><p>${tx}</p></div></section>`;
    };
    // rebanho que a produção forma: base da receita; a UA só aparece quando a área sai da forragem
    const rebHtml = () => {
      const reb = sim && sim.rebanho, md = sim && sim.modelo;
      if (!reb) return '';
      const comUa = !sim.fora_do_pasto && !porTabela(sim);
      const ix = md ? `<div class="pr-rbx">${md.indices.map(([t, v]) => `<span>${esc(t)} <b>${esc(v)}</b></span>`).join('')}</div>` : '';
      const lin = reb.cats.map((c) => `<tr><td>${esc(c.t)}</td><td>${nf(c.q)} cab${comUa ? ' · ' + nf(c.ua, 1) + ' UA' : ''}</td></tr>`).join('');
      return `<hr class="pr-hr"><details class="pr-rbk" data-rb ${S.rb ? 'open' : ''}><summary>${ic('boi', 18, 2)}<span><b>Rebanho que a produção forma</b><small>Base da receita: o que a produção vende sai deste rebanho</small></span><em>${nf(reb.cabecas)} cabeças</em>${ic('baixo', 18, 2.2)}</summary>
        ${ix}<table class="pr-rbt"><tbody>${lin}<tr class="tt"><td>Total</td><td>${nf(reb.cabecas)} cab${comUa ? ' · ' + nf(reb.ua) + ' UA' : ''}</td></tr></tbody></table></details>`;
    };
    const passo2 = () => {
      const f = formOf(S.forma);
      const cu = sim && sim.cadastro_unidade;
      let selo = '';
      if (cu) selo = cu.livres >= (S.n || 0) ? `<span class="pr-qok">${ic('ok', 13, 3)}${nf(cu.livres)} livres no cadastro</span>` : `<span class="pr-qok w">Faltam ${esc(pl((S.n || 0) - cu.livres, f.unit, f.units))} no cadastro</span>`;
      const sub = cu && cu.usadas ? `${nf(cu.usadas)} já estão em outras produções de ${S.ano}.` : 'A produção inteira sai dessa quantidade.';
      return `<section class="pr-ws"><h4><label for="pr-qn">Quantas ${esc(f.units)} na produção?</label></h4>
        <div class="pr-q2"><div class="pr-nb"><button type="button" class="pr-ib" data-menos aria-label="Menos 1">${ic('menos', 18, 2.4)}</button><input id="pr-qn" class="pr-in" inputmode="numeric" value="${S.n || ''}" data-qtd aria-label="Quantidade de ${esc(f.units)}"><button type="button" class="pr-ib" data-mais aria-label="Mais 1">${ic('mais', 18, 2.4)}</button></div>
        <div class="pr-qt"><b>${esc(f.inform.charAt(0).toUpperCase() + f.inform.slice(1))}</b><small>${sub}</small>${selo}</div></div></section>
        ${nivelHtml(f)}
        ${rebHtml()}`;
    };
    const passo3 = () => {
      if (!sim) return '<p class="pr-tx">Calculando…</p>';
      if (!sim.imoveis.length) return `<div class="pr-vz">${ic('casa', 28, 1.8)}<b>O cliente ainda não tem imóvel</b><span>Cadastre um imóvel do cliente para marcar onde a produção acontece.</span><a class="pr-btn" href="/sisgeo/imoveis/novo?cliente=${cid}">${ic('mais', 17, 2.2)}Novo imóvel</a></div>`;
      const conf = sim.fora_do_pasto;
      const rows = sim.imoveis.map((v) => {
        const base = v.pasto || 0;
        const wO = base ? Math.min(100, (v.outras_ha || 0) / base * 100) : 0, wE = base && v.on ? Math.min(100 - wO, (v.ha || 0) / base * 100) : 0;
        const cap = v.sem_analise ? `<small class="pr-i3s">Sem análise de uso do solo: faça a análise para saber o pasto.</small>`
          : conf ? `<small class="pr-i3s">${nf(v.pasto, 1)} ha de pasto · o confinamento não usa o pasto</small>`
            : `<small class="pr-i3s"><span><b>${nf(v.livre_ha, 1)} ha livres</b> de ${nf(v.pasto, 1)} ha${v.outras_ha > 0.05 ? ` · outras produções usam ${nf(v.outras_ha, 1)} ha` : ''}</span></small><span class="pr-i3b" aria-hidden="true"><i class="o" style="width:${wO}%"></i><i class="e${v.cheio ? ' r' : ''}" style="width:${wE}%"></i></span>`;
        const usa = v.on && !v.sem_analise && !conf;
        return `<div class="pr-i3 ${v.on ? 'on' : ''}"><button type="button" role="checkbox" aria-checked="${v.on}" class="pr-ck" data-im="${v.id}" aria-label="Usar ${esc(v.t)}"><span>${v.on ? ic('ok', 14, 3) : ''}</span></button>
          <span class="pr-i3n"><b>${esc(v.t)}${v.animais ? `<em class="pr-i3t">${esc(pl(v.animais, 'bovino', 'bovinos'))}</em>` : ''}</b>${v.mun ? `<small>${esc(v.mun)}</small>` : ''}</span>
          <span class="pr-i3c">${cap}</span>
          <label class="pr-i3h"><span class="pr-hw"><input class="pr-in" data-ha="${v.id}" inputmode="numeric" value="${usa ? nf(v.ha, 2) : ''}" ${usa ? '' : 'disabled'} aria-label="Área usada em hectares em ${esc(v.t)}"><em>ha</em></span>${v.sugerido && v.on ? '<span class="pr-sug">Sugerido</span>' : ''}</label></div>`;
      }).join('');
      const r = sim.imoveis_resumo;
      const nvp = (sim.nivel_pasto || []).length ? `<p class="pr-nva">${ic('info', 16, 2)}<span><b>A planilha é de alta tecnologia, mas o pasto ${sim.nivel_pasto.length === 1 ? 'da ' + esc(sim.nivel_pasto[0]) + ' está' : 'de ' + esc(sim.nivel_pasto.join(' e ')) + ' estão'} como extensivo e sem adubação.</b> A planilha já conta o custo do suplemento. Se o produtor também aduba o pasto ou faz pastejo rotacionado, ajuste na Capacidade dos pastos: a lotação sobe. O nível da planilha não muda a lotação sozinho.<br><a href="/sisgeo/clientes/${cid}/capacidade">Ajustar os pastos do imóvel</a></span></p>` : '';
      return `${conf ? '' : needBox(r, formOf(S.forma), sim)}<section class="pr-ws"><h4>Onde ficam os animais<small>Área usada em cada imóvel</small></h4><div class="pr-i3l">${rows}</div></section>${nvp}`;
    };
    // faixa do topo do passo Imóveis: quanto a produção precisa, se cabe e quanto já está marcado
    const needBox = (r, f, sim) => {
      if (!sim.rebanho || !sim.rebanho.ua) return '';
      const tab = porTabela(sim);
      if (!tab && !r.uaha) return `<div class="pr-need w"><div class="pr-nt"><i>!</i><div><b>Sem análise de pasto nos imóveis</b><small>Faça a análise de uso do solo do imóvel para saber quantos hectares ${esc(pl(S.n, f.unit, f.units))} precisam.</small></div></div></div>`;
      const prec = tab ? sim.tabela.precisa_ha : r.precisa_ha;
      const conta = tab ? `${nf(sim.tabela.ha, 2)} ha por ${esc(f.unit)} · sistema ${esc(sim.tabela.sistema.toLowerCase())}` : `${nf(sim.rebanho.ua)} UA · ${nf(r.uaha, 2)} UA por ha nos pastos`;
      const falta = r.n && (tab ? r.falta_ha > 0.05 : r.falta_ua > 0.01);
      const menos = r.max_n > 0 ? ` ou diminua para ${pl(r.max_n, f.unit, f.units)}` : '';
      const [cls, icn, t, sub] = !r.n ? ['w', '!', 'Marque ao menos um imóvel', 'Escolha onde os animais vão ficar.']
        : falta ? ['r', '!', `Faltam ${nf(r.falta_ha, 1)} ha de pasto`, `Marque outro imóvel${menos}.`]
          : ['', ic('ok', 15, 3), 'O pasto é suficiente', `Os imóveis marcados têm ${nf(r.livre_ha, 1)} ha livres · ${r.sobra_ha > 0.05 ? `sobram ${nf(r.sobra_ha, 1)} ha` : 'a produção usa todo o pasto livre'}`];
      const marc = r.n ? Math.min(prec || 0, r.livre_ha || 0) : 0;
      const pct = prec ? Math.min(100, marc / prec * 100) : 0;
      return `<div class="pr-need ${cls}" role="status"><div class="pr-nt"><i>${icn}</i><div><b>${t}</b><small>${sub}</small></div><em>${nf(prec, 1)} ha <small>precisa</small></em></div>
        <span class="pr-nb2" aria-hidden="true"><i style="width:${pct}%"></i></span><div class="pr-nl"><span>${nf(marc, 1)} de ${nf(prec, 1)} ha nos imóveis marcados</span><span>${conta}</span></div></div>`;
    };
    // imóveis marcados (ou, sem marca, todos) pela tabela da empresa: a conta é só em hectares, como na tabela de apascentamento

    const passo4 = () => {
      if (!sim || !sim.receita) return '<p class="pr-tx">Calculando…</p>';
      const f = formOf(S.forma);
      const rc = sim.receita;
      const r = sim.imoveis_resumo;
      const on = sim.imoveis.filter((v) => v.on);
      const nomes = esc(on.map((v) => v.t).join(', '));
      const row = (ok, t, s, em = '') => `<div class="${ok ? '' : 'aw'}"><i>${ok ? ic('ok', 14, 3) : '!'}</i><b>${t}</b><span>${s}</span>${em}</div>`;
      const pasto = sim.fora_do_pasto ? row(true, 'Pasto', 'Confinamento: não entra na conta dos pastos.')
        : porTabela(sim) ? (sim.cabe ? row(true, 'Pasto', `${nomes} · usa ${nf(sim.tabela.precisa_ha, 1)} de ${nf(r.livre_ha, 1)} ha livres`) : row(false, 'Pasto', `Precisa de ${nf(sim.tabela.precisa_ha, 1)} ha e há ${nf(r.livre_ha, 1)} ha livres · faltam ${nf(r.falta_ha, 1)} ha`))
          : sim.cabe ? row(true, 'Pasto', `${nomes} · ${nf(sim.rebanho.ua)} UA em ${nf(r.ha, 1)} ha · sobram ${nf(Math.max(0, r.livre_ua - sim.rebanho.ua))} UA`) : row(false, 'Pasto', r.precisa_ha ? `Precisa de ${nf(r.precisa_ha, 1)} ha e há ${nf(r.livre_ha, 1)} ha livres · faltam ${nf(r.falta_ha, 1)} ha` : `Precisa de ${nf(sim.rebanho.ua)} UA e há ${nf(r.livre_ua)} UA livres`);
      const cf = cadFalta(sim, f);
      const cad = cf ? row(false, 'Cadastro', esc(cf.t), '<em>Não impede de gravar</em>') : row(true, 'Cadastro', 'Os animais da produção estão no cadastro de semoventes.');
      const lin = rc.linhas.map((l) => `<div class="${l.principal ? 'pri' : ''}"><span><b>${esc(l.t)}</b><small>${l.un === 'L' ? nf(l.qtd) + ' litros' : cabs(l.cab) + (l.un === '@' ? ' · ' + nf(l.qtd) + ' arrobas' : '')}${l.preco != null ? ' · ' + brl(l.preco, 2) + ' cada' : ''}</small></span><em>${brl(l.total)}</em></div>`).join('');
      const cadSec = sim.cadastro && sim.cadastro.length ? `<div class="pr-cg cad">${sim.cadastro.map((c) => `<div><span><b>${esc(c.t)}</b><span class="pr-tg ${c.obrigatorio ? '' : 'tr'}">${c.obrigatorio ? 'obrigatório' : c.dispensado ? 'dispensado' : 'recomendado'}</span></span><em class="pr-pi ${c.ok ? '' : c.obrigatorio ? 'r' : 'w'}">${nf(c.tem)} / ${nf(c.pede)}</em></div>`).join('')}</div>` : '';
      return `<div class="pr-c4">${pasto}${cad}</div>
        ${rc.faltam.length ? `<p class="pr-av w">${ic('alerta', 16, 2)}<span>Falta o preço de ${esc(rc.faltam.join(', '))} nas planilhas. A receita fica incompleta até ele ser preenchido em Configurações.</span></p>` : ''}
        <section class="pr-ws"><h4>Receita bruta<small>Preços de ${esc(rc.ref)}</small></h4><div class="pr-c4r">${lin}<div class="tt"><span>Total</span><em>${brl(rc.bruta)}</em></div></div></section>
        <section class="pr-ws"><h4>Cadastro de semoventes<small>no cadastro / pede a produção</small></h4>${cadSec}${tradHtml()}</section>`;
    };
    const resumo = () => {
      const f = formOf(S.forma);
      const obt = S.ano < anoAtual();
      const n = S.n > 0 && f;
      const r = sim && sim.imoveis_resumo;
      const rc = sim && sim.receita;
      const tem = !!(rc && n);
      const chip = (c, t) => `<span class="pr-r5c ${c}">${t}</span>`;
      const it = (icn, lb, val, ch = '', mt = false) => `<div class="pr-r5i ${mt ? 'mt' : ''}"><i>${ic(icn, 16, 2)}</i><span><small>${lb}</small><b>${val}</b></span>${ch}</div>`;
      const im3 = r && r.n && S.passo >= 3;
      const pasto = !n || !im3 ? it('folha', 'Pastos', '—', '', true)
        : sim.fora_do_pasto ? it('folha', 'Pastos', 'Fora do pasto', chip('k', 'Confinamento'))
          : sim.cabe ? it('folha', 'Pastos', porTabela(sim) ? `${nf(sim.tabela.precisa_ha, 1)} de ${nf(r.livre_ha, 1)} ha` : `${nf(sim.rebanho.ua)} UA em ${nf(r.ha, 1)} ha`, chip('k', ic('ok', 11, 3) + ' Cabe'))
            : it('folha', 'Pastos', `${nf(r.livre_ha, 1)} ha livres`, chip('r', r.falta_ha ? `Faltam ${nf(r.falta_ha, 1)} ha` : 'Falta pasto'));
      const cf = n && sim ? cadFalta(sim, f) : null;
      const cad = !n || !sim || sim.falta_unidade == null ? it('doc', 'Cadastro', '—', '', true) : cf ? it('doc', 'Cadastro', 'Faltam animais', chip('w', esc(cf.curto))) : it('doc', 'Cadastro', 'Confere', chip('k', ic('ok', 11, 3) + ' Ok'));
      const outras = sim && sim.outras && sim.outras.length ? it('lista', 'Outras no ano', sim.outras.length === 1 ? '1 produção' : sim.outras.length + ' produções') : '';
      const done = (S.forma ? 1 : 0) + (n ? 1 : 0) + (im3 && (sim.cabe || sim.fora_do_pasto) ? 1 : 0) + (S.passo === 4 ? 1 : 0);
      const bruta = tem ? rc.bruta : 0, custo = tem ? rc.custo : 0;
      const pc = bruta > 0 ? Math.max(0, Math.min(100, custo / bruta * 100)) : 0;
      const mg = bruta > 0 ? Math.round(rc.liquida / bruta * 100) : 0;
      const hero = `<div class="pr-r5h ${tem ? (rc.liquida < 0 ? 'ng' : '') : 'mt'}"><small>Receita líquida ${obt ? 'obtida' : 'prevista'}</small><b>${tem ? brl(rc.liquida) : '—'}</b>${tem ? `<span class="mg">Margem de ${mg}%</span>` : ''}
        <span class="pr-r5b" aria-hidden="true"><i class="c" style="width:${tem ? pc : 0}%"></i><i class="l" style="width:${tem ? 100 - pc : 0}%"></i></span>
        <div class="pr-r5l"><span><i class="c"></i>Custo ${tem ? brl(custo) : '—'}</span><span><i class="l"></i>Bruta ${tem ? brl(bruta) : '—'}</span></div></div>`;
      const trilha = [0, 1, 2, 3].map((k) => `<i class="${k < done ? 'on' : ''}"></i>`).join('');
      return `${hero}<div class="pr-r5p"><span>${done} de 4 passos</span><span class="tr" aria-hidden="true">${trilha}</span></div>
        <div class="pr-r5k">${it('cal', 'Ano', String(S.ano), chip(obt ? 'k' : 'az', obt ? 'Obtida' : 'Prevista'))}
        ${f ? it('boi', 'Forma', esc(f.t)) : it('boi', 'Forma', 'Falta escolher', '', true)}${outras}
        ${sim && sim.modelo ? it('planilha', 'Planilha', esc(sim.modelo.curto)) : it('planilha', 'Planilha', '—', '', true)}
        ${n ? it('boi', 'Quantidade', pl(S.n, f.unit, f.units)) : it('boi', 'Quantidade', 'Informe no passo 2', '', true)}
        ${im3 ? it('casa', 'Imóveis', `${esc(sim.imoveis.filter((v) => v.on).map((v) => v.t).join(', '))}${sim.fora_do_pasto ? '' : ' · ' + nf(r.ha, 1) + ' ha'}`) : it('casa', 'Imóveis', 'Falta escolher', '', true)}
        ${pasto}${cad}</div>
        ${tem ? `<p class="pr-r5f">${ic('info', 13, 2)}<span>Planilha ${esc(f.t.toLowerCase())}${sim.modelo ? ' · ' + esc(sim.modelo.t.toLowerCase()) : ''} · preços de ${esc(rc.ref)}. Valores estimados.</span></p>` : ''}`;
    };
    const subs = ['Escolha o ano e como o gado é explorado.', 'A produção sai da quantidade da unidade.', 'Escolha onde a produção acontece.', 'Confira antes de gravar. Nada é gravado sem confirmar.'];
    const podeSeguir = () => {
      if (S.passo === 1) return !!S.forma;
      if (S.passo === 2) return S.n > 0;
      if (S.passo === 3) return !!(sim && sim.imoveis_resumo && sim.imoveis_resumo.n);
      return !!(sim && sim.receita) && !S.busy;
    };
    const render = () => {
      if (!m) return;
      const body = [passo1, passo2, passo3, passo4][S.passo - 1]();
      const stp = ['Ano e forma', 'Quantidade', 'Imóveis', 'Conferir'].map((t, i) => `<li class="${i + 1 === S.passo ? 'on' : i + 1 < S.passo ? 'ok' : ''}">${t}</li>`).join('');
      const ok = podeSeguir();
      const rc = sim && sim.receita;
      const nota = '', notaHa = '';
      paint(m.mo, `<div class="pr-mh"><div><h2>${S.id ? 'Editar produção' : 'Nova produção'} · pecuária</h2><p>${subs[S.passo - 1]}</p></div><button type="button" class="pr-ib" data-pr-x aria-label="Fechar">${ic('x', 20)}</button></div>
        <ol class="pr-stp" aria-label="Passos">${stp}</ol>
        <div class="pr-wg"><div class="pr-wc" data-key="p${S.passo}">${body}</div><aside class="pr-rs ${S.rsm ? 'aberto' : ''}" aria-label="Resumo da produção" aria-live="polite">${resumo()}</aside></div>
        <div class="pr-rsm"><span>Receita líquida <b>${rc && S.n > 0 && S.forma ? brl(rc.liquida) : '—'}</b></span><button type="button" class="pr-btn sm" data-rsm>${S.rsm ? 'Fechar resumo' : 'Ver resumo'}</button></div>
        <div class="pr-mf">${notaHa || nota}<button type="button" class="pr-btn" data-volta>${S.passo === 1 ? 'Cancelar' : 'Voltar'}</button><button type="button" class="pr-btn is-primary ${ok ? '' : 'off'}" aria-disabled="${!ok}" data-segue>${S.passo < 4 ? 'Continuar' : S.busy ? 'Gravando…' : S.id ? 'Gravar alterações' : 'Confirmar produção'}</button></div>`);
      m.mo.querySelectorAll('[data-ha]').forEach((input) => { if (!input.prMask) { maskDec(input, 2); input.prMask = true; } });
    };
    const close = () => { if (m) { m.close(); m = null; } };
    const syncForm = () => {
      const k = deduz(S.atv, S.fs, S.sx, S.lc);
      if (k !== S.forma) {
        S.forma = k;
        if (k && !S.nTocado) S.n = 1; // nova produção começa com 1 cabeça até a pessoa informar
      }
    };
    // um ouvinte só para a janela toda: os elementos ficam entre um desenho e outro e não acumulam cliques
    const cur = () => (sim.imoveis || []).filter((v) => v.on).map((v) => ({ id: v.id, ha: S.digitado[v.id] != null ? S.digitado[v.id] : null }));
    const onClick = async (e) => {
      const b = e.target.closest('button');
      if (!b || !m || !m.mo.contains(b)) return;
      const d = b.dataset;
      if ('prX' in d) { close(); return; }
      if (d.ano) { const a = +d.ano; set({ ano: a, ini: `01/01/${a}`, fim: `31/12/${a}` }); return; }
      if (d.atv) { S.atv = d.atv; if (S.atv === 'corte' && !S.fs) S.fs = 'cre'; syncForm(); render(); refresh(); return; }
      if (d.fase) {
        const k = d.fase;
        let n = ['c', 'r', 'e'].filter((z) => (z === k ? !S.fs.includes(z) : S.fs.includes(z))).join('');
        if (n === 'ce') n = 'cre'; // quem faz cria e engorda também faz a recria
        S.fs = n; syncForm(); render(); refresh(); return;
      }
      if (d.nv) { set({ nv: d.nv }); return; }
      if (d.mo) { set({ mo: d.mo }); return; }
      if (d.sx) { S.sx = d.sx; syncForm(); render(); refresh(); return; }
      if (d.lc) { S.lc = d.lc; syncForm(); render(); refresh(); return; }
      if (d.sis) { set({ sis: d.sis }); return; }
      if ('cyc' in d) { S.cyc = !S.cyc; render(); if (S.cyc) m.mo.querySelector('[data-ini]')?.focus(); return; }
      if ('trad' in d) { set({ trad: !S.trad }); return; }
      if ('menos' in d || 'mais' in d) {
        set({ n: 'mais' in d ? (S.n || 0) + 1 : Math.max(1, (S.n || 1) - 1), nTocado: true });
        const qi = m.mo.querySelector('[data-qtd]'); if (qi) qi.value = S.n; // o campo pode estar com o cursor
        return;
      }
      if (d.im) {
        const id = +d.im, now = cur(), has = now.some((v) => v.id === id);
        delete S.digitado[id];
        set({ imoveis: has ? now.filter((v) => v.id !== id) : now.concat([{ id, ha: null }]) }); return;
      }
      if ('rsm' in d) { set({ rsm: !S.rsm }, false); return; }
      if ('volta' in d) { if (S.passo === 1) close(); else set({ passo: S.passo - 1, rsm: false }, false); return; }
      if ('segue' in d) {
        if (!podeSeguir()) {
          if (S.passo === 1) toast('Marque ao menos uma fase da exploração.', 'er');
          else if (S.passo === 2) toast('Informe a quantidade.', 'er');
          else if (S.passo === 3) toast('Marque ao menos um imóvel.', 'er');
          return;
        }
        if (S.passo < 4) { set({ passo: S.passo + 1, rsm: false }, false); return; }
        if (S.busy) return;
        set({ busy: true }, false);
        const r = await post(`${base}/salvar`, { dados: payload(), producao: S.id ? String(S.id) : null });
        if (!r.ok) { set({ busy: false }, false); toast(r.message || 'Não consegui gravar.', 'er'); return; }
        toast(r.message || 'Produção gravada.');
        window.location.href = r.url;
      }
    };
    const onInput = (e) => {
      const t = e.target;
      if ('ini' in t.dataset || 'fim' in t.dataset) {
        const d = t.value.replace(/\D/g, '').slice(0, 8);
        t.value = d.length > 4 ? `${d.slice(0, 2)}/${d.slice(2, 4)}/${d.slice(4)}` : d.length > 2 ? `${d.slice(0, 2)}/${d.slice(2)}` : d;
      } else if ('qtd' in t.dataset) {
        t.value = t.value.replace(/\D/g, '').slice(0, 6); S.n = parseInt(t.value || '0', 10); S.nTocado = true; render(); refresh();
      }
    };
    const onChange = (e) => {
      const t = e.target;
      const key = 'ini' in t.dataset ? 'ini' : 'fim' in t.dataset ? 'fim' : null;
      if (key) { const v = t.value.trim(); if (/^\d{2}\/\d{2}\/\d{4}$/.test(v)) set({ [key]: v }); else { toast('Escreva a data como 01/01/' + S.ano + '.', 'er'); t.value = S[key]; } return; }
      if (t.dataset.ha) {
        const id = +t.dataset.ha, v = parseDec(t.value);
        if (v == null) delete S.digitado[id]; else S.digitado[id] = v;
        set({ imoveis: cur() });
      }
    };
    const open = (prod, pre) => {
      const atual = anoAtual();
      if (prod) {
        S = { id: prod.id, ano: prod.ano, ini: prod.inicio, fim: prod.fim, forma: prod.forma, n: prod.quantidade, nTocado: true, imoveis: prod.imoveis, digitado: {}, passo: 1, nv: prod.nivel || 'm', mo: prod.mao_obra || 'fam', sis: prod.sistema || 'ext', trad: !!prod.tradicional, ...fromForm(prod.forma) };
        (prod.imoveis || []).forEach((v) => { if (v.ha != null) S.digitado[v.id] = v.ha; });
      } else {
        S = { id: null, ano: atual, ini: `01/01/${atual}`, fim: `31/12/${atual}`, atv: 'corte', fs: 'cre', sx: 'm', lc: 'pasto', forma: 'cc', n: 1, nTocado: false, imoveis: null, digitado: {}, passo: 1, nv: 'm', mo: 'fam', sis: 'ext', trad: false };
        // vindo de "Quanto ainda cabe" na Capacidade dos pastos: forma, quantidade, ano e imóvel já escolhidos
        if (pre && pre.forma && formOf(pre.forma)) {
          Object.assign(S, fromForm(pre.forma), { forma: pre.forma, n: 1 });
          if (pre.n > 0) Object.assign(S, { n: pre.n, nTocado: true });
          if (pre.ano && D.wizard.anos.includes(pre.ano)) Object.assign(S, { ano: pre.ano, ini: `01/01/${pre.ano}`, fim: `31/12/${pre.ano}` });
          if (pre.imovel) S.imoveis = [{ id: pre.imovel, ha: null }];
        }
      }
      sim = null;
      m = openModal('', 'wz');
      m.ov.addEventListener('pr-close', () => { m = null; });
      m.mo.addEventListener('click', onClick);
      m.mo.addEventListener('input', onInput);
      m.mo.addEventListener('change', onChange);
      m.mo.addEventListener('toggle', (e) => { if (e.target.matches && e.target.matches('[data-rb]')) S.rb = e.target.open; }, true);
      render();
      refresh();
    };
    return { open };
  })();

  // ------------------------------------------------------------------ lista de produções do cliente
  const lista = () => {
    const rz = D.resumo;
    const ano = D.ano_atual;
    const doAno = D.items.filter((s) => s.ano === ano);
    const bruta = doAno.reduce((t, s) => t + (s.receita || 0), 0), custo = doAno.reduce((t, s) => t + (s.custo || 0), 0);
    const pc = bruta > 0 ? Math.max(0, Math.min(100, custo / bruta * 100)) : 0;
    const mg = bruta ? R(rz.liquida_ano / bruta * 100) : 0;
    const pct = rz.cap_ha ? Math.min(100, rz.uso_ha / rz.cap_ha * 100) : 0;
    const chip = (k, t) => `<span class="pr-lc ${k}">${t}</span>`;
    const row = (s) => {
      const pills = [];
      if (s.fora_do_pasto) pills.push(chip('n', 'Fora do pasto'));
      else if (s.sem_pasto) pills.push(chip('w', 'Sem pasto marcado'));
      else if (s.nao_cabe) pills.push(chip('r', 'Não cabe mais nos pastos'));
      else pills.push(chip('k', ic('ok', 11, 3) + ' Usa ' + nf(s.ha || 0, 1) + ' ha'));
      pills.push(s.falta_unidade ? chip('w', `Faltam ${pl(s.falta_unidade, s.unidade, s.unidades)}`) : chip('k', 'Cadastro confere'));
      if (s.faltam.length) pills.push(chip('w', 'Falta preço'));
      const m = s.receita ? R(s.liquida / s.receita * 100) : 0;
      return `<a class="pr-lr ${s.obtida ? 'ob' : ''}" href="${base}/${s.id}"><i>${ic('boi', 20, 1.9)}</i>
        <span class="t1"><b>${esc(s.forma)} · ${s.ano}${chip(s.obtida ? 'n' : 'az', s.obtida ? 'Obtida' : 'Prevista')}</b><small>${esc(s.imoveis.map((i) => i.t).join(' e ') || 'sem imóvel')} · ${pl(s.quantidade, s.unidade, s.unidades)}${s.modelo_curto ? ' · ' + esc(s.modelo_curto.toLowerCase()) : ''}</small></span>
        <span class="lq"><b class="${s.liquida < 0 ? 'ng' : ''}">${brl(s.liquida)}</b><small>receita líquida · margem ${nf(m)}%</small></span>
        <span class="pl"><span class="pr-lps">${pills.join('')}</span><small>${esc(s.principal)}</small></span><span class="chev">${ic('seta', 18, 2)}</span></a>`;
    };
    const anos = [...new Set(D.items.map((s) => s.ano))].sort((x, y) => y - x);
    const grupos = anos.map((y) => { const l = D.items.filter((s) => s.ano === y); return `<div class="pr-lyr"><h2>${y}</h2><span>${pl(l.length, 'produção', 'produções')}</span></div><div class="pr-lls">${l.map(row).join('')}</div>`; }).join('');
    const avisos = doAno.filter((s) => s.falta_unidade || s.sem_pasto || s.nao_cabe || s.faltam.length);
    const av1 = avisos[0];
    const avTxt = av1 ? (av1.nao_cabe ? 'Uma produção não cabe mais nos pastos' : av1.sem_pasto ? 'Produção sem pasto marcado' : av1.falta_unidade ? `Faltam ${pl(av1.falta_unidade, av1.unidade, av1.unidades)} no cadastro de semoventes` : 'Falta preço nas planilhas') : '';
    const avLink = av1 ? (av1.falta_unidade && !av1.nao_cabe && !av1.sem_pasto ? `<a href="/sisgeo/clientes/${cid}/semoventes">Abrir relação</a>` : `<a href="${base}/${av1.id}">Ver a produção</a>`) : '';
    const topo = `<div class="pr-ltop">
        <div class="pr-r5h ${doAno.length ? (rz.liquida_ano < 0 ? 'ng' : '') : 'mt'}"><small>Receita líquida ${doAno.some((s) => !s.obtida) ? 'prevista' : 'obtida'} de ${ano}</small><b>${doAno.length ? brl(rz.liquida_ano) : '—'}</b><span class="mg">${doAno.length ? pl(doAno.length, 'produção', 'produções') + ' · margem de ' + nf(mg) + '%' : 'Nenhuma produção em ' + ano}</span>
          <span class="pr-r5b" aria-hidden="true"><i class="c" style="width:${doAno.length ? pc : 0}%"></i><i class="l" style="width:${doAno.length ? 100 - pc : 0}%"></i></span>
          <div class="pr-r5l"><span><i class="c"></i>Custo ${brl(custo)}</span><span><i class="l"></i>Receita bruta ${brl(bruta)}</span></div></div>
        <div class="pr-lpc"><small>Pasto do cliente em ${ano}</small>${rz.cap_ha ? `<b>${nf(rz.uso_ha, 1)} de ${nf(rz.cap_ha, 1)} ha</b><span class="br" aria-hidden="true"><i class="${rz.uso_ha > rz.cap_ha + 0.05 ? 'r' : ''}" style="width:${pct}%"></i></span><span>As produções usam ${nf(pct)}% · ${rz.uso_ha > rz.cap_ha + 0.05 ? 'faltam ' + nf(rz.uso_ha - rz.cap_ha, 1) + ' ha' : 'sobram ' + nf(rz.cap_ha - rz.uso_ha, 1) + ' ha'}</span>` : '<b>Sem análise</b><span>Faça a análise de uso do solo dos imóveis</span>'}</div>
        ${avisos.length ? `<div class="pr-lpc aw"><small>Para conferir em ${ano}</small><b>${pl(avisos.length, 'aviso', 'avisos')}</b><span>${esc(avTxt)}${avisos.length > 1 ? ' e mais ' + (avisos.length - 1) : ''}</span>${avLink}</div>` : `<div class="pr-lpc ok"><small>Para conferir em ${ano}</small><b>Tudo certo</b><span>Cadastro e pastos conferem</span></div>`}</div>`;
    root.innerHTML = `<div class="pr-pg">
      <div class="pr-head"><div><h1>Produção agropecuária</h1><p>O que o cliente produz em cada ano. A receita sai sozinha das planilhas.</p></div>
        <button type="button" class="pr-btn is-primary" data-nova>${ic('mais', 18, 2.2)}Nova produção</button></div>
      <nav class="pr-tabs" aria-label="Tipo de produção"><span class="on" aria-current="page">${ic('boi', 17)}Pecuária</span><span class="off">${ic('broto', 17)}Agricultura<u>Em breve</u></span></nav>
      ${(D.nao_cabe || []).map((o) => `<div class="pr-ban" role="status">${ic('alerta', 18, 2)}<span><b>${o.un === 'ha' ? `A ${esc(o.imovel)} tem ${nf(o.cap, 1)} ha de pasto, mas as produções de ${o.ano} ocupam ${nf(o.uso, 1)} ha.` : `O pasto da ${esc(o.imovel)} sustenta ${nf(o.cap)} UA, mas as produções de ${o.ano} usam ${nf(o.uso)} UA.`}</b> Os pastos mudaram depois que as produções foram gravadas. Diminua a quantidade, marque outro imóvel ou confira os pastos.</span><a class="pr-btn" href="/sisgeo/clientes/${cid}/capacidade?imovel=${o.id}&ano=${o.ano}">Ver os pastos</a></div>`).join('')}
      ${D.items.length ? `${topo}${grupos}` : `<div class="pr-vz big">${ic('boi', 34, 1.6)}<b>Nenhuma produção cadastrada</b><span>Cadastre a produção de cada ano: a forma de exploração, quantos animais e em quais imóveis. A receita sai sozinha.</span><button type="button" class="pr-btn is-primary" data-nova>${ic('mais', 18, 2.2)}Nova produção</button></div>`}
    </div>`;
    root.querySelectorAll('[data-nova]').forEach((b) => b.addEventListener('click', () => W.open(null)));
    const qs = new URLSearchParams(location.search);
    if (qs.get('nova') === '1') {
      W.open(null, { forma: qs.get('forma'), n: parseInt(qs.get('n') || '0', 10), ano: parseInt(qs.get('ano') || '0', 10), imovel: parseInt(qs.get('imovel') || '0', 10) });
      history.replaceState(null, '', location.pathname); // fechar e recarregar não reabre
    }
  };

  // ------------------------------------------------------------------ página de uma produção
  // ------------------------------------------------------------------ laudo da produção: modelo da instituição + seções do SiSGeo
  const laudo = () => {
    const LD = D.laudo, p = D.producao;
    if (!LD) return;
    const st = JSON.parse(JSON.stringify(LD.dados));
    let aba = 1;
    const cpfMask = (v) => { const d = String(v || '').replace(/\D/g, '').slice(0, 11); return d.replace(/^(\d{3})(\d)/, '$1.$2').replace(/^(\d{3})\.(\d{3})(\d)/, '$1.$2.$3').replace(/\.(\d{3})(\d)/, '.$1-$2'); };
    const cpfOk = (v) => String(v || '').replace(/\D/g, '').length === 11;
    const falta = () => (cpfOk(st.rt_cpf) ? 0 : 1);
    const seg = (name, opts, cur) => `<div class="pr-seg pr-ldseg" role="radiogroup">${opts.map((o) => `<button type="button" role="radio" aria-checked="${o.k === cur}" class="${o.k === cur ? 'on' : ''}" data-seg="${name}" data-v="${esc(o.k)}">${esc(o.t)}</button>`).join('')}</div>`;
    const v = LD.vem;
    const vem = [['Cliente', v.cliente], ['CPF/CNPJ', v.doc || '—'], ['Município', v.mun || '—'], ['Ano base', v.ano], ['Atividade', v.atividade], ['Fase de exploração', v.forma],
      ['Produto principal', v.produto], ['Sistema', v.sistema], ['Quantidade', v.qtd], ['Área de pasto', v.area], ['Mão de obra', v.mo], ['Planilha', v.planilha]];
    const tab1 = () => `<section class="pr-lds"><h3>Já vem da produção<button type="button" class="pr-ldl" data-ld-editar>Editar a produção</button></h3>
        <div class="pr-ldv">${vem.map(([a, b]) => `<div><span>${esc(a)}</span><b>${esc(b)}</b></div>`).join('')}</div></section>
      <section class="pr-lds"><h3>Completar o modelo da instituição</h3><div class="pr-ldg">
        <div class="pr-f"><span class="pr-lb">Tecnologia <i>· a planilha é ${esc(v.planilha.toLowerCase())}</i></span>${seg('tec', LD.tecs.map((t) => ({ k: t, t })), st.tec)}<small class="pr-ldh">Os outros níveis pedem outra planilha.</small></div>
        ${LD.corte ? `<div class="pr-f"><span class="pr-lb">Relação com a cadeia</span>${seg('cadeia', LD.cadeias, st.cadeia)}</div>` : '<div></div>'}
        <label class="pr-f"><span class="pr-lb">Participação no empreendimento</span><span class="pr-hw"><input class="pr-in" inputmode="numeric" data-ld="part" value="${nf(st.part, 2)}"><em>%</em></span><small class="pr-ldh">Se houver sociedade, só a parte do cliente.</small></label>
        ${LD.confinamento ? `<label class="pr-f"><span class="pr-lb">Início do confinamento</span><input class="pr-in" inputmode="numeric" placeholder="mês/ano" maxlength="7" data-ld="conf" value="${esc(st.conf)}"></label>` : ''}
      </div></section>
      <section class="pr-lds"><h3>Imóveis utilizados<small>Matrícula e CAR vêm do cadastro do imóvel</small></h3>
        <div class="pr-ldt">${LD.imoveis.map((r) => { const o = st.imoveis[String(r.id)] || { origem: 'proprio', cpf: '' }; return `<div class="pr-ldr">
          <div class="pr-ldn"><b>${esc(r.t)}</b><small>${esc([r.mun, r.mat ? 'matrícula ' + r.mat : '', r.car ? 'com CAR' : 'sem CAR'].filter(Boolean).join(' · '))} · ${nf(r.ha, 1)} ha</small></div>
          <label class="pr-f"><span class="pr-lb">Origem</span><select class="pr-in" data-ld-or="${r.id}">${LD.origens.map((x) => `<option value="${x.k}" ${x.k === o.origem ? 'selected' : ''}>${esc(x.t)}</option>`).join('')}</select></label>
          <label class="pr-f ${o.origem === 'proprio' ? 'pr-ldoff' : ''}" data-ld-cw="${r.id}"><span class="pr-lb">CPF do cedente</span><input class="pr-in" inputmode="numeric" placeholder="000.000.000-00" data-ld-cpf="${r.id}" value="${esc(o.cpf)}" ${o.origem === 'proprio' ? 'disabled' : ''}>${r.cedente ? `<small class="pr-ldh ok">${esc(r.cedente)} · do contrato</small>` : ''}</label></div>`; }).join('')}</div></section>`;
    const tab2 = () => `<section class="pr-lds"><h3>Calculado pelo SiSGeo<small>sai da planilha e dos arrendamentos abaixo</small></h3><div class="pr-ldcv">
        <div><small>Custeio por ${esc(LD.unidade === 'vaca' ? 'matriz' : LD.unidade)}</small><b>${brl(LD.custeio, 2)}</b><span>insumos + serviços da planilha</span></div>
        <div><small>Custo direto por ${esc(LD.unidade === 'vaca' ? 'matriz' : LD.unidade)}</small><b data-ld-dir>${brl(LD.direto, 2)}</b><span>custeio + arrendamentos, por ${esc(LD.unidade === 'vaca' ? 'matriz' : LD.unidade)}</span></div></div></section>
      <section class="pr-lds"><h3>Arrendamentos e máquinas<small>preencha só se houver</small></h3><div class="pr-ldg c3">
        <label class="pr-f"><span class="pr-lb">Arrendamento de terra e instalações</span><span class="pr-hw"><input class="pr-in" inputmode="numeric" data-ld="arr_terra" data-m="2" value="${nf(st.arr_terra, 2)}"><em>R$</em></span></label>
        <label class="pr-f"><span class="pr-lb">Arrendamento de água</span><span class="pr-hw"><input class="pr-in" inputmode="numeric" data-ld="arr_agua" data-m="2" value="${nf(st.arr_agua, 2)}"><em>R$</em></span></label>
        <label class="pr-f"><span class="pr-lb">Máquinas de terceiros</span><span class="pr-hw"><input class="pr-in" inputmode="numeric" data-ld="maq" data-m="0" value="${nf(st.maq)}"><em>%</em></span></label></div>
        ${Object.values(st.imoveis).some((o) => o.origem !== 'proprio') ? `<p class="pr-ldav">${ic('alerta', 16, 2)}<span>Há imóvel <b>que não é próprio</b>: o modelo pede o valor do arrendamento. Se a cessão for sem custo, deixe R$ 0,00 — o laudo informa “cessão gratuita, conforme contrato”.</span></p>` : ''}</section>
      <section class="pr-lds"><h3>Responsável técnico e validação</h3><div class="pr-ldg c4">
        <label class="pr-f"><span class="pr-lb">Responsável técnico</span>${LD.rts.length ? `<select class="pr-in" data-ld="rt">${LD.rts.map((r) => `<option value="${esc(r.name)}" ${r.name === st.rt ? 'selected' : ''}>${esc(r.label)}</option>`).join('')}</select>` : `<input class="pr-in" maxlength="160" placeholder="Nome do responsável" data-ld="rt" value="${esc(st.rt)}">`}</label>
        <label class="pr-f"><span class="pr-lb">CPF do responsável</span><input class="pr-in ${cpfOk(st.rt_cpf) ? '' : 'pr-ldfa'}" inputmode="numeric" placeholder="000.000.000-00" data-ld="rt_cpf" value="${esc(st.rt_cpf)}"><small class="pr-ldh ${cpfOk(st.rt_cpf) ? '' : 'w'}" data-ld-cpfh>${cpfOk(st.rt_cpf) ? 'Guardado para os próximos laudos.' : 'Falta: o laudo pede o CPF. Fica guardado.'}</small></label>
        <label class="pr-f"><span class="pr-lb">Local</span><input class="pr-in" maxlength="120" data-ld="local" value="${esc(st.local)}"></label>
        <label class="pr-f"><span class="pr-lb">Data</span><input class="pr-in" inputmode="numeric" maxlength="10" placeholder="dia/mês/ano" data-ld="data" value="${esc(st.data)}"></label></div>
        <label class="pr-f"><span class="pr-lb">Observações <i>· saem na seção 8</i></span><textarea class="pr-in pr-ldta" maxlength="2000" placeholder="Justificativas ou informações sobre a produção…" data-ld="obs">${esc(st.obs)}</textarea></label></section>`;
    const tab3 = () => `<section class="pr-lds"><h3>O que mais entra no laudo<small>O modelo da instituição sempre entra completo</small></h3>
        <div class="pr-ldw">${LD.secoes.map((x) => `<label class="pr-ldsw"><span><b>${esc(x.t)}</b><small>${esc(x.s)}</small></span><input type="checkbox" role="switch" data-sec="${x.k}" ${st.secoes[x.k] ? 'checked' : ''}></label>`).join('')}</div></section>
      <p class="pr-ldnt">${ic('info', 16, 2)}<span>Estimativa técnica feita pelo SiSGeo a partir das planilhas da empresa. Quem assina confere os números antes de entregar.</span></p>`;
    const tabs = () => [['Produção e imóveis', 'ok', '✓'], ['Custos e validação', falta() ? '' : 'ok', falta() ? falta() + ' falta' : '✓'], ['Seções do laudo', 'ok', String(LD.secoes.filter((x) => st.secoes[x.k]).length)]]
      .map(([t, c, e], i) => `<button type="button" role="tab" aria-selected="${i + 1 === aba}" class="${i + 1 === aba ? 'on' : ''}" data-ld-aba="${i + 1}"><span class="pr-ldtt">${t}</span><span class="pr-ldts">${t.split(' ')[0]}</span><em class="${c}">${e}</em></button>`).join('');
    const m = openModal(`<div class="pr-mh"><div><h2>Laudo da produção</h2><p>${esc(p.forma)} · ${p.ano} · ${esc(D.client.name)}</p></div><button type="button" class="pr-ib" data-pr-x aria-label="Fechar">${ic('x', 20)}</button></div>
      <nav class="pr-ldtb" role="tablist" aria-label="Partes do laudo" data-ld-tabs>${tabs()}</nav><div class="pr-mb pr-ldb" data-ld-body></div>
      <div class="pr-mf"><p class="pr-mfn">${ic('info', 15, 2)}<span>Os campos do modelo que já existem no SiSGeo vêm preenchidos.</span></p><button type="button" class="pr-btn" data-ld-volta></button><button type="button" class="pr-btn is-primary" data-ld-segue></button></div>`, 'md pr-ld');
    const body = m.mo.querySelector('[data-ld-body]');
    const draw = () => {
      m.mo.querySelector('[data-ld-tabs]').innerHTML = tabs();
      body.innerHTML = `<div class="pr-ldin" data-key="a${aba}">${aba === 1 ? tab1() : aba === 2 ? tab2() : tab3()}</div>`;
      body.scrollTop = 0;
      m.mo.querySelector('[data-ld-volta]').textContent = aba === 1 ? 'Cancelar' : 'Voltar';
      m.mo.querySelector('[data-ld-segue]').innerHTML = aba === 3 ? `${ic('laudo', 17)}Baixar o laudo` : 'Continuar';
      body.querySelectorAll('[data-m]').forEach((i) => maskDec(i, +i.dataset.m));
      const part = body.querySelector('[data-ld="part"]'); if (part) maskDec(part, 2);
    };
    const refreshTabs = () => { m.mo.querySelector('[data-ld-tabs]').innerHTML = tabs(); };
    m.mo.addEventListener('click', async (e) => {
      const t = e.target.closest('button');
      if (!t || !m.mo.contains(t)) return;
      if (t.dataset.seg) {
        st[t.dataset.seg] = t.dataset.v;
        t.parentElement.querySelectorAll('button').forEach((b) => { const on = b === t; b.classList.toggle('on', on); b.setAttribute('aria-checked', String(on)); });
      } else if (t.dataset.ldAba) { aba = +t.dataset.ldAba; draw(); }
      else if (t.hasAttribute('data-ld-editar')) { m.close(); W.open(D.wizard.producao); }
      else if (t.hasAttribute('data-ld-volta')) { if (aba === 1) m.close(); else { aba -= 1; draw(); } }
      else if (t.hasAttribute('data-ld-segue')) {
        if (aba < 3) { aba += 1; draw(); return; }
        t.disabled = true;
        const r = await post(`${base}/${p.id}/laudo`, { dados: { ...st, part: parseDec(st.part) ?? st.part } });
        t.disabled = false;
        if (!r.ok) { toast(r.message || 'Não consegui gerar o laudo.', 'er'); return; }
        toast('Gerando o laudo…');
        D.laudo.dados = JSON.parse(JSON.stringify(st));
        window.location.href = r.url;
        setTimeout(m.close, 300);
      }
    });
    m.mo.addEventListener('input', (e) => {
      const t = e.target;
      if (t.dataset.ld === 'rt_cpf' || t.dataset.ldCpf) t.value = cpfMask(t.value);
      if (t.dataset.ld === 'conf') { const d = t.value.replace(/\D/g, '').slice(0, 6); t.value = d.length > 2 ? d.slice(0, 2) + '/' + d.slice(2) : d; }
      if (t.dataset.ld === 'data') { const d = t.value.replace(/\D/g, '').slice(0, 8); t.value = d.replace(/^(\d{2})(\d)/, '$1/$2').replace(/^(\d{2})\/(\d{2})(\d)/, '$1/$2/$3'); }
      if (t.dataset.ld) {
        st[t.dataset.ld] = ['arr_terra', 'arr_agua', 'maq'].includes(t.dataset.ld) ? (parseDec(t.value) || 0) : t.value;
        if (t.dataset.ld === 'arr_terra' || t.dataset.ld === 'arr_agua') {
          const dir = body.querySelector('[data-ld-dir]');
          if (dir) dir.textContent = brl(LD.direto + ((st.arr_terra || 0) - (LD.dados.arr_terra || 0) + (st.arr_agua || 0) - (LD.dados.arr_agua || 0)) / (p.quantidade || 1), 2);
        }
        if (t.dataset.ld === 'rt_cpf') {
          const ok = cpfOk(t.value); t.classList.toggle('pr-ldfa', !ok);
          const h = body.querySelector('[data-ld-cpfh]'); if (h) { h.classList.toggle('w', !ok); h.textContent = ok ? 'Guardado para os próximos laudos.' : 'Falta: o laudo pede o CPF. Fica guardado.'; }
          refreshTabs();
        }
      }
      if (t.dataset.ldCpf) st.imoveis[t.dataset.ldCpf].cpf = t.value;
    });
    m.mo.addEventListener('change', (e) => {
      const t = e.target;
      if (t.dataset.ldOr) {
        const o = st.imoveis[t.dataset.ldOr] || (st.imoveis[t.dataset.ldOr] = { origem: 'proprio', cpf: '' });
        o.origem = t.value;
        const w = body.querySelector(`[data-ld-cw="${t.dataset.ldOr}"]`);
        w.classList.toggle('pr-ldoff', t.value === 'proprio'); w.querySelector('input').disabled = t.value === 'proprio';
      } else if (t.dataset.ld === 'rt') {
        st.rt = t.value;
        const r = LD.rts.find((x) => x.name === t.value);
        if (r && r.cpf) { st.rt_cpf = r.cpf; draw(); }
      } else if (t.dataset.sec) { st.secoes[t.dataset.sec] = t.checked; refreshTabs(); }
    });
    draw();
  };
  const producao = () => {
    const p = D.producao;
    const sim = D.sim;
    const rc = sim.receita;
    let aba = 'receita';
    const ons = (sim.imoveis || []).filter((v) => v.on);
    const tab = porTabela(sim);
    const kpis = () => {
      const pc = rc.bruta > 0 ? Math.max(0, Math.min(100, rc.custo / rc.bruta * 100)) : 0;
      const mg = rc.bruta ? R(rc.liquida / rc.bruta * 100) : 0;
      return `<div class="pr-dk"><div class="pr-r5h ${rc.liquida < 0 ? 'ng' : ''}"><small>Receita líquida ${p.obtida ? 'obtida' : 'prevista'}</small><b>${brl(rc.liquida)}</b><span class="mg">Margem de ${nf(mg)}%</span>
          <span class="pr-r5b" aria-hidden="true"><i class="c" style="width:${pc}%"></i><i class="l" style="width:${100 - pc}%"></i></span>
          <div class="pr-r5l"><span><i class="c"></i>Custo ${brl(rc.custo)}</span><span><i class="l"></i>Receita bruta ${brl(rc.bruta)}</span></div></div>
        <div class="pr-dkc"><i>${ic('sobe', 16, 2)}</i><small>Receita bruta</small><b>${brl(rc.bruta)}</b><span>${p.ha ? brl(rc.bruta / p.ha) + ' por hectare' : 'Da evolução do rebanho'}</span></div>
        <div class="pr-dkc"><i>${ic('lista', 16, 2)}</i><small>Custo operacional</small><b>${brl(rc.custo)}</b><span>${rc.rebanho ? brl(rc.custo / rc.rebanho) + ' por cabeça no ano' : ''}</span></div>
        <div class="pr-dkc"><i>${ic('folha', 16, 2)}</i><small>${p.ha ? 'Líquida por hectare' : 'Líquida por ' + esc(p.unidade)}</small><b class="${rc.liquida < 0 ? 'ng' : ''}">${p.ha ? brl(rc.liquida / p.ha) : brl(rc.liquida / (p.quantidade || 1))}</b><span>${p.ha ? 'em ' + nf(p.ha, 1) + ' ha de pasto' : 'no ano'}</span></div></div>`;
    };
    const faixas = () => {
      const r = sim.imoveis_resumo || {};
      const nomes = esc(ons.map((v) => v.t).join(', ') || p.imoveis.map((v) => v.t).join(', '));
      const fx = (ok, t, sub, link = '') => `<div class="pr-dsf ${ok ? '' : 'aw'}"><i>${ok ? ic('ok', 13, 3) : '!'}</i><span><b>${t}</b><small>${sub}</small></span>${link}</div>`;
      const pasto = sim.fora_do_pasto ? fx(true, 'Fora do pasto', 'Confinamento: o gado come no cocho.')
        : sim.cabe ? fx(true, 'Cabe nos pastos', tab ? `${nomes} · usa ${nf(sim.tabela.precisa_ha, 1)} de ${nf(r.livre_ha, 1)} ha livres` : `${nomes} · ${nf(sim.rebanho.ua)} UA em ${nf(p.ha, 1)} ha`)
          : fx(false, r.falta_ha ? `Faltam ${nf(r.falta_ha, 1)} ha de pasto` : 'Falta pasto', r.precisa_ha ? `Precisa de ${nf(r.precisa_ha, 1)} ha e os imóveis marcados têm ${nf(r.livre_ha, 1)} ha livres` : `Precisa de ${nf(sim.rebanho.ua)} UA e há ${nf(r.livre_ua)} UA livres`, '<button type="button" class="pr-lk" data-editar>Editar produção</button>');
      const cf = cadFalta(sim, { unit: p.unidade, units: p.unidades });
      const cad = cf ? fx(false, esc(cf.t), 'Não impede o laudo; cadastre na relação de semoventes', `<a class="pr-lk" href="/sisgeo/clientes/${D.client.id}/semoventes">Abrir relação</a>`) : fx(true, 'Cadastro confere', 'Os animais da produção estão no cadastro.');
      return `<div class="pr-dsfs">${pasto}${cad}</div>`;
    };
    const cores = ['#446A36', '#9BCB6B', '#F2C46D', '#B6C2B2', '#7A857E', '#D9C9A0'];
    const receitaHtml = () => {
      const maxR = Math.max(1, ...rc.linhas.map((l) => l.total || 0));
      const lin = [...rc.linhas].sort((x, y) => (y.total || 0) - (x.total || 0)).map((l) => `<div class="pr-dln ${l.principal ? 'pri' : ''}"><span><b>${esc(l.t)}</b><small>${l.un === 'L' ? nf(l.qtd) + ' litros' : cabs(l.cab) + (l.un === '@' ? ' · ' + nf(l.qtd) + ' arrobas' : '')}${l.preco != null ? ' · ' + brl(l.preco, 2) + ' cada' : ' · falta o preço'}</small></span><em>${brl(l.total)}</em><span class="pb" aria-hidden="true"><i style="width:${(l.total || 0) / maxR * 100}%"></i></span></div>`).join('');
      const tot = rc.custo || 1;
      const barra = rc.custos.map((g, i) => `<i style="width:${Math.max(0, g.total / tot * 100)}%;background:${cores[i % cores.length]}"></i>`).join('');
      const grupos = rc.custos.map((g, i) => `<details class="pr-ac pr-dgr"><summary><span class="dot" style="background:${cores[i % cores.length]}"></span><span>${esc(g.t)}</span><small>${nf(R(g.total / tot * 100))}%</small><b>${brl(g.total)}</b>${ic('baixo', 16, 2.2)}</summary><ul class="pr-li">${g.linhas.map((c) => `<li><span><b>${esc(c.t)}</b><small>${esc(c.q)}${c.preco != null ? ' · ' + brl(c.preco, 2) : ''}</small></span><em>${brl(c.total)}</em></li>`).join('')}</ul></details>`).join('');
      return `${rc.faltam.length ? `<p class="pr-av w">${ic('alerta', 16, 2)}<span>Falta o preço de ${esc(rc.faltam.join(', '))}. Preencha em Configurações › Planilhas para a conta ficar completa.</span><a class="pr-btn sm" href="/sisgeo/configuracoes/planilhas?ano=${esc(rc.ano)}">Abrir planilhas</a></p>` : ''}
      <div class="pr-g2"><section class="pr-cf"><header><h3>Receita bruta</h3><b>${brl(rc.bruta)}</b></header>${lin}</section>
      <section class="pr-cf"><header><h3>Custo operacional</h3><b>${brl(rc.custo)}</b></header><span class="pr-dsb" aria-hidden="true">${barra}</span>${grupos}</section></div>
      <p class="pr-dft">${ic('info', 14, 2)}<span>Planilha ${esc(p.forma.toLowerCase())} · ${esc((p.modelo || D.sistema).toLowerCase())} · mão de obra ${esc(p.mao_obra || 'familiar')} · preços de ${esc(rc.ref)}. Calculado para ${pl(p.quantidade, p.unidade, p.unidades)} e o rebanho que formam (${nf(rc.rebanho)} cabeças).</span><button type="button" class="pr-lk" data-planilha>Ver planilha</button></p>`;
    };
    const rebanhoHtml = () => {
      const reb = sim.rebanho, md = sim.modelo;
      const comUa = !sim.fora_do_pasto && !tab;
      const ix = md && md.indices ? `<div class="pr-rbx pr-dix">${md.indices.map(([t, v]) => `<span>${esc(t)} <b>${esc(v)}</b></span>`).join('')}</div>` : '';
      const tb = reb.cats.map((c) => `<tr><td>${esc(c.t)}</td><td>${nf(c.q)} cab${comUa ? ' · ' + nf(c.ua, 1) + ' UA' : ''}</td></tr>`).join('') + `<tr class="tt"><td>Total</td><td>${nf(reb.cabecas)} cab${comUa ? ' · ' + nf(reb.ua) + ' UA' : ''}</td></tr>`;
      const conta = tab && sim.tabela ? `${nf(sim.tabela.ha, 2)} ha por ${esc(p.unidade)}, sistema ${esc(sim.tabela.sistema.toLowerCase())}` : comUa ? null : '';
      const imv = p.imoveis.map((v) => { const s2 = (sim.imoveis || []).find((x) => x.id === v.id) || {}; const sub = [s2.mun, conta == null ? nf(v.ua) + ' UA' : conta].filter(Boolean).join(' · '); return `<div class="pr-dln"><span><b>${esc(v.t)}</b>${sub ? `<small>${esc(sub)}</small>` : ''}</span><em>${nf(v.ha, 1)} ha</em></div>`; }).join('');
      return `<div class="pr-g2"><section class="pr-cf"><header><h3>Rebanho que a produção forma</h3><b>${nf(reb.cabecas)} cabeças</b></header>${ix}<table class="pr-rbt pr-dtb">${tb}</table></section>
        <div class="pr-col"><section class="pr-cf"><header><h3>Cadastro de semoventes</h3><small>no cadastro / pede a produção</small></header><div class="pr-cg cad">${sim.cadastro.map((c) => `<div><span><b>${esc(c.t)}</b><span class="pr-tg ${c.obrigatorio ? '' : 'tr'}">${c.obrigatorio ? 'obrigatório' : c.dispensado ? 'dispensado' : 'recomendado'}</span></span><em class="pr-pi ${c.ok ? '' : c.obrigatorio ? 'r' : 'w'}">${nf(c.tem)} / ${nf(c.pede)}</em></div>`).join('')}</div></section>
        <section class="pr-cf"><header><h3>Imóveis usados</h3><b>${nf(p.ha, 1)} ha</b></header>${imv}</section></div></div>`;
    };
    const draw = () => {
      setTimeout(() => { root.dataset.vis = '1'; }, 0);
      root.innerHTML = `<div class="pr-pg${root.dataset.vis ? ' ja' : ''}">
        <a class="pr-back" href="${base}">${ic('volta', 16, 2.2)}Produções</a>
        <div class="pr-head"><div><h1>${esc(p.forma)} · ${p.ano}</h1><p class="pr-dmt"><span class="pr-st ${p.obtida ? '' : 'az'}">${p.obtida ? 'Obtida · ciclo fechado' : 'Prevista · ciclo em andamento'}</span>${pl(p.quantidade, p.unidade, p.unidades)} · ${esc(p.imoveis.map((i) => i.t).join(' e '))} · ${esc(p.inicio.slice(0, 5))} a ${esc(p.fim)}${sim.modelo ? ' · ' + esc(sim.modelo.curto.toLowerCase()) : ''}</p></div>
          <div class="pr-ha2"><button type="button" class="pr-btn" data-editar>${ic('lapis', 17)}Editar</button><button type="button" class="pr-btn is-primary" data-laudo>${ic('laudo', 17)}Laudo em PDF</button>
            <div class="pr-mn" data-pr-menu><button type="button" class="pr-btn ib" aria-haspopup="menu" aria-expanded="false" aria-label="Mais ações" data-mn>${ic('dots', 20, 2.4)}</button>
              <div class="pr-pop" role="menu"><button type="button" role="menuitem" data-planilha>${ic('planilha', 17)}Ver planilha</button><a role="menuitem" href="/sisgeo/configuracoes/planilhas?ano=${esc(rc.ano)}">${ic('cfg', 17)}Planilhas nas Configurações</a><button type="button" role="menuitem" class="dg" data-excluir>${ic('lixo', 17)}Excluir produção</button></div></div></div></div>
        ${kpis()}${faixas()}
        <nav class="pr-tabs" role="tablist" aria-label="Partes da produção"><button type="button" role="tab" aria-selected="${aba === 'receita'}" class="${aba === 'receita' ? 'on' : ''}" data-aba="receita">${ic('planilha', 17)}Receita e custos</button><button type="button" role="tab" aria-selected="${aba === 'rebanho'}" class="${aba === 'rebanho' ? 'on' : ''}" data-aba="rebanho">${ic('boi', 17)}Rebanho e cadastro</button></nav>
        <div class="pr-aba">${aba === 'receita' ? receitaHtml() : rebanhoHtml()}</div></div>`;
      root.querySelectorAll('[data-aba]').forEach((b) => b.addEventListener('click', () => { aba = b.dataset.aba; draw(); }));
      root.querySelectorAll('[data-editar]').forEach((b) => b.addEventListener('click', () => W.open(D.wizard.producao)));
      root.querySelector('[data-laudo]').addEventListener('click', () => laudo());
      const mn = root.querySelector('[data-pr-menu]');
      mn.querySelector('[data-mn]').addEventListener('click', (e) => { e.stopPropagation(); const on = !mn.classList.contains('on'); mn.classList.toggle('on', on); e.currentTarget.setAttribute('aria-expanded', String(on)); });
      root.querySelectorAll('[data-planilha]').forEach((b) => b.addEventListener('click', () => {
        mn.classList.remove('on');
        const pp = D.planilha;
        openModal(`<div class="pr-mh"><div><h2>Planilha ${esc(pp.t.toLowerCase())} · ${esc(pp.system.toLowerCase())}</h2><p>${esc(D.regiao)} · valores por ${esc(pp.unit)} no ano · preços de ${esc(pp.ref)}</p></div><button type="button" class="pr-ib" data-pr-x aria-label="Fechar">${ic('x', 20)}</button></div>
          <div class="pr-mb">${planilhaHtml(pp)}</div>
          <div class="pr-mf"><p class="pr-mfn">${ic('info', 15, 2)}<span>Os preços valem para todas as produções. Para mudar, abra as planilhas nas Configurações.</span></p><a class="pr-btn" href="/sisgeo/configuracoes/planilhas?ano=${esc(pp.ano)}">${ic('cfg', 17)}Abrir nas Configurações</a><button type="button" class="pr-btn is-primary" data-pr-x>Fechar</button></div>`, 'md');
      }));
      root.querySelector('[data-excluir]').addEventListener('click', async () => {
        mn.classList.remove('on');
        const ok = await confirmBox('Excluir esta produção?', `A produção ${p.forma.toLowerCase()} de ${p.ano} sai da lista do cliente. Os animais do cadastro e os imóveis continuam como estão.`, 'Excluir produção', true);
        if (!ok) return;
        const r = await post(`${base}/${p.id}/excluir`, {});
        if (!r.ok) { toast(r.message || 'Não consegui excluir.', 'er'); return; }
        window.location.href = r.url;
      });
    };
    draw();
  };

  // ------------------------------------------------------------------ Configurações › Planilhas de custo e receita
  const planilhas = () => {
    let busy = false;
    const FK = 'sisgeo.planilhas.fechadas';
    const fech = new Set((() => { try { return JSON.parse(localStorage.getItem(FK) || '[]'); } catch (e) { return []; } })());
    const guarda = () => { try { localStorage.setItem(FK, JSON.stringify([...fech])); } catch (e) { /* sem armazenamento */ } };
    const draw = () => {
      const next = Math.max(...D.anos.map(Number)) + 1;
      setTimeout(() => { root.dataset.vis = '1'; }, 0);
      root.innerHTML = `<div class="pr-pg${root.dataset.vis ? ' ja' : ''}">
        <div class="pr-head"><div class="pr-ht"><span class="pr-hic">${ic('cfg', 24, 1.8)}</span><div><small>Empresa · Configurações</small><h1>Planilhas de custo e receita</h1></div></div>
          <div class="pr-ha2"><button type="button" class="pr-btn" data-novo-ano>${ic('mais', 17, 2.2)}Preços de ${next}</button><button type="button" class="pr-btn is-primary" data-precos>${ic('lapis', 17)}Editar preços de ${esc(D.ano)}</button></div></div>
        ${navCfg('planilhas')}
        <p class="pr-plsub">Valores por animal no ano, só o custo operacional. Cada forma tem 3 modelos (baixa, média e alta tecnologia) e os preços do ano valem para todos.</p>
        <div class="pr-bar"><div class="pr-seg" role="radiogroup" aria-label="Ano dos preços">${D.anos.map((a) => `<button type="button" role="radio" aria-checked="${a === D.ano}" class="${a === D.ano ? 'on' : ''}" data-ano="${a}">Preços de ${a}</button>`).join('')}</div>
          <span class="pr-pi az">Atualizados em ${esc(D.ref)}</span><span class="pr-reg">${esc(D.regiao)}</span></div>
        <div class="pr-plt"><button type="button" class="pr-lk" data-pl-all>${D.forms.every((f) => fech.has(f.key)) ? 'Abrir todas' : 'Recolher todas'}</button></div>
        <div class="pr-plh" aria-hidden="true"><span>Modelo</span><span>Líquida</span><span>Custo × receita por ${esc(D.forms[0] ? D.forms[0].unit : 'vaca')}</span><span>Índices</span><span></span></div>
        ${D.forms.map((f) => {
          const fx = fech.has(f.key);
          const ok = f.modelos.filter((m) => !m.faltam.length);
          const lqs = ok.map((m) => m.liquida);
          const res = ok.length ? `${pl(f.modelos.length, 'modelo', 'modelos')} · líquida de ${brl(Math.min(...lqs))} a ${brl(Math.max(...lqs))} por ${esc(f.unit)}` : 'Falta preço';
          return `<section class="pr-plf ${fx ? 'pr-plx' : ''}"><button type="button" class="pr-plfh" data-pl-fx="${f.key}" aria-expanded="${!fx}">${ic('boi', 17, 2)}<b>${esc(f.t)}</b><small>· valores por ${esc(f.unit)} no ano · ${esc(f.system.toLowerCase())}</small>${fx ? `<em>${res}</em>` : ''}<span class="ch">${ic('baixo', 16, 2.2)}</span></button>
          ${fx ? '' : f.modelos.map((m) => {
            const custo = m.receita - m.liquida;
            const pc = m.receita > 0 ? Math.max(0, Math.min(100, custo / m.receita * 100)) : 0;
            const ix = String(m.l || '').split(/\s*·\s*/).filter(Boolean);
            return `<button type="button" class="pr-plr" data-pl="${f.key}:${m.k}"><span class="tt"><b>${esc(m.t)}</b>${m.padrao ? '<em class="pr-pd">Padrão</em>' : ''}${m.editado ? '<em class="pr-pd ed">Editado</em>' : ''}</span>
              ${m.faltam.length ? `<span class="lq w">—</span><span class="bw"><small class="w">Falta: ${esc(m.faltam.join(', '))}</small></span>` : `<span class="lq ${m.liquida < 0 ? 'ng' : ''}">${brl(m.liquida)}<small>contratada ${brl(m.liquida_con)}</small></span>
              <span class="bw"><span class="rb" aria-hidden="true"><i class="c" style="width:${pc}%"></i><i class="l" style="width:${100 - pc}%"></i></span><small>Custo ${brl(custo)} · receita ${brl(m.receita)}</small></span>`}
              <span class="ix">${ix.map((x) => `<span>${esc(x)}</span>`).join('')}</span><span class="vr">Ver e editar</span></button>`;
          }).join('')}</section>`;
        }).join('')}
        ${D.editado ? `<p class="pr-nt">${ic('info', 14, 2)}<span>Preços editados pela empresa${D.editado_por ? ' · última mudança por ' + esc(D.editado_por) : ''}. O que não foi mudado segue o padrão do SiSGeo.</span></p>` : `<p class="pr-nt">${ic('info', 14, 2)}<span>Preços padrão do SiSGeo para o ${esc(D.regiao)}. Atualize quando o mercado mudar.</span></p>`}</div>`;
      root.querySelectorAll('[data-ano]').forEach((b) => b.addEventListener('click', () => { window.location.href = '/sisgeo/configuracoes/planilhas?ano=' + b.dataset.ano; }));
      root.querySelectorAll('[data-pl-fx]').forEach((b) => b.addEventListener('click', () => { const k = b.dataset.plFx; if (fech.has(k)) fech.delete(k); else fech.add(k); guarda(); draw(); }));
      root.querySelector('[data-pl-all]')?.addEventListener('click', () => { const todas = D.forms.every((f) => fech.has(f.key)); D.forms.forEach((f) => (todas ? fech.delete(f.key) : fech.add(f.key))); guarda(); draw(); });
      root.querySelectorAll('[data-pl]').forEach((b) => b.addEventListener('click', () => {
        const pp = D.planilhas[b.dataset.pl];
        const con = `<p class="pr-av az">${ic('info', 16, 2)}<span>Com mão de obra contratada entra o salário fixo de ${brl(pp.mob)} por ${esc(pp.unit)}: custo de ${brl(pp.custo_con)} e líquida de <b>${brl(pp.liquida_con)}</b> por ${esc(pp.unit)}.</span></p>`;
        const m = openModal(`<div class="pr-mh"><div><h2>${esc(pp.t)} · ${esc(pp.modelo.toLowerCase())}</h2><p>${esc(D.regiao)} · valores por ${esc(pp.unit)} no ano, mão de obra familiar · preços de ${esc(pp.ref)}</p></div><button type="button" class="pr-ib" data-pr-x aria-label="Fechar">${ic('x', 20)}</button></div>
          <div class="pr-mb">${planilhaHtml(pp, con)}</div>
          <div class="pr-mf"><p class="pr-mfn">${ic('info', 15, 2)}<span>Os preços valem para todos os modelos de ${esc(D.ano)}.</span></p><button type="button" class="pr-btn" data-pr-x>Fechar</button><button type="button" class="pr-btn is-primary" data-ed>${ic('lapis', 17)}Editar modelo</button></div>`, 'md');
        m.mo.querySelector('[data-ed]').addEventListener('click', () => { m.close(); modelo(b.dataset.pl); });
      }));
      root.querySelector('[data-precos]').addEventListener('click', editar);
      root.querySelector('[data-novo-ano]').addEventListener('click', async () => {
        if (busy) return;
        const ok = await confirmBox(`Abrir os preços de ${next}?`, `Os preços de ${next} começam iguais aos do último ano. Depois é só atualizar o que mudou.`, `Abrir ${next}`);
        if (!ok) return;
        busy = true;
        const r = await post('/sisgeo/configuracoes/planilhas/ano', { ano: String(next) });
        busy = false;
        if (!r.ok) { toast(r.message, 'er'); return; }
        D = r.data; history.replaceState(null, '', '?ano=' + D.ano); draw(); toast(r.message);
      });
    };
    // editar um modelo (forma e nível)
    const modelo = (key) => {
      const [fk, lv] = key.split(':');
      const f = D.forms.find((x) => x.key === fk);
      const md = f.modelos.find((x) => x.k === lv);
      const pp = D.planilhas[key];
      const val = (c) => (c.pct ? nf(c.v * 100, 1) : nf(c.v, c.un === '@' || c.un === 'kg' ? 1 : c.un === 'R$' ? 2 : 0));
      const grupos = [['Índices do rebanho', ['nat', 'mD', 'boi', 'vaca', 'nov', 'L', 'lac']], ['Custos que o modelo tem', ['ext', 'iatf', 'adm']], ['Mão de obra contratada', ['sal', 'cpv']]];
      const campo = (c) => `<label class="pr-pf"><span>${esc(c.t)}</span><span class="pr-hw"><input class="pr-in" data-mk="${c.k}" inputmode="decimal" value="${val(c)}"><em>${esc(c.pct ? '%' : c.un)}</em></span></label>`;
      const m = openModal(`<div class="pr-mh"><div><h2>Modelo · ${esc(f.t)}</h2><p>${esc(md.t)} · ${esc(D.regiao)} · valores por ${esc(f.unit)} no ano, com os preços de ${esc(D.ref)}.</p></div><button type="button" class="pr-ib" data-pr-x aria-label="Fechar">${ic('x', 20)}</button></div>
        <div class="pr-mb"><div class="pr-mdl"><label class="pr-pf w"><span>Nome do modelo</span><input class="pr-in" data-mt value="${esc(md.t)}" maxlength="60"></label><label class="pr-pf w"><span>O que caracteriza</span><input class="pr-in" data-ml value="${esc(md.l)}" maxlength="120"></label></div>
          <label class="pr-pf w full"><span>Como o produtor trabalha</span><input class="pr-in" data-ms value="${esc(md.s)}" maxlength="200"></label>
          <div class="pr-kp3"><div><small>Receita por ${esc(f.unit)}</small><b>${brl(pp.receita)}</b></div><div><small>Custo · mão de obra familiar</small><b>${brl(pp.custo)}</b></div><div class="lq"><small>Líquida · familiar</small><b class="${pp.liquida < 0 ? 'ng' : ''}">${brl(pp.liquida)}</b></div></div>
          ${grupos.map(([t, ks]) => { const cs = md.campos.filter((c) => ks.includes(c.k)); return cs.length ? `<section class="pr-cf"><header><h3>${t}</h3></header><div class="pr-pg2">${cs.map(campo).join('')}</div></section>` : ''; }).join('')}
          <p class="pr-av az">${ic('info', 16, 2)}<span>Com mão de obra familiar o salário fixo sai da conta; as diárias de serviço eventual continuam. Sal, vacinas e demais quantidades por cabeça ficam em Editar preços e valem para todos os modelos.</span></p></div>
        <div class="pr-mf"><p class="pr-mfn">${ic('info', 15, 2)}<span>Produções já gravadas continuam com a cópia do modelo de quando foram feitas.</span></p>${md.editado ? '<button type="button" class="pr-btn" data-padrao>Voltar ao padrão</button>' : ''}<button type="button" class="pr-btn" data-pr-x>Cancelar</button><button type="button" class="pr-btn is-primary" data-gm>Gravar modelo</button></div>`, 'md');
      m.mo.querySelectorAll('[data-mk]').forEach((i) => { const c = md.campos.find((x) => x.k === i.dataset.mk); maskDec(i, c.pct || c.un === '@' || c.un === 'kg' ? 1 : c.un === 'R$' ? 2 : 0); });
      const send = async (btn, extra) => {
        if (busy) return;
        const campos = {};
        m.mo.querySelectorAll('[data-mk]').forEach((i) => { campos[i.dataset.mk] = parseDec(i.value) ?? 0; });
        busy = true; const old = btn.textContent; btn.textContent = 'Gravando…';
        const r = await post('/sisgeo/configuracoes/planilhas/modelo', { dados: { ano: D.ano, forma: fk, nivel: lv, t: m.mo.querySelector('[data-mt]').value, l: m.mo.querySelector('[data-ml]').value, s: m.mo.querySelector('[data-ms]').value, campos, ...extra } });
        busy = false;
        if (!r.ok) { btn.textContent = old; toast(r.message, 'er'); return; }
        m.close(); D = r.data; draw(); toast(r.message);
      };
      m.mo.querySelector('[data-gm]').addEventListener('click', (e) => send(e.currentTarget, {}));
      m.mo.querySelector('[data-padrao]')?.addEventListener('click', async (e) => {
        const btn = e.currentTarget;
        const ok = await confirmBox('Voltar ao padrão do SiSGeo?', `O modelo ${md.t.toLowerCase()} de ${f.t.toLowerCase()} volta aos índices e custos padrão. Produções já gravadas não mudam.`, 'Voltar ao padrão');
        if (ok) send(btn, { padrao: true });
      });
    };
    const editar = () => {
      const dec = (k) => (k === 'leite' ? 4 : 2);
      const grp = [['Venda', ['boi', 'vaca', 'bez', 'bza', 'mag', 'nvm', 'leite', 'tjo', 'nma']], ['Insumos e serviços', ['sal', 'rai', 'clo', 'ver', 'car', 'med', 'ara', 'est', 'die', 'dia']], ['Confinamento', ['dc']]];
      const byK = Object.fromEntries(D.precos.map((p) => [p.k, p]));
      const qtd = (rows, key) => rows.map((r) => `<label class="pr-pf"><span>${esc(r[0])}</span><span class="pr-hw"><input class="pr-in" data-qk="${key}" data-qn="${esc(r[0])}" inputmode="decimal" value="${nf(r[1], 2)}"><em>${esc(r[2])}</em></span></label>`).join('');
      const m = openModal(`<div class="pr-mh"><div><h2>Preços de ${esc(D.ano)}</h2><p>Valem para todas as planilhas e para as produções de ${esc(D.ano)} dos clientes.</p></div><button type="button" class="pr-ib" data-pr-x aria-label="Fechar">${ic('x', 20)}</button></div>
        <div class="pr-mb"><label class="pr-pf w"><span>Mês de referência dos preços</span><input class="pr-in" data-ref value="${esc(D.ref)}" maxlength="20" placeholder="nov/2026"></label>
          ${grp.map(([t, ks]) => `<section class="pr-cf"><header><h3>${t}</h3></header><div class="pr-pg2">${ks.filter((k) => byK[k]).map((k) => { const p = byK[k]; return `<label class="pr-pf"><span>${esc(p.t)} <i>${esc(p.un)}</i></span><input class="pr-in pr-num" data-pk="${k}" inputmode="numeric" value="${p.v == null ? '' : nf(p.v, dec(k))}" placeholder="falta"></label>`; }).join('')}</div></section>`).join('')}
          <section class="pr-cf"><header><h3>Quantidade por cabeça no ano</h3><small>vale para todos os anos</small></header><div class="pr-pg2">${qtd(D.ins, 'ins')}${qtd(D.srv, 'srv')}</div></section></div>
        <div class="pr-mf"><p class="pr-mfn">${ic('info', 15, 2)}<span>Ao gravar, as receitas de todas as produções de ${esc(D.ano)} são recalculadas.</span></p><button type="button" class="pr-btn" data-pr-x>Cancelar</button><button type="button" class="pr-btn is-primary" data-gravar>Gravar preços</button></div>`, 'md');
      m.mo.querySelectorAll('[data-pk]').forEach((i) => maskDec(i, dec(i.dataset.pk)));
      m.mo.querySelectorAll('[data-qk]').forEach((i) => maskDec(i, 2));
      m.mo.querySelector('[data-gravar]').addEventListener('click', async (e) => {
        if (busy) return;
        const precos = {};
        m.mo.querySelectorAll('[data-pk]').forEach((i) => { precos[i.dataset.pk] = i.value.trim() === '' ? null : parseDec(i.value); });
        const rows = (key) => (key === 'ins' ? D.ins : D.srv).map((r) => { const i = m.mo.querySelector(`[data-qk="${key}"][data-qn="${CSS.escape(r[0])}"]`); return [r[0], i ? parseDec(i.value) ?? 0 : r[1]]; });
        busy = true; e.currentTarget.textContent = 'Gravando…';
        const r = await post('/sisgeo/configuracoes/planilhas/salvar', { dados: { ano: D.ano, ref: m.mo.querySelector('[data-ref]').value, precos, ins: rows('ins'), srv: rows('srv') } });
        busy = false;
        if (!r.ok) { e.currentTarget.textContent = 'Gravar preços'; toast(r.message, 'er'); return; }
        m.close(); D = r.data; draw(); toast(r.message);
      });
    };
    draw();
  };

  // ------------------------------------------------------------------ Configurações › Pastos e rebanho (tabelas da empresa)
  const rebanho = () => {
    let aba = 'a', flt = 't', busy = false;
    let A = {}, P = {}, reset = { apasc: [], plantel: [] }, pop = null;
    const SIS = D.sistemas, GR = D.grupos, EX = D.exigencias;
    const exT = { S: 'Obrigatório', T: 'Obrigatório*', R: 'Recomendado' };
    const exC = { S: 'ok', T: 'ok', R: 'w' };
    const ha = (ua, uaha) => (ua && uaha ? Math.ceil(Math.round(ua / uaha * 20 * 1e6) / 1e6) / 20 : 0);
    const curA = (f) => A[f.k] || (reset.apasc.includes(f.k) ? { ua: f.a.padrao.ua, uaha: { ...f.a.padrao.uaha } } : { ua: f.a.ua, uaha: { ...f.a.uaha } });
    const curP = (f) => P[f.k] || (reset.plantel.includes(f.k) ? JSON.parse(JSON.stringify(f.p_padrao)) : JSON.parse(JSON.stringify(f.p.g)));
    const origem = (f, tab) => { const k = tab === 'a' ? 'apasc' : 'plantel'; if ((tab === 'a' ? A : P)[f.k]) return 'e'; if (reset[k].includes(f.k)) return 's'; return tab === 'a' ? f.a.o : f.p.o; };
    const rowsOf = (tab) => D.formas.filter((f) => (tab === 'a' ? f.a : f.p));
    const edits = () => Object.keys(A).length + Object.keys(P).length + reset.apasc.length + reset.plantel.length;
    const tag = (o) => `<span class="pr-rbo ${o}">${o === 'e' ? 'Empresa' : 'SiSGeo'}</span>`;
    const chips = () => {
      const rows = rowsOf(aba);
      const ne = rows.filter((f) => origem(f, aba) === 'e').length, ns = rows.length - ne;
      const tip = flt === 't' ? 'Mostrando todas as formas' : flt === 'e' ? `Mostrando ${ne} de ${rows.length}` : `Mostrando ${ns} de ${rows.length} · valores do SiSGeo para conferir e trocar pelos da empresa`;
      const ch = (k, t, n) => `<button type="button" role="radio" aria-checked="${flt === k}" class="${flt === k ? 'on' : ''}" data-flt="${k}">${t}<em>${n}</em></button>`;
      return `<div class="pr-rbf"><span>Origem</span><div class="pr-rbch" role="radiogroup" aria-label="Origem dos valores">${ch('t', 'Todas', rows.length)}${ch('e', 'Empresa', ne)}${ch('s', 'SiSGeo', ns)}</div><small>${tip}</small></div>`;
    };
    const visible = (tab) => rowsOf(tab).filter((f) => flt === 't' || origem(f, tab) === flt);
    const tabA = () => {
      const rows = visible('a').map((f) => {
        if (f.fora) return `<tr class="off" data-key="a-${f.k}"><td><b>${esc(f.t)}</b><small>${esc(f.up)}</small></td><td>${tag('s')}</td><td class="n" data-l="UA por cabeça">—</td>${SIS.map((s) => `<td class="n l" data-l="${esc(s.t)}">—</td><td class="n" data-l="ha por cabeça">—</td>`).join('')}</tr>`;
        const c = curA(f), ed = !!A[f.k];
        return `<tr data-key="a-${f.k}"><td><b>${esc(f.t)}</b><small>${esc(f.up)}</small></td><td>${tag(origem(f, 'a'))}</td>
          <td class="n" data-l="UA por cabeça"><input class="pr-in pr-rbi ${ed && c.ua !== f.a.ua ? 'ed' : ''}" inputmode="numeric" data-ua="${f.k}" value="${nf(c.ua, 2)}" aria-label="UA por cabeça de ${esc(f.t)}"></td>
          ${SIS.map((s) => `<td class="n l" data-l="${esc(s.t)} · UA/ha"><input class="pr-in pr-rbi ${ed && c.uaha[s.k] !== f.a.uaha[s.k] ? 'ed' : ''}" inputmode="numeric" data-uaha="${f.k}:${s.k}" value="${nf(c.uaha[s.k], 1)}" aria-label="UA/ha de ${esc(f.t)} no ${esc(s.t.toLowerCase())}"></td><td class="n" data-l="ha por cabeça"><b class="pr-rbh" data-hc="${f.k}:${s.k}">${nf(ha(c.ua, c.uaha[s.k]), 2)}</b></td>`).join('')}</tr>`;
      }).join('');
      return `<p class="pr-rbp"><b>Quanto pasto cada produção precisa.</b> UA por cabeça é o rebanho que acompanha cada unidade (vaca, bezerro, boi magro). A ha por cabeça sai sozinha: UA por cabeça ÷ UA/ha, arredondada para cima de 0,05 em 0,05.</p>
        ${chips()}<div class="pr-rbw"><table class="pr-rbt"><thead><tr><th rowspan="2">Forma de exploração</th><th rowspan="2">Origem</th><th rowspan="2" class="n">UA por cabeça</th>${SIS.map((s) => `<th colspan="2" class="g">${esc(s.t)}</th>`).join('')}</tr>
        <tr>${SIS.map(() => '<th class="n g">UA/ha</th><th class="n">ha por cabeça</th>').join('')}</tr></thead><tbody>${rows || `<tr><td colspan="9" class="pr-rbz">Nenhuma forma com essa origem.</td></tr>`}</tbody></table></div>`;
    };
    const tabP = () => {
      const rows = visible('p').map((f) => {
        const g = curP(f);
        return `<tr data-key="p-${f.k}"><td><b>${esc(f.t)}</b><small>${esc(f.up)}</small></td><td>${tag(origem(f, 'p'))}</td>${GR.map((x) => {
          const c = g[x.k], on = c.r !== 'N' && c.p > 0;
          return `<td class="l" data-l="${esc(x.t)}"><button type="button" class="pr-rbc ${on ? '' : 'z'}" data-cel="${f.k}:${x.k}" aria-label="${esc(x.t)} em ${esc(f.t)}: ${on ? nf(c.p, 2) + ' por ' + esc(f.up.split(' → ')[0].toLowerCase()) + ', ' + exT[c.r].toLowerCase() : 'não pede'}"><b>${nf(on ? c.p : 0, 2)}</b>${on ? `<span class="pr-rbo ${exC[c.r]}">${exT[c.r]}</span>` : ''}</button></td>`;
        }).join('')}</tr>`;
      }).join('');
      return `<p class="pr-rbp"><b>O rebanho mínimo para a produção dar a receita e continuar.</b> Número por unidade: 60 vacas × 0,35 = 21 cabeças do grupo. A Produção confere o cadastro de semoventes com esta tabela.</p>
        ${chips()}<div class="pr-rbw"><table class="pr-rbt pl"><thead><tr><th>Forma de exploração</th><th>Origem</th>${GR.map((x) => `<th class="g">${esc(x.t)}</th>`).join('')}</tr></thead><tbody>${rows || `<tr><td colspan="6" class="pr-rbz">Nenhuma forma com essa origem.</td></tr>`}</tbody></table></div>`;
    };
    const draw = () => {
      setTimeout(() => { root.dataset.vis = '1'; }, 0);
      const n = edits();
      paint(root, `<div class="pr-pg${root.dataset.vis ? ' ja' : ''}">
        <div class="pr-head"><div class="pr-ht"><span class="pr-hic">${ic('cfg', 24, 1.8)}</span><div><small>Empresa · Configurações</small><h1>Pastos e rebanho</h1></div></div>
          <div class="pr-ha2"><button type="button" class="pr-btn" data-padrao>${ic('volta', 17, 2)}Voltar ao padrão</button></div></div>
        ${navCfg('rebanho')}
        <section class="pr-rb"><div class="pr-rbtb" role="tablist" aria-label="Tabelas">
          <button type="button" role="tab" aria-selected="${aba === 'a'}" class="${aba === 'a' ? 'on' : ''}" data-aba="a">Tabela de apascentamento<em>${rowsOf('a').length} formas</em></button>
          <button type="button" role="tab" aria-selected="${aba === 'p'}" class="${aba === 'p' ? 'on' : ''}" data-aba="p">Plantel mínimo<em>${rowsOf('p').length} formas</em></button></div>
          <div class="pr-rbb" data-key="${aba}">${aba === 'a' ? tabA() : tabP()}</div>
          <div class="pr-rbft"><small>${aba === 'a' ? `${tag('e')} valor da tabela da empresa · ${tag('s')} padrão do SiSGeo, confira` : `<span class="pr-rbo ok">Obrigatório</span> falta trava a produção · <span class="pr-rbo w">Recomendado</span> só avisa · <b>*</b> dispensado para cliente tradicional, com histórico de operações rurais`}</small>
            <div class="pr-rbac"><button type="button" class="pr-btn ${n ? '' : 'off'}" data-descarta ${n ? '' : 'disabled'}>Descartar</button><button type="button" class="pr-btn is-primary ${n ? '' : 'off'}" data-confere ${n ? '' : 'disabled'}>${ic('ok', 16, 2.4)}Conferir e salvar${n ? ` (${n})` : ''}</button></div></div></section></div>`);
      root.querySelectorAll('[data-ua],[data-uaha]').forEach((i) => { if (!i.prMask) { maskDec(i, i.dataset.ua ? 2 : 1); i.prMask = true; } });
    };
    const formOfK = (k) => D.formas.find((f) => f.k === k);
    const closePop = () => { if (pop) { pop.remove(); pop = null; } };
    const openPop = (btn) => {
      closePop();
      const [fk, gk] = btn.dataset.cel.split(':');
      const f = formOfK(fk), c = curP(f)[gk], gt = GR.find((x) => x.k === gk).t;
      const un = f.up.split(' → ')[0].toLowerCase();
      pop = document.createElement('div');
      pop.className = 'pr-rbpop';
      pop.setAttribute('role', 'dialog');
      pop.setAttribute('aria-label', `${gt} em ${f.t}`);
      pop.innerHTML = `<div><b>${esc(gt)}</b><small>${esc(f.t)} · ${esc(f.up.split(' → ')[1])}</small></div>
        <label class="pr-f"><span class="pr-lb">Quantos por ${esc(un)}</span><span class="pr-hw"><input class="pr-in" inputmode="numeric" data-pp value="${nf(c.r === 'N' ? 0 : c.p, 2)}"><em>por ${esc(un)}</em></span></label>
        <div class="pr-f"><span class="pr-lb">A produção pede</span><div class="pr-rbr" role="radiogroup">${EX.map((x) => `<button type="button" role="radio" aria-checked="${c.r === x.k}" class="${c.r === x.k ? 'on' : ''}" data-ex="${x.k}"><i></i>${esc(x.t)}</button>`).join('')}</div></div>
        <div class="pr-rbpa"><button type="button" class="pr-btn sm" data-pc>Cancelar</button><button type="button" class="pr-btn sm is-primary" data-pa>Aplicar</button></div>`;
      document.body.appendChild(pop);
      const inp = pop.querySelector('[data-pp]');
      maskDec(inp, 2);
      let ex = c.r;
      const place = () => {
        if (phone()) { pop.classList.add('sheet'); return; }
        const r = btn.getBoundingClientRect(), w = pop.offsetWidth, h = pop.offsetHeight;
        let x = r.left - w - 8; if (x < 8) x = Math.min(window.innerWidth - w - 8, r.right + 8);
        let y = r.top; if (y + h > window.innerHeight - 8) y = Math.max(8, window.innerHeight - h - 8);
        pop.style.left = x + 'px'; pop.style.top = y + 'px';
      };
      place();
      requestAnimationFrame(() => pop && pop.classList.add('on'));
      pop.addEventListener('click', (e) => {
        const b = e.target.closest('button');
        if (!b) return;
        if (b.dataset.ex) { ex = b.dataset.ex; pop.querySelectorAll('[data-ex]').forEach((x) => { const on = x === b; x.classList.toggle('on', on); x.setAttribute('aria-checked', String(on)); }); if (ex === 'N') inp.value = '0,00'; else if (!parseDec(inp.value)) inp.value = '1,00'; }
        else if (b.hasAttribute('data-pc')) { closePop(); btn.focus(); }
        else if (b.hasAttribute('data-pa')) {
          const v = parseDec(inp.value) || 0;
          if (v > 10) { toast('Use um número entre 0 e 10 por unidade.', 'er'); return; }
          const g = curP(f);
          g[gk] = { p: ex === 'N' ? 0 : v, r: v === 0 ? 'N' : ex };
          P[fk] = g;
          reset.plantel = reset.plantel.filter((x) => x !== fk);
          closePop(); draw(); root.querySelector(`[data-cel="${fk}:${gk}"]`)?.focus();
        }
      });
      inp.focus(); inp.select();
    };
    document.addEventListener('mousedown', (e) => { if (pop && !pop.contains(e.target) && !e.target.closest('[data-cel]')) closePop(); });
    document.addEventListener('keydown', (e) => { if (e.key === 'Escape' && pop) closePop(); });
    window.addEventListener('resize', closePop);
    root.addEventListener('click', async (e) => {
      const b = e.target.closest('button');
      if (!b || !root.contains(b)) return;
      if (b.dataset.aba) { aba = b.dataset.aba; flt = 't'; closePop(); draw(); }
      else if (b.dataset.flt) { flt = b.dataset.flt; closePop(); draw(); }
      else if (b.dataset.cel) openPop(b);
      else if (b.hasAttribute('data-descarta')) { A = {}; P = {}; reset = { apasc: [], plantel: [] }; draw(); toast('Alterações descartadas.'); }
      else if (b.hasAttribute('data-padrao')) {
        const key = aba === 'a' ? 'apasc' : 'plantel';
        const alvo = rowsOf(aba).filter((f) => origem(f, aba) === 'e').map((f) => f.k);
        if (!alvo.length) { toast('Esta tabela já está no padrão do SiSGeo.'); return; }
        const ok = await confirmBox('Voltar ao padrão do SiSGeo?', `As ${alvo.length} formas com valor da empresa na ${aba === 'a' ? 'tabela de apascentamento' : 'tabela de plantel mínimo'} voltam ao padrão. Nada é gravado até você conferir e salvar.`, 'Voltar ao padrão');
        if (!ok) return;
        alvo.forEach((k) => { if (aba === 'a') delete A[k]; else delete P[k]; if (!reset[key].includes(k)) reset[key].push(k); });
        draw();
      } else if (b.hasAttribute('data-confere')) confere();
    });
    root.addEventListener('input', (e) => {
      const t = e.target;
      if (!t.dataset.ua && !t.dataset.uaha) return;
      const k = t.dataset.ua || t.dataset.uaha.split(':')[0];
      const f = formOfK(k), c = curA(f);
      const v = parseDec(t.value) || 0;
      if (t.dataset.ua) c.ua = v; else c.uaha[t.dataset.uaha.split(':')[1]] = v;
      A[k] = c;
      reset.apasc = reset.apasc.filter((x) => x !== k);
      t.classList.add('ed');
      SIS.forEach((s) => { const h = root.querySelector(`[data-hc="${k}:${s.k}"]`); if (h) h.textContent = nf(ha(c.ua, c.uaha[s.k]), 2); });
      const n = edits();
      root.querySelectorAll('[data-descarta],[data-confere]').forEach((x) => { x.disabled = !n; x.classList.toggle('off', !n); });
      const cf = root.querySelector('[data-confere]'); if (cf) cf.innerHTML = `${ic('ok', 16, 2.4)}Conferir e salvar${n ? ` (${n})` : ''}`;
    });
    const confere = () => {
      const li = [];
      Object.entries(A).forEach(([k, c]) => {
        const f = formOfK(k), o = f.a;
        const ch = [];
        if (c.ua !== o.ua) ch.push(`UA por cabeça ${nf(o.ua, 2)} → <b>${nf(c.ua, 2)}</b>`);
        SIS.forEach((s) => { if (c.uaha[s.k] !== o.uaha[s.k]) ch.push(`${esc(s.t)} ${nf(o.uaha[s.k], 1)} → <b>${nf(c.uaha[s.k], 1)} UA/ha</b>`); });
        li.push(`<li><b>${esc(f.t)}</b><small>Apascentamento · ${ch.length ? ch.join(' · ') : 'mesmos valores, passam a ser da empresa'}</small></li>`);
      });
      Object.entries(P).forEach(([k, g]) => {
        const f = formOfK(k), ch = [];
        GR.forEach((x) => { const a = f.p.g[x.k], b = g[x.k]; if (a.p !== b.p || a.r !== b.r) ch.push(`${esc(x.t)}: ${b.r === 'N' ? 'não pede' : `<b>${nf(b.p, 2)} · ${esc(exT[b.r].toLowerCase())}</b>`}`); });
        li.push(`<li><b>${esc(f.t)}</b><small>Plantel mínimo · ${ch.length ? ch.join(' · ') : 'mesmos valores, passam a ser da empresa'}</small></li>`);
      });
      reset.apasc.forEach((k) => li.push(`<li><b>${esc(formOfK(k).t)}</b><small>Apascentamento volta ao padrão do SiSGeo</small></li>`));
      reset.plantel.forEach((k) => li.push(`<li><b>${esc(formOfK(k).t)}</b><small>Plantel mínimo volta ao padrão do SiSGeo</small></li>`));
      const m = openModal(`<div class="pr-mh"><div><h2>Conferir antes de salvar</h2><p>${li.length} ${li.length === 1 ? 'mudança' : 'mudanças'} nas tabelas da empresa</p></div><button type="button" class="pr-ib" data-pr-x aria-label="Fechar">${ic('x', 20)}</button></div>
        <div class="pr-mb"><ul class="pr-rbl">${li.join('')}</ul><p class="pr-nt">${ic('info', 14, 2)}<span>Valem para todos os clientes. As produções e as capacidades pela tabela da empresa são refeitas com os novos valores.</span></p></div>
        <div class="pr-mf"><button type="button" class="pr-btn" data-pr-x>Voltar</button><button type="button" class="pr-btn is-primary" data-gravar>${ic('ok', 16, 2.4)}Salvar</button></div>`, 'sm');
      m.mo.querySelector('[data-gravar]').addEventListener('click', async (e) => {
        if (busy) return;
        busy = true; e.currentTarget.textContent = 'Salvando…';
        const r = await post('/sisgeo/configuracoes/pastos-rebanho/salvar', { dados: { apasc: A, plantel: Object.fromEntries(Object.entries(P).map(([k, g]) => [k, g])), padrao: reset } });
        busy = false;
        if (!r.ok) { e.currentTarget.textContent = 'Salvar'; toast(r.message, 'er'); return; }
        m.close(); D = r.data; A = {}; P = {}; reset = { apasc: [], plantel: [] }; draw(); toast(r.message);
      });
    };
    draw();
  };

  // ------------------------------------------------------------------ Configurações · Laudos (desenho aprovado em 18/12/2026)
  const laudos = () => {
    let busy = false;
    const G = () => D.geral;
    const assina = () => G().tecnicos.find((t) => t.id === G().assina);
    const editados = () => D.modelos.filter((m) => m.editado).length;
    const draw = () => {
      setTimeout(() => { root.dataset.vis = '1'; }, 0);
      const g = G(), a = assina(), ne = editados();
      paint(root, `<div class="pr-pg${root.dataset.vis ? ' ja' : ''}">
        <div class="pr-head"><div class="pr-ht"><span class="pr-hic">${ic('cfg', 24, 1.8)}</span><div><small>Empresa · Configurações</small><h1>Laudos</h1></div></div></div>
        ${navCfg('laudos')}
        <div class="pr-lzr">
          <div><span class="pr-lzi">${ic('user', 18)}</span><span><small>Assina por padrão</small><b>${a ? esc([a.name, a.registry].filter(Boolean).join(' · ')) : 'Nenhum técnico cadastrado'}</b></span></div>
          <div><span class="pr-lzi">${ic('hash', 18)}</span><span><small>Próximo número</small><b>${esc(g.proximo_t)}</b></span></div>
          <div><span class="pr-lzi">${ic('doc', 18)}</span><span><small>Modelos de laudo</small><b>${D.modelos.length} modelos · ${ne ? pl(ne, 'editado', 'editados') : 'todos no padrão'}</b></span></div>
        </div>
        <div class="pr-lzg">
          <section class="pr-lzc"><div class="pr-lzch"><h2>Para todos os laudos</h2></div>
            <div class="pr-lzl"><span class="pr-lzi s">${ic('user', 18)}</span><span><b>Quem assina</b><small>Técnico que entra por padrão. Dá para trocar em cada laudo.</small></span>
              ${g.tecnicos.length ? `<select class="pr-in pr-lzs" data-assina aria-label="Técnico que assina por padrão">${g.tecnicos.map((t) => `<option value="${t.id}"${t.id === g.assina ? ' selected' : ''}>${esc(t.name)}</option>`).join('')}</select>`
    : `<a class="pr-btn sm" href="/sisgeo/empresa">${ic('mais', 16, 2.2)}Cadastrar técnico</a>`}</div>
            <div class="pr-lzl"><span class="pr-lzi s">${ic('hash', 18)}</span><span><b>Numeração</b><small>Prefixo, ano e número em sequência. Recomeça em janeiro.</small></span>
              <button type="button" class="pr-in pr-lzs pr-lzb" data-num aria-label="Mudar a numeração: próximo ${esc(g.proximo_t)}"><span>${esc(g.proximo_t)}</span>${ic('baixo', 16, 2)}</button></div>
            <label class="pr-lzl"><span class="pr-lzi s">${ic('rod', 18)}</span><span><b>Rodapé</b><small>Endereço, telefone e e-mail da empresa e “página 1 de 6”.</small></span>
              <input type="checkbox" class="pr-lzsw" role="switch" data-rodape${g.rodape ? ' checked' : ''} aria-label="Rodapé com os dados da empresa"></label>
            <div class="pr-lzl"><span class="pr-lzi s">${ic('img', 18)}</span><span><b>Logotipo e dados da empresa</b><small>${g.empresa ? `${esc(g.empresa)} · vêm de Dados da empresa` : 'Cadastre em Dados da empresa'}</small></span>
              <a class="pr-lzk" href="/sisgeo/empresa">Abrir${ic('seta', 14, 2.2)}</a></div>
            <div class="pr-lzf">Vale para os ${D.modelos.length} modelos. O laudo já emitido não muda.</div>
          </section>
          <section class="pr-lzc"><div class="pr-lzch"><h2>Modelos de laudo</h2><small>partes e textos de cada um</small></div>
            ${D.modelos.map((m) => `<button type="button" class="pr-lzm" data-mod="${m.key}"><span class="pr-lzi b">${ic(m.icon, 20)}</span>
              <span class="tx"><b>${esc(m.t)}</b><span class="pr-lzch2${m.editado ? ' ed' : ''}">${m.fixo ? 'Fixo' : m.editado ? 'Editado' : 'Padrão'}</span><small>${esc(m.s)}</small></span>
              <span class="pg">${esc(m.pg)}</span><span class="pr-lzk">${m.fixo ? 'Ver' : 'Ver e editar'}</span><span class="cv">${ic('seta', 18, 2)}</span></button>`).join('')}
          </section>
        </div></div>`);
    };
    const salvaGeral = async (dados, ok) => {
      if (busy) return false;
      busy = true;
      const r = await post('/sisgeo/configuracoes/laudos/geral', { dados });
      busy = false;
      if (!r.ok) { toast(r.message, 'er'); draw(); return false; }
      D = r.data; draw(); toast(ok || r.message);
      return true;
    };
    const numeracao = () => {
      const g = G();
      const m = openModal(`<div class="pr-mh"><div><h2>Numeração dos laudos</h2><p>Avaliação, capacidade de apascentamento e produção agropecuária</p></div><button type="button" class="pr-ib" data-pr-x aria-label="Fechar">${ic('x', 20)}</button></div>
        <div class="pr-mb"><div class="pr-lzn"><label><span>Prefixo</span><input class="pr-in" name="prefixo" maxlength="6" value="${esc(g.prefixo)}" autocomplete="off" placeholder="LA"></label>
          <label><span>Próximo número</span><input class="pr-in" name="proximo" inputmode="numeric" maxlength="5" value="${g.proximo}" autocomplete="off"></label></div>
          <div class="pr-lzpv"><small>O próximo laudo sai com</small><b data-pv></b></div>
          <p class="pr-tx">Em janeiro a sequência volta para 1. O mesmo laudo gerado de novo (mesma produção, mesmo imóvel no ano) mantém o número que já recebeu.</p></div>
        <div class="pr-mf"><button type="button" class="pr-btn" data-pr-x>Cancelar</button><button type="button" class="pr-btn is-primary" data-ok>${ic('ok', 16, 2.4)}Salvar numeração</button></div>`, 'sm');
      const pf = m.mo.querySelector('[name=prefixo]'), nx = m.mo.querySelector('[name=proximo]'), pv = m.mo.querySelector('[data-pv]');
      const fmt = () => { const p = pf.value.toUpperCase().replace(/[^A-Z0-9]/g, ''); const n = String(parseInt(nx.value.replace(/\D/g, ''), 10) || 1).padStart(4, '0'); return `${p ? p + '-' : ''}${g.ano}/${n}`; };
      const limpa = (el, v) => { if (el.value !== v) el.value = v; };
      const up = () => { limpa(pf, pf.value.toUpperCase().replace(/[^A-Z0-9]/g, '')); limpa(nx, nx.value.replace(/\D/g, '')); pv.textContent = fmt(); };
      pf.addEventListener('input', up); nx.addEventListener('input', up); up();
      m.mo.querySelector('[data-ok]').addEventListener('click', async () => {
        if (await salvaGeral({ prefixo: pf.value, proximo: nx.value || String(g.proximo) }, `Numeração gravada. O próximo laudo sai com ${fmt()}.`)) m.close();
      });
      pf.focus();
    };
    const modelo = (key) => {
      const md = D.modelos.find((x) => x.key === key);
      const g = G();
      if (md.fixo) {
        const m = openModal(`<div class="pr-mh"><div class="pr-lzmh"><span class="pr-lzi b">${ic(md.icon, 22)}</span><div><h2>${esc(md.t)}</h2><p>${esc(md.s)} · ${esc(md.pg)}</p></div></div><button type="button" class="pr-ib" data-pr-x aria-label="Fechar">${ic('x', 20)}</button></div>
          <div class="pr-mb"><p class="pr-tx">${esc(md.nota)}</p><p class="pr-tx">Logotipo e nome da empresa vêm de Dados da empresa.</p></div>
          <div class="pr-mf"><button type="button" class="pr-btn is-primary" data-pr-x>Entendi</button></div>`, 'sm');
        return m;
      }
      const on = Object.fromEntries(md.partes.map((p) => [p.k, p.on]));
      let texto = md.texto;
      const mudou = () => texto.trim() !== md.texto_padrao.trim();
      const chip = () => `<span class="pr-lzch2${mudou() ? ' ed' : ''}">${mudou() ? 'Seu texto' : 'Texto do SiSGeo'}</span>`;
      const prev = () => `<div class="pr-lzpg"><span class="lg">${g.logo ? `<img src="${esc(g.logo)}" alt="">` : 'LOGO'}</span><span class="t">${esc(md.t.toUpperCase())}</span><span class="nm">Laudo nº ${esc(g.proximo_t)}</span>
        <i class="m"></i><i></i><i class="s"></i>${md.partes.filter((p) => on[p.k]).slice(0, 5).map(() => '<i class="m g"></i><i></i>').join('')}<span class="sp"></span>
        <span class="rod"><span>${g.rodape && g.contato ? esc(g.contato) : ''}</span><span>Página 1 de ${esc(md.pg.replace(/\D.*/, '') || '1')}</span></span></div>`;
      const m = openModal(`<div class="pr-mh"><div class="pr-lzmh"><span class="pr-lzi b">${ic(md.icon, 22)}</span><div><h2>${esc(md.t)} <span data-ed>${md.editado ? '<span class="pr-lzch2 ed">Editado</span>' : ''}</span></h2><p>Mudanças valem para os próximos laudos. Os já emitidos ficam como estão.</p></div></div><button type="button" class="pr-ib" data-pr-x aria-label="Fechar">${ic('x', 20)}</button></div>
        <div class="pr-lzmb"><div class="pr-lzml">
          <div><p class="pr-lzst">Partes do laudo</p>${md.partes.map((p) => `<label class="pr-lzpt${p.lock ? ' lk' : ''}"><span class="dt-chk"><input type="checkbox" class="dt-check" data-pt="${p.k}"${on[p.k] ? ' checked' : ''}${p.lock ? ' disabled' : ''} aria-label="${esc(p.t)}"></span>
            <span><b>${esc(p.t)}</b><small>${esc(p.s)}</small></span>${p.lock ? `<em>${ic('lock', 13, 2.2)}sempre sai</em>` : ''}</label>`).join('')}</div>
          <div><div class="pr-lzth"><p class="pr-lzst">${esc(md.texto_t)}</p><span data-chip>${chip()}</span><button type="button" class="pr-lzk" data-volta${mudou() ? '' : ' hidden'}>${ic('volta', 14, 2)}Voltar ao texto do SiSGeo</button></div>
            <textarea class="pr-in pr-lzta" data-texto maxlength="1500" rows="5" aria-label="${esc(md.texto_t)}">${esc(texto)}</textarea>
            <div class="pr-lzfl"><small>Toque num campo para pôr no texto. O SiSGeo preenche no laudo.</small>${md.campos.map((c) => `<button type="button" data-campo="${esc(c.k)}" title="${esc(c.t)}">{${esc(c.k)}}</button>`).join('')}</div></div>
        </div>
        <div class="pr-lzmr"><p class="pr-lzst">Prévia da primeira página</p><div data-prev>${prev()}</div><span class="cap">${esc(md.pg)} com as partes marcadas</span></div></div>
        <div class="pr-mf"><p class="pr-mfn">${ic('lock', 15, 2)}As partes com cadeado sempre saem: sem elas o laudo fica incompleto.</p><button type="button" class="pr-btn" data-pr-x>Cancelar</button><button type="button" class="pr-btn is-primary" data-ok>${ic('ok', 16, 2.4)}Salvar modelo</button></div>`, 'lz');
      const ta = m.mo.querySelector('[data-texto]');
      const refresh = () => {
        m.mo.querySelector('[data-chip]').innerHTML = chip();
        m.mo.querySelector('[data-volta]').hidden = !mudou();
        m.mo.querySelector('[data-prev]').innerHTML = prev();
      };
      ta.addEventListener('input', () => { texto = ta.value; refresh(); });
      m.mo.addEventListener('change', (e) => { const c = e.target.closest('[data-pt]'); if (c && !c.disabled) { on[c.dataset.pt] = c.checked; refresh(); } });
      m.mo.addEventListener('click', (e) => {
        const c = e.target.closest('[data-campo]');
        if (c) {
          const ins = `{${c.dataset.campo}}`, a = ta.selectionStart ?? ta.value.length, b = ta.selectionEnd ?? a;
          ta.value = ta.value.slice(0, a) + ins + ta.value.slice(b);
          ta.focus(); ta.setSelectionRange(a + ins.length, a + ins.length);
          texto = ta.value; refresh();
          return;
        }
        if (e.target.closest('[data-volta]')) { ta.value = md.texto_padrao; texto = ta.value; refresh(); ta.focus(); }
      });
      m.mo.querySelector('[data-ok]').addEventListener('click', async (e) => {
        if (busy) return;
        busy = true; const b = e.currentTarget; b.disabled = true;
        const r = await post(`/sisgeo/configuracoes/laudos/modelo/${md.key}`, { dados: { partes: on, texto } });
        busy = false; b.disabled = false;
        if (!r.ok) { toast(r.message, 'er'); return; }
        D = r.data; m.close(); draw(); toast(r.message);
      });
      return m;
    };
    root.addEventListener('change', (e) => {
      if (e.target.matches('[data-assina]')) {
        const t = G().tecnicos.find((x) => String(x.id) === e.target.value);
        salvaGeral({ assina: Number(e.target.value) }, `${t ? t.name : 'O técnico'} assina por padrão.`);
      } else if (e.target.matches('[data-rodape]')) {
        salvaGeral({ rodape: e.target.checked }, e.target.checked ? 'Rodapé ligado: endereço, telefone e e-mail saem em toda página.' : 'Rodapé desligado: sai só o número da página.');
      }
    });
    root.addEventListener('click', (e) => {
      if (e.target.closest('[data-num]')) { numeracao(); return; }
      const b = e.target.closest('[data-mod]');
      if (b) modelo(b.dataset.mod);
    });
    draw();
  };

  // ------------------------------------------------------------------ Configurações › Valor dos animais (valor por animal na relação de semoventes)
  const valores = () => {
    const copia = () => D.especies.map((e) => ({ ...e, categorias: e.categorias.map((c) => ({ t: c.t, s: c.s, v: c.v ? nf(c.v, 2) : '', racas: c.racas.map((r) => ({ r: r.r, v: nf(r.v, 2) })) })) }));
    let E = copia(), sp = (E.find((e) => e.n) || E[0]).k, sujo = false, busy = false;
    const esp = () => E.find((e) => e.k === sp);
    const conta = (e) => e.categorias.filter((c) => c.v || c.racas.some((r) => r.v)).length;
    const linha = (c, i) => `<tr data-cat="${i}"><td><b>${esc(c.t)}</b>${c.s ? `<small>${esc(c.s)}</small>` : ''}</td>
        <td><span class="pr-vain"><em>R$</em><input class="pr-in" inputmode="numeric" placeholder="0,00" value="${esc(c.v)}" data-v aria-label="Valor por animal: ${esc(c.t)}"></span></td>
        <td><button type="button" class="pr-lk" data-raca>${ic('mais', 15, 2.2)}Valor para uma raça</button></td></tr>
      ${c.racas.map((r, j) => `<tr class="pr-vasub" data-cat="${i}" data-r="${j}"><td><span class="pr-vari"><input class="pr-in" list="pr-va-racas" placeholder="Raça" maxlength="40" value="${esc(r.r)}" data-rn aria-label="Raça de ${esc(c.t)}"></span></td>
        <td><span class="pr-vain"><em>R$</em><input class="pr-in" inputmode="numeric" placeholder="0,00" value="${esc(r.v)}" data-rv aria-label="Valor de ${esc(r.r || 'outra raça')}: ${esc(c.t)}"></span></td>
        <td><span class="pr-vant">Vale só para ${esc(r.r || 'esta raça')}</span><button type="button" class="pr-ib" data-tira aria-label="Tirar o valor da raça">${ic('lixo', 17)}</button></td></tr>`).join('')}`;
    const draw = () => {
      setTimeout(() => { root.dataset.vis = '1'; }, 0);
      const e = esp();
      paint(root, `<div class="pr-pg${root.dataset.vis ? ' ja' : ''}">
        <div class="pr-head"><div class="pr-ht"><span class="pr-hic">${ic('cfg', 24, 1.8)}</span><div><small>Empresa · Configurações</small><h1>Valor dos animais</h1></div></div></div>
        ${navCfg('valores')}
        <p class="pr-plsub">O valor por animal que entra sozinho na relação de semoventes ao escolher a categoria (e a raça). Lá ele pode ser trocado só para aquele grupo.</p>
        <div class="pr-bar"><div class="pr-seg pr-vaseg" role="radiogroup" aria-label="Espécie">${E.map((x) => `<button type="button" role="radio" aria-checked="${x.k === sp}" class="${x.k === sp ? 'on' : ''}" data-sp="${esc(x.k)}">${esc(x.k)}${conta(x) ? `<em>${conta(x)}</em>` : ''}</button>`).join('')}</div>
          <label class="pr-vasel"><span class="pr-sr">Espécie</span><select class="pr-in" data-sps>${E.map((x) => `<option value="${esc(x.k)}" ${x.k === sp ? 'selected' : ''}>${esc(x.k)}</option>`).join('')}</select></label></div>
        <section class="pr-va"><datalist id="pr-va-racas">${e.racas.map((r) => `<option value="${esc(r)}"></option>`).join('')}</datalist>
          <div class="pr-rbw"><table class="pr-rbt pr-vat"><thead><tr><th>Categoria</th><th>Valor por animal</th><th>Raças com valor próprio</th></tr></thead>
          <tbody data-key="${esc(sp)}-${e.categorias.map((c) => c.racas.length).join('.')}">${e.categorias.map(linha).join('')}</tbody></table></div>
          <div class="pr-rbft"><small>${ic('info', 14, 2)} Categoria sem valor fica vazia na relação.${D.em ? ` Atualizado em ${esc(D.em)}${D.por ? ' por ' + esc(D.por) : ''}.` : ''}</small>
            <div class="pr-rbac"><button type="button" class="pr-btn ${sujo ? '' : 'off'}" data-descarta ${sujo ? '' : 'disabled'}>Desfazer</button><button type="button" class="pr-btn is-primary ${sujo ? '' : 'off'}" data-salva ${sujo && !busy ? '' : 'disabled'}>${ic('ok', 16, 2.4)}${busy ? 'Salvando…' : 'Salvar valores'}</button></div></div></section></div>`);
      root.querySelectorAll('[data-v],[data-rv]').forEach((i) => { if (!i.prMask) { maskDec(i, 2); i.prMask = true; } });
    };
    const cat = (el) => esp().categorias[Number(el.closest('[data-cat]').dataset.cat)];
    root.addEventListener('input', (e) => {
      const t = e.target;
      if (t.matches('[data-v]')) cat(t).v = t.value;
      else if (t.matches('[data-rv]')) cat(t).racas[Number(t.closest('[data-r]').dataset.r)].v = t.value;
      else if (t.matches('[data-rn]')) cat(t).racas[Number(t.closest('[data-r]').dataset.r)].r = t.value;
      else return;
      if (!sujo) { sujo = true; draw(); }
    });
    root.addEventListener('change', (e) => { if (e.target.matches('[data-sps]')) { sp = e.target.value; draw(); } else if (e.target.matches('[data-rn]')) draw(); });
    root.addEventListener('click', async (e) => {
      const b = e.target.closest('button');
      if (!b) return;
      if (b.dataset.sp) { sp = b.dataset.sp; draw(); return; }
      if (b.hasAttribute('data-raca')) {
        const c = cat(b); c.racas.push({ r: '', v: '' }); sujo = true; draw();
        const tr = root.querySelector(`tr[data-cat="${b.closest('[data-cat]').dataset.cat}"][data-r="${c.racas.length - 1}"] [data-rn]`);
        if (tr) tr.focus();
        return;
      }
      if (b.hasAttribute('data-tira')) { cat(b).racas.splice(Number(b.closest('[data-r]').dataset.r), 1); sujo = true; draw(); return; }
      if (b.hasAttribute('data-descarta')) { E = copia(); sujo = false; draw(); toast('Alterações desfeitas.'); return; }
      if (b.hasAttribute('data-salva')) {
        if (busy) return;
        const dados = {};
        E.forEach((x) => { dados[x.k] = {}; x.categorias.forEach((c) => { dados[x.k][c.t] = { v: c.v, racas: c.racas }; }); });
        busy = true; draw();
        const r = await post('/sisgeo/configuracoes/valor-animais/salvar', { dados });
        busy = false;
        if (!r.ok) { draw(); toast(r.message || 'Não consegui gravar.', 'er'); return; }
        D = r.data; E = copia(); sujo = false; draw(); toast(r.message);
      }
    });
    window.addEventListener('beforeunload', (e) => { if (sujo) { e.preventDefault(); e.returnValue = ''; } });
    draw();
  };

  if (view === 'producao') producao();
  else if (view === 'planilhas') planilhas();
  else if (view === 'rebanho') rebanho();
  else if (view === 'laudos') laudos();
  else if (view === 'valores') valores();
  else lista();
})();
