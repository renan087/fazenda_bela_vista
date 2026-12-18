/* SiSGeo · Contratos do cliente (Menu do cliente › Contratos › Cessão de imóvel), prefixo cc-.
   Os contratos em que o cliente recebe ou cede um imóvel. As janelas (ceder, conferir e emitir, enviar assinado,
   encerrar, renovar, excluir) são as de sempre: data-act="cessao" em area_records.js chama SisgeoCessao.acao.
   Uso: SisgeoClienteContratos.render(caixa, { data, dono }). */
window.SisgeoClienteContratos = (() => {
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const P = {
    mais: 'M12 5v14M5 12h14', ok: 'M5 12l5 5 9-11', lapis: 'M4 20h4L19 9l-4-4L4 16zM14 6l4 4', doc: 'M7 3h7l4 4v14H7zM14 3v4h4', x: 'm6 6 12 12M18 6 6 18',
    dots: 'M5 12h.01M12 12h.01M19 12h.01', down: 'M12 4v12M7 11l5 5 5-5M4 20h16', up: 'M12 16V4M7 9l5-5 5 5M4 20h16', eye: 'M2 12s4-7 10-7 10 7 10 7-4 7-10 7S2 12 2 12zM12 15a3 3 0 1 0 0-6 3 3 0 0 0 0 6z',
    giro: 'M20 11a8 8 0 1 0-2.3 5.7M20 4v7h-7', fim: 'M6 6h12v12H6z', lixo: 'M4 7h16M9 7V4h6v3M6 7l1 13h10l1-13', chave: 'M15 7a4 4 0 1 1-3.9 4.9L4 19v-3h3v-3h3l1.1-1.1A4 4 0 0 1 15 7z', casa: 'M3 10.5 12 3l9 7.5V21H3z', vai: 'm9 6 6 6-6 6',
  };
  const ic = (k, s = 18, w = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  const pl = (n, um, varios) => `${n} ${n === 1 ? um : varios}`;
  const sigla = (t) => String(t || '?').trim().split(/\s+/).filter((w) => w.length > 2).slice(0, 2).map((w) => w[0]).join('').toUpperCase() || '?';
  const num4 = (v) => Number(v || 0).toLocaleString('pt-BR', { minimumFractionDigits: 4, maximumFractionDigits: 4 });
  const num2 = (v) => Number(v || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const dt = (s) => { const m = String(s || '').match(/(\d{2})\/(\d{2})\/(\d{4})/); return m ? new Date(+m[3], +m[2] - 1, +m[1]) : null; };
  const reduz = () => matchMedia('(prefers-reduced-motion: reduce)').matches;
  const estreito = () => matchMedia('(max-width: 899px)').matches;
  const S = { sel: 0, folha: false, menu: false, ceder: false };
  // situação do contrato: rascunho e emitido (falta assinar) antes do prazo
  const selo = (x) => (x.status === 'rascunho' ? ['warn', 'Rascunho'] : x.status === 'emitido' && !x.has_signed ? ['info', 'Falta assinar']
    : { vigor: ['ok', 'Em vigor'], vence: ['warn', x.state_label], futura: ['info', x.state_label], vencida: ['err', x.state_label], encerrada: ['mu', x.state_label] }[x.state] || ['mu', x.state_label]);
  const passos = (x) => {
    const n = x.status === 'rascunho' ? 1 : x.has_signed ? 3 : 2;
    return `<ol class="cc-passos" aria-label="Andamento do contrato">${['Rascunho', 'Emitido', 'Assinado'].map((t, i) => `<li class="${i < n ? 'is-feito' : ''}${i === n - 1 ? ' is-agora' : ''}"><span>${i < n ? ic('ok', 12, 3) : ''}</span>${t}</li>`).join('')}</ol>`;
  };
  const prazo = (x) => {
    const a = dt(x.start); const b = dt(x.end);
    if (!a || !b) return '';
    const hoje = new Date();
    const pct = Math.max(0, Math.min(100, ((hoje - a) / (b - a)) * 100));
    const meses = Math.max(0, Math.round((b - hoje) / (864e5 * 30.44)));
    const falta = hoje > b ? 'Prazo terminado' : hoje < a ? 'Ainda não começou' : `Faltam ${meses >= 12 ? `${pl(Math.floor(meses / 12), 'ano', 'anos')}${meses % 12 ? ` e ${pl(meses % 12, 'mês', 'meses')}` : ''}` : pl(meses, 'mês', 'meses')}`;
    return `<div class="cc-prazo"><div class="cc-prazo-l"><span>${esc(x.start)}</span><b>${falta}</b><span>${esc(x.end)}</span></div><div class="cc-prazo-b" aria-hidden="true"><i style="width:${pct}%"></i></div></div>`;
  };
  const botoes = (x, p) => {
    if (x.status === 'rascunho') return `<button type="button" class="cc-bt is-primary" data-act="cessao" data-cs="conferir" data-id="${p.id}" data-cessao="${x.id}">${ic('ok', 17, 2.2)}Conferir e emitir</button>`;
    if (x.has_signed) return `<a class="cc-bt is-primary" href="/sisgeo/cessoes/${x.id}/assinado?ver=1" target="_blank" rel="noopener">${ic('eye', 17)}Ver assinado</a><a class="cc-bt" href="/sisgeo/cessoes/${x.id}/contrato">${ic('down', 17)}Baixar contrato</a>`;
    return `<button type="button" class="cc-bt is-primary" data-act="cessao" data-cs="assinado" data-id="${p.id}" data-cessao="${x.id}">${ic('up', 17)}Enviar assinado</button><a class="cc-bt" href="/sisgeo/cessoes/${x.id}/contrato">${ic('down', 17)}Baixar contrato</a>`;
  };
  const mais = (x, p) => {
    const it = [];
    if (x.status === 'rascunho') it.push(['ceder', 'lapis', 'Continuar editando']);
    if (x.in_force) it.push(['encerrar', 'fim', 'Encerrar antes do prazo']);
    if (x.state === 'vencida' || x.state === 'vence' || x.state === 'encerrada') it.push(['renovar', 'giro', 'Renovar o contrato']);
    it.push(['excluir', 'lixo', x.status === 'rascunho' ? 'Excluir o rascunho' : 'Excluir o contrato']);
    return `<div class="cc-menu"><button type="button" class="cc-ib" data-cc-menu aria-haspopup="menu" aria-expanded="${S.menu}" aria-label="Mais ações do contrato">${ic('dots', 20, 3)}</button>
      <div class="cc-menu-p" role="menu"${S.menu ? '' : ' hidden'}>${it.map(([cs, i, t]) => `<button type="button" role="menuitem" class="${cs === 'excluir' ? 'is-danger' : ''}" data-act="cessao" data-cs="${cs}" data-id="${p.id}" data-cessao="${x.id}">${ic(i, 17)}${t}</button>`).join('')}</div></div>`;
  };
  const parte = (nome, sub, dir, cls = '') => `<div class="cc-pt ${cls}"><span class="cc-av">${esc(sigla(nome))}</span><span class="cc-pt-t"><b>${esc(nome)}</b><small>${esc(sub)}</small></span>${dir}</div>`;
  const detalhe = (it) => {
    if (!it) return '<div class="cc-det-vz">Escolha um contrato na lista.</div>';
    const { x, p } = it;
    const [cor, txt] = selo(x);
    const pr = x.price || {};
    const linhas = [['Matrícula', p.registration], ['O que vai explorar', (x.uses || []).join(', ')], ['Pagamento', x.kind === 'comodato' ? 'Gratuito (comodato)' : pr.share ? `${pr.share}% da produção` : pr.value || ''], ['Benfeitorias', (x.improvements || []).join(', ')]]
      .filter(([, v]) => v).map(([k, v]) => `<div><dt>${k}</dt><dd>${esc(v)}</dd></div>`).join('');
    return `<div class="cc-det-h"><div class="cc-det-tt"><small>${esc(x.kind_label)} · ${esc(txt)}</small><h3>${esc(p.name)}</h3></div>${mais(x, p)}<button type="button" class="cc-x" data-cc-fecha aria-label="Fechar">${ic('x', 18, 2)}</button></div>
      ${passos(x)}
      <div class="cc-area is-${cor}"><div><small>Área cedida</small><b>${esc(num4(x.area_ha))}<span>ha</span></b><p>${x.whole ? 'O imóvel inteiro' : `${p.total_area_ha ? `de ${esc(num4(p.total_area_ha))} ha do imóvel` : ''}${x.pct != null ? ` · ${String(x.pct).replace('.', ',')}%` : ''}`}</p></div></div>
      ${prazo(x)}
      <h4 class="cc-cap">Partes</h4>
      <div class="cc-pts">${(x.grantors || []).map((g) => parte(g.name, `${x.grantor_role || 'Proprietário'}${g.document ? ` · ${g.document}` : ''}`, g.share_label ? `<span class="cc-pc">${esc(g.share_label)}</span>` : '')).join('')}
        ${parte(x.lessee_name, `${x.lessee_role || 'Usa o imóvel'}${x.lessee_document ? ` · ${x.lessee_document}` : ''}`, '', 'is-usa')}</div>
      <div class="cc-ccl"><span class="cc-ccl-ic">${ic('doc', 20)}</span><span class="cc-ccl-t"><b>Cláusulas do contrato</b><small>${pl(x.clauses_count || 0, 'cláusula', 'cláusulas')}${x.clauses_mine ? ` · ${pl(x.clauses_mine, 'escrita', 'escritas')} por vocês` : x.clauses_custom ? ' · com mudanças' : ' · do modelo do SiSGeo'}</small></span>
        <a class="cc-bt" href="/sisgeo/cessoes/${x.id}/clausulas">${x.has_signed ? `${ic('eye', 17)}Ver` : `${ic('lapis', 17)}Editar cláusulas`}</a></div>
      ${linhas ? `<dl class="cc-dl">${linhas}</dl>` : ''}
      <div class="cc-det-a">${botoes(x, p)}</div>`;
  };

  const render = (box, ctx) => {
    if (!box) return;
    const dados = ctx.data;
    const c = dados.clients.find((v) => v.id === ctx.dono);
    if (!c) { box.innerHTML = ''; return; }
    const meus = dados.properties.filter((p) => p.client_id === c.id || (p.owner_ids || []).includes(c.id));
    const itens = dados.properties.flatMap((p) => (p.cessions || []).filter((x) => x.lessee_id === c.id || (x.grantors || []).some((g) => g.client_id === c.id)).map((x) => ({ x, p, recebe: x.lessee_id === c.id })));
    const ativos = itens.filter(({ x }) => x.state !== 'encerrada' && x.state !== 'vencida');
    const antigos = itens.filter(({ x }) => x.state === 'encerrada' || x.state === 'vencida');
    if (!itens.some(({ x }) => x.id === S.sel)) S.sel = (ativos[0] || itens[0] || { x: {} }).x.id || 0;
    const atual = itens.find(({ x }) => x.id === S.sel);
    const vigor = itens.filter(({ x }) => x.in_force && x.has_signed).length;
    const assinar = itens.filter(({ x }) => x.status === 'emitido' && !x.has_signed).length;
    const recebida = itens.filter(({ x, recebe }) => recebe && x.state !== 'encerrada' && x.state !== 'vencida').reduce((s, { x }) => s + (x.area_ha || 0), 0);
    const nImo = new Set(itens.filter(({ recebe, x }) => recebe && x.state !== 'encerrada' && x.state !== 'vencida').map(({ p }) => p.id)).size;
    const kpi = (cls, i, rot, v, sub) => `<div class="cc-kpi"><span class="cc-kpi-ic is-${cls}">${ic(i, 18)}</span><div><small>${rot}</small><b>${v}</b><span>${sub}</span></div></div>`;
    const ceder = `<div class="cc-ceder">${meus.length === 1 ? `<button type="button" class="cc-bt is-primary" data-act="cessao" data-cs="ceder" data-id="${meus[0].id}">${ic('mais', 17, 2.2)}Ceder um imóvel</button>`
      : `<button type="button" class="cc-bt is-primary" data-cc-ceder aria-haspopup="menu" aria-expanded="${S.ceder}"${meus.length ? '' : ' disabled title="Cadastre um imóvel do cliente primeiro"'}>${ic('mais', 17, 2.2)}Ceder um imóvel</button>
        <div class="cc-menu-p is-ceder" role="menu"${S.ceder ? '' : ' hidden'}><p>Qual imóvel será cedido?</p>${meus.map((p) => `<button type="button" role="menuitem" data-act="cessao" data-cs="ceder" data-id="${p.id}">${ic('casa', 17)}${esc(p.name)}</button>`).join('')}</div>`}</div>`;
    const linha = ({ x, p, recebe }) => {
      const [cor, txt] = selo(x);
      const quem = recebe ? `de ${(x.grantors || []).length > 1 ? pl(x.grantors.length, 'proprietário', 'proprietários') : ((x.grantors || [])[0] || {}).name || 'proprietário'}` : `a ${x.lessee_name}`;
      return `<button type="button" class="cc-li${x.id === S.sel ? ' is-on' : ''}" data-cc-sel="${x.id}" aria-pressed="${x.id === S.sel}"><span class="cc-av is-${recebe ? 'v' : 'c'}">${esc(sigla(p.name))}</span>
        <span class="cc-li-t"><b>${esc(p.name)}</b><small>${esc(x.kind_label)} · ${esc(quem)}</small><strong>${esc(num4(x.area_ha))} ha ${recebe ? 'recebidos' : 'cedidos'}</strong></span><span class="cc-pill is-${cor}">${esc(txt)}</span></button>`;
    };
    box.innerHTML = `<header class="cc-top"><div><small>Imóveis cedidos para ${esc(c.name)} ou por ${esc(c.name)}</small><h2>Cessão de imóvel</h2></div>${ceder}</header>
      <section class="cc-card cc-kpis" aria-label="Resumo dos contratos">${kpi('ok', 'ok', 'Em vigor', vigor, pl(vigor, 'contrato assinado', 'contratos assinados'))}${kpi('warn', 'lapis', 'Falta assinar', assinar, assinar ? 'guarde o PDF assinado' : 'nada pendente')}${kpi('info', 'doc', 'Área recebida', `${num2(recebida)}`, nImo ? `ha em ${pl(nImo, 'imóvel', 'imóveis')}` : 'ha')}</section>
      ${itens.length ? `<div class="cc-dupla cc-in"><section class="cc-card cc-lista" aria-label="Contratos">${ativos.map(linha).join('') || '<p class="cc-vz">Nenhum contrato em andamento.</p>'}
          ${antigos.length ? `<details class="cc-old"><summary>Encerrados e vencidos <span>${antigos.length}</span></summary>${antigos.map(linha).join('')}</details>` : ''}</section>
        <div class="cc-veu" data-cc-veu${S.folha ? '' : ' hidden'}></div>
        <aside class="cc-card cc-det${S.folha ? ' is-aberta' : ''}" aria-label="Contrato escolhido" aria-live="polite">${detalhe(atual)}</aside></div>`
        : `<section class="cc-card cc-vazio cc-in"><span class="cc-vazio-ic">${ic('chave', 28, 1.7)}</span><h3>Nenhum contrato de cessão</h3><p>Quando os proprietários cedem o imóvel para ${esc(c.name)} usar (comodato, arrendamento ou parceria), o SiSGeo monta o contrato aqui, pronto para assinar.</p>${meus.length ? '' : '<p class="cc-dica">Para ceder um imóvel de outro proprietário, abra o imóvel dele e use Ceder o imóvel.</p>'}</section>`}`;
    if (reduz()) box.querySelectorAll('.cc-in').forEach((el) => el.classList.remove('cc-in'));
    liga(box, ctx);
  };

  const liga = (box, ctx) => {
    if (box.dataset.ligado) return;
    box.dataset.ligado = '1';
    const de_novo = () => render(box, ctx);
    const fecha = () => {
      if (!S.folha) return;
      const det = box.querySelector('.cc-det');
      const fim = () => { S.folha = false; de_novo(); const v = box.querySelector(`[data-cc-sel="${S.sel}"]`); if (v) v.focus(); };
      if (det && !reduz()) { det.classList.add('is-sai'); setTimeout(fim, 180); } else fim();
    };
    box.addEventListener('click', (e) => {
      if (e.target.closest('[data-act]')) { if (S.menu || S.ceder) { S.menu = false; S.ceder = false; setTimeout(de_novo, 0); } return; }
      const t = e.target.closest('[data-cc-sel],[data-cc-menu],[data-cc-ceder],[data-cc-fecha],[data-cc-veu]');
      if (!t) return;
      if ('ccMenu' in t.dataset) { S.menu = !S.menu; S.ceder = false; de_novo(); if (S.menu) box.querySelector('.cc-det .cc-menu-p button').focus(); return; }
      if ('ccCeder' in t.dataset) { S.ceder = !S.ceder; S.menu = false; de_novo(); if (S.ceder) box.querySelector('.is-ceder button').focus(); return; }
      if ('ccFecha' in t.dataset || 'ccVeu' in t.dataset) { fecha(); return; }
      if (t.dataset.ccSel) { S.sel = Number(t.dataset.ccSel); S.menu = false; S.folha = estreito(); de_novo(); }
    });
    // menus fecham ao clicar fora e com Esc
    document.addEventListener('click', (e) => { if ((S.menu || S.ceder) && !e.target.closest('.cc-menu,.cc-ceder')) { S.menu = false; S.ceder = false; de_novo(); } });
    document.addEventListener('keydown', (e) => {
      if (e.key !== 'Escape') return;
      if (S.menu || S.ceder) { const volta = S.menu ? '[data-cc-menu]' : '[data-cc-ceder]'; S.menu = false; S.ceder = false; de_novo(); const b = box.querySelector(volta); if (b) b.focus(); return; }
      if (S.folha && !document.querySelector('.cs-dlg:not([hidden]), [role="dialog"][aria-modal="true"]:not([hidden])')) fecha();
    });
  };

  return { render };
})();
