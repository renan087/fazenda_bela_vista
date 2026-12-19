/* SiSGeo · Documentos do cliente (Menu do cliente › Documentos), prefixo cd-.
   Junta os documentos do cliente (CAF, CND, embargos, certidão do IBAMA) e os de cada imóvel (CCIR, ITR, CAR).
   Só mostra e organiza: cada documento abre a mesma janela de sempre (data-act="doc" em area_records.js).
   Uso: SisgeoClienteDocs.render(caixa, { data, dono }) — chamado a cada mudança na lista. */
window.SisgeoClienteDocs = (() => {
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const P = {
    doc: 'M7 3h7l4 4v14H7zM14 3v4h4M10 12h5M10 16h5', user: 'M12 12a4 4 0 1 0 0-8 4 4 0 0 0 0 8zM4 21a8 8 0 0 1 16 0', casa: 'M3 10.5 12 3l9 7.5V21H3zM9 21v-6h6v6',
    grade: 'M4 4h7v7H4zM13 4h7v7h-7zM4 13h7v7H4zM13 13h7v7h-7z', alerta: 'M12 4 2.8 20h18.4zM12 10v4M12 17h.01', ok: 'M5 12l5 5 9-11', x: 'm6 6 12 12M18 6 6 18',
    giro: 'M20 11a8 8 0 1 0-2.3 5.7M20 4v7h-7', vai: 'm9 6 6 6-6 6', lapis: 'M4 20h4L19 9l-4-4L4 16zM14 6l4 4', fora: 'M14 4h6v6M20 4l-9 9M18 14v6H4V6h6', mais: 'M12 5v14M5 12h14', scan: 'M5 9V4h14v5M5 14h14v6H5zM3 9h18v5H3zM8 17h8', raio: 'M13 3 5 13.5h6L10 21l8.5-11H12.5z',
  };
  const ic = (k, s = 18, w = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  const pl = (n, um, varios) => `${n} ${n === 1 ? um : varios}`;
  const ha = (v) => (v ? `${Number(v).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 })} ha` : '');
  const NOME = { caf: 'Agricultura familiar (CAF)', cnd_cpf: 'CND Federal', emb: 'Embargos no IBAMA', cne: 'Certidão do IBAMA', ccir: 'CCIR', cnd_itr: 'Certidão do ITR', car: 'Recibo do CAR' };
  const ORD = { falta: 0, vence: 1, livre: 2, ok: 3 };
  const reduz = () => matchMedia('(prefers-reduced-motion: reduce)').matches;
  const estreito = () => matchMedia('(max-width: 899px)').matches;
  const S = { aba: '', pid: 0, f: 'todos', ft: 'todos', sel: '', folha: false, ligado: null };

  // ------------------------------------------------------------ cada documento vira um item com a mesma cara
  const doc = (k, obj, de, dados) => {
    if (k === 'car') {
      const tem = !!obj.car_number;
      return { k, id: obj.id, chave: `car:${obj.id}`, nome: NOME.car, de, st: tem ? 'ok' : 'falta', cor: tem ? 'ok' : 'err', selo: tem ? 'Informado' : 'Falta', texto: tem ? obj.car_number : 'Número do CAR não informado', imovel: true };
    }
    const r = window.SisgeoCertidoes.resumo(k, obj, dados);
    if (r.parada) return null;
    const e = window.SisgeoCertidoes.estado(k, obj, dados);
    const st = e ? e.st : r.selo ? 'ok' : 'falta';
    const cor = st === 'falta' || (e && e.ruim) ? 'err' : st === 'vence' ? 'warn' : st === 'livre' ? 'info' : 'ok';
    return { k, id: obj.id, chave: `${k}:${obj.id}`, nome: NOME[k], de, st, cor, selo: (e && e.selo) || r.selo || 'Ver', texto: r.texto || '', editar: !!(r.editar || (e && e.editar)), imovel: k === 'ccir' || k === 'cnd_itr' };
  };
  const precisa = (d) => d.st === 'falta' || d.st === 'vence';
  const ordena = (l) => l.slice().sort((a, b) => ORD[a.st] - ORD[b.st]);
  const doCliente = (c, dados) => ['caf', 'cnd_cpf', 'emb', 'cne'].map((k) => doc(k, c, c.name, dados)).filter(Boolean);
  const doImovel = (p, dados) => ['ccir', 'cnd_itr', 'car'].map((k) => doc(k, p, p.name, dados)).filter(Boolean);

  // ------------------------------------------------------------ pedaços da tela
  const pill = (d) => `<span class="cd-pill is-${d.cor}">${esc(d.selo)}</span>`;
  const acao = (d, cls = 'cd-bt is-primary', rot = '') => {
    if (d.k === 'car') return d.st === 'ok' ? `<a class="${cls}" href="/sisgeo/clientes/${S.dono}/imoveis?imovel=${d.id}">${ic('casa', 17)}${rot || 'Ver no imóvel'}</a>`
      : `<button type="button" class="${cls}" data-act="edit-prop" data-part="car" data-id="${d.id}">${ic('lapis', 17)}${rot || 'Informar o CAR'}</button>`;
    if (d.editar) return `<button type="button" class="${cls}" data-act="edit-client" data-id="${d.id}">${ic('lapis', 17)}${rot || 'Cadastrar o CPF'}</button>`;
    const t = rot || { falta: 'Resolver', vence: 'Renovar', livre: 'Consultar', ok: 'Abrir documento' }[d.st];
    return `<button type="button" class="${cls}" aria-haspopup="dialog" data-act="doc" data-kind="${d.k}" data-id="${d.id}">${ic(d.st === 'ok' ? 'doc' : 'giro', 17)}${esc(t)}</button>`;
  };
  // validade lida do texto ("Vale até 22/12/2026"): o que falta, numa barra
  const prazo = (d) => {
    const m = String(d.texto).match(/(\d{2})\/(\d{2})\/(\d{4})/);
    if (!m) return '';
    const dias = Math.ceil((new Date(+m[3], +m[2] - 1, +m[1], 23, 59) - new Date()) / 864e5);
    const pct = Math.max(4, Math.min(100, 100 - (dias / 180) * 100));
    const cor = dias < 0 ? 'err' : dias <= 30 ? 'warn' : 'ok';
    return `<div class="cd-prazo is-${cor}"><div class="cd-prazo-t"><b>${dias < 0 ? 'Venceu' : 'Vale até'} ${m[0]}</b><small>${dias < 0 ? `há ${pl(-dias, 'dia', 'dias')}` : dias === 0 ? 'vence hoje' : `faltam ${pl(dias, 'dia', 'dias')}`}</small></div>
      <div class="cd-prazo-b" role="img" aria-label="${dias < 0 ? 'Vencido' : `Faltam ${pl(dias, 'dia', 'dias')}`}"><i style="width:${pct}%"></i></div></div>`;
  };
  const linha = (d) => `<button type="button" class="cd-li${S.sel === d.chave ? ' is-on' : ''}${S.flash === d.chave ? ' dg-flash' : ''}" data-cd-sel="${d.chave}" aria-pressed="${S.sel === d.chave}">
      <span class="cd-li-ic is-${d.cor}">${ic('doc', 17)}</span><span class="cd-li-t"><b>${esc(d.nome)}</b><small>${esc(d.texto)}</small></span>${pill(d)}</button>`;
  const detalhe = (d) => (!d ? '<div class="cd-det-vz">Escolha um documento na lista para ver a situação.</div>' : `
      <div class="cd-det-h"><span class="cd-li-ic is-${d.cor} is-g">${ic('doc', 20)}</span><div class="cd-det-tt"><h3>${esc(d.nome)}</h3><small>${d.imovel ? esc(d.de) : 'Do cliente'}</small></div>${pill(d)}
        <button type="button" class="cd-x" data-cd-fecha aria-label="Fechar">${ic('x', 18, 2)}</button></div>
      ${prazo(d) || `<div class="cd-sit is-${d.cor}">${ic(d.cor === 'ok' ? 'ok' : d.cor === 'info' ? 'doc' : 'alerta', 18)}<span>${esc(d.texto || d.selo)}</span></div>`}
      <dl class="cd-dl"><div><dt>Situação</dt><dd>${esc(d.selo)}</dd></div><div><dt>${d.imovel ? 'Imóvel' : 'Cliente'}</dt><dd>${esc(d.de)}</dd></div>${d.k === 'car' && d.st === 'ok' ? `<div><dt>Número</dt><dd class="is-mono">${esc(d.texto)}</dd></div>` : ''}</dl>
      <p class="cd-dica">${d.k === 'car' ? 'O número do CAR fica no cadastro do imóvel.' : 'Na janela do documento você guarda o PDF, consulta de novo e vê o histórico.'}</p>
      <div class="cd-det-a">${acao(d)}${window.SisgeoDigitalizar && ['ccir', 'cnd_itr', 'caf', 'cnd_cpf', 'cne'].includes(d.k) ? `<button type="button" class="cd-bt" data-dg-abre="${d.chave}">${ic('scan', 17)}Digitalizar</button>` : ''}</div>`);

  const render = (box, ctx) => {
    if (!box) return;
    const dados = ctx.data;
    S.dono = ctx.dono;
    S.ctx = ctx;
    const dg = window.SisgeoDigitalizar;
    const c = dados.clients.find((x) => x.id === ctx.dono);
    if (!c) { box.innerHTML = ''; return; }
    const props = dados.properties.filter((p) => p.client_id === c.id || (p.owner_ids || []).includes(c.id));
    if (!S.pid || !props.some((p) => p.id === S.pid)) S.pid = props.length ? props[0].id : 0;
    const q = new URLSearchParams(location.search);
    if (!S.aba) S.aba = (q.get('imovel') || q.get('aba') === 'imovel') && props.length ? 'imo' : q.get('aba') === 'todos' && props.length ? 'todos' : 'cli';
    const pq = Number(new URLSearchParams(location.search).get('imovel'));
    if (pq && props.some((p) => p.id === pq) && !S.ligado) S.pid = pq;
    const dc = doCliente(c, dados);
    const porImovel = props.map((p) => ({ p, docs: doImovel(p, dados) }));
    const todos = [...dc, ...porImovel.flatMap((x) => x.docs)];
    const pend = ordena(todos.filter(precisa));
    const emDia = todos.length - pend.length;
    const prox = pend[0];
    const pImo = porImovel.find((x) => x.p.id === S.pid);
    // Digitalizar: onde cada arquivo da bandeja pode ser solto (os documentos que estão na tela)
    if (dg) {
      const cert = (d, obj, onde) => ({ chave: d.chave, nome: d.nome, de: d.de, onde, tipo: 'cert', k: d.k, obj, cid: c.id, pid: onde === 'imo' ? obj.id : 0, st: d.st, aceita: !['car', 'emb'].includes(d.k) });
      const fixos = [...dc.map((d) => cert(d, c, 'cli')), ...(pImo ? pImo.docs.map((d) => cert(d, pImo.p, 'imo')) : [])];
      // os da ficha do imóvel (matrícula, CAR, ART...) chegam depois: lidos na hora
      const daFicha = () => (pImo && window.SisgeoDocumentos ? window.SisgeoDocumentos.itens(pImo.p.id).map((i) => ({ chave: `dx:${pImo.p.id}:${i.kind}`, nome: i.label, de: pImo.p.name, onde: 'imo', tipo: 'dx', k: i.kind, pid: pImo.p.id, st: ['ok', 'velho'].includes(i.status) ? 'ok' : 'falta', aceita: true })) : []);
      dg.liga({ csrf: ctx.csrf, avisa: ctx.avisa, recebe: ctx.recebe, imovel: ctx.imovel, alvos: () => [...fixos, ...daFicha()],
        quem: { cid: c.id, cnome: c.name, pid: S.aba === 'imo' && pImo ? pImo.p.id : 0, pidSel: pImo ? pImo.p.id : 0, pnome: pImo ? pImo.p.name : '', aba: S.aba },
        redesenha: (chave) => { if (chave && !chave.startsWith('dx:')) { S.sel = chave; S.flash = chave; setTimeout(() => { S.flash = ''; }, 1800); } S.ligado = true; render(box, S.ctx); } });
      if (dg.tem() && S.aba === 'todos') S.aba = props.length ? 'imo' : 'cli';
    }

    // resumo de cima
    const raio = 22; const vol = 2 * Math.PI * raio; const parte = todos.length ? emDia / todos.length : 1;
    const topo = `<section class="cd-card cd-res" aria-label="Resumo dos documentos">
        <div class="cd-anel" role="img" aria-label="${emDia} de ${todos.length} documentos em dia"><svg viewBox="0 0 54 54" width="64" height="64" aria-hidden="true"><circle cx="27" cy="27" r="${raio}" class="cd-anel-f"/><circle cx="27" cy="27" r="${raio}" class="cd-anel-v" stroke-dasharray="${vol}" stroke-dashoffset="${vol * (1 - parte)}"/></svg><span><b>${emDia}</b><small>de ${todos.length}</small></span></div>
        <div class="cd-res-t"><small>Documentos em dia</small><h2>${pend.length ? `${pl(pend.length, 'precisa', 'precisam')} de atenção` : 'Tudo em dia'}</h2><p>Somando o cliente${props.length ? ` e ${props.length === 1 ? 'o imóvel' : `os ${props.length} imóveis`}` : ''}. Vencidos e faltando aparecem primeiro.</p></div>
        ${prox ? `<div class="cd-prox is-${prox.cor}"><span class="cd-prox-ic">${ic('alerta', 18)}</span><div class="cd-prox-t"><small>Próximo passo</small><b>${esc(prox.nome)}</b><span>${esc(prox.imovel ? `${prox.de} · ${prox.texto}` : prox.texto)}</span></div>${acao(prox, 'cd-bt is-primary is-p')}</div>`
          : `<div class="cd-prox is-ok"><span class="cd-prox-ic">${ic('ok', 18)}</span><div class="cd-prox-t"><small>Tudo certo</small><b>Nada vencido</b><span>Os documentos estão em dia.</span></div></div>`}
      </section>`;

    const ponto = (l) => (l.some(precisa) ? '<i class="cd-dot" aria-label="tem pendência"></i>' : '');
    const abas = `<div class="cd-abas-l"><div class="cd-abas" role="tablist" aria-label="De quem são os documentos">
        <button type="button" role="tab" class="cd-aba" data-cd-aba="cli" aria-selected="${S.aba === 'cli'}">${ic('user', 16)}Do cliente${ponto(dc)}</button>
        ${props.length ? `<button type="button" role="tab" class="cd-aba" data-cd-aba="imo" aria-selected="${S.aba === 'imo'}">${ic('casa', 16)}Do imóvel${ponto(pImo ? pImo.docs : [])}</button>
        <button type="button" role="tab" class="cd-aba" data-cd-aba="todos" aria-selected="${S.aba === 'todos'}">${ic('grade', 16)}Todos os imóveis${ponto(porImovel.flatMap((x) => x.docs))}</button>` : ''}</div>
        ${S.aba === 'imo' && props.length ? `<label class="cd-imo"><span class="cd-imo-ic">${ic('casa', 16)}</span><span class="cd-imo-t"><small>Imóvel</small><select data-cd-pid aria-label="Escolher o imóvel">${props.map((p) => `<option value="${p.id}"${p.id === S.pid ? ' selected' : ''}>${esc(p.name)}</option>`).join('')}</select></span><span class="cd-imo-tr">Trocar</span></label>` : ''}
        ${dg ? `<button type="button" class="cd-bt dg-abre" data-dg-abre="" aria-haspopup="dialog">${ic('scan', 17)}Digitalizar documento<span class="dg-novo">Novo</span></button>` : ''}
        ${window.SisgeoTesteEmissao ? `<button type="button" class="cd-bt cd-teste" data-cd-teste aria-haspopup="dialog">${ic('raio', 17)}Testar emissão automática</button>` : ''}</div>`;

    let corpo;
    if (S.aba === 'todos' && props.length) {
      const lin = porImovel.filter((x) => S.ft === 'todos' || x.docs.some(precisa));
      const cel = (d) => (d ? (d.k === 'car' ? `<span class="cd-cel">${pill(d)}</span>` : `<button type="button" class="cd-cel" aria-haspopup="dialog" data-act="doc" data-kind="${d.k}" data-id="${d.id}" aria-label="${esc(d.nome)} de ${esc(d.de)}: ${esc(d.selo)}">${pill(d)}</button>`) : '<span class="cd-cel">—</span>');
      const by = (x, k) => x.docs.find((d) => d.k === k);
      corpo = `<section class="cd-card cd-lista is-todos cd-in">
          <div class="cd-seg" role="group" aria-label="Filtrar imóveis"><button type="button" data-cd-ft="todos" aria-pressed="${S.ft === 'todos'}">Todos os imóveis<span>${props.length}</span></button><button type="button" data-cd-ft="pend" aria-pressed="${S.ft === 'pend'}">Com pendência<span>${porImovel.filter((x) => x.docs.some(precisa)).length}</span></button></div>
          <div class="cd-tab" role="table" aria-label="Documentos por imóvel"><div class="cd-tr is-h" role="row"><span role="columnheader">Imóvel</span><span role="columnheader">CCIR</span><span role="columnheader">ITR</span><span role="columnheader">CAR</span></div>
          ${lin.map((x) => `<div class="cd-tr" role="row"><button type="button" class="cd-tr-n" role="cell" data-cd-imo="${x.p.id}"><span class="cd-li-ic is-${x.docs.some((d) => d.st === 'falta') ? 'err' : x.docs.some(precisa) ? 'warn' : 'ok'}">${ic('casa', 16)}</span><span class="cd-li-t"><b>${esc(x.p.name)}</b><small>${esc([ha(x.p.total_area_ha || x.p.area_ha), x.p.location].filter(Boolean).join(' · '))}</small></span></button>
            <span role="cell" data-r="CCIR">${cel(by(x, 'ccir'))}</span><span role="cell" data-r="ITR">${cel(by(x, 'cnd_itr'))}</span><span role="cell" data-r="CAR">${cel(by(x, 'car'))}</span></div>`).join('') || '<p class="cd-vz">Nenhum imóvel com pendência. Tudo em dia.</p>'}</div>
          <p class="cd-pe">Toque no nome do imóvel para ver os documentos dele, ou na situação para abrir o documento.</p></section>`;
    } else {
      if (S.aba === 'imo' && !props.length) S.aba = 'cli';
      const lista = S.aba === 'imo' ? (pImo ? pImo.docs : []) : dc;
      const ver = ordena(lista.filter((d) => S.f === 'todos' || (S.f === 'pend' ? precisa(d) : !precisa(d))));
      if (!lista.some((d) => d.chave === S.sel)) S.sel = (ordena(lista)[0] || {}).chave || '';
      const atual = lista.find((d) => d.chave === S.sel);
      const quem = S.aba === 'imo' ? (pImo ? pImo.p.name : '') : c.name;
      const n = { todos: lista.length, pend: lista.filter(precisa).length, ok: lista.filter((d) => !precisa(d)).length };
      const bj = dg && dg.tem();
      corpo = `<div class="cd-dupla cd-in${bj ? ' is-bj' : ''}"><section class="cd-card cd-lista" aria-label="Lista de documentos">
          <div class="cd-seg" role="group" aria-label="Filtrar documentos">${[['todos', 'Todos'], ['pend', 'Precisam de atenção'], ['ok', 'Em dia']].map(([k, t]) => `<button type="button" data-cd-f="${k}" aria-pressed="${S.f === k}">${t}<span>${n[k]}</span></button>`).join('')}</div>
          ${S.aba === 'imo' ? `<h3 class="cd-cap">Documentos de ${esc(quem)}</h3>` : `<div class="cd-cap-h"><h3 class="cd-cap">Documentos de ${esc(quem)}</h3><button type="button" class="cd-add" data-act="file-new" data-id="${c.id}">${ic('mais', 15, 2.2)}Adicionar</button></div>`}
          <div class="cd-rows">${ver.map(linha).join('') || `<p class="cd-vz">${S.f === 'pend' ? 'Nada precisa de atenção aqui.' : 'Nenhum documento em dia ainda.'}</p>`}</div>
          ${S.aba === 'imo' && pImo && window.SisgeoDocumentos ? `<div class="cd-cap-h"><h3 class="cd-cap">Matrícula e outros documentos</h3>${window.SisgeoDocumentos.botao(pImo.p)}</div><div class="cd-dx">${window.SisgeoDocumentos.bloco(pImo.p)}</div>` : ''}
        </section>
        <div class="cd-veu" data-cd-veu${S.folha ? '' : ' hidden'}></div>
        ${bj ? dg.bandeja() : `<aside class="cd-card cd-det${S.folha ? ' is-aberta' : ''}" data-cd-det aria-label="Documento escolhido" aria-live="polite">${detalhe(atual)}</aside>`}</div>`;
    }
    box.innerHTML = topo + abas + corpo;
    if (reduz()) box.querySelectorAll('.cd-in').forEach((el) => el.classList.remove('cd-in'));
    liga(box, ctx);
  };

  // ------------------------------------------------------------ cliques da própria página (abrir janelas fica com area_records.js)
  const liga = (box, ctx) => {
    if (box.dataset.ligado) return;
    box.dataset.ligado = '1';
    const de_novo = () => { S.ligado = true; render(box, S.ctx || ctx); };
    const fecha = () => {
      if (!S.folha) return;
      const det = box.querySelector('[data-cd-det]');
      const fim = () => { S.folha = false; de_novo(); const v = box.querySelector(`[data-cd-sel="${S.sel}"]`); if (v) v.focus(); };
      if (det && !reduz()) { det.classList.add('is-sai'); setTimeout(fim, 180); } else fim();
    };
    box.addEventListener('click', (e) => {
      const t = e.target.closest('[data-cd-aba],[data-cd-f],[data-cd-ft],[data-cd-sel],[data-cd-imo],[data-cd-fecha],[data-cd-veu],[data-cd-teste],[data-dg-abre]');
      if (!t) return;
      if (t.dataset.dgAbre != null) { window.SisgeoDigitalizar.abrir(t.dataset.dgAbre); return; }
      if ('cdTeste' in t.dataset) {
        window.SisgeoTesteEmissao.abrir({ cliente: S.dono, csrf: ctx.csrf, avisa: ctx.avisa });
        return;
      }
      if (t.dataset.cdAba) { S.aba = t.dataset.cdAba; S.f = 'todos'; S.folha = false; de_novo(); box.querySelector(`[data-cd-aba="${S.aba}"]`).focus(); return; }
      if (t.dataset.cdF) { S.f = t.dataset.cdF; de_novo(); return; }
      if (t.dataset.cdFt) { S.ft = t.dataset.cdFt; de_novo(); return; }
      if (t.dataset.cdImo) { S.aba = 'imo'; S.pid = Number(t.dataset.cdImo); S.f = 'todos'; S.sel = ''; de_novo(); return; }
      if ('cdFecha' in t.dataset || 'cdVeu' in t.dataset) { fecha(); return; }
      if (t.dataset.cdSel) {
        S.sel = t.dataset.cdSel; S.folha = estreito(); de_novo();
        const alvo = S.folha ? box.querySelector('[data-cd-det] .cd-det-a > *') : null;
        if (alvo) alvo.focus();
      }
    });
    box.addEventListener('change', (e) => { if (e.target.matches('[data-cd-pid]')) { S.pid = Number(e.target.value); S.sel = ''; S.f = 'todos'; de_novo(); } });
    box.addEventListener('keydown', (e) => {
      const aba = e.target.closest('[data-cd-aba]');
      if (aba && (e.key === 'ArrowRight' || e.key === 'ArrowLeft')) {
        const l = [...box.querySelectorAll('[data-cd-aba]')];
        const nx = l[(l.indexOf(aba) + (e.key === 'ArrowRight' ? 1 : l.length - 1)) % l.length];
        nx.click();
      }
    });
    document.addEventListener('keydown', (e) => { if (e.key === 'Escape' && S.folha && !document.querySelector('[role="dialog"]:not([hidden]) .ct-x')) fecha(); });
  };

  return { render };
})();
