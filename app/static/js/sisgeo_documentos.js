/* SiSGeo · documentos do imóvel com versões e linha do tempo.
   Inteiro teor de cada matrícula, recibo e demonstrativo do CAR, ART e georreferenciamento entram na ficha do imóvel
   (area_records.js), abaixo do CCIR e da certidão do ITR. Trocar guarda a anterior como versão; tirar da ficha guarda no
   histórico; só administrador apaga o arquivo de vez. As janelas usam a gaveta central de sisgeo_imovel.js. */
window.SisgeoDocumentos = (() => {
  const I = () => window.SisgeoImovel;
  const esc = (v) => I().esc(v);
  const P = {
    doc: 'M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8zM14 3v5h5', up: 'M12 16V4M7 9l5-5 5 5M4 20h16', dots: 'M5 12h.01M12 12h.01M19 12h.01',
    eye: 'M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12zM12 15a3 3 0 1 0 0-6 3 3 0 0 0 0 6z', down: 'M12 4v11M7 10l5 5 5-5M5 20h14',
    swap: 'M4.5 8.5h13M14 5l3.5 3.5L14 12M19.5 15.5h-13M10 12l-3.5 3.5L10 19', box: 'M3 4h18v5H3zM5 9v9a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V9M10 13h4',
    check: 'M5 12.5 10 17l9-10', alert: 'M12 8v5M12 16.5h.01M10.3 3.9 2.4 18a2 2 0 0 0 1.7 3h15.8a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z',
    plus: 'M12 5v14M5 12h14', chev: 'm9 6 6 6-6 6', arrow: 'M5 12h14M13 6l6 6-6 6',
    nao: 'M12 21a9 9 0 1 0 0-18 9 9 0 0 0 0 18zM8 12h8', lixo: 'M4 7h16M10 11v6M14 11v6M6 7l1 13h10l1-13M9 7V4h6v3',
  };
  // ícones próprios dos eventos da linha do tempo (24×24, traço 1,8)
  const EV = {
    enviado: '<path d="M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8z"/><path d="M14 3v5h5"/><path d="M12 17.5v-6"/><path d="m9.5 14 2.5-2.5 2.5 2.5"/>',
    trocado: '<path d="M4.5 8.5h13"/><path d="m14 5 3.5 3.5L14 12"/><path d="M19.5 15.5h-13"/><path d="m10 12-3.5 3.5L10 19"/>',
    lido: '<path d="M4 8V6.5A2.5 2.5 0 0 1 6.5 4H8"/><path d="M16 4h1.5A2.5 2.5 0 0 1 20 6.5V8"/><path d="M20 16v1.5a2.5 2.5 0 0 1-2.5 2.5H16"/><path d="M8 20H6.5A2.5 2.5 0 0 1 4 17.5V16"/><path d="M8 10h8"/><path d="M8 14h5"/>',
    laudo: '<circle cx="12" cy="9.5" r="5.5"/><path d="m9.6 9.6 1.7 1.7 3.1-3.3"/><path d="m8.6 14-1.3 6.5 4.7-2.4 4.7 2.4-1.3-6.5"/>',
    retirado: '<rect x="3" y="4" width="18" height="5" rx="1.6"/><path d="M5 9v9a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V9"/><path d="M10 13h4"/>',
    voltou: '<path d="M9 14 4 9l5-5"/><path d="M4 9h10.5a5.5 5.5 0 0 1 0 11H11"/>',
    apagado: '<path d="M4 7h16"/><path d="M6.5 7l.9 11.6A2 2 0 0 0 9.4 20.5h5.2a2 2 0 0 0 2-1.9L17.5 7"/><path d="M9.5 7V4.5h5V7"/><path d="m10 11.5 4 4"/><path d="m14 11.5-4 4"/>',
    prazo: '<circle cx="12" cy="13" r="7.5"/><path d="M12 9.5V13l2.4 1.6"/><path d="M9.5 2.8h5"/><path d="m18.5 6 1.3-1.3"/>',
    historico: '<path d="M3.5 12a8.5 8.5 0 1 0 2.5-6"/><path d="M3.5 4v4h4"/><path d="M12 7.5V12l3 2"/>',
  };
  const TOM = { enviado: 'g', trocado: 'b', lido: 'p', laudo: 'd', retirado: 's', voltou: 'g', apagado: 'r', prazo: 'a', dispensado: 's', pedido: 'g', nao_e: 'r' };
  const GRUPO = { enviado: 'versoes', trocado: 'versoes', retirado: 'versoes', voltou: 'versoes', apagado: 'versoes', lido: 'versoes', laudo: 'laudos', prazo: 'avisos',
    dispensado: 'avisos', pedido: 'avisos', nao_e: 'avisos' };
  const MES = ['Janeiro', 'Fevereiro', 'Março', 'Abril', 'Maio', 'Junho', 'Julho', 'Agosto', 'Setembro', 'Outubro', 'Novembro', 'Dezembro'];
  const ic = (k, s = 18, sw = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${sw}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  const evi = (k, s = 18) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${EV[k] || EV.historico}</svg>`;
  const base = (k) => (String(k).startsWith('matricula:') ? 'matricula' : String(k).startsWith('outro:') ? 'outro' : k);
  const url = (pid, path, q) => `/sisgeo/imoveis/${pid}/documentos${path}${q ? `?${new URLSearchParams(q)}` : ''}`;
  const cache = {};
  let ctx = { csrf: '', avisa: () => {} };

  const pega = async (u) => {
    let res;
    try { res = await fetch(u, { credentials: 'same-origin' }); } catch { throw new Error('Sem conexão com o servidor. Confira a internet e tente de novo.'); }
    const out = await res.json().catch(() => ({}));
    if (!res.ok || !out.ok) throw new Error(out.message || 'Não consegui abrir agora. Tente de novo em alguns minutos.');
    return out.data;
  };

  // ------------------------------------------------------------ linhas na ficha do imóvel
  const PILL = { falta: ['is-err', 'Falta'], velho: ['is-warn', 'Passou do prazo'], opcional: ['', 'Opcional'] };
  const menu = (pid, it) => {
    const q = { tipo: it.kind };
    const b = (a, icon, t, cls = '') => `<button type="button" role="menuitem" class="${cls}" data-act="dx" data-dx-a="${a}" data-id="${pid}" data-kind="${esc(it.kind)}">${ic(icon, 17)}${t}</button>`;
    return `<div class="ri-menu" data-menu><button type="button" class="ri-ib is-plain" data-menu-b aria-haspopup="menu" aria-expanded="false" aria-label="Mais ações de ${esc(it.label)}" title="Mais ações">${ic('dots', 20, 3)}</button>
      <div class="ri-menu-p" role="menu" data-menu-p hidden>
        <a role="menuitem" href="${url(pid, '/pdf', q)}" target="_blank" rel="noopener">${ic('eye', 17)}Ver o PDF</a>
        <button type="button" role="menuitem" data-act="dx" data-dx-a="historico" data-id="${pid}" data-kind="${esc(it.kind)}"><span class="dx-mi">${evi('historico', 17)}</span>Histórico${it.versions > 1 ? ` · ${it.versions} versões` : ''}</button>
        <a role="menuitem" href="${url(pid, '/pdf', { ...q, baixar: 1 })}">${ic('down', 17)}Baixar</a>
        ${b('trocar', 'swap', 'Trocar por um mais novo')}
        <hr>${b('tirar', 'box', 'Tirar da ficha', 'is-danger')}</div></div>`;
  };
  const linha = (pid, it) => {
    const tem = it.status === 'ok' || it.status === 'velho';
    const st = it.status === 'velho' ? 'is-w' : tem ? '' : it.status === 'dispensado' ? 'is-d' : 'is-f';
    const pill = PILL[it.status] ? `<span class="ri-pill ${PILL[it.status][0]}">${PILL[it.status][1]}</span>` : '';
    const bt = (a, t, cls = 'ri-btn dx-env') => `<button type="button" class="${cls}" data-act="dx" data-dx-a="${a}" data-id="${pid}" data-kind="${esc(it.kind)}">${a === 'enviar' ? ic('up', 15) : ''}${t}</button>`;
    const mi = (a, icon, t, cls = '') => `<button type="button" role="menuitem" class="${cls}" data-act="dx" data-dx-a="${a}" data-id="${pid}" data-kind="${esc(it.kind)}">${ic(icon, 17)}${t}</button>`;
    const fora = base(it.kind) === 'matricula';
    const menuFalta = `<div class="ri-menu" data-menu><button type="button" class="ri-ib is-plain" data-menu-b aria-haspopup="menu" aria-expanded="false" aria-label="Mais ações de ${esc(it.label)}" title="Mais ações">${ic('dots', 20, 3)}</button>
      <div class="ri-menu-p" role="menu" data-menu-p hidden>${mi('enviar', 'up', fora ? 'Enviar a certidão' : 'Enviar o PDF')}
        ${it.dispensavel ? mi('dispensar', 'nao', 'Não se aplica a este imóvel') : ''}
        ${fora ? `<hr>${mi('nao_e', 'lixo', 'Esta matrícula não é deste imóvel', 'is-danger')}` : ''}</div></div>`;
    const acao = tem ? menu(pid, it) : it.status === 'dispensado' ? bt('pedir', 'Voltar a pedir', 'ri-link dx-ped') : menuFalta;
    const nome = `${esc(it.label)}${tem && it.version > 1 ? ` <span class="dx-v">v${it.version}</span>` : ''}`;
    return `<div class="ri-li dx-li${tem ? '' : ' is-falta'}${it.status === 'dispensado' ? ' is-disp' : ''}" data-dg-dx="dx:${pid}:${esc(it.kind)}"><span class="dx-s ${st}" aria-hidden="true">${ic(it.status === 'velho' ? 'alert' : tem ? 'check' : it.status === 'dispensado' ? 'nao' : 'doc', 15, 2)}</span>
      <span class="ri-li-t"><b>${nome}</b><small class="${it.status === 'velho' ? 'is-w' : ''}">${esc(it.sub)}</small></span>${tem ? pill : ''}${acao}</div>`;
  };
  const conteudo = (pid) => {
    const d = cache[pid];
    if (!d) return '<div class="dx-load" aria-hidden="true"><i></i><i></i><i></i></div>';
    if (d.erro) return `<p class="dx-err">${esc(d.erro)} <button type="button" class="ri-link" data-act="dx" data-dx-a="recarregar" data-id="${pid}">Tentar de novo</button></p>`;
    const extra = d.items.filter((i) => !i.legacy && i.grupo !== 'outros');
    const outros = d.items.filter((i) => i.grupo === 'outros');
    const hist = d.items.filter((i) => i.legacy && i.versions > 0)
      .map((i) => `<button type="button" class="ri-link" data-act="dx" data-dx-a="historico" data-id="${pid}" data-kind="${i.kind}">${i.kind === 'ccir' ? 'CCIR' : 'ITR'}</button>`);
    const pct = d.total ? Math.round((100 * d.done) / d.total) : 0;
    return `${extra.map((i) => linha(pid, i)).join('')}
      ${outros.length ? `<p class="dx-gr">Outros documentos</p>${outros.map((i) => linha(pid, i)).join('')}` : ''}
      <label class="dx-drop" data-dx-drop="${pid}"><input type="file" accept="application/pdf,.pdf" data-dx-file="${pid}" hidden>
        <span class="dx-drop-i">${ic('up', 18)}</span><span><b>Arraste um PDF aqui ou <u>escolha o arquivo</u></b><small>O SiSGeo reconhece o documento e mostra o que leu para você conferir.</small></span></label>
      <div class="dx-ft"><span class="dx-meter" role="img" aria-label="${d.done} de ${d.total} documentos guardados"><i style="width:${pct}%"></i></span><small>${d.done} de ${d.total} guardados</small>
        ${hist.length ? `<span class="dx-hl">Histórico: ${hist.join(' · ')}</span>` : ''}</div>`;
  };
  const pinta = (pid) => {
    document.querySelectorAll(`[data-dx="${pid}"]`).forEach((el) => {
      el.innerHTML = conteudo(pid);
      liga(el, pid);
    });
  };
  const carrega = async (pid) => {
    try { cache[pid] = await pega(url(pid, '')); } catch (err) { cache[pid] = { erro: err.message }; }
    pinta(pid);
  };
  // a ficha é redesenhada a todo momento: o bloco usa o que já veio e só busca na primeira vez
  const bloco = (p) => {
    if (!cache[p.id]) setTimeout(() => carrega(p.id), 0);
    else setTimeout(() => document.querySelectorAll(`[data-dx="${p.id}"]`).forEach((el) => liga(el, p.id)), 0);
    return `<div class="dx-box" data-dx="${p.id}">${conteudo(p.id)}</div>`;
  };
  // a ficha do imóvel é redesenhada a todo momento e pode voltar com HTML antigo: a escuta fica no documento, não no elemento
  const liga = () => {};
  const dropDe = (e) => e.target.closest && e.target.closest('[data-dx-drop]');
  document.addEventListener('change', (e) => {
    const inp = e.target.closest && e.target.closest('[data-dx-file]');
    if (!inp) return;
    if (inp.files[0]) conferir(Number(inp.dataset.dxFile), inp.files[0]);
    inp.value = '';
  });
  ['dragenter', 'dragover'].forEach((t) => document.addEventListener(t, (e) => { const d = dropDe(e); if (d) { e.preventDefault(); d.classList.add('is-over'); } }));
  document.addEventListener('dragleave', (e) => { const d = dropDe(e); if (d) d.classList.remove('is-over'); });
  document.addEventListener('drop', (e) => {
    const d = dropDe(e);
    if (!d) return;
    e.preventDefault(); d.classList.remove('is-over');
    const f = e.dataTransfer.files[0];
    if (f) conferir(Number(d.dataset.dxDrop), f);
  });
  // caixa que voltou ainda "carregando" com os dados já em mãos: pinta de novo
  new MutationObserver(() => {
    document.querySelectorAll('[data-dx] > .dx-load').forEach((l) => { const pid = l.parentElement.dataset.dx; if (cache[pid]) pinta(pid); });
  }).observe(document.body, { childList: true, subtree: true });
  const escolhe = (pid, kind) => {
    const inp = document.createElement('input');
    inp.type = 'file'; inp.accept = 'application/pdf,.pdf';
    inp.addEventListener('change', () => { if (inp.files[0]) conferir(pid, inp.files[0], kind); });
    inp.click();
  };

  // ------------------------------------------------------------ conferir antes de guardar
  const conferir = async (pid, file, kind = '') => {
    if (!/\.pdf$/i.test(file.name) && file.type !== 'application/pdf') { ctx.avisa('Envie o documento em PDF.', true); return; }
    let lido;
    try { lido = (await I().envia(url(pid, '/ler'), ctx.csrf, { arquivo: file, tipo: kind })).data; } catch (err) { ctx.avisa(err.message, true); return; }
    const tipos = lido.options.map((o) => [o.kind, o.label]);
    const corpoCampos = (d) => (d.fields.length ? d.fields.map((f) => `<label class="ge-c"><input name="dx-${f.key}" value="${esc(f.value)}" placeholder=" "${/issued_on|valid_until/.test(f.key) ? ' inputmode="numeric" maxlength="10" data-dx-data' : ''}><span>${esc(f.label)}</span></label>`).join('')
      : '<p class="dx-nada">Escolha qual documento é para ver os campos.</p>');
    const muda = (d) => (d.changes.length ? `<div class="dx-mu"><b>O que muda na ficha</b>${d.changes.map((c) => `<div class="dx-mu-r"><span>${esc(c.label)}</span><s title="${esc(c.before)}">${esc(c.before || '—')}</s>${ic('arrow', 14, 2)}<em title="${esc(c.after)}">${esc(c.after)}</em></div>`).join('')}</div>` : '');
    const corpo = (d) => `<div class="dx-cf">
        <div class="dx-cf-h"><span class="dx-th" aria-hidden="true"><i class="h"></i><i></i><i style="width:80%"></i><i></i><i style="width:60%"></i></span>
          <div><b>${esc(file.name)}</b><small>${file.size < 1048576 ? `${Math.max(1, Math.round(file.size / 1024))} KB` : `${(file.size / 1048576).toLocaleString('pt-BR', { maximumFractionDigits: 1 })} MB`}${d.read ? ` · <span class="dx-ok">${ic('check', 13, 2.4)}O SiSGeo leu este documento</span>` : ' · não deu para ler: confira e preencha'}</small></div></div>
        <label class="ge-c is-sel"><select name="dx-tipo"><option value="">Escolha…</option>${tipos.map(([v, t]) => `<option value="${esc(v)}"${v === d.kind ? ' selected' : ''}>${esc(t)}</option>`).join('')}${d.kind && !tipos.some(([v]) => v === d.kind) ? `<option value="${esc(d.kind)}" selected>${esc(d.label)}</option>` : ''}</select><span>Qual documento é</span>${ic('chev', 16, 2)}</label>
        <div class="dx-cf-f" data-dx-campos>${corpoCampos(d)}</div>
        ${d.valid_hint ? `<p class="dx-dica">${ic('alert', 15)}Os bancos costumam aceitar esta certidão até ${esc(d.valid_hint)}.</p>` : ''}
        <div data-dx-muda>${muda(d)}</div>
        ${d.replaces ? `<p class="dx-dica is-info">${evi('historico', 15)}A versão ${d.replaces} continua guardada no histórico.</p>` : ''}</div>`;
    const mascara = (root) => root.querySelectorAll('[data-dx-data]').forEach((el) => el.addEventListener('input', () => {
      const x = el.value.replace(/\D+/g, '').slice(0, 8);
      el.value = x.length > 4 ? `${x.slice(0, 2)}/${x.slice(2, 4)}/${x.slice(4)}` : x.length > 2 ? `${x.slice(0, 2)}/${x.slice(2)}` : x;
    }));
    I().abreGaveta({
      titulo: 'Conferir o documento', sub: 'Confira o que o SiSGeo leu antes de guardar na ficha.', corpo: corpo(lido), salvar: 'Guardar na ficha', centro: true, classe: 'dx-gv',
      pronto: (g) => {
        mascara(g.corpo);
        g.corpo.querySelector('[name="dx-tipo"]').addEventListener('change', async (e) => {
          if (!e.target.value) return;
          try {
            const d = (await I().envia(url(pid, '/ler'), ctx.csrf, { arquivo: file, tipo: e.target.value })).data;
            g.corpo.querySelector('[data-dx-campos]').innerHTML = corpoCampos(d);
            g.corpo.querySelector('[data-dx-muda]').innerHTML = muda(d);
            mascara(g.corpo);
          } catch (err) { g.erro(err.message); }
        });
      },
      aoEnviar: async (g) => {
        const tipo = g.corpo.querySelector('[name="dx-tipo"]').value;
        if (!tipo) throw new Error('Escolha qual documento é este.');
        const campos = {};
        g.corpo.querySelectorAll('[name^="dx-"]:not([name="dx-tipo"])').forEach((el) => { campos[el.name.slice(3)] = el.value.trim(); });
        const out = await I().envia(url(pid, '/guardar'), ctx.csrf, { arquivo: file, tipo, campos: JSON.stringify(campos), lido: lido.read ? '1' : '' });
        ctx.avisa(out.data.version > 1 ? `${out.data.label} trocado. A versão anterior ficou no histórico.` : `${out.data.label} guardado na ficha.`);
        carrega(pid);
        if (ctx.aoMudar) ctx.aoMudar();
      },
    });
  };

  // ------------------------------------------------------------ linha do tempo
  const th = (v) => `<span class="dx-th" aria-hidden="true"><i class="h"></i><i></i><i style="width:80%"></i><i></i><i style="width:60%"></i>${v ? `<span class="dx-vn">v${v}</span>` : ''}</span>`;
  const ST = { atual: ['g', 'Atual'], trocada: ['s', 'Trocada'], retirada: ['s', 'Tirada da ficha'], apagada: ['r', 'Arquivo apagado'] };
  const cartao = (pid, kind, c, podeApagar) => {
    const q = { tipo: kind, versao: c.version };
    const tem = c.status !== 'apagada';
    const acts = tem ? `<a class="dx-va is-i" href="${url(pid, '/pdf', q)}" target="_blank" rel="noopener" aria-label="Ver a versão ${c.version}" title="Ver">${ic('eye', 16)}</a>
        <a class="dx-va is-i" href="${url(pid, '/pdf', { ...q, baixar: 1 })}" aria-label="Baixar a versão ${c.version}" title="Baixar">${ic('down', 16)}</a>
        ${c.can_restore ? `<button type="button" class="dx-va is-go" data-tl="voltar" data-v="${c.version}">${evi('voltou', 15)}Voltar a usar</button>` : ''}
        ${podeApagar ? `<button type="button" class="dx-va is-i is-del" data-tl="apagar" data-v="${c.version}" aria-label="Apagar de vez a versão ${c.version}" title="Apagar de vez">${evi('apagado', 16)}</button>` : ''}` : '';
    const dl = c.fields.map((f) => `<div><dt>${esc(f.label)}</dt><dd>${esc(f.value)}</dd></div>`).join('');
    return `<div class="dx-vc${c.status === 'atual' ? ' is-cur' : ''}${c.status === 'apagada' ? ' is-gone' : c.status !== 'atual' ? ' is-off' : ''}">${th(c.version)}
      <div class="dx-vt"><b>Versão ${c.version} <span class="dx-pl is-${ST[c.status][0]}">${ST[c.status][1]}</span></b>${dl ? `<dl>${dl}</dl>` : `<small>${esc(c.file_name)}${c.pages ? ` · ${c.pages} ${c.pages === 1 ? 'página' : 'páginas'}` : ''}</small>`}
        ${c.laudos.length ? `<div class="dx-lks">${c.laudos.map((l) => `<span class="dx-lk">${evi('laudo', 13)}Laudo ${esc(l)}</span>`).join('')}</div>` : ''}</div>
      <div class="dx-vas">${acts}</div></div>`;
  };
  const linhaTempo = (pid, d, filtro) => {
    const evs = d.events.filter((e) => filtro === 'tudo' || GRUPO[e.kind] === filtro);
    if (!evs.length) return '<p class="dx-nada">Nada aqui ainda.</p>';
    let mes = '';
    let out = '';
    evs.forEach((e, i) => {
      if (e.month !== mes) {
        if (mes) out += '</ol>';
        mes = e.month;
        const [y, m] = mes.split('-');
        out += `<h3 class="dx-tm">${MES[Number(m) - 1] || ''} de ${y}</h3><ol class="dx-tl">`;
      }
      const agora = i === 0 && filtro === 'tudo';
      out += `<li style="--i:${Math.min(i, 8)}"><span class="dx-ev is-${TOM[e.kind] || 's'}${agora ? ' is-now' : ''}">${evi(e.kind)}</span>
        <div class="dx-et"><div class="dx-et-h"><b>${esc(e.title)}</b><time>${esc(e.at)}</time></div>${e.text ? `<p>${esc(e.text)}</p>` : ''}
        ${e.card ? cartao(pid, d.kind, e.card, d.can_purge) : ''}</div></li>`;
    });
    return `${out}</ol>`;
  };
  const historico = async (pid, kind) => {
    let d;
    try { d = await pega(url(pid, '/historico', { tipo: kind })); } catch (err) { ctx.avisa(err.message, true); return; }
    let filtro = 'tudo';
    const F = [['tudo', 'Tudo'], ['versoes', 'Versões'], ['laudos', 'Laudos'], ['avisos', 'Avisos']];
    const corpo = () => `<div class="dx-hs"><span class="dx-chip"><b>${d.versions}</b> ${d.versions === 1 ? 'versão' : 'versões'}</span><span class="dx-chip"><b>${d.laudos}</b> ${d.laudos === 1 ? 'laudo' : 'laudos'}</span>
        <div class="dx-flt" role="group" aria-label="Mostrar">${F.map(([k, t]) => `<button type="button" data-flt="${k}" aria-pressed="${k === filtro}">${t}</button>`).join('')}</div></div>
      <div class="dx-tlw" data-tl-lista>${linhaTempo(pid, d, filtro)}</div>
      <p class="dx-tl-ft">${evi('laudo', 15)}Os laudos guardam a versão que usaram, mesmo que ela seja trocada depois.</p>`;
    I().abreGaveta({
      titulo: `Histórico · ${d.label}`, sub: d.property, corpo: corpo(), centro: true, larga: true, semRodape: true, classe: 'dx-gv dx-hist',
      pronto: (g) => {
        g.corpo.addEventListener('click', async (e) => {
          const f = e.target.closest('[data-flt]');
          if (f) {
            filtro = f.dataset.flt;
            g.corpo.querySelectorAll('[data-flt]').forEach((b) => b.setAttribute('aria-pressed', String(b === f)));
            g.corpo.querySelector('[data-tl-lista]').innerHTML = linhaTempo(pid, d, filtro);
            return;
          }
          const b = e.target.closest('[data-tl]');
          if (!b) return;
          const v = b.dataset.v;
          const depois = async (msg) => { ctx.avisa(msg); carrega(pid); if (ctx.aoMudar) ctx.aoMudar(); g.fecha(true); historico(pid, kind); };
          if (b.dataset.tl === 'voltar') {
            b.disabled = true;
            try { await I().envia(url(pid, '/acao'), ctx.csrf, { tipo: kind, acao: 'voltar', versao: v }); await depois(`A versão ${v} voltou a ser a atual.`); } catch (err) { b.disabled = false; ctx.avisa(err.message, true); }
          } else apagar(pid, kind, d, Number(v), depois);
        });
      },
    });
  };

  // ------------------------------------------------------------ apagar de vez (só administrador) e tirar da ficha
  const apagar = (pid, kind, d, v, depois) => {
    const c = d.events.map((e) => e.card).find((x) => x && x.version === v) || { fields: [], laudos: [] };
    const info = [c.fields.map((f) => `${f.label} ${f.value}`).slice(0, 2).join(' · '), c.laudos.length ? `usada no laudo ${c.laudos.join(', ')}` : ''].filter(Boolean).join(' · ');
    const corpo = `<div class="dx-ad"><span class="dx-ev is-r is-big">${evi('apagado', 28)}</span>
      <p>O arquivo some do SiSGeo e não dá para recuperar. Na linha do tempo fica só o registro de que ele existiu.</p>
      <div class="dx-ad-k">${th(v)}<span><b>${esc(d.label)} · versão ${v}</b><small>${esc(info || c.file_name || '')}</small></span></div>
      <label class="ge-c is-sel"><select name="dx-motivo"><option value="outra_pessoa">Documento de outra pessoa</option><option value="errado">Arquivo errado ou ilegível</option><option value="outro">Outro motivo</option></select><span>Motivo (fica no histórico)</span>${ic('chev', 16, 2)}</label>
      <label class="dx-ad-sw"><span>Entendi que não dá para desfazer</span><input type="checkbox" class="ge-sw" role="switch" aria-label="Entendi que não dá para desfazer" data-dx-ok></label>
      ${c.laudos.length ? `<p class="dx-ad-n">O laudo ${esc(c.laudos.join(', '))} já emitido continua com a cópia dele.</p>` : ''}</div>`;
    I().abreGaveta({
      titulo: `Apagar de vez a versão ${v}?`, sub: '', corpo, salvar: 'Apagar de vez', centro: true, classe: 'dx-gv dx-del',
      pronto: (g) => {
        const go = g.host.querySelector('[type=submit]');
        go.setAttribute('aria-disabled', 'true');  // disabled de verdade travaria o Cancelar da gaveta
        const sw = g.corpo.querySelector('[data-dx-ok]');
        sw.addEventListener('change', () => go.setAttribute('aria-disabled', String(!sw.checked)));
      },
      aoEnviar: async (g) => {
        if (!g.corpo.querySelector('[data-dx-ok]').checked) throw new Error('Ligue a chave "Entendi que não dá para desfazer" para apagar.');
        await I().envia(url(pid, '/acao'), ctx.csrf, { tipo: kind, acao: 'apagar', versao: v, motivo: g.corpo.querySelector('[name="dx-motivo"]').value });
        setTimeout(() => depois(`O arquivo da versão ${v} foi apagado. O registro ficou no histórico.`), 0);
      },
    });
  };
  const tirar = (pid, kind) => {
    const it = (cache[pid]?.items || []).find((i) => i.kind === kind) || { label: 'Documento' };
    I().abreGaveta({
      titulo: `Tirar ${it.label} da ficha?`, sub: '', centro: true, classe: 'dx-gv dx-tirar', salvar: 'Tirar da ficha',
      corpo: `<div class="dx-ad"><span class="dx-ev is-s is-big">${evi('retirado', 28)}</span><p>Ele sai da lista do imóvel e não vai mais para os laudos, mas continua guardado no histórico. Dá para voltar a usar quando quiser.</p>
        <label class="ge-c"><input name="dx-motivo" maxlength="200" placeholder=" "><span>Motivo (opcional)</span></label></div>`,
      aoEnviar: async (g) => {
        await I().envia(url(pid, '/acao'), ctx.csrf, { tipo: kind, acao: 'tirar', motivo: g.corpo.querySelector('[name="dx-motivo"]').value.trim() });
        ctx.avisa(`${it.label} saiu da ficha. Ficou guardado no histórico.`);
        carrega(pid);
        if (ctx.aoMudar) ctx.aoMudar();
      },
    });
  };

  // ------------------------------------------------------------ não se aplica, matrícula de fora e adicionar
  const depoisDe = (pid, msg) => { ctx.avisa(msg); carrega(pid); if (ctx.aoMudar) ctx.aoMudar(); };
  const dispensar = (pid, kind) => {
    const it = (cache[pid]?.items || []).find((i) => i.kind === kind) || { label: 'Documento' };
    I().abreGaveta({
      titulo: `${it.label} não se aplica?`, sub: '', centro: true, classe: 'dx-gv dx-tirar', salvar: 'Não se aplica',
      corpo: `<div class="dx-ad"><span class="dx-ev is-s is-big">${ic('nao', 28)}</span><p>Ele deixa de ser pedido para este imóvel e não conta como pendência. Dá para voltar a pedir quando quiser.</p>
        <label class="ge-c"><input name="dx-motivo" maxlength="200" placeholder=" "><span>Motivo (opcional, fica no histórico)</span></label></div>`,
      aoEnviar: async (g) => {
        await I().envia(url(pid, '/acao'), ctx.csrf, { tipo: kind, acao: 'dispensar', motivo: g.corpo.querySelector('[name="dx-motivo"]').value.trim() });
        depoisDe(pid, `${it.label} marcado como “não se aplica”.`);
      },
    });
  };
  const pedir = async (pid, kind) => {
    try { await I().envia(url(pid, '/acao'), ctx.csrf, { tipo: kind, acao: 'pedir' }); depoisDe(pid, 'O documento voltou a ser pedido.'); } catch (err) { ctx.avisa(err.message, true); }
  };
  const naoE = (pid, kind) => {
    const it = (cache[pid]?.items || []).find((i) => i.kind === kind) || { label: '' };
    const num = it.label.replace(/^.*matrícula\s*/, '');
    const mats = (cache[pid]?.items || []).filter((i) => base(i.kind) === 'matricula').map((i) => i.label.replace(/^.*matrícula\s*/, ''));
    const resta = mats.filter((m) => m !== num);
    const lista = (xs) => (xs.length ? xs.join(' e ') : 'nenhuma');
    I().abreGaveta({
      titulo: `Tirar a matrícula ${num} do imóvel?`, sub: '', centro: true, classe: 'dx-gv dx-nao', salvar: 'Tirar a matrícula',
      corpo: `<div class="dx-ad"><p>Ela sai do cadastro do imóvel e deixa de ser pedida aqui.</p>
        <div class="dx-imp"><div><span>Matrículas no cadastro</span><b>${esc(lista(mats))} ${ic('arrow', 13, 2)} ${esc(lista(resta))}</b></div>
          <div><span>Próximos laudos</span><b>${resta.length ? `só ${esc(lista(resta))}` : 'sem matrícula'}</b></div>
          <div><span>Laudos já emitidos</span><b>não mudam · emita de novo</b></div></div></div>`,
      aoEnviar: async () => {
        await I().envia(url(pid, '/acao'), ctx.csrf, { tipo: kind, acao: 'nao_e' });
        depoisDe(pid, `A matrícula ${num} saiu do imóvel.`);
      },
    });
  };
  const TIPOS = [['matricula', 'Outra matrícula', 'inteiro teor'], ['escritura', 'Escritura', 'compra e venda'], ['contrato', 'Contrato', 'arrendamento, comodato'],
    ['licenca', 'Licença ambiental', 'ou outorga de água'], ['mapa', 'Mapa ou planta', 'PDF ou imagem'], ['outro', 'Outro', 'você dá o nome']];
  const NOME = { escritura: 'Escritura de compra e venda', contrato: 'Contrato de arrendamento', licenca: 'Licença ambiental', mapa: 'Mapa do imóvel', outro: '' };
  const adicionar = (pid) => {
    let arquivo = null;
    const corpo = `<div class="dx-adi"><p class="dx-gr">Que documento é?</p>
        <div class="dx-tp" role="radiogroup" aria-label="Que documento é">${TIPOS.map(([v, t, s], i) => `<label class="dx-tp-o"><input type="radio" name="dx-tp" value="${v}"${i === 0 ? ' checked' : ''}><span><b>${t}</b><small>${s}</small></span></label>`).join('')}</div>
        <div data-dx-mat><label class="ge-c"><input name="dx-mat" inputmode="numeric" maxlength="20" placeholder=" "><span>Número da matrícula</span></label>
          <p class="dx-dica is-info">${ic('alert', 15)}A matrícula entra no cadastro do imóvel e passa a sair nos laudos.</p></div>
        <div data-dx-nome hidden><label class="ge-c"><input name="dx-nome" maxlength="80" placeholder=" "><span>Nome na ficha</span></label></div>
        <label class="dx-drop" data-dx-arq><input type="file" accept="application/pdf,.pdf,image/jpeg,image/png" hidden>
          <span class="dx-drop-i">${ic('up', 18)}</span><span><b data-dx-arq-t>Arraste o arquivo ou <u>clique para escolher</u></b><small>PDF, JPG ou PNG · até 10 MB</small></span></label>
        <label class="dx-ad-sw" data-dx-anexo hidden><span><b>Anexar aos laudos</b><small>Sai junto no PDF do laudo de avaliação</small></span><input type="checkbox" class="ge-sw" role="switch" name="dx-anexo" checked></label></div>`;
    I().abreGaveta({
      titulo: 'Adicionar documento', sub: 'O arquivo fica na ficha do imóvel, com histórico de versões.', corpo, salvar: 'Guardar na ficha', centro: true, classe: 'dx-gv dx-add-gv',
      pronto: (g) => {
        const c = g.corpo;
        const tipo = () => c.querySelector('[name="dx-tp"]:checked').value;
        const nome = c.querySelector('[name="dx-nome"]');
        const troca = () => {
          const t = tipo();
          c.querySelector('[data-dx-mat]').hidden = t !== 'matricula';
          c.querySelector('[data-dx-nome]').hidden = t === 'matricula';
          c.querySelector('[data-dx-anexo]').hidden = t === 'matricula';
          if (t !== 'matricula' && (!nome.value || Object.values(NOME).includes(nome.value))) nome.value = NOME[t] || '';
        };
        c.querySelectorAll('[name="dx-tp"]').forEach((r) => r.addEventListener('change', troca));
        const drop = c.querySelector('[data-dx-arq]'); const inp = drop.querySelector('input');
        const pega = (f) => {
          if (!f) return;
          if (!/\.(pdf|jpe?g|png)$/i.test(f.name) && !/pdf|jpeg|png/.test(f.type)) { g.erro('Envie o documento em PDF, JPG ou PNG.'); return; }
          arquivo = f; drop.classList.add('is-ok'); c.querySelector('[data-dx-arq-t]').textContent = f.name;
        };
        inp.addEventListener('change', () => pega(inp.files[0]));
        ['dragenter', 'dragover'].forEach((t) => drop.addEventListener(t, (e) => { e.preventDefault(); drop.classList.add('is-over'); }));
        ['dragleave', 'drop'].forEach((t) => drop.addEventListener(t, (e) => { e.preventDefault(); drop.classList.remove('is-over'); }));
        drop.addEventListener('drop', (e) => pega(e.dataTransfer.files[0]));
      },
      aoEnviar: async (g) => {
        const c = g.corpo;
        const tipo = c.querySelector('[name="dx-tp"]:checked').value;
        const mat = c.querySelector('[name="dx-mat"]').value.replace(/\D+/g, '');
        if (tipo === 'matricula' && !mat) throw new Error('Digite o número da matrícula.');
        if (tipo !== 'matricula' && !c.querySelector('[name="dx-nome"]').value.trim()) throw new Error('Dê um nome para o documento.');
        if (!arquivo) throw new Error('Escolha o arquivo do documento.');
        const out = await I().envia(url(pid, '/adicionar'), ctx.csrf, { arquivo, tipo, matricula: mat, nome: c.querySelector('[name="dx-nome"]').value.trim(),
          anexo: c.querySelector('[name="dx-anexo"]').checked ? '1' : '0' });
        depoisDe(pid, `${out.data.label} guardado na ficha.`);
      },
    });
  };

  // ------------------------------------------------------------ cliques vindos da ficha (data-act="dx")
  const acao = (a, p, o) => {
    ctx = { ...ctx, ...o };
    const pid = Number(a.dataset.id || p?.id);
    const kind = a.dataset.kind || '';
    switch (a.dataset.dxA) {
      case 'enviar': case 'trocar': escolhe(pid, kind); break;
      case 'historico': historico(pid, kind); break;
      case 'tirar': tirar(pid, kind); break;
      case 'dispensar': dispensar(pid, kind); break;
      case 'pedir': pedir(pid, kind); break;
      case 'nao_e': naoE(pid, kind); break;
      case 'adicionar': adicionar(pid); break;
      case 'recarregar': delete cache[pid]; pinta(pid); carrega(pid); break;
      default:
    }
  };
  const botao = (p) => `<button type="button" class="ri-link dx-add" data-act="dx" data-dx-a="adicionar" data-id="${p.id}">${ic('plus', 15, 2.2)}Adicionar</button>`;
  const configura = (o) => { ctx = { ...ctx, ...o }; };
  const esquece = (pid) => { delete cache[pid]; };
  const itens = (pid) => ((cache[pid] && cache[pid].items) || []).filter((i) => !i.legacy && !['ccir', 'cnd_itr'].includes(i.kind));  // para o Digitalizar
  return { bloco, botao, acao, configura, esquece, itens, EV, evi };
})();
