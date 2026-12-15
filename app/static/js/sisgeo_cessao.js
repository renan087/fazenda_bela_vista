/* SiSGeo · proprietários do imóvel e cessão (comodato, arrendamento, parceria) com o contrato emitido pelo SiSGeo.
   Os blocos entram na ficha do imóvel (area_records.js); as janelas usam a gaveta central de sisgeo_imovel.js. */
window.SisgeoCessao = (() => {
  const I = () => window.SisgeoImovel;
  const esc = (v) => I().esc(v);
  const P = {
    users: 'M9 11a4 4 0 1 0 0-8 4 4 0 0 0 0 8ZM2 21a7 7 0 0 1 14 0M16 3.5a4 4 0 0 1 0 7.5M18 14a6 6 0 0 1 4 7',
    plus: 'M12 5v14M5 12h14', x: 'M6 6l12 12M18 6 6 18', check: 'M5 12.5 10 17l9-10', alert: 'M12 9v4M12 17h.01M10.3 3.9 2.4 18a2 2 0 0 0 1.7 3h15.8a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z',
    doc: 'M7 3h7l4 4v14H7zM14 3v4h4M10 12h5M10 16h5', down: 'M12 4v11M7 10l5 5 5-5M5 20h14', up: 'M12 16V4M7 9l5-5 5 5M4 20h16', dots: 'M5 12h.01M12 12h.01M19 12h.01',
    edit: 'M4 20h4L19 9l-4-4L4 16v4zM13.5 6.5l4 4', renew: 'M20 11a8 8 0 1 0-2.3 5.7M20 4v7h-7', end: 'M5 12h14M13 6l6 6-6 6', trash: 'M4 7h16M10 11v6M14 11v6M6 7l1 13h10l1-13M9 7V4h6v3',
    eye: 'M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12zM12 15a3 3 0 1 0 0-6 3 3 0 0 0 0 6z', key: 'M14 10a4 4 0 1 0-3.5 4L9 16v2H7v2H4v-3l6.1-6.1M15 7h.01', chev: 'm9 6 6 6-6 6',
  };
  const ic = (k, s = 18, sw = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${sw}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  const num = (n) => Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const S = () => ({ esc, reduce: I().reduce });
  const campo = (rotulo, attrs, valor, cls = '') => window.SisgeoEndereco.campo(rotulo, attrs, valor, S(), cls);
  const sel = (rotulo, attrs, opcoes, valor, cls = '') => `<label class="ge-c is-sel ${cls}"><select ${attrs}>${opcoes.map(([v, t]) => `<option value="${esc(v)}"${String(v) === String(valor ?? '') ? ' selected' : ''}>${esc(t)}</option>`).join('')}</select><span>${esc(rotulo)}</span>${ic('chev', 16, 2)}</label>`;
  const num4 = (n) => Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: 4, maximumFractionDigits: 4 });
  const mascaraDec = (el, max = 5, div = 100) => { const x = el.value.replace(/\D/g, '').replace(/^0+/, '').slice(0, max); el.value = x ? (div === 10000 ? num4 : num)(Number(x) / div) : ''; };
  const mascaraData = (el) => { const x = el.value.replace(/\D+/g, '').slice(0, 8); el.value = x.length > 4 ? `${x.slice(0, 2)}/${x.slice(2, 4)}/${x.slice(4)}` : x.length > 2 ? `${x.slice(0, 2)}/${x.slice(2)}` : x; };
  const dataDe = (t) => { const m = String(t || '').match(/^(\d{2})\/(\d{2})\/(\d{4})$/); return m ? new Date(+m[3], +m[2] - 1, +m[1]) : null; };
  const fmtData = (d) => `${String(d.getDate()).padStart(2, '0')}/${String(d.getMonth() + 1).padStart(2, '0')}/${d.getFullYear()}`;
  const PILL = { vigor: 'is-ok', vence: 'is-warn', vencida: 'is-err', futura: 'is-info', encerrada: '' };

  // ------------------------------------------------------------ blocos da ficha do imóvel
  const row = (cls, t, sub, right = '') => `<div class="ri-li cs-li ${cls}"><span class="ri-li-t"><b>${t}</b><small>${esc(sub)}</small></span>${right}</div>`;
  const bt = (cs, id, icon, t, extra = '', cls = '') => `<button type="button" role="menuitem" class="${cls}" data-act="cessao" data-cs="${cs}" data-id="${id}"${extra}>${ic(icon, 17)}${t}</button>`;
  const menu = (c, p) => {
    const it = [];
    if (c.status !== 'assinado' && !c.ended_on) it.push(bt('ceder', p.id, 'edit', 'Editar a cessão', ` data-cessao="${c.id}"`));
    if (c.status !== 'rascunho') it.push(`<a role="menuitem" href="/sisgeo/cessoes/${c.id}/contrato">${ic('down', 17)}Emitir o contrato de novo</a>`);
    if (c.status !== 'rascunho') it.push(bt('assinado', p.id, 'up', c.has_signed ? 'Trocar o PDF assinado' : 'Enviar o PDF assinado', ` data-cessao="${c.id}"`));
    if (c.status !== 'rascunho') it.push(bt('renovar', p.id, 'renew', 'Renovar', ` data-cessao="${c.id}"`));
    if (!c.ended_on && c.status !== 'rascunho') it.push(`<hr>${bt('encerrar', p.id, 'end', 'Encerrar', ` data-cessao="${c.id}"`, 'is-danger')}`);
    const tied = c.links || [];
    if (!tied.length) it.push(`${c.status === 'rascunho' || c.ended_on ? '<hr>' : ''}${bt('excluir', p.id, 'trash', c.status === 'rascunho' ? 'Excluir o rascunho' : 'Excluir o contrato', ` data-cessao="${c.id}"`, 'is-danger')}`);
    else it.push(`${c.status === 'rascunho' || c.ended_on ? '<hr>' : ''}<button type="button" role="menuitem" disabled aria-disabled="true" class="cs-mi-off" title="Tire o vínculo antes de excluir">${ic('trash', 17)}<span>Excluir<small>Tem ${esc(tied.join(' e '))}</small></span></button>`);
    return `<div class="ri-menu" data-menu><button type="button" class="ri-ib is-plain" data-menu-b aria-haspopup="menu" aria-expanded="false" aria-label="Mais ações da cessão a ${esc(c.lessee_name)}" title="Mais ações">${ic('dots', 20, 3)}</button>
      <div class="ri-menu-p" role="menu" data-menu-p hidden>${it.join('')}</div></div>`;
  };
  const cartao = (c, p) => {
    const pill = c.status === 'rascunho' ? '<span class="ri-pill is-warn">Rascunho</span>' : c.status === 'emitido' ? '<span class="ri-pill is-info">Falta assinar</span>' : `<span class="ri-pill ${PILL[c.state]}">${esc(c.state_label)}</span>`;
    const pct = c.pct != null ? Math.max(2, Math.min(100, c.pct)) : 100;
    const acao = c.status === 'rascunho'
      ? `<button type="button" class="ri-btn is-primary" data-act="cessao" data-cs="conferir" data-id="${p.id}" data-cessao="${c.id}">${ic('check', 16, 2.2)}Conferir e emitir</button>`
      : c.has_signed ? `<a class="ri-btn" href="/sisgeo/cessoes/${c.id}/assinado?ver=1" target="_blank" rel="noopener">${ic('eye', 16)}Ver assinado</a>`
        : `<a class="ri-btn" href="/sisgeo/cessoes/${c.id}/contrato">${ic('down', 16)}Baixar contrato</a><button type="button" class="ri-btn" data-act="cessao" data-cs="assinado" data-id="${p.id}" data-cessao="${c.id}">${ic('up', 16)}Enviar assinado</button>`;
    return `<div class="cs-card"><div class="cs-card-h"><span class="ri-li-t"><b>${esc(c.kind_label)} · ${esc(c.lessee_name)}</b><small>${esc(`De ${c.start} a ${c.end}`)}${c.years ? ` · ${esc(c.years)}` : ''}</small></span>${pill}${menu(c, p)}</div>
      <div class="cs-area"><b>${esc(String(c.area_label || '').replace(/ ha$/, ''))}<span>ha</span></b><small>${c.whole ? 'Imóvel inteiro' : c.pct != null ? `${String(c.pct).replace('.', ',')}% do imóvel` : 'Área cedida'}</small></div>
      <div class="cs-bar" aria-hidden="true"><i style="width:${pct}%"></i></div>
      <div class="cs-acts">${acao}</div></div>`;
  };
  const blocos = (p) => {
    const own = p.owners || [];
    const many = own.length > 1;
    const dono = own.map((o) => row('', esc(o.name), o.document_label || 'Sem CPF ou CNPJ', many ? `<span class="cs-pc">${esc(o.share_label)}</span>` : '')).join('')
      || row('is-no', 'Sem proprietário', 'Informe de quem é o imóvel');
    const soma = many ? `<div class="cs-sum"><span>Soma das partes</span><b>100%</b></div>` : '';
    const ces = p.cessions || [];
    const ativas = ces.filter((c) => c.state !== 'encerrada' && c.state !== 'vencida');
    const antigas = ces.filter((c) => c.state === 'encerrada' || c.state === 'vencida');
    const mats = (p.parcels || []).length ? p.parcels.map((x, i) => row('', esc(`${x.name ? `Parcela ${x.name}` : `Parcela ${i + 1}`} · Matrícula ${x.registration}`), [x.book && `Livro ${x.book}`, x.sheet && `Folha ${x.sheet}`, x.date, x.office].filter(Boolean).join(' · ') || 'Sem livro e folha')).join('')
      : row(p.registration ? '' : 'is-no', esc(p.registration ? `Matrícula ${p.registration}` : 'Sem matrícula'), p.registration ? (p.registry_office || 'Cartório não informado') : 'O contrato pede a matrícula de cada parcela');
    return `<section class="ri-bl cs-bl"><h4>Proprietários<button type="button" class="cs-lk" data-act="cessao" data-cs="owners" data-id="${p.id}">${ic('edit', 15)}Editar</button></h4>${dono}${soma}</section>
      <section class="ri-bl cs-bl"><h4>Matrículas<button type="button" class="cs-lk" data-act="cessao" data-cs="parcelas" data-id="${p.id}">${ic('edit', 15)}Editar</button></h4>${mats}${p.access_route ? row('', 'Como chegar', p.access_route) : ''}</section>
      <section class="ri-bl cs-bl"><h4>Quem usa este imóvel</h4>${ativas.map((c) => cartao(c, p)).join('') || row('is-no', own.length ? 'Os próprios proprietários' : 'Ninguém informado', 'Sem cessão em vigor')}
        <button type="button" class="ri-li cl-tr cs-new" data-act="cessao" data-cs="ceder" data-id="${p.id}"><span class="cl-ic">${ic('key', 18)}</span><span class="ri-li-t"><b>Ceder o imóvel</b><small>Comodato, arrendamento ou parceria, com o contrato pronto</small></span>${ic('chev', 17, 2)}</button>
        ${antigas.length ? `<details class="cs-old"><summary>Encerradas <span>${antigas.length}</span>${ic('chev', 15, 2)}</summary>${antigas.map((c) => row('', `${esc(c.kind_label)} · ${esc(c.lessee_name)}`, `${c.start} a ${c.end} · ${c.state_label}`, c.has_signed ? `<a class="ri-ib is-plain" href="/sisgeo/cessoes/${c.id}/assinado?ver=1" target="_blank" rel="noopener" aria-label="Ver contrato assinado" title="Ver contrato assinado">${ic('eye', 17)}</a>` : menu(c, p))).join('')}</details>` : ''}
      </section>`;
  };

  // ------------------------------------------------------------ proprietários
  const abrirProprietarios = (p, ctx) => {
    let linhas = (p.owners || []).map((o) => ({ id: o.client_id, share: num(o.share) }));
    if (!linhas.length) linhas = [{ id: '', share: '100,00' }];
    const opts = [['', 'Escolha o cliente'], ...ctx.data.clients.map((c) => [c.id, `${c.name}${c.document_label ? ` · ${c.document_label}` : ''}`])];
    const pinta = (g) => {
      const box = g.corpo.querySelector('[data-cs-own]');
      box.innerHTML = linhas.map((l, i) => `<div class="cs-own" data-i="${i}">${sel('Proprietário', 'data-f="id"', opts, l.id)}${campo('Parte %', 'data-f="share" inputmode="numeric" maxlength="6"', l.share, 'cs-pct')}
        <button type="button" class="ri-ib is-plain" data-rm aria-label="Tirar este proprietário" title="Tirar"${linhas.length < 2 ? ' disabled' : ''}>${ic('trash', 17)}</button></div>`).join('');
      const soma = linhas.reduce((n, l) => n + (I().lerNum(l.share) || 0), 0);
      const t = g.corpo.querySelector('[data-cs-soma]');
      t.textContent = `Soma das partes: ${num(soma)}%`;
      t.classList.toggle('is-err', Math.abs(soma - 100) > 0.05);
    };
    I().abreGaveta({
      titulo: 'Proprietários do imóvel', sub: `${p.name}: quem é dono e a parte de cada um.`, centro: true, classe: 'ge-m', salvar: 'Salvar proprietários',
      corpo: `<div class="cs-owns" data-cs-own></div><button type="button" class="cs-add" data-add>${ic('plus', 17, 2.2)}Incluir proprietário</button><p class="cs-soma" data-cs-soma aria-live="polite"></p>`,
      pronto: (g) => {
        pinta(g);
        g.corpo.addEventListener('input', (e) => {
          const r = e.target.closest('[data-i]'); if (!r) return;
          const l = linhas[+r.dataset.i];
          if (e.target.dataset.f === 'share') { mascaraDec(e.target); l.share = e.target.value; pinta(g); const el = g.corpo.querySelector(`[data-i="${r.dataset.i}"] [data-f=share]`); el.focus(); el.setSelectionRange(el.value.length, el.value.length); }
        });
        g.corpo.addEventListener('change', (e) => { const r = e.target.closest('[data-i]'); if (r && e.target.dataset.f === 'id') linhas[+r.dataset.i].id = e.target.value; });
        g.corpo.addEventListener('click', (e) => {
          if (e.target.closest('[data-add]')) { const resto = 100 - linhas.reduce((n, l) => n + (I().lerNum(l.share) || 0), 0); linhas.push({ id: '', share: resto > 0 ? num(resto) : '' }); pinta(g); return; }
          const rm = e.target.closest('[data-rm]'); if (rm) { linhas.splice(+rm.closest('[data-i]').dataset.i, 1); pinta(g); }
        });
      },
      aoEnviar: async () => {
        if (linhas.some((l) => !l.id)) throw new Error('Escolha o cliente de cada linha.');
        const out = await I().envia(`/sisgeo/imoveis/${p.id}/proprietarios`, ctx.csrf, { owners: JSON.stringify(linhas.map((l) => ({ client_id: Number(l.id), share: l.share }))) });
        ctx.aoMudar(out.records, out.message);
      },
    });
  };

  // ------------------------------------------------------------ matrículas e como chegar
  const abrirParcelas = (p, ctx) => {
    let linhas = (p.parcels || []).length ? p.parcels.map((x) => ({ ...x })) : [{ name: '', registration: p.registration || '', book: '', sheet: '', date: '', office: p.registry_office || '' }];
    const pinta = (g) => {
      g.corpo.querySelector('[data-cs-par]').innerHTML = linhas.map((l, i) => `<fieldset class="cs-par" data-i="${i}"><legend>Parcela ${i + 1}${linhas.length > 1 ? `<button type="button" class="ri-ib is-plain" data-rm aria-label="Tirar a parcela ${i + 1}" title="Tirar">${ic('trash', 16)}</button>` : ''}</legend>
        <div class="cs-g3">${campo('Parcela (opcional)', 'data-f="name" maxlength="40"', l.name)}${campo('Matrícula', 'data-f="registration" maxlength="60"', l.registration)}${campo('Data do registro', 'data-f="date" inputmode="numeric" maxlength="10" data-dt', l.date)}</div>
        <div class="cs-g3">${campo('Livro', 'data-f="book" maxlength="20"', l.book)}${campo('Folha', 'data-f="sheet" maxlength="20"', l.sheet)}${campo('Cartório', 'data-f="office" maxlength="180"', l.office)}</div></fieldset>`).join('');
    };
    I().abreGaveta({
      titulo: 'Matrículas e como chegar', sub: 'Saem no contrato de cessão, uma linha por parcela.', centro: true, classe: 'ge-m', salvar: 'Salvar',
      corpo: `<div class="cs-pars" data-cs-par></div><button type="button" class="cs-add" data-add>${ic('plus', 17, 2.2)}Incluir parcela</button>
        <label class="ge-c"><textarea name="access_route" rows="3" maxlength="800" placeholder=" ">${esc(p.access_route || '')}</textarea><span>Como chegar ao imóvel (opcional)</span></label>`,
      pronto: (g) => {
        pinta(g);
        g.corpo.addEventListener('input', (e) => { const r = e.target.closest('[data-i]'); if (!r || !e.target.dataset.f) return; if ('dt' in e.target.dataset) mascaraData(e.target); linhas[+r.dataset.i][e.target.dataset.f] = e.target.value; });
        g.corpo.addEventListener('click', (e) => {
          if (e.target.closest('[data-add]')) { linhas.push({ name: '', registration: '', book: '', sheet: '', date: '', office: linhas[linhas.length - 1].office }); pinta(g); return; }
          const rm = e.target.closest('[data-rm]'); if (rm) { linhas.splice(+rm.closest('[data-i]').dataset.i, 1); pinta(g); }
        });
      },
      aoEnviar: async (g) => {
        const out = await I().envia('/sisgeo/imoveis/salvar', ctx.csrf, { id: p.id, parcels: JSON.stringify(linhas), access_route: g.corpo.querySelector('[name=access_route]').value });
        ctx.aoMudar(out.data, 'Matrículas salvas.');
      },
    });
  };

  // ------------------------------------------------------------ ceder o imóvel
  const chips = (name, lista, marcados) => {
    const todos = [...lista, ...marcados.filter((m) => !lista.includes(m))];
    return `<div class="cs-chips" role="group">${todos.map((t) => `<label class="cs-chip"><input type="checkbox" name="${name}" value="${esc(t)}"${marcados.includes(t) ? ' checked' : ''}><span>${ic('check', 14, 2.6)}${esc(t)}</span></label>`).join('')}</div>`;
  };
  // Preço: valor, período, vencimento, pagamento e reajuste em escolhas simples; os textos do contrato saem prontos daqui.
  const MESES = ['janeiro', 'fevereiro', 'março', 'abril', 'maio', 'junho', 'julho', 'agosto', 'setembro', 'outubro', 'novembro', 'dezembro'];
  const POR = { ano: ['Por ano', 'por ano'], safra: ['Por safra', 'por safra'], mes: ['Por mês', 'por mês'], ha: ['Por ha', 'por hectare ao ano'] };
  const PAGA = [['Por transferência ou PIX', 'PIX ou transferência'], ['Por boleto', 'Boleto'], ['Em dinheiro', 'Dinheiro'], ['Em sacas do produto, pelo preço do dia', 'Sacas do produto']];
  const REAJ = [['', 'Sem reajuste'], ['Pelo IPCA, uma vez por ano', 'IPCA'], ['Pelo IGP-M, uma vez por ano', 'IGP-M'], ['Pelo INPC, uma vez por ano', 'INPC']];
  const ENTREGA = [['na colheita, no próprio imóvel', 'No imóvel, na colheita'], ['no armazém indicado pelos proprietários', 'No armazém'], ['em dinheiro, pelo preço do dia da colheita', 'Em dinheiro']];
  const brl = (n) => Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const deBr = (t) => Number(String(t || '').replace(/[^\d,]/g, '').replace(',', '.')) || 0;
  const opc = (name, lista, valor, label) => `<div class="cs-chips" role="radiogroup" aria-label="${esc(label)}">${lista.map(([v, t]) => `<label class="cs-chip"><input type="radio" name="${name}" value="${esc(v)}"${v === valor ? ' checked' : ''}><span>${ic('check', 14, 2.6)}${esc(t)}</span></label>`).join('')}</div>`;
  const precoIni = (pr) => {
    if (pr.amount || !pr.value) return pr;
    const m = String(pr.value).match(/R\$\s*([\d.,]+)\s*(por [^(]*)?/i);
    const per = Object.keys(POR).find((k) => m && m[2] && m[2].trim().toLowerCase() === POR[k][1]) || 'ano';
    return { ...pr, amount: m ? m[1] : '', per };
  };
  const precoHtml = (kind, pr0) => {
    if (kind === 'comodato') return '<div class="cs-free">Gratuito até o fim do contrato</div>';
    if (kind === 'parceria') {
      return `<div class="cs-pzb"><div class="cs-pz">${campo('Parte dos proprietários na produção', 'name="pz_share" inputmode="decimal" maxlength="5" data-pct', pr0.share ? String(pr0.share).replace('.', ',') : '', 'cs-pz-v')}<span class="cs-pz-u">%</span></div>
        <div class="cs-pz-l"><span>Como a parte é entregue</span>${opc('pz_del', ENTREGA, pr0.delivery || ENTREGA[0][0], 'Como a parte é entregue')}</div>
        <p class="cs-pz-sum" data-pz-sum aria-live="polite"></p></div>`;
    }
    const pr = precoIni(pr0);
    const per = POR[pr.per] ? pr.per : 'ano';
    return `<div class="cs-pzb"><div class="cs-pz-top"><div class="cs-pz">${campo('Valor', 'name="pz_amount" inputmode="numeric" maxlength="18" data-money', pr.amount ? `R$ ${String(pr.amount).replace(/^R\$\s*/, '')}` : '', 'cs-pz-v')}</div>
        <div class="cs-seg is-4" role="radiogroup" aria-label="O valor é">${Object.entries(POR).map(([k, v]) => `<label><input type="radio" name="pz_per" value="${k}"${k === per ? ' checked' : ''}><span>${v[0]}</span></label>`).join('')}</div></div>
      <div class="cs-pz-due"><span class="cs-pz-k">Vence todo</span>${campo('Dia', 'name="pz_day" inputmode="numeric" maxlength="2"', pr.due_day || '', 'cs-pz-d')}<span data-pz-de>de</span>${sel('Mês', 'name="pz_month"', [['', 'Escolha'], ...MESES.map((m) => [m, m])], pr.due_month || '', 'cs-pz-m')}</div>
      <div class="cs-pz-l"><span>Pagamento</span>${opc('pz_pay', PAGA, pr.payment || PAGA[0][0], 'Forma de pagamento')}</div>
      <div class="cs-pz-l"><span>Reajuste</span>${opc('pz_reaj', REAJ, pr.readjust || '', 'Reajuste')}</div>
      ${campo('Local do pagamento (opcional)', 'name="price_place" maxlength="120"', pr.place)}
      <p class="cs-pz-sum" data-pz-sum aria-live="polite"></p></div>`;
  };
  // Lê o bloco de preço e devolve os campos price_* que o servidor guarda, mais o resumo da tela.
  const precoLer = (b, kind, areaHa) => {
    const v = (n) => (b.querySelector(`[name=${n}]`) || {}).value || '';
    const r = (n) => (b.querySelector(`[name=${n}]:checked`) || {}).value || '';
    if (kind === 'comodato') return { campos: {}, resumo: '' };
    if (kind === 'parceria') {
      const sh = v('pz_share'); const dl = r('pz_del'); const n = deBr(sh);
      return { campos: { price_share: sh, price_delivery: dl },
        resumo: n ? `${String(n).replace('.', ',')}% da produção para os proprietários e ${String(+(100 - n).toFixed(2)).replace('.', ',')}% para quem usa · entregue ${dl}` : 'Informe a parte dos proprietários' };
    }
    const amount = v('pz_amount').replace(/^R\$\s*/, ''); const per = r('pz_per') || 'ano'; const day = v('pz_day'); const month = per === 'mes' ? '' : v('pz_month');
    const tot = per === 'ha' && areaHa ? deBr(amount) * areaHa : 0;
    const value = amount ? `R$ ${amount} ${POR[per][1]}${tot ? ` (R$ ${brl(tot)} por ano pela área cedida)` : ''}` : '';
    const due = day ? `todo dia ${Number(day)}${month ? ` de ${month}` : per === 'mes' ? ' de cada mês' : ''}` : '';
    const pay = r('pz_pay'); const reaj = r('pz_reaj');
    const pagaC = (PAGA.find((x) => x[0] === pay) || [])[1]; const reajC = (REAJ.find((x) => x[0] === reaj) || [])[1];
    return {
      campos: { price_value: value, price_payment: pay, price_readjust: reaj, price_due: due, price_place: v('price_place'), price_amount: amount, price_per: per, price_due_day: day, price_due_month: month },
      resumo: amount ? [tot ? `R$ ${amount} × ${areaHa.toLocaleString('pt-BR', { minimumFractionDigits: 4, maximumFractionDigits: 4 })} ha = R$ ${brl(tot)} por ano` : `R$ ${amount} ${POR[per][1]}`, due && `vence ${due}`, pagaC, reaj ? `reajuste pelo ${reajC}` : 'sem reajuste'].filter(Boolean).join(' · ') : 'Informe o valor',
    };
  };
  const safras = (a, b) => { const x = dataDe(a); const y = dataDe(b); if (!x || !y || y <= x) return []; const o = []; for (let ano = x.getFullYear(); ano <= y.getFullYear(); ano += 1) o.push(`${ano}/${ano + 1}`); return o; };

  const abrirCeder = async (p, ctx, cessaoId) => {
    let ov;
    try { ov = await fetch(`/sisgeo/imoveis/${p.id}/cessoes`, { credentials: 'same-origin' }).then((r) => r.json()); } catch { ov = null; }
    if (!ov || !ov.ok) { ctx.avisa((ov && ov.message) || 'Não consegui abrir agora. Tente de novo.', true); return; }
    const d = ov.data;
    const c = d.cessions.find((x) => x.id === Number(cessaoId)) || null;
    const hoje = new Date();
    const st = {
      kind: c ? c.kind : 'comodato',
      grantors: c ? c.grantors.map((g) => g.client_id) : d.owners.map((o) => o.client_id),
      extra: c ? c.grantors.filter((g) => !d.owners.some((o) => o.client_id === g.client_id)).map((g) => g.client_id) : [],
      price: c ? { ...c.price } : {},
    };
    const nomes = Object.fromEntries(d.clients.map((x) => [x.id, x]));
    const k = () => d.kinds[st.kind];
    const cedentes = () => [...d.owners.map((o) => ({ id: o.client_id, name: o.name, sub: `${o.share_label} do imóvel`, dono: true })), ...st.extra.map((id) => ({ id, name: (nomes[id] || {}).name || '', sub: 'Fora do cadastro do imóvel', dono: false }))];
    const pintaCed = (g) => {
      g.corpo.querySelector('[data-ced-t]').textContent = k().grantors;
      g.corpo.querySelector('[data-rec-t]').textContent = `${k().lessee} · quem vai usar`;
      g.corpo.querySelector('[data-ced]').innerHTML = cedentes().map((x) => `<label class="cs-ced${st.grantors.includes(x.id) ? '' : ' is-off'}"><span class="ri-li-t"><b>${esc(x.name)}</b><small>${esc(x.sub)}</small></span>${st.grantors.includes(x.id) ? '' : '<span class="ri-pill">Fora do contrato</span>'}<input type="checkbox" class="ge-sw" role="switch" data-ced-id="${x.id}" aria-label="${esc(x.name)} assina como ${esc(k().grantors.toLowerCase())}"${st.grantors.includes(x.id) ? ' checked' : ''}></label>`).join('');
      const fora = d.clients.filter((x) => !cedentes().some((y) => y.id === x.id));
      g.corpo.querySelector('[data-mais]').innerHTML = fora.length ? `<button type="button" class="cs-add" data-mais-b>${ic('plus', 18, 2.2)}Adicionar outro ${esc(k().grantor.toLowerCase())}</button>` : '';
      g.corpo.querySelector('[data-preco-t]').textContent = st.kind === 'parceria' ? 'Partilha da produção' : 'Preço';
    };
    const pintaSafra = (g) => {
      const s = safras(g.corpo.querySelector('[name=start]').value, g.corpo.querySelector('[name=end]').value);
      g.corpo.querySelector('[data-safras]').textContent = s.length ? `Safras na garantia: ${s[0]} a ${s[s.length - 1]} (${s.length})` : 'Informe o início e o fim para ver as safras';
    };
    const areaCedida = (b) => (b.querySelector('[name=whole]').checked ? Number(d.property.total_area_ha || 0) : deBr(b.querySelector('[name=area_ha]').value));
    const lerPreco = (g) => { const x = precoLer(g.corpo, st.kind, areaCedida(g.corpo)).campos; Object.entries(x).forEach(([key, val]) => { st.price[key.slice(6)] = val; }); };
    const pintaPreco = (g) => {
      const b = g.corpo; const out = precoLer(b, st.kind, areaCedida(b)); const el = b.querySelector('[data-pz-sum]');
      if (el) el.textContent = out.resumo;
      const per = (b.querySelector('[name=pz_per]:checked') || {}).value;
      const m = b.querySelector('.cs-pz-m'); if (m) { m.hidden = per === 'mes'; b.querySelector('[data-pz-de]').hidden = per === 'mes'; }
    };
    const inicio = c ? c.start : fmtData(hoje);
    const fim = c ? c.end : fmtData(new Date(hoje.getFullYear() + 10, hoje.getMonth(), hoje.getDate()));
    const w = c ? c.witnesses : [];
    I().abreGaveta({
      titulo: c ? 'Editar a cessão' : 'Ceder o imóvel', sub: `${p.name}${d.property.total_label ? ` · ${d.property.total_label}` : ''}`, centro: true, classe: 'ge-m cs-m', salvar: 'Conferir o contrato',
      corpo: `<div class="cs-seg" role="radiogroup" aria-label="Tipo de cessão">${Object.entries(d.kinds).map(([key, v]) => `<label><input type="radio" name="kind" value="${key}"${key === st.kind ? ' checked' : ''}><span>${esc(v.name)}</span></label>`).join('')}</div>
        <div class="ge-cima"><h3 data-ced-t></h3></div><div class="cs-ceds" data-ced></div><div data-mais></div>
        <div class="ge-cima"><h3 data-rec-t></h3></div>
        ${sel('Cliente que vai usar o imóvel', 'name="lessee_id"', [['', 'Escolha o cliente'], ...d.clients.map((x) => [x.id, `${x.name}${x.document_label ? ` · ${x.document_label}` : ''}`])], c ? c.lessee_id : '')}
        <div class="ge-cima"><h3>Área cedida</h3></div>
        <label class="cs-ced"><span class="ri-li-t"><b>Imóvel inteiro</b><small>${esc(d.property.total_label || 'Área total não informada')}</small></span><input type="checkbox" class="ge-sw" role="switch" name="whole" aria-label="Ceder o imóvel inteiro"${!c || c.whole ? ' checked' : ''}></label>
        <div data-area${!c || c.whole ? ' hidden' : ''}>${campo('Área cedida (ha)', 'name="area_ha" inputmode="numeric" maxlength="18" placeholder="0,0000"', c && !c.whole ? num4(c.area_ha) : '')}</div>
        <div class="ge-cima"><h3>Vigência</h3></div>
        <div class="ge-g2">${campo('Começa em', 'name="start" inputmode="numeric" maxlength="10" data-dt', inicio)}${campo('Termina em', 'name="end" inputmode="numeric" maxlength="10" data-dt', fim)}</div>
        <div class="cs-chips is-anos">${[3, 5, 10, 15].map((n) => `<button type="button" class="cs-chip-b" data-anos="${n}">${n} anos</button>`).join('')}</div>
        <p class="cs-safras" data-safras aria-live="polite"></p>
        <div class="ge-cima"><h3 data-preco-t></h3></div><div data-preco>${precoHtml(st.kind, st.price)}</div>
        <div class="ge-cima"><h3>O que vai explorar</h3></div>${chips('uses', d.uses, c ? c.uses : ['Agricultura', 'Pecuária'])}
        <div class="ge-cima"><h3>Benfeitorias cedidas</h3><span class="ge-op">Opcional</span></div>${chips('improvements', d.improvements, c ? c.improvements : [])}
        ${campo('Outra benfeitoria (Enter para incluir)', 'data-outra maxlength="60"', '')}
        <div class="ge-cima"><h3>Testemunhas</h3></div>
        <label class="cs-ced"><span class="ri-li-t"><b>Deixar em branco</b><small>As linhas saem vazias para preencher à mão</small></span><input type="checkbox" class="ge-sw" role="switch" name="blank_witnesses" aria-label="Deixar as testemunhas em branco"${w.length ? '' : ' checked'}></label>
        <div data-test${w.length ? '' : ' hidden'}>${[0, 1].map((i) => `<div class="ge-g2">${campo(`Testemunha ${i + 1}`, `name="witness${i + 1}_name" maxlength="160"`, (w[i] || {}).name)}${campo('CPF', `name="witness${i + 1}_document" inputmode="numeric" maxlength="14" data-cpf`, (w[i] || {}).document)}</div>`).join('')}</div>
        <div class="ge-cima"><h3>Assinatura</h3></div>
        <div class="ge-g2">${campo('Local (cidade, UF)', 'name="sign_place" maxlength="120"', c ? c.sign_place : d.property.location)}${campo('Data', 'name="sign_date" inputmode="numeric" maxlength="10" data-dt', c ? c.sign_date : inicio)}</div>`,
      pronto: (g) => {
        pintaCed(g); pintaSafra(g); pintaPreco(g);
        const b = g.corpo;
        b.addEventListener('change', (e) => {
          const t = e.target;
          if (t.name === 'kind') { lerPreco(g); st.kind = t.value; b.querySelector('[data-preco]').innerHTML = precoHtml(st.kind, st.price); pintaCed(g); pintaPreco(g); }
          if (t.dataset.cedId) { const id = Number(t.dataset.cedId); st.grantors = t.checked ? [...st.grantors, id] : st.grantors.filter((x) => x !== id); pintaCed(g); }
          if ('maisSel' in t.dataset && t.value) { const id = Number(t.value); st.extra.push(id); st.grantors.push(id); pintaCed(g); }
          if (t.name && t.name.startsWith('pz_') || t.name === 'whole') pintaPreco(g);
          if (t.name === 'whole') { const a = b.querySelector('[data-area]'); a.hidden = t.checked; if (!t.checked) a.querySelector('input').focus(); }
          if (t.name === 'blank_witnesses') b.querySelector('[data-test]').hidden = t.checked;
        });
        b.addEventListener('input', (e) => {
          const t = e.target;
          if ('dt' in t.dataset) { mascaraData(t); pintaSafra(g); }
          if (t.name === 'area_ha') { mascaraDec(t, 13, 10000); pintaPreco(g); }
          if ('money' in t.dataset) { const x = t.value.replace(/\D/g, '').replace(/^0+/, '').slice(0, 13); t.value = x ? `R$ ${brl(Number(x) / 100)}` : ''; pintaPreco(g); }
          if ('pct' in t.dataset) { t.value = t.value.replace(/[^\d,]/g, '').replace(/,(?=.*,)/g, ''); pintaPreco(g); }
          if (t.name === 'pz_day') { t.value = t.value.replace(/\D/g, ''); if (+t.value > 31) t.value = '31'; pintaPreco(g); }
          if (t.name === 'price_place') pintaPreco(g);
          if ('cpf' in t.dataset) { const x = t.value.replace(/\D/g, '').slice(0, 11); t.value = x.replace(/(\d{3})(\d)/, '$1.$2').replace(/(\d{3})(\d)/, '$1.$2').replace(/(\d{3})(\d{1,2})$/, '$1-$2'); }
        });
        b.addEventListener('click', (e) => {
          const mb = e.target.closest('[data-mais-b]');
          if (mb) {
            const fora = d.clients.filter((x) => !cedentes().some((y) => y.id === x.id));
            const box = b.querySelector('[data-mais]');
            box.innerHTML = `<div class="cs-mais">${sel(`Quem mais assina como ${k().grantor.toLowerCase()}`, 'data-mais-sel', [['', 'Escolha o cliente'], ...fora.map((x) => [x.id, x.name])], '')}<button type="button" class="ri-ib is-plain" data-mais-x aria-label="Desistir">${ic('x', 18)}</button></div>`;
            box.querySelector('select').focus();
            return;
          }
          if (e.target.closest('[data-mais-x]')) { pintaCed(g); return; }
          const n = e.target.closest('[data-anos]'); if (!n) return;
          const s = dataDe(b.querySelector('[name=start]').value) || hoje;
          b.querySelector('[name=end]').value = fmtData(new Date(s.getFullYear() + Number(n.dataset.anos), s.getMonth(), s.getDate()));
          pintaSafra(g);
        });
        b.querySelector('[data-outra]').addEventListener('keydown', (e) => {
          if (e.key !== 'Enter') return;
          e.preventDefault();
          const v = e.target.value.trim(); if (!v) return;
          const box = e.target.closest('.ge-c').previousElementSibling;
          box.insertAdjacentHTML('beforeend', `<label class="cs-chip"><input type="checkbox" name="improvements" value="${esc(v)}" checked><span>${ic('check', 14, 2.6)}${esc(v)}</span></label>`);
          e.target.value = '';
        });
      },
      aoEnviar: async (g) => {
        const b = g.corpo;
        const v = (n) => (b.querySelector(`[name=${n}]`) || {}).value || '';
        const marc = (n) => [...b.querySelectorAll(`[name=${n}]:checked`)].map((x) => x.value);
        const campos = {
          id: c ? c.id : '', kind: st.kind, lessee_id: v('lessee_id'), grantors: JSON.stringify(st.grantors), whole: b.querySelector('[name=whole]').checked ? '1' : '0', area_ha: v('area_ha'),
          start: v('start'), end: v('end'), uses: JSON.stringify(marc('uses')), improvements: JSON.stringify(marc('improvements')),
          blank_witnesses: b.querySelector('[name=blank_witnesses]').checked ? '1' : '', sign_place: v('sign_place'), sign_date: v('sign_date'),
        };
        [1, 2].forEach((i) => { campos[`witness${i}_name`] = v(`witness${i}_name`); campos[`witness${i}_document`] = v(`witness${i}_document`); });
        Object.assign(campos, precoLer(b, st.kind, areaCedida(b)).campos);
        const out = await I().envia(`/sisgeo/imoveis/${p.id}/cessoes/salvar`, ctx.csrf, campos);
        ctx.aoMudar(out.records);
        setTimeout(() => abrirConferir(p, ctx, out.cession_id, out.checks), 60);
      },
    });
  };

  // ------------------------------------------------------------ conferir e emitir
  const lista = (checks, marital) => checks.map((x) => {
    const fix = x.fix && x.fix.kind === 'marital' ? `<div class="cs-fix">${sel('Estado civil', `data-mar="${x.fix.client_id}"`, [['', 'Escolha'], ...marital.map((m) => [m, m])], '')}<button type="button" class="gi-btn is-primary" data-mar-ok="${x.fix.client_id}">Guardar na ficha</button></div>` : '';
    return `<li class="cs-ck ${x.ok ? 'is-ok' : x.block ? 'is-err' : 'is-warn'}"><span class="cs-ck-i">${ic(x.ok ? 'check' : 'alert', 16, 2.4)}</span><div><b>${esc(x.title)}</b>${x.detail ? `<small>${esc(x.detail)}</small>` : ''}${fix}</div></li>`;
  }).join('');
  const pronto = (id) => `<div class="cs-ok"><span class="cs-ok-i">${ic('check', 28, 2.4)}</span><h3>Contrato pronto</h3><p>Imprima, colha as assinaturas e guarde aqui o PDF assinado.</p>
    <a class="gi-btn is-primary" href="/sisgeo/cessoes/${id}/contrato">${ic('down', 17)}Baixar PDF</a></div>${solta()}`;
  const solta = () => `<label class="cs-drop" data-solta><input type="file" accept="application/pdf,.pdf" data-assinado hidden><span>${ic('up', 22)}</span><b>Enviar o contrato assinado</b><small>Arraste o PDF aqui ou toque para escolher</small></label>`;
  const ligaSolta = (g, ctx, id) => {
    const area = g.corpo.querySelector('[data-solta]'); const inp = area.querySelector('input');
    const manda = async (f) => {
      if (!f) return;
      area.classList.add('is-busy');
      try {
        const body = new FormData(); body.append('csrf_token', ctx.csrf); body.append('arquivo', f);
        const res = await fetch(`/sisgeo/cessoes/${id}/assinado`, { method: 'POST', body, credentials: 'same-origin' });
        const out = await res.json().catch(() => ({}));
        if (!res.ok || !out.ok) throw new Error(out.message || 'Não consegui guardar agora.');
        ctx.aoMudar(out.records, out.message); g.fecha(true);
      } catch (err) { g.erro(err.message); }
      area.classList.remove('is-busy');
    };
    inp.addEventListener('change', () => manda(inp.files[0]));
    area.addEventListener('dragover', (e) => { e.preventDefault(); area.classList.add('is-over'); });
    area.addEventListener('dragleave', () => area.classList.remove('is-over'));
    area.addEventListener('drop', (e) => { e.preventDefault(); area.classList.remove('is-over'); manda(e.dataTransfer.files[0]); });
  };
  const abrirConferir = async (p, ctx, id, checks) => {
    let marital = ['Solteiro', 'Solteira', 'Casado', 'Casada', 'União estável', 'Divorciado', 'Divorciada', 'Viúvo', 'Viúva'];
    if (!checks) {
      try { const out = await I().envia(`/sisgeo/cessoes/${id}/conferir`, ctx.csrf, {}); checks = out.checks; } catch (err) { ctx.avisa(err.message, true); return; }
    }
    const trava = (g, cks) => { const go = g.host.querySelector('[type=submit]'); go.disabled = cks.some((x) => x.block); };
    const g = I().abreGaveta({
      titulo: 'Conferir o contrato', sub: 'O SiSGeo confere tudo antes de emitir.', centro: true, classe: 'ge-m', salvar: 'Emitir contrato',
      corpo: `<ul class="cs-cks" data-cks>${lista(checks, marital)}</ul>`,
      pronto: (gg) => {
        trava(gg, checks);
        gg.corpo.addEventListener('click', async (e) => {
          const okb = e.target.closest('[data-mar-ok]'); if (!okb) return;
          const v = gg.corpo.querySelector(`[data-mar="${okb.dataset.marOk}"]`).value;
          if (!v) { gg.erro('Escolha o estado civil.'); return; }
          okb.disabled = true;
          try {
            const out = await I().envia(`/sisgeo/cessoes/${id}/estado-civil`, ctx.csrf, { client_id: okb.dataset.marOk, marital_status: v });
            checks = out.checks; gg.erro(''); gg.corpo.querySelector('[data-cks]').innerHTML = lista(checks, marital); trava(gg, checks); ctx.aoMudar(out.records);
          } catch (err) { gg.erro(err.message); okb.disabled = false; }
        });
      },
      aoEnviar: async (gg) => {
        const out = await I().envia(`/sisgeo/cessoes/${id}/emitir`, ctx.csrf, {});
        ctx.aoMudar(out.records);
        gg.corpo.innerHTML = `<div class="gi-box is-err" role="alert" data-gi-erro hidden></div>${pronto(id)}`;
        gg.host.querySelector('.gi-dr-f').hidden = true;
        gg.host.querySelector('.gi-h2').textContent = 'Contrato emitido';
        gg.host.querySelector('.gi-desc').textContent = p.name;
        ligaSolta(gg, ctx, id);
        return false;
      },
    });
    return g;
  };

  const abrirAssinado = (p, ctx, id) => {
    I().abreGaveta({
      titulo: 'Contrato assinado', sub: 'Guarde o PDF com as assinaturas de todos.', centro: true, classe: 'ge-m', semRodape: true, corpo: solta(),
      pronto: (g) => ligaSolta(g, ctx, id), aoEnviar: async () => false,
    });
  };

  const abrirEncerrar = (p, ctx, c) => {
    const hoje = fmtData(new Date());
    I().abreGaveta({
      titulo: 'Encerrar a cessão', sub: `${c.kind_label} a ${c.lessee_name}. O contrato continua no histórico.`, centro: true, classe: 'ge-m', salvar: 'Encerrar',
      corpo: campo('Encerrada em', 'name="on" inputmode="numeric" maxlength="10" data-dt', hoje),
      pronto: (g) => { const el = g.corpo.querySelector('[name=on]'); el.addEventListener('input', () => mascaraData(el)); },
      aoEnviar: async (g) => { const out = await I().envia(`/sisgeo/cessoes/${c.id}/encerrar`, ctx.csrf, { on: g.corpo.querySelector('[name=on]').value }); ctx.aoMudar(out.records, out.message); },
    });
  };

  // ------------------------------------------------------------ ações vindas da ficha
  const acao = async (a, p, ctx) => {
    const cid = Number(a.dataset.cessao) || 0;
    const c = cid ? (p.cessions || []).find((x) => x.id === cid) : null;
    switch (a.dataset.cs) {
      case 'owners': abrirProprietarios(p, ctx); break;
      case 'parcelas': abrirParcelas(p, ctx); break;
      case 'ceder': abrirCeder(p, ctx, cid); break;
      case 'conferir': abrirConferir(p, ctx, cid); break;
      case 'assinado': abrirAssinado(p, ctx, cid); break;
      case 'encerrar': if (c) abrirEncerrar(p, ctx, c); break;
      case 'renovar':
        try { const out = await I().envia(`/sisgeo/cessoes/${cid}/renovar`, ctx.csrf, {}); ctx.aoMudar(out.records, out.message); abrirCeder(p, ctx, out.cession_id); } catch (err) { ctx.avisa(err.message, true); }
        break;
      case 'excluir':
        if (!(await ctx.confirma(c && c.status !== 'rascunho' ? 'Excluir o contrato de cessão?' : 'Excluir o rascunho?', `${c ? `${c.kind_label} a ${c.lessee_name}. ` : ''}${c && c.has_signed ? 'O PDF assinado também sai. ' : ''}Isso não pode ser desfeito.`))) break;
        try { const out = await I().envia(`/sisgeo/cessoes/${cid}/excluir`, ctx.csrf, {}); ctx.aoMudar(out.records, out.message); } catch (err) { ctx.avisa(err.message, true); }
        break;
      default:
    }
  };

  // ficha do cliente: os contratos em que ele cede ou recebe um imóvel
  const doCliente = (c, props, href) => {
    const itens = props.flatMap((p) => (p.cessions || []).filter((x) => x.state !== 'encerrada' && (x.lessee_id === c.id || x.grantors.some((g) => g.client_id === c.id)))
      .map((x) => ({ p, x, recebe: x.lessee_id === c.id })));
    const cond = props.filter((p) => (p.owners || []).length > 1 && (p.owner_ids || []).includes(c.id));
    if (!itens.length && !cond.length) return '';
    const li = (h, t, sub, pill) => `<a class="ri-li cl-tr" href="${h}"><span class="cl-ic">${ic('key', 18)}</span><span class="ri-li-t"><b>${esc(t)}</b><small>${esc(sub)}</small></span>${pill}${ic('chev', 17, 2)}</a>`;
    const rows = itens.map(({ p, x, recebe }) => li(href(p.id), p.name, recebe ? `Usa por ${x.kind_label.toLowerCase()} · ${x.area_label} · até ${x.end}` : `Cedido a ${x.lessee_name} · ${x.kind_label.toLowerCase()} até ${x.end}`,
      `<span class="ri-pill ${x.status === 'rascunho' ? 'is-warn' : x.status === 'emitido' ? 'is-info' : PILL[x.state]}">${esc(x.status === 'rascunho' ? 'Rascunho' : x.status === 'emitido' ? 'Falta assinar' : x.state_label)}</span>`))
      .concat(cond.map((p) => li(href(p.id), p.name, `Em condomínio · ${(p.owners.find((o) => o.client_id === c.id) || {}).share_label || ''} do imóvel`, '')));
    return `<section class="ri-bl"><h4>Imóveis por contrato</h4>${rows.join('')}</section>`;
  };

  return { blocos, acao, doCliente };
})();
