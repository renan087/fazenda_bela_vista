/* SiSGeo · registro do imóvel no INCRA (SIGEF), na aba Restrições.
   Não entra na contagem de restrições. O servidor guarda a consulta com a análise; o site do INCRA só é consultado
   quando ainda não há nada guardado. Os grupos (dono, imóveis, divisa) também vêm do servidor.

   SisgeoSigef.criar({ post, copia, toast }) devolve:
     guarda(geometry, dados)  registro que veio com a análise guardada
     mostra(el, geometry)     desenha o bloco na aba
     nome(geometry)           nome do imóvel que cobre a área, ou vazio */
(() => {
  const esc = (t) => String(t ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const num = (n, d) => Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: d, maximumFractionDigits: d });
  const ha = (n) => `${num(n, 2)} ha`;
  const pct = (n) => `${num(Math.min(100, n), Number(n) >= 99.95 ? 0 : 1)}%`;
  const dia = (d) => (/^\d{4}-\d{2}-\d{2}$/.test(d || '') ? d.split('-').reverse().join('/') : '');
  const svg = (d, w = 16, sw = 2) => `<svg width="${w}" height="${w}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${sw}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${d}</svg>`;
  const IC = {
    copia: svg('<rect x="9" y="9" width="11" height="11" rx="2.5"/><path d="M5 15V6.5A2.5 2.5 0 0 1 7.5 4H15"/>', 18),
    ok: svg('<path d="M20 6 9 17l-5-5"/>', 18, 2.6),
    abre: svg('<path d="M14 4h6v6M20 4l-9 9M18 14v5H5V6h5"/>', 16, 1.8),
    chev: svg('<path d="m6 9 6 6 6-6"/>'),
    redo: svg('<path d="M20 11a8 8 0 1 0-2.3 6.3"/><path d="M20 4v7h-7"/>'),
    doc: svg('<path d="M6 3h8l4 4v14H6z"/><path d="M14 3v4h4M9 12h6M9 16h6"/>', 20),
  };
  const PRIMEIROS = 4;
  const nomeDe = (g) => g.nome || 'Imóvel sem nome';

  const link = (p) => (/^https:\/\/sigef\.incra\.gov\.br\//.test(p.sigef_url || '') ? p.sigef_url : '');
  const campo = (rotulo, valor, aviso) => (valor
    ? `<div class="sg-f"><div><small>${rotulo}</small><b>${esc(valor)}</b></div><button type="button" class="sg-cp" data-sg-copia="${esc(valor)}" data-sg-aviso="${aviso}" aria-label="Copiar ${rotulo.toLowerCase()} ${esc(valor)}">${IC.copia}</button></div>` : '');

  const dados = (g) => {
    const cns = g.cns.join(', ');
    let h = campo('Código do imóvel no INCRA', g.codigo, 'Código do imóvel copiado.');
    if (g.parcelas.length === 1) {
      const p = g.parcelas[0];
      const datas = [['Certificada em', dia(p.data_aprovacao)], ['Registrada em', dia(p.data_registro)]].filter(([, d]) => d);
      h += campo('Matrícula', p.registro_matricula, 'Matrícula copiada.') + campo('Código do cartório (CNS)', cns, 'Código do cartório copiado.');
      if (datas.length) h += `<div class="sg-dt">${datas.map(([r, d]) => `<div><small>${r}</small><b>${d}</b></div>`).join('')}</div>`;
      if (link(p)) h += `<a class="sg-lk" href="${esc(link(p))}" target="_blank" rel="noopener noreferrer">${IC.abre}Abrir no site do SIGEF</a>`;
      return h;
    }
    h += campo('Código do cartório (CNS)', cns, 'Código do cartório copiado.');
    return h + g.parcelas.map((p, i) => {
      const nome = p.parte || `Parte ${i + 1}`;
      const miolo = `<span class="n">${esc(nome)}${p.registro_matricula ? `<small>Matrícula ${esc(p.registro_matricula)}</small>` : ''}</span><b>${ha(p.sobreposicao_ha)}</b>`;
      return link(p) ? `<a class="sg-gl" href="${esc(link(p))}" target="_blank" rel="noopener noreferrer" aria-label="${esc(nome)}, ${ha(p.sobreposicao_ha)}: abrir no site do SIGEF">${miolo}${IC.abre}</a>` : `<div class="sg-gl">${miolo}</div>`;
    }).join('');
  };

  const abreFecha = (id, aberto, cabeca, corpo) => `<div class="sg-it"><button type="button" class="sg-ab" aria-expanded="${aberto}" data-sg-abre="${esc(id)}">${cabeca}${IC.chev}</button><div class="sg-co"><div>${corpo}</div></div></div>`;
  const linha = (g, ui) => {
    const n = g.parcelas.length;
    const sub = [n > 1 ? `${n} partes` : '', g.situacao].filter(Boolean).join(' · ');
    return abreFecha(g.k, ui.abertos.has(g.k), `<span class="n">${esc(nomeDe(g))}<small>${esc(sub)}</small></span><span class="v">${ha(g.ha)}<small>${pct(g.pct)} da área</small></span>`, dados(g));
  };

  const NOTA = '<p class="sg-nt">Consulta indicativa no SIGEF, do INCRA. O código do imóvel é o que aparece no CCIR. Confirme no CCIR e na matrícula.</p>';
  const VAZIO = `<div class="sg-vz"><span>${IC.doc}</span><div><b>Nenhum imóvel certificado nesta área</b><small>Só aparecem no SIGEF os imóveis com medição certificada pelo INCRA. Isto não é uma restrição.</small></div></div>`;

  const monta = (d, ui) => {
    const { dono, imoveis, divisa } = d.grupos;
    const quando = d.consulted_at ? `<p class="sg-nt">Consultado no INCRA em ${new Date(d.consulted_at).toLocaleDateString('pt-BR')}.</p>` : '';
    let h = '';
    if (dono) {
      const p = dono.parcelas;
      const sub = [p.length > 1 ? `${p.length} partes` : p[0].parte, `${ha(dono.cert)} certificados`].filter(Boolean).join(' · ');
      const st = dono.situacao;
      h += `<div class="sg-cd"><div class="sg-h"><div><b>${esc(nomeDe(dono))}</b><small>${esc(sub)}</small></div>${st ? `<span class="sg-tg${st === 'Registrada' ? ' is-ok' : ''}">${esc(st)}</span>` : ''}</div>`
        + (dono.cert && dono.ha / dono.cert < 0.7 ? '<p class="sg-mi">Este imóvel é maior que a área analisada.</p>' : '') + `${dados(dono)}</div>`;
    } else if (imoveis.length) {
      const n = imoveis.length;
      h += `<div class="sg-av">${IC.doc}<div><b>${n === 1 ? '1 imóvel dentro desta área' : `${n} imóveis dentro desta área`}</b>${n === 1 ? 'Ele cobre só uma parte da área. Confira se é o seu antes de copiar.' : 'Cada um tem o seu código e a sua matrícula. Confira qual é o seu antes de copiar.'}</div></div>`;
    } else h += VAZIO;
    if (imoveis.length) {
      const lista = ui.todos ? imoveis : imoveis.slice(0, PRIMEIROS);
      const resto = imoveis.length - lista.length;
      if (dono) h += `<p class="sg-sb">${imoveis.length === 1 ? 'Outro imóvel dentro desta área' : 'Outros imóveis dentro desta área'}</p>`;
      h += `<div class="sg-ls">${lista.map((g) => linha(g, ui)).join('')}${resto ? `<button type="button" class="sg-mais" data-sg-todos>${resto === 1 ? 'Mostrar mais 1' : `Mostrar os outros ${resto}`}</button>` : ''}</div>`;
    }
    if (divisa.length) {
      const corpo = `${divisa.map((g) => `<div class="sg-dv"><span>${esc(nomeDe(g))}</span><b>${ha(g.ha)}</b></div>`).join('')}<p class="sg-nt">${divisa.length === 1 ? 'É outro imóvel' : 'São outros imóveis'}. Uma sobra pequena assim costuma ser diferença de medição na cerca.</p>`;
      h += `<div class="sg-ls">${abreFecha('divisa', ui.abertos.has('divisa'), `<span class="n">${divisa.length === 1 ? '1 vizinho encosta na divisa' : `${divisa.length} vizinhos encostam na divisa`}</span>`, corpo)}</div>`;
    }
    if (d.incompleto) h += '<p class="sg-nt is-al">Há imóveis demais nesta área e a lista não veio completa. Analise uma área menor para ver todos.</p>';
    return { h: h + (dono || imoveis.length ? NOTA : '') + quando, lado: dono || imoveis.length ? `${pct(dono && !imoveis.length ? dono.pct : d.area_certificada_coberta_pct)} da área` : '' };
  };

  const vale = (d) => !!(d && d.available && d.grupos);

  const criar = ({ post, copia, toast }) => {
    let atual = null;
    let alvo = null;
    const novo = (chave) => ({ chave, dados: null, buscando: null, falhou: false, ui: { abertos: new Set(), todos: false } });

    const desenha = () => {
      if (!alvo || !alvo.isConnected || !atual) return;
      const { dados: d, buscando, falhou, ui } = atual;
      let lado = '';
      let corpo;
      if (d) ({ h: corpo, lado } = monta(d, ui));
      else if (falhou) {
        lado = buscando ? '' : 'Sem resposta';
        corpo = `<div class="sg-cd"><b class="sg-er">O site do INCRA não respondeu agora</b><small class="sg-er">As outras consultas não foram afetadas. Tente de novo em alguns minutos.</small><button type="button" class="sg-lk" data-sg-redo aria-disabled="${!!buscando}">${buscando ? '<span class="aa-spin" aria-hidden="true"></span>Consultando…' : `${IC.redo}Consultar de novo`}</button></div>`;
      } else corpo = '<div class="sg-cd sg-ld"><span class="aa-spin" aria-hidden="true"></span>Consultando o INCRA…</div>';
      alvo.innerHTML = `<div class="aa-sec">Registro no INCRA<span>${esc(lado)}</span></div><div role="status" class="sg-sr">${d ? 'Registro no INCRA consultado.' : ''}</div>${corpo}`;
    };

    const prepara = (geometry) => {
      const chave = JSON.stringify(geometry);
      if (!atual || atual.chave !== chave) atual = novo(chave);
      atual.geometry = geometry;
      return atual;
    };

    const consulta = async (meu) => {
      let d = null;
      try { d = await post('/sisgeo/sigef', { geometry: meu.chave }); } catch { /* vira "sem resposta" */ }
      meu.buscando = null;
      if (vale(d)) { meu.dados = d; meu.falhou = false; } else meu.falhou = true;
      if (atual !== meu) return; // trocou de área enquanto esperava
      const foco = alvo && alvo.contains(document.activeElement);
      desenha();
      const b = foco && alvo.querySelector('button');
      if (b) b.focus({ preventScroll: true });
    };
    const busca = (meu) => {
      if (!meu.buscando) { meu.buscando = consulta(meu); desenha(); }
      return meu.buscando;
    };

    const toca = async (e) => {
      const b = e.target.closest('button');
      if (!b || !atual) return;
      const { ui } = atual;
      if (b.dataset.sgAbre) {
        const id = b.dataset.sgAbre;
        const abrir = !ui.abertos.has(id);
        if (abrir) ui.abertos.add(id); else ui.abertos.delete(id);
        b.setAttribute('aria-expanded', String(abrir));
      } else if ('sgTodos' in b.dataset) {
        ui.todos = true;
        desenha();
        const prox = alvo.querySelectorAll('.sg-ls .sg-ab')[PRIMEIROS];
        if (prox) prox.focus({ preventScroll: true });
      } else if ('sgRedo' in b.dataset) busca(atual);
      else if (b.dataset.sgCopia) {
        if (!await copia(b.dataset.sgCopia)) { toast(`Não consegui copiar. Anote: ${b.dataset.sgCopia}`); return; }
        toast(b.dataset.sgAviso, 'ok');
        b.classList.add('is-ok');
        b.innerHTML = IC.ok;
        clearTimeout(b._t);
        b._t = setTimeout(() => { b.classList.remove('is-ok'); b.innerHTML = IC.copia; }, 1800);
      }
    };

    return {
      guarda(geometry, dados) { if (vale(dados)) prepara(geometry).dados = dados; },
      mostra(el, geometry) {
        const meu = prepara(geometry);
        alvo = el;
        el.classList.add('sg');
        el.addEventListener('click', toca);
        desenha();
        if (!meu.dados && !meu.falhou) busca(meu);
      },
      async nome(geometry) {
        const meu = prepara(geometry);
        if (!meu.dados) await busca(meu);
        return meu.dados ? meu.dados.grupos.nome : '';
      },
    };
  };

  window.SisgeoSigef = { criar, monta };
})();
