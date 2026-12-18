/* SiSGeo · janelas de documentos e consultas: CCIR, CAF, embargos e certidão do IBAMA (prefixo ct-)
   Uso: SisgeoCertidoes.abrir('ccir'|'caf'|'emb'|'cne', contexto) e SisgeoCertidoes.resumo(tipo, item, dados) para a linha da ficha. */
(() => {
  const MAX = 10 * 1024 * 1024;
  const reduce = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const num = (v) => String(v || '').replace(/\D+/g, '');
  // CIB: letras e números, sem pontuação (o antigo NIRF tinha só 8 números)
  const cibOk = (v) => { const c = String(v || '').toUpperCase().replace(/[^0-9A-Z]/g, ''); return c.length >= 8 && c.length <= 14; };
  const P = {
    x: 'm6 6 12 12M18 6 6 18', ok: 'M5 12l5 5 9-11', vai: 'm9 6 6 6-6 6', sobe: 'M12 16V4M7 9l5-5 5 5M4 20h16', desce: 'M12 4v12M7 11l5 5 5-5M4 20h16',
    fora: 'M14 4h6v6M20 4l-9 9M18 14v6H4V6h6', alerta: 'M12 4 2.8 20h18.4zM12 10v4M12 17h.01', raio: 'M13 3 5 13.5h6L10 21l8.5-11H12.5z', copia: 'M9 9h10v10H9zM5 15V5h10', lixo: 'M4 7h16M9 7V4h6v3M6 7l1 13h10l1-13M10 11v5M14 11v5',
  };
  const ic = (k, s = 18, w = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  const rosa = (w) => `<svg class="ct-gl" width="${w}" height="${w}" viewBox="-100 -100 200 200" fill="none" stroke="currentColor" stroke-width=".55" aria-hidden="true">${[30, 52].map((ry) => Array.from({ length: 15 }, (_, i) => `<ellipse rx="96" ry="${ry}" transform="rotate(${i * 12})"/>`).join('')).join('')}</svg>`;
  const SELO = 'M97.6 50.0L96.8 51.5L94.9 52.9L93.0 54.2L92.0 55.5L92.6 57.0L94.1 58.8L95.6 60.6L96.0 62.3L94.8 63.6L92.6 64.5L90.4 65.2L89.2 66.2L89.3 67.8L90.4 69.9L91.3 72.1L91.2 73.8L89.8 74.7L87.4 75.0L85.1 75.1L83.6 75.8L83.4 77.4L83.8 79.7L84.2 82.0L83.7 83.7L82.0 84.2L79.7 83.8L77.4 83.4L75.8 83.6L75.1 85.1L75.0 87.4L74.7 89.8L73.8 91.2L72.1 91.3L69.9 90.4L67.8 89.3L66.2 89.2L65.2 90.4L64.5 92.6L63.6 94.8L62.3 96.0L60.6 95.6L58.8 94.1L57.0 92.6L55.5 92.0L54.2 93.0L52.9 94.9L51.5 96.8L50.0 97.6L48.5 96.8L47.1 94.9L45.8 93.0L44.5 92.0L43.0 92.6L41.2 94.1L39.4 95.6L37.7 96.0L36.4 94.8L35.5 92.6L34.8 90.4L33.8 89.2L32.2 89.3L30.1 90.4L27.9 91.3L26.2 91.2L25.3 89.8L25.0 87.4L24.9 85.1L24.2 83.6L22.6 83.4L20.3 83.8L18.0 84.2L16.3 83.7L15.8 82.0L16.2 79.7L16.6 77.4L16.4 75.8L14.9 75.1L12.6 75.0L10.2 74.7L8.8 73.8L8.7 72.1L9.6 69.9L10.7 67.8L10.8 66.2L9.6 65.2L7.4 64.5L5.2 63.6L4.0 62.3L4.4 60.6L5.9 58.8L7.4 57.0L8.0 55.5L7.0 54.2L5.1 52.9L3.2 51.5L2.4 50.0L3.2 48.5L5.1 47.1L7.0 45.8L8.0 44.5L7.4 43.0L5.9 41.2L4.4 39.4L4.0 37.7L5.2 36.4L7.4 35.5L9.6 34.8L10.8 33.8L10.7 32.2L9.6 30.1L8.7 27.9L8.8 26.2L10.2 25.3L12.6 25.0L14.9 24.9L16.4 24.2L16.6 22.6L16.2 20.3L15.8 18.0L16.3 16.3L18.0 15.8L20.3 16.2L22.6 16.6L24.2 16.4L24.9 14.9L25.0 12.6L25.3 10.2L26.2 8.8L27.9 8.7L30.1 9.6L32.2 10.7L33.8 10.8L34.8 9.6L35.5 7.4L36.4 5.2L37.7 4.0L39.4 4.4L41.2 5.9L43.0 7.4L44.5 8.0L45.8 7.0L47.1 5.1L48.5 3.2L50.0 2.4L51.5 3.2L52.9 5.1L54.2 7.0L55.5 8.0L57.0 7.4L58.8 5.9L60.6 4.4L62.3 4.0L63.6 5.2L64.5 7.4L65.2 9.6L66.2 10.8L67.8 10.7L69.9 9.6L72.1 8.7L73.8 8.8L74.7 10.2L75.0 12.6L75.1 14.9L75.8 16.4L77.4 16.6L79.7 16.2L82.0 15.8L83.7 16.3L84.2 18.0L83.8 20.3L83.4 22.6L83.6 24.2L85.1 24.9L87.4 25.0L89.8 25.3L91.2 26.2L91.3 27.9L90.4 30.1L89.3 32.2L89.2 33.8L90.4 34.8L92.6 35.5L94.8 36.4L96.0 37.7L95.6 39.4L94.1 41.2L92.6 43.0L92.0 44.5L93.0 45.8L94.9 47.1L96.8 48.5Z';
  const selo = (ruim) => `<div class="ct-sl${ruim ? ' is-ruim' : ''}"><svg width="82" height="82" viewBox="0 0 100 100" aria-hidden="true"><path d="${SELO}" fill="currentColor"/><circle cx="50" cy="50" r="36" fill="none" stroke="#fff" stroke-opacity=".55" stroke-width="1.5"/></svg><span>${ic(ruim ? 'alerta' : 'ok', 30, 2.6)}</span></div>`;
  const folha = (d) => `<svg class="ct-fo" viewBox="0 0 76 92" fill="none" stroke="currentColor" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true"><path class="ct-fo-p" d="M8 2h40l20 20v62a6 6 0 0 1-6 6H8a6 6 0 0 1-6-6V8a6 6 0 0 1 6-6z"/><path d="M48 2v20h20"/><path d="${d}"/></svg>`;

  // ------------------------------------------------------------ datas e leitura dos resultados
  // As consultas chegam com a hora de Londres (UTC); aqui vira o dia certo no aparelho.
  const dia = (v) => {
    const m = String(v || '').match(/^(\d{2})\/(\d{2})\/(\d{4})(?:\s+(\d{2}):(\d{2}))?/);
    if (!m) return '';
    if (!m[4]) return m[0];
    return new Date(Date.UTC(+m[3], +m[2] - 1, +m[1], +m[4], +m[5])).toLocaleDateString('pt-BR');
  };
  const vencido = (v) => {
    const m = String(v || '').match(/^(\d{2})\/(\d{2})\/(\d{4})/);
    return !!m && new Date(+m[3], +m[2] - 1, +m[1], 23, 59, 59) < new Date();
  };
  const leCaf = (c) => {
    const x = c && c.caf;
    if (!x) return null;
    if (x.status === 'nao_pronaf') return { tem: false, naoPronaf: true, ruim: false, selo: 'Não é Pronaf', titulo: 'Não é público do Pronaf', dia: dia(x.consulted_at), x };
    if (x.status === 'nao_encontrado') return { tem: false, ruim: true, selo: 'Sem cadastro', titulo: 'Sem cadastro no CAF', dia: dia(x.consulted_at), x };
    if (x.status !== 'encontrado') return null;
    const sit = String(x.situacao || '').trim();
    const ativo = /\bATIV[OA]\b/i.test(sit) || sit.toLowerCase() === 'guardado';
    const velho = vencido(x.data_validade);
    const nome = sit ? sit.charAt(0).toUpperCase() + sit.slice(1).toLowerCase() : 'Encontrado';
    return { tem: true, ruim: !ativo || velho, selo: velho ? 'Vencido' : nome, titulo: velho ? 'Cadastro vencido' : sit.toLowerCase() === 'guardado' ? 'Extrato CAF guardado' : `Cadastro ${nome.toLowerCase()}`, dia: dia(x.consulted_at), x };
  };
  const leCne = (c) => {
    const x = c && c.ibama_cne;
    if (!x || x.status === 'nao_emitida') return null;
    const quando = dia(x.consulted_at);
    // PDF guardado à mão: vale como lido quando o leitor extraiu Nada Consta ou constatou embargo
    const msg = String(x.mensagem || '');
    if (x.manual_upload && !/nada consta|constam? embargo/i.test(msg) && x.status !== 'positiva') return { lida: false, ruim: false, selo: 'Guardada', titulo: 'Certidão guardada', dia: quando, x };
    const negativa = x.status === 'negativa';
    const velha = vencido(x.validade_data);
    return { lida: true, ruim: !negativa || velha, negativa, velha, selo: !negativa ? 'Com embargo' : velha ? 'Vencida' : 'Negativa', titulo: !negativa ? 'Consta embargo' : velha ? 'Certidão vencida' : 'Certidão negativa', dia: quando, x };
  };
  const leCnd = (c) => {
    const x = c && c.cnd_cpf;
    if (!x) return null;
    const quando = dia(x.consulted_at);
    const velha = vencido(x.validade_data);
    if (x.manual_upload && !x.validade_data && x.situacao === 'Guardada') {
      return { lida: false, ruim: false, negativa: true, velha: false, selo: 'Guardada', titulo: 'CND Federal guardada', dia: quando, x };
    }
    const ok = x.status === 'negativa' || x.status === 'positiva_com_efeitos';
    const selo = !ok ? 'Com pendência' : velha ? 'Vencida' : x.status === 'positiva_com_efeitos' ? 'Positiva c/ efeitos' : 'Negativa';
    const titulo = !ok ? 'Constam pendências' : velha ? 'Certidão vencida' : x.status === 'positiva_com_efeitos' ? 'Positiva com efeitos de negativa' : 'Certidão negativa';
    return { lida: true, ruim: !ok || velha, negativa: ok, velha, selo, titulo, dia: quando, x };
  };
  const vistos = {}; // consulta de embargos desta visita, por cliente
  const plural = (n) => `${n} ${n === 1 ? 'embargo' : 'embargos'}`;

  // Emissão do CCIR só vale para o código do imóvel que está no cadastro agora (trocado o código, a antiga sai de cena).
  const emCcir = (item) => {
    const e = item.ccir_emissao;
    return e && num(e.codigo_imovel) === num(item.ccir_number) ? e : null;
  };

  // "dd/mm/aaaa hh:mm" → número para comparar o que é mais novo
  const quando = (v) => { const m = String(v || '').match(/^(\d{2})\/(\d{2})\/(\d{4})(?:\s+(\d{2}):(\d{2}))?/); return m ? +`${m[3]}${m[2]}${m[1]}${m[4] || '00'}${m[5] || '00'}` : 0; };
  // código do imóvel no INCRA com pontuação: 000.000.000.000-0
  const fc = (v) => { const d = num(v); return d.length === 13 ? `${d.slice(0, 3)}.${d.slice(3, 6)}.${d.slice(6, 9)}.${d.slice(9, 12)}-${d[12]}` : String(v || ''); };
  // PDF do CCIR guardado é de outro código que não o do cadastro agora?
  const outroCcir = (item) => { const d = item.ccir_doc; return !!(d && num(d.doc_number) && num(item.ccir_number) && num(d.doc_number) !== num(item.ccir_number)); };
  // Emissão em aberto que deve aparecer: sem PDF guardado, PDF de outro código ou emissão mais nova que o PDF
  const ccirNova = (item, e) => { const d = item.ccir_doc; return !d || outroCcir(item) || quando(e.consulted_at) > quando(d.uploaded_at); };
  const ccirAberta = (item) => { const e = emCcir(item); return e && !e.pago && !e.codigo_lido && ccirNova(item, e) ? e : null; };
  // O INCRA devolveu o CCIR de outro imóvel na última emissão (foi cobrada; o PDF fica para baixar)
  const ccirErrado = (item) => { const e = emCcir(item); return e && e.codigo_lido && ccirNova(item, e) ? e : null; };

  // Linha da ficha: { texto, selo, cor, parada }
  const resumo = (k, item, dados) => {
    const doc = num(item.document);
    if (k === 'ccir') {
      const d = item.ccir_doc;
      const er = ccirErrado(item);
      if (er) return { texto: `O INCRA devolveu o CCIR do código ${er.codigo_lido}`, selo: 'Outro imóvel', cor: 'is-warn' };
      const em = ccirAberta(item);
      if (em) return { texto: em.vencimento ? `Boleto vence em ${em.vencimento}` : 'Pague o boleto e emita de novo', selo: 'Taxa em aberto', cor: 'is-warn' };
      if (d && outroCcir(item)) return { texto: `O PDF é do código ${fc(d.doc_number)}`, selo: 'Outro código', cor: 'is-warn' };
      if (d) return { texto: `PDF guardado em ${dia(d.uploaded_at)}`, selo: d.year_ref || 'Guardado', cor: 'is-ok' };
      return { texto: 'Ainda não guardado' };
    }
    if (k === 'cnd_itr') {
      const d = item.cnd_itr_doc;
      if (!d) return { texto: 'Ainda não guardada' };
      const velha = vencido(d.year_ref);
      return { texto: d.year_ref ? `${velha ? 'Valeu' : 'Vale'} até ${d.year_ref}` : `PDF guardado em ${dia(d.uploaded_at)}`, selo: velha ? 'Vencida' : 'Guardada', cor: velha ? 'is-warn' : '' };
    }
    if (k === 'caf') {
      const r = leCaf(item);
      if (r && r.naoPronaf) return { texto: 'Marcado como não público do Pronaf', selo: 'Não é Pronaf', cor: 'is-ok' };
      if (r) return { texto: r.tem && r.x.data_validade ? `${vencido(r.x.data_validade) ? 'Valeu' : 'Vale'} até ${r.x.data_validade}` : `Guardado em ${r.dia}`, selo: r.selo, cor: r.ruim ? 'is-warn' : 'is-ok' };
      if (doc.length === 14) return { texto: 'Só para pessoa física', parada: true };
      if (!doc) return { texto: 'Cadastre o CPF para consultar', editar: true };
      return { texto: 'Ainda não consultado' };
    }
    if (k === 'cnd_cpf') {
      const r = leCnd(item);
      if (r) return { texto: r.x.validade_data ? `${r.velha ? 'Valeu' : 'Vale'} até ${r.x.validade_data}` : `PDF guardado em ${r.dia}`, selo: r.selo, cor: r.lida && !r.negativa ? 'is-err' : r.velha ? 'is-warn' : 'is-ok' };
      if (doc.length === 14) return { texto: 'Só para pessoa física', parada: true };
      if (!doc) return { texto: 'Cadastre o CPF para emitir', editar: true };
      return { texto: 'Ainda não emitida' };
    }
    if (!doc) return { texto: 'Cadastre o CPF ou CNPJ para consultar', editar: true };
    if (k === 'emb') {
      const r = vistos[item.id];
      if (r) return { texto: `Consultado em ${dia(r.consulted_at)}`, selo: r.total ? plural(r.total) : 'Nada consta', cor: r.total ? 'is-err' : 'is-ok' };
      const cne = leCne(item);
      if (cne && cne.lida) {
        const ref = cne.x.emissao_data || cne.dia;
        return {
          texto: `Da certidão do IBAMA · ${ref}`,
          selo: cne.negativa ? (cne.velha ? 'Vencida' : 'Nada consta') : 'Com embargo',
          cor: !cne.negativa ? 'is-err' : cne.velha ? 'is-warn' : 'is-ok',
        };
      }
      return { texto: 'Consulta na hora, pelo CPF ou CNPJ' };
    }
    const r = leCne(item);
    if (!r) return { texto: 'Ainda não emitida' };
    return { texto: r.lida && r.x.validade_data ? `${r.velha ? 'Valeu' : 'Vale'} até ${r.x.validade_data}` : `PDF guardado em ${r.dia}`, selo: r.selo, cor: r.lida && !r.negativa ? 'is-err' : r.velha ? 'is-warn' : 'is-ok' };
  };

  // Situação para a página de clientes: { st: ok | vence | falta | livre, selo, ruim, editar }; null quando não se aplica
  const PERTO = 30; // dias
  const estado = (k, item, dados) => {
    const r = resumo(k, item, dados);
    if (r.parada) return null;
    if (k === 'emb') { // consulta livre, na hora: só embargo encontrado pede atenção
      if (r.cor === 'is-err') return { st: 'falta', selo: r.selo, ruim: true };
      return r.cor === 'is-ok' ? { st: 'ok', selo: r.selo } : { st: r.editar ? 'falta' : 'livre', selo: r.editar ? 'Falta o CPF' : 'Consultar', editar: r.editar };
    }
    if (!r.selo) return { st: 'falta', selo: r.editar ? 'Falta o CPF' : 'Falta', editar: r.editar };
    if (r.cor === 'is-err' || r.cor === 'is-warn') return { st: 'falta', selo: r.selo, ruim: true };
    const ate = { caf: item.caf && item.caf.data_validade, cnd_cpf: item.cnd_cpf && item.cnd_cpf.validade_data, cnd_itr: item.cnd_itr_doc && item.cnd_itr_doc.year_ref }[k];
    const m = String(ate || '').match(/^(\d{2})\/(\d{2})\/(\d{4})/);
    if (!m) return { st: 'ok', selo: r.selo };
    const faltam = (new Date(+m[3], +m[2] - 1, +m[1], 23, 59, 59) - new Date()) / 864e5;
    return faltam <= PERTO ? { st: 'vence', selo: `Vence ${m[1]}/${m[2]}` } : { st: 'ok', selo: `Até ${m[0]}` };
  };

  // ------------------------------------------------------------ peças da janela
  const linha = (a, b, copiar) => (b ? `<div class="ct-fx"><span>${esc(a)}</span><div><b title="${esc(b)}">${esc(b)}</b>${copiar ? `<button type="button" class="ct-cp" data-ct-copia="${esc(b)}" aria-label="Copiar ${esc(a)}" title="Copiar">${ic('copia', 15)}</button>` : ''}</div></div>` : '');
  const campo = (a, b) => `<span>${esc(a)}</span><b>${esc(b || '—')}</b>`;
  const vazio = (a, w) => `<span>${esc(a)}</span><i style="width:${w}px"></i>`;
  const certo = (t, d, fatos, ruim) => `<div class="ct-tr"><div class="ct-rs${ruim ? ' is-ruim' : ''}"><span class="ct-bo">${ic(ruim ? 'alerta' : 'ok', 24, 2.4)}</span><div><b tabindex="-1" data-ct-res>${esc(t)}</b><span>${esc(d)}</span></div></div>${fatos}</div>`;
  const bloco = (h) => (h ? `<div class="ct-fa">${h}</div>` : '');
  const aviso = (t, d) => `<div class="ct-av" role="alert">${ic('alerta', 20)}<div><b>${esc(t)}</b>${esc(d)}</div></div>`;
  const fechar = '<button type="button" class="ct-b" data-ct-x>Fechar</button>';
  const baixar = (url, t) => `<a class="ct-b is-p" href="${url}" download>${ic('desce', 17)}${t}</a>`;

  let aberta = null;

  function abrir(tipo, ctx) {
    if (aberta) aberta.fechar(true);
    const item = ctx.item;
    const dados = ctx.dados;
    const doc = num(item.document);
    const docNome = doc.length === 14 ? 'CNPJ' : 'CPF';
    const volta = document.activeElement;
    const st = { k: tipo, refaz: false, carr: false, guarda: '', erro: null, erroArq: '', aut: false, via: 's', nasc: item.birth_date || '', viva: true };
    const raiz = document.createElement('div');
    raiz.className = 'ct';
    raiz.dataset.solta = '';
    raiz.innerHTML = `<div class="ct-fd" data-ct-fora></div><section class="ct-mo" role="dialog" aria-modal="true" aria-labelledby="ct-t" aria-describedby="ct-d">
      <div class="ct-vt no-dark">${rosa(420)}<div class="ct-pa" data-ct-papel></div><div class="ct-vl" role="status" data-ct-leg></div></div>
      <div class="ct-dr"><div class="ct-mh"><div><h2 id="ct-t" tabindex="-1" data-ct-t></h2><p id="ct-d" data-ct-d></p></div><button type="button" class="ct-x" aria-label="Fechar" data-ct-x>${ic('x', 18)}</button></div>
        <div class="ct-mb sf-scroll" data-ct-corpo></div><div class="ct-mf" data-ct-pe></div><div class="ct-so" data-ct-so aria-hidden="true"></div></div>
      <input type="file" accept="application/pdf,.pdf" hidden aria-label="Escolher o PDF" data-ct-arq></section>`;
    const $ = (s) => raiz.querySelector(s);
    const caixa = $('.ct-mo');

    const tem = () => (st.refaz ? null : { ccir: () => item.ccir_doc, cnd_itr: () => item.cnd_itr_doc, caf: () => leCaf(item), cnd_cpf: () => leCnd(item), emb: () => vistos[item.id], cne: () => leCne(item) }[st.k]());
    const cliente = campo('Cliente', item.name) + campo(docNome, item.document_label);
    const ccirCod = item.ccir_number || '';
    const cibCod = item.itr_number || '';
    const largo = () => matchMedia('(min-width: 640px)').matches;

    const passos = (site, txt, curto) => `<div class="ct-tr is-passos"><div class="ct-ps"><i>1</i><div><h3>${curto || `Emita no site ${site}`}</h3><p>${esc(txt)}</p><button type="button" class="ct-b is-p" data-ct-site>${ic('fora', 16)}Abrir o site ${site}</button></div></div>
      <div class="ct-ps"><i>2</i><div><h3>${curto ? 'Guarde o PDF' : 'Guarde o PDF aqui'}</h3><button type="button" class="ct-dz" data-ct-escolhe${st.guarda ? ' disabled' : ''}>${st.guarda ? `<span class="ct-gira is-v" aria-hidden="true"></span><span><b>${esc(st.guarda)}</b><small>Guardando…</small></span>` : curto ? `${ic('sobe', 22)}<span>Escolher${largo() ? ' ou arrastar' : ''} o PDF</span>` : `${ic('sobe', 22)}<span>Escolher o PDF<small class="ct-so1">ou arraste o arquivo para cá</small><small class="ct-so2">Fica junto do cadastro</small></span>`}</button>${st.erroArq ? `<div class="ct-ea" role="alert">${ic('alerta', 17)}<span>${esc(st.erroArq)}</span></div>` : ''}</div></div></div>`;
    const autoriza = (t = 'O cliente autorizou esta consulta') => `<label class="ct-ck"><span>${t}</span><input type="checkbox" role="switch" data-ct-aut${st.aut ? ' checked' : ''}${st.carr ? ' disabled' : ''}></label>`;
    const acao = (t, trava) => `<button type="button" class="ct-b is-p" data-ct-vai${trava ? ' disabled' : ''}>${st.carr ? '<span class="ct-gira" aria-hidden="true"></span>Consultando…' : t}</button>`;
    const denovo = (t) => `<button type="button" class="ct-b" data-ct-refaz>${t}</button>`;

    const TELA = {
      ccir: () => {
        const d = tem();
        const custo = Number(dados.ccir_cost || 1);
        const saldo = Number(dados.credits_balance || 0);
        const daqui = !!dados.ccir_configured;
        const aberta = !st.refaz ? ccirAberta(item) : null; // taxa do INCRA em aberto: mostra o boleto
        const outro = !!d && outroCcir(item);
        const ult = emCcir(item); // última emissão feita com o código do cadastro
        const recebido = ult && ult.has_ccir && (!d || outro || ult.codigo_lido || !ult.pago)
          ? `<a class="ct-lk" href="/sisgeo/imoveis/${item.id}/ccir/recebido" download><span>${ult.codigo_lido ? `O INCRA devolveu o CCIR do código <b>${esc(ult.codigo_lido)}</b>. Baixar mesmo assim` : 'Baixar o <b>CCIR recebido</b> na emissão'}</span>${ic('desce', 17, 2)}</a>` : '';
        const cart = (v, i, t, dd, p) => `<button type="button" class="ct-ec${st.via === v ? ' is-on' : ''}" aria-pressed="${st.via === v}" data-ct-via="${v}"${st.carr ? ' disabled' : ''}>${ic(i, 22, 1.7)}<b>${t}</b><small>${dd}</small><span>${p}</span></button>`;
        const cred = (n) => `${n} ${n === 1 ? 'crédito' : 'créditos'}`;
        const falta = !ccirCod ? 'Preencha o código do imóvel no INCRA no cadastro do imóvel.' : '';
        const site = passos('do INCRA', ccirCod ? `O código do imóvel já vai copiado.${largo() ? ' Os outros dados ficam numa janelinha ao lado do site.' : ''}` : 'Com o CCIR preenchido no cadastro do imóvel, o código já vai copiado.');
        const corpo = () => (daqui ? `<div class="ct-es">${cart('s', 'fora', 'Emitir pelo site', 'Você emite e guarda o PDF aqui', 'Grátis')}${cart('a', 'raio', 'Emitir por aqui', 'O SiSGeo busca o CCIR para você', cred(custo))}</div>` : '')
          + (st.via === 's' || !daqui ? site
            : `<div class="ct-tr">${st.erro ? aviso(...st.erro) : falta ? aviso('Falta o código do imóvel', falta) : saldo < custo ? aviso('Faltam créditos para emitir por aqui', 'Pelo site do INCRA a emissão é gratuita.') : ''}<p class="ct-ex">Se a taxa do INCRA estiver em aberto, trazemos o boleto para pagar.</p><div class="ct-fa">${linha('Código do imóvel', ccirCod)}${linha('Seus créditos', String(saldo))}${saldo >= custo ? linha('Depois desta emissão', String(saldo - custo)) : ''}</div>${autoriza('O proprietário autorizou esta emissão')}</div>`);
        const errado = !st.refaz ? ccirErrado(item) : null;
        if (errado) {
          return {
            t: 'Certificado do INCRA', d: `CCIR do imóvel ${item.name}`,
            papel: ['CCIR', 'Cadastro do imóvel rural', campo('Imóvel', item.name) + campo('Código do imóvel', fc(ccirCod)), vazio('Ano', 54), campo('Recebido', 'Outro imóvel'), true],
            leg: `<b>CCIR de outro imóvel</b>Consultado em ${dia(errado.consulted_at)}`,
            corpo: certo('O INCRA devolveu o CCIR de outro imóvel', 'O certificado recebido não é do código do cadastro, por isso não entrou nos documentos. Confira o código e o município do imóvel.',
              bloco(linha('Código consultado', fc(errado.codigo_imovel), true) + linha('Código no CCIR recebido', errado.codigo_lido, true) + linha('Consultado em', dia(errado.consulted_at))), true) + recebido,
            pe: denovo('Emitir de novo') + fechar,
          };
        }
        if (aberta) {
          return {
            t: 'Certificado do INCRA', d: `CCIR do imóvel ${item.name}`,
            papel: ['CCIR', 'Cadastro do imóvel rural', campo('Imóvel', item.name) + campo('Código do imóvel', fc(ccirCod)), vazio('Ano', 54), campo('Taxa', 'Em aberto'), true],
            leg: `<b>Taxa em aberto</b>${aberta.vencimento ? `Vence em ${esc(aberta.vencimento)}` : `Consultado em ${dia(aberta.consulted_at)}`}`,
            corpo: certo('Taxa do INCRA em aberto', 'O CCIR só sai depois de pagar a taxa. Pague o boleto e emita de novo.',
              bloco(linha('Código do imóvel', fc(aberta.codigo_imovel), true) + linha('Valor a pagar', aberta.valor_total) + linha('Vence em', aberta.vencimento) + linha('Número do CCIR', aberta.numero_ccir, !!aberta.numero_ccir) + linha('Consultado em', dia(aberta.consulted_at))), true)
              + (aberta.has_boleto ? '' : '<div class="ct-tr"><p class="ct-ex">O INCRA não mandou o boleto desta vez. Emita pelo site do INCRA para pagar.</p></div>') + recebido,
            pe: denovo('Já paguei, emitir de novo') + (aberta.has_boleto ? baixar(`/sisgeo/imoveis/${item.id}/ccir/boleto`, 'Baixar boleto') : fechar),
          };
        }
        return {
          t: 'Certificado do INCRA', d: `CCIR do imóvel ${item.name}`,
          papel: ['CCIR', 'Cadastro do imóvel rural', campo('Imóvel', item.name) + campo('Código do imóvel', fc((d && d.doc_number) || ccirCod)) + campo('Área', item.has_geometry ? item.area_label : ''), vazio('Ano', 54), d && campo('Ano', d.year_ref || 'Veja no PDF'), outro],
          leg: d ? `<b>${outro ? 'PDF de outro código' : 'Guardado no cadastro'}</b>${dia(d.uploaded_at)}` : daqui ? 'Emissão no site do INCRA ou por aqui.' : 'Emissão gratuita no site do INCRA.',
          corpo: d ? certo(outro ? 'Este CCIR é de outro código' : 'CCIR guardado', outro ? `O PDF guardado é do código ${fc(d.doc_number)}, e o cadastro do imóvel está com ${fc(ccirCod)}. Emita de novo ou troque o PDF.` : 'O certificado está junto do cadastro do imóvel.',
              bloco(linha('Código no PDF', fc(d.doc_number || ccirCod), true) + (outro ? linha('Código no cadastro', fc(ccirCod), true) : '') + linha('Ano', d.year_ref) + linha('Guardado em', dia(d.uploaded_at))), outro) + recebido
            : corpo(),
          pe: d ? denovo(daqui ? 'Trocar / Emitir' : 'Trocar o PDF') + baixar(`/sisgeo/imoveis/${item.id}/ccir/pdf`, 'Baixar PDF') : fechar + (daqui && st.via === 'a' ? acao('Emitir CCIR', st.carr || !st.aut || !ccirCod || saldo < custo) : ''),
        };
      },
      cnd_itr: () => {
        const d = tem();
        const custoItr = Number(dados.itr_cost || 1);
        const saldoItr = Number(dados.credits_balance || 0);
        const daquiItr = !!dados.itr_configured;
        const cartI = (v, i, t, dd, p) => `<button type="button" class="ct-ec${st.via === v ? ' is-on' : ''}" aria-pressed="${st.via === v}" data-ct-via="${v}"${st.carr ? ' disabled' : ''}>${ic(i, 22, 1.7)}<b>${t}</b><small>${dd}</small><span>${p}</span></button>`;
        const siteItr = passos('da Receita Federal', cibCod ? `O número do imóvel na Receita (CIB) já vai copiado.${largo() ? ' Ele também fica numa janelinha ao lado do site.' : ''}` : 'Com o número do ITR (CIB) preenchido no cadastro do imóvel, ele já vai copiado.');
        const corpoItr = () => (daquiItr ? `<div class="ct-es">${cartI('s', 'fora', 'Emitir pelo site', 'Você emite e guarda o PDF aqui', 'Grátis')}${cartI('a', 'raio', 'Emitir por aqui', 'O SiSGeo busca a certidão para você', `${custoItr} ${custoItr === 1 ? 'crédito' : 'créditos'}`)}</div>` : '')
          + (st.via === 's' || !daquiItr ? siteItr
            : `<div class="ct-tr">${st.erro ? aviso(...st.erro) : !cibOk(cibCod) ? aviso('Falta o CIB do imóvel', 'Preencha o CIB no cadastro do imóvel.') : saldoItr < custoItr ? aviso('Faltam créditos para emitir por aqui', 'Pelo site da Receita a emissão é gratuita.') : ''}<div class="ct-fa">${linha('CIB do imóvel', cibCod)}${linha('Seus créditos', String(saldoItr))}${saldoItr >= custoItr ? linha('Depois desta emissão', String(saldoItr - custoItr)) : ''}</div>${autoriza('O proprietário autorizou esta emissão')}</div>`);
        const velha = !!(d && vencido(d.year_ref));
        return {
          t: 'Certidão do ITR', d: `Imposto da terra de ${item.name}`,
          papel: ['Certidão', 'Imposto da terra (ITR)', campo('Imóvel', item.name) + campo('CIB / NIRF', cibCod) + campo('Município', item.location), vazio('Vale até', 70), d && campo('Vale até', d.year_ref || 'Veja no PDF'), velha],
          leg: d ? `<b>${velha ? 'Certidão vencida' : 'Guardada no cadastro'}</b>${d.year_ref ? `${velha ? 'Valeu' : 'Vale'} até ${esc(d.year_ref)}` : dia(d.uploaded_at)}` : 'Emissão gratuita no site da Receita Federal.',
          corpo: d ? certo(velha ? 'Certidão vencida' : 'Certidão guardada', velha ? 'Emita uma nova no site da Receita Federal.' : 'Confira no PDF o resultado e a validade.', bloco(linha('CIB / NIRF', cibCod, true) + linha('Código de controle', d.doc_number || 'Veja no PDF', !!d.doc_number) + linha('Vale até', d.year_ref || 'Veja no PDF') + linha('Guardada em', dia(d.uploaded_at))), velha)
            : corpoItr(),
          pe: d ? denovo(daquiItr ? 'Trocar / Emitir' : 'Trocar o PDF') + baixar(`/sisgeo/imoveis/${item.id}/cnd-itr/pdf`, 'Baixar PDF') : fechar + (daquiItr && st.via === 'a' ? acao('Emitir certidão', st.carr || !st.aut || !cibOk(cibCod) || saldoItr < custoItr) : ''),
        };
      },
      caf: () => {
        const r = tem();
        const u = (r && r.x.ufpa) || {};
        const i = u.informacoes_ufpa || {};
        const gente = (u.composicao_familiar || []).map((m) => m.nome).filter(Boolean);
        const parado = !st.erro && st.fora;
        const daqui = !!dados.caf_configured;
        const custo = Number(dados.caf_cost || 1);
        const saldo = Number(dados.credits_balance || 0);
        const cart = (v, i2, t, p) => `<button type="button" class="ct-ec is-curto${st.via === v ? ' is-on' : ''}" aria-pressed="${st.via === v}" data-ct-via="${v}"${st.carr ? ' disabled' : ''}>${ic(i2, 22, 1.7)}<b>${t}</b><span>${p}</span></button>`;
        const fora = !!(r && r.naoPronaf);
        const salvo = leCaf(item);
        // Com CAF guardado a pergunta não aparece: desligar apagaria o documento.
        const publico = salvo && salvo.tem ? '' : `<label class="ct-ck"><span><b>É público do Pronaf?</b></span><input type="checkbox" role="switch" data-ct-publico${fora ? '' : ' checked'}${st.carr || st.guarda || st.salva ? ' disabled' : ''}></label>`;
        const corpoVazio = () => publico + (daqui ? `<div class="ct-es">${cart('s', 'fora', 'Guardar o PDF', 'Grátis')}${cart('a', 'raio', 'Consultar por aqui', `${custo} ${custo === 1 ? 'crédito' : 'créditos'}`)}</div>` : '')
          + (st.via === 's' || !daqui
            ? passos('do MDA', 'O CPF já vai copiado.', 'Emita o extrato')
            : `<div class="ct-tr">${st.erro ? aviso(...st.erro) : parado ? aviso('O serviço do governo está fora do ar', 'Não é problema no cadastro. Tente de novo daqui a pouco.') : saldo < custo ? aviso('Faltam créditos para consultar por aqui', 'Pelo site do MDA a consulta é gratuita.') : ''}<div class="ct-fa">${linha('Seus créditos', String(saldo))}${saldo >= custo ? linha('Depois desta consulta', String(saldo - custo)) : ''}</div>${autoriza()}</div>`);
        return {
          t: 'Agricultura familiar', d: item.name,
          papel: ['CAF', 'Agricultura familiar', cliente, vazio('Enquadramento', 96) + vazio('Vale até', 70), r && (r.naoPronaf ? campo('Situação', 'Não é público Pronaf') + campo('Marcado em', r.dia) : r.tem ? campo('Enquadramento', r.x.enquadramento_pronaf || 'Veja no PDF') + campo('Vale até', r.x.data_validade || 'Veja no PDF') : campo('Resultado', 'Sem cadastro') + campo('Consultado em', r.dia)), r && r.ruim],
          leg: r ? `<b>${esc(r.titulo)}</b>${r.naoPronaf ? `Marcado em ${r.dia}` : `Atualizado em ${r.dia}`}` : '',
          corpo: r ? (r.naoPronaf
            ? `${publico}<div class="ct-tr">${st.erro ? aviso(...st.erro) : ''}<p class="ct-ex">Este cliente não precisa de CAF.</p></div>`
            : certo(r.titulo, r.tem ? (r.ruim ? 'Confira com o cliente antes de usar este cadastro.' : `${item.name} está no cadastro da agricultura familiar.`) : `Não achamos inscrição com o CPF de ${item.name}.`,
              bloco(r.tem ? linha('Número', r.x.numero_ufpa || 'Veja no PDF', !!r.x.numero_ufpa) + linha('Enquadramento', r.x.enquadramento_pronaf || 'Veja no PDF') + linha('Vale até', r.x.data_validade || 'Veja no PDF') + linha('Atividade', u.atividade_principal) + linha('Município', i.municipio_uf) + linha('Uso da terra', i.condicao_posse) + linha('Família', gente.join(', ')) + linha('Atualizado em', r.dia)
                : linha('CPF', item.document_label, true) + linha('Consultado em', r.dia)), r.ruim))
            : corpoVazio(),
          pe: fora ? fechar : r ? `<button type="button" class="ct-b is-del" data-ct-del aria-label="Excluir o CAF">${ic('lixo', 17)}<span>Excluir</span></button>` + denovo('Trocar / Consultar') + (r.x.has_receipt ? baixar(`/sisgeo/clientes/${item.id}/caf/comprovante`, 'Baixar PDF') : fechar)
            : fechar + (daqui && st.via === 'a' ? acao('Consultar', st.carr || !st.aut || saldo < custo) : ''),
        };
      },
      emb: () => {
        const r = tem();
        const cne = !r && !st.refaz ? leCne(item) : null;
        const daCne = !!(cne && cne.lida);
        const ruim = r ? !!(r.total) : daCne ? !cne.negativa : false;
        const q = r ? dia(r.consulted_at) : daCne ? (cne.x.emissao_data || cne.dia) : '';
        const temRes = !!(r || daCne);
        const titulo = r
          ? (ruim ? `Consta${r.total === 1 ? '' : 'm'} ${plural(r.total)}` : 'Nada consta')
          : daCne ? (ruim ? 'Consta embargo na certidão' : 'Nada consta') : '';
        const desc = r
          ? (ruim ? 'Confira com o cliente antes de seguir com o laudo.' : `Nenhuma área embargada no nome de ${item.name}.`)
          : daCne ? (ruim ? 'A certidão do IBAMA anexada indica embargo.' : `Confirmado pela certidão do IBAMA guardada (${cne.x.validade_data ? `vale até ${cne.x.validade_data}` : q}).`) : '';
        const fatos = r
          ? (ruim ? (r.embargos || []).map((e) => bloco(linha('Termo', e.num_tad, true) + linha('Município', [e.municipio, e.uf].filter(Boolean).join(', ')) + linha('Área embargada', e.area_embargada_ha ? `${Number(e.area_embargada_ha).toLocaleString('pt-BR', { minimumFractionDigits: 2 })} ha` : '') + linha('Data', e.dat_embargo))).join('') : bloco(linha(docNome, item.document_label, true) + linha('Consultado em', q)))
          : daCne ? bloco(linha('Origem', 'Certidão do IBAMA anexada') + linha('Número da certidão', cne.x.numero_certidao, true) + linha('Emitida em', cne.x.emissao_data) + linha('Vale até', cne.x.validade_data)) : '';
        return {
          t: 'Embargos no IBAMA', d: `Consulta pelo ${docNome} de ${item.name}`,
          papel: ['Embargos', 'Consulta ao IBAMA', cliente, vazio('Resultado', 104) + vazio('Consultado em', 70), temRes && campo('Resultado', r ? (ruim ? plural(r.total) : 'Nada consta') : (ruim ? 'Com embargo' : 'Nada consta')) + campo(daCne ? 'Certidão de' : 'Consultado em', q), ruim],
          leg: temRes ? `<b>${ruim ? 'Consta embargo' : 'Nada consta'}</b>${daCne ? `Da certidão do IBAMA (${q})` : `Consultado em ${q}`}` : 'Consulta gratuita, só para conferência.',
          corpo: (temRes ? certo(titulo, desc, fatos, ruim)
            : `<div class="ct-tr"><p class="ct-ex">Veja na hora se há alguma área embargada no nome do cliente.</p>${st.erro ? aviso(...st.erro) : ''}</div>`)
            + `<button type="button" class="ct-lk" data-ct-cne${st.carr ? ' disabled' : ''}><span>${daCne ? 'Ver ou baixar a' : 'Vai precisar dela?'} <b>${daCne ? 'Certidão do IBAMA' : 'Use a Certidão do IBAMA'}</b></span>${ic('vai', 17, 2)}</button>`,
          pe: temRes ? fechar + denovo('Consultar na hora') : fechar + acao('Consultar', st.carr),
        };
      },
      cne: () => {
        const r = tem();
        const custo = Number(dados.ibama_cne_cost || 1);
        const saldo = Number(dados.credits_balance || 0);
        const daqui = !!dados.ibama_cne_configured;
        const cart = (v, i, t, d, p) => `<button type="button" class="ct-ec${st.via === v ? ' is-on' : ''}" aria-pressed="${st.via === v}" data-ct-via="${v}"${st.carr ? ' disabled' : ''}>${ic(i, 22, 1.7)}<b>${t}</b><small>${d}</small><span>${p}</span></button>`;
        const cred = (n) => `${n} ${n === 1 ? 'crédito' : 'créditos'}`;
        const corpo = () => (daqui ? `<div class="ct-es">${cart('s', 'fora', 'Emitir pelo site', 'Você emite e guarda o PDF aqui', 'Grátis')}${cart('a', 'raio', 'Emitir por aqui', 'O SiSGeo busca o PDF para você', cred(custo))}</div>` : '')
          + (st.via === 's' ? passos('do IBAMA', `O ${docNome} já vai copiado para você colar.`)
            : `<div class="ct-tr">${st.erro ? aviso(...st.erro) : saldo < custo ? aviso('Faltam créditos para emitir por aqui', 'Pelo site do IBAMA a emissão é gratuita.') : ''}<div class="ct-fa">${linha('Seus créditos', String(saldo))}${saldo >= custo ? linha('Depois desta emissão', String(saldo - custo)) : ''}</div>${autoriza()}</div>`);
        return {
          t: 'Certidão do IBAMA', d: `Embargo ambiental de ${item.name}`,
          papel: ['Certidão', 'Embargos no IBAMA', cliente, vazio('Resultado', 104) + vazio('Vale até', 70), r && campo('Resultado', r.lida ? (r.negativa ? 'Negativa' : 'Com embargo') : 'Veja no PDF') + campo('Vale até', r.lida ? r.x.validade_data : 'Veja no PDF'), r && r.ruim],
          leg: r ? `<b>${esc(r.titulo)}</b>${r.lida && r.x.validade_data ? `${r.velha ? 'Valeu' : 'Vale'} até ${esc(r.x.validade_data)}` : `Guardada em ${r.dia}`}` : 'É a certidão que o crédito rural costuma pedir.',
          corpo: r ? certo(r.titulo, !r.lida ? 'Confira no PDF o resultado e a validade.' : !r.negativa ? 'Confira com o cliente antes de seguir com o laudo.' : r.velha ? 'Emita uma nova antes de apresentar.' : `Nenhum embargo no nome de ${item.name}.`,
            bloco(linha('Número', r.x.numero_certidao, true) + (r.lida ? linha('Emitida em', r.x.emissao_data) + linha('Vale até', r.x.validade_data) : linha('Guardada em', r.dia))), r.ruim) : corpo(),
          pe: r ? denovo('Emitir de novo') + (r.x.has_pdf ? baixar(`/sisgeo/clientes/${item.id}/ibama/cne/pdf`, 'Baixar PDF') : fechar) : fechar + (st.via === 'a' ? acao('Emitir certidão', st.carr || !st.aut || saldo < custo) : ''),
        };
      },
      cnd_cpf: () => {
        const r = tem();
        const custo = Number(dados.cnd_cpf_cost || 1);
        const saldo = Number(dados.credits_balance || 0);
        const daqui = !!dados.cnd_cpf_configured;
        const cart = (v, i, t, d, p) => `<button type="button" class="ct-ec${st.via === v ? ' is-on' : ''}" aria-pressed="${st.via === v}" data-ct-via="${v}"${st.carr ? ' disabled' : ''}>${ic(i, 22, 1.7)}<b>${t}</b><small>${d}</small><span>${p}</span></button>`;
        const cred = (n) => `${n} ${n === 1 ? 'crédito' : 'créditos'}`;
        const nascInp = `<div class="ct-fa" style="padding:10px 12px"><label style="display:flex;flex-direction:column;gap:5px;font-size:12.5px;font-weight:600;color:#5B6660">Data de nascimento do titular (exigida pela Receita)<input type="date" data-ct-nasc value="${esc(st.nasc)}"${st.carr ? ' disabled' : ''} style="height:40px;padding:0 10px;border:1px solid #D6DDD5;border-radius:10px;font:500 14px Inter,system-ui,sans-serif;color:#16201A;background:#fff"></label></div>`;
        const corpo = () => (daqui ? `<div class="ct-es">${cart('s', 'fora', 'Emitir pelo site', 'Você emite e guarda o PDF aqui', 'Grátis')}${cart('a', 'raio', 'Emitir por aqui', 'O SiSGeo busca o PDF para você', cred(custo))}</div>` : '')
          + (st.via === 's' ? passos('da Receita Federal', `O CPF já vai copiado.${largo() ? ' Ele também fica numa janelinha ao lado do site.' : ''} A Receita pede o CPF e a data de nascimento.`)
            : `<div class="ct-tr">${st.erro ? aviso(...st.erro) : saldo < custo ? aviso('Faltam créditos para emitir por aqui', 'Pelo site da Receita Federal a emissão é gratuita.') : ''}${nascInp}<div class="ct-fa">${linha('Seus créditos', String(saldo))}${saldo >= custo ? linha('Depois desta emissão', String(saldo - custo)) : ''}</div>${autoriza()}</div>`);
        return {
          t: 'CND Federal (CPF)', d: `Regularidade fiscal de ${item.name}`,
          papel: ['CND Federal', 'Receita Federal / PGFN', cliente, vazio('Situação', 104) + vazio('Vale até', 70), r && campo('Situação', r.lida ? r.selo : 'Veja no PDF') + campo('Vale até', r.x.validade_data || 'Veja no PDF'), r && r.ruim],
          leg: r ? `<b>${esc(r.titulo)}</b>${r.x.validade_data ? `${r.velha ? 'Valeu' : 'Vale'} até ${esc(r.x.validade_data)}` : `Guardada em ${r.dia}`}` : 'Regularidade fiscal do CPF (vale 180 dias).',
          corpo: r ? certo(r.titulo, !r.lida ? 'Confira no PDF a situação e a validade.' : !r.negativa ? 'Confira pendências fiscais com o cliente.' : r.velha ? 'Emita uma nova certidão na Receita Federal.' : `CPF de ${item.name} regular na Receita Federal/PGFN.`,
            bloco(linha('Código de controle da certidão', r.x.certidao_codigo || 'Veja no PDF', !!r.x.certidao_codigo) + linha('Emitida dia', r.x.emissao_data || 'Veja no PDF') + linha('Válida até', r.x.validade_data || 'Veja no PDF') + linha('Guardada em', r.dia)), r.ruim) : corpo(),
          pe: r ? denovo('Emitir de novo') + (r.x.has_pdf ? baixar(`/sisgeo/clientes/${item.id}/cnd-cpf/pdf`, 'Baixar PDF') : fechar) : fechar + (st.via === 'a' ? acao('Emitir certidão', st.carr || !st.aut || !st.nasc || saldo < custo) : ''),
        };
      },
    };

    const pinta = (foco) => {
      const v = TELA[st.k]();
      const [t, sub, fixo, vago, cheio, ruim] = v.papel;
      const ocupado = st.carr || st.guarda;
      $('[data-ct-t]').textContent = v.t;
      $('[data-ct-d]').textContent = v.d;
      $('[data-ct-papel]').innerHTML = `${rosa(250)}<div class="ct-pt"><img src="/static/images/logo-icon.svg?v=20261130" alt="" width="30" height="30"><b>${esc(t)}</b><small>${esc(sub)}</small></div><div class="ct-pf">${fixo}</div><div class="ct-pf">${cheio || vago}</div>${cheio ? selo(ruim) : ocupado ? '' : '<div class="ct-vg">Aguardando</div>'}${ocupado ? '<div class="ct-fe"></div>' : ''}`;
      $('[data-ct-leg]').innerHTML = ocupado ? `<b>${st.guarda ? 'Guardando…' : 'Consultando…'}</b>${st.guarda ? 'Conferindo o PDF.' : 'Pode deixar esta janela aberta.'}` : v.leg;
      $('[data-ct-corpo]').innerHTML = v.corpo;
      $('[data-ct-pe]').innerHTML = v.pe;
      caixa.setAttribute('aria-busy', String(!!ocupado));
      if (foco) { const el = $(foco) || $('[data-ct-t]'); el.focus({ preventScroll: true }); }
    };

    // ---- envio
    const envia = async (url, campos) => {
      const fd = new FormData();
      fd.set('csrf_token', ctx.csrf);
      Object.entries(campos).forEach(([a, b]) => fd.set(a, b));
      let res;
      try { res = await fetch(url, { method: 'POST', body: fd, credentials: 'same-origin', headers: { Accept: 'application/json' } }); } catch { throw Object.assign(new Error('Sem conexão. Confira a internet e tente de novo.'), { status: 0 }); }
      const out = await res.json().catch(() => ({}));
      if (!res.ok || !out.ok) throw Object.assign(new Error(out.message || ''), { status: res.status, code: out.code, details: out.details });
      return out.data;
    };
    const motivo = (e) => {
      if (e.status === 0) return ['Sem conexão com a internet', 'Confira a internet e tente de novo.'];
      if (e.status === 401 || e.status === 403) return ['Sua sessão terminou', 'Atualize a página e entre de novo.'];
      if (e.status === 402) return st.k === 'caf' ? ['Faltam créditos para consultar por aqui', 'Pelo site do MDA a consulta é gratuita.'] : ['Faltam créditos para emitir por aqui', 'Pelo site do IBAMA a emissão é gratuita.'];
      if (e.status === 422) return [`Confira o ${docNome} do cliente`, 'O número cadastrado não foi aceito na consulta.'];
      if (e.status === 429) return /limite mensal/i.test(e.message) ? ['Limite de consultas do mês', 'A contagem recomeça no dia 1º.'] : ['Muitas consultas seguidas', 'Espere alguns minutos e tente de novo.'];
      if (st.k === 'cnd_itr') return e.status === 422 ? ['Confira o CIB do imóvel', e.message || 'A Receita não aceitou o CIB.'] : e.status === 402 ? ['Faltam créditos para emitir por aqui', 'Pelo site da Receita a emissão é gratuita.'] : ['A Receita Federal não respondeu', `${e.status === 503 || /devolvido/i.test(e.message) ? 'Nenhum crédito foi usado. ' : ''}Tente de novo ou emita pelo site.`];
      if (st.k === 'ccir') return e.status === 422 ? ['Confira os dados do imóvel', e.message || 'O INCRA não aceitou os dados.'] : e.status === 402 ? ['Faltam créditos para emitir por aqui', 'Pelo site do INCRA a emissão é gratuita.'] : ['O INCRA não respondeu', `${e.status === 503 || /devolvido|estornado/i.test(e.message) ? 'Nenhum crédito foi usado. ' : ''}Tente de novo ou emita pelo site.`];
      if (st.k === 'caf') return ['O serviço do governo está fora do ar', 'Não é problema no cadastro. Tente de novo daqui a pouco.'];
      if (st.k === 'cne') return ['O IBAMA não respondeu', `${e.status === 503 || /estornado/i.test(e.message) ? 'Nenhum crédito foi usado. ' : ''}Tente de novo ou emita pelo site.`];
      if (st.k === 'cnd_cpf') return ['A Receita Federal não respondeu', `${e.status === 503 || /estornado/i.test(e.message) ? 'Nenhum crédito foi usado. ' : ''}Tente de novo ou emita pelo site.`];
      return ['O IBAMA não respondeu', 'Tente de novo daqui a pouco.'];
    };
    const consulta = async () => {
      if (st.carr || st.guarda) return;
      const k = st.k;
      st.carr = true; st.erro = null;
      pinta('[data-ct-x]');
      try {
        const id = String(item.id);
        const d = await envia({ cnd_itr: `/sisgeo/imoveis/${id}/cnd-itr/emitir`, ccir: `/sisgeo/imoveis/${id}/ccir/emitir`, caf: '/sisgeo/caf/consultar', emb: '/sisgeo/ibama/triagem', cne: '/sisgeo/ibama/cne/emitir', cnd_cpf: '/sisgeo/cnd-cpf/emitir' }[k],
          k === 'ccir' || k === 'cnd_itr' ? { consent: '1' }
            : k === 'emb' ? { client_id: id }
            : k === 'cnd_cpf' ? { client_id: id, birthdate: st.nasc, consent: '1', ...(item.cnd_cpf ? { force: '1' } : {}) }
            : { client_id: id, consent: '1', ...((k === 'caf' ? item.caf : item.ibama_cne) ? { force: '1' } : {}) });
        if (k === 'cnd_itr') {
          if (d.cnd_itr_doc) item.cnd_itr_doc = d.cnd_itr_doc; else ctx.avisa('A Receita respondeu, mas não mandou o PDF. Tente de novo ou emita pelo site.', true);
          if (typeof d.credits_balance === 'number') dados.credits_balance = d.credits_balance;
        } else if (k === 'ccir') {
          const { ccir_doc: novo, credits_balance: sb, ...resto } = d;
          item.ccir_emissao = resto;
          if (novo) item.ccir_doc = novo;
          if (typeof sb === 'number') dados.credits_balance = sb;
          if (!novo && resto.pago) ctx.avisa('O INCRA não mandou o PDF desta vez. Tente de novo ou emita pelo site.', true);
        } else if (k === 'caf') { item.caf = d; if (typeof d.credits_balance === 'number') dados.credits_balance = d.credits_balance; }
        else if (k === 'emb') vistos[item.id] = d;
        else if (k === 'cnd_cpf') { item.cnd_cpf = d; if (typeof d.credits_balance === 'number') dados.credits_balance = d.credits_balance; }
        else { item.ibama_cne = d; if (typeof d.credits_balance === 'number') dados.credits_balance = d.credits_balance; }
        st.refaz = false;
        ctx.aoMudar();
        if (k === 'caf' && d.cooldown_notice) ctx.avisa('A última consulta foi há poucos minutos. Mostramos o mesmo resultado.');
      } catch (e) { st.erro = motivo(e); }
      st.carr = false;
      if (st.viva) pinta(st.erro ? '[data-ct-vai]' : '[data-ct-res]');
    };
    const abreAlertaTitular = (det = {}) => {
      const el = document.createElement('div');
      el.className = 'ct is-pq';
      const espNome = det.expected_name || item.name || 'este cliente';
      const espCpf = det.expected_cpf || item.document_label || '';
      const pessoa = (nome, cpf) => [nome, cpf].filter(Boolean).map((x) => `<span title="${esc(x)}">${esc(x)}</span>`).join('') || 'Outro CPF';
      const numCaf = det.numero_ufpa ? `<div><dt>CAF no PDF</dt><dd>${esc(det.numero_ufpa)}</dd></div>` : '';
      el.innerHTML = `<div class="ct-fd" data-al-x></div><section class="ct-mo" role="alertdialog" aria-modal="true" aria-labelledby="ct-al-t" aria-describedby="ct-al-d">
        <div class="ct-xc">
          <span class="ct-xc-i">${ic('alerta', 28, 2.2)}</span>
          <h2 id="ct-al-t" tabindex="-1">Este CAF é de outro cliente</h2>
          <p id="ct-al-d">O PDF não foi salvo: o CPF não é o de <b title="${esc(espNome)}">${esc(espNome)}</b></p>
          <dl>
            <div><dt>Cliente selecionado</dt><dd>${pessoa(espNome, espCpf)}</dd></div>
            <div><dt>Consta no PDF</dt><dd class="is-err">${pessoa(det.found_name, det.found_cpf)}</dd></div>
            ${numCaf}
          </dl>
        </div>
        <div class="ct-xf">
          <button type="button" class="ct-b" data-al-x>Fechar</button>
          <button type="button" class="ct-b is-p" data-al-troca>Escolher outro PDF</button>
        </div>
      </section>`;
      const sai = (escolher) => {
        document.removeEventListener('keydown', onEsc, true);
        el.classList.add('is-sai');
        setTimeout(() => el.remove(), reduce ? 0 : 180);
        if (escolher && st.viva) { const inp = $('[data-ct-arq]'); if (inp) { inp.value = ''; inp.click(); } }
      };
      const onEsc = (ev) => { if (ev.key === 'Escape') { ev.preventDefault(); ev.stopImmediatePropagation(); sai(false); } };
      el.querySelectorAll('[data-al-x]').forEach((b) => b.addEventListener('click', () => sai(false)));
      el.querySelector('[data-al-troca]').addEventListener('click', () => sai(true));
      document.addEventListener('keydown', onEsc, true);
      (ctx.onde || document.body).appendChild(el);
      const t = el.querySelector('#ct-al-t');
      if (t) t.focus({ preventScroll: true });
    };
    const excluiCaf = () => {
      const pdf = !!(item.caf && item.caf.has_receipt);
      const el = document.createElement('div');
      el.className = 'ct is-pq';
      el.innerHTML = `<div class="ct-fd" data-al-x></div><section class="ct-mo" role="alertdialog" aria-modal="true" aria-labelledby="ct-de-t" aria-describedby="ct-de-d">
        <div class="ct-xc"><span class="ct-xc-i">${ic('lixo', 28, 2)}</span><h2 id="ct-de-t" tabindex="-1">Excluir o CAF?</h2>
          <p id="ct-de-d">${pdf ? 'O PDF guardado também será excluído.' : 'O resultado guardado será excluído.'} Não dá para desfazer.<b title="${esc(item.name)}">${esc(item.name)}</b></p><p class="ct-xe" role="alert"></p></div>
        <div class="ct-xf"><button type="button" class="ct-b" data-al-x>Cancelar</button><button type="button" class="ct-b is-x" data-al-sim>Excluir</button></div></section>`;
      const sim = el.querySelector('[data-al-sim]');
      let indo = false;
      const sai = () => {
        if (indo) return;
        document.removeEventListener('keydown', onEsc, true);
        el.classList.add('is-sai');
        setTimeout(() => el.remove(), reduce ? 0 : 180);
        const b = st.viva && ($('[data-ct-del]') || $('[data-ct-t]'));
        if (b) b.focus({ preventScroll: true });
      };
      const onEsc = (ev) => { if (ev.key === 'Escape') { ev.preventDefault(); ev.stopImmediatePropagation(); sai(); } };
      el.querySelectorAll('[data-al-x]').forEach((b) => b.addEventListener('click', sai));
      sim.addEventListener('click', async () => {
        if (indo) return;
        indo = true;
        el.querySelectorAll('button').forEach((b) => { b.disabled = true; });
        sim.innerHTML = '<span class="ct-gira" aria-hidden="true"></span>Excluindo…';
        try {
          await envia(`/sisgeo/clientes/${item.id}/caf/excluir`, {});
          item.caf = null;
          ctx.aoMudar();
          if (st.viva) { limpa(); pinta('[data-ct-t]'); }
          indo = false; sai();
          ctx.avisa(pdf ? 'CAF e PDF excluídos.' : 'CAF excluído.');
        } catch (err) {
          indo = false;
          el.querySelectorAll('button').forEach((b) => { b.disabled = false; });
          sim.textContent = 'Excluir';
          el.querySelector('.ct-xe').textContent = [0, 401, 403].includes(err.status) ? motivo(err).join('. ') : 'Não consegui excluir. Tente de novo.';
          sim.focus({ preventScroll: true });
        }
      });
      document.addEventListener('keydown', onEsc, true);
      (ctx.onde || document.body).appendChild(el);
      el.querySelector('#ct-de-t').focus({ preventScroll: true });
    };
    const guarda = async (f) => {
      if (st.carr || st.guarda || !f) return;
      st.erroArq = !(f.type === 'application/pdf' || /\.pdf$/i.test(f.name)) ? 'Este arquivo não é PDF. Escolha o documento em PDF.' : f.size > MAX ? 'O PDF passa de 10 MB. Escolha um arquivo menor.' : !f.size ? 'Este arquivo está vazio. Baixe o PDF de novo no site.' : '';
      if (st.erroArq) { if (st.k === 'cne') st.via = 's'; st.refaz = true; pinta('[data-ct-escolhe]'); return; }
      const k = st.k;
      st.guarda = f.name; st.refaz = true; st.via = 's'; st.erro = null;
      pinta('[data-ct-x]');
      let divergente = null;
      try {
        const upUrl = k === 'ccir' ? `/sisgeo/imoveis/${item.id}/ccir/upload`
          : k === 'cnd_itr' ? `/sisgeo/imoveis/${item.id}/cnd-itr/upload`
          : k === 'cnd_cpf' ? '/sisgeo/cnd-cpf/upload'
          : k === 'caf' ? '/sisgeo/caf/upload'
          : '/sisgeo/ibama/cne/upload';
        const d = await envia(upUrl, (k === 'ccir' || k === 'cnd_itr') ? { arquivo: f } : { client_id: String(item.id), arquivo: f });
        if (k === 'ccir') item.ccir_doc = d;
        else if (k === 'cnd_itr') item.cnd_itr_doc = d;
        else if (k === 'cnd_cpf') item.cnd_cpf = d;
        else if (k === 'caf') item.caf = d;
        else item.ibama_cne = d;
        st.refaz = false;
        ctx.aoMudar();
        ctx.avisa('PDF guardado.');
      } catch (e) {
        if (e.status === 409 && e.code === 'client_mismatch') {
          divergente = e.details || {};
          st.erroArq = '';
        } else {
          st.erroArq = e.status === 0 ? e.message : e.status === 403 || e.status === 401 ? 'Sua sessão terminou. Atualize a página e entre de novo.' : e.status === 422 ? 'Não consegui ler este arquivo. Envie o PDF original, baixado do site.' : 'Não consegui guardar o PDF agora. Tente de novo em alguns minutos.';
        }
      }
      st.guarda = '';
      if (st.viva) {
        pinta(st.erroArq ? '[data-ct-escolhe]' : '[data-ct-res]');
        if (divergente) abreAlertaTitular(divergente);
      }
    };

    // ---- arrastar e soltar em qualquer ponto da janela
    const so = $('[data-ct-so]');
    let soT;
    let soEst = '';
    const solta = (v) => {
      if (v === soEst) return;
      soEst = v;
      if (v) {
        const [t, d] = v === 'tipo' ? ['Este arquivo não é PDF', 'O documento precisa estar em PDF.'] : v === 'varios' ? ['Solte um arquivo por vez', 'Cada documento é um PDF só.'] : [tem() || (st.k === 'ccir' ? item.ccir_doc : st.k === 'cnd_itr' ? item.cnd_itr_doc : st.k === 'cnd_cpf' ? leCnd(item) : st.k === 'caf' ? leCaf(item) : leCne(item)) ? 'Solte para trocar o PDF' : 'Solte o PDF aqui', 'Pode soltar em qualquer lugar da janela, até 10 MB'];
        so.innerHTML = `<div>${folha(v === 'ok' ? 'M35 40v28M24 58l11 11 11-11' : 'M25 45l20 20M45 45 25 65')}<b>${t}</b><small>${d}</small></div>`;
        so.classList.toggle('is-ruim', v !== 'ok');
      }
      so.classList.toggle('is-on', !!v);
      caixa.classList.toggle('is-sol', v === 'ok');
    };
    const arrasta = (e) => {
      const d = e.dataTransfer;
      if (!d || ![...d.types].includes('Files')) return;
      e.preventDefault();
      if (!['ccir', 'cnd_itr', 'cnd_cpf', 'caf', 'cne'].includes(st.k) || st.carr || st.guarda) { d.dropEffect = 'none'; return; }
      const it = [...(d.items || [])].filter((i) => i.kind === 'file');
      const v = it.length > 1 ? 'varios' : it.length && it[0].type && it[0].type !== 'application/pdf' ? 'tipo' : 'ok';
      d.dropEffect = v === 'ok' ? 'copy' : 'none';
      solta(v);
      clearTimeout(soT);
      soT = setTimeout(() => solta(''), 450);
    };
    raiz.addEventListener('dragenter', arrasta);
    raiz.addEventListener('dragover', arrasta);
    raiz.addEventListener('drop', (e) => {
      e.preventDefault();
      clearTimeout(soT);
      solta('');
      if (!['ccir', 'cnd_itr', 'cnd_cpf', 'caf', 'cne'].includes(st.k) || st.carr || st.guarda) return;
      const f = [...((e.dataTransfer && e.dataTransfer.files) || [])];
      if (f.length === 1) guarda(f[0]);
      else if (f.length) { st.erroArq = 'Solte um arquivo por vez.'; st.refaz = true; st.via = 's'; pinta('[data-ct-escolhe]'); }
    });

    // ---- cliques e teclado
    const limpa = () => Object.assign(st, { refaz: false, erro: null, erroArq: '', aut: false, via: 's' });
    const statusCaf = () => {
      if (st.k !== 'caf' || !dados.caf_configured || st.fora != null) return;
      st.fora = false;
      fetch('/sisgeo/caf/status', { headers: { Accept: 'application/json' }, credentials: 'same-origin' }).then((r) => r.json()).then((o) => {
        if (o && o.ok && o.data && o.data.status === 'indisponivel') { st.fora = true; if (st.viva && st.k === 'caf' && !st.carr && !tem()) pinta(); }
      }).catch(() => {});
    };
    raiz.addEventListener('click', async (e) => {
      const b = e.target.closest('button,a,[data-ct-fora]');
      if (!b) return;
      const tem1 = (n) => b.hasAttribute(`data-ct-${n}`);
      if (tem1('x') || tem1('fora')) fecha();
      else if (tem1('copia')) {
        try { await navigator.clipboard.writeText(b.dataset.ctCopia); ctx.avisa('Copiado.'); } catch { ctx.avisa('Não consegui copiar. Selecione e copie à mão.', true); }
      } else if (tem1('site')) ctx.site(st.k);
      else if (tem1('escolhe')) { const a = $('[data-ct-arq]'); a.value = ''; a.click(); }
      else if (tem1('vai')) consulta();
      else if (tem1('del')) excluiCaf();
      else if (tem1('refaz')) { limpa(); st.refaz = true; pinta('[data-ct-t]'); }
      else if (tem1('cne')) { limpa(); st.k = 'cne'; pinta('[data-ct-t]'); }
      else if (tem1('via')) { st.via = b.dataset.ctVia; st.erro = null; st.erroArq = ''; pinta(`[data-ct-via="${st.via}"]`); }
    });
    const marcaPublico = async (chave) => {
      const sim = chave.checked;
      st.salva = true; st.erro = null; chave.disabled = true;
      try {
        item.caf = await envia('/sisgeo/caf/nao-pronaf', { client_id: String(item.id), publico: sim ? '1' : '' });
        st.refaz = false;
        ctx.aoMudar();
        ctx.avisa(sim ? 'Marcado como público do Pronaf.' : 'Marcado como não é público do Pronaf.');
      } catch (err) {
        ctx.avisa([0, 401, 403].includes(err.status) ? motivo(err).join('. ') : 'Não consegui salvar. Tente de novo.', true);
      }
      st.salva = false;
      if (st.viva) pinta('[data-ct-publico]');
    };
    raiz.addEventListener('change', (e) => {
      if (e.target.matches('[data-ct-publico]')) { marcaPublico(e.target); return; }
      if (e.target.matches('[data-ct-aut]')) {
        st.aut = e.target.checked;
        const v = $('[data-ct-vai]');
        if (v) v.disabled = !st.aut
          || (st.k === 'cne' && Number(dados.credits_balance || 0) < Number(dados.ibama_cne_cost || 1))
          || (st.k === 'caf' && Number(dados.credits_balance || 0) < Number(dados.caf_cost || 1))
          || (st.k === 'cnd_itr' && (!cibOk(item.itr_number) || Number(dados.credits_balance || 0) < Number(dados.itr_cost || 1)))
          || (st.k === 'ccir' && (!item.ccir_number || Number(dados.credits_balance || 0) < Number(dados.ccir_cost || 1)))
          || (st.k === 'cnd_cpf' && (!st.nasc || Number(dados.credits_balance || 0) < Number(dados.cnd_cpf_cost || 1)));
      } else if (e.target.matches('[data-ct-nasc]')) {
        st.nasc = e.target.value || '';
        const v = $('[data-ct-vai]');
        if (v) v.disabled = !st.aut || !st.nasc || Number(dados.credits_balance || 0) < Number(dados.cnd_cpf_cost || 1);
      } else if (e.target.matches('[data-ct-arq]')) guarda(e.target.files[0]);
    });
    const tecla = (e) => {
      const alerta = document.querySelector('.ct.is-pq:not(.is-sai)'); // aberto por cima: o teclado é só dele
      if (e.key === 'Escape') { if (alerta) return; e.preventDefault(); e.stopImmediatePropagation(); fecha(); return; }
      if (e.key !== 'Tab') return;
      const f = [...(alerta || caixa).querySelectorAll('button:not([disabled]),a[href],input:not([disabled]):not([hidden])')].filter((x) => x.offsetParent);
      if (!f.length) return;
      const a = document.activeElement;
      if (e.shiftKey && (a === f[0] || !f.includes(a))) { e.preventDefault(); f[f.length - 1].focus(); }
      else if (!e.shiftKey && a === f[f.length - 1]) { e.preventDefault(); f[0].focus(); }
    };
    document.addEventListener('keydown', tecla, true);
    function fecha(ja) {
      if (!st.viva) return;
      st.viva = false;
      aberta = null;
      document.removeEventListener('keydown', tecla, true);
      raiz.classList.add('is-sai');
      document.documentElement.style.overflow = '';
      setTimeout(() => raiz.remove(), ja || reduce ? 0 : 210);
      const alvo = (ctx.foco && document.querySelector(ctx.foco)) || volta;
      if (alvo && document.contains(alvo)) alvo.focus({ preventScroll: true });
    }
    aberta = { fechar: fecha };
    pinta();
    (ctx.onde || document.body).appendChild(raiz);
    document.documentElement.style.overflow = 'hidden';
    $('[data-ct-t]').focus({ preventScroll: true });
    statusCaf();
  }

  window.SisgeoCertidoes = { abrir, resumo, estado };
})();
