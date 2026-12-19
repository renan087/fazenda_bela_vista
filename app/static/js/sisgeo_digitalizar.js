/* SiSGeo · Digitalizar documento (prefixo dg-). Janela em 3 etapas (Scanner → Digitalizar → Configurar) e a bandeja
   "Digitalizados" na lateral da página Documentos. Nada é guardado sozinho: cada arquivo fica na bandeja até a pessoa
   soltar num documento da lista (ou salvar como novo) e confirmar; o cadastro só muda com a chave ligada.
   O scanner fala com o SiSFarm Scanner (agente local, 127.0.0.1); PDFs do computador entram pela mesma janela.
   Uso: SisgeoDigitalizar.liga(ctx) a cada desenho da página; .abrir(chaveDoAlvo); .bandeja() devolve o HTML da lateral. */
window.SisgeoDigitalizar = (() => {
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const P = {
    folha: 'M5 19c8 1 14-5 14-14-9 0-15 5-14 14zM5 19l7-7',
    info: 'M12 8h.01M11 12h1v5h1M12 21a9 9 0 1 1 0-18 9 9 0 0 1 0 18z',
    relogio: 'M12 21a9 9 0 1 1 0-18 9 9 0 0 1 0 18zM12 7v5l3 2',
    scan: 'M5 9V4h14v5M5 14h14v6H5zM3 9h18v5H3zM8 17h8', x: 'm6 6 12 12M18 6 6 18', ok: 'M5 12.5 10 17l9-10', up: 'M12 16V4M7 9l5-5 5 5M4 20h16',
    dots: 'M5 12h.01M12 12h.01M19 12h.01', eye: 'M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12zM12 15a3 3 0 1 0 0-6 3 3 0 0 0 0 6z',
    rotr: 'M20 11a8 8 0 1 0-2.3 5.7M20 4v7h-7', rotl: 'M4 11a8 8 0 1 1 2.3 5.7M4 4v7h7', lixo: 'M4 7h16M10 11v6M14 11v6M6 7l1 13h10l1-13M9 7V4h6v3',
    sep: 'M8 4H5v16h3M16 4h3v16h-3M12 4v16', grp: 'M4 7h12v13H4zM8 3h12v13', voltar: 'M9 14 4 9l5-5M4 9h10.5a5.5 5.5 0 0 1 0 11H11',
    esq: 'm15 18-6-6 6-6', dir: 'm9 6 6 6-6 6', menos: 'M5 12h14', mais: 'M12 5v14M5 12h14', doc: 'M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8zM14 3v5h5',
    alerta: 'M12 8v5M12 16.5h.01M10.3 3.9 2.4 18a2 2 0 0 0 1.7 3h15.8a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z', faisca: 'M12 3v4M12 17v4M3 12h4M17 12h4M6 6l2.5 2.5M15.5 15.5 18 18M6 18l2.5-2.5M15.5 8.5 18 6',
    mouse: 'M12 3a6 6 0 0 0-6 6v6a6 6 0 0 0 12 0V9a6 6 0 0 0-6-6zM12 7v3', escudo: 'M12 3 4 6v6c0 5 3.5 8 8 9 4.5-1 8-4 8-9V6z', busca: 'M11 18a7 7 0 1 0 0-14 7 7 0 0 0 0 14zM20 20l-4-4',
    wifi: 'M5 12.5a10 10 0 0 1 14 0M8.5 16a5 5 0 0 1 7 0M12 19.5h.01', baixar: 'M12 4v11M7 10l5 5 5-5M5 20h14', troca: 'M4.5 8.5h13M14 5l3.5 3.5L14 12M19.5 15.5h-13M10 12l-3.5 3.5L10 19',
  };
  const ic = (k, s = 18, w = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  const reduz = () => matchMedia('(prefers-reduced-motion: reduce)').matches;
  const fold = (v) => String(v || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase();
  const pl = (n, um, varios) => `${n} ${n === 1 ? um : varios}`;
  const paginas = (n) => pl(n, 'página', 'páginas');
  const faixa = (a, b) => (a === b ? `pág. ${a}` : `págs. ${a} a ${b}`);
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

  // nomes padrão do "Que documento é?" e o leitor de cada um
  const NOMES = [
    ['CCIR', 'ccir', 'Imóvel'], ['Certidão do ITR', 'cnd_itr', 'Imóvel'], ['Declaração do ITR (recibo)', 'ditr', 'Imóvel'], ['Recibo do CAR', 'car_recibo', 'Imóvel'],
    ['Demonstrativo do CAR', 'car_demonstrativo', 'Imóvel'], ['Certidão de inteiro teor (matrícula)', 'matricula', 'Imóvel'], ['Escritura pública', 'escritura', 'Imóvel'],
    ['Contrato', 'contrato', 'Imóvel'], ['ART / TRT', 'art', 'Imóvel'], ['Georreferenciamento (SIGEF)', 'geo', 'Imóvel'], ['Licença ambiental', 'licenca', 'Imóvel'],
    ['Outorga de água', 'outorga', 'Imóvel'], ['CND Federal', 'cnd_cpf', 'Cliente'], ['Certidão do IBAMA', 'ibama_cne', 'Cliente'], ['Agricultura familiar (CAF)', 'caf', 'Cliente'],
    ['CNH', 'cnh', 'Cliente'], ['RG', 'rg', 'Cliente'], ['Carteira de Identidade Nacional (CIN)', 'cin', 'Cliente'], ['Cartão CNPJ', 'cartao_cnpj', 'Cliente'],
    ['Comprovante do CPF', 'comprovante_cpf', 'Cliente'], ['Comprovante de residência', 'comprovante_residencia', 'Cliente'], ['Certidão de registro civil', 'certidao_civil', 'Cliente'],
  ];
  const leitorDe = (nome) => (NOMES.find(([n]) => fold(n) === fold(nome)) || [])[1] || '';
  const OUTRO = { escritura: 'escritura', contrato: 'contrato', licenca: 'licenca', outorga: 'outorga' }; // "Salvar como novo" no imóvel
  // certidões: o envio de sempre (a rota confere o documento); o resto vai por /sisgeo/digitalizados
  const CERT = {
    ccir: { url: (a) => `/sisgeo/imoveis/${a.pid}/ccir/upload`, campo: 'ccir_doc' }, cnd_itr: { url: (a) => `/sisgeo/imoveis/${a.pid}/cnd-itr/upload`, campo: 'cnd_itr_doc' },
    cnd_cpf: { url: () => '/sisgeo/cnd-cpf/upload', campo: 'cnd_cpf', cli: true }, caf: { url: () => '/sisgeo/caf/upload', campo: 'caf', cli: true },
    cne: { url: () => '/sisgeo/ibama/cne/upload', campo: 'ibama_cne', cli: true },
  };

  let ctx = { alvos: () => [], quem: {} };
  const ARQ = []; // arquivos desta visita: {blob, tipo: 'img'|'pdf', nome, big: {}}
  const SS = 'sisgeo.dg.bandeja';
  const T = (() => { try { return JSON.parse(sessionStorage.getItem(SS) || '[]').map((x) => ({ ...x, plano: null, criado: x.criado || Date.now() })); } catch { return []; } })();
  // o servidor apaga o que não foi guardado 20 min depois de criado (DRAFT_TTL); a lateral acompanha
  const PRAZO_MS = 20 * 60 * 1000;
  const fimDe = (f) => { const t = Date.parse(f.ate || ''); return Number.isFinite(t) ? t : (f.criado || Date.now()) + PRAZO_MS; };
  const minutosDe = (f) => Math.max(0, Math.ceil((fimDe(f) - Date.now()) / 60000));
  let relogio = 0;
  let mostrado = '';
  const confereVencidos = () => {
    const vencidos = T.filter((f) => !f.ocupado && fimDe(f) <= Date.now());
    if (vencidos.length) {
      vencidos.forEach((f) => T.splice(T.indexOf(f), 1));
      salvaT();
      if (ctx.avisa) ctx.avisa(vencidos.length === 1 ? `“${vencidos[0].nome}” passou de 20 minutos sem ser guardado e foi apagado.` : `${vencidos.length} arquivos passaram de 20 minutos sem ser guardados e foram apagados.`);
    }
    const agora = T.map((f) => minutosDe(f)).join(',');
    const arrastando = document.querySelector('.dg-et');
    if ((vencidos.length || agora !== mostrado) && !arrastando && ctx.redesenha) { mostrado = agora; ctx.redesenha(); }
    if (!T.length && relogio) { clearInterval(relogio); relogio = 0; }
  };
  const ligaRelogio = () => { if (!relogio && T.length) { relogio = setInterval(confereVencidos, 15000); setTimeout(confereVencidos, 0); } };
  const salvaT = () => { try { sessionStorage.setItem(SS, JSON.stringify(T.map(({ plano, ...x }) => x))); } catch { /* cheio: fica só na tela */ } };

  // ------------------------------------------------------------ servidor e agente local
  const csrfH = () => ({ 'X-CSRF-Token': ctx.csrf || '' });
  const pede = async (url, opt = {}) => {
    let res;
    try { res = await fetch(url, { credentials: 'same-origin', ...opt, headers: { Accept: 'application/json', ...csrfH(), ...(opt.headers || {}) } }); } catch { throw Object.assign(new Error('Sem conexão com o servidor. Confira a internet e tente de novo.'), { status: 0 }); }
    const out = await res.json().catch(() => ({}));
    if (res.status === 401 || res.status === 403) throw Object.assign(new Error(out.message || 'Sua sessão terminou. Atualize a página e entre de novo.'), { status: res.status, code: out.code });
    if (!res.ok || out.ok === false) throw Object.assign(new Error(out.message || 'Não deu certo agora. Tente de novo.'), { status: res.status, code: out.code });
    return out;
  };
  const json = (url, body) => pede(url, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ ...body, csrf_token: ctx.csrf }) });
  const form = (url, campos) => { const fd = new FormData(); fd.set('csrf_token', ctx.csrf || ''); Object.entries(campos).forEach(([k, v]) => (Array.isArray(v) ? v.forEach((x) => fd.append(k, x[0], x[1])) : fd.set(k, v))); return pede(url, { method: 'POST', body: fd }); };

  const PORTAS = [47920, 47921, 47922];
  const AG = { porta: 0, chave: localStorage.getItem('sisgeo.scanner.chave') || '' };
  // último scanner que digitalizou neste computador: a janela abre direto no passo 2 e confere o aparelho ali mesmo
  const ULT = 'sisgeo.scanner.ultimo';
  const ultimo = () => { try { const d = JSON.parse(localStorage.getItem(ULT) || 'null'); return d && d.name && d.route ? d : null; } catch { return null; } };
  const guardaUltimo = (d) => { try { localStorage.setItem(ULT, JSON.stringify(d)); } catch { /* sem espaço: só não lembra */ } };
  const agente = async (path, body, ms = 1500) => {
    const c = new AbortController();
    const t = setTimeout(() => c.abort(), ms);
    try {
      const h = { ...(body ? { 'Content-Type': 'application/json' } : {}), ...(AG.chave && path !== '/status' ? { 'X-Scanner-Token': AG.chave } : {}) };
      const res = await fetch(`http://127.0.0.1:${AG.porta}${path}`, { method: body ? 'POST' : 'GET', headers: h, body: body ? JSON.stringify(body) : undefined, signal: c.signal });
      const out = await res.json().catch(() => ({}));
      if (!res.ok) throw Object.assign(new Error(out.message || 'O SiSFarm Scanner não respondeu.'), { status: res.status });
      return out;
    } catch (e) {
      if (e.name === 'AbortError') throw Object.assign(new Error('O SiSFarm Scanner demorou para responder. Confira se o scanner está ligado.'), { status: 0 });
      if (!e.status) throw Object.assign(new Error('Não achamos o SiSFarm Scanner neste computador.'), { status: 0 });
      throw e;
    } finally { clearTimeout(t); }
  };
  const procura = async () => {
    for (const p of PORTAS) {
      AG.porta = p;
      try { const s = await agente('/status'); if (s.app === 'sisfarm-scanner') return s; } catch (e) { if (e.status === 403) return { recusou: true }; } // 403: achou, mas é uma versão que não conhece este endereço
    }
    AG.porta = 0;
    return null;
  };

  // ------------------------------------------------------------ páginas: miniatura e página em branco
  const bitmap = async (blob) => (window.createImageBitmap ? createImageBitmap(blob) : new Promise((ok, no) => { const i = new Image(); i.onload = () => ok(i); i.onerror = no; i.src = URL.createObjectURL(blob); }));
  const desenha = (bmp, w) => { const c = document.createElement('canvas'); c.width = w; c.height = Math.max(1, Math.round((bmp.height * w) / bmp.width)); const g = c.getContext('2d'); g.fillStyle = '#fff'; g.fillRect(0, 0, c.width, c.height); g.drawImage(bmp, 0, 0, c.width, c.height); return c; };
  // verso vazio: quase nenhum ponto bem mais escuro que o papel (a mesma regra do servidor)
  const emBranco = (bmp) => {
    const c = desenha(bmp, Math.min(600, bmp.width));
    const d = c.getContext('2d').getImageData(0, 0, c.width, c.height).data;
    const h = new Array(256).fill(0);
    for (let i = 0; i < d.length; i += 4) h[(0.299 * d[i] + 0.587 * d[i + 1] + 0.114 * d[i + 2]) | 0] += 1;
    const total = d.length / 4;
    let acc = 0; let papel = 255;
    for (let v = 255; v >= 0; v -= 1) { acc += h[v]; if (acc >= total / 2) { papel = v; break; } }
    let escuro = 0;
    for (let v = 0; v < Math.max(0, papel - 60); v += 1) escuro += h[v];
    return escuro / total < 0.002;
  };

  // ------------------------------------------------------------ janela
  let M = null;
  const novaJanela = (alvo) => ({
    passo: 1, ag: 'buscando', agMsg: '', devs: [], dev: null, baixar: null, conf: '',
    blank: true, duplex: false, verso: false, lendo: '', nota: null,
    pags: {}, itens: [], fora: [], sel: new Set(), aba: 'doc', menu: null, ver: null, prox: 1, alvo,
    modo: 'um', tipo: alvo ? alvo.nome : '', cor: 'cor', dpi: 200, comp: 'menor', // padrão: colorido, 200 dpi, menor arquivo enviando: '', erro: '',
  });
  const plano = (it) => it.pages.map((p) => { const g = M.pags[p]; return { f: g.f, p: g.p, r: g.r }; });
  const todas = () => M.itens.flatMap((it) => it.pages);
  const temScanner = () => M.itens.some((it) => it.pages.some((p) => ARQ[M.pags[p].f].tipo === 'img'));

  const abrir = (chave) => {
    const alvo = chave ? ctx.alvos().find((a) => a.chave === chave) || null : null;
    M = novaJanela(alvo);
    const el = document.createElement('div');
    el.className = 'dg-fundo';
    el.innerHTML = '<section class="dg-jan" role="dialog" aria-modal="true" aria-labelledby="dg-tt" tabindex="-1"></section>';
    document.body.appendChild(el);
    M.el = el;
    M.volta = document.activeElement;
    document.documentElement.classList.add('dg-trava');
    liga(el);
    pinta();
    el.querySelector('.dg-jan').focus({ preventScroll: true });
    const u = AG.chave ? ultimo() : null;
    if (u) { M.passo = 2; M.dev = u; confere(); pinta(); } else etapaScanner();
  };
  const fechar = () => {
    if (!M) return;
    const { el, volta } = M;
    M = null;
    document.documentElement.classList.remove('dg-trava');
    const fim = () => { el.remove(); if (volta && volta.focus) volta.focus({ preventScroll: true }); };
    if (reduz()) fim(); else { el.classList.add('is-sai'); setTimeout(fim, 220); }
  };

  // etapa 1: acha o agente, pede autorização, lista os scanners
  const etapaScanner = async () => {
    M.ag = 'buscando'; M.agMsg = ''; pinta();
    const st = await procura();
    if (!M) return;
    if (!st || st.recusou) {
      M.ag = st ? 'velho' : 'sem';
      if (!M.baixar) pede('/api/scanner/agente').then((o) => { if (M) { M.baixar = o; pinta(); } }).catch(() => {});
      pinta();
      return;
    }
    if (!st.paired || !AG.chave) { M.ag = 'pede'; pinta(); return; }
    await lista(st.system);
  };
  const lista = async (sistema) => {
    M.ag = 'listando'; pinta();
    try {
      const achados = await agente('/scanners', null, 25000);
      const out = await json('/api/scanner/identificar', { devices: achados.devices || [], system: achados.system || sistema });
      if (!M) return;
      M.devs = out.devices || [];
      const usaveis = M.devs.filter((d) => d.usable);
      M.dev = out.selected ? usaveis.find((d) => d.name === out.selected.name) || usaveis[0] : usaveis.length === 1 ? usaveis[0] : null;
      M.ag = 'ok';
    } catch (e) {
      if (!M) return;
      if (e.status === 401) { AG.chave = ''; localStorage.removeItem('sisgeo.scanner.chave'); M.ag = 'pede'; } else { M.ag = 'erro'; M.agMsg = e.message; }
    }
    pinta();
  };
  // com o scanner lembrado: o agente responde na hora (libera Digitalizar); a lista completa vem depois, sem travar a tela
  const confere = async () => {
    if (!M) return;
    M.conf = 'conferindo'; pinta();
    const st = await procura();
    if (!M) return;
    if (!st || st.recusou || !st.paired) {
      if (st && !st.recusou && !st.paired) { AG.chave = ''; localStorage.removeItem('sisgeo.scanner.chave'); M.passo = 1; M.ag = 'pede'; M.conf = ''; pinta(); return; }
      M.conf = 'sem'; pinta(); return;
    }
    M.conf = 'pronto'; pinta();
    const nome = M.dev && M.dev.name;
    try {
      const achados = await agente('/scanners', null, 25000);
      const out = await json('/api/scanner/identificar', { devices: achados.devices || [], system: achados.system || st.system });
      if (!M) return;
      M.devs = out.devices || [];
      M.ag = 'ok';
      const igual = M.devs.find((d) => d.usable && d.name === nome);
      if (igual) { M.dev = igual; M.conf = 'pronto'; guardaUltimo(igual); } else if (M.dev && M.dev.name === nome && !M.lendo) M.conf = 'sumiu';
    } catch (e) {
      if (!M) return;
      if (e.status === 401) { AG.chave = ''; localStorage.removeItem('sisgeo.scanner.chave'); M.passo = 1; M.ag = 'pede'; M.conf = ''; }
      // outro erro na lista: segue com o scanner lembrado; se ele falhar ao digitalizar, o aviso aparece ali
    }
    pinta();
  };
  const autoriza = async () => {
    M.ag = 'autorizando'; pinta();
    try {
      const out = await agente('/parear', {}, 120000);
      AG.chave = out.token; localStorage.setItem('sisgeo.scanner.chave', out.token);
      if (M) await lista();
    } catch (e) { if (M) { M.ag = 'pede'; M.agMsg = e.message; pinta(); } }
  };

  // tamanho estimado do PDF (passo 3): refaz no navegador o que o servidor faz em _image_page
  // (cinza / preto e branco, reduz para o dpi escolhido, JPEG 85%); PDF enviado entra como veio
  const TAM = new Map(); // `${página}|${cor}|${dpi}|${compressão}` → bytes
  const atual = () => ({ cor: M.cor, dpi: M.dpi, comp: M.comp });
  const chaveTam = (id, o) => `${id}|${o.cor}|${o.dpi}|${o.cor === 'pb' ? '' : o.comp}`;
  // o que o passo 3 mostra: a escolha de agora e cada opção trocando só uma coisa
  const combos = () => { const a = atual(); return [a, ...['cor', 'cinza', 'pb'].map((cor) => ({ ...a, cor })), ...[200, 300].map((dpi) => ({ ...a, dpi })), ...['menor', 'normal'].map((comp) => ({ ...a, comp }))]; };
  const comboDe = (txt) => { const o = atual(); if (!txt) return o; const [k, v] = txt.split('='); o[k] = k === 'dpi' ? Number(v) : v; return o; };
  const QJPEG = { normal: 0.85, menor: 0.6 }; // igual a COMPRESSIONS no servidor
  const DPI_SCANNER = 300; // o agente sempre lê a 300 dpi, colorido
  const tamPagina = (id, o = atual()) => {
    const g = M.pags[id];
    const arq = ARQ[g.f];
    if (arq.tipo === 'pdf') return arq.blob.size / (arq.n || 1);
    if (o.cor === 'cor' && o.dpi >= DPI_SCANNER && o.comp === 'normal') return arq.blob.size; // vai como veio do scanner
    return TAM.get(chaveTam(id, o));
  };
  const reamostra = async (blob, cor, dpi, q) => {
    const bmp = await createImageBitmap(blob);
    const k = Math.min(1, dpi / DPI_SCANNER);
    const c = document.createElement('canvas');
    c.width = Math.max(1, Math.round(bmp.width * k));
    c.height = Math.max(1, Math.round(bmp.height * k));
    const g = c.getContext('2d', { willReadFrequently: cor === 'pb' });
    if (cor !== 'cor') g.filter = 'grayscale(1)';
    g.drawImage(bmp, 0, 0, c.width, c.height);
    if (bmp.close) bmp.close();
    if (cor === 'pb') {
      // o servidor grava em 1 bit (CCITT G4), que fica ~0,74 do deflate dos mesmos bits
      g.filter = 'none';
      const bits = tinta(g, c.width, c.height, Math.max(4, (12 * dpi) / 200));
      const n = await deflate(bits);
      c.width = 0; c.height = 0;
      return Math.round(n * 0.74) + 400;
    }
    const out = await new Promise((r) => c.toBlob(r, 'image/jpeg', q));
    c.width = 0; c.height = 0;
    return out ? out.size : 0;
  };
  const BW_CUT = 0.85; // igual a BW_CUT no servidor
  const tinta = (g, w, h, raio) => {
    // g já tem a página em cinza; devolve os bits (1 = papel) e pinta o resultado em preto e branco
    const fundo = document.createElement('canvas');
    fundo.width = w; fundo.height = h;
    const fg = fundo.getContext('2d', { willReadFrequently: true });
    fg.fillStyle = '#FFFFFF'; fg.fillRect(0, 0, w, h);
    fg.filter = `blur(${raio}px)`;
    fg.drawImage(g.canvas, 0, 0);
    const img = g.getImageData(0, 0, w, h);
    const d = img.data;
    const b = fg.getImageData(0, 0, w, h).data;
    const rb = Math.ceil(w / 8);
    const bits = new Uint8Array(rb * h);
    for (let y = 0; y < h; y += 1) {
      for (let x = 0; x < w; x += 1) {
        const i = (y * w + x) * 4;
        const ink = d[i] < b[i] * BW_CUT && d[i] < 215;
        const v = ink ? 0 : 255;
        d[i] = v; d[i + 1] = v; d[i + 2] = v;
        if (!ink) bits[y * rb + (x >> 3)] |= 0x80 >> (x & 7);
      }
    }
    g.putImageData(img, 0, 0);
    fundo.width = 0;
    return bits;
  };
  const deflate = async (bytes) => {
    if (typeof CompressionStream === 'undefined') return bytes.length * 0.09;
    const s = new Blob([bytes]).stream().pipeThrough(new CompressionStream('deflate'));
    return (await new Response(s).arrayBuffer()).byteLength;
  };
  let medindo = false;
  const mede = async () => {
    if (medindo || !M) return;
    medindo = true;
    try {
      for (;;) {
        if (!M || M.passo !== 3) break;
        let falta = null;
        for (const o of combos()) { const id = todas().find((x) => tamPagina(x, o) === undefined); if (id !== undefined) { falta = { id, o }; break; } }
        if (!falta) break;
        const { id, o } = falta;
        TAM.set(chaveTam(id, o), await reamostra(ARQ[M.pags[id].f].blob, o.cor, o.dpi, QJPEG[o.comp]).catch(() => ARQ[M.pags[id].f].blob.size));
        if (M && M.passo === 3) pintaTam();
      }
    } finally { medindo = false; }
  };
  const corDe = (id) => (ARQ[M.pags[id].f].tipo === 'img' && M.cor !== 'cor' ? M.cor : '');
  const PB = new Map(); // página → miniatura em preto e branco
  const folhaModo = (id, modo, extra = '') => {
    const c = ARQ[M.pags[id].f].tipo === 'img' && modo !== 'cor' ? modo : '';
    if (c !== 'pb') return folha(M.pags[id], `${c ? ` is-${c}` : ''}${extra}`);
    if (PB.has(id)) return folha({ ...M.pags[id], thumb: PB.get(id) }, ` is-pbok${extra}`);
    tingeThumb(id, 'pb').then((u) => { PB.set(id, u); if (M && M.passo === 3) pinta(); });
    return folha(M.pags[id], ` is-cinza${extra}`);
  };
  const folhaCor = (id, extra = '') => folhaModo(id, M.cor, extra);
  // miniatura da lateral com a cor do PDF (a da tela é colorida, como veio do scanner)
  const tingeThumb = async (id, modo) => {
    const p = M.pags[id];
    const cor = modo !== undefined ? (ARQ[p.f].tipo === 'img' && modo !== 'cor' ? modo : '') : corDe(id);
    if (!cor) return p.thumb;
    try {
      const bmp = await createImageBitmap(await (await fetch(p.thumb)).blob());
      const c = document.createElement('canvas');
      c.width = bmp.width; c.height = bmp.height;
      const g = c.getContext('2d', { willReadFrequently: cor === 'pb' });
      g.filter = 'grayscale(1)';
      g.drawImage(bmp, 0, 0);
      if (cor === 'pb') { g.filter = 'none'; tinta(g, c.width, c.height, Math.max(1.5, (12 * c.width) / 1654)); return c.toDataURL('image/png'); }
      return c.toDataURL('image/jpeg', 0.8);
    } catch { return p.thumb; }
  };
  // baixa o PDF como vai ficar, sem guardar nada
  const baixa = async (pages, nome) => {
    if (M.baixando) return;
    M.baixando = nome; M.erro = ''; pinta();
    try {
      const usados = [...new Set(pages.map((p) => M.pags[p].f))];
      const fd = new FormData();
      fd.set('csrf_token', ctx.csrf || '');
      usados.forEach((f) => fd.append('paginas', ARQ[f].blob, ARQ[f].tipo === 'pdf' ? ARQ[f].nome : `pagina-${f}.jpg`));
      fd.set('plano', JSON.stringify(pages.map((p) => { const g = M.pags[p]; return { f: usados.indexOf(g.f), p: g.p, r: g.r }; })));
      fd.set('cor', usados.some((f) => ARQ[f].tipo === 'img') ? M.cor : '');
      fd.set('qualidade', String(M.dpi));
      fd.set('compressao', M.comp);
      fd.set('nome', nome);
      const res = await fetch('/api/scanner/pdf/montar', { method: 'POST', body: fd, credentials: 'same-origin' });
      if (!res.ok || !(res.headers.get('Content-Type') || '').includes('pdf')) {
        const o = await res.json().catch(() => ({}));
        throw new Error(o.message || o.detail || 'Não foi possível montar o PDF. Tente de novo.');
      }
      const url = URL.createObjectURL(await res.blob());
      const a = document.createElement('a');
      a.href = url; a.download = `${nome || 'documento-digitalizado'}.pdf`;
      document.body.appendChild(a); a.click(); a.remove();
      setTimeout(() => URL.revokeObjectURL(url), 60000);
      if (ctx.avisa) ctx.avisa('PDF baixado. Nada foi guardado no SiSGeo.');
    } catch (e) { if (M) M.erro = e.message; }
    if (M) { M.baixando = ''; pinta(); }
  };
  const nomeBaixa = (k) => (M.modo === 'um' || M.itens.length < 2 ? (M.tipo || 'Documento digitalizado') : `Documento digitalizado - arquivo ${k + 1}`);
  const fmtTam = (b) => (b < 1024 * 1024 ? `${Math.max(1, Math.round(b / 1024))} KB` : `${(b / 1024 / 1024).toLocaleString('pt-BR', { maximumFractionDigits: 1, minimumFractionDigits: 1 })} MB`);
  const tamDe = (pages, o = atual()) => {
    let t = 0;
    for (const id of pages) { const v = tamPagina(id, o); if (v === undefined) return null; t += v; }
    return t + 1200 + pages.length * 600; // estrutura do PDF
  };
  const FMT = { cerca: (b) => `cerca de ${fmtTam(b)}`, aprox: (b) => `≈ ${fmtTam(b)}`, num: fmtTam };
  const txtTam = (pages, o = atual(), fmt = 'cerca') => { const t = tamDe(pages, o); return t === null ? '' : FMT[fmt](t); };
  // barra do painel: a escolha de agora perto do colorido (mesma qualidade e compressão)
  const razao = () => {
    const cur = tamDe(todas());
    const ref = tamDe(todas(), { ...atual(), cor: 'cor' });
    if (cur === null || ref === null || !ref) return null;
    const pct = Math.max(4, Math.min(100, Math.round((cur / ref) * 100)));
    if (M.cor === 'cor') return { pct, txt: 'Cores como no papel' };
    const r = ref / cur;
    return { pct, txt: r >= 1.5 ? `${r >= 10 ? Math.round(r) : r.toLocaleString('pt-BR', { maximumFractionDigits: 1 })}× menor que o colorido` : `${Math.max(1, Math.round((1 - cur / ref) * 100))}% menor que o colorido` };
  };
  // troca só os números (sem redesenhar a janela)
  const pintaTam = () => {
    if (!M) return;
    M.el.querySelectorAll('[data-dg-tam]').forEach((el) => {
      const pages = el.dataset.dgTam === 'tudo' ? todas() : (M.itens[Number(el.dataset.dgTam)] || { pages: [] }).pages;
      const t = txtTam(pages, comboDe(el.dataset.o), el.dataset.fmt || 'cerca');
      const vazio = el.dataset.fmt === 'cerca' || !el.dataset.fmt ? 'calculando…' : '…';
      el.classList.toggle('is-calc', !t);
      const v = el.querySelector('[data-dg-tam-v]');
      if (v && v.textContent !== (t || vazio)) { v.textContent = t || vazio; if (!reduz()) { el.classList.remove('is-novo'); void el.offsetWidth; el.classList.add('is-novo'); } }
    });
    const rz = razao();
    const barra = M.el.querySelector('[data-dg-barra]');
    if (barra && rz) { barra.style.width = `${rz.pct}%`; barra.parentElement.classList.remove('is-calc'); }
    const rt = M.el.querySelector('[data-dg-razao]');
    if (rt) rt.textContent = rz ? rz.txt : 'Calculando…';
  };
  const etiquetaTam = (chave, pages, grande) => { const t = txtTam(pages); return `<span class="dg-tam${grande ? ' is-g' : ''}${t ? '' : ' is-calc'}" data-dg-tam="${chave}">${ic('doc', 13)}<span>Tamanho estimado: <b data-dg-tam-v>${t || 'calculando…'}</b></span></span>`; };

  // etapa 2: páginas do scanner e de PDFs
  const novaPagina = (f, p, thumb) => { const id = M.prox++; M.pags[id] = { id, f, p, r: 0, thumb, novo: true }; return id; };
  const digitaliza = async () => {
    if (!M.dev || M.lendo) return;
    const route = M.dev.route || {};
    const hw = !!(M.dev.model && M.dev.model.duplex);
    const verso = M.verso;
    M.lendo = verso ? 'Lendo o verso…' : 'Lendo a página no scanner…'; M.erro = ''; pinta();
    try {
      const out = await agente('/escanear', { source: route.source, address: route.address, dpi: 300, color: 'cor', duplex: hw && M.duplex }, 240000);
      if (!M) return;
      for (const b64 of out.pages || []) {
        const bin = atob(b64); const u8 = new Uint8Array(bin.length);
        for (let i = 0; i < bin.length; i += 1) u8[i] = bin.charCodeAt(i);
        const blob = new Blob([u8], { type: 'image/jpeg' });
        const bmp = await bitmap(blob);
        ARQ.push({ blob, tipo: 'img', nome: 'scanner.jpg', big: {} });
        const id = novaPagina(ARQ.length - 1, null, desenha(bmp, 240).toDataURL('image/jpeg', 0.72));
        M.pags[id].src = URL.createObjectURL(blob);
        if (M.blank && emBranco(bmp)) M.fora.unshift({ id: `i${id}`, pages: [id], motivo: 'Em branco (tirada sozinha)', at: M.itens.length });
        else M.itens.push({ id: `i${id}`, pages: [id] });
      }
      M.verso = M.duplex && !hw && !verso; // no vidro: avisa a hora de virar a folha
      if ((out.pages || []).length) { guardaUltimo(M.dev); M.conf = 'pronto'; }
    } catch (e) { if (M) { M.erro = e.message; if (M.conf) setTimeout(confere, 0); } }
    if (M) { M.lendo = ''; pinta(); }
  };
  const enviaPdf = async (file) => {
    if (!file || !M) return;
    const nome = file.name.length > 26 ? `${file.name.slice(0, 16)}…${file.name.slice(-7)}` : file.name;
    const nota = (n) => { M.nota = n; const t = Date.now(); M.notaT = t; setTimeout(() => { if (M && M.notaT === t) { M.nota = null; pinta(); } }, 6000); pinta(); };
    if (!/\.pdf$/i.test(file.name) && file.type !== 'application/pdf') { nota({ erro: true, txt: `“${nome}” não é PDF. Envie um arquivo PDF.` }); return; }
    M.lendo = 'Abrindo o PDF e separando as páginas…'; M.nota = null; pinta();
    try {
      const out = await form('/api/scanner/pdf/paginas', { arquivo: [[file, file.name]] });
      if (!M) return;
      ARQ.push({ blob: file, tipo: 'pdf', nome: file.name, big: {}, n: out.thumbs.length });
      const f = ARQ.length - 1;
      const ids = out.thumbs.map((t, i) => novaPagina(f, i, t));
      const id = `p${ids[0]}`;
      M.itens.push({ id, pages: ids });
      M.lendo = '';
      nota({ item: id, txt: ids.length === 1 ? `“${nome}” entrou com 1 página.` : `“${nome}” entrou com ${ids.length} páginas, juntas num grupo.` });
    } catch (e) { if (M) { M.lendo = ''; nota({ erro: true, txt: e.message }); } }
  };
  const idx = (id) => M.itens.findIndex((i) => i.id === id);
  const exclui = (ids, motivo = 'Excluída por você') => {
    const sai = M.itens.filter((i) => ids.includes(i.id));
    sai.forEach((i) => M.fora.unshift({ ...i, motivo, at: idx(i.id) }));
    M.itens = M.itens.filter((i) => !ids.includes(i.id));
    ids.forEach((i) => M.sel.delete(i));
    M.menu = null;
    M.flash = sai.length > 1 ? `${sai.length} arquivos foram para Arquivos excluídos` : 'Foi para Arquivos excluídos';
  };
  const volta = (id) => {
    const r = M.fora.find((x) => x.id === id);
    if (!r) return;
    M.itens.splice(Math.min(r.at, M.itens.length), 0, { id: r.id, pages: r.pages });
    M.fora = M.fora.filter((x) => x.id !== id);
  };
  const junta = (ids, alvoId) => {
    const ordem = alvoId ? [alvoId, ...ids.filter((i) => i !== alvoId)] : M.itens.filter((i) => ids.includes(i.id)).map((i) => i.id);
    const base = M.itens.find((i) => i.id === ordem[0]);
    base.pages = ordem.flatMap((id) => M.itens.find((i) => i.id === id).pages);
    M.itens = M.itens.filter((i) => i === base || !ordem.includes(i.id));
    M.sel.clear(); M.menu = null;
    M.flash = `Agrupado: ${paginas(base.pages.length)} num documento`;
  };
  const separa = (id) => {
    const at = idx(id);
    const it = M.itens[at];
    M.itens.splice(at, 1, ...it.pages.map((p) => ({ id: `i${p}`, pages: [p] })));
    M.menu = null; M.flash = 'Grupo desfeito';
  };
  const gira = (id, g) => { M.itens.find((i) => i.id === id).pages.forEach((p) => { M.pags[p].r = (M.pags[p].r + g + 360) % 360; }); M.menu = null; };

  // conclui: cada arquivo vira um rascunho no servidor (PDF + leitura) e vai para a bandeja
  const concluir = async () => {
    if (!M.itens.length || M.enviando) return;
    const um = M.modo === 'um' || M.itens.length < 2;
    const grupos = um ? [{ pages: todas() }] : M.itens.map((i) => ({ pages: i.pages }));
    const tipoTxt = um ? M.tipo.trim() : '';
    M.erro = '';
    const novos = [];
    try {
      for (let k = 0; k < grupos.length; k += 1) {
        M.enviando = grupos.length > 1 ? `Lendo o arquivo ${k + 1} de ${grupos.length}…` : 'Montando o PDF e lendo o documento…';
        pinta();
        novos.push(await sobe(grupos[k].pages, tipoTxt, um ? M.alvo : null));
        if (!M) return;
      }
    } catch (e) {
      if (M) { M.enviando = ''; M.erro = `${e.message}${novos.length ? ` (${pl(novos.length, 'arquivo já foi', 'arquivos já foram')} para a lateral)` : ''}`; T.push(...novos); salvaT(); pinta(); }
      return;
    }
    T.push(...novos); salvaT();
    fechar();
    ctx.avisa(novos.length === 1 ? 'O arquivo está na lateral. Arraste para a lista ou salve como novo.' : `${novos.length} arquivos na lateral. Arraste cada um para a lista ou salve como novo.`);
    ctx.redesenha();
  };
  const sobe = async (pages, tipoTxt, alvo) => {
    const usados = [...new Set(pages.map((p) => M.pags[p].f))];
    const pl2 = pages.map((p) => { const g = M.pags[p]; return { f: usados.indexOf(g.f), p: g.p, r: g.r }; });
    const temImg = usados.some((f) => ARQ[f].tipo === 'img');
    const leitor = alvo ? ({ cne: 'ibama_cne' }[alvo.k] || (String(alvo.k).startsWith('matricula') ? 'matricula' : alvo.k)) : leitorDe(tipoTxt);
    const r = M.dev && M.dev.route;
    const out = await form('/api/scanner/digitalizacoes', {
      paginas: usados.map((f) => [ARQ[f].blob, ARQ[f].tipo === 'pdf' ? ARQ[f].nome : `pagina-${f}.jpg`]),
      plano: JSON.stringify(pl2), tipo: leitor && NOMES.some(([, k]) => k === leitor) ? leitor : '', cor: temImg ? M.cor : '', qualidade: String(M.dpi), compressao: M.comp,
      origem: temImg && r ? r.source : 'arquivo', modelo: temImg && M.dev && M.dev.model ? M.dev.model.id : '', scanner: temImg && M.dev ? M.dev.name : '', destino: 'sisgeo',
    });
    const s = out.scan;
    const lido = s.reading || {};
    return {
      id: s.id, pdf: s.pdf_url, pages: s.pages, ate: s.expires_at || '', criado: Date.now(), kind: s.kind || '', partes: lido.parts || [], thumb: await tingeThumb(pages[0]), r: M.pags[pages[0]].r,
      nome: alvo ? alvo.nome : tipoTxt || lido.title || 'Documento digitalizado', alvo: alvo ? alvo.chave : '', plano: { arq: usados, itens: pl2 },
    };
  };

  // ------------------------------------------------------------ desenho da janela
  const PASSOS = ['Scanner', 'Digitalizar', 'Configurar'];
  const bt = (cls, t, attrs = '', icone = '') => `<button type="button" class="dg-b ${cls}" ${attrs}>${icone ? ic(icone, 17) : ''}<span>${t}</span></button>`;
  const chave = (on, t, d, attr) => `<button type="button" class="dg-sw" role="switch" aria-checked="${on}" ${attr}><span class="dg-sw-t"><i></i></span><span class="dg-sw-x"><b>${t}</b>${d ? `<small>${d}</small>` : ''}</span></button>`;
  const folha = (p, extra = '') => `<span class="dg-fl${extra}"><img src="${esc(p.thumb)}" alt="" style="transform:rotate(${p.r}deg)${p.r % 180 ? ';scale:.72' : ''}" draggable="false"></span>`;
  const cab = () => {
    const ondeVai = M.alvo ? `${esc(M.alvo.nome)} · ${esc(M.alvo.de)} (você confirma antes de guardar)` : 'a lateral da página, para você escolher onde guardar';
    const st = PASSOS.map((t, i) => { const n = i + 1; const c = n < M.passo ? 'is-feito' : n === M.passo ? 'is-agora' : ''; return `<li class="${c}"><span>${n < M.passo ? ic('ok', 14, 2.4) : n}</span>${t}</li>`; }).join('');
    return `<header class="dg-cab"><span class="dg-cab-i">${ic('scan', 20)}</span><div class="dg-cab-t"><h2 id="dg-tt">Digitalizar documento</h2><small>Vai para: <b>${ondeVai}</b></small></div>
      <button type="button" class="dg-x" data-dg="fechar" aria-label="Fechar">${ic('x', 18, 2)}</button></header><ol class="dg-passos">${st}</ol>`;
  };
  const rotaTxt = (r) => (!r ? '' : { escl: 'Pela rede Wi-Fi', twain: 'Pelo cabo USB (TWAIN)', wia: 'Pelo cabo USB (WIA)', ica: 'Pelo driver do Mac', sane: 'Pelo cabo USB' }[r.source] || 'Pronto para digitalizar');
  const nomeDev = (d) => (d && d.model ? d.model.label : d ? d.name : '');
  const corpoScanner = () => {
    const so = () => `<button type="button" class="dg-lk" data-dg="sopdf">${ic('up', 15)}Não tenho scanner: só enviar PDF do computador</button>`;
    if (M.ag === 'buscando' || M.ag === 'listando' || M.ag === 'autorizando') {
      const t = { buscando: 'Procurando o SiSFarm Scanner neste computador…', listando: 'Procurando o scanner ligado…', autorizando: 'Confirme na janela que abriu no seu computador…' }[M.ag];
      return `<div class="dg-vz"><span class="dg-gira" aria-hidden="true"></span><b>${t}</b>${M.ag === 'autorizando' ? '<small>O SiSFarm Scanner pergunta se este site pode usar o scanner. Clique em Permitir.</small>' : ''}</div>`;
    }
    if (M.ag === 'sem' || M.ag === 'velho') {
      const b = M.baixar;
      const velho = M.ag === 'velho';
      const mac = /Mac/i.test(navigator.userAgent);
      const links = b ? (mac ? ['mac_apple', 'mac_intel'] : ['windows']).map((k) => `<a class="dg-b ${k === 'mac_intel' ? 'is-sec' : 'is-pri'}" href="${esc(b.downloads[k])}">${ic('baixar', 17)}<span>${esc(b.labels[k])}</span></a>`).join('') : '';
      return `<div class="dg-inst"><span class="dg-inst-i">${ic('scan', 26)}</span><div><h3>${velho ? 'Atualize o SiSFarm Scanner' : 'Instale o SiSFarm Scanner'}</h3><p>${velho ? 'O SiSFarm Scanner deste computador é de uma versão antiga e não reconhece este endereço do site. Baixe a versão nova e instale por cima: nada se perde.' : 'É um programa pequeno e gratuito que deixa o site usar o scanner deste computador. Instale uma vez só.'}</p>
        <div class="dg-inst-b">${links || '<span class="dg-gira" aria-hidden="true"></span>'}</div>
        <ol class="dg-inst-p"><li>Baixe e abra o instalador.</li><li>Ligue o scanner no computador ou na mesma rede Wi-Fi.</li><li>Volte aqui e clique em <b>Procurar de novo</b>.</li></ol>
        <div class="dg-inst-b">${bt('is-sec', 'Procurar de novo', 'data-dg="procura"', 'busca')}</div>${so()}</div></div>`;
    }
    if (M.ag === 'pede') {
      return `<div class="dg-inst"><span class="dg-inst-i">${ic('escudo', 26)}</span><div><h3>Permita o uso do scanner</h3><p>Achamos o SiSFarm Scanner. Na primeira vez, ele pergunta no seu computador se este site pode usar o scanner.</p>
        ${M.agMsg ? `<p class="dg-err">${ic('alerta', 15)}${esc(M.agMsg)}</p>` : ''}<div class="dg-inst-b">${bt('is-pri', 'Permitir o uso do scanner', 'data-dg="autoriza"', 'escudo')}</div>${so()}</div></div>`;
    }
    if (M.ag === 'erro') return `<div class="dg-vz"><b>${esc(M.agMsg)}</b><div class="dg-inst-b">${bt('is-sec', 'Procurar de novo', 'data-dg="procura"', 'busca')}</div>${so()}</div>`;
    const usaveis = M.devs.filter((d) => d.usable);
    const semDriver = M.devs.filter((d) => d.needs_driver);
    if (!usaveis.length) {
      return `<div class="dg-inst"><span class="dg-inst-i">${ic('alerta', 26)}</span><div><h3>Nenhum scanner pronto</h3><p>${semDriver.length ? esc(semDriver[0].warnings[semDriver[0].warnings.length - 1]) : 'Ligue o scanner no computador ou na mesma rede Wi-Fi e procure de novo.'}</p>
        <div class="dg-inst-b">${bt('is-sec', 'Procurar de novo', 'data-dg="procura"', 'busca')}</div>${so()}</div></div>`;
    }
    return `<div class="dg-devs" role="radiogroup" aria-label="Scanner">${usaveis.map((d, i) => `<button type="button" role="radio" class="dg-dev" aria-checked="${M.dev === d}" data-dg="dev" data-i="${i}">
        <span class="dg-dev-i">${ic('scan', 22)}</span><span class="dg-dev-t"><small>${M.dev === d ? 'Achamos o seu scanner' : 'Scanner encontrado'}</small><b>${esc(nomeDev(d))}</b><span>${ic('wifi', 14)}${rotaTxt(d.route)} · pronto para digitalizar</span>
        ${(d.warnings || []).map((w) => `<em>${esc(w)}</em>`).join('')}</span><span class="dg-dev-ck">${ic('ok', 14, 2.6)}</span></button>`).join('')}</div>${so()}`;
  };
  const rodapeScanner = () => `<span></span>${bt('is-pri', 'Continuar', `data-dg="passo2"${M.dev ? '' : ' disabled'}`, 'dir')}`;

  const cartao = (it, k) => {
    const n = it.pages.length;
    const p0 = M.pags[it.pages[0]];
    const sel = M.sel.has(it.id);
    const rot = paginas(n); // cada arquivo conta as próprias páginas (não a posição no conjunto)
    const novo = p0.novo ? ' is-novo' : '';
    p0.novo = false;
    return `<div class="dg-it${sel ? ' is-sel' : ''}${novo}${M.solta === it.id ? ' is-alvo' : ''}${M.arrasta === it.id ? ' is-arr' : ''}" data-dg-it="${it.id}" data-col="${k % 5}">
      <span class="dg-ck"><input type="checkbox" class="dt-check" ${sel ? 'checked' : ''} data-dg="sel" aria-label="Selecionar o arquivo ${k + 1} (${rot})"></span>
      <button type="button" class="dg-mn-b" data-dg="menu" aria-haspopup="menu" aria-expanded="${M.menu === it.id}" aria-label="Opções do arquivo ${k + 1}">${ic('dots', 18, 3)}</button>
      <div class="dg-it-f${n > 1 ? ' is-pilha' : ''}" title="Dois cliques abrem a página">${folha(p0)}</div>
      <small>${rot}</small>${M.menu === it.id ? menuDe(it, k) : ''}</div>`;
  };
  const menuDe = (it, k) => {
    const mi = (a, i, t, c = '') => `<button type="button" role="menuitem" class="${c}" data-dg="${a}">${ic(i, 17)}${t}</button>`;
    const pos = `${k % 5 < 3 ? 'is-esq' : 'is-dir'}${Math.floor(k / 5) > 0 ? ' is-cima' : ''}`;
    return `<div class="dg-mn ${pos}" role="menu">${mi('ver', 'eye', it.pages.length > 1 ? 'Ver páginas' : 'Ver página')}${mi('gira-d', 'rotr', 'Girar para a direita')}${mi('gira-e', 'rotl', 'Girar para a esquerda')}
      ${it.pages.length > 1 ? mi('separa', 'sep', 'Desagrupar') : ''}<hr>${mi('exclui', 'lixo', 'Excluir arquivo', 'is-del')}</div>`;
  };
  const corpoDigitalizar = () => {
    const d = M.dev;
    const N = todas().length;
    const R = M.fora.reduce((a, r) => a + r.pages.length, 0);
    const aviso = { sem: 'O SiSFarm Scanner não respondeu. Abra o programa e procure de novo.', sumiu: 'Não achamos este scanner agora. Confira se está ligado e no cabo ou na rede.' }[M.conf];
    const linha = M.conf === 'conferindo' ? `<span class="dg-conf"><span class="dg-gira is-p" aria-hidden="true"></span>Conferindo o scanner…</span>`
      : aviso ? `<span class="dg-conf is-av">${ic('alerta', 14)}${aviso}</span>` : `<span>${ic('wifi', 14)}${rotaTxt(d && d.route)}</span>`;
    const card = d ? `<div class="dg-achou${aviso ? ' is-av' : ''}" aria-live="polite"><span class="dg-dev-i">${ic('scan', 22)}</span><span class="dg-dev-t"><small>Scanner</small><b>${esc(nomeDev(d))}</b>${linha}</span><span class="dg-achou-b">${aviso ? bt('is-sec', 'Procurar de novo', 'data-dg="confere"', 'busca') : ''}${bt('is-sec', 'Trocar', 'data-dg="passo1"', 'troca')}</span></div>`
      : `<div class="dg-achou is-sem"><span class="dg-dev-i">${ic('up', 22)}</span><span class="dg-dev-t"><small>Sem scanner</small><b>Envie o PDF do computador</b><span>Para usar o scanner, instale o SiSFarm Scanner.</span></span>${bt('is-sec', 'Usar scanner', 'data-dg="passo1"', 'scan')}</div>`;
    const lab = M.lendo ? 'Lendo…' : M.verso ? 'Digitalizar o verso' : N || R ? 'Digitalizar outra' : 'Digitalizar página';
    const nota = M.nota ? `<div class="dg-nota${M.nota.erro ? ' is-err' : ''}"><span>${ic(M.nota.erro ? 'alerta' : 'doc', 15)}<em title="${esc(M.nota.txt)}">${esc(M.nota.txt)}</em></span>${!M.nota.erro && (M.itens.find((i) => i.id === M.nota.item) || { pages: [] }).pages.length > 1 ? bt('is-sec is-p', 'Desagrupar as páginas', 'data-dg="nota-separa"', 'sep') : ''}</div>` : '';
    const grade = M.aba === 'doc'
      ? (M.itens.length ? `<div class="dg-grade" data-dg-grade>${M.itens.map(cartao).join('')}</div>` : `<div class="dg-vazio"><p>${d ? 'Coloque a folha no vidro e clique em <b>Digitalizar página</b>, ou arraste um PDF para cá.' : 'Arraste um PDF para cá ou clique em <b>Enviar PDF do computador</b>.'}</p></div>`)
      : (M.fora.length ? `${M.fora.length > 1 ? `<div class="dg-fora-h">${bt('is-sec is-p', 'Voltar todas para o documento', 'data-dg="volta-todas"', 'voltar')}</div>` : ''}<div class="dg-grade">${M.fora.map((r) => `<div class="dg-it is-fora"><div class="dg-it-f">${folha(M.pags[r.pages[0]])}</div><small>${esc(r.motivo)}</small>${bt('is-sec is-p', 'Voltar', `data-dg="volta" data-id="${r.id}"`, 'voltar')}</div>`).join('')}</div>`
        : '<div class="dg-vazio"><p>Nenhum arquivo excluído.</p></div>');
    const nSel = M.sel.size;
    const todasSel = M.itens.length && nSel === M.itens.length;
    return `<div class="dg-d">${card}</div><div class="dg-dd">
      <div class="dg-esq">${chave(M.blank, 'Tirar páginas em branco', 'Vão para Arquivos excluídos sozinhas', 'data-dg="blank"')}
        ${chave(M.duplex, 'Frente e verso', d && d.model && d.model.duplex ? 'O scanner lê os dois lados' : 'No vidro, avisamos a hora de virar a folha', `data-dg="duplex"${d ? '' : ' disabled'}`)}
        <button type="button" class="dg-b is-pri is-g" data-dg="digitaliza"${!d || M.lendo || ['conferindo', 'sem', 'sumiu'].includes(M.conf) ? ' disabled' : ''}>${ic('scan', 18)}<span>${lab}</span></button>
        ${M.lendo ? `<p class="dg-info"><span class="dg-gira is-p" aria-hidden="true"></span>${esc(M.lendo)}</p>` : ''}
        ${M.verso && !M.lendo ? `<p class="dg-info">${ic('troca', 15)}Vire a folha no vidro e clique em Digitalizar o verso.</p>` : ''}
        ${M.erro ? `<p class="dg-err">${ic('alerta', 15)}${esc(M.erro)}</p>` : ''}
        <div class="dg-ou"><span></span>ou<span></span></div>
        <label class="dg-up">${ic('up', 18)}<span>Enviar PDF do computador</span><input type="file" accept="application/pdf,.pdf" data-dg-pdf></label>
        <small class="dg-dica">Ou arraste o PDF para o quadro ao lado. Depois é só separar as páginas.</small>${nota}</div>
      <div class="dg-quadro" data-dg-quadro>
        <div class="dg-abas" role="tablist"><button type="button" role="tab" aria-selected="${M.aba === 'doc'}" data-dg="aba-doc">No documento<span>${N}</span></button><button type="button" role="tab" aria-selected="${M.aba === 'rem'}" data-dg="aba-rem">Arquivos excluídos<span>${R}</span></button>
          ${M.aba === 'doc' && M.itens.length ? chave(!!todasSel, 'Selecionar todas', '', 'data-dg="todas"').replace('dg-sw"', 'dg-sw is-p"') : ''}</div>
        ${nSel && M.aba === 'doc' ? `<div class="dg-selbar"><b>${pl(nSel, 'selecionado', 'selecionados')}</b>${nSel > 1 ? bt('is-pri is-p', 'Agrupar', 'data-dg="agrupa"', 'grp') : ''}${bt('is-sec is-p is-del', 'Excluir', 'data-dg="exclui-sel"', 'lixo')}${bt('is-gh is-p', 'Limpar seleção', 'data-dg="limpa"')}</div>` : ''}
        <div class="dg-area">${grade}<div class="dg-solta" aria-hidden="true"><span>${ic('up', 24)}</span><b>Solte o PDF para trazer as páginas</b><small>Elas entram juntas, como um grupo</small></div></div>
      </div></div>
      <p class="dg-leg">${ic('mouse', 15)}Quadradinho seleciona · dois cliques abrem a página · botão direito mostra as opções · arraste sobre outra para agrupar</p>`;
  };
  const rodapeDigitalizar = () => `<span class="dg-ft-t">${M.flash ? esc(M.flash) : todas().length ? `${paginas(todas().length)} no documento` : 'Nenhuma página ainda.'}</span>${bt('is-pri', 'Continuar', `data-dg="passo3"${M.itens.length ? '' : ' disabled'}`, 'dir')}`;

  const seg = (lista, atual, attr) => `<div class="dg-seg" role="group">${lista.map(([v, t, h]) => `<button type="button" aria-pressed="${atual === v}" ${attr}="${v}"><b>${t}</b>${h ? `<small>${h}</small>` : ''}</button>`).join('')}</div>`;
  const corpoConfig = () => {
    const um = M.modo === 'um' || M.itens.length < 2;
    const N = todas().length;
    const scan = temScanner();
    const pImg = todas().find((id) => ARQ[M.pags[id].f].tipo === 'img');
    const tamEm = (o, fmt, cls = '') => `<span class="${cls}${txtTam(todas(), comboDe(o), fmt) ? '' : ' is-calc'}" data-dg-tam="tudo" data-o="${o}" data-fmt="${fmt}"><span data-dg-tam-v>${txtTam(todas(), comboDe(o), fmt) || '…'}</span></span>`;
    const arqs = M.itens.map((it, k) => `<li>${ic('doc', 16)}<b>Arquivo ${k + 1}</b><span>${paginas(it.pages.length)}</span>${etiquetaTam(String(k), it.pages)}<button type="button" class="dg-ib dg-baixa" data-dg="baixa" data-k="${k}" aria-label="Baixar o arquivo ${k + 1} em PDF" title="Baixar PDF"${M.baixando || M.enviando ? ' disabled' : ''}>${M.baixando === nomeBaixa(k) ? '<span class="dg-gira is-p" aria-hidden="true"></span>' : ic('baixar', 17)}</button></li>`).join('');
    // cor: três cartões com a página naquela cor e o tamanho de cada uma
    const CORES = [['cor', 'Colorido', 'fiel ao papel'], ['cinza', 'Cinza', 'tons de cinza'], ['pb', 'Preto e branco', 'texto nítido, mais leve']];
    const cores = CORES.map(([v, t, h]) => `<button type="button" class="dg-cor-op" aria-pressed="${M.cor === v}" data-dg-cor="${v}">${M.cor === v ? `<span class="dg-cor-ok" aria-hidden="true">${ic('ok', 13, 3)}</span>` : ''}${pImg !== undefined ? folhaModo(pImg, v, ' dg-cor-fl') : ''}<span class="dg-cor-t"><b>${t}</b><small>${h}</small></span>${tamEm(`cor=${v}`, 'aprox', 'dg-cor-tam')}</button>`).join('');
    const segTam = (lista, atualV, attr, chave) => `<div class="dg-seg is-tam" role="group">${lista.map(([v, t, h]) => `<button type="button" aria-pressed="${atualV === v}" ${attr}="${v}"><span><b>${t}</b><small>${h}</small></span>${tamEm(`${chave}=${v}`, 'aprox', 'dg-seg-tam')}</button>`).join('')}</div>`;
    const daLista = M.tipo && NOMES.some(([n]) => n === M.tipo);
    const esq = `<div class="dg-cfg">
      ${M.itens.length > 1 ? `<div class="dg-c"><span class="dg-rot">Como guardar?</span>${seg([['um', 'Tudo num arquivo só', 'um documento'], ['grupo', 'Um arquivo por grupo', `${M.itens.length} arquivos`]], M.modo, 'data-dg-modo')}</div>` : ''}
      ${um ? `<div class="dg-c dg-combo"><label class="dg-rot" for="dg-tipo">Que documento é?</label><div class="dg-combo-c"><span>${ic('busca', 16)}</span><input id="dg-tipo" type="text" role="combobox" aria-expanded="false" aria-controls="dg-tipo-l" aria-autocomplete="list" autocomplete="off" value="${esc(M.tipo)}" placeholder="Busque ou escreva o nome" data-dg-tipo>
          ${daLista ? '<span class="dg-combo-tag">da lista</span>' : ''}${M.tipo ? `<button type="button" class="dg-combo-x" data-dg="tipo-limpa" aria-label="Limpar">${ic('x', 15, 2)}</button>` : ''}</div><ul class="dg-combo-l" id="dg-tipo-l" role="listbox" hidden></ul>
          <small class="dg-dica">${M.alvo ? 'O SiSGeo confere se é mesmo este documento ao ler.' : 'Sem escolher, o SiSGeo tenta reconhecer sozinho.'}</small></div>`
    : `<div class="dg-c"><span class="dg-rot">Arquivos que vão para a lateral</span><ul class="dg-arqs">${arqs}</ul><small class="dg-dica">Você diz o que é cada um ao soltar na lista ou salvar como novo.</small></div>`}
      ${scan ? `<div class="dg-c"><div class="dg-rot-l"><span class="dg-rot">Cor do PDF</span><small>tamanho do arquivo</small></div><div class="dg-cores" role="group" aria-label="Cor do PDF">${cores}</div></div>
      <div class="dg-c"><span class="dg-rot">Qualidade</span>${segTam([['200', '200 dpi', 'recomendado'], ['300', '300 dpi', 'mais nítido']], String(M.dpi), 'data-dg-dpi', 'dpi')}</div>
      ${M.cor === 'pb' ? '' : `<div class="dg-c"><span class="dg-rot">Compressão</span>${segTam([['menor', 'Menor arquivo', 'recomendado'], ['normal', 'Normal', 'imagem mais fiel']], M.comp, 'data-dg-comp', 'comp')}</div>`}
      <p class="dg-nota-cfg${M.cor === 'pb' ? ' is-pb' : ''}">${ic(M.cor === 'pb' ? 'folha' : 'info', 17)}<span>${M.cor === 'pb' ? '<b>Preto e branco já sai no formato mais leve</b>, sem perder letra fraca, carimbo nem assinatura. ' : ''}Cor, qualidade e compressão valem para as páginas do scanner; PDFs enviados ficam como vieram.</span></p>`
    : `<p class="dg-nota-cfg">${ic('info', 17)}<span>PDF enviado do computador entra como veio: cor e qualidade não mudam.</span></p>`}
      ${M.erro ? `<p class="dg-err">${ic('alerta', 15)}${esc(M.erro)}</p>` : ''}</div>`;
    // "Como vai ficar": a página na cor escolhida, o tamanho e a barra perto do colorido
    const rz = scan ? razao() : null;
    const chips = scan ? [CORES.find(([v]) => v === M.cor)[1], `${M.dpi} dpi`, M.cor === 'pb' ? '' : (M.comp === 'menor' ? 'Menor arquivo' : 'Compressão normal'), 'PDF'].filter(Boolean) : ['PDF enviado', 'como veio'];
    const dir = `<aside class="dg-como" aria-label="Como vai ficar">
      <div class="dg-como-h"><span>Como vai ficar</span><span class="dg-pill">${um ? paginas(N) : `${M.itens.length} arquivos · ${paginas(N)}`}</span></div>
      <div class="dg-como-f"><span class="dg-como-pilha" aria-hidden="true"></span>${folhaCor(todas()[0], ' dg-como-fl')}</div>
      <div class="dg-como-t">
        <div class="dg-como-n"><span>Tamanho estimado</span>${tamEm('', 'num', 'dg-como-v')}</div>
        ${scan ? `<div class="dg-barra${rz ? '' : ' is-calc'}" role="img" aria-label="Tamanho perto do colorido"><span data-dg-barra style="width:${rz ? rz.pct : 100}%"></span></div><small class="dg-razao" data-dg-razao>${rz ? rz.txt : 'Calculando…'}</small>` : ''}
        <div class="dg-chips">${chips.map((c) => `<span>${c}</span>`).join('')}</div>
      </div>
      ${um ? `<button type="button" class="dg-b is-sec dg-baixa-pdf" data-dg="baixa" data-k="-1"${M.baixando || M.enviando ? ' disabled' : ''}>${M.baixando ? '<span class="dg-gira is-p" aria-hidden="true"></span><span>Montando o PDF…</span>' : `${ic('baixar', 17)}<span>Baixar PDF</span>`}</button>` : ''}
      <p class="dg-como-nota">${ic('info', 15)}<span>Nada é guardado agora: ${um ? 'o arquivo vai' : 'os arquivos vão'} para a lateral da página e você confere antes de guardar.</span></p>
    </aside>`;
    return `<div class="dg-cfg3">${esq}${dir}</div>`;
  };
  const rodapeConfig = () => {
    const um = M.modo === 'um' || M.itens.length < 2;
    const nome = um ? (M.tipo || 'Documento digitalizado') : `${M.itens.length} arquivos`;
    const t = txtTam(todas(), atual(), 'aprox');
    const res = `<span class="dg-ft-res"><span data-dg-res-nome>${esc(nome)}</span> · ${paginas(todas().length)} · <span data-dg-tam="tudo" data-fmt="aprox"><span data-dg-tam-v>${t || '…'}</span></span></span>`;
    return `${bt('is-sec', 'Voltar às páginas', `data-dg="passo2"${M.enviando ? ' disabled' : ''}`, 'esq')}<span class="dg-ft-t">${M.enviando ? `<span class="dg-gira is-p" aria-hidden="true"></span>${esc(M.enviando)}` : res}</span>${bt('is-pri', 'Concluir digitalização', `data-dg="concluir"${M.enviando ? ' disabled' : ''}`, 'ok')}`;
  };

  // ---- visualização ampliada: um elemento só, atualizado no lugar (redesenhar a janela fazia a folha piscar)
  const ZMIN = 0.5;
  const ZMAX = 6;
  const abreVer = (pages) => {
    M.menu = null;
    M.ver = { pages, i: 0, z: 1, tx: 0, ty: 0 };
    const el = document.createElement('div');
    el.className = 'dg-ver';
    el.setAttribute('role', 'dialog');
    el.setAttribute('aria-modal', 'true');
    el.innerHTML = `<div class="dg-ver-c">${pages.length > 1 ? `<button type="button" class="dg-ib" data-dg="v-ant" aria-label="Página anterior">${ic('esq', 18)}</button>` : ''}<b data-v-tt></b>${pages.length > 1 ? `<button type="button" class="dg-ib" data-dg="v-prox" aria-label="Próxima página">${ic('dir', 18)}</button>` : ''}
      <span class="dg-sp"></span><button type="button" class="dg-ib" data-dg="v-menos" aria-label="Diminuir">${ic('menos', 18)}</button><span class="dg-zoom" data-v-z aria-live="polite"></span><button type="button" class="dg-ib" data-dg="v-mais" aria-label="Aumentar">${ic('mais', 18)}</button>
      ${bt('is-sec is-p', 'Girar', 'data-dg="v-gira"', 'rotr')}<button type="button" class="dg-ib" data-dg="v-fecha" aria-label="Fechar">${ic('x', 18, 2)}</button></div>
      <div class="dg-ver-a" data-v-a><img class="dg-ver-img" alt="" draggable="false"></div><p class="dg-ver-d">${ic('mouse', 14)}${/Mac/i.test(navigator.platform) ? 'Cmd' : 'Ctrl'} + rolagem aproxima · arraste para mover a folha</p>`;
    M.verEl = el;
    M.el.querySelector('.dg-jan').appendChild(el);
    ligaVer(el);
    mostraPagina();
    el.querySelector('[data-dg="v-fecha"]').focus({ preventScroll: true });
  };
  const fechaVer = () => {
    if (M.verEl) M.verEl.remove();
    M.verEl = null;
    M.ver = null;
    pinta(); // o giro feito na visualização aparece no cartão
  };
  const tamanhoBase = () => {
    // a folha cabe inteira na área (considerando o giro); o zoom multiplica esse tamanho
    const img = M.verEl.querySelector('.dg-ver-img');
    const area = M.verEl.querySelector('[data-v-a]');
    const p = M.pags[M.ver.pages[M.ver.i]];
    const nw = img.naturalWidth || 210;
    const nh = img.naturalHeight || 297;
    const deitada = p.r % 180 !== 0;
    const cw = area.clientWidth - 32;
    const ch = area.clientHeight - 32;
    const fit = Math.min(cw / (deitada ? nh : nw), ch / (deitada ? nw : nh));
    return { w: nw * fit, h: nh * fit, deitada, cw: area.clientWidth, ch: area.clientHeight };
  };
  const aplica = (anima = true) => {
    const v = M.ver;
    if (!v || !M.verEl) return;
    const img = M.verEl.querySelector('.dg-ver-img');
    const area = M.verEl.querySelector('[data-v-a]');
    const p = M.pags[v.pages[v.i]];
    const b = tamanhoBase();
    // não deixa a folha sumir da área: sobra no máximo metade dela para fora
    const lw = (b.deitada ? b.h : b.w) * v.z;
    const lh = (b.deitada ? b.w : b.h) * v.z;
    const mx = Math.max(0, (lw - b.cw) / 2 + 40);
    const my = Math.max(0, (lh - b.ch) / 2 + 40);
    if (v.z <= 1) { v.tx = 0; v.ty = 0; }
    v.tx = Math.max(-mx, Math.min(mx, v.tx));
    v.ty = Math.max(-my, Math.min(my, v.ty));
    img.style.width = `${b.w}px`;
    img.style.height = `${b.h}px`;
    img.classList.toggle('is-anim', anima && !reduz());
    img.style.transform = `translate(-50%, -50%) translate(${v.tx}px, ${v.ty}px) scale(${v.z}) rotate(${p.r}deg)`;
    area.classList.toggle('is-mao', v.z > 1);
    M.verEl.querySelector('[data-v-z]').textContent = `${Math.round(v.z * 100)}%`;
  };
  const zoom = (fator, cx, cy, anima = true) => {
    // aproxima em volta do ponto (cx, cy) em relação ao centro da área: o ponto embaixo do mouse fica parado
    const v = M.ver;
    const z2 = Math.max(ZMIN, Math.min(ZMAX, v.z * fator));
    const k = z2 / v.z;
    v.tx = cx - (cx - v.tx) * k;
    v.ty = cy - (cy - v.ty) * k;
    v.z = z2;
    aplica(anima);
  };
  const mostraPagina = () => {
    const v = M.ver;
    const p = M.pags[v.pages[v.i]];
    const arq = ARQ[p.f];
    const n = v.pages.length;
    const tt = `Página ${v.i + 1} de ${n}`;
    v.z = 1; v.tx = 0; v.ty = 0;
    M.verEl.setAttribute('aria-label', tt);
    M.verEl.querySelector('[data-v-tt]').textContent = tt;
    const ant = M.verEl.querySelector('[data-dg="v-ant"]');
    const prox = M.verEl.querySelector('[data-dg="v-prox"]');
    if (ant) ant.disabled = v.i === 0;
    if (prox) prox.disabled = v.i >= n - 1;
    const img = M.verEl.querySelector('.dg-ver-img');
    img.alt = tt;
    img.onload = () => aplica(false);
    img.src = p.src || (arq.tipo === 'pdf' && arq.big[p.p]) || p.thumb;
    aplica(false);
    if (arq.tipo === 'pdf' && !arq.big[p.p] && !arq.pedindo) {
      // página do PDF em tamanho grande; chega depois e troca só a imagem
      arq.pedindo = true;
      form('/api/scanner/pdf/paginas', { arquivo: [[arq.blob, arq.nome]], largura: '1400', pagina: String(p.p) })
        .then((o) => { arq.big[p.p] = o.thumbs[0]; if (M && M.ver && M.pags[M.ver.pages[M.ver.i]] === p) img.src = o.thumbs[0]; })
        .catch(() => {}).finally(() => { arq.pedindo = false; });
    }
  };
  const ligaVer = (el) => {
    const area = el.querySelector('[data-v-a]');
    const centro = (e) => { const r = area.getBoundingClientRect(); return [e.clientX - r.left - r.width / 2, e.clientY - r.top - r.height / 2]; };
    area.addEventListener('wheel', (e) => {
      e.preventDefault();
      if (e.ctrlKey || e.metaKey) { // Cmd/Ctrl + rolagem (e o gesto de pinça do trackpad) aproxima
        const [cx, cy] = centro(e);
        const passo = e.deltaMode === 1 ? e.deltaY * 16 : e.deltaY;
        zoom(Math.exp(-Math.max(-60, Math.min(60, passo)) * 0.006), cx, cy, Math.abs(passo) > 20);
      } else if (M.ver.z > 1) { // rolagem comum move a folha aproximada
        M.ver.tx -= e.deltaX; M.ver.ty -= e.deltaY; aplica(false);
      }
    }, { passive: false });
    area.addEventListener('dblclick', (e) => {
      const [cx, cy] = centro(e);
      if (M.ver.z > 1) { M.ver.z = 1; aplica(); } else zoom(2.5, cx, cy);
    });
    area.addEventListener('pointerdown', (e) => {
      if (M.ver.z <= 1 || e.button > 0) return;
      e.preventDefault();
      area.setPointerCapture(e.pointerId);
      area.classList.add('is-arrastando');
      const x0 = e.clientX - M.ver.tx;
      const y0 = e.clientY - M.ver.ty;
      const mv = (ev) => { M.ver.tx = ev.clientX - x0; M.ver.ty = ev.clientY - y0; aplica(false); };
      const up = () => { area.classList.remove('is-arrastando'); area.removeEventListener('pointermove', mv); area.removeEventListener('pointerup', up); area.removeEventListener('pointercancel', up); };
      area.addEventListener('pointermove', mv);
      area.addEventListener('pointerup', up);
      area.addEventListener('pointercancel', up);
    });
  };

  const pinta = () => {
    if (!M) return;
    const jan = M.el.querySelector('.dg-jan');
    const foco = document.activeElement && document.activeElement.dataset ? (document.activeElement.dataset.dg || (document.activeElement.matches('[data-dg-tipo]') ? 'tipo' : '')) : '';
    const corpo = M.passo === 1 ? corpoScanner() : M.passo === 2 ? corpoDigitalizar() : corpoConfig();
    const pe = M.passo === 1 ? rodapeScanner() : M.passo === 2 ? rodapeDigitalizar() : rodapeConfig();
    jan.innerHTML = `${cab()}<div class="dg-corpo is-p${M.passo}">${corpo}</div><footer class="dg-pe">${pe}</footer>`;
    if (M.verEl) jan.appendChild(M.verEl); // a visualização continua aberta sem recarregar a imagem
    jan.classList.toggle('is-larga', M.passo === 2 || M.passo === 3);
    if (foco === 'tipo') { const i = jan.querySelector('[data-dg-tipo]'); if (i) { i.focus(); i.setSelectionRange(i.value.length, i.value.length); } } else if (foco) { const b = jan.querySelector(`[data-dg="${foco}"]`); if (b) b.focus({ preventScroll: true }); }
  };

  // ------------------------------------------------------------ cliques, teclado e arrastar dentro da janela
  const liga = (el) => {
    el.addEventListener('click', (e) => {
      if (e.target === el) return; // clique no fundo não fecha: perderia as páginas
      const t = e.target.closest('[data-dg],[data-dg-modo],[data-dg-cor],[data-dg-dpi],[data-dg-comp]');
      if (M.menu && !e.target.closest('.dg-mn,[data-dg="menu"]')) { M.menu = null; if (!t) { pinta(); return; } }
      if (!t || t.disabled) return;
      if (t.dataset.dgModo) { M.modo = t.dataset.dgModo; pinta(); return; }
      if (t.dataset.dgCor) { M.cor = t.dataset.dgCor; pinta(); mede(); return; }
      if (t.dataset.dgDpi) { M.dpi = Number(t.dataset.dgDpi); pinta(); mede(); return; }
      if (t.dataset.dgComp) { M.comp = t.dataset.dgComp; pinta(); mede(); return; }
      const a = t.dataset.dg;
      const card = t.closest('[data-dg-it]');
      const it = card && M.itens.find((i) => i.id === card.dataset.dgIt);
      M.flash = '';
      const acoes = {
        fechar, procura: etapaScanner, autoriza, confere, sopdf: () => { M.dev = null; M.passo = 2; },
        dev: () => { M.dev = M.devs.filter((d) => d.usable)[Number(t.dataset.i)]; },
        passo1: () => { M.passo = 1; if (M.verEl) M.verEl.remove(); M.verEl = null; M.ver = null; if (!M.devs.length) etapaScanner(); },
        passo2: () => { M.passo = 2; M.erro = ''; if (M.dev) M.conf = ''; }, passo3: () => { M.passo = 3; M.erro = ''; M.menu = null; M.sel.clear(); setTimeout(mede, 0); },
        blank: () => { M.blank = !M.blank; }, duplex: () => { M.duplex = !M.duplex; M.verso = false; }, digitaliza,
        'aba-doc': () => { M.aba = 'doc'; }, 'aba-rem': () => { M.aba = 'rem'; M.sel.clear(); },
        todas: () => { if (M.sel.size === M.itens.length) M.sel.clear(); else M.itens.forEach((i) => M.sel.add(i.id)); },
        sel: () => { if (M.sel.has(it.id)) M.sel.delete(it.id); else M.sel.add(it.id); },
        menu: () => { M.menu = M.menu === it.id ? null : it.id; },
        ver: () => abreVer(it.pages), 'gira-d': () => gira(it.id, 90), 'gira-e': () => gira(it.id, -90),
        separa: () => separa(it.id), exclui: () => exclui([it.id]), agrupa: () => junta([...M.sel]), 'exclui-sel': () => exclui([...M.sel]), limpa: () => M.sel.clear(),
        volta: () => volta(t.dataset.id), 'volta-todas': () => [...M.fora].forEach((r) => volta(r.id)),
        'nota-separa': () => { separa(M.nota.item); M.nota = null; },
        'v-ant': () => { M.ver.i -= 1; mostraPagina(); return 'fica'; }, 'v-prox': () => { M.ver.i += 1; mostraPagina(); return 'fica'; },
        'v-menos': () => { zoom(1 / 1.25, 0, 0); return 'fica'; }, 'v-mais': () => { zoom(1.25, 0, 0); return 'fica'; },
        'v-gira': () => { const p = M.pags[M.ver.pages[M.ver.i]]; p.r = (p.r + 90) % 360; M.ver.z = 1; aplica(); return 'fica'; }, 'v-fecha': () => { fechaVer(); return 'fica'; },
        'tipo-limpa': () => { M.tipo = ''; }, concluir,
        baixa: () => { const k = Number(t.dataset.k); const pages = k < 0 ? todas() : (M.itens[k] || { pages: [] }).pages; if (pages.length) baixa(pages, nomeBaixa(k < 0 ? 0 : k)); return 'fica'; },
      };
      if (a === 'sel') e.preventDefault();
      if (acoes[a]) { const r = acoes[a](); if (r !== 'fica' && (!(r instanceof Promise) || a === 'digitaliza' || a === 'concluir')) pinta(); }
      if (a === 'menu' && M.menu) { const f = M.el.querySelector('.dg-mn [role="menuitem"]'); if (f) f.focus(); }
    });
    el.addEventListener('dblclick', (e) => {
      const card = e.target.closest('[data-dg-it]');
      if (!card || e.target.closest('.dg-ck,[data-dg="menu"],.dg-mn')) return;
      const it = M.itens.find((i) => i.id === card.dataset.dgIt);
      if (it) { abreVer(it.pages); pinta(); }
    });
    el.addEventListener('contextmenu', (e) => {
      if (!M || M.passo !== 2) return;
      const card = e.target.closest('[data-dg-it]');
      if (card && !card.classList.contains('is-fora')) { e.preventDefault(); M.menu = card.dataset.dgIt; pinta(); return; }
      if (M.menu) { e.preventDefault(); M.menu = null; pinta(); }
    });
    el.addEventListener('change', (e) => { if (e.target.matches('[data-dg-pdf]')) { const f = e.target.files[0]; e.target.value = ''; enviaPdf(f); } });
    // "Que documento é?": lista com busca; sem escolher, vale o que foi escrito
    const lista = () => M.el.querySelector('#dg-tipo-l');
    const mostra = (q) => {
      const ul = lista(); const inp = M.el.querySelector('[data-dg-tipo]');
      if (!ul) return;
      const achou = NOMES.filter(([n]) => !q || fold(n).includes(fold(q)));
      ul.innerHTML = achou.length ? ['Imóvel', 'Cliente'].map((g) => { const l = achou.filter((x) => x[2] === g); return l.length ? `<li class="dg-combo-g" role="presentation">${g}</li>${l.map(([n]) => `<li role="option" id="dg-op-${fold(n).replace(/\W+/g, '-')}" data-nome="${esc(n)}" aria-selected="false">${esc(n)}</li>`).join('')}` : ''; }).join('')
        : `<li class="dg-combo-v" role="presentation">Nenhum nome padrão. Vale o que você escreveu: <b>${esc(q)}</b></li>`;
      ul.hidden = false; inp.setAttribute('aria-expanded', 'true'); M.hi = -1;
    };
    const fecha = () => { const ul = lista(); if (ul) ul.hidden = true; const i = M.el.querySelector('[data-dg-tipo]'); if (i) i.setAttribute('aria-expanded', 'false'); };
    el.addEventListener('focusin', (e) => { if (e.target.matches('[data-dg-tipo]')) mostra(e.target.value); });
    el.addEventListener('input', (e) => { if (e.target.matches('[data-dg-tipo]')) { M.tipo = e.target.value; mostra(M.tipo); const r = M.el.querySelector('[data-dg-res-nome]'); if (r) r.textContent = M.tipo || 'Documento digitalizado'; } });
    el.addEventListener('mousedown', (e) => { const o = e.target.closest('[role="option"][data-nome]'); if (o) { e.preventDefault(); M.tipo = o.dataset.nome; fecha(); pinta(); } else if (!e.target.closest('.dg-combo')) fecha(); });
    el.addEventListener('keydown', (e) => {
      if (e.target.matches('[data-dg-tipo]')) {
        const ops = [...M.el.querySelectorAll('#dg-tipo-l [role="option"]')];
        if (e.key === 'ArrowDown' || e.key === 'ArrowUp') { e.preventDefault(); if (lista().hidden) mostra(M.tipo); M.hi = Math.max(0, Math.min(ops.length - 1, (M.hi ?? -1) + (e.key === 'ArrowDown' ? 1 : -1))); ops.forEach((o, i) => o.setAttribute('aria-selected', String(i === M.hi))); if (ops[M.hi]) { ops[M.hi].scrollIntoView({ block: 'nearest' }); e.target.setAttribute('aria-activedescendant', ops[M.hi].id); } return; }
        if (e.key === 'Enter') { e.preventDefault(); if (ops[M.hi]) M.tipo = ops[M.hi].dataset.nome; fecha(); pinta(); return; }
        if (e.key === 'Escape' && !lista().hidden) { e.stopPropagation(); fecha(); return; }
      }
      if (e.key === 'Escape') {
        e.stopPropagation();
        if (M.ver) { fechaVer(); return; }
        if (M.menu) { const id = M.menu; M.menu = null; pinta(); const b = M.el.querySelector(`[data-dg-it="${id}"] [data-dg="menu"]`); if (b) b.focus(); return; }
        if (!M.enviando) fechar();
        return;
      }
      if (M.ver && (e.key === 'ArrowRight' || e.key === 'ArrowLeft')) { const n = M.ver.i + (e.key === 'ArrowRight' ? 1 : -1); if (n >= 0 && n < M.ver.pages.length) { M.ver.i = n; mostraPagina(); } }
      if (M.ver && (e.key === '+' || e.key === '=' || e.key === '-')) { e.preventDefault(); zoom(e.key === '-' ? 1 / 1.25 : 1.25, 0, 0); }
    });
    // PDF solto sobre o quadro das páginas
    el.addEventListener('dragover', (e) => { if (M.passo === 2 && e.dataTransfer && [...e.dataTransfer.types].includes('Files')) { e.preventDefault(); const q = el.querySelector('[data-dg-quadro]'); if (q) q.classList.add('is-solta'); } });
    el.addEventListener('dragleave', (e) => { const q = el.querySelector('[data-dg-quadro]'); if (q && !q.contains(e.relatedTarget)) q.classList.remove('is-solta'); });
    el.addEventListener('drop', (e) => { const q = el.querySelector('[data-dg-quadro]'); if (q) q.classList.remove('is-solta'); if (M.passo !== 2 || !e.dataTransfer || !e.dataTransfer.files.length) return; e.preventDefault(); enviaPdf(e.dataTransfer.files[0]); });
    // arrastar um cartão sobre outro agrupa (mouse e dedo)
    el.addEventListener('pointerdown', (e) => {
      const card = e.target.closest('[data-dg-it]');
      if (!card || card.classList.contains('is-fora') || e.button > 0 || e.target.closest('button,input,.dg-mn')) return;
      const id = card.dataset.dgIt; const x0 = e.clientX; const y0 = e.clientY; let vai = false; let fant = null;
      const mv = (ev) => {
        if (!vai) { if (Math.hypot(ev.clientX - x0, ev.clientY - y0) < 6) return; vai = true; M.arrasta = id; M.menu = null; pinta(); fant = card.cloneNode(true); fant.className = 'dg-it dg-fant'; document.body.appendChild(fant); }
        fant.style.transform = `translate(${ev.clientX - 40}px, ${ev.clientY - 50}px)`;
        const sob = document.elementFromPoint(ev.clientX, ev.clientY);
        const alvo = sob && sob.closest && sob.closest('[data-dg-it]');
        const novo = alvo && alvo.dataset.dgIt !== id && !alvo.classList.contains('is-fora') ? alvo.dataset.dgIt : null;
        if (novo !== M.solta) { M.solta = novo; M.el.querySelectorAll('[data-dg-it]').forEach((c) => c.classList.toggle('is-alvo', c.dataset.dgIt === novo)); }
      };
      const up = () => {
        window.removeEventListener('pointermove', mv); window.removeEventListener('pointerup', up); window.removeEventListener('pointercancel', up);
        if (fant) fant.remove();
        if (!vai) return;
        const s = M.solta; M.solta = null; M.arrasta = null;
        if (s) junta([s, id], s);
        pinta();
      };
      window.addEventListener('pointermove', mv); window.addEventListener('pointerup', up); window.addEventListener('pointercancel', up);
    });
  };

  // ------------------------------------------------------------ bandeja "Digitalizados" na lateral
  const alvoDe = (kind, item) => {
    const q = ctx.quem || {};
    const pid = q.pidSel || q.pid;
    const m = { ccir: `ccir:${pid}`, cnd_itr: `cnd_itr:${pid}`, cnd_cpf: `cnd_cpf:${q.cid}`, caf: `caf:${q.cid}`, ibama_cne: `cne:${q.cid}` }[kind]
      || (['car_recibo', 'car_demonstrativo', 'art', 'geo'].includes(kind) ? `dx:${pid}:${kind}` : '');
    const lista = ctx.alvos();
    if (item.alvo && lista.some((a) => a.chave === item.alvo && a.aceita)) return lista.find((a) => a.chave === item.alvo);
    if (kind === 'matricula') return lista.find((a) => a.aceita && a.chave.startsWith(`dx:${pid}:matricula:`)) || null;
    return lista.find((a) => a.chave === m && a.aceita) || null;
  };
  const tem = () => T.length > 0;
  const bandeja = () => {
    ligaRelogio();
    mostrado = T.map((f) => minutosDe(f)).join(',');
    const cards = T.map((f) => {
      const g = alvoDe(f.kind, f);
      const partes = f.partes && f.partes.length > 1 ? f.partes : null;
      return `<div class="dg-bc${f.ocupado ? ' is-ocup' : ''}" data-dg-bc="${f.id}">
        <div class="dg-bc-h"><a class="dg-bc-f" href="${esc(f.pdf)}" target="_blank" rel="noopener" aria-label="Ver ${esc(f.nome)}" draggable="false"><img src="${esc(f.thumb)}" alt="" style="transform:rotate(${f.r || 0}deg)" draggable="false"></a>
          <div class="dg-bc-t"><b title="${esc(f.nome)}">${esc(f.nome)}</b><small>${paginas(f.pages)} · <span class="dg-prazo${minutosDe(f) <= 5 ? ' is-perto' : ''}">${ic('relogio', 12)}some em ${minutosDe(f) <= 1 ? '1 min' : `${minutosDe(f)} min`}</span></small><span class="${g ? 'is-g' : ''}">${ic('faisca', 13)}${g ? `Parece ser: ${esc(g.nome)} · ${esc(g.de)}` : 'Não achamos um lugar na lista: salve como novo'}</span></div>
          <button type="button" class="dg-lixo" data-dgb="exclui" aria-label="Excluir ${esc(f.nome)}" title="Excluir">${ic('lixo', 16)}</button></div>
        ${partes ? `<div class="dg-multi"><span>${ic('alerta', 15)}<span>Este arquivo parece ter ${partes.length} documentos: ${partes.map((p) => `${esc(p.title)} (${faixa(p.first, p.last)})`).join(' e ')}. Se guardar assim, só os dados do primeiro entram no cadastro.</span></span>
          ${f.plano ? `<button type="button" class="dg-b is-sec is-p" data-dgb="separa">${ic('sep', 14)}<span>Separar em ${partes.length} arquivos</span></button>` : ''}</div>` : ''}
        <div class="dg-bc-a">${g ? `<button type="button" class="dg-b is-pri is-p" data-dgb="usa" data-alvo="${esc(g.chave)}">${ic('ok', 14)}<span>Guardar em ${esc(g.nome)}</span></button>` : ''}<button type="button" class="dg-b is-sec is-p" data-dgb="novo">${ic('mais', 14)}<span>Salvar como novo</span></button></div></div>`;
    }).join('');
    return `<aside class="cd-card dg-bj" aria-label="Arquivos digitalizados" aria-live="polite"><div class="dg-bj-h"><span class="dg-cab-i">${ic('scan', 18)}</span><div><b>Digitalizados (${T.length})</b><small>Não guardados somem em 20 minutos</small></div></div>
      <p class="dg-bj-d">${ic('mouse', 16)}<span>Arraste cada arquivo para o documento da lista, ou use os botões. Você confere antes de guardar.</span></p><div class="dg-bj-l">${cards}</div></aside>`;
  };
  const marcaAlvos = (on) => {
    document.querySelectorAll('[data-cd-sel],[data-dg-dx]').forEach((r) => {
      const a = ctx.alvos().find((x) => x.chave === (r.dataset.cdSel || r.dataset.dgDx));
      r.classList.toggle('dg-alvo', !!(on && a && a.aceita));
    });
  };
  // arrastar o cartão da bandeja: vira uma etiqueta pequena que segue o ponteiro
  document.addEventListener('pointerdown', (e) => {
    const card = e.target.closest && e.target.closest('[data-dg-bc]');
    if (!card || e.button > 0 || e.target.closest('button,a') || card.classList.contains('is-ocup')) return;
    const f = T.find((x) => x.id === card.dataset.dgBc);
    const x0 = e.clientX; const y0 = e.clientY; let vai = false; let et = null; let sobre = null; let abaT = null; let abaEl = null;
    const mv = (ev) => {
      if (!vai) {
        if (Math.hypot(ev.clientX - x0, ev.clientY - y0) < 6) return;
        vai = true;
        const r = card.getBoundingClientRect();
        et = document.createElement('div');
        et.className = 'dg-et';
        et.setAttribute('aria-hidden', 'true');
        et.style.setProperty('--w', `${r.width}px`); et.style.setProperty('--h', `${r.height}px`);
        et.style.setProperty('--dx', `${r.left - x0 + 20}px`); et.style.setProperty('--dy', `${r.top - y0 + 29}px`);
        et.innerHTML = `<span class="dg-et-f"><img src="${esc(f.thumb)}" alt=""></span><span class="dg-et-t"><b>${esc(f.nome)}</b><small>Solte sobre um documento da lista</small></span>`;
        document.body.appendChild(et);
        card.classList.add('is-arr');
        document.documentElement.classList.add('dg-arrastando');
        marcaAlvos(true);
      }
      et.style.left = `${ev.clientX}px`; et.style.top = `${ev.clientY}px`;
      const sob = document.elementFromPoint(ev.clientX, ev.clientY);
      const row = sob && sob.closest && sob.closest('[data-cd-sel],[data-dg-dx]');
      const a = row && ctx.alvos().find((x) => x.chave === (row.dataset.cdSel || row.dataset.dgDx) && x.aceita);
      const novo = a ? row : null;
      if (novo !== sobre) {
        if (sobre) sobre.classList.remove('dg-sobre');
        sobre = novo;
        if (sobre) sobre.classList.add('dg-sobre');
        et.classList.toggle('is-ok', !!a);
        et.querySelector('small').textContent = a ? `Soltar em ${a.nome}` : 'Solte sobre um documento da lista';
      }
      // parado sobre a aba "Do cliente" / "Do imóvel": troca de aba para achar o documento
      const aba = sob && sob.closest && sob.closest('[data-cd-aba]');
      if (aba !== abaEl) { clearTimeout(abaT); abaEl = aba; if (aba && aba.getAttribute('aria-selected') !== 'true') abaT = setTimeout(() => { aba.click(); document.querySelector(`[data-dg-bc="${f.id}"]`)?.classList.add('is-arr'); marcaAlvos(true); }, 650); }
    };
    const up = () => {
      window.removeEventListener('pointermove', mv); window.removeEventListener('pointerup', up); window.removeEventListener('pointercancel', up);
      clearTimeout(abaT);
      if (!vai) return;
      et.remove();
      document.documentElement.classList.remove('dg-arrastando');
      document.querySelectorAll('.dg-sobre,.dg-alvo,.dg-bc.is-arr').forEach((x) => x.classList.remove('dg-sobre', 'dg-alvo', 'is-arr'));
      const chaveAlvo = sobre && (sobre.dataset.cdSel || sobre.dataset.dgDx);
      if (chaveAlvo) anexar(f, chaveAlvo);
    };
    window.addEventListener('pointermove', mv); window.addEventListener('pointerup', up); window.addEventListener('pointercancel', up);
  });
  document.addEventListener('click', (e) => {
    const b = e.target.closest && e.target.closest('[data-dgb]');
    if (!b) return;
    const f = T.find((x) => x.id === b.closest('[data-dg-bc]').dataset.dgBc);
    if (!f) return;
    const a = b.dataset.dgb;
    if (a === 'usa') anexar(f, b.dataset.alvo);
    else if (a === 'novo') anexar(f, '');
    else if (a === 'exclui') perguntaExcluir(f);
    else if (a === 'separa') separaArquivo(f);
  });

  const janelinha = (html, cls = '') => {
    const el = document.createElement('div');
    el.className = 'dg-fundo is-z';
    el.innerHTML = `<section class="dg-jan dg-mini ${cls}" role="dialog" aria-modal="true" tabindex="-1">${html}</section>`;
    document.body.appendChild(el);
    const volta = document.activeElement;
    const sai = () => { document.removeEventListener('keydown', esc_, true); const fim = () => { el.remove(); if (volta && volta.focus) volta.focus({ preventScroll: true }); }; if (reduz()) fim(); else { el.classList.add('is-sai'); setTimeout(fim, 220); } };
    const esc_ = (e) => { if (e.key === 'Escape' && !el.dataset.ocupado) { e.stopPropagation(); sai(); } };
    document.addEventListener('keydown', esc_, true);
    el.querySelector('.dg-jan').focus({ preventScroll: true });
    return { el, sai };
  };
  const perguntaExcluir = (f) => {
    const j = janelinha(`<div class="dg-pg"><span class="dg-pg-i">${ic('lixo', 20)}</span><div><h2>Excluir este arquivo digitalizado?</h2><p>${esc(f.nome)} (${paginas(f.pages)}) ainda não foi guardado em nenhum lugar. Ao excluir, as páginas digitalizadas somem e não dá para desfazer.</p></div></div>
      <footer class="dg-pe">${bt('is-sec', 'Cancelar', 'data-x')}${bt('is-del-p', 'Excluir', 'data-ok', 'lixo')}</footer>`, 'is-alerta');
    j.el.querySelector('.dg-jan').setAttribute('role', 'alertdialog');
    j.el.querySelector('[data-x]').onclick = j.sai;
    j.el.querySelector('[data-ok]').onclick = async () => {
      try { await pede(`/api/scanner/digitalizacoes/${f.id}`, { method: 'DELETE' }); } catch (e) { if (e.status !== 404) { ctx.avisa(e.message, true); return; } }
      T.splice(T.indexOf(f), 1); salvaT(); j.sai(); ctx.avisa(`Arquivo excluído: ${f.nome}. Nada foi guardado.`); ctx.redesenha();
    };
  };
  // arquivo com dois documentos: cada parte vira um arquivo novo (lido de novo); o antigo sai
  const separaArquivo = async (f) => {
    if (!f.plano || f.ocupado) return;
    f.ocupado = true; ctx.redesenha();
    try {
      const partes = f.partes;
      const novos = [];
      for (let k = 0; k < partes.length; k += 1) {
        const ini = k ? partes[k].first - 1 : 0; // páginas antes do primeiro título vão com ele const fim = k + 1 < partes.length ? partes[k + 1].first - 1 : f.plano.itens.length;
        const itens = f.plano.itens.slice(ini, fim);
        const usados = [...new Set(itens.map((x) => x.f))];
        const out = await form('/api/scanner/digitalizacoes', {
          paginas: usados.map((i) => { const a = ARQ[f.plano.arq[i]]; return [a.blob, a.tipo === 'pdf' ? a.nome : 'pagina.jpg']; }),
          plano: JSON.stringify(itens.map((x) => ({ ...x, f: usados.indexOf(x.f) }))), tipo: partes[k].kind, origem: 'arquivo', destino: 'sisgeo',
        });
        const s = out.scan;
        novos.push({ id: s.id, pdf: s.pdf_url, pages: s.pages, ate: s.expires_at || '', kind: s.kind || partes[k].kind, partes: [], thumb: k ? f.thumb : f.thumb, r: f.r, nome: (s.reading || {}).title || partes[k].title, alvo: '', plano: { arq: usados.map((i) => f.plano.arq[i]), itens: itens.map((x) => ({ ...x, f: usados.indexOf(x.f) })) } });
      }
      await pede(`/api/scanner/digitalizacoes/${f.id}`, { method: 'DELETE' }).catch(() => {});
      T.splice(T.indexOf(f), 1, ...novos); salvaT();
      ctx.avisa(`Separado em ${novos.length} arquivos.`);
    } catch (e) { f.ocupado = false; ctx.avisa(e.message, true); }
    f.ocupado = false; ctx.redesenha();
  };

  // ------------------------------------------------------------ confirmar antes de guardar
  const anexar = async (f, chaveAlvo) => {
    const a = chaveAlvo ? ctx.alvos().find((x) => x.chave === chaveAlvo) : null;
    const q = ctx.quem || {};
    const noImovel = a ? a.onde === 'imo' : q.aba === 'imo' && q.pid;
    const titulo = a ? `Guardar em ${a.nome}` : 'Salvar como novo documento';
    const sub = a ? `${a.onde === 'imo' ? 'Imóvel' : 'Cliente'} ${a.de}` : noImovel ? `${q.pnome} · Matrícula e outros documentos` : `${q.cnome} · Documentos do cliente`;
    const substitui = a && a.st && a.st !== 'falta';
    const st = { upd: false, campos: null, nome: f.nome, erro: '', indo: false, chk: {} };
    const j = janelinha('', 'is-at');
    const jan = j.el.querySelector('.dg-jan');
    jan.setAttribute('aria-label', titulo);
    const conta = () => (st.upd && st.campos ? st.campos.filter((c, i) => c.state !== 'igual' && st.chk[i]).length : 0);
    const desenhaAt = () => {
      const n = conta();
      const partes = f.partes && f.partes.length > 1 ? f.partes : null;
      const campos = st.campos == null ? `<p class="dg-info"><span class="dg-gira is-p" aria-hidden="true"></span>Vendo o que o documento traz para o cadastro…</p>`
        : !st.campos.length ? '<p class="dg-cinza">Neste arquivo não há dados para o cadastro. Só o arquivo será guardado.</p>'
          : `${chave(st.upd, 'Atualizar o cadastro com os dados lidos', 'O SiSGeo leu o documento; você escolhe o que vai para a ficha.', 'data-at="upd"')}
          ${st.upd ? `<div class="dg-cps"><small>Marque o que vai para a ficha. Ficha hoje → lido no documento.</small>${st.campos.map((c, i) => {
            const igual = c.state === 'igual';
            return `<label class="dg-cp${igual ? ' is-igual' : ''}"><input type="checkbox" class="dt-check" data-at-c="${i}" ${igual ? 'disabled' : st.chk[i] ? 'checked' : ''}><span class="dg-cp-t"><small>${esc(c.label)}</small>
              ${igual ? `<span>${esc(c.after)} <em>· já está assim</em></span>` : `<span>${c.before ? `<s>${esc(c.before)}</s>` : '<em>vazio</em>'}${ic('dir', 13)}<b>${esc(c.after)}</b></span>${c.state === 'substitui' ? '<em class="is-w">Substitui o que está na ficha</em>' : ''}`}</span></label>`;
          }).join('')}</div>` : `<p class="dg-azul">${ic('escudo', 15)}<span>Nada no cadastro será alterado: só o arquivo será guardado. Para levar o que foi lido para a ficha, ligue a chave acima.</span></p>`}`;
      jan.innerHTML = `<header class="dg-at-h"><a class="dg-bc-f" href="${esc(f.pdf)}" target="_blank" rel="noopener" aria-label="Ver o arquivo"><img src="${esc(f.thumb)}" alt="" style="transform:rotate(${f.r || 0}deg)"></a>
          <div class="dg-cab-t"><h2>${esc(titulo)}</h2><small>${esc(sub)}</small><small class="is-c">Arquivo: ${esc(f.nome)} · ${paginas(f.pages)}</small></div><button type="button" class="dg-x" data-at="x" aria-label="Fechar">${ic('x', 18, 2)}</button></header>
        <div class="dg-at-c">${a ? '' : `<label class="dg-c"><span class="dg-rot">Nome do documento</span><input type="text" class="dg-in" data-at-nome value="${esc(st.nome)}" maxlength="80"></label>`}
          ${substitui ? `<p class="dg-cinza">${ic('voltar', 15)}Este documento já está guardado. A versão atual vai para o histórico.</p>` : ''}
          ${partes ? `<p class="dg-amb">${ic('alerta', 15)}<span>Este arquivo parece ter ${partes.length} documentos. Os dados lidos são só ${fold(partes[0].title).startsWith('escritura') || fold(partes[0].title).startsWith('certid') ? 'da' : 'do'} ${esc(partes[0].title)} (${faixa(partes[0].first, partes[0].last)}).</span></p>` : ''}
          ${campos}${st.erro ? `<p class="dg-err">${ic('alerta', 15)}${esc(st.erro)}</p>` : ''}</div>
        <footer class="dg-pe">${bt('is-sec', 'Cancelar', `data-at="x"${st.indo ? ' disabled' : ''}`)}<button type="button" class="dg-b is-pri" data-at="ok"${st.indo || st.campos == null ? ' disabled' : ''}>${st.indo ? '<span class="dg-gira is-p is-b" aria-hidden="true"></span>' : ic('ok', 16)}<span>${st.indo ? 'Guardando…' : n ? `Guardar e atualizar ${pl(n, 'campo', 'campos')}` : 'Guardar só o arquivo'}</span></button></footer>`;
    };
    desenhaAt();
    jan.addEventListener('click', (e) => {
      const t = e.target.closest('[data-at]');
      if (!t || t.disabled) return;
      if (t.dataset.at === 'x') j.sai();
      else if (t.dataset.at === 'upd') { st.upd = !st.upd; desenhaAt(); jan.querySelector('[data-at="upd"]').focus(); }
      else if (t.dataset.at === 'ok') guarda();
    });
    jan.addEventListener('change', (e) => { if (e.target.dataset.atC != null) { st.chk[e.target.dataset.atC] = e.target.checked; desenhaAt(); } });
    jan.addEventListener('input', (e) => { if (e.target.matches('[data-at-nome]')) st.nome = e.target.value; });
    // o que o documento traz para o cadastro do imóvel (só se for para um imóvel)
    const pid = a ? a.pid : noImovel ? q.pid : 0;
    if (pid) {
      json(`/sisgeo/digitalizados/${f.id}/cadastro`, { imovel_id: pid }).then((o) => { st.campos = o.campos; o.campos.forEach((c, i) => { st.chk[i] = c.state === 'vazio'; }); })
        .catch((e) => { st.campos = []; st.erro = e.status === 404 ? 'Este arquivo não existe mais (os digitalizados ficam guardados por um dia). Digitalize de novo.' : e.message; })
        .finally(() => { if (j.el.isConnected) desenhaAt(); });
    } else st.campos = [];
    desenhaAt();

    const guarda = async () => {
      if (!a && !st.nome.trim()) { st.erro = 'Escreva o nome do documento.'; desenhaAt(); return; }
      st.indo = true; st.erro = ''; j.el.dataset.ocupado = '1'; desenhaAt();
      try {
        const res = await fetch(f.pdf, { credentials: 'same-origin' });
        if (!res.ok) throw Object.assign(new Error('Este arquivo não existe mais (os digitalizados ficam guardados por um dia). Digitalize de novo.'), { status: res.status });
        const nomeArq = `${fold(a ? a.nome : st.nome).replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '') || 'documento'}.pdf`;
        const arq = new File([await res.blob()], nomeArq, { type: 'application/pdf' });
        if (a && a.tipo === 'cert') {
          const c = CERT[a.k];
          const out = await form(c.url(a), c.cli ? { client_id: String(a.cid), arquivo: [[arq, nomeArq]] } : { arquivo: [[arq, nomeArq]] });
          a.obj[c.campo] = out.data;
        } else if (a) {
          await json(`/sisgeo/digitalizados/${f.id}/guardar`, { imovel_id: a.pid, tipo: a.k });
        } else if (noImovel) {
          await form(`/sisgeo/imoveis/${q.pid}/documentos/adicionar`, { arquivo: [[arq, nomeArq]], tipo: OUTRO[f.kind] || 'outro', nome: st.nome.trim(), anexo: '1' });
        } else {
          const out = await form(`/sisgeo/clientes/${q.cid}/documentos`, { arquivo: [[arq, nomeArq]], nome: st.nome.trim() });
          if (out.data && ctx.recebe) ctx.recebe(out.data);
        }
        const chaves = st.upd && st.campos ? st.campos.filter((c, i) => c.state !== 'igual' && st.chk[i]).map((c) => c.key) : [];
        const fim = await json(`/sisgeo/digitalizados/${f.id}/cadastro`, { imovel_id: pid || null, aplicar: chaves }).catch(() => ({ atualizados: 0 }));
        if (pid && fim.atualizados) { const p = (ctx.imovel || (() => null))(pid); if (p) st.campos.forEach((c) => { if (chaves.includes(c.key)) p[c.key] = c.key === 'declared_area_ha' ? Number(c.after.replace(',', '.')) : c.after; }); }
        if (pid && window.SisgeoDocumentos) window.SisgeoDocumentos.esquece(pid);
        T.splice(T.indexOf(f), 1); salvaT();
        delete j.el.dataset.ocupado; j.sai();
        const onde = a ? a.de : noImovel ? q.pnome : q.cnome;
        const nome = a ? a.nome : st.nome.trim();
        ctx.avisa(fim.atualizados ? `Guardado em ${onde}: ${nome}. ${pl(fim.atualizados, 'campo do cadastro atualizado', 'campos do cadastro atualizados')}.` : `Guardado em ${onde}: ${nome}. O cadastro não foi alterado.`);
        ctx.redesenha(a ? a.chave : '');
      } catch (e) {
        st.indo = false; delete j.el.dataset.ocupado;
        st.erro = e.code === 'client_mismatch' ? 'Este documento parece ser de outra pessoa (o CPF não bate com o do cliente). Confira se soltou no lugar certo.' : e.message;
        desenhaAt();
      }
    };
  };

  return {
    liga: (c) => { ctx = { ...ctx, ...c }; },
    abrir, bandeja, tem,
  };
})();
