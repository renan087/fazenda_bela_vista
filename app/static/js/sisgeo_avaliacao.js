/* SiSGeo · avaliação do imóvel rural: valor do imóvel no alto, um cartão com abas (terra nua por grupo de uso do solo,
   benfeitorias com páginas e pesquisa de mercado) e ao lado o que falta para emitir o laudo. Benfeitoria em 4 passos,
   uso do solo trazido da análise com o mapeamento de cada uso, e a emissão com conferência e anexos. As janelas usam a gaveta central de
   sisgeo_imovel.js; o servidor faz todas as contas e devolve a avaliação inteira a cada mudança. */
(() => {
  const root = document.querySelector('[data-av]');
  if (!root) return;
  const I = window.SisgeoImovel;
  const esc = (v) => I.esc(v);
  const csrf = root.dataset.csrf;
  let D = JSON.parse(document.getElementById('av-data').textContent);
  const TECHS = JSON.parse(document.getElementById('av-techs').textContent);
  const PID = D.property.id;
  const reduce = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const P = {
    celeiro: 'M3 21V10l9-6 9 6v11M3 21h18M8 21v-7h8v7M8 14l8 7M16 14l-8 7',
    silo: 'M6 21V8a6 3 0 0 1 12 0v13M6 21h12M6 12h12M6 16h12M18 10h2v11',
    banco: 'M3 10h18M5 10v8M10 10v8M14 10v8M19 10v8M3 21h18M12 3l9 5H3z', pessoa: 'M12 12a4 4 0 1 0 0-8 4 4 0 0 0 0 8zM4 21a8 8 0 0 1 16 0',
    casa: 'M3 21h18M5 21V10l7-5 7 5v11M9 21v-6h6v6', cerca: 'M4 21V6l2-2 2 2v15M16 21V6l2-2 2 2v15M4 10h16M4 16h16', curral: 'M3 20V9h18v11M3 13h18M8 9v11M16 9v11',
    gota: 'M12 3s6 6.5 6 11a6 6 0 0 1-12 0c0-4.5 6-11 6-11z', raio: 'M13 2 4 14h7l-1 8 9-12h-7z', mapa: 'M9 4 3 6v14l6-2 6 2 6-2V4l-6 2zM9 4v14M15 6v14',
    folha: 'M5 19c0-8 6-14 15-14 0 9-6 15-14 15M5 19l7-7', mais: 'M12 5v14M5 12h14', edit: 'M4 20h4L19 9l-4-4L4 16v4zM13.5 6.5l4 4', x: 'M6 6l12 12M18 6 6 18',
    grafico: 'M4 20V10M10 20V4M16 20v-7M22 20H2', balanca: 'M12 3v18M5 7h14M5 7l-3 7a3 3 0 0 0 6 0zM19 7l-3 7a3 3 0 0 0 6 0zM8 21h8', doc: 'M7 3h7l4 4v14H7zM14 3v4h4M10 12h5M10 16h5',
    foto: 'M4 7h3l2-3h6l2 3h3v13H4zM12 17a4 4 0 1 0 0-8 4 4 0 0 0 0 8z', up: 'M12 16V4M7 9l5-5 5 5M4 20h16', check: 'M5 12.5 10 17l9-10', chev: 'm9 6 6 6-6 6', seta: 'M5 12h14M13 6l6 6-6 6',
    trash: 'M4 7h16M10 11v6M14 11v6M6 7l1 13h10l1-13M9 7V4h6v3', eye: 'M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12zM12 15a3 3 0 1 0 0-6 3 3 0 0 0 0 6z',
    emitir: 'M7 3h7l4 4v14H7zM14 3v4h4M12 11v6M9.5 14.5 12 17l2.5-2.5', laudo: 'M7 3h7l4 4v14H7zM14 3v4h4M9.5 14.5l2 2 3.5-4', gira: 'M20 11a8 8 0 1 0-2.3 5.7M20 4v7h-7',
    volta: 'M3 12a9 9 0 1 0 3-6.7M3 4v5h5',
    alert: 'M12 8v5M12 16.5h.01M10.3 3.9 2.4 18a2 2 0 0 0 1.7 3h15.8a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z', troca: 'M4.5 8.5h13M14 5l3.5 3.5L14 12M19.5 15.5h-13M10 12l-3.5 3.5L10 19',
  };
  const ic = (k, s = 18, sw = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${sw}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  const ICONE = { construcao: 'casa', animais: 'celeiro', armazem: 'silo', cerca: 'cerca', curral: 'curral', poco: 'gota', reserv: 'gota', irrig: 'gota', eletrica: 'raio', estrada: 'mapa', lavoura: 'folha', outra: 'mais' };
  const brl = (v) => Number(v || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const num = (v, c = 2) => Number(v || 0).toLocaleString('pt-BR', { minimumFractionDigits: c, maximumFractionDigits: c });
  const numCurto = (v) => Number(v || 0).toLocaleString('pt-BR', { maximumFractionDigits: 4 });
  const lerNum = (t) => { const s = String(t || '').replace(/[^\d,.-]/g, ''); return Number(s.includes(',') ? s.replace(/\./g, '').replace(',', '.') : s) || 0; };
  // máscara de decimais: 100 → 1,00 (memória do SiSFarm); inteiros ficam sem máscara
  const mascara = (el, casas = 2) => el.addEventListener('input', () => {
    const d = el.value.replace(/\D/g, '').replace(/^0+(?=\d)/, '').slice(0, 13);
    el.value = d ? num(Number(d) / 10 ** casas, casas) : '';
  });
  const toastEl = root.querySelector('[data-av-toast]');
  let toastT;
  const toast = (m, erro) => { toastEl.textContent = m; toastEl.classList.toggle('is-err', !!erro); toastEl.classList.add('is-on'); clearTimeout(toastT); toastT = setTimeout(() => toastEl.classList.remove('is-on'), 3600); };
  const envia = (path, campos) => I.envia(`/sisgeo/imoveis/${PID}/avaliacao${path}`, csrf, campos);
  const salva = async (parte, valor) => { const out = await envia('/salvar', { parte, valor: JSON.stringify(valor) }); D = out.data; render(); return D; };
  const campo = (name, rot, val, extra = '') => `<label class="ge-c"><input name="${name}" value="${esc(val ?? '')}" placeholder=" " ${extra}><span>${esc(rot)}</span></label>`;
  const fd = (name, rot, val, extra = '', cls = '', suf = '') => `<label class="av-fd ${cls}"><span>${esc(rot)}</span><input name="${name}" value="${esc(val ?? '')}" ${extra}>${suf ? `<em data-suf>${esc(suf)}</em>` : ''}</label>`;
  const seg = (name, opts, val, cls = '') => `<div class="av-sg ${cls}" role="radiogroup" data-sg="${name}">${opts.map(([v, t, sub]) => `<button type="button" role="radio" aria-checked="${String(v) === String(val)}" data-v="${esc(v)}">${esc(t)}${sub ? `<small>${esc(sub)}</small>` : ''}</button>`).join('')}</div>`;
  const ligaSeg = (box, aoMudar) => box.querySelectorAll('[data-sg]').forEach((g) => g.addEventListener('click', (e) => {
    const b = e.target.closest('[role=radio]');
    if (!b) return;
    g.querySelectorAll('[role=radio]').forEach((x) => x.setAttribute('aria-checked', String(x === b)));
    if (aoMudar) aoMudar(g.dataset.sg, b.dataset.v);
  }));
  const valSeg = (box, name) => box.querySelector(`[data-sg="${name}"] [aria-checked="true"]`)?.dataset.v ?? '';

  const OP = D.options;
  const pega = async (url) => {
    let r;
    try { r = await fetch(url, { credentials: 'same-origin', headers: { Accept: 'application/json' } }); } catch { throw new Error('Sem conexão com o servidor. Confira a internet e tente de novo.'); }
    let j = {};
    try { j = await r.json(); } catch { /* resposta sem JSON */ }
    if (!r.ok || !j.ok) throw new Error(j.message || 'Não consegui carregar agora. Tente de novo.');
    return j;
  };

  // ------------------------------------------------------------ cabeçalho e valor do imóvel
  const pct = (x) => `${Math.round(x * 100)}%`;
  const cabeca = () => {
    const l = D.valuation.laudo;
    const pdf = l ? `/sisgeo/avaliacao/laudos/${l.id}/pdf` : '';
    root.querySelector('[data-av-pill]').innerHTML = !l ? '<span class="av-pi is-w">Rascunho</span>'
      : l.mudou ? '<span class="av-pi is-w">Alterada depois do laudo</span>' : `<span class="av-pi">${ic('check', 13, 2.6)}Laudo emitido</span>`;
    // o botão principal muda com o laudo: emitir, abrir o que já saiu ou emitir o atualizado
    root.querySelector('[data-av-acoes]').innerHTML = !l
      ? `<button type="button" class="av-btn is-primary" data-av="emitir">${ic('emitir')}<span>Emitir laudo</span></button>`
      : l.mudou
        ? `<a class="av-btn is-sec" href="${pdf}" target="_blank" rel="noopener">Ver laudo nº ${esc(l.number)}</a><button type="button" class="av-btn is-primary" data-av="emitir">${ic('gira', 17)}<span>Emitir laudo atualizado</span></button>`
        : `<button type="button" class="av-btn is-sec" data-av="de-novo">Emitir de novo</button><a class="av-btn is-primary" href="${pdf}" target="_blank" rel="noopener">${ic('laudo')}<span>Abrir laudo<span class="av-ph-n"> nº ${esc(l.number)}</span></span></a>`;
    const c = D.calc;
    const pt = c.total ? Math.round((100 * c.terra) / c.total) : 0;
    const pb = c.total ? 100 - pt : 0;
    root.querySelector('[data-av-hero]').innerHTML = `<div><span class="av2-lb">Valor do imóvel</span><strong>R$ ${brl(c.valor)}</strong>
      <small>${c.por_ha ? `R$ ${brl(c.por_ha)} por hectare · ${num(c.area, 4)} ha` : 'Informe as áreas e o valor do hectare para chegar ao valor'}</small></div>
      <div><div class="av2-bar" role="img" aria-label="Terra nua ${pt}%, benfeitorias ${pb}%">${c.total ? `<i style="width:${pt}%;background:#446A36"></i><i style="width:${pb}%;background:#9BCB6B"></i>` : '<i style="width:100%;background:var(--ln2)"></i>'}</div>
      <div class="av2-lg"><div><i style="background:#446A36"></i><b>Terra nua</b><span>R$ ${brl(c.terra)}</span><em>${pt}%</em></div><div><i style="background:#9BCB6B"></i><b>Benfeitorias</b><span>R$ ${brl(c.benf)}</span><em>${pb}%</em></div></div></div>`;
  };

  // ------------------------------------------------------------ abas: terra nua, benfeitorias e pesquisa de mercado
  let aba = 'T';
  let pg = 1;
  let porPag = 10;
  const abas = () => {
    const c = D.calc;
    const A = [['T', 'Terra nua', c.classes.length], ['B', 'Benfeitorias', c.benfeitorias.length], ['M', 'Pesquisa de mercado', c.amostras.length, 'Mercado']];
    root.querySelector('[data-av-tabs]').innerHTML = A.map(([k, n, q, curto]) => `<button type="button" role="tab" id="av-tab-${k}" aria-selected="${aba === k}" tabindex="${aba === k ? 0 : -1}" data-aba="${k}"${curto ? ` aria-label="${n}"` : ''}>${curto ? `<span class="av2-lg-t">${n}</span><span class="av2-sh-t">${curto}</span>` : n}<em>${q}</em></button>`).join('');
    root.querySelector('[data-av-add]').innerHTML = aba === 'B' ? `<button type="button" class="av-lk" data-av="benf">${ic('mais', 16)}Adicionar</button>`
      : aba === 'M' ? `<button type="button" class="av-lk" data-av="amostra">${ic('mais', 16)}Adicionar negócio</button>`
        : `<button type="button" class="av-lk" data-av="uso-novo">${ic('mais', 16)}Adicionar</button>`;
    const pn = root.querySelector('[data-av-panel]');
    pn.setAttribute('aria-labelledby', `av-tab-${aba}`);
    pn.innerHTML = aba === 'T' ? painelTerra() : aba === 'B' ? painelBenf() : painelMercado();
    pn.classList.remove('is-in'); void pn.offsetWidth; pn.classList.add('is-in');
    const sel = pn.querySelector('[data-por]');
    if (sel) sel.addEventListener('change', () => { porPag = Number(sel.value); pg = 1; abas(); });
  };
  const hectareFt = () => {
    const c = D.calc;
    return c.ideal_ha ? `<span class="av2-fl">Hectare ideal na região <b>R$ ${brl(c.ideal_ha)}</b>${c.classes.length ? ` · nota agronômica ${num(c.nota)}` : ''}</span><button type="button" class="av-lk" data-av="ideal">Alterar</button>`
      : `<span class="av2-fl is-w">${ic('alert', 16)}Falta o valor do hectare na região</span><button type="button" class="av-lk" data-av="ideal">Informar</button>`;
  };
  const painelTerra = () => {
    const c = D.calc;
    if (!c.classes.length) {
      return `<div class="av2-vz">${ic('mapa', 26)}<b>Falta o uso do solo do imóvel</b><p>${D.analysis ? `A análise de ${esc(D.analysis.date)} já tem as áreas. Traga para cá e confira as classes.` : 'Faça a análise do imóvel no SiSGeo ou informe as áreas à mão.'}</p>
        <div class="av2-vz-a">${D.analysis ? `<button type="button" class="av-btn is-primary" data-av="trazer">${ic('mapa', 17)}Trazer o uso do solo</button>` : ''}<button type="button" class="av-btn" data-av="uso-novo">${ic('edit', 17)}Informar à mão</button></div></div>
        <div class="av2-ft">${hectareFt()}</div>`;
    }
    const daAnalise = c.classes.some((x) => x.origem === 'analise');
    const src = daAnalise && D.valuation.uso_data
      ? `<div class="av2-src"><span class="av2-ri" aria-hidden="true">${ic('mapa', 19)}</span><div><b>Áreas da análise do SiSGeo de ${esc(D.valuation.uso_data)}</b><small>Uso do solo automático por satélite${D.property.app_ha ? ' · APP do recibo do CAR' : ''}</small></div><button type="button" class="av-btn" data-av="trazer">Trocar análise</button></div>`
      : '';
    const rows = c.classes.map((x, i) => `<button type="button" class="av2-ro" data-av="classe" data-i="${i}"><span class="av2-dt" style="background:${esc(x.color)}1F" aria-hidden="true"><i style="background:${esc(x.color)}"></i></span>
      <span><b>${esc(x.name)}</b><small>${num(x.area, 4)} ha · R$ ${brl(x.valor_ha)} por ha · classe ${esc(x.subclasse)}</small></span><span class="av2-v">R$ ${brl(x.valor)}</span>${ic('chev', 17, 2)}</button>`).join('');
    return `${src}<div class="av2-sc" tabindex="0" aria-label="Usos do solo">${rows}</div>
      <div class="av2-ft">${hectareFt()}<b>R$ ${brl(c.terra)}</b></div>`;
  };
  const painelBenf = () => {
    const c = D.calc;
    const N = c.benfeitorias.length;
    if (!N) return `<div class="av2-vz">${ic('casa', 26)}<b>Nenhuma benfeitoria ainda</b><p>Casas, galpões, currais, cercas, poços, redes, lavouras e pastagens formadas.</p><div class="av2-vz-a"><button type="button" class="av-btn is-primary" data-av="benf">${ic('mais', 17)}Adicionar benfeitoria</button></div></div>`;
    const pags = Math.max(1, Math.ceil(N / porPag));
    pg = Math.min(pg, pags);
    const de = (pg - 1) * porPag;
    const lst = c.benfeitorias.slice(de, de + porPag);
    const rows = lst.map((b) => `<button type="button" class="av2-ro" data-av="benf" data-id="${esc(b.id)}" aria-label="Editar ${esc(b.nome)}"><span class="av2-ri${b.tipo === 'lavoura' ? ' is-r' : ''}" aria-hidden="true">${ic(ICONE[b.tipo] || 'mais', 19)}</span>
      <span><b>${esc(b.nome)}</b><small>${esc(b.sub)}${(b.fotos || []).length ? '' : ' · sem foto'}</small></span><span class="av2-v">R$ ${brl(b.hoje)}</span>${ic('chev', 17, 2)}</button>`).join('');
    const nums = Array.from({ length: pags }, (_, i) => `<button type="button" class="${i + 1 === pg ? 'is-on' : ''}" aria-label="Página ${i + 1}"${i + 1 === pg ? ' aria-current="page"' : ''} data-pg="${i + 1}">${i + 1}</button>`).join('');
    return `<div class="av2-sc" tabindex="0" aria-label="Benfeitorias">${rows}</div>
      <nav class="av2-pgn" aria-label="Páginas de benfeitorias"><span>Mostrando <b>${de + 1}–${Math.min(de + porPag, N)}</b> de <b>${N} ${N === 1 ? 'benfeitoria' : 'benfeitorias'}</b></span>
        <div class="av2-pgn-n"><button type="button" aria-label="Página anterior" data-pg="${pg - 1}"${pg === 1 ? ' disabled' : ''}>‹</button>${nums}<button type="button" aria-label="Próxima página" data-pg="${pg + 1}"${pg === pags ? ' disabled' : ''}>›</button></div>
        <label class="av2-pgn-s"><span>Por página</span><select data-por aria-label="Benfeitorias por página">${[10, 20, 40].map((n) => `<option${n === porPag ? ' selected' : ''}>${n}</option>`).join('')}</select></label></nav>
      <div class="av2-tot"><span>Valor de hoje ${N === 1 ? 'da benfeitoria' : `das ${N}`}, já com o desgaste</span><b>R$ ${brl(c.benf)}</b></div>`;
  };
  const painelMercado = () => {
    const c = D.calc;
    if (!c.amostras.length) return `<div class="av2-vz">${ic('grafico', 26)}<b>Nenhum negócio na pesquisa</b><p>Adicione ofertas e vendas de imóveis parecidos na região. A média vira o hectare de referência do laudo.</p><div class="av2-vz-a"><button type="button" class="av-btn is-primary" data-av="amostra">${ic('mais', 17)}Adicionar negócio</button></div></div>
      <div class="av2-ft">${hectareFt()}</div>`;
    const rows = c.amostras.map((a, i) => `<button type="button" class="av2-ro" data-av="amostra" data-i="${i}"><span class="av2-ri" aria-hidden="true">${ic('mapa', 19)}</span>
      <span><b>${esc(a.nome)}</b><small>${esc([a.lugar, a.tipo === 'venda' ? 'venda' : 'oferta', a.data, `${num(a.area, 2)} ha`].filter(Boolean).join(' · '))}</small></span><span class="av2-v">R$ ${brl(a.por_ha)}<small>/ha</small></span>${ic('chev', 17, 2)}</button>`).join('');
    return `<div class="av2-sc" tabindex="0" aria-label="Negócios da pesquisa de mercado">${rows}</div>
      <div class="av2-ft"><span class="av2-fl">Média <b>R$ ${brl(c.media_ha)}</b> por ha${D.grau ? ` · grau de fundamentação ${D.grau}` : ' · com menos de 3 negócios o laudo fica sem grau'} · hectare ideal${c.ideal_da_pesquisa ? ' (a média)' : ''}</span><button type="button" class="av-lk" data-av="ideal">R$ ${brl(c.ideal_ha)}</button></div>`;
  };

  // ------------------------------------------------------------ o que falta para emitir
  const ACAO = { uso: 'trazer-ou-mao', valor: 'ideal', benf: 'benf', prop: 'voltar', dados: 'dados', fotos: 'fotos' };
  const pendencias = () => {
    const L = D.checklist;
    const ok = L.filter((x) => x.ok).length;
    const l = D.valuation.laudo;
    { const st = root.querySelector('[data-av-ph-s]'); if (st) st.innerHTML = l ? (l.mudou ? `<b>Alterada</b><small>Depois do laudo nº ${esc(l.number)}</small>` : `<b>Laudo nº ${esc(l.number)}</b><small>Emitido em ${esc(l.date)}</small>`)
      : ok === L.length ? '<b>Tudo pronto</b><small>Pode emitir o laudo</small>' : `<b>Pronto para emitir?</b><small>${ok} de ${L.length} itens conferidos</small>`; }
    const pdf = l ? `/sisgeo/avaliacao/laudos/${l.id}/pdf` : '';
    const card = !l ? '' : l.mudou
      ? `<div class="av2-ld is-w"><div class="av2-ld-h"><span class="av2-ld-i" aria-hidden="true">${ic('alert', 20)}</span><div><h2>A avaliação mudou depois do laudo nº ${esc(l.number)}</h2><p>Alterada em ${esc(l.alterada)}. O laudo emitido não traz essas mudanças.</p></div></div>
        <div class="av2-ld-cp"><div><span>No laudo emitido</span><b>R$ ${esc(l.value)}</b></div><div><span>Agora</span><b>R$ ${brl(D.calc.valor)}</b></div></div>
        <p class="av2-ld-t">Para o cliente receber o valor certo, emita o laudo atualizado. O anterior continua guardado.</p>
        <div class="av2-ld-a is-cel"><a class="av-lk" href="${pdf}" target="_blank" rel="noopener">Ver o laudo nº ${esc(l.number)}</a></div></div>`
      : `<div class="av2-ld"><div class="av2-ld-h"><span class="av2-ld-i" aria-hidden="true">${ic('laudo', 20)}</span><div><h2>Laudo nº ${esc(l.number)}</h2><p>Emitido em ${esc(l.date)}</p></div></div>
        <div class="av2-ld-cp"><div><span>Valor no laudo</span><b>R$ ${esc(l.value)}</b></div></div>
        <p class="av2-ld-ok">${ic('check', 16, 2.2)}Nada mudou na avaliação depois deste laudo</p>
        <div class="av2-ld-a"><button type="button" class="av-lk is-cel" data-av="de-novo">Emitir de novo</button><button type="button" class="av-lk" data-av="laudos">Ver todos os laudos</button></div></div>`;
    root.querySelector('[data-av-check]').innerHTML = l && ok === L.length ? card : `${card}<h2${l ? ' class="av2-ld-sub"' : ''}>${l ? 'Ainda falta para o próximo laudo' : 'Para emitir o laudo'}</h2><p>${ok === L.length ? 'Tudo pronto' : `${ok} de ${L.length} prontos`}</p>
      <div class="av2-pg" aria-hidden="true"><i style="width:${Math.round((100 * ok) / L.length)}%"></i></div>
      ${L.map((x) => `<div class="av2-sp"><span class="av2-oi${x.ok ? '' : ' is-w'}" aria-hidden="true">${ic(x.ok ? 'check' : 'alert', 15, 2.2)}</span><div><b>${esc(x.label)}</b><small>${esc(x.sub)}</small>
        ${x.acao ? (x.key === 'prop' ? `<a class="av-lk" href="${esc(root.dataset.back)}">${esc(x.acao)}</a>` : `<button type="button" class="av-lk" data-av="${ACAO[x.key]}">${esc(x.acao)}</button>`) : ''}</div></div>`).join('')}`;
  };

  // ------------------------------------------------------------ cada uso da terra nua (classe, limitação e acesso)
  const CLD = [['Lavoura sem limitação', 'Plana, solo fundo e fértil'], ['Lavoura com poucas limitações', 'Pede cuidados simples de conservação'], ['Lavoura com limitações', 'Pede curva de nível e correção'],
    ['Lavoura de vez em quando', 'Melhor com pasto, lavoura ocasional'], ['Pasto ou mata, sem erosão', 'Encharcada ou pedregosa, mas plana'], ['Pasto ou mata com limitações', 'Inclinada ou de solo raso'],
    ['Pasto ou mata com limitações fortes', 'Muito inclinada ou degradada'], ['Só preservação', 'Reserva legal, APP, beira de rio, morro']];
  const ACD = ['Asfaltada, uso o ano todo', 'Estrada de primeira classe, não asfaltada', 'Estrada de terra, uso o ano todo', 'Estradas e servidões de passagem', 'Porteiras nas servidões, problemas na chuva', 'Córregos sem ponte, problemas até na seca'];
  const PLANTADO = { lavoura: (b) => b.tipo === 'lavoura' && !/past|capim|braqui|palma|forrage/i.test(b.nome), pastagem: (b) => b.tipo === 'lavoura' && /past|capim|braqui|palma|forrage/i.test(b.nome) };
  const modalClasse = (i) => {
    const novo = i == null;
    const x = novo ? { name: '', area: 0, classe: 'III', limite: '', fator_classe: 0.8, acesso: 'Ótima', color: '#8A958D', origem: 'mao', partes: [] } : D.calc.classes[i];
    const temAnalise = !novo && x.area_analise > 0;
    const st = { classe: x.classe, fator: x.fator_classe, limite: x.limite, acesso: x.acesso, origem: temAnalise ? x.origem : 'mao' };
    const ci = () => OP.classes.findIndex((c) => c.key === st.classe);
    const fa = () => OP.acessos.find((a) => a.label === st.acesso)?.fator ?? 1;
    const area = (g) => (st.origem === 'analise' ? x.area_analise : lerNum(g.corpo.querySelector('[name=area]')?.value));
    const plantado = PLANTADO[x.key] ? D.calc.benfeitorias.filter(PLANTADO[x.key]) : [];
    const sg = (name, opts, val, cls = '') => `<div class="av-sg ${cls}" role="radiogroup" data-sg="${name}">${opts.map(([v, t, lab]) => `<button type="button" role="radio" aria-checked="${String(v) === String(val)}" data-v="${esc(v)}"${lab ? ` aria-label="${esc(lab)}"` : ''}>${esc(t)}</button>`).join('')}</div>`;
    const conta = (g) => {
      const ar = area(g);
      const vha = D.calc.ideal_ha * st.fator * fa();
      const cl = `${st.classe}${st.limite}`;
      g.corpo.querySelector('[data-conta]').innerHTML = `<span>${D.calc.ideal_ha ? `R$ ${brl(D.calc.ideal_ha)} por ha ideal × ${num(st.fator)} da classe ${esc(cl)} × ${pct(fa())} do acesso = R$ ${brl(vha)} por ha · × ${num(ar, 4)} ha` : 'Falta o valor do hectare na região: informe para ver o valor deste uso.'}</span><b>R$ ${brl(ar * vha)}</b>`;
      g.corpo.querySelector('[data-cl-nome]').textContent = `Classe ${cl} · ${CLD[ci()][0]}`;
      g.corpo.querySelector('[data-cl-det]').textContent = CLD[ci()][1];
      g.corpo.querySelector('[data-ac-det]').textContent = `${ACD[OP.acessos.findIndex((a) => a.label === st.acesso)]} · escala de valor ${pct(fa())}`;
      if (rod) rod.textContent = `R$ ${brl(vha)} por ha · R$ ${brl(ar * vha)}`;
    };
    let rod = null;
    const areaBox = () => (st.origem === 'analise'
      ? `<div class="av-u-ar"><strong>${num(x.area_analise, 4)}<span>ha</span></strong><div><small>Análise de ${esc(D.valuation.uso_data || '')}</small><p>${esc((x.partes || []).map((p) => `${p.name} ${num(p.area, 4)} ha`).join(' · '))}</p></div><button type="button" class="av-lk" data-av-trocar>Trocar</button></div>`
      : `${fd('area', 'Área (ha)', x.area ? num(x.area, 4) : '', 'inputmode="numeric" placeholder="0,0000"', '', 'ha')}${temAnalise ? `<p class="av-dica">A análise mediu ${num(x.area_analise, 4)} ha. Use o que estiver na matrícula ou no projeto.</p>` : ''}`);
    I.abreGaveta({
      titulo: novo ? 'Novo uso do solo' : x.name, sub: `Terra nua · ${D.property.name}`, centro: true, classe: 'av-gv av-u', salvar: 'Salvar',
      corpo: `${novo ? fd('nome', 'Uso do solo', '', 'maxlength="80" placeholder="Ex.: Lavoura irrigada"') : ''}
        <section class="av-u-se"><h3>Área</h3>${temAnalise ? sg('origem', [['analise', 'Da análise do SiSGeo'], ['mao', 'Informar à mão']], st.origem, 'av-u-src') : ''}<div data-area>${areaBox()}</div></section>
        <section class="av-u-se"><h3>Classe de capacidade de uso</h3>
          ${sg('classe', OP.classes.map((c, j) => [c.key, c.key, `Classe ${c.key}: ${CLD[j][0]}`]), st.classe, 'av-u-8')}
          <div class="av-u-cl"><div><b data-cl-nome></b><small data-cl-det></small></div><label class="av-u-fat"><span>Fator</span><input name="fator" inputmode="numeric" value="${num(st.fator)}" aria-label="Fator da classe"></label></div>
          <div class="av-hl"><h3>Limitação principal</h3><small>Opcional · vira a subclasse, como IIs</small></div>
          ${sg('limite', OP.limites.filter(([k]) => k).map(([k, t]) => [k, t === 'Excesso de água' ? 'Água' : t]), st.limite, 'is-4')}</section>
        <section class="av-u-se"><h3>Situação e acesso</h3>${sg('acesso', OP.acessos.map((a) => [a.label, a.label]), st.acesso, 'is-6')}<p class="av-dica" data-ac-det></p></section>
        <div class="av-u-calc" aria-live="polite" data-conta></div>
        ${plantado.length ? `<div class="av-u-pl"><span class="av2-ri" aria-hidden="true">${ic('folha', 18)}</span><div><b>${x.key === 'pastagem' ? 'O capim formado vale à parte, nas benfeitorias' : 'O que está plantado vale à parte, nas benfeitorias'}</b><small>${esc(plantado.map((b) => b.nome).join(' · '))}</small></div><button type="button" class="av-lk" data-av-plant="${esc(plantado[0].id)}">R$ ${brl(plantado.reduce((s, b) => s + b.hoje, 0))}</button></div>` : ''}
        ${novo ? '' : '<button type="button" class="av-lk is-danger" data-tirar>Tirar este uso da avaliação</button>'}`,
      pronto: (g) => {
        g.host.querySelector('.gi-dr-f').insertAdjacentHTML('afterbegin', '<span class="av-rod" data-rod></span>');
        rod = g.host.querySelector('[data-rod]');
        const fi = g.corpo.querySelector('[name=fator]');
        mascara(fi, 2);
        const ligaArea = () => { const a = g.corpo.querySelector('[name=area]'); if (a) { mascara(a, 4); a.addEventListener('input', () => conta(g)); } const t = g.corpo.querySelector('[data-av-trocar]'); if (t) t.addEventListener('click', () => { g.fecha(true); modalTrazer(); }); };
        ligaArea();
        g.corpo.querySelectorAll('[data-sg]').forEach((box) => box.addEventListener('click', (e) => {
          const b = e.target.closest('[role=radio]');
          if (!b) return;
          const k = box.dataset.sg;
          const desmarca = k === 'limite' && b.getAttribute('aria-checked') === 'true';
          box.querySelectorAll('[role=radio]').forEach((y) => y.setAttribute('aria-checked', String(y === b && !desmarca)));
          st[k] = desmarca ? '' : b.dataset.v;
          if (k === 'classe') { st.fator = OP.classes[ci()].fator; fi.value = num(st.fator); }
          if (k === 'origem') { g.corpo.querySelector('[data-area]').innerHTML = areaBox(); ligaArea(); }
          conta(g);
        }));
        fi.addEventListener('input', () => { st.fator = lerNum(fi.value); conta(g); });
        const pl = g.corpo.querySelector('[data-av-plant]');
        if (pl) pl.addEventListener('click', () => { g.fecha(true); wizard(pl.dataset.avPlant); });
        const tirar = g.corpo.querySelector('[data-tirar]');
        if (tirar) tirar.addEventListener('click', async () => { await salva('classes', D.calc.classes.filter((_, j) => j !== i)); g.fecha(true); toast(`${x.name} saiu da avaliação.`); });
        conta(g);
      },
      aoEnviar: async (g) => {
        const lst = D.calc.classes.map((c) => ({ key: c.key, name: c.name, color: c.color, area: c.area, classe: c.classe, limite: c.limite, fator_classe: c.fator_classe, acesso: c.acesso, origem: c.origem, area_analise: c.area_analise, partes: c.partes }));
        const item = { ...(novo ? { key: `manual${Date.now()}`, color: '#8A958D' } : lst[i]), classe: st.classe, limite: st.limite, fator_classe: lerNum(g.corpo.querySelector('[name=fator]').value), acesso: st.acesso, origem: st.origem, area: area(g) };
        if (novo) item.name = g.corpo.querySelector('[name=nome]').value.trim();
        if (!item.name || item.area <= 0) throw new Error(novo ? 'Informe o nome do uso e a área.' : 'Informe a área.');
        if (novo) lst.push(item); else lst[i] = item;
        await salva('classes', lst);
        toast('Terra nua recalculada.');
      },
    });
  };

  // ------------------------------------------------------------ trazer o uso do solo da análise
  const modalTrazer = async () => {
    let P;
    try { P = (await pega(`/sisgeo/imoveis/${PID}/avaliacao/uso-da-analise`)).data; } catch (err) { toast(err.message, true); return; }
    const an = P.analises[0];
    const mapa = { ...P.mapa };
    const GR = P.grupos.filter((g) => g.key !== 'app');
    const antes = Object.fromEntries(D.calc.classes.map((c) => [c.key, c]));
    const grupos = () => {
      const s = Object.fromEntries(P.grupos.map((g) => [g.key, 0]));
      an.classes.forEach((c) => { if (mapa[c.key] !== 'fora') s[mapa[c.key]] += c.area; });
      const app = Math.min(P.app_ha || 0, s.reserva);
      s.reserva -= app; s.app = app;
      return s;
    };
    const valorDe = (k, area) => { const o = antes[k]; const cl = OP.classes.find((c) => c.key === (o?.classe || { lavoura: 'II', pastagem: 'III', reserva: 'VIII', app: 'VIII', sede: 'II' }[k])); const f = o ? o.fator_classe * (OP.acessos.find((a) => a.label === o.acesso)?.fator ?? 1) : cl.fator; return area * D.calc.ideal_ha * f; };
    const dif = (g) => {
      const s = grupos();
      const manual = D.calc.classes.filter((c) => !P.grupos.some((x) => x.key === c.key));
      const depois = P.grupos.reduce((t, x) => t + valorDe(x.key, s[x.key]), 0) + manual.reduce((t, c) => t + c.valor, 0);
      g.corpo.querySelector('[data-dif]').innerHTML = P.grupos.filter((x) => s[x.key] > 0 || antes[x.key]).map((x) => {
        const a = antes[x.key]?.area || 0; const d = s[x.key];
        return `<div class="av-u-dif"><span>${esc(x.name)}</span><span class="o">${num(a, 4)} ha</span><span class="ar" aria-hidden="true">→</span><span class="${Math.abs(a - d) > 0.00005 ? 'ch' : ''}">${num(d, 4)} ha</span></div>`;
      }).join('');
      rod.innerHTML = `Terra nua R$ ${brl(D.calc.terra)} → <b>R$ ${brl(depois)}</b>`;
    };
    let rod;
    I.abreGaveta({
      titulo: 'Trazer o uso do solo da análise', sub: 'As áreas da terra nua vêm prontas do SiSGeo', centro: true, larga: true, classe: 'av-gv av-u', salvar: 'Usar estas áreas',
      corpo: `<section class="av-u-se"><h3>Qual análise</h3><div class="av-u-rad">${P.analises.map((a, j) => `<button type="button" aria-pressed="${j === 0}"><span class="o" aria-hidden="true"></span><span><b>Análise de ${esc(a.data)}</b><small>Uso do solo por satélite · ${num(a.area, 4)} ha</small></span>${j === 0 ? '<span class="av-pi">A mais nova</span>' : ''}</button>`).join('')}</div></section>
        <section class="av-u-se"><h3>Como cada uso entra na avaliação</h3><div class="av-u-mp is-hd"><span>Na análise</span><span></span><span>Entra como</span><span>Área</span></div>
          ${an.classes.map((c) => `<div class="av-u-mp"><span class="cl"><i style="background:${esc(c.color)}"></i>${esc(c.name)}</span><span class="ar" aria-hidden="true">${ic('seta', 15, 2)}</span>
            <select data-mp="${esc(c.key)}" aria-label="${esc(c.name)} entra como">${GR.map((x) => `<option value="${x.key}"${mapa[c.key] === x.key ? ' selected' : ''}>${esc(x.name)}</option>`).join('')}<option value="fora"${mapa[c.key] === 'fora' ? ' selected' : ''}>Não entra na avaliação</option></select><span>${num(c.area, 4)} ha</span></div>`).join('')}
          <p class="av-dica">${P.app_ha ? `A APP vem do recibo do CAR (${num(P.app_ha, 4)} ha) e sai de dentro da reserva legal e mata.` : 'O imóvel não tem APP informada no cadastro; se tiver, informe na ficha do imóvel.'}</p></section>
        <section class="av-u-se"><h3>O que muda</h3><div data-dif></div></section>`,
      pronto: (g) => {
        g.host.querySelector('.gi-dr-f').insertAdjacentHTML('afterbegin', '<span class="av-rod" data-rod></span>');
        rod = g.host.querySelector('[data-rod]');
        g.corpo.addEventListener('change', (e) => { const s = e.target.closest('[data-mp]'); if (s) { mapa[s.dataset.mp] = s.value; dif(g); } });
        dif(g);
      },
      aoEnviar: async () => {
        const out = await envia('/trazer-uso', { mapa: JSON.stringify(mapa) });
        D = out.data; aba = 'T'; render();
        toast('Áreas trazidas da análise. Confira a classe de cada uso.');
      },
    });
  };

  // ------------------------------------------------------------ valor do hectare e pesquisa de mercado
  const modalIdeal = () => I.abreGaveta({
    titulo: 'Valor do hectare na região', sub: 'Quanto vale um hectare de terra de primeira (classe I, acesso ótimo) aqui.', centro: true, classe: 'av-gv', salvar: 'Salvar',
    corpo: `${fd('ideal', 'Valor por hectare', D.valuation.ideal_ha_set ? `R$ ${brl(D.valuation.ideal_ha_set)}` : '', 'inputmode="numeric" placeholder="R$ 0,00"', 'is-big')}
      ${D.calc.media_ha ? `<button type="button" class="av-media" data-media>${ic('grafico', 17)}<span><b>Usar a média da pesquisa · R$ ${brl(D.calc.media_ha)}</b><small>${D.calc.amostras.length} ${D.calc.amostras.length === 1 ? 'negócio parecido' : 'negócios parecidos'} na região</small></span></button>` : '<p class="av-dica is-info">Sem pesquisa de mercado ainda. Você pode digitar o valor aqui ou adicionar negócios parecidos na pesquisa, e a média entra sozinha.</p>'}
      <p class="av-dica">Cada uso do solo vale: área × este valor × fator da classe × fator do acesso.</p>`,
    pronto: (g) => {
      const el = g.corpo.querySelector('[name=ideal]');
      el.addEventListener('input', () => { const x = el.value.replace(/\D/g, '').replace(/^0+/, '').slice(0, 13); el.value = x ? `R$ ${brl(Number(x) / 100)}` : ''; });
      const m = g.corpo.querySelector('[data-media]');
      if (m) m.addEventListener('click', () => { el.value = ''; m.classList.add('is-on'); el.placeholder = `Média da pesquisa · R$ ${brl(D.calc.media_ha)}`; });
    },
    aoEnviar: async (g) => { await salva('ideal_ha', lerNum(g.corpo.querySelector('[name=ideal]').value)); toast('Hectare ideal atualizado.'); },
  });

  const modalAmostra = (i) => {
    const novo = i == null;
    const a = novo ? { tipo: 'oferta' } : D.calc.amostras[i];
    const lst = () => D.calc.amostras.map(({ por_ha: _, ...r }) => r);
    I.abreGaveta({
      titulo: novo ? 'Novo negócio na pesquisa' : a.nome, sub: 'Imóvel parecido na região, oferecido ou vendido.', centro: true, classe: 'av-gv', salvar: 'Salvar',
      corpo: `${campo('nome', 'Imóvel', a.nome, 'maxlength="120"')}${campo('lugar', 'Município ou região', a.lugar, 'maxlength="120"')}
        ${seg('tipo', [['oferta', 'Oferta'], ['venda', 'Venda feita']], a.tipo)}
        <div class="av-g3">${campo('data', 'Mês e ano', a.data, 'maxlength="7" inputmode="numeric" placeholder=" "')}${campo('area', 'Área (ha)', a.area ? num(a.area, 4) : '', 'inputmode="numeric"')}${campo('preco', 'Preço (R$)', a.preco ? brl(a.preco) : '', 'inputmode="numeric"')}</div>
        ${campo('fonte', 'Fonte (corretor, anúncio, cartório)', a.fonte, 'maxlength="160"')}
        ${novo ? '' : '<button type="button" class="av-lk is-danger" data-tirar>Tirar da pesquisa</button>'}`,
      pronto: (g) => {
        mascara(g.corpo.querySelector('[name=area]'), 4); mascara(g.corpo.querySelector('[name=preco]'), 2); ligaSeg(g.corpo);
        const dt = g.corpo.querySelector('[name=data]');
        dt.addEventListener('input', () => { const d = dt.value.replace(/\D/g, '').slice(0, 6); dt.value = d.length > 2 ? `${d.slice(0, 2)}/${d.slice(2)}` : d; });
        const tirar = g.corpo.querySelector('[data-tirar]');
        if (tirar) tirar.addEventListener('click', async () => { await salva('amostras', lst().filter((_, j) => j !== i)); g.fecha(true); toast('Negócio tirado da pesquisa.'); });
      },
      aoEnviar: async (g) => {
        const v = (n) => g.corpo.querySelector(`[name=${n}]`).value.trim();
        const item = { nome: v('nome'), lugar: v('lugar'), tipo: valSeg(g.corpo, 'tipo'), data: v('data'), area: lerNum(v('area')), preco: lerNum(v('preco')), fonte: v('fonte') };
        if (!item.nome || item.area <= 0 || item.preco <= 0) throw new Error('Informe o imóvel, a área e o preço.');
        const l = lst();
        if (novo) l.push(item); else l[i] = item;
        await salva('amostras', l);
        toast('Pesquisa atualizada.');
      },
    });
  };


  // ------------------------------------------------------------ benfeitorias
  const wizard = (id) => {
    const old = id ? D.calc.benfeitorias.find((b) => b.id === id) : null;
    const st = old ? { ...old, fotos: [...(old.fotos || [])] } : { tipo: 'construcao', nome: '', material: '', unidade: '', qtd: 0, ano: '', custo: 0, estado: 1, uso: 0, cessao: true, fotos: [] };
    st.auto = old ? old.nome : '';
    const CAT = OP.catalogo || [];
    const sem = (x) => String(x || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().replace(/\s+/g, ' ').trim();
    let passo = old ? 4 : 1;
    let subindo = 0;
    const tipo = () => OP.tipos.find((t) => t.key === st.tipo);
    const fator = () => OP.fator[st.estado][st.uso];
    const NOMES = ['Tipo', 'Medida', 'Estado', 'Conferir'];
    const ED = ['Como nova, sem reparos', 'Pequenos reparos de conservação', 'Reparos simples', 'Reparos importantes', 'Reparos grandes', 'Sem valor de uso'];
    const UD = ['Usada por inteiro', 'Boa parte em uso', 'Metade em uso', 'Quase sem uso'];
    const p1 = () => `<p class="av-q">Que tipo de benfeitoria é?</p><div class="av-tp" role="radiogroup" aria-label="Tipo de benfeitoria">${OP.tipos.map((t) => `<button type="button" role="radio" aria-checked="${t.key === st.tipo}" data-tipo="${t.key}">${ic(ICONE[t.key], 21)}<span>${esc(t.label)}</span></button>`).join('')}</div>
      <div class="av-fds"><div class="av-cat">${fd('nome', 'Nome', st.nome, `maxlength="120" placeholder="Comece a digitar · ex.: curral, silo" autocomplete="off" role="combobox" aria-autocomplete="list" aria-expanded="false" aria-controls="av-cat-l"`)}<div class="av-cat-l" id="av-cat-l" role="listbox" aria-label="Benfeitorias sugeridas" data-cat hidden></div><small class="av-cat-nt" data-cat-nt role="status"></small></div>${fd('material', 'Material ou padrão · opcional', st.material, 'maxlength="240" placeholder="Ex.: alvenaria, telha cerâmica"')}</div>`;
    const p2 = () => {
      const t = tipo();
      const units = [...new Set([...(st.unCat && st.auto === st.nome ? [st.unCat] : []), t.unit, ...t.units])];
      const outra = st.unidade && !units.includes(st.unidade);
      const un = st.unidade || t.unit;
      return `<p class="av-q">Qual o tamanho e quando foi feita?</p>
        <div class="av-g2">${fd('qtd', 'Quantidade', st.qtd ? num(st.qtd, 2) : '', 'inputmode="numeric" placeholder="0,00"', 'is-big', outra ? '' : un)}${fd('ano', 'Feita em (ano)', st.ano || '', 'inputmode="numeric" maxlength="4" placeholder="aaaa"', 'is-big')}</div>
        <div class="av-hl"><h3>Unidade</h3></div>${seg('unidade', [...units.map((u) => [u, u]), ['__outra', 'Outra']], outra ? '__outra' : un, 'is-un')}
        <div data-un-outra ${outra ? '' : 'hidden'}>${fd('un_outra', 'Qual unidade', outra ? st.unidade : '', 'maxlength="20" placeholder="Ex.: cabeças, sacas"')}</div>
        <p class="av-dica">Unidade mais usada para ${esc(t.label.toLowerCase())} nos laudos: <b>${esc(t.unit)}</b></p>`;
    };
    const p3 = () => `<p class="av-q">Como ela está hoje?</p>
      ${fd('custo', `Custo para fazer igual hoje, por ${st.unidade || 'unidade'}`, st.custo ? `R$ ${brl(st.custo)}` : '', 'inputmode="numeric" placeholder="R$ 0,00"', 'is-big')}
      <div class="av-hl"><h3>Estado de conservação</h3><small data-det="estado">${ED[st.estado]}</small></div>${seg('estado', OP.estados.map((e, i) => [i, e]), st.estado, 'is-6')}
      <div class="av-hl"><h3>Quanto é usada</h3><small data-det="uso">${UD[st.uso]}</small></div>${seg('uso', OP.usos.map((u, i) => [i, `${u.label} ${u.pct}%`]), st.uso, 'is-4')}`;
    const p4 = () => {
      const novo = st.qtd * st.custo;
      const fotos = st.fotos.map((f) => `<div class="av-th"><img src="/sisgeo/avaliacao/foto/${f}" alt="Foto da benfeitoria"><button type="button" class="av-th-x" data-tira-foto="${f}" aria-label="Tirar foto">${ic('x', 14, 2.4)}</button></div>`).join('')
        + Array.from({ length: subindo }, () => '<div class="av-th is-up"><span class="av-th-sp" aria-hidden="true"></span></div>').join('');
      const linha = (rot, val, p) => `<div><dt>${rot}</dt><dd>${esc(val)}</dd><button type="button" class="av-lk" data-ir="${p}">Alterar</button></div>`;
      return `<div class="av-ok"><span>Vale hoje</span><strong>R$ ${brl(novo * fator())}</strong>
          <div class="av-ok-c"><span>Nova R$ ${brl(novo)}</span><span>× Fator ${num(fator())}</span><span>${esc(OP.estados[st.estado])} · usada ${OP.usos[st.uso].pct}%</span></div></div>
        <dl class="av-dl">${linha('Benfeitoria', `${st.nome} · ${tipo().label}`, 1)}${st.material ? linha('Material ou padrão', st.material, 1) : ''}${linha('Medida', `${numCurto(st.qtd)} ${st.unidade}${st.ano ? ` · feita em ${st.ano}` : ''}`, 2)}
          ${linha('Estado', `${OP.estados[st.estado]} · usada ${OP.usos[st.uso].pct}% · R$ ${brl(st.custo)} por ${st.unidade}`, 3)}</dl>
        <label class="av-swl"><span><b>Entra nos contratos de cessão</b></span><input type="checkbox" class="ge-sw" role="switch" name="cessao"${st.cessao ? ' checked' : ''}></label>
        <label class="av-dz" data-dz><input type="file" accept="image/*" multiple hidden data-dz-in><span class="av-dz-i">${ic('up', 22)}</span><span><b>Arraste as fotos para cá</b><small>ou <u>clique para escolher</u> · opcional, vão para o anexo do laudo</small></span></label>
        ${fotos ? `<div class="av-ths">${fotos}</div>` : ''}
        ${old ? '<button type="button" class="av-lk is-danger" data-excluir>Excluir esta benfeitoria</button>' : ''}`;
    };
    const lerPasso = (g) => {
      const v = (n) => g.corpo.querySelector(`[name=${n}]`);
      if (passo === 1) {
        st.nome = v('nome').value.trim(); st.material = v('material').value.trim();
        if (!st.tipo) throw new Error('Escolha o tipo da benfeitoria.');
        if (!st.nome) st.nome = tipo().label;
      } else if (passo === 2) {
        st.qtd = lerNum(v('qtd').value); st.ano = v('ano').value.replace(/\D/g, '');
        const u = valSeg(g.corpo, 'unidade');
        st.unidade = u === '__outra' ? v('un_outra').value.trim() : u;
        if (st.qtd <= 0) throw new Error('Informe a quantidade.');
        if (!st.unidade) throw new Error('Escolha a unidade de medida.');
        if (st.ano && (Number(st.ano) < 1900 || Number(st.ano) > new Date().getFullYear())) throw new Error('Confira o ano em que foi feita.');
      } else if (passo === 3) {
        st.custo = lerNum(v('custo').value); st.estado = Number(valSeg(g.corpo, 'estado')); st.uso = Number(valSeg(g.corpo, 'uso'));
        if (st.custo <= 0) throw new Error('Informe quanto custa uma nova, por unidade.');
      } else if (passo === 4) st.cessao = v('cessao').checked;
    };
    const desenha = (g) => {
      g.corpo.querySelector('[data-wz-st]').innerHTML = NOMES.map((n, i) => `<li class="${i + 1 < passo ? 'is-ok' : i + 1 === passo ? 'is-on' : ''}"${i + 1 === passo ? ' aria-current="step"' : ''}><span>${i + 1 < passo ? ic('check', 13, 2.6) : i + 1}</span><b>${n}</b></li>`).join('');
      const b = g.corpo.querySelector('[data-wz-b]');
      b.innerHTML = [p1, p2, p3, p4][passo - 1]();
      b.classList.remove('is-in'); void b.offsetWidth; b.classList.add('is-in');
      g.corpo.querySelector('[data-wz-n]').textContent = `Passo ${passo} de 4`;
      g.corpo.querySelector('[data-wz-voltar]').hidden = passo === 1;
      g.corpo.querySelector('[data-wz-go]').innerHTML = passo === 4 ? `${ic('check', 17, 2.4)}Salvar benfeitoria` : `Continuar${ic('seta', 16, 2.2)}`;
      liga(g);
      const f = b.querySelector('input:not([type=file]):not([type=checkbox]),textarea');
      if (f && passo > 1) setTimeout(() => f.focus({ preventScroll: true }), reduce ? 0 : 120);
    };
    const sobe = async (g, files) => {
      const imgs = [...files].filter((f) => /^image\//.test(f.type)).slice(0, Math.max(0, 8 - st.fotos.length));
      if (!imgs.length) return;
      st.cessao = g.corpo.querySelector('[name=cessao]').checked;
      subindo += imgs.length; desenha(g);
      for (const f of imgs) {
        try { const out = await I.envia(`/sisgeo/imoveis/${PID}/avaliacao/foto`, csrf, { foto: f }); st.fotos.push(out.data.id); } catch (err) { toast(err.message, true); }
        subindo -= 1; desenha(g);
      }
    };
    const marcaTipo = (b, item) => {
      st.tipo = item.tipo; st.unidade = item.unidade; st.unCat = item.unidade; st.auto = item.nome;
      b.querySelectorAll('[data-tipo]').forEach((y) => {
        const on = y.dataset.tipo === item.tipo;
        y.setAttribute('aria-checked', String(on));
        if (on) { y.classList.remove('is-auto'); void y.offsetWidth; y.classList.add('is-auto'); }
      });
      const nt = b.querySelector('[data-cat-nt]');
      if (nt) nt.textContent = `Tipo ${tipo().label} e unidade ${item.unidade} marcados pelo nome. Pode trocar.`;
    };
    const ligaCat = (b) => {
      const inp = b.querySelector('[name=nome]'); const lst = b.querySelector('[data-cat]');
      if (!inp || !lst) return;
      let achados = []; let sel = -1;
      const fecha = () => { lst.hidden = true; inp.setAttribute('aria-expanded', 'false'); inp.removeAttribute('aria-activedescendant'); sel = -1; };
      const realce = (nome, q) => {
        const i = sem(nome).indexOf(q.split(' ')[0]);
        return i < 0 || !q ? esc(nome) : `${esc(nome.slice(0, i))}<strong>${esc(nome.slice(i, i + q.split(' ')[0].length))}</strong>${esc(nome.slice(i + q.split(' ')[0].length))}`;
      };
      const pinta = () => {
        const q = sem(inp.value);
        if (!q) { fecha(); return; }
        const pal = q.split(' ');
        achados = CAT.filter((c) => pal.every((p) => sem(c.nome).includes(p)))
          .sort((a, z) => (sem(z.nome).startsWith(q) - sem(a.nome).startsWith(q)) || a.nome.localeCompare(z.nome, 'pt-BR')).slice(0, 8);
        if (!achados.length || (achados.length === 1 && sem(achados[0].nome) === q)) { fecha(); return; }
        const T = Object.fromEntries(OP.tipos.map((t) => [t.key, t.label]));
        lst.innerHTML = achados.map((c, i) => `<button type="button" class="av-cat-o${i === sel ? ' is-on' : ''}" role="option" id="av-cat-${i}" aria-selected="${i === sel}" data-i="${i}" tabindex="-1"><span class="av2-ri" aria-hidden="true">${ic(ICONE[c.tipo] || 'mais', 17)}</span><span><b>${realce(c.nome, q)}</b><small>${esc(T[c.tipo] || '')} · ${esc(c.unidade)}</small></span></button>`).join('');
        lst.hidden = false; inp.setAttribute('aria-expanded', 'true');
        if (sel >= 0) inp.setAttribute('aria-activedescendant', `av-cat-${sel}`); else inp.removeAttribute('aria-activedescendant');
      };
      const escolhe = (c) => { inp.value = c.nome; st.nome = c.nome; marcaTipo(b, c); fecha(); };
      inp.addEventListener('input', () => {
        sel = -1; pinta();
        const q = sem(inp.value); const ex = CAT.find((c) => sem(c.nome) === q);
        if (ex && sem(st.auto) !== q) { st.nome = ex.nome; marcaTipo(b, ex); }
      });
      inp.addEventListener('focus', pinta);
      inp.addEventListener('keydown', (e) => {
        if (lst.hidden) return;
        if (e.key === 'ArrowDown' || e.key === 'ArrowUp') { e.preventDefault(); sel = (sel + (e.key === 'ArrowDown' ? 1 : -1) + achados.length + 1) % (achados.length + 1); if (sel === achados.length) sel = -1; pinta(); const o = lst.querySelector('.is-on'); if (o) o.scrollIntoView({ block: 'nearest' }); }
        else if (e.key === 'Enter' && sel >= 0) { e.preventDefault(); escolhe(achados[sel]); }
        else if (e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); fecha(); }
      });
      lst.addEventListener('mousedown', (e) => e.preventDefault());
      lst.addEventListener('click', (e) => { const o = e.target.closest('[data-i]'); if (o) escolhe(achados[Number(o.dataset.i)]); });
      inp.addEventListener('blur', () => setTimeout(fecha, 120));
    };
    const liga = (g) => {
      const b = g.corpo.querySelector('[data-wz-b]');
      b.querySelectorAll('[data-tipo]').forEach((t) => t.addEventListener('click', () => {
        const mudou = st.tipo !== t.dataset.tipo;
        st.tipo = t.dataset.tipo;
        if (mudou) st.unidade = tipo().unit;
        b.querySelectorAll('[data-tipo]').forEach((y) => y.setAttribute('aria-checked', String(y === t)));
        const nt = b.querySelector('[data-cat-nt]'); if (nt) nt.textContent = '';
        const nome = b.querySelector('[name=nome]');
        if (!nome.value.trim()) nome.focus({ preventScroll: true });
      }));
      ligaCat(b);
      ligaSeg(b, (k, v) => {
        if (k === 'estado' || k === 'uso') { const d = b.querySelector(`[data-det="${k}"]`); if (d) d.textContent = (k === 'estado' ? ED : UD)[Number(v)]; }
        if (k === 'unidade') { const su = b.querySelector('[data-suf]'); if (su) su.textContent = v === '__outra' ? '' : v; }
        if (k === 'unidade') { const o = b.querySelector('[data-un-outra]'); o.hidden = v !== '__outra'; if (!o.hidden) o.querySelector('input').focus(); } });
      const q = b.querySelector('[name=qtd]'); if (q) mascara(q, 2);
      const cu = b.querySelector('[name=custo]');
      if (cu) cu.addEventListener('input', () => { const x = cu.value.replace(/\D/g, '').replace(/^0+/, '').slice(0, 13); cu.value = x ? `R$ ${brl(Number(x) / 100)}` : ''; });
      const ano = b.querySelector('[name=ano]');
      if (ano) ano.addEventListener('input', () => { ano.value = ano.value.replace(/\D/g, '').slice(0, 4); });
      b.querySelectorAll('[data-ir]').forEach((x) => x.addEventListener('click', () => { st.cessao = b.querySelector('[name=cessao]').checked; passo = Number(x.dataset.ir); desenha(g); }));
      const dz = b.querySelector('[data-dz]');
      if (dz) {
        const inp = dz.querySelector('[data-dz-in]');
        inp.addEventListener('change', () => sobe(g, inp.files));
        ['dragenter', 'dragover'].forEach((t) => dz.addEventListener(t, (e) => { e.preventDefault(); dz.classList.add('is-over'); }));
        ['dragleave', 'drop'].forEach((t) => dz.addEventListener(t, (e) => { e.preventDefault(); dz.classList.remove('is-over'); }));
        dz.addEventListener('drop', (e) => sobe(g, e.dataTransfer.files));
      }
      b.querySelectorAll('[data-tira-foto]').forEach((x) => x.addEventListener('click', () => { st.cessao = b.querySelector('[name=cessao]').checked; st.fotos = st.fotos.filter((f) => String(f) !== x.dataset.tiraFoto); desenha(g); }));
      const ex = b.querySelector('[data-excluir]');
      if (ex) ex.addEventListener('click', async () => { await salva('excluir_benfeitoria', old.id); g.fecha(true); toast(`${old.nome} saiu da avaliação.`); });
    };
    I.abreGaveta({
      titulo: old ? old.nome : 'Nova benfeitoria', sub: `Benfeitoria da ${D.property.name}`, centro: true, semRodape: true, classe: 'av-gv av-wz',
      corpo: `<ol class="av-wz-st" data-wz-st></ol><div class="av-wz-b" data-wz-b></div>
        <div class="av-wz-f"><span data-wz-n></span><button type="button" class="av-btn" data-wz-voltar>Voltar</button><button type="button" class="av-btn is-primary" data-wz-go></button></div>`,
      pronto: (g) => {
        desenha(g);
        g.corpo.querySelector('[data-wz-voltar]').addEventListener('click', () => { try { lerPasso(g); } catch { /* volta mesmo assim */ } passo -= 1; desenha(g); });
        g.corpo.querySelector('[data-wz-go]').addEventListener('click', async (e) => {
          g.erro('');
          try { lerPasso(g); } catch (err) { g.erro(err.message); return; }
          if (passo < 4) { passo += 1; desenha(g); return; }
          if (subindo) { g.erro('Espere as fotos terminarem de subir.'); return; }
          const bt = e.currentTarget;
          bt.disabled = true;
          try {
            await salva('benfeitoria', { id: st.id, tipo: st.tipo, nome: st.nome, material: st.material, unidade: st.unidade, qtd: st.qtd, custo: st.custo, ano: st.ano, estado: st.estado, uso: st.uso, cessao: st.cessao, fotos: st.fotos });
            g.fecha(true);
            toast(old ? 'Benfeitoria atualizada.' : 'Benfeitoria adicionada.');
          } catch (err) { g.erro(err.message); bt.disabled = false; }
        });
      },
    });
  };

  // ------------------------------------------------------------ dados do laudo (5 passos, em sisgeo_avaliacao_dados.js)
  const modalDados = () => window.SisgeoLaudoDados.abre({
    I, ic, esc, PID, csrf, toast, seg, ligaSeg, valSeg, salva, sub: `${D.property.name}${D.property.registration ? ` · matrícula ${D.property.registration}` : ''}`,
  });

  // ------------------------------------------------------------ emitir
  const FINS = ['Garantia de crédito rural', 'Compra e venda', 'Inventário ou partilha', 'Outra'];
  const modalEmitir = () => {
    if (!D.calc.classes.length) { toast('Informe o uso do solo antes de emitir o laudo.', true); return; }
    if (!D.calc.ideal_ha) { toast('Informe o valor do hectare na região antes de emitir o laudo.', true); return; }
    const c = D.calc;
    const E = D.valuation.emissao || {};
    const fin0 = E.finalidade || D.valuation.dados.finalidade || FINS[0];
    let fin = FINS.includes(fin0) ? fin0 : 'Outra';
    const docs = D.docs.filter((x) => x.status !== 'dispensado' && (x.status !== 'opcional' || x.version));
    const pode = (x) => x.status === 'ok' || x.status === 'velho';
    const MOD = D.modelo || {};
    const nFotos = c.benfeitorias.reduce((s, b) => s + (b.fotos || []).length, 0);
    const comFoto = c.benfeitorias.filter((b) => (b.fotos || []).length).length;
    const pgFotos = Math.ceil(nFotos / 4);
    const pl = (n) => `${n} ${n === 1 ? 'página' : 'páginas'}`;
    const linha = (x) => `<label class="av-ax${pode(x) ? '' : ' is-off'}"><span class="dt-chk"><input type="checkbox" class="dt-check" data-doc="${esc(x.kind)}" data-pg="${x.pages || 0}"${pode(x) ? (x.anexo === false ? '' : ' checked') : ' disabled'} aria-label="Anexar ${esc(x.label)}"></span>
      <span class="tx"><b>${esc(x.label)}</b><small class="${x.status === 'velho' ? 'is-w' : ''}">${esc(pode(x) ? `${x.sub} · da ficha do imóvel` : 'Falta na ficha do imóvel')}</small></span>
      ${pode(x) ? (x.status === 'velho' ? `<a class="av-ax-b is-s" href="${esc(root.dataset.back)}">${ic('troca', 14, 2)}Trocar</a>` : (x.pages ? `<span class="pg">${pl(x.pages)}</span>` : '')) : `<a class="av-ax-b" href="${esc(root.dataset.back)}">${ic('up', 14, 2)}Enviar</a>`}</label>`;
    const fotos = nFotos ? `<label class="av-ax"><span class="dt-chk"><input type="checkbox" class="dt-check" name="fotos" data-pg="${pgFotos}"${MOD.fotos === false ? '' : ' checked'} aria-label="Anexar as fotos das benfeitorias"></span>
      <span class="tx"><b>Fotos das benfeitorias</b><small>${nFotos} ${nFotos === 1 ? 'foto' : 'fotos'}, 4 por página · da avaliação</small></span><span class="pg">${pl(pgFotos)}</span></label>` : '';
    const sem = c.benfeitorias.length - comFoto;
    const somaOk = D.property.area_ha ? Math.abs(c.area - D.property.area_ha) <= Math.max(0.01, D.property.area_ha * 0.005) : true;
    const ck = (ok, t, s) => `<div class="av-ck"><span class="av2-oi${ok ? '' : ' is-w'}" aria-hidden="true">${ic(ok ? 'check' : 'alert', 15, 2.2)}</span><span><b>${t}</b><small>${s}</small></span></div>`;
    const pr = D.checklist.find((x) => x.key === 'prop');
    I.abreGaveta({
      titulo: 'Emitir laudo de avaliação', sub: `${D.property.name} · R$ ${brl(c.total)}`, centro: true, larga: true, classe: 'av-gv av-u', salvar: 'Emitir laudo',
      corpo: `<section class="av-u-se"><h3>Para que é o laudo</h3>${seg('fin', FINS.map((f) => [f, f]), fin, 'is-fin')}
          <div data-fin-outra ${fin === 'Outra' ? '' : 'hidden'}>${fd('fin_outra', 'Qual finalidade?', fin === 'Outra' ? fin0 : '', 'maxlength="120" placeholder="Ex.: arrendamento"')}</div>
          <div class="av-g2" data-banco ${fin === FINS[0] ? '' : 'hidden'}>${fd('banco', 'Banco', E.banco || '', 'maxlength="120" placeholder="Ex.: Banco do Brasil · agência"')}${fd('solicitante', 'Quem pede o crédito', E.solicitante || D.valuation.dados.solicitante || '', 'maxlength="120"')}</div></section>
        <section class="av-u-se"><h3>Responsável técnico</h3><div class="av-g2">
          ${TECHS.length ? `<label class="av-fd is-sel"><span>Técnico</span><select name="tec">${TECHS.map((t, i) => `<option value="${i}">${esc([t.name, t.role].filter(Boolean).join(' · '))}</option>`).join('')}</select></label>`
    : '<p class="av-dica is-w">Cadastre o técnico em Empresa para a assinatura sair com o nome e o registro.</p>'}
          ${fd('art', 'Número da ART (opcional)', E.art || '', 'maxlength="40" placeholder="Pode informar depois"')}</div></section>
        <section class="av-u-se"><h3>Conferência</h3>
          ${ck(somaOk, D.valuation.uso_data && c.classes.some((x) => x.origem === 'analise') ? `Uso do solo da análise de ${esc(D.valuation.uso_data)}` : 'Uso do solo informado à mão', `${num(c.area, 2)} ha · ${somaOk ? 'a soma bate com a área do imóvel' : `o imóvel tem ${esc(D.property.area_label)}`}`)}
          ${ck(c.amostras.length >= 3, `${c.amostras.length} ${c.amostras.length === 1 ? 'negócio' : 'negócios'} na pesquisa de mercado`, D.grau ? `Grau de fundamentação ${D.grau}` : 'Com menos de 3 negócios o laudo fica sem grau de fundamentação')}
          ${ck(pr.ok, 'Proprietários, matrículas e CAR', `${esc(pr.sub)}${D.property.car_number ? ' · CAR informado' : ' · sem CAR'}`)}
          ${c.benfeitorias.length ? ck(!sem, `Fotos de ${comFoto} das ${c.benfeitorias.length} benfeitorias`, sem ? 'O laudo sai assim mesmo; as que faltam ficam sem foto' : 'Todas com foto') : ''}</section>
        <section class="av-u-se"><label class="av-swl"><span><b>Anexar documentos ao final</b><small>Vêm da ficha do imóvel e da avaliação · o laudo lista o que foi anexado</small></span><input type="checkbox" class="ge-sw" role="switch" name="anexar"${MOD.documentos === false ? '' : ' checked'}></label>
          <div class="av-axb" data-dcs><div class="av-axb-h"><span data-dcs-n></span><button type="button" data-todos></button></div>${docs.map(linha).join('')}${fotos}${!docs.length && !fotos ? '<p class="av-dica" style="padding:12px 14px">Nenhum documento na ficha do imóvel ainda.</p>' : ''}</div>
          ${D.valuation.uso_data ? `<label class="av-ax-map"><span class="av2-ri" aria-hidden="true">${ic('mapa', 18)}</span><span><b>Mapa do uso do solo entra no laudo</b>A terra nua usou a análise do SiSGeo de ${esc(D.valuation.uso_data)}: o mapa sai pintado, com a legenda</span><input type="checkbox" class="ge-sw" role="switch" name="mapa"${MOD.mapa === false ? '' : ' checked'} aria-label="Mapa do uso do solo no laudo"></label>` : ''}</section>
        <div class="av-u-pr">${ic('check', 18, 2.2)}<div><b>Valor no laudo: R$ ${brl(c.valor)}</b><small>${c.valor !== c.total ? `Arredondado como a norma permite · calculado R$ ${brl(c.total)}` : 'Valor calculado, sem arredondamento'}</small></div></div>`,
      pronto: (g) => {
        g.host.querySelector('.gi-dr-f').insertAdjacentHTML('afterbegin', '<span class="av-rod" data-rod></span>');
        const rod = g.host.querySelector('[data-rod]');
        const conta = () => {
          const anexar = g.corpo.querySelector('[name=anexar]').checked;
          const on = [...g.corpo.querySelectorAll('[data-dcs] input:checked')];
          const pg = on.reduce((s, x) => s + Number(x.dataset.pg || 0), 0);
          const falta = g.corpo.querySelectorAll('[data-doc]:disabled').length;
          g.corpo.querySelector('[data-dcs-n]').textContent = `${on.length} ${on.length === 1 ? 'marcado' : 'marcados'}${pg ? ` · ${pl(pg)} a mais` : ''}${falta ? ` · ${falta} ${falta === 1 ? 'falta' : 'faltam'} na ficha do imóvel` : ''}`;
          const livres = [...g.corpo.querySelectorAll('[data-dcs] input:not(:disabled)')];
          const todos = g.corpo.querySelector('[data-todos]');
          todos.hidden = !livres.length; todos.textContent = livres.every((x) => x.checked) ? 'Desmarcar todos' : 'Marcar todos';
          rod.textContent = anexar && pg ? `Laudo + ${pl(pg)} de anexos` : 'Laudo sem anexos';
        };
        ligaSeg(g.corpo, (k, v) => {
          if (k !== 'fin') return;
          fin = v;
          g.corpo.querySelector('[data-fin-outra]').hidden = v !== 'Outra';
          g.corpo.querySelector('[data-banco]').hidden = v !== FINS[0];
        });
        g.corpo.addEventListener('change', (e) => { if (e.target.name === 'anexar') g.corpo.querySelector('[data-dcs]').hidden = !e.target.checked; conta(); });
        g.corpo.querySelector('[data-todos]').addEventListener('click', () => { const l = [...g.corpo.querySelectorAll('[data-dcs] input:not(:disabled)')]; const m = !l.every((x) => x.checked); l.forEach((x) => { x.checked = m; }); conta(); });
        conta();
      },
      aoEnviar: async (g) => {
        const v = (n) => g.corpo.querySelector(`[name=${n}]`);
        const finalidade = fin === 'Outra' ? v('fin_outra').value.trim() : fin;
        if (!finalidade) throw new Error('Informe a finalidade do laudo.');
        const anexar = v('anexar').checked;
        const kinds = anexar ? [...g.corpo.querySelectorAll('[data-doc]:checked')].map((x) => x.dataset.doc) : [];
        const banco = fin === FINS[0] ? v('banco').value.trim() : '';
        const out = await envia('/emitir', { finalidade, tecnico: v('tec') ? v('tec').value : '0', anexos: JSON.stringify(kinds),
          fotos: anexar && v('fotos') && v('fotos').checked ? '1' : '0', mapa: !v('mapa') || v('mapa').checked ? '1' : '0',
          banco, solicitante: fin === FINS[0] ? v('solicitante').value.trim() : '', art: v('art').value.trim() });
        const agora = new Date();
        D.valuation.laudo = { id: out.data.id, number: out.data.number, value: brl(c.valor), mudou: false, alterada: '',
          date: `${agora.toLocaleDateString('pt-BR')} às ${agora.toLocaleTimeString('pt-BR', { hour: '2-digit', minute: '2-digit' })}` };
        D.valuation.emissao = { banco, art: v('art').value.trim(), finalidade };
        D.reports.unshift({ id: out.data.id, number: out.data.number, value: brl(c.valor), date: new Date().toLocaleDateString('pt-BR'), purpose: finalidade });
        render();
        window.open(out.data.url, '_blank', 'noopener');
        toast(`Laudo ${out.data.number} emitido.`);
      },
    });
  };

  // ------------------------------------------------------------ avaliações: nova, anteriores e excluir
  // laudos emitidos do imóvel; só quem já tem mais de uma avaliação vê as guardadas, com "Abrir esta" (sem copiar)
  const modalLaudos = () => {
    const R = D.reports;
    const H = D.history.length > 1 ? D.history : [];
    I.abreGaveta({
      titulo: 'Laudos emitidos', sub: `${D.property.name} · cada laudo fica guardado como saiu`, centro: true, semRodape: true, classe: 'av-gv av-u av-ls',
      corpo: `${R.length ? `<div class="av-ls-l">${R.map((r, j) => `<div class="av-ls-it"><span class="av2-ri" aria-hidden="true">${ic('laudo', 18)}</span><div><b>Laudo nº ${esc(r.number)}${j === 0 ? ' <span class="av-pi">Mais recente</span>' : ''}</b>
          <small>${esc(r.date)} · R$ ${esc(r.value)}</small>${r.purpose ? `<small>${esc(r.purpose)}</small>` : ''}</div>
          <a class="av-btn" href="/sisgeo/avaliacao/laudos/${r.id}/pdf" target="_blank" rel="noopener" aria-label="Abrir o PDF do laudo nº ${esc(r.number)}">${ic('eye', 16)}<span>Abrir PDF</span></a></div>`).join('')}</div>`
        : '<p class="av-dica">Nenhum laudo emitido ainda. Quando você emitir, ele aparece aqui e fica guardado.</p>'}
        ${H.length ? `<section class="av-ls-g" aria-labelledby="av-ls-gt"><h3 id="av-ls-gt">Avaliações guardadas</h3><p>Só uma fica aberta para editar. As outras continuam como estavam.</p>
          ${H.map((h) => `<div class="av-ls-it"><span class="av2-ri" aria-hidden="true">${ic('doc', 18)}</span><div><b>Avaliação de ${esc(h.date)}</b>
            <small>${esc([`R$ ${brl(h.valor)}`, `${num(h.area, 2)} ha`, `${h.benf} ${h.benf === 1 ? 'benfeitoria' : 'benfeitorias'}`].join(' · '))}</small>
            <small>${h.laudos.length ? `${h.laudos.length} ${h.laudos.length === 1 ? 'laudo' : 'laudos'}` : 'Sem laudo'}</small></div>
            ${h.aberta ? '<span class="av-pi">Aberta</span>' : `<button type="button" class="av-btn" data-abrir="${h.id}">${ic('volta', 16)}Abrir esta</button>`}</div>`).join('')}</section>` : ''}`,
      pronto: (g) => g.corpo.querySelectorAll('[data-abrir]').forEach((b) => b.addEventListener('click', async () => {
        b.disabled = true;
        const de = D.history.find((h) => String(h.id) === b.dataset.abrir);
        try {
          const out = await envia('/abrir', { de: b.dataset.abrir });
          D = out.data; aba = 'T'; pg = 1; render(); g.fecha(true);
          toast(`Avaliação de ${de ? de.date : ''} aberta. A outra ficou guardada.`);
        } catch (err) { g.erro(err.message); b.disabled = false; }
      })),
    });
  };
  // laudo já emitido e nada mudou: confirma antes de gerar outro número com o mesmo valor
  const modalDeNovo = () => {
    const l = D.valuation.laudo;
    if (!l) { modalEmitir(); return; }
    I.abreGaveta({
      titulo: 'Emitir outro laudo?', sub: D.property.name, centro: true, classe: 'av-gv av-u', salvar: 'Emitir mesmo assim',
      corpo: `<p class="av-dica">O laudo nº ${esc(l.number)} já está pronto e nada mudou na avaliação desde então. Um novo laudo sai com outro número e com o mesmo valor; o nº ${esc(l.number)} continua guardado.</p>
        <a class="av-btn" href="/sisgeo/avaliacao/laudos/${l.id}/pdf" target="_blank" rel="noopener" style="align-self:flex-start;margin-top:12px">${ic('laudo', 17)}Abrir o laudo nº ${esc(l.number)}</a>`,
      aoEnviar: async () => { setTimeout(modalEmitir, 260); },
    });
  };
  const modalExcluir = () => {
    if (!D.valuation.id) { toast('Não há avaliação para excluir.', true); return; }
    const n = D.history.length;
    I.abreGaveta({
      titulo: 'Excluir esta avaliação?', sub: D.property.name, centro: true, classe: 'av-gv av-u av-del', salvar: 'Excluir avaliação',
      corpo: `<p class="av-dica is-w">Saem as áreas, a pesquisa de mercado, as benfeitorias e as fotos desta avaliação. Não dá para desfazer.</p>
        <p class="av-dica">${D.reports.length ? 'Os laudos já emitidos continuam guardados. ' : ''}${n > 1 ? 'A avaliação anterior volta a ficar aberta.' : 'A página fica vazia para começar de novo.'}</p>`,
      aoEnviar: async () => {
        const out = await envia('/excluir', {});
        D = out.data; aba = 'T'; pg = 1; render();
        toast('Avaliação excluída.');
      },
    });
  };

  const render = () => {
    cabeca(); abas(); pendencias();
    const n = root.querySelector('[data-av-nlaudos]'); if (n) n.textContent = D.reports.length ? String(D.reports.length) : '';
  };
  render();

  // ------------------------------------------------------------ cliques, abas e menu
  const tabs = root.querySelector('[data-av-tabs]');
  tabs.addEventListener('click', (e) => { const b = e.target.closest('[data-aba]'); if (!b || b.dataset.aba === aba) return; aba = b.dataset.aba; abas(); });
  tabs.addEventListener('keydown', (e) => {
    if (!['ArrowLeft', 'ArrowRight', 'Home', 'End'].includes(e.key)) return;
    const k = ['T', 'B', 'M'];
    const j = k.indexOf(aba);
    aba = k[e.key === 'Home' ? 0 : e.key === 'End' ? 2 : (j + (e.key === 'ArrowRight' ? 1 : 2)) % 3];
    e.preventDefault(); abas(); tabs.querySelector(`[data-aba="${aba}"]`).focus();
  });
  root.querySelector('[data-av-panel]').addEventListener('click', (e) => { const b = e.target.closest('[data-pg]'); if (!b || b.disabled) return; pg = Number(b.dataset.pg); abas(); });
  const menu = root.querySelector('[data-av-menu]');
  const menuB = menu.querySelector('[data-av-menu-b]');
  const menuP = menu.querySelector('[data-av-menu-p]');
  const fechaMenu = () => { if (menuP.hidden) return; menuP.classList.remove('is-on'); menuB.setAttribute('aria-expanded', 'false'); setTimeout(() => { menuP.hidden = true; }, reduce ? 0 : 150); };
  menuB.addEventListener('click', () => {
    if (!menuP.hidden) { fechaMenu(); return; }
    menuP.hidden = false; menuB.setAttribute('aria-expanded', 'true'); requestAnimationFrame(() => menuP.classList.add('is-on'));
  });
  document.addEventListener('click', (e) => { if (!menu.contains(e.target)) fechaMenu(); });
  document.addEventListener('keydown', (e) => { if (e.key === 'Escape') fechaMenu(); });
  root.addEventListener('click', async (e) => {
    const a = e.target.closest('[data-av]');
    if (!a || a === root || !a.dataset.av) return; // a página inteira também tem data-av
    fechaMenu();
    const i = a.dataset.i != null ? Number(a.dataset.i) : null;
    switch (a.dataset.av) {
      case 'trazer': modalTrazer(); break;
      case 'trazer-ou-mao': if (D.analysis) modalTrazer(); else modalClasse(null); break;
      case 'classe': modalClasse(i); break;
      case 'uso-novo': modalClasse(null); break;
      case 'ideal': modalIdeal(); break;
      case 'amostra': modalAmostra(i); break;
      case 'benf': wizard(a.dataset.id || null); break;
      case 'fotos': { const b = D.calc.benfeitorias.find((x) => !(x.fotos || []).length); if (b) wizard(b.id); break; }
      case 'dados': modalDados(); break;
      case 'emitir': modalEmitir(); break;
      case 'de-novo': modalDeNovo(); break;
      case 'laudos': modalLaudos(); break;
      case 'excluir': modalExcluir(); break;
      default:
    }
  });
})();
