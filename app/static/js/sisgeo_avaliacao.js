/* SiSGeo · avaliação do imóvel rural: terra nua por uso do solo (classe de capacidade e acesso), pesquisa de mercado,
   benfeitorias em 4 passos e a emissão do laudo com os documentos do imóvel no fim. As janelas usam a gaveta central de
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
    casa: 'M3 21h18M5 21V10l7-5 7 5v11M9 21v-6h6v6', cerca: 'M4 21V6l2-2 2 2v15M16 21V6l2-2 2 2v15M4 10h16M4 16h16', curral: 'M3 20V9h18v11M3 13h18M8 9v11M16 9v11',
    gota: 'M12 3s6 6.5 6 11a6 6 0 0 1-12 0c0-4.5 6-11 6-11z', raio: 'M13 2 4 14h7l-1 8 9-12h-7z', mapa: 'M9 4 3 6v14l6-2 6 2 6-2V4l-6 2zM9 4v14M15 6v14',
    folha: 'M5 19c0-8 6-14 15-14 0 9-6 15-14 15M5 19l7-7', mais: 'M12 5v14M5 12h14', edit: 'M4 20h4L19 9l-4-4L4 16v4zM13.5 6.5l4 4', x: 'M6 6l12 12M18 6 6 18',
    grafico: 'M4 20V10M10 20V4M16 20v-7M22 20H2', balanca: 'M12 3v18M5 7h14M5 7l-3 7a3 3 0 0 0 6 0zM19 7l-3 7a3 3 0 0 0 6 0zM8 21h8', doc: 'M7 3h7l4 4v14H7zM14 3v4h4M10 12h5M10 16h5',
    foto: 'M4 7h3l2-3h6l2 3h3v13H4zM12 17a4 4 0 1 0 0-8 4 4 0 0 0 0 8z', up: 'M12 16V4M7 9l5-5 5 5M4 20h16', check: 'M5 12.5 10 17l9-10', chev: 'm9 6 6 6-6 6', seta: 'M5 12h14M13 6l6 6-6 6',
    trash: 'M4 7h16M10 11v6M14 11v6M6 7l1 13h10l1-13M9 7V4h6v3', eye: 'M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12zM12 15a3 3 0 1 0 0-6 3 3 0 0 0 0 6z',
    alert: 'M12 8v5M12 16.5h.01M10.3 3.9 2.4 18a2 2 0 0 0 1.7 3h15.8a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z', troca: 'M4.5 8.5h13M14 5l3.5 3.5L14 12M19.5 15.5h-13M10 12l-3.5 3.5L10 19',
  };
  const ic = (k, s = 18, sw = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${sw}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  const ICONE = { construcao: 'casa', cerca: 'cerca', curral: 'curral', poco: 'gota', reserv: 'gota', irrig: 'gota', eletrica: 'raio', estrada: 'mapa', lavoura: 'folha', outra: 'mais' };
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
  const area = (name, rot, val, extra = '') => `<label class="ge-c is-ta"><textarea name="${name}" rows="3" placeholder=" " ${extra}>${esc(val ?? '')}</textarea><span>${esc(rot)}</span></label>`;
  const fd = (name, rot, val, extra = '', cls = '', suf = '') => `<label class="av-fd ${cls}"><span>${esc(rot)}</span><input name="${name}" value="${esc(val ?? '')}" ${extra}>${suf ? `<em data-suf>${esc(suf)}</em>` : ''}</label>`;
  const seg = (name, opts, val, cls = '') => `<div class="av-sg ${cls}" role="radiogroup" data-sg="${name}">${opts.map(([v, t, sub]) => `<button type="button" role="radio" aria-checked="${String(v) === String(val)}" data-v="${esc(v)}">${esc(t)}${sub ? `<small>${esc(sub)}</small>` : ''}</button>`).join('')}</div>`;
  const ligaSeg = (box, aoMudar) => box.querySelectorAll('[data-sg]').forEach((g) => g.addEventListener('click', (e) => {
    const b = e.target.closest('[role=radio]');
    if (!b) return;
    g.querySelectorAll('[role=radio]').forEach((x) => x.setAttribute('aria-checked', String(x === b)));
    if (aoMudar) aoMudar(g.dataset.sg, b.dataset.v);
  }));
  const valSeg = (box, name) => box.querySelector(`[data-sg="${name}"] [aria-checked="true"]`)?.dataset.v ?? '';

  // ------------------------------------------------------------ resumo
  const resumo = () => {
    const c = D.calc;
    root.querySelector('[data-av-resumo]').innerHTML = `
      <div class="av-su-v"><span>Valor do imóvel</span><strong>R$ ${brl(c.valor)}</strong><small>${c.por_ha ? `R$ ${brl(c.por_ha)} por hectare` : 'Informe as áreas e os valores'}</small></div>
      <div><span>Terra nua</span><strong>R$ ${brl(c.terra)}</strong>${!c.classes.length ? '<small class="is-falta">Faltam as áreas do uso do solo</small>' : !c.ideal_ha ? '<small class="is-falta">Falta o valor do hectare</small>' : `<small>${c.total ? `${c.pct_terra}% do valor · ` : ''}${num(c.area, 4)} ha</small>`}</div>
      <div><span>Benfeitorias</span><strong>R$ ${brl(c.benf)}</strong><small>${c.total ? `${c.pct_benf}% do valor · ` : ''}${c.benfeitorias.length} ${c.benfeitorias.length === 1 ? 'item' : 'itens'}</small></div>
      <div><span>Atualizada em</span><strong class="av-su-d">${esc(D.valuation.updated || '—')}</strong><small>${D.reports.length ? `Último laudo ${esc(D.reports[0].number)}` : 'Nenhum laudo emitido'}</small></div>`;
  };

  // ------------------------------------------------------------ terra nua
  // o valor do hectare fica à vista no alto do cartão: sem ele a terra nua fica zerada
  const hectare = () => {
    const c = D.calc;
    const n = c.amostras.length;
    const origem = !c.ideal_ha ? 'Digite o valor ou adicione negócios na pesquisa de mercado (a média entra sozinha).'
      : c.ideal_da_pesquisa ? `Média de ${n} ${n === 1 ? 'negócio' : 'negócios'} da pesquisa de mercado`
        : `Digitado por você${c.media_ha ? ` · média da pesquisa R$ ${brl(c.media_ha)}` : ''}`;
    return `<div class="av-ha${c.ideal_ha ? '' : ' is-falta'}"><span class="av-ha-i" aria-hidden="true">${ic(c.ideal_ha ? 'balanca' : 'alert', 20)}</span>
      <div class="av-ha-t"><small>Valor do hectare na região · terra de primeira</small><b>${c.ideal_ha ? `R$ ${brl(c.ideal_ha)}` : 'Falta informar'}</b><em>${esc(origem)}</em></div>
      <button type="button" class="av-btn${c.ideal_ha ? '' : ' is-primary'}" data-av="ideal">${ic('edit', 16)}${c.ideal_ha ? 'Alterar' : 'Informar'}</button></div>`;
  };
  const terra = () => {
    const c = D.calc;
    const box = root.querySelector('[data-av-terra]');
    const tag = D.valuation.uso_data ? `<span class="av-tg">${ic('mapa', 14)}Áreas da análise de ${esc(D.valuation.uso_data)}</span>` : '';
    if (!c.classes.length) {
      box.innerHTML = `<div class="av-h"><h2>Terra nua por uso do solo</h2></div>${hectare()}
        <div class="av-vazio">${ic('mapa', 26)}<b>Falta o uso do solo do imóvel</b><p>${D.analysis ? `A análise de ${esc(D.analysis.date)} já tem as áreas. Traga para cá e confira as classes.` : 'Faça a análise do imóvel no SiSGeo ou informe as áreas à mão.'}</p>
          <div class="av-vazio-a">${D.analysis ? `<button type="button" class="av-btn is-primary" data-av="trazer">${ic('mapa', 17)}Trazer as áreas da análise</button>` : ''}<button type="button" class="av-btn" data-av="uso-novo">${ic('mais', 17)}Informar à mão</button></div></div>`;
      return;
    }
    const tot = c.area || 1;
    const bar = c.classes.map((x) => `<i style="width:${(100 * x.area) / tot}%;background:${esc(x.color)}"></i>`).join('');
    const lg = c.classes.map((x) => `<span><i style="background:${esc(x.color)}"></i>${esc(x.name)} ${num((100 * x.area) / tot, 1)}%</span>`).join('');
    const rows = c.classes.map((x, i) => `<tr><td><button type="button" class="av-uso" data-av="classe" data-i="${i}" aria-label="Classe e acesso de ${esc(x.name)}" title="${esc(x.name)}"><i style="background:${esc(x.color)}"></i><b>${esc(x.name)}</b><span class="av-cl">${esc(x.subclasse)}</span></button></td>
      <td>${num(x.area, 4)}</td><td>${num(x.fator)}</td><td>R$ ${brl(x.valor_ha)}</td><td><b>R$ ${brl(x.valor)}</b></td></tr>`).join('');
    box.innerHTML = `<div class="av-h"><h2>Terra nua por uso do solo</h2>${tag}<button type="button" class="av-lk" data-av="uso-novo" aria-label="Adicionar uso do solo">${ic('mais', 16)}<span>Adicionar</span></button></div>
      ${hectare()}<div class="av-st" role="img" aria-label="Uso do solo do imóvel">${bar}</div><div class="av-lg">${lg}</div>
      <div class="av-tw"><table class="av-t"><thead><tr><th scope="col">Uso do solo e classe</th><th scope="col">Área (ha)</th><th scope="col">Fator</th><th scope="col">Valor por ha</th><th scope="col">Valor</th></tr></thead><tbody>${rows}</tbody>
      <tfoot><tr><td>Terra nua</td><td>${num(c.area, 4)}</td><td>${num(c.nota)}</td><td></td><td>R$ ${brl(c.terra)}</td></tr></tfoot></table></div>
      <div class="av-ft"><span>Valor de cada uso = área × valor do hectare × fator da classe × fator do acesso · nota agronômica <b>${num(c.nota)}</b></span></div>`;
  };
  const OP = D.options;
  const modalClasse = (i) => {
    const novo = i == null;
    const x = novo ? { name: '', area: 0, classe: 'III', limite: '', fator_classe: 0.8, acesso: 'Ótima', color: '#8A958D' } : D.calc.classes[i];
    let st = { classe: x.classe, fator: x.fator_classe, limite: x.limite, acesso: x.acesso };
    const nomeCl = (k) => OP.classes.find((c) => c.key === k);
    const fa = () => OP.acessos.find((a) => a.label === st.acesso)?.fator ?? 1;
    const conta = (g) => {
      const ar = novo ? lerNum(g.corpo.querySelector('[name=area]').value) : x.area;
      const vha = D.calc.ideal_ha * st.fator * fa();
      g.corpo.querySelector('[data-conta]').innerHTML = `${num(ar, 4)} ha × R$ ${brl(D.calc.ideal_ha)} × ${num(st.fator)} × ${num(fa())} = <b>R$ ${brl(ar * vha)}</b>`;
      g.corpo.querySelector('[data-cl-nome]').textContent = `Classe ${st.classe} · ${nomeCl(st.classe).name}`;
    };
    I.abreGaveta({
      titulo: novo ? 'Novo uso do solo' : x.name, sub: novo ? 'Informe a área e a classe de capacidade de uso.' : `${num(x.area, 4)} ha`, centro: true, classe: 'av-gv av-cls', salvar: 'Salvar',
      corpo: `${novo ? `<div class="av-g2">${campo('nome', 'Uso do solo', '', 'maxlength="80"')}${campo('area', 'Área (ha)', '', 'inputmode="numeric"')}</div>` : ''}
        <p class="av-lab">Classe de capacidade de uso</p>
        <div class="av-cls-g" data-sg="classe" role="radiogroup">${OP.classes.map((c) => `<button type="button" role="radio" aria-checked="${c.key === st.classe}" data-v="${c.key}" title="${esc(c.name)}">${c.key}</button>`).join('')}</div>
        <div class="av-cls-b"><span data-cl-nome></span><label class="av-fc">Fator<input name="fator" inputmode="numeric" value="${num(st.fator)}" aria-label="Fator da classe"></label></div>
        <p class="av-lab">Limitação principal <small>forma a subclasse</small></p>
        ${seg('limite', OP.limites, st.limite, 'is-5')}
        <p class="av-lab">Situação e acesso</p>
        ${seg('acesso', OP.acessos.map((a) => [a.label, a.label, `${Math.round(a.fator * 100)}%`]), st.acesso, 'is-3')}
        <p class="av-conta" data-conta></p>
        ${novo ? '' : '<button type="button" class="av-lk is-danger" data-tirar>Tirar este uso da avaliação</button>'}`,
      pronto: (g) => {
        const fi = g.corpo.querySelector('[name=fator]');
        mascara(fi, 2);
        if (novo) mascara(g.corpo.querySelector('[name=area]'), 4);
        g.corpo.querySelector('[data-sg=classe]').addEventListener('click', (e) => {
          const b = e.target.closest('[role=radio]');
          if (!b) return;
          g.corpo.querySelectorAll('[data-sg=classe] [role=radio]').forEach((y) => y.setAttribute('aria-checked', String(y === b)));
          st.classe = b.dataset.v; st.fator = nomeCl(st.classe).fator; fi.value = num(st.fator);
          conta(g);
        });
        ligaSeg(g.corpo, (k, v) => { st[k] = v; conta(g); });
        g.corpo.addEventListener('input', () => { st.fator = lerNum(fi.value); conta(g); });
        const tirar = g.corpo.querySelector('[data-tirar]');
        if (tirar) tirar.addEventListener('click', async () => { await salva('classes', D.calc.classes.filter((_, j) => j !== i)); g.fecha(true); toast(`${x.name} saiu da avaliação.`); });
        conta(g);
      },
      aoEnviar: async (g) => {
        const lst = D.calc.classes.map((c) => ({ key: c.key, name: c.name, color: c.color, area: c.area, classe: c.classe, limite: c.limite, fator_classe: c.fator_classe, acesso: c.acesso }));
        const item = { ...(novo ? { key: `manual${Date.now()}`, color: '#8A958D' } : lst[i]), classe: st.classe, limite: st.limite,
          fator_classe: lerNum(g.corpo.querySelector('[name=fator]').value), acesso: st.acesso };
        if (novo) {
          item.name = g.corpo.querySelector('[name=nome]').value.trim();
          item.area = lerNum(g.corpo.querySelector('[name=area]').value);
          if (!item.name || item.area <= 0) throw new Error('Informe o nome do uso e a área.');
          lst.push(item);
        } else lst[i] = item;
        await salva('classes', lst);
        toast('Terra nua recalculada.');
      },
    });
  };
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

  // ------------------------------------------------------------ pesquisa de mercado
  const pesquisa = () => {
    const c = D.calc;
    const box = root.querySelector('[data-av-pesquisa]');
    const rows = c.amostras.map((a, i) => `<button type="button" class="av-am" data-av="amostra" data-i="${i}"><span class="av-am-t"><b>${esc(a.nome)}</b><small>${esc([a.lugar, a.tipo === 'venda' ? 'venda' : 'oferta', a.data].filter(Boolean).join(' · '))}</small></span>
      <span>${num(a.area, 2)} ha</span><span>R$ ${brl(a.preco)}</span><span><b>R$ ${brl(a.por_ha)}</b></span></button>`).join('');
    box.innerHTML = `<div class="av-h"><h2>Pesquisa de mercado <span>${c.amostras.length}</span></h2><button type="button" class="av-lk" data-av="amostra">${ic('mais', 16)}<span>Adicionar negócio</span></button></div>
      ${c.amostras.length ? `<div class="av-am is-hd"><span>Imóvel parecido na região</span><span>Área</span><span>Preço</span><span>Por ha</span></div>${rows}
      <div class="av-ft">${ic('grafico', 17)}<span>Média <b>R$ ${brl(c.media_ha)} por ha</b> · ${c.amostras.length === 1 ? '1 negócio' : `os ${c.amostras.length} negócios ficam a até ${num(c.desvio_pct, 1)}% da média`}</span></div>`
    : `<div class="av-vazio is-sm"><p>Adicione ofertas e vendas de imóveis parecidos na região. A média vira o hectare de referência do laudo.</p></div>`}`;
  };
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
  let filtro = 'todas';
  const CONSTR = ['construcao', 'curral', 'cerca', 'poco', 'reserv', 'eletrica', 'estrada', 'irrig', 'outra'];
  const benf = () => {
    const c = D.calc;
    const box = root.querySelector('[data-av-benf]');
    const lst = c.benfeitorias.filter((b) => filtro === 'todas' || (filtro === 'constr' ? CONSTR.includes(b.tipo) : b.tipo === 'lavoura'));
    const rows = lst.map((b) => `<button type="button" class="av-ro" data-av="benf" data-id="${esc(b.id)}" aria-label="Editar ${esc(b.nome)}"><span class="av-ri${b.tipo === 'lavoura' ? ' is-r' : ''}" aria-hidden="true">${ic(ICONE[b.tipo] || 'mais', 19)}</span>
      <span class="av-ro-t"><b>${esc(b.nome)}</b><small>${esc(b.sub)}</small></span><span class="av-vl"><b>R$ ${brl(b.hoje)}</b><small>Nova: R$ ${brl(b.novo)}</small></span>${ic('chev', 17, 2)}</button>`).join('');
    box.innerHTML = `<div class="av-h"><h2>Benfeitorias <span>${c.benfeitorias.length}</span></h2><button type="button" class="av-lk" data-av="benf">${ic('mais', 16)}<span>Adicionar</span></button></div>
      ${c.benfeitorias.length ? `<div class="av-fl">${seg('filtro', [['todas', 'Todas'], ['constr', 'Construções'], ['lav', 'Lavouras e pastagens']], filtro)}</div>${rows || '<p class="av-vazio is-sm">Nada neste filtro.</p>'}
      <div class="av-ft is-tot"><span>Valor de hoje, já descontado o desgaste</span><b>R$ ${brl(c.benf)}</b></div>`
    : `<div class="av-vazio">${ic('casa', 26)}<b>Nenhuma benfeitoria ainda</b><p>Casas, galpões, currais, cercas, poços, redes, lavouras e pastagens formadas.</p><div class="av-vazio-a"><button type="button" class="av-btn is-primary" data-av="benf">${ic('mais', 17)}Adicionar benfeitoria</button></div></div>`}`;
    ligaSeg(box, (_, v) => { filtro = v === 'lav' ? 'lav' : v; benf(); });
  };
  const wizard = (id) => {
    const old = id ? D.calc.benfeitorias.find((b) => b.id === id) : null;
    const st = old ? { ...old, fotos: [...(old.fotos || [])] } : { tipo: 'construcao', nome: '', material: '', unidade: '', qtd: 0, ano: '', custo: 0, estado: 1, uso: 0, cessao: true, fotos: [] };
    let passo = old ? 4 : 1;
    let subindo = 0;
    const tipo = () => OP.tipos.find((t) => t.key === st.tipo);
    const fator = () => OP.fator[st.estado][st.uso];
    const NOMES = ['Tipo', 'Medida', 'Estado', 'Conferir'];
    const ED = ['Como nova, sem reparos', 'Pequenos reparos de conservação', 'Reparos simples', 'Reparos importantes', 'Reparos grandes', 'Sem valor de uso'];
    const UD = ['Usada por inteiro', 'Boa parte em uso', 'Metade em uso', 'Quase sem uso'];
    const p1 = () => `<p class="av-q">Que tipo de benfeitoria é?</p><div class="av-tp" role="radiogroup" aria-label="Tipo de benfeitoria">${OP.tipos.map((t) => `<button type="button" role="radio" aria-checked="${t.key === st.tipo}" data-tipo="${t.key}">${ic(ICONE[t.key], 21)}<span>${esc(t.label)}</span></button>`).join('')}</div>
      <div class="av-fds">${fd('nome', 'Nome', st.nome, `maxlength="120" placeholder="${esc(tipo()?.label || 'Ex.: Casa sede')}"`)}${fd('material', 'Material ou padrão · opcional', st.material, 'maxlength="240" placeholder="Ex.: alvenaria, telha cerâmica"')}</div>`;
    const p2 = () => {
      const t = tipo();
      const units = [t.unit, ...t.units];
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
    const liga = (g) => {
      const b = g.corpo.querySelector('[data-wz-b]');
      b.querySelectorAll('[data-tipo]').forEach((t) => t.addEventListener('click', () => {
        const mudou = st.tipo !== t.dataset.tipo;
        st.tipo = t.dataset.tipo;
        if (mudou) st.unidade = tipo().unit;
        b.querySelectorAll('[data-tipo]').forEach((y) => y.setAttribute('aria-checked', String(y === t)));
        const nome = b.querySelector('[name=nome]');
        nome.placeholder = tipo().label;
        if (!nome.value.trim()) nome.focus({ preventScroll: true });
      }));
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

  // ------------------------------------------------------------ dados do laudo (o modal será remodelado)
  const modalDados = () => {
    const d = D.valuation.dados || {};
    I.abreGaveta({
      titulo: 'Dados do laudo', sub: 'O que o laudo precisa além das contas.', centro: true, larga: true, classe: 'av-gv', salvar: 'Salvar',
      corpo: `<div class="av-g2">${campo('solicitante', 'Solicitante', d.solicitante, 'maxlength="120"')}${campo('data_vistoria', 'Data da vistoria', d.data_vistoria, 'maxlength="10" inputmode="numeric"')}</div>
        ${campo('acompanhante', 'Quem acompanhou a vistoria', d.acompanhante, 'maxlength="120"')}
        ${area('confrontacoes', 'Confrontações (norte, sul, leste e oeste)', d.confrontacoes, 'maxlength="600"')}
        ${area('roteiro', 'Roteiro de acesso', d.roteiro, 'maxlength="600"')}
        <div class="av-g2">${campo('bioma', 'Bioma', d.bioma, 'maxlength="60"')}${campo('solo', 'Solo', d.solo, 'maxlength="160"')}</div>
        ${area('restricoes', 'Restrições ambientais', d.restricoes, 'maxlength="400"')}
        <div class="av-g2">${campo('dominio', 'Domínio', d.dominio, 'maxlength="40"')}${campo('liquidez', 'Liquidez', d.liquidez, 'maxlength="40"')}</div>
        ${area('riscos', 'Riscos', d.riscos, 'maxlength="400"')}${area('observacoes', 'Observações', d.observacoes, 'maxlength="800"')}`,
      pronto: (g) => {
        const dt = g.corpo.querySelector('[name=data_vistoria]');
        dt.addEventListener('input', () => { const x = dt.value.replace(/\D/g, '').slice(0, 8); dt.value = x.length > 4 ? `${x.slice(0, 2)}/${x.slice(2, 4)}/${x.slice(4)}` : x.length > 2 ? `${x.slice(0, 2)}/${x.slice(2)}` : x; });
      },
      aoEnviar: async (g) => {
        const out = {};
        g.corpo.querySelectorAll('[name]').forEach((el) => { out[el.name] = el.value.trim(); });
        await salva('dados', out);
        toast('Dados do laudo guardados.');
      },
    });
  };

  // ------------------------------------------------------------ emitir
  const FINS = ['Garantia de crédito rural', 'Compra e venda', 'Partilha ou inventário', 'Arrendamento', 'Outra'];
  const modalEmitir = () => {
    if (!D.calc.classes.length) { toast('Informe o uso do solo antes de emitir o laudo.', true); return; }
    const docs = D.docs.filter((x) => x.status !== 'opcional' || x.version);
    const pode = (x) => x.status === 'ok' || x.status === 'velho';
    const temFotos = D.calc.benfeitorias.some((b) => (b.fotos || []).length);
    const lista = docs.map((x) => `<label class="av-dc${pode(x) ? '' : ' is-off'}"><span class="dt-chk"><input type="checkbox" class="dt-check" data-doc="${esc(x.kind)}" data-pg="${x.pages || 0}"${pode(x) ? ' checked' : ' disabled'} aria-label="Anexar ${esc(x.label)}"></span>
      <span class="av-dc-t"><b>${esc(x.label)}</b><small class="${x.status === 'velho' ? 'is-w' : ''}">${esc(pode(x) ? `${x.pages ? `${x.pages} ${x.pages === 1 ? 'página' : 'páginas'} · ` : ''}${x.sub}` : 'Falta na ficha do imóvel')}</small></span>
      ${pode(x) ? (x.status === 'velho' ? '<span class="av-pl is-w">Passou do prazo</span>' : '') : `<a class="av-lk" href="${esc(root.dataset.back)}">Enviar</a>`}</label>`).join('');
    I.abreGaveta({
      titulo: 'Emitir laudo de avaliação', sub: `Valor do imóvel R$ ${brl(D.calc.valor)}`, centro: true, larga: true, classe: 'av-gv av-em', salvar: 'Emitir laudo',
      corpo: `<label class="ge-c is-sel"><select name="fin">${FINS.map((f) => `<option${f === (D.valuation.dados.finalidade || FINS[0]) ? ' selected' : ''}>${esc(f)}</option>`).join('')}</select><span>Finalidade</span>${ic('chev', 16, 2)}</label>
        <div data-fin-outra hidden>${campo('fin_outra', 'Qual finalidade?', '', 'maxlength="120"')}</div>
        ${TECHS.length ? `<label class="ge-c is-sel"><select name="tec">${TECHS.map((t, i) => `<option value="${i}">${esc([t.name, t.role].filter(Boolean).join(' · '))}</option>`).join('')}</select><span>Responsável técnico</span>${ic('chev', 16, 2)}</label>`
    : '<p class="av-dica is-w">Cadastre o técnico em Empresa para a assinatura sair com o nome e o registro.</p>'}
        <label class="av-swl"><span><b>Anexar documentos ao final</b><small>Vêm da ficha do imóvel; a última folha lista o que foi anexado</small></span><input type="checkbox" class="ge-sw" role="switch" name="anexar" checked></label>
        <div class="av-dcs" data-dcs><div class="av-dcs-h"><small data-dcs-n></small><button type="button" class="av-lk" data-todos></button></div>${lista || '<p class="av-dica">Nenhum documento na ficha do imóvel ainda.</p>'}</div>
        ${temFotos ? '<label class="av-swl"><span><b>Fotos das benfeitorias</b><small>Entram no anexo de imagens</small></span><input type="checkbox" class="ge-sw" role="switch" name="fotos" checked></label>' : ''}
        ${D.valuation.uso_data ? `<p class="av-dica is-info">${ic('mapa', 15)}O anexo traz o mapa do imóvel com as áreas pintadas da análise de ${esc(D.valuation.uso_data)}.</p>` : ''}`,
      pronto: (g) => {
        const conta = () => {
          const on = [...g.corpo.querySelectorAll('[data-doc]:checked')];
          const pg = on.reduce((s, x) => s + Number(x.dataset.pg || 0), 0);
          const falta = g.corpo.querySelectorAll('[data-doc]:disabled').length;
          const n = g.corpo.querySelector('[data-dcs-n]');
          if (n) n.textContent = `${on.length} ${on.length === 1 ? 'marcado' : 'marcados'}${pg ? ` · ${pg} ${pg === 1 ? 'página' : 'páginas'} a mais` : ''}${falta ? ` · ${falta} ${falta === 1 ? 'falta' : 'faltam'} na ficha do imóvel` : ''}`;
          const todos = g.corpo.querySelector('[data-todos]');
          const livres = [...g.corpo.querySelectorAll('[data-doc]:not(:disabled)')];
          if (todos) { todos.hidden = !livres.length; todos.textContent = livres.every((x) => x.checked) ? 'Desmarcar todos' : 'Marcar todos'; }
        };
        g.corpo.addEventListener('change', (e) => {
          if (e.target.name === 'anexar') g.corpo.querySelector('[data-dcs]').hidden = !e.target.checked;
          if (e.target.name === 'fin') { const o = g.corpo.querySelector('[data-fin-outra]'); o.hidden = e.target.value !== 'Outra'; }
          conta();
        });
        const todos = g.corpo.querySelector('[data-todos]');
        if (todos) todos.addEventListener('click', () => { const l = [...g.corpo.querySelectorAll('[data-doc]:not(:disabled)')]; const m = !l.every((x) => x.checked); l.forEach((x) => { x.checked = m; }); conta(); });
        conta();
      },
      aoEnviar: async (g) => {
        const fin = g.corpo.querySelector('[name=fin]').value === 'Outra' ? g.corpo.querySelector('[name=fin_outra]').value.trim() : g.corpo.querySelector('[name=fin]').value;
        if (!fin) throw new Error('Informe a finalidade do laudo.');
        const anexar = g.corpo.querySelector('[name=anexar]').checked;
        const kinds = anexar ? [...g.corpo.querySelectorAll('[data-doc]:checked')].map((x) => x.dataset.doc) : [];
        const tec = g.corpo.querySelector('[name=tec]');
        const fotos = g.corpo.querySelector('[name=fotos]');
        const out = await envia('/emitir', { finalidade: fin, tecnico: tec ? tec.value : '0', anexos: JSON.stringify(kinds), fotos: !fotos || fotos.checked ? '1' : '0' });
        D.reports.unshift({ id: out.data.id, number: out.data.number, value: brl(D.calc.valor), date: new Date().toLocaleDateString('pt-BR'), purpose: fin });
        render();
        window.open(out.data.url, '_blank', 'noopener');
        toast(`Laudo ${out.data.number} emitido.`);
      },
    });
  };

  // ------------------------------------------------------------ laudos emitidos
  const laudos = () => {
    const box = root.querySelector('[data-av-laudos]');
    box.innerHTML = `<div class="av-h"><h2>Laudos emitidos <span>${D.reports.length}</span></h2></div>
      ${D.reports.length ? D.reports.map((r) => `<a class="av-ro is-lk" href="/sisgeo/avaliacao/laudos/${r.id}/pdf" target="_blank" rel="noopener"><span class="av-ri" aria-hidden="true">${ic('doc', 18)}</span>
        <span class="av-ro-t"><b>Laudo ${esc(r.number)}</b><small>${esc([r.date, r.purpose].filter(Boolean).join(' · '))}</small></span><span class="av-vl"><b>R$ ${esc(r.value)}</b></span>${ic('eye', 17)}</a>`).join('')
    : '<p class="av-vazio is-sm">Quando a avaliação estiver pronta, use “Emitir laudo de avaliação”. O PDF fica guardado aqui.</p>'}`;
  };

  const render = () => { resumo(); terra(); pesquisa(); benf(); laudos(); };
  render();

  // ------------------------------------------------------------ cliques e menu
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
      case 'trazer':
        a.disabled = true;
        try { const out = await envia('/trazer-uso', {}); D = out.data; render(); toast('Áreas trazidas da análise. Confira as classes de cada uso.'); } catch (err) { toast(err.message, true); }
        a.disabled = false;
        break;
      case 'classe': modalClasse(i); break;
      case 'uso-novo': modalClasse(null); break;
      case 'ideal': modalIdeal(); break;
      case 'amostra': modalAmostra(i); break;
      case 'benf': wizard(a.dataset.id || null); break;
      case 'dados': modalDados(); break;
      case 'emitir': modalEmitir(); break;
      default:
    }
  });
})();
