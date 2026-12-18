/* SiSGeo · Novo imóvel em 4 passos (nada é gravado antes de Salvar imóvel) */
(() => {
  // CCIR fica só com os números no banco; a pontuação é só da tela (000.000.000.000-0)
  const fmtCcir = (v) => { const d = String(v || '').replace(/\D+/g, ''); return d.length === 13 ? `${d.slice(0, 3)}.${d.slice(3, 6)}.${d.slice(6, 9)}.${d.slice(9, 12)}-${d[12]}` : String(v || ''); };
  const root = document.querySelector('[data-pn]');
  if (!root) return;
  const S = window.SisgeoImovel;
  const { esc, ic, num } = S;
  const $ = (s, el = root) => el.querySelector(s);
  const csrf = root.dataset.csrf;
  const data = JSON.parse(document.getElementById('pn-data').textContent || '{}');
  const lista = data.clients.some((c) => String(c.id) === data.client) ? `/sisgeo/clientes/${data.client}/imoveis` : '/sisgeo/imoveis'; // de onde a pessoa veio
  const NOMES = ['Identificação', 'Perímetro', 'Dados para o laudo', 'Conferir'];
  const form = $('[data-pn-form]');
  const next = $('[data-pn-next]');
  const back = $('[data-pn-back]');
  const errEl = $('[data-pn-error]');
  const passo = (n) => $(`[data-pn-step="${n}"]`);
  let atual = 1; let maior = 1; let car = null; let escolhido = null; let mudou = false; let ocupado = false; let mini = null;

  let toastT;
  const toast = (m) => { const t = $('[data-pn-toast]'); t.textContent = m; t.classList.add('is-on'); clearTimeout(toastT); toastT = setTimeout(() => t.classList.remove('is-on'), 3000); };
  const erro = (m) => { errEl.textContent = m || ''; errEl.hidden = !m; if (m) errEl.scrollIntoView({ block: 'center' }); };

  // Quem tem fazenda no SiSFarm escolhe como começar: preencher aqui ou trazer a fazenda pronta.
  const COMECO = data.sisfarm ? `<div class="pn-com"><h2 class="gi-h2">Como quer começar?</h2><div class="pn-ops" role="group" aria-label="Como quer começar">
      <button type="button" class="pn-op" data-pn-modo="aqui" aria-pressed="true"><span class="pn-op-ic">${ic('doc', 20)}</span><span><b>Preencher aqui</b><small>Pelo número do CAR ou digitando os dados</small></span></button>
      <button type="button" class="pn-op" data-pn-modo="sisfarm" aria-pressed="false"><span class="pn-op-ic">${ic('casa', 20)}</span><span><b>Trazer do SiSFarm</b><small>${data.sisfarm === 1 ? '1 fazenda cadastrada' : `${data.sisfarm} fazendas cadastradas`}. Nome, área, CAR, perímetro e registros vêm prontos</small></span></button></div>
      <div data-pn-sf aria-live="polite"></div></div>` : '';
  passo(1).innerHTML = `${S.campos.cliente(data.clients, data.client)}${COMECO}
    <div class="gi-carbox"><h2 class="gi-h2">Tem o número do CAR?</h2><p class="gi-desc">Com ele preenchemos município, área, perímetro, reserva legal e APP. Se o imóvel tiver registro no INCRA, também o nome, o CCIR, a matrícula e o ITR. Se não tiver agora, preencha abaixo.</p>
      <div class="gi-inl" style="margin-top:12px"><input class="gi-in is-mono" name="car_number" aria-label="Número do CAR" maxlength="80" spellcheck="false" autocomplete="off" placeholder="UF-0000000-XXXX…"><button type="button" class="gi-btn" data-pn-car>Buscar dados</button></div>
      <div data-pn-achou aria-live="polite"></div></div>
    <h2 class="gi-h2" style="margin:24px 0 12px">Identificação</h2><div class="gi-col">${S.campos.identificacao({}, true, 'Também pode ser calculada pelo mapa.')}</div>`;
  passo(3).innerHTML = `<h2 class="gi-h2" tabindex="-1">Dados para o laudo</h2><p class="gi-desc">Tudo aqui é opcional. Preencha só o que você quer usar no laudo; dá para completar depois.</p>
    <div data-pn-auto aria-live="polite"></div>
    <div class="gi-grp" style="margin-top:16px"><h3 class="gi-h3">Registros do imóvel</h3><p class="gi-desc" style="margin-bottom:12px">Números oficiais da propriedade.</p>${S.campos.registros({}, true)}</div>
    <div class="gi-grp"><h3 class="gi-h3">Áreas do CAR</h3><p class="gi-desc" style="margin-bottom:12px">Os dois números estão no recibo do CAR.</p>${S.campos.areas({}, true)}</div>
    <div class="gi-grp gi-col">${S.campos.atividades({})}${S.campos.observacoes({})}</div>`;
  S.liga(passo(1), { csrf, clientes: (c) => { data.clients = c; }, avisa: toast });
  S.liga(passo(3));
  const f1 = (name) => passo(1).querySelector(`[name="${name}"]`);
  const per = S.perimetro($('[data-pn-per]'), { csrf, depois: true, erro, carNumero: () => '', local: () => ({ uf: f1('uf').value, municipio: f1('municipio').value }), mudou: () => { escolhido = null; },
    // .zip do portal do CAR enviado no Perímetro: completa o número do CAR (se vazio), a reserva legal e a APP
    doCar: (d) => {
      const n = f1('car_number');
      if (!n.value.trim() && d.car_number) S.preenche(n, d.car_number, 'Do arquivo do CAR');
      S.areasDoCar(passo(3), d);
      const t = [d.legal_reserve_ha && `reserva legal ${num(d.legal_reserve_ha)} ha`, d.app_ha && `APP ${num(d.app_ha)} ha`].filter(Boolean).join(' e ');
      avisaAuto(t ? 'ok' : 'info', t ? 'Arquivo do CAR lido' : 'Arquivo do CAR sem reserva legal e APP', t ? `Preenchemos ${t} no passo Dados para o laudo. Confira antes de salvar.` : 'Preencha as áreas com o recibo do CAR.');
    } });

  // ------------------------------------------------------------ busca no CAR
  const selos = (on) => passo(1).querySelectorAll('[data-gi-docar]').forEach((s) => { s.hidden = !on.has(s.closest('.gi-f').querySelector('[name]').name); });
  const btnCar = $('[data-pn-car]');
  const f3 = (name) => passo(3).querySelector(`[name="${name}"]`);
  const DICA_NOME = f1('name').placeholder;
  // Aviso no alto do passo 3: o que foi preenchido e o que ficou para a pessoa.
  const avisaAuto = (tipo, titulo, texto, deNovo) => {
    const el = $('[data-pn-auto]');
    el.innerHTML = tipo ? `<div class="gi-box is-${tipo}" style="margin-top:14px">${ic(tipo === 'ok' ? 'check' : 'info', 18, 2.2)}<div><b>${titulo}</b>${texto}</div>${deNovo ? '<button type="button" class="gi-link" data-pn-denovo>Tentar de novo</button>' : ''}</div>` : '';
    if (deNovo) el.querySelector('[data-pn-denovo]').addEventListener('click', () => poeIncra(car));
  };
  // Nome, CCIR, matrícula e cartório vêm do registro no INCRA; o CIB (ITR) vem da Receita, pelo código do INCRA.
  // Inscrição cancelada na Receita não é usada. Sem registro, ficam em branco para a pessoa informar.
  // `tela` é o modal da busca, quando está aberto: recebe o que foi achado e o que entrou no cadastro.
  const poeIncra = async (d, tela) => {
    const el = f1('name');
    if (!el.value.trim()) el.placeholder = 'Buscando o nome no INCRA…';
    avisaAuto('info', 'Buscando os registros no INCRA…', 'Você pode continuar preenchendo.');
    const g = await S.registroNoIncra(csrf, d.geometry);
    if (car !== d) return;
    el.placeholder = DICA_NOME;
    const { c, receita, cancelado, achou, tela: achados } = S.poeRegistros((n) => (n === 'name' ? el : f3(n)), g);
    if (!el.value.trim() && atual === 1 && (document.activeElement === btnCar || document.activeElement === document.body)) el.focus();
    if (tela && !g) tela.incraFora(); else if (tela) tela.incra(achados);
    const areas = d.legal_reserve_ha || d.app_ha ? 'As áreas do CAR já estão preenchidas. ' : '';
    if (!g) avisaAuto('info', 'O INCRA não respondeu agora', `${areas}Preencha os registros à mão ou tente de novo.`, true);
    else if (achou) avisaAuto('ok', 'Preenchemos com os dados oficiais', `${/^CNS /.test(c.cartorio || '') ? 'Do cartório, o INCRA informa só o código (CNS): troque pelo nome, se souber. ' : ''}${cancelado ? 'Na Receita, a inscrição ligada a este imóvel está cancelada: confira o ITR / NIRF / CIB. ' : c.itr ? (receita.situacao ? `Situação na Receita: ${esc(receita.situacao)}. ` : '') : 'O ITR / NIRF / CIB você informa. '}Confira tudo antes de salvar.`);
    else if (!c.ccir) avisaAuto('info', 'Não achamos um registro único no INCRA para esta área', `${areas}Preencha os registros com os documentos do imóvel.`);
    else avisaAuto('');
    if (atual === 4) vai(4, false); // a conferência já estava aberta quando a resposta chegou
  };
  const limpaCar = () => {
    car = null; escolhido = null; per.usaCar(null); $('[data-pn-achou]').innerHTML = ''; selos(new Set());
    [f1('name'), ...['ccir_number', 'itr_number', 'registration', 'registry_office', 'legal_reserve_ha', 'app_ha'].map(f3)].forEach(S.desfaz);
    avisaAuto(''); f1('name').placeholder = DICA_NOME;
  };
  // Fechado o modal, os campos que ele preencheu acendem no formulário.
  const pousa = () => {
    if (!car || atual !== 1) return;
    ['name', 'uf', 'municipio', 'declared_area_ha'].map(f1).filter((x) => x.value.trim()).forEach((x, i) => {
      x.style.setProperty('--i', i); x.classList.add('bc-pousa');
      x.addEventListener('animationend', () => x.classList.remove('bc-pousa'), { once: true });
    });
    (f1('name').value.trim() ? next : f1('name')).focus({ preventScroll: true });
    f1('name').scrollIntoView({ block: 'center', behavior: 'smooth' });
  };
  btnCar.addEventListener('click', async () => {
    const inp = f1('car_number');
    if (!inp.value.trim()) { erro('Informe o número do CAR para buscar os dados.'); inp.focus(); return; }
    erro(''); btnCar.disabled = true; btnCar.textContent = 'Buscando…';
    let falha = '';
    const tela = window.SisgeoBusca.abrir({ numero: inp.value.trim().toUpperCase(), denovo: () => poeIncra(car, tela),
      aoFechar: (estado) => { if (estado === 'erro') { erro(falha); inp.focus(); } else pousa(); } });
    try {
      const d = await S.buscaCar(csrf, inp.value.trim());
      limpaCar();
      car = d; escolhido = null; mudou = true;
      inp.value = d.car_number || inp.value;
      const loc = S.separaLocal(d.location); const on = new Set();
      const poe = (n, v) => { if (!v) return; f1(n).value = v; f1(n).setAttribute('aria-invalid', 'false'); on.add(n); };
      poe('uf', loc.uf); f1('uf').dispatchEvent(new Event('change'));
      poe('municipio', loc.municipio); poe('declared_area_ha', num(d.area_ha));
      selos(on);
      per.usaCar(d);
      const box = $('[data-pn-achou]');
      box.innerHTML = `<div style="margin-top:12px">${S.achouCar(d)}</div>${d.legal_reserve_ha || d.app_ha ? '' : '<p class="gi-desc" style="margin-top:8px">Reserva legal e APP: baixe o arquivo do imóvel no portal do CAR (consulta.car.gov.br) e envie no passo Perímetro, em Importar arquivo.</p>'}`;
      box.querySelector('.gi-box').insertAdjacentHTML('beforeend', '<button type="button" class="gi-link" data-pn-limpa>Limpar</button>');
      box.querySelector('[data-pn-limpa]').addEventListener('click', () => { inp.value = ''; limpaCar(); inp.focus(); });
      S.areasDoCar(passo(3), d);
      const area = d.area_ha ? `${num(d.area_ha)} ha` : '';
      const doCar = [{ rotulo: 'Município', valor: d.location, larga: true }, { rotulo: 'Área total', valor: area }, { rotulo: 'Perímetro', valor: 'No mapa' },
        ...[['Reserva legal', 'legal_reserve_ha'], ['APP', 'app_ha']].map(([t, n]) => ({ rotulo: t, valor: d[n] ? `${num(d[n])} ha` : '', mantido: !!d[n] && !f3(n).dataset.giAuto }))].filter((x) => x.valor);
      tela.car({ geometry: d.geometry, reserva: d.legal_reserve_rings, app: d.app_rings, resumo: [area, d.location].filter(Boolean).join(' · '), dados: doCar, preenchidos: doCar.filter((x) => !x.mantido).length });
      poeIncra(d, tela);
    } catch (err) { limpaCar(); falha = err.message; if (tela.aberta()) tela.semCar(falha); else erro(falha); }
    btnCar.disabled = false; btnCar.textContent = 'Buscar dados';
  });
  f1('car_number').addEventListener('input', () => { if (car && f1('car_number').value.trim() !== car.car_number) limpaCar(); });
  f1('car_number').addEventListener('keydown', (e) => { if (e.key === 'Enter') { e.preventDefault(); btnCar.click(); } });
  form.addEventListener('input', (e) => {
    mudou = true;
    e.target.removeAttribute('aria-invalid');
    const s = e.target.closest('.gi-f')?.querySelector('[data-gi-docar]');
    if (s) s.hidden = true;
  });

  // ------------------------------------------------------------ trazer do SiSFarm
  let sf = null; // { farm_id, name, campos } da fazenda trazida
  const CAMPOS_SF = [[1, 'name'], [1, 'uf'], [1, 'municipio'], [1, 'declared_area_ha'], [3, 'ccir_number'], [3, 'itr_number'], [3, 'registration'], [3, 'registry_office'], [3, 'legal_reserve_ha'], [3, 'app_ha']];
  const campoSf = ([p, n]) => passo(p).querySelector(`[name="${n}"]`);
  const modo = (k) => root.querySelectorAll('[data-pn-modo]').forEach((b) => b.setAttribute('aria-pressed', String(b.dataset.pnModo === k)));
  const tiraSf = () => {
    if (!sf) return;
    CAMPOS_SF.map(campoSf).filter(Boolean).forEach(S.desfaz);
    const c = f1('car_number'); if (c.dataset.pnSf && c.value === c.dataset.pnSf) c.value = ''; delete c.dataset.pnSf;
    if (per.daSisfarm()) { per.usaCar(null); escolhido = null; }
    sf = null; $('[data-pn-sf]').innerHTML = ''; modo('aqui');
  };
  const poeSf = (d) => {
    tiraSf();
    const loc = S.separaLocal(d.location);
    const v = { name: d.name, uf: loc.uf, municipio: loc.municipio, declared_area_ha: d.declared_area_ha && num(d.declared_area_ha), ccir_number: fmtCcir(d.ccir_number),
      itr_number: d.itr_number, registration: d.registration, registry_office: d.registry_office, legal_reserve_ha: d.legal_reserve_ha && num(d.legal_reserve_ha), app_ha: d.app_ha && num(d.app_ha) };
    CAMPOS_SF.forEach((k) => { const el = campoSf(k); if (el && v[k[1]]) { S.preenche(el, String(v[k[1]]), 'Do SiSFarm'); if (k[1] === 'uf') el.dispatchEvent(new Event('change')); } });
    const c = f1('car_number'); if (d.car_number && !c.value.trim() && !car) { c.value = d.car_number; c.dataset.pnSf = d.car_number; }
    const atv = String(d.activities || '').split(',').filter(Boolean);
    if (atv.length && !passo(3).querySelector('[data-gi-atv]:checked')) passo(3).querySelectorAll('[data-gi-atv]').forEach((i) => { i.checked = atv.includes(i.value); });
    if (d.perimeter && !per.modo()) { per.usaCar({ ...d.perimeter, origem: 'sisfarm' }); escolhido = null; }
    sf = d; mudou = true; modo('sisfarm');
    const no3 = ['CCIR', 'ITR', 'matrícula', 'cartório', 'reserva legal', 'APP'].filter((_, i) => [d.ccir_number, d.itr_number, d.registration, d.registry_office, d.legal_reserve_ha, d.app_ha][i]);
    $('[data-pn-sf]').innerHTML = `<div class="gi-box is-ok pn-sfok">${ic('check', 18, 2.2)}<div><b>Dados trazidos da ${esc(d.name)}</b>Neste passo: nome, município, área${d.car_number ? ' e CAR' : ''}.${d.perimeter ? ' No Perímetro: o contorno do mapa.' : ' A fazenda não tem perímetro no SiSFarm: informe no passo 2.'}${no3.length ? ` Em Dados para o laudo: ${no3.join(', ')}.` : ''} Confira antes de salvar.</div>
      <div class="pn-sfac"><button type="button" class="gi-btn" data-pn-sftroca>${ic('refresh', 15)}Trocar</button><button type="button" class="gi-btn" data-pn-sftira>Desfazer</button></div></div>`;
    ['name', 'uf', 'municipio', 'declared_area_ha'].map(f1).filter((x) => x.dataset.giAuto).forEach((x, i) => {
      x.style.setProperty('--i', i); x.classList.add('bc-pousa'); x.addEventListener('animationend', () => x.classList.remove('bc-pousa'), { once: true });
    });
  };
  const abreSf = () => {
    let lista = []; let marcada = null;
    const href = (p) => (p.client_id ? `/sisgeo/clientes/${p.client_id}/imoveis?imovel=${p.id}` : `/sisgeo/imoveis?imovel=${p.id}`);
    const tem = (h) => [['car', 'CAR'], ['perimeter', 'Perímetro'], ['ccir', 'CCIR'], ['registration', 'Matrícula']].filter(([k]) => h[k]).map(([, t]) => `<span class="pn-chip">${t}</span>`).join('') + (h.perimeter ? '' : '<span class="pn-chip is-w">Sem perímetro</span>');
    const linhas = (g, q) => {
      const k = String(q || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase();
      const vis = lista.filter((f) => !k || `${f.name} ${f.location}`.normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().includes(k));
      g.corpo.querySelector('[data-sf-lista]').innerHTML = vis.map((f) => (f.property
        ? `<div class="pn-fz is-off"><span class="pn-fz-t"><b>${esc(f.name)}</b><small>${esc([f.location, f.area_ha && `${num(f.area_ha)} ha`].filter(Boolean).join(' · '))}</small></span><span class="pn-fz-c"><span class="pn-chip is-m">Já está no SiSGeo</span><a class="gi-link" href="${href(f.property)}">Abrir</a></span></div>`
        : `<label class="pn-fz"><input type="radio" name="sf_farm" value="${f.id}"${marcada === f.id ? ' checked' : ''}><span class="pn-fz-t"><b>${esc(f.name)}</b><small>${esc([f.location, f.area_ha && `${num(f.area_ha)} ha`].filter(Boolean).join(' · '))}</small></span><span class="pn-fz-c">${tem(f.has)}</span></label>`)).join('')
        || '<p class="gi-desc" style="padding:12px 2px">Nenhuma fazenda com esse nome. Confira a busca.</p>';
    };
    S.abreGaveta({
      titulo: 'Trazer fazenda do SiSFarm', sub: 'Os dados vão para o formulário. Você confere passo a passo e só então salva.', salvar: 'Trazer dados', centro: true, classe: 'pn-sfm',
      corpo: `<div class="gi-f"><input class="gi-in" type="search" data-sf-busca placeholder="Procurar pelo nome ou município" aria-label="Procurar fazenda" autocomplete="off"></div><div class="pn-fzs" data-sf-lista role="radiogroup" aria-label="Fazendas do SiSFarm"><p class="gi-desc" style="padding:12px 2px">Carregando as fazendas…</p></div><p class="pn-sfnota">${ic('info', 15)}Só as fazendas da sua empresa no SiSFarm.</p>`,
      pronto: async (g) => {
        const b = g.corpo.querySelector('[data-sf-busca]');
        b.addEventListener('input', () => linhas(g, b.value));
        g.corpo.addEventListener('change', (e) => { if (e.target.name === 'sf_farm') marcada = Number(e.target.value); });
        try {
          const r = await fetch('/sisgeo/sisfarm/fazendas', { credentials: 'same-origin' }); const o = await r.json();
          if (!r.ok || !o.ok) throw new Error(o.message || 'Não consegui abrir as fazendas do SiSFarm agora.');
          lista = o.data; const livres = lista.filter((f) => !f.property);
          if (livres.length === 1) marcada = livres[0].id;
          if (sf && livres.some((f) => f.id === sf.farm_id)) marcada = sf.farm_id;
          linhas(g, '');
          if (lista.length > 6) b.focus();
        } catch (err) { g.erro(err.message); g.corpo.querySelector('[data-sf-lista]').innerHTML = ''; }
      },
      aoEnviar: async (g) => {
        if (!marcada) { g.erro('Escolha a fazenda que vai virar imóvel.'); return false; }
        const r = await fetch(`/sisgeo/sisfarm/fazendas/${marcada}`, { credentials: 'same-origin' }); const o = await r.json().catch(() => ({}));
        if (!r.ok || !o.ok) throw new Error(o.message || 'Não consegui trazer os dados agora. Tente de novo.');
        poeSf(o.data); erro('');
        return true;
      },
    });
  };
  root.addEventListener('click', (e) => {
    const b = e.target.closest('[data-pn-modo],[data-pn-sftroca],[data-pn-sftira]');
    if (!b) return;
    if (b.matches('[data-pn-sftira]')) { tiraSf(); toast('Os dados trazidos do SiSFarm saíram do formulário.'); return; }
    if (b.matches('[data-pn-sftroca]') || b.dataset.pnModo === 'sisfarm') { abreSf(); return; }
    if (!sf) modo('aqui');
  });

  // ------------------------------------------------------------ conferência
  const valores = () => { const v = { ...S.le(passo(1)), ...S.le(passo(3)) }; delete v.uf; delete v.municipio; return v; };
  const confere = () => {
    const v = valores(); const cli = data.clients.find((c) => String(c.id) === v.client_id);
    const origem = per.daSisfarm() ? 'Do SiSFarm' : { car: 'Do CAR', desenho: 'Desenhado no mapa', arquivo: 'Do arquivo enviado' }[per.modo()];
    const linhas = [['Cliente', cli ? cli.name : '', 1, 'Sem cliente'], ['Nome', v.name, 1], ['Localização', v.location, 1], ['Área total', v.declared_area_ha && `${v.declared_area_ha} ha`, 1], ['CAR', v.car_number, 1],
      ['Perímetro', escolhido ? `${origem} · ${escolhido.area_label}` : '', 2, 'Fica para depois'], ['CCIR', fmtCcir(v.ccir_number), 3], ['ITR / NIRF / CIB', v.itr_number, 3], ['Matrícula', v.registration, 3], ['Cartório de registro', v.registry_office, 3],
      ['Reserva legal e APP', [v.legal_reserve_ha && `${v.legal_reserve_ha} ha de reserva`, v.app_ha && `${v.app_ha} ha de APP`].filter(Boolean).join(' · '), 3],
      ['Atividades', S.ATIVIDADES.filter(([k]) => v.activities.split(',').includes(k)).map(([, t]) => t).join(' e '), 3], ['Observações', v.notes, 3]];
    if (mini) { mini.remove(); mini = null; }
    passo(4).innerHTML = `<div class="gi-rev"><div><h2 class="gi-h2" tabindex="-1">Confira antes de salvar</h2><p class="gi-desc">Nada é gravado até você tocar em Salvar imóvel.</p>
      <dl class="gi-dl">${linhas.map(([t, x, n, vazio]) => `<div><dt>${t}</dt><dd class="${!x ? 'is-no' : t === 'CAR' ? 'is-code' : ''}">${esc(x || vazio || 'Não informado')}</dd><button type="button" class="gi-link" data-pn-go="${n}" aria-label="Alterar ${t}">Alterar</button></div>`).join('')}</dl></div>
      <div><div class="gi-mini" data-pn-mini></div><h3 class="gi-h3" style="margin:18px 0 8px">Depois de salvar</h3><p class="gi-desc">${escolhido ? 'O imóvel aparece na lista, pronto para analisar.' : 'O imóvel aparece na lista. Para analisar, informe o perímetro.'} O que ficou sem informar pode ser completado na edição ou na hora de gerar o laudo.</p></div></div>`;
  };

  // ------------------------------------------------------------ passos
  const vai = (n, foco = true) => {
    if (atual === 2 && n !== 2) per.esconder();
    atual = n; maior = Math.max(maior, n);
    erro('');
    [1, 2, 3, 4].forEach((i) => { const el = passo(i); el.hidden = i !== n; el.classList.toggle('gi-pass', i === n); });
    $('[data-pn-steps]').innerHTML = NOMES.map((t, i) => {
      const k = i + 1; const feito = k !== n && k <= maior && k < 4;
      return `<li><button type="button" class="gi-step${k === n ? ' is-on' : k <= maior ? ' is-done' : ''}" data-pn-ir="${k}"${k === n ? ' aria-current="step"' : k > maior ? ' disabled' : ` title="Ir para ${t}"`}><i>${feito ? ic('check', 14, 2.6) : k}</i><span>${t}</span></button></li>`;
    }).join('');
    $('[data-pn-mstep]').textContent = `Passo ${n} de 4 · ${NOMES[n - 1]}`;
    $('[data-pn-prog]').innerHTML = NOMES.map((t, i) => `<button type="button" data-pn-ir="${i + 1}" aria-label="Passo ${i + 1}: ${t}"${i + 1 === n ? ' aria-current="step"' : i + 1 > maior ? ' disabled' : ''}><i class="${i < n ? 'is-on' : i < maior ? 'is-done' : ''}"></i></button>`).join('');
    back.textContent = n === 1 ? 'Cancelar' : 'Voltar';
    $('[data-pn-skip]').hidden = n !== 3;
    next.innerHTML = n === 4 ? 'Salvar imóvel' : `Continuar${ic('chev', 16, 2.2)}`;
    if (n === 2) per.mostrar();
    if (n === 4) { confere(); if (escolhido) mini = S.miniMapa($('[data-pn-mini]'), JSON.parse(escolhido.campos.geometry)); }
    window.scrollTo(0, 0);
    if (foco) { const h = passo(n).querySelector('h2[tabindex]'); (h || [...root.querySelectorAll('[data-pn-ir][aria-current]')].find((b) => b.offsetParent) || next).focus({ preventScroll: true }); }
  };
  const espera = (on, t) => { ocupado = on; next.disabled = on; back.disabled = on; if (on) next.textContent = t; };

  // Confere e guarda o passo k, como o Continuar. Sem dado que falte, devolve true; senão para no passo com o aviso.
  const guarda = async (k) => {
    if (k === 1) {
      const m = S.falta(passo(1), true);
      if (m) erro(m);
      return !m;
    }
    if (k !== 2) return true;
    const para = (m) => { if (atual !== 2) vai(2); erro(m); return false; };
    if (!per.modo()) return para('Escolha como informar o perímetro ou toque em Fazer depois.');
    if (per.modo() === 'depois') escolhido = null;
    else if (!escolhido) {
      espera(true, 'Conferindo…');
      let falha = '';
      try { escolhido = await per.valor(); } catch (err) { falha = err.message; }
      espera(false);
      if (!escolhido) { vai(2); return para(falha || (per.modo() === 'arquivo' ? 'Escolha o arquivo do perímetro.' : 'Marque pelo menos 3 cantos no mapa.')); }
    }
    const area = f1('declared_area_ha');
    if (!area.value && escolhido) area.value = num(escolhido.area_ha);
    if (!area.value) { vai(1); area.setAttribute('aria-invalid', 'true'); area.focus(); erro('Sem o perímetro, informe a área total do imóvel.'); return false; }
    return true;
  };
  // Toque num passo já aberto. Para a frente, confere cada passo do caminho; para trás, guarda o que der e não prende a pessoa.
  const salta = async (n) => {
    if (ocupado || n === atual || n > maior) return;
    if (n > atual) { for (let k = atual; k < n; k += 1) if (!await guarda(k)) return; }
    else if (atual === 2 && !escolhido && per.geometria()) {
      espera(true, 'Conferindo…');
      try { escolhido = await per.valor(); } catch { /* o aviso aparece ao avançar por este passo */ }
      espera(false);
      const area = f1('declared_area_ha');
      if (!area.value && escolhido) area.value = num(escolhido.area_ha);
    }
    vai(n);
  };
  const avanca = async () => {
    if (atual < 4) { const n = atual; if (await guarda(n)) vai(n + 1); return; }
    espera(true, 'Salvando…');
    try {
      const out = await S.envia('/sisgeo/imoveis/salvar', csrf, { ...valores(), ...(escolhido ? escolhido.campos : {}), ...(sf ? { sisfarm_farm_id: sf.farm_id } : {}) });
      mudou = false;
      const dele = lista !== '/sisgeo/imoveis' && (out.data.properties.find((p) => p.id === out.id) || {}).client_id === Number(data.client); // veio da ficha e continua do mesmo cliente
      location.href = `${dele ? lista : '/sisgeo/imoveis'}?imovel=${out.id}&salvo=1`;
    } catch (err) { espera(false); next.textContent = 'Salvar imóvel'; erro(err.message); }
  };
  form.addEventListener('submit', (e) => { e.preventDefault(); if (!ocupado) avanca(); });
  back.addEventListener('click', () => { if (atual === 1) location.href = lista; else vai(atual - 1); });
  $('[data-pn-skip]').addEventListener('click', () => vai(4));
  passo(4).addEventListener('click', (e) => { const b = e.target.closest('[data-pn-go]'); if (b) vai(Number(b.dataset.pnGo)); });
  $('.gi-wiz').addEventListener('click', (e) => { const b = e.target.closest('[data-pn-ir]'); if (b) salta(Number(b.dataset.pnIr)); });
  window.addEventListener('beforeunload', (e) => { if (mudou && !ocupado) { e.preventDefault(); e.returnValue = ''; } });
  vai(1, false);
})();
