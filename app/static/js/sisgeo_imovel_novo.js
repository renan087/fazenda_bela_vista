/* SiSGeo · Novo imóvel em 4 passos (nada é gravado antes de Salvar imóvel) */
(() => {
  const root = document.querySelector('[data-pn]');
  if (!root) return;
  const S = window.SisgeoImovel;
  const { esc, ic, num } = S;
  const $ = (s, el = root) => el.querySelector(s);
  const csrf = root.dataset.csrf;
  const data = JSON.parse(document.getElementById('pn-data').textContent || '{}');
  const NOMES = ['Identificação', 'Perímetro', 'Dados para o laudo', 'Conferir'];
  const form = $('[data-pn-form]');
  const next = $('[data-pn-next]');
  const back = $('[data-pn-back]');
  const errEl = $('[data-pn-error]');
  const passo = (n) => $(`[data-pn-step="${n}"]`);
  let atual = 1; let car = null; let escolhido = null; let mudou = false; let ocupado = false; let mini = null;

  let toastT;
  const toast = (m) => { const t = $('[data-pn-toast]'); t.textContent = m; t.classList.add('is-on'); clearTimeout(toastT); toastT = setTimeout(() => t.classList.remove('is-on'), 3000); };
  const erro = (m) => { errEl.textContent = m || ''; errEl.hidden = !m; if (m) errEl.scrollIntoView({ block: 'center' }); };

  passo(1).innerHTML = `${S.campos.cliente(data.clients, data.client)}
    <div class="gi-carbox"><h2 class="gi-h2">Tem o número do CAR?</h2><p class="gi-desc">Com ele preenchemos município, área, perímetro e, se o imóvel tiver registro no INCRA, o nome. Se não tiver agora, preencha abaixo.</p>
      <div class="gi-inl" style="margin-top:12px"><input class="gi-in is-mono" name="car_number" aria-label="Número do CAR" maxlength="80" spellcheck="false" autocomplete="off" placeholder="UF-0000000-XXXX…"><button type="button" class="gi-btn" data-pn-car>Buscar dados</button></div>
      <div data-pn-achou aria-live="polite"></div></div>
    <h2 class="gi-h2" style="margin:24px 0 12px">Identificação</h2><div class="gi-col">${S.campos.identificacao({}, true, 'Também pode ser calculada pelo mapa.')}</div>`;
  passo(3).innerHTML = `<h2 class="gi-h2" tabindex="-1">Dados para o laudo</h2><p class="gi-desc">Tudo aqui é opcional. Preencha só o que você quer usar no laudo; dá para completar depois.</p>
    <div class="gi-grp" style="margin-top:16px"><h3 class="gi-h3">Registros do imóvel</h3><p class="gi-desc" style="margin-bottom:12px">Números oficiais da propriedade.</p><div class="gi-g2">${S.campos.registros({})}</div></div>
    <div class="gi-grp"><h3 class="gi-h3">Áreas do CAR</h3><p class="gi-desc" style="margin-bottom:12px">Os dois números estão no recibo do CAR.</p>${S.campos.areas({})}</div>
    <div class="gi-grp gi-col">${S.campos.atividades({})}${S.campos.observacoes({})}</div>`;
  S.liga(passo(1), { csrf, clientes: (c) => { data.clients = c; }, avisa: toast });
  S.liga(passo(3));
  const f1 = (name) => passo(1).querySelector(`[name="${name}"]`);
  const per = S.perimetro($('[data-pn-per]'), { csrf, depois: true, erro, carNumero: () => '', local: () => ({ uf: f1('uf').value, municipio: f1('municipio').value }), mudou: () => { escolhido = null; } });

  // ------------------------------------------------------------ busca no CAR
  const selos = (on) => passo(1).querySelectorAll('[data-gi-docar]').forEach((s) => { s.hidden = !on.has(s.closest('.gi-f').querySelector('[name]').name); });
  const btnCar = $('[data-pn-car]');
  // O nome vem do registro no INCRA. Sem registro, o campo fica em branco para a pessoa informar; o que ela digitou nunca é trocado.
  let nomeAuto = '';
  const poeNome = async (d) => {
    const el = f1('name');
    if (nomeAuto && el.value === nomeAuto) el.value = '';
    nomeAuto = '';
    if (el.value.trim()) return;
    const dica = el.placeholder;
    el.placeholder = 'Buscando o nome no INCRA…';
    const achado = await S.nomeNoIncra(csrf, d.geometry);
    el.placeholder = dica;
    if (car !== d || el.value.trim()) return;
    if (!achado) { if (document.activeElement === btnCar || document.activeElement === document.body) el.focus(); return; }
    el.value = nomeAuto = achado;
    el.setAttribute('aria-invalid', 'false');
    const selo = el.closest('.gi-f').querySelector('[data-gi-docar]');
    selo.textContent = 'Do INCRA';
    selo.hidden = false;
  };
  const limpaCar = () => { car = null; escolhido = null; per.usaCar(null); $('[data-pn-achou]').innerHTML = ''; selos(new Set()); };
  btnCar.addEventListener('click', async () => {
    const inp = f1('car_number');
    if (!inp.value.trim()) { erro('Informe o número do CAR para buscar os dados.'); inp.focus(); return; }
    erro(''); btnCar.disabled = true; btnCar.textContent = 'Buscando…';
    try {
      const d = await S.buscaCar(csrf, inp.value.trim());
      car = d; escolhido = null; mudou = true;
      inp.value = d.car_number || inp.value;
      const loc = S.separaLocal(d.location); const on = new Set();
      const poe = (n, v) => { if (!v) return; f1(n).value = v; f1(n).setAttribute('aria-invalid', 'false'); on.add(n); };
      poe('uf', loc.uf); f1('uf').dispatchEvent(new Event('change'));
      poe('municipio', loc.municipio); poe('declared_area_ha', num(d.area_ha));
      selos(on);
      per.usaCar(d);
      const box = $('[data-pn-achou]');
      box.innerHTML = `<div style="margin-top:12px">${S.achouCar(d)}</div>`;
      box.querySelector('.gi-box').insertAdjacentHTML('beforeend', '<button type="button" class="gi-link" data-pn-limpa>Limpar</button>');
      box.querySelector('[data-pn-limpa]').addEventListener('click', () => { inp.value = ''; limpaCar(); inp.focus(); });
      poeNome(d);
    } catch (err) { limpaCar(); erro(err.message); }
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

  // ------------------------------------------------------------ conferência
  const valores = () => { const v = { ...S.le(passo(1)), ...S.le(passo(3)) }; delete v.uf; delete v.municipio; return v; };
  const confere = () => {
    const v = valores(); const cli = data.clients.find((c) => String(c.id) === v.client_id);
    const origem = { car: 'Do CAR', desenho: 'Desenhado no mapa', arquivo: 'Do arquivo enviado' }[per.modo()];
    const linhas = [['Cliente', cli ? cli.name : '', 1, 'Sem cliente'], ['Nome', v.name, 1], ['Localização', v.location, 1], ['Área total', v.declared_area_ha && `${v.declared_area_ha} ha`, 1], ['CAR', v.car_number, 1],
      ['Perímetro', escolhido ? `${origem} · ${escolhido.area_label}` : '', 2, 'Fica para depois'], ['CCIR', v.ccir_number, 3], ['ITR / NIRF / CIB', v.itr_number, 3], ['Matrícula', v.registration, 3], ['Cartório de registro', v.registry_office, 3],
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
    atual = n;
    erro('');
    [1, 2, 3, 4].forEach((i) => { const el = passo(i); el.hidden = i !== n; el.classList.toggle('gi-pass', i === n); });
    $('[data-pn-steps]').innerHTML = NOMES.map((t, i) => `<li class="gi-step${i + 1 === n ? ' is-on' : i + 1 < n ? ' is-done' : ''}"${i + 1 === n ? ' aria-current="step"' : ''}><i>${i + 1 < n ? ic('check', 14, 2.6) : i + 1}</i><span>${t}</span></li>`).join('');
    $('[data-pn-mstep]').textContent = `Passo ${n} de 4 · ${NOMES[n - 1]}`;
    $('[data-pn-prog]').innerHTML = NOMES.map((t, i) => `<i class="${i < n ? 'is-on' : ''}"></i>`).join('');
    back.textContent = n === 1 ? 'Cancelar' : 'Voltar';
    $('[data-pn-skip]').hidden = n !== 3;
    next.innerHTML = n === 4 ? 'Salvar imóvel' : `Continuar${ic('chev', 16, 2.2)}`;
    if (n === 2) per.mostrar();
    if (n === 4) { confere(); if (escolhido) mini = S.miniMapa($('[data-pn-mini]'), JSON.parse(escolhido.campos.geometry)); }
    root.scrollTop = 0;
    if (foco) { const h = passo(n).querySelector('h2[tabindex]'); if (h) h.focus({ preventScroll: true }); }
  };
  const espera = (on, t) => { ocupado = on; next.disabled = on; back.disabled = on; if (on) next.textContent = t; };

  const avanca = async () => {
    if (atual === 1) {
      const m = S.falta(passo(1), true);
      if (m) { erro(m); return; }
      vai(2);
    } else if (atual === 2) {
      if (!per.modo()) { erro('Escolha como informar o perímetro ou toque em Fazer depois.'); return; }
      if (per.modo() === 'depois') escolhido = null;
      else if (!escolhido) {
        espera(true, 'Conferindo…');
        try { escolhido = await per.valor(); } catch (err) { espera(false); vai(2); erro(err.message); return; }
        espera(false);
        if (!escolhido) { vai(2); erro(per.modo() === 'arquivo' ? 'Escolha o arquivo do perímetro.' : 'Marque pelo menos 3 cantos no mapa.'); return; }
      }
      const area = f1('declared_area_ha');
      if (!area.value && escolhido) area.value = num(escolhido.area_ha);
      if (!area.value) { vai(1); area.setAttribute('aria-invalid', 'true'); area.focus(); erro('Sem o perímetro, informe a área total do imóvel.'); return; }
      vai(3);
    } else if (atual === 3) vai(4);
    else {
      espera(true, 'Salvando…');
      try {
        const out = await S.envia('/sisgeo/imoveis/salvar', csrf, { ...valores(), ...(escolhido ? escolhido.campos : {}) });
        mudou = false;
        location.href = `/sisgeo/imoveis?imovel=${out.id}&salvo=1`;
      } catch (err) { espera(false); next.textContent = 'Salvar imóvel'; erro(err.message); }
    }
  };
  form.addEventListener('submit', (e) => { e.preventDefault(); if (!ocupado) avanca(); });
  back.addEventListener('click', () => { if (atual === 1) location.href = '/sisgeo/imoveis'; else vai(atual - 1); });
  $('[data-pn-skip]').addEventListener('click', () => vai(4));
  passo(4).addEventListener('click', (e) => { const b = e.target.closest('[data-pn-go]'); if (b) vai(Number(b.dataset.pnGo)); });
  window.addEventListener('beforeunload', (e) => { if (mudou && !ocupado) { e.preventDefault(); e.returnValue = ''; } });
  vai(1, false);
})();
