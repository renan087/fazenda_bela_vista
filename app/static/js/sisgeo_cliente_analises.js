/* SiSGeo · Análises no mapa (Menu do cliente › Imóveis › Análises no mapa), prefixo ca-.
   Os imóveis do cliente num mapa só, e o uso do solo guardado de cada um (estimativa por satélite).
   Nada é refeito aqui: a análise nova abre no mapa do SiSGeo; o uso vai para a avaliação pela janela de lá.
   Uso: SisgeoClienteAnalises.render(caixa, { data, dono, avisa }). */
window.SisgeoClienteAnalises = (() => {
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const P = {
    mais: 'M12 5v14M5 12h14', mapa: 'M9 4 3 6v14l6-2 6 2 6-2V4l-6 2zM9 4v14M15 6v14', casa: 'M3 10.5 12 3l9 7.5V21H3z', giro: 'M20 11a8 8 0 1 0-2.3 5.7M20 4v7h-7',
    moeda: 'M12 21a9 9 0 1 0 0-18 9 9 0 0 0 0 18zM15 9.5c-.5-1-1.6-1.5-3-1.5-1.7 0-3 .8-3 2s1.3 1.7 3 2 3 .8 3 2-1.3 2-3 2c-1.4 0-2.5-.5-3-1.5M12 6v2M12 16v2', x: 'm6 6 12 12M18 6 6 18', alerta: 'M12 4 2.8 20h18.4zM12 10v4M12 17h.01',
  };
  const ic = (k, s = 18, w = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  const n2 = (v) => Number(v || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const pc = (v) => `${Number(v || 0).toLocaleString('pt-BR', { minimumFractionDigits: 1, maximumFractionDigits: 1 })}%`;
  const reduz = () => matchMedia('(prefers-reduced-motion: reduce)').matches;
  const S = { f: 'todos', sel: 0, uso: true, cache: {}, mapa: null, camadas: null, sobre: null };

  const resumoDe = async (pid) => {
    if (S.cache[pid]) return S.cache[pid];
    const r = await fetch(`/sisgeo/imoveis/${pid}/analise-resumo`, { headers: { Accept: 'application/json' }, credentials: 'same-origin' });
    const out = await r.json().catch(() => ({}));
    if (!r.ok || !out.ok) throw new Error(out.message || 'Não consegui abrir a análise. Tente de novo.');
    S.cache[pid] = out.data;
    return out.data;
  };
  const faixa = (cls) => `<span class="ca-faixa" aria-hidden="true">${cls.map((c) => `<i style="background:${esc(c.color)};flex:${c.area}"></i>`).join('')}</span>`;

  const painel = (p, r) => {
    const sub = (t) => `<div class="ca-p-h"><small>${t}</small><h3>${esc(p.name)}</h3></div>`;
    const abrir = `<a class="ca-bt" href="/sisgeo/clientes/${p.client_id || S.dono}/imoveis?imovel=${p.id}">${ic('casa', 17)}Abrir o imóvel</a>`;
    if (!p.has_geometry) return `${sub('Sem perímetro')}<div class="ca-vz">${ic('mapa', 26, 1.7)}<b>Falta o perímetro</b><p>Informe o contorno do imóvel (pelo CAR ou por arquivo) para analisar o uso do solo.</p></div><div class="ca-p-a">${abrir}</div>`;
    if (!r) return `${sub('Carregando…')}<div class="ca-sk" aria-hidden="true"><i></i><i></i><i></i><i></i></div>`;
    if (r.erro) return `${sub('Não abriu')}<div class="ca-vz">${ic('alerta', 26, 1.7)}<b>Não consegui abrir a análise</b><p>${esc(r.erro)}</p></div><div class="ca-p-a">${abrir}</div>`;
    const novo = `<a class="ca-bt${r.tem ? '' : ' is-primary'}" href="/sisgeo?imovel=${p.id}">${ic(r.tem ? 'giro' : 'mapa', 17)}${r.tem ? 'Analisar de novo' : 'Analisar agora'}</a>`;
    if (!r.tem) return `${sub(r.vencida ? `Análise de ${esc(r.data)} vencida` : 'Ainda sem análise')}<div class="ca-vz">${ic('mapa', 26, 1.7)}<b>${r.vencida ? 'A análise venceu' : 'Ainda não analisado'}</b><p>${r.vencida ? 'O mapa guardado passou do prazo. Analise de novo para ver o uso do solo de hoje.' : 'Analise o uso do solo pelo satélite. Leva poucos minutos e fica guardado aqui.'}</p></div><div class="ca-p-a">${novo}${abrir}</div>`;
    return `${sub(`Análise de ${esc(r.data)} · ${n2(r.area)} ha${p.location ? ` · ${esc(p.location)}` : ''}`)}
      ${faixa(r.classes)}
      <ul class="ca-cls">${r.classes.map((c) => `<li><i style="background:${esc(c.color)}"></i><span>${esc(c.name)}</span><small>${n2(c.area)} ha</small><b>${pc((100 * c.area) / r.area)}</b></li>`).join('')}</ul>
      <p class="ca-nota">Estimativa por satélite${r.source ? ` (${esc(r.source)})` : ''}. Confira antes de usar no laudo.</p>
      <div class="ca-p-a"><a class="ca-bt is-primary" href="/sisgeo/imoveis/${p.id}/avaliacao">${ic('moeda', 17)}Trazer para a avaliação</a><div class="ca-p-2">${abrir}${novo}</div></div>`;
  };

  // ------------------------------------------------------------ mapa: todos os contornos; o escolhido com o uso do solo por cima
  const desenha = (box, ctx, props) => {
    const el = box.querySelector('[data-ca-mapa]');
    if (!el || !window.L) return;
    const geo = (ctx.data.geometries || {});
    if (!S.mapa || S.mapa.getContainer() !== el) {
      S.mapa = L.map(el, { zoomControl: true, attributionControl: true, scrollWheelZoom: false });
      L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}', { maxZoom: 19, attribution: 'Imagens: Esri' }).addTo(S.mapa);
      S.camadas = L.layerGroup().addTo(S.mapa);
      S.sobre = L.layerGroup().addTo(S.mapa);
      S.bounds = null;
    }
    S.camadas.clearLayers();
    let tudo = null;
    let alvo = null;
    props.forEach((p) => {
      const g = geo[String(p.id)];
      if (!g) return;
      const on = p.id === S.sel;
      const lay = L.geoJSON(typeof g === 'string' ? JSON.parse(g) : g, { style: { color: on ? '#FFFFFF' : '#9BCB6B', weight: on ? 3 : 2, fillColor: '#9BCB6B', fillOpacity: on && S.uso ? 0 : 0.18 } });
      lay.on('click', () => { box.dispatchEvent(new CustomEvent('ca-sel', { detail: p.id })); });
      lay.bindTooltip(esc(p.name), { sticky: true });
      lay.addTo(S.camadas);
      const b = lay.getBounds();
      if (b.isValid()) { tudo = tudo ? tudo.extend(b) : L.latLngBounds(b.getSouthWest(), b.getNorthEast()); if (on) alvo = b; }
    });
    const chave = `${S.sel}:${props.length}`;
    if (S.bounds !== chave && (alvo || tudo)) { S.mapa.fitBounds(alvo || tudo, { padding: [30, 30], maxZoom: 16, animate: !reduz() }); S.bounds = chave; }
    setTimeout(() => S.mapa && S.mapa.invalidateSize(), 60);
  };
  const sobrepoe = () => {
    if (!S.sobre) return;
    S.sobre.clearLayers();
    const r = S.cache[S.sel];
    if (!S.uso || !r || !r.tem || !r.bounds) return;
    (r.overlays || []).forEach((o) => L.imageOverlay(o.image, r.bounds, { opacity: 0.85, interactive: false }).addTo(S.sobre));
  };

  const render = (box, ctx) => {
    if (!box) return;
    S.dono = ctx.dono;
    const dados = ctx.data;
    const c = dados.clients.find((v) => v.id === ctx.dono);
    if (!c) { box.innerHTML = ''; return; }
    const props = dados.properties.filter((p) => p.client_id === c.id || (p.owner_ids || []).includes(c.id));
    const feita = (p) => !!((p.analysis && p.analysis.fresh) || (S.cache[p.id] && S.cache[p.id].tem));
    const lista = props.filter((p) => S.f === 'todos' || (S.f === 'feitas' ? feita(p) : !feita(p)));
    const q = Number(new URLSearchParams(location.search).get('imovel'));
    if (!S.sel && q && props.some((p) => p.id === q)) S.sel = q;
    if (!props.some((p) => p.id === S.sel)) S.sel = ((props.find(feita) || props[0]) || {}).id || 0;
    const atual = props.find((p) => p.id === S.sel);
    const nFeitas = props.filter(feita).length;
    const areaFeita = props.filter(feita).reduce((s, p) => s + ((S.cache[p.id] && S.cache[p.id].area) || p.area_ha || p.total_area_ha || 0), 0);
    const kpi = (rot, v, warn) => `<div class="ca-kpi"><small>${rot}</small><b${warn ? ' class="is-warn"' : ''}>${v}</b></div>`;
    const linha = (p) => {
      const r = S.cache[p.id];
      const sub = !p.has_geometry ? 'Sem perímetro' : r && r.tem ? `Análise de ${r.data} · ${n2(r.area)} ha` : p.analysis ? `Análise de ${p.analysis.date}${p.analysis.fresh ? '' : ' · vencida'} · ${n2(p.area_ha || p.total_area_ha)} ha` : `${n2(p.area_ha || p.total_area_ha)} ha · ainda não analisado`;
      return `<button type="button" class="ca-li${p.id === S.sel ? ' is-on' : ''}" data-ca-sel="${p.id}" aria-pressed="${p.id === S.sel}"><span class="ca-li-ic${feita(p) ? ' is-ok' : ''}">${ic('mapa', 17)}</span><span class="ca-li-t"><b>${esc(p.name)}</b><small>${esc(sub)}</small>${r && r.tem ? faixa(r.classes) : ''}</span></button>`;
    };
    const kpis = `${kpi('Imóveis', props.length)}${kpi('Analisados', nFeitas)}${kpi('Área analisada', `${n2(areaFeita)} ha`)}${kpi('Sem análise', props.length - nFeitas, props.length - nFeitas > 0)}`;
    const mapaJa = box.querySelector('[data-ca-mapa]');
    if (!props.length) {
      box.innerHTML = `<header class="ca-top"><div><small>Uso do solo por satélite · é estimativa</small><h2>Análises no mapa</h2></div></header><section class="ca-card ca-vazio"><span>${ic('casa', 28, 1.7)}</span><h3>Nenhum imóvel ainda</h3><p>Cadastre o primeiro imóvel de ${esc(c.name)} para analisar o uso do solo.</p><a class="ca-bt is-primary" href="/sisgeo/imoveis/novo?cliente=${c.id}">${ic('mais', 17, 2.2)}Novo imóvel</a></section>`;
      S.mapa = null;
      return;
    }
    const corpoLista = `<div class="ca-seg" role="group" aria-label="Filtrar imóveis">${[['todos', 'Todos', props.length], ['feitas', 'Analisados', nFeitas], ['sem', 'Sem análise', props.length - nFeitas]].map(([k, t, n]) => `<button type="button" data-ca-f="${k}" aria-pressed="${S.f === k}">${t}<span>${n}</span></button>`).join('')}</div>
      <div class="ca-rows">${lista.map(linha).join('') || '<p class="ca-vz-l">Nenhum imóvel neste filtro.</p>'}</div>`;
    if (mapaJa) { // só troca o que muda: o mapa fica onde está
      box.querySelector('[data-ca-kpis]').innerHTML = kpis;
      box.querySelector('[data-ca-lista]').innerHTML = corpoLista;
      box.querySelector('[data-ca-painel]').innerHTML = painel(atual, atual && atual.has_geometry ? S.cache[atual.id] : null);
      box.querySelector('[data-ca-uso]').setAttribute('aria-pressed', String(S.uso));
    } else {
      box.innerHTML = `<header class="ca-top"><div><small>Uso do solo por satélite · é estimativa</small><h2>Análises no mapa</h2></div><a class="ca-bt is-primary" href="/sisgeo?nova=1">${ic('mais', 17, 2.2)}Nova análise</a></header>
        <section class="ca-kpis" data-ca-kpis aria-label="Resumo">${kpis}</section>
        <div class="ca-grade ca-in"><section class="ca-card ca-lista" data-ca-lista aria-label="Imóveis">${corpoLista}</section>
          <section class="ca-card ca-mapa-c" aria-label="Mapa dos imóveis"><div class="ca-mapa" data-ca-mapa></div><div class="ca-chips"><button type="button" class="ca-chip" data-ca-uso aria-pressed="${S.uso}">Uso do solo</button></div></section>
          <aside class="ca-card ca-painel" data-ca-painel aria-live="polite">${painel(atual, atual && atual.has_geometry ? S.cache[atual.id] : null)}</aside></div>`;
      if (reduz()) box.querySelectorAll('.ca-in').forEach((el) => el.classList.remove('ca-in'));
    }
    desenha(box, ctx, props);
    sobrepoe();
    if (atual && atual.has_geometry && !S.cache[atual.id]) {
      const pid = atual.id;
      resumoDe(pid).catch((err) => { S.cache[pid] = { erro: err.message }; }).then(() => { if (S.sel === pid) render(box, ctx); });
    }
    if (window.SisgeoClienteMenu && atual) window.SisgeoClienteMenu.imovel(atual.id);
    liga(box, ctx);
  };

  const liga = (box, ctx) => {
    if (box.dataset.ligado) return;
    box.dataset.ligado = '1';
    const escolhe = (id) => { S.sel = id; render(box, ctx); const pn = box.querySelector('[data-ca-painel]'); if (pn && matchMedia('(max-width: 899px)').matches) pn.scrollIntoView({ behavior: reduz() ? 'auto' : 'smooth', block: 'nearest' }); };
    box.addEventListener('ca-sel', (e) => escolhe(e.detail));
    box.addEventListener('click', (e) => {
      const t = e.target.closest('[data-ca-sel],[data-ca-f],[data-ca-uso]');
      if (!t) return;
      if (t.dataset.caSel) escolhe(Number(t.dataset.caSel));
      else if (t.dataset.caF) { S.f = t.dataset.caF; render(box, ctx); }
      else { S.uso = !S.uso; render(box, ctx); }
    });
  };

  return { render };
})();
