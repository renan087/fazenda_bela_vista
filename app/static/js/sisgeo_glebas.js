/* SiSGeo · Glebas do imóvel: desenhar (área ou cerca), descontar a parte sem lavoura, preencher os dados e levar ao banco.
   As contas ficam em gleba_geo.js, o desenho padrão em sisgeo_desenho.js e o servidor confere tudo de novo ao salvar. */
(() => {
  const raiz = document.querySelector('[data-gb]');
  if (!raiz || !window.L) return;
  const $ = (s, el = raiz) => el.querySelector(s);
  const G = window.sfGleba, D = window.SisgeoDesenho, geo = window.sfGeodesia;
  let dados = JSON.parse(document.getElementById('gb-data').textContent);
  const im = dados.property;
  const pan = $('[data-gb-pan]'), barra = $('[data-gb-barra]'), lente = $('[data-gb-lente]'), leg = $('[data-gb-leg]'), dicaEl = $('[data-gb-dica]'), arq = $('[data-gb-file]');
  const reduz = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const movel = () => innerWidth < 640;

  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const so = (v) => String(v || '').replace(/\D/g, '');
  const dec = (n) => Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const cent = (n) => Math.round(n * 100) / 100;  // a conta mostrada fecha com os números da tela
  const met = (n) => Math.round(n || 0).toLocaleString('pt-BR');
  const mDoc = (v) => { const d = so(v).slice(0, 14); return d.length <= 11 ? d.replace(/(\d{3})(\d)/, '$1.$2').replace(/(\d{3})\.(\d{3})(\d)/, '$1.$2.$3').replace(/(\d{3})\.(\d{3})\.(\d{3})(\d)/, '$1.$2.$3-$4') : d.replace(/(\d{2})(\d{3})(\d{3})(\d{4})(\d{0,2})/, (t, a, b, c, e, f) => `${a}.${b}.${c}/${e}${f ? `-${f}` : ''}`); };
  const mIncra = (v) => { const d = so(v).slice(0, 13); return [d.slice(0, 3), d.slice(3, 6), d.slice(6, 9), d.slice(9, 12)].filter(Boolean).join('.') + (d.length > 12 ? `-${d[12]}` : ''); };
  const GEOMAPA = 'https://geomaparural.bb.com.br/sig-gleba-ui-web/';
  const P = {
    mais: 'M12 5v14M5 12h14', x: 'm6 6 12 12M18 6 6 18', seta: 'm9 6 6 6-6 6', ok: 'm5 12 5 5 9-10', lapis: 'M4 20h4L19 9l-4-4L4 16v4zM13.5 6.5l4 4',
    cerca: 'M5 21V7l2-3 2 3v14M15 21V7l2-3 2 3v14M2 10h20M2 16h20', todo: 'M12 3 4 7v8l8 6 8-6V7zM12 8l-4 2v4l4 3 4-3v-4z', up: 'M12 16V4M7 9l5-5 5 5M4 20h16',
    camada: 'm12 3 9 5-9 5-9-5zM3 13l9 5 9-5', alerta: 'M12 9v4M12 17h.01M10.3 3.9 2.4 18a2 2 0 0 0 1.7 3h15.8a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z',
    info: 'M12 21a9 9 0 1 0 0-18 9 9 0 0 0 0 18zM12 11v5M12 8h.01', lixo: 'M4 7h16M10 11v6M14 11v6M6 7l1 13h10l1-13M9 7V4h6v3', dl: 'M12 4v11M7 10l5 5 5-5M5 20h14',
    copia: 'M9 9h10v10H9zM5 15V5h10', banco: 'M3 10 12 4l9 6M5 10v8M10 10v8M14 10v8M19 10v8M3 20h18', fora: 'M14 4h6v6M20 4l-9 9M18 14v5a1 1 0 0 1-1 1H5a1 1 0 0 1-1-1V7a1 1 0 0 1 1-1h5', trava: 'M6 11h12v9H6zM8 11V8a4 4 0 0 1 8 0v3', volta: 'M9 7 4 12l5 5M4 12h16',
  };
  const ic = (k, s = 18, w = 1.8) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  const aviso = (cls, icone, t, x) => `<div class="gb-av ${cls}">${ic(icone, 18, 2)}<div><b>${t}</b>${x}</div></div>`;

  let dicaT;
  const dica = (t, ms = 3600) => { dicaEl.textContent = t; dicaEl.classList.add('is-on'); clearTimeout(dicaT); dicaT = setTimeout(() => dicaEl.classList.remove('is-on'), ms); };
  const envia = async (url, campos, arquivo) => {
    const b = new FormData();
    b.append('csrf_token', raiz.dataset.csrf);
    Object.entries(campos || {}).forEach(([k, v]) => b.append(k, v));
    if (arquivo) b.append('arquivo', arquivo);
    let res;
    try { res = await fetch(url, { method: 'POST', body: b, credentials: 'same-origin' }); } catch { throw new Error('Sem conexão com o servidor. Confira a internet e tente de novo.'); }
    const out = await res.json().catch(() => ({}));
    if (!res.ok || !out.ok) throw new Error(out.message || 'Não consegui concluir agora. Tente de novo em alguns minutos.');
    return out;
  };
  const pergunta = (titulo, texto, sim, perigo) => new Promise((resolve) => {
    const antes = document.activeElement, el = document.createElement('div');
    el.className = 'gb-dlg';
    el.innerHTML = `<div role="dialog" aria-modal="true" aria-labelledby="gb-dlg-t"><h2 id="gb-dlg-t">${esc(titulo)}</h2><p>${esc(texto)}</p><div><button type="button" class="gb-bt" data-nao>Cancelar</button><button type="button" class="gb-bt ${perigo ? 'is-per' : 'is-pri'}" data-sim>${esc(sim)}</button></div></div>`;
    const fim = (v) => { document.removeEventListener('keydown', tecla, true); el.remove(); if (antes && antes.isConnected) antes.focus(); resolve(v); };
    const tecla = (e) => {
      if (e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); fim(false); }
      if (e.key === 'Tab') { const bs = [...el.querySelectorAll('button')], i = bs.indexOf(document.activeElement); e.preventDefault(); bs[(i + (e.shiftKey ? bs.length - 1 : 1)) % bs.length].focus(); }
    };
    el.addEventListener('click', (e) => { if (e.target === el || e.target.closest('[data-nao]')) fim(false); else if (e.target.closest('[data-sim]')) fim(true); });
    document.addEventListener('keydown', tecla, true);
    raiz.append(el);
    el.querySelector('[data-nao]').focus();
  });

  // ------------------------------------------------------------ mapa
  const map = L.map('gb-map', { zoomControl: false, maxZoom: 21, zoomSnap: 0.5, doubleClickZoom: false }).setView([-14.5, -51], 4);
  map.attributionControl.setPosition('bottomleft').setPrefix('');
  const ESRI = 'https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/';
  const foto = L.tileLayer(`${ESRI}tile/{z}/{y}/{x}`, { maxNativeZoom: 17, maxZoom: 21, attribution: 'Imagens &copy; Esri, Maxar, Earthstar Geographics' }).addTo(map);
  // A Esri não tem foto em todos os níveis em todo lugar: pergunta até onde há e, dali para a frente, amplia a última.
  const temFoto = new Map();
  const nivelFoto = async () => {
    const c = map.getCenter(), z0 = Math.round(map.getZoom());
    if (z0 < 17) return;
    let melhor = 17;
    for (const z of [18, 19]) {
      const n = 2 ** z, r = (c.lat * Math.PI) / 180;
      const k = `${z}/${Math.floor(((1 - Math.log(Math.tan(r) + 1 / Math.cos(r)) / Math.PI) / 2) * n)}/${Math.floor(((c.lng + 180) / 360) * n)}`;
      if (!temFoto.has(k)) temFoto.set(k, fetch(`${ESRI}tilemap/${k}/1/1`).then((x) => (x.ok ? x.json() : null)).then((j) => !!(j && j.data && j.data[0] === 1)).catch(() => false));
      if (!(await temFoto.get(k))) break;
      melhor = z;
    }
    if (foto.options.maxNativeZoom !== melhor) { foto.options.maxNativeZoom = melhor; foto.redraw(); }
  };
  map.on('moveend', nivelFoto);
  $('[data-gb-mais]').addEventListener('click', () => map.zoomIn());
  $('[data-gb-menos]').addEventListener('click', () => map.zoomOut());

  const tem = !!im.geometry;
  const polis = tem ? im.geometry.coordinates : [];
  const ll = (r) => r.map((p) => [p[1], p[0]]);
  const caixa = tem ? L.latLngBounds(polis.flatMap((p) => ll(p[0]))) : null;
  const plano = tem ? G.plano(caixa.getCenter().lng, caixa.getCenter().lat) : null;
  const xy = (p) => plano.ida(p.lng, p.lat);
  const pt = (p) => { const q = plano.volta(p); return L.latLng(q[1], q[0]); };
  const anelXY = (r) => { const q = r.map((p) => plano.ida(p[0], p[1])); if (q.length > 1 && G.dist(q[0], q[q.length - 1]) < 1e-6) q.pop(); return q; };
  const polisXY = polis.map((p) => p.map(anelXY));
  const recuos = new Map();
  const recuo = (m) => { if (!recuos.has(m)) recuos.set(m, G.recuo(polisXY, m)); return recuos.get(m); };
  const maior = (S) => S.reduce((a, b) => (!a || G.area(b) > G.area(a) ? b : a), null);
  // Área no elipsoide, a mesma conta do servidor.
  const haDe = (anel) => (anel.length < 3 ? 0 : geo.area(anel.map(pt)) / 10000);

  const limite = im.from_car ? 'Limite do CAR' : 'Limite do imóvel';
  const CORES = ['#F08A3C', '#5AA2F0', '#B38CF0', '#2FB8A6', '#F06C9B', '#D9C23A'];
  const cor = (id) => CORES[Math.max(0, dados.glebas.findIndex((g) => g.id === id)) % CORES.length];
  ['gb-fundo', 'gb-glebas', 'gb-desenho'].forEach((n, i) => { map.createPane(n).style.zIndex = 410 + i * 10; });
  const cam = { margem: L.layerGroup().addTo(map), reserva: L.layerGroup().addTo(map), glebas: L.layerGroup().addTo(map), forma: L.layerGroup().addTo(map), partes: L.layerGroup().addTo(map) };
  const edG = L.layerGroup().addTo(map), edP = L.layerGroup().addTo(map);
  if (tem) {
    L.polygon([[[-89, -179.9], [-89, 179.9], [89, 179.9], [89, -179.9]], ...polis.map((p) => ll(p[0]))], { pane: 'gb-fundo', stroke: false, fillColor: '#080C0A', fillOpacity: 0.45, interactive: false }).addTo(map);
    L.polygon(polis.map((p) => p.map(ll)), { pane: 'gb-fundo', color: '#FFFFFF', weight: 3, fill: false, interactive: false }).addTo(map);
  }

  // ------------------------------------------------------------ estado
  const novo = () => ({ tela: 'lista', tipo: 'area', id: null, margem: 5, larg: 1, segue: true, volta: false, partes: [], marca: false, nome: '', desc: '', bNome: '', bDoc: '', incra: '', edita: '', mudou: false, ocupado: false, erro: '', res: null, ver: null });
  let st = novo();
  let reserva = null, reservaSit = im.car_number && im.from_car ? 'espera' : 'sem';
  const atual = () => dados.glebas.find((g) => g.id === st.ver);

  // ------------------------------------------------------------ contas do desenho
  const zonas = () => ({ S: recuo(st.margem), L: st.tipo === 'cerca' ? recuo(st.margem + st.larg / 2) : recuo(st.margem) });
  const calcula = () => {
    const pts = ed.points.map(xy), { S, L: Sl } = zonas();
    const r = { anel: [], linha: [], erro: '', ha: 0, m: 0, res: 0, outra: 0, outraNome: '' };
    if (!Sl.length) { r.erro = 'estreito'; return r; }
    if (st.tipo === 'cerca') {
      const c = G.cerca(pts, Sl, st.larg, st.segue, st.volta, S);
      Object.assign(r, { anel: c.anel, linha: c.linha, erro: c.erro, m: c.anel.length || c.erro ? G.comprimento(c.linha) : 0 });
    } else if (!ed.fechada) {  // ainda desenhando: só a linha, sem ligar o último canto ao primeiro
      const l = G.caminho(pts, S, st.segue);
      Object.assign(r, { linha: l || pts, erro: l ? '' : 'separado' });
    } else if (pts.length > 2) {
      const c = G.contorno(pts, S, st.segue);
      Object.assign(r, { anel: c.anel, fim: c.fim, erro: c.erro });
      if (!c.erro) {
        if (reserva) r.res = G.comum([c.anel], reserva.map((x) => [x])) / 10000;
        dados.glebas.forEach((g) => {
          if (g.id === st.id || g.kind === 'cerca') return;
          const v = G.comum([c.anel], [[anelXY(g.ring)]]) / 10000;
          if (v > 0.01) { r.outra += v; r.outraNome = r.outraNome || g.name; }
        });
      }
    }
    r.ha = haDe(r.anel);
    return r;
  };
  const pronto = () => st.res && !st.res.erro && st.res.anel.length > 2 && st.res.outra <= 0.01;

  const forma = () => {
    st.res = calcula();
    cam.forma.clearLayers();
    const r = st.res, ruim = !!r.erro || r.outra > 0.01;
    const est = { pane: 'gb-desenho', color: ruim ? '#FFB4A8' : '#BBDCFF', weight: 2.5, fillColor: ruim ? '#D8453A' : '#3B82D6', fillOpacity: 0.45, interactive: false };
    if (r.anel.length > 2) L.polygon(r.anel.map(pt), est).addTo(cam.forma);
    const l = r.linha;
    if (l.length > 1) L.polyline(l.map(pt), { pane: 'gb-desenho', color: ruim ? '#FFB4A8' : st.tipo === 'cerca' ? '#BBDCFF' : '#4A9BF5', weight: 4, interactive: false }).addTo(cam.forma);
  };
  let presoT = 0;
  const ed = D.polyEditor(edG, () => { vivo(); }, {
    forma,
    aberto: () => st.tipo === 'cerca' && !st.volta,
    fecha: () => st.tipo === 'area',
    cedo: () => dica('Marque pelo menos 3 cantos antes de fechar.'),
    prende: (latlng, arrasta) => {
      const S = zonas().L;
      if (!S.length) return latlng;
      const px = G.dist(xy(latlng), xy(map.containerPointToLatLng(map.latLngToContainerPoint(latlng).add([10, 0]))));
      const r = G.prende(xy(latlng), S, st.segue ? Math.min(px, 25) : 0);
      if (r.preso && !st.segueAviso && (!arrasta || Date.now() - presoT > 4000)) { presoT = Date.now(); dica('O canto passou da divisa. Encostamos na margem de segurança.'); }
      return pt(r.p);
    },
    meio: (p, q) => {
      const a = xy(p), b = xy(q), S = zonas().L, volta = ed.fechada && p === ed.points[ed.points.length - 1] && st.res && st.res.fim, m = volta || (S.length ? G.meio(a, b, S, st.segue) : null);
      return pt(G.noMeio([a, ...(m || []), b]));
    },
  });
  const edPt = D.polyEditor(edP, () => { vivo(); }, { fecha: () => true, cedo: () => dica('Marque pelo menos 3 cantos antes de fechar.') });
  const ativo = () => (st.marca ? edPt : ed);

  // ------------------------------------------------------------ partes sem lavoura
  const contaPartes = () => {
    const base = st.res ? st.res.anel : [];
    const cada = st.partes.map((p) => (base.length > 2 ? G.comum([base], [[anelXY(p)]]) / 10000 : 0));
    const total = base.length > 2 && st.partes.length ? G.comum([base], st.partes.map((p) => [anelXY(p)])) / 10000 : 0;
    return { cada, total: Math.min(total, st.res ? st.res.ha : 0) };
  };
  const pintaPartes = (lista) => {
    cam.partes.clearLayers();
    lista.forEach((r) => L.polygon(ll(r), { pane: 'gb-desenho', color: '#FFE7B3', weight: 2, fillColor: '#F2B84B', fillOpacity: 0.6, interactive: false }).addTo(cam.partes));
  };

  // ------------------------------------------------------------ camadas fixas
  const pintaMapa = () => {
    const des = ['desenho', 'furo', 'dados'].includes(st.tela);
    const g = atual(), m = des ? st.margem : g ? g.margin_m : 5;
    cam.margem.clearLayers();
    const S = tem ? recuo(m) : [];
    if (S.length) L.polygon([...polis.flatMap((p) => p.map(ll)), ...S.map((r) => r.map(pt))], { pane: 'gb-fundo', stroke: false, fillColor: '#F2B84B', fillOpacity: 0.6, fillRule: 'evenodd', interactive: false }).addTo(cam.margem);
    cam.glebas.clearLayers();
    dados.glebas.forEach((x) => {
      if (des && x.id === st.id) return;
      const sel = x.id === st.ver, c = cor(x.id);
      const f = L.polygon(ll(x.ring), { pane: 'gb-glebas', color: c, weight: sel ? 4 : x.kind === 'cerca' ? 3.5 : 2.5, fillColor: c, fillOpacity: sel ? 0.5 : 0.32, interactive: !des }).addTo(cam.glebas);
      if (!des) f.on('click', () => abre(x.id)).bindTooltip(esc(x.name), { sticky: true });
    });
    if (!des) { cam.forma.clearLayers(); pintaPartes(g ? g.uncultivated : []); }
    leg.innerHTML = `<span><i style="background:#fff;border:2px solid #8C978F"></i>${limite}</span><span><i style="background:#F2B84B"></i>Margem de ${m} m</span>${reserva && reserva.length ? '<span><i style="background:#2D4A27;border:2px dashed #A6DB78"></i>Reserva legal</span>' : ''}`;
  };
  const enquadra = (b) => {
    if (!b || !b.isValid()) return;
    const cel = movel(), alt = raiz.offsetHeight;
    const gaveta = pan.classList.contains('is-baixo') ? 270 : alt * (pan.classList.contains('is-alto') ? 0.76 : 0.58);  // altura final: a gaveta ainda pode estar se movendo
    const pe = cel ? gaveta + (st.tela === 'desenho' ? 76 : 12) : 40, dir = cel ? 16 : pan.offsetWidth + 40;
    map.fitBounds(b, { paddingTopLeft: [cel ? 16 : 40, cel ? 72 : 90], paddingBottomRight: [dir, st.tela === 'desenho' && !cel ? 140 : pe], maxZoom: 18, animate: !reduz });
  };
  const limites = (r) => L.latLngBounds(ll(r));

  // ------------------------------------------------------------ painel
  const cab = (t, sub, fecha, extra = '') => `<div class="gb-cab"><div><h1 tabindex="-1">${t}</h1>${sub ? `<p>${sub}</p>` : ''}</div>${extra}${fecha ? `<button type="button" class="gb-ico" data-a="${fecha}" aria-label="${fecha === 'sair' ? 'Sair sem salvar' : 'Voltar às glebas'}">${ic('x')}</button>` : ''}</div>`;
  const passos = (n) => { const p = st.tipo === 'cerca' ? ['Cerca', 'Dados'] : ['Contorno', 'Não cultivada', 'Dados']; return `<div class="gb-pas">${p.map((t, i) => `<span class="${i < n ? 'is-on' : ''}"${i === n - 1 ? ' aria-current="step"' : ''}>${i + 1}. ${t}</span>`).join('')}</div>`; };
  const seg = (a, rot, ops, v) => `<div class="gb-seg" role="group" aria-label="${rot}">${ops.map(([k, t]) => `<button type="button" data-a="${a}" data-v="${k}" aria-pressed="${String(k) === String(v)}">${t}</button>`).join('')}</div>`;
  const rotulo = (t, x) => `<div class="gb-rot"><span>${t}</span><small>${x}</small></div>`;
  const op = (a, icone, t, x) => `<button type="button" class="gb-op" data-a="${a}"><i>${ic(icone, 20)}</i><span><b>${t}</b><small>${x}</small></span>${ic('seta')}</button>`;
  const campo = (k, rot, v, max, extra = '') => `<label class="gb-cam"><span>${rot}</span><input data-c="${k}" value="${esc(v)}" maxlength="${max}" autocomplete="off"${extra}></label>`;
  const soma = (a) => `<div class="gb-soma">${a.map(([t, v]) => `<div><small>${t}</small><b>${dec(v)} <em>ha</em></b></div>`).join('')}</div>`;

  const TELAS = {
    lista: () => {
      const usado = dados.glebas.reduce((t, g) => t + g.area_ha, 0);
      const itens = dados.glebas.map((g) => {
        const selo = g.sent_at ? ['is-in', 'Enviada ao banco'] : !g.fits ? ['is-am', 'Rever o contorno'] : ['is-ok', 'Pronta'];
        return `<li><button type="button" class="gb-lin" data-a="abre" data-v="${g.id}"><i class="gb-cor" style="background:${cor(g.id)}"></i><span><b>${esc(g.name)}</b><small>${esc(g.description)}</small><span class="gb-selo ${selo[0]}">${selo[1]}</span></span><span class="gb-ha">${dec(g.area_ha)} ha</span>${ic('seta')}</button></li>`;
      }).join('');
      return cab('Glebas', 'Pedaços do imóvel para apresentar ao banco.')
        + `<div class="gb-corpo">${soma([['Imóvel', im.area_ha], ['Em glebas', usado], ['Livre', Math.max(0, im.area_ha - usado)]])}${itens ? `<ul>${itens}</ul>` : '<div class="gb-vazio"><b>Nenhuma gleba ainda</b>Marque a lavoura, o pasto ou a cerca que vai para o financiamento.</div>'}</div>`
        + `<div class="gb-pe"><button type="button" class="gb-bt is-pri is-x" data-a="comeco">${ic('mais', 17, 2.2)}Nova gleba</button></div>`;
    },
    sem: () => cab('Glebas', 'Pedaços do imóvel para apresentar ao banco.') + `<div class="gb-corpo"><div class="gb-vazio"><b>Este imóvel está sem perímetro</b>A gleba é marcada dentro dele. Informe o CAR ou o arquivo do mapa e volte aqui.</div></div><div class="gb-pe"><a class="gb-bt is-pri is-x" href="${esc(document.querySelector('[data-gb]').dataset.imovel)}">Informar perímetro</a></div>`,
    comeco: () => cab('Nova gleba', 'Como você quer marcar a área?', 'lista') + `<div class="gb-corpo">${op('desenhar', 'lapis', 'Desenhar no mapa', 'Toque nos cantos da lavoura ou do pasto')}${op('cercar', 'cerca', 'Cerca', 'Marque só a linha. A ida e a volta saem prontas')}${op('inteiro', 'todo', 'Usar o imóvel inteiro', 'Já sai com a margem de segurança por dentro')}${op('importar', 'up', 'Importar arquivo', 'KML, GPX ou .zip, inclusive a trilha de uma cerca')}
      <button type="button" class="gb-op" disabled><i>${ic('camada', 20)}</i><span><b>A partir do uso do solo <span class="gb-selo is-am">Em breve</span></b><small>Toque na lavoura que o SiSGeo já reconheceu</small></span></button></div>`,
    desenho: () => {
      const c = st.tipo === 'cerca';
      const segue = `<button type="button" class="gb-ch" role="switch" aria-checked="${st.segue}" data-a="segue"><span><b>Acompanhar a divisa</b><small>${c ? 'Toque no começo e no fim: a linha faz as curvas' : 'Marque dois cantos na margem e o traço segue entre eles'}</small></span><i></i></button>`;
      const margem = `<div>${rotulo('Margem de segurança', 'para dentro da divisa')}${seg('margem', 'Margem de segurança', [[2, '2 m'], [5, '5 m'], [10, '10 m']], st.margem)}</div>`;
      return cab(c ? 'Marque a cerca' : 'Marque a gleba', '', 'sair') + passos(1) + `<div class="gb-corpo"><div class="gb-vivo" data-vivo></div>`
        + (c ? `${seg('volta', 'Onde fica a cerca', [['nao', 'Um trecho'], ['sim', 'Divisa toda']], st.volta ? 'sim' : 'nao')}${segue}<div>${rotulo('Largura da faixa', 'para virar polígono')}${seg('larg', 'Largura da faixa', [[1, '1 m'], [2, '2 m'], [3, '3 m']], st.larg)}</div>${margem}<button type="button" class="gb-bt" data-a="importar">${ic('up', 17)}Usar a trilha do GPS</button>` : margem + segue) + '</div>';
    },
    furo: () => cab('Tem parte sem lavoura?', '', 'sair') + passos(2) + `<div class="gb-corpo"><p style="margin:0" class="gb-sub">Sede, estrada, mata ou pedra no meio da gleba. O banco desconta essa área do financiamento.</p><div class="gb-vivo" data-vivo></div></div><div class="gb-pe"><button type="button" class="gb-bt" data-a="voltaDesenho">Voltar</button><button type="button" class="gb-bt is-pri is-x" data-a="dados">${st.partes.length ? 'Continuar' : 'Não tem, continuar'}</button></div>`,
    dados: () => {
      const c = st.tipo === 'cerca';
      const chips = (c ? ['Cerca de arame', 'Cerca elétrica', 'Reforma de cerca'] : ['Café arábica', 'Café conilon', 'Milho', 'Pastagem']);
      const linha = (k, rot, v, campos) => (st.edita.includes(k) ? `<div class="gb-cp is-ed">${campos}</div>` : `<div class="gb-cp"><div><small>${rot}</small><b>${esc(v)}</b></div><button type="button" class="gb-ico" data-a="edita" data-v="${k}" aria-label="Corrigir: ${rot}">${ic('lapis', 17)}</button></div>`);
      return cab('Dados que o banco pede', '', 'sair') + passos(c ? 2 : 3) + `<div class="gb-corpo">${st.erro ? `<div class="gb-av is-er" role="alert">${ic('alerta', 18, 2)}<div>${esc(st.erro)}</div></div>` : ''}
        ${campo('nome', 'Nome da gleba', st.nome, 60, c ? ' placeholder="Ex.: Cerca do fundo"' : ' placeholder="Ex.: Café do alto"')}${campo('desc', c ? 'Descrição' : 'Descrição do cultivo', st.desc, 80, c ? '' : ' placeholder="Ex.: Café arábica, 5 anos"')}
        <div class="gb-chi">${chips.map((t) => `<button type="button" data-a="chip" data-v="${t}" aria-pressed="${st.desc.startsWith(t)}">${t}</button>`).join('')}</div>
        <div class="gb-cx"><h2>Dados do cadastro</h2>${linha('b', 'Beneficiário', [st.bNome, mDoc(st.bDoc)].filter(Boolean).join(' · '), campo('bNome', 'Nome do beneficiário', st.bNome, 160) + campo('bDoc', 'CPF ou CNPJ', mDoc(st.bDoc), 18, ' inputmode="numeric"'))}
        <div class="gb-cp"><div><small>Imóvel rural</small><b>${esc(im.name)}</b></div></div>${linha('i', 'Código do INCRA (13 números)', mIncra(st.incra), campo('incra', 'Código do INCRA (13 números, está no CCIR)', mIncra(st.incra), 17, ' inputmode="numeric"'))}</div></div>
        <div class="gb-pe"><button type="button" class="gb-bt" data-a="${c ? 'voltaDesenho' : 'furo'}">Voltar</button><button type="button" class="gb-bt is-pri is-x" data-a="salvar"${st.ocupado || !st.nome.trim() || !st.desc.trim() ? ' disabled' : ''}>${st.ocupado ? 'Salvando…' : 'Salvar gleba'}</button></div>`;
    },
    banco: () => {
      const g = atual(), dono = dados.client || {}, n = g.area_ha - g.uncultivated_ha;
      const cp = (rot, v, copia) => `<div class="gb-cp"><div><small>${rot}</small><b class="${v ? '' : 'is-no'}">${esc(v || 'Falta informar')}</b></div>${v ? `<button type="button" class="gb-ico" data-a="copia" data-v="${esc(copia || v)}" aria-label="Copiar: ${rot}">${ic('copia', 17)}</button>` : ''}</div>`;
      const cpf = (d) => (so(d).length === 14 ? 'CNPJ' : 'CPF');
      const trava = !g.fits && !g.sent_at;
      return cab(esc(g.name), `${dec(g.area_ha)} ha · ${esc(g.description)}`, 'lista', g.sent_at ? '' : `<button type="button" class="gb-ico" data-a="excluir" aria-label="Excluir a gleba">${ic('lixo')}</button>`) + `<div class="gb-corpo">
        ${g.sent_at ? aviso('is-in', 'trava', `Enviada ao banco em ${g.sent_at}`, 'O contorno ficou travado. Para mudar, faça uma cópia.') : trava ? aviso('is-am', 'alerta', 'O perímetro do imóvel mudou', 'Esta gleba ficou fora da margem. Toque em Editar para ajustar o contorno.') : aviso('is-ok', 'ok', 'Pronta para o banco', 'Baixe o arquivo e copie cada campo no GeoMapa Rural, na mesma ordem da tela do BB.')}
        ${trava ? '' : `<a class="gb-bt is-pri" href="/sisgeo/glebas/${g.id}/kml" download>${ic('dl')}Baixar o arquivo KML</a>`}
        <div class="gb-cx"><h2><em>1</em>Incluir imóvel rural <span class="gb-selo">só na primeira vez</span></h2>${cp('Código Incra', mIncra(g.incra_code), g.incra_code)}${cp('Nome do imóvel rural', im.name)}${cp(`${cpf(dono.document)} do proprietário`, dono.label, dono.document)}</div>
        <div class="gb-cx"><h2><em>2</em>Incluir gleba</h2>${cp('Nome', g.name)}${cp(`Beneficiário (${cpf(g.beneficiary_document)})`, g.beneficiary_label, g.beneficiary_document)}${cp('Descrição da gleba', g.description)}${cp('Área não cultivada (ha)', dec(g.uncultivated_ha))}</div>
        <div class="gb-cx"><h2><em>3</em>Anexar o arquivo e conferir</h2><div class="gb-tres"><div><small>Capturada</small><b>${dec(g.area_ha)} ha</b></div><div><small>Não cultivada</small><b>${dec(g.uncultivated_ha)} ha</b></div><div><small>Financiável</small><b>${dec(n)} ha</b></div></div></div></div>
        <div class="gb-pe is-duas">${trava ? '' : `<a class="gb-bt is-geo" href="${GEOMAPA}" target="_blank" rel="noopener noreferrer" aria-label="Abrir GeoMapa BB em outra aba">${ic('fora', 17)}Abrir GeoMapa BB</a>`}${g.sent_at ? '<button type="button" class="gb-bt is-x" data-a="desfazEnvio">Desfazer o envio</button><button type="button" class="gb-bt is-x" data-a="duplica">Fazer uma cópia</button>' : `<button type="button" class="gb-bt" data-a="editar">${ic('lapis', 16)}Editar</button><button type="button" class="gb-bt is-x" data-a="enviada"${trava ? ' disabled' : ''}>${ic('banco', 17)}Já enviei ao banco</button>`}</div>`;
    },
  };

  const ERROS = {
    estreito: ['O imóvel é estreito para esta margem', 'Escolha uma margem menor.'],
    separado: ['Os cantos estão em partes separadas do imóvel', 'Faça uma gleba para cada parte.'],
    cruza: ['O traço cruza ele mesmo', 'Arraste ou remova o canto que está fora de ordem.'],
    buraco: ['Tem um pedaço fora do imóvel no meio da gleba', 'Desenhe contornando esse pedaço ou faça duas glebas.'],
    aperto: ['A faixa não coube em uma curva fechada', 'Arraste o canto um pouco para dentro ou escolha uma faixa mais estreita.'],
    pontos: ['A divisa tem curvas demais para uma gleba só', 'O banco aceita 100 pontos. Divida em duas glebas.'],
  };
  // Parte que muda enquanto a pessoa desenha.
  const vivo = () => {
    const el = $('[data-vivo]', pan), r = st.res;
    if (el && st.tela === 'desenho' && r) {
      const n = r.anel.length ? r.anel.length + 1 : 0, c = st.tipo === 'cerca';
      const topo = `<div class="gb-area"><b>${c ? met(r.m) : dec(r.ha)} <em>${c ? 'm de cerca' : 'ha'}</em></b><small>${n} de 100 pontos<br>${c ? `${dec(r.ha)} ha de faixa` : `${Math.round((r.ha / (im.area_ha || 1)) * 100)}% do imóvel`}</small></div>`;
      let av = '';
      if (r.erro) av = aviso('is-er', 'alerta', ...ERROS[r.erro]);
      else if (c) av = st.volta ? aviso('is-ok', 'ok', 'A volta toda, em um contorno só', 'Deixamos um vão de 1 m para o arquivo não sair com buraco.') : aviso(r.anel.length ? 'is-ok' : '', r.anel.length ? 'ok' : 'info', 'Você marca só a linha', 'O SiSGeo faz a ida e a volta e fecha o polígono.');
      else if (!ed.fechada && ed.points.length > 2) av = aviso('', 'info', 'Para fechar, toque no canto 1', 'Ou arraste o último canto até ele. Enquanto isso, pode continuar marcando.');
      else if (r.anel.length < 3) av = aviso('', 'info', 'Toque nos cantos da gleba', 'Se passar da divisa, o canto volta sozinho para a margem.');
      else {
        if (r.outra > 0.01) av += aviso('is-er', 'alerta', `${dec(r.outra)} ha repetem outra gleba`, `Afaste os cantos da gleba ${esc(r.outraNome)}.`);
        if (r.res > 0.01) av += aviso('is-am', 'alerta', `${dec(r.res)} ha caem na reserva legal`, 'O banco pode recusar. Arraste os cantos para fora da linha verde.');
        if (!av) av = aviso('is-ok', 'ok', `Dentro do ${im.from_car ? 'CAR' : 'imóvel'}, com ${st.margem} m de folga`, reserva ? 'Não encosta na reserva nem em outra gleba.' : `Não encosta em outra gleba.${reservaSit === 'espera' ? ' Buscando a reserva legal…' : reservaSit === 'falhou' ? ' A reserva legal não pôde ser consultada agora.' : ''}`);
      }
      el.innerHTML = topo + av;
    }
    if (el && st.tela === 'furo') {
      const p = contaPartes(), ha = st.res.ha;
      el.innerHTML = soma([['Gleba', ha], ['Não cultivada', p.total], ['Financiável', Math.max(0, cent(ha) - cent(p.total))]])
        + (st.partes.length ? `<ul>${st.partes.map((x, i) => `<li><div class="gb-lin"><i class="gb-cor" style="background:#F2B84B"></i><span><b>Parte ${i + 1}</b><small>${p.cada[i] > 0.0001 ? 'Marcada no mapa' : 'Fora da gleba, não desconta'}</small></span><span class="gb-ha">${dec(p.cada[i])} ha</span><button type="button" class="gb-ico" data-a="tiraParte" data-v="${i}" aria-label="Tirar a parte ${i + 1}">${ic('lixo')}</button></div></li>`).join('')}</ul>` : '')
        + (st.marca ? aviso('', 'info', 'Toque nos cantos da parte sem lavoura', 'Feche tocando no primeiro canto e depois em Concluir.') : `<button type="button" class="gb-bt" data-a="marca">${ic('mais', 16, 2.2)}Marcar uma parte no mapa</button>`);
    }
    pintaBarra();
    pintaLente();
  };
  const pintaBarra = () => {
    const on = st.tela === 'desenho' || (st.tela === 'furo' && st.marca);
    barra.hidden = !on;
    if (!on) return;
    const e = ativo(), n = e.points.length, c = st.tipo === 'cerca' && !st.marca;
    D.panelUpdate(barra, e, false);
    $('[data-gb-titulo]', barra).textContent = st.marca ? 'Marcar parte sem lavoura' : c ? 'Marcar a cerca' : 'Marcar a gleba';
    if (c && n < 2) $('[data-dp-hint]', barra).textContent = n ? 'Clique onde ela termina ou faz curva.' : 'Clique onde a cerca começa.';
    if (c && n === 2) $('[data-dp-hint]', barra).textContent = 'Arraste os cantos para ajustar. O + cria um canto novo.';
    if (!st.marca && st.res) {
      const a = $('[data-dp-area]', barra);
      a.textContent = c ? `${met(st.res.m)} m` : `${dec(st.res.ha)} ha`;
      a.classList.toggle('is-empty', !st.res.anel.length);
      $('[data-dp-done]', barra).disabled = !pronto();
    }
  };
  const pintaLente = () => {
    const r = st.res, on = st.tela === 'desenho' && st.tipo === 'cerca' && r && r.anel.length > 2 && !movel();
    lente.hidden = !on;
    if (!on) return;
    const c = G.noMeio(r.linha), d = (a) => `M${a.map((p) => `${(p[0] - c[0]).toFixed(2)} ${(c[1] - p[1]).toFixed(2)}`).join('L')}Z`;
    const casa = polisXY.flat().map(d).join('');
    lente.innerHTML = `<svg viewBox="-7 -6 14 12" preserveAspectRatio="xMidYMid slice" role="img" aria-label="A cerca vista de perto, como um polígono fino"><rect x="-99" y="-99" width="198" height="198" fill="#2C3327"/><path d="${casa}" fill="#707148" fill-rule="evenodd" stroke="#fff" stroke-width="3" vector-effect="non-scaling-stroke"/><path d="${d(r.anel)}" fill="#3B82D6" fill-opacity=".75" stroke="#BBDCFF" stroke-width="2" vector-effect="non-scaling-stroke"/></svg><p>De perto: faixa de ${st.larg} m</p>`;
  };

  const vai = (tela, foco = true) => {
    st.tela = tela;
    st.erro = '';
    if (tela !== 'furo') { st.marca = false; edPt.reset(); }
    pinta(foco);
    pintaMapa();
    map.getContainer().classList.toggle('is-des', tela === 'desenho');
    if (tela === 'desenho') { cam.partes.clearLayers(); ed.render(); } else edG.clearLayers();
    if (tela === 'furo' || tela === 'dados') pintaPartes(st.partes);
  };
  const pinta = (foco) => {
    pan.innerHTML = TELAS[tem ? st.tela : 'sem']();
    pan.classList.toggle('is-baixo', st.tela === 'desenho' || st.marca);
    pan.classList.toggle('is-alto', st.tela === 'dados' || st.tela === 'banco' || st.tela === 'comeco');
    leg.hidden = st.tela === 'desenho' || st.marca || !tem;
    vivo();
    if (foco) $('h1', pan).focus({ preventScroll: true });
  };

  // ------------------------------------------------------------ ações
  const limpaTudo = () => { ed.reset(); edPt.reset(); cam.forma.clearLayers(); cam.partes.clearLayers(); st = novo(); };
  const inicia = (tipo, extra = {}) => {
    limpaTudo();
    const c = dados.client || {};
    Object.assign(st, { tipo, margem: tipo === 'cerca' ? 2 : 5, bNome: c.name || '', bDoc: c.document || '', incra: im.incra_code || '' }, extra);
  };
  const faltas = () => [(!st.bNome || !st.bDoc) && 'b', !st.incra && 'i'].filter(Boolean).join('');
  const usaAnel = (anel) => { ed.points = G.marcos(anel).map(pt); ed.fechada = true; };
  const carrega = (g, copia) => {
    inicia(g.kind, { id: copia ? null : g.id, margem: g.margin_m, partes: g.uncultivated.map((r) => [...r]), nome: copia ? `${g.name.slice(0, 52)} (cópia)` : g.name, desc: g.description, bNome: g.beneficiary_name || st.bNome, bDoc: g.beneficiary_document || st.bDoc, incra: g.incra_code || st.incra });
    const d = g.drawing || {};
    st.segue = d.follow !== false;
    if (g.kind === 'cerca') { st.larg = d.width || 1; st.volta = !!d.loop; }
    const pts = d.points && d.points.length ? d.points : g.ring.slice(0, -1);
    ed.points = pts.map((p) => L.latLng(p[1], p[0]));
    ed.fechada = g.kind === 'area';
    vai('desenho');
    enquadra(limites(g.ring));
  };
  const abre = (id) => { limpaTudo(); st.ver = id; vai('banco'); enquadra(limites(atual().ring)); };
  const sair = async () => {
    if (st.mudou && !(await pergunta('Sair sem salvar?', 'O que você marcou nesta gleba será perdido.', 'Sair sem salvar', true))) return;
    const id = st.id;
    if (id) abre(id); else { limpaTudo(); vai('lista'); enquadra(caixa); }
  };
  const troca = (f) => {  // muda uma opção do desenho e reencosta os cantos na nova margem
    f();
    const S = zonas().L;
    st.segueAviso = true;
    if (S.length) ed.points = ed.points.map((p) => { const a = xy(p), n = G.perto(a, S); return !G.dentro(a, S) || (st.segue && st.naBorda && st.naBorda.has(p)) ? pt(n.p) : p; });
    st.segueAviso = false;
    st.mudou = true;
    pinta(false);
    pintaMapa();
    ed.render();
  };
  // Cantos que estavam encostados na margem continuam encostados quando ela muda de tamanho.
  const marcaBorda = () => { const S = zonas().L; st.naBorda = new Set(ed.points.filter((p) => S.length && G.perto(xy(p), S).d < 0.6)); };
  const ocupa = async (botao, f) => {
    if (st.ocupado) return;
    st.ocupado = true;
    if (botao) botao.disabled = true;
    try { await f(); } catch (e) { dica(e.message, 6000); } finally { st.ocupado = false; if (botao && botao.isConnected) botao.disabled = false; }
  };
  const salva = async () => {
    const r = st.res;
    const rr = (a) => { const q = a.map((p) => plano.volta(p)); q.push(q[0]); return q; };
    const corpo = {
      id: st.id, kind: st.tipo, name: st.nome, description: st.desc, margin_m: st.margem, ring: rr(r.anel), length_m: r.m, uncultivated: st.tipo === 'area' ? st.partes : [],
      beneficiary_name: st.bNome, beneficiary_document: so(st.bDoc), incra_code: so(st.incra),
      drawing: { points: ed.points.map((p) => [p.lng, p.lat]), follow: st.segue, width: st.larg, loop: st.volta },
    };
    st.ocupado = true;
    st.erro = '';
    pinta(false);
    try {
      const out = await envia(`/sisgeo/imoveis/${im.id}/glebas/salvar`, { dados: JSON.stringify(corpo) });
      dados = out.data;
      st.mudou = false;
      abre(out.id);
      dica('Gleba salva.');
    } catch (e) { st.ocupado = false; st.erro = e.message; pinta(false); $('.gb-corpo', pan).scrollTop = 0; }
  };
  const ACOES = {
    lista: () => { limpaTudo(); vai('lista'); enquadra(caixa); },
    comeco: () => vai('comeco'),
    abre: (v) => abre(Number(v)),
    sair,
    desenhar: () => { inicia('area'); vai('desenho'); enquadra(caixa); },
    cercar: () => { inicia('cerca'); vai('desenho'); enquadra(caixa); },
    inteiro: () => {
      inicia('area');
      const S = recuo(st.margem);
      if (!S.length) { dica('O imóvel é estreito para a margem de 5 m. Desenhe no mapa com uma margem menor.', 6000); return; }
      usaAnel(maior(S));
      st.mudou = true;
      vai('desenho');
      enquadra(caixa);
      if (S.length > 1) dica('O imóvel tem partes separadas. Esta gleba usa a maior; faça outra para cada parte.', 6000);
    },
    importar: () => { arq.value = ''; arq.click(); },
    margem: (v) => { marcaBorda(); troca(() => { st.margem = Number(v); }); },
    larg: (v) => { marcaBorda(); troca(() => { st.larg = Number(v); }); },
    segue: () => { st.naBorda = null; troca(() => { st.segue = !st.segue; }); },
    volta: (v) => {
      const sim = v === 'sim';
      if (sim === st.volta) return;
      ed.snap();
      st.naBorda = null;
      troca(() => { st.volta = sim; ed.sel = null; if (sim) st.segue = true; const S = zonas().L; if (sim && S.length) usaAnel(maior(S)); else ed.points = []; });
    },
    voltaDesenho: () => { vai('desenho'); },
    furo: () => vai('furo'),
    dados: () => { st.edita = faltas(); vai('dados'); },
    marca: () => { st.marca = true; map.getContainer().classList.add('is-des'); pinta(false); edPt.render(); },
    tiraParte: (v) => { st.partes.splice(Number(v), 1); st.mudou = true; pinta(false); pintaPartes(st.partes); },
    chip: (v) => { st.desc = st.tipo === 'cerca' ? `${v}, ${met(st.res.m)} m` : v; st.mudou = true; pinta(false); const b = $(`[data-a="chip"][data-v="${v}"]`, pan); if (b) b.focus(); },
    edita: (v) => { st.edita += v; pinta(false); $(`[data-c="${v === 'b' ? 'bNome' : 'incra'}"]`, pan).focus(); },
    salvar: salva,
    editar: () => carrega(atual(), false),
    duplica: () => { carrega(atual(), true); st.mudou = true; },
    copia: async (v, b) => {
      try { await navigator.clipboard.writeText(v); } catch {
        const t = document.createElement('textarea');
        t.value = v; t.style.cssText = 'position:fixed;opacity:0'; document.body.append(t); t.select(); document.execCommand('copy'); t.remove();
      }
      b.classList.add('is-ja'); b.innerHTML = ic('ok', 17, 2.4);
      dica('Copiado.', 1400);
    },
    enviada: (v, b) => ocupa(b, async () => { dados = (await envia(`/sisgeo/glebas/${st.ver}/enviada`)).data; pinta(true); pintaMapa(); }),
    desfazEnvio: async (v, b) => {
      if (!(await pergunta('Desfazer o envio?', 'O contorno volta a poder ser mudado. Faça isso só se a gleba não ficou no banco.', 'Desfazer'))) return;
      ocupa(b, async () => { dados = (await envia(`/sisgeo/glebas/${st.ver}/enviada`, { desfazer: '1' })).data; pinta(true); pintaMapa(); });
    },
    excluir: async () => {
      const g = atual();
      if (!(await pergunta(`Excluir ${g.name}?`, 'A gleba sai da lista. Isso não pode ser desfeito.', 'Excluir', true))) return;
      ocupa(null, async () => { dados = (await envia(`/sisgeo/glebas/${g.id}/excluir`)).data; limpaTudo(); vai('lista'); enquadra(caixa); dica('Gleba excluída.'); });
    },
  };
  pan.addEventListener('click', (e) => { const b = e.target.closest('[data-a]'); if (b && !b.disabled) ACOES[b.dataset.a](b.dataset.v, b); });
  pan.addEventListener('input', (e) => {
    const k = e.target.dataset.c;
    if (!k) return;
    if (k === 'bDoc' || k === 'incra') { const fim = e.target.selectionStart === e.target.value.length; const v = k === 'bDoc' ? mDoc(e.target.value) : mIncra(e.target.value); if (fim || v.length < e.target.value.length) e.target.value = v; st[k] = so(v); } else st[k] = e.target.value;
    st.mudou = true;
    if (k === 'desc') pan.querySelectorAll('[data-a="chip"]').forEach((b) => b.setAttribute('aria-pressed', String(st.desc.startsWith(b.dataset.v))));
    const s = $('[data-a="salvar"]', pan);
    if (s) s.disabled = !st.nome.trim() || !st.desc.trim();
  });
  pan.addEventListener('keydown', (e) => { if (e.key === 'Enter' && e.target.dataset.c) { e.preventDefault(); const s = $('[data-a="salvar"]', pan); if (s && !s.disabled) s.click(); } });

  // Barra de desenho
  const conclui = () => {
    if (st.marca) {
      if (edPt.points.length < 3 || !edPt.fechada) return;
      const anel = edPt.points.map(xy);
      if (!G.simples(anel)) { dica('O traço cruza ele mesmo. Arraste ou remova o canto fora de ordem.', 5000); return; }
      st.partes.push(edPt.ring().coordinates[0]);
      st.marca = false;
      st.mudou = true;
      edPt.reset();
      map.getContainer().classList.remove('is-des');
      pinta(false);
      pintaPartes(st.partes);
      return;
    }
    if (!pronto()) return;
    if (st.tipo === 'cerca') {
      if (!st.desc || /^(Cerca de arame|Cerca elétrica|Reforma de cerca), [\d.]+ m$/.test(st.desc)) st.desc = `${st.desc ? st.desc.split(',')[0] : 'Cerca de arame'}, ${met(st.res.m)} m`;
      ACOES.dados();
    } else vai('furo');
  };
  const cancela = () => { if (st.marca) { st.marca = false; edPt.reset(); map.getContainer().classList.remove('is-des'); pinta(false); } else sair(); };
  const muda = (f) => () => {
    st.mudou = true;
    f();
    if (st.volta && !st.marca && ed.points.length < 3) { st.volta = false; pinta(false); ed.render(); }  // sem a volta inteira, volta a ser trecho
  };
  $('[data-dp-undo]', barra).addEventListener('click', muda(() => ativo().undo()));
  $('[data-dp-remove]', barra).addEventListener('click', muda(() => ativo().remove()));
  $('[data-dp-clear]', barra).addEventListener('click', muda(() => ativo().clear()));
  $('[data-dp-done]', barra).addEventListener('click', conclui);
  $('[data-dp-cancel]', barra).addEventListener('click', cancela);
  map.on('click', (e) => {
    if ((st.marca || (st.tela === 'desenho' && st.tipo === 'area')) && ativo().fechada) { dica('O contorno já está fechado. Arraste um canto ou use o + para criar outro.'); return; }
    if (st.tela === 'furo' && st.marca) edPt.add(e.latlng);
    else if (st.tela === 'desenho' && !(st.tipo === 'cerca' && st.volta)) { st.mudou = true; ed.add(e.latlng); }
    else if (st.tela === 'desenho') dica('A divisa toda já está marcada. Arraste um canto para ajustar.');
  });
  edG.on('layeradd', (e) => { if (e.layer.on) e.layer.on('dragstart click', () => { st.mudou = true; }); });
  document.addEventListener('keydown', (e) => {
    if (raiz.querySelector('.gb-dlg') || (e.target.closest && e.target.closest('button') && e.key === 'Enter')) return;
    const des = st.tela === 'desenho' || st.marca;
    if (e.key === 'Escape' && des) { cancela(); return; }
    if (des) { if (st.tipo === 'cerca' && e.key === 'Enter' && pronto()) { e.preventDefault(); conclui(); return; } D.panelKeys(e, ativo(), conclui); }
  });
  addEventListener('beforeunload', (e) => { if (st.mudou && ['desenho', 'furo', 'dados'].includes(st.tela)) { e.preventDefault(); e.returnValue = ''; } });

  // Arquivo do GPS
  arq.addEventListener('change', async () => {
    const f = arq.files[0], cerca = st.tela === 'desenho' && st.tipo === 'cerca';
    if (!f) return;
    dica('Lendo o arquivo…', 20000);
    try {
      const d = (await envia(`/sisgeo/imoveis/${im.id}/glebas/arquivo`, cerca ? { cerca: '1' } : {}, f)).data;
      const pts = d.points.map((p) => L.latLng(p[1], p[0]));
      const anel = pts.map(xy), casa = polisXY.flat();
      const toca = anel.some((p) => G.dentro(p, casa)) || (d.kind === 'area' && polisXY.some((p) => G.comum(p, [[anel]]) > 1));
      if (!toca) { dica('Este arquivo fica fora do imóvel. Confira se é a gleba certa.', 6000); return; }
      const manter = cerca ? { margem: st.margem, larg: st.larg, id: st.id, nome: st.nome, desc: st.desc, bNome: st.bNome, bDoc: st.bDoc, incra: st.incra } : {};
      inicia(d.kind, manter);
      st.volta = !!d.loop;
      const S = zonas().L;
      let fora = 0;
      if (S.length) ed.points = pts.map((p) => { const r = G.prende(xy(p), S, 0); if (r.preso) fora += 1; return pt(r.p); });
      ed.fechada = d.kind === 'area';
      st.mudou = true;
      vai('desenho');
      enquadra(L.latLngBounds(ed.points));
      dica(fora ? `${fora === 1 ? 'Um canto passava' : `${fora} cantos passavam`} da margem e ${fora === 1 ? 'foi ajustado' : 'foram ajustados'}. Confira no mapa.` : d.kind === 'cerca' ? 'Trilha lida. A faixa da cerca já está pronta.' : 'Arquivo lido. Confira o contorno no mapa.', 6000);
    } catch (e) { dica(e.message, 7000); }
  });

  // Reserva legal: vem do CAR depois que a tela abre, sem segurar ninguém.
  const buscaReserva = async () => {
    if (reservaSit !== 'espera' || !tem) return;
    try {
      const d = (await envia('/sisgeo/perimetro', { mode: 'car', car: im.car_number })).data;
      const aneis = (d.legal_reserve_rings || []).filter((r) => r.length > 3);
      reserva = aneis.map(anelXY);
      reservaSit = 'ok';
      aneis.forEach((r) => L.polygon(ll(r), { pane: 'gb-fundo', color: '#A6DB78', weight: 2, dashArray: '6 5', fillColor: '#22391F', fillOpacity: 0.45, interactive: false }).addTo(cam.reserva));
      if (!aneis.length) { reserva = null; reservaSit = 'sem'; }
    } catch { reservaSit = 'falhou'; }
    if (st.tela === 'desenho') ed.render();
    pintaMapa();
  };

  document.querySelector('[data-gb-sub]').textContent = ' · ' + [(dados.client || {}).name || 'Sem cliente', tem ? `${dec(im.area_ha)} ha${im.from_car ? ' pelo CAR' : ''}` : 'sem perímetro'].join(' · ');
  if (tem) {
    map.fitBounds(caixa, { animate: false }); vai('lista', false); enquadra(caixa); buscaReserva();
    const url = new URLSearchParams(location.search); // a lista de glebas do cliente abre direto a gleba ou uma nova
    const ver = Number(url.get('gleba'));
    if (ver && dados.glebas.some((g) => g.id === ver)) abre(ver); else if (url.has('nova')) vai('comeco');
    if (ver || url.has('nova')) { url.delete('gleba'); url.delete('nova'); history.replaceState(null, '', `${location.pathname}${url.size ? `?${url}` : ''}`); }
  } else pinta(false);
  addEventListener('resize', () => { map.invalidateSize(); pintaLente(); });
})();
