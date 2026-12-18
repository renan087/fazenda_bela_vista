/* SiSGeo (Análise de área): perímetro → conferir → uso do solo por satélite. */
(() => {
  // CCIR fica só com os números no banco; a pontuação é só da tela (000.000.000.000-0)
  const fmtCcir = (v) => { const d = String(v || '').replace(/\D+/g, ''); return d.length === 13 ? `${d.slice(0, 3)}.${d.slice(3, 6)}.${d.slice(6, 9)}.${d.slice(9, 12)}-${d[12]}` : String(v || ''); };
  const root = document.querySelector('[data-aa]');
  if (!root || !window.L) return;
  const $ = (sel) => root.querySelector(sel);
  const $$ = (sel) => [...root.querySelectorAll(sel)];
  const csrf = root.dataset.csrf;
  const phone = () => window.matchMedia('(max-width: 639px)').matches;
  const wide = () => window.matchMedia('(min-width: 1024px)').matches;

  const map = L.map('aa-map', { zoomControl: false, attributionControl: true, minZoom: 3, maxZoom: 20 }).setView([-14.5, -51], 4);
  const syncZoomBtns = () => $$('[data-aa-zoom]').forEach((b) => {
    const atLimit = root.classList.contains('is-3d') ? false : Number(b.dataset.aaZoom) > 0 ? map.getZoom() >= map.getMaxZoom() : map.getZoom() <= map.getMinZoom();
    b.classList.toggle('is-limit', atLimit);
    b.setAttribute('aria-disabled', atLimit ? 'true' : 'false');
  });
  map.on('zoomend', syncZoomBtns);
  $$('[data-aa-zoom]').forEach((b) => b.addEventListener('click', () => {
    if (v3.on) { v3.zoom(Number(b.dataset.aaZoom)); return; }
    if (Number(b.dataset.aaZoom) > 0 && map.getZoom() >= map.getMaxZoom()) {
      toast('Esta é a aproximação máxima com foto de satélite neste local.');
      return;
    }
    map.setZoom(map.getZoom() + Number(b.dataset.aaZoom));
  }));

  // ---------------------------------------------------------------- mapa de fundo
  // Google pela Map Tiles API (licença para mapas de terceiros, com logotipo e créditos do
  // Google na tela); Esri como alternativa e reserva automática. Trocar o fundo só troca as
  // camadas de baixo: perímetro, classificação, legenda, zoom e posição ficam como estão.
  const tiles = (() => { try { return JSON.parse(root.dataset.tiles || '{}'); } catch { return {}; } })();
  const BASES = {
    google_sat: { name: 'Google Satélite', google: 'satellite', fallback: 'esri' },
    google_hybrid: { name: 'Google Híbrido', google: 'satellite', labels: true, fallback: 'esri_labels' },
    google_road: { name: 'Mapa de ruas', google: 'roadmap', fallback: 'esri_road' },
    esri: { name: 'Esri Satélite' },
  };
  const ESRI = 'https://server.arcgisonline.com/ArcGIS/rest/services/';
  const esriOpts = { maxNativeZoom: 19, maxZoom: 20, keepBuffer: 1, updateWhenZooming: false };
  const esriLayers = {
    esri: () => [
      L.tileLayer(ESRI + 'World_Imagery/MapServer/tile/{z}/{y}/{x}', { ...esriOpts, attribution: 'Imagens &copy; Esri, Maxar, Earthstar Geographics' }),
      L.tileLayer(ESRI + 'Reference/World_Boundaries_and_Places/MapServer/tile/{z}/{y}/{x}', { ...esriOpts, opacity: 0.85 }),
    ],
    esri_labels: () => [
      L.tileLayer(ESRI + 'World_Imagery/MapServer/tile/{z}/{y}/{x}', { ...esriOpts, attribution: 'Imagens &copy; Esri, Maxar, Earthstar Geographics' }),
      L.tileLayer(ESRI + 'Reference/World_Transportation/MapServer/tile/{z}/{y}/{x}', { ...esriOpts, opacity: 0.9 }),
      L.tileLayer(ESRI + 'Reference/World_Boundaries_and_Places/MapServer/tile/{z}/{y}/{x}', { ...esriOpts, opacity: 0.9 }),
    ],
    esri_road: () => [L.tileLayer(ESRI + 'World_Street_Map/MapServer/tile/{z}/{y}/{x}', { ...esriOpts, attribution: 'Mapa &copy; Esri' })],
  };
  const hiDpi = (window.devicePixelRatio || 1) > 1.2;
  const base = { key: null, layers: [], google: null, session: null, pending: 0, errors: [], usage: tiles, gAttr: '' };
  const toastEl = $('[data-aa-toast]');
  let toastTimer;
  const toast = (msg, kind) => {
    toastEl.textContent = msg;
    toastEl.classList.toggle('is-ok', kind === 'ok');
    toastEl.classList.add('is-on');
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => toastEl.classList.remove('is-on'), 6000);
  };
  const googleOn = () => !!(base.usage && base.usage.enabled && base.usage.key) && !base.outage;

  // Sessão do Map Tiles: gratuita e válida por dias; guardada no navegador para não criar à toa.
  const sessionFor = async (cfg) => {
    const id = `aa-gtile:${cfg.google}:${cfg.labels ? 1 : 0}:${hiDpi ? 2 : 1}`;
    try {
      const saved = JSON.parse(localStorage.getItem(id) || 'null');
      if (saved && saved.key === base.usage.key.slice(-6) && saved.expiry * 1000 > Date.now() + 3600e3) return saved.session;
    } catch { /* sem localStorage */ }
    const body = { mapType: cfg.google, language: 'pt-BR', region: 'BR' };
    if (hiDpi) Object.assign(body, { highDpi: true, scale: 'scaleFactor2x' });
    if (cfg.labels) body.layerTypes = ['layerRoadmap'];
    const res = await fetch(`https://tile.googleapis.com/v1/createSession?key=${encodeURIComponent(base.usage.key)}`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body),
    });
    if (!res.ok) { const err = new Error('sessao'); err.status = res.status; throw err; }
    const data = await res.json();
    try { localStorage.setItem(id, JSON.stringify({ session: data.session, expiry: Number(data.expiry), key: base.usage.key.slice(-6) })); } catch { /* ok */ }
    return data.session;
  };

  // Créditos exigidos pelo Google para a área visível (consulta gratuita).
  const glogo = $('[data-aa-glogo]');
  let attrTimer;
  const refreshAttribution = () => {
    clearTimeout(attrTimer);
    attrTimer = setTimeout(async () => {
      if (!base.google || !base.session) return;
      const b = map.getBounds();
      const q = new URLSearchParams({ session: base.session, key: base.usage.key, zoom: String(Math.round(map.getZoom())),
        north: b.getNorth().toFixed(6), south: b.getSouth().toFixed(6), east: b.getEast().toFixed(6), west: b.getWest().toFixed(6) });
      try {
        const res = await fetch(`https://tile.googleapis.com/tile/v1/viewport?${q}`);
        if (!res.ok) return;
        const data = await res.json();
        const text = `&copy; Google${data.copyright ? ' · ' + String(data.copyright).replace(/[<>&]/g, '') : ''}`;
        if (base.gAttr) map.attributionControl.removeAttribution(base.gAttr);
        base.gAttr = text;
        if (base.google) map.attributionControl.addAttribution(text);
      } catch { /* sem créditos novos; mantém os anteriores */ }
    }, 500);
  };
  map.on('moveend', refreshAttribution);

  // Consumo: cada tile do Google carregado conta 1 (conta por cima: o que vem do cache do
  // navegador também soma). Envia ao servidor em lotes.
  const flushUsage = (blocked = false, beacon = false) => {
    const n = base.pending;
    if (!n && !blocked) return;
    base.pending = 0;
    const body = new FormData();
    body.append('csrf_token', csrf);
    body.append('tiles', String(n));
    if (blocked) body.append('blocked', '1');
    if (beacon && navigator.sendBeacon) { navigator.sendBeacon('/sisgeo/mapa-uso', body); return; }
    fetch('/sisgeo/mapa-uso', { method: 'POST', body, credentials: 'same-origin' })
      .then((r) => r.json()).then((d) => {
        if (!d.ok) return;
        base.usage = { ...d.data, key: d.data.enabled ? base.usage.key : undefined };
        renderFoot();
        if (!d.data.enabled && base.google) fallBack(d.data.reason);
      })
      .catch(() => { base.pending += n; });
  };
  setInterval(() => flushUsage(), 20000);
  window.addEventListener('pagehide', () => flushUsage(false, true));
  document.addEventListener('visibilitychange', () => { if (document.visibilityState === 'hidden') flushUsage(false, true); });

  const fallBack = (reason) => {
    if (reason === 'cota_google' || reason === 'limite_dia' || reason === 'limite_mes') {
      base.usage = { ...base.usage, enabled: false, reason, key: undefined };
    } else {
      base.outage = true; // só nesta visita; ao recarregar a página tenta o Google de novo
    }
    setBase('esri');
    renderFoot();
  };

  // Erro de tile: confere uma vez o motivo (cota = 429/403) e, se for o caso, volta ao Esri.
  const onTileError = async (e) => {
    const now = Date.now();
    base.errors = base.errors.filter((t) => now - t < 15000);
    base.errors.push(now);
    if (base.errors.length !== 3) return;
    let reason = 'fora';
    try {
      const res = await fetch(e.tile.src, { method: 'GET', cache: 'no-store' });
      if (res.status === 429 || res.status === 403) reason = 'cota_google';
      else if (res.ok) { base.errors = []; return; }
    } catch { /* rede */ }
    if (reason === 'cota_google') flushUsage(true);
    if (base.google) fallBack(reason);
  };

  // Limite de aproximação: a Esri não tem foto em todos os níveis em todo lugar (passando dele, a tela fica cinza com
  // "Map data not yet available"). O tilemap público da Esri diz até que nível há foto no centro da tela; o zoom para ali.
  const ESRI_TOP = 19;
  const ESRI_FLOOR = 16;
  const tileMap = new Map();
  const hasPhoto = (z, lat, lng) => {
    const n = 2 ** z;
    const x = Math.floor(((lng + 180) / 360) * n);
    const r = (Math.max(-85, Math.min(85, lat)) * Math.PI) / 180;
    const y = Math.floor(((1 - Math.log(Math.tan(r) + 1 / Math.cos(r)) / Math.PI) / 2) * n);
    const k = `${z}/${y}/${x}`;
    if (!tileMap.has(k)) {
      tileMap.set(k, fetch(`${ESRI}World_Imagery/MapServer/tilemap/${k}/1/1`)
        .then((res) => (res.ok ? res.json() : null))
        .then((j) => (j && Array.isArray(j.data) ? j.data[0] === 1 : null))
        .catch(() => null));
    }
    return tileMap.get(k);
  };
  let limitSeq = 0;
  const zoomLimit = async () => {
    const esriPhoto = base.layers.some((l) => String(l._url || '').includes('World_Imagery'));
    const seq = ++limitSeq;
    let max = 20;
    if (esriPhoto) {
      const c = map.getCenter();
      max = ESRI_FLOOR;
      for (let z = ESRI_TOP; z > ESRI_FLOOR; z -= 1) {
        const ok = await hasPhoto(z, c.lat, c.lng);
        if (seq !== limitSeq) return;
        if (ok === null) { max = 18; break; } // sem resposta da Esri: limite seguro
        if (ok) { max = z; break; }
      }
      base.layers.forEach((l) => { l.options.maxNativeZoom = Math.min(l.options.maxNativeZoom || max, max); l.options.maxZoom = max; });
    }
    map.setMaxZoom(max);
    if (map.getZoom() > max) map.setZoom(max);
    syncZoomBtns();
  };
  map.on('moveend', zoomLimit);

  const clearBase = () => {
    base.layers.forEach((l) => map.removeLayer(l));
    base.layers = [];
    if (base.gAttr) map.attributionControl.removeAttribution(base.gAttr);
    base.gAttr = '';
    base.google = null;
    base.session = null;
    glogo.hidden = true;
  };

  async function setBase(key) {
    if (BASES[key]?.google && !googleOn()) key = 'esri';
    const cfg = BASES[key] || BASES.esri;
    let layers = null;
    let google = null;
    if (cfg.google && googleOn()) {
      try {
        const session = await sessionFor(cfg);
        const layer = L.tileLayer(`https://tile.googleapis.com/v1/2dtiles/{z}/{x}/{y}?session=${encodeURIComponent(session)}&key=${encodeURIComponent(base.usage.key)}`,
          { maxNativeZoom: 20, maxZoom: 20, keepBuffer: 1, updateWhenZooming: false, tileSize: 256 });
        layer.on('tileload', () => { base.pending += 1; });
        layer.on('tileerror', onTileError);
        clearBase();
        base.session = session;
        layers = [layer];
        google = cfg;
      } catch (err) {
        const quota = err.status === 429 || err.status === 403;
        if (quota) { flushUsage(true); base.usage = { ...base.usage, enabled: false, reason: 'cota_google', key: undefined }; } else { base.outage = true; }
      }
    }
    if (!layers) {
      clearBase();
      layers = esriLayers.esri();
      key = 'esri';
    }
    layers.forEach((l) => l.addTo(map));
    base.layers = layers;
    base.google = google;
    base.key = key in BASES ? key : 'esri';
    if (google) {
      glogo.src = `https://maps.gstatic.com/mapfiles/api-3/images/google_white5_hdpi.png`;
      glogo.hidden = false;
      refreshAttribution();
    }
    renderPicker();
    zoomLimit();
  }

  // Seletor
  const baseBox = $('[data-aa-base]');
  const baseBtn = $('[data-aa-base-btn]');
  const renderPicker = () => {
    const cfg = BASES[base.key];
    baseBtn.title = `Mapa de fundo: ${cfg.name}`;
    baseBtn.setAttribute('aria-label', `${baseBtn.title}. Trocar`);
    const gOff = !(base.usage && base.usage.enabled && base.usage.key);
    $$('[data-aa-base-opt]').forEach((b) => {
      b.setAttribute('aria-checked', String(b.dataset.aaBaseOpt === base.key));
      b.disabled = !!BASES[b.dataset.aaBaseOpt].google && gOff;
    });
  };
  const fmt = (n) => Number(n || 0).toLocaleString('pt-BR');
  const renderFoot = () => {
    const u = base.usage || {};
    const foot = $('[data-aa-base-foot]');
    if (base.key) renderPicker();
    foot.hidden = !u.enabled;
    if (!u.enabled) { foot.innerHTML = ''; return; }
    const daily = u.daily_limit || 0;
    const pct = daily ? Math.min(100, (100 * (u.used_today || 0)) / daily) : 0;
    foot.innerHTML = `<b>Consumo do Google hoje:</b> ${fmt(u.used_today)}${daily ? ` de ${fmt(daily)}` : ''} tiles · mês: ${fmt(u.used_month)}${u.monthly_limit ? ` de ${fmt(u.monthly_limit)}` : ''}`
      + `<div class="aa-meter${pct >= 80 ? ' is-warn' : ''}"><span style="width:${pct}%"></span></div>`;
  };
  const openPicker = (on) => {
    baseBox.classList.toggle('is-open', on);
    baseBtn.setAttribute('aria-expanded', String(on));
    if (on) { renderFoot(); const sel = $('[data-aa-base-opt][aria-checked="true"]'); (sel || $('[data-aa-base-opt]')).focus({ preventScroll: true }); }
  };
  baseBtn.addEventListener('click', () => openPicker(!baseBox.classList.contains('is-open')));
  document.addEventListener('click', (e) => { if (!baseBox.contains(e.target)) openPicker(false); });
  document.addEventListener('keydown', (e) => { if (e.key === 'Escape' && baseBox.classList.contains('is-open')) { openPicker(false); baseBtn.focus(); } });
  $$('[data-aa-base-opt]').forEach((b) => b.addEventListener('click', () => { if (b.disabled) return; openPicker(false); if (b.dataset.aaBaseOpt !== base.key) setBase(b.dataset.aaBaseOpt); }));

  try { localStorage.removeItem('aa-base'); } catch { /* ok */ }
  setBase('esri');

  const state = { mode: 'car', file: null, perimeter: null, result: null, overlays: {}, visible: {}, shape: null, draw: null, opacity: 0.8 };
  const show = (el, on) => { if (el) el.hidden = !on; };
  const setError = (el, msg) => { el.textContent = msg || ''; el.hidden = !msg; };
  const errEntry = $('[data-aa-error]');

  const padding = (kind) => {
    if (phone()) return { paddingTopLeft: [20, 70], paddingBottomRight: [20, kind === 'result' && level() !== 'half' ? 160 : Math.round(root.querySelector('.aa-stage').clientHeight * (kind === 'result' ? 0.64 : 0.3))] };
    if (kind === 'result') return { paddingTopLeft: [90, 110], paddingBottomRight: [470, 40] };
    if (!wide()) return { paddingTopLeft: [40, 110], paddingBottomRight: [40, 220] };
    return $('[data-aa-entry]').hidden ? { paddingTopLeft: [90, 90], paddingBottomRight: [40, 140] } : { paddingTopLeft: [580, 110], paddingBottomRight: [40, 120] };
  };

  // ---------------------------------------------------------------- etapas

  const goLabel = () => {
    const label = { car: 'Buscar perímetro', arquivo: 'Ler arquivo', desenho: 'Começar a desenhar', imovel: 'Usar este imóvel' }[state.mode];
    const el = $('[data-aa-go-label]');
    if (el && label) el.textContent = label; // abrindo direto de Imóveis ou Laudos o botão já está "carregando"
  };

  $$('[data-aa-mode]').forEach((btn) => btn.addEventListener('click', () => {
    state.mode = btn.dataset.aaMode;
    $$('[data-aa-mode]').forEach((b) => b.setAttribute('aria-pressed', String(b === btn)));
    $$('[data-aa-pane]').forEach((p) => show(p, p.dataset.aaPane === state.mode));
    setError(errEntry, '');
    goLabel();
  }));

  // ---------------------------------------------------------------- arquivo
  const fileInput = $('[data-aa-file]');
  const drop = $('[data-aa-drop]');
  const pickFile = (file) => {
    state.file = file || null;
    $('[data-aa-filename]').innerHTML = file
      ? `<b></b><span style="display:block;font-size:12px">Toque para trocar</span>`
      : 'Solte o arquivo aqui ou <b>escolha no computador</b>';
    if (file) $('[data-aa-filename] b').textContent = file.name;
  };
  fileInput.addEventListener('change', () => pickFile(fileInput.files[0]));
  // Ao entrar fica só o mapa; a janela de nova análise abre pelo menu ou ao soltar um arquivo.
  const entry = $('[data-aa-entry]');
  let entryMove = 0;
  // Roda quando a animação da janela termina de verdade (ou na hora, com movimento reduzido); uma nova abertura ou saída anula a anterior.
  const afterMove = (fn) => {
    const turn = ++entryMove;
    Promise.allSettled(entry.getAnimations({ subtree: true }).filter((a) => a.effect.getComputedTiming().endTime !== Infinity).map((a) => a.finished)).then(() => { if (turn === entryMove) fn(); });
  };
  // Os itens surgem um a um só na chegada; depois a classe sai, para não repetir ao trocar de aba ou mostrar um aviso.
  const arrived = () => entry.classList.remove('is-arriving', 'is-load');
  const arrive = () => {
    msExit();
    entry.classList.remove('is-leaving');
    entry.classList.add('is-arriving');
    show(entry, true);
    afterMove(arrived);
  };
  if (!entry.hidden) afterMove(arrived);
  const openEntry = (focus) => {
    if (!root.classList.contains('is-idle')) return;
    root.classList.remove('is-idle');
    arrive();
    if (focus) $('[data-aa-entry-close]').focus({ preventScroll: true });
  };
  $('[data-aa-entry-close]').addEventListener('click', () => {
    entry.classList.remove('is-arriving', 'is-load');
    entry.classList.add('is-leaving');
    root.classList.add('is-idle');
    (wide() ? document.querySelector('.ax-nav a[href="/sisgeo?nova=1"]') : document.querySelector('[data-ax-open]'))?.focus({ preventScroll: true });
    afterMove(() => { show(entry, false); entry.classList.remove('is-leaving'); });
  });
  // “Nova análise” do menu, já dentro do SiSGeo: abre aqui mesmo, sem recarregar a página.
  document.querySelector('.ax-nav a[href="/sisgeo?nova=1"]')?.addEventListener('click', (e) => {
    if (e.defaultPrevented || e.button || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
    if (root.classList.contains('is-result') && !$('[data-aa-loading]').hidden) return;  // consulta em andamento: recomeça a página
    e.preventDefault();
    const menu = document.querySelector('[data-ax-app].is-open [data-ax-close]');
    if (menu) menu.click();
    if (state.draw) stopDrawing();
    msExit();
    if (root.classList.contains('is-idle')) { openEntry(true); return; }
    if (!entry.hidden && $('[data-aa-confirm]').hidden) {
      // Já está aberta: só um leve aceno para mostrar onde ela está.
      if (!matchMedia('(prefers-reduced-motion: reduce)').matches) entry.animate([{ transform: 'none' }, { transform: 'translateX(10px)' }, { transform: 'none' }], { duration: 420, easing: 'ease-out' });
    } else {
      $('[data-aa-new]').click();
    }
    $('[data-aa-entry-close]').focus({ preventScroll: true });
  });
  if (new URLSearchParams(location.search).has('nova')) history.replaceState(null, '', `${location.pathname}?mapa=1`);

  // Arrastar um arquivo sobre a página abre uma área de soltura grande (só na etapa de informar a área).
  const FILE_OK = /\.(kml|kmz|geojson|json|zip)$/i;
  let dragDepth = 0;
  const hasFiles = (e) => [...(e.dataTransfer?.types || [])].includes('Files');
  const canDrop = () => (!$('[data-aa-entry]').hidden || root.classList.contains('is-idle')) && !state.draw;
  const setDragging = (on) => $('[data-aa-entry]').classList.toggle('is-dragging', on);
  window.addEventListener('dragenter', (e) => {
    if (!hasFiles(e)) return;
    e.preventDefault();
    dragDepth += 1;
    if (canDrop()) { openEntry(false); setDragging(true); }
  });
  window.addEventListener('dragleave', (e) => {
    if (!hasFiles(e)) return;
    dragDepth = Math.max(0, dragDepth - 1);
    if (!dragDepth) setDragging(false);
  });
  window.addEventListener('dragover', (e) => {
    if (!hasFiles(e)) return;
    e.preventDefault();
    e.dataTransfer.dropEffect = canDrop() ? 'copy' : 'none';
  });
  window.addEventListener('drop', (e) => {
    if (!hasFiles(e)) return;
    e.preventDefault();
    dragDepth = 0;
    setDragging(false);
    const file = e.dataTransfer.files[0];
    if (!file || !canDrop()) return;
    if (!FILE_OK.test(file.name)) { setError(errEntry, 'Esse arquivo não serve. Use KML, KMZ, GeoJSON ou shapefile (.zip).'); return; }
    if (state.mode !== 'arquivo') $('[data-aa-mode="arquivo"]').click();
    pickFile(file);
    setError(errEntry, '');
  });

  // ---------------------------------------------------------------- servidor
  const post = async (url, fields) => {
    const body = new FormData();
    body.append('csrf_token', csrf);
    Object.entries(fields).forEach(([k, v]) => body.append(k, v));
    let res;
    try {
      res = await fetch(url, { method: 'POST', body, credentials: 'same-origin' });
    } catch {
      throw new Error('Sem conexão com o servidor. Confira a internet e tente de novo.');
    }
    const data = await res.json().catch(() => ({}));
    if (!res.ok || !data.ok) throw new Error(data.message || 'Não deu certo agora. Tente de novo em alguns minutos.');
    return data.data;
  };

  const busy = (btn, on, text) => {
    btn.disabled = on;
    if (text) btn.dataset.label = btn.dataset.label || btn.innerHTML;
    if (on && text) btn.innerHTML = `<span class="aa-spin" style="width:18px;height:18px;border-width:2px" aria-hidden="true"></span>${text}`;
    if (!on && btn.dataset.label) { btn.innerHTML = btn.dataset.label; delete btn.dataset.label; }
  };

  // ---------------------------------------------------------------- perímetro
  const drawShape = (geometry, style) => {
    if (state.shape) map.removeLayer(state.shape);
    state.shape = L.geoJSON(geometry, { style: { color: '#FF7A1A', weight: 3, fillColor: '#FFFFFF', fillOpacity: 0.08, ...style }, interactive: false }).addTo(map);
    map.fitBounds(state.shape.getBounds(), padding(style ? 'result' : 'entry'));
  };

  const fmtSource = (p) => [p.location, p.car_number ? `CAR ${p.car_number.slice(0, 11)}…${p.car_number.slice(-4)}` : '', p.source].filter(Boolean).join(' · ');

  // Os servidores do CAR só respondem a acessos do Brasil: o navegador busca no SICAR e o servidor confere (vazio = o servidor tenta).
  const carDados = async (numero) => {
    const S = window.SisgeoImovel;
    return (S && S.carNoNavegador && numero ? await S.carNoNavegador(numero) : null) || '';
  };
  // Imóvel com CAR e ainda sem mapa: o servidor busca o perímetro no CAR, então o navegador leva a resposta do SICAR.
  const imovelFields = async (id) => {
    const p = records.properties.find((x) => String(x.id) === String(id));
    return { mode: 'imovel', imovel_id: id, car_dados: p && p.car_number && !p.has_geometry ? await carDados(p.car_number) : '' };
  };

  const usePerimeter = (data) => {
    state.perimeter = data;
    show($('[data-aa-entry]'), false);
    drawShape(data.geometry);
    $('[data-aa-confirm-area]').textContent = `${data.area_label}${data.location ? ' · ' + data.location : ''}`;
    $('[data-aa-confirm-src]').textContent = fmtSource(data);
    show($('[data-aa-confirm]'), true);
    $('[data-aa-analyze]').focus({ preventScroll: true });
  };

  $('[data-aa-go]').addEventListener('click', async () => {
    setError(errEntry, '');
    if (state.mode === 'desenho') { startDrawing(); return; }
    const btn = $('[data-aa-go]');
    let fields;
    if (state.mode === 'car') {
      const car = $('[data-aa-car]').value.trim();
      if (!car) { setError(errEntry, 'Digite o número do recibo do CAR.'); $('[data-aa-car]').focus(); return; }
      fields = { mode: 'car', car };
    } else if (state.mode !== 'imovel') {
      if (!state.file) { setError(errEntry, 'Escolha o arquivo do perímetro.'); return; }
      fields = { mode: 'arquivo', arquivo: state.file };
    }
    busy(btn, true, { car: 'Buscando no SICAR…', imovel: 'Abrindo o imóvel…' }[state.mode] || 'Lendo arquivo…');
    try {
      if (state.mode === 'imovel') fields = await imovelFields($('[data-aa-prop]').value);
      else if (state.mode === 'car') fields.car_dados = await carDados(fields.car);
      usePerimeter(await post('/sisgeo/perimetro', fields));
    } catch (e) {
      setError(errEntry, e.message);
    } finally {
      busy(btn, false);
    }
  });
  $('[data-aa-car]').addEventListener('keydown', (e) => { if (e.key === 'Enter') $('[data-aa-go]').click(); });

  // Imóveis e clientes cadastrados (Imóveis) e abertura direta: /sisgeo?imovel=ID ou ?laudo=ID
  const records = (() => { try { return JSON.parse(document.getElementById('aa-records').textContent || '{}'); } catch { return {}; } })();
  records.properties = records.properties || [];
  records.clients = records.clients || [];
  const autoStart = async (pedido) => { // campos, ou a promessa deles (imóvel que ainda busca no SICAR)
    const btn = $('[data-aa-go]');
    busy(btn, true, pedido.mode === 'laudo' ? 'Abrindo o laudo…' : 'Abrindo o imóvel…');
    try {
      usePerimeter(await post('/sisgeo/perimetro', await pedido));
      history.replaceState(null, '', `${location.pathname}?mapa=1`);
      busy(btn, false);
      $('[data-aa-analyze]').click();
    } catch (e) {
      busy(btn, false);
      setError(errEntry, e.message);
    }
  };
  if (records.start && records.start.imovel && $('[data-aa-prop]')) {
    $('[data-aa-mode="imovel"]').click();
    $('[data-aa-prop]').value = records.start.imovel;
    autoStart(imovelFields(records.start.imovel));
  } else if (records.start && records.start.laudo) {
    autoStart({ mode: 'laudo', laudo_id: records.start.laudo });
  }

  $('[data-aa-back]').addEventListener('click', () => {
    if (state.shape) map.removeLayer(state.shape);
    state.shape = null;
    state.perimeter = null;
    show($('[data-aa-confirm]'), false);
    show($('[data-aa-entry]'), true);
  });

  // ---------------------------------------------------------------- desenho
  // Mesma experiência do perímetro da fazenda (e do Corrigir): clique marca cantos numerados, o polígono fecha
  // sozinho a partir de 3, cantos se arrastam, o “+” no meio de cada lado cria um canto novo e tocar num canto
  // o seleciona para remover.
  const { polyEditor, panelUpdate, panelKeys } = window.SisgeoDesenho;  // desenho padrão, em sisgeo_desenho.js

  const drawbar = $('[data-aa-drawbar]');
  const onMapClick = (e) => state.draw.ed.add(e.latlng);
  const onKey = (e) => {
    if (e.key === 'Escape') { stopDrawing(); return; }
    panelKeys(e, state.draw.ed, finishDrawing);
  };
  function startDrawing() {
    if (state.draw) return;
    v3.leave(true);
    msExit();
    const group = L.layerGroup().addTo(map);
    state.draw = { group, ed: polyEditor(group, (ed) => panelUpdate(drawbar, ed, false)) };
    map.getContainer().style.cursor = 'crosshair';
    map.on('click', onMapClick);
    document.addEventListener('keydown', onKey);
    show($('[data-aa-entry]'), false);
    show(drawbar, true);
    state.draw.ed.render();
  }
  function stopDrawing() {
    if (!state.draw) return;
    map.off('click', onMapClick);
    document.removeEventListener('keydown', onKey);
    map.removeLayer(state.draw.group);
    map.getContainer().style.cursor = '';
    state.draw = null;
    show(drawbar, false);
    show($('[data-aa-entry]'), true);
  }
  async function finishDrawing() {
    const ed = state.draw.ed;
    if (ed.points.length < 3) return;
    const btn = drawbar.querySelector('[data-dp-done]');
    busy(btn, true, 'Conferindo…');
    try {
      const data = await post('/sisgeo/perimetro', { mode: 'desenho', geometry: JSON.stringify(ed.ring()) });
      busy(btn, false);
      stopDrawing();
      usePerimeter(data);
    } catch (e) {
      busy(btn, false);
      stopDrawing();
      setError(errEntry, e.message);
    }
  }
  drawbar.querySelector('[data-dp-undo]').addEventListener('click', () => state.draw?.ed.undo());
  drawbar.querySelector('[data-dp-remove]').addEventListener('click', () => state.draw?.ed.remove());
  drawbar.querySelector('[data-dp-clear]').addEventListener('click', () => state.draw?.ed.clear());
  drawbar.querySelector('[data-dp-done]').addEventListener('click', finishDrawing);
  drawbar.querySelector('[data-dp-cancel]').addEventListener('click', stopDrawing);

  // ---------------------------------------------------------------- análise
  // Cada aba (uso do solo, relevo) tem suas camadas; só as da aba aberta ficam no mapa.
  const views = { uso: { data: null, overlays: {}, visible: {} }, relevo: { data: null, overlays: {}, visible: {}, loading: false }, solo: { data: null, overlays: {}, visible: {}, loading: false }, clima: { data: null, overlays: {}, visible: {}, loading: false }, restr: { data: null, overlays: {}, visible: {}, loading: false } };
  const LAZY = {
    relevo: { url: '/sisgeo/relevo', wait: ['Calculando a declividade…', 'Isso leva alguns segundos.'] },
    solo: { url: '/sisgeo/solo', wait: ['Lendo o mapa de solos…', 'Isso leva alguns segundos.'] },
    clima: { url: '/sisgeo/clima', wait: ['Calculando o clima de 30 anos…', 'Isso leva alguns segundos.'] },
    restr: { url: '/sisgeo/restricoes', manual: true, fields: () => ({ bases: [...restrPick].join(','), car: state.perimeter.car_number || '' }), wait: ['Consultando as bases escolhidas…', 'Leva alguns segundos.'] },
  };
  const esc = (t) => String(t ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  let tab = 'uso';

  // Ícones e menus suspensos do painel (fecham ao clicar fora e com Esc).
  const SVG = (d, w = 16, sw = 2) => `<svg width="${w}" height="${w}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${sw}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${d}</svg>`;
  const IC = {
    eye: SVG('<path d="M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12Z"/><circle cx="12" cy="12" r="3"/>', 17, 1.8),
    eyeOff: SVG('<path d="M3 3l18 18"/><path d="M10.6 5.1A10.9 10.9 0 0 1 12 5c6.5 0 10 7 10 7a17 17 0 0 1-3.2 4.2M6.6 6.6C3.9 8.4 2 12 2 12s3.5 7 10 7c1.7 0 3.2-.5 4.5-1.1"/>', 17, 1.8),
    chev: SVG('<path d="m6 9 6 6 6-6"/>'),
    redo: SVG('<path d="M20 11a8 8 0 1 0-2.3 6.3"/><path d="M20 4v7h-7"/>'),
    check: SVG('<path d="M20 6 9 17l-5-5"/>', 13, 3),
    tip: SVG('<path d="M9 18h6M10 22h4M12 2a7 7 0 0 0-4 12.7V17h8v-2.3A7 7 0 0 0 12 2Z"/>'),
    warn: SVG('<path d="M12 8v5M12 16h.01M12 3a9 9 0 1 0 0 18 9 9 0 0 0 0-18Z"/>', 18, 2.4),
    block: SVG('<path d="M12 8v5M12 16h.01M10.3 3.9 1.8 18a2 2 0 0 0 1.7 3h17a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0Z"/>', 18, 2.4),
    ok: SVG('<path d="M20 6 9 17l-5-5"/>', 18, 2.6),
    pin: SVG('<path d="M12 21s7-6.2 7-11a7 7 0 1 0-14 0c0 4.8 7 11 7 11Z"/><circle cx="12" cy="10" r="2.5"/>', 16, 1.8),
    ext: SVG('<path d="M14 4h6v6M20 4l-9 9M18 14v5H5V6h5"/>', 16, 1.8),
  };
  const pops = { el: null, btn: null, onClose: null };
  const closePop = () => {
    if (!pops.el) return;
    pops.el.hidden = true;
    if (pops.btn) pops.btn.setAttribute('aria-expanded', 'false');
    const done = pops.onClose;
    Object.assign(pops, { el: null, btn: null, onClose: null });
    if (done) done();
  };
  const openPop = (el, btn, onClose) => {
    if (pops.el === el) { closePop(); return; }
    closePop();
    el.hidden = false;
    btn.setAttribute('aria-expanded', 'true');
    Object.assign(pops, { el, btn, onClose });
  };
  document.addEventListener('pointerdown', (e) => {
    if (pops.el && !pops.el.contains(e.target) && !pops.btn.contains(e.target)) closePop();
  });
  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape' && pops.el) { const b = pops.btn; closePop(); b.focus({ preventScroll: true }); }
  });
  $('[data-aa-src-btn]').addEventListener('click', (e) => openPop($('[data-aa-src-pop]'), e.currentTarget));
  $('[data-aa-foot-act]').addEventListener('click', () => restrAgain());
  const detachOverlays = (v) => Object.values(v.overlays).forEach((o) => map.removeLayer(o));
  const clearOverlays = () => {
    Object.values(views).forEach((v) => { detachOverlays(v); v.overlays = {}; v.visible = {}; v.data = null; v.picking = false; });
    state.overlays = {};
    state.visible = {};
    Object.assign(restrUi, { open: {}, okOpen: false, year: 0, pal: false, per: '', alert: '', allAlerts: false });
    climaUi.month = -1;
    restrBadge();
  };
  const fmtNum = (n) => Number(n).toLocaleString('pt-BR');

  const renderComp = (classes) => {
    const comp = $('[data-aa-comp]');
    comp.innerHTML = '';
    if (tab === 'uso') $('[data-aa-comp-m]').innerHTML = classes.map((c) => `<span style="flex:${Number(c.share) || 0} 1 0;background:${esc(c.color)}"></span>`).join('');  // a faixa de cores do resumo, no celular
    comp.setAttribute('aria-label', 'Composição: ' + classes.map((c) => `${c.share_label} ${c.name.toLowerCase()}`).join(', '));
    classes.forEach((c) => {
      const s = document.createElement('span');
      s.style.background = c.color;
      s.style.width = '0%';
      comp.appendChild(s);
      requestAnimationFrame(() => { s.style.width = `${c.share}%`; });
    });
  };

  const STATUS = { ok: '#1F7A3A', warn: '#D18A00', block: '#B42318', error: '#9AA39C' };
  // Restrições: o usuário escolhe as bases antes de consultar (fica guardado para a próxima vez).
  const RESTR_BASES = (() => { try { return JSON.parse(root.dataset.restrBases || '[]'); } catch { return []; } })();
  const restrPick = (() => {
    try {
      const saved = JSON.parse(localStorage.getItem('aa-restr-bases') || 'null');
      if (Array.isArray(saved)) return new Set(saved.filter((k) => RESTR_BASES.some((b) => b.key === k)));
    } catch { /* sem localStorage */ }
    return new Set(RESTR_BASES.map((b) => b.key));
  })();
  const saveRestrPick = () => { try { localStorage.setItem('aa-restr-bases', JSON.stringify([...restrPick])); } catch { /* segue */ } };
  const RESTR_GROUPS = [['Desmatamento', ['prodes', 'mapbiomas']], ['Embargos', ['embargo_ibama', 'embargo_icmbio']], ['Áreas protegidas', ['terra_indigena', 'uc_federal', 'uc_estadual']], ['Fundiário', ['assentamento', 'floresta_publica']]];
  const restrUi = { open: {}, okOpen: false, year: 0, pal: false, per: '', alert: '' };
  const CREDIT_YEAR = 2020; // PRODES 2020 = ago/2019 a jul/2020: primeiro ano depois de 31/07/2019
  const prodesPer = (c) => restrUi.per || (c.credit_ha > 0 ? 'new' : 'mid');
  const renderRestrPicker = () => {
    const v = views.restr;
    const rows = $('[data-aa-rows]');
    const all = restrPick.size === RESTR_BASES.length;
    const groups = RESTR_GROUPS.map(([g, keys]) => [g, RESTR_BASES.filter((b) => keys.includes(b.key))]);
    const known = new Set(RESTR_GROUPS.flatMap(([, k]) => k));
    const rest = RESTR_BASES.filter((b) => !known.has(b.key));
    if (rest.length) groups.push(['Outras', rest]);
    rows.innerHTML = `<div class="aa-pk-head"><div><h3>O que consultar?</h3><p>Bases públicas oficiais. Leva alguns segundos.</p></div><button type="button" class="aa-lnk" data-rp-all>${all ? 'Desmarcar todas' : 'Marcar todas'}</button></div>`;
    groups.filter(([, list]) => list.length).forEach(([g, list]) => {
      rows.insertAdjacentHTML('beforeend', `<div class="aa-sec">${esc(g)}</div>`);
      list.forEach((b) => {
        const row = document.createElement('button');
        row.type = 'button';
        row.className = 'aa-pk';
        row.setAttribute('role', 'switch');
        row.setAttribute('aria-checked', String(restrPick.has(b.key)));
        row.dataset.k = b.key;
        row.innerHTML = '<span class="n"><span data-n></span><small data-d></small></span><span class="aa-tg" aria-hidden="true"></span>';
        row.querySelector('[data-n]').textContent = b.name;
        row.querySelector('[data-d]').textContent = b.detail;
        row.addEventListener('click', () => {
          if (restrPick.has(b.key)) restrPick.delete(b.key); else restrPick.add(b.key);
          saveRestrPick();
          renderRestrPicker();
          const again = $(`[data-aa-rows] .aa-pk[data-k="${b.key}"]`);
          if (again) again.focus({ preventScroll: true });
        });
        rows.appendChild(row);
      });
    });
    const n = restrPick.size;
    const label = n ? `Consultar ${n === RESTR_BASES.length ? 'todas as bases' : n === 1 ? '1 base' : `${n} bases`}` : 'Escolha pelo menos uma base';
    rows.insertAdjacentHTML('beforeend', `<div class="aa-pk-cta">${v.data ? '<button type="button" class="aa-btn" data-rp-cancel>Cancelar</button>' : ''}<button type="button" class="aa-btn is-primary" data-rp-go ${n ? '' : 'disabled'}>${label}</button></div>`);
    rows.querySelector('[data-rp-all]').addEventListener('click', () => {
      if (all) restrPick.clear(); else RESTR_BASES.forEach((b) => restrPick.add(b.key));
      saveRestrPick();
      renderRestrPicker();
    });
    const cancel = rows.querySelector('[data-rp-cancel]');
    if (cancel) cancel.addEventListener('click', () => { v.picking = false; showTab('restr'); });
    rows.querySelector('[data-rp-go]').addEventListener('click', () => {
      if (!restrPick.size) return;
      detachOverlays(v);
      Object.assign(v, { data: null, overlays: {}, visible: {}, picking: false });
      Object.assign(restrUi, { open: {}, okOpen: false, year: 0, pal: false, per: '', alert: '', allAlerts: false });
      state.overlays = v.overlays;
      state.visible = v.visible;
      restrBadge();
      loadLazy('restr');
    });
  };
  const renderRestrLoading = () => {
    const rows = $('[data-aa-rows]');
    const list = RESTR_BASES.filter((b) => restrPick.has(b.key));
    rows.innerHTML = `<div class="aa-pk-head"><div><h3>Consultando as bases</h3><p>${list.length === 1 ? '1 base' : `${list.length} bases`} · leva alguns segundos</p></div></div><div class="aa-prog" aria-hidden="true"><i></i></div>`
      + `<div style="margin-top:8px" role="status" aria-live="polite">${list.map((b) => `<div class="aa-ldr"><span class="s run" aria-hidden="true"></span>${esc(b.name)}</div>`).join('')}</div>`;
  };
  // Toque no mapa sobre uma mancha do PRODES: mostra o ano (lê o pixel da camada de cada ano).
  const OLD_PRODES = '#8C9690';
  const prodesSamplers = {};
  const fmtHa = (n) => `${Number(n).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 })} ha`;
  const loadSamplers = (data) => {
    Object.keys(prodesSamplers).forEach((k) => delete prodesSamplers[k]);
    (data.overlays || []).filter((o) => o.key.startsWith('prodes:')).forEach((o) => {
      const img = new Image();
      img.onload = () => {
        const cv = document.createElement('canvas');
        cv.width = img.naturalWidth;
        cv.height = img.naturalHeight;
        const ctx = cv.getContext('2d', { willReadFrequently: true });
        ctx.drawImage(img, 0, 0);
        prodesSamplers[o.key] = { ctx, w: cv.width, h: cv.height };
        if (prodesColor && views.restr.data === data) applyProdesColor();
      };
      img.src = o.image;
    });
  };
  const prodesAt = (latlng) => {
    const v = views.restr;
    const d = v.data;
    if (!d || !d.overlay_bounds) return null;
    const [[south, west], [north, east]] = d.overlay_bounds;
    const a = map.latLngToContainerPoint([north, west]);
    const b = map.latLngToContainerPoint([south, east]);
    const p = map.latLngToContainerPoint(latlng);
    const fx = (p.x - a.x) / (b.x - a.x);
    const fy = (p.y - a.y) / (b.y - a.y);
    if (fx < 0 || fx >= 1 || fy < 0 || fy >= 1) return null;
    const keys = Object.keys(prodesSamplers).filter((k) => v.visible[k] !== false).sort((x, y) => (x < y ? 1 : -1));
    for (const k of keys) {
      const sm = prodesSamplers[k];
      for (const [dx, dy] of [[0, 0], [1, 0], [-1, 0], [0, 1], [0, -1]]) {
        const x = Math.min(sm.w - 1, Math.max(0, Math.floor(fx * sm.w) + dx));
        const y = Math.min(sm.h - 1, Math.max(0, Math.floor(fy * sm.h) + dy));
        if (sm.ctx.getImageData(x, y, 1, 1).data[3] > 0) return k;
      }
    }
    return null;
  };
  map.on('click', (e) => {
    if (tab !== 'restr' || state.draw || ms.on || (typeof fx !== 'undefined' && fx.on)) return;
    const key = prodesAt(e.latlng);
    if (!key) return;
    const c = views.restr.data.checks.find((x) => x.key === 'prodes');
    let html;
    if (key === 'prodes:antigo') {
      const yrs = c.before_years ? (c.before_years[0] === c.before_years[1] ? c.before_years[0] : c.before_years.join(' a ')) : 'até 2008';
      html = `<b>Desmatamento antigo · ${esc(yrs)}</b><br>Antes do marco de 22/07/2008 do Código Florestal.<br>${esc(fmtHa(c.before_ha))} no imóvel (todos os anos antigos)`;
    } else {
      const it = c.items.find((i) => i.layer === key);
      if (!it) return;
      html = `<b>${esc(it.title)}</b><br>${esc(it.subtitle)}<br>${esc(it.hectares_label)} no imóvel neste ano`;
    }
    L.popup({ className: 'aa-pop', maxWidth: 260 }).setLatLng(e.latlng).setContent(html).openOn(map);
  });

  // Cor do desmatamento: por ano (padrão) ou uma cor só, escolhida pelo usuário (fica guardada).
  const PRODES_SWATCHES = [['#B42318', 'Vermelho'], ['#E8892E', 'Laranja'], ['#F2C230', 'Amarelo'], ['#C2185B', 'Rosa'], ['#7B3FA0', 'Roxo'], ['#1F5FA8', 'Azul']];
  let prodesColor = (() => { try { return localStorage.getItem('aa-prodes-cor') || ''; } catch { return ''; } })();
  if (prodesColor && !PRODES_SWATCHES.some(([h]) => h === prodesColor)) prodesColor = '';
  const recolorCache = {};
  const recolored = (key, hex) => {
    const sm = prodesSamplers[key];
    if (!sm) return null;
    const id = `${key}|${hex}`;
    if (recolorCache[id]) return recolorCache[id];
    const img = sm.ctx.getImageData(0, 0, sm.w, sm.h);
    const [r, g, b] = [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16));
    for (let i = 0; i < img.data.length; i += 4) { img.data[i] = r; img.data[i + 1] = g; img.data[i + 2] = b; }
    const cv = document.createElement('canvas');
    cv.width = sm.w;
    cv.height = sm.h;
    cv.getContext('2d').putImageData(img, 0, 0);
    recolorCache[id] = cv.toDataURL('image/png');
    return recolorCache[id];
  };
  const prodesYearKeys = (d) => (d?.overlays || []).filter((o) => o.key.startsWith('prodes:') && o.key !== 'prodes:antigo');
  const applyProdesColor = () => {
    const v = views.restr;
    prodesYearKeys(v.data).forEach((o) => {
      const layer = v.overlays[o.key];
      if (!layer) return;
      layer.setUrl(prodesColor ? (recolored(o.key, prodesColor) || o.image) : o.image);
    });
  };
  const setProdesColor = (hex) => {
    prodesColor = hex;
    try { localStorage.setItem('aa-prodes-cor', hex); } catch { /* segue */ }
    applyProdesColor();
    if (tab === 'restr' && views.restr.data) { renderRows(views.restr); prodesFocus(); }
  };

  const restrAgain = () => {
    const v = views.restr;
    closePop();
    v.picking = true;
    showTab('restr');
  };
  const restrBadge = () => {
    const b = $('[data-aa-restr-bdg]');
    const d = views.restr.data;
    const n = d ? d.counts.block + d.counts.warn : 0;
    b.hidden = !n;
    b.textContent = n ? String(n) : '';
    b.classList.toggle('is-block', !!(d && d.counts.block));
    const chip = $('[data-aa-bioma]');
    chip.hidden = !(d && d.bioma);
    $('[data-aa-bioma-tx]').textContent = d && d.bioma ? d.bioma : '';
    $('[data-aa-bioma-m]').textContent = d && d.bioma ? ` · ${d.bioma}` : '';
  };
  const prodesFocus = () => {
    const v = views.restr;
    Object.entries(v.overlays).forEach(([k, layer]) => {
      if (!k.startsWith('prodes:') || k === 'prodes:antigo' || !map.hasLayer(layer)) return;
      const y = Number(k.slice(7));
      const on = v.visible[k] !== false;
      const c = v.data.checks.find((x) => x.key === 'prodes');
      const far = restrUi.year ? restrUi.year !== y : (c && c.credit_ha > 0 && c.mid_ha > 0 && (prodesPer(c) === 'new') !== (y >= CREDIT_YEAR));
      layer.setOpacity(on ? state.opacity * (far ? 0.25 : 1) : 0);
    });
  };
  // Alertas do MapBiomas: contorno de verdade por cima do PRODES (a imagem da camada só serve para o laudo em PDF).
  const alertLayer = (item, outside) => {
    const layer = L.geoJSON({ type: 'Feature', properties: {}, geometry: item.geometry }, {
      interactive: false,
      style: outside ? { color: '#DCE3DA', weight: 2, dashArray: '6 4', fill: false } : { color: '#7DB8F5', weight: 2.5, fillColor: '#1F5FA8', fillOpacity: 0.28 },
    });
    layer.eachLayer((l) => l.bindTooltip(item.code, { permanent: true, direction: 'center', className: `aa-alr-tt${outside ? ' is-out' : ''}`, interactive: false }));
    layer.setOpacity = (o) => {
      layer.setStyle({ opacity: o ? 1 : 0, fillOpacity: outside || !o ? 0 : 0.28, weight: restrUi.alert === item.code ? 5 : 2.5 });
      layer.eachLayer((l) => { if (l.getTooltip()) l.getTooltip().setOpacity(o ? 1 : 0); });
    };
    return layer;
  };
  const loadAlertLayers = (v, data) => {
    const c = data.checks.find((x) => x.key === 'mapbiomas');
    if (!c) return;
    c.items.forEach((i) => { v.overlays[i.layer] = alertLayer(i, false); v.visible[i.layer] = true; });
    if (c.items.length) (c.outside || []).forEach((o) => { const k = `mapbiomas:fora-${o.code}`; v.overlays[k] = alertLayer(o, true); v.visible[k] = true; });
  };
  const alertsFocus = () => {
    const v = views.restr;
    Object.entries(v.overlays).forEach(([k, layer]) => { if (k.startsWith('mapbiomas:')) layer.setOpacity(v.visible[k] !== false ? state.opacity : 0); });
  };
  const shareOf = (ha) => {
    const total = state.result ? state.result.area_ha : 0;
    return total ? `${(ha / total * 100).toLocaleString('pt-BR', { minimumFractionDigits: 1, maximumFractionDigits: 1 })}% da área` : '';
  };
  const restrCard = (v, c) => {
    const isProdes = c.key === 'prodes';
    const card = document.createElement('div');
    card.className = `aa-rc is-${c.status}`;
    const open = restrUi.open[c.key] !== false;
    const keys = Object.keys(v.overlays).filter((k) => (k === c.key || k.startsWith(`${c.key}:`)) && k !== 'prodes:antigo');
    const isAlerts = c.key === 'mapbiomas';
    const split = isProdes && c.credit_ha !== undefined;
    const title = split ? 'Desmatamento' : (isProdes ? 'Desmatamento após 2008' : c.name);
    const sub = split ? `PRODES · ${c.credit_ha > 0 ? `${fmtHa(c.credit_ha)} após 31/07/2019` : 'nada após 31/07/2019'}`
      : isAlerts ? `${c.items.length === 1 ? '1 alerta' : `${c.items.length} alertas`} no imóvel · ${fmtHa(c.hectares)}`
      : (isProdes ? `PRODES · ${c.items.length === 1 ? '1 ano' : `${c.items.length} anos`} com registro` : c.detail);
    const ha = c.hectares > 0 ? `${esc(fmtHa(c.hectares))}<small>${esc(shareOf(c.hectares))}</small>` : `<small style="font-size:12px">${esc(c.tag)}</small>`;
    card.innerHTML = `<div class="aa-rc-h"><span class="dt" style="background:${STATUS[c.status] || STATUS.error}"></span><div class="t"><b>${esc(title)}</b><small>${esc(sub)}</small></div>${split || isAlerts ? '' : `<div class="ha">${ha}</div>`}</div>`;
    const head = card.firstChild;
    if (keys.length) {
      const eye = document.createElement('button');
      eye.type = 'button';
      eye.className = 'aa-ib';
      const on = v.visible[keys[0]] !== false;
      eye.setAttribute('aria-pressed', String(on));
      eye.setAttribute('aria-label', `${on ? 'Esconder' : 'Mostrar'} ${title.toLowerCase()} no mapa`);
      eye.innerHTML = on ? IC.eye : IC.eyeOff;
      eye.addEventListener('click', () => {
        const now = eye.getAttribute('aria-pressed') !== 'true';
        [...keys, ...(isProdes ? ['prodes:antigo'] : [])].forEach((k) => { if (!v.overlays[k]) return; v.visible[k] = now; v.overlays[k].setOpacity(now ? state.opacity : 0); });
        if (isProdes && now) prodesFocus();
        if (isAlerts && now) alertsFocus();
        if (!now) map.closePopup();
        eye.setAttribute('aria-pressed', String(now));
        eye.setAttribute('aria-label', `${now ? 'Esconder' : 'Mostrar'} ${title.toLowerCase()} no mapa`);
        eye.innerHTML = now ? IC.eye : IC.eyeOff;
      });
      head.appendChild(eye);
    }
    const cv = document.createElement('button');
    cv.type = 'button';
    cv.className = 'aa-ib is-cv';
    cv.setAttribute('aria-expanded', String(open));
    cv.setAttribute('aria-label', open ? `Recolher ${title.toLowerCase()}` : `Abrir ${title.toLowerCase()}`);
    cv.innerHTML = IC.chev;
    cv.addEventListener('click', () => { restrUi.open[c.key] = !open; if (open && isProdes) restrUi.pal = false; renderRestr(v); });
    head.appendChild(cv);
    if (!open) return card;
    const body = document.createElement('div');
    body.className = 'aa-rc-b';
    if (isProdes && c.items.length) {
      const data = Object.fromEntries(c.items.map((i) => [i.year, i]));
      const years = c.items.map((i) => i.year);
      const lo = Math.min(2009, ...years), hi = Math.max(...years);
      const max = Math.max(...c.items.map((i) => i.hectares));
      const colorOf = (y) => (prodesColor || data[y].color);
      const both = c.credit_ha > 0 && c.mid_ha > 0;
      const per = prodesPer(c);
      let bars = '';
      for (let y = lo; y <= hi; y += 1) {
        const it = data[y];
        if (!it) { bars += `<button type="button" class="aa-bar e" style="height:3px" disabled aria-label="${y}: sem registro" title="${y}: sem registro"></button>`; continue; }
        const cls = restrUi.year === y ? 'on' : (restrUi.year || (both && (per === 'new') !== (y >= CREDIT_YEAR)) ? 'dim' : '');
        bars += `<button type="button" class="aa-bar ${cls}" data-y="${y}" style="height:${Math.max(5, it.hectares / max * 52)}px;background:${esc(colorOf(y))}" aria-pressed="${restrUi.year === y}" aria-label="${y}: ${esc(it.hectares_label)}" title="${y}: ${esc(it.hectares_label)}"></button>`;
      }
      const span = hi - lo;
      const ticks = [lo, lo + Math.round(span / 4), lo + Math.round(span / 2), lo + Math.round(span * 3 / 4), hi].filter((y, i, a) => a.indexOf(y) === i);
      const sel = restrUi.year && data[restrUi.year];
      const line = sel
        ? `<i style="background:${esc(colorOf(restrUi.year))}"></i><b>${restrUi.year}</b><span>ago/${restrUi.year - 1} a jul/${restrUi.year}</span><em>${esc(sel.hectares_label)}</em>`
        : `<i style="background:${esc(prodesColor || '#D18A00')}"></i><b>${!split ? 'Todos os anos' : per === 'new' ? 'Após 31/07/2019' : '2009 a jul/2019'}</b><span>toque numa barra</span><em>${esc(fmtHa(!split ? c.hectares : per === 'new' ? c.credit_ha : c.mid_ha))}</em>`;
      const half = (key, label, value, hint) => `<button type="button" class="aa-spl-b is-${key}" data-per="${key}" aria-pressed="${per === key}"><small>${label}</small><b>${esc(fmtHa(value))}</b><em>${hint}</em></button>`;
      const splitBox = split ? `<div class="aa-spl" role="group" aria-label="Período do desmatamento">${half('new', 'Após 31/07/2019', c.credit_ha, c.credit_ha > 0 ? 'Conta para o crédito rural' : 'Nada encontrado')}${half('mid', 'De 2009 a jul/2019', c.mid_ha, 'Após o marco de 2008')}</div>` : '';
      // Linha da data de corte, entre a barra de 2019 e a de 2020.
      const cutAt = (CREDIT_YEAR - lo) / (hi - lo + 1) * 100;
      const cut = split && hi >= CREDIT_YEAR && lo < CREDIT_YEAR ? `<span class="aa-cut${cutAt > 78 ? ' is-end' : ''}" style="left:${cutAt}%" aria-hidden="true"><span>31/07/2019</span></span>` : '';
      const old = c.before_ha > 0 ? `<span class="aa-pf-old"><i></i>Até 2008: <b>${esc(fmtHa(c.before_ha))}</b> · referência</span>` : '<span></span>';
      const dotBg = prodesColor || 'conic-gradient(#F6D06A,#E8892E,#A32B12,#F6D06A)';
      body.innerHTML = `${splitBox}<div class="aa-chw${cut ? ' has-cut' : ''}"><div class="aa-ch" role="group" aria-label="Hectares desmatados por ano">${bars}</div>${cut}</div><div class="aa-ax">${ticks.map((y) => `<span>${y}</span>`).join('')}</div>`
        + `<div class="aa-yl">${line}</div>`
        + `<div class="aa-pf">${old}<button type="button" class="aa-pal" aria-expanded="false" aria-haspopup="dialog"><span class="aa-pal-d" style="background:${dotBg}" aria-hidden="true"></span>Cores${IC.chev.replace('width="16" height="16"', 'width="12" height="12"')}</button>`
        + `<div class="aa-pop aa-pal-pop" role="dialog" aria-label="Cores do desmatamento no mapa" hidden><div class="aa-ey">Cores no mapa</div><div class="aa-seg" role="radiogroup" aria-label="Cores do desmatamento"><button type="button" role="radio" aria-checked="${!prodesColor}" data-mode="ano">Por ano</button><button type="button" role="radio" aria-checked="${!!prodesColor}" data-mode="uma">Uma cor</button></div>`
        + (prodesColor ? `<div class="aa-sws" role="radiogroup" aria-label="Escolha a cor">${PRODES_SWATCHES.map(([hex, name]) => `<button type="button" role="radio" aria-checked="${hex === prodesColor}" aria-label="${name}" title="${name}" data-hex="${hex}" style="--c:${hex}"></button>`).join('')}</div>` : '')
        + '</div></div>'
        + `<div class="aa-rc-tip">${IC.tip}<span>${split ? esc(c.credit_note) : 'Peça a autorização de supressão (ASV) dessas áreas. Toque numa barra ou numa mancha no mapa para ver o ano.'}</span></div>`;
      body.querySelectorAll('.aa-bar[data-y]').forEach((b) => b.addEventListener('click', () => {
        const y = Number(b.dataset.y);
        restrUi.year = restrUi.year === y ? 0 : y;
        if (restrUi.year) restrUi.per = y >= CREDIT_YEAR ? 'new' : 'mid';
        prodesFocus();
        renderRestr(v);
        const again = $(`[data-aa-rows] .aa-bar[data-y="${y}"]`);
        if (again) again.focus({ preventScroll: true });
      }));
      body.querySelectorAll('[data-per]').forEach((b) => b.addEventListener('click', () => {
        Object.assign(restrUi, { per: b.dataset.per, year: 0 });
        prodesFocus();
        renderRestr(v);
        const again = $(`[data-aa-rows] [data-per="${restrUi.per}"]`);
        if (again) again.focus({ preventScroll: true });
      }));
      const pal = body.querySelector('.aa-pal');
      const pop = body.querySelector('.aa-pal-pop');
      pal.addEventListener('click', () => { openPop(pop, pal, () => { restrUi.pal = false; }); restrUi.pal = !pop.hidden; });
      pop.querySelectorAll('[data-mode]').forEach((b) => b.addEventListener('click', () => setProdesColor(b.dataset.mode === 'uma' ? (prodesColor || PRODES_SWATCHES[0][0]) : '')));
      pop.querySelectorAll('[data-hex]').forEach((b) => b.addEventListener('click', () => setProdesColor(b.dataset.hex)));
      if (restrUi.pal) requestAnimationFrame(() => { openPop(pop, pal, () => { restrUi.pal = false; }); restrUi.pal = true; });
    } else if (isAlerts) {
      const cell = (k, t) => `<div><dt>${k}</dt><dd>${esc(t || '—')}</dd></div>`;
      const afterCut = (d) => { const m = /^(\d\d)\/(\d\d)\/(\d{4})$/.exec(d || ''); return m && `${m[3]}${m[2]}${m[1]}` > '20190731'; };
      const limit = restrUi.allAlerts ? c.items.length : 3;
      body.innerHTML = c.items.slice(0, limit).map((i) => `<div class="aa-alr"><div class="aa-alr-h"><i aria-hidden="true"></i><b>${esc(i.title)}</b>${afterCut(i.detected) ? '<span>Após 31/07/2019</span>' : ''}</div>`
        + `<dl>${cell('Dentro do imóvel', i.hectares_label)}${cell('Área total do alerta', i.total_label)}${cell('Detectado em', i.detected)}${cell('Autorização na base', i.authorized_label)}</dl>`
        + `<div class="aa-alr-b"><button type="button" class="aa-lb" data-alert="${esc(i.code)}" aria-pressed="${restrUi.alert === i.code}">${IC.pin}Ver no mapa</button><a class="aa-lb" href="${esc(i.url)}" target="_blank" rel="noopener">${IC.ext}Abrir laudo</a></div></div>`).join('')
        + (c.items.length > limit ? `<button type="button" class="aa-lnk" data-more-alerts>Ver mais ${c.items.length - limit}</button>` : '')
        + ((c.outside || []).length ? `<div class="aa-out"><i aria-hidden="true"></i><span>${c.outside.map((o) => `<a href="${esc(o.url)}" target="_blank" rel="noopener">${esc(o.code)}</a>`).join(', ')} ${c.outside.length === 1 ? 'fica' : 'ficam'} na divisa, fora deste imóvel.</span></div>` : '')
        + `<div class="aa-rc-tip">${IC.tip}<span>${esc(c.note)}</span></div>`
        + `<p class="aa-cred">Fonte: <a href="https://alerta.mapbiomas.org" target="_blank" rel="noopener">MapBiomas Alerta</a> · <a href="https://creativecommons.org/licenses/by/4.0/deed.pt-br" target="_blank" rel="noopener">CC BY 4.0</a>${c.consulted_at ? ` · consulta de ${new Date(c.consulted_at).toLocaleDateString('pt-BR')}` : ''}. Detecção não é a data exata do desmatamento.</p>`;
      const more = body.querySelector('[data-more-alerts]');
      if (more) more.addEventListener('click', () => { restrUi.allAlerts = true; renderRestr(v); });
      body.querySelectorAll('[data-alert]').forEach((b) => b.addEventListener('click', () => {
        const code = b.dataset.alert;
        restrUi.alert = restrUi.alert === code ? '' : code;
        keys.forEach((k) => { v.visible[k] = true; });
        alertsFocus();
        const layer = v.overlays[`mapbiomas:${code}`];
        if (restrUi.alert && layer) map.fitBounds(layer.getBounds(), { ...padding('result'), maxZoom: 17 });
        renderRestr(v);
        const again = $(`[data-aa-rows] [data-alert="${code}"]`);
        if (again) again.focus({ preventScroll: true });
      }));
    } else {
      const shown = c.items.slice(0, 5);
      const list = shown.map((i) => `<li><span>${esc(i.title)}${i.subtitle ? ` <em>${esc(i.subtitle)}</em>` : ''}</span><b>${esc(i.hectares_label)}</b></li>`).join('')
        + (c.items.length > shown.length ? `<li><span><em>e mais ${c.items.length - shown.length}</em></span></li>` : '');
      body.innerHTML = (list ? `<ul class="aa-rc-items">${list}</ul>` : '') + `<div class="aa-rc-tip">${IC.tip}<span>${esc(c.summary)}</span></div>`;
    }
    card.appendChild(body);
    return card;
  };
  const basesLabel = (k) => (k === 1 ? '1 base' : `${k} bases`);
  // Consulta de novo só as bases que não responderam; as outras respostas continuam na tela.
  const restrRetry = async () => {
    const v = views.restr;
    const before = v.data;
    const perimeter = state.perimeter;
    if (!before || !perimeter || restrUi.retry === before) return;
    const keys = before.checks.filter((c) => c.status === 'error').map((c) => c.key);
    // O aviso de área repetida compara PRODES e MapBiomas: se um dos dois faltou, consulta o par junto.
    const pair = ['prodes', 'mapbiomas'];
    if (pair.some((k) => keys.includes(k))) pair.forEach((k) => { if (!keys.includes(k) && before.checks.some((c) => c.key === k)) keys.push(k); });
    const shown = () => views.restr.data === v.data && tab === 'restr' && !v.picking && !v.loading;
    const redraw = () => {
      if (!shown()) return;
      const focused = !!(document.activeElement && document.activeElement.matches('[data-rs-retry]'));
      renderRestr(v);
      const b = $('[data-aa-rows] [data-rs-retry]');
      if (focused && b) b.focus({ preventScroll: true });
    };
    restrUi.retry = before;
    redraw();
    let fresh;
    try {
      fresh = await post(LAZY.restr.url, { geometry: JSON.stringify(perimeter.geometry), bases: keys.join(','), car: perimeter.car_number || '', junta: '1' });
    } catch (e) {
      if (v.data !== before) return; // trocou de área ou de bases enquanto esperava
      restrUi.retry = null;
      redraw();
      toast(e.message);
      return;
    }
    if (v.data !== before) return;
    restrUi.retry = null;
    // Resposta boa nunca é trocada por uma falha da nova consulta.
    const got = new Map(fresh.checks.filter((c) => c.status !== 'error').map((c) => [c.key, c]));
    const isNew = (o) => got.has(o.key.split(':')[0]);
    const checks = before.checks.map((c) => got.get(c.key) || c);
    const count = (st) => checks.filter((c) => c.status === st).length;
    const merged = {
      ...before, ...fresh, checks, selected: checks.map((c) => c.key), bioma: before.bioma || fresh.bioma,
      overlays: before.overlays.filter((o) => !isNew(o)).concat(fresh.overlays.filter(isNew)), counts: { block: count('block'), warn: count('warn'), error: count('error'), ok: count('ok') },
    };
    const hidden = Object.keys(v.visible).filter((k) => v.visible[k] === false);
    loadView('restr', merged);
    hidden.forEach((k) => { if (k in v.visible) v.visible[k] = false; });
    loadSamplers(merged);
    restrBadge();
    const left = merged.counts.error;
    if (tab === 'restr' && !v.picking) {
      const top = $('[data-aa-body]').scrollTop;
      showTab('restr');
      $('[data-aa-body]').scrollTop = top;
      const b = $('[data-aa-rows] [data-rs-retry]');
      if (b) b.focus({ preventScroll: true });
    }
    toast(left ? `${left === 1 ? '1 base ainda não respondeu' : `${left} bases ainda não responderam`}. Tente de novo em alguns minutos.` : 'Todas as bases responderam.', left ? '' : 'ok');
  };
  const restrWhen = (data) => {
    const d = new Date(data.consulted_at || '');
    return Number.isNaN(d.getTime()) ? null : d;
  };
  // Embargos e desmatamento mudam a qualquer dia: consulta de novo as mesmas bases e só troca quando a resposta chega.
  const restrFresh = async () => {
    const v = views.restr;
    const before = v.data;
    const perimeter = state.perimeter;
    if (!before || !perimeter || restrUi.fresh || restrUi.retry === before) return;
    const shown = () => { if (tab === 'restr' && !v.picking && v.data) renderRestr(v); };
    restrUi.fresh = before;
    shown();
    let data = null;
    try {
      data = await post(LAZY.restr.url, { geometry: JSON.stringify(perimeter.geometry), bases: before.checks.map((c) => c.key).join(','), car: perimeter.car_number || '' });
      if (v.data === before && !(data.counts.ok + data.counts.warn + data.counts.block)) { data = null; toast('As bases não responderam agora. A consulta anterior continua aqui.'); }
    } catch (e) { if (v.data === before) toast(e.message); }
    restrUi.fresh = null;
    if (v.data !== before) return;
    if (!data) { shown(); return; }
    loadView('restr', data);
    loadSamplers(data);
    restrBadge();
    if (tab === 'restr') showTab('restr');
    toast('Restrições consultadas de novo.', 'ok');
  };
  // Registro do imóvel no INCRA: fica no fim da aba e não entra na contagem das restrições.
  const sigef = window.SisgeoSigef ? window.SisgeoSigef.criar({ post, copia: (t) => copyText(t), toast }) : null;
  const renderRestr = (v) => {
    const rows = $('[data-aa-rows]');
    const keepScroll = $('[data-aa-body]').scrollTop;
    closePop();
    rows.innerHTML = '';
    const n = v.data.counts;
    const checks = v.data.checks;
    const total = checks.length;
    let cls = 'is-ok';
    let icon = IC.ok;
    let title = total === 1 ? 'Nada consta na base consultada' : `Nada consta nas ${total} bases`;
    let sub = 'Nenhum embargo, área protegida ou desmatamento recente no perímetro.';
    if (n.block) {
      cls = 'is-block'; icon = IC.block;
      title = n.block === 1 ? '1 restrição que impede' : `${n.block} restrições que impedem`;
      sub = checks.filter((c) => c.status === 'block').map((c) => (c.hectares > 0 ? `${c.name} em ${fmtHa(c.hectares)}` : c.name)).join(' · ') + '.';
    } else if (n.warn) {
      cls = 'is-warn'; icon = IC.warn;
      title = n.warn === 1 ? '1 ponto para verificar' : `${n.warn} pontos para verificar`;
      sub = n.error ? 'Nenhum impedimento nas bases que responderam.' : 'Nenhum impedimento. Confira os pontos abaixo antes de levar ao banco.';
    } else if (n.error && !n.ok) {
      cls = 'is-warn'; icon = IC.warn;
      title = total === 1 ? 'A base não respondeu' : 'As bases não responderam';
      sub = 'Ainda não dá para dizer se há restrição. Consulte de novo em alguns minutos.';
    } else if (n.error) {
      // Sem todas as respostas, nunca mostra o "Nada consta" verde.
      cls = 'is-warn'; icon = IC.warn;
      title = `Nada consta em ${n.ok} de ${total} bases`;
      sub = `Falta a resposta de ${basesLabel(n.error)}. Consulte de novo antes de levar ao banco.`;
    }
    if (n.error && (n.block || n.warn)) sub += ` Ainda falta a resposta de ${basesLabel(n.error)}.`;
    const cnt = [[n.block, 'impede', '#B42318'], [n.warn, 'verificar', '#D18A00'], [n.ok, 'nada consta', '#1F7A3A']]
      .concat(n.error ? [[n.error, 'sem resposta', '#9AA39C']] : [])
      .map(([k, t, c]) => `<span><i style="background:${c}"></i><strong>${k}</strong>${t}</span>`).join('');
    rows.insertAdjacentHTML('beforeend', `<div class="aa-vd ${cls}" role="status"><span class="ic">${icon}</span><div class="tx"><b>${esc(title)}</b><small>${esc(sub)}</small></div><div class="cnt">${cnt}</div></div>`);
    const when = restrWhen(v.data);
    const asking = restrUi.fresh === v.data;
    if (when) {
      rows.insertAdjacentHTML('beforeend', `<div class="aa-when is-restr"><span>Consultado em ${when.toLocaleDateString('pt-BR')} às ${when.toLocaleTimeString('pt-BR', { hour: '2-digit', minute: '2-digit' })}</span>`
        + `<button type="button" class="aa-lnk" data-rs-fresh aria-disabled="${asking}">${asking ? '<span class="aa-spin" aria-hidden="true"></span>Consultando…' : `${IC.redo}Consultar de novo`}</button></div>`);
      rows.querySelector('[data-rs-fresh]').addEventListener('click', restrFresh);
    }
    const section = (label, list) => {
      if (!list.length) return;
      rows.insertAdjacentHTML('beforeend', `<div class="aa-sec">${label}<span>${list.length}</span></div>`);
      list.forEach((c) => rows.appendChild(restrCard(v, c)));
    };
    section('Impede', checks.filter((c) => c.status === 'block'));
    section('Para verificar', checks.filter((c) => c.status === 'warn'));
    const errs = checks.filter((c) => c.status === 'error');
    if (errs.length) {
      rows.insertAdjacentHTML('beforeend', `<div class="aa-sec">Sem resposta<span>${errs.length}</span></div>`);
      const busyNow = restrUi.retry === v.data;
      const names = errs.map((c) => c.name).join(', ');
      const card = document.createElement('div');
      card.className = 'aa-nr';
      card.innerHTML = `<b>${esc(errs.length === 1 ? names : `${errs.length} bases sem resposta`)}</b>`
        + `<small role="status">${busyNow ? `Aguardando a resposta ${errs.length === 1 ? 'da base' : 'das bases'}…` : esc(errs.length === 1 ? 'Esta base não respondeu agora.' : errs.length === total && total > 3 ? 'Embargos, áreas protegidas e desmatamento.' : `${names}.`)}</small>`
        + `<button type="button" class="aa-nr-btn" data-rs-retry aria-disabled="${busyNow}">${busyNow ? '<span class="aa-spin" aria-hidden="true"></span>Consultando…' : `${IC.redo}Consultar de novo`}</button>`;
      card.querySelector('[data-rs-retry]').addEventListener('click', restrRetry);
      rows.appendChild(card);
    }
    const oks = checks.filter((c) => c.status === 'ok');
    if (oks.length) {
      rows.insertAdjacentHTML('beforeend', `<div class="aa-sec">Nada consta<span>${oks.length}</span></div>`);
      const wrap = document.createElement('div');
      wrap.innerHTML = `<button type="button" class="aa-acc" aria-expanded="${restrUi.okOpen}"><span class="ck">${IC.check}</span>${oks.length === 1 ? '1 base com Nada Consta' : `${oks.length} bases com Nada Consta`}<span class="cv">${IC.chev}</span></button>`
        + (restrUi.okOpen ? `<div class="aa-okl">${oks.map((c) => `<span>${IC.check}${esc(c.name.replace(' (PRODES)', ''))}</span>`).join('')}</div>` : '');
      wrap.firstChild.addEventListener('click', () => { restrUi.okOpen = !restrUi.okOpen; renderRestr(v); const b = $('[data-aa-rows] .aa-acc'); if (b) b.focus({ preventScroll: true }); });
      rows.appendChild(wrap);
    }
    if (sigef && state.perimeter) sigef.mostra(rows.appendChild(document.createElement('div')), state.perimeter.geometry);
    $('[data-aa-body]').scrollTop = keepScroll;
  };

  // Benfeitorias (Open Buildings): carregadas depois do uso do solo, aparecem como uma linha a mais na lista.
  const bf = { data: null, loading: false, error: '', layer: null, visible: true };
  const fmtM = (n) => `${Number(n).toLocaleString('pt-BR', { minimumFractionDigits: 1, maximumFractionDigits: 1 })} m`;
  const bfLayer = (data) => {
    const layer = L.geoJSON({ type: 'FeatureCollection', features: data.buildings }, {
      // Tocar na construção mostra tamanho, altura estimada e ano; o toque continua chegando ao mapa (desenho e correção).
      onEachFeature: (f, l) => {
        const q = f.properties || {};
        l.bindTooltip([`${fmtNum(q.m2 || 0)} m²`, q.height_m != null ? `altura estimada ${fmtM(q.height_m)}` : '', q.reference_year || ''].filter(Boolean).join(' · '), { className: 'aa-bf-tt', direction: 'top', sticky: true });
      },
      style: { color: '#FFFFFF', weight: 1, opacity: state.opacity, fillColor: data.color, fillOpacity: 0.95 * state.opacity },
    });
    layer.setOpacity = (o) => layer.setStyle({ opacity: o, fillOpacity: 0.95 * o });
    return layer;
  };
  const bfAttach = () => {
    const v = views.uso;
    if (!bf.layer || !v.data) return;
    [v, chk.draft].filter(Boolean).forEach((x) => { x.overlays.benfeitorias = bf.layer; x.visible.benfeitorias = bf.visible; });
    if (tab === 'uso') { bf.layer.setOpacity(bf.visible ? state.opacity : 0); bf.layer.addTo(map); if (state.shape) state.shape.bringToFront(); }
  };
  const bfRow = () => {
    const wrap = document.createElement('div');
    wrap.innerHTML = '<div class="aa-sec">Benfeitorias<span>Google Open Buildings</span></div>';
    if (bf.loading) {
      wrap.insertAdjacentHTML('beforeend', '<div class="aa-lr is-static"><span class="sw" style="background:#E4572E"></span><span class="n">Procurando construções…<small>Leva alguns segundos</small></span><span class="aa-spin aa-bf-spin" aria-hidden="true"></span><span></span></div>');
      return wrap;
    }
    if (bf.error) {
      wrap.insertAdjacentHTML('beforeend', '<div class="aa-lr is-static" style="grid-template-columns:14px minmax(0,1fr) auto"><span class="sw" style="background:#E4572E"></span><span class="n">Não deu para buscar<small data-e></small></span><button type="button" class="aa-bf-retry">Tentar de novo</button></div>');
      wrap.querySelector('[data-e]').textContent = bf.error;
      wrap.querySelector('button').addEventListener('click', loadBuildings);
      return wrap;
    }
    const d = bf.data;
    if (!d) return null;
    if (!d.count) {
      wrap.insertAdjacentHTML('beforeend', '<div class="aa-lr is-static"><span class="sw" style="background:#E4572E"></span><span class="n">Nenhuma construção<small>Nada encontrado no satélite</small></span><span class="v">—</span><span></span></div>');
      return wrap;
    }
    const row = document.createElement('button');
    row.type = 'button';
    row.className = 'aa-lr';
    row.setAttribute('aria-pressed', String(bf.visible));
    row.title = 'Mostrar ou esconder no mapa';
    row.innerHTML = '<span class="sw" style="background:#E4572E"></span><span class="n"><span data-c></span><small>Vistas do satélite · confira no mapa</small></span><span class="v" data-h></span><span class="p" data-p></span>';
    row.querySelector('[data-c]').textContent = d.count_label;
    row.querySelector('[data-h]').textContent = d.area_label;
    row.querySelector('[data-p]').textContent = '';
    row.addEventListener('click', () => {
      bf.visible = !bf.visible;
      [views.uso, chk.draft].filter(Boolean).forEach((x) => { x.visible.benfeitorias = bf.visible; });
      if (bf.layer) bf.layer.setOpacity(bf.visible ? state.opacity : 0);
      row.setAttribute('aria-pressed', String(bf.visible));
    });
    wrap.appendChild(row);
    const sizes = document.createElement('div');
    sizes.className = 'aa-bf-sizes';
    sizes.innerHTML = d.sizes.filter((z) => z.count).map((z) => `<span>${esc(z.name)}<b>${z.count} · ${esc(z.area_label)}</b></span>`).join('');
    wrap.appendChild(sizes);
    const hs = d.height_summary || {};
    const extra = [hs.measured_count ? ['Altura estimada', `média ${fmtM(hs.mean_m)} · máxima ${fmtM(hs.max_m)}`] : null, d.reference_year ? ['Ano de referência', d.reference_year] : null].filter(Boolean);
    sizes.insertAdjacentHTML('beforeend', extra.map(([n, val]) => `<span>${n}<b>${esc(val)}</b></span>`).join(''));
    if (hs.measured_count && hs.note) sizes.title = hs.note;
    return wrap;
  };
  const bfTake = (data) => {
    bf.data = data;
    bf.layer = data.count ? bfLayer(data) : null;
    bfAttach();
  };
  async function loadBuildings() {
    if (!state.perimeter || bf.loading) return;
    const perimeter = state.perimeter;
    Object.assign(bf, { loading: true, error: '' });
    if (tab === 'uso' && views.uso.data) { renderRows(usoView()); usoFoot(); }
    try {
      const data = await post('/sisgeo/benfeitorias', { geometry: JSON.stringify(perimeter.geometry) });
      if (state.perimeter !== perimeter) return;
      bfTake(data);
    } catch (e) {
      if (state.perimeter !== perimeter) return;
      bf.error = e.message;
    } finally {
      if (state.perimeter === perimeter) bf.loading = false;
    }
    if (tab === 'uso' && views.uso.data) { renderRows(usoView()); usoFoot(); }
  }
  const bfReset = () => {
    if (bf.layer) map.removeLayer(bf.layer);
    Object.assign(bf, { data: null, loading: false, error: '', layer: null, visible: true });
  };

  // Clima: médias de 30 anos, gráfico por mês (chuva × evapotranspiração ou temperatura).
  const climaUi = { view: 'chuva', month: -1 };
  const renderClima = (v) => {
    const d = v.data;
    const rows = $('[data-aa-rows]');
    const ms = d.months;
    if (climaUi.month < 0) climaUi.month = ms.reduce((a, m, i) => (m.deficit > ms[a].deficit ? i : a), 0);
    const k = climaUi.month;
    const H = 120;
    const top = Math.max(...ms.map((m) => Math.max(m.rain, m.pet, m.rain + m.deficit))) * 1.05 || 1;
    const t0 = Math.floor(Math.min(...ms.map((m) => m.tmin)) - 2);
    const t1 = Math.ceil(Math.max(...ms.map((m) => m.tmax)) + 2);
    const px = (val, lo, hi) => `${Math.max(0, (val - lo) / (hi - lo) * H)}px`;
    const f1 = (n) => Number(n).toLocaleString('pt-BR', { minimumFractionDigits: 1, maximumFractionDigits: 1 });
    const s = d.summary;
    const chuva = climaUi.view === 'chuva';
    const bars = ms.map((m, i) => {
      const inner = chuva
        ? `<span class="aa-cl-d" style="bottom:${px(m.rain, 0, top)};height:${px(m.deficit, 0, top)}"></span><span class="aa-cl-r" style="height:${px(m.rain, 0, top)}"></span><span class="aa-cl-e" style="bottom:${px(m.pet, 0, top)}"></span>`
        : `<span class="aa-cl-t" style="bottom:${px(m.tmin, t0, t1)};height:${px(m.tmax - m.tmin, 0, t1 - t0)}"></span><span class="aa-cl-tm" style="bottom:${px(m.tmean, t0, t1)}"></span>`;
      const lbl = chuva ? `${m.name}: chuva ${m.rain} mm, evapotranspiração ${m.pet} mm` : `${m.name}: ${f1(m.tmin)} a ${f1(m.tmax)} °C`;
      return `<button type="button" class="aa-cl-m" data-m="${i}" aria-pressed="${i === k}" aria-label="${esc(lbl)}" title="${esc(lbl)}">${inner}</button>`;
    }).join('');
    const sel = ms[k];
    const selSub = chuva
      ? `chuva ${sel.rain} mm · evaporação ${sel.pet} mm · ${sel.deficit ? `faltam ${sel.deficit} mm` : 'sobra água'}`
      : `mínima ${f1(sel.tmin)} °C · média ${f1(sel.tmean)} °C · máxima ${f1(sel.tmax)} °C`;
    const row = (c, n, sub, val) => `<div class="aa-lr is-static"><span class="sw" style="background:${c}"></span><span class="n">${esc(n)}<small>${esc(sub)}</small></span><span class="v">${esc(val)}</span><span class="p"></span></div>`;
    const plural = (n) => `${n} ${n === 1 ? 'mês' : 'meses'}`;
    rows.innerHTML = `<div class="aa-chips"><span class="aa-chip">Média de ${esc(d.period)}</span><span class="aa-chip">${esc(s.type)}</span></div>`
      + `<div class="aa-cl-sum"><span><i style="background:#1F5FA8"></i>Chuva por ano<b>${esc(s.rain_label)}</b></span><span><i style="background:#D18A00"></i>Temperatura<b>${esc(s.temp_label)}</b></span><span><i style="background:#B42318"></i>Falta de água<b>${esc(s.deficit_label)}</b></span></div>`
      + `<div class="aa-seg aa-cl-seg" role="radiogroup" aria-label="O que ver no gráfico"><button type="button" role="radio" aria-checked="${chuva}" data-v="chuva">Chuva e evaporação</button><button type="button" role="radio" aria-checked="${!chuva}" data-v="temp">Temperatura</button></div>`
      + '<div class="aa-cl-card">'
      + (chuva
        ? '<div class="aa-cl-lg"><span><i style="background:#1F5FA8"></i>Chuva</span><span><i class="ln"></i>Evapotranspiração</span><span><i style="background:rgba(180,35,24,.14)"></i>Falta água</span></div>'
        : '<div class="aa-cl-lg"><span><i style="background:linear-gradient(#E8892E,#F6D06A)"></i>Mínima a máxima</span><span><i class="dt"></i>Média</span></div>')
      + `<div class="aa-cl-ch" role="group" aria-label="${chuva ? 'Chuva e evapotranspiração por mês' : 'Temperatura por mês'}">${bars}</div>`
      + `<div class="aa-cl-ax">${ms.map((m, i) => `<span class="${i === k ? 'on' : ''}">${esc(m.name[0])}</span>`).join('')}</div>`
      + `<div class="aa-cl-sel" aria-live="polite"><b>${esc(sel.name)}</b><span>${esc(selSub)}</span></div></div>`
      + '<div style="margin-top:6px">'
      + (d.wet.months ? row('#1F5FA8', 'Estação chuvosa', `${d.wet.label} · ${d.wet.share}% da chuva do ano`, plural(d.wet.months)) : '')
      + (d.dry.months ? row('#D18A00', 'Estação seca', `${d.dry.label} · menos de 60 mm por mês`, plural(d.dry.months)) : '')
      + row('#B42318', 'Mês mais quente', `${d.hottest.month} · máxima média`, d.hottest.label)
      + row('#5B8DBF', 'Mês mais frio', `${d.coldest.month} · mínima média`, d.coldest.label)
      + `</div><div class="aa-rc-tip" style="margin-top:6px">${IC.tip}<span></span></div>`;
    rows.querySelector('.aa-rc-tip span').textContent = d.hint;
    rows.querySelectorAll('[data-v]').forEach((b) => b.addEventListener('click', () => { climaUi.view = b.dataset.v; renderClima(v); }));
    rows.querySelectorAll('.aa-cl-m').forEach((b) => b.addEventListener('click', () => {
      climaUi.month = Number(b.dataset.m);
      renderClima(v);
      const again = $(`[data-aa-rows] .aa-cl-m[data-m="${climaUi.month}"]`);
      if (again) again.focus({ preventScroll: true });
    }));
  };

  const renderRows = (v) => {
    if (tab === 'restr') { renderRestr(v); return; }
    if (tab === 'clima') { renderClima(v); return; }
    const rows = $('[data-aa-rows]');
    rows.innerHTML = '';
    v.data.classes.forEach((c) => {
      const row = document.createElement('button');
      row.type = 'button';
      row.className = 'aa-lr';
      row.title = 'Mostrar ou esconder no mapa';
      row.innerHTML = '<span class="sw"></span><span class="n"><span data-n></span><small data-d></small></span><span class="v" data-h></span><span class="p" data-p></span>';
      row.querySelector('.sw').style.background = c.color;
      row.querySelector('[data-n]').textContent = c.name;
      row.querySelector('[data-d]').textContent = c.detail;
      row.querySelector('[data-h]').textContent = c.hectares_label;
      row.querySelector('[data-p]').textContent = c.share_label;
      row.setAttribute('aria-pressed', String(v.visible[c.key] !== false));
      row.setAttribute('aria-label', `${c.name}: ${c.hectares_label}, ${c.share_label}. Mostrar ou esconder no mapa`);
      row.addEventListener('click', () => {
        const on = v.visible[c.key] === false;
        const layer = v.overlays[c.key];
        v.visible[c.key] = on;
        if (layer) layer.setOpacity(on ? state.opacity : 0);
        row.setAttribute('aria-pressed', String(on));
      });
      rows.appendChild(row);
    });
    if (tab === 'uso') { const extra = bfRow(); if (extra) rows.appendChild(extra); const ck = chkBox(); if (ck) rows.appendChild(ck); const mc = mgCard(); if (mc) rows.prepend(mc); }
  };

  const renderPre = (v) => {
    const box = $('[data-aa-pre]');
    if (tab === 'uso' && v.draft) {
      const st = v.data.by_status_ha || {};
      box.innerHTML = `<div class="aa-chips"><span class="aa-chip">${chkOpen().length ? 'Prévia · ainda não confirmada' : 'Prévia do SiSGeo'}</span></div>`
        + `<p class="aa-ck-p">${st.sugestao_alta_confianca ? `<b>${fmtHa(st.sugestao_alta_confianca)}</b> revistos pelo SiSGeo sobre o mapa ${chk.data?.engine?.base === 'worldcover' ? 'da ESA' : 'do MapBiomas'}. ` : ''}${st.confirmado_usuario ? `<b>${fmtHa(st.confirmado_usuario)}</b> confirmados por você. ` : ''}O laudo usa só o que você confirmar.</p>`;
      box.hidden = false;
      return;
    }
    if (tab !== 'solo' || !v.data) { box.hidden = true; box.innerHTML = ''; return; }
    const d = v.data;
    const main = d.classes.find((c) => c.key === d.main);
    let html = `<div class="aa-chips"><span class="aa-chip">Estimativa ${esc(d.depth)}</span>${d.mix ? `<span class="aa-chip">Argila estimada <b>${d.mix.clay}%</b></span>` : (main ? `<span class="aa-chip">Mais comum <b>${esc(main.name)}</b></span>` : '')}</div>`;
    if (d.mix) {
      const parts = [['sand', 'Areia', '#E9C98B'], ['silt', 'Silte', '#B9A58C'], ['clay', 'Argila', '#9C4A2F']];
      html += `<div class="aa-mix" role="img" aria-label="Estimativa geoespacial: ${d.mix.sand}% areia, ${d.mix.silt}% silte, ${d.mix.clay}% argila"><div class="aa-ey">Estimativa geoespacial da terra fina (satélite · não é laudo de laboratório)</div>`
        + `<div class="aa-mix-bar">${parts.map(([k, , c]) => `<i style="width:${d.mix[k]}%;background:${c}"></i>`).join('')}</div>`
        + `<div class="aa-mix-3">${parts.map(([k, n, c]) => `<span><i style="background:${c}"></i>${n}<b>${d.mix[k]}%</b></span>`).join('')}</div>`
        + ((d.by_depth || []).length ? `<table class="aa-mix-d"><caption>Por profundidade (estimativa)</caption><thead><tr><th scope="col">Camada</th>${parts.map(([, n]) => `<th scope="col">${n}</th>`).join('')}</tr></thead><tbody>${d.by_depth.map((x) => `<tr><th scope="row">${esc(x.depth)}</th>${parts.map(([k]) => `<td>${esc(x[k])}%</td>`).join('')}</tr>`).join('')}</tbody></table>` : '')
        + '</div>';
    }
    html += '<div class="aa-sec">Textura do solo<span>toque para ver no mapa</span></div>';
    box.innerHTML = html;
    box.hidden = false;
  };

  const renderExtra = (v) => {
    const box = $('[data-aa-extra]');
    if (tab === 'solo' && v.data) {
      box.innerHTML = `<div class="aa-rc-tip" style="margin-top:6px">${IC.tip}<span></span></div>`;
      box.querySelector('span').textContent = v.data.hint;
      box.hidden = false;
      return;
    }
    if (tab !== 'relevo' || !v.data) { box.hidden = true; box.innerHTML = ''; return; }
    const d = v.data;
    const apt = d.aptitude.map((a) => `<div class="aa-apt is-${a.key}"><span>${a.name}<small>${a.detail}</small></span><b>${a.hectares_label}<small>${a.share_label}</small></b></div>`).join('');
    const legal = [];
    if (d.legal.restricted_ha > 0) legal.push(`<li><b>${d.legal.restricted_label}</b> entre 25° e 45° — uso restrito (Código Florestal, art. 11)</li>`);
    if (d.legal.app_ha > 0) legal.push(`<li><b>${d.legal.app_label}</b> acima de 45° — APP de encosta (art. 4º)</li>`);
    box.innerHTML = `<div class="aa-sec">Aptidão à mecanização</div><div class="aa-apts">${apt}</div>`
      + `<div class="aa-alt"><span>Altitude <b>${fmtNum(d.summary.elevation_min)} a ${fmtNum(d.summary.elevation_max)} m</b></span><span>Média <b>${fmtNum(d.summary.elevation_mean)} m</b></span><span>Declividade média <b>${d.summary.mean_slope_label}</b></span></div>`
      + (legal.length ? `<ul class="aa-legal">${legal.join('')}</ul>` : '<p class="aa-legal-ok">Nenhuma área acima de 25° (sem restrição de encosta no Código Florestal).</p>');
    box.hidden = false;
  };

  const setFoot = (short, full, note) => {
    $('[data-aa-src-full]').textContent = full;
    $('[data-aa-note]').textContent = note || '';
    $('[data-aa-note]').hidden = !note;
  };
  // Uso do solo: mapa confirmado (base do laudo) ou a prévia consolidada do motor, que nunca é gravada sozinha.
  const usoView = () => (chk.draft && chk.showEng && !fx.on ? chk.draft : views.uso);
  const usoFoot = () => {
    const d = views.uso.data;
    if (tab !== 'uso' || !d) return;
    const houses = bf.data?.source || 'Google Open Buildings';
    setFoot(`${d.source} · ${d.image_year}`, `${d.source}, imagem de ${d.image_year}. Benfeitorias: ${houses}.${chk.data?.source ? ` Revisão da imagem: ${chk.data.source}.` : ''}`, d.note || 'Estimativa por satélite. Confira em campo antes de usar no projeto.');
  };
  const showTab = (next) => {
    closePop();
    detachOverlays(views[tab]);
    if (chk.draft) detachOverlays(chk.draft);
    tab = next;
    chkDraw();
    $$('[data-aa-tab]').forEach((b) => b.setAttribute('aria-selected', String(b.dataset.aaTab === tab)));
    const v = tab === 'uso' ? usoView() : views[tab];
    const picking = tab === 'restr' && (v.loading || !v.data || v.picking);
    root.classList.toggle('is-restr', tab === 'restr');
    root.classList.toggle('is-restr-pick', picking);
    $('[data-aa-foot-act]').hidden = !(tab === 'restr' && !picking);
    $('[data-aa-foot]').hidden = $('[data-aa-foot-act]').hidden;
    state.overlays = v.overlays;
    state.visible = v.visible;
    const rows = $('[data-aa-rows]');
    $('[data-aa-body]').scrollTop = 0;
    if (picking || !v.data) {
      $('[data-aa-comp]').innerHTML = '';
      $('[data-aa-extra]').hidden = true;
      $('[data-aa-pre]').hidden = true;
      if (tab === 'restr') { if (v.loading) renderRestrLoading(); else renderRestrPicker(); return; }
      const wait = (LAZY[tab] || {}).wait || ['', ''];
      rows.innerHTML = v.loading
        ? `<div class="aa-loading" style="padding:28px 0"><span class="aa-spin" aria-hidden="true"></span><div><b style="display:block;color:#16201A;font-size:15px">${wait[0]}</b>${wait[1]}</div></div>`
        : '';
      return;
    }
    Object.entries(v.overlays).forEach(([k, o]) => { o.setOpacity(v.visible[k] === false ? 0 : state.opacity); o.addTo(map); });
    if (tab === 'restr') prodesFocus();
    if (state.shape) state.shape.bringToFront();
    renderComp(v.data.classes || []);
    renderPre(v);
    renderRows(v);
    renderExtra(v);
    if (tab === 'uso') usoFoot();
    else if (tab === 'relevo') setFoot(v.data.source, v.data.source, v.data.note || '');
    else if (tab === 'clima') setFoot(`TerraClimate · ${v.data.period}`, v.data.source, v.data.note || '');
    else if (tab === 'solo') setFoot(`MapBiomas Solo · coleção ${v.data.collection}`, v.data.source, v.data.note || '');
    else setFoot('Consulta indicativa · não é certidão', v.data.source, 'Resultado indicativo: não substitui a certidão dos órgãos.');
  };

  const loadView = (key, data) => {
    const v = views[key];
    detachOverlays(v);
    v.data = data;
    v.overlays = {};
    v.visible = {};
    data.overlays.forEach((o) => { v.visible[o.key] = true; v.overlays[o.key] = L.imageOverlay(o.image, data.overlay_bounds, { opacity: state.opacity, interactive: false }); });
    if (key === 'restr') loadAlertLayers(v, data);
    if (key === 'uso' && bf.layer) { v.overlays.benfeitorias = bf.layer; v.visible.benfeitorias = bf.visible; }
  };

  const renderResult = (r) => {
    $('[data-aa-area]').textContent = r.area_label.replace(' ha', '');
    loadView('uso', r);
    tab = 'uso';
    showTab('uso');
  };

  const loadLazy = async (key) => {
    const v = views[key];
    if (v.data || v.loading || !state.perimeter) return;
    v.loading = true;
    if (tab === key) showTab(key);
    try {
      const data = await post(LAZY[key].url, { geometry: JSON.stringify(state.perimeter.geometry), ...(LAZY[key].fields ? LAZY[key].fields() : {}) });
      loadView(key, data);
      if (key === 'restr') { loadSamplers(data); restrBadge(); }
    } catch (e) {
      v.loading = false;
      if (tab === key && key === 'restr') { showTab('restr'); toast(e.message); return; }
      if (tab === key) {
        const rows = $('[data-aa-rows]');
        rows.innerHTML = '<div class="aa-error" role="alert" style="margin-top:12px"></div>';
        rows.firstChild.textContent = e.message;
      }
      return;
    }
    v.loading = false;
    if (tab === key) showTab(key);
  };
  const loadRelief = () => loadLazy('relevo');

  $$('[data-aa-tab]').forEach((b) => b.addEventListener('click', () => {
    if (b.dataset.aaTab === tab) return;
    showTab(b.dataset.aaTab);
    if (LAZY[b.dataset.aaTab] && !LAZY[b.dataset.aaTab].manual) loadLazy(b.dataset.aaTab);
  }));

  // ---------------------------------------------------------------- análise guardada e refazer
  const runUso = (p) => post('/sisgeo/analisar', { geometry: JSON.stringify(p.geometry), correcoes: JSON.stringify(state.fixes), nova: '1' });
  const loadMissing = () => ['relevo', 'solo', 'restr', 'clima'].forEach((k) => { if (!(k === 'restr' && !restrPick.size)) loadLazy(k); });
  const whenShow = (date) => { $('[data-aa-when-tx]').textContent = date ? `Análise de ${date}` : 'Análise feita hoje'; };
  const openSaved = async (parts) => {
    if (sigef && parts.sigef) sigef.guarda(state.perimeter.geometry, parts.sigef);
    ['relevo', 'solo', 'clima'].forEach((k) => { if (parts[k]) loadView(k, parts[k]); });
    if (parts.restricoes) { loadView('restr', parts.restricoes); loadSamplers(parts.restricoes); restrBadge(); }
    if (parts.benfeitorias) bfTake(parts.benfeitorias);
    if (parts.revisao) {
      const marks = new Set(state.fixes.map((x) => x.sugestao).filter(Boolean));
      if (!await chkTake(parts.revisao, chk.token)) return;
      chk.items.filter((x) => marks.has(String(x.id))).forEach((x) => { chk.done.add(x.id); chk.pick.delete(x.id); });
    }
    showTab('uso');
  };
  // Guarda as correções confirmadas, uma gravação por vez e na ordem em que foram feitas.
  let keeping = Promise.resolve();
  const keepFixes = () => {
    const fields = { geometry: JSON.stringify(state.perimeter.geometry), correcoes: JSON.stringify(state.fixes) };
    keeping = keeping.then(() => post('/sisgeo/correcoes', fields)).catch(() => toast('A correção está no mapa, mas não consegui guardar. Ela pode não aparecer quando você abrir de novo.'));
  };
  const rd = document.querySelector('[data-aa-rd]'), rdGo = rd.querySelector('[data-rd-go]'), rdIa = rd.querySelector('[data-rd-ia]'), rdBtn = $('[data-aa-redo]');
  let rdTimer = 0;
  const rdOpen = () => {
    if (!state.result || fx.on || fx.busy) return;
    if (chk.loading) { toast('Espere a análise do SiSGeo terminar para refazer.'); return; }
    clearTimeout(rdTimer);
    const n = state.fixes.length;
    rd.querySelector('[data-rd-fixes]').textContent = n ? ` ${n === 1 ? 'Sua correção será mantida.' : `Suas ${n} correções serão mantidas.`}` : '';
    rdIa.checked = false;
    rd.querySelector('[data-rd-ia-row]').hidden = !(chk.data && state.result.can_review);
    rd.querySelector('[data-rd-error]').hidden = true;
    rd.classList.remove('is-out');
    rd.hidden = false;
    rdGo.focus({ preventScroll: true });
  };
  const rdClose = () => {
    if (rd.hidden || rdGo.disabled) return;
    const end = () => { rd.hidden = true; rd.classList.remove('is-out'); };
    if (matchMedia('(prefers-reduced-motion: reduce)').matches) end(); else { rd.classList.add('is-out'); rdTimer = setTimeout(end, 380); }
    rdBtn.focus({ preventScroll: true });
  };
  // A análise da tela só sai quando a nova chega; se der erro, continua tudo como estava.
  const redo = async () => {
    const p = state.perimeter;
    const again = rdIa.checked && !rd.querySelector('[data-rd-ia-row]').hidden;
    const err = rd.querySelector('[data-rd-error]');
    err.hidden = true;
    busy(rdGo, true, 'Refazendo…');
    let result;
    try { await keeping; result = await runUso(p); } catch (e) {
      busy(rdGo, false);
      err.textContent = `${e.message} Sua análise anterior continua aqui.`;
      err.hidden = false;
      return;
    }
    busy(rdGo, false);
    rdClose();
    if (state.perimeter !== p) return;
    if (again) chkReset();
    bfReset();
    state.result = result;
    ['relevo', 'solo', 'clima', 'restr'].forEach((k) => {
      const v = views[k];
      if (v.loading) return;
      detachOverlays(v);
      Object.assign(v, { data: null, overlays: {}, visible: {}, picking: false });
    });
    restrBadge();
    renderResult(result);
    whenShow('');
    loadBuildings();
    loadMissing();
    if (again) mgStart(); else toast('Análise refeita e guardada no lugar da anterior.', 'ok');
  };
  rdBtn.addEventListener('click', rdOpen);
  rdGo.addEventListener('click', redo);
  rd.querySelectorAll('[data-rd-close]').forEach((b) => b.addEventListener('click', rdClose));
  rd.addEventListener('click', (e) => { if (e.target === rd) rdClose(); });
  rd.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') { e.stopPropagation(); rdClose(); return; }
    if (e.key !== 'Tab') return;
    const all = [...rd.querySelectorAll('button,input')].filter((b) => !b.disabled && b.offsetParent);
    const [first, last] = [all[0], all[all.length - 1]];
    if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus(); }
    else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
  });

  $('[data-aa-analyze]').addEventListener('click', async () => {
    const p = state.perimeter;
    if (!p) return;
    svSync();
    fxExit();
    collapse(false, false);
    if (phone()) root.classList.add('is-brief');  // no celular o resultado chega no resumo, com o mapa livre
    state.fixes = [];
    bfReset();
    chkReset();
    clearOverlays();
    show($('[data-aa-confirm]'), false);
    show($('[data-aa-entry]'), false);
    show($('[data-aa-result]'), true);
    show($('[data-aa-loading]'), true);
    show($('[data-aa-done]'), false);
    setError($('[data-aa-result-error]'), '');
    $('[data-aa-title]').textContent = p.label;
    showCar(p);
    drawShape(p.geometry, { fillOpacity: 0 });
    root.classList.add('is-result');
    try {
      // Imóvel salvo: a última análise vale por 30 dias e abre sem consultar o satélite.
      const saved = p.property_id ? await post('/sisgeo/guardada', { geometry: JSON.stringify(p.geometry) }).catch(() => null) : null;
      if (state.perimeter !== p) return;
      state.fixes = saved ? saved.correcoes : [];
      const parts = (saved && saved.partes) || {};
      state.result = parts.uso || await runUso(p);
      if (state.perimeter !== p) return;
      renderResult(state.result);
      whenShow(parts.uso ? saved.data : '');
      if (parts.uso) await openSaved(parts);
      if (!bf.data) loadBuildings();
      loadMissing();
      if (saved && saved.vencida) toast(`A análise de ${saved.data} passou de ${saved.dias} dias. Fizemos uma nova${state.fixes.length ? ' e mantivemos suas correções' : ''}.`, 'ok');
      show($('[data-aa-loading]'), false);
      show($('[data-aa-done]'), true);
      show($('[data-aa-actions]'), true);
      if (records.start && records.start.gerar) { records.start.gerar = ''; ldOpen(); }  // veio de Gerar laudo, em Imóveis
    } catch (e) {
      show($('[data-aa-result]'), false);
      show($('[data-aa-entry]'), true);
      show($('[data-aa-confirm]'), true);
      root.classList.remove('is-result');
      setError(errEntry, e.message);
    }
  });

  // Transparência da classificação (0% = cores cheias, 100% = só a foto de satélite).
  const opInput = $('[data-aa-opacity]');
  const setTransparency = (pct) => {
    state.opacity = pct / 100;
    opInput.style.setProperty('--p', `${pct}%`);
    $('[data-aa-opacity-out]').textContent = `${pct}%`;
    opInput.setAttribute('aria-valuetext', `Cores em ${pct}%`);
    Object.entries(state.overlays).forEach(([k, layer]) => { if (map.hasLayer(layer)) layer.setOpacity(state.visible[k] === false ? 0 : state.opacity); });
    if (tab === 'restr') prodesFocus();
  };
  opInput.addEventListener('input', () => setTransparency(Number(opInput.value)));
  setTransparency(Number(opInput.value));

  // ---------------------------------------------------------------- ações
  // Número do CAR no topo (só quando a área veio do CAR), no formato do SICAR, com botão de copiar.
  const fmtCar = (n) => {
    const m = String(n || '').toUpperCase().replace(/[^A-Z0-9]/g, '').match(/^([A-Z]{2})(\d{7})([0-9A-F]{32})$/);
    return m ? `${m[1]}-${m[2]}-${m[3].match(/.{4}/g).join('.')}` : String(n || '');
  };
  const copyText = async (text) => {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      const t = document.createElement('textarea');
      t.value = text; t.setAttribute('readonly', ''); t.style.cssText = 'position:fixed;opacity:0';
      document.body.appendChild(t); t.select();
      let ok = false;
      try { ok = document.execCommand('copy'); } catch { /* segue */ }
      t.remove();
      return ok;
    }
  };
  const carBtn = $('[data-aa-car-copy]');
  const showCar = (p) => {
    const car = p && p.car_number ? fmtCar(p.car_number) : '';
    show(carBtn, !!car);
    $('[data-aa-car-num]').textContent = car;
    carBtn.title = car ? `Copiar o número do CAR: ${car}` : '';
    carBtn.setAttribute('aria-label', car ? `Copiar o número do CAR ${car}` : 'Copiar o número do CAR');
  };
  const COPY_IC = $('[data-aa-car-ic]').innerHTML;
  carBtn.addEventListener('click', async () => {
    const car = $('[data-aa-car-num]').textContent;
    await copyText(car);
    carBtn.classList.add('is-copied');
    $('[data-aa-car-ic]').innerHTML = '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.6" stroke-linecap="round" stroke-linejoin="round"><path d="M20 6 9 17l-5-5"/></svg>';
    toast('Número do CAR copiado.', 'ok');
    clearTimeout(carBtn._t);
    carBtn._t = setTimeout(() => { carBtn.classList.remove('is-copied'); $('[data-aa-car-ic]').innerHTML = COPY_IC; }, 1800);
  });

  $('[data-aa-kml]').addEventListener('click', () => {
    if (!state.perimeter) return;
    const form = document.createElement('form');
    form.method = 'POST';
    form.action = '/sisgeo/kml';
    form.hidden = true;
    const add = (name, value) => { const i = document.createElement('input'); i.type = 'hidden'; i.name = name; i.value = value; form.appendChild(i); };
    add('csrf_token', csrf);
    add('geometry', JSON.stringify(state.perimeter.geometry));
    add('label', state.perimeter.label);
    add('source', state.result ? `${state.result.source}` : '');
    add('classes', JSON.stringify((state.result?.classes || []).map(({ name, hectares, share }) => ({ name, hectares, share }))));
    document.body.appendChild(form);
    form.submit();
    form.remove();
  });

  // ---------------------------------------------------------------- ocultar o painel
  // O painel do resultado desliza para fora e deixa uma pílula com a área para trazê-lo de volta.
  const hideBtn = $('[data-aa-hide]');
  const peek = $('[data-aa-peek]');
  const collapse = (on, focus = true, keepBrief = false) => {
    root.classList.remove('is-tall');
    if (!on && !keepBrief) root.classList.remove('is-brief');
    if (root.classList.contains('is-collapsed') === on) return;
    root.classList.toggle('is-collapsed', on);
    hideBtn.setAttribute('aria-expanded', String(!on));
    peek.setAttribute('aria-hidden', String(!on));
    peek.tabIndex = on ? 0 : -1;
    $('[data-aa-peek-area]').textContent = `${$('[data-aa-area]').textContent} ha`;
    v3.reframe();
    if (focus) (on ? peek : hideBtn).focus({ preventScroll: true });
  };
  // No celular o painel recolhe em etapas: metade → resumo (só a área) → escondido, com uma seta para trazer de volta.
  // O mapa acompanha: quando o painel sai da frente, o imóvel desce para o meio da parte livre; ao abrir, volta.
  const level = () => (root.classList.contains('is-collapsed') ? 'hidden' : root.classList.contains('is-brief') ? 'brief' : 'half');
  const setLevel = (to, focus) => {
    const was = level();
    root.classList.remove('is-tall');
    if (was === to) return;
    root.classList.toggle('is-brief', to === 'brief' || (to === 'hidden' && was === 'brief'));
    collapse(to === 'hidden', focus, true);
    if (!phone() || (was === 'half') === (to === 'half')) return;
    if (root.classList.contains('is-3d')) v3.reframe();
    else map.panBy([0, (to === 'half' ? 1 : -1) * Math.round(root.querySelector('.aa-stage').clientHeight * 0.22)], { animate: !matchMedia('(prefers-reduced-motion: reduce)').matches, duration: 0.4 });
  };
  hideBtn.addEventListener('click', () => setLevel(phone() && level() === 'half' ? 'brief' : 'hidden'));
  peek.addEventListener('click', () => setLevel('half'));

  // No celular os painéis acompanham o dedo pelo tracinho: para baixo recolhe, para cima abre quase até o topo.
  const pull = (grip, sheet, { ready, down, up, tap }) => {
    let g = null;
    const end = (e) => {
      if (!g || e.pointerId !== g.id) return;
      const { dy, speed } = g;
      const moved = g.moved;
      g = null;
      sheet.classList.remove('is-pulled');
      const go = e.type === 'pointerup';
      if (go && !moved) { if (tap) tap(!!e.target.closest('.aa-sheet-handle')); return; }
      void sheet.offsetHeight;  // parte de onde o dedo soltou
      if (go && (dy > 90 || (dy > 24 && speed > 0.5))) down(dy);
      else if (go && up && (dy < -50 || (dy < -16 && speed < -0.5))) up(dy);
      sheet.style.removeProperty('--aa-up');
      if (!sheet.classList.contains('is-leaving')) sheet.style.transform = '';
    };
    grip.forEach((el) => {
      el.addEventListener('pointerdown', (e) => {
        if (g || e.button || !phone() || !ready() || e.target.closest('button,a,input,select')) return;
        g = { id: e.pointerId, y: e.clientY, last: e.clientY, at: e.timeStamp, dy: 0, speed: 0, moved: false };
        el.setPointerCapture(e.pointerId);
      });
      el.addEventListener('pointermove', (e) => {
        if (!g || e.pointerId !== g.id) return;
        g.dy = e.clientY - g.y;
        if (!g.moved && Math.abs(g.dy) < 6) return;
        g.moved = true;
        if (e.timeStamp > g.at) g.speed = (e.clientY - g.last) / (e.timeStamp - g.at);
        g.last = e.clientY;
        g.at = e.timeStamp;
        sheet.classList.add('is-pulled');
        sheet.style.transform = `translateY(${Math.max(0, g.dy)}px)`;
        if (up) sheet.style.setProperty('--aa-up', `${Math.max(0, -g.dy)}px`);
      });
      el.addEventListener('pointerup', end);
      el.addEventListener('pointercancel', end);
    });
  };
  const sheetEl = $('[data-aa-result]');
  const tall = (on) => root.classList.toggle('is-tall', on);
  map.on('movestart', () => tall(false));  // foi mostrar um ponto do mapa: o painel desce para ele aparecer
  pull([sheetEl.querySelector('.aa-sheet-handle'), sheetEl.querySelector('.aa-head'), sheetEl.querySelector('.aa-fx-head')], sheetEl, {
    ready: () => fx.on || hideBtn.offsetParent !== null,
    down: (dy) => {
      const far = dy > sheetEl.offsetHeight * 0.6;  // arrastou quase até o fim da tela: pula a etapa seguinte
      if (root.classList.contains('is-tall')) { if (far) setLevel('brief', false); else tall(false); } else setLevel(!fx.on && (far || level() === 'brief') ? 'hidden' : 'brief', false);
    },
    up: (dy) => { if (level() === 'brief') { setLevel('half', false); if (dy < -300) tall(true); } else tall(true); },
    tap: (handle) => { if (level() === 'brief') setLevel('half', false); else if (handle) tall(!root.classList.contains('is-tall')); },
  });
  pull([entry.querySelector('.aa-sheet-handle'), entry.querySelector('.aa-entry-h')], entry, {
    ready: () => !entry.classList.contains('is-leaving'),
    down: () => { $('[data-aa-entry-close]').click(); afterMove(() => { show(entry, false); entry.classList.remove('is-leaving'); entry.style.transform = ''; }); },
  });
  // A seta que fica no lugar do painel também abre puxando para cima.
  let peekY = 0;
  peek.addEventListener('pointerdown', (e) => { peekY = e.clientY; peek.setPointerCapture(e.pointerId); });
  peek.addEventListener('pointerup', (e) => { if (peekY - e.clientY > 16) setLevel('half', false); });

  // ---------------------------------------------------------------- corrigir
  // O técnico desenha a área que o satélite errou, escolhe a classe certa e confere o impacto antes de salvar.
  const fixClasses = (() => { try { return JSON.parse(root.dataset.fixClasses || '[]'); } catch { return []; } })();
  const fxRoot = $('[data-aa-fx]');
  const fxBar = $('[data-aa-fxbar]');
  const fxBtn = $('[data-aa-fix]');
  const fxNext = $('[data-aa-fx-next]');
  const fxErr = $('[data-aa-fx-error]');
  const fx = { on: false, step: 1, measured: null, pick: '', preview: null, busy: false, layer: L.layerGroup(), doneLayer: L.layerGroup() };
  const fxEd = polyEditor(fx.layer, () => fxRender());
  state.fixes = [];
  const fmtPct = (n) => `${Number(n).toLocaleString('pt-BR', { maximumFractionDigits: 1 })}%`;
  const fxShape = () => fxEd.ring();
  const fxPost = (extra) => post('/sisgeo/analisar', {
    geometry: JSON.stringify(state.perimeter.geometry),
    correcoes: JSON.stringify(extra ? [...state.fixes, extra] : state.fixes),
  });
  const pickedClass = () => fixClasses.find((c) => c.key === fx.pick);

  const fxDraw = () => {
    if (fx.step === 1) { fxEd.render(); return; }
    // Depois de desenhar: a área fica travada, pintada com a classe escolhida.
    fx.layer.clearLayers();
    const cls = pickedClass();
    if (fxEd.points.length >= 3) {
      L.polygon(fxEd.points, { color: '#294127', weight: 2.5, fillColor: cls ? cls.color : '#FFFFFF', fillOpacity: cls ? 0.75 : 0.3, interactive: false }).addTo(fx.layer);
    }
  };

  const fxDrawDone = () => {
    fx.doneLayer.clearLayers();
    (state.result?.corrections || []).forEach((c) => L.geoJSON(c.geometry, { style: { color: '#FFFFFF', weight: 2, dashArray: '4 4', fill: false }, interactive: false }).addTo(fx.doneLayer));
  };

  const fxList = () => {
    const list = $('[data-aa-fx-list]');
    const items = state.result?.corrections || [];
    $('[data-aa-fx-count]').textContent = `Correções feitas · ${items.length}`;
    list.innerHTML = items.length ? '' : '<p class="aa-fx-foot-note" style="margin:0 0 4px">Nenhuma ainda.</p>';
    items.forEach((c, i) => {
      const from = (c.before || []).map((b) => b.name).slice(0, 2).join(', ') || '—';
      const row = document.createElement('div');
      row.className = 'aa-fx-item';
      row.innerHTML = `<span class="sw" style="background:${esc(c.to_color)}"></span><span class="tx"><b>${esc(c.hectares_label)}</b> ${esc(from)} → ${esc(c.to_name)}</span><button type="button" aria-label="Desfazer a correção de ${esc(c.hectares_label)}">${UNDO_ICON}Desfazer</button>`;
      row.title = c.reason ? `Motivo: ${c.reason}` : '';
      row.querySelector('button').addEventListener('click', () => fxUndo(i));
      list.appendChild(row);
    });
  };
  const UNDO_ICON = '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M9 14 4 9l5-5"/><path d="M4 9h11a5 5 0 0 1 0 10h-3"/></svg>';
  const CHECK_ICON = '<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="3" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m5 12 5 5 9-10"/></svg>';

  const fxOptions = () => {
    const box = $('[data-aa-fx-opts]');
    box.innerHTML = '';
    fixClasses.forEach((c) => {
      const b = document.createElement('button');
      b.type = 'button';
      b.className = 'aa-fx-opt';
      b.setAttribute('role', 'radio');
      b.setAttribute('aria-checked', String(fx.pick === c.key));
      b.innerHTML = `<span class="sw" style="background:${esc(c.color)}"></span><span>${esc(c.name)}<small>${esc(c.detail)}</small></span><span class="ck">${CHECK_ICON}</span>`;
      b.addEventListener('click', () => { fx.pick = c.key; fxOptions(); fxDraw(); fxRender(); });
      box.appendChild(b);
    });
  };

  const fxImpact = () => {
    const before = Object.fromEntries((state.result?.classes || []).map((c) => [c.key, c]));
    const after = Object.fromEntries((fx.preview?.classes || []).map((c) => [c.key, c]));
    const area = Number(state.result?.area_ha || 0);
    const rows = [...new Set([...Object.keys(before), ...Object.keys(after)])]
      .map((k) => ({ c: after[k] || before[k], a: Number(before[k]?.hectares || 0), b: Number(after[k]?.hectares || 0) }))
      .filter((r) => Math.abs(r.b - r.a) >= 0.01)
      .sort((x, y) => (x.b - x.a) - (y.b - y.a));
    $('[data-aa-fx-impact]').innerHTML = rows.map((r) => {
      const up = r.b > r.a;
      return `<div class="aa-fx-imp"><span class="sw" style="background:${esc(r.c.color)}"></span><span style="font-weight:600">${esc(r.c.name)}</span>`
        + `<span class="v"><s>${fmtHa(r.a)}</s>→ ${fmtHa(r.b)}</span>`
        + `<span class="d ${up ? 'up' : 'dn'}">${up ? '+' : '−'}${fmtHa(Math.abs(r.b - r.a))} · ${fmtPct(area ? (100 * r.b) / area : 0)} da área</span></div>`;
    }).join('') || '<p class="aa-fx-p">A área marcada já é desta classe; nada muda.</p>';
    const from = (fx.measured?.before || []).map((b) => b.name).slice(0, 2).join(' e ');
    $('[data-aa-fx-sum]').innerHTML = `<b>${esc(fx.measured.hectares_label)}</b> passam de <b>${esc(from || 'sem classe')}</b> para <b>${esc(pickedClass()?.name || '')}</b>. Confira como ficam os números:`;
  };

  const fxRender = () => {
    show(fxRoot, fx.on);
    root.classList.toggle('is-fixing', fx.on);
    fxBtn.setAttribute('aria-pressed', String(fx.on));
    $('[data-aa-fix-label]').textContent = fx.on ? 'Corrigindo' : 'Corrigir';
    show(fxBar, fx.on && fx.step === 1);
    if (!fx.on) return;
    const n = fxEd.points.length;
    panelUpdate(fxBar, fxEd, fx.busy);
    $('[data-aa-fx-title]').textContent = ['', n >= 3 ? 'Escolha a classe certa' : 'Marque a área errada', 'Confira antes de salvar'][fx.step];
    // Área fechada: a escolha da classe aparece no mesmo passo, no lugar da explicação do desenho.
    show($('[data-aa-fx-pick]'), n >= 3);
    show($('[data-aa-fx-tip]'), n < 3);
    $$('[data-aa-fx-st]').forEach((el) => {
      const k = Number(el.dataset.aaFxSt);
      el.classList.toggle('is-on', k === fx.step);
      el.classList.toggle('is-ok', k < fx.step);
    });
    $$('[data-aa-fx-pane]').forEach((el) => show(el, Number(el.dataset.aaFxPane) === fx.step));
    show($('[data-aa-fx-back]'), fx.step > 1);
    if (!fx.busy) {
      fxNext.textContent = ['', n >= 3 && !fx.pick ? 'Escolha a classe certa' : 'Conferir', 'Confirmar correção'][fx.step];
      fxNext.disabled = fx.step === 1 && (n < 3 || !fx.pick);
    }
  };

  const fxReset = () => {
    Object.assign(fx, { step: 1, measured: null, pick: '', preview: null });
    fxEd.reset();
    fxOptions();
    $('[data-aa-fx-reason]').value = '';
    setError(fxErr, '');
    fxDraw();
  };
  const fxClick = (e) => { if (fx.on && fx.step === 1 && !fx.busy) fxEd.add(e.latlng); };
  const fxKey = (e) => {
    if (!fx.on || document.querySelector('.aa-ld.is-on')) return;
    if (e.key === 'Escape') { fxExit(); return; }
    if (fx.step === 1 && !fx.busy) panelKeys(e, fxEd, fxGo);
  };

  function fxEnter() {
    if (!state.result || fx.on) return;
    v3.leave(true);
    msExit();
    setLevel(phone() ? 'brief' : 'half', false);  // no celular o mapa fica livre para desenhar; o painel volta para escolher a classe
    fx.on = true;
    if (tab !== 'uso' || chk.draft) showTab('uso');
    fx.layer.addTo(map);
    fx.doneLayer.addTo(map);
    map.on('click', fxClick);
    map.getContainer().style.cursor = 'crosshair';
    document.addEventListener('keydown', fxKey);
    fxReset();
    fxDrawDone();
    fxList();
    fxRender();
    $('[data-aa-fx-exit]').focus({ preventScroll: true });
  }
  function fxExit() {
    if (!fx.on) return;
    fx.on = false;
    fxReset();
    map.off('click', fxClick);
    map.removeLayer(fx.layer);
    map.removeLayer(fx.doneLayer);
    map.getContainer().style.cursor = '';
    document.removeEventListener('keydown', fxKey);
    fxRender();
    if (state.result) showTab(tab);
  }

  const fxBusy = (on) => {
    fx.busy = on;
    busy(fxNext, on, on ? 'Calculando…' : '');
    if (!on) fxRender();
  };
  const fxApply = (data) => {
    state.result = data;
    if (chk.draft) chk.showEng = false;  // depois de confirmar, a tela mostra os números confirmados
    loadView('uso', data);
    showTab('uso');
    fxDrawDone();
    fxList();
    keepFixes();
  };

  async function fxGo() {
    if (fx.busy) return;
    if (phone()) setLevel('half', false);
    setError(fxErr, '');
    if (fx.step === 1) {
      if (fxEd.points.length < 3) return;
      if (!fx.pick) {
        // "Concluir" da barra do mapa sem classe escolhida: leva até a escolha, sem ir ao servidor.
        const first = $('[data-aa-fx-opts] .aa-fx-opt');
        if (!phone()) first?.scrollIntoView({ block: 'nearest', behavior: 'smooth' });  // no celular o painel ainda está subindo: rolar aqui empurra a tela
        first?.focus({ preventScroll: true });
        return;
      }
      fxBusy(true);
      try {
        // Um só cálculo: o servidor mede o que o satélite marcou ali (antes) e o impacto da classe escolhida.
        const preview = await fxPost({ geometry: fxShape(), to: fx.pick });
        const m = preview.corrections[preview.corrections.length - 1];
        if (!m || m.hectares < 0.01) {
          setError(fxErr, 'A área marcada fica fora do perímetro. Desenhe dentro da linha laranja.');
        } else {
          Object.assign(fx, { measured: m, preview, step: 2 });
          fxImpact();
        }
      } catch (e) { setError(fxErr, e.message); }
      fxBusy(false);
      fxDraw();
      if (fx.step === 2) $('[data-aa-fx-reason]').focus({ preventScroll: true });
      return;
    }
    const reason = $('[data-aa-fx-reason]').value.trim();
    const preview = fx.preview;
    preview.corrections[preview.corrections.length - 1].reason = reason;
    state.fixes.push({ geometry: fxShape(), to: fx.pick, reason });
    fxApply(preview);
    fxExit();
    toast('Correção salva. Para corrigir outra área, toque em Corrigir.', 'ok');
  }

  async function fxUndo(index) {
    if (fx.busy) return;
    const keep = state.fixes.filter((_, i) => i !== index);
    fxBusy(true);
    setError(fxErr, '');
    try {
      const saved = state.fixes;
      state.fixes = keep;
      try {
        fxApply(await fxPost(null));
        toast('Correção desfeita.', 'ok');
      } catch (e) {
        state.fixes = saved;
        throw e;
      }
    } catch (e) { setError(fxErr, e.message); }
    fxBusy(false);
  }


  // ---------------------------------------------------------------- conferência com o satélite de 10 m
  // O SiSGeo só analisa quando a pessoa pede (botão no painel). Ele sugere correções; o usuário escolhe quais aplicar.
  const chk = { data: null, loading: false, error: '', busy: false, pick: new Set(), done: new Set(), layer: L.layerGroup(), token: 0, eng: null, showEng: false, draft: null, items: [], notes: [] };
  const chkOpen = () => chk.items.filter((x) => !chk.done.has(x.id));
  const chkReset = () => {
    Object.assign(chk, { data: null, loading: false, error: '', busy: false, pick: new Set(), done: new Set(), token: chk.token + 1 });
    chk.layer.clearLayers();
    map.removeLayer(chk.layer);
    if (chk.eng) map.removeLayer(chk.eng);
    if (chk.draft) detachOverlays(chk.draft);
    Object.assign(chk, { eng: null, showEng: false, draft: null, items: [], notes: [] });
    mgHide(true);
  };
  // Motor 5: o mapa consolidado vem numa imagem só. Separa uma camada por classe, com as mesmas cores,
  // para a lista continuar mostrando e escondendo cada uma. Os hectares são os do servidor, sem recalcular.
  const chkDraft = async (c) => {
    const img = new Image();
    img.src = c.overlay;
    await img.decode();
    const [w, h] = [img.naturalWidth, img.naturalHeight];
    const canvas = (cw, ch) => { const cv = document.createElement('canvas'); cv.width = cw; cv.height = ch; return [cv, cv.getContext('2d', { willReadFrequently: true })]; };
    const [, src] = canvas(w, h);
    src.drawImage(img, 0, 0);
    const px = src.getImageData(0, 0, w, h).data;
    const k = Math.max(1, Math.min(4, Math.floor(4000 / Math.max(w, h))));
    const [[south, west], [north, east]] = c.overlay_bounds;
    const geo = state.perimeter.geometry;
    const polys = geo.type === 'Polygon' ? [geo.coordinates] : geo.coordinates;
    const overlays = c.classes.map((cl) => {
      const [r, g, b] = [1, 3, 5].map((i) => parseInt(cl.color.slice(i, i + 2), 16));
      const [small, sctx] = canvas(w, h);
      const out = sctx.createImageData(w, h);
      for (let i = 0; i < px.length; i += 4) {
        if (px[i + 3] && px[i] === r && px[i + 1] === g && px[i + 2] === b) out.data.set([r, g, b, 255], i);
      }
      sctx.putImageData(out, 0, 0);
      const [big, ctx] = canvas(w * k, h * k);
      ctx.imageSmoothingEnabled = false;
      // Recorta na linha do imóvel, como nas outras camadas.
      ctx.beginPath();
      polys.forEach((rings) => rings.forEach((ring) => ring.forEach(([x, y], i) => {
        const p = [((x - west) / (east - west)) * w * k, ((north - y) / (north - south)) * h * k];
        if (i) ctx.lineTo(...p); else ctx.moveTo(...p);
      })));
      ctx.clip('evenodd');
      ctx.drawImage(small, 0, 0, w * k, h * k);
      return { key: cl.key, image: big.toDataURL() };
    });
    const v = { draft: true, overlays: {}, visible: {}, data: { ...c, overlays } };
    v.data.classes = c.classes.map((cl) => ({ ...cl, detail: clsOf(cl.key).detail || '', share_label: `${Number(cl.share).toLocaleString('pt-BR', { minimumFractionDigits: 1, maximumFractionDigits: 1 })}%` }));
    overlays.forEach((o) => { v.visible[o.key] = true; v.overlays[o.key] = L.imageOverlay(o.image, c.overlay_bounds, { opacity: state.opacity, interactive: false }); });
    if (bf.layer) { v.overlays.benfeitorias = bf.layer; v.visible.benfeitorias = bf.visible; }
    return v;
  };
  const clsOf = (key) => [...fixClasses, ...(state.result?.classes || []), ...(chk.data?.consolidated?.classes || [])].find((c) => c.key === key) || { key, name: '', color: '#9CA3AF' };
  // Dúvidas dos motores 5 e 6 com o parecer da IA: o que ela reconheceu vira sugestão desmarcada; o resto fica só como aviso.
  const DOUBT_TX = {
    pomar_visao: 'Parece ter fileiras de plantio, mas a imagem não dá certeza.',
    pomar: 'Parece pomar, mas o plantio não foi confirmado.',
    cobertura: 'As imagens desta área têm nuvens ou falhas. Confira o mapa em campo.',
  };
  const chkDoubts = (data) => {
    const items = [];
    const notes = [];
    if (data.engine_version < 5) return { items, notes };  // nos motores anteriores as dúvidas seguem fora da tela
    const ai = Object.fromEntries((data.vision_ai?.resolved || []).map((x) => [x.doubt_id, x]));
    [...(data.doubts || [])].sort((a, b) => b.hectares - a.hectares).forEach((d) => {
      const says = ai[d.id];
      const why = says && !says.error ? says.justificativa || '' : '';
      const to = says?.status === 'resolvido_ia' ? clsOf(says.classe) : null;
      const from = clsOf(d.from);
      const base = { ...d, from_name: from.name, from_color: from.color, hectares_label: fmtHa(d.hectares) };
      if (to?.name && to.key !== d.from && d.shape && d.kind !== 'cobertura') {
        items.push({ ...base, to: to.key, to_name: to.name, to_color: to.color, geometry: d.geometry || d.shape, confidence: 'ia', note: `Indicado pela IA: ${why}`, reason: `Indicado pela IA e confirmado pelo técnico. ${why}` });
        return;
      }
      const head = to?.name ? `A IA concorda com o mapa (${to.name.toLowerCase()}).`
        : says && !says.error ? 'Sem evidência suficiente. Confira na imagem.'
          : `${DOUBT_TX[d.kind] || 'As imagens não concordam sobre esta área.'}${says?.error ? ' A IA não respondeu agora.' : ''}`;
      notes.push({ ...base, head, why });
    });
    return { items, notes };
  };
  const chkDraw = () => {
    chk.layer.clearLayers();
    const open = chkOpen();
    open.forEach((x, i) => {
      const on = chk.pick.has(x.id);
      L.geoJSON(x.shape, { style: { stroke: false, fillColor: x.to_color, fillOpacity: on ? 0.7 : 0.25 }, interactive: false }).addTo(chk.layer);
      L.marker(x.center, { icon: L.divIcon({ className: '', html: `<span class="aa-ck-pin${on ? ' is-on' : ''}">${i + 1}</span>`, iconSize: [24, 24] }), interactive: false, keyboard: false }).addTo(chk.layer);
    });
    if (tab === 'uso' && open.length) chk.layer.addTo(map); else map.removeLayer(chk.layer);
    if (chk.eng) { if (tab === 'uso' && chk.showEng) chk.eng.addTo(map); else map.removeLayer(chk.eng); }
  };
  const chkRefresh = () => { chkDraw(); if (tab === 'uso' && views.uso.data) { renderRows(usoView()); usoFoot(); } mgDraw(); };
  // Troca entre o mapa confirmado e a prévia sem perder o ponto da rolagem.
  const chkSwap = () => {
    if (tab !== 'uso') return;
    const body = $('[data-aa-body]');
    const y = body.scrollTop;
    showTab('uso');
    body.scrollTop = y;
  };

  // Com a fila ligada, o servidor devolve só o número da análise: espera o resultado sem prender a conexão.
  // Devolve null se a pessoa trocou de perímetro no meio do caminho (a análise antiga é cancelada).
  const chkWait = async (job, token, fields) => {
    const url = `/sisgeo/conferencias/${job}`;
    Object.assign(chk, { job, jobStatus: '', canceling: false });
    chkRefresh();
    for (let fails = 0; ;) {
      await new Promise((done) => { setTimeout(done, 3000); });
      if (token !== chk.token) {
        post(`${url}/cancelar`, {}).catch(() => {});
        return null;
      }
      let body = null;
      let gone = '';
      try {
        const res = await fetch(url, { credentials: 'same-origin' });
        body = await res.json();
        if (!body.ok) gone = body.message || 'Não deu certo agora. Tente de novo em alguns minutos.';
      } catch {
        fails += 1;
        chk.offline = true;
        mgTick();
        if (fails >= 5) throw new Error('Sem conexão com o servidor. Confira a internet e tente de novo.');
        continue;
      }
      fails = 0;
      chk.offline = false;
      if (gone) throw new Error(gone);
      const { status, result, reserva, message } = body.data;
      if (status === 'pronto') return result;
      if (status !== chk.jobStatus) { chk.jobStatus = status; chkRefresh(); }
      if (status === 'cancelado') throw new Error('O mapa continua disponível.');
      if (status === 'erro') {
        if (reserva) return post('/sisgeo/conferir', { ...fields, reserva: '1' });
        throw new Error(message || 'Não deu certo agora. Tente de novo em alguns minutos.');
      }
    }
  };

  // Saiu da página no meio da análise: ninguém vai ver o resultado, então ela é cancelada e para de gerar custo.
  window.addEventListener('pagehide', () => {
    if (!chk.job) return;
    const body = new FormData();
    body.append('csrf_token', csrf);
    navigator.sendBeacon(`/sisgeo/conferencias/${chk.job}/cancelar`, body);
  });

  // Põe na tela a análise com IA, recém-feita ou guardada. Devolve false se a pessoa trocou de área no meio.
  const chkTake = async (data, token) => {
    chk.data = data;
    const eng = data.engine || {};
    const found = chkDoubts(data);
    chk.items = [...data.suggestions, ...found.items];
    chk.notes = found.notes;
    const cons = data.consolidated;
    let draft = null;
    if (cons?.overlay && cons.classes?.length) {
      try { draft = await chkDraft(cons); } catch (e) { console.warn('[SiSGeo] mapa consolidado não abriu', e); }
      if (token !== chk.token) return false;
    }
    if (draft) Object.assign(chk, { draft, showEng: !state.fixes.length });
    else if (eng.overlay) chk.eng = L.imageOverlay(eng.overlay, eng.overlay_bounds, { opacity: 0.85, interactive: false, className: 'aa-ck-engmap' });
    chk.pick = new Set(data.suggestions.filter((x) => x.confidence === 'alta').map((x) => x.id));
    return true;
  };
  const loadCheck = async () => {
    if (!state.perimeter || chk.loading) return;
    const token = chk.token;
    Object.assign(chk, { loading: true, error: '', jobStatus: '', canceling: false, offline: false, since: Date.now() });
    chkRefresh();
    try {
      const qs = new URLSearchParams(location.search);
      const motor = qs.get('motor') || '';
      // Testes do administrador: ?motor=4&fontes=emb,agro,mb11&perfil=1&cache=1 (consumo do Earth Engine e cache no console).
      const fields = { geometry: JSON.stringify(state.perimeter.geometry), motor, fontes: qs.get('fontes') || '', perfil: qs.get('perfil') || '', cache: qs.get('cache') || '' };
      let data = await post('/sisgeo/conferir', fields);
      if (data.job) {
        const { job } = data;
        try { data = await chkWait(job, token, fields); } finally { if (chk.job === job) chk.job = null; }
      }
      if (!data) return;
      if (motor) console.info(`[SiSGeo] motor ${data.engine_version}: ${data.elapsed_s}s · ${data.suggestions.length} sugestões`, data.suggestions.map((x) => `${x.kind} ${x.hectares ?? ''}`), data.engine.fontes || '', data.doubts ? `${data.doubts.length} dúvidas` : '', data.doubts || '', data.eecu_s != null ? `${data.eecu_s} EECU·s` : '', data.cache ? `cache: ${data.cache.modo} (${data.cache.blocos} blocos)` : '');
      if (token !== chk.token) return;
      state.fixes.forEach((x) => { delete x.sugestao; }); // eram das sugestões da análise anterior
      if (!await chkTake(data, token)) return;
    } catch (e) {
      if (token !== chk.token) return;
      if (chk.canceling) {
        Object.assign(chk, { loading: false, canceling: false });
        chkRefresh();
        mgHide();
        toast('Análise cancelada. Seu mapa continua igual.', 'ok');
        return;
      }
      // O motivo técnico do satélite fica no console; na tela, só o que fazer.
      console.warn('[SiSGeo]', e.message);
      chk.error = e.message.split(' Motivo: ')[0];
    }
    Object.assign(chk, { loading: false, canceling: false });
    if (chk.draft && !fx.on) { chkSwap(); mgDraw(); } else chkRefresh();
    mgFinish();
  };

  // ===== Botão e janela da análise =====
  // O servidor só informa fila, andamento e fim: a janela mostra isso e o tempo passado, sem porcentagem inventada.
  // Os textos que se alternam explicam como a análise funciona; não dizem em que parte ela está.
  const mg = document.querySelector('[data-aa-mg]');
  const mgBox = mg.querySelector('[data-aa-mg-box]');
  const mgUi = { open: false, kind: '', timer: 0, closing: 0, tip: -1 };
  const MG_STAR = '<svg class="aa-mg-star" viewBox="0 0 24 24" fill="currentColor" aria-hidden="true"><path d="M12 2.5c.9 5.2 3.4 7.9 9 9.5-5.6 1.6-8.1 4.3-9 9.5-.9-5.2-3.4-7.9-9-9.5 5.6-1.6 8.1-4.3 9-9.5Z"/></svg>';
  const MG_X = '<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true"><path d="m6 6 12 12M18 6 6 18"/></svg>';
  const MG_TIPS = [
    ['Mais de um olhar', 'O SiSGeo compara mapas e imagens de satélite de fontes diferentes antes de sugerir uma mudança.'],
    ['Cada planta tem seu jeito', 'Pasto, lavoura e mata aparecem de formas diferentes vistos do espaço. É isso que ajuda a separar um do outro.'],
    ['Procurando fileiras', 'Quando há imagem mais próxima, as fileiras de plantio ajudam a reconhecer café e pomar.'],
    ['Na dúvida, ele avisa', 'Se as imagens não dão certeza, a área aparece como dúvida, e não como mudança.'],
    ['Você decide', 'Nada muda no mapa sem você marcar e confirmar.'],
  ];
  // Pedaços coloridos da ilustração, em fração da caixa do imóvel. É desenho, não é o resultado.
  const MG_PARTS = [
    ['0,0 .34,0 .43,.4 .13,.52 0,.45', '#8E3B8C', 0.2], ['.34,0 .74,0 .79,.36 .43,.4', '#F2C230', 0.9], ['.74,0 1,0 1,.33 .79,.36', '#2F8F4E', 1.5],
    ['0,.45 .13,.52 .43,.4 .5,.81 0,.83', '#2F8F4E', 2.1], ['.43,.4 1,.33 1,.8 .5,.81', '#8E3B8C', 1.2], ['0,.83 .5,.81 1,.8 1,1 0,1', '#F2C230', 0.5],
  ];
  const plural = (n, one, many) => `${n} ${n === 1 ? one : many}`;
  const mgArt = (still) => {
    const geo = state.perimeter.geometry;
    const polys = geo.type === 'Polygon' ? [geo.coordinates] : geo.coordinates;
    const pts = polys.flatMap((p) => p[0]);
    const [xs, ys] = [pts.map((p) => p[0]), pts.map((p) => p[1])];
    const lim = (a) => a.reduce(([lo, hi], v) => [Math.min(lo, v), Math.max(hi, v)], [Infinity, -Infinity]);
    const [[x0, x1], [y0, y1]] = [lim(xs), lim(ys)];
    const kx = Math.cos((((y0 + y1) / 2) * Math.PI) / 180);
    const k = Math.min(240 / ((x1 - x0) * kx || 1e-9), 150 / (y1 - y0 || 1e-9));
    const [w, h] = [(x1 - x0) * kx * k, (y1 - y0) * k];
    const [ox, oy] = [(354 - w) / 2, (210 - h) / 2];
    const d = polys.flatMap((p) => p.map((ring) => {
      const step = Math.max(1, Math.ceil(ring.length / 400));
      return `M${ring.filter((_, i) => i % step === 0).map(([x, y]) => `${(ox + (x - x0) * kx * k).toFixed(1)} ${(oy + (y1 - y) * k).toFixed(1)}`).join('L')}Z`;
    })).join('');
    const parts = MG_PARTS.map(([p, c, dl]) => `<polygon class="aa-mg-part" points="${p.split(' ').map((q) => { const [a, b] = q.split(',').map(Number); return `${(ox + a * w).toFixed(1)},${(oy + b * h).toFixed(1)}`; }).join(' ')}" fill="${c}" stroke="#fff" stroke-opacity=".5" style="animation-delay:${dl}s"/>`).join('');
    return `<div class="aa-mg-art${still ? ' is-still' : ''}" aria-hidden="true"><div class="aa-mg-sky"></div>`
      + `<svg class="aa-mg-map" viewBox="0 0 354 210"><defs><clipPath id="aa-mg-clip"><path d="${d}" clip-rule="evenodd"/></clipPath><linearGradient id="aa-mg-beam"><stop offset="0" stop-color="#fff" stop-opacity="0"/><stop offset="1" stop-color="#fff" stop-opacity=".6"/></linearGradient></defs>`
      + `<path d="${d}" fill="#20382A" fill-opacity=".85" fill-rule="evenodd"/><g clip-path="url(#aa-mg-clip)">${parts}<g class="aa-mg-beam"><rect width="90" height="210" fill="url(#aa-mg-beam)"/><rect x="88" width="2.5" height="210" fill="#fff"/></g></g>`
      + `<path d="${d}" fill="none" stroke="#fff" stroke-width="2.5" stroke-linejoin="round"/></svg>${MG_STAR}${MG_STAR}${MG_STAR}</div>`;
  };
  const mgSecs = () => Math.max(0, Math.floor((Date.now() - (chk.since || Date.now())) / 1000));
  const mgTime = () => { const t = mgSecs(); return t < 60 ? `Há ${t} s` : `Há ${Math.floor(t / 60)} min ${String(t % 60).padStart(2, '0')} s`; };
  const mgStage = () => {
    if (chk.canceling) return { step: chk.jobStatus === 'na_fila' ? 0 : 1, title: 'Cancelando a análise', text: 'Só um instante.' };
    if (chk.jobStatus === 'na_fila') return { step: 0, title: 'Sua análise está na fila', text: 'Ela começa sozinha assim que houver vaga.' };
    if (chk.jobStatus === 'erro') return { step: 1, title: 'Analisando sua área', text: 'A primeira leitura não respondeu. Estamos tentando de outra forma.' };
    if (!chk.jobStatus && (chk.job || mgSecs() < 5)) return { step: 0, title: 'Começando sua análise', text: 'Estamos enviando o contorno do imóvel.' };
    return { step: 1, title: 'Analisando sua área', text: mgSecs() > 60 ? 'Áreas grandes demoram mais. A análise continua em andamento.' : `Estamos olhando cada pedaço ${state.result?.area_label ? `dos seus ${state.result.area_label.replace(/ ha$/, ' hectares')}` : 'do seu imóvel'}.` };
  };
  const mgSet = (box, key, text) => { const el = box.querySelector(`[data-mg="${key}"]`); if (el && el.textContent !== text) el.textContent = text; };
  // Cartão no alto da aba Uso do solo: convite, andamento ou erro. Some quando o resultado chega.
  const mgCard = () => {
    if (!state.result?.can_review || chk.data) return null;
    const card = document.createElement('div');
    card.className = 'aa-mg-card';
    card.innerHTML = '<b data-mg="title"></b><small data-mg="text"></small><span class="aa-mg-wrap"><button type="button" class="aa-mg-btn" data-mg-go></button></span>';
    const btn = card.querySelector('button');
    if (chk.loading) {
      mgSet(card, 'title', mgStage().title);
      mgSet(card, 'text', `${mgTime()} · toque para acompanhar`);
      btn.innerHTML = '<span class="aa-mg-spin" aria-hidden="true"></span>Ver andamento';
      btn.addEventListener('click', mgShow);
      return card;
    }
    mgSet(card, 'title', chk.error ? 'A análise não deu certo' : 'Faça uma análise premium do perímetro');
    mgSet(card, 'text', chk.error || 'O SiSGeo vai além da análise básica, com mais imagens de satélite. Leva alguns minutos.');
    btn.innerHTML = `${MG_STAR}${chk.error ? 'Tentar de novo' : 'Analisar com o SiSGeo'}${MG_STAR}`;
    btn.addEventListener('click', mgStart);
    return card;
  };
  const mgTick = () => {
    if (!chk.loading) { clearInterval(mgUi.timer); mgUi.timer = 0; return; }
    const st = mgStage();
    const card = $('.aa-mg-card');
    if (card) { mgSet(card, 'title', st.title); mgSet(card, 'text', `${mgTime()} · toque para acompanhar`); }
    if (!mgUi.open || mgUi.kind !== 'run') return;
    mgSet(mgBox, 'title', st.title);
    mgSet(mgBox, 'text', st.text);
    mgSet(mgBox, 'time', mgTime());
    mgSet(mgBox, 'live', chk.offline ? 'Reconectando…' : (chk.jobStatus === 'na_fila' ? 'Aguardando a vez' : 'Em andamento'));
    mgBox.querySelectorAll('[data-mg-step]').forEach((el, i) => { el.classList.toggle('is-done', i < st.step); el.classList.toggle('is-now', i === st.step); });
    const stop = mgBox.querySelector('[data-mg-cancel]');
    stop.hidden = !chk.job || chk.jobStatus === 'erro';
    stop.disabled = !!chk.canceling;
    stop.textContent = chk.canceling ? 'Cancelando…' : 'Cancelar';
    const tip = Math.floor(mgSecs() / 6) % MG_TIPS.length;
    if (tip === mgUi.tip) return;
    mgUi.tip = tip;
    const el = document.createElement('div');
    el.className = 'aa-mg-tip';
    el.innerHTML = `<b>${MG_TIPS[tip][0]}</b><p>${MG_TIPS[tip][1]}</p>`;
    mgBox.querySelector('[data-mg-tips]').replaceChildren(el);
  };
  const mgCancel = () => {
    if (!chk.job || chk.canceling) return;
    chk.canceling = true;
    mgTick();
    post(`/sisgeo/conferencias/${chk.job}/cancelar`, {}).catch(() => {
      if (!chk.loading) return;
      chk.canceling = false;
      mgTick();
      toast('Não deu para cancelar agora. Tente de novo.');
    });
  };
  const mgDraw = () => {
    if (!mgUi.open || !state.perimeter) return;
    const kind = chk.loading ? 'run' : (chk.data ? 'done' : (chk.error ? 'error' : ''));
    if (!kind) return;
    if (kind === mgUi.kind) { mgTick(); return; }
    Object.assign(mgUi, { kind, tip: -1 });
    const x = `<button type="button" class="aa-mg-x" data-mg-close aria-label="Fechar e continuar no mapa">${MG_X}</button>`;
    const h = '<h2 id="aa-mg-title" data-mg="title"></h2><p class="aa-mg-tx" role="status" data-mg="text"></p>';
    if (kind === 'run') {
      mgBox.innerHTML = `${x}${mgArt(false)}<div class="aa-mg-body">${h}`
        + `<div class="aa-mg-steps">${['Na fila', 'Analisando', 'Resultado'].map((n) => `<div class="aa-mg-step" data-mg-step><i></i><span>${n}</span></div>`).join('')}</div>`
        + '<div class="aa-mg-meta"><span data-mg="time"></span><span class="aa-mg-live"><i></i><span data-mg="live"></span></span></div>'
        + '<div class="aa-mg-tips"><small>Enquanto isso, veja como funciona</small><div data-mg-tips></div></div>'
        + '<div class="aa-mg-act"><button type="button" class="aa-mg-sec" data-mg-cancel hidden>Cancelar</button><button type="button" class="aa-mg-pri" data-mg-close data-mg-main>Continuar no mapa</button></div>'
        + '<p class="aa-mg-note">Pode fechar esta janela. Só não saia desta página, senão a análise para.</p></div>';
      mgBox.querySelector('[data-mg-cancel]').addEventListener('click', mgCancel);
    } else if (kind === 'done') {
      const [n, q] = [chkOpen().length, chk.notes.length];
      mgBox.innerHTML = `${x}${mgArt(true)}<div class="aa-mg-body"><span class="aa-mg-est">Estimativa</span>${h}`
        + (n || q ? `<div class="aa-mg-sum"><div><b>${n}</b><span>${n === 1 ? 'sugestão para marcar' : 'sugestões para marcar'}</span></div><div><b>${q}</b><span>${q === 1 ? 'dúvida para conferir' : 'dúvidas para conferir'}</span></div></div>` : '')
        + `<div class="aa-mg-act"><button type="button" class="aa-mg-pri" data-mg-see data-mg-main>${IC.check}Ver no mapa</button></div></div>`;
      mgSet(mgBox, 'title', n ? `Encontramos ${plural(n, 'área', 'áreas')} para você revisar` : (q ? `Encontramos ${plural(q, 'dúvida', 'dúvidas')} para você conferir` : 'Nenhuma mudança sugerida'));
      mgSet(mgBox, 'text', n ? 'Seu mapa ainda não mudou. Veja cada área e marque só o que estiver certo.'
        : (q ? 'Seu mapa não mudou. Veja cada dúvida e use Corrigir se precisar.' : 'As imagens combinam com o mapa atual. Confira em campo antes de usar no projeto.'));
      mgBox.querySelector('[data-mg-see]').addEventListener('click', () => {
        mgHide();
        if (tab !== 'uso') showTab('uso');
        $('[data-ck]')?.scrollIntoView({ block: 'start', behavior: mgStill() ? 'auto' : 'smooth' });
      });
    } else {
      mgBox.innerHTML = `${x}<div class="aa-mg-body is-error"><span class="aa-mg-warn">${IC.warn}</span>${h}`
        + '<div class="aa-mg-act"><button type="button" class="aa-mg-sec" data-mg-close>Fechar</button><button type="button" class="aa-mg-pri" data-mg-again data-mg-main>Tentar de novo</button></div></div>';
      mgSet(mgBox, 'title', 'Não deu certo desta vez');
      mgSet(mgBox, 'text', `${chk.error} Seu mapa continua igual e nada foi perdido.`);
      mgBox.querySelector('[data-mg-again]').addEventListener('click', mgStart);
    }
    mgBox.querySelectorAll('[data-mg-close]').forEach((b) => b.addEventListener('click', () => mgHide()));
    mgBox.scrollTop = 0;
    mgTick();
    mgBox.querySelector('[data-mg-main]').focus({ preventScroll: true });
  };
  const mgStill = () => matchMedia('(prefers-reduced-motion: reduce)').matches;
  const mgShow = () => {
    clearTimeout(mgUi.closing);
    Object.assign(mgUi, { open: true, kind: '', closing: 0 });
    mg.classList.remove('is-out');
    mg.hidden = false;
    mgDraw();
  };
  const mgHide = (now) => {
    if (!mgUi.open) return;
    mgUi.open = false;
    const end = () => { mg.hidden = true; mg.classList.remove('is-out'); mgBox.replaceChildren(); mgUi.closing = 0; };
    if (now || mgStill()) end();
    else { mg.classList.add('is-out'); mgUi.closing = setTimeout(end, 380); }
    $('[data-mg-go]')?.focus({ preventScroll: true });
  };
  const mgStart = () => {
    loadCheck();
    clearInterval(mgUi.timer);
    mgUi.timer = setInterval(mgTick, 1000);
    mgShow();
  };
  // Terminou: abre a janela com o resultado, menos quando a pessoa está no meio de outra coisa.
  const mgFinish = () => {
    if (mgUi.open) return;
    const busy = fx.on || !document.querySelector('[data-aa-ld]').hidden || !document.querySelector('[data-aa-sv]').hidden;
    if (busy) toast(chk.error ? 'A análise do SiSGeo não deu certo. Tente de novo em Uso do solo.' : 'A análise do SiSGeo ficou pronta. Veja em Uso do solo.', chk.error ? '' : 'ok');
    else mgShow();
  };
  mg.addEventListener('click', (e) => { if (e.target === mg) mgHide(); });
  mg.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') { e.stopPropagation(); mgHide(); return; }
    if (e.key !== 'Tab') return;
    const all = [...mgBox.querySelectorAll('button')].filter((b) => !b.hidden && !b.disabled);
    const [first, last] = [all[0], all[all.length - 1]];
    if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus(); }
    else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
  });

  const chkImpact = () => {
    const sel = chkOpen().filter((x) => chk.pick.has(x.id));
    const delta = {};
    sel.forEach((x) => {
      delta[x.to] = delta[x.to] || { name: x.to_name, color: x.to_color, v: 0 };
      delta[x.from] = delta[x.from] || { name: x.from_name, color: x.from_color, v: 0 };
      delta[x.to].v += x.hectares;
      delta[x.from].v -= x.hectares;
    });
    return { sel, rows: Object.values(delta).filter((d) => Math.abs(d.v) >= 0.01).sort((a, b) => b.v - a.v) };
  };

  const SEE_ICON = '<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="11" cy="11" r="7"/><path d="m20 20-3.5-3.5"/></svg>';
  const chkSee = (x) => map.fitBounds(L.geoJSON(x.shape).getBounds(), { padding: [90, 90], maxZoom: 17 });
  const chkFoot = (box) => {
    const { sel, rows } = chkImpact();
    const n = chkOpen().length;
    box.querySelector('[data-ck-imp]').innerHTML = sel.length
      ? rows.map((d) => `<span><i style="background:${esc(d.color)}"></i>${esc(d.name)} <b class="${d.v > 0 ? 'up' : 'dn'}">${d.v > 0 ? '+' : '−'}${fmtHa(Math.abs(d.v))}</b></span>`).join('')
      : '<span>Nenhuma marcada.</span>';
    const all = box.querySelector('[data-ck-all]');
    all.textContent = sel.length === n ? 'Desmarcar todas' : 'Marcar todas';
    const go = box.querySelector('[data-ck-go]');
    go.disabled = !sel.length || chk.busy;
    go.innerHTML = chk.busy
      ? '<span class="aa-spin" style="width:16px;height:16px;border-width:2px" aria-hidden="true"></span>Corrigindo…'
      : `${CHECK_ICON}Corrigir${sel.length ? ` ${sel.length === 1 ? '1 área' : `${sel.length} áreas`}` : ''}`;
  };

  const chkBox = () => {
    if (!chk.data) return null;
    const wrap = document.createElement('div');
    wrap.className = 'aa-ck';
    wrap.dataset.ck = '';
    wrap.innerHTML = '<div class="aa-sec">Revisão da imagem</div>';
    const line = (title, sub, tail) => `<div class="aa-lr is-static" style="grid-template-columns:14px minmax(0,1fr) auto"><span class="sw" style="background:#1F5FA8"></span><span class="n">${title}<small>${sub}</small></span>${tail || '<span></span>'}</div>`;
    const open = chkOpen();
    const engMap = !chk.eng && !chk.draft ? '' : `<label class="aa-ck-lb aa-ck-engt"><span class="aa-ck-tx"><b>Visão SiSGeo</b><small>Como o SiSGeo enxerga cada pedaço da área</small></span><input type="checkbox" role="switch" class="aa-sw-tg" data-eng${chk.showEng ? ' checked' : ''}></label>`;
    const bindEng = () => wrap.querySelector('[data-eng]')?.addEventListener('change', (e) => {
      chk.showEng = e.target.checked;
      if (!chk.draft) { chkDraw(); return; }
      chkSwap();
      $('[data-aa-rows] [data-eng]')?.focus({ preventScroll: true });
    });
    const say = (t) => `<p class="aa-ck-p">${t}</p>`;
    const engLine = engMap
      + (chk.data.engine?.reserva ? say('A leitura mais detalhada não respondeu agora. Esta revisão usou a leitura reserva do SiSGeo.') : '')
      + (chk.data.vision?.available === false ? say('Imagem de 2 m indisponível nesta área agora. A revisão usou as imagens de 10 m.') : '');
    const notes = !chk.notes.length ? '' : `<p class="aa-ck-p" style="margin-top:12px"><b>${chk.notes.length} ${chk.notes.length === 1 ? 'dúvida' : 'dúvidas'} para conferir.</b> Nada muda no mapa; use Corrigir se precisar.</p><div class="aa-ck-list">${chk.notes.map((x, i) => `<div class="aa-ck-it"><span class="aa-ck-lb is-note"><span class="aa-ck-tx"><b>${esc(x.hectares_label)}</b>${x.from_name ? ` <span class="sw" style="background:${esc(x.from_color)}"></span>${esc(x.from_name)}` : ''}<small class="is-full">${esc(x.head)}${x.why ? ` ${esc(x.why)}` : ''}</small></span></span>${x.shape && x.kind !== 'cobertura' ? `<button type="button" class="aa-ck-see" data-note="${i}" aria-label="Ver a dúvida de ${esc(x.hectares_label)} no mapa" title="Ver no mapa">${SEE_ICON}</button>` : ''}</div>`).join('')}</div>`;
    const bindNotes = () => wrap.querySelectorAll('[data-note]').forEach((b) => b.addEventListener('click', () => chkSee(chk.notes[b.dataset.note])));
    if (!open.length) {
      wrap.insertAdjacentHTML('beforeend', chk.done.size
        ? line('Sugestões aplicadas', 'Desfaça uma a uma em Corrigir, se precisar')
        : line('Nada para corrigir', `A imagem de ${esc(chk.data.year)} confirma o mapa`));
      wrap.insertAdjacentHTML('beforeend', engLine + notes);
      bindEng();
      bindNotes();
      return wrap;
    }
    const n = open.length;
    const high = open.filter((x) => x.confidence === 'alta').length;
    wrap.insertAdjacentHTML('beforeend', engLine + `<p class="aa-ck-p"><b>${n} ${n === 1 ? 'área' : 'áreas'} para revisar.</b> Marque as que quer corrigir.</p>`);
    bindEng();
    const list = document.createElement('div');
    list.className = 'aa-ck-list';
    open.forEach((x, i) => {
      const it = document.createElement('div');
      it.className = 'aa-ck-it';
      it.innerHTML = `<label class="aa-ck-lb"><span class="dt-chk"><input type="checkbox" class="dt-check"${chk.pick.has(x.id) ? ' checked' : ''}></span>`
        + `<span class="aa-ck-pin is-on" aria-hidden="true">${i + 1}</span>`
        + `<span class="aa-ck-tx"><b>${esc(x.hectares_label)}</b> <span class="sw" style="background:${esc(x.from_color)}"></span>${esc(x.from_name)} → <span class="sw" style="background:${esc(x.to_color)}"></span>${esc(x.to_name)} ${x.source_origin === 'visao_cbers_2m' && x.confidence === 'alta' ? '<small>Confirmado em imagem de 2 m</small>' : ''}${x.note ? `<small class="is-full">${esc(x.note)}</small>` : ''}</span></label>`
        + `<button type="button" class="aa-ck-see" aria-label="Ver a área ${i + 1} no mapa" title="Ver no mapa">${SEE_ICON}</button>`;
      it.querySelector('input').addEventListener('change', (e) => {
        if (e.target.checked) chk.pick.add(x.id); else chk.pick.delete(x.id);
        chkDraw();
        chkFoot(wrap);
      });
      it.querySelector('.aa-ck-see').addEventListener('click', () => chkSee(x));
      list.appendChild(it);
    });
    wrap.appendChild(list);
    wrap.insertAdjacentHTML('beforeend', '<div class="aa-ck-imp" data-ck-imp aria-live="polite"></div>'
      + '<div class="aa-ck-act"><button type="button" class="aa-ck-all" data-ck-all></button><button type="button" class="aa-ck-go" data-ck-go></button></div>');
    wrap.querySelector('[data-ck-all]').addEventListener('click', () => {
      const every = chkOpen().every((x) => chk.pick.has(x.id));
      chkOpen().forEach((x) => (every ? chk.pick.delete(x.id) : chk.pick.add(x.id)));
      chkRefresh();
    });
    wrap.querySelector('[data-ck-go]').addEventListener('click', chkApply);
    chkFoot(wrap);
    wrap.insertAdjacentHTML('beforeend', notes);
    bindNotes();
    return wrap;
  };

  async function chkApply() {
    const sel = chkOpen().filter((x) => chk.pick.has(x.id));
    if (!sel.length || chk.busy || fx.busy) return;
    const fixes = [...state.fixes, ...sel.map((x) => ({ geometry: x.geometry, to: x.to, reason: x.reason, sat: true, sugestao: String(x.id) }))];
    chk.busy = true;
    chkRefresh();
    try {
      const data = await post('/sisgeo/analisar', { geometry: JSON.stringify(state.perimeter.geometry), correcoes: JSON.stringify(fixes) });
      state.fixes = fixes;
      sel.forEach((x) => { chk.done.add(x.id); chk.pick.delete(x.id); });
      chk.busy = false;
      fxApply(data);
      toast(sel.length === 1 ? 'Correção aplicada. Dá para desfazer em Corrigir.' : `${sel.length} correções aplicadas. Dá para desfazer em Corrigir.`, 'ok');
    } catch (e) {
      chk.busy = false;
      toast(e.message);
    }
    chkRefresh();
  }

  fxBtn.addEventListener('click', () => (fx.on ? fxExit() : fxEnter()));
  $('[data-aa-fx-exit]').addEventListener('click', fxExit);
  fxNext.addEventListener('click', fxGo);
  fxBar.querySelector('[data-dp-done]').addEventListener('click', fxGo);
  fxBar.querySelector('[data-dp-undo]').addEventListener('click', () => { if (!fx.busy) fxEd.undo(); });
  fxBar.querySelector('[data-dp-remove]').addEventListener('click', () => { if (!fx.busy) fxEd.remove(); });
  fxBar.querySelector('[data-dp-clear]').addEventListener('click', () => { if (!fx.busy) fxEd.clear(); });
  fxBar.querySelector('[data-dp-cancel]').addEventListener('click', fxExit);
  $('[data-aa-fx-back]').addEventListener('click', () => {
    if (fx.busy) return;
    setError(fxErr, '');
    // Volta ao desenho com os cantos e a classe já escolhida.
    Object.assign(fx, { step: 1, measured: null, preview: null });
    fxDraw();
    fxRender();
  });

  // ---------------------------------------------------------------- laudo em PDF
  const ld = document.querySelector('[data-aa-ld]');
  const ldForm = ld.querySelector('[data-aa-ld-form]');
  const ldErr = ld.querySelector('[data-aa-ld-error]');
  const ldGo = ld.querySelector('[data-aa-ld-go]');
  const ldLogoInput = ld.querySelector('[data-aa-ld-logo]');
  const ldLogoImg = ld.querySelector('[data-aa-ld-logo-img]');
  const ldLogoName = ld.querySelector('[data-aa-ld-logo-name]');
  const ldLogoClear = ld.querySelector('[data-aa-ld-logo-clear]');
  const LD_KEEP = ['finalidade', 'tecnico', 'registro', 'modulo_fiscal'];
  const ldSave = ld.querySelector('[data-aa-ld-save]');
  const ldProp = ld.querySelector('[data-aa-ld-prop]');
  const ldCli = ld.querySelector('[data-aa-ld-cli]');
  const ldNew = ld.querySelector('[data-aa-ld-new]');
  const ldEsc = (v) => String(v == null ? '' : v).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const ldLinkSync = () => {
    show(ld.querySelector('[data-aa-ld-link]'), ldSave.checked);
    show(ld.querySelector('[data-aa-ld-newwrap]'), !ldProp.value);
  };
  // Sugere o nome registrado no INCRA quando o campo está vazio; sem registro, continua vazio.
  const nomeNoIncra = async (poe) => {
    const p = state.perimeter;
    const n = sigef && p ? await sigef.nome(p.geometry) : '';
    if (n && state.perimeter === p) poe(n);
  };
  const ldAuto = { imovel: '', proprietario: '' };
  // imóvel em condomínio: o campo Proprietário leva os proprietários cadastrados, não só o cliente
  const ldDono = (pid) => ((records.properties || []).find((p) => String(p.id) === String(pid)) || {}).owners_label || '';
  let ldOf = null;
  const ldFillAuto = (name, value) => {
    const el = ldForm.elements[name];
    if (!value || (el.value.trim() && el.value.trim() !== ldAuto[name])) return;
    el.value = value;
    ldAuto[name] = value;
  };
  const ldLinkFill = () => {
    const pid = state.perimeter && state.perimeter.property_id ? String(state.perimeter.property_id) : '';
    const cid = state.perimeter && state.perimeter.client_id ? String(state.perimeter.client_id) : '';
    ldProp.innerHTML = '<option value="">Não está em Imóveis</option>' + records.properties.map((p) => `<option value="${p.id}">${ldEsc(p.name)}</option>`).join('');
    ldCli.innerHTML = '<option value="">Sem cliente</option>' + records.clients.map((c) => `<option value="${c.id}">${ldEsc(c.name)}</option>`).join('');
    ldProp.value = pid;
    ldCli.value = cid || (records.properties.find((p) => String(p.id) === pid) || {}).client_id || '';
    if (pid) ldFillAuto('imovel', (records.properties.find((p) => String(p.id) === pid) || {}).name);
    const dono = ldDono(pid) || (ldCli.value && (records.clients.find((c) => String(c.id) === ldCli.value) || {}).name);
    if (dono) ldFillAuto('proprietario', dono);
    if (!ldForm.elements.imovel.value.trim()) nomeNoIncra((n) => { if (!ld.hidden) ldFillAuto('imovel', n); });
    ldLinkSync();
    ldItems();
  };
  // Dados do cadastro que entram no laudo: uma chave por dado; o que falta tem o botão Preencher.
  const SI = window.SisgeoImovel;
  const ldOff = new Set(['cpf']);  // CPF ou CNPJ só entra se a pessoa ligar
  let ldDraft = {};  // preenchido na janela quando a fazenda ainda não está em Imóveis
  let ldDraftOf = null;
  const ldRows = ld.querySelector('[data-aa-ld-rows]');
  const ldClient = () => records.clients.find((c) => String(c.id) === ldCli.value) || null;
  const ldLand = () => {
    const p = records.properties.find((x) => String(x.id) === ldProp.value);
    const car = (state.perimeter && state.perimeter.car_number) || '';
    return p ? { ...p, car_number: p.car_number || car } : { car_number: car, location: (state.perimeter && state.perimeter.location) || '', ...ldDraft };
  };
  const ldData = () => {
    const c = ldClient(); const m = ldLand();
    const ha = (n, t) => (n ? `${SI.num(n)} ha ${t}` : '');
    return [
      { k: 'cli', t: 'Cliente', v: c ? c.name : '', part: 'identificacao', out: { cliente: c && c.name } },
      { k: 'cpf', t: 'CPF ou CNPJ do cliente', v: c ? c.document_label : '', part: 'cliente', out: { documento: c && c.document } },
      { k: 'car', t: 'Número do CAR', v: m.car_number, part: 'car', out: { car_number: m.car_number } },
      { k: 'ccir', t: 'CCIR', v: fmtCcir(m.ccir_number), part: 'registros', out: { ccir: m.ccir_number } },
      { k: 'itr', t: 'ITR / NIRF / CIB', v: m.itr_number, part: 'registros', out: { itr: m.itr_number } },
      { k: 'mat', t: 'Matrícula e cartório', v: [m.registration, m.registry_office].filter(Boolean).join(' · '), part: 'registros', out: { matricula: m.registration, cartorio: m.registry_office } },
      { k: 'areas', t: 'Reserva legal e APP', v: [ha(m.legal_reserve_ha, 'de reserva'), ha(m.app_ha, 'de APP')].filter(Boolean).join(' · '), part: 'car', out: { reserva_legal_ha: m.legal_reserve_ha, app_ha: m.app_ha } },
    ];
  };
  const ldItems = () => {
    const car = state.perimeter && state.perimeter.geometry;
    if (ldDraftOf !== car) { ldDraft = {}; ldDraftOf = car; }
    ldRows.innerHTML = ldData().map((i) => (i.v
      ? `<label class="aa-chv"><span class="tx">${i.t}<small>${ldEsc(i.v)}</small></span><input type="checkbox" role="switch" data-ld-item="${i.k}"${ldOff.has(i.k) ? '' : ' checked'}></label>`
      : `<div class="aa-chv"><span class="tx">${i.t}<small>Não informado</small></span><button type="button" class="aa-chv-fill" data-ld-fill="${i.k}" aria-label="Preencher ${i.t}">Preencher</button></div>`)).join('');
  };
  ldRows.addEventListener('change', (e) => { const k = e.target.dataset.ldItem; if (k) { if (e.target.checked) ldOff.delete(k); else ldOff.add(k); } });
  ldRows.addEventListener('click', (e) => {
    const b = e.target.closest('[data-ld-fill]');
    if (!b) return;
    const item = ldData().find((i) => i.k === b.dataset.ldFill);
    const prop = records.properties.find((x) => String(x.id) === ldProp.value);
    const before = new Set(ldData().filter((i) => i.v).map((i) => i.k));
    const done = (msg) => {
      ldData().forEach((i) => { if (i.v && !before.has(i.k) && (i.k !== 'cpf' || item.k === 'cpf')) ldOff.delete(i.k); });
      ldItems();
      toast(msg, 'ok');
      const next = ldRows.querySelector(`[data-ld-item="${item.k}"],[data-ld-fill="${item.k}"]`);
      if (next) next.focus({ preventScroll: true });
    };
    const take = (d) => { records.clients = d.clients || records.clients; records.properties = d.properties || records.properties; };
    const pickClient = (id) => {
      ldCli.innerHTML = '<option value="">Sem cliente</option>' + records.clients.map((c) => `<option value="${c.id}">${ldEsc(c.name)}</option>`).join('');
      ldCli.value = id ? String(id) : '';
      const c = ldClient();
      if (c) ldFillAuto('proprietario', ldDono(ldProp.value) || c.name);
    };
    if (item.part === 'cliente' || (item.k === 'cli' && !prop)) {
      SI.abrir('cliente', { csrf, cliente: item.k === 'cpf' ? ldClient() : null, sub: 'Depois de salvar, você volta para o laudo.', aoSalvar: (out) => { take(out.data); pickClient(out.id); done('Cliente salvo.'); } });
      return;
    }
    SI.abrir(item.part, {
      csrf, imovel: prop || { ...ldLand(), id: null }, clientes: records.clients, avisa: (m) => toast(m, 'ok'), aoMudarClientes: (c) => { records.clients = c; },
      aoSalvar: (out) => {
        if (out.valores) {
          const v = { ...out.valores };
          ['legal_reserve_ha', 'app_ha'].forEach((k) => { if (k in v) v[k] = SI.lerNum(v[k]); });
          Object.assign(ldDraft, v);
          done('Dado incluído neste laudo.');
          return;
        }
        take(out.data);
        const now = records.properties.find((x) => x.id === out.id);
        if (item.k === 'cli' && now) pickClient(now.client_id);
        done('Cadastro do imóvel atualizado.');
      },
    });
  });
  ldSave.addEventListener('change', ldLinkSync);
  ldProp.addEventListener('change', () => {
    const p = records.properties.find((x) => String(x.id) === ldProp.value);
    if (p) { ldFillAuto('imovel', p.name); if (p.client_id) { ldCli.value = String(p.client_id); ldCli.dispatchEvent(new Event('change')); } }
    ldLinkSync();
    ldItems();
  });
  ldCli.addEventListener('change', () => {
    const c = records.clients.find((x) => String(x.id) === ldCli.value);
    if (c) ldFillAuto('proprietario', ldDono(ldProp.value) || c.name);
    ldItems();
  });
  let ldLogo = '';
  let ldLast = null;
  const ldSaved = () => { try { return JSON.parse(localStorage.getItem('aa-laudo') || '{}'); } catch { return {}; } };
  const ldSetError = (msg) => { ldErr.textContent = msg || ''; ldErr.hidden = !msg; };
  const ldSetLogo = (data, name) => {
    ldLogo = data || '';
    ldLogoImg.hidden = !ldLogo;
    if (ldLogo) ldLogoImg.src = ldLogo; else ldLogoImg.removeAttribute('src');
    ldLogoName.textContent = ldLogo ? (name || 'Logotipo escolhido') : 'Opcional · PNG ou JPG';
    ldLogoClear.hidden = !ldLogo;
  };
  // Empresa de assistência técnica: logotipo e técnico padrão já vêm escolhidos em cada laudo; dá para trocar aqui.
  const office = (() => { try { return JSON.parse(document.getElementById('aa-office').textContent); } catch { return { logo: '', technicians: [] }; } })();
  let ldOfficeLogo = null;
  let ldLogoAuto = false;
  const ldLoadLogo = () => {
    ldOfficeLogo = ldOfficeLogo || fetch(office.logo, { credentials: 'same-origin' }).then((r) => { if (!r.ok) throw new Error('logo'); return r.blob(); })
      .then((b) => new Promise((ok, no) => { const fr = new FileReader(); fr.onload = () => ok(String(fr.result)); fr.onerror = no; fr.readAsDataURL(b); })).catch(() => { ldOfficeLogo = null; return ''; });
    return ldOfficeLogo.then((data) => { if (ldLogoAuto && data) ldSetLogo(data, 'Logotipo da empresa'); });
  };
  const ldFillOffice = () => {
    const t = office.technicians[0];
    if (t) { ldForm.elements.tecnico.value = t.name; ldForm.elements.registro.value = t.registry; }
    ldLogoAuto = !!office.logo;
    if (ldLogoAuto) { ldSetLogo('', ''); ldLogoName.textContent = 'Logotipo da empresa'; ldLoadLogo(); }
  };
  ldForm.elements.tecnico.addEventListener('input', (e) => {
    const t = office.technicians.find((x) => x.name === e.target.value);
    if (t) ldForm.elements.registro.value = t.registry;
  });
  const ldBusy = (on) => {
    ldGo.disabled = on;
    ldGo.querySelector('span').textContent = on ? 'Gerando o laudo…' : 'Gerar PDF';
    const icon = ldGo.querySelector('svg, .aa-ld-spin');
    if (on && icon && icon.tagName.toLowerCase() === 'svg') { const sp = document.createElement('i'); sp.className = 'aa-ld-spin'; sp.setAttribute('aria-hidden', 'true'); icon.replaceWith(sp); ldGo._icon = icon; }
    if (!on && ldGo._icon) { ldGo.querySelector('.aa-ld-spin')?.replaceWith(ldGo._icon); ldGo._icon = null; }
  };
  const ldShow = () => {
    ldLast = document.activeElement;
    ld.hidden = false;
    requestAnimationFrame(() => ld.classList.add('is-on'));
  };
  const ldOpen = () => {
    if (lf.job && ['na_fila', 'processando', 'erro'].includes(lf.job.status)) { lfRender(); ldShow(); return; }
    if (lf.job) { lf.job = null; lfKeep(); lfRender(); }
    if (!state.perimeter || !views.uso.data) return;
    if (ldOf !== state.perimeter) {  // outra área: o nome sugerido para a anterior não vale mais
      if (ldForm.elements.imovel.value === ldAuto.imovel) ldForm.elements.imovel.value = '';
      ldOf = state.perimeter;
    }
    const saved = ldSaved();
    LD_KEEP.forEach((k) => { if (saved[k] != null && ldForm.elements[k]) ldForm.elements[k].value = saved[k]; });
    const car = state.perimeter.car_number || '';
    if (car && saved.imoveis && saved.imoveis[car]) {
      ldForm.elements.imovel.value = SI.nome(saved.imoveis[car].imovel);
      ldForm.elements.proprietario.value = saved.imoveis[car].proprietario || '';
    }
    ldSetLogo(saved.logo || '', saved.logo_name || '');
    ldFillOffice();
    ldLinkFill();
    const hint = ld.querySelector('[data-aa-ld-relevo-hint]');
    hint.textContent = views.relevo.data ? 'Declividade e aptidão' : 'Será calculado agora';
    ld.querySelector('[data-aa-ld-restr-hint]').textContent = views.restr.data ? `${views.restr.data.checks.length} ${views.restr.data.checks.length === 1 ? 'base consultada' : 'bases consultadas'}${restrWhen(views.restr.data) ? ` em ${restrWhen(views.restr.data).toLocaleDateString('pt-BR')}` : ''}` : 'Consulta agora as bases escolhidas';
    ldSetError('');
    ldBusy(false);
    ldLast = document.activeElement;
    ld.hidden = false;
    requestAnimationFrame(() => ld.classList.add('is-on'));
    setTimeout(() => ldForm.elements.imovel.focus(), 60);
  };
  const ldClose = () => {
    ld.classList.remove('is-on');
    setTimeout(() => { ld.hidden = true; }, matchMedia('(prefers-reduced-motion: reduce)').matches ? 0 : 220);
    if (ldLast) ldLast.focus();
  };
  $('[data-aa-laudo]').addEventListener('click', ldOpen);
  ld.querySelectorAll('[data-aa-ld-close]').forEach((b) => b.addEventListener('click', ldClose));
  ld.addEventListener('click', (e) => { if (e.target === ld && !ldGo.disabled) ldClose(); });
  document.addEventListener('keydown', (e) => { if (e.key === 'Escape' && !ld.hidden && !ldGo.disabled) ldClose(); });
  ld.querySelector('[data-aa-ld-logo-pick]').addEventListener('click', () => ldLogoInput.click());
  ldLogoClear.addEventListener('click', () => { ldLogoAuto = false; ldSetLogo('', ''); });
  ldLogoInput.addEventListener('change', () => {
    const file = ldLogoInput.files[0];
    ldLogoInput.value = '';
    if (!file) return;
    if (!/^image\/(png|jpeg)$/.test(file.type)) { ldSetError('Use um logotipo em PNG ou JPG.'); return; }
    if (file.size > 1024 * 1024) { ldSetError('O logotipo passa de 1 MB. Use uma imagem menor.'); return; }
    const reader = new FileReader();
    reader.onload = () => { ldSetError(''); ldLogoAuto = false; ldSetLogo(String(reader.result), file.name); };
    reader.readAsDataURL(file);
  });
  ldForm.addEventListener('submit', async (e) => {
    e.preventDefault();
    if (ldGo.disabled) return;
    const f = ldForm.elements;
    if (!f.imovel.value.trim()) { ldSetError('Informe o nome do imóvel.'); f.imovel.focus(); return; }
    ldSetError('');
    ldBusy(true);
    const withRelief = f.incluir_relevo.checked;
    const withRestr = f.incluir_restricoes.checked;
    if (withRelief && !views.relevo.data) {
      await loadRelief();
      if (!views.relevo.data) { ldBusy(false); ldSetError('Não consegui calcular o relevo agora. Tente de novo ou desligue Relevo.'); return; }
    }
    if (withRestr && !views.restr.data) {
      await loadLazy('restr');
      if (!views.restr.data) { ldBusy(false); ldSetError('Não consegui consultar as restrições agora. Tente de novo ou desligue Restrições.'); return; }
    }
    if (ldLogoAuto && !ldLogo) await ldLoadLogo();
    f.imovel.value = SI.nome(f.imovel.value);
    const form = { imovel: f.imovel.value, proprietario: f.proprietario.value.trim(), finalidade: f.finalidade.value.trim(),
      tecnico: f.tecnico.value.trim(), registro: f.registro.value.trim(), modulo_fiscal: f.modulo_fiscal.value.trim(),
      observacoes: f.observacoes.value.trim(), incluir_relevo: withRelief, incluir_restricoes: withRestr, incluir_benfeitorias: f.incluir_benfeitorias.checked, incluir_incra: f.incluir_incra.checked, logo: ldLogo,
      salvar: ldSave.checked, imovel_id: ldSave.checked ? ldProp.value : '', cliente_id: ldSave.checked ? ldCli.value : '', cadastrar_imovel: ldSave.checked && !ldProp.value && ldNew.checked,
      cadastro: Object.assign({}, ...ldData().filter((i) => i.v && !ldOff.has(i.k)).map((i) => i.out)), dados_imovel: ldProp.value ? null : ldDraft };
    const saved = ldSaved();
    LD_KEEP.forEach((k) => { saved[k] = form[k]; });
    saved.logo = ldLogoAuto ? '' : ldLogo;  // o da empresa vem sempre do cadastro
    saved.logo_name = saved.logo ? ldLogoName.textContent : '';
    const car = state.perimeter.car_number || '';
    if (car) { saved.imoveis = saved.imoveis || {}; saved.imoveis[car] = { imovel: form.imovel, proprietario: form.proprietario }; }
    try { localStorage.setItem('aa-laudo', JSON.stringify(saved)); } catch { /* sem espaço: segue sem guardar */ }
    const pick = (d, keys) => Object.fromEntries(keys.map((k) => [k, d ? d[k] : null]));
    const dados = {
      form,
      perimeter: pick(state.perimeter, ['geometry', 'label', 'location', 'car_number', 'car_status', 'source']),
      uso: { ...pick(views.uso.data, ['classes', 'overlays', 'overlay_bounds', 'source', 'source_key', 'image_year', 'corrections']), revisao_source: state.fixes.some((x) => x.sat) ? chk.data?.source || '' : '' },
      relevo: withRelief ? pick(views.relevo.data, ['classes', 'overlays', 'overlay_bounds', 'aptitude', 'summary', 'legal', 'source']) : null,
      benfeitorias: bf.data && f.incluir_benfeitorias.checked ? pick(bf.data, ['count', 'count_label', 'area_m2', 'area_label', 'share', 'sizes', 'overlay', 'overlay_bounds', 'source', 'min_confidence', 'height_summary', 'reference_year']) : null,
      restricoes: withRestr ? (() => {
        const r = pick(views.restr.data, ['checks', 'overlays', 'overlay_bounds', 'bioma', 'counts', 'consulted_at', 'source']);
        if (prodesColor && r.overlays) {
          r.prodes_color = prodesColor;
          r.overlays = r.overlays.map((o) => (o.key.startsWith('prodes:') && o.key !== 'prodes:antigo'
            ? { ...o, color: prodesColor, image: recolored(o.key, prodesColor) || o.image } : o));
        }
        return r;
      })() : null,
    };
    const body = new FormData();
    body.append('csrf_token', csrf);
    body.append('dados', JSON.stringify(dados));
    try {
      let res;
      try {
        res = await fetch('/sisgeo/laudo', { method: 'POST', body, credentials: 'same-origin' });
      } catch {
        throw new Error('Sem conexão com o servidor. Confira a internet e tente de novo.');
      }
      const data = await res.json().catch(() => ({}));
      if (!res.ok || !data.pedido) throw new Error(data.message || 'Não consegui pedir o laudo agora. Tente de novo em alguns minutos.');
      ldBusy(false);
      lfStart(data.pedido, { cliente_id: form.cliente_id, imovel: form.imovel });
    } catch (err) {
      ldBusy(false);
      ldSetError(err.message);
    }
  });

  // ---------------------------------------------------------------- laudo em fila: acompanha, baixa sozinho e avisa no canto
  const lfView = ld.querySelector('[data-lf-view]');
  const lfFormBody = ld.querySelector('[data-lf-form]');
  const lfFoots = [...ld.querySelectorAll('[data-lf-foot]')];
  const lfChip = document.querySelector('[data-lf-chip]');
  const lfToastEl = document.querySelector('[data-lf-toast]');
  const ldTitle = ld.querySelector('#aa-ld-title');
  const ldSub = ldTitle.nextElementSibling;
  const LD_TITLE = [ldTitle.textContent, ldSub.textContent];
  const LF_KEY = 'aa-laudo-pedido';
  const LF_STAGES = ['Preparando os dados', 'Juntando as imagens de satélite', 'Desenhando os mapas', 'Montando as páginas', 'Conferindo o PDF'];
  const lf = { job: null, extra: {}, timer: 0, chipOff: false, toastTimer: 0, busy: false };
  const lfKeep = () => {
    try {
      if (lf.job) sessionStorage.setItem(LF_KEY, JSON.stringify({ id: lf.job.id, extra: lf.extra, baixado: !!lf.baixado }));
      else sessionStorage.removeItem(LF_KEY);
    } catch { /* navegador sem espaço: o acompanhamento segue só nesta página */ }
  };
  const lfToast = (msg) => {
    lfToastEl.querySelector('[data-lf-toast-text]').textContent = msg;
    lfToastEl.hidden = false;
    clearTimeout(lf.toastTimer);
    lf.toastTimer = setTimeout(() => { lfToastEl.hidden = true; }, 4200);
  };
  const lfTime = (s) => (s < 60 ? 'menos de 1 minuto' : `cerca de ${Math.round(s / 60)} ${Math.round(s / 60) === 1 ? 'minuto' : 'minutos'}`);
  const lfStageText = (j) => `${j.etapa || LF_STAGES[0]} · ${j.progresso || 0}%`;
  const lfMode = () => (lf.job ? ({ na_fila: 'andando', processando: 'andando', erro: 'erro', pronto: 'pronto' }[lf.job.status] || 'form') : 'form');
  const lfRender = () => {
    const j = lf.job;
    const mode = lfMode();
    const small = matchMedia('(max-width: 639px)').matches;
    lfFormBody.hidden = mode !== 'form';
    lfView.hidden = mode === 'form';
    lfFoots.forEach((f) => { f.hidden = f.dataset.lfFoot !== mode; });
    if (mode === 'form') { ldTitle.textContent = LD_TITLE[0]; ldSub.textContent = LD_TITLE[1]; lfChip.hidden = true; return; }
    const name = j.imovel || lf.extra.imovel || '';
    ldTitle.textContent = mode === 'pronto' ? 'Laudo pronto' : 'Laudo pedido';
    ldSub.textContent = name;
    const kind = j.status === 'na_fila' ? 'fila' : j.status === 'processando' ? 'montando' : mode;
    lfView.querySelectorAll('[data-lf-card]').forEach((c) => { c.hidden = c.dataset.lfCard !== kind; });
    lfView.querySelector('[data-lf-pos]').textContent = `${j.posicao || 1}º`;
    lfView.querySelector('[data-lf-time]').textContent = lfTime(j.estimativa_s || 0);
    lfView.querySelector('[data-lf-stage]').textContent = lfStageText(j);
    const bar = lfView.querySelector('[data-lf-bar]');
    bar.setAttribute('aria-valuenow', String(j.progresso || 0));
    bar.querySelector('i').style.width = `${j.progresso || 0}%`;
    lfView.querySelector('[data-lf-err]').textContent = j.mensagem || 'A imagem de satélite não respondeu agora. Seus dados continuam guardados: é só tentar de novo, sem preencher nada.';
    lfView.querySelector('[data-lf-done-title]').textContent = j.numero ? `Laudo nº ${j.numero} pronto` : 'Laudo pronto';
    lfView.querySelector('[data-lf-done-text]').textContent = j.salvo ? 'O PDF foi baixado e está salvo em Laudos do cliente.' : 'O PDF foi baixado.';
    const step = { fila: 0, montando: 1, pronto: 3, erro: 1 }[kind];
    lfView.querySelectorAll('[data-lf-steps] li').forEach((li, i) => {
      li.className = i < step ? 'done' : i === step ? 'on' : '';
      li.querySelector('i').textContent = i < step ? '✓' : String(i + 1);
    });
    lfView.querySelector('[data-lf-steps]').hidden = mode !== 'andando';
    lfView.querySelector('[data-lf-note]').hidden = mode !== 'andando';
    ld.querySelector('[data-lf-cancel]').hidden = j.status !== 'na_fila';
    // aviso do canto: só com a janela fechada
    lfChip.hidden = !ld.hidden || lf.chipOff;
    lfChip.classList.toggle('is-ok', mode === 'pronto');
    lfChip.classList.toggle('is-err', mode === 'erro');
    lfChip.querySelector('[data-lf-ring]').hidden = mode !== 'andando';
    lfChip.querySelector('[data-lf-chip-ok]').hidden = mode !== 'pronto';
    lfChip.querySelector('[data-lf-chip-err]').hidden = mode !== 'erro';
    const R = 2 * Math.PI * 16;
    const frac = kind === 'fila' ? 0.08 : (j.progresso || 0) / 100;
    lfChip.querySelector('[data-lf-arc]').setAttribute('stroke-dasharray', `${(R * frac).toFixed(1)} ${R.toFixed(1)}`);
    lfChip.querySelector('[data-lf-ring-text]').textContent = kind === 'fila' ? `${j.posicao || 1}º` : `${j.progresso || 0}%`;
    lfChip.querySelector('[data-lf-chip-title]').textContent = {
      fila: 'Laudo na fila', montando: 'Montando o laudo',
      pronto: small || !j.numero ? 'Laudo pronto' : `Laudo nº ${j.numero} pronto`, erro: small ? 'Não deu certo' : 'Não deu para montar o laudo',
    }[kind];
    lfChip.querySelector('[data-lf-chip-sub]').textContent = {
      fila: `${j.posicao || 1}º da fila${name ? ` · ${name}` : ''}`, montando: lfStageText(j),
      pronto: small ? `${j.numero ? `Nº ${j.numero} · ` : ''}baixado` : `Baixado agora${j.salvo ? ' · salvo em Laudos' : ''}`,
      erro: 'Seus dados continuam guardados',
    }[kind];
    lfChip.querySelector('[data-lf-chip-download]').hidden = mode !== 'pronto';
    lfChip.querySelector('[data-lf-chip-close]').hidden = mode !== 'pronto';
    const open = lfChip.querySelector('[data-lf-chip-open]');
    open.hidden = mode === 'pronto';
    open.textContent = mode === 'erro' ? 'Ver' : 'Abrir';
  };
  const lfDownload = async (auto) => {
    const j = lf.job;
    if (!j || lf.busy) return;
    lf.busy = true;
    try {
      const res = await fetch(`/sisgeo/laudo/pedido/${encodeURIComponent(j.id)}/pdf`, { credentials: 'same-origin' });
      if (!res.ok) {
        const data = await res.json().catch(() => ({}));
        throw new Error(data.message || 'Não consegui baixar o PDF agora. Tente de novo.');
      }
      const blob = await res.blob();
      const name = (/filename="([^"]+)"/.exec(res.headers.get('Content-Disposition') || '') || [])[1] || 'laudo.pdf';
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url;
      a.download = name;
      document.body.appendChild(a);
      a.click();
      a.remove();
      setTimeout(() => URL.revokeObjectURL(url), 30000);
      lf.baixado = true;
      lfKeep();
      if (auto) lfToast(j.numero ? `PDF do laudo nº ${j.numero} baixado${j.salvo ? ' e salvo em Laudos' : ''}` : 'PDF do laudo baixado');
      else lfToast('PDF baixado de novo');
    } catch (err) {
      toast(err.message);
    } finally {
      lf.busy = false;
    }
  };
  const lfDone = (j) => {
    const newProp = j.imovel_id ? String(j.imovel_id) : '';
    const cli = lf.extra.cliente_id;
    if (newProp && state.perimeter && !records.properties.some((p) => String(p.id) === newProp)) {
      records.properties.push({ ...ldLand(), id: Number(newProp), name: j.imovel || lf.extra.imovel, client_id: cli ? Number(cli) : null });
    }
    if (newProp && state.perimeter) { state.perimeter.property_id = Number(newProp); state.perimeter.client_id = cli ? Number(cli) : state.perimeter.client_id; }
  };
  const lfPoll = async () => {
    clearTimeout(lf.timer);
    const j = lf.job;
    if (!j || !['na_fila', 'processando'].includes(j.status)) return;
    let next = j;
    try {
      const res = await fetch(`/sisgeo/laudo/pedido/${encodeURIComponent(j.id)}`, { credentials: 'same-origin', cache: 'no-store' });
      const data = await res.json().catch(() => ({}));
      if (res.status === 404) { lf.job = null; lfKeep(); lfRender(); return; }
      if (res.ok && data.pedido) next = data.pedido;
    } catch { /* sem rede agora: pergunta de novo em seguida */ }
    if (lf.job !== j) return;  // cancelado ou trocado enquanto perguntava
    lf.job = next;
    lfKeep();
    if (next.status === 'pronto') {
      lfDone(next);
      lf.chipOff = false;
      if (!ld.hidden) ldClose();
      lfRender();
      if (!lf.baixado) lfDownload(true);
      return;
    }
    lfRender();
    if (['na_fila', 'processando'].includes(next.status)) lf.timer = setTimeout(lfPoll, document.hidden ? 5000 : 1500);
  };
  const lfStart = (job, extra) => {
    lf.job = job;
    lf.extra = extra || {};
    lf.baixado = false;
    lf.chipOff = false;
    lfKeep();
    lfRender();
    lf.timer = setTimeout(lfPoll, 1200);
  };
  const lfPost = async (path) => {
    const body = new FormData();
    body.append('csrf_token', csrf);
    const res = await fetch(`/sisgeo/laudo/pedido/${encodeURIComponent(lf.job.id)}/${path}`, { method: 'POST', body, credentials: 'same-origin' });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.message || 'Não consegui agora. Tente de novo.');
    return data;
  };
  ld.querySelector('[data-lf-cancel]').addEventListener('click', async (e) => {
    const btn = e.currentTarget;
    btn.disabled = true;
    clearTimeout(lf.timer);
    try {
      await lfPost('cancelar');
      lf.job = null;
      lfKeep();
      ldClose();
      lfRender();
      lfToast('Pedido cancelado. Nada foi gerado.');
    } catch (err) {
      toast(err.message);
      lfPoll();
    } finally {
      btn.disabled = false;
    }
  });
  ld.querySelector('[data-lf-retry]').addEventListener('click', async (e) => {
    const btn = e.currentTarget;
    btn.disabled = true;
    try {
      const data = await lfPost('tentar');
      lfStart(data.pedido, lf.extra);
    } catch (err) {
      toast(err.message);
    } finally {
      btn.disabled = false;
    }
  });
  ld.querySelector('[data-lf-download]').addEventListener('click', () => lfDownload(false));
  lfChip.querySelector('[data-lf-chip-download]').addEventListener('click', () => lfDownload(false));
  lfChip.querySelector('[data-lf-chip-open]').addEventListener('click', () => { lfChip.hidden = true; ldShow(); });
  lfChip.querySelector('[data-lf-chip-close]').addEventListener('click', () => { lf.chipOff = true; lfChip.hidden = true; if (lfMode() === 'pronto') { lf.job = null; lfKeep(); } });
  // A janela fechada mostra o aviso do canto; aberta, o próprio acompanhamento.
  new MutationObserver(() => { if (lf.job) lfRender(); }).observe(ld, { attributes: true, attributeFilter: ['hidden'] });
  addEventListener('resize', () => { if (lf.job) lfRender(); });
  try {
    const kept = JSON.parse(sessionStorage.getItem(LF_KEY) || 'null');
    if (kept && kept.id) {
      lf.job = { id: kept.id, status: 'na_fila' };
      lf.extra = kept.extra || {};
      lf.baixado = !!kept.baixado;
      if (lf.baixado) lf.chipOff = true;
      lfPoll();
    }
  } catch { /* nada guardado */ }

  // ---------------------------------------------------------------- salvar análise (Imóveis + cliente)
  const sv = document.querySelector('[data-aa-sv]');
  const svForm = sv.querySelector('[data-aa-sv-form]');
  const svErr = sv.querySelector('[data-aa-sv-error]');
  const svGo = sv.querySelector('[data-aa-sv-go]');
  const svCli = sv.querySelector('[data-aa-sv-cli]');
  const svName = svForm.elements.name;
  [svName, ldForm.elements.imovel].forEach(SI.arrumaNome);
  const svBtn = $('[data-aa-save]');
  let svLast = null;
  const svSetError = (msg) => { svErr.textContent = msg || ''; svErr.hidden = !msg; };
  const svSync = () => {
    const on = !!(state.perimeter && state.perimeter.property_id);
    svBtn.classList.toggle('is-saved', on);
    show(svBtn.querySelector('[data-aa-save-ic]'), !on);
    show(svBtn.querySelector('[data-aa-save-ic-on]'), on);
    svBtn.querySelector('[data-aa-save-label]').textContent = on ? 'Salva' : 'Salvar';
    svBtn.title = on ? 'Salva em Imóveis. Toque para trocar o cliente ou o nome.' : 'Salvar em Imóveis, ligada a um cliente';
  };
  const svFillClients = (sel) => {
    svCli.innerHTML = '<option value="">Sem cliente</option>' + records.clients.map((c) => `<option value="${c.id}">${ldEsc(c.name)}</option>`).join('');
    svCli.value = sel ? String(sel) : '';
  };
  const svBusy = (on, text) => {
    svGo.disabled = on;
    sv.querySelector('[data-aa-sv-go-label]').textContent = on ? text : 'Salvar análise';
  };
  const svOpen = () => {
    const p = state.perimeter;
    if (!p) return;
    const prop = p.property_id ? records.properties.find((x) => x.id === p.property_id) : null;
    const saved = ldSaved();
    const fromLaudo = p.car_number && saved.imoveis && saved.imoveis[p.car_number] ? saved.imoveis[p.car_number].imovel : '';
    const generic = /^(área desenhada|área analisada)$/i.test(p.label || '') || p.label === p.location;
    svName.value = SI.nome((prop && prop.name) || fromLaudo || (generic ? '' : p.label));
    if (!svName.value) nomeNoIncra((n) => { if (!sv.hidden && !svName.value.trim()) svName.value = n; });
    svFillClients((prop && prop.client_id) || p.client_id || '');
    const car = p.car_number ? `CAR ${p.car_number.slice(0, 11)}…${p.car_number.slice(-4)}` : p.source;
    sv.querySelector('[data-aa-sv-area]').innerHTML = `<span class="ic" aria-hidden="true"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round"><path d="M4 7 9 4l11 4-2 12-12-2z"/></svg></span>
      <div><b>${ldEsc(p.area_label || '')}${p.location ? ` · ${ldEsc(p.location)}` : ''}</b>${ldEsc(prop ? `Já está em Imóveis · ${car || ''}` : car || '')}</div>`;
    svSetError('');
    setTimeout(() => svName.focus(), 40);
    svBusy(false);
    svLast = document.activeElement;
    sv.hidden = false;
    requestAnimationFrame(() => sv.classList.add('is-on'));
  };
  const svClose = () => {
    if (svGo.disabled) return;
    sv.classList.remove('is-on');
    setTimeout(() => { sv.hidden = true; }, matchMedia('(prefers-reduced-motion: reduce)').matches ? 0 : 220);
    if (svLast) svLast.focus({ preventScroll: true });
  };
  svBtn.addEventListener('click', svOpen);
  sv.querySelector('[data-aa-sv-close]').addEventListener('click', svClose);
  sv.querySelector('[data-aa-sv-new]').addEventListener('click', () => SI.abrir('cliente', {
    csrf, sub: 'Depois de salvar, ele já fica escolhido nesta análise.', cidade: (state.perimeter && state.perimeter.location) || '',
    aoSalvar: (out) => {
      records.clients = out.data.clients || []; records.properties = out.data.properties || records.properties;
      svFillClients(out.id); toast('Cliente cadastrado e escolhido.', 'ok');
    },
  }));
  sv.querySelector('[data-aa-sv-cancel]').addEventListener('click', svClose);
  sv.addEventListener('click', (e) => { if (e.target === sv) svClose(); });
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape' || sv.hidden || svGo.disabled) return;
    svClose();
  });
  const svPost = async (url, fields) => {
    const body = new FormData();
    body.append('csrf_token', csrf);
    Object.entries(fields).forEach(([k, v]) => body.append(k, v == null ? '' : v));
    let res;
    try { res = await fetch(url, { method: 'POST', body, credentials: 'same-origin' }); } catch { throw new Error('Sem conexão com o servidor. Confira a internet e tente de novo.'); }
    const out = await res.json().catch(() => ({}));
    if (!res.ok || !out.ok) throw new Error(out.message || 'Não consegui salvar agora. Tente de novo em alguns minutos.');
    if (out.data) {
      records.clients = out.data.clients || [];
      records.properties = out.data.properties || records.properties;
    }
    return out;
  };
  svForm.addEventListener('submit', async (e) => {
    e.preventDefault();
    if (svGo.disabled || !state.perimeter) return;
    const name = SI.nome(svName.value);
    if (!name) { svSetError('Informe o nome do imóvel.'); svName.focus(); return; }
    svSetError('');
    svBusy(true, 'Salvando…');
    const p = state.perimeter;
    try {
      const out = await svPost('/sisgeo/salvar', {
        geometry: JSON.stringify(p.geometry), name, client_id: svCli.value, imovel_id: p.property_id || '',
        car_number: p.car_number || '', location: p.location || '', source: p.source || '',
      });
      p.property_id = out.id;
      p.client_id = svCli.value ? Number(svCli.value) : null;
      p.label = name;
      const title = $('[data-aa-title]');
      if (title) title.textContent = name;
      svSync();
      svBusy(false);
      svClose();
      const cli = svCli.value ? svCli.options[svCli.selectedIndex].textContent : '';
      toast(cli ? `Análise salva em Imóveis · ${name} · ${cli}.` : `Análise salva em Imóveis · ${name}.`, 'ok');
    } catch (err) { svBusy(false); svSetError(err.message); }
  });

  $('[data-aa-new]').addEventListener('click', () => {
    root.classList.remove('is-idle');
    fxExit();
    collapse(false, false);
    state.fixes = [];
    bfReset();
    chkReset();
    clearOverlays();
    if (state.shape) map.removeLayer(state.shape);
    Object.assign(state, { perimeter: null, result: null, shape: null });
    show($('[data-aa-result]'), false);
    show($('[data-aa-actions]'), false);
    show($('[data-aa-confirm]'), false);
    arrive();
    $('[data-aa-title]').textContent = 'Nova análise';
    root.classList.remove('is-result');
    setError(errEntry, '');
  });

  // ---------------------------------------------------------------- régua
  // Cada clique marca um ponto e soma o trecho; clicar no primeiro ponto fecha a área. Arrastar ajusta e clicar num ponto o remove.
  // As contas são sobre a forma real da Terra (geodesia.js), não sobre o desenho plano do mapa.
  const msBox = $('[data-aa-ms]'), msBtn = $('[data-aa-ruler]');
  const ms = { on: false, pts: [], closed: false, hist: [], folded: false, layer: L.layerGroup(), lines: L.layerGroup() };
  const dec2 = (n) => Number(n).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const msDist = (m) => (m < 1000 ? `${dec2(m)} m` : `${dec2(m / 1000)} km`);
  const msSnap = () => { ms.hist.push({ pts: ms.pts.slice(), closed: ms.closed }); if (ms.hist.length > 60) ms.hist.shift(); };
  const msPanel = () => {
    const n = ms.pts.length, len = sfGeodesia.length(ms.pts, ms.closed), total = $('[data-ms-total]');
    $('[data-ms-title]').textContent = ms.closed ? 'Área medida' : 'Medir distância';
    $('[data-ms-hint]').textContent = ms.closed ? 'Arraste os pontos para ajustar. Clique em um para remover.'
      : n === 0 ? 'Clique no mapa para marcar o primeiro ponto.'
      : n === 1 ? 'Clique no próximo ponto.'
      : n === 2 ? 'Continue clicando para somar trechos.'
      : 'Clique no primeiro ponto para fechar e ver a área.';
    total.classList.toggle('is-empty', n < 2);
    if (ms.closed) {
      const m2 = sfGeodesia.area(ms.pts);
      total.textContent = m2 < 10000 ? `${dec2(m2)} m²` : fmtHa(m2 / 10000);
      $('[data-ms-sub]').textContent = `Perímetro ${msDist(len)}`;
    } else {
      total.textContent = msDist(len);
      $('[data-ms-sub]').textContent = len >= 1000 ? `${dec2(len)} m` : `${n} ${n === 1 ? 'ponto' : 'pontos'}`;
    }
    $('[data-ms-undo]').disabled = !ms.hist.length;
    $('[data-ms-clear]').disabled = !n;
  };
  const msLines = () => {
    ms.lines.clearLayers();
    const path = ms.closed ? [...ms.pts, ms.pts[0]] : ms.pts;
    if (path.length > 1) {
      if (ms.closed) L.polygon(ms.pts, { stroke: false, fillColor: '#9BCB6B', fillOpacity: 0.28, interactive: false }).addTo(ms.lines);
      L.polyline(path, { color: '#FFFFFF', weight: 6, opacity: 0.95, interactive: false }).addTo(ms.lines);
      L.polyline(path, { color: '#446A36', weight: 3, interactive: false }).addTo(ms.lines);
    }
    for (let i = 1; i < path.length; i += 1) {
      const a = map.latLngToLayerPoint(path[i - 1]), b = map.latLngToLayerPoint(path[i]);
      if (a.distanceTo(b) < 74) continue;  // trecho curto na tela: o rótulo cobriria a linha
      L.marker(map.layerPointToLatLng(a.add(b).divideBy(2)), {
        icon: L.divIcon({ className: '', iconSize: [0, 0], html: `<div class="aa-ms-tt">${msDist(sfGeodesia.distance(path[i - 1], path[i]))}</div>` }), interactive: false, keyboard: false,
      }).addTo(ms.lines);
    }
    msPanel();
  };
  const msRender = () => {
    geoHide();  // o valor da etiqueta vale para a medida anterior; volta no próximo movimento do mouse
    ms.layer.clearLayers();
    ms.pts.forEach((p, i) => {
      const closes = i === 0 && !ms.closed && ms.pts.length > 2;
      const m = L.marker(p, {
        icon: L.divIcon({ className: '', iconSize: [28, 28], iconAnchor: [14, 14], html: `<div class="aa-ms-pt${closes ? ' is-close' : ''}"></div>` }),
        draggable: true, keyboard: false, title: closes ? 'Fechar e medir a área' : 'Arraste para ajustar ou clique para remover',
      });
      m.on('click', (e) => {
        L.DomEvent.stop(e);
        msSnap();
        if (closes) ms.closed = true;
        else { ms.pts.splice(i, 1); if (ms.pts.length < 3) ms.closed = false; }
        msRender();
      });
      m.on('mouseover', () => { if (!ms.drag) aimTo(ms.pts[i]); });
      m.on('dragstart', () => { msSnap(); ms.drag = true; aimTo(null); });
      m.on('drag', (e) => { ms.pts[i] = e.target.getLatLng(); msLines(); });
      m.on('dragend', () => { ms.drag = false; });
      m.addTo(ms.layer);
    });
    msLines();
    if (ms.closed || !ms.pts.length) aimTo(null); else aimDraw();
  };
  // Linha discreta do último ponto até o ponteiro. Ela persegue o ponteiro com suavidade, em vez de pular com ele.
  const aim = { line: L.polyline([], { color: '#F3F5F2', weight: 2, opacity: 0.8, dashArray: '1 7', lineCap: 'round', interactive: false, className: 'aa-ms-aim' }), at: null, to: null, raf: 0, last: 0 };
  const calm = window.matchMedia('(prefers-reduced-motion: reduce)');
  const aimDraw = () => {
    const from = ms.pts[ms.pts.length - 1], on = ms.on && !!from && !ms.closed && !!aim.to;
    const el = aim.line.getElement();
    if (el) el.classList.toggle('is-on', on);
    if (on) aim.line.setLatLngs([from, aim.at]);
    return on;
  };
  const aimStep = (now) => {
    aim.raf = 0;
    if (!aim.to) return;
    const k = calm.matches ? 1 : 1 - Math.exp(-Math.min(64, now - aim.last) / 70);  // mesmo ritmo em telas de 60 ou 120 quadros
    aim.last = now;
    const a = map.latLngToContainerPoint(aim.at), b = map.latLngToContainerPoint(aim.to);
    const there = a.distanceTo(b) < 0.5;
    aim.at = there || k === 1 ? aim.to : L.latLng(aim.at.lat + (aim.to.lat - aim.at.lat) * k, aim.at.lng + (aim.to.lng - aim.at.lng) * k);
    if (aimDraw() && aim.at !== aim.to) aim.raf = requestAnimationFrame(aimStep);
  };
  const aimTo = (ll) => {
    if (!ms.on || ms.closed || !ms.pts.length || !geoHover.matches) ll = null;
    if (ll && !aim.to) aim.at = ms.pts[ms.pts.length - 1];  // nasce no ponto e cresce até o ponteiro
    aim.to = ll;
    if (!ll) { aimDraw(); return; }
    if (!aim.raf) { aim.last = performance.now(); aim.raf = requestAnimationFrame(aimStep); }
  };
  const aimMove = (e) => { if (!ms.drag) aimTo(e.latlng); };
  const aimOut = () => aimTo(null);

  const msClick = (e) => {
    if (geo.dismiss || ms.closed) return;
    const last = ms.pts[ms.pts.length - 1];
    if (last && map.latLngToContainerPoint(last).distanceTo(e.containerPoint) < 4) return;  // clique duplo no mesmo lugar
    msSnap();
    ms.pts.push(e.latlng);
    msRender();
  };
  const msUndo = () => { const h = ms.hist.pop(); if (h) { ms.pts = h.pts; ms.closed = h.closed; msRender(); } };
  // Na etiqueta do mouse: quanto a medida terá se clicar ali.
  const msLive = (ll) => (ms.on && ms.pts.length && !ms.closed ? msDist(sfGeodesia.length([...ms.pts, ll])) : '');
  const msKey = (e) => {
    if (e.target.closest && e.target.closest('input, textarea, select')) return;
    if (e.key === 'Escape') msExit(true);
    else if ((e.key === 'z' || e.key === 'Z') && (e.ctrlKey || e.metaKey)) { e.preventDefault(); msUndo(); }
  };
  function msEnter() {
    if (ms.on || state.draw || fx.on) return;
    v3.leave(true);
    ms.on = true;
    ms.folded = root.classList.contains('is-result') && !root.classList.contains('is-collapsed') && root.querySelector('.aa-stage').clientWidth < 1060;
    if (ms.folded) collapse(true, false);  // sem espaço para os dois painéis: o resultado se recolhe e volta ao sair
    root.classList.add('is-measuring');
    msBtn.setAttribute('aria-pressed', 'true');
    aim.line.addTo(map);
    ms.lines.addTo(map);
    ms.layer.addTo(map);
    map.doubleClickZoom.disable();
    map.on('click', msClick);
    map.on('mousemove', aimMove);
    geo.box.addEventListener('mouseleave', aimOut);
    map.on('zoomend', msLines);
    document.addEventListener('keydown', msKey);
    show(msBox, true);
    msRender();
  }
  function msExit(focus) {
    if (!ms.on) return;
    ms.on = false;
    Object.assign(ms, { pts: [], hist: [], closed: false, drag: false });
    ms.layer.clearLayers(); ms.lines.clearLayers();
    map.removeLayer(ms.layer); map.removeLayer(ms.lines);
    map.doubleClickZoom.enable();
    map.off('click', msClick);
    map.off('mousemove', aimMove);
    geo.box.removeEventListener('mouseleave', aimOut);
    cancelAnimationFrame(aim.raf);
    Object.assign(aim, { at: null, to: null, raf: 0 });
    map.removeLayer(aim.line);
    map.off('zoomend', msLines);
    document.removeEventListener('keydown', msKey);
    root.classList.remove('is-measuring');
    msBtn.setAttribute('aria-pressed', 'false');
    show(msBox, false);
    if (ms.folded) collapse(false, false, true);
    ms.folded = false;
    if (focus === true) msBtn.focus({ preventScroll: true });
  }
  msBtn.addEventListener('click', () => (ms.on ? msExit(true) : msEnter()));
  $('[data-ms-undo]').addEventListener('click', msUndo);
  $('[data-ms-clear]').addEventListener('click', () => { msSnap(); ms.pts = []; ms.closed = false; msRender(); });
  $('[data-ms-exit]').addEventListener('click', () => msExit(true));

  // ---------------------------------------------------------------- coordenada do ponto
  // Desligada até a pessoa escolher um formato no botão do ponteiro. Ligada, acompanha o mouse e o clique copia.
  // Graus decimais e graus, minutos e segundos saem como o Google Maps lê. A escolha fica guardada neste aparelho.
  // Desenhando ou corrigindo, o clique marca um canto: a coordenada aparece, mas não é copiada.
  const geo = { el: $('[data-aa-geo]'), tx: $('[data-aa-geo-tx]'), say: $('[data-aa-geo-say]'), box: map.getContainer(), pt: null, timer: 0, dismiss: false, kind: '' };
  const gms = (v, pos, neg) => {
    const c = Math.round(Math.abs(v) * 360000), two = (n) => String(n).padStart(2, '0');  // em centésimos de segundo, para nunca sair 60"
    return `${Math.floor(c / 360000)}°${two(Math.floor(c / 6000) % 60)}'${((c % 6000) / 100).toFixed(2).padStart(5, '0')}"${v < 0 ? neg : pos}`;
  };
  const geoText = (ll, kind = geo.kind) => {
    const p = ll.wrap();
    if (kind === 'gms') return `${gms(p.lat, 'N', 'S')} ${gms(p.lng, 'E', 'W')}`;
    if (kind === 'utm') { const u = sfGeodesia.utm(p); return u ? `${u.zone}${u.band} ${Math.round(u.e)} E, ${Math.round(u.n)} N` : ''; }
    return kind ? `${p.lat.toFixed(6)}, ${p.lng.toFixed(6)}` : '';
  };
  const geoMarking = () => !!state.draw || fx.on || ms.on;
  const geoHover = window.matchMedia('(hover: hover) and (pointer: fine)');
  const geoDraw = (pt) => {
    geo.pt = pt;
    if (!geo.el.classList.contains('is-ok')) {
      const ll = map.containerPointToLatLng(pt), text = msLive(ll) || geoText(ll);
      if (!text) { geo.el.classList.remove('is-on'); return; }
      geo.tx.textContent = text;
    }
    geo.el.classList.toggle('is-marking', geoMarking());
    const w = geo.el.offsetWidth, h = geo.el.offsetHeight, W = geo.box.clientWidth, H = geo.box.clientHeight;
    const x = pt.x + 18 + w > W - 8 ? pt.x - w - 14 : pt.x + 18;
    const y = pt.y + 20 + h > H - 8 ? pt.y - h - 14 : pt.y + 20;
    geo.el.style.transform = `translate(${Math.max(8, Math.min(x, W - w - 8))}px,${Math.max(8, y)}px)`;
    geo.el.classList.add('is-on');
  };
  const geoHide = () => { geo.pt = null; geo.el.classList.remove('is-on'); };
  map.on('mousemove', (e) => { if (geoHover.matches) geoDraw(e.containerPoint); });
  map.on('moveend zoomend', () => { if (geo.pt) { if (geoHover.matches) geoDraw(geo.pt); else geoHide(); } });
  geo.box.addEventListener('mouseleave', geoHide);
  // O clique que só fecha um menu ou um balão aberto não copia.
  geo.box.addEventListener('pointerdown', () => { geo.dismiss = baseBox.classList.contains('is-open') || coord.classList.contains('is-open') || !!pops.el || !!geo.box.querySelector('.leaflet-popup'); }, true);
  map.on('click', async (e) => {
    if (!geo.kind || geoMarking() || geo.dismiss || !e.originalEvent) return;
    const text = geoText(e.latlng);
    if (!text) return;
    const ok = await copyText(text);
    if (!ok) { toast(`Não consegui copiar. Anote: ${text}`); return; }
    const ring = document.createElement('i');
    ring.className = 'aa-geo-ring';
    ring.style.left = `${e.containerPoint.x}px`;
    ring.style.top = `${e.containerPoint.y}px`;
    geo.el.before(ring);
    setTimeout(() => ring.remove(), 700);
    geo.el.classList.add('is-ok');
    geo.tx.textContent = `Copiado: ${text}`;
    geo.say.textContent = `Coordenada ${text} copiada.`;
    geoDraw(geoHover.matches && geo.pt ? geo.pt : e.containerPoint);
    clearTimeout(geo.timer);
    geo.timer = setTimeout(() => {
      geo.el.classList.remove('is-ok');
      geo.say.textContent = '';
      if (geo.pt && geoHover.matches) geoDraw(geo.pt); else geoHide();
    }, 2000);
  });
  // Rodapé: usa o formato escolhido no botão do ponteiro; sem escolha, graus, minutos e segundos.
  const rodape = window.sfRodape({ map, el: $('[data-aa-rodape]'), texto: (ll) => geoText(ll, geo.kind || 'gms') });
  // Botão e menu do formato
  const coord = $('[data-aa-coord]'), coordBtn = $('[data-aa-coord-btn]'), coordOpts = $$('[data-aa-coord-opt]');
  const coordOpen = (on) => {
    coord.classList.toggle('is-open', on);
    coordBtn.setAttribute('aria-expanded', String(on));
    if (on) coordOpts.find((b) => b.dataset.aaCoordOpt === geo.kind).focus({ preventScroll: true });
  };
  const coordSet = (kind) => {
    const opt = coordOpts.find((b) => b.dataset.aaCoordOpt === kind) || coordOpts[coordOpts.length - 1];
    geo.kind = opt.dataset.aaCoordOpt;
    coordOpts.forEach((b) => b.setAttribute('aria-checked', String(b === opt)));
    coordBtn.classList.toggle('is-active', !!geo.kind);
    coordBtn.setAttribute('aria-label', `Coordenada do ponteiro: ${geo.kind ? opt.querySelector('span').firstChild.textContent : 'desligada'}`);
    clearTimeout(geo.timer);
    geo.el.classList.remove('is-ok');
    geoHide();
    rodape.refaz();
  };
  coordBtn.addEventListener('click', () => coordOpen(!coord.classList.contains('is-open')));
  coordOpts.forEach((b) => b.addEventListener('click', () => {
    coordSet(b.dataset.aaCoordOpt);
    try { localStorage.setItem('aa-coord', geo.kind); } catch { /* sem armazenamento: vale só nesta visita */ }
    coordOpen(false);
    coordBtn.focus({ preventScroll: true });
  }));
  document.addEventListener('click', (e) => { if (!coord.contains(e.target)) coordOpen(false); });
  document.addEventListener('keydown', (e) => {
    if (!coord.classList.contains('is-open')) return;
    const step = { ArrowDown: 1, ArrowUp: -1 }[e.key];
    if (step) coordOpts[(coordOpts.indexOf(document.activeElement) + step + coordOpts.length) % coordOpts.length].focus();
    else if (e.key === 'Escape') { coordOpen(false); coordBtn.focus({ preventScroll: true }); }
    else { if (e.key === 'Tab') coordOpen(false); return; }
    e.preventDefault();
    e.stopImmediatePropagation();  // o Esc que fecha o menu não encerra a régua nem o desenho
  }, true);
  let coordSaved = '';
  try { coordSaved = localStorage.getItem('aa-coord') || ''; } catch { /* ok */ }
  coordSet(coordSaved);

  // ---------------------------------------------------------------- visão 3D
  // Desenhar, corrigir e medir são feitos no mapa plano: ao começar, a tela volta sozinha para o 2D.
  const v3Btn = $('[data-aa-3d]'), v3Spin = $('[data-aa-3d-spin]'), v3North = $('[data-aa-3d-north]'), v3Relief = $('[data-aa-3d-relief]');
  const v3 = window.sfMapa3d({
    flat: map, stage: root.querySelector('.aa-stage'), calm, say: (msg) => toast(msg),
    shape: () => state.shape,
    pads: () => {
      if (level() === 'half' || !phone() && level() !== 'hidden') return padding(root.classList.contains('is-result') ? 'result' : 'entry');
      return phone() ? { paddingTopLeft: [16, 76], paddingBottomRight: [16, level() === 'brief' ? 170 : 110] } : { paddingTopLeft: [90, 110], paddingBottomRight: [60, 90] };
    },
    turned: (deg) => { v3North.firstElementChild.style.transform = `rotate(${-deg}deg)`; },
    changed: (v) => {
      const on = v.on && !v.leaving;
      root.classList.toggle('is-3d', on);
      v3Btn.classList.toggle('is-busy', v.busy);
      v3Btn.setAttribute('aria-busy', String(v.busy));
      v3Btn.setAttribute('aria-pressed', String(on));
      $('[data-aa-3d-label]').textContent = on ? 'Voltar ao 2D' : 'Ver em 3D';
      $('[data-aa-fab-kit]').classList.toggle('is-busy', v.busy);
      v3Btn.title = on ? 'Voltar para o mapa 2D' : 'Ver o terreno em 3D';
      v3Spin.setAttribute('aria-pressed', String(v.spin));
      v3Spin.title = v.spin ? 'Parar de girar' : 'Girar em volta da área';
      v3Spin.setAttribute('aria-label', v3Spin.title);
      rodape.visao3d(on ? v.map : null);
      if (on) { geoHide(); coordOpen(false); openPicker(false); map.closePopup(); }
      syncZoomBtns();
    },
  });
  v3Btn.addEventListener('click', () => {
    if (v3.on || v3.busy) { v3.leave(); return; }
    msExit();
    v3.enter();
  });
  // ---------------------------------------------------------------- celular: “⋯” e “Mapa e ferramentas”
  const moreBtn = $('[data-aa-more]'), kitBtn = $('[data-aa-fab-kit]'), kit = $('[data-aa-kit]'), actions = $('[data-aa-actions]');
  const menuOpen = (on) => {
    root.classList.toggle('is-menu', on);
    moreBtn.setAttribute('aria-expanded', String(on));
    if (!on) closePop();
  };
  const kitOpen = (on, focus) => {
    if (root.classList.contains('is-kit') === on) return;
    root.classList.toggle('is-kit', on);
    kitBtn.setAttribute('aria-expanded', String(on));
    if (on) { kit.setAttribute('role', 'dialog'); kit.setAttribute('aria-labelledby', 'aa-kit-t'); renderFoot(); } else { kit.removeAttribute('role'); kit.removeAttribute('aria-labelledby'); coordOpen(false); }
    if (on) $('[data-aa-kit-x]').focus({ preventScroll: true }); else if (focus) kitBtn.focus({ preventScroll: true });
  };
  moreBtn.addEventListener('click', () => menuOpen(!root.classList.contains('is-menu')));
  actions.addEventListener('click', (e) => { const b = e.target.closest('button'); if (b && !b.matches('[data-aa-src-btn],[data-aa-car-copy]')) menuOpen(false); });
  kitBtn.addEventListener('click', () => kitOpen(true));
  $('[data-aa-kit-x]').addEventListener('click', () => kitOpen(false, true));
  $('[data-aa-scrim]').addEventListener('click', () => { menuOpen(false); kitOpen(false); });
  [msBtn, v3Btn].forEach((b) => b.addEventListener('click', () => kitOpen(false)));
  $('[data-aa-fab-2d]').addEventListener('click', () => v3.leave());
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    if (root.classList.contains('is-menu')) { menuOpen(false); moreBtn.focus({ preventScroll: true }); }
    kitOpen(false, true);
  });
  pull([kit.querySelector('.aa-sheet-handle'), kit.querySelector('.aa-kit-h')], kit, { ready: () => root.classList.contains('is-kit'), down: () => kitOpen(false) });
  // Girar e norte ficam à mão sobre o mapa no celular e no tablet em pé; no computador, junto das outras ferramentas.
  const small = window.matchMedia('(max-width: 1023px)');
  const place = () => {
    menuOpen(false);
    kitOpen(false);
    if (small.matches) $('[data-aa-fab]').append(v3Spin, v3North); else v3Btn.after(v3Spin, v3North);
  };
  small.addEventListener('change', place);
  place();

  v3Spin.addEventListener('click', v3.turnAround);
  v3North.addEventListener('click', v3.north);
  const v3Show = () => {
    const k = Number(v3Relief.value), text = `${k.toLocaleString('pt-BR')}×`;
    v3Relief.style.setProperty('--p', `${((k - 1) / 2) * 100}%`);
    $('[data-aa-3d-relief-out]').textContent = text;
    v3Relief.setAttribute('aria-valuetext', k === 1 ? 'Relevo real' : `Relevo realçado ${text}`);
    $('[data-aa-3d-relief-label]').textContent = k === 1 ? 'Relevo real' : 'Realçado';
    v3.setRelief(k);
  };
  v3Relief.addEventListener('input', v3Show);
  v3Show();

  goLabel();
})();
