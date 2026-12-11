/* Análise de área (em teste): perímetro → conferir → uso do solo por satélite. */
(() => {
  const root = document.querySelector('[data-aa]');
  if (!root || !window.L) return;
  const $ = (sel) => root.querySelector(sel);
  const $$ = (sel) => [...root.querySelectorAll(sel)];
  const csrf = root.dataset.csrf;
  const phone = () => window.matchMedia('(max-width: 639px)').matches;
  const wide = () => window.matchMedia('(min-width: 1024px)').matches;

  const map = L.map('aa-map', { zoomControl: false, attributionControl: true, minZoom: 3 }).setView([-14.5, -51], 4);
  L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}', { maxZoom: 19, attribution: 'Imagens &copy; Esri' }).addTo(map);
  L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/Reference/World_Boundaries_and_Places/MapServer/tile/{z}/{y}/{x}', { maxZoom: 19, opacity: 0.85 }).addTo(map);
  $$('[data-aa-zoom]').forEach((b) => b.addEventListener('click', () => map.setZoom(map.getZoom() + Number(b.dataset.aaZoom))));

  const state = { mode: 'car', file: null, perimeter: null, result: null, overlays: {}, shape: null, draw: null };
  const show = (el, on) => { if (el) el.hidden = !on; };
  const setError = (el, msg) => { el.textContent = msg || ''; el.hidden = !msg; };
  const errEntry = $('[data-aa-error]');

  const padding = (kind) => {
    if (phone()) return { paddingTopLeft: [20, 120], paddingBottomRight: [20, Math.round(root.querySelector('.aa-stage').clientHeight * (kind === 'result' ? 0.64 : 0.3))] };
    if (kind === 'result') return { paddingTopLeft: [90, 110], paddingBottomRight: [470, 40] };
    return wide() ? { paddingTopLeft: [580, 110], paddingBottomRight: [40, 120] } : { paddingTopLeft: [40, 110], paddingBottomRight: [40, 220] };
  };

  // ---------------------------------------------------------------- etapas
  const setStep = (n) => $$('[data-aa-step]').forEach((s) => {
    const k = Number(s.dataset.aaStep);
    s.classList.toggle('is-on', k === n);
    s.classList.toggle('is-done', k < n);
  });

  const goLabel = () => {
    const label = { car: 'Buscar perímetro', arquivo: 'Ler arquivo', desenho: 'Começar a desenhar' }[state.mode];
    $('[data-aa-go-label]').textContent = label;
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
  ['dragenter', 'dragover'].forEach((ev) => drop.addEventListener(ev, (e) => { e.preventDefault(); drop.classList.add('is-over'); }));
  ['dragleave', 'drop'].forEach((ev) => drop.addEventListener(ev, (e) => { e.preventDefault(); drop.classList.remove('is-over'); }));
  drop.addEventListener('drop', (e) => { if (e.dataTransfer.files[0]) pickFile(e.dataTransfer.files[0]); });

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

  const usePerimeter = (data) => {
    state.perimeter = data;
    drawShape(data.geometry);
    $('[data-aa-confirm-area]').textContent = `${data.area_label}${data.location ? ' · ' + data.location : ''}`;
    $('[data-aa-confirm-src]').textContent = fmtSource(data);
    show($('[data-aa-confirm]'), true);
    if (phone()) show($('[data-aa-entry]'), false);
    setStep(2);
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
    } else {
      if (!state.file) { setError(errEntry, 'Escolha o arquivo do perímetro.'); return; }
      fields = { mode: 'arquivo', arquivo: state.file };
    }
    busy(btn, true, state.mode === 'car' ? 'Buscando no SICAR…' : 'Lendo arquivo…');
    try {
      usePerimeter(await post('/analise-area/perimetro', fields));
    } catch (e) {
      setError(errEntry, e.message);
    } finally {
      busy(btn, false);
    }
  });
  $('[data-aa-car]').addEventListener('keydown', (e) => { if (e.key === 'Enter') $('[data-aa-go]').click(); });

  $('[data-aa-back]').addEventListener('click', () => {
    if (state.shape) map.removeLayer(state.shape);
    state.shape = null;
    state.perimeter = null;
    show($('[data-aa-confirm]'), false);
    show($('[data-aa-entry]'), true);
    setStep(1);
  });

  // ---------------------------------------------------------------- desenho
  const drawbar = $('[data-aa-drawbar]');
  const drawHint = () => {
    const n = state.draw.points.length;
    $('[data-aa-draw-hint]').textContent = n === 0 ? 'Clique no mapa para marcar o primeiro canto.'
      : n < 3 ? `${n} ${n === 1 ? 'ponto' : 'pontos'} · marque pelo menos 3.`
      : `${n} pontos · clique no primeiro ponto (laranja) para fechar.`;
    $('[data-aa-draw-undo]').disabled = n === 0;
  };
  const redraw = () => {
    const d = state.draw;
    d.group.clearLayers();
    if (d.points.length > 1) L.polyline(d.points, { color: '#FF7A1A', weight: 3, dashArray: '8 6', interactive: false }).addTo(d.group);
    d.points.forEach((p, i) => {
      const m = L.marker(p, { icon: L.divIcon({ className: '', html: `<div class="aa-vertex${i === 0 ? ' is-first' : ''}"></div>`, iconSize: i === 0 ? [18, 18] : [14, 14] }), keyboard: false });
      if (i === 0) m.on('click', (e) => { L.DomEvent.stop(e); finishDrawing(); });
      m.addTo(d.group);
    });
    drawHint();
  };
  const onMapClick = (e) => { state.draw.points.push(e.latlng); redraw(); };
  const onKey = (e) => { if (e.key === 'Escape') stopDrawing(); };
  function startDrawing() {
    if (state.draw) return;
    state.draw = { points: [], group: L.layerGroup().addTo(map) };
    map.getContainer().style.cursor = 'crosshair';
    map.on('click', onMapClick);
    document.addEventListener('keydown', onKey);
    show($('[data-aa-entry]'), false);
    show(drawbar, true);
    drawHint();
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
    const pts = state.draw.points;
    if (pts.length < 3) return;
    const ring = pts.map((p) => [p.lng, p.lat]);
    ring.push(ring[0]);
    stopDrawing();
    try {
      usePerimeter(await post('/analise-area/perimetro', { mode: 'desenho', geometry: JSON.stringify({ type: 'Polygon', coordinates: [ring] }) }));
    } catch (e) {
      setError(errEntry, e.message);
    }
  }
  $('[data-aa-draw-undo]').addEventListener('click', () => { state.draw.points.pop(); redraw(); });
  $('[data-aa-draw-cancel]').addEventListener('click', stopDrawing);

  // ---------------------------------------------------------------- análise
  const clearOverlays = () => { Object.values(state.overlays).forEach((o) => map.removeLayer(o)); state.overlays = {}; };

  const renderResult = (r) => {
    $('[data-aa-area]').textContent = r.area_label.replace(' ha', '');
    const comp = $('[data-aa-comp]');
    comp.innerHTML = '';
    comp.setAttribute('aria-label', 'Composição: ' + r.classes.map((c) => `${c.share_label} ${c.name.toLowerCase()}`).join(', '));
    r.classes.forEach((c) => {
      const s = document.createElement('span');
      s.style.background = c.color;
      s.style.width = '0%';
      comp.appendChild(s);
      requestAnimationFrame(() => { s.style.width = `${c.share}%`; });
    });
    const rows = $('[data-aa-rows]');
    rows.innerHTML = '';
    r.classes.forEach((c) => {
      const row = document.createElement('div');
      row.className = 'aa-row';
      row.innerHTML = '<span class="dot"></span><span class="nm"><span data-n></span><small data-d></small></span><span class="hv"><span data-h></span><small data-p></small></span><input type="checkbox" role="switch" class="aa-switch" checked>';
      row.querySelector('.dot').style.background = c.color;
      row.querySelector('[data-n]').textContent = c.name;
      row.querySelector('[data-d]').textContent = c.detail;
      row.querySelector('[data-h]').textContent = c.hectares_label;
      row.querySelector('[data-p]').textContent = c.share_label;
      const sw = row.querySelector('input');
      sw.setAttribute('aria-label', `Mostrar ${c.name.toLowerCase()} no mapa`);
      sw.addEventListener('change', () => {
        const layer = state.overlays[c.key];
        if (layer) layer.setOpacity(sw.checked ? 0.78 : 0);
      });
      rows.appendChild(row);
    });
    $('[data-aa-src]').textContent = `${r.source} · imagem de ${r.image_year}`;
    if (r.note) $('[data-aa-note]').textContent = r.note;
    clearOverlays();
    r.overlays.forEach((o) => { state.overlays[o.key] = L.imageOverlay(o.image, r.overlay_bounds, { opacity: 0.78, interactive: false }).addTo(map); });
    if (state.shape) state.shape.bringToFront();
  };

  $('[data-aa-analyze]').addEventListener('click', async () => {
    const p = state.perimeter;
    if (!p) return;
    show($('[data-aa-confirm]'), false);
    show($('[data-aa-entry]'), false);
    show($('[data-aa-result]'), true);
    show($('[data-aa-loading]'), true);
    show($('[data-aa-done]'), false);
    setError($('[data-aa-result-error]'), '');
    $('[data-aa-title]').textContent = p.label;
    drawShape(p.geometry, { fillOpacity: 0 });
    setStep(3);
    root.classList.add('is-result');
    try {
      state.result = await post('/analise-area/analisar', { geometry: JSON.stringify(p.geometry) });
      renderResult(state.result);
      show($('[data-aa-loading]'), false);
      show($('[data-aa-done]'), true);
      show($('[data-aa-actions]'), true);
    } catch (e) {
      show($('[data-aa-result]'), false);
      show($('[data-aa-entry]'), true);
      show($('[data-aa-confirm]'), true);
      setStep(2);
      root.classList.remove('is-result');
      setError(errEntry, e.message);
    }
  });

  // ---------------------------------------------------------------- ações
  $('[data-aa-kml]').addEventListener('click', () => {
    if (!state.perimeter) return;
    const form = document.createElement('form');
    form.method = 'POST';
    form.action = '/analise-area/kml';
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

  $('[data-aa-new]').addEventListener('click', () => {
    clearOverlays();
    if (state.shape) map.removeLayer(state.shape);
    Object.assign(state, { perimeter: null, result: null, shape: null });
    show($('[data-aa-result]'), false);
    show($('[data-aa-actions]'), false);
    show($('[data-aa-confirm]'), false);
    show($('[data-aa-entry]'), true);
    $('[data-aa-title]').textContent = 'Nova análise';
    root.classList.remove('is-result');
    setStep(1);
    setError(errEntry, '');
  });

  goLabel();
})();
