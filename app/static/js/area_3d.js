/* SiSGeo: visão 3D do mapa. É um espelho: as análises continuam no mapa plano (Leaflet) e o que estiver ligado
   nele (cores, contorno, construções, alertas) aparece aqui sobre o relevo. A biblioteca do 3D só é baixada no
   primeiro uso. As fotos são sempre da Esri: o Google não permite montar modelos 3D com as imagens dele. */
(() => {
  const LIB = 'https://cdn.jsdelivr.net/npm/maplibre-gl@5.24.0/dist/maplibre-gl';
  const PHOTO = 'https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}?blankTile=false';
  // Altitude: Copernicus 30 m; se o serviço falhar, entra o SRTM/NASA 30 m
  const DEM = [
    { tiles: ['https://tiles.mapterhorn.com/{z}/{x}/{y}.webp'], tileSize: 512, maxzoom: 12, attribution: 'Altitude <a href="https://mapterhorn.com/attribution" target="_blank" rel="noopener">&copy; Mapterhorn</a>, Copernicus' },
    { tiles: ['https://s3.amazonaws.com/elevation-tiles-prod/terrarium/{z}/{x}/{y}.png'], tileSize: 256, maxzoom: 13, attribution: 'Altitude <a href="https://github.com/tilezen/joerd/blob/master/docs/attribution.md" target="_blank" rel="noopener">SRTM/NASA, USGS</a>' },
  ];
  const PITCH = 60, MOVE = 1300;
  const wait = (ms) => new Promise((ok) => setTimeout(ok, ms));
  const tag = (name, props) => new Promise((ok, no) => {
    const el = Object.assign(document.createElement(name), props, { crossOrigin: 'anonymous', onload: ok });
    el.onerror = () => { el.remove(); no(new Error('rede')); };
    document.head.append(el);
  });
  let lib = null;
  const load = () => {
    lib = lib || Promise.all([
      tag('link', { rel: 'stylesheet', href: `${LIB}.css`, integrity: 'sha256-qx5w1Z7EBGW65+cDDaLzzPKBM/1QLmK9WY7vut/XpzI=' }),
      tag('script', { src: `${LIB}.js`, integrity: 'sha256-RamwepGJzlYFTGIKlHzPQeKR5YyV6bYVM7dAqqZe5cs=' }),
    ]).catch((err) => { lib = null; throw err; });
    return lib;
  };

  // ------------------------------------------------ cores da análise em peças do mapa
  // O relevo corta uma imagem única; em peças, as cores acompanham o terreno inteiro.
  const shots = new Map();
  const merc = (lat) => (1 - Math.asinh(Math.tan((lat * Math.PI) / 180)) / Math.PI) / 2;
  const piece = async (req) => {
    const [ver, z, x, y] = req.url.split('/').slice(-4).map(Number), n = 2 ** z, S = 256;
    const c = document.createElement('canvas');
    c.width = c.height = S;
    const g = c.getContext('2d');
    (shots.get(ver) || []).forEach((o) => {
      const x0 = ((o.w + 180) / 360) * n, x1 = ((o.e + 180) / 360) * n, y0 = merc(o.n) * n, y1 = merc(o.s) * n;
      if (x1 < x || x0 > x + 1 || y1 < y || y0 > y + 1) return;
      g.globalAlpha = o.a;
      g.drawImage(o.img, (x0 - x) * S, (y0 - y) * S, (x1 - x0) * S, (y1 - y0) * S);
    });
    const blob = await new Promise((ok) => c.toBlob(ok));
    return { data: await blob.arrayBuffer() };
  };

  window.sfMapa3d = ({ flat, stage, shape, pads, calm, say, changed, turned }) => {
    const v = { on: false, busy: false, leaving: false, map: null, box: null, relief: 1, spin: false };
    let timer = 0, ver = 0, layer = '', level = 0, picKey = '', vecKey = '', seen = null, size = '', dem = 0, demErrors = 0;
    const slow = () => !calm.matches;
    const center = () => { const c = flat.getCenter(); return [c.lng, c.lat]; };
    const sizeNow = () => `${stage.clientWidth}x${stage.clientHeight}`;

    // ---------------------------------------------- espelho das camadas do mapa plano
    const pictures = () => {
      const list = [];
      flat.eachLayer((l) => {
        if (!(l instanceof L.ImageOverlay) || !(l.options.opacity > 0)) return;
        const img = l.getElement();
        if (!img || !img.complete || !img.naturalWidth) return;
        const b = l.getBounds();
        list.push({ id: `${L.stamp(l)}:${img.src.length}:${img.src.slice(-32)}`, img, a: l.options.opacity, w: b.getWest(), e: b.getEast(), n: b.getNorth(), s: b.getSouth() });
      });
      return list;
    };
    const paint = (id, k) => { if (v.map && v.map.getLayer(id)) v.map.setPaintProperty(id, 'raster-opacity', k); };
    const drop = (id) => { if (v.map && v.map.getLayer(id)) { v.map.removeLayer(id); v.map.removeSource(id); } shots.delete(Number(id.slice(4))); };
    const fade = (from, next, top) => {
      const m = v.map, t0 = performance.now();
      const step = () => {
        if (m !== v.map || layer !== next) { if (m === v.map && from) drop(from); return; }
        const k = calm.matches ? 1 : Math.min(1, (performance.now() - t0) / 260);
        if (next) paint(next, level * k);
        if (from) paint(from, top * (1 - k));
        if (k < 1) requestAnimationFrame(step); else if (from) drop(from);
      };
      step();
    };
    const syncPictures = () => {
      const list = pictures(), top = list.reduce((a, o) => Math.max(a, o.a), 0);
      const key = list.map((o) => `${o.id}@${(o.a / top).toFixed(2)}`).join('|');
      if (key === picKey) { if (top && top !== level) { level = top; paint(layer, level); } return; }
      picKey = key;
      const from = layer, was = level, m = v.map;
      level = top;
      if (!list.length) { layer = ''; if (from) fade(from, '', was); return; }
      ver += 1;
      const id = `cor-${ver}`;
      shots.set(ver, list.map((o) => ({ ...o, a: o.a / top })));
      m.addSource(id, { type: 'raster', tiles: [`aa3d://${ver}/{z}/{x}/{y}`], tileSize: 256, minzoom: 6, maxzoom: 17,
        bounds: [Math.min(...list.map((o) => o.w)), Math.min(...list.map((o) => o.s)), Math.max(...list.map((o) => o.e)), Math.max(...list.map((o) => o.n))] });
      m.addLayer({ id, type: 'raster', source: id, paint: { 'raster-opacity': 0, 'raster-opacity-transition': { duration: 0 }, 'raster-fade-duration': 0 } }, 'vec-fill');
      layer = id;
      // Troca só quando as cores novas já chegaram, para o mapa não piscar sem nada
      const t0 = performance.now();
      const ready = () => {
        if (m !== v.map) return;
        if (layer !== id) { if (from) drop(from); return; }
        if (m.isSourceLoaded(id) || performance.now() - t0 > 1500) fade(from, id, was); else setTimeout(ready, 60);
      };
      setTimeout(ready, 60);
    };
    const syncLines = () => {
      const list = [];
      flat.eachLayer((l) => { if (l instanceof L.Path && l.toGeoJSON && !(l instanceof L.CircleMarker)) list.push(l); });
      const key = list.map((l) => { const o = l.options; return [L.stamp(l), o.stroke, o.color, o.weight, o.opacity, o.fill, o.fillColor, o.fillOpacity].join(); }).join('|');
      if (key === vecKey) return;
      vecKey = key;
      v.map.getSource('vec').setData({ type: 'FeatureCollection', features: list.map((l) => {
        const o = l.options;
        return { type: 'Feature', geometry: l.toGeoJSON().geometry, properties: { c: o.color, w: o.weight, o: o.stroke === false ? 0 : o.opacity, f: o.fillColor || o.color, a: o.fill && l instanceof L.Polygon ? o.fillOpacity : 0 } };
      }) });
    };
    const sync = () => { if (v.on && v.map) { syncPictures(); syncLines(); } };

    // ---------------------------------------------- câmera
    const go = (cam, time) => v.map[time && slow() ? 'easeTo' : 'jumpTo']({ ...cam, duration: time });
    const frame = (time) => {
      const s = shape();
      seen = s;
      if (!s) { go({ center: center(), zoom: flat.getZoom() - 1, pitch: flat.getZoom() < 9 ? 30 : PITCH, padding: { top: 0, right: 0, bottom: 0, left: 0 } }, time); return; }
      // O centro da área fica no meio do espaço livre da tela; assim o giro é sempre em volta dela
      const p = pads(), b = s.getBounds(), w = stage.clientWidth, h = stage.clientHeight;
      const pad = { left: p.paddingTopLeft[0], top: p.paddingTopLeft[1], right: p.paddingBottomRight[0], bottom: p.paddingBottomRight[1] };
      const fw = Math.max(120, w - pad.left - pad.right), fh = Math.max(120, h - pad.top - pad.bottom);
      const across = Math.hypot((b.getEast() - b.getWest()) / 360, merc(b.getSouth()) - merc(b.getNorth()));
      const c = b.getCenter();
      go({ center: [c.lng, c.lat], zoom: Math.min(17, Math.log2(Math.min(fw, fh * 1.5) / (512 * across))), pitch: PITCH, bearing: -25, padding: pad }, time);
    };
    // O resto da tela continua mandando no mapa plano (enquadrar um alerta, uma nova área); o 3D acompanha
    const follow = () => {
      if (!v.on || !v.map || v.leaving) return;
      if (sizeNow() !== size) { size = sizeNow(); return; }
      spin(false);
      if (shape() !== seen) frame(MOVE);
      else go({ center: center(), zoom: flat.getZoom() - 1, padding: { top: 0, right: 0, bottom: 0, left: 0 } }, 900);
    };
    let last = 0;
    const turn = (now) => {
      if (!v.spin || !v.map) return;
      if (last) v.map.setBearing(v.map.getBearing() + (Math.min(100, now - last) / 1000) * 9);
      last = now;
      requestAnimationFrame(turn);
    };
    const spin = (on) => {
      if (on === v.spin) return;
      v.spin = on;
      last = 0;
      if (on) { v.map.stop(); requestAnimationFrame(turn); }
      changed(v);
    };

    // ---------------------------------------------- entrar e sair
    const terrain = () => v.map.setTerrain({ source: `dem${dem}`, exaggeration: v.relief });
    const close = () => {
      clearInterval(timer);
      flat.off('moveend', follow);
      if (v.map) v.map.remove();
      if (v.box) v.box.remove();
      shots.clear();
      Object.assign(v, { on: false, leaving: false, map: null, box: null, spin: false });
      layer = picKey = vecKey = ''; level = 0; seen = null;
      changed(v);
    };
    const enter = async () => {
      if (v.on || v.busy) return;
      if (!document.createElement('canvas').getContext('webgl2')) { say('Este aparelho não consegue abrir a visão 3D. O mapa 2D continua normal.'); return; }
      v.busy = true;
      changed(v);
      try { await load(); } catch {
        v.busy = false;
        changed(v);
        say('Não consegui abrir a visão 3D. Confira a internet e tente de novo.');
        return;
      }
      if (!v.busy) return; // desistiu enquanto baixava
      maplibregl.addProtocol('aa3d', piece);
      v.box = Object.assign(document.createElement('div'), { className: 'aa-map3d' });
      flat.getContainer().after(v.box);
      size = sizeNow();
      dem = demErrors = 0;
      const box = v.box;
      try {
        v.map = new maplibregl.Map({
          container: box, center: center(), zoom: flat.getZoom() - 1, maxPitch: 78, minZoom: 2, maxZoom: 18.5, attributionControl: false,
          locale: { 'Map.Title': 'Mapa em 3D' },
          style: { version: 8, sources: {
            foto: { type: 'raster', tiles: [PHOTO], tileSize: 256, maxzoom: 18, attribution: 'Imagens &copy; Esri, Maxar, Earthstar Geographics' },
            dem0: { type: 'raster-dem', encoding: 'terrarium', ...DEM[0] }, dem1: { type: 'raster-dem', encoding: 'terrarium', ...DEM[1] },
            vec: { type: 'geojson', data: { type: 'FeatureCollection', features: [] } },
          }, layers: [
            { id: 'foto', type: 'raster', source: 'foto' },
            { id: 'vec-fill', type: 'fill', source: 'vec', filter: ['>', ['get', 'a'], 0], paint: { 'fill-color': ['get', 'f'], 'fill-opacity': ['get', 'a'], 'fill-antialias': false } },
            { id: 'vec-line', type: 'line', source: 'vec', filter: ['>', ['get', 'o'], 0], layout: { 'line-join': 'round', 'line-cap': 'round' }, paint: { 'line-color': ['get', 'c'], 'line-width': ['get', 'w'], 'line-opacity': ['get', 'o'] } },
          ], sky: { 'sky-color': '#7FB2DC', 'horizon-color': '#E8F0F2', 'fog-color': '#DDE7E4', 'sky-horizon-blend': 0.6, 'horizon-fog-blend': 0.6, 'fog-ground-blend': 0.85 } },
        });
      } catch {
        v.busy = false;
        close();
        say('Este aparelho não consegue abrir a visão 3D. O mapa 2D continua normal.');
        return;
      }
      const m = v.map;
      m.addControl(new maplibregl.AttributionControl({ compact: false }), 'bottom-right');
      m.on('error', (e) => { // altitude fora do ar: troca de fonte uma vez
        if (e.sourceId !== 'dem0' || dem || (demErrors += 1) < 3) return;
        dem = 1;
        if (v.on) terrain();
      });
      m.getCanvas().addEventListener('webglcontextlost', () => { if (v.map === m) { leave(true); say('A visão 3D parou neste aparelho e voltei para o mapa 2D.'); } });
      ['mousedown', 'touchstart', 'wheel'].forEach((ev) => m.on(ev, () => spin(false)));
      m.on('rotate', () => turned(m.getBearing()));
      const opened = await Promise.race([new Promise((ok) => m.once('load', () => ok(true))), wait(12000).then(() => false)]);
      if (v.map !== m) return;
      v.busy = false;
      if (!opened) { close(); say('A visão 3D demorou demais para abrir. Confira a internet e tente de novo.'); return; }
      v.on = true;
      terrain();
      sync();
      timer = setInterval(sync, 150);
      flat.on('moveend', follow);
      changed(v);
      await Promise.race([new Promise((ok) => m.once('idle', ok)), wait(1500)]);
      if (v.map !== m || v.leaving) return;
      box.classList.add('is-on');
      await wait(slow() ? 200 : 0);
      if (v.map !== m || v.leaving) return;
      frame(MOVE);
      if (!shape() && flat.getZoom() < 11) say('Aproxime o mapa para ver os morros e as baixadas em 3D.');
    };
    const land = () => {
      const m = v.map, w = stage.clientWidth, h = stage.clientHeight;
      m.setTerrain(null);
      const c = m.unproject([w / 2, h / 2]);
      flat.setView([c.lat, c.lng], Math.max(flat.getMinZoom(), Math.min(flat.getMaxZoom(), Math.round(m.getZoom() + 1))), { animate: false });
    };
    // "agora" volta na hora, para quem vai desenhar ou medir em seguida
    const leave = (now) => {
      if (v.busy) { v.busy = false; close(); return; }
      if (!v.on || (v.leaving && !now)) return;
      const m = v.map, quick = now || !slow();
      v.leaving = true;
      spin(false);
      changed(v);
      m.stop();
      const down = { pitch: 0, bearing: 0, zoom: Math.round(m.getZoom() + 1) - 1 };
      if (quick) { m.jumpTo(down); land(); close(); return; }
      m.easeTo({ ...down, duration: 900 });
      setTimeout(() => {
        if (v.map !== m) return;
        land();
        setTimeout(() => { if (v.map === m) v.box.classList.remove('is-on'); }, 250); // dá tempo das fotos do mapa plano chegarem
        setTimeout(() => { if (v.map === m) close(); }, 600);
      }, 930);
    };

    return Object.assign(v, {
      enter, leave,
      reframe: () => { if (v.on && !v.leaving && shape()) frame(700); },
      turnAround: () => { if (v.on && !v.leaving) spin(!v.spin); },
      north: () => { if (v.on && !v.leaving) { spin(false); go({ bearing: 0 }, 600); } },
      zoom: (d) => { if (v.on && !v.leaving) v.map.easeTo({ zoom: v.map.getZoom() + d, duration: slow() ? 300 : 0 }); },
      setRelief: (k) => { v.relief = k; if (v.on && !v.leaving) terrain(); },
    });
  };
})();
