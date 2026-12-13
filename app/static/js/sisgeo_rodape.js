/* SiSGeo · rodapé do mapa, como no Google Earth: fotos carregadas, créditos, escala, altura da câmera,
   coordenada e altitude. Segue o ponteiro; sem mouse, mostra o centro do mapa.

   sfRodape({ map, el, texto }) devolve { refaz(), visao3d(mapa3d | null) }. `texto(ll)` escreve a coordenada. */
window.sfRodape = ({ map, el, texto }) => {
  // Altitude do terreno: Copernicus 30 m; se faltar, SRTM/NASA 30 m. São as mesmas fontes da visão 3D.
  const FONTES = [
    { url: (z, x, y) => `https://tiles.mapterhorn.com/${z}/${x}/${y}.webp`, max: 12, credito: '<span class="sr-w">Altitude </span><a href="https://mapterhorn.com/attribution" target="_blank" rel="noopener">&copy; Mapterhorn</a>' },
    { url: (z, x, y) => `https://s3.amazonaws.com/elevation-tiles-prod/terrarium/${z}/${x}/${y}.png`, max: 13, credito: '<span class="sr-w">Altitude </span><a href="https://github.com/tilezen/joerd/blob/master/docs/attribution.md" target="_blank" rel="noopener">SRTM/NASA, USGS</a>' },
  ];
  const GUARDA = 16; // quadros de altitude na memória
  const ALTURA_POR_TELA = 1.5; // distância da câmera em relação à altura da tela, na mesma lente da visão 3D
  const $ = (k) => el.querySelector(`[data-rp-${k}]`);
  const por = (no, t) => { no.hidden = !t; if (t && no.textContent !== t) no.textContent = t; };
  const hover = window.matchMedia('(hover: hover) and (pointer: fine)');
  const quadros = new Map();
  let ponteiro = null, v3 = null, vez = 0, espera = 0, altitude = null, credito = '';

  const casa = (ll, z) => {
    const n = 2 ** z, lat = (Math.max(-85, Math.min(85, ll.lat)) * Math.PI) / 180;
    return [((ll.lng + 180) / 360) * n, ((1 - Math.asinh(Math.tan(lat)) / Math.PI) / 2) * n];
  };
  const abre = (url) => {
    if (quadros.has(url)) { const q = quadros.get(url); quadros.delete(url); quadros.set(url, q); return q; }
    const q = new Promise((ok) => {
      const img = new Image();
      img.crossOrigin = 'anonymous';
      img.onload = () => {
        try {
          const c = document.createElement('canvas');
          c.width = img.naturalWidth; c.height = img.naturalHeight;
          const g = c.getContext('2d', { willReadFrequently: true });
          g.drawImage(img, 0, 0);
          ok(g);
        } catch { ok(null); }
      };
      img.onerror = () => { setTimeout(() => quadros.delete(url), 30000); ok(null); };
      img.src = url;
    });
    quadros.set(url, q);
    if (quadros.size > GUARDA) quadros.delete(quadros.keys().next().value);
    return q;
  };
  const zoom = () => (v3 ? v3.getZoom() + 1 : map.getZoom());
  const altitudeEm = async (ll) => {
    for (const f of FONTES) {
      const z = Math.max(4, Math.min(f.max, Math.round(zoom()) - 1)), [x, y] = casa(ll, z);
      const g = await abre(f.url(z, Math.floor(x), Math.floor(y)));
      if (g) {
        const [r, v, b] = g.getImageData(Math.floor((x % 1) * g.canvas.width), Math.floor((y % 1) * g.canvas.height), 1, 1).data;
        return { m: r * 256 + v + b / 256 - 32768, credito: f.credito };
      }
    }
    return null;
  };

  const metros = (n) => (n >= 100000 ? `${Math.round(n / 1000).toLocaleString('pt-BR')} km` : `${Math.round(n).toLocaleString('pt-BR')} m`);
  const centro = () => (v3 ? L.latLng(v3.getCenter().lat, v3.getCenter().lng) : map.getCenter());
  const camera = () => {
    const tela = map.getContainer().clientHeight, mpp = (156543.034 * Math.cos((centro().lat * Math.PI) / 180)) / 2 ** zoom();
    const acima = ALTURA_POR_TELA * tela * mpp * Math.cos(((v3 ? v3.getPitch() : 0) * Math.PI) / 180);
    por($('cam'), `Câmera: ${metros(acima)}`);
  };
  const ponto = () => {
    const ll = (ponteiro || centro()).wrap();
    por($('ll'), texto(ll));
    const meu = ++vez;
    clearTimeout(espera);
    espera = setTimeout(async () => {
      const a = await altitudeEm(ll);
      if (meu !== vez) return; // o ponteiro já foi para outro lugar
      altitude = a;
      por($('alt'), a ? metros(Math.round(a.m) || 0) : '');
      if (a && a.credito !== credito) {
        if (credito) map.attributionControl.removeAttribution(credito);
        credito = a.credito;
        map.attributionControl.addAttribution(credito);
      }
    }, altitude ? 60 : 0);
  };
  const tudo = () => { camera(); ponto(); };

  // Quanto das fotos da tela já chegou.
  const fotos = () => {
    let total = 0, prontas = 0;
    map.eachLayer((l) => {
      if (!(l instanceof L.TileLayer)) return;
      Object.values(l._tiles || {}).forEach((t) => { if (t.current) { total += 1; if (t.loaded) prontas += 1; } });
    });
    por($('pct'), v3 || !total ? '' : `${Math.floor((100 * prontas) / total)}%`);
  };
  let quadro = 0;
  const logo = () => { if (!quadro) quadro = requestAnimationFrame(() => { quadro = 0; fotos(); }); };
  const liga = (l) => { if (l instanceof L.TileLayer) { l.on('tileloadstart tileload tileerror load', logo); logo(); } };
  map.eachLayer(liga);
  map.on('layeradd', (e) => liga(e.layer));
  map.on('layerremove', logo);

  const escala = L.control.scale({ imperial: false, maxWidth: 90 }).addTo(map);
  $('esc').append(escala.getContainer());
  $('cred').append(map.attributionControl.getContainer());

  map.on('mousemove', (e) => { if (hover.matches) { ponteiro = e.latlng; ponto(); } });
  map.getContainer().addEventListener('mouseleave', () => { ponteiro = null; ponto(); });
  map.on('move zoom', () => { camera(); if (!ponteiro) por($('ll'), texto(centro().wrap())); });
  map.on('moveend zoomend resize', tudo);
  tudo();

  return {
    refaz: ponto,
    visao3d(m) {
      if (m === v3) return;
      v3 = m;
      ponteiro = null;
      el.classList.toggle('is-3d', !!m);
      if (m) {
        const cr = m.getContainer().querySelector('.maplibregl-ctrl-attrib');
        if (cr) $('cred').append(cr); // os créditos das fotos e do relevo ficam na mesma linha
        m.on('mousemove', (e) => { if (v3 === m && hover.matches) { ponteiro = L.latLng(e.lngLat.lat, e.lngLat.lng); ponto(); } });
        m.on('mouseout', () => { if (v3 === m) { ponteiro = null; ponto(); } });
        m.on('move', () => { if (v3 === m) { camera(); if (!ponteiro) por($('ll'), texto(centro().wrap())); } });
        m.on('moveend', () => { if (v3 === m) tudo(); });
      }
      fotos();
      tudo();
    },
  };
};
