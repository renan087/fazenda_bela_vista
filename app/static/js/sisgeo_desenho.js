/* SiSGeo · desenho padrão no mapa: cantos numerados, "+" para criar canto no meio, desfazer, remover e limpar.
   Usado na análise (perímetro e Corrigir) e nas glebas. Visual em css/sisgeo_desenho.css. */
window.SisgeoDesenho = (() => {
  const fmtHa = (n) => `${Number(n).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 })} ha`;
  const ringArea = (pts) => {
    if (pts.length < 3) return 0;
    const lat0 = pts.reduce((t, p) => t + p.lat, 0) / pts.length;
    const kx = 111320 * Math.cos((lat0 * Math.PI) / 180), ky = 111320;
    let sum = 0;
    pts.forEach((p, i) => { const q = pts[(i + 1) % pts.length]; sum += p.lng * kx * q.lat * ky - q.lng * kx * p.lat * ky; });
    return Math.abs(sum) / 2 / 10000;
  };
  const vertexIcon = (i, on) => L.divIcon({ className: '', html: `<div class="aa-vx${on ? ' is-on' : ''}">${i + 1}</div>`, iconSize: [22, 22], iconAnchor: [11, 11] });
  // Primeiro canto quando já dá para fechar: destaque e área de toque maior.
  const fechaIcon = (i, on) => { const t = matchMedia('(pointer: coarse)').matches ? 44 : 30; return L.divIcon({ className: 'aa-vx-alvo', html: `<div class="aa-vx is-fecha${on ? ' is-on' : ''}">${i + 1}</div>`, iconSize: [t, t], iconAnchor: [t / 2, t / 2] }); };
  const midIcon = () => L.divIcon({ className: '', html: '<div class="aa-vx-mid">+</div>', iconSize: [18, 18], iconAnchor: [9, 9] });

  // Editor de polígono reaproveitado pelo perímetro, pelo Corrigir e pelas glebas. onChange roda a cada mudança (atualiza a barra).
  // Opções (glebas): prende(latlng, i) ajusta o canto; aberto() desenha linha; meio(p, q) diz onde fica o "+"; forma(ed) desenha o traço no lugar do padrão;
  // fecha() exige fechar de propósito: clicar no primeiro canto ou soltar o último em cima dele (ed.fechada); cedo() avisa que faltam cantos.
  const polyEditor = (group, onChange, opt = {}) => {
    const ed = { points: [], hist: [], sel: null, edit: null, fechada: false };
    const manual = () => !!(opt.fecha && opt.fecha());
    const changed = () => onChange && onChange(ed);
    ed.aberta = () => manual() && !ed.fechada;
    ed.fecha = () => { ed.fechada = true; ed.sel = null; ed.render(); };
    ed.snap = () => { ed.hist.push({ pts: ed.points.map((p) => L.latLng(p.lat, p.lng)), fechada: ed.fechada }); if (ed.hist.length > 30) ed.hist.shift(); };
    ed.render = () => {
      group.clearLayers();
      ed.edit = null;
      const pts = ed.points;
      const linha = !!(opt.aberto && opt.aberto()) || ed.aberta();
      if (opt.forma) opt.forma(ed);
      else if (pts.length >= 3 && !ed.aberta()) ed.edit = L.polygon(pts, { color: '#FFFFFF', weight: 3, fillColor: '#9BCB6B', fillOpacity: 0.3, interactive: false }).addTo(group);
      else if (pts.length >= 2) ed.edit = L.polyline(pts, { color: '#FFFFFF', weight: 3, dashArray: '6 4', interactive: false }).addTo(group);
      if (pts.length >= (linha ? 2 : 3)) {
        pts.forEach((p, i) => {
          if (linha && i === pts.length - 1) return;
          const q = pts[(i + 1) % pts.length];
          const mid = opt.meio ? opt.meio(p, q) : L.latLng((p.lat + q.lat) / 2, (p.lng + q.lng) / 2);
          if (!mid) return;
          L.marker(mid, { icon: midIcon(), keyboard: false, title: 'Criar um canto aqui' }).on('click', (e) => {
            L.DomEvent.stop(e);
            ed.snap();
            ed.points.splice(i + 1, 0, mid);
            ed.sel = i + 1;
            ed.render();
          }).addTo(group);
        });
      }
      const alvo = ed.aberta() && pts.length >= 3;
      const ult = pts.length - 1;
      const marcas = [];
      // O último canto está sendo solto em cima do primeiro? Vale a distância na tela, não no terreno.
      const emCima = (m) => m._map.latLngToContainerPoint(m.getLatLng()).distanceTo(m._map.latLngToContainerPoint(ed.points[0])) <= 18;
      pts.forEach((p, i) => {
        const m = L.marker(p, { icon: alvo && i === 0 ? fechaIcon(i, false) : vertexIcon(i, i === ed.sel), draggable: true, keyboard: false, zIndexOffset: alvo && i === 0 ? 500 : 0, title: alvo && i === 0 ? 'Fechar o contorno aqui' : `Canto ${i + 1}` });
        marcas.push(m);
        m.on('click', (e) => {
          L.DomEvent.stop(e);
          if (alvo && i === 0) { ed.snap(); ed.fecha(); return; }
          if (i === 0 && ult > 0 && ed.aberta() && opt.cedo) opt.cedo();
          ed.sel = i;
          ed.render();
        });
        m.on('dragstart', () => { ed.snap(); ed.sel = i; });
        m.on('drag', (e) => { ed.points[i] = opt.prende ? opt.prende(e.target.getLatLng(), true) : e.target.getLatLng(); if (opt.forma) opt.forma(ed); if (ed.edit) ed.edit.setLatLngs(ed.points); if (ed.aberta() && i === ult && ult > 1) { const el = marcas[0].getElement(); if (el) el.classList.toggle('is-perto', emCima(m)); } changed(); });
        m.on('dragend', () => {
          if (ed.aberta() && i === ult && ult > 1 && emCima(m)) {
            if (ult >= 3) { ed.points.pop(); ed.fecha(); return; }
            ed.undo();  // com três cantos, juntar dois deixaria só uma linha
            if (opt.cedo) opt.cedo();
            return;
          }
          ed.render();
        });
        m.addTo(group);
      });
      changed();
    };
    ed.add = (latlng) => { ed.snap(); ed.points.push(opt.prende ? opt.prende(latlng, false) : latlng); ed.sel = ed.points.length - 1; ed.render(); };
    ed.undo = () => { if (!ed.hist.length) return; const h = ed.hist.pop(); ed.points = h.pts; ed.fechada = h.fechada; ed.sel = null; ed.render(); };
    ed.remove = () => {
      if (!ed.points.length) return;
      ed.snap();
      ed.points.splice(ed.sel === null || ed.sel >= ed.points.length ? ed.points.length - 1 : ed.sel, 1);
      if (ed.points.length < 3) ed.fechada = false;
      ed.sel = null;
      ed.render();
    };
    ed.clear = () => { if (!ed.points.length) return; ed.snap(); ed.points = []; ed.fechada = false; ed.sel = null; ed.render(); };
    ed.reset = () => { ed.points = []; ed.fechada = false; ed.hist = []; ed.sel = null; group.clearLayers(); ed.edit = null; };
    ed.area = () => ringArea(ed.points);
    ed.ring = () => { const r = ed.points.map((p) => [p.lng, p.lat]); r.push(r[0]); return { type: 'Polygon', coordinates: [r] }; };
    return ed;
  };
  // Barra de desenho (mesmo painel no perímetro e no Corrigir): dica, área ao vivo e botões.
  const panelUpdate = (box, ed, busyNow) => {
    const n = ed.points.length, solta = ed.aberta();
    box.querySelector('[data-dp-hint]').textContent = n === 0 ? 'Clique no mapa para marcar o primeiro canto.'
      : n < 3 ? `Marque mais ${3 - n} ${3 - n === 1 ? 'canto' : 'cantos'} para fechar a área.`
      : solta ? 'Para fechar, clique no primeiro canto ou arraste o último até ele.'
      : 'Arraste os cantos para ajustar. O + cria um canto novo.';
    const area = box.querySelector('[data-dp-area]');
    area.textContent = fmtHa(n >= 3 && !solta ? ed.area() : 0);
    area.classList.toggle('is-empty', n < 3 || solta);
    box.querySelector('[data-dp-count]').textContent = `${n} ${n === 1 ? 'canto' : 'cantos'}`;
    box.querySelector('[data-dp-undo]').disabled = !ed.hist.length || busyNow;
    box.querySelector('[data-dp-remove]').disabled = n === 0 || busyNow;
    box.querySelector('[data-dp-clear]').disabled = n === 0 || busyNow;
    box.querySelector('[data-dp-done]').disabled = n < 3 || solta || busyNow;
  };
  // Atalhos: Enter conclui, Ctrl+Z desfaz, Delete remove o canto selecionado.
  const panelKeys = (e, ed, done) => {
    if (e.target.closest && e.target.closest('input, textarea, select')) return false;
    if (e.key === 'Enter' && ed.points.length >= 3) { e.preventDefault(); done(); return true; }
    if ((e.key === 'z' || e.key === 'Z') && (e.ctrlKey || e.metaKey)) { e.preventDefault(); ed.undo(); return true; }
    if ((e.key === 'Delete' || e.key === 'Backspace') && ed.sel !== null) { e.preventDefault(); ed.remove(); return true; }
    return false;
  };

  return { polyEditor, panelUpdate, panelKeys };
})();
