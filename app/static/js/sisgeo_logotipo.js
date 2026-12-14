/* SiSGeo · logotipo da empresa: arrastar e soltar, e a janela de ajuste (recorte, zoom, giro, espelho, fundo).
   A imagem final é montada no próprio navegador; a imagem inteira vai junto para dar para ajustar de novo. Prefixo lg-. */
window.SisgeoLogotipo = (() => {
  const SI = window.SisgeoImovel; const { reduce } = SI;
  const LARG = 560; const ALT = 400; const MARGEM = 14; // palco, nas medidas em que o ajuste é guardado
  const PROP = { livre: 0, deitado: 3, quadrado: 1 };
  const MAX = 5 * 1024 * 1024;
  const P = {
    sobe: 'M12 16V4M7 9l5-5 5 5M4 20h16', corte: 'M6 2v16h16M2 6h16v16', img: 'M4 5h16v14H4zM4 16l5-5 4 4 2-2 5 5M15.500 9.500h.01', lixo: 'M4 7h16M10 11v6M14 11v6M6 7l1 13h10l1-13M9 7V4h6v3',
    giroe: 'M4 9h10a5 5 0 0 1 0 10h-3M8 5 4 9l4 4', girod: 'M20 9H10a5 5 0 0 0 0 10h3M16 5l4 4-4 4', esp: 'M12 3v18M9 7 3 17h6zM15 7l6 10h-6z', volta: 'M3.500 12a8.500 8.500 0 1 0 2.600-6.100L3.500 8.500M3.500 3.500v5h5',
  };
  const ic = (k, s = 18) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  const entre = (v, a, b) => Math.min(b, Math.max(a, v));
  const tela = (w, h) => { const c = document.createElement('canvas'); c.width = Math.max(1, Math.round(w)); c.height = Math.max(1, Math.round(h)); return c; };
  const abreImg = (url) => new Promise((ok, nao) => { const i = new Image(); i.onload = () => ok(i); i.onerror = () => nao(new Error('Não deu para abrir esta imagem. Escolha outra.')); i.src = url; });
  const blobDe = (cv, tipo, q) => new Promise((ok, nao) => { cv.toBlob((b) => (b ? ok(b) : nao(new Error('Não deu para preparar esta imagem. Escolha outra.'))), tipo, q); });

  // Lê a imagem uma vez: tamanho, se tem transparência e onde está o desenho (sem as sobras brancas).
  const prepara = (img) => {
    const k = Math.min(1, 1600 / Math.max(img.naturalWidth, img.naturalHeight));
    const cv = tela(img.naturalWidth * k, img.naturalHeight * k); const cx = cv.getContext('2d', { willReadFrequently: true });
    cx.drawImage(img, 0, 0, cv.width, cv.height);
    const px = cx.getImageData(0, 0, cv.width, cv.height).data; const { width: w, height: h } = cv;
    let x0 = w; let y0 = h; let x1 = -1; let y1 = -1; let opaca = true;
    for (let y = 0, i = 0; y < h; y += 1) for (let x = 0; x < w; x += 1, i += 4) {
      if (px[i + 3] < 250) opaca = false;
      if (px[i + 3] > 20 && Math.min(px[i], px[i + 1], px[i + 2]) < 238) { if (x < x0) x0 = x; if (x > x1) x1 = x; if (y < y0) y0 = y; if (y > y1) y1 = y; }
    }
    if (x1 < 0) { x0 = 0; y0 = 0; x1 = w - 1; y1 = h - 1; }
    const e = Math.min(460 / w, 320 / h);
    return { cv, opaca, iw: w * e, ih: h * e, ox: ((x0 + x1 + 1) / 2 - w / 2) * e, oy: ((y0 + y1 + 1) / 2 - h / 2) * e, bw: (x1 - x0 + 1) * e, bh: (y1 - y0 + 1) * e };
  };
  // Branco vira transparente, com a borda das letras suavizada.
  const semFundo = (f) => {
    if (f.limpa) return f.limpa;
    const cv = tela(f.cv.width, f.cv.height); const cx = cv.getContext('2d'); cx.drawImage(f.cv, 0, 0);
    const d = cx.getImageData(0, 0, cv.width, cv.height); const px = d.data;
    for (let i = 0; i < px.length; i += 4) {
      const m = Math.min(px[i], px[i + 1], px[i + 2]);
      if (m > 215) { const a = Math.max(0, (250 - m) / 35); px[i + 3] *= a; if (a > 0) for (let c = 0; c < 3; c += 1) px[i + c] = entre((px[i + c] - 255 * (1 - a)) / a, 0, 255); }
    }
    cx.putImageData(d, 0, 0);
    f.limpa = cv;
    return cv;
  };
  const desenha = (cv, f, L, w, h) => {
    const k = Math.min(w / L.cw, h / L.ch);
    cv.width = Math.max(1, Math.round(L.cw * k)); cv.height = Math.max(1, Math.round(L.ch * k));
    const cx = cv.getContext('2d'); cx.imageSmoothingQuality = 'high';
    if (L.fu && f.opaca) { cx.fillStyle = '#FFFFFF'; cx.fillRect(0, 0, cv.width, cv.height); }
    cx.scale(k, k); cx.translate(LARG / 2 + L.x - L.cx, ALT / 2 + L.y - L.cy); cx.rotate((L.q * 90 + L.g) * Math.PI / 180); cx.scale(L.z * L.fl, L.z);
    cx.drawImage(L.fu ? f.cv : semFundo(f), -f.iw / 2, -f.ih / 2, f.iw, f.ih);
    return cv;
  };

  // ------------------------------------------------------------ contas do recorte
  const forma = (L, mx = L.cx + L.cw / 2, my = L.cy + L.ch / 2) => {
    const p = PROP[L.fo]; let { cw, ch } = L;
    if (p) { if (cw / ch < p) cw = ch * p; else ch = cw / p; }
    const k = Math.min(1, (LARG - 2 * MARGEM) / cw, (ALT - 2 * MARGEM) / ch); cw *= k; ch *= k;
    return { ...L, cw, ch, cx: entre(mx - cw / 2, MARGEM, LARG - MARGEM - cw), cy: entre(my - ch / 2, MARGEM, ALT - MARGEM - ch) };
  };
  // Encosta o recorte no desenho e centraliza. Se não couber, diminui o zoom: nada do logotipo fica de fora.
  const apara = (f, L) => {
    const r = (L.q * 90 + L.g) * Math.PI / 180; const c = Math.cos(r); const s = Math.sin(r);
    let w = f.bw * Math.abs(c) + f.bh * Math.abs(s); let h = f.bw * Math.abs(s) + f.bh * Math.abs(c);
    const z = entre(Math.min(L.z, (LARG - 2 * MARGEM - 16) / w, (ALT - 2 * MARGEM - 16) / h), 0.3, 4);
    w = w * z + 16; h = h * z + 16;
    const ox = f.ox * z * L.fl; const oy = f.oy * z;
    return forma({ ...L, z, x: -(c * ox - s * oy), y: -(s * ox + c * oy), cw: w, ch: h }, LARG / 2, ALT / 2);
  };
  const comeco = (f) => apara(f, { x: 0, y: 0, z: entre(Math.min(440 / f.bw, 300 / f.bh), 0.3, 4), g: 0, q: 0, fl: 1, fu: true, fo: 'livre' });
  const puxa = (h, a, dx, dy) => {
    const p = PROP[a.fo]; const M = 40; let l = a.cx; let t = a.cy; let r = a.cx + a.cw; let b = a.cy + a.ch;
    if (h.includes('w')) l = entre(l + dx, MARGEM, r - M); if (h.includes('e')) r = entre(r + dx, l + M, LARG - MARGEM);
    if (h.includes('n')) t = entre(t + dy, MARGEM, b - M); if (h.includes('s')) b = entre(b + dy, t + M, ALT - MARGEM);
    if (p) {
      const topo = h.includes('n'); const w = Math.min(r - l, (topo ? a.cy + a.ch - MARGEM : ALT - MARGEM - a.cy) * p);
      if (h.includes('w')) l = r - w; else r = l + w;
      if (topo) { b = a.cy + a.ch; t = b - w / p; } else { t = a.cy; b = t + w / p; }
    }
    return { cx: l, cy: t, cw: r - l, ch: b - t };
  };

  // ------------------------------------------------------------ janela de ajuste
  const desliza = (k, rotulo, min, max) => `<label class="lg-d"><span>${rotulo}</span><input type="range" min="${min}" max="${max}" step="1" data-d="${k}"><output></output></label>`;
  const botao = (k, i, t, longo) => `<button type="button" data-b="${k}"${longo ? ` aria-label="${longo}"` : ''}>${ic(i, 20)}<span>${t}</span></button>`;
  const ajusta = (f, ajuste, aoUsar) => {
    let L = ajuste && ajuste.cw > 0 ? { ...ajuste } : comeco(f); let K = 1; let olho;
    SI.abreGaveta({
      titulo: 'Ajustar o logotipo', salvar: 'Usar logotipo', centro: true, classe: 'ge-m lg-m',
      corpo: `<div class="lg-g"><div><div class="lg-pal no-dark" data-pal><div class="lg-pin" data-pin tabindex="0" role="group" aria-label="Logotipo. Arraste ou use as setas para mover."><div class="lg-im" data-im></div><div class="lg-rec" data-rec><i></i><i></i><i></i><i></i><span data-al></span></div></div></div>
          ${desliza('z', 'Zoom', 30, 400)}${desliza('g', 'Inclinar', -45, 45)}<div class="lg-bs">${botao('esq', 'giroe', 'Girar', 'Girar para a esquerda')}${botao('dir', 'girod', 'Girar', 'Girar para a direita')}${botao('esp', 'esp', 'Espelhar')}${botao('auto', 'corte', 'Cortar sobras')}${botao('zera', 'volta', 'Recomeçar')}</div></div>
        <div class="lg-l"><div><h3>Formato</h3><div class="lg-seg" role="group" aria-label="Formato do recorte">${[['livre', 'Livre'], ['deitado', 'Deitado'], ['quadrado', 'Quadrado']].map(([k, t]) => `<button type="button" data-fo="${k}">${t}</button>`).join('')}</div></div>
          <label class="ep-ch"><span><b>Tirar o fundo branco</b></span><input type="checkbox" role="switch" class="ge-sw" data-fu></label>
          <div><h3>Como sai no documento</h3><div class="ep-pa no-dark"><div class="ep-pl"><canvas data-mini role="img" aria-label="Prévia do logotipo"></canvas></div><i></i><i></i><i></i></div></div></div></div>`,
      pronto: (g) => {
        const $ = (s) => g.corpo.querySelector(s);
        const pal = $('[data-pal]'); const pin = $('[data-pin]'); const im = $('[data-im]'); const rec = $('[data-rec]'); const al = $('[data-al]'); const dz = $('[data-d=z]'); const dg = $('[data-d=g]'); const fu = $('[data-fu]');
        const copia = (cv) => { const c = tela(cv.width, cv.height); c.getContext('2d').drawImage(cv, 0, 0); return c; };
        const vistas = { true: copia(f.cv) }; let alcas = ''; let quadro = 0;
        const faixa = (i, a, b, t) => { i.style.setProperty('--a', `${a}%`); i.style.setProperty('--b', `${b}%`); i.nextElementSibling.textContent = t; };
        const pinta = () => {
          if (!vistas[L.fu]) vistas[L.fu] = copia(semFundo(f));
          if (im.firstChild !== vistas[L.fu]) im.replaceChildren(vistas[L.fu]);
          Object.assign(im.style, { left: `${LARG / 2 + L.x}px`, top: `${ALT / 2 + L.y}px`, width: `${f.iw}px`, height: `${f.ih}px`, transform: `translate(-50%,-50%) rotate(${L.q * 90 + L.g}deg) scale(${L.z * L.fl},${L.z})` });
          Object.assign(rec.style, { left: `${L.cx}px`, top: `${L.cy}px`, width: `${L.cw}px`, height: `${L.ch}px` });
          const hs = L.fo === 'livre' ? 'nw n ne e se s sw w' : 'nw ne se sw';
          if (hs !== alcas) { alcas = hs; al.innerHTML = hs.split(' ').map((h) => `<b data-h="${h}" class="${h.length === 1 ? (h === 'n' || h === 's' ? 'is-ns' : 'is-ew') : ''}" style="left:${h.includes('w') ? 0 : h.includes('e') ? 100 : 50}%;top:${h.includes('n') ? 0 : h.includes('s') ? 100 : 50}%;cursor:${h}-resize"></b>`).join(''); }
          const z = Math.round(L.z * 100); const p = (L.g + 45) / 0.9;
          dz.value = z; dg.value = L.g; fu.checked = !L.fu;
          faixa(dz, 0, (z - 30) / 3.7, `${z}%`); faixa(dg, Math.min(50, p), Math.max(50, p), `${L.g}°`);
          g.corpo.querySelectorAll('[data-fo]').forEach((b) => b.setAttribute('aria-pressed', String(b.dataset.fo === L.fo)));
          if (!quadro) quadro = requestAnimationFrame(() => { quadro = 0; const n = Math.min(3, devicePixelRatio || 1); const m = $('[data-mini]'); desenha(m, f, L, 130 * n, 56 * n); m.style.width = `${m.width / n}px`; });
        };
        const poe = (o) => { L = { ...L, ...o }; pinta(); };
        // O zoom cresce a partir do meio do recorte.
        const zoom = (n) => { const z = entre(n, 0.3, 4); const x = L.cx + L.cw / 2 - LARG / 2; const y = L.cy + L.ch / 2 - ALT / 2; const k = z / L.z; poe({ z, x: entre(x + (L.x - x) * k, -900, 900), y: entre(y + (L.y - y) * k, -900, 900) }); };
        const mede = () => { K = pal.clientWidth / LARG || 1; pin.style.transform = `scale(${K})`; pal.style.height = `${ALT * K}px`; pin.style.setProperty('--k', 1 / K); };
        olho = new ResizeObserver(mede); olho.observe(pal); mede();
        pin.addEventListener('pointerdown', (e) => {
          if (e.button) return;
          e.preventDefault(); pin.focus({ preventScroll: true });
          const h = e.target.dataset.h; const a0 = { ...L }; const x0 = e.clientX; const y0 = e.clientY;
          pin.setPointerCapture(e.pointerId); rec.classList.add('is-mexe');
          const anda = (m) => { const dx = (m.clientX - x0) / K; const dy = (m.clientY - y0) / K; poe(h ? puxa(h, a0, dx, dy) : { x: entre(a0.x + dx, -400, 400), y: entre(a0.y + dy, -300, 300) }); };
          const fim = () => { pin.removeEventListener('pointermove', anda); pin.removeEventListener('pointerup', fim); pin.removeEventListener('pointercancel', fim); rec.classList.remove('is-mexe'); };
          pin.addEventListener('pointermove', anda); pin.addEventListener('pointerup', fim); pin.addEventListener('pointercancel', fim);
        });
        pin.addEventListener('wheel', (e) => { e.preventDefault(); zoom(L.z * (e.deltaY < 0 ? 1.06 : 1 / 1.06)); }, { passive: false });
        pin.addEventListener('keydown', (e) => { const d = { ArrowLeft: [-4, 0], ArrowRight: [4, 0], ArrowUp: [0, -4], ArrowDown: [0, 4] }[e.key]; if (d) { e.preventDefault(); poe({ x: entre(L.x + d[0], -400, 400), y: entre(L.y + d[1], -300, 300) }); } });
        dz.addEventListener('input', () => zoom(Number(dz.value) / 100));
        dg.addEventListener('input', () => poe({ g: Number(dg.value) }));
        fu.addEventListener('change', () => poe({ fu: !fu.checked }));
        const faz = { esq: () => apara(f, { ...L, q: (L.q + 3) % 4 }), dir: () => apara(f, { ...L, q: (L.q + 1) % 4 }), esp: () => ({ fl: -L.fl }), auto: () => apara(f, L), zera: () => comeco(f) };
        g.corpo.addEventListener('click', (e) => {
          const b = e.target.closest('[data-b],[data-fo]'); if (!b) return;
          if (b.dataset.b) poe(faz[b.dataset.b]()); else poe(b.dataset.fo === 'livre' ? { fo: 'livre' } : apara(f, { ...L, fo: b.dataset.fo }));
        });
        pinta();
      },
      aoEnviar: async () => { const cv = desenha(tela(1, 1), f, L, 1000, 500); const blob = await blobDe(cv, 'image/png'); olho.disconnect(); aoUsar(blob, L); return true; },
    });
  };

  // ------------------------------------------------------------ campo do formulário
  const campo = (el, o) => {
    const st = { url: o.url || '', blob: null, fonte: null, arquivo: null, ajuste: o.ajuste || null, mudou: false };
    const toque = matchMedia('(pointer: coarse)').matches;
    el.innerHTML = `<div class="lg-z" data-z><div data-miolo></div><div class="lg-s" aria-hidden="true"><span>${ic('sobe', 22)}</span><b>Solte para adicionar</b></div><input type="file" accept="image/png,image/jpeg" tabindex="-1" aria-hidden="true" data-arq></div><p class="ep-er" role="alert" data-er hidden></p>`;
    const $ = (s) => el.querySelector(s);
    const z = $('[data-z]'); const arq = $('[data-arq]');
    const erro = (t) => { const p = $('[data-er]'); p.textContent = t || ''; p.hidden = !t; };
    const pinta = () => {
      z.classList.toggle('is-nada', !st.url);
      $('[data-miolo]').innerHTML = st.url
        ? `<div class="lg-t"><button type="button" class="lg-p no-dark" aria-label="Ajustar o logotipo" data-aj><img src="${st.url}" alt="Logotipo da empresa"></button><div><b>Sai no alto dos documentos</b><div class="lg-a"><button type="button" class="gi-btn" data-aj>${ic('corte', 17)}Ajustar</button><button type="button" class="gi-btn" data-pega>${ic('img', 17)}Trocar</button><button type="button" class="gi-btn is-ic" aria-label="Remover o logotipo" data-tira>${ic('lixo', 17)}</button></div></div></div>`
        : `<button type="button" class="lg-v" data-pega><span>${ic('sobe', 22)}</span><b>${toque ? 'Toque para escolher o logotipo' : 'Arraste o logotipo para cá'}</b>${toque ? '' : '<em>ou <u>escolha no computador</u></em>'}<small>PNG ou JPG, até 5 MB</small></button>`;
    };
    const usa = (f, novo) => (blob, L) => {
      if (st.blob) URL.revokeObjectURL(st.url);
      Object.assign(st, { blob, url: URL.createObjectURL(blob), ajuste: L, mudou: true, arquivo: f });
      if (novo) st.fonte = f;
      pinta();
    };
    const recebe = async (file) => {
      erro('');
      if (!file) return;
      if (!/^image\/(png|jpeg)$/.test(file.type)) { erro('Este arquivo não é uma imagem PNG ou JPG. Escolha outro.'); return; }
      if (file.size > MAX) { erro('A imagem passa de 5 MB. Escolha uma menor.'); return; }
      const url = URL.createObjectURL(file);
      try { const f = prepara(await abreImg(url)); ajusta(f, null, usa(f, true)); } catch (e) { erro(e.message); } finally { URL.revokeObjectURL(url); }
    };
    const reabre = async () => {
      erro('');
      try { st.arquivo = st.arquivo || prepara(await abreImg(`${o.original}?t=${Date.now()}`)); ajusta(st.arquivo, st.ajuste, usa(st.arquivo, false)); } catch { erro('Não deu para abrir o logotipo agora. Tente de novo.'); }
    };
    el.addEventListener('click', (e) => {
      if (e.target.closest('[data-aj]')) reabre();
      else if (e.target.closest('[data-pega]')) { arq.value = ''; arq.click(); } else if (e.target.closest('[data-tira]')) { Object.assign(st, { url: '', blob: null, fonte: null, arquivo: null, ajuste: null, mudou: true }); erro(''); pinta(); $('[data-pega]').focus(); }
    });
    arq.addEventListener('change', () => recebe(arq.files[0]));
    // Solta em qualquer ponto da janela; fora do quadro o navegador não abre o arquivo por cima da página.
    const janela = el.closest('.gi-dr'); let dentro = 0;
    const solta = (on) => { if (!on) dentro = 0; z.classList.toggle('is-solta', on); };
    const temArq = (e) => e.dataTransfer && [...e.dataTransfer.types].includes('Files');
    janela.addEventListener('dragenter', (e) => { if (!temArq(e)) return; e.preventDefault(); dentro += 1; solta(true); z.scrollIntoView({ block: 'nearest', behavior: reduce ? 'auto' : 'smooth' }); });
    janela.addEventListener('dragover', (e) => { if (temArq(e)) e.preventDefault(); });
    janela.addEventListener('dragleave', () => { dentro -= 1; if (dentro <= 0) solta(false); });
    janela.addEventListener('drop', (e) => { if (!temArq(e)) return; e.preventDefault(); solta(false); recebe(e.dataTransfer.files[0]); });
    pinta();
    return {
      async valores() {
        if (!st.mudou) return {};
        if (!st.blob) return { logo_remove: '1' };
        const v = { logo: new File([st.blob], 'logotipo.png', { type: 'image/png' }), logo_edit: JSON.stringify(st.ajuste) };
        if (st.fonte) { // a imagem inteira, já reduzida neste aparelho
          let b = await blobDe(st.fonte.cv, 'image/png');
          if (b.size > 4e6 && st.fonte.opaca) b = await blobDe(st.fonte.cv, 'image/jpeg', 0.9);
          if (b.size <= MAX) v.logo_source = new File([b], 'original', { type: b.type });
        }
        return v;
      },
    };
  };
  return { campo };
})();
