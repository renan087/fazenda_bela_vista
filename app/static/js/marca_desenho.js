/* Quadro para desenhar a marca a ferro com o mouse, a caneta ou o dedo (prefixo md-).
   Cada traço, ao soltar, é corrigido: reta, círculo, elipse, arco, cantos ou curva lisa. A pessoa pode deixar como desenhou.
   Usado na janela da marca (SiSGeo) e na página que o cliente abre no telefone. Medidas em milésimos do lado menor do quadro. */
window.MarcaDesenho = (() => {
  const GROSSO = 46; // largura do traço
  const dist = (a, b) => Math.hypot(a[0] - b[0], a[1] - b[1]);
  const comprimento = (p) => p.reduce((s, x, i) => (i ? s + dist(p[i - 1], x) : 0), 0);
  const caixa = (p) => p.reduce((c, [x, y]) => [Math.min(c[0], x), Math.min(c[1], y), Math.max(c[2], x), Math.max(c[3], y)], [1e9, 1e9, -1e9, -1e9]);

  // ------------------------------------------------------------ contas
  const reparte = (p, n) => { // n pontos à mesma distância um do outro
    const total = comprimento(p);
    if (!total) return Array.from({ length: n }, () => p[0].slice());
    const out = [p[0].slice()]; let i = 1; let andou = 0;
    for (let k = 1; k < n - 1; k += 1) {
      const alvo = (total * k) / (n - 1);
      while (i < p.length - 1 && andou + dist(p[i - 1], p[i]) < alvo) { andou += dist(p[i - 1], p[i]); i += 1; }
      const d = dist(p[i - 1], p[i]) || 1; const t = Math.min(1, (alvo - andou) / d);
      out.push([p[i - 1][0] + (p[i][0] - p[i - 1][0]) * t, p[i - 1][1] + (p[i][1] - p[i - 1][1]) * t]);
    }
    out.push(p[p.length - 1].slice());
    return out;
  };
  const alisa = (p, raio, fechado) => { // média com peso em volta; nas pontas abertas a janela encolhe e elas não saem do lugar
    const n = p.length;
    return p.map((_, i) => {
      const r = fechado ? raio : Math.min(raio, i, n - 1 - i); let x = 0; let y = 0; let s = 0;
      for (let k = -r; k <= r; k += 1) { const w = Math.exp(-2 * (k / (r || 1)) ** 2); const q = p[(i + k + n * 4) % n]; x += q[0] * w; y += q[1] * w; s += w; }
      return [x / s, y / s];
    });
  };
  const resolve = (m) => { // sistema linear pequeno, por eliminação
    const n = m.length;
    for (let c = 0; c < n; c += 1) {
      let pv = c; for (let r = c + 1; r < n; r += 1) if (Math.abs(m[r][c]) > Math.abs(m[pv][c])) pv = r;
      if (Math.abs(m[pv][c]) < 1e-10) return null;
      [m[c], m[pv]] = [m[pv], m[c]];
      for (let r = 0; r < n; r += 1) if (r !== c) { const f = m[r][c] / m[c][c]; for (let k = c; k <= n; k += 1) m[r][k] -= f * m[c][k]; }
    }
    return m.map((l, i) => l[n] / l[i]);
  };
  const minimos = (linhas, alvo) => { // mínimos quadrados
    const n = linhas[0].length; const m = Array.from({ length: n }, () => new Array(n + 1).fill(0));
    linhas.forEach((l, q) => l.forEach((a, i) => { l.forEach((b, j) => { m[i][j] += a * b; }); m[i][n] += a * alvo[q]; }));
    return resolve(m);
  };

  // ------------------------------------------------------------ formas
  function elipse(p, folga = 1) { // `folga` aceita mais tremor
    const cx = p.reduce((s, q) => s + q[0], 0) / p.length; const cy = p.reduce((s, q) => s + q[1], 0) / p.length;
    const esc = Math.max(...p.map((q) => Math.hypot(q[0] - cx, q[1] - cy))) || 1;
    const u = p.map((q) => [(q[0] - cx) / esc, (q[1] - cy) / esc]);
    const s = minimos(u.map(([x, y]) => [x * x, x * y, y * y, x, y]), u.map(() => 1));
    if (!s) return null;
    const [A, B, C, D, E] = s; const det = 4 * A * C - B * B;
    if (det <= 1e-9) return null;
    const x0 = (B * E - 2 * C * D) / det; const y0 = (B * D - 2 * A * E) / det;
    const k = 1 + A * x0 * x0 + B * x0 * y0 + C * y0 * y0; // valor da cônica no centro
    let ang = 0.5 * Math.atan2(B, A - C);
    const l1 = A * Math.cos(ang) ** 2 + B * Math.cos(ang) * Math.sin(ang) + C * Math.sin(ang) ** 2; const l2 = A + C - l1;
    if (k / l1 <= 0 || k / l2 <= 0) return null;
    let a = Math.sqrt(k / l1) * esc; let b = Math.sqrt(k / l2) * esc;
    if (b > a) { [a, b] = [b, a]; ang += Math.PI / 2; }
    const c = [cx + x0 * esc, cy + y0 * esc];
    const no = ([x, y]) => { const dx = x - c[0]; const dy = y - c[1]; return [dx * Math.cos(ang) + dy * Math.sin(ang), dy * Math.cos(ang) - dx * Math.sin(ang)]; };
    const erro = p.map((q) => { const [x, y] = no(q); const r = Math.hypot(x / a, y / b); return r ? Math.abs(1 - 1 / r) * Math.hypot(x, y) : b; });
    const media = (a + b) / 2;
    if (b < a * 0.12 || erro.reduce((t, e) => t + e, 0) / erro.length > media * 0.045 * folga || Math.max(...erro) > media * 0.2 * folga) return null;
    const circulo = b > a * 0.84;
    if (circulo) { a = media; b = media; ang = 0; } else { const q = Math.round(ang / (Math.PI / 2)) * (Math.PI / 2); if (Math.abs(ang - q) < 0.2) ang = q; }
    // começa onde a pessoa começou e gira para o mesmo lado
    const t0 = (() => { const [dx, dy] = [p[0][0] - c[0], p[0][1] - c[1]]; return Math.atan2((dy * Math.cos(ang) - dx * Math.sin(ang)) / b, (dx * Math.cos(ang) + dy * Math.sin(ang)) / a); })();
    const giro = p.reduce((t, q, i) => { const z = p[(i + 1) % p.length]; return t + (q[0] * z[1] - z[0] * q[1]); }, 0) < 0 ? -1 : 1;
    const pts = Array.from({ length: 97 }, (_, i) => { const t = t0 + (giro * 2 * Math.PI * i) / 96; const x = a * Math.cos(t); const y = b * Math.sin(t); return [c[0] + x * Math.cos(ang) - y * Math.sin(ang), c[1] + x * Math.sin(ang) + y * Math.cos(ang)]; });
    return { pts, nome: circulo ? 'um círculo' : 'uma elipse' };
  }
  function cantos(p, passo, fechado) {
    const n = p.length; const k = Math.max(2, Math.round(Math.min(60, Math.max(26, n * passo * 0.07)) / passo));
    const vira = p.map((q, i) => {
      if (!fechado && (i < k || i >= n - k)) return 0;
      const a = p[(i - k + n) % n]; const b = p[(i + k) % n];
      const d = Math.abs(Math.atan2(b[1] - q[1], b[0] - q[0]) - Math.atan2(q[1] - a[1], q[0] - a[0]));
      return d > Math.PI ? 2 * Math.PI - d : d;
    });
    const out = [];
    vira.forEach((v, i) => {
      if (v < 0.87) return; // 50 graus
      for (let j = 1; j <= k * 1.5; j += 1) { const a = fechado ? vira[(i - j + n * 2) % n] : vira[i - j] || 0; const b = fechado ? vira[(i + j) % n] : vira[i + j] || 0; if (a >= v || b > v) return; }
      out.push(i);
    });
    return out;
  }
  const desvio = (p, a, b) => { const d = dist(a, b) || 1; return Math.max(...p.map((q) => Math.abs((b[0] - a[0]) * (a[1] - q[1]) - (a[0] - q[0]) * (b[1] - a[1])) / d)); };
  function arco(a, m, b) { // círculo que passa pelos três pontos, de a até b por m
    const d = 2 * (a[0] * (m[1] - b[1]) + m[0] * (b[1] - a[1]) + b[0] * (a[1] - m[1]));
    if (Math.abs(d) < 1e-6) return [a, b];
    const q = (z) => z[0] * z[0] + z[1] * z[1];
    const c = [(q(a) * (m[1] - b[1]) + q(m) * (b[1] - a[1]) + q(b) * (a[1] - m[1])) / d, (q(a) * (b[0] - m[0]) + q(m) * (a[0] - b[0]) + q(b) * (m[0] - a[0])) / d];
    const an = (z) => Math.atan2(z[1] - c[1], z[0] - c[0]); const pos = (z) => ((z % (2 * Math.PI)) + 2 * Math.PI) % (2 * Math.PI);
    const t0 = an(a); const fim = pos(an(b) - t0); const meio = pos(an(m) - t0); const volta = meio < fim ? fim : fim - 2 * Math.PI; const r = dist(a, c);
    return Array.from({ length: 49 }, (_, i) => [c[0] + r * Math.cos(t0 + (volta * i) / 48), c[1] + r * Math.sin(t0 + (volta * i) / 48)]);
  }
  function trecho(p) { // o que é este pedaço entre dois cantos
    const a = p[0]; const b = p[p.length - 1]; const corda = dist(a, b); const len = comprimento(p);
    if (desvio(p, a, b) < Math.max(corda * 0.075, 20) && len < corda * 1.5) return { tipo: 'reta', p };
    const s = minimos(p.map(([x, y]) => [x, y, 1]), p.map(([x, y]) => x * x + y * y));
    if (s) {
      const c = [s[0] / 2, s[1] / 2]; const r = Math.sqrt(Math.max(0, s[2] + c[0] * c[0] + c[1] * c[1]));
      const er = p.map((q) => Math.abs(dist(q, c) - r));
      if (er.reduce((t, e) => t + e, 0) / er.length < len * 0.022 && Math.max(...er) < len * 0.07) {
        const q = p[Math.floor(p.length / 2)]; const d = dist(q, c) || 1;
        return { tipo: 'arco', p, m: [c[0] + ((q[0] - c[0]) * r) / d, c[1] + ((q[1] - c[1]) * r) / d] };
      }
    }
    return { tipo: 'curva', p: alisa(alisa(p, Math.max(2, Math.round(p.length * 0.09))), Math.max(2, Math.round(p.length * 0.06))) };
  }
  const cruza = (r, s) => { // onde duas retas se encontram
    const [a, b] = r; const [c, d] = s; const z = (a[0] - b[0]) * (c[1] - d[1]) - (a[1] - b[1]) * (c[0] - d[0]);
    if (Math.abs(z) < 1e-6) return null;
    const e = a[0] * b[1] - a[1] * b[0]; const f = c[0] * d[1] - c[1] * d[0];
    return [(e * (c[0] - d[0]) - (a[0] - b[0]) * f) / z, (e * (c[1] - d[1]) - (a[1] - b[1]) * f) / z];
  };
  const miolo = (p) => { const n = p.length; const f = Math.floor(n * 0.15); return [p[f], p[n - 1 - f]]; };

  // ponta perto de outro traço encosta nele: primeiro nas pontas, depois no meio
  function encosta(q, outros) {
    let melhor = null; let d = 42;
    outros.forEach((o) => [o[0], o[o.length - 1]].forEach((z) => { const x = dist(q, z); if (x < d) { d = x; melhor = { z, ponta: true }; } }));
    if (melhor) return melhor;
    d = 34;
    outros.forEach((o) => { for (let i = 1; i < o.length; i += 1) { const a = o[i - 1]; const b = o[i]; const l = dist(a, b) ** 2 || 1; const t = Math.max(0, Math.min(1, ((q[0] - a[0]) * (b[0] - a[0]) + (q[1] - a[1]) * (b[1] - a[1])) / l)); const z = [a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t]; const x = dist(q, z); if (x < d) { d = x; melhor = { z, ponta: false }; } } });
    return melhor;
  }

  // Recebe os pontos do traço e os outros traços já prontos. Devolve { pts, nome, de }: `de` é o traço original alinhado, para a animação.
  function corrige(cru, outros = []) {
    const c = caixa(cru); const diag = Math.hypot(c[2] - c[0], c[3] - c[1]); const total = comprimento(cru);
    if (diag < 22) { const m = [(c[0] + c[2]) / 2, (c[1] + c[3]) / 2]; return { pts: [m, [m[0] + 0.1, m[1]]], nome: 'um ponto', de: cru }; }
    const n = Math.round(Math.min(220, Math.max(28, total / 7))); const passo = total / (n - 1);
    let p = alisa(reparte(cru, n), 2);
    const fechado = dist(p[0], p[n - 1]) < Math.max(total * 0.13, 30) && total > diag * 1.9;
    if (fechado) {
      // com um canto só (onde as pontas se encontram) ainda é uma bola tremida; com mais, é figura com quinas
      const e = elipse(p) || (cantos(p.slice(0, -1), passo, true).length < 2 && elipse(p, 1.75));
      if (e) return { ...e, de: cru };
      p = p.slice(0, -1);
    }
    const reta = !fechado && desvio(p, p[0], p[n - 1]) < Math.max(dist(p[0], p[n - 1]) * 0.08, 20) && total < dist(p[0], p[n - 1]) * 1.5;
    let idx = reta ? [] : cantos(p, passo, fechado);
    if (fechado) {
      if (!idx.length) { const s = alisa(alisa(p, Math.round(n * 0.05), true), Math.round(n * 0.04), true); return { pts: [...s, s[0]], nome: 'uma curva fechada', de: cru }; }
      const i0 = idx[0]; p = [...p.slice(i0), ...p.slice(0, i0), p[i0]]; idx = idx.slice(1).map((i) => i - i0);
    }
    // canto que quase não sai da linha entre os vizinhos é tremor da mão, não canto
    for (let i = 0; i < idx.length;) { const a = p[idx[i - 1] || 0]; const b = p[idx[i + 1] || p.length - 1]; if (dist(a, b) > 1 && desvio([p[idx[i]]], a, b) < Math.max(dist(a, b) * 0.09, 20)) { idx.splice(i, 1); i = Math.max(0, i - 1); } else i += 1; }
    const marcos = [0, ...idx, p.length - 1];
    const partes = marcos.slice(1).map((b, i) => trecho(p.slice(marcos[i], b + 1)));
    const v = marcos.map((i) => p[i].slice()); const antes = v.map((q) => q.slice());
    const ult = v.length - 1;
    // canto entre duas retas vai para onde elas se cruzam (a mão arredonda o canto)
    partes.forEach((s, i) => { const prox = i + 1 < partes.length ? i + 1 : fechado ? 0 : -1; if (prox < 0 || prox === i || s.tipo !== 'reta' || partes[prox].tipo !== 'reta') return; const x = cruza(miolo(s.p), miolo(partes[prox].p)); const k = i + 1; if (x && dist(x, v[k]) < 60) { v[k] = x; if (k === ult && fechado) v[0] = x.slice(); } });
    // reta quase deitada ou quase em pé fica certinha
    const eixo = partes.map((s, i) => { if (s.tipo !== 'reta') return -1; const t = Math.abs(Math.atan2(v[i + 1][1] - v[i][1], v[i + 1][0] - v[i][0])); return t < 0.14 || t > Math.PI - 0.14 ? 1 : Math.abs(t - Math.PI / 2) < 0.14 ? 0 : -1; });
    for (let r = 0; r < 4; r += 1) eixo.forEach((e, i) => { if (e < 0) return; const m = (v[i][e] + v[i + 1][e]) / 2; v[i][e] = m; v[i + 1][e] = m; if (fechado) { if (i + 1 === ult) v[0][e] = m; if (i === 0) v[ult][e] = m; } });
    if (!fechado) {
      const sa = encosta(v[0], outros); const sb = encosta(v[ult], outros);
      const so = partes.length === 1 && eixo[0] >= 0; const e = eixo[0];
      [[sa, 0, ult], [sb, ult, 0]].forEach(([s, i, j]) => {
        if (!s) return;
        if (so && !(sa && sb && sa.ponta && sb.ponta)) { if (s.ponta) { v[i][e] = s.z[e]; v[j][e] = s.z[e]; } v[i][1 - e] = s.z[1 - e]; } else v[i] = s.z.slice();
      });
    }
    const pts = [];
    partes.forEach((s, i) => {
      const a = v[i]; const b = v[i + 1]; const da = [a[0] - antes[i][0], a[1] - antes[i][1]]; const db = [b[0] - antes[i + 1][0], b[1] - antes[i + 1][1]];
      const novo = s.tipo === 'reta' ? [a, b] : s.tipo === 'arco' ? arco(a, [s.m[0] + (da[0] + db[0]) / 2, s.m[1] + (da[1] + db[1]) / 2], b)
        : s.p.map((q, k) => { const t = k / (s.p.length - 1); return [q[0] + da[0] * (1 - t) + db[0] * t, q[1] + da[1] * (1 - t) + db[1] * t]; });
      pts.push(...(i ? novo.slice(1) : novo));
    });
    const retas = partes.every((s) => s.tipo === 'reta');
    const nome = partes.length === 1 ? { reta: 'uma linha reta', arco: 'um arco', curva: 'uma curva lisa' }[partes[0].tipo]
      : retas && fechado ? ({ 3: 'um triângulo', 4: 'uma figura de quatro lados' }[partes.length] || 'uma figura fechada') : retas ? 'linhas retas com canto' : 'um traço limpo';
    return { pts, nome, de: fechado ? p : cru };
  }

  // ------------------------------------------------------------ quadro
  const d = (p) => `M${p.map((q) => `${q[0].toFixed(1)} ${q[1].toFixed(1)}`).join('L')}`;
  const ic = (p) => `<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${p}"/></svg>`;
  const NS = 'http://www.w3.org/2000/svg';

  function monta(el, { aoMudar } = {}) {
    const reduz = matchMedia('(prefers-reduced-motion: reduce)').matches;
    el.classList.add('md');
    el.innerHTML = `<div class="md-q no-dark" data-md-q><svg viewBox="-500 -500 1000 1000" role="img" aria-label="Quadro para desenhar a marca"></svg><p class="md-d" aria-hidden="true"><b>Desenhe aqui</b><span>Use o dedo ou o mouse. O traço se corrige ao soltar.</span></p></div>
      <div class="md-b"><p class="md-s" role="status" data-md-s></p><button type="button" class="md-l" data-md-cru hidden></button><span class="md-e"></span><button type="button" class="md-l" data-md-volta disabled>${ic('M9 14 4 9l5-5M4 9h10a6 6 0 0 1 0 12h-3')}Desfazer</button><button type="button" class="md-l" data-md-limpa disabled>${ic('M4 7h16M9 7V4h6v3M6 7l1 13h10l1-13')}Limpar</button></div>`;
    const q = el.querySelector('[data-md-q]'); const svg = q.querySelector('svg'); const st = el.querySelector('[data-md-s]');
    const bCru = el.querySelector('[data-md-cru]'); const bVolta = el.querySelector('[data-md-volta]'); const bLimpa = el.querySelector('[data-md-limpa]');
    let tracos = []; let passado = []; let atual = null; let dedo = null;
    const visto = (t) => (t.cru ? t.mao : t.certo.pts);
    const novoPath = () => { const p = document.createElementNS(NS, 'path'); p.setAttribute('stroke-width', GROSSO); svg.append(p); return p; };
    const estado = () => {
      q.classList.toggle('is-tem', !!(tracos.length || atual));
      bVolta.disabled = !passado.length; bLimpa.disabled = !tracos.length;
      const u = tracos[tracos.length - 1];
      st.textContent = u ? (u.cru ? 'Último traço: do jeito que você desenhou.' : `Último traço: ${u.certo.nome}.`) : '';
      bCru.hidden = !u; if (u) bCru.textContent = u.cru ? 'Corrigir o traço' : 'Deixar como desenhei';
      if (aoMudar) aoMudar(tracos.length > 0);
    };
    const leva = (t, de, para) => { // o traço desliza do que era para o que ficou
      cancelAnimationFrame(t.anima);
      if (reduz) { t.el.setAttribute('d', d(para)); return; }
      const a = reparte(de, 90); const b = reparte(para, 90); const t0 = performance.now();
      const quadro = (agora) => { const x = Math.min(1, (agora - t0) / 260); const k = 1 - (1 - x) ** 3; if (x >= 1) { t.el.setAttribute('d', d(para)); return; } t.el.setAttribute('d', d(a.map((z, i) => [z[0] + (b[i][0] - z[0]) * k, z[1] + (b[i][1] - z[1]) * k]))); t.anima = requestAnimationFrame(quadro); };
      t.anima = requestAnimationFrame(quadro);
    };
    const refaz = () => { svg.replaceChildren(); tracos.forEach((t) => { cancelAnimationFrame(t.anima); t.el = novoPath(); t.el.setAttribute('d', d(visto(t))); }); estado(); };
    const guarda = () => { passado.push(tracos.map((t) => ({ ...t }))); };

    const ponto = (e) => { const r = svg.getBoundingClientRect(); const k = 1000 / Math.min(r.width, r.height); const lim = (v, m) => Math.max(-m + GROSSO / 2, Math.min(m - GROSSO / 2, v)); return [lim((e.clientX - r.left - r.width / 2) * k, (r.width * k) / 2), lim((e.clientY - r.top - r.height / 2) * k, (r.height * k) / 2)]; };
    q.addEventListener('pointerdown', (e) => {
      if (dedo !== null || (e.pointerType === 'mouse' && e.button)) return;
      e.preventDefault(); dedo = e.pointerId;
      try { q.setPointerCapture(dedo); } catch { /* navegador sem captura */ }
      atual = { pts: [ponto(e)], el: novoPath() };
      atual.el.setAttribute('d', d([atual.pts[0], [atual.pts[0][0] + 0.1, atual.pts[0][1]]]));
      q.classList.add('is-tem');
    });
    q.addEventListener('pointermove', (e) => {
      if (e.pointerId !== dedo || !atual) return;
      const evs = e.getCoalescedEvents ? e.getCoalescedEvents() : [];
      (evs.length ? evs : [e]).forEach((x) => { const z = ponto(x); if (dist(z, atual.pts[atual.pts.length - 1]) > 2) atual.pts.push(z); });
      if (atual.pts.length > 1) atual.el.setAttribute('d', d(atual.pts));
    });
    const solta = (e) => {
      if (e.pointerId !== dedo || !atual) return;
      const t = atual; atual = null; dedo = null;
      if (t.pts.length === 1) t.pts.push([t.pts[0][0] + 0.1, t.pts[0][1]]);
      const certo = corrige(t.pts, tracos.map(visto));
      const c = caixa(t.pts); const novo = { mao: Math.hypot(c[2] - c[0], c[3] - c[1]) < 22 ? certo.pts : alisa(reparte(t.pts, Math.round(Math.min(220, Math.max(28, comprimento(t.pts) / 7)))), 2), certo, cru: false, el: t.el };
      guarda(); tracos = [...tracos, novo]; estado(); leva(novo, certo.de, certo.pts);
    };
    q.addEventListener('pointerup', solta);
    q.addEventListener('pointercancel', solta);
    q.addEventListener('touchmove', (e) => e.preventDefault(), { passive: false }); // a página não rola enquanto a pessoa desenha
    bVolta.addEventListener('click', () => { const x = passado.pop(); if (x) { tracos = x; refaz(); } });
    bLimpa.addEventListener('click', () => { guarda(); tracos = []; refaz(); });
    bCru.addEventListener('click', () => { guarda(); const u = { ...tracos[tracos.length - 1] }; u.cru = !u.cru; tracos = [...tracos.slice(0, -1), u]; estado(); leva(u, u.cru ? u.certo.pts : u.mao, visto(u)); });
    estado();

    return {
      vazio: () => !tracos.length,
      // PNG recortado no desenho, preto no branco. Desenho pequeno no quadro sai com o traço grosso do mesmo jeito.
      arquivo: () => new Promise((ok, nao) => {
        const todos = tracos.map(visto); const c = caixa(todos.flat()); const lado = Math.max(c[2] - c[0], c[3] - c[1], 60);
        const traco = Math.min(GROSSO, Math.max(lado * 0.07, 10)); const folga = traco * 0.5 + lado * 0.04; const k = 900 / (lado + folga * 2);
        const cv = document.createElement('canvas'); cv.width = Math.round((c[2] - c[0] + folga * 2) * k); cv.height = Math.round((c[3] - c[1] + folga * 2) * k);
        const x = cv.getContext('2d'); x.fillStyle = '#fff'; x.fillRect(0, 0, cv.width, cv.height);
        x.setTransform(k, 0, 0, k, (folga - c[0]) * k, (folga - c[1]) * k); x.lineCap = 'round'; x.lineJoin = 'round'; x.lineWidth = traco; x.strokeStyle = '#000';
        todos.forEach((p) => { x.beginPath(); p.forEach((z, i) => (i ? x.lineTo(z[0], z[1]) : x.moveTo(z[0], z[1]))); x.stroke(); });
        cv.toBlob((b) => (b ? ok(new File([b], 'marca.png', { type: 'image/png' })) : nao(new Error('Não consegui preparar o desenho. Tente de novo.'))), 'image/png');
      }),
    };
  }
  return { monta, corrige };
})();
