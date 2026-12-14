/* Contas das glebas: margem de segurança dentro do imóvel, traço que acompanha a divisa, faixa da cerca e áreas em comum.
   Tudo em metros, num plano local ao redor do imóvel (gleba_geo.plano). Pontos no formato [x, y]. Sem tela e sem mapa.
   O servidor confere de novo em app/services/area_glebas.py. */
(() => {
  const H = Math.hypot;
  const MAX_VERTICES = 99;   // o banco aceita 100 pontos, contando o primeiro repetido no fim
  const E2 = (1 / 298.257223563) * (2 - 1 / 298.257223563);

  const plano = (lng0, lat0) => {
    const r = Math.PI / 180, s = Math.sin(lat0 * r), w = 1 - E2 * s * s;
    const ky = (r * 6378137 * (1 - E2)) / w ** 1.5, kx = (r * 6378137 * Math.cos(lat0 * r)) / Math.sqrt(w);
    return { ida: (lng, lat) => [(lng - lng0) * kx, (lat - lat0) * ky], volta: (p) => [lng0 + p[0] / kx, lat0 + p[1] / ky] };
  };

  const uni = (a, b) => { const d = H(b[0] - a[0], b[1] - a[1]) || 1; return [(b[0] - a[0]) / d, (b[1] - a[1]) / d]; };
  const dist = (a, b) => H(b[0] - a[0], b[1] - a[1]);
  const area2 = (r) => r.reduce((t, a, i) => { const b = r[(i + 1) % r.length]; return t + a[0] * b[1] - b[0] * a[1]; }, 0);
  const doSeg = (p, a, b) => {
    const dx = b[0] - a[0], dy = b[1] - a[1], l = dx * dx + dy * dy;
    const t = l ? Math.max(0, Math.min(1, ((p[0] - a[0]) * dx + (p[1] - a[1]) * dy) / l)) : 0;
    const q = [a[0] + t * dx, a[1] + t * dy];
    return { d: dist(p, q), p: q, t };
  };
  // Cruzamento de a-b com c-d: fração em cada um, ou null.
  const cruza = (a, b, c, d, e = 1e-9) => {
    const rx = b[0] - a[0], ry = b[1] - a[1], sx = d[0] - c[0], sy = d[1] - c[1], den = rx * sy - ry * sx;
    if (Math.abs(den) < 1e-12) return null;
    const t = ((c[0] - a[0]) * sy - (c[1] - a[1]) * sx) / den, u = ((c[0] - a[0]) * ry - (c[1] - a[1]) * rx) / den;
    return t >= -e && t <= 1 + e && u >= -e && u <= 1 + e ? [t, u] : null;
  };

  const limpa = (anel, fechado = true, min = 0.02, reta = 0.005) => {
    let r = anel.filter((p, i) => !i || dist(p, anel[i - 1]) > min);
    if (fechado) while (r.length > 1 && dist(r[0], r[r.length - 1]) <= min) r.pop();
    for (let i = fechado ? 0 : 1; i < r.length - (fechado ? 0 : 1) && r.length > 2;) {
      const a = r[(i + r.length - 1) % r.length], b = r[i], c = r[(i + 1) % r.length];
      const s = doSeg(b, a, c);
      if (s.d < reta && s.t > 0 && s.t < 1) r.splice(i, 1); else i += 1;
    }
    return r;
  };

  const dentro = (p, aneis) => {
    let ok = false;
    aneis.forEach((r) => {
      for (let i = 0, j = r.length - 1; i < r.length; j = i, i += 1) {
        const a = r[i], b = r[j];
        if ((a[1] > p[1]) !== (b[1] > p[1]) && p[0] < ((b[0] - a[0]) * (p[1] - a[1])) / (b[1] - a[1]) + a[0]) ok = !ok;
      }
    });
    return ok;
  };
  const perto = (p, aneis) => {
    let m = { d: Infinity };
    aneis.forEach((r, k) => r.forEach((a, i) => {
      const s = doSeg(p, a, r[(i + 1) % r.length]);
      if (s.d < m.d) m = { ...s, k, i };
    }));
    return m;
  };

  // Recuo do imóvel para dentro. `poligonos`: [[anel de fora, buraco, ...], ...]. Devolve os anéis do que sobra.
  const recuo = (poligonos, m) => {
    const aneis = [];
    poligonos.forEach((rings) => rings.forEach((bruto, k) => {
      const r = limpa(bruto);
      if (r.length < 3) return;
      if (area2(r) > 0 !== (k === 0)) r.reverse();  // o lado de dentro fica sempre à esquerda do traço
      aneis.push(r);
    }));
    const faixas = [], segs = [];
    const poe = (pts) => {
      const q = area2(pts) < 0 ? [...pts].reverse() : pts;
      const xs = q.map((p) => p[0]), ys = q.map((p) => p[1]);
      faixas.push({ q, x0: Math.min(...xs), x1: Math.max(...xs), y0: Math.min(...ys), y1: Math.max(...ys) });
    };
    aneis.forEach((r) => {
      const n = r.length;
      const nor = r.map((a, i) => { const u = uni(a, r[(i + 1) % n]); return [-u[1], u[0]]; });
      r.forEach((a, i) => {
        const b = r[(i + 1) % n], v = nor[i], w = nor[(i + 1) % n];
        const a1 = [a[0] + v[0] * m, a[1] + v[1] * m], b1 = [b[0] + v[0] * m, b[1] + v[1] * m];
        poe([a, b, b1, a1]);
        segs.push([a1, b1]);
        const cr = v[0] * w[1] - v[1] * w[0], pr = v[0] * w[0] + v[1] * w[1];
        if (cr < 0 || (cr === 0 && pr < 0)) {  // canto que entra no imóvel: contorna em leque, nunca mais perto que m
          const ang = cr === 0 ? -Math.PI : Math.atan2(cr, pr), k = Math.ceil(Math.abs(ang) / (Math.PI / 3)), passo = ang / k, f = m / Math.cos(passo / 2);
          const arco = [b1];
          for (let j = 0; j < k; j += 1) {
            const t = passo * (j + 0.5), c = Math.cos(t), s = Math.sin(t);
            arco.push([b[0] + f * (v[0] * c - v[1] * s), b[1] + f * (v[0] * s + v[1] * c)]);
          }
          arco.push([b[0] + w[0] * m, b[1] + w[1] * m]);
          poe([b, ...arco]);
          for (let j = 1; j < arco.length; j += 1) segs.push([arco[j - 1], arco[j]]);
        }
      });
    });
    const cx = segs.map(([a, b]) => [Math.min(a[0], b[0]), Math.max(a[0], b[0]), Math.min(a[1], b[1]), Math.max(a[1], b[1])]);
    const cortes = segs.map(() => [0, 1]);
    for (let i = 0; i < segs.length; i += 1) {
      for (let j = i + 1; j < segs.length; j += 1) {
        if (cx[i][0] > cx[j][1] + 1e-6 || cx[j][0] > cx[i][1] + 1e-6 || cx[i][2] > cx[j][3] + 1e-6 || cx[j][2] > cx[i][3] + 1e-6) continue;
        const c = cruza(...segs[i], ...segs[j]);
        if (c) { cortes[i].push(Math.max(0, Math.min(1, c[0]))); cortes[j].push(Math.max(0, Math.min(1, c[1]))); }
      }
    }
    const coberto = (p) => faixas.some((f) => {
      if (p[0] <= f.x0 || p[0] >= f.x1 || p[1] <= f.y0 || p[1] >= f.y1) return false;
      return f.q.every((a, i) => {
        const b = f.q[(i + 1) % f.q.length], l = dist(a, b);
        return l < 1e-9 || ((b[0] - a[0]) * (p[1] - a[1]) - (b[1] - a[1]) * (p[0] - a[0])) / l > 1e-5;
      });
    });
    const pedacos = [];
    segs.forEach(([a, b], i) => {
      const ts = cortes[i].sort((x, y) => x - y), l = dist(a, b);
      let t0 = ts[0];
      for (let k = 1; k < ts.length; k += 1) {
        if ((ts[k] - t0) * l < 1e-4) continue;
        const em = (t) => [a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t];
        const meio = em((t0 + ts[k]) / 2);
        if (!coberto(meio) && dentro(meio, aneis)) pedacos.push({ a: em(t0), b: em(ts[k]), u: false });
        t0 = ts[k];
      }
    });
    // Emenda os pedaços em anéis fechados.
    const grade = new Map(), cel = (p) => [Math.round(p[0] * 20), Math.round(p[1] * 20)];
    pedacos.forEach((s) => { const k = cel(s.a).join(); if (!grade.has(k)) grade.set(k, []); grade.get(k).push(s); });
    const segue = (p) => {
      const [gx, gy] = cel(p);
      let melhor = null, md = 0.02;
      for (let x = gx - 1; x <= gx + 1; x += 1) for (let y = gy - 1; y <= gy + 1; y += 1) (grade.get(`${x},${y}`) || []).forEach((s) => { const d = dist(p, s.a); if (!s.u && d < md) { md = d; melhor = s; } });
      return melhor;
    };
    const saida = [];
    pedacos.forEach((ini) => {
      if (ini.u) return;
      const anel = [];
      let s = ini;
      while (s) { s.u = true; anel.push(s.a); if (dist(s.b, ini.a) < 0.02) break; s = segue(s.b); }
      if (!s) return;
      const r = limpa(anel, true, 0.05);
      if (r.length > 2 && Math.abs(area2(r)) > 20) saida.push(r);
    });
    return saida;
  };

  // Caminho pela margem entre dois pontos dela, pelo lado mais curto (ou pelo comprido). Só os cantos do meio.
  const borda = (a, b, x, y, r, comprido = false) => {
    const n = r.length;
    const anda = (p, q) => { const c = []; let i = p.i; if (p.i === q.i && q.t >= p.t) return c; do { i = (i + 1) % n; c.push(r[i]); } while (i !== q.i && c.length <= n); return c; };
    const mede = (c) => [a, ...c, b].reduce((t, q, i, l) => (i ? t + dist(l[i - 1], q) : 0), 0);
    const c1 = anda(x, y), c2 = anda(y, x).reverse();
    return (mede(c1) <= mede(c2)) !== comprido ? c1 : c2;
  };
  // Pontos que entram entre dois cantos para o traço não sair da margem. null: não há caminho (pedaços separados do imóvel).
  const meio = (a, b, S, segue) => {
    const x = perto(a, S), y = perto(b, S);
    if (segue && x.d < 0.6 && y.d < 0.6 && x.k === y.k) return borda(a, b, x, y, S[x.k]);
    const l = dist(a, b);
    if (l < 0.05) return [];
    const ts = [0, 1];
    S.forEach((r) => r.forEach((p, i) => { const c = cruza(a, b, p, r[(i + 1) % r.length]); if (c) ts.push(Math.max(0, Math.min(1, c[0]))); }));
    ts.sort((p, q) => p - q);
    const em = (t) => [a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t];
    const saida = [];
    let fora = null;
    const fecha = (t) => {
      const e = perto(em(fora), S), f = perto(em(t), S);
      fora = null;
      if (e.k !== f.k) return false;
      saida.push(e.p, ...borda(e.p, f.p, e, f, S[e.k]), f.p);
      return true;
    };
    for (let i = 1; i < ts.length; i += 1) {
      if ((ts[i] - ts[i - 1]) * l < 0.02) continue;
      const q = em((ts[i] + ts[i - 1]) / 2), out = !dentro(q, S) && perto(q, S).d > 0.01;
      if (out && fora === null) fora = ts[i - 1];
      if (!out && fora !== null && !fecha(ts[i - 1])) return null;
    }
    if (fora !== null && !fecha(1)) return null;
    return saida;
  };

  const prende = (p, S, ima) => {
    const n = perto(p, S);
    if (!dentro(p, S)) return { p: n.p, preso: n.d > 1 };
    return n.d < ima ? { p: n.p, preso: false } : { p, preso: false };
  };

  const distSeg = (a, b, c, d) => (cruza(a, b, c, d, 0) ? 0 : Math.min(doSeg(a, c, d).d, doSeg(b, c, d).d, doSeg(c, a, b).d, doSeg(d, a, b).d));
  const simples = (r) => {
    const n = r.length;
    const cx = r.map((p, i) => { const q = r[(i + 1) % n]; return [Math.min(p[0], q[0]) - 0.01, Math.max(p[0], q[0]), Math.min(p[1], q[1]) - 0.01, Math.max(p[1], q[1])]; });
    for (let i = 0; i < n; i += 1) {
      for (let j = i + 2; j < n; j += 1) {
        if (i === 0 && j === n - 1) continue;
        if (cx[i][0] > cx[j][1] || cx[j][0] > cx[i][1] || cx[i][2] > cx[j][3] || cx[j][2] > cx[i][3]) continue;
        if (distSeg(r[i], r[i + 1], r[j], r[(j + 1) % n]) < 0.01) return false;
      }
    }
    return true;
  };

  // Menos pontos sem nunca sair do contorno original: corta cantos para fora ou junta dois cantos para dentro, sempre o que perde menos área.
  const reduz = (anel, max) => {
    const virou = area2(anel) < 0;
    const r = virou ? [...anel].reverse() : [...anel];
    const livre = (a, b, pula) => {
      for (let j = 0; j < r.length; j += 1) {
        const k = (j + 1) % r.length;
        if (pula.has(j) || pula.has(k)) continue;
        if (cruza(a, b, r[j], r[k])) return false;
      }
      return true;
    };
    while (r.length > max) {
      const n = r.length, ops = [];
      for (let i = 0; i < n; i += 1) {
        const a = r[(i + n - 1) % n], b = r[i], c = r[(i + 1) % n], d = r[(i + 2) % n];
        const tb = (b[0] - a[0]) * (c[1] - b[1]) - (b[1] - a[1]) * (c[0] - b[0]);
        if (tb >= 0) ops.push({ i, custo: tb / 2 });
        else {
          const tc = (c[0] - b[0]) * (d[1] - c[1]) - (c[1] - b[1]) * (d[0] - c[0]);
          if (tc < 0) {  // dois cantos para dentro seguidos: prolonga os lados vizinhos até se encontrarem
            const u = uni(a, b), v = uni(d, c), den = u[0] * v[1] - u[1] * v[0];
            if (Math.abs(den) < 1e-9) continue;
            const t = ((c[0] - b[0]) * v[1] - (c[1] - b[1]) * v[0]) / den, s = ((c[0] - b[0]) * u[1] - (c[1] - b[1]) * u[0]) / den;
            if (t > 0 && s > 0) { const x = [b[0] + u[0] * t, b[1] + u[1] * t]; ops.push({ i, x, custo: Math.abs(area2([b, x, c])) / 2 }); }
          }
        }
      }
      ops.sort((p, q) => p.custo - q.custo);
      const op = ops.find(({ i, x }) => {
        const a = (i + n - 1) % n, c = (i + 1) % n;
        return x ? livre(r[i], x, new Set([i, c])) && livre(x, r[c], new Set([i, c])) : livre(r[a], r[c], new Set([a, i, c]));
      });
      if (!op) break;
      if (op.x) { r[op.i] = op.x; r.splice((op.i + 1) % n, 1); } else r.splice(op.i, 1);
    }
    return virou ? r.reverse() : r;
  };

  // Linha da gleba ainda aberta: passa pelos cantos na ordem marcada, sem voltar ao primeiro. null: partes separadas do imóvel.
  const caminho = (pts, S, segue) => {
    const r = [];
    for (let i = 0; i < pts.length; i += 1) {
      r.push(pts[i]);
      const m = i < pts.length - 1 ? meio(pts[i], pts[i + 1], S, segue) : [];
      if (!m) return null;
      r.push(...m);
    }
    return r;
  };
  // Jeitos de ligar o último canto ao primeiro: pela divisa no lado curto, reto por dentro e pela divisa no lado comprido.
  const voltas = (a, b, S, segue) => {
    const v = [meio(a, b, S, segue)];
    if (!segue) return v;
    const x = perto(a, S), y = perto(b, S);
    if (x.d < 0.6 && y.d < 0.6 && x.k === y.k) v.push(meio(a, b, S, false), borda(a, b, x, y, S[x.k], true));
    return v;
  };
  // Contorno da gleba a partir dos cantos marcados. erro: 'separado' | 'cruza'. fim: pontos entre o último canto e o primeiro.
  const contorno = (pts, S, segue) => {
    if (pts.length < 3) return { anel: pts, erro: '' };
    const r = caminho(pts, S, segue), fins = r ? voltas(pts[pts.length - 1], pts[0], S, segue).filter(Boolean) : [];
    if (!fins.length) return { anel: pts, erro: 'separado' };
    const aneis = fins.map((fim) => ({ fim, anel: limpa([...r, ...fim], true, 0.05) }));
    const { fim, anel: bom } = aneis.find((x) => x.anel.length > 2 && simples(x.anel)) || aneis[0];
    let anel = bom;
    if (anel.length < 3) return { anel: pts, erro: 'cruza' };
    if (!simples(anel)) return { anel, erro: 'cruza' };
    if (S.some((b) => area2(b) < 0 && dentro(b[0], [anel]))) return { anel, erro: 'buraco' };
    if (anel.length > MAX_VERTICES) anel = reduz(anel, MAX_VERTICES);
    return { anel, fim, erro: anel.length > MAX_VERTICES ? 'pontos' : '' };
  };

  const comprimento = (l) => l.reduce((t, q, i) => (i ? t + dist(l[i - 1], q) : 0), 0);
  const noMeio = (l) => {
    let f = comprimento(l) / 2;
    for (let i = 1; i < l.length; i += 1) {
      const d = dist(l[i - 1], l[i]);
      if (f <= d && d) return [l[i - 1][0] + ((l[i][0] - l[i - 1][0]) * f) / d, l[i - 1][1] + ((l[i][1] - l[i - 1][1]) * f) / d];
      f -= d;
    }
    return l[0];
  };
  // A linha da cerca vira polígono: um lado na ida, o outro na volta.
  const faixa = (l, larg) => {
    const n = l.length;
    const lado = (k) => l.map((q, i) => {
      const u = i ? uni(l[i - 1], q) : uni(q, l[1]), v = i < n - 1 ? uni(q, l[i + 1]) : u;
      const a = [-u[1], u[0]], b = [-v[1], v[0]], c = Math.max(0.4, 1 + a[0] * b[0] + a[1] * b[1]);
      return [q[0] + (k * (a[0] + b[0])) / c, q[1] + (k * (a[1] + b[1])) / c];
    });
    return [...lado(larg / 2), ...lado(-larg / 2).reverse()];
  };
  const VAO = 1;  // metros abertos na divisa toda: o contorno continua um só, sem buraco no meio
  // S: recuo de margem + meia largura, onde corre a linha. limite: recuo só da margem, que a faixa pronta não pode passar.
  const cerca = (pts, S, larg, segue, volta, limite) => {
    const cabe = (a) => !limite || a.every((p, i) => { const n = meio(p, a[(i + 1) % a.length], limite, false); return n && !n.length && (dentro(p, limite) || perto(p, limite).d < 0.03); });
    if (pts.length < (volta ? 3 : 2)) return { linha: pts, anel: [], erro: '' };
    let fim = { linha: pts, anel: [], erro: 'pontos' };
    for (const max of volta ? [47, 36, 26, 18] : [Infinity, 300, 150, 80, 45, 30, 20]) {
      if (max !== Infinity && !volta && !S.some((r) => r.length > max)) continue;
      let linha;
      if (volta) {
        const c = contorno(pts, S, segue);
        if (c.erro && c.erro !== 'buraco' && c.erro !== 'pontos') return { linha: pts, anel: [], erro: c.erro };
        const r = reduz(c.anel, max);
        let k = 0;
        r.forEach((p, i) => { if (dist(p, r[(i + 1) % r.length]) > dist(r[k], r[(k + 1) % r.length])) k = i; });
        const a = r[k], b = r[(k + 1) % r.length], u = uni(a, b), ini = [(a[0] + b[0]) / 2, (a[1] + b[1]) / 2];
        linha = [ini, ...r.slice(k + 1), ...r.slice(0, k + 1), [ini[0] - u[0] * VAO, ini[1] - u[1] * VAO]];
      } else {
        const Sx = max === Infinity ? S : S.map((r) => (area2(r) > 0 ? reduz(r, max) : r));
        const q = max === Infinity ? pts : pts.map((p) => (perto(p, S).d < 0.6 || !dentro(p, Sx) ? perto(p, Sx).p : p));
        linha = [];
        for (let i = 0; i < q.length; i += 1) {
          linha.push(q[i]);
          if (i < q.length - 1) {
            const m = meio(q[i], q[i + 1], Sx, segue);
            if (!m) return { linha: pts, anel: [], erro: 'separado' };
            linha.push(...m);
          }
        }
        linha = limpa(linha, false, 0.1);
      }
      if (linha.length < 2) return { linha, anel: [], erro: '' };
      const anel = faixa(linha, larg);
      fim = { linha, anel, erro: anel.length > MAX_VERTICES ? 'pontos' : !cabe(anel) ? 'aperto' : !simples(anel) ? 'cruza' : '' };
      if (!fim.erro) break;
    }
    return fim;
  };

  // Área de A que também está em algum dos Bs, em m². Cada um é uma lista de anéis.
  const comum = (A, Bs) => {
    const cxa = (rs) => { const x = [1e18, -1e18, 1e18, -1e18]; rs.forEach((r) => r.forEach((p) => { x[0] = Math.min(x[0], p[0]); x[1] = Math.max(x[1], p[0]); x[2] = Math.min(x[2], p[1]); x[3] = Math.max(x[3], p[1]); })); return x; };
    const a = cxa(A), uteis = Bs.filter((b) => { const c = cxa(b); return c[0] < a[1] && c[1] > a[0] && c[2] < a[3] && c[3] > a[2]; });
    if (!uteis.length) return 0;
    const lados = (rs) => rs.flatMap((r) => r.map((p, i) => [p, r[(i + 1) % r.length]])).filter(([p, q]) => Math.min(p[1], q[1]) < a[3] && Math.max(p[1], q[1]) > a[2]);
    const grupos = [A, ...uteis].map(lados), todos = grupos.flat();
    const ys = [a[2], a[3]];
    todos.forEach(([p, q], i) => {
      ys.push(p[1], q[1]);
      for (let j = i + 1; j < todos.length; j += 1) { const c = cruza(p, q, ...todos[j]); if (c) ys.push(p[1] + (q[1] - p[1]) * c[0]); }
    });
    const ord = ys.filter((y) => y >= a[2] && y <= a[3]).sort((x, y) => x - y);
    const trechos = (g, y) => { const xs = []; g.forEach(([p, q]) => { if ((p[1] > y) !== (q[1] > y)) xs.push(p[0] + ((q[0] - p[0]) * (y - p[1])) / (q[1] - p[1])); }); return xs.sort((x, z) => x - z); };
    let total = 0;
    for (let i = 1; i < ord.length; i += 1) {
      const h = ord[i] - ord[i - 1];
      if (h < 1e-7) continue;
      const y = (ord[i] + ord[i - 1]) / 2, xa = trechos(grupos[0], y);
      const bs = [];
      for (let k = 1; k < grupos.length; k += 1) { const xb = trechos(grupos[k], y); for (let j = 1; j < xb.length; j += 2) bs.push([xb[j - 1], xb[j]]); }
      bs.sort((p, q) => p[0] - q[0]);
      for (let j = 1; j < xa.length; j += 2) {
        let x = xa[j - 1];
        bs.forEach(([p, q]) => { const de = Math.max(p, x), ate = Math.min(q, xa[j]); if (ate > de) { total += (ate - de) * h; x = ate; } });
      }
    }
    return total;
  };

  // Poucos cantos espalhados por um anel: com "acompanhar a divisa" ligado, o traço refaz as curvas entre eles.
  const marcos = (anel, n = 8) => {
    if (anel.length <= 12) return [...anel];
    const t = comprimento([...anel, anel[0]]), r = [];
    let f = 0;
    anel.forEach((p, i) => { if (f >= (r.length * t) / n && r.length < n) r.push(p); f += dist(p, anel[(i + 1) % anel.length]); });
    return r;
  };

  globalThis.sfGleba = { MAX_VERTICES, plano, dist, area: (r) => Math.abs(area2(r)) / 2, dentro, perto, recuo, meio, prende, simples, reduz, caminho, contorno, comprimento, noMeio, faixa, cerca, comum, marcos, limpa };
})();
