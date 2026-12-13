/* Medidas sobre a forma real da Terra (elipsoide WGS84, o mesmo do GPS).
   distance: fórmula inversa de Vincenty, com erro menor que 1 mm. area: esfera de mesma área do elipsoide (latitude autálica).
   Pontos no formato { lat, lng }, em graus. */
(() => {
  const A = 6378137, F = 1 / 298.257223563, B = A * (1 - F), E2 = F * (2 - F), E = Math.sqrt(E2);
  const rad = (d) => (d * Math.PI) / 180;
  const turn = (d) => ((((d + 180) % 360) + 360) % 360) - 180;

  const sphere = (p, q) => {
    const a = rad(p.lat), b = rad(q.lat);
    const h = Math.sin((b - a) / 2) ** 2 + Math.cos(a) * Math.cos(b) * Math.sin(rad(turn(q.lng - p.lng)) / 2) ** 2;
    return 2 * 6371008.8 * Math.asin(Math.min(1, Math.sqrt(h)));
  };

  const distance = (p, q) => {
    const L = rad(turn(q.lng - p.lng));
    const u1 = Math.atan((1 - F) * Math.tan(rad(p.lat))), u2 = Math.atan((1 - F) * Math.tan(rad(q.lat)));
    const s1 = Math.sin(u1), c1 = Math.cos(u1), s2 = Math.sin(u2), c2 = Math.cos(u2);
    let lam = L;
    for (let i = 0; i < 200; i += 1) {
      const sl = Math.sin(lam), cl = Math.cos(lam);
      const sinS = Math.hypot(c2 * sl, c1 * s2 - s1 * c2 * cl);
      if (!sinS) return 0;
      const cosS = s1 * s2 + c1 * c2 * cl, sig = Math.atan2(sinS, cosS);
      const sinA = (c1 * c2 * sl) / sinS, cos2A = 1 - sinA * sinA;
      const cosM = cos2A ? cosS - (2 * s1 * s2) / cos2A : 0;
      const C = (F / 16) * cos2A * (4 + F * (4 - 3 * cos2A));
      const next = L + (1 - C) * F * sinA * (sig + C * sinS * (cosM + C * cosS * (2 * cosM * cosM - 1)));
      if (Math.abs(next - lam) < 1e-12) {
        const k = (cos2A * (A * A - B * B)) / (B * B);
        const a = 1 + (k / 16384) * (4096 + k * (-768 + k * (320 - 175 * k)));
        const b = (k / 1024) * (256 + k * (-128 + k * (74 - 47 * k)));
        const d = b * sinS * (cosM + (b / 4) * (cosS * (2 * cosM * cosM - 1) - (b / 6) * cosM * (4 * sinS * sinS - 3) * (4 * cosM * cosM - 3)));
        return B * a * (sig - d);
      }
      lam = next;
    }
    return sphere(p, q);  // pontos quase opostos no globo: Vincenty não converge
  };

  const length = (pts, closed) => {
    let sum = 0;
    for (let i = 1; i < pts.length; i += 1) sum += distance(pts[i - 1], pts[i]);
    return closed && pts.length > 2 ? sum + distance(pts[pts.length - 1], pts[0]) : sum;
  };

  const qOf = (s) => (1 - E2) * (s / (1 - E2 * s * s) + Math.atanh(E * s) / E);
  const QP = qOf(1), R2 = (A * A * QP) / 2;
  const area = (pts) => {
    if (pts.length < 3) return 0;
    let sum = 0;
    pts.forEach((p, i) => {
      const q = pts[(i + 1) % pts.length];
      sum += rad(turn(q.lng - p.lng)) * (qOf(Math.sin(rad(p.lat))) + qOf(Math.sin(rad(q.lat)))) / QP;
    });
    return (Math.abs(sum) * R2) / 2;
  };

  // UTM pela série de Krüger (erro menor que 1 mm). SIRGAS 2000 e WGS84 coincidem no uso comum.
  const N = F / (2 - F), RA = (A / (1 + N)) * (1 + N ** 2 / 4 + N ** 4 / 64);
  const AL = [N / 2 - (2 * N ** 2) / 3 + (5 * N ** 3) / 16, (13 * N ** 2) / 48 - (3 * N ** 3) / 5, (61 * N ** 3) / 240];
  const utm = (p) => {
    if (p.lat < -80 || p.lat > 84) return null;  // perto dos polos não existe UTM
    const lng = turn(p.lng), zone = Math.floor((lng + 180) / 6) + 1;
    const s = Math.sin(rad(p.lat)), l = rad(lng - (zone * 6 - 183));
    const t = Math.sinh(Math.atanh(s) - E * Math.atanh(E * s));
    const xi = Math.atan2(t, Math.cos(l)), eta = Math.atanh(Math.sin(l) / Math.hypot(1, t));
    let e = eta, n = xi;
    AL.forEach((a, i) => { const k = 2 * (i + 1); e += a * Math.cos(k * xi) * Math.sinh(k * eta); n += a * Math.sin(k * xi) * Math.cosh(k * eta); });
    return { zone, band: 'CDEFGHJKLMNPQRSTUVWX'[Math.min(19, Math.floor((p.lat + 80) / 8))], e: 500000 + 0.9996 * RA * e, n: (p.lat < 0 ? 10000000 : 0) + 0.9996 * RA * n };
  };

  globalThis.sfGeodesia = { distance, length, area, utm };
})();
