/* Página inicial: cenas presas à rolagem, entradas dos cards, demonstração e planos.
   Sem JavaScript ou com movimento reduzido, todo o conteúdo continua visível. */
(function () {
  const R = document.querySelector('.lp');
  if (!R || R.dataset.js) return;
  R.dataset.js = 'sim';
  const todos = (q, e) => Array.from((e || R).querySelectorAll(q));
  const calmo = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const lim = (v) => Math.max(0, Math.min(1, v));
  const solta = (t) => 1 - Math.pow(1 - t, 3);
  const br = (v, d) => v.toLocaleString('pt-BR', { minimumFractionDigits: d, maximumFractionDigits: d });
  const anima = (ms, f) => {
    if (calmo) return f(1);
    let a = 0;
    const q = (t) => { a = a || t; const p = lim((t - a) / ms); f(solta(p)); if (p < 1) requestAnimationFrame(q); };
    requestAnimationFrame(q);
  };
  const conta = (el, de, ate, d, ms) => {
    const id = (el._id = (el._id || 0) + 1);
    anima(ms || 1300, (p) => { if (el._id === id) el.textContent = br(de + (ate - de) * p, d); });
  };
  /* A página só usa cenas presas à rolagem quando há rolagem de verdade. */
  let rol = null, vivo = false, pin = false, alt = 800;
  const mede = () => {
    let e = R.parentElement; rol = null;
    while (e && e !== document.body && e !== document.documentElement) {
      if (/(auto|scroll)/.test(getComputedStyle(e).overflowY) && e.scrollHeight > e.clientHeight + 300) { rol = e; break; }
      e = e.parentElement;
    }
    const raiz = document.scrollingElement || document.documentElement;
    alt = rol ? rol.clientHeight : window.innerHeight;
    vivo = !calmo && alt < 1500 && (rol || raiz).scrollHeight > alt + 300;
    pin = vivo && R.clientWidth > 1080 && alt >= 560;
    R.dataset.mov = calmo ? 'nao' : 'sim';
    R.dataset.pin = pin ? 'sim' : 'nao';
    R.style.setProperty('--alt', alt + 'px');
  };
  mede();
  const ps = todos('[data-p]'), cena = R.querySelector('.cena'), caps = todos('.cap'), tri = todos('[data-ir]');
  const faixa = { palco: [0.92, 0.12], luz: [0.88, 0.42], leque: [0.95, 0.3], fim: [1, 0.15] };
  const topo = () => (rol ? rol.getBoundingClientRect().top : 0);
  const passo = () => {
    if (!vivo) return;
    const t0 = topo();
    ps.forEach((e) => {
      const f = faixa[e.dataset.p], y = (e.getBoundingClientRect().top - t0) / alt;
      e.style.setProperty('--p', lim((f[0] - y) / (f[0] - f[1])).toFixed(4));
    });
    if (pin && cena) {
      const r = cena.getBoundingClientRect(), q = lim((t0 - r.top) / (r.height - alt)) * caps.length;
      const at = Math.min(caps.length - 1, Math.floor(q));
      mostra(at);
      caps.forEach((c, i) => c.style.setProperty('--z', lim(q - i).toFixed(4)));
    }
  };
  const mostra = (at) => {
    caps.forEach((c, i) => { c.dataset.e = i === at ? 'on' : i < at ? 'foi' : 'vem'; });
    tri.forEach((b, i) => b.setAttribute('aria-pressed', i === at ? 'true' : 'false'));
    if (cena) cena.style.setProperty('--c', getComputedStyle(caps[at]).getPropertyValue('--c'));
  };
  if (caps.length) mostra(0);
  let agenda = 0;
  const rola = () => { if (!agenda) agenda = requestAnimationFrame(() => { agenda = 0; passo(); }); };
  const muda = () => { mede(); passo(); if (!vivo) ps.forEach((e) => { if (e.dataset.visto) e.style.setProperty('--p', 1); }); };
  document.addEventListener('scroll', rola, { capture: true, passive: true });
  window.addEventListener('resize', muda);
  if (!calmo) ps.forEach((e) => e.style.setProperty('--p', 0));
  /* Entradas: cada bloco aparece uma vez, quando chega à tela. */
  const rede = R.querySelector('.apl');
  let mexeu = false;
  const entra = (e) => {
    if (e.dataset.visto) return;
    e.dataset.visto = 'sim';
    todos('[data-n]', e).forEach((n) => { const v = +n.dataset.n; conta(n, 0, v, v % 1 ? 2 : 0); });
    if (e.dataset.p && !vivo) anima(1700, (p) => { if (!vivo) e.style.setProperty('--p', p.toFixed(4)); });
    if (e.dataset.p === 'leque' && !calmo) setTimeout(() => { if (!mexeu) liga(true); }, 3600);
  };
  const olho = new IntersectionObserver((l) => l.forEach((x) => { if (x.isIntersecting) { entra(x.target); olho.unobserve(x.target); } }), { threshold: 0.12 });
  todos('[data-p],[data-v],.ap').forEach((e) => olho.observe(e));
  const aperta = (a, b) => { const q = (n, v) => { const e = R.querySelector('[data-a=' + n + ']'); if (e) e.setAttribute('aria-pressed', v ? 'true' : 'false'); }; q(a, true); q(b, false); };
  const liga = (s) => { rede.dataset.rede = s ? 'sim' : 'nao'; aperta(s ? 'ligar' : 'desligar', s ? 'desligar' : 'ligar'); };
  const demo = (s) => {
    const d = R.querySelector('.demo'), de = s ? 'nao' : 'sim', ate = s ? 'sim' : 'nao';
    d.dataset.demo = ate;
    todos('[data-sim]', d).forEach((n) => conta(n, +n.dataset[de], +n.dataset[ate], 0, 1100));
  };
  const ciclo = (codigo) => {
    todos('[data-cycle-btn]').forEach((b) => b.setAttribute('aria-pressed', b.dataset.cycleBtn === codigo ? 'true' : 'false'));
    todos('[data-cycle]').forEach((p) => {
      const mostra = p.dataset.cycle === codigo, entrou = mostra && p.hidden;
      p.hidden = !mostra;
      if (entrou && !calmo && p.animate) Array.from(p.children).forEach((n) => n.animate([{ transform: 'translateY(60%)', opacity: 0 }, { transform: 'none', opacity: 1 }], { duration: 480, easing: 'cubic-bezier(.2,1.3,.4,1)' }));
    });
  };
  const perguntas = () => {
    const f = R.querySelector('.fq'), b = R.querySelector('.vt'), abre = !f.dataset.todas;
    if (abre) f.dataset.todas = 'sim'; else delete f.dataset.todas;
    b.setAttribute('aria-expanded', abre ? 'true' : 'false');
    b.textContent = abre ? 'Mostrar menos perguntas' : 'Ver todas as perguntas';
    rola();
  };
  const acoes = { perguntas, confirmar: () => demo(true), refazer: () => demo(false), ligar: () => { mexeu = true; liga(true); }, desligar: () => { mexeu = true; liga(false); } };
  const clique = (ev) => {
    const b = ev.target.closest('[data-a]'), t = ev.target.closest('[data-ir]'), k = ev.target.closest('[data-cycle-btn]');
    if (k) ciclo(k.dataset.cycleBtn);
    if (b) acoes[b.dataset.a]();
    if (t && pin) {
      const r = cena.getBoundingClientRect(), y = r.top - topo() + (r.height - alt) * ((+t.dataset.ir + 0.45) / caps.length);
      (rol || window).scrollBy({ top: y, behavior: 'smooth' });
    }
  };
  R.addEventListener('click', clique);
  /* Os cards de plano acompanham o ponteiro. */
  if (!calmo && matchMedia('(hover: hover)').matches) todos('.pn').forEach((c) => {
    c.addEventListener('pointermove', (ev) => {
      const r = c.getBoundingClientRect(), x = (ev.clientX - r.left) / r.width, y = (ev.clientY - r.top) / r.height;
      c.style.setProperty('--rx', ((0.5 - y) * 7).toFixed(2) + 'deg'); c.style.setProperty('--ry', ((x - 0.5) * 9).toFixed(2) + 'deg');
      c.style.setProperty('--mx', (x * 100).toFixed(1) + '%'); c.style.setProperty('--my', (y * 100).toFixed(1) + '%');
    });
    c.addEventListener('pointerleave', () => { c.style.setProperty('--rx', '0deg'); c.style.setProperty('--ry', '0deg'); });
  });
  muda();
}());
