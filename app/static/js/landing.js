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
    /* Abertura: o palco cabe inteiro na tela e fica preso no meio dela. */
    const fit = Math.min(1, (alt - 96) / 860);
    R.style.setProperty('--fit', fit.toFixed(4));
    R.style.setProperty('--st', Math.round(Math.max(64, (alt - 860 * fit) / 2 + 30)) + 'px');
  };
  mede();
  const abre = R.querySelector('.abre'), palco1 = R.querySelector('.stage');
  /* Os valores seguem a rolagem com um pequeno atraso: cada giro do mouse vira um deslize. */
  const alvo = { a: 0, b: 0 }, agora = { a: 0, b: 0 };
  let desliza = 0;
  const segue = () => {
    desliza = 0;
    let falta = false;
    for (const k of ['a', 'b']) {
      const d = alvo[k] - agora[k];
      agora[k] = Math.abs(d) < 0.0015 ? alvo[k] : agora[k] + d * 0.085;
      if (agora[k] !== alvo[k]) falta = true;
    }
    palco1.style.setProperty('--a', agora.a.toFixed(4));
    palco1.style.setProperty('--f', lim((0.5 - agora.a) / 0.5).toFixed(4));
    palco1.style.setProperty('--b', agora.b.toFixed(4));
    palco1.toggleAttribute('data-pronto', agora.a > 0.997);
    if (agora.a > 0.997) toca();
    palco1.toggleAttribute('data-pronto2', agora.b > 0.997);
    if (agora.b > 0.997) tocaApp();
    if (falta) desliza = requestAnimationFrame(segue);
  };
  /* Painel ao vivo: carrega só na cena presa e começa a animar quando o computador termina de chegar. */
  const viva = palco1 && palco1.querySelector('.viva');
  let tocou = false, pronta = false;
  const toca = () => { if (tocou || !pronta) return; tocou = true; viva.contentWindow.postMessage('sisfarm:play', '*'); };
  /* O painel é desenhado em 1600 px (como num computador de verdade) e reduzido para caber na tela do notebook.
     Reduz com transform, não com zoom: o Safari do iPhone aplica o zoom do quadro de outro jeito e a tela sai menor que a moldura. */
  const encaixa = () => { if (viva && viva.src) viva.style.transform = 'scale(' + (viva.previousElementSibling.offsetWidth / 1600).toFixed(4) + ')'; };
  window.addEventListener('resize', encaixa);
  /* Celular ao vivo: o app carrega junto com o painel e o guia começa quando o celular termina de subir. */
  const appv = palco1 && palco1.querySelector('.appv');
  let tocouApp = false, prontoApp = false;
  const tocaApp = () => { if (tocouApp || !prontoApp) return; tocouApp = true; appv.contentWindow.postMessage('sisfarm:play', '*'); };
  const encaixaApp = () => {
    if (!appv || !appv.src) return;
    const vi = appv.parentNode, z = vi.offsetWidth / 393;
    appv.style.transform = 'scale(' + z.toFixed(4) + ')'; appv.style.height = Math.round(vi.offsetHeight / z) + 'px';
  };
  window.addEventListener('resize', encaixaApp);
  const ligaApp = () => {
    if (!appv || appv.src) return;
    appv.hidden = false;
    appv.addEventListener('load', () => { prontoApp = true; setTimeout(() => appv.classList.add('ok'), 400); if (palco1.hasAttribute('data-pronto2')) tocaApp(); }, { once: true });
    appv.src = appv.dataset.src; encaixaApp();
  };
  const ligaViva = () => {
    if (!viva || !pin || viva.src) return;
    viva.hidden = false;
    viva.addEventListener('load', () => { pronta = true; viva.classList.add('ok'); if (palco1.hasAttribute('data-pronto')) toca(); }, { once: true });
    viva.src = viva.dataset.src;
    encaixa();
    ligaApp();
  };
  const suave = (v) => { v = lim(v); return v * v * (3 - 2 * v); };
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
    if (pin && abre) {
      ligaViva();
      /* q vai de 0 (palco acabou de prender) a 1 (vai soltar). Primeiro o computador; uma pausa para o visitante mexer no painel; só então o celular, e outra pausa para registrar a chuva no app. */
      const st = parseFloat(getComputedStyle(R).getPropertyValue('--st')) || 64;
      const fit = parseFloat(getComputedStyle(R).getPropertyValue('--fit')) || 1, m = 40 * fit;
      const r = abre.getBoundingClientRect(), h = palco1.getBoundingClientRect().height;
      const q = (st - m - (r.top - t0)) / Math.max(1, r.height - h - m);
      alvo.a = suave((q + 0.03) / 0.27); alvo.b = suave((q - 0.47) / 0.24);
      if (!desliza) desliza = requestAnimationFrame(segue);
    }
    if (pin && cena) {
      const r = cena.getBoundingClientRect(), q = lim((t0 - r.top) / (r.height - alt)) * caps.length;
      const at = Math.min(caps.length - 1, Math.floor(q));
      mostra(at);
      caps.forEach((c, i) => {
        const z = lim(q - i), e = suave((z - 0.1) / 0.38), t = telas[i];
        c.style.setProperty('--z', z.toFixed(4));
        if (t) { t.style.setProperty('--e', e.toFixed(4)); t.toggleAttribute('data-nota', i === at && e > 0.82); }
        if (tri[i]) tri[i].style.setProperty('--k', z.toFixed(4));
      });
    }
  };
  /* Cada tela guarda o ponto de interesse (x, y em fração) e o zoom final; o ponto vai para perto do centro sem mostrar bordas vazias. */
  const telas = caps.map((c) => c.querySelector('.tela[data-f]'));
  telas.forEach((t) => {
    if (!t) return;
    const [fx, fy, s, bw, bh] = t.dataset.f.split(' ').map(Number);
    const meio = (f) => Math.min(Math.max(0.5, 1 - s * (1 - f)), s * f);
    [['--fx', fx], ['--fy', fy], ['--s', s], ['--bw', bw], ['--bh', bh], ['--px', meio(fx)], ['--py', meio(fy)]].forEach(([k, v]) => t.style.setProperty(k, v));
    /* No celular a tela é pequena: a câmera chega bem mais perto, até o detalhe ficar legível. */
    const sm = Math.min(4.6, 0.84 / bw, 0.62 / bh), meioM = (f) => Math.min(Math.max(0.5, 1 - sm * (1 - f)), sm * f);
    [['--sm', sm.toFixed(3)], ['--pxm', meioM(fx).toFixed(4)], ['--pym', Math.max(0.36, Math.min(meioM(fy), 0.42 + (meioM(fy) - 0.5)))]].forEach(([k, v]) => t.style.setProperty(k, v));
  });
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
    if (t && !pin && cel) { const c = caps[+t.dataset.ir]; palco2.scrollTo({ left: c.offsetLeft - palco2.offsetLeft - 20, behavior: calmo ? 'auto' : 'smooth' }); }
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
  /* ---------- Celular ---------- */
  let cel = false;
  const palco2 = cena && cena.querySelector('.palco'), triBox = cena && cena.querySelector('.tri');
  const telaDe = (c) => c.querySelector('.tela[data-f]');
  let ativo = -1, notaT = 0;
  const ativa = (i) => {
    if (i === ativo) return; ativo = i; clearTimeout(notaT);
    caps.forEach((c, j) => { const t = telaDe(c); if (!t) return; t.style.setProperty('--e', j === i ? 1 : 0); t.removeAttribute('data-nota'); });
    tri.forEach((b, j) => b.setAttribute('aria-pressed', j === i ? 'true' : 'false'));
    const t = caps[i] && telaDe(caps[i]); if (t) notaT = setTimeout(() => t.setAttribute('data-nota', ''), calmo ? 0 : 1900);
  };
  const olhoCena = palco2 && 'IntersectionObserver' in window && new IntersectionObserver((es) => es.forEach((e) => { if (cel && e.isIntersecting && e.intersectionRatio > 0.6) ativa(caps.indexOf(e.target)); }), { root: palco2, threshold: [0.6] });
  /* O carrossel só começa quando aparece na tela, para a pessoa ver a aproximação. */
  const olhoPalco = palco2 && 'IntersectionObserver' in window && new IntersectionObserver((es) => es.forEach((e) => {
    if (!cel) return;
    if (e.isIntersecting && e.intersectionRatio > 0.35) { if (ativo < 0) { const i = Math.round(palco2.scrollLeft / (caps[0].offsetWidth + 12)); ativa(Math.min(caps.length - 1, i)); } }
    else if (!e.isIntersecting) { ativo = -1; caps.forEach((c) => { const t = telaDe(c); if (t) { t.style.setProperty('--e', 0); t.removeAttribute('data-nota'); } }); }
  }), { threshold: [0, 0.35] });
  /* Painel do bolso e app: carregam perto da tela e começam quando estão à vista. */
  const pmv = R.querySelector('.pmv');
  let pmPronto = false, pmTocou = false;
  const pmToca = () => { if (pmTocou || !pmPronto) return; pmTocou = true; pmv.contentWindow.postMessage('sisfarm:play', '*'); };
  addEventListener('message', (e) => { if (pmv && e.source === pmv.contentWindow && e.data && e.data.sisfarm === 'altura') pmv.style.height = e.data.h + 'px'; });
  const olhoPm = pmv && 'IntersectionObserver' in window && new IntersectionObserver((es) => es.forEach((e) => {
    if (!cel) return;
    if (e.isIntersecting && !pmv.src) { pmv.hidden = false; pmv.addEventListener('load', () => { pmPronto = true; pmv.classList.add('ok'); if (pmVisto) pmToca(); }, { once: true }); pmv.src = pmv.dataset.src; }
    pmVisto = e.intersectionRatio > 0.55; if (pmVisto) pmToca();
  }), { rootMargin: '500px 0px', threshold: [0, 0.55] });
  let pmVisto = false, appVisto = false;
  const ipIni = R.querySelector('.ip.ini');
  const olhoApp = appv && 'IntersectionObserver' in window && new IntersectionObserver((es) => es.forEach((e) => {
    if (!cel) return;
    if (e.isIntersecting) ligaApp();
    appVisto = e.intersectionRatio > 0.6; if (appVisto) tocaApp();
  }), { rootMargin: '400px 0px', threshold: [0, 0.6] });
  if (appv) appv.addEventListener('load', () => { if (cel && appVisto) setTimeout(tocaApp, 50); });
  const celMuda = () => {
    const era = cel; cel = !pin && R.clientWidth <= 760;
    if (cel === era) return;
    if (cel) {
      if (triBox && palco2 && triBox.parentNode === palco2) cena.insertBefore(triBox, palco2);
      caps.forEach((c) => olhoCena && olhoCena.observe(c)); olhoPalco && olhoPalco.observe(palco2);
      olhoPm && olhoPm.observe(R.querySelector('.pm-c')); olhoApp && ipIni && olhoApp.observe(ipIni);
    } else if (triBox && palco2 && triBox.parentNode !== palco2) palco2.prepend(triBox);
  };
  /* O áudio do Pezinho cabe em uma linha: a letra diminui só o necessário (até 12 px). */
  const me = R.querySelector('.chat .me');
  const cabe = () => {
    if (!me) return;
    me.style.removeProperty('--fme');
    if (!cel) return;
    const pad = 24, sobra = me.scrollWidth - me.clientWidth;
    if (sobra > 0) me.style.setProperty('--fme', Math.max(12, 15 * (me.clientWidth - pad) / (me.scrollWidth - pad) - 0.1).toFixed(2) + 'px');
  };
  window.addEventListener('resize', () => { celMuda(); cabe(); });
  muda();
  celMuda();
  cabe();
  if (document.fonts) document.fonts.ready.then(cabe);
  addEventListener('load', cabe);
  if (document.fonts && document.fonts.addEventListener) document.fonts.addEventListener('loadingdone', cabe);
  if (me && 'IntersectionObserver' in window) new IntersectionObserver((es) => { if (es[0].isIntersecting) cabe(); }).observe(me);
}());

/* Pezinho de mentirinha: o visitante confirma ou descarta e o Pezinho responde. */
(function () {
  const dr = document.querySelector('.chat .dr'), im = document.querySelector('.chat .pz-im');
  if (!dr || !im) return;
  const base = im.getAttribute('src'), cara = (n) => base.replace(/[^/]*\.svg/, n + '.svg');
  ['comemorando', 'pensando', 'pronto', 'falando'].forEach((n) => { const i = new Image(); i.src = cara(n); });
  const calmo = matchMedia('(prefers-reduced-motion: reduce)').matches, EST = 88;
  let qtd = 2, ocupado = false;
  const sacos = (n) => n + (n === 1 ? ' saco' : ' sacos');
  const poe = (n, alt) => { im.src = cara(n); im.alt = 'Pezinho, o mascote do SiSFarm, ' + alt; im.classList.remove('pula'); void im.offsetWidth; if (!calmo) im.classList.add('pula'); };
  const troca = (html, e) => new Promise((ok) => {
    const c = dr.querySelector('.pzc');
    c.classList.add('sai');
    setTimeout(() => { c.innerHTML = html; dr.dataset.e = e; requestAnimationFrame(() => c.classList.remove('sai')); ok(); }, calmo ? 0 : 220);
  });
  const btns = '<div class="bt"><button type="button" class="pb s" data-pz="nao">Descartar</button><button type="button" class="pb" data-pz="sim">Confirmar</button></div>';
  const rascunho = (eu) => (eu ? '<span class="pz-eu">' + eu + '</span>' : '') + '<b class="pz-t">' + (eu ? 'Corrigi. Posso registrar assim?' : 'Posso registrar assim?') + '</b><div class="pz-l"><div class="row"><span class="g">Produto</span><b>20-05-20</b></div><div class="row"><span class="g">Saída</span><b>' + sacos(qtd) + '</b></div><div class="row"><span class="g">Estoque</span><b>' + EST + ' → ' + (EST - qtd) + '</b></div></div>' + btns;
  const festa = () => {
    if (calmo) return;
    const fx = document.createElement('span'); fx.className = 'pz-fx'; const cores = ['#9BCB6B', '#446A36', '#F0B33E', '#5DB33F', '#D5E8C6'];
    for (let k = 0; k < 14; k++) { const i = document.createElement('i'), a = Math.PI * 2 * k / 14, r = 70 + Math.random() * 50; i.style.background = cores[k % 5]; i.style.setProperty('--x', Math.cos(a) * r + 'px'); i.style.setProperty('--y', Math.sin(a) * r - 30 + 'px'); i.style.animationDelay = Math.random() * 0.12 + 's'; fx.append(i); }
    im.parentNode.append(fx); setTimeout(() => fx.remove(), 1200);
  };
  const conta = (b, de, ate) => { if (calmo) { b.textContent = ate; return; } const t0 = performance.now(); const f = (t) => { const p = Math.min(1, (t - t0) / 700); b.textContent = Math.round(de + (ate - de) * p); if (p < 1) requestAnimationFrame(f); }; requestAnimationFrame(f); };
  dr.addEventListener('click', async (e) => {
    const b = e.target.closest('button'); if (!b || ocupado) return;
    ocupado = true;
    const q = b.dataset.pz;
    if (q === 'sim') {
      poe('comemorando', 'comemorando');
      await troca('<div class="pz-ok"><i><svg viewBox="0 0 24 24" fill="none" stroke="#1F7A3A" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"><path d="M5 12.5l4.5 4.5L19 7.5"/></svg></i><b>Pronto, registrei!</b></div><p class="pz-s">Saída de ' + sacos(qtd) + ' de 20-05-20 no Setor 1, hoje.</p><div class="pz-est"><s>' + EST + '</s><b>' + EST + '</b> sacos<span>no estoque</span></div><button type="button" class="pz-mais" data-pz="de-novo">Fazer de novo</button>', 'ok');
      festa(); conta(dr.querySelector('.pz-est b'), EST, EST - qtd);
    } else if (q === 'nao') {
      poe('pronto', 'tranquilo');
      await troca('<b>Tudo bem, não registrei nada.</b><div class="pz-est igual"><b>' + EST + '</b> sacos<span>o estoque não mudou</span></div><p class="pz-q">O que estava errado?</p><div class="pz-chs"><button type="button" class="pz-ch" data-pz="3">Foram 3 sacos</button><button type="button" class="pz-ch" data-pz="1">Foi só 1 saco</button></div>', 'nao');
    } else if (q === '1' || q === '3') {
      qtd = +q; const eu = q === '1' ? 'Foi só 1 saco' : 'Foram 3 sacos';
      poe('pensando', 'pensando');
      await troca('<span class="pz-eu">' + eu + '</span><div class="pz-pen" aria-label="Pezinho está pensando"><i></i><i></i><i></i></div>', 'pen');
      await new Promise((r) => setTimeout(r, calmo ? 300 : 1100));
      poe('falando', 'falando');
      await troca(rascunho(eu), 'ras');
    } else if (q === 'de-novo') {
      qtd = 2; poe('acenando', 'acenando');
      await troca(rascunho(''), 'ras');
    }
    ocupado = false;
    const f = dr.querySelector('button'); if (f && e.detail === 0) f.focus();
  });
}());
