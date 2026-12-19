/* SiSGeo · Menu do cliente: submenus (um por vez; fecham com Esc, clique fora ou ao escolher) e o resumo do cliente numa gaveta. */
(() => {
  const nav = document.querySelector('[data-cm]');
  if (!nav) return;
  const reduce = matchMedia('(prefers-reduced-motion: reduce)').matches;
  // menu preso no alto ao rolar: a sombra aparece só quando a página passa por baixo dele
  const marco = document.createElement('div');
  marco.setAttribute('aria-hidden', 'true');
  nav.before(marco);
  const preso = () => nav.classList.toggle('is-preso', marco.getBoundingClientRect().top < nav.getBoundingClientRect().top - 1);
  addEventListener('scroll', preso, { capture: true, passive: true });
  preso();
  const estreito = () => matchMedia('(max-width: 899px)').matches;
  const veu = document.querySelector('[data-cm-veu]');
  const res = document.querySelector('[data-cm-res]');
  const resBt = nav.querySelector('[data-cm-res-bt]');
  const boxes = Array.from(nav.querySelectorAll('[data-cm-box]'));
  let ultimo = null;

  // véu: só no celular para o submenu; sempre para o resumo
  const veuLiga = (on) => {
    if (on) { veu.hidden = false; requestAnimationFrame(() => veu.classList.add('is-on')); return; }
    veu.classList.remove('is-on');
    setTimeout(() => { if (!veu.classList.contains('is-on')) veu.hidden = true; }, reduce ? 0 : 200);
  };
  const aberto = () => boxes.find((b) => b.classList.contains('is-open'));
  // não deixa o submenu passar da borda direita da tela; vale também fechado, senão a página rola para o lado
  const encaixa = (box) => {
    const pop = box.querySelector('[data-cm-pop]');
    if (estreito()) { pop.style.left = ''; return; }
    const lim = document.documentElement.clientWidth - 12;
    const fim = box.getBoundingClientRect().left - 4 + pop.offsetWidth;
    pop.style.left = fim > lim ? `${lim - fim - 4}px` : '';
  };
  const encaixaTodos = () => boxes.forEach(encaixa);
  encaixaTodos();
  const set = (box, on, foco) => {
    const bt = box.querySelector('[data-cm-bt]');
    box.classList.toggle('is-open', on);
    bt.setAttribute('aria-expanded', String(on));
    if (estreito()) veuLiga(on);
    if (on) {
      const pop = box.querySelector('[data-cm-pop]');
      encaixa(box);
      if (foco) (pop.querySelector('a[role=menuitem]') || pop.querySelector('[role=menuitem]')).focus({ preventScroll: true });
    } else if (foco) bt.focus({ preventScroll: true });
  };
  boxes.forEach((box) => {
    const bt = box.querySelector('[data-cm-bt]');
    bt.addEventListener('click', (e) => {
      const on = !box.classList.contains('is-open');
      const outro = aberto();
      if (outro && outro !== box) set(outro, false);
      set(box, on, on && !e.detail);
    });
    box.querySelector('[data-cm-x]').addEventListener('click', () => set(box, false, true));
    box.addEventListener('keydown', (e) => {
      if (!['ArrowDown', 'ArrowUp'].includes(e.key) || !box.classList.contains('is-open')) return;
      e.preventDefault();
      const it = [...box.querySelectorAll('a[role=menuitem]')];
      if (!it.length) return;
      it[(it.indexOf(document.activeElement) + (e.key === 'ArrowDown' ? 1 : -1) + it.length) % it.length].focus();
    });
  });
  document.addEventListener('pointerdown', (e) => {
    const b = aberto();
    if (b && !b.contains(e.target)) set(b, false);
  });

  // resumo do cliente
  const resumo = (on) => {
    if (!on) mnSet(false);
    resBt.setAttribute('aria-expanded', String(on));
    veuLiga(on);
    if (on) {
      ultimo = document.activeElement;
      res.hidden = false;
      requestAnimationFrame(() => res.classList.add('is-on'));
      setTimeout(() => res.querySelector('[data-cm-res-x]').focus({ preventScroll: true }), 60);
      return;
    }
    res.classList.remove('is-on');
    setTimeout(() => { if (!res.classList.contains('is-on')) res.hidden = true; }, reduce ? 0 : 260);
    if (ultimo && document.contains(ultimo)) ultimo.focus({ preventScroll: true });
  };
  resBt.addEventListener('click', () => resumo(true));
  res.querySelector('[data-cm-res-x]').addEventListener('click', () => resumo(false));
  veu.addEventListener('click', () => { if (res.classList.contains('is-on')) resumo(false); const b = aberto(); if (b) set(b, false); });
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    if (mnAberto()) { e.stopPropagation(); mnSet(false, true); return; }
    if (res.classList.contains('is-on')) { e.stopPropagation(); resumo(false); return; }
    const b = aberto();
    if (b) { e.stopPropagation(); set(b, false, true); }
  });
  // foco preso no resumo enquanto aberto
  res.addEventListener('keydown', (e) => {
    if (e.key !== 'Tab') return;
    const f = [...res.querySelectorAll('a[href],button')].filter((x) => x.offsetParent !== null);
    if (!f.length) return;
    if (e.shiftKey && document.activeElement === f[0]) { e.preventDefault(); f[f.length - 1].focus(); }
    else if (!e.shiftKey && document.activeElement === f[f.length - 1]) { e.preventDefault(); f[0].focus(); }
  });
  // menu ⋯ do resumo: fecha com clique fora, Esc ou ao escolher
  const mn = res.querySelector('[data-cm-mn]');
  const mnBt = mn && mn.querySelector('[data-cm-mn-bt]');
  const mnP = mn && mn.querySelector('[data-cm-mn-p]');
  const mnAberto = () => mnBt && mnBt.getAttribute('aria-expanded') === 'true';
  const mnSet = (on, foco) => {
    if (!mn) return;
    mnBt.setAttribute('aria-expanded', String(on));
    if (on) {
      mnP.hidden = false;
      requestAnimationFrame(() => mnP.classList.add('is-on'));
      if (foco) mnP.querySelector('[role=menuitem]').focus({ preventScroll: true });
      return;
    }
    mnP.classList.remove('is-on');
    setTimeout(() => { if (!mnAberto()) mnP.hidden = true; }, reduce ? 0 : 180);
    if (foco) mnBt.focus({ preventScroll: true });
  };
  if (mn) {
    mnBt.addEventListener('click', (e) => mnSet(!mnAberto(), !e.detail));
    mnP.addEventListener('keydown', (e) => {
      if (!['ArrowDown', 'ArrowUp'].includes(e.key)) return;
      e.preventDefault();
      const it = [...mnP.querySelectorAll('[role=menuitem]')];
      it[(it.indexOf(document.activeElement) + (e.key === 'ArrowDown' ? 1 : -1) + it.length) % it.length].focus();
    });
    document.addEventListener('pointerdown', (e) => { if (mnAberto() && !mn.contains(e.target)) mnSet(false); });
  }
  res.querySelectorAll('[data-cm-copy]').forEach((b) => b.addEventListener('click', () => {
    const tudo = 'cmCopyTudo' in b.dataset;
    const ok = () => {
      b.classList.add('is-ok');
      if (tudo) { const t = b.lastChild; const antes = t.textContent; t.textContent = 'Dados copiados'; setTimeout(() => { t.textContent = antes; b.classList.remove('is-ok'); mnSet(false); }, 1100); return; }
      setTimeout(() => b.classList.remove('is-ok'), 1400);
    };
    if (navigator.clipboard) navigator.clipboard.writeText(b.dataset.cmCopy).then(ok).catch(() => {}); else ok();
  }));
  addEventListener('resize', () => { const b = aberto(); if (b) set(b, false); encaixaTodos(); });

  // Editar cadastro: o mesmo formulário da ficha abre por cima da página em que se está (carrega o que faltar)
  const carrega = (url) => new Promise((ok, falha) => {
    const css = url.includes('.css');
    if (document.querySelector(css ? `link[href^="${url.split('?')[0]}"]` : `script[src^="${url.split('?')[0]}"]`)) { ok(); return; }
    const el = document.createElement(css ? 'link' : 'script');
    if (css) { el.rel = 'stylesheet'; el.href = url; } else { el.src = url; el.async = false; }
    el.onload = ok; el.onerror = falha;
    document.head.append(el);
  });
  const toast = (msg) => {
    const t = document.createElement('div');
    t.className = 'cm-toast'; t.setAttribute('role', 'status'); t.textContent = msg;
    document.body.append(t);
    requestAnimationFrame(() => t.classList.add('is-on'));
    setTimeout(() => { t.classList.remove('is-on'); setTimeout(() => t.remove(), 300); }, 2600);
  };
  try { const m = sessionStorage.getItem('cm-salvo'); if (m) { sessionStorage.removeItem('cm-salvo'); toast(m); } } catch { /* sem sessionStorage */ }
  const dadosCli = document.querySelector('[data-cm-cliente]');
  const csrf = nav.dataset.csrf;
  document.querySelectorAll('[data-cm-editar]').forEach((a) => a.addEventListener('click', async (e) => {
    if (!csrf || !dadosCli) return; // sem como salvar aqui: segue o link para a ficha
    e.preventDefault();
    mnSet(false);
    try {
      const deps = nav.dataset.cmDeps.split(' ').filter(Boolean);
      for (const u of deps) await carrega(u); // em ordem: o endereço antes do formulário
    } catch { location.href = a.href; return; }
    resumo(false);
    window.SisgeoImovel.abrir('cliente', {
      csrf, cliente: JSON.parse(dadosCli.textContent),
      aoSalvar: (out) => {
        try { sessionStorage.setItem('cm-salvo', out.message || 'Cadastro salvo.'); } catch { /* segue */ }
        location.reload(); // nome, resumo e páginas mostram o que mudou
      },
    });
  }));

  // a página de imóveis avisa qual imóvel está aberto: "Avaliação do imóvel" vai para ele
  window.SisgeoClienteMenu = {
    imovel: (id) => nav.querySelectorAll('[data-cm-aval]').forEach((a) => { a.href = `/sisgeo/imoveis/${id}/avaliacao`; }),
  };
})();
