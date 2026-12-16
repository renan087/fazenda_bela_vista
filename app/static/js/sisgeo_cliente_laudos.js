/* SiSGeo · Laudos do cliente (Menu do cliente › Laudos), prefixo lc-.
   Laudos de uso do solo e de avaliação do cliente, do mais novo para o mais velho, por mês, com miniatura do contorno.
   Excluir usa a confirmação de sempre (data-act="del-report" em area_records.js).
   Uso: SisgeoClienteLaudos.render(caixa, { data, dono, avisa }). */
window.SisgeoClienteLaudos = (() => {
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const P = {
    mais: 'M12 5v14M5 12h14', down: 'M12 4v12M7 11l5 5 5-5M4 20h16', link: 'M10 14a5 5 0 0 0 7 0l3-3a5 5 0 0 0-7-7l-1 1M14 10a5 5 0 0 0-7 0l-3 3a5 5 0 0 0 7 7l1-1',
    eye: 'M2 12s4-7 10-7 10 7 10 7-4 7-10 7S2 12 2 12zM12 15a3 3 0 1 0 0-6 3 3 0 0 0 0 6z', mapa: 'M9 4 3 6v14l6-2 6 2 6-2V4l-6 2zM9 4v14M15 6v14', lixo: 'M4 7h16M9 7V4h6v3M6 7l1 13h10l1-13',
    x: 'm6 6 12 12M18 6 6 18', moeda: 'M12 3v18M16.5 7.5c0-1.7-2-3-4.5-3s-4.5 1.3-4.5 3 2 2.6 4.5 3 4.5 1.4 4.5 3-2 3-4.5 3-4.5-1.3-4.5-3', seta: 'm6 9 6 6 6-6', doc: 'M7 3h7l4 4v14H7zM14 3v4h4', dots: 'M5 12h.01M12 12h.01M19 12h.01', casa: 'M3 10.5 12 3l9 7.5V21H3z',
  };
  const ic = (k, s = 18, w = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  const MES = ['Janeiro', 'Fevereiro', 'Março', 'Abril', 'Maio', 'Junho', 'Julho', 'Agosto', 'Setembro', 'Outubro', 'Novembro', 'Dezembro'];
  const TIPO = { uso: 'Uso do solo', avaliacao: 'Avaliação' };
  const reduz = () => matchMedia('(prefers-reduced-motion: reduce)').matches;
  const estreito = () => matchMedia('(max-width: 899px)').matches;
  const S = { f: 'todos', pid: '', sel: 0, folha: false, menu: false, gera: false };

  // miniatura: os anéis do contorno guardado no laudo, num quadrado de 100
  const aneis = (g) => {
    if (!g) return [];
    if (typeof g === 'string') { try { g = JSON.parse(g); } catch { return []; } }
    if (g.type === 'FeatureCollection') return (g.features || []).flatMap((f) => aneis(f.geometry));
    if (g.type === 'Feature') return aneis(g.geometry);
    if (g.type === 'Polygon') return g.coordinates.slice(0, 1);
    if (g.type === 'MultiPolygon') return g.coordinates.map((p) => p[0]);
    return [];
  };
  const mini = (g, cls = 'lc-mini') => {
    const rs = aneis(g);
    if (!rs.length) return `<span class="${cls} is-vz" aria-hidden="true">${ic('doc', 18)}</span>`;
    const pts = rs.flat();
    const xs = pts.map((p) => p[0]); const ys = pts.map((p) => p[1]);
    const x0 = Math.min(...xs); const y0 = Math.min(...ys); const k = Math.max(Math.max(...xs) - x0, Math.max(...ys) - y0) || 1;
    const ox = (k - (Math.max(...xs) - x0)) / 2; const oy = (k - (Math.max(...ys) - y0)) / 2;
    const d = rs.map((r) => `M${r.map((p) => `${(8 + ((p[0] - x0 + ox) / k) * 84).toFixed(1)},${(92 - ((p[1] - y0 + oy) / k) * 84).toFixed(1)}`).join('L')}Z`).join('');
    return `<span class="${cls}" aria-hidden="true"><svg viewBox="0 0 100 100"><path d="${d}"/></svg></span>`;
  };
  const mesDe = (r) => { const m = String(r.created_at).match(/(\d{2})\/(\d{2})\/(\d{4})/); return m ? `${MES[+m[2] - 1]} de ${m[3]}` : 'Sem data'; };

  const detalhe = (r, shapes) => {
    if (!r) return '<div class="cc-det-vz">Escolha um laudo na lista.</div>';
    const ver = `${location.origin}/sisgeo/laudos/${r.id}/pdf?ver=1`;
    const kv = [['Tipo', TIPO[r.kind]], ['Finalidade', r.purpose], ['Área', r.area_ha != null ? r.area_label : ''], ['Município', r.location], ['CAR', r.car_number], ['Emitido em', r.created_at]]
      .filter(([, v]) => v).map(([k, v]) => `<div><dt>${k}</dt><dd>${esc(v)}</dd></div>`).join('');
    return `<div class="lc-det-h"><div class="lc-det-tt"><h3>Laudo nº ${esc(r.number)}</h3><small>${esc([r.property_name, r.created_at].filter(Boolean).join(' · '))}</small></div>
        <div class="cc-menu"><button type="button" class="cc-ib" data-lc-menu aria-haspopup="menu" aria-expanded="${S.menu}" aria-label="Mais ações do laudo">${ic('dots', 20, 3)}</button>
          <div class="cc-menu-p" role="menu"${S.menu ? '' : ' hidden'}>
            <a role="menuitem" href="/sisgeo/laudos/${r.id}/pdf?ver=1" target="_blank" rel="noopener">${ic('eye', 17)}Ver o PDF</a>
            ${r.has_geometry && r.kind === 'uso' ? `<a role="menuitem" href="/sisgeo?laudo=${r.id}">${ic('mapa', 17)}Reabrir no mapa</a>` : ''}
            ${r.property_id ? `<a role="menuitem" href="/sisgeo/clientes/${S.dono}/imoveis?imovel=${r.property_id}">${ic('casa', 17)}Abrir o imóvel</a>` : ''}
            <button type="button" role="menuitem" class="is-danger" data-act="del-report" data-id="${r.id}">${ic('lixo', 17)}Excluir laudo</button></div></div>
        <button type="button" class="cc-x" data-lc-fecha aria-label="Fechar">${ic('x', 18, 2)}</button></div>
      <div class="lc-capa">${mini(shapes[String(r.id)], 'lc-mini is-g')}<div><small>${esc(r.kind === 'avaliacao' ? 'Laudo de avaliação' : 'Laudo de uso do solo')}</small><b>${esc(r.property_name || 'Imóvel sem nome')}</b><span>${esc(r.client_name || '')}</span></div></div>
      <div class="lc-acts"><a class="cc-bt is-primary" href="/sisgeo/laudos/${r.id}/pdf" download>${ic('down', 17)}Baixar PDF</a><button type="button" class="cc-bt" data-lc-copia="${esc(ver)}">${ic('link', 17)}Copiar link</button></div>
      <dl class="cc-dl">${kv}</dl>
      ${r.kind === 'uso' ? '<p class="cd-dica">O uso do solo é estimativa por satélite, conferida por quem emitiu o laudo.</p>' : ''}`;
  };

  const render = (box, ctx) => {
    if (!box) return;
    S.dono = ctx.dono;
    const dados = ctx.data;
    const c = dados.clients.find((v) => v.id === ctx.dono);
    if (!c) { box.innerHTML = ''; return; }
    const shapes = dados.report_shapes || {};
    const todos = dados.reports.filter((r) => r.client_id === c.id).slice().sort((a, b) => String(b.created_iso).localeCompare(String(a.created_iso)));
    const props = [...new Map(todos.filter((r) => r.property_id).map((r) => [String(r.property_id), r.property_name])).entries()];
    if (S.pid && !props.some(([id]) => id === S.pid)) S.pid = '';
    const lista = todos.filter((r) => (S.f === 'todos' || r.kind === S.f) && (!S.pid || String(r.property_id) === S.pid));
    if (!lista.some((r) => r.id === S.sel)) S.sel = (lista[0] || {}).id || 0;
    const q = Number(new URLSearchParams(location.search).get('laudo'));
    if (q && !S.lido && todos.some((r) => r.id === q)) { S.sel = q; S.lido = true; }
    const atual = todos.find((r) => r.id === S.sel);
    const n = { todos: todos.length, uso: todos.filter((r) => r.kind === 'uso').length, avaliacao: todos.filter((r) => r.kind === 'avaliacao').length };
    const fp = (S.pid && dados.properties.find((p) => String(p.id) === S.pid)) || dados.properties.find((p) => p.client_id === c.id);
    const gerar = fp ? `/sisgeo?imovel=${fp.id}&gerar=laudo` : '/sisgeo?nova=1';
    // Gerar laudo dividido: uso do solo (pela análise no mapa) ou avaliação do imóvel
    const opcao = (href, icone, t, d) => (href ? `<a role="menuitem" class="lc-op" href="${href}"><span class="lc-op-ic">${ic(icone, 18)}</span><span><b>${t}</b><small>${d}</small></span></a>`
      : `<span role="menuitem" aria-disabled="true" class="lc-op is-off"><span class="lc-op-ic">${ic(icone, 18)}</span><span><b>${t}</b><small>Cadastre um imóvel primeiro</small></span></span>`);
    const gera = (onde) => `<div class="cc-menu lc-gera${onde}"><button type="button" class="cc-bt is-primary" data-lc-gera aria-haspopup="menu" aria-expanded="${S.gera}">${ic('mais', 17, 2.2)}Gerar laudo${ic('seta', 15, 2.4)}</button>
      <div class="cc-menu-p lc-gera-p" role="menu" aria-label="Gerar laudo"${S.gera ? '' : ' hidden'}>
        ${opcao(gerar, 'mapa', 'Laudo de uso do solo', 'A partir da análise no mapa')}
        ${opcao(fp ? `/sisgeo/imoveis/${fp.id}/avaliacao` : '', 'moeda', 'Laudo de avaliação', fp ? `Valor da terra e benfeitorias · ${esc(fp.name)}` : '')}</div></div>`;
    let mes = '';
    const linhas = lista.map((r) => {
      const m = mesDe(r);
      const cab = m !== mes ? `<h3 class="cd-cap">${esc(m)}</h3>` : '';
      mes = m;
      return `${cab}<button type="button" class="cc-li lc-li${r.id === S.sel ? ' is-on' : ''}" data-lc-sel="${r.id}" aria-pressed="${r.id === S.sel}">${mini(shapes[String(r.id)])}
        <span class="cc-li-t"><b>Laudo nº ${esc(r.number)} · ${TIPO[r.kind]}</b><small>${esc([r.property_name, r.purpose].filter(Boolean).join(' · '))}</small><strong>${esc(r.area_ha != null ? r.area_label : '')}</strong></span><span class="lc-dia">${esc(String(r.created_at).slice(0, 5))}</span></button>`;
    }).join('');
    box.innerHTML = `<header class="cc-top"><div><small>${todos.length ? `${todos.length === 1 ? '1 laudo' : `${todos.length} laudos`} de ${esc(c.name)} · o mais novo primeiro` : `Laudos de ${esc(c.name)}`}</small><h2>Laudos</h2></div>${gera('')}</header>
      ${todos.length ? `<div class="lc-filtros"><div class="cd-seg" role="group" aria-label="Tipo de laudo">${[['todos', 'Todos'], ['uso', 'Uso do solo'], ['avaliacao', 'Avaliação']].map(([k, t]) => `<button type="button" data-lc-f="${k}" aria-pressed="${S.f === k}">${t}<span>${n[k]}</span></button>`).join('')}</div>
          ${props.length > 1 ? `<label class="cd-imo lc-imo"><span class="cd-imo-ic">${ic('casa', 16)}</span><span class="cd-imo-t"><small>Imóvel</small><select data-lc-pid aria-label="Filtrar por imóvel"><option value="">Todos os imóveis</option>${props.map(([id, nome]) => `<option value="${id}"${id === S.pid ? ' selected' : ''}>${esc(nome)}</option>`).join('')}</select></span></label>` : ''}</div>
        <div class="cc-dupla cc-in"><section class="cc-card cc-lista lc-lista" aria-label="Laudos">${linhas || '<p class="cc-vz">Nenhum laudo com este filtro.</p>'}</section>
          <div class="cc-veu" data-lc-veu${S.folha ? '' : ' hidden'}></div>
          <aside class="cc-card cc-det${S.folha ? ' is-aberta' : ''}" aria-label="Laudo escolhido" aria-live="polite">${detalhe(atual, shapes)}</aside></div>`
        : `<section class="cc-card cc-vazio cc-in"><span class="cc-vazio-ic">${ic('doc', 28, 1.7)}</span><h3>Nenhum laudo ainda</h3><p>Analise um imóvel de ${esc(c.name)} no mapa e gere o laudo de uso do solo, ou faça a avaliação do imóvel. Os PDFs ficam guardados aqui.</p>${gera(' is-meio')}</section>`}`;
    if (reduz()) box.querySelectorAll('.cc-in').forEach((el) => el.classList.remove('cc-in'));
    liga(box, ctx);
  };

  const liga = (box, ctx) => {
    if (box.dataset.ligado) return;
    box.dataset.ligado = '1';
    const de_novo = () => render(box, ctx);
    const fecha = () => {
      if (!S.folha) return;
      const det = box.querySelector('.cc-det');
      const fim = () => { S.folha = false; S.menu = false; de_novo(); const v = box.querySelector(`[data-lc-sel="${S.sel}"]`); if (v) v.focus(); };
      if (det && !reduz()) { det.classList.add('is-sai'); setTimeout(fim, 180); } else fim();
    };
    box.addEventListener('click', async (e) => {
      if (e.target.closest('[data-act]')) { if (S.menu) { S.menu = false; setTimeout(de_novo, 0); } return; }
      const t = e.target.closest('[data-lc-sel],[data-lc-f],[data-lc-menu],[data-lc-gera],[data-lc-fecha],[data-lc-veu],[data-lc-copia]');
      if (!t) return;
      if (t.dataset.lcCopia) {
        try { await navigator.clipboard.writeText(t.dataset.lcCopia); ctx.avisa('Link do laudo copiado. Quem abrir precisa entrar no SiSGeo.'); } catch { ctx.avisa('Não consegui copiar. Use Ver o PDF e copie o endereço.', true); }
        return;
      }
      if ('lcGera' in t.dataset) {
        S.gera = !S.gera; S.menu = false; de_novo();
        const b = box.querySelector('[data-lc-gera]');
        const p = b && b.nextElementSibling;
        if (S.gera && p) { p.classList.toggle('is-cima', b.getBoundingClientRect().bottom + 190 > innerHeight); const f = p.querySelector('a[role=menuitem]'); if (f) f.focus(); }
        return;
      }
      if ('lcMenu' in t.dataset) { S.menu = !S.menu; de_novo(); if (S.menu) { const f = box.querySelector('.cc-det .cc-menu-p [role=menuitem]'); if (f) f.focus(); } return; }
      if ('lcFecha' in t.dataset || 'lcVeu' in t.dataset) { fecha(); return; }
      if (t.dataset.lcF) { S.f = t.dataset.lcF; de_novo(); return; }
      if (t.dataset.lcSel) { S.sel = Number(t.dataset.lcSel); S.menu = false; S.folha = estreito(); de_novo(); }
    });
    box.addEventListener('change', (e) => { if (e.target.matches('[data-lc-pid]')) { S.pid = e.target.value; de_novo(); } });
    document.addEventListener('click', (e) => { if ((S.menu || S.gera) && !e.target.closest('.cc-menu')) { S.menu = false; S.gera = false; de_novo(); } });
    document.addEventListener('keydown', (e) => {
      if (e.key !== 'Escape') return;
      if (S.gera) { S.gera = false; de_novo(); const b = box.querySelector('[data-lc-gera]'); if (b) b.focus(); return; }
      if (S.menu) { S.menu = false; de_novo(); const b = box.querySelector('[data-lc-menu]'); if (b) b.focus(); return; }
      if (S.folha && !document.querySelector('[data-ri-dlg]:not([hidden])')) fecha();
    });
  };

  return { render };
})();
