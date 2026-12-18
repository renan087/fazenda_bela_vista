/* SiSGeo · Capacidade de apascentamento (prefixo pc-). Resposta no topo (quanto o pasto sustenta no ano) e o resto em abas:
   Áreas de alimento (pasto da análise + usos da avaliação), Rebanho, Quanto ainda cabe e Como calculamos. Pasto abre em gaveta; editar é em janela central, com o total
   antes → depois. A conta oficial é do servidor (area_pasture.py); aqui só a prévia da janela de edição. */
(() => {
  const root = document.querySelector('[data-pc]');
  const raw = document.querySelector('[data-pc-data]');
  if (!root || !raw) return;
  const csrf = root.dataset.csrf || '';
  let D = JSON.parse(raw.textContent);
  const reduz = () => matchMedia('(prefers-reduced-motion: reduce)').matches;
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const nf = (v, d = 0) => Number(v || 0).toLocaleString('pt-BR', { minimumFractionDigits: d, maximumFractionDigits: d });
  const I = {
    capim: 'M5 21c0-6 1-10 3-13M12 21V6M19 21c0-6-1-10-3-13M8.5 21c0-4 .7-7 1.5-9M15.5 21c0-4-.7-7-1.5-9',
    mapa: 'M9 4 3 6v14l6-2 6 2 6-2V4l-6 2-6-2zM9 4v14M15 6v14', boi: 'M6 8C4 8 3 6.5 3 5c2 0 3.5.5 4.5 2h9C17.5 5.5 19 5 21 5c0 1.5-1 3-3 3M7 8c0 5 1 8 2 10 .6 1.3 1.7 2 3 2s2.4-.7 3-2c1-2 2-5 2-10',
    x: 'M6 6l12 12M18 6 6 18', dir: 'm9 6 6 6-6 6', baixo: 'm6 9 6 6 6-6', info: 'M12 22a10 10 0 1 0 0-20 10 10 0 0 0 0 20zM12 16v-4M12 8h.01',
    alerta: 'M12 9v4M12 17h.01M10.3 3.9 1.8 18a2 2 0 0 0 1.7 3h17a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0z', lapis: 'M12 20h9M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4z',
    ok: 'M20 6 9 17l-5-5', gota: 'M12 3s6 6.5 6 11a6 6 0 0 1-12 0c0-4.5 6-11 6-11z', mais: 'M12 5v14M5 12h14', sol: 'M12 17a5 5 0 1 0 0-10 5 5 0 0 0 0 10zM12 1v2M12 21v2M4.2 4.2l1.4 1.4M18.4 18.4l1.4 1.4M1 12h2M21 12h2M4.2 19.8l1.4-1.4M18.4 5.6l1.4-1.4',
    busca: 'M11 19a8 8 0 1 0 0-16 8 8 0 0 0 0 16zM21 21l-4.3-4.3',
    cana: 'M8 21V3M8 7l4-2M8 12l-4-2M8 16l4-2M16 21V6M16 10l4-2M16 15l-4-2', dots: 'M5 12h.01M12 12h.01M19 12h.01',
    lixo: 'M3 6h18M8 6V4h8v2M6 6l1 14h10l1-14',
    pdf: 'M14 3H6a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V9zM14 3v6h6M12 18v-6M9 15l3 3 3-3', casa: 'M3 10.5 12 3l9 7.5V21H3zM9 21v-6h6v6',
  };
  const ic = (k, s = 18, w = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${I[k]}"/></svg>`;
  const pl = (n, um, varios) => `${nf(n)} ${n === 1 ? um : varios}`;
  const cap1 = (t) => String(t || '').replace(/^./, (c) => c.toUpperCase());
  const toastBox = document.querySelector('[data-pc-toast]');
  let toastT = null;
  const toast = (msg, kind = '') => {
    if (!toastBox) return;
    toastBox.className = 'pc-toast on ' + kind;
    toastBox.textContent = msg;
    clearTimeout(toastT);
    toastT = setTimeout(() => { toastBox.className = 'pc-toast'; }, 3200);
  };
  const post = async (path, fields) => {
    const fd = new FormData();
    fd.append('csrf_token', csrf);
    Object.entries(fields).forEach(([k, v]) => fd.append(k, typeof v === 'string' ? v : JSON.stringify(v)));
    try {
      const res = await fetch(`/sisgeo/clientes/${D.client.id}/capacidade/${D.imovel}/${path}?ano=${D.ano}`, { method: 'POST', body: fd, credentials: 'same-origin' });
      return await res.json();
    } catch (e) {
      return { ok: false, message: 'Sem conexão agora. Confira a internet e tente de novo.' };
    }
  };
  const parseDec = (s) => { const v = parseFloat(String(s || '').replace(/\./g, '').replace(',', '.')); return isFinite(v) ? v : null; };
  const maskDec = (input, d = 2) => input.addEventListener('input', () => {
    const dg = input.value.replace(/\D/g, '').replace(/^0+(?=\d)/, '');
    input.value = dg ? nf(Number(dg) / 10 ** d, d) : '';
  });

  // prévia da conta de um pasto (mesma regra de area_pasture.calc)
  const calc = (p, ctx) => {
    const k = D.capins[p.cap];
    const irr = p.ad === 'irr', nat = p.cap === 'nat';
    const fc = irr || nat || !ctx.chuva || !k.mm ? 1 : Math.min(1, ctx.chuva / k.mm);
    const ff = k.fert && p.ad === 'nao' ? 0.5 : 1;
    let c;
    if (nat) c = D.est_f[p.est] / 15;
    else {
      const used = k.kg * fc * ff * D.est_f[p.est] * D.ad_f[p.ad] * ctx.ep;
      c = used / (ctx.c_ag * ctx.aguas + ctx.c_se * ctx.seca);
    }
    if (c > ctx.teto) c = ctx.teto;
    const year = p.tec && p.tv > 0 ? p.tv : c;
    return { c, ano: year, ua: year * p.ha };
  };
  const catalog = (p, ctx) => {
    const L = Object.keys(D.capins).filter((k) => k !== 'nat' || p.cap === 'nat' || p.key === 'campo_nativo').map((k) => ({ k, v: calc({ ...p, cap: k, tec: false }, ctx).c }));
    L.sort((a, b) => b.v - a.v);
    let changed = true;
    while (changed) {
      changed = false;
      for (let i = 0; i < L.length - 1; i++) {
        const a = L[i], b = L[i + 1], top = Math.max(a.v, b.v) || 1;
        if (Math.abs(a.v - b.v) / top < 0.1 && D.capins[b.k].nota > D.capins[a.k].nota) { L[i] = b; L[i + 1] = a; changed = true; }
      }
    }
    return L;
  };

  let aba = new URLSearchParams(location.search).get('aba') || 'pastos';
  let fase = 5;

  // ------------------------------------------------------------------ janelas (gaveta e central)
  document.addEventListener('keydown', (e) => { if (e.key === 'Escape') { const o = document.querySelector('.pc-ov.on'); if (o) o.dispatchEvent(new CustomEvent('pc-close')); } });
  const openLayer = (html, kind) => {
    const ov = document.createElement('div');
    ov.className = 'pc-ov ' + kind;
    ov.innerHTML = kind === 'dw' ? `<aside class="pc-dw" role="dialog" aria-modal="true">${html}</aside>` : `<div class="pc-mo" role="dialog" aria-modal="true">${html}</div>`;
    document.body.appendChild(ov);
    document.body.classList.add('pc-trava');
    requestAnimationFrame(() => ov.classList.add('on'));
    const close = () => {
      ov.classList.remove('on');
      document.body.classList.remove('pc-trava');
      setTimeout(() => ov.remove(), reduz() ? 0 : 220);
    };
    ov.addEventListener('pc-close', close);
    ov.addEventListener('mousedown', (e) => { if (e.target === ov) close(); });
    ov.querySelectorAll('[data-x]').forEach((b) => b.addEventListener('click', close));
    const first = ov.querySelector('button, input');
    if (first) setTimeout(() => first.focus(), 50);
    return { ov, box: ov.firstElementChild, close };
  };
  const afterSave = (r, close) => {
    if (!r.ok) { toast(r.message || 'Não consegui salvar.', 'er'); return false; }
    D = r.data;
    if (close) close();
    draw();
    toast(r.message || 'Salvo.');
    return true;
  };

  // ------------------------------------------------------------------ gaveta do pasto
  const drawer = (key) => {
    const C = D.cap, ctx = C.ctx;
    const p = C.pastos.find((x) => x.key === key);
    if (!p) return;
    const k = D.capins[p.cap];
    const chuvaS = p.ad === 'irr' ? 'Irrigado: a chuva não limita' : p.cap === 'nat' ? 'Já está no valor do pasto nativo' : !ctx.chuva ? 'Sem a chuva do imóvel: considera o que o capim pede' : p.r_fc < 1 ? `O capim pede ${nf(k.mm)} mm` : 'Chuva suficiente para este capim';
    const L = openLayer(`<div class="pc-dh"><span class="pc-sw">${ic('capim', 20, 2)}</span><div><h2>${esc(p.nome)}</h2><p>${nf(p.ha, 1)} ha · da análise de uso do solo</p></div><button type="button" class="pc-ib" data-x aria-label="Fechar">${ic('x', 20, 2)}</button></div>
      <div class="pc-db">
        ${p.sug ? `<div class="pc-sug">${ic('alerta', 18, 2)}<span>Capim sugerido pelo SiSGeo. Confirme ou troque.</span><button type="button" class="pc-btn sm" data-conf>Confirmar</button></div>` : ''}
        <div class="pc-kv"><div><span>Capim</span><b>${esc(k.t)}</b></div><div><span>Estado do pasto</span><b>${esc(cap1(p.est_nome))}</b></div><div><span>Adubação</span><b>${esc(p.ad_nome)}</b></div></div>
        <div class="pc-rs"><div><span>Nas águas</span><b>${nf(p.r_ag, 2)}</b></div><div><span>Na seca</span><b>${nf(p.r_se, 2)}</b></div><div class="t"><span>No ano</span><b>${nf(p.r_ano, 2)}</b></div></div>
        <div class="pc-tot"><span>${nf(p.r_ano, 2)} UA/ha × ${nf(p.ha, 1)} ha</span><b>${nf(p.r_ua)} UA</b></div>
        ${p.r_tec ? `<div class="pc-tc">${ic('info', 16, 2)}Número do técnico. O cálculo dava ${nf(p.r_calc, 2)} UA/ha.</div>` : ''}
        <details class="pc-det"><summary><span>Como chegamos ao número</span>${ic('baixo', 18, 2.2)}</summary><div class="pc-st">
          ${p.cap === 'nat' ? `<div class="pc-sr"><span class="ri">${ic('capim', 16, 2)}</span><span>Pasto nativo<small>Lotação de referência da vegetação nativa</small></span><b>15 ha/UA</b></div>
          <div class="pc-sr"><span class="ri">${ic('ok', 16, 2.2)}</span><span>Pasto ${esc(p.est_nome)}<small>${esc(p.est_desc)}</small></span><b>× ${nf(D.est_f[p.est], 2)}</b></div>` : `
          <div class="pc-sr"><span class="ri">${ic('capim', 16, 2)}</span><span>${esc(k.t)}<small>Produz por ano, em capim seco</small></span><b>${nf(k.kg)} kg/ha</b></div>
          <div class="pc-sr"><span class="ri">${ic('gota', 16, 2)}</span><span>Chuva${ctx.chuva ? ' de ' + nf(ctx.chuva) + ' mm' : ''}<small>${esc(chuvaS)}</small></span><b>× ${nf(p.r_fc * p.r_ff, 2)}</b></div>
          <div class="pc-sr"><span class="ri">${ic('ok', 16, 2.2)}</span><span>Pasto ${esc(p.est_nome)}<small>${esc(p.est_desc)}</small></span><b>× ${nf(D.est_f[p.est], 2)}</b></div>
          <div class="pc-sr"><span class="ri">${ic('mais', 16, 2.2)}</span><span>${esc(p.ad_nome)}<small>${esc(p.ad_desc)}</small></span><b>× ${nf(D.ad_f[p.ad], 2)}</b></div>
          <div class="pc-sr"><span class="ri">${ic('ok', 16, 2.2)}</span><span>Parte que o gado aproveita<small>O resto é pisoteado ou sobra</small></span><b>× ${nf(ctx.ep, 2)}</b></div>
          <div class="pc-sr"><span class="ri">${ic('sol', 16, 2)}</span><span>Uma UA come ${nf(ctx.c_ag, 2)} kg de capim por dia<small>${nf(p.r_aproveitado)} kg aproveitados no ano</small></span><b>${nf(p.r_calc, 2)} UA/ha</b></div>`}
          ${p.r_lim ? `<div class="pc-sr"><span class="ri">${ic('alerta', 16, 2)}</span><span>Teto da região<small>Neste sistema o pasto não passa disso</small></span><b>${nf(ctx.teto, 1)} UA/ha</b></div>` : ''}
        </div></details>
      </div>
      <div class="pc-df"><button type="button" class="pc-btn is-primary" data-ed>${ic('lapis', 16, 2)}Editar pasto</button></div>`, 'dw');
    L.box.querySelector('[data-ed]').addEventListener('click', () => { L.close(); editor(key); });
    L.box.querySelector('[data-conf]')?.addEventListener('click', async (e) => {
      e.currentTarget.disabled = true;
      const r = await post('confirmar', { pasto: key });
      if (afterSave(r, L.close)) setTimeout(() => drawer(key), reduz() ? 0 : 240);
      else e.currentTarget.disabled = false;
    });
  };

  // ------------------------------------------------------------------ editar pasto (janela central)
  const editor = (key) => {
    const C = D.cap, ctx = C.ctx;
    const orig = C.pastos.find((x) => x.key === key);
    if (!orig) return;
    const E = { key, ha: orig.ha, nome: orig.nome, cap: orig.cap, est: orig.est, ad: orig.ad, tec: orig.r_tec, tv: orig.r_tec ? orig.tv : 0 };
    const L = openLayer('', 'mo');
    let busy = false;
    const render = () => {
      const cat = catalog(E, ctx);
      const calcNow = calc({ ...E, tec: false }, ctx).c;
      const depois = calc(E, ctx).ua;
      const top = L.box.querySelector('.pc-mb')?.scrollTop || 0;
      L.box.innerHTML = `<div class="pc-mh"><div><h2>Editar pasto</h2><p>${nf(E.ha, 1)} ha, medidos na análise de uso do solo.</p></div><button type="button" class="pc-ib" data-x aria-label="Fechar">${ic('x', 20, 2)}</button></div>
        <div class="pc-mb">
          <div class="pc-f"><label for="pc-nome">Nome do pasto</label><input id="pc-nome" class="pc-in" maxlength="60" value="${esc(E.nome)}" data-nome></div>
          <div class="pc-f"><span class="pc-lb">Como está o pasto?</span><div class="pc-es">${D.estados.map((o) => `<button type="button" aria-pressed="${E.est === o.k}" class="${E.est === o.k ? 'on' : ''}" data-est="${o.k}"><b>${esc(cap1(o.t))}</b><small>${esc(o.s)}</small></button>`).join('')}</div></div>
          <div class="pc-f"><span class="pc-lb">Adubação</span><div class="pc-seg wide" role="group" aria-label="Adubação">${[['nao', 'Não'], ['ano', 'Todo ano'], ['irr', 'Irrigado']].map(([k, t]) => `<button type="button" aria-pressed="${E.ad === k}" class="${E.ad === k ? 'on' : ''}" data-ad="${k}">${t}</button>`).join('')}</div></div>
          <div class="pc-f"><span class="pc-lb" id="pc-cap-l">Capim · do que mais sustenta gado neste pasto para o que menos</span>
            <div class="pc-cat" role="radiogroup" aria-labelledby="pc-cap-l">${cat.map((x, i) => {
              const c = D.capins[x.k], weak = c.fert && E.ad === 'nao', dry = x.k !== 'nat' && ctx.chuva && c.mm > ctx.chuva && E.ad !== 'irr';
              return `<button type="button" role="radio" aria-checked="${E.cap === x.k}" class="pc-co ${E.cap === x.k ? 'on' : ''}" data-cap="${x.k}"><span class="rd"></span>
                <span><span>${esc(c.t)}${i === 0 ? '<i class="mel">Melhor para este pasto</i>' : ''}${weak || dry ? `<i class="av">${weak ? 'Sem adubo não se mantém' : 'Pede mais chuva'}</i>` : ''}</span>
                <small>Proteína ${esc(c.pb)} · qualidade ${esc(c.q)} · pede ${x.k === 'nat' ? 'pouca' : nf(c.mm) + ' mm'} de chuva</small></span><b>${nf(x.v, 2)}<small>UA/ha no ano</small></b></button>`;
            }).join('')}</div>
            <p class="pc-nt">${ic('info', 14, 2)}<span>A lista muda com o estado do pasto, a adubação e a chuva do lugar. A proteína não aumenta a UA: ela decide quanto o gado engorda. Quando dois capins sustentam quase o mesmo, o de mais proteína vem primeiro.</span></p></div>
          <div><label class="pc-ck"><span><b>Usar o número do técnico</b><small>Quando a visita ao campo mostrou outro valor</small></span><input type="checkbox" role="switch" ${E.tec ? 'checked' : ''} data-tec></label>
            ${E.tec ? `<div class="pc-f" style="margin-top:8px"><label for="pc-tv">UA por hectare no ano</label><input id="pc-tv" class="pc-in" inputmode="numeric" value="${nf(E.tv || calcNow, 2)}" data-tv></div>` : ''}</div>
          <div class="pc-imp"><span>Este pasto sustenta</span><span><s>${nf(orig.r_ua)} UA</s> → <b>${nf(depois)} UA</b></span></div>
        </div>
        <div class="pc-mf"><button type="button" class="pc-btn" data-x>Cancelar</button><button type="button" class="pc-btn is-primary" data-salva>${busy ? 'Salvando…' : 'Salvar'}</button></div>`;
      L.box.querySelector('.pc-mb').scrollTop = top;
      L.box.querySelectorAll('[data-x]').forEach((b) => b.addEventListener('click', L.close));
      L.box.querySelector('[data-nome]').addEventListener('input', (e) => { E.nome = e.target.value; });
      L.box.querySelectorAll('[data-est]').forEach((b) => b.addEventListener('click', () => { E.est = b.dataset.est; render(); }));
      L.box.querySelectorAll('[data-ad]').forEach((b) => b.addEventListener('click', () => { E.ad = b.dataset.ad; render(); }));
      L.box.querySelectorAll('[data-cap]').forEach((b) => b.addEventListener('click', () => { E.cap = b.dataset.cap; render(); }));
      L.box.querySelector('[data-tec]').addEventListener('change', (e) => { E.tec = e.target.checked; if (E.tec && !E.tv) E.tv = Math.round(calcNow * 100) / 100; render(); });
      const tv = L.box.querySelector('[data-tv]');
      if (tv) {
        maskDec(tv, 2);
        tv.addEventListener('change', () => { E.tv = parseDec(tv.value) || 0; render(); });
      }
      L.box.querySelector('[data-salva]').addEventListener('click', async () => {
        if (busy) return;
        if (tv) E.tv = parseDec(tv.value) || 0;
        busy = true; render();
        const r = await post('pasto', { dados: { key: E.key, nome: E.nome, cap: E.cap, est: E.est, ad: E.ad, tec: E.tec, tv: E.tv } });
        busy = false;
        if (!afterSave(r, L.close)) render();
      });
    };
    render();
  };

  // ------------------------------------------------------------------ teto da região (janela central)
  const tetos = () => {
    const T = D.cap.tetos;
    const L = openLayer(`<div class="pc-mh"><div><h2>Teto da região</h2><p>Nenhum pasto passa desse valor. Vale para todos os imóveis da empresa.</p></div><button type="button" class="pc-ib" data-x aria-label="Fechar">${ic('x', 20, 2)}</button></div>
      <div class="pc-mb"><div class="pc-f"><label for="pc-reg">Região</label><input id="pc-reg" class="pc-in" maxlength="80" placeholder="Ex.: Guanambi e microrregião" value="${esc(T.regiao)}" data-reg></div>
        ${D.sistemas.map((s) => `<div class="pc-f"><label for="pc-t-${s.k}">${esc(s.t)}</label><span class="pc-hw"><input id="pc-t-${s.k}" class="pc-in" inputmode="numeric" value="${nf(T.tetos[s.k], 2)}" data-t="${s.k}"><em>UA/ha</em></span></div>`).join('')}
        <p class="pc-nt">${ic('info', 14, 2)}<span>Semi-intensivo e intensivo contam com suplemento de 0,2% do peso nas águas e 0,5% na seca.</span></p></div>
      <div class="pc-mf"><button type="button" class="pc-btn" data-x>Cancelar</button><button type="button" class="pc-btn is-primary" data-salva>Salvar</button></div>`, 'mo sm');
    L.box.querySelectorAll('[data-t]').forEach((i) => maskDec(i, 2));
    L.box.querySelector('[data-salva]').addEventListener('click', async (e) => {
      const dados = { regiao: L.box.querySelector('[data-reg]').value };
      L.box.querySelectorAll('[data-t]').forEach((i) => { dados[i.dataset.t] = parseDec(i.value); });
      e.currentTarget.disabled = true;
      const r = await post('tetos', { dados });
      if (!afterSave(r, L.close)) e.currentTarget.disabled = false;
    });
  };

  // laudo em PDF: o usuário escolhe se entra o quadro das produções do ano
  const laudo = () => {
    const P = D.cap.producoes, tem = P.linhas.length > 0;
    const L = openLayer(`<div class="pc-mh"><div><h2>Laudo em PDF</h2><p>${esc(D.cap.imovel.nome)} · capacidade de apascentamento</p></div><button type="button" class="pc-ib" data-x aria-label="Fechar">${ic('x', 20, 2)}</button></div>
      <div class="pc-mb"><label class="pc-ck ${tem ? '' : 'off'}"><span><b>Incluir as produções de ${P.ano}</b><small>${tem ? `Quadro com ${P.linhas.length === 1 ? 'a produção' : 'as ' + P.linhas.length + ' produções'} do ano que usam este imóvel: planilha, cabeças, área e UA.` : `Nenhuma produção de ${P.ano} usa este imóvel.`}</small></span><input type="checkbox" role="switch" data-prod ${tem ? ((D.modelo || {}).producoes === false ? '' : 'checked') : 'disabled'} aria-label="Incluir as produções de ${P.ano} no laudo"></label></div>
      <div class="pc-mf"><button type="button" class="pc-btn" data-x>Cancelar</button><a class="pc-btn is-primary" data-baixa href="#">${ic('pdf', 17, 2)}Baixar o laudo</a></div>`, 'mo sm');
    const a = L.box.querySelector('[data-baixa]'), sw = L.box.querySelector('[data-prod]');
    const url = () => `/sisgeo/clientes/${D.client.id}/capacidade/${D.imovel}/laudo.pdf?ano=${D.ano}${sw.checked ? '&producoes=1' : ''}`;
    a.href = url();
    sw.addEventListener('change', () => { a.href = url(); });
    a.addEventListener('click', () => { setTimeout(L.close, 150); toast('Gerando o laudo…'); });
  };

  // ------------------------------------------------------------------ abas
  const tabPastos = (C) => {
    const lav = (C.apoio || []).length;
    const nota = `<div class="pc-al"><p class="pc-nota">${ic('mapa', 16, 2)}<span>O pasto vem da análise de uso do solo${C.analise.data ? ' de ' + esc(C.analise.data) : ''}. Lavouras que alimentam o gado vêm da avaliação do imóvel. O capim é você quem escolhe: o SiSGeo só sugere. <a href="/sisgeo?imovel=${D.imovel}">Abrir a análise</a></span></p>
      <button type="button" class="pc-btn sm" data-incluir>${ic('mais', 15, 2.2)}Incluir uso do solo</button></div>`;
    const pasto = (p) => `<button type="button" class="pc-pr" data-pasto="${p.key}"><span class="pc-sw">${ic('capim', 20, 2)}</span>
      <span><b>${esc(p.nome)}</b><small>${nf(p.ha, p.av ? 2 : 1)} ha · ${p.av ? 'da avaliação do imóvel' : 'da análise de uso do solo'}</small></span>
      <span class="pc-cpc"><span class="pc-cp"><b>${esc(D.capins[p.cap].t)}</b>${p.sug ? '<span class="pc-pi w">Sugerido</span>' : ''}</span><small>Pasto ${esc(p.est_nome)} · ${esc(p.ad_nome.toLowerCase())}</small></span>
      <span class="n"><b>${nf(p.r_ua)} UA</b><small>${nf(p.r_ano, 2)} UA/ha</small></span>${ic('dir', 16, 2.2)}</button>`;
    const apoio = (a) => `<div class="pc-pr pc-ap" role="button" tabindex="0" data-apoio="${esc(a.key)}"><span class="pc-sw ap">${ic('cana', 20, 2)}</span>
      <span><b>${esc(a.nome)}</b><small>${nf(a.ha, 2)} ha · da avaliação do imóvel</small></span>
      <span class="pc-cpc"><span class="pc-cp"><b>${esc(a.forr_nome)}</b><span class="pc-pi b">${a.seca === false ? 'O ano todo' : 'Só na seca'}</span></span><small>${a.tec ? `Número do técnico: ${nf(a.uaha, 2)} UA por ha ${a.seca === false ? 'o ano todo' : 'na seca'}` : `Cortada e dada no cocho · ${nf(a.t_ha)} t de matéria seca por ha`}</small></span>
      <span class="n">${a.seca === false ? `<b>+${nf(a.ua, 1)} UA</b><small>o ano todo</small>` : `<b class="se">+${nf(a.ua_se)} UA</b><small>só na seca (${nf(C.ctx.seca)} dias)</small>`}</span>
      <span class="pc-mw"><button type="button" class="pc-ib pc-mn" data-mn="${esc(a.key)}" aria-label="Mais ações" aria-haspopup="menu">${ic('dots', 20, 3)}</button></span></div>`;
    const avs = C.pastos.filter((p) => p.av), pas = C.pastos.filter((p) => !p.av);
    return `${nota}<section class="pc-cd pc-list" aria-label="Áreas de alimento">${pas.map(pasto).join('')}${avs.map(pasto).join('')}${(C.apoio || []).map(apoio).join('')}</section>
      ${C.metodo === 'tab' && lav ? `<p class="pc-nt">${ic('info', 14, 2)}<span>Pela tabela da empresa, a forragem de apoio entra como os hectares de pasto que ela substitui: ${nf(C.tabela.apoio_ha, 1)} ha.</span></p>` : ''}`;
  };

  // ------------------------------------------------------------------ incluir uso do solo (usos da avaliação do imóvel)
  const semAcento = (s) => String(s || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase();
  const incluir = () => {
    const C = D.cap, ctx = C.ctx;
    const avUrl = `/sisgeo/imoveis/${D.imovel}/avaliacao`;
    if (!C.usos) {
      const L0 = openLayer(`<div class="pc-mh"><div><h2>Incluir uso do solo</h2><p>Os usos do solo vêm da avaliação do imóvel.</p></div><button type="button" class="pc-ib" data-x aria-label="Fechar">${ic('x', 20, 2)}</button></div>
        <div class="pc-mb"><div class="pc-vz">${ic('casa', 30, 1.8)}<b>Este imóvel ainda não tem avaliação</b><span>Informe na avaliação do imóvel as áreas de lavoura, capineira e outros usos. Depois volte aqui e marque o que alimenta o gado.</span><a class="pc-btn is-primary" href="${avUrl}">${ic('casa', 16, 2)}Abrir a avaliação</a></div></div>`, 'mo');
      return L0;
    }
    const S = {};
    (C.apoio || []).forEach((a) => { S[a.key] = { on: true, modo: 'apoio', forr: a.forr, ha: nf(a.ha, 4), tec: !!a.tec, tv: a.tec ? nf(a.tv, 2) : '', seca: a.seca !== false }; });
    C.pastos.filter((p) => p.av).forEach((p) => { S[p.key.slice(3)] = { on: true, modo: 'pasto', forr: 'cana', ha: nf(p.ha, 4), tec: false, tv: '', seca: true }; });
    C.usos.forEach((u) => { if (!S[u.key]) S[u.key] = { on: false, modo: /cana|milho|sorgo|palma|capineira|lavoura/i.test(u.nome + u.key) ? 'apoio' : 'pasto', forr: guess(u.nome), ha: nf(u.ha, 4), tec: false, tv: '', seca: true }; });
    const L = openLayer('', 'mo');
    L.box.classList.add('pc-inc');
    let busy = false, novo = null;
    const FO = D.forragens;
    const fo = (k) => FO.find((f) => f.k === k) || { k, t: k, tms: 0 };
    const den = { ano: ctx.c_ag * ctx.aguas + ctx.c_se * ctx.seca, se: ctx.c_se * ctx.seca };
    // "Usar só na seca" (padrão): a comida toda vai para a seca; desligada, é complemento dividido pelo ano todo
    const calcHa = (k, seca = true) => fo(k).tms * 1000 * D.aproveita / (seca ? den.se : den.ano);  // UA por ha na seca ou o ano todo
    const usaTec = (st) => st.tec || st.forr === 'outra';
    const unid = (st) => (st.seca ? 'na seca' : 'o ano todo');
    const conta = (st) => {
      const uh = usaTec(st) ? (parseDec(st.tv) || 0) : calcHa(st.forr, st.seca);
      return { ua: (parseDec(st.ha) || 0) * uh, uh };  // o número do técnico vale na mesma unidade da chave
    };
    const pill = (st) => {
      if (!st.on) return '';
      if (st.modo === 'pasto') return `<span class="pc-pill g">Vira pasto</span>`;
      const r = conta(st);
      return r.uh > 0 ? `<span class="pc-pill">+${st.seca ? nf(r.ua) + ' UA na seca' : nf(r.ua, 1) + ' UA no ano'}</span>` : '';
    };
    const res = (st) => {
      const r = conta(st);
      if (!(r.uh > 0)) return `${ic('info', 18, 2)}<span>Informe a UA por hectare do técnico.</span>`;
      return `${ic('sol', 18, 2)}<span>${st.seca ? `Sustenta <b>+${nf(r.ua)} UA na seca</b> · não entra na conta do ano` : `Sustenta <b>+${nf(r.ua, 1)} UA o ano todo</b> · vale também na seca`}${usaTec(st) ? '<i class="pc-chip">Do técnico</i>' : ''}</span>`;
    };
    const mark = (t, q) => {
      const i = q ? semAcento(t).indexOf(semAcento(q)) : -1;
      return i < 0 ? esc(t) : `${esc(t.slice(0, i))}<u>${esc(t.slice(i, i + q.length))}</u>${esc(t.slice(i + q.length))}`;
    };
    const opcoes = (q) => {
      const n = semAcento(q.trim());
      const L1 = FO.filter((f) => f.k !== 'outra' && (!n || semAcento(f.t).includes(n)));
      return [...L1, fo('outra')];
    };
    const cbox = (key, st) => {
      const f = fo(st.forr), id = `pc-fo-${key}`;
      return `<div class="pc-f"><label class="pc-lb" for="${id}">Forragem</label><div class="pc-cb" data-cb>${ic('busca', 16, 2)}
        <input id="${id}" class="pc-cbi" role="combobox" aria-autocomplete="list" aria-expanded="false" aria-controls="${id}-l" autocomplete="off" spellcheck="false" placeholder="Digite para achar" value="${esc(f.t)}" data-cbi>
        <span class="t">${f.k === 'outra' ? 'pelo técnico' : nf(f.tms) + ' t MS/ha'}</span>${ic('baixo', 16, 2.2)}
        <div class="pc-dd" id="${id}-l" role="listbox" aria-label="Forragens" hidden></div></div></div>`;
    };
    const op = (u) => {
      const st = S[u.key];
      const k = esc(u.key);
      const head = `<label class="pc-oh"><span class="pc-oc"><input type="checkbox" class="dt-check" ${st.on ? 'checked' : ''} data-chk aria-label="${esc(u.nome)}"><i>${ic('ok', 14, 2.6)}</i></span><span><b>${esc(u.nome)}</b><small>${nf(u.ha, 4)} ha na avaliação do imóvel</small></span><span data-pill>${pill(st)}</span></label>`;
      if (!st.on) return `<div class="pc-op" data-op="${k}">${head}</div>`;
      const area = `<div class="pc-f"><label class="pc-lb" for="pc-ha-${k}">Área para o gado</label><span class="pc-hw"><input id="pc-ha-${k}" class="pc-in" inputmode="numeric" data-ha value="${esc(st.ha)}"><em>ha</em></span></div>`;
      const seg = `<div class="pc-r1"><span class="pc-lb" id="pc-mo-${k}">Como o gado come</span><div class="pc-seg2" role="group" aria-labelledby="pc-mo-${k}">${[['pasto', 'Pasta no lugar'], ['apoio', 'No cocho']].map(([m, t]) => `<button type="button" class="${st.modo === m ? 'on' : ''}" aria-pressed="${st.modo === m}" data-modo="${m}">${t}</button>`).join('')}</div></div>`;
      if (st.modo === 'pasto') {
        return `<div class="pc-op on" data-op="${k}">${head}<div class="pc-ox ${novo === u.key ? 'nv' : ''}">${seg}<div class="pc-g2 pz">${area}<p class="pc-res">${ic('capim', 18, 2)}<span>Conta como pasto. Depois escolha o capim, como nos outros pastos.</span></p></div></div></div>`;
      }
      const outra = st.forr === 'outra';
      const tec = usaTec(st);
      return `<div class="pc-op on" data-op="${k}">${head}<div class="pc-ox ${novo === u.key ? 'nv' : ''}">${seg}
        <div class="pc-g2">${cbox(k, st)}${area}</div>
        <label class="pc-ck pc-ck2 pc-sec"><input type="checkbox" role="switch" data-seca ${st.seca ? 'checked' : ''}><span><b>Usar só na seca</b><small>${st.seca ? `Toda a comida vai para os ${nf(ctx.seca)} dias de seca, quando o pasto não cresce.` : 'Desligado: complemento dividido pelo ano todo, o mesmo tanto de animais nas águas e na seca.'}</small></span></label>
        <div class="pc-tk"><label class="pc-ck pc-ck2"><input type="checkbox" role="switch" data-tec ${tec ? 'checked' : ''} ${outra ? 'disabled' : ''}><span><b>Usar o número do técnico</b><small>${outra ? 'Outra forragem só entra com o número do técnico' : `Calculado: ${nf(calcHa(st.forr, st.seca), 2)} UA por ha ${unid(st)}`}</small></span></label>
          ${tec ? `<span class="pc-hw"><input class="pc-in" inputmode="numeric" data-tv value="${esc(st.tv)}" placeholder="0,00" aria-label="UA por hectare ${unid(st)}, do técnico"><em>${st.seca ? 'UA/ha na seca' : 'UA/ha no ano'}</em></span>` : ''}</div>
        <p class="pc-res" data-res>${res(st)}</p></div></div>`;
    };
    const render = (foco) => {
      const top = L.box.querySelector('.pc-mb')?.scrollTop || 0;
      const pode = C.usos.filter((u) => u.pode), nao = C.usos.filter((u) => !u.pode);
      const n = pode.filter((u) => S[u.key].on).length;
      L.box.innerHTML = `<div class="pc-mh"><div><h2>Incluir uso do solo</h2><p>${esc(C.imovel.nome)} · marque o que alimenta o gado</p></div><button type="button" class="pc-ib" data-x aria-label="Fechar">${ic('x', 20, 2)}</button></div>
        <div class="pc-mb">${pode.length ? pode.map(op).join('') : `<div class="pc-vz">${ic('info', 28, 1.8)}<b>Nenhum uso da avaliação alimenta o gado</b><span>Adicione na avaliação as áreas de lavoura, capineira ou palma.</span></div>`}
          ${nao.length ? `<p class="pc-ft">${ic('info', 15, 2)}<span>Não entram: ${nao.map((u) => `${esc(u.nome)} (${esc(String(u.motivo || '').toLowerCase())})`).join(', ')}.</span></p>` : ''}</div>
        <div class="pc-mf pc-mf2"><span class="sp">Falta algum uso? <a href="${avUrl}">Adicionar na avaliação</a></span><button type="button" class="pc-btn" data-x>Cancelar</button><button type="button" class="pc-btn is-primary" data-salvar ${busy ? 'disabled' : ''}>${busy ? 'Salvando…' : n ? `Incluir ${pl(n, 'uso', 'usos')}` : 'Salvar'}</button></div>`;
      L.box.querySelector('.pc-mb').scrollTop = top;
      L.box.querySelectorAll('[data-x]').forEach((b) => b.addEventListener('click', L.close));
      L.box.querySelectorAll('[data-op]').forEach((el) => {
        const key = el.dataset.op, st = S[key];
        const upd = () => { const r = el.querySelector('[data-res]'); if (r) r.innerHTML = res(st); el.querySelector('[data-pill]').innerHTML = pill(st); };
        el.querySelector('[data-chk]').addEventListener('change', (e) => { st.on = e.target.checked; novo = st.on ? key : null; render(`[data-op="${key}"] [data-chk]`); });
        el.querySelectorAll('[data-modo]').forEach((b) => b.addEventListener('click', () => { st.modo = b.dataset.modo; render(`[data-op="${key}"] [data-modo="${b.dataset.modo}"]`); }));
        const inp = el.querySelector('[data-ha]');
        if (inp) { maskDec(inp, 4); inp.addEventListener('input', () => { st.ha = inp.value; upd(); }); }
        const tec = el.querySelector('[data-tec]');
        if (tec) tec.addEventListener('change', () => {
          st.tec = tec.checked;
          if (st.tec && !parseDec(st.tv)) st.tv = st.forr === 'outra' ? '' : nf(calcHa(st.forr, st.seca), 2);
          render(st.tec ? `[data-op="${key}"] [data-tv]` : `[data-op="${key}"] [data-tec]`);
        });
        const sec = el.querySelector('[data-seca]');
        if (sec) sec.addEventListener('change', () => {
          st.seca = sec.checked;
          render(`[data-op="${key}"] [data-seca]`);
        });
        const tv = el.querySelector('[data-tv]');
        if (tv) { maskDec(tv, 2); tv.addEventListener('input', () => { st.tv = tv.value; upd(); }); }
        const cb = el.querySelector('[data-cb]');
        if (cb) combo(cb, key, st);
      });
      L.box.querySelector('[data-salvar]').addEventListener('click', async () => {
        if (busy) return;
        const itens = C.usos.filter((u) => u.pode && S[u.key].on).map((u) => {
          const st = S[u.key];
          return { key: u.key, modo: st.modo, forr: st.forr, ha: st.ha, tec: st.modo === 'apoio' && usaTec(st), tv: st.modo === 'apoio' && usaTec(st) ? st.tv : '', seca: st.seca !== false };
        });
        busy = true; render();
        const r = await post('alimento', { dados: itens });
        busy = false;
        if (!afterSave(r, L.close)) render();
      });
      novo = null;
      if (foco) { const f = L.box.querySelector(foco); if (f) f.focus({ preventScroll: true }); }
    };
    // lista de forragens em que se digita para achar (setas, Enter, Esc; fecha ao sair do campo)
    const combo = (cb, key, st) => {
      const inp = cb.querySelector('[data-cbi]'), dd = cb.querySelector('.pc-dd');
      let lista = [], ativo = 0, aberto = false;
      const pinta = () => {
        const q = inp.value === fo(st.forr).t ? '' : inp.value;
        lista = opcoes(q);
        const nada = lista.length === 1 && q.trim();
        dd.innerHTML = `${nada ? `<p class="vz">Nenhuma forragem com “${esc(q.trim())}”.</p>` : ''}${lista.map((f, i) => `<div role="option" id="${inp.id}-o${i}" aria-selected="${i === ativo}" class="${i === ativo ? 'hl' : ''} ${f.k === st.forr ? 'sel' : ''}" data-k="${f.k}"><b>${mark(f.t, q.trim())}</b><small>${f.k === 'outra' ? 'informe a UA/ha' : nf(f.tms) + ' t MS/ha'}</small>${f.k === st.forr ? ic('ok', 15, 2.4) : ''}</div>`).join('')}
          <p>Não achou? Escolha “Outra forragem” e informe a UA por ha.</p>`;
        inp.setAttribute('aria-activedescendant', `${inp.id}-o${ativo}`);
        dd.querySelectorAll('[data-k]').forEach((o) => {
          o.addEventListener('mousedown', (e) => { e.preventDefault(); escolhe(o.dataset.k); });
        });
        dd.querySelector('.hl')?.scrollIntoView({ block: 'nearest' });
      };
      const abre = () => {
        if (aberto) return;
        aberto = true; cb.classList.add('open'); dd.hidden = false; inp.setAttribute('aria-expanded', 'true');
        const mb = L.box.querySelector('.pc-mb').getBoundingClientRect(), r = cb.getBoundingClientRect();
        cb.classList.toggle('up', mb.bottom - r.bottom < 300 && r.top - mb.top > mb.bottom - r.bottom);  // perto do fim, abre para cima
        const q = inp.value === fo(st.forr).t ? '' : inp.value;
        ativo = Math.max(0, opcoes(q).findIndex((f) => f.k === st.forr));
        pinta();
      };
      const fecha = () => {
        aberto = false; cb.classList.remove('open'); dd.hidden = true; inp.setAttribute('aria-expanded', 'false'); inp.removeAttribute('aria-activedescendant');
        inp.value = fo(st.forr).t;
      };
      const escolhe = (k) => {
        st.forr = k;
        if (k === 'outra') st.tec = true;
        fecha();
        render(k === 'outra' ? `[data-op="${key}"] [data-tv]` : `[data-op="${key}"] [data-cbi]`);
      };
      inp.addEventListener('focus', () => inp.select());
      inp.addEventListener('click', abre);
      inp.addEventListener('input', () => { if (!aberto) abre(); ativo = 0; pinta(); });
      inp.addEventListener('blur', fecha);
      inp.addEventListener('keydown', (e) => {
        if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
          e.preventDefault();
          if (!aberto) { abre(); return; }
          ativo = (ativo + (e.key === 'ArrowDown' ? 1 : -1) + lista.length) % lista.length; pinta();
        } else if (e.key === 'Enter') {
          if (aberto && lista[ativo]) { e.preventDefault(); escolhe(lista[ativo].k); }
        } else if (e.key === 'Escape' && aberto) {
          e.preventDefault(); e.stopPropagation(); fecha(); inp.select();
        }
      });
      cb.addEventListener('mousedown', (e) => { if (e.target !== inp && !e.target.closest('.pc-dd')) { e.preventDefault(); inp.focus(); abre(); } });
    };
    render();
    return L;
  };
  const guess = (nome) => {
    const t = String(nome || '').toLowerCase();
    return t.includes('milho') ? 'milho' : t.includes('sorgo') ? 'sorgo' : t.includes('palma') ? 'palma' : t.includes('capineira') || t.includes('elefante') ? 'capineira' : 'cana';
  };
  const tirar = async (key) => {
    const C = D.cap;
    const itens = [...(C.apoio || []).map((a) => ({ key: a.key, modo: 'apoio', forr: a.forr, ha: nf(a.ha, 4), tec: !!a.tec, tv: a.tec ? nf(a.tv, 2) : '', seca: a.seca !== false })),
      ...C.pastos.filter((p) => p.av).map((p) => ({ key: p.key.slice(3), modo: 'pasto', forr: '', ha: nf(p.ha, 4) }))].filter((i) => i.key !== key);
    afterSave(await post('alimento', { dados: itens }));
  };
  let menuAberto = null;
  const fechaMenu = () => { if (menuAberto) { menuAberto.remove(); menuAberto = null; } };
  document.addEventListener('mousedown', (e) => { if (menuAberto && !menuAberto.contains(e.target) && !e.target.closest('[data-mn]')) fechaMenu(); });
  document.addEventListener('keydown', (e) => { if (e.key === 'Escape') fechaMenu(); });
  const menu = (btn) => {
    const key = btn.dataset.mn;
    if (menuAberto && menuAberto.dataset.key === key) { fechaMenu(); return; }
    fechaMenu();
    const m = document.createElement('div');
    m.className = 'pc-pop'; m.setAttribute('role', 'menu'); m.dataset.key = key;
    m.innerHTML = `<button type="button" role="menuitem" data-a="ed">${ic('lapis', 16, 2)}Alterar</button><button type="button" role="menuitem" class="er" data-a="rm">${ic('lixo', 16, 2)}Tirar da capacidade</button>`;
    document.body.appendChild(m);
    const r = btn.getBoundingClientRect();
    const up = r.bottom + 110 > innerHeight;
    m.style.top = `${(up ? r.top - m.offsetHeight - 6 : r.bottom + 6) + scrollY}px`;
    m.style.left = `${Math.max(8, r.right - m.offsetWidth) + scrollX}px`;
    requestAnimationFrame(() => m.classList.add('on'));
    menuAberto = m;
    m.querySelector('[data-a=ed]').addEventListener('click', () => { fechaMenu(); incluir(); });
    m.querySelector('[data-a=rm]').addEventListener('click', () => { fechaMenu(); tirar(key); });
  };
  const tabReb = (C) => {
    const R = C.rebanho, P = C.producoes;
    const link = `/sisgeo/clientes/${D.client.id}/semoventes?de=cliente`;
    const prodLink = `/sisgeo/clientes/${D.client.id}/producao`;
    const cad = R.linhas.length
      ? `<section class="pc-cd" style="overflow:hidden"><div class="pc-sh"><h3>Cadastro de semoventes</h3><a href="${link}">Abrir a relação</a></div>
        <table class="pc-tb"><thead><tr><th>Categoria</th><th class="n">Peso médio</th><th class="n">Cabeças</th><th class="n">UA cada</th><th class="n">UA total</th></tr></thead>
        <tbody>${R.linhas.map((h) => `<tr><td><b>${esc(h.t)}</b></td><td class="n">${nf(h.kg)} kg</td><td class="n">${nf(h.q)}</td><td class="n">${nf(h.ua, 2)}</td><td class="n"><b>${nf(h.tot, 2)}</b></td></tr>`).join('')}</tbody>
        <tfoot><tr><td>Total</td><td></td><td class="n">${nf(R.cabecas)}</td><td></td><td class="n">${nf(R.ua, 1)} UA</td></tr></tfoot></table></section>`
      : `<section class="pc-cd"><div class="pc-sh"><h3>Cadastro de semoventes</h3><a href="${link}">Abrir a relação</a></div><p class="pc-sp">Nenhum animal cadastrado neste imóvel.</p></section>`;
    if (!P.linhas.length) {
      return `<p class="pc-nota">${ic('boi', 16, 2)}<span>Nenhuma produção de ${P.ano} usa este imóvel, então a conta usa o cadastro de semoventes. <a href="${prodLink}">Abrir a produção</a></span></p>${cad}`;
    }
    const dif = P.ua - R.ua;
    const cmp = Math.abs(dif) >= 1 ? `<p class="pc-av">${ic('alerta', 16, 2)}<span>${dif > 0
      ? `O cadastro tem <b>${nf(dif)} UA a menos</b> que as produções de ${P.ano}. Numa produção prevista é normal: o rebanho ainda vai nascer ou ser comprado.`
      : `O cadastro tem <b>${nf(-dif)} UA a mais</b> que as produções de ${P.ano}: há animais neste imóvel fora das produções.`} A conta do pasto usa as produções.</span></p>` : '';
    return `<p class="pc-nota">${ic('boi', 16, 2)}<span>Quem ocupa o pasto são as produções de ${P.ano} deste imóvel. O cadastro de semoventes fica embaixo para comparar.</span></p>
      <section class="pc-cd" style="overflow:hidden"><div class="pc-sh"><h3>Produções de ${P.ano} neste imóvel</h3><small>UA = peso ÷ 450 kg, pelo modelo de cada produção</small></div>
        <table class="pc-tb pc-tp"><thead><tr><th>Produção</th><th>Planilha</th><th class="n">Cabeças</th><th class="n">Área</th><th class="n">UA</th><th></th></tr></thead>
        <tbody>${P.linhas.map((x) => `<tr><td><b>${esc(x.t)}</b><small>${nf(x.qtd)} ${esc(x.qtd === 1 ? x.un : x.uns)}${x.outros.length ? ' · também usa ' + esc(x.outros.join(' e ')) : ''}</small></td><td>${esc(x.planilha)}</td><td class="n">${nf(x.cab)}</td><td class="n">${nf(x.ha, 1)} ha</td><td class="n"><b>${nf(x.ua, 1)}</b></td><td class="n"><a class="pc-btn sm" href="${prodLink}/${x.id}">Abrir${ic('dir', 14, 2.2)}</a></td></tr>`).join('')}</tbody>
        <tfoot><tr><td>Total de ${P.ano}</td><td></td><td class="n">${nf(P.cabecas)}</td><td class="n">${nf(P.ha, 1)} ha</td><td class="n">${nf(P.ua, 1)} UA</td><td></td></tr></tfoot></table></section>
      <section class="pc-cd"><div class="pc-sh"><h3>Comparar com o cadastro</h3><a href="${link}">Abrir a relação</a></div>
        <div class="pc-cmpc"><div><span>No cadastro</span><b>${pl(R.cabecas, 'cabeça', 'cabeças')}</b><small>${nf(R.ua)} UA pelo peso de referência</small></div><div><span>Nas produções</span><b>${pl(P.cabecas, 'cabeça', 'cabeças')}</b><small>${nf(P.ua)} UA</small></div>${cmp ? `<div>${cmp}</div>` : ''}</div></section>`;
  };
  const tabCabe = (C) => {
    const F = C.cabe[fase], P = C.producoes;
    const ano = F.fora ? 'Fora do pasto' : F.ano > 0 ? `+${nf(F.ano)} ${F.ano === 1 ? F.u : F.us}` : 'Não cabe';
    const anoS = F.fora ? 'O gado come no cocho' : F.ano > 0 ? `Folga de ${nf(C.folga)} UA no ano` : 'O pasto já está cheio no ano';
    const nova = `/sisgeo/clientes/${D.client.id}/producao?nova=1&forma=${F.forma}&ano=${D.ano}&imovel=${D.imovel}${!F.fora && F.ano > 0 ? '&n=' + F.ano : ''}`;
    const desc = C.ocupa === 'producoes' ? `Já descontamos ${P.linhas.length === 1 ? 'a produção' : 'as ' + P.linhas.length + ' produções'} de ${P.ano} deste imóvel (${nf(P.ua)} UA).` : `Nenhuma produção de ${P.ano} usa este imóvel: descontamos o cadastro de semoventes (${nf(C.rebanho.ua)} UA).`;
    return `<p class="pc-nota">${ic('info', 16, 2)}<span>${desc}</span></p>
      <div class="pc-g2"><section class="pc-cd pc-bx"><h3>Forma de exploração</h3><p>Cada animal novo vem com o rebanho que ele gera.</p>
      <div class="pc-cat" role="radiogroup" aria-label="Forma de exploração" style="max-height:none">${C.cabe.map((x, i) => `<button type="button" role="radio" aria-checked="${fase === i}" class="pc-co ${fase === i ? 'on' : ''}" data-fase="${i}"><span class="rd"></span>
        <span><span>${esc(x.t)}</span><small>Vende ${esc(x.vende)}</small></span><b>${x.fora ? '0' : nf(x.ua, 2)}<small>UA por ${esc(x.u)}</small></b></button>`).join('')}</div></section>
      <section class="pc-cd pc-bx"><h3>${esc(F.t)}</h3><p>Informar ${esc(F.informar)}.</p>
        <div class="pc-big one"><div class="${F.fora || F.ano > 0 ? '' : 'w'}"><span>No ano</span><b>${ano}</b><small>${anoS}</small></div></div>
        <div><p class="pc-lb" style="margin-bottom:4px">Cada ${esc(F.u)} a mais soma ${nf(F.ua, 2)} UA</p>
          <div class="pc-cmp">${F.comp.map((c) => `<div><span>${esc(c.t)}</span><span>${nf(c.q, 2)} × ${nf(c.ua, 2)}</span><b>${nf(c.tot, 2)}</b></div>`).join('')}</div></div>
        <div class="pc-ixr"><span>Abre a nova produção com esta forma${!F.fora && F.ano > 0 ? ' e a quantidade que cabe no ano' : ''}.</span><a class="pc-btn is-primary" href="${nova}">${ic('mais', 16, 2.2)}Criar produção</a></div></section></div>`;
  };
  const tabCalc = (C) => {
    const ctx = C.ctx, cl = C.clima, T = C.tetos;
    const sc = { emb: [0.5, 0.025, 0.75], tot: [1, 0.02, 0.8] }[ctx.cen];
    const met = C.metodo || 'for';
    const mets = `<section class="pc-cd pc-bx pc-mt"><h3>Método deste imóvel</h3><p>Escolha como a capacidade é contada. Vale só para este imóvel.</p>
        <div class="pc-mtg" role="radiogroup" aria-label="Método">${[['tab', 'Tabela da empresa', 'Cada produção ocupa a área da tabela de apascentamento: cabeças × ha por cabeça, pelo sistema de exploração. Conta em hectares.'], ['for', 'Cálculo pela forragem', 'Pelo capim de cada pasto, pela chuva do imóvel e pelo consumo do gado. Conta em UA.']].map(([k, t, x]) => `<button type="button" role="radio" aria-checked="${met === k}" class="${met === k ? 'on' : ''}" data-met="${k}"><i aria-hidden="true"></i><span><b>${t}</b><small>${x}</small></span></button>`).join('')}</div>
        ${met === 'tab' ? `<p class="pc-nt">${ic('info', 14, 2)}<span>Os valores vêm de Configurações › Pastos e rebanho. <a href="/sisgeo/configuracoes/pastos-rebanho">Ver a tabela</a></span></p>` : ''}</section>`;
    if (met === 'tab') return mets;
    return `${mets}<div class="pc-g2"><section class="pc-cd pc-bx"><h3>Como o técnico quer calcular</h3><p>Vale para todos os pastos deste imóvel.</p>
        <div class="pc-f"><span class="pc-lb">Cenário</span><div class="pc-seg wide" role="group" aria-label="Cenário">${D.cenarios.map((o) => `<button type="button" aria-pressed="${ctx.cen === o.k}" class="${ctx.cen === o.k ? 'on' : ''}" data-cen="${o.k}">${esc(o.t)}</button>`).join('')}</div></div>
        <div class="pc-fx"><div><span>Peso de 1 UA</span><b>450 kg</b></div><div><span>Consumo por dia</span><b>${nf(sc[1] * 100, 1)}% do peso · ${nf(450 * sc[1], 2)} kg</b></div>
          <div><span>Parte do capim que o gado aproveita</span><b>${nf(sc[0] * 100)}%</b></div><div><span>Capim nas águas · na seca</span><b>${nf(sc[2] * 100)}% · ${nf(100 - sc[2] * 100)}%</b></div></div>
        <div class="pc-f"><span class="pc-lb">Sistema de produção</span><div class="pc-seg wide" role="group" aria-label="Sistema de produção">${D.sistemas.map((o) => `<button type="button" aria-pressed="${ctx.sis === o.k}" class="${ctx.sis === o.k ? 'on' : ''}" data-sis="${o.k}">${esc(o.t)}</button>`).join('')}</div>
          <p class="pc-nt" style="margin-top:6px">${ic('info', 14, 2)}<span>${ctx.sis === 'ext' ? 'Só pasto, sem suplemento.' : 'Suplemento de 0,2% do peso nas águas e 0,5% na seca: o gado come menos capim.'}</span></p></div></section>
      <div class="pc-col"><section class="pc-cd pc-bx"><h3>Teto da região</h3><p>${T.regiao ? esc(T.regiao) + '. ' : ''}Nenhum pasto passa desse valor.</p>
          <div class="pc-fx">${D.sistemas.map((s) => `<div class="${ctx.sis === s.k ? 'sel' : ''}"><span>${esc(s.t)}</span><b>${nf(T.tetos[s.k], 1)} UA/ha</b></div>`).join('')}</div>
          <div class="pc-ixr"><span>${T.editado ? 'Valores da empresa para esta região' : 'Valores padrão do SiSGeo'}</span><button type="button" class="pc-btn sm" data-tetos aria-label="Editar o teto da região">${ic('lapis', 16, 2)}Editar</button></div></section>
        <section class="pc-cd pc-bx"><h3>Clima do imóvel</h3>${cl.tem ? `<p>Da análise de clima do imóvel (média de ${esc(cl.periodo)}).</p><div class="pc-fx">
          <div><span>Chuva por ano</span><b>${nf(cl.chuva)} mm</b></div><div><span>Águas · seca</span><b>${nf(ctx.aguas)} · ${nf(ctx.seca)} dias</b></div><div><span>Chuva abaixo do que o capim pede</span><b>produção cai na proporção</b></div></div>`
          : `<p>Ainda sem a chuva do imóvel. Sem ela, a conta considera que chove o que cada capim pede e seca de ${nf(ctx.seca)} dias.</p><div class="pc-ixr"><span>Média de 30 anos (TerraClimate)</span><button type="button" class="pc-btn sm" data-clima>${ic('gota', 16, 2)}Buscar a chuva</button></div>`}</section></div>
      </div><p class="pc-nt">${ic('info', 14, 2)}<span>O resultado é uma estimativa. O técnico pode trocar o número de qualquer pasto depois da visita ao campo.</span></p>`;
  };

  const tabTab = (C) => {
    const T = C.tabela;
    if (!T.linhas.length) return `<section class="pc-cd"><div class="pc-vz">${ic('info', 30, 1.8)}<b>Nenhuma produção de ${esc(C.producoes.ano)} neste imóvel</b><span>Cadastre a produção do cliente para ver quanto pasto ela ocupa pela tabela da empresa.</span></div></section>`;
    return `<section class="pc-cd"><div class="pc-tw"><table class="pc-tt"><thead><tr><th>Produção</th><th>Sistema</th><th class="n">UA por cabeça</th><th class="n">UA/ha</th><th class="n">ha por cabeça</th><th class="n">Pasto que ocupa</th></tr></thead><tbody>
      ${T.linhas.map((r) => `<tr><td data-l="Produção"><b>${esc(r.t)}</b><small>${esc(pl(r.qtd, r.un, r.uns))}${r.outros ? ' · parte em outro imóvel' : ''}</small></td><td data-l="Sistema">${esc(r.sistema)}</td><td class="n" data-l="UA por cabeça">${nf(r.ua, 2)}</td><td class="n" data-l="UA/ha">${nf(r.uaha, 1)}</td><td class="n" data-l="ha por cabeça">${nf(r.ha_cab, 2)}</td><td class="n" data-l="Pasto que ocupa"><b>${nf(r.ha, 1)} ha</b></td></tr>`).join('')}
      </tbody><tfoot><tr><td colspan="5">Total das produções</td><td class="n"><b>${nf(T.ha, 1)} ha</b></td></tr></tfoot></table></div></section>
      <p class="pc-nt">${ic('info', 14, 2)}<span>Pasto que ocupa = cabeças neste imóvel × ha por cabeça. A ha por cabeça vem da tabela de apascentamento da empresa, pelo sistema de exploração de cada produção.</span></p>`;
  };

  // ------------------------------------------------------------------ página
  const draw = () => {
    const sel = D.imoveis.length > 1 ? `<label class="pc-sel"><span class="pc-sr-only">Imóvel</span><select class="pc-in" data-imovel>${D.imoveis.map((i) => `<option value="${i.id}" ${i.id === D.imovel ? 'selected' : ''}>${esc(i.nome)}</option>`).join('')}</select>${ic('baixo', 18, 2.2)}</label>` : '';
    if (!D.imovel) {
      root.innerHTML = `<div class="pc-pg"><div class="pc-head"><div><h1>Capacidade de apascentamento</h1><p>Quantos animais o pasto de cada imóvel sustenta no ano.</p></div></div>
        <div class="pc-vz big">${ic('casa', 30, 1.8)}<b>O cliente ainda não tem imóvel</b><span>Cadastre um imóvel e faça a análise de uso do solo para saber quanto o pasto sustenta.</span><a class="pc-btn is-primary" href="/sisgeo/imoveis/novo?cliente=${D.client.id}">${ic('mais', 17, 2.2)}Novo imóvel</a></div></div>`;
      return;
    }
    const C = D.cap;
    const cl = C.clima;
    const sub = C.tem ? [C.imovel.mun, C.analise.data ? 'pastos da análise de ' + C.analise.data : '', cl.tem ? `chuva de ${nf(cl.chuva)} mm` : 'sem a chuva do imóvel'].filter(Boolean).join(' · ') : C.imovel.mun;
    const anoSel = `<label class="pc-sel pc-ano"><span class="pc-sr-only">Ano</span><select class="pc-in" data-ano>${(D.anos || [D.ano]).map((a) => `<option value="${a}" ${a === D.ano ? 'selected' : ''}>Ano ${a}</option>`).join('')}</select>${ic('baixo', 18, 2.2)}</label>`;
    const head = `<div class="pc-head"><div><h1>Capacidade de apascentamento</h1><p>${esc(sub)}</p></div><div class="pc-ha">${C.tem ? anoSel : ''}${sel}${C.tem ? `<button type="button" class="pc-btn" data-laudo>${ic('pdf', 17, 2)}Laudo em PDF</button>` : ''}</div></div>`;
    if (!C.tem) {
      const semPasto = C.analise.tem;
      root.innerHTML = `<div class="pc-pg">${head}<section class="pc-cd"><div class="pc-vz">${ic('mapa', 30, 1.8)}<b>${semPasto ? 'A análise não achou pasto neste imóvel' : 'Este imóvel ainda não tem análise de uso do solo'}</b>
        <span>${semPasto ? 'A análise de uso do solo não marcou pastagem nem campo nativo. Confira a análise no mapa.' : 'Os pastos e a área vêm da análise do imóvel no mapa. Faça a análise e volte aqui.'}</span>
        <span class="pc-vzb"><a class="pc-btn ${C.usos && C.usos.some((u) => u.pode) ? '' : 'is-primary'}" href="/sisgeo?imovel=${D.imovel}">${ic('mapa', 16, 2)}${semPasto ? 'Abrir a análise' : 'Fazer a análise'}</a>${C.usos && C.usos.some((u) => u.pode) ? `<button type="button" class="pc-btn is-primary" data-incluir>${ic('mais', 16, 2.2)}Incluir uso do solo</button>` : ''}</span></div></section></div>`;
      bindHead();
      root.querySelector('[data-incluir]')?.addEventListener('click', incluir);
      return;
    }
    const t = C.total, R = C.rebanho;
    const P = C.producoes, porProd = C.ocupa === 'producoes';
    const porTab = C.metodo === 'tab', TB = C.tabela;
    const nAl = C.pastos.length + (C.apoio || []).length;
    const tabs = porTab ? [['pastos', 'Áreas de alimento', nAl], ['tab', 'Produções', TB.linhas.length], ['calc', 'Como calculamos', 0]]
      : [['pastos', 'Áreas de alimento', nAl], ['reb', 'Rebanho', porProd ? P.linhas.length : R.cabecas], ['cabe', 'Quanto ainda cabe', 0], ['calc', 'Como calculamos', 0]];
    if (!tabs.some(([k]) => k === aba)) aba = porTab && aba !== 'pastos' ? 'tab' : 'pastos';
    const body = { pastos: tabPastos, reb: tabReb, cabe: tabCabe, calc: tabCalc, tab: tabTab }[aba] || tabPastos;
    const hero = porTab ? `<section class="pc-cd pc-hero" aria-label="Resumo">
        <div class="pc-hl"><span>Pela tabela da empresa, as produções ocupam</span><b>${nf(TB.ha, 1)} <small>ha</small></b><p>de ${nf(TB.area, 1)} ha de pasto${TB.apoio_ha > 0 ? ` <span class="pc-up">(${nf(TB.pasto, 1)} + ${nf(TB.apoio_ha, 1)} da lavoura)</span>` : ''} · ${nf(TB.pct)}% do pasto</p></div>
        <div class="pc-h3">
          <div class="${TB.falta > 0 ? 'w' : ''}"><span>Produções de ${esc(P.ano)}</span><b>${pl(TB.linhas.length, 'produção', 'produções')}</b><small>${TB.falta > 0 ? 'Faltam ' + nf(TB.falta, 1) + ' ha de pasto' : 'neste imóvel'}</small></div>
          <div class="${TB.falta > 0 ? 'w' : 'k'}"><span>Pasto livre</span><b>${nf(TB.livre, 1)} ha</b><small>${TB.falta > 0 ? 'O pasto não basta' : 'para outras produções'}</small></div>
          <div><span>Pasto</span><b>${nf(TB.pasto, 1)} ha</b><small>${TB.apoio_ha > 0 ? '+ ' + nf(TB.apoio_ha, 1) + ' ha da forragem de apoio' : 'da análise de uso do solo'}</small></div>
        </div></section>` : '';
    root.innerHTML = `<div class="pc-pg">${head}
      ${hero || `<section class="pc-cd pc-hero" aria-label="Resumo">
        <div class="pc-hl"><span>${t.apoio > 0 ? 'No ano, o imóvel sustenta' : 'No ano, o pasto sustenta'}</span><b>${nf(t.ano)} <small>UA</small></b><p>${t.apoio > 0 ? `${nf(t.pasto)} UA do pasto <span class="pc-up">+ ${nf(t.apoio)} UA da forragem de apoio</span>` : `${nf(t.uaha, 2)} UA/ha em ${nf(t.area, 1)} ha de pasto`}</p></div>
        <div class="pc-h3">
          <div class="${C.folga < 0 ? 'w' : ''}"><span>${porProd ? 'Produções de ' + P.ano : 'Rebanho do cadastro'}</span><b>${nf(C.ocupado)} UA</b><small>${C.folga < 0 ? 'Passa ' + nf(-C.folga) + ' UA da capacidade' : porProd ? pl(P.linhas.length, 'produção', 'produções') + ' neste imóvel' : 'Nenhuma produção de ' + P.ano}</small></div>
          <div class="${C.folga < 0 ? 'w' : 'k'}"><span>Ainda cabe</span><b>${nf(Math.max(0, C.folga))} UA</b><small>${C.folga < 0 ? 'O pasto está cheio' : 'sem passar da capacidade'}</small></div>
          <div><span>Pasto</span><b>${nf(t.area, 1)} ha</b><small>da análise de uso do solo</small></div>
        </div></section>`}
      <div class="pc-tabs" role="tablist">${tabs.map(([k, n, c]) => `<button type="button" role="tab" aria-selected="${aba === k}" class="${aba === k ? 'on' : ''}" data-aba="${k}">${n}${c > 0 ? `<i>${nf(c)}</i>` : ''}</button>`).join('')}</div>
      <div class="pc-tv">${body(C)}</div></div>`;
    bindHead();
    root.querySelectorAll('[data-aba]').forEach((b) => b.addEventListener('click', () => {
      aba = b.dataset.aba;
      const u = new URL(location.href); u.searchParams.set('aba', aba); history.replaceState(null, '', u);
      draw();
    }));
    root.querySelectorAll('[data-pasto]').forEach((b) => b.addEventListener('click', () => drawer(b.dataset.pasto)));
    root.querySelector('[data-incluir]')?.addEventListener('click', incluir);
    root.querySelectorAll('[data-mn]').forEach((b) => b.addEventListener('click', (e) => { e.stopPropagation(); menu(b); }));
    root.querySelectorAll('[data-apoio]').forEach((el) => {
      el.addEventListener('click', (e) => { if (!e.target.closest('[data-mn]')) incluir(); });
      el.addEventListener('keydown', (e) => { if ((e.key === 'Enter' || e.key === ' ') && e.target === el) { e.preventDefault(); incluir(); } });
    });
    root.querySelectorAll('[data-fase]').forEach((b) => b.addEventListener('click', () => { fase = +b.dataset.fase; draw(); }));
    root.querySelectorAll('[data-cen],[data-sis],[data-met]').forEach((b) => b.addEventListener('click', async () => {
      const dados = { cen: b.dataset.cen || C.ctx.cen, sis: b.dataset.sis || C.ctx.sis, met: b.dataset.met || C.metodo || 'for' };
      if (dados.cen === C.ctx.cen && dados.sis === C.ctx.sis && dados.met === (C.metodo || 'for')) return;
      afterSave(await post('calculo', { dados }));
    }));
    root.querySelector('[data-tetos]')?.addEventListener('click', tetos);
    root.querySelector('[data-clima]')?.addEventListener('click', async (e) => {
      const b = e.currentTarget;
      b.disabled = true; b.textContent = 'Buscando…';
      const r = await post('clima', {});
      if (!afterSave(r)) { b.disabled = false; b.textContent = 'Buscar a chuva'; }
    });
  };
  const bindHead = () => {
    root.querySelector('[data-laudo]')?.addEventListener('click', laudo);
    root.querySelector('[data-imovel]')?.addEventListener('change', (e) => {
      const u = new URL(location.href); u.searchParams.set('imovel', e.target.value); location.href = u.toString();
    });
    root.querySelector('[data-ano]')?.addEventListener('change', (e) => {
      const u = new URL(location.href); u.searchParams.set('ano', e.target.value); u.searchParams.set('imovel', D.imovel); location.href = u.toString();
    });
  };
  draw();
})();
