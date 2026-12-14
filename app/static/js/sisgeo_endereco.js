/* SiSGeo · endereço que se preenche sozinho no cadastro de cliente: digita a rua ou o CEP, escolhe e informa o número.
   Tudo é opcional. Usado por sisgeo_imovel.js, que entrega as peças comuns em `S`. */
window.SisgeoEndereco = (() => {
  const P = {
    pin: '<path d="M12 21s7-6.2 7-11.5a7 7 0 0 0-14 0C5 14.8 12 21 12 21z"/><circle cx="12" cy="9.5" r="2.5"/>', x: '<path d="M6 6l12 12M18 6 6 18"/>', lupa: '<circle cx="10.5" cy="10.5" r="6.5"/><path d="m15.5 15.5 5 5"/>',
    lapis: '<path d="M4 20h4L19 9l-4-4L4 16z"/>', info: '<circle cx="12" cy="12" r="9"/><path d="M12 11v5M12 8v.01"/>',
  };
  const ic = (k, n = 20) => `<svg width="${n}" height="${n}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${P[k]}</svg>`;
  const limpo = (t) => String(t || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase();
  const soCep = (t) => /^[\d\s.-]+$/.test(t);
  const mCep = (t) => t.replace(/\D/g, '').slice(0, 8).replace(/^(\d{5})(\d)/, '$1-$2');
  const local = (i) => [i.city, i.state].filter(Boolean).join(', ');
  const unicos = (l) => [...new Set(l.filter(Boolean))];

  // Campo com o rótulo dentro, que sobe quando há texto.
  const campo = (rotulo, attrs, valor, S, classe = '') => `<label class="ge-c ${classe}"><input type="text" autocomplete="off" placeholder=" " value="${S.esc(valor || '')}" ${attrs}><span>${rotulo}</span></label>`;

  const pede = async (url, sinal) => {
    let res;
    try { res = await fetch(url, { credentials: 'same-origin', signal: sinal }); } catch (e) { if (e.name === 'AbortError') throw e; throw new Error('Sem conexão com a internet. Tente de novo ou digite à mão.'); }
    const out = await res.json().catch(() => ({}));
    if (!res.ok || !out.ok) throw new Error(out.message || 'A busca de endereços não respondeu agora. Tente de novo ou digite à mão.');
    return out;
  };
  // Só a última busca vale: a anterior é cancelada.
  const buscador = () => {
    let t; let ctl;
    return (url, espera, feito, falhou) => {
      clearTimeout(t); if (ctl) ctl.abort();
      if (!url) return;
      t = setTimeout(async () => {
        ctl = new AbortController();
        try { feito(await pede(url, ctl.signal)); } catch (e) { if (e.name !== 'AbortError') falhou(e.message); }
      }, espera);
    };
  };
  const url = (q, cidade, ampliar) => `/sisgeo/enderecos?q=${encodeURIComponent(q)}${cidade ? `&cidade=${encodeURIComponent(cidade)}` : ''}${ampliar ? '&ampliar=1' : ''}`;
  // Digitou a própria cidade ("Planalto" ou "Planalto, BA") ou um CEP: não é nome de rua.
  const ehRua = (q, i) => !!q && !soCep(q) && !limpo(local(i)).startsWith(limpo(q).replace(/\s*,\s*/g, ', '));

  const TIPOS = /^(rua|avenida|praca|travessa|rodovia|alameda|estrada|das?|dos?)$/;
  const destaca = (texto, q, S) => {
    const p = limpo(q).split(/[\s,]+/).find((w) => w.length > 2 && !TIPOS.test(w) && limpo(texto).includes(w));
    if (!p || limpo(texto).length !== texto.length) return S.esc(texto);
    const k = limpo(texto).indexOf(p);
    return `${S.esc(texto.slice(0, k))}<strong>${S.esc(texto.slice(k, k + p.length))}</strong>${S.esc(texto.slice(k + p.length))}`;
  };
  const linha = (o, i, on, S) => `<button type="button" class="ge-it${on ? ' is-on' : ''}" role="option" aria-selected="${on}" data-ge-i="${i}"><span class="ge-ci">${ic('pin')}</span><span class="ge-tx"><b>${o.titulo}</b><small>${S.esc(o.sub)}</small></span><span class="ge-cep">${o.cep ? S.esc(o.cep) : `<small>${S.esc(o.nota || '')}</small>`}</span></button>`;
  const espera = '<div class="ge-esp" aria-hidden="true"><i></i><div><i></i><i></i></div></div>'.repeat(2);

  const monta = (el, v, S, o = {}) => {
    const st = { modo: 'busca', item: null, k: -1, salvo: false, q: '', rq: '', fixa: false, cidade: o.cidade || '', lista: [], i: 0, n: '', sn: false, comp: '', ref: '', rua: '', bairro: '', cid: '', cep: '' };
    const antes = { rua: v.street || '', bairro: v.district || '', cid: local(v), cep: v.postal_code || '' };
    const busca = buscador();
    const $ = (s) => el.querySelector(s);
    if (v.street || v.city || v.postal_code || v.district) {
      Object.assign(st, { modo: v.street ? 'rua' : 'mao', salvo: true, ...antes, n: v.number === 'S/N' ? '' : v.number || '', sn: v.number === 'S/N', comp: v.complement || '', ref: v.reference || '' });
      st.item = { street: v.street || '', city: v.city || '', state: v.state || '', ranges: [{ cep: v.postal_code || '', district: v.district || '', from: 0, to: null, side: '' }] };
    } else Object.assign(st, { n: v.number || '', comp: v.complement || '', ref: v.reference || '' });
    if (!st.cidade) pede('/sisgeo/enderecos').then((r) => { st.cidade = st.cidade || local(r); if (st.modo === 'busca' && !st.q) dica(); }).catch(() => {});

    // Trecho da rua que vale para o número. null = ainda depende do número ou não há CEP para ele.
    const serve = (f, n) => n >= f.from && (f.to == null || n <= f.to) && (!f.side || (f.side === 'par') === (n % 2 === 0));
    const faixa = () => {
      const fs = st.item.ranges; const n = Number(String(st.n).replace(/\D/g, ''));
      if (fs.length < 2) return fs[0] || null;
      const certo = n && !st.sn ? fs.find((f) => serve(f, n)) : null;
      return certo || (st.k >= 0 ? fs[st.k] : null);
    };
    const bairroDe = (f) => { const b = f ? [f.district] : unicos(st.item.ranges.map((x) => x.district)); return b.length === 1 ? b[0] : ''; };

    // ---------------------------------------------------- escolhido
    const cartao = () => {
      const i = st.item; const f = faixa(); const varios = i.ranges.length > 1; const temN = !!st.n && !st.sn;
      const titulo = st.modo === 'mao' ? 'Endereço digitado por você' : i.street || local(i);
      const sub = st.modo === 'mao' ? 'Preencha só o que souber.' : i.street ? [bairroDe(f), local(i)].filter(Boolean).join(' · ') : 'CEP geral da cidade';
      const selo = !varios ? '' : f && temN && serve(f, Number(st.n)) ? `<span class="ge-selo">certo para o número ${S.esc(st.n)}</span>` : '';
      const cep = f && f.cep ? `<span>CEP</span><span class="ge-vira">${S.esc(f.cep)}</span>${selo}` : varios ? `<span class="ge-selo is-info">${temN ? 'Não achamos o CEP deste número' : st.sn ? 'O CEP desta rua depende do número' : 'O CEP aparece com o número'}</span>` : '';
      const html = `<span class="ge-pino">${ic('pin', 24)}</span><div class="ge-end-t"><b>${S.esc(titulo)}</b><p>${S.esc(sub)}</p>${st.modo !== 'mao' && cep ? `<div class="ge-cepl" aria-live="polite">${cep}</div>` : ''}</div><button type="button" class="ge-troca" data-ge-troca>Trocar</button>`;
      const box = $('[data-ge-end]');
      if (!box.innerHTML) { box.innerHTML = html; return; }
      const novo = document.createElement('div'); novo.innerHTML = html;
      ['.ge-end-t'].forEach((s) => { const a = box.querySelector(s); const b = novo.querySelector(s); if (a.innerHTML !== b.innerHTML) a.innerHTML = b.innerHTML; });
    };
    const escolhido = (foco) => {
      const livre = st.modo !== 'rua'; const mao = st.modo === 'mao';
      el.innerHTML = `<div class="ge-end" data-ge-end></div>
        ${st.modo === 'cidade' ? `<div class="ge-aviso ge-entra">${ic('info')}<span>Este CEP é geral, não de uma rua só. Complete a rua ou o nome da fazenda.</span></div>` : ''}
        ${livre ? `<div class="ge-g2 ge-entra">${campo('Rua, estrada ou fazenda', 'data-ge-f="rua" maxlength="180"', st.rua, S)}${campo('Bairro ou comunidade', 'data-ge-f="bairro" maxlength="120"', st.bairro, S)}</div>` : ''}
        ${mao ? `<div class="ge-g2 ge-entra">${campo('Cidade e estado', 'data-ge-f="cid" maxlength="124"', st.cid, S)}${campo('CEP (se souber)', 'data-ge-f="cep" inputmode="numeric" maxlength="9"', st.cep, S)}</div>` : ''}
        <div class="ge-g3 ge-entra">${campo('Número', `data-ge-f="n" inputmode="numeric" maxlength="10"${st.sn ? ' disabled' : ''}`, st.sn ? 'S/N' : st.n, S)}${campo('Complemento', 'data-ge-f="comp" maxlength="120"', st.comp, S)}</div>
        <div class="ge-entra is-2">${campo('Ponto de referência', 'data-ge-f="ref" maxlength="180"', st.ref, S)}</div>
        <label class="ge-sn ge-entra is-2"><span class="dt-chk"><input type="checkbox" class="dt-check" data-ge-sn${st.sn ? ' checked' : ''}></span>Endereço sem número</label>`;
      cartao();
      if (!foco) return;
      const alvo = $(`[data-ge-f="${livre && !st.rua ? 'rua' : 'n'}"]`);
      if (alvo) alvo.focus({ preventScroll: true });
      el.parentElement.scrollIntoView({ block: 'nearest', behavior: S.reduce ? 'auto' : 'smooth' });
    };
    const usa = (item, k = -1) => {
      busca('');
      Object.assign(st, { modo: item.street ? 'rua' : 'cidade', item, k, salvo: false, cidade: local(item) || st.cidade, sn: false });
      if (!item.street) {
        const q = st.rq || st.q.trim(); // "Fazenda Boa Esperança" numa cidade de CEP único já entra no campo da rua
        st.rua = ehRua(q, item) ? q : ''; st.bairro = '';
      }
      escolhido(true);
    };
    // Endereço já salvo: os trechos da rua são buscados quando o número muda, para o CEP acompanhar.
    const acompanha = async () => {
      if (!st.salvo || st.modo !== 'rua' || !st.item.city || !st.item.state) return;
      st.salvo = false;
      const it = st.item; const cep = it.ranges[0].cep;
      try {
        const r = await pede(url(it.street, local(it)));
        const igual = r.items.find((x) => limpo(x.street) === limpo(it.street) && x.ranges.some((f) => f.cep === cep));
        if (igual && igual.ranges.length > 1 && st.item === it) { st.item = igual; st.k = igual.ranges.findIndex((f) => f.cep === cep); if (st.modo === 'rua') cartao(); }
      } catch { /* sem resposta, fica o CEP que já estava salvo */ }
    };

    // ---------------------------------------------------- busca
    const dica = (onde) => { const d = $('[data-ge-dica]'); if (d) d.innerHTML = st.cidade ? `Buscando em ${S.esc(onde || st.cidade)}${st.fixa || onde ? '' : ' e no resto do Brasil'} <button type="button" class="ge-lk" data-ge-cidade>Trocar cidade</button>` : 'Busca no Brasil inteiro, pela rua ou pelo CEP.'; };
    const opcoes = () => st.lista.map((x) => {
      if (!x.street && x.ranges.length && ehRua(st.rq, x)) return { titulo: S.esc(st.rq), sub: `${local(x)} · CEP geral da cidade`, cep: x.ranges[0].cep };
      if (!x.street) return { titulo: destaca(local(x), st.q, S), sub: x.ranges.length ? 'CEP geral da cidade' : 'Ver endereços desta cidade', cep: x.ranges.length ? x.ranges[0].cep : '' };
      const bs = unicos(x.ranges.map((f) => f.district));
      return { titulo: destaca(x.street, st.q, S), sub: [bs.length > 2 ? `${bs[0]} e outros bairros` : bs.join(' e '), local(x)].filter(Boolean).join(' · '), cep: x.ranges.length > 1 ? '' : x.ranges[0].cep, nota: 'CEP pelo número' };
    });
    const mostra = (miolo) => {
      const s = $('[data-ge-sug]'); const abrindo = s.hidden && !!miolo;
      s.hidden = !miolo; $('[data-ge-q]').setAttribute('aria-expanded', String(!!miolo));
      s.innerHTML = miolo ? `${miolo}${soCep(st.q) ? '' : `<button type="button" class="ge-mao" data-ge-cidade>${ic('pin', 17)}Fica em outra cidade? Escolher a cidade</button>`}<button type="button" class="ge-mao" data-ge-mao>${ic('lapis', 17)}Não está na lista? Digitar à mão</button>` : '';
      if (abrindo) s.scrollIntoView({ block: 'nearest', behavior: S.reduce ? 'auto' : 'smooth' });
    };
    const nada = (t, d) => `<div class="ge-nada" role="status"><b>${t}</b>${d}</div>`;
    const lista = () => mostra(`<div role="listbox" id="ge-lista" aria-label="Endereços encontrados">${opcoes().map((x, i) => linha(x, i, i === st.i, S)).join('')}</div>`);
    const chegou = (r) => {
      if (st.modo !== 'busca') return;
      st.lista = r.items; st.i = 0; st.rq = r.typed || '';
      if (r.number) { st.n = r.number; st.sn = false; }
      if (soCep(st.q) && r.items.length === 1) { usa(r.items[0], r.items[0].ranges.length > 1 ? 0 : -1); return; }
      if (r.city && !soCep(st.q)) dica(local(r) === st.cidade ? '' : local(r));
      if (r.items.length) lista();
      else if (soCep(st.q)) mostra(nada('CEP não encontrado', 'Confira os números ou busque pelo nome da rua.'));
      else if (r.need_city) mostra(nada('Em qual cidade fica?', 'Escreva a cidade depois da rua. Ex.: Rua Bolívia, Vitória da Conquista.'));
      else mostra(nada('Nada parecido ainda', `Continue digitando ou escreva outra cidade depois da rua.`));
    };
    const digitou = () => {
      const inp = $('[data-ge-q]');
      if (soCep(inp.value)) inp.value = mCep(inp.value);
      st.q = inp.value; st.rq = ''; st.n = ''; $('[data-ge-limpa]').hidden = !st.q;
      const t = st.q.trim(); const num = t.replace(/\D/g, '');
      if (soCep(t) ? num.length < 8 : t.length < 3) { busca(''); st.lista = []; mostra(''); dica(); return; }
      if (!st.lista.length) mostra(espera);
      busca(url(t, st.cidade, !st.fixa), soCep(t) ? 0 : 320, chegou, (m) => { st.lista = []; mostra(nada('A busca falhou', S.esc(m))); });
    };
    const escolhe = async (i) => {
      const x = st.lista[i];
      if (!x) return;
      if (x.street || x.ranges.length) { usa(x); return; }
      const b = $(`[data-ge-i="${i}"] small`); if (b) b.textContent = 'Abrindo…';
      let cep = '';
      try { cep = (await pede(`/sisgeo/enderecos/cep-da-cidade?cidade=${encodeURIComponent(local(x))}`)).cep; } catch { /* segue pela busca de ruas */ }
      if (st.modo !== 'busca' || st.lista[i] !== x) return;
      st.cidade = local(x); st.fixa = true;
      if (cep) { usa({ ...x, ranges: [{ cep, district: '', from: 0, to: null, side: '' }] }); return; }
      st.q = ''; st.lista = []; procurar(); $('[data-ge-q]').focus();
    };
    const procurar = () => {
      st.modo = 'busca'; st.item = null; st.lista = [];
      el.innerHTML = `<div class="ge-c is-pin"><input type="text" data-ge-q autocomplete="off" placeholder=" " maxlength="160" aria-label="Endereço ou CEP" role="combobox" aria-autocomplete="list" aria-expanded="false" aria-controls="ge-lista" value="${S.esc(st.q)}"><span aria-hidden="true">Endereço ou CEP</span><i>${ic('pin', 22)}</i><button type="button" class="ge-limpa" data-ge-limpa aria-label="Limpar a busca"${st.q ? '' : ' hidden'}>${ic('x', 18)}</button></div>
        <div class="ge-sug" data-ge-sug hidden></div>
        <div class="ge-baixo"><span data-ge-dica></span><button type="button" class="ge-lk" data-ge-consulta>Não sei o CEP</button></div>`;
      dica();
    };

    // ---------------------------------------------------- não sei o CEP
    const consulta = (trocar) => {
      const q0 = soCep(st.q) ? '' : st.rq ? [st.rq, st.n].filter(Boolean).join(' ') : st.q; let cid = trocar ? '' : st.cidade; let itens = []; let vendo = 'ruas'; const b1 = buscador();
      S.abreGaveta({
        titulo: trocar ? 'Trocar a cidade' : 'Encontrar o CEP', sub: trocar ? 'Escolha a cidade e depois a rua.' : 'Um pedaço do nome da rua já basta.', centro: true, classe: 'ge-m is-cons', semRodape: true,
        corpo: `${campo('Cidade e estado', 'data-ge-cid maxlength="124"', cid, S)}
          <div class="ge-c is-pin"><input type="text" data-ge-cq autocomplete="off" placeholder=" " maxlength="120" aria-label="Parte do endereço" value="${S.esc(q0)}"><span aria-hidden="true">Parte do endereço</span><i>${ic('lupa', 22)}</i></div>
          <p class="ge-conta" data-ge-conta role="status"></p><div class="ge-sug is-cons" data-ge-res hidden></div><p class="ge-fonte">Ruas e CEPs: IBGE e CEP Aberto.</p>`,
        pronto: (g) => {
          const c = g.corpo.querySelector('[data-ge-cid]'); const q = g.corpo.querySelector('[data-ge-cq]'); const conta = g.corpo.querySelector('[data-ge-conta]'); const res = g.corpo.querySelector('[data-ge-res]');
          const pinta = (linhas, texto) => { res.hidden = !linhas.length; res.innerHTML = `<div role="listbox" aria-label="Resultados">${linhas.map((x, i) => linha(x, i, false, S)).join('')}</div>`; conta.textContent = texto; };
          const carrega = () => { res.hidden = false; res.innerHTML = espera; conta.textContent = 'Buscando…'; };
          const falhou = (m) => { itens = []; pinta([], m); };
          const ruas = (ms) => {
            vendo = 'ruas';
            const t = q.value.trim();
            if (!cid) { b1(''); itens = []; pinta([], c.value.trim() ? 'Escolha a cidade na lista.' : 'Comece pela cidade.'); return; }
            if (t.length < 3) { b1(''); itens = []; pinta([], 'Os resultados aparecem enquanto você digita.'); return; }
            if (!itens.length) carrega();
            b1(url(t, cid), ms, (r) => {
              itens = r.items.filter((x) => x.ranges.length).flatMap((x) => x.ranges.map((f, k) => ({ x, k: x.ranges.length > 1 ? k : -1, f, n: r.number, rq: r.typed })));
              const total = itens.length;
              pinta(itens.map(({ x, f }) => ({ titulo: !x.street && ehRua(t, x) ? S.esc(t) : destaca(x.street || local(x), t, S), sub: x.street ? [f.label, f.district, local(x) === cid ? '' : local(x)].filter(Boolean).join(' · ') || local(x) : ehRua(t, x) ? `${local(x)} · CEP geral da cidade` : 'CEP geral da cidade', cep: f.cep })), total ? `${total} ${total === 1 ? 'resultado' : 'resultados'}. Toque no seu endereço.` : 'Nada com esse nome nessa cidade. Confira a cidade ou tente outra palavra.');
            }, falhou);
          };
          const cidades = () => {
            vendo = 'cidades'; cid = ''; itens = [];
            const t = c.value.trim();
            if (t.length < 3) { b1(''); pinta([], 'Comece pela cidade.'); return; }
            b1(`/sisgeo/enderecos/cidades?q=${encodeURIComponent(t)}`, 180, (r) => { itens = r.items; pinta(itens.map((x) => ({ titulo: destaca(local(x), t, S), sub: 'Escolher esta cidade' })), itens.length ? 'Escolha a cidade.' : 'Nenhuma cidade com esse nome.'); }, falhou);
          };
          const toca = (i) => {
            if (!itens[i]) return;
            if (vendo === 'cidades') { cid = local(itens[i]); c.value = cid; itens = []; st.cidade = cid; st.fixa = true; if (st.modo === 'busca') dica(); q.focus(); ruas(0); return; }
            const { x, k, n, rq } = itens[i];
            st.q = q.value; st.rq = rq || ''; st.n = n || ''; g.fecha(true); usa(x, k);
          };
          c.addEventListener('input', cidades); q.addEventListener('input', () => ruas(320));
          [c, q].forEach((x) => x.addEventListener('keydown', (e) => { if (e.key === 'Enter') { e.preventDefault(); toca(0); } }));
          res.addEventListener('click', (e) => { const b = e.target.closest('[data-ge-i]'); if (b) toca(Number(b.dataset.geI)); });
          ruas(0);
          setTimeout(() => { if (!g.fechada) (cid ? q : c).focus({ preventScroll: true }); }, S.reduce ? 30 : 300);
        },
        aoEnviar: () => false,
      });
    };

    // ---------------------------------------------------- toques
    el.addEventListener('click', (e) => {
      const b = e.target.closest('button'); if (!b) return;
      if ('geI' in b.dataset) escolhe(Number(b.dataset.geI));
      else if ('geLimpa' in b.dataset) { st.q = ''; st.n = ''; busca(''); procurar(); $('[data-ge-q]').focus(); }
      else if ('geTroca' in b.dataset) { Object.assign(st, { q: '', n: '', sn: false, comp: '', ref: '', rua: '', bairro: '', cep: '' }); procurar(); $('[data-ge-q]').focus({ preventScroll: true }); }
      else if ('geMao' in b.dataset) {
        busca('');
        Object.assign(st, { modo: 'mao', item: { street: '', city: '', state: '', ranges: [] }, rua: soCep(st.q) ? antes.rua : st.q.trim(), cep: soCep(st.q) ? st.q : '', cid: st.cidade, bairro: '' });
        escolhido(true);
      } else if ('geConsulta' in b.dataset) consulta(); else if ('geCidade' in b.dataset) consulta(true);
    });
    el.addEventListener('input', (e) => {
      const i = e.target;
      if ('geQ' in i.dataset) { digitou(); return; }
      if (!i.dataset.geF) return;
      if (i.dataset.geF === 'cep') i.value = mCep(i.value);
      st[i.dataset.geF] = i.value.trim();
      if (i.dataset.geF === 'n') { cartao(); acompanha(); }
    });
    // No celular o teclado cobre metade da tela: a busca sobe para a lista caber.
    el.addEventListener('focusin', (e) => {
      if (!('geQ' in e.target.dataset) || !matchMedia('(max-width: 639px)').matches) return;
      setTimeout(() => e.target.scrollIntoView({ block: 'start', behavior: S.reduce ? 'auto' : 'smooth' }), 280);
    });
    el.addEventListener('change', (e) => {
      if (!('geSn' in e.target.dataset)) return;
      st.sn = e.target.checked; st.n = '';
      const n = $('[data-ge-f="n"]'); n.disabled = st.sn; n.value = st.sn ? 'S/N' : '';
      cartao(); if (!st.sn) n.focus();
    });
    el.addEventListener('keydown', (e) => {
      if (!('geQ' in e.target.dataset)) return;
      if (e.key === 'Enter') { e.preventDefault(); escolhe(st.i); return; }
      if ((e.key !== 'ArrowDown' && e.key !== 'ArrowUp') || !st.lista.length) return;
      e.preventDefault();
      st.i = (st.i + (e.key === 'ArrowDown' ? 1 : st.lista.length - 1)) % st.lista.length;
      el.querySelectorAll('[data-ge-i]').forEach((b, i) => { b.classList.toggle('is-on', i === st.i); b.setAttribute('aria-selected', String(i === st.i)); if (i === st.i) b.scrollIntoView({ block: 'nearest' }); });
    });
    if (st.modo === 'busca') procurar(); else escolhido(false);

    return {
      // Mensagem quando a pessoa digitou e não escolheu: sem isso o endereço se perderia calado.
      falta: () => (st.modo === 'busca' && st.q.trim() ? 'Escolha o endereço na lista, digite à mão ou apague a busca.' : ''),
      foca: () => { const q = $('[data-ge-q]'); if (q) q.focus(); },
      valor() {
        const vazio = { postal_code: '', street: '', number: '', complement: '', district: '', city: '', state: '', reference: '' };
        if (st.modo === 'busca') return vazio;
        const resto = { number: st.sn ? 'S/N' : st.n, complement: st.comp, reference: st.ref };
        if (st.modo === 'mao') { const l = S.separaLocal(st.cid); return { ...vazio, ...resto, street: st.rua, district: st.bairro, city: l.municipio, state: l.uf, postal_code: st.cep }; }
        const f = faixa();
        return { ...vazio, ...resto, street: st.item.street || st.rua, district: st.item.street ? bairroDe(f) : st.bairro, city: st.item.city, state: st.item.state, postal_code: f ? f.cep : '' };
      },
    };
  };
  return { monta, campo };
})();
