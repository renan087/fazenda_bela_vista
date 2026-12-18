/* SiSGeo · Painel dos clientes (página inicial): números, avisos e gráficos da assistência técnica.
   A situação das certidões vem da mesma regra da lista (SisgeoCertidoes.estado, via area_records.js). */
(() => {
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const fmt = (n, d = 2) => Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: d, maximumFractionDigits: d });
  const plural = (n, one, many) => `${n} ${n === 1 ? one : many}`;
  const MESES = ['jan', 'fev', 'mar', 'abr', 'mai', 'jun', 'jul', 'ago', 'set', 'out', 'nov', 'dez'];
  const MES_NOME = ['janeiro', 'fevereiro', 'março', 'abril', 'maio', 'junho', 'julho', 'agosto', 'setembro', 'outubro', 'novembro', 'dezembro'];
  const ARTIGO = { caf: 'o CAF', cnd_cpf: 'a CND Federal', emb: 'a consulta de embargos do IBAMA', ccir: 'o CCIR', cnd_itr: 'a certidão do ITR' };
  const COR = { falta: '#B42318', vence: '#D18A00', segue: '#1F7A3A', info: '#1F5FA8' };
  const ABAS = [['tudo', 'Tudo'], ['falta', 'Vencidos ou faltando'], ['vence', 'Vencem em 30 dias'], ['segue', 'Prontos para seguir']];
  const MAX_AVISOS = 8;
  const ui = { aba: 'tudo', mes: null, todos: false };

  const data = (s) => { const m = String(s || '').match(/(\d{2})\/(\d{2})\/(\d{4})/); return m ? new Date(+m[3], +m[2] - 1, +m[1], 23, 59, 59) : null; };
  const dias = (d) => Math.ceil((d - new Date()) / 864e5);
  const ddmm = (d) => `${String(d.getDate()).padStart(2, '0')}/${String(d.getMonth() + 1).padStart(2, '0')}`;
  const validade = (k, item) => data({ caf: item.caf && item.caf.data_validade, cnd_cpf: item.cnd_cpf && item.cnd_cpf.validade_data, cnd_itr: item.cnd_itr_doc && item.cnd_itr_doc.year_ref }[k]);
  const ID_DOC = { cnh: 'CNH', rg: 'RG', cin: 'CIN', passaporte: 'Passaporte' };

  function calcula(ctx) {
    const { data: d, situacao, propsOf } = ctx;
    const P = d.painel || {};
    const props = d.properties || [];
    const avisos = [];
    const docsLink = (c) => `/sisgeo/clientes/${c.id}/documentos`;
    d.clients.forEach((c) => {
      const s = situacao(c);
      if (!s.props.length) return; // sem imóvel ainda não cobra documento
      const um = (doc, im) => {
        if (doc.st !== 'falta' && doc.st !== 'vence') return;
        const val = validade(doc.k, im ? s.props.find((p) => p.id === doc.id) || {} : c);
        const nome = doc.nome;
        let tit;
        if (doc.st === 'vence') tit = val ? `${nome} vence em ${plural(Math.max(0, dias(val)), 'dia', 'dias')}` : `${nome} vence em breve`;
        else if (doc.editar) tit = 'Falta o CPF ou CNPJ do cliente';
        else if (doc.ruim) tit = `${nome}: ${String(doc.selo || '').toLowerCase()}`;
        else tit = `Falta ${ARTIGO[doc.k] || nome}`;
        const pdf = (doc.k === 'ccir' || doc.k === 'cnd_itr') && doc.st === 'falta' && !doc.ruim;
        avisos.push({ tipo: doc.st, tit, quem: [c.name, im].filter(Boolean).join(' · '), href: docsLink(c), acao: pdf ? 'Enviar PDF' : doc.editar ? 'Completar' : 'Atualizar', ordem: doc.st === 'falta' ? 0 : 1, dias: val ? dias(val) : 99 });
      };
      s.docs.forEach((doc) => um(doc));
      s.pend.forEach((doc) => um(doc, doc.im));
    });
    const vistos = new Set();
    props.forEach((p) => {
      (p.cessions || []).forEach((ce) => {
        if (vistos.has(ce.id) || ce.state !== 'vence') return;
        vistos.add(ce.id);
        const fim = data(ce.end);
        avisos.push({ tipo: 'vence', tit: `${ce.kind_label || 'Contrato'} termina ${fim ? `em ${plural(Math.max(0, dias(fim)), 'dia', 'dias')}` : 'em breve'}`, quem: [ce.lessee_name, p.name].filter(Boolean).join(' · '), href: `/sisgeo/clientes/${p.client_id || ce.lessee_id}/contratos`, acao: 'Ver contrato', ordem: 1, dias: fim ? dias(fim) : 99 });
      });
    });
    const avaliados = new Set(P.avaliados || []);
    const comLaudoAval = new Set((d.reports || []).filter((r) => r.kind === 'avaliacao' && r.property_id).map((r) => r.property_id));
    props.forEach((p) => {
      if (!p.client_id) return;
      const dono = (d.clients.find((c) => c.id === p.client_id) || {}).name || '';
      if (avaliados.has(p.id) && !comLaudoAval.has(p.id)) avisos.push({ tipo: 'segue', tit: 'Avaliação começada, falta emitir o laudo', quem: [dono, p.name].filter(Boolean).join(' · '), href: `/sisgeo/imoveis/${p.id}/avaliacao`, acao: 'Continuar', ordem: 2, dias: 0 });
      if (!p.has_geometry) avisos.push({ tipo: 'info', tit: 'Imóvel sem perímetro', quem: [dono, p.name].filter(Boolean).join(' · '), href: `/sisgeo/clientes/${p.client_id}/imoveis?imovel=${p.id}`, acao: 'Abrir', ordem: 3, dias: 0 });
    });
    avisos.sort((a, b) => a.ordem - b.ordem || a.dias - b.dias);

    // vencimentos dos próximos 90 dias (certidões, documento de identidade e contratos)
    const venc = [];
    const poe = (dt, txt) => { if (dt) { const n = dias(dt); if (n >= 0 && n <= 90) venc.push({ dt, n, txt }); } };
    d.clients.forEach((c) => {
      poe(validade('caf', c), `CAF · ${c.name}`);
      poe(validade('cnd_cpf', c), `CND Federal · ${c.name}`);
      poe(data(c.id_doc_expiry), `${ID_DOC[c.id_doc_type] || 'Documento'} · ${c.name}`);
    });
    props.forEach((p) => poe(validade('cnd_itr', p), `Certidão do ITR · ${p.name}`));
    vistos.clear();
    props.forEach((p) => (p.cessions || []).forEach((ce) => { if (!vistos.has(ce.id) && ce.in_force) { vistos.add(ce.id); poe(data(ce.end), `${ce.kind_label || 'Contrato'} · ${p.name}`); } }));
    venc.sort((a, b) => a.dt - b.dt);

    // contratos de cessão em vigor
    const ces = new Map();
    props.forEach((p) => (p.cessions || []).forEach((ce) => { if (ce.in_force) ces.set(ce.id, ce); }));
    const cesFim = [...ces.values()].filter((ce) => ce.state === 'vence').length;

    // laudos dos últimos 12 meses
    const hoje = new Date();
    const meses = Array.from({ length: 12 }, (_, i) => { const dt = new Date(hoje.getFullYear(), hoje.getMonth() - 11 + i, 1); return { y: dt.getFullYear(), m: dt.getMonth(), v: 0 }; });
    let noAno = 0;
    (d.reports || []).forEach((r) => {
      const dt = r.created_iso ? new Date(r.created_iso) : null;
      if (!dt || isNaN(dt)) return;
      if (dt.getFullYear() === hoje.getFullYear()) noAno += 1;
      const x = meses.find((mm) => mm.y === dt.getFullYear() && mm.m === dt.getMonth());
      if (x) x.v += 1;
    });

    // área por município
    const mun = new Map();
    props.forEach((p) => { const k = (p.location || '').trim() || 'Sem município'; mun.set(k, (mun.get(k) || 0) + (p.total_area_ha || p.area_ha || 0)); });
    let munL = [...mun.entries()].sort((a, b) => b[1] - a[1]);
    if (munL.length > 5) munL = [...munL.slice(0, 4), ['Outros', munL.slice(4).reduce((t, x) => t + x[1], 0)]];

    const area = props.reduce((t, p) => t + (p.total_area_ha || p.area_ha || 0), 0);
    const funil = [['Cadastrados', props.length], ['Com perímetro', props.filter((p) => p.has_geometry).length], ['Uso do solo analisado', props.filter((p) => p.analysis).length],
      ['Avaliados', props.filter((p) => avaliados.has(p.id)).length], ['Com laudo emitido', props.filter((p) => p.reports).length]];
    return { P, props, avisos, venc, ces: ces.size, cesFim, meses, noAno, munL, area, funil, hoje };
  }

  const tile = (rot, val, sub, cls, extra = '') => `<div class="pn-k${extra}"><small>${rot}</small><b class="ri-num">${esc(val)}</b><span class="${cls || ''}">${esc(sub)}</span></div>`;

  function render(el, ctx) {
    if (!el) return;
    const c = calcula(ctx);
    const d = ctx.data;
    const problemas = c.avisos.filter((a) => a.tipo === 'falta' || a.tipo === 'vence');
    const ruins = c.avisos.filter((a) => a.tipo === 'falta').length;
    const novos = (c.P.clientes_novos_mes || 0);
    const mesAtual = c.meses[11];
    const kpis = [
      tile('Clientes', d.clients.length, novos ? `+${novos} neste mês` : 'nenhum novo neste mês', novos ? 'is-ok' : ''),
      tile('Área atendida', `${fmt(c.area)} ha`, `em ${plural(c.props.length, 'imóvel', 'imóveis')}`),
      tile(`Laudos em ${c.hoje.getFullYear()}`, c.noAno, `${mesAtual.v} em ${MES_NOME[mesAtual.m]}`),
      tile('<i class="pn-dot" style="background:#B42318"></i>Documentos com problema', problemas.length, ruins ? `${plural(ruins, 'vencido ou faltando', 'vencidos ou faltando')}` : 'nenhum vencido', ruins ? 'is-err' : '', ruins ? ' is-alerta' : ''),
      tile('Contratos de cessão', `${c.ces} ${c.ces === 1 ? 'ativo' : 'ativos'}`, c.cesFim ? `${plural(c.cesFim, 'termina', 'terminam')} em breve` : 'nenhum perto do fim', c.cesFim ? 'is-warn' : ''),
    ].join('');

    // avisos
    const conta = { tudo: c.avisos.length, falta: ruins, vence: c.avisos.filter((a) => a.tipo === 'vence').length, segue: c.avisos.filter((a) => a.tipo === 'segue' || a.tipo === 'info').length };
    const daAba = c.avisos.filter((a) => ui.aba === 'tudo' || a.tipo === ui.aba || (ui.aba === 'segue' && a.tipo === 'info'));
    const mostra = ui.todos ? daAba : daAba.slice(0, MAX_AVISOS);
    const abas = ABAS.map(([k, t]) => `<button type="button" class="pn-tab" data-pn-aba="${k}" aria-pressed="${ui.aba === k}">${t}<i class="ri-num">${conta[k]}</i></button>`).join('');
    const lista = mostra.length ? mostra.map((a, i) => `<div class="pn-at" style="animation-delay:${Math.min(i, 10) * 30}ms"><i class="pn-dot" style="background:${COR[a.tipo]}"></i><span class="pn-at-t"><b>${esc(a.tit)}</b><small>${esc(a.quem)}</small></span><a class="ri-btn pn-at-b" href="${esc(a.href)}">${esc(a.acao)}</a></div>`).join('')
      : `<p class="pn-vazio">${ui.aba === 'tudo' ? 'Nada pendente. Documentos e contratos dos clientes estão em dia.' : 'Nada nesta aba. Toque em Tudo para ver os outros avisos.'}</p>`;
    const mais = daAba.length > MAX_AVISOS ? `<button type="button" class="pn-mais" data-pn-mais>${ui.todos ? 'Mostrar menos' : `Mostrar todos os ${daAba.length}`}</button>` : '';

    // funil
    const tot = c.funil[0][1] || 1;
    const funil = c.funil.map(([n, v], i) => `<div class="pn-fu"><div class="pn-fu-l"><span>${n}</span><b class="ri-num">${v} <small>de ${c.funil[0][1]}</small></b></div><div class="pn-tr"><i style="width:${(100 * v) / tot}%;animation-delay:${i * 60}ms${i === 4 ? ';background:#294127' : ''}"></i></div></div>`).join('');
    const semAval = c.funil[2][1] - c.funil[3][1];

    // laudos por mês
    if (ui.mes == null) ui.mes = 11;
    const max = Math.max(1, ...c.meses.map((m) => m.v));
    const sel = c.meses[ui.mes];
    const barras = c.meses.map((m, i) => `<button type="button" class="pn-bar${i === ui.mes ? ' is-on' : ''}" data-pn-mes="${i}" aria-pressed="${i === ui.mes}" aria-label="${MES_NOME[m.m]} de ${m.y}: ${plural(m.v, 'laudo', 'laudos')}"><small class="ri-num">${m.v || ''}</small><i style="height:${m.v ? Math.max(6, (m.v / max) * 140) : 3}px"></i><span>${MESES[m.m]}</span></button>`).join('');
    const mesTxt = `${MES_NOME[sel.m][0].toUpperCase()}${MES_NOME[sel.m].slice(1)} de ${sel.y}: ${plural(sel.v, 'laudo', 'laudos')}${ui.mes === 11 ? ' até agora' : ''}`;

    // uso do solo
    const uso = c.P.uso || {};
    let usoH;
    if (uso.grupos && uso.grupos.length) {
      let acc = 0;
      const arcos = uso.grupos.filter((g) => g.pct > 0).map((g) => { const a = `<circle cx="21" cy="21" r="15.915" fill="none" stroke="${g.cor}" stroke-width="7" stroke-dasharray="${g.pct} ${100 - g.pct}" stroke-dashoffset="${25 - acc}"/>`; acc += g.pct; return a; }).join('');
      const leg = uso.grupos.map((g) => `<div class="pn-leg"><i style="background:${g.cor}"></i>${esc(g.nome)}<b class="ri-num">${g.pct}%</b></div>`).join('');
      const poucos = (uso.pouca_reserva || []).map((id) => (c.props.find((p) => p.id === id) || {}).name).filter(Boolean);
      usoH = `<div class="pn-uso"><svg width="132" height="132" viewBox="0 0 42 42" role="img" aria-label="${esc(uso.grupos.map((g) => `${g.nome} ${g.pct}%`).join(', '))}">${arcos}</svg><div class="pn-legs">${leg}</div></div>`
        + (poucos.length ? `<p class="pn-nota is-warn">${plural(poucos.length, 'imóvel', 'imóveis')} com vegetação nativa abaixo de 20% da área: ${esc(poucos.join(', '))}.</p>` : '');
    } else {
      usoH = '<p class="pn-vazio">Analise o uso do solo de um imóvel para ver o resumo aqui.</p>';
    }

    // municípios, vencimentos e atividade
    const mmax = Math.max(1, ...c.munL.map((x) => x[1]));
    const mun = c.munL.length ? c.munL.map(([n, ha], i) => `<div class="pn-mu"><span title="${esc(n)}">${esc(n)}</span><div class="pn-tr"><i style="width:${(100 * ha) / mmax}%;animation-delay:${i * 60}ms"></i></div><b class="ri-num">${fmt(ha)} ha</b></div>`).join('') : '<p class="pn-vazio">Nenhum imóvel cadastrado.</p>';
    const fx = [[0, 30], [31, 60], [61, 90]].map(([a, b], i) => { const n = c.venc.filter((v) => v.n >= a && v.n <= b).length; return `<div class="pn-vf${i === 0 && n ? ' is-warn' : ''}"><b class="ri-num">${n}</b><small>${i ? `${a} a ${b} dias` : 'em 30 dias'}</small></div>`; }).join('');
    const vl = c.venc.slice(0, 4).map((v) => `<div class="pn-vl"><b class="ri-num">${ddmm(v.dt)}</b><span title="${esc(v.txt)}">${esc(v.txt)}</span></div>`).join('') || '<p class="pn-vazio">Nada vence nos próximos 90 dias.</p>';
    const COR_AT = { ok: '#1F7A3A', info: '#1F5FA8', marca: '#446A36' };
    const at = (c.P.atividade || []).map((a) => `<div class="pn-ac"><i class="pn-dot" style="background:${COR_AT[a.tipo] || '#446A36'}"></i><span><span class="pn-ac-t" title="${esc(a.texto)}">${esc(a.texto)}</span><small>${esc([a.quem, a.quando].filter(Boolean).join(' · '))}</small></span></div>`).join('') || '<p class="pn-vazio">Ainda não há atividade.</p>';

    // cartão sem dados não mostra gráfico em branco: vira faixa baixa, no fim (desenho aprovado no canvas UP7dH31… em 17/12/2026)
    const SV = (d) => `<svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${d}"/></svg>`;
    const faixa = (rot, tit, txt, d, bt) => `<div class="pn-fa"><span class="pn-fa-ic">${SV(d)}</span><span class="pn-fa-t"><em>${rot}</em><b>${tit}</b><small>${txt}</small></span>${bt ? `<a class="ri-btn pn-fa-b" href="${bt[1]}">${bt[0]}</a>` : ''}</div>`;
    const cards = [
      [c.meses.some((m) => m.v), `<section class="pn-cd" aria-labelledby="pn-lm-t"><div class="pn-h"><h2 id="pn-lm-t">Laudos emitidos por mês</h2><small class="pn-h-r" aria-live="polite">${esc(mesTxt)} · ${plural(c.noAno, 'laudo', 'laudos')} em ${c.hoje.getFullYear()}</small></div>
          <div class="pn-bars">${barras}</div></section>`, faixa('Laudos emitidos por mês', `Nenhum laudo emitido em ${c.hoje.getFullYear()}`, 'O gráfico aparece quando o primeiro laudo for salvo.', 'M4 20V10M10 20V4M16 20v-7M22 20H2', ['Nova análise', '/sisgeo?nova=1'])],
      [!!(uso.grupos && uso.grupos.length), `<section class="pn-cd" aria-labelledby="pn-us-t"><div class="pn-h"><h2 id="pn-us-t">Uso do solo dos imóveis</h2>${uso.imoveis ? `<small>${plural(uso.imoveis, 'analisado', 'analisados')}</small>` : ''}</div>${usoH}</section>`, faixa('Uso do solo dos imóveis', 'Nenhum imóvel analisado ainda', 'Analise o uso do solo de um imóvel para ver o resumo aqui.', 'M12 3c5 2 7 6 6 11-1 4-5 6-9 5-4-1-5-5-3-9 1-3 4-5 6-7zM8 18c2-4 5-7 9-9', ['Analisar imóvel', '/sisgeo?nova=1'])],
      [c.munL.length > 0, `<section class="pn-cd" aria-labelledby="pn-mu-t"><div class="pn-h"><h2 id="pn-mu-t">Área por município</h2></div><div class="pn-mus">${mun}</div></section>`, faixa('Área por município', 'Sem área cadastrada', 'Aparece quando um imóvel tiver perímetro.', 'M12 21s7-6 7-11a7 7 0 0 0-14 0c0 5 7 11 7 11zM12 12a2 2 0 1 0 0-4 2 2 0 0 0 0 4z')],
      [c.venc.length > 0, `<section class="pn-cd" aria-labelledby="pn-vc-t"><div class="pn-h"><h2 id="pn-vc-t">Vencimentos em 90 dias</h2></div><div class="pn-vfs">${fx}</div><div>${vl}</div></section>`, faixa('Vencimentos em 90 dias', 'Nada vence nos próximos 90 dias', 'Certidões e contratos com prazo aparecem aqui.', 'M4 6h16v14H4zM4 10h16M9 3v4M15 3v4')],
      [(c.P.atividade || []).length > 0, `<section class="pn-cd" aria-labelledby="pn-ac-t"><div class="pn-h"><h2 id="pn-ac-t">Atividade recente</h2></div><div>${at}</div></section>`, faixa('Atividade recente', 'Nenhuma atividade ainda', 'O que a equipe fizer nos clientes aparece aqui.', 'M12 8v5l3 2M12 21a9 9 0 1 0 0-18 9 9 0 0 0 0 18z')],
    ];
    const cheiosA = cards.slice(0, 2).filter((x) => x[0]).map((x) => x[1]);
    const cheiosB = cards.slice(2).filter((x) => x[0]).map((x) => x[1]);
    const vazios = cards.filter((x) => !x[0]).map((x) => x[2]);
    const outros = (cheiosA.length ? `<div class="${cheiosA.length > 1 ? 'pn-g2' : 'pn-g1'}">${cheiosA.join('')}</div>` : '')
      + (cheiosB.length ? `<div class="${cheiosB.length > 2 ? 'pn-g3' : cheiosB.length > 1 ? 'pn-g2 is-meio' : 'pn-g1'}">${cheiosB.join('')}</div>` : '')
      + (vazios.length ? `<div class="pn-vz">${vazios.join('')}</div>` : '');

    el.innerHTML = `<div class="pn-ks">${kpis}</div>
      <div class="pn-g2">
        <section class="pn-cd" aria-labelledby="pn-at-t"><div class="pn-h"><h2 id="pn-at-t">Precisa de atenção</h2><small>o que resolver primeiro</small></div>
          <div class="pn-abas" role="group" aria-label="Filtrar avisos">${abas}</div><div class="pn-ats">${lista}</div>${mais}</section>
        <section class="pn-cd" aria-labelledby="pn-fu-t"><div class="pn-h"><h2 id="pn-fu-t">Andamento dos imóveis</h2><small>do cadastro ao laudo</small></div>
          <div class="pn-fus">${funil}</div>${semAval > 0 ? `<p class="pn-nota">${plural(semAval, 'imóvel analisado ainda não tem', 'imóveis analisados ainda não têm')} avaliação.</p>` : ''}</section>
      </div>
      ${outros}`;
    if (!el.dataset.ligado) {
      el.dataset.ligado = '1';
      el.addEventListener('click', (e) => {
        const a = e.target.closest('[data-pn-aba]');
        if (a) { ui.aba = a.dataset.pnAba; ui.todos = false; parcial(el, ctx, '.pn-g2'); return; }
        const m = e.target.closest('[data-pn-mes]');
        if (m) { ui.mes = Number(m.dataset.pnMes); render(el, ctx); el.classList.add('is-parado'); return; }
        if (e.target.closest('[data-pn-mais]')) { ui.todos = !ui.todos; render(el, ctx); el.classList.add('is-parado'); }
      });
    }
    el.classList.remove('is-parado');
  }
  // trocar a aba ou o mês redesenha sem repetir a entrada dos cartões
  const parcial = (el, ctx) => { render(el, ctx); el.classList.add('is-parado'); };

  window.SisgeoPainel = { render };
})();
