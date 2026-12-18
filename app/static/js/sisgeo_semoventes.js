/* SiSGeo · relação de semoventes do cliente: lista por imóvel, janelas e emissão do PDF (prefixo smv-).
   Todo número vem pronto do servidor; a página só desenha e manda o que a pessoa conferiu. */
(() => {
  const raiz = document.querySelector('[data-smv]');
  if (!raiz) return;
  const pg = raiz.querySelector('[data-smv-pg]');
  const csrf = raiz.dataset.csrf;
  let D = JSON.parse(document.getElementById('smv-data').textContent);
  const OP = JSON.parse(document.getElementById('smv-opcoes').textContent);
  const base = `/sisgeo/clientes/${D.client.id}/semoventes`;
  const reduz = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const MAX = 10 * 1024 * 1024;

  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const num = (v) => String(v || '').replace(/\D+/g, '');
  const chave = (v) => String(v || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase().trim();
  const it = (n) => Number(n || 0).toLocaleString('pt-BR');
  const val = (n) => Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const rs = (n) => `R$ ${val(n)}`;
  const pl = (n, um, mais) => `${it(n)} ${Number(n) === 1 ? um : mais}`;
  const lista = (a) => (a.length < 2 ? a.join('') : `${a.slice(0, -1).join(', ')} e ${a[a.length - 1]}`);
  const P = {
    mais: 'M12 5v14M5 12h14', doc: 'M14 3H6v18h12V7zM14 3v4h4M9 12h6M9 16h6', lapis: 'm4 20 4-1L19 8l-3-3L5 16zM14 7l3 3', lixo: 'M4 7h16M9 7V4h6v3M6 7l1 13h10l1-13M10 11v5M14 11v5',
    gira: 'M20 11a8 8 0 1 0-2.3 6.3M20 5v6h-6', vai: 'm9 6 6 6-6 6', baixo: 'm6 9 6 6 6-6', x: 'M6 6l12 12M18 6 6 18', ok: 'm5 12.5 4.5 4.5L19 7.5', alerta: 'M12 10v4M12 17h.01M12 4 2.8 20h18.4z', sobe: 'M12 16V4M7 9l5-5 5 5M4 20h16', desce: 'M12 4v12M7 11l5 5 5-5M4 20h16',
    dedo: 'M3 17c3-6 5-9 7-9s-1 7 1.500 7S15 9 17 9s1 5 4 5', fone: 'M7 3h10v18H7zM11 18h2', foto: 'M4 8h3l2-3h6l2 3h3v11H4zM12 16a3 3 0 1 0 0-6 3 3 0 0 0 0 6', zap: 'M4 20l1.200-4A8 8 0 1 1 8.200 18.900zM9 9c0 3 3 6 6 6', volta: 'M15 6l-6 6 6 6',
    copia: 'M9 9h12v12H9zM5 15H3V3h12v2', dinheiro: 'M12 3a9 9 0 1 0 0 18 9 9 0 0 0 0-18M14.8 9.2c-.5-1-1.5-1.5-2.8-1.5-1.6 0-2.8.8-2.8 2.1 0 3 5.7 1.4 5.7 4.4 0 1.3-1.2 2.1-2.9 2.1-1.4 0-2.5-.6-3-1.7M12 6v12',
    casa: 'M3 10.5 12 3l9 7.5V21H3zM9 21v-6h6v6', boi: 'M6 8C4 8 3 6.5 3 5c2 0 3.500.500 4.500 2h9C17.500 5.500 19 5 21 5c0 1.500-1 3-3 3M7 8c0 5 1 8 2 10 .6 1.300 1.700 2 3 2s2.400-.7 3-2c1-2 2-5 2-10M10 16.500h.01M14 16.500h.01M9.500 11h.01M14.500 11h.01',
  };
  const ic = (k, s = 18, w = 1.8) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  const SF = OP.sisfarm || []; // fazendas do SiSFarm da empresa, para trazer o rebanho
  const grupos = () => D.places.flatMap((p) => p.groups);
  const acha = (id) => grupos().find((g) => g.id === Number(id));
  const nomeGrupo = (g) => `${it(g.quantity)} ${g.category.toLowerCase()}`;
  const idade = (g) => (g.age_months == null ? '' : pl(g.age_months, 'mês', 'meses'));
  const divida = { nao: 'Não tem', interno: 'Neste banco', externo: 'Outro credor' };
  const decl = () => (D.agency === 'ADAB' ? 'Declaração da ADAB' : 'Declaração do rebanho');
  // diferença entre a relação e o que foi declarado no órgão
  const confere = (p) => {
    const d = p.declaration;
    if (!d || d.animals == null) return { t: 'Não informada', c: 'is-n', n: 0 };
    const n = d.animals - p.animals;
    return n ? { t: `${it(Math.abs(n))} ${n > 0 ? 'a mais' : 'a menos'}`, c: 'is-w', n } : { t: 'Confere', c: '', n };
  };
  const diferencas = () => D.places.filter((p) => confere(p).n).map((p) => `${p.name}: ${confere(p).t} na ${D.agency}`);

  // ------------------------------------------------------------ avisos e envio
  const aviso = raiz.querySelector('[data-smv-toast]');
  let avisoT;
  const avisa = (t) => { aviso.textContent = t; aviso.classList.add('is-on'); clearTimeout(avisoT); avisoT = setTimeout(() => aviso.classList.remove('is-on'), 3200); };
  const envia = async (caminho, dados, arquivos = {}) => {
    const corpo = new FormData();
    corpo.append('csrf_token', csrf);
    if (dados) corpo.append('dados', JSON.stringify(dados));
    Object.entries(arquivos).forEach(([k, f]) => f && corpo.append(k, f));
    let r;
    try { r = await fetch(base + caminho, { method: 'POST', body: corpo, headers: { Accept: 'application/json' } }); } catch { throw new Error('Sem conexão agora. Confira a internet e tente de novo.'); }
    let j = null;
    try { j = await r.json(); } catch { /* sem corpo */ }
    if (!r.ok || !j || !j.ok) throw new Error((j && j.message) || 'Não consegui salvar agora. Atualize a página e tente de novo.');
    return j;
  };
  const marcaImg = () => (D.brand.version ? `<img src="${base}/marca?v=${D.brand.version}" alt="Desenho da marca a ferro">` : '');

  const CEL = () => matchMedia('(max-width: 639px)').matches;
  // ------------------------------------------------------------ página
  let verTodas = false;
  function resumo() {
    const t = D.totals;
    const pct = (v) => (t.total ? (v / t.total) * 100 : 0);
    const livre = Math.round(pct(t.free));
    const fora = t.has_blocked ? 'Fora da garantia' : 'De outro dono';
    const sexo = [t.females && pl(t.females, 'fêmea', 'fêmeas'), t.males && pl(t.males, 'macho', 'machos'), t.other_sex && pl(t.other_sex, 'outro', 'outros')].filter(Boolean).map((x) => x.replace(' ', '\u00a0')).join(' · ');
    const lg = t.total >= 1e6 ? ' is-lg' : '';
    const fatia = (n, v) => `<i class="no-dark is-${n}" style="width:${pct(v).toFixed(2)}%"${v > 0.004 ? '' : ' data-z'}></i>`;
    const item = (n, r, v) => (v > 0.004 ? `<li><i class="no-dark is-${n}"></i>${r}<b>${rs(v)}</b></li>` : '');
    return `<section class="smv-cd smv-rz" aria-label="Resumo da relação">
      <div class="smv-rz-c"><span class="smv-rz-i">${ic('boi', 22, 1.7)}</span><div><p class="smv-rz-l">Animais</p><p class="smv-rz-v">${it(t.animals)}</p><p class="smv-rz-s">${sexo}</p></div></div>
      <div class="smv-rz-c"><span class="smv-rz-i">${ic('dinheiro', 22, 1.7)}</span><div><p class="smv-rz-l">Valor total</p><p class="smv-rz-v${lg}"><small>R$</small>${val(t.total)}</p><p class="smv-rz-s">${rs(t.average)} em média</p></div></div>
      <div class="smv-rz-g"><div class="smv-rz-t"><p class="smv-rz-l">Livre para garantia</p><p class="smv-rz-p">${livre}% do total</p></div><p class="smv-rz-v"><small>R$</small>${val(t.free)}</p>
        <div class="smv-bar" role="img" aria-label="${livre}% livre, ${Math.round(pct(t.owed))}% preso a dívida, ${Math.round(pct(t.outside))}% ${fora.toLowerCase()}">${fatia(1, t.free)}${fatia(2, t.owed)}${fatia(3, t.outside)}</div>
        <ul class="smv-lg">${item(2, 'Preso a dívida', t.owed)}${item(3, fora, t.outside)}${t.owed || t.outside > 0.004 ? '' : '<li>Nenhum animal com dívida ou outro dono</li>'}</ul></div></section>`;
  }
  const falta = (v) => v ? esc(v) : '<span class="is-no">Falta</span>';
  const linha = (g, novo) => `<tr data-smv-corrige="${g.id}"${g.id === novo ? ' class="is-novo"' : ''}><th scope="row"><b>${esc(g.category)}</b><small>${esc([g.species === 'Bovino' ? '' : g.species, g.breed, g.color.toLowerCase()].filter(Boolean).join(' · '))}</small></th>
    <td>${falta(idade(g))}</td><td>${falta(g.purpose)}<small>${esc(g.blood)}</small></td><td>${g.share}%<small title="${esc(g.partner_name)}">${g.partner_name ? `com ${esc(g.partner_name)}` : ''}</small></td><td>${g.lien === 'nao' ? divida.nao : `<span class="smv-pi is-w">${divida[g.lien]}</span>`}</td>
    <td class="n">${it(g.quantity)}</td><td class="n">${rs(g.unit_value)}</td><td class="n"><b>${rs(g.total)}</b></td>
    <td><div><button type="button" class="smv-bt" data-smv-corrige="${g.id}" aria-label="Corrigir ${esc(g.category)}" title="Corrigir">${ic('lapis', 16)}</button><button type="button" class="smv-bt is-lixo" data-smv-exclui="${g.id}" aria-label="Excluir ${esc(g.category)}" title="Excluir">${ic('lixo', 17)}</button></div></td></tr>`;
  const cartao = (g, novo) => `<button type="button" class="smv-ca${g.id === novo ? ' is-novo' : ''}" data-smv-corrige="${g.id}"><i class="smv-ca-l no-dark" aria-hidden="true">${esc((g.category || '?')[0].toUpperCase())}</i><span><b>${esc(nomeGrupo(g))}</b><small>${esc([g.breed || g.species, idade(g)].filter(Boolean).join(' · '))}</small>${g.lien === 'nao' ? '' : '<span class="smv-pi is-w">Preso a dívida</span>'}${g.share < 100 ? `<span class="smv-pi is-w">${g.share}% do produtor</span>` : ''}</span><strong>${rs(g.total)}</strong>${ic('vai', 16, 2)}</button>`;
  const col = (t, w, n) => `<th scope="col" style="width:${w}%"${n ? ' class="n"' : ''}>${t}</th>`;
  const imovel = (p, i, novo) => `<section class="smv-cd smv-im" aria-label="${esc(p.name)}"><div class="smv-im-h"><div><h2>${esc(p.name)}</h2><p>${esc(p.detail || 'Imóvel fora do cadastro')}</p></div>
    <button type="button" class="smv-ln" data-smv-add="${i}">${ic('mais', 15, 2.2)}Adicionar aqui</button><button type="button" class="smv-bt is-cel" data-smv-add="${i}" aria-label="Adicionar animais em ${esc(p.name)}">${ic('mais', 20, 2)}</button></div>
    <table class="smv-t"><thead><tr>${col('Categoria', 14.5)}${col('Idade', 9)}${col('Finalidade', 10.5)}${col('Parte do produtor', 13)}${col('Dívida', 11.5)}${col('Qtde', 6.5, 1)}${col('Por animal', 11.5, 1)}${col('Total', 13, 1)}${col('<span class="smv-sr">Ações</span>', 10.5)}</tr></thead>
    <tbody>${p.groups.map((g) => linha(g, novo)).join('')}</tbody><tfoot><tr><th scope="row">Subtotal</th><td colspan="4"></td><td class="n">${it(p.animals)}</td><td></td><td class="n">${rs(p.total)}</td><td></td></tr></tfoot></table>
    <div class="smv-cs">${p.groups.map((g) => cartao(g, novo)).join('')}</div></section>`;
  function cartoes() {
    const b = D.brand;
    const docs = verTodas ? D.documents : D.documents.slice(0, 3);
    return `<div class="smv-3"><section class="smv-cd smv-c"><header><h2>Marca a ferro</h2><button type="button" class="smv-ln" data-smv-marca>${ic(b.label ? 'lapis' : 'mais', 15)}${b.label ? 'Alterar' : 'Informar'}</button></header>
        <div class="smv-it"><span class="smv-mk no-dark">${marcaImg() || ic('boi', 24, 1.5)}</span><div>${b.label ? `<b>${esc(b.label[0].toUpperCase() + b.label.slice(1))}</b><small>${b.received ? 'Chegou um desenho. Confira' : b.version ? ((b.for || []).length ? `Só em ${b.for.join(', ').toLowerCase()}` : 'Todos os animais') : 'Falta o desenho da marca'}</small>` : '<b>Não informada</b><small>Sai no documento para identificar o rebanho</small>'}</div></div></section>
      ${D.places.length ? `<section class="smv-cd smv-c"><header><h2>${decl()}</h2><button type="button" class="smv-ln" data-smv-decl>${ic(D.places.some((p) => p.declaration) ? 'lapis' : 'mais', 15)}${D.places.some((p) => p.declaration) ? 'Alterar' : 'Informar'}</button></header>
        ${D.places.map((p) => { const c = confere(p); const d = p.declaration; return `<div class="smv-it"><div><b>${esc(p.name)}</b>${d && d.animals != null ? `<small>${pl(d.animals, 'animal', 'animais')}${d.date ? ` em ${d.date}` : ''}</small>` : ''}</div><span class="smv-pi ${c.c}">${c.t}</span></div>`; }).join('')}</section>` : ''}
      <section class="smv-cd smv-c"><header><h2>Já emitidas</h2>${D.documents.length > 3 ? `<button type="button" class="smv-ln" data-smv-todas aria-expanded="${verTodas}">${verTodas ? 'Ver menos' : `Ver todas (${D.documents.length})`}</button>` : ''}</header>
        ${docs.map((d) => `<div class="smv-it"><div><b>${d.date}</b><small>${pl(d.animals, 'animal', 'animais')} · ${rs(d.total)}</small></div><a class="smv-bt" href="${base}/emitidas/${d.id}/pdf" download aria-label="Baixar a relação de ${d.date}" title="Baixar o PDF">${ic('desce')}</a></div>`).join('') || '<p class="smv-nada">Nenhuma ainda. O PDF emitido fica guardado aqui.</p>'}</section></div>`;
  }
  function vazia() {
    const u = D.documents[0];
    return `<section class="smv-cd smv-v">${ic('doc', 44, 1.4)}<h2>Monte a relação de semoventes</h2><p>É a lista de animais que o crédito rural pede, com quantidade, raça, idade e valor. No fim, sai um PDF pronto para assinar.</p>
      <div class="smv-o"><button type="button" data-smv-add>${ic('mais', 22)}<b>Preencher agora</b><small>Informe um grupo de animais por vez</small></button>
      ${u ? `<button type="button" data-smv-copia>${ic('copia', 22)}<b>Copiar a última</b><small>De ${u.date}, com ${pl(u.animals, 'animal', 'animais')}. Depois é só ajustar</small></button>` : ''}
      ${SF.length ? `<button type="button" data-smv-trazer>${ic('boi', 22)}<b>Trazer do rebanho</b><small>Os animais da Pecuária do SiSFarm, já agrupados</small></button>` : ''}</div></section>`;
  }
  // ------------------------------------------------------------ desenho aprovado: "Para emitir", imóveis à esquerda e composição do rebanho
  let imSel = -1; // -1 = todos os imóveis
  const CORES = ['#446A36', '#9BCB6B', '#D9C27A', '#294127', '#7FA35E', '#C9D2C6', '#B5895A', '#5B6660'];
  function paraEmitir() {
    const b = D.brand;
    const comDecl = D.places.filter((p) => p.declaration).length;
    const ok = (v) => `<span class="smv-pe-i ${v ? 'is-ok' : 'is-w'}">${ic(v ? 'ok' : 'alerta', 13, 2.4)}</span>`;
    return `<section class="smv-pe" aria-label="O que falta para emitir"><span class="smv-pe-l">Para emitir</span>
      <button type="button" class="smv-pe-c is-ok" data-smv-im="-1">${ok(true)}<b>Animais</b><small>${pl(D.totals.animals, 'animal', 'animais')} em ${pl(D.places.length, 'imóvel', 'imóveis')}</small></button>
      <button type="button" class="smv-pe-c${b.label && b.version ? ' is-ok' : ' is-w'}" data-smv-marca>${ok(b.label && b.version)}<b>Marca a ferro</b><small>${b.label ? esc(b.label[0].toUpperCase() + b.label.slice(1)) : 'Falta informar'}${b.label && !b.version ? ' · falta o desenho' : ''}</small></button>
      <button type="button" class="smv-pe-c${comDecl === D.places.length ? ' is-ok' : ' is-w'}" data-smv-decl>${ok(comDecl === D.places.length)}<b>${decl()}</b><small>${comDecl} de ${pl(D.places.length, 'imóvel', 'imóveis')}</small></button></section>`;
  }
  function imoveis() {
    const um = (i, nome, sub, dot) => `<button type="button" class="smv-li${imSel === i ? ' is-on' : ''}" data-smv-im="${i}" aria-pressed="${imSel === i}"><span class="smv-li-ic">${ic(i < 0 ? 'boi' : 'casa', 17)}</span><span class="smv-li-t"><b>${esc(nome)}</b><small>${esc(sub)}</small></span>${dot ? '<i class="smv-li-d" aria-label="falta a declaração"></i>' : ''}</button>`;
    return `<aside class="smv-cd smv-ims" aria-label="Imóveis">${um(-1, 'Todos os imóveis', pl(D.totals.animals, 'animal', 'animais'))}
      <p class="smv-ims-c">Imóveis · ${D.places.length}</p>${D.places.map((p, i) => um(i, p.name, `${pl(p.animals, 'animal', 'animais')} · ${rs(p.total).replace(/,\d{2}$/, '')}`, !p.declaration)).join('')}
      <button type="button" class="smv-li is-add" data-smv-add>${ic('mais', 17, 2.2)}<span>Animais em outro imóvel</span></button></aside>`;
  }
  function composicao(lista) {
    const cat = new Map();
    lista.flatMap((p) => p.groups).forEach((g) => cat.set(g.category, (cat.get(g.category) || 0) + g.quantity));
    const tot = [...cat.values()].reduce((a, b) => a + b, 0) || 1;
    const it2 = [...cat.entries()].sort((a, b) => b[1] - a[1]);
    return `<div class="smv-cp"><div class="smv-cp-b" role="img" aria-label="Composição: ${esc(it2.map(([c, n]) => `${c} ${n}`).join(', '))}">${it2.map(([c, n], i) => `<i class="no-dark" style="flex:${n};background:${CORES[i % CORES.length]}" title="${esc(c)}: ${it(n)}"></i>`).join('')}</div>
      <ul class="smv-cp-l">${it2.map(([c, n], i) => `<li><i class="no-dark" style="background:${CORES[i % CORES.length]}"></i>${esc(c)} <b>${it(n)}</b></li>`).join('')}</ul></div>`;
  }
  function pinta(novo) {
    const cheia = D.places.length > 0;
    const id = cheia ? `<div class="smv-id"><span>${pl(D.places.length, 'imóvel', 'imóveis')}</span></div>` : '';  // nome e CPF ficam na barra do cliente
    pg.classList.toggle('is-vazia', !cheia);
    pg.innerHTML = cheia ? `<div class="smv-ph">${id}<div class="smv-ac"><button type="button" class="smv-b" data-smv-add>${ic('mais', 16, 2.2)}<span>Adicionar<span class="is-cpu"> animais</span></span></button>${D.documents.length ? `<button type="button" class="smv-b" data-smv-emitidas>${ic('doc', 16)}<span>Emitidas</span><span class="smv-b-n">${D.documents.length}</span></button>` : ''}<button type="button" class="smv-b is-p" data-smv-conf>${ic('doc', 16)}Conferir e emitir</button></div></div>
      ${resumo()}${paraEmitir()}<div class="smv-dupla">${imoveis()}<div class="smv-dir">${(() => { if (imSel >= D.places.length) imSel = -1; const lista = imSel < 0 ? D.places : [D.places[imSel]]; return `<div class="smv-cd smv-cph"><div><h2>${imSel < 0 ? 'Todos os imóveis' : esc(D.places[imSel].name)}</h2><p>${pl(lista.reduce((n, p) => n + p.animals, 0), 'animal', 'animais')}${imSel < 0 ? ` em ${pl(D.places.length, 'imóvel', 'imóveis')}` : ''} · clique num grupo para corrigir</p></div>${composicao(lista)}</div>${D.places.map((p, i) => (imSel < 0 || imSel === i ? imovel(p, i, novo) : '')).join('')}`; })()}</div></div>${cartoes()}` : `${vazia()}${D.documents.length ? cartoes() : ''}`;
  }
  const recebe = (r, t) => { D = r.data; pinta(r.id); avisa(t || r.message); };

  // ------------------------------------------------------------ janela
  let J = null;
  function fecha(ja) {
    if (!J) return;
    const j = J;
    J = null;
    document.removeEventListener('keydown', j.tecla, true);
    j.el.classList.add('is-sai');
    document.documentElement.style.overflow = '';
    setTimeout(() => j.el.remove(), ja || reduz ? 0 : 210);
    if (j.aoFechar) j.aoFechar();
    const alvo = (j.foco && pg.querySelector(j.foco)) || (document.contains(j.volta) ? j.volta : null);
    if (alvo) alvo.focus({ preventScroll: true });
  }
  function janela({ titulo, sub, corpo, pe, pequena, foco, aoFechar, sair }) {
    const volta = J ? J.volta : document.activeElement;
    const guarda = J && J.foco;
    if (J) { J.aoFechar = null; fecha(true); }
    const el = document.createElement('div');
    el.className = `ct smv-j${pequena ? ' is-pq' : ''}`;
    const erro = '<p class="ct-ea" data-smv-erro role="alert" hidden></p>';
    el.innerHTML = `<div class="ct-fd" data-smv-x></div><section class="ct-mo" role="${pequena ? 'alertdialog' : 'dialog'}" aria-modal="true" aria-labelledby="smv-jt">${pequena ? `${corpo}${erro}${pe}` : `<div class="ct-dr"><div class="ct-mh"><div><h2 id="smv-jt" tabindex="-1">${titulo}</h2><p>${sub}</p></div><button type="button" class="ct-x" data-smv-x aria-label="Fechar">${ic('x', 20, 2)}</button></div><div class="ct-mb">${corpo}</div>${erro}<div class="ct-mf">${pe}</div></div>`}</section>`;
    const sai = sair || (() => fecha());
    el.querySelectorAll('[data-smv-x]').forEach((b) => b.addEventListener('click', sai));
    const tecla = (e) => {
      if (e.key === 'Escape') {
        e.preventDefault(); e.stopImmediatePropagation();
        if (el.querySelector('.smv-f.is-ab')) fechaOp(el); else sai();
        return;
      }
      if (e.key !== 'Tab') return;
      const f = [...el.querySelectorAll('button:not([disabled]),a[href],input:not([disabled]):not([hidden])')].filter((x) => x.offsetParent && getComputedStyle(x).visibility !== 'hidden' && x.tabIndex >= 0);
      const a = document.activeElement;
      if (e.shiftKey && (a === f[0] || !f.includes(a))) { e.preventDefault(); f[f.length - 1].focus(); } else if (!e.shiftKey && a === f[f.length - 1]) { e.preventDefault(); f[0].focus(); }
    };
    document.addEventListener('keydown', tecla, true);
    J = { el, tecla, volta, foco: foco || guarda, aoFechar };
    document.body.appendChild(el);
    document.documentElement.style.overflow = 'hidden';
    const inicio = el.querySelector('[data-smv-inicio]') || el.querySelector('#smv-jt');
    inicio.focus({ preventScroll: true });
    return el;
  }
  const erro = (el, msg) => { const e = el.querySelector('[data-smv-erro]'); e.innerHTML = msg ? `${ic('alerta', 16)}<span>${esc(msg)}</span>` : ''; e.hidden = !msg; };
  // trava os botões enquanto grava, para o segundo toque não lançar duas vezes
  const grava = async (el, fn) => {
    if (el.dataset.ocupada) return;
    el.dataset.ocupada = '1';
    const bs = [...el.querySelectorAll('.ct-mf button,.smv-xf button')].filter((b) => !b.disabled);
    bs.forEach((b) => { b.disabled = true; });
    erro(el, '');
    try { await fn(); } catch (e) { erro(el, e.message); } finally { delete el.dataset.ocupada; bs.forEach((b) => { b.disabled = false; }); }
  };

  // ------------------------------------------------------------ campos
  const campo = (k, rotulo, v, o = {}) => `<div class="smv-f ${o.c || ''}"><label for="smv-${k}">${rotulo}</label><input id="smv-${k}" class="smv-in" name="${k}" value="${esc(v)}" placeholder="${esc(o.ph || '')}" autocomplete="off"${o.modo ? ` inputmode="${o.modo}"` : ''}${o.m ? ` data-m="${o.m}"` : ''} maxlength="${o.max || 120}"></div>`;
  const combo = (k, rotulo, v, o = {}) => `<div class="smv-f ${o.c || ''}" data-combo="${k}"><label for="smv-${k}">${rotulo}</label><input id="smv-${k}" class="smv-in" name="${k}" value="${esc(v)}" placeholder="Escolher" role="combobox" aria-expanded="false" aria-controls="smv-l-${k}" aria-autocomplete="list" autocomplete="off" maxlength="${o.max || 40}"><button type="button" class="smv-sv" tabindex="-1" aria-label="Ver opções de ${rotulo.toLowerCase()}">${ic('baixo', 16, 2)}</button></div>`;
  const chave2 = (k, t, s, v) => `<label class="ct-ck"><span><b>${t}</b><small>${s}</small></span><input type="checkbox" role="switch" name="${k}"${v ? ' checked' : ''}></label>`;
  const segm = (k, rotulo, ops, v) => `<div class="smv-sg" role="group" aria-label="${rotulo}" data-seg="${k}">${ops.map(([a, t]) => `<button type="button" data-v="${a}" aria-pressed="${a === v}">${t}</button>`).join('')}</div>`;
  const dobra = (k, v, html) => `<div class="smv-ex${v ? ' is-on' : ''}" data-dobra="${k}"><div>${html}</div></div>`;
  const abreDobra = (el, k, v) => el.querySelector(`[data-dobra="${k}"]`).classList.toggle('is-on', v);
  const mascara = {
    inteiro: (v) => num(v).replace(/^0+(?=\d)/, '').slice(0, 7),
    dinheiro: (v) => { const n = num(v).replace(/^0+/, '').slice(0, 12); return n ? val(Number(n) / 100) : ''; },
    data: (v) => { const n = num(v).slice(0, 8); return [n.slice(0, 2), n.slice(2, 4), n.slice(4)].filter(Boolean).join('/'); },
    cpf: (v) => { const n = num(v).slice(0, 14); return n.length <= 11 ? n.replace(/(\d{3})(?=\d)/, '$1.').replace(/(\d{3}\.\d{3})(?=\d)/, '$1.').replace(/(\d{3}\.\d{3}\.\d{3})(?=\d)/, '$1-') : n.replace(/^(\d{2})(\d{3})(\d{3})(\d{4})(\d{0,2})$/, '$1.$2.$3/$4-$5').replace(/-$/, ''); },
  };
  const ligaMascaras = (el) => el.addEventListener('input', (e) => {
    const m = e.target.dataset && e.target.dataset.m;
    if (!m) return;
    const i = e.target;
    const depois = num(i.value.slice(i.selectionStart)).length; // o cursor fica no mesmo lugar ao corrigir no meio
    i.value = mascara[m](i.value);
    let p = i.value.length;
    for (let n = 0; n < depois && p > 0; p -= 1) if (/\d/.test(i.value[p - 1])) n += 1;
    i.setSelectionRange(p, p);
  });
  function fechaOp(el) {
    el.querySelectorAll('.smv-f.is-ab').forEach((f) => { f.classList.remove('is-ab'); f.querySelector('.smv-op').remove(); const i = f.querySelector('input'); i.setAttribute('aria-expanded', 'false'); i.removeAttribute('aria-activedescendant'); });
  }
  // lista com busca: escolhe um item ou deixa o que a pessoa escreveu
  function ligaCombos(el, opcoes, mudou) {
    const abre = (f, filtro) => {
      const i = f.querySelector('input');
      const k = f.dataset.combo;
      const todas = opcoes(k);
      const ops = filtro ? todas.filter((o) => chave(o).includes(chave(i.value))) : todas;
      const jaAberta = f.classList.contains('is-ab');
      if (!jaAberta) fechaOp(el); else f.querySelector('.smv-op').remove();
      f.classList.add('is-ab');
      i.setAttribute('aria-expanded', 'true');
      i.removeAttribute('aria-activedescendant');
      const b = document.createElement('div');
      b.className = 'smv-op'; b.id = `smv-l-${k}`; b.setAttribute('role', 'listbox');
      if (jaAberta) b.style.animation = 'none';
      b.innerHTML = ops.map((o, n) => `<button type="button" role="option" tabindex="-1" id="smv-o-${k}-${n}" aria-selected="${chave(o) === chave(i.value)}">${esc(o)}</button>`).join('') + (ops.length ? '' : '<p>Nada encontrado. Fica o que você escreveu.</p>');
      f.appendChild(b);
      const c = el.querySelector('.ct-mb').getBoundingClientRect();
      const r = i.getBoundingClientRect();
      b.classList.toggle('is-cima', r.bottom + b.offsetHeight + 10 > c.bottom && r.top - c.top > c.bottom - r.bottom);
      const espaco = b.classList.contains('is-cima') ? r.top - c.top - 34 : c.bottom - r.bottom - 10;
      b.style.maxHeight = `${Math.max(150, Math.min(262, espaco))}px`;
      const s = b.querySelector('[aria-selected=true]');
      if (s) b.scrollTop = s.offsetTop - 60;
    };
    const escolhe = (f, t) => { const i = f.querySelector('input'); i.value = t; fechaOp(el); i.focus(); mudou(f.dataset.combo); };
    el.addEventListener('mousedown', (e) => { if (e.target.closest('.smv-op,.smv-sv')) e.preventDefault(); });
    el.addEventListener('click', (e) => {
      const f = e.target.closest('[data-combo]');
      if (!f) { fechaOp(el); return; }
      const o = e.target.closest('[role=option]');
      if (o) { escolhe(f, o.textContent); return; }
      if (e.target.closest('.smv-op')) return;
      if (f.classList.contains('is-ab') && e.target.closest('.smv-sv')) fechaOp(el); else if (!f.classList.contains('is-ab')) { abre(f); f.querySelector('input').focus(); }
    });
    el.addEventListener('input', (e) => { const f = e.target.closest('[data-combo]'); if (f) { abre(f, true); mudou(f.dataset.combo, true); } });
    el.addEventListener('focusout', (e) => { const f = e.target.closest('[data-combo]'); if (f && f.classList.contains('is-ab') && !f.contains(e.relatedTarget)) fechaOp(el); if (f && f.contains(e.target)) mudou(f.dataset.combo); });
    el.addEventListener('keydown', (e) => {
      const f = e.target.closest('[data-combo]');
      if (!f || !['ArrowDown', 'ArrowUp', 'Enter'].includes(e.key)) return;
      const aberta = f.classList.contains('is-ab');
      if (e.key === 'Enter') {
        const s = aberta && f.querySelector('.is-foco');
        if (aberta) { e.preventDefault(); if (s) escolhe(f, s.textContent); else fechaOp(el); }
        return;
      }
      e.preventDefault();
      if (!aberta) { abre(f); return; }
      const ops = [...f.querySelectorAll('[role=option]')];
      if (!ops.length) return;
      const a = ops.findIndex((o) => o.classList.contains('is-foco'));
      const n = (a + (e.key === 'ArrowDown' ? 1 : -1) + ops.length + (a < 0 && e.key === 'ArrowUp' ? 1 : 0)) % ops.length;
      ops.forEach((o, x) => o.classList.toggle('is-foco', x === n));
      ops[n].scrollIntoView({ block: 'nearest' });
      f.querySelector('input').setAttribute('aria-activedescendant', ops[n].id);
    });
  }

  // ------------------------------------------------------------ adicionar e corrigir
  const PADRAO = { nelore: { blood: '1/2 sangue', color: 'Branca' } }; // o mais comum de cada raça; a pessoa pode trocar
  let rascunho = null; // o que foi digitado e não salvo volta se a janela fechar sem querer
  function novoGrupo(onde) {
    // só o imóvel vem do grupo anterior; o resto começa limpo
    return { place: onde || (D.places.length ? D.places[D.places.length - 1].name : D.properties.length === 1 ? D.properties[0].name : ''), species: 'Bovino', category: '', quantity: '', breed: '', blood: '', color: '', purpose: '', age_months: '', unit_value: '', all_mine: true, share: '', partner_name: '', partner_document: '', pledgeable: true, lien: 'nao', lien_holder: '', lien_contract: '' };
  }
  // ------------------------------------------------------------ trazer do rebanho do SiSFarm (canvas SisgeoTrazerRebanho, 18/12)
  const modoSf = (sf) => `<div class="smv-sg smv-modo" role="group" aria-label="Como adicionar"><button type="button" data-smv-modo="um" aria-pressed="${!sf}">${ic('mais', 15, 2.2)}Preencher<span class="smv-mx"> um grupo</span></button><button type="button" data-smv-modo="sf" aria-pressed="${sf}">${ic('boi', 15)}Trazer do SiSFarm</button></div>`;
  function abreTrazer(onde) {
    const lugares = D.properties.map((p) => p.name).concat(D.places.map((p) => p.name)).filter((x, i, a) => a.indexOf(x) === i);
    const ligado = (fid) => D.properties.find((p) => p.sisfarm === fid);
    let fazenda = (D.properties.find((p) => p.name === onde && SF.some((f) => f.id === p.sisfarm)) || {}).sisfarm || (SF.find((f) => ligado(f.id)) || SF[0]).id;
    let lugar = onde || (ligado(fazenda) || {}).name || lugares[0] || '';
    let linhas = [];
    const el = janela({
      titulo: 'Adicionar animais', sub: 'Traga os animais que estão hoje no rebanho do SiSFarm, já agrupados.',
      corpo: `${modoSf(true)}<div class="smv-sfg"><div class="smv-f"><label for="smv-sffaz">Fazenda do SiSFarm</label><select id="smv-sffaz" class="smv-in" data-sf-faz>${SF.map((f) => `<option value="${f.id}"${f.id === fazenda ? ' selected' : ''}>${esc(f.name)}</option>`).join('')}</select></div>
        <div class="smv-f"><span class="smv-lb">Em qual imóvel da relação</span><div data-sf-lugar></div></div></div>
        <div class="smv-sft" data-sf-tab aria-live="polite"></div><p class="smv-sfh">${ic('alerta', 14)}Valor das Configurações › Valor dos animais; pode trocar aqui. Grupo sem valor vem desmarcado.</p>
        <div data-sf-troca></div>`,
      pe: '<div class="smv-sftt" data-sf-tot></div><button type="button" class="ct-b" data-smv-x>Cancelar</button><button type="button" class="ct-b is-p" data-sf-vai disabled>Adicionar</button>',
    });
    el.classList.add('smv-jsf');
    el.querySelector('[data-smv-modo=um]').addEventListener('click', () => abreGrupo(null, lugar));
    const tab = el.querySelector('[data-sf-tab]');
    const vai = el.querySelector('[data-sf-vai]');
    const pintaLugar = () => {
      const box = el.querySelector('[data-sf-lugar]');
      box.innerHTML = lugares.length ? `<div class="smv-sfl" role="group" aria-label="Em qual imóvel">${lugares.map((n) => `<button type="button" data-sf-l="${esc(n)}" aria-pressed="${n === lugar}">${esc(n)}</button>`).join('')}</div>`
        : `<input class="smv-in" data-sf-ln value="${esc(lugar)}" maxlength="160" placeholder="Nome do imóvel" aria-label="Nome do imóvel">`;
      const ja = D.places.find((p) => p.name === lugar);
      el.querySelector('[data-sf-troca]').innerHTML = ja && ja.groups.length ? chave2('replace', 'Trocar os animais que já estão neste imóvel', `${esc(lugar)} já tem ${pl(ja.groups.length, 'grupo', 'grupos')} na relação. Desligado, os trazidos entram junto com eles.`, false) : '';
    };
    const marcados = () => [...tab.querySelectorAll('[data-sf-i]')].filter((i) => i.checked).map((i) => ({ ...linhas[Number(i.dataset.sfI)], unit_value: tab.querySelector(`[data-sf-v="${i.dataset.sfI}"]`).value }));
    const soma = () => {
      const m = marcados(); const n = m.reduce((a, x) => a + x.quantity, 0); const t = m.reduce((a, x) => a + x.quantity * (Number(num(x.unit_value)) / 100), 0);
      linhas.forEach((x, k) => { const c = tab.querySelector(`[data-sf-t="${k}"]`); const v = Number(num(tab.querySelector(`[data-sf-v="${k}"]`).value)) / 100; if (c) c.textContent = v ? val(x.quantity * v) : '—'; });
      const todos = tab.querySelector('[data-sf-todos]');
      if (todos) { todos.checked = m.length === linhas.length; todos.indeterminate = m.length > 0 && m.length < linhas.length; }
      el.querySelector('[data-sf-tot]').innerHTML = m.length ? `<b>${pl(n, 'animal', 'animais')} em ${pl(m.length, 'grupo', 'grupos')}</b><small>${rs(t)} · bovinos que estão no rebanho hoje</small>` : '<small>Marque os grupos que vão para a relação.</small>';
      vai.disabled = !m.length; vai.textContent = m.length ? `Adicionar ${pl(m.length, 'grupo', 'grupos')}` : 'Adicionar';
    };
    const carrega = async () => {
      tab.innerHTML = '<p class="smv-sfv">Contando os animais da fazenda…</p>'; vai.disabled = true; linhas = [];
      try {
        const r = await fetch(`/sisgeo/sisfarm/fazendas/${fazenda}/rebanho`, { headers: { Accept: 'application/json' } }); const j = await r.json();
        if (!r.ok || !j.ok) throw new Error(j.message || 'Não consegui contar os animais agora.');
        linhas = j.data.groups;
      } catch (e) { tab.innerHTML = `<p class="smv-sfv">${esc(e.message || 'Não consegui contar os animais agora. Tente de novo.')}</p>`; soma(); return; }
      if (!linhas.length) { tab.innerHTML = '<p class="smv-sfv">Essa fazenda não tem bovinos no rebanho do SiSFarm hoje. Escolha outra fazenda ou preencha um grupo.</p>'; soma(); return; }
      const ck = (a) => `<span class="dt-chk"><input type="checkbox" class="dt-check" ${a}></span>`;
      tab.innerHTML = `<div class="smv-sfr is-h"><span>${ck('data-sf-todos aria-label="Marcar todos os grupos"')}</span><span>Grupo</span><span class="is-n">Animais</span><span class="is-n">Idade média</span><span>Valor por animal</span><span class="is-n">Total (R$)</span></div>`
        + linhas.map((x, k) => `<div class="smv-sfr${x.unit_value ? '' : ' is-off'}"><span>${ck(`data-sf-i="${k}" aria-label="Trazer ${esc(x.category)} ${esc(x.breed)}"${x.unit_value ? ' checked' : ''}`)}</span><span class="smv-sfn"><b>${esc(x.category)}</b><small>${esc(x.breed)}</small><small class="smv-sfm">${pl(x.quantity, 'animal', 'animais')}${x.age_months == null ? '' : ` · ${pl(x.age_months, 'mês', 'meses')}`}</small></span><span class="is-n" data-r="Animais">${it(x.quantity)}</span><span class="is-n" data-r="Idade">${x.age_months == null ? '—' : pl(x.age_months, 'mês', 'meses')}</span>
          <span class="smv-sfvi${x.unit_value ? '' : ' is-w'}"><i>R$</i><input inputmode="numeric" data-m="dinheiro" data-sf-v="${k}" value="${x.unit_value ? val(x.unit_value) : ''}" placeholder="sem valor" aria-label="Valor por animal de ${esc(x.category)} ${esc(x.breed)}"></span><b class="is-n" data-sf-t="${k}"></b></div>`).join('');
      soma();
    };
    ligaMascaras(el);
    el.addEventListener('change', (e) => {
      if (e.target.matches('[data-sf-faz]')) { fazenda = Number(e.target.value); const p = ligado(fazenda); if (p) { lugar = p.name; pintaLugar(); } carrega(); return; }
      if (e.target.matches('[data-sf-todos]')) tab.querySelectorAll('[data-sf-i]').forEach((i) => { i.checked = e.target.checked; });
      if (e.target.matches('[data-sf-i],[data-sf-todos]')) { tab.querySelectorAll('[data-sf-i]').forEach((i) => i.closest('.smv-sfr').classList.toggle('is-off', !i.checked)); erro(el, ''); soma(); }
    });
    el.addEventListener('input', (e) => {
      if (e.target.matches('[data-sf-v]')) {
        const i = tab.querySelector(`[data-sf-i="${e.target.dataset.sfV}"]`);
        if (e.target.value && !i.checked) { i.checked = true; i.closest('.smv-sfr').classList.remove('is-off'); }
        e.target.parentNode.classList.toggle('is-w', !e.target.value); erro(el, ''); soma();
      }
      if (e.target.matches('[data-sf-ln]')) lugar = e.target.value.trim();
    });
    el.addEventListener('click', (e) => { const b = e.target.closest('[data-sf-l]'); if (b) { lugar = b.dataset.sfL; pintaLugar(); } });
    vai.addEventListener('click', () => {
      const m = marcados(); const sem = m.find((x) => !Number(num(x.unit_value)));
      if (!lugar) { erro(el, 'Informe em qual imóvel os animais estão.'); return; }
      if (sem) { erro(el, `Informe o valor por animal de ${sem.category} ${sem.breed} ou desmarque o grupo.`); tab.querySelector(`[data-sf-v="${linhas.indexOf(linhas.find((x) => x.category === sem.category && x.breed === sem.breed))}"]`).focus(); return; }
      const troca = el.querySelector('[name=replace]');
      grava(el, async () => {
        const r = await envia('/trazer', { farm_id: fazenda, place: lugar, replace: !!(troca && troca.checked), groups: m.map((x) => ({ category: x.category, breed: x.breed, quantity: x.quantity, age_months: x.age_months, unit_value: x.unit_value })) });
        recebe(r); fecha();
      });
    });
    pintaLugar(); carrega();
  }
  function abreGrupo(g, onde, { mexido, depois } = {}) {
    const tinha = !g && !!rascunho;
    const f = mexido || (g ? { ...g, all_mine: g.share === 100, share: g.share === 100 ? '' : g.share, unit_value: val(g.unit_value), age_months: g.age_months == null ? '' : g.age_months } : rascunho ? { ...rascunho, place: onde || rascunho.place } : novoGrupo(onde));
    const el = janela({
      titulo: g ? 'Corrigir animais' : 'Adicionar animais', sub: 'Um grupo de animais iguais por vez.', foco: g ? null : '[data-smv-add]',
      aoFechar: () => { if (!g) rascunho = tinha || JSON.stringify(le()) !== inicial ? le() : null; else if (depois) depois(); },
      corpo: `<div class="smv-g">${combo('place', 'Imóvel onde estão', f.place, { c: 'is-6', max: 160 })}${combo('species', 'Espécie', f.species, { max: 30 })}${combo('category', 'Categoria', f.category)}${campo('quantity', 'Quantidade', f.quantity, { ph: '0', modo: 'numeric', m: 'inteiro' })}${combo('breed', 'Raça', f.breed)}${combo('blood', 'Grau de mestiçagem', f.blood)}${combo('color', 'Cor', f.color)}${combo('purpose', 'Finalidade', f.purpose)}${campo('age_months', 'Idade em meses', f.age_months, { ph: '0', modo: 'numeric', m: 'inteiro' })}${campo('unit_value', 'Valor por animal', f.unit_value, { c: 'is-m', ph: '0,00', modo: 'numeric', m: 'dinheiro' })}</div>
        <div class="smv-tt"><span data-conta></span><b data-total></b></div>
        <div class="smv-ks">${chave2('all_mine', 'Todos são do produtor', 'Desligue se houver outro dono', f.all_mine)}${dobra('dono', !f.all_mine, `<div class="smv-g">${campo('share', 'Parte do produtor (%)', f.share, { ph: '50', modo: 'numeric', m: 'inteiro', max: 2 })}${campo('partner_name', 'Nome do outro dono', f.partner_name, { max: 160 })}${campo('partner_document', 'CPF do outro dono', f.partner_document, { c: 'is-m', ph: '000.000.000-00', modo: 'numeric', m: 'cpf', max: 18 })}</div>`)}${chave2('pledgeable', 'Pode ser dado em garantia', 'No documento sai como penhorável', f.pledgeable)}</div>
        <div class="smv-f"><span class="smv-lb">Já está preso a alguma dívida?</span>${segm('lien', 'Já está preso a alguma dívida?', [['nao', 'Não'], ['interno', 'Sim, neste banco'], ['externo', 'Sim, com outro']], f.lien)}${dobra('divida', f.lien !== 'nao', `<div class="smv-g">${campo('lien_holder', 'Banco ou credor', f.lien_holder, { c: 'is-3 is-m' })}${campo('lien_contract', 'Número do contrato', f.lien_contract, { c: 'is-3 is-m', max: 60 })}</div>`)}</div>`,
      pe: `${g ? `<button type="button" class="ct-b is-esq" data-exclui>${ic('lixo', 16)}Excluir</button>` : '<button type="button" class="ct-b" data-outro>Salvar e pôr outro</button>'}<button type="button" class="ct-b is-p" data-salva>${g ? 'Salvar' : 'Adicionar'}</button>`,
    });
    if (!g && SF.length) {
      el.querySelector('.ct-mb').insertAdjacentHTML('afterbegin', modoSf(false));
      el.querySelector('[data-smv-modo=sf]').addEventListener('click', () => abreTrazer(q('place').value));
    }
    const q = (n) => el.querySelector(`[name="${n}"]`);
    const le = () => { const o = {}; ['place', 'species', 'category', 'quantity', 'breed', 'blood', 'color', 'purpose', 'age_months', 'unit_value', 'share', 'partner_name', 'partner_document', 'lien_holder', 'lien_contract'].forEach((k) => { o[k] = q(k).value.trim(); }); o.all_mine = q('all_mine').checked; o.pledgeable = q('pledgeable').checked; o.lien = el.querySelector('[data-seg=lien] [aria-pressed=true]').dataset.v; return o; };
    const conta = () => {
      const n = Number(num(q('quantity').value)); const v = Number(num(q('unit_value').value)) / 100;
      el.querySelector('[data-conta]').textContent = n && v ? `${it(n)} × ${rs(v)}` : 'Quantidade × valor por animal';
      el.querySelector('[data-total]').textContent = rs(n * v);
    };
    const especie = () => Object.keys(OP.species).find((s) => chave(s) === chave(q('species').value));
    const opcoes = (k) => ({ place: D.properties.map((p) => p.name).concat(D.places.map((p) => p.name)).filter((x, i, a) => a.indexOf(x) === i), species: Object.keys(OP.species), category: especie() ? OP.species[especie()].categories : [], breed: especie() ? OP.species[especie()].breeds : [], blood: OP.bloods, color: OP.colors, purpose: OP.purposes })[k];
    let antes = especie();
    let raca = chave(q('breed').value);
    const posto = { blood: q('blood').value, color: q('color').value };
    const trocouRaca = () => {
      const nova = chave(q('breed').value);
      if (nova === raca) return;
      const de = PADRAO[raca]; const para = PADRAO[nova];
      raca = nova;
      Object.keys(posto).forEach((n) => {
        const i = q(n);
        if (i.value !== posto[n]) return; // a pessoa já escolheu: fica o dela
        const v = para ? para[n] : de && i.value === de[n] ? '' : i.value;
        if (v === i.value) return;
        i.value = v; posto[n] = v;
        if (!matchMedia('(prefers-reduced-motion:reduce)').matches) i.animate([{ opacity: 0.2 }, { opacity: 1 }], { duration: 280, easing: 'ease-out' });
      });
    };
    // valor padrão das Configurações › Valor dos animais: 1º o da categoria com a raça, 2º o da categoria; a pessoa pode trocar
    const uv = q('unit_value');
    uv.closest('.smv-f').insertAdjacentHTML('beforeend', '<p class="smv-vp" data-vp aria-live="polite"></p>');
    const vp = el.querySelector('[data-vp]');
    let auto = null; // o valor que veio sozinho; se a pessoa digitar outro, fica o dela
    const padraoDe = () => {
      const sp = especie(); const tab = (OP.valores || {})[sp] || {};
      const ck = Object.keys(tab).find((c) => chave(c) === chave(q('category').value));
      if (!ck) return null;
      const c = tab[ck]; const rk = Object.keys(c.racas || {}).find((r) => chave(r) === chave(q('breed').value));
      if (rk) return { v: c.racas[rk], de: `${ck} ${rk}` };
      return c.v ? { v: c.v, de: ck } : null;
    };
    const selo = () => {
      const on = auto != null && uv.value === auto;
      vp.classList.toggle('is-on', on);
      if (on) vp.innerHTML = `<span class="smv-vpc">${ic('ok', 12, 2.6)}Valor padrão</span><span>${esc(vp.dataset.de || '')}, das Configurações. Pode trocar só para este grupo.</span>`;
    };
    const valorPadrao = () => {
      const p = padraoDe();
      if (uv.value && uv.value !== auto) { selo(); return; } // a pessoa já digitou: fica o dela
      const novo = p ? val(p.v) : '';
      if (novo === uv.value && (auto != null || !novo)) { if (p) vp.dataset.de = p.de; selo(); return; }
      uv.value = novo; auto = novo || null; vp.dataset.de = p ? p.de : '';
      if (novo && !matchMedia('(prefers-reduced-motion:reduce)').matches) uv.animate([{ opacity: 0.2 }, { opacity: 1 }], { duration: 280, easing: 'ease-out' });
      conta(); selo();
    };
    uv.addEventListener('input', selo);
    ligaMascaras(el);
    ligaCombos(el, opcoes, (k, digitando) => {
      if (k === 'breed' && !digitando) trocouRaca();
      if (['species', 'category', 'breed'].includes(k)) setTimeout(valorPadrao, 0);
      if (k !== 'species' || digitando || !especie() || especie() === antes) return;
      // trocou a espécie: categoria e raça que são da outra saem
      const fora = (n, l) => { if (antes && OP.species[antes][l].some((x) => chave(x) === chave(q(n).value)) && !opcoes(n).some((x) => chave(x) === chave(q(n).value))) q(n).value = ''; };
      fora('category', 'categories'); fora('breed', 'breeds');
      antes = especie();
      trocouRaca();
    });
    // imóvel com um toque ("Outra" abre o campo para digitar); categoria e raça em lista com busca (canvas SisgeoSemoBusca, 18/12). Quantidade com − e +.
    const grade = el.querySelector('.smv-g');
    const qk = document.createElement('div');
    qk.className = 'smv-qk';
    grade.before(qk);
    const RAP = [['place', 'Em qual imóvel']];
    const solto = {};
    const rapido = () => {
      qk.innerHTML = RAP.map(([n, rot]) => {
        const lista = (opcoes(n) || []).slice(0, n === 'breed' ? 5 : 12);
        const v = chave(q(n).value);
        const outra = solto[n] || (v && !lista.some((x) => chave(x) === v));
        q(n).closest('.smv-f').classList.toggle('smv-esc', lista.length > 0 && !outra);
        if (!lista.length) return '';
        return `<div class="smv-f smv-qk-r" data-qk="${n}"><span class="smv-lb">${rot}</span><div class="smv-qk-o${n === 'category' ? ' is-cat' : ''}" role="group" aria-label="${rot}">${lista.map((x) => `<button type="button" data-qk-v="${esc(x)}" aria-pressed="${!outra && chave(x) === v}">${n === 'category' ? `<i aria-hidden="true">${esc(x[0])}</i>` : ''}${esc(x)}</button>`).join('')}<button type="button" data-qk-v="" class="is-outra" aria-pressed="${!!outra}">Outra</button></div></div>`;
      }).join('');
    };
    qk.addEventListener('click', (e) => {
      const b = e.target.closest('[data-qk-v]');
      if (!b) return;
      const n = b.closest('[data-qk]').dataset.qk;
      if (b.dataset.qkV) { solto[n] = false; q(n).value = b.dataset.qkV; q(n).dispatchEvent(new Event('change', { bubbles: true })); if (n === 'breed') trocouRaca(); }
      else { solto[n] = true; q(n).value = ''; }
      erro(el, ''); rapido();
      if (!b.dataset.qkV) q(n).focus();
    });
    const qtd = q('quantity');
    const passo = (d) => { const v = Math.max(0, (Number(num(qtd.value)) || 0) + d); qtd.value = v ? String(v) : ''; qtd.dispatchEvent(new Event('input', { bubbles: true })); };
    qtd.insertAdjacentHTML('beforebegin', '<button type="button" class="smv-st" data-st="-1" aria-label="Diminuir a quantidade">−</button>');
    qtd.insertAdjacentHTML('afterend', '<button type="button" class="smv-st" data-st="1" aria-label="Aumentar a quantidade">+</button>');
    qtd.parentNode.classList.add('smv-stp');
    qtd.parentNode.querySelectorAll('[data-st]').forEach((b) => b.addEventListener('click', () => passo(Number(b.dataset.st))));
    rapido();
    valorPadrao();
    el.addEventListener('input', () => { erro(el, ''); conta(); rapido(); });
    q('all_mine').addEventListener('change', (e) => { abreDobra(el, 'dono', !e.target.checked); if (!e.target.checked) q('share').focus(); });
    el.querySelector('[data-seg=lien]').addEventListener('click', (e) => { const b = e.target.closest('button'); if (!b) return; b.parentNode.querySelectorAll('button').forEach((x) => x.setAttribute('aria-pressed', String(x === b))); abreDobra(el, 'divida', b.dataset.v !== 'nao'); });
    const confereCampos = (o) => {
      const ruim = [['place', 'Informe o imóvel onde os animais estão.'], ['species', 'Informe a espécie.'], ['category', 'Informe a categoria dos animais.'], ['quantity', 'Informe a quantidade de animais.'], ['unit_value', 'Informe o valor por animal.']].concat(o.all_mine ? [] : [['share', 'Informe a parte do produtor, de 1 a 99%.']])
        .find(([k]) => !o[k] || (['quantity', 'unit_value', 'share'].includes(k) && !Number(num(o[k]))));
      el.querySelectorAll('[aria-invalid]').forEach((x) => x.removeAttribute('aria-invalid'));
      if (!ruim) return true;
      q(ruim[0]).setAttribute('aria-invalid', 'true'); q(ruim[0]).focus(); erro(el, ruim[1]);
      return false;
    };
    const salva = (outro) => { const o = le(); if (!confereCampos(o)) return; grava(el, async () => {
      const r = await envia('/salvar', { ...o, id: g ? g.id : null });
      J.aoFechar = null; rascunho = null;
      recebe(r, g ? 'Alteração salva.' : 'Animais adicionados.');
      if (outro) abreGrupo(null, o.place); else { fecha(); if (depois) depois(); }
    }); };
    el.querySelector('[data-salva]').addEventListener('click', () => salva(false));
    const ou = el.querySelector('[data-outro]'); if (ou) ou.addEventListener('click', () => salva(true));
    const ex = el.querySelector('[data-exclui]'); if (ex) ex.addEventListener('click', () => { const agora = le(); abreExclui(g, () => abreGrupo(acha(g.id), '', { mexido: agora, depois })); });
    const inicial = JSON.stringify(le());
    conta();
  }

  function abreExclui(g, voltar) {
    const t = D.totals;
    const de = (r, a, b) => `<div><dt>${r}</dt><dd>${a}${ic('vai', 14, 2)}<b>${b}</b></dd></div>`;
    const sai = voltar || (() => fecha());
    const el = janela({
      pequena: true, sair: sai,
      corpo: `<div class="smv-xc"><span class="smv-xc-i">${ic('lixo', 28)}</span><h2 id="smv-jt" tabindex="-1">Excluir ${esc(nomeGrupo(g))}?</h2><p>Este grupo sai da relação de semoventes de ${esc(g.place)}.</p><dl>${de('Animais', it(t.animals), it(t.animals - g.quantity))}${de('Valor total', rs(t.total), rs(t.total - g.total))}</dl></div>`,
      pe: `<div class="smv-xf"><button type="button" class="ct-b" data-manter data-smv-inicio>Manter</button><button type="button" class="ct-b is-ex" data-sim>${ic('lixo', 17)}Excluir</button></div>`,
    });
    el.querySelector('[data-manter]').addEventListener('click', sai);
    el.querySelector('[data-sim]').addEventListener('click', () => grava(el, async () => { const r = await envia(`/grupos/${g.id}/excluir`); fecha(); recebe(r); }));
  }

  // ------------------------------------------------------------ marca a ferro
  // "Vale para": a marca vale para todos os animais ou só para algumas categorias da relação
  const valePara = (b) => {
    const cats = [...new Set(grupos().map((g) => g.category))];
    if (cats.length < 2) return '';
    const so = (b.for || []).length > 0;
    return `<div class="smv-f smv-vp${so ? ' is-so' : ''}" data-vp><span class="smv-lb">Vale para</span>
      <div class="smv-vp-s" role="group" aria-label="A marca vale para"><button type="button" data-vp-t="todos" aria-pressed="${!so}">Todos os animais</button><button type="button" data-vp-t="so" aria-pressed="${so}">Só algumas categorias</button></div>
      <div class="smv-vp-c" data-vp-cats${so ? '' : ' hidden'}>${cats.map((c) => `<label class="smv-vp-k"><input type="checkbox" class="dt-check" value="${esc(c)}"${(b.for || []).includes(c) ? ' checked' : ''}><span>${esc(c)}</span></label>`).join('')}</div></div>`;
  };
  function abreMarca(depois) {
    const b = D.brand;
    let arq = null; let url = ''; let giro = 0; let desenho = ''; let falhou = ''; let vai = 'digital'; let vez = 0;
    let modo = ''; let pad = null; let chegou = b.received; let relogio = 0; // modo: '', foto, desenho, fone ou recebido
    const el = janela({
      titulo: 'Marca a ferro', sub: 'Sai desenhada no documento, para identificar o rebanho.', foco: '[data-smv-marca]', aoFechar: () => { clearTimeout(relogio); modo = ''; if (url) URL.revokeObjectURL(url); },
      corpo: `<div data-quadro></div><input type="file" accept="image/png,image/jpeg,image/webp" hidden data-arq aria-label="Imagem da marca">
        <div class="smv-f" data-boi></div>
        ${valePara(b)}
        <div class="smv-g">${campo('ear_mark', 'Sinal na orelha <i>(se tiver)</i>', b.ear_mark, { c: 'is-3 is-m', ph: 'Ex.: corte na ponta da direita', max: 80 })}${campo('registry', 'Registro da marca <i>(se tiver)</i>', b.registry, { c: 'is-3 is-m', ph: 'Número na prefeitura', max: 60 })}</div>`,
      pe: '<button type="button" class="ct-b" data-cancela>Cancelar</button><button type="button" class="ct-b is-p" data-salva>Salvar marca</button>',
    });
    const entrada = el.querySelector('[data-arq]');
    // foto e desenho digital lado a lado: a pessoa vê o que vai para o documento antes de salvar
    const quadro = el.querySelector('[data-quadro]');
    const opcao = (k, titulo, miolo, trava) => `<button type="button" class="smv-dd${vai === k ? ' is-on' : ''}" data-vai="${k}" aria-pressed="${vai === k}"${trava ? ' disabled' : ''}><span class="smv-dd-i no-dark">${miolo}</span><b>${titulo}</b></button>`;
    // começo: três jeitos de pôr o desenho da marca
    const jeito = (k, icone, titulo, texto) => `<button type="button" class="smv-je" data-jeito="${k}">${ic(icone, 24, 1.7)}<span><b>${titulo}</b><small>${texto}</small></span></button>`;
    const voltar = '<button type="button" class="smv-ln" data-jeito="">' + ic('volta', 17) + 'Outro jeito</button>';
    const tela = (html) => { quadro.innerHTML = html; if (!reduz) { quadro.classList.remove('is-troca'); void quadro.offsetWidth; quadro.classList.add('is-troca'); } };
    const abreModo = (k, foca = true) => {
      clearTimeout(relogio); erro(el, ''); modo = k; pad = null;
      if (k !== 'foto') { arq = null; vez += 1; }
      if (k === 'desenho') { tela(`<div data-pad></div><div class="smv-da">${voltar}</div>`); pad = window.MarcaDesenho.monta(quadro.querySelector('[data-pad]'), { aoMudar: () => erro(el, '') }); }
      else if (k === 'fone') abreFone();
      else if (k === 'recebido') tela(`<div class="smv-re"><span class="smv-dd-i no-dark"><img src="${base}/marca/recebida/${chegou.id}?v=${chegou.version}" alt="Desenho recebido do cliente"></span><div role="status"><b>O desenho chegou</b><small>Enviado em ${esc(chegou.at)}. Confira e toque em “Salvar marca” para ele ir para o documento.</small></div></div><div class="smv-da"><button type="button" class="smv-ln" data-descarta>${ic('gira', 17)}Pedir outro desenho</button>${voltar}</div>`);
      else tela(`${b.version ? `<div class="smv-it" style="gap:16px"><span class="smv-mk is-g no-dark">${marcaImg()}</span><div><b>Desenho atual</b><small>Para trocar, escolha um jeito abaixo.</small></div></div>` : ''}<div class="smv-js">${CEL() ? `${jeito('desenho', 'dedo', 'Desenhar aqui', 'Com o dedo, na tela')}${jeito('envia', 'foto', 'Tirar foto', 'Da marca no papel')}${jeito('fone', 'zap', 'Pedir ao cliente', 'Envia um link')}` : `${jeito('desenho', 'dedo', 'Desenhar aqui', 'O traço se corrige sozinho')}${jeito('fone', 'fone', 'Desenhar no telefone', 'QR Code ou link para o cliente')}${jeito('envia', 'foto', 'Enviar foto', 'Passamos a limpo')}`}</div>${chegou ? `<div class="smv-da"><button type="button" class="smv-ln" data-jeito="recebido">${ic('vai', 17)}Ver o desenho que chegou</button></div>` : ''}`);
      const alvo = foca && quadro.querySelector('button'); if (alvo) alvo.focus({ preventScroll: true });
    };
    // QR Code e link são o mesmo endereço; a janela percebe sozinha quando o desenho chega
    const pergunta = () => { relogio = setTimeout(async () => {
      if (modo !== 'fone') return;
      if (!document.hidden) { try { const r = await fetch(`${base}/marca/recebida`, { headers: { Accept: 'application/json' } }); const j = await r.json(); if (modo !== 'fone') return; if (j.ok && j.received) { chegou = j.received; D.brand.received = chegou; pinta(); abreModo('recebido'); return; } } catch { /* sem internet: tenta de novo */ } }
      pergunta();
    }, 3000); };
    const abreFone = async () => {
      tela(`<div class="smv-qr is-lendo"><span class="no-dark smv-qr-i"><span class="ct-gira is-v"></span></span><div><b>Preparando o link…</b></div></div><div class="smv-da">${voltar}</div>`);
      let r; try { r = await envia('/marca/link'); } catch (e) { if (modo === 'fone') { abreModo(''); erro(el, e.message); } return; }
      if (modo !== 'fone') return;
      const nome = D.client.name.split(' ')[0]; const emp = D.signer.company;
      const texto = `Olá, ${nome}. ${emp ? `Aqui é da ${emp}. ` : ''}Abra este link no telefone e desenhe com o dedo a marca a ferro do seu rebanho: ${r.url}`;
      const tel = D.client.phone || ''; const para = /^\d{10,11}$/.test(tel) ? `55${tel}` : /^55\d{10,11}$/.test(tel) ? tel : '';
      // no celular: sem QR Code (a pessoa já está no telefone); o link vai para o cliente
      if (CEL()) tela(`<p class="smv-lk-t">Mande o link para o cliente. Ele desenha no telefone dele ou tira foto da marca.</p><div class="smv-lk"><span>${esc(r.url.replace(/^https?:\/\//, ''))}</span><button type="button" class="ct-b" data-copia>${ic('copia', 17)}Copiar</button></div>
          <a class="ct-b smv-lk-w" href="https://wa.me/${para}?text=${encodeURIComponent(texto)}" target="_blank" rel="noopener">${ic('zap', 17)}Enviar no WhatsApp</a><small class="smv-lk-v">O link vale até ${esc(r.until)}</small>
          <p class="smv-es" role="status"><i aria-hidden="true"></i>Esperando o cliente…</p><div class="smv-da">${voltar}</div>`);
      else tela(`<div class="smv-qr"><span class="no-dark smv-qr-i" role="img" aria-label="QR Code para desenhar no telefone">${r.qr}</span><div><b>Aponte a câmera do telefone</b><small>A página de desenhar abre direto, sem senha.</small>
          <b class="smv-qr-2">Ou mande o link para o cliente</b><div class="smv-qr-b"><a class="ct-b" href="https://wa.me/${para}?text=${encodeURIComponent(texto)}" target="_blank" rel="noopener">${ic('zap', 17)}WhatsApp</a><button type="button" class="ct-b" data-copia>${ic('copia', 17)}Copiar link</button></div><small>Vale até ${esc(r.until)}. Se você fechar esta janela, o desenho fica guardado aqui para conferir.</small></div></div>
        <p class="smv-es" role="status"><i aria-hidden="true"></i>Esperando o desenho…</p><div class="smv-da">${voltar}</div>`);
      quadro.querySelector('[data-copia]').addEventListener('click', async (e) => {
        const bt = e.currentTarget;
        try { await navigator.clipboard.writeText(r.url); } catch { const i = document.createElement('textarea'); i.value = r.url; el.append(i); i.select(); document.execCommand('copy'); i.remove(); }
        bt.innerHTML = `${ic('ok', 17, 2.4)}${CEL() ? 'Copiado' : 'Link copiado'}`; setTimeout(() => { bt.innerHTML = `${ic('copia', 17)}${CEL() ? 'Copiar' : 'Copiar link'}`; }, 2200);
      });
      pergunta();
    };
    const mostra = () => {
      const foco = document.activeElement && quadro.contains(document.activeElement) ? ['vai', 'gira', 'outra'].find((k) => document.activeElement.dataset[k] !== undefined) : '';
      const lendo = !desenho && !falhou;
      quadro.innerHTML = `<span class="smv-ds-t">Qual vai para o documento?</span><div class="smv-ds">${opcao('digital', 'Desenho digital', desenho ? `<img src="${desenho}" alt="Desenho digital da marca">` : lendo ? '<span class="ct-gira is-v" aria-hidden="true"></span>' : `${ic('alerta', 22)}<small>Não deu para separar</small>`, !desenho)}${opcao('foto', 'Foto', `<img src="${url}" alt="Foto enviada" style="transform:rotate(${giro * 90}deg)">`)}</div>
        <p class="smv-dn" role="status">${falhou ? esc(falhou) : lendo ? 'Passando a limpo…' : ''}</p>
        <div class="smv-da"><button type="button" class="smv-ln" data-gira>${ic('gira', 17)}Girar</button><button type="button" class="smv-ln" data-outra>${ic('sobe', 17)}Trocar a imagem</button>${voltar}</div>`;
      const alvo = foco && quadro.querySelector(foco === 'vai' ? `[data-vai="${vai}"]` : `[data-${foco}]`);
      if (alvo) alvo.focus({ preventScroll: true });
    };
    const passaLimpo = async () => {
      const minha = ++vez; desenho = ''; falhou = ''; mostra();
      try { const r = await envia('/marca/desenho', { turns: giro }, { imagem: arq }); if (minha !== vez) return; desenho = r.image; } catch (e) { if (minha !== vez) return; falhou = e.message; vai = 'foto'; }
      mostra();
    };
    const guarda = (f) => {
      if (!f) return;
      if (!/^image\/(png|jpe?g|webp)$/.test(f.type)) { erro(el, 'Envie uma foto em JPG ou PNG.'); return; }
      if (f.size > MAX) { erro(el, 'A imagem passa de 10 MB. Envie uma menor.'); return; }
      clearTimeout(relogio); erro(el, ''); modo = 'foto'; pad = null; arq = f; giro = 0; vai = 'digital'; if (url) URL.revokeObjectURL(url); url = URL.createObjectURL(f);
      passaLimpo();
    };
    quadro.addEventListener('click', (e) => {
      const j = e.target.closest('[data-jeito]');
      if (j) { if (j.dataset.jeito === 'envia') { entrada.value = ''; entrada.click(); } else abreModo(j.dataset.jeito); return; }
      if (e.target.closest('[data-descarta]')) { e.target.closest('button').disabled = true; envia(`/marca/recebida/${chegou.id}/descartar`).then((r) => { chegou = null; D = r.data; pinta(); abreModo('fone'); }).catch((x) => { chegou = null; abreModo(''); erro(el, x.message); }); return; }
      const o = e.target.closest('[data-vai]');
      if (o) { vai = o.dataset.vai; mostra(); } else if (e.target.closest('[data-gira]')) { giro = (giro + 1) % 4; const era = vai; passaLimpo(); if (era === 'foto') vai = 'foto'; } else if (e.target.closest('[data-outra]')) { entrada.value = ''; entrada.click(); }
    });
    entrada.addEventListener('change', () => guarda(entrada.files[0]));
    quadro.addEventListener('dragover', (e) => e.preventDefault());
    quadro.addEventListener('drop', (e) => { e.preventDefault(); guarda(e.dataTransfer.files[0]); });
    el.querySelectorAll('[data-seg]').forEach((s) => s.addEventListener('click', (e) => { const x = e.target.closest('button'); if (x) { erro(el, ''); s.querySelectorAll('button').forEach((y) => y.setAttribute('aria-pressed', String(y === x))); } }));
    // onde fica: o Nelore com os pontos; a marca do cliente vira o carimbo
    // vale para: todos os animais ou só as categorias marcadas
    const vp = el.querySelector('[data-vp]');
    if (vp) vp.addEventListener('click', (e) => {
      const t = e.target.closest('[data-vp-t]');
      if (t) { vp.querySelectorAll('[data-vp-t]').forEach((x) => x.setAttribute('aria-pressed', String(x === t))); const so = t.dataset.vpT === 'so'; vp.querySelector('[data-vp-cats]').hidden = !so; vp.classList.toggle('is-so', so); erro(el, ''); }
    });
        const boi = window.SisgeoBoi.monta(el.querySelector('[data-boi]'), { lado: b.side, regiao: b.place, marca: b.version ? `${base}/marca?v=${b.version}` : '', aoMudar: () => erro(el, '') });
    el.querySelector('[data-cancela]').addEventListener('click', () => fecha());
    el.querySelector('[data-salva]').addEventListener('click', () => {
      if (pad && pad.vazio()) { erro(el, 'Desenhe a marca no quadro ou escolha outro jeito.'); return; }
      if (arq && vai === 'digital' && !desenho) { erro(el, 'Espere o desenho digital ficar pronto ou escolha a foto.'); return; }
      const onde = boi.valor(); if (!onde) { erro(el, 'Toque no ponto do animal onde fica a marca.'); return; }
      if (vp && vp.classList.contains('is-so') && !vp.querySelector('[data-vp-cats] input:checked')) { erro(el, 'Marque as categorias que levam a marca, ou escolha Todos os animais.'); return; }
      grava(el, async () => { const r = await envia('/marca', { place: onde.place, side: onde.side, brand_for: vp && vp.classList.contains('is-so') ? [...vp.querySelectorAll('[data-vp-cats] input:checked')].map((x) => x.value) : [], ear_mark: el.querySelector('[name=ear_mark]').value, registry: el.querySelector('[name=registry]').value, digital: !pad && vai === 'digital', turns: pad ? 0 : giro, link_id: modo === 'recebido' ? chegou.id : null, link_version: modo === 'recebido' ? chegou.version : null }, { imagem: pad ? await pad.arquivo() : arq }); fecha(); recebe(r); if (depois) depois(); });
    });
    abreModo(chegou ? 'recebido' : '', false);
  }

  // ------------------------------------------------------------ declaração do rebanho
  function abreDecl(depois) {
    const arqs = {}; const tira = {};
    const linhaArq = (i) => { const d = D.places[i].declaration; const f = arqs[i]; const tem = f || (d && d.file_name && !tira[i]);
      return tem ? `<div class="smv-ar">${ic('doc', 20)}<div><b>${esc(f ? f.name : d.file_name)}</b><small>${f ? 'Será guardado ao salvar' : `Em ${d.file_date}`}</small></div>${f ? '' : `<a class="smv-bt" href="${base}/declaracoes/${d.id}/pdf" download aria-label="Baixar a declaração" title="Baixar">${ic('desce')}</a>`}<button type="button" class="smv-ln" data-troca="${i}">Trocar</button><button type="button" class="smv-bt is-lixo" data-tira="${i}" aria-label="Tirar o arquivo" title="Tirar o arquivo">${ic('lixo', 17)}</button></div>`
        : `<button type="button" class="ct-dz" data-troca="${i}" data-solta="${i}">${ic('sobe', 22)}<span><b>Anexar o PDF</b><small class="ct-so1">Se tiver. Pode arrastar para cá</small><small class="ct-so2">Se tiver</small></span></button>`; };
    const el = janela({
      titulo: decl(), sub: D.places.length > 1 ? 'Uma para cada imóvel.' : 'Serve para conferir a quantidade de animais.', foco: '[data-smv-decl]',
      corpo: `${D.places.map((p, i) => { const d = p.declaration || {}; return `<div class="smv-de"><h3>${esc(p.name)}</h3><div class="smv-g">${campo(`a${i}`, 'Animais na declaração', d.animals == null ? '' : d.animals, { c: 'is-3', ph: '0', modo: 'numeric', m: 'inteiro' })}${campo(`d${i}`, 'Data da declaração', d.date || '', { c: 'is-3', ph: 'dd/mm/aaaa', modo: 'numeric', m: 'data', max: 10 })}</div><div data-arqs="${i}">${linhaArq(i)}</div></div>`; }).join('')}<div data-dif></div><input type="file" accept="application/pdf" hidden data-arq aria-label="PDF da declaração">`,
      pe: '<button type="button" class="ct-b" data-cancela>Cancelar</button><button type="button" class="ct-b is-p" data-salva>Salvar</button>',
    });
    ligaMascaras(el);
    const n = (i) => num(el.querySelector(`[name=a${i}]`).value);
    const dif = () => {
      const l = D.places.map((p, i) => [p, n(i) === '' ? 0 : Number(n(i)) - p.animals]).filter(([, x]) => x).map(([p, x]) => `${p.name}: ${it(Math.abs(x))} ${x > 0 ? 'a mais' : 'a menos'} na ${D.agency}`);
      el.querySelector('[data-dif]').innerHTML = l.length ? `<div class="ct-av" role="status" style="animation:none">${ic('alerta', 20)}<div><b>${esc(l.join('; '))}</b>Confira a lista ou atualize a declaração. Você pode emitir mesmo assim.</div></div>` : '';
    };
    el.addEventListener('input', () => { erro(el, ''); dif(); });
    const entrada = el.querySelector('[data-arq]');
    let qual = 0;
    const guarda = (i, f) => { if (!f) return; if (f.size > MAX || !/\.pdf$/i.test(f.name)) { erro(el, 'O arquivo da declaração precisa ser um PDF de até 10 MB.'); return; } erro(el, ''); arqs[i] = f; el.querySelector(`[data-arqs="${i}"]`).innerHTML = linhaArq(i); };
    el.addEventListener('click', (e) => {
      const t = e.target.closest('[data-troca]'); const x = e.target.closest('[data-tira]');
      if (t) { qual = Number(t.dataset.troca); entrada.value = ''; entrada.click(); }
      if (x) { const i = Number(x.dataset.tira); if (arqs[i]) delete arqs[i]; else tira[i] = true; el.querySelector(`[data-arqs="${i}"]`).innerHTML = linhaArq(i); el.querySelector(`[data-arqs="${i}"] button`).focus(); }
    });
    entrada.addEventListener('change', () => guarda(qual, entrada.files[0]));
    el.addEventListener('dragover', (e) => e.preventDefault());
    el.addEventListener('drop', (e) => { e.preventDefault(); const z = e.target.closest('[data-arqs]'); if (z) guarda(Number(z.dataset.arqs), e.dataTransfer.files[0]); });
    el.querySelector('[data-cancela]').addEventListener('click', () => fecha());
    el.querySelector('[data-salva]').addEventListener('click', () => grava(el, async () => {
      const r = await envia('/declaracoes', D.places.map((p, i) => ({ place: p.name, animals: n(i), date: el.querySelector(`[name=d${i}]`).value, remove_file: !!tira[i] && !arqs[i] })), Object.fromEntries(Object.entries(arqs).map(([i, f]) => [`pdf_${i}`, f])));
      fecha(); recebe(r); if (depois) depois();
    }));
    dif();
  }

  // ------------------------------------------------------------ conferir e emitir
  let assina = null;
  function abreConf() {
    const s = assina || D.signer; const tecs = D.signer.technicians || [];
    const gs = grupos();
    const t = D.totals;
    const cv = (a, b, w, bt = '') => `<div class="smv-cv"><span${w ? ' class="is-w"' : ''}>${ic(w ? 'alerta' : 'ok', 16, 2.2)}</span><div><b>${esc(a)}</b><small>${esc(b)}</small></div>${bt}</div>`;
    const ver = (k, t2) => `<button type="button" class="smv-ln" data-vai="${k}">${t2}</button>`;
    const preso = gs.filter((g) => g.lien !== 'nao');
    const outro = gs.filter((g) => g.share < 100);
    const faltam = gs.filter((g) => g.missing.length);
    const difs = diferencas();
    const el = janela({
      titulo: 'Conferir e emitir', sub: D.places.length > 1 ? 'Um documento só, com os animais separados por imóvel.' : 'Confira antes de gerar o PDF para assinar.', foco: '[data-smv-conf]', aoFechar: () => { assina = le(); },
      corpo: `<div>${cv(`${pl(t.animals, 'animal', 'animais')}, ${rs(t.total)}`, lista(D.places.map((p) => p.name)))}
        ${D.client.document ? '' : cv('CPF do cliente não informado', 'Complete no cadastro do cliente', 1, `<a class="smv-ln" href="/sisgeo/clientes?ficha=${D.client.id}">Completar</a>`)}
        ${D.brand.label ? cv(`Marca na ${D.brand.label}`, D.brand.version ? 'Desenho incluído no documento' : 'Sem o desenho da marca', !D.brand.version, D.brand.version ? '' : ver('marca', 'Enviar')) : cv('Marca a ferro não informada', 'O documento sai sem a marca', 1, ver('marca', 'Informar'))}
        ${faltam.map((g) => cv(`${nomeGrupo(g)}: falta informar`, lista(g.missing), 1, ver(g.id, 'Completar'))).slice(0, 4).join('')}${faltam.length > 4 ? cv(`Mais ${pl(faltam.length - 4, 'grupo', 'grupos')} com dados faltando`, 'Saem com um traço no documento', 1) : ''}
        ${preso.length ? cv(`${lista(preso.map(nomeGrupo))} com dívida`, preso.map((g) => (g.lien_holder || 'Credor não informado') + (g.lien_contract ? `, contrato ${g.lien_contract}` : '')).filter((x, i, a) => a.indexOf(x) === i).join('; ')) : ''}
        ${outro.length ? cv(`${lista(outro.map(nomeGrupo))} com outro dono`, outro.map((g) => g.partner_name || 'Nome não informado').filter((x, i, a) => a.indexOf(x) === i).join(', ')) : ''}
        ${difs.length ? cv(difs.join('; '), 'A emissão não fica travada', 1, ver('decl', 'Ver')) : ''}</div>
        <div class="smv-g">${campo('company', 'Empresa', s.company, { c: 'is-3' })}${(tecs.length ? combo : campo)('name', 'Técnico responsável', s.name, { c: 'is-3', max: 120 })}${campo('role', 'Profissão', s.role, { c: 'is-3', ph: 'Ex.: Engenheiro agrônomo', max: 80 })}${campo('registry', 'Registro (CREA ou CFTA)', s.registry, { c: 'is-3', max: 40 })}</div>
        <div class="smv-ks">${chave2('checked', 'O produtor conferiu os dados', 'Sem isso o documento não é emitido', false)}</div>`,
      pe: `<button type="button" class="ct-b" data-cancela>Voltar</button><button type="button" class="ct-b is-p" data-emite disabled>${ic('doc', 17)}Emitir PDF</button>`,
    });
    const le = () => Object.fromEntries(['company', 'name', 'role', 'registry'].map((k) => [k, el.querySelector(`[name=${k}]`).value.trim()]));
    // Trocou o técnico por outro do cadastro da empresa: a profissão e o registro vão junto.
    if (tecs.length) ligaCombos(el, () => tecs.map((t) => t.name), () => { const n = chave(el.querySelector('[name=name]').value); const t = tecs.find((x) => chave(x.name) === n); if (t && n !== atual) { el.querySelector('[name=role]').value = t.role; el.querySelector('[name=registry]').value = t.registry; } atual = n; });
    let atual = chave(s.name);
    const ok = el.querySelector('[name=checked]'); const bt = el.querySelector('[data-emite]');
    ok.addEventListener('change', () => { bt.disabled = !ok.checked; });
    el.querySelector('[data-cancela]').addEventListener('click', () => fecha());
    el.addEventListener('click', (e) => { const b = e.target.closest('[data-vai]'); if (!b) return; assina = le(); const k = b.dataset.vai; if (k === 'marca') abreMarca(abreConf); else if (k === 'decl') abreDecl(abreConf); else abreGrupo(acha(k), '', { depois: abreConf }); });
    bt.addEventListener('click', () => grava(el, async () => {
      const r = await envia('/emitir', { ...le(), checked: ok.checked });
      fecha(); assina = null; recebe(r);
      const a = document.createElement('a'); a.href = `${base}/emitidas/${r.id}/pdf`; a.download = ''; document.body.appendChild(a); a.click(); a.remove();
    }));
  }

  // ------------------------------------------------------------ cliques da página
  pg.addEventListener('click', async (e) => {
    const b = (s) => e.target.closest(s);
    let x;
    if ((x = b('[data-smv-exclui]'))) abreExclui(acha(x.dataset.smvExclui));
    else if ((x = b('[data-smv-corrige]'))) abreGrupo(acha(x.dataset.smvCorrige));
    else if (b('[data-smv-trazer]')) abreTrazer(''); else if ((x = b('[data-smv-add]'))) abreGrupo(null, x.dataset.smvAdd === '' ? '' : D.places[Number(x.dataset.smvAdd)].name);
    else if (b('[data-smv-marca]')) abreMarca();
    else if (b('[data-smv-decl]')) abreDecl();
    else if ((x = b('[data-smv-im]'))) { imSel = Number(x.dataset.smvIm); pinta(); const f = pg.querySelector(`.smv-ims [data-smv-im="${imSel}"]`); if (f) f.focus({ preventScroll: true }); }
    else if (b('[data-smv-emitidas]')) { const t = pg.querySelector('[data-smv-todas]') || pg.querySelector('.smv-3 .smv-c:last-child'); if (t) t.scrollIntoView({ behavior: reduz ? 'auto' : 'smooth', block: 'center' }); }
    else if (b('[data-smv-conf]')) abreConf();
    else if (b('[data-smv-todas]')) { verTodas = !verTodas; pinta(); pg.querySelector('[data-smv-todas]').focus(); } else if ((x = b('[data-smv-copia]'))) { x.disabled = true; try { recebe(await envia('/copiar')); } catch (er) { x.disabled = false; avisa(er.message); } }
  });
  document.addEventListener('dragover', (e) => { if (e.dataTransfer && [...e.dataTransfer.types].includes('Files')) e.preventDefault(); });
  document.addEventListener('drop', (e) => e.preventDefault());
  pinta();
})();
