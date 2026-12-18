/* SiSGeo · peças do cadastro do imóvel usadas em Novo imóvel, na edição e na janela do laudo:
   campos, gavetas por partes (por cima da tela, sem perder o que já foi preenchido) e escolha do perímetro. */
window.SisgeoImovel = (() => {
  const reduce = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const P = {
    x: 'm6 6 12 12M18 6 6 18', check: 'M5 12l5 5 9-11', up: 'M12 16V4M7 9l5-5 5 5M4 20h16', info: 'M12 21a9 9 0 1 0 0-18 9 9 0 0 0 0 18zM12 11v5M12 8h.01',
    user: 'M9 12a4 4 0 1 0 0-8 4 4 0 0 0 0 8zM2 21c0-4 3-6 7-6s7 2 7 6M19 8v6M16 11h6', undo: 'M9 14 4 9l5-5M4 9h10a6 6 0 0 1 0 12h-3', chev: 'm9 6 6 6-6 6', trash: 'M4 7h16M10 11v6M14 11v6M6 7l1 13h10l1-13M9 7V4h6v3',
    doc: 'M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8zM14 3v5h5', casa: 'M3 21h18M5 21V10l7-5 7 5v11M9 21v-6h6v6',
    refresh: 'M3 12a9 9 0 0 1 15.5-6.3L21 8M21 3v5h-5M21 12a9 9 0 0 1-15.5 6.3L3 16M3 21v-5h5',
  };
  const ic = (k, s = 18, sw = 1.9) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${sw}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  const ESTADOS = { AC: 'Acre', AL: 'Alagoas', AP: 'Amapá', AM: 'Amazonas', BA: 'Bahia', CE: 'Ceará', DF: 'Distrito Federal', ES: 'Espírito Santo', GO: 'Goiás', MA: 'Maranhão', MT: 'Mato Grosso', MS: 'Mato Grosso do Sul', MG: 'Minas Gerais', PA: 'Pará', PB: 'Paraíba', PR: 'Paraná', PE: 'Pernambuco', PI: 'Piauí', RJ: 'Rio de Janeiro', RN: 'Rio Grande do Norte', RS: 'Rio Grande do Sul', RO: 'Rondônia', RR: 'Roraima', SC: 'Santa Catarina', SP: 'São Paulo', SE: 'Sergipe', TO: 'Tocantins' };
  const ATIVIDADES = [['agricultura', 'Café e lavoura'], ['pecuaria', 'Pecuária de corte']];

  // ------------------------------------------------------------ números, máscaras e endereço
  const num = (n) => Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const lerNum = (t) => { const s = String(t || '').replace(/\./g, '').replace(',', '.'); return s && !Number.isNaN(Number(s)) ? Number(s) : null; };
  const num4 = (n) => Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: 4, maximumFractionDigits: 4 });
  // Área com 4 casas (150,4322 ha): é o que os cartórios aceitam na matrícula.
  const mascaraHa = (el) => { const d = el.value.replace(/\D/g, '').replace(/^0+/, '').slice(0, 13); el.value = d ? num4(Number(d) / 10000) : ''; };
  // CCIR: só os números vão para o banco; a máscara 000.000.000.000-0 é só da tela
  const mascaraCcir = (v) => {
    const d = String(v || '').replace(/\D+/g, '').slice(0, 13);
    return [[0, 3], [3, 6], [6, 9], [9, 12]].reduce((s, [a, b]) => s + (d.length > a ? (a ? '.' : '') + d.slice(a, b) : ''), '') + (d.length > 12 ? '-' + d[12] : '');
  };
  const mascaraDoc = (el) => {
    const d = el.value.replace(/\D/g, '').slice(0, 14);
    el.value = d.length <= 11
      ? d.replace(/(\d{3})(\d)/, '$1.$2').replace(/(\d{3})(\d)/, '$1.$2').replace(/(\d{3})(\d{1,2})$/, '$1-$2')
      : d.replace(/^(\d{2})(\d{3})(\d{3})(\d{4})(\d{0,2})$/, '$1.$2.$3/$4-$5').replace(/-$/, '');
  };
  const mascaraFone = (el) => {
    const d = el.value.replace(/\D/g, '').slice(0, 11);
    if (d.length <= 2) { el.value = d ? `(${d}` : ''; return; }
    const rest = d.slice(2); const cut = d.length === 11 ? 5 : 4;
    el.value = `(${d.slice(0, 2)}) ${rest.length > cut ? `${rest.slice(0, cut)}-${rest.slice(cut)}` : rest}`;
  };
  // Nome do imóvel padronizado ("fAzenDa bELa vIsta" vira "Fazenda Bela Vista"). Mesma regra de app/services/property_names.py.
  const MINUSCULAS = new Set(['de', 'da', 'do', 'das', 'dos', 'e', 'em', 'na', 'no', 'nas', 'nos', 'a', 'o', 'as', 'os', 'ao', 'à', 'com', 'para', 'por', 'ou']);
  const ABREVIADAS = new Set(['sr', 'dr', 'jr', 'st', 'km', 'mr', 'prof']);
  const nome = (valor) => {
    const t = String(valor == null ? '' : valor).replace(/\s+/g, ' ').trim().slice(0, 160).trim().normalize('NFC').toLowerCase().replace(/[’`]/g, "'");
    const total = (t.match(/[\p{L}\p{N}]+/gu) || []).length;
    let i = -1;
    return t.replace(/[\p{L}\p{N}]+/gu, (w, pos) => {
      i += 1;
      if (w === 'd' && t[pos + 1] === "'") return i ? 'd' : 'D';
      if (w === 's' && t[pos - 1] === "'") return 's';
      if (MINUSCULAS.has(w) && i > 0 && i < total - 1) return w;
      if (/\p{N}/u.test(w) || /^x{0,3}(ix|iv|v?i{0,3})$/.test(w)) return w.toUpperCase();
      if (w.length <= 4 && !ABREVIADAS.has(w) && !/[aeiouyáàâãéêíóôõúü]/.test(w)) return w.toUpperCase();
      return w[0].toUpperCase() + w.slice(1);
    });
  };
  const arrumaNome = (el) => el.addEventListener('change', () => { el.value = nome(el.value); });
  const separaLocal = (text) => {
    const t = String(text || '').trim();
    const m = t.match(/^(.*?)[\s,·\-/|(]+([A-Za-z]{2})\)?$/);
    if (m && ESTADOS[m[2].toUpperCase()]) return { uf: m[2].toUpperCase(), municipio: m[1].trim() };
    if (ESTADOS[t.toUpperCase()]) return { uf: t.toUpperCase(), municipio: '' };
    return { uf: '', municipio: t };
  };
  const juntaLocal = (uf, municipio) => [String(municipio || '').trim(), uf].filter(Boolean).join(', ');
  const cidades = {};
  const carregaCidades = async (uf, lista) => {
    lista.innerHTML = '';
    if (!uf) return;
    try {
      if (!cidades[uf]) {
        const res = await fetch(`/sisgeo/municipios?uf=${encodeURIComponent(uf)}`, { credentials: 'same-origin' });
        cidades[uf] = res.ok ? ((await res.json()).municipalities || []) : [];
      }
      lista.innerHTML = cidades[uf].map((c) => `<option value="${esc(c)}"></option>`).join('');
    } catch { /* sem a lista, o município continua livre para digitar */ }
  };

  const envia = async (url, csrf, campos) => {
    const body = new FormData();
    body.append('csrf_token', csrf);
    Object.entries(campos || {}).forEach(([k, v]) => { (Array.isArray(v) ? v : [v]).forEach((x) => { if (x != null) body.append(k, x); }); });
    let res;
    try { res = await fetch(url, { method: 'POST', body, credentials: 'same-origin' }); } catch { throw new Error('Sem conexão com o servidor. Confira a internet e tente de novo.'); }
    const out = await res.json().catch(() => ({}));
    if (!res.ok || !out.ok) throw new Error(out.message || 'Não consegui concluir agora. Tente de novo em alguns minutos.');
    return out;
  };

  // ------------------------------------------------------------ campos
  let seq = 0;
  const campo = (name, label, value, o = {}) => {
    const id = `gi-${name}-${seq += 1}`;
    return `<div class="gi-f${o.cls ? ` ${o.cls}` : ''}"><label class="gi-lab" for="${id}">${esc(label)}${o.obrig ? ' <i aria-hidden="true">*</i>' : ''}${o.doCar ? '<span class="gi-src" data-gi-docar hidden>Do CAR</span>' : ''}</label>`
      + `<input id="${id}" class="gi-in${o.mono ? ' is-mono' : ''}" name="${name}" value="${esc(value || '')}" ${o.attrs || ''}${o.obrig ? ' required' : ''}>${o.ajuda ? `<span class="gi-help">${esc(o.ajuda)}</span>` : ''}</div>`;
  };
  const haAttr = 'inputmode="numeric" maxlength="18" placeholder="0,0000" autocomplete="off" data-gi-ha';
  const opcoesCliente = (clientes, sel) => `<option value="">Sem cliente</option>${clientes.map((c) => `<option value="${c.id}"${String(c.id) === String(sel || '') ? ' selected' : ''}>${esc(c.name)}</option>`).join('')}`;
  const campoCliente = (clientes, sel) => {
    const id = `gi-cli-${seq += 1}`;
    return `<div class="gi-f"><label class="gi-lab" for="${id}">Cliente</label><div class="gi-inl"><select class="gi-in" id="${id}" name="client_id" data-gi-cliente>${opcoesCliente(clientes, sel)}</select>`
      + `<button type="button" class="gi-btn" data-gi-novo-cliente aria-label="Novo cliente">${ic('user', 17)}<span>Novo<span class="gi-so-d"> cliente</span></span></button></div>`
      + '<span class="gi-help">Produtor ou empresa para quem você faz o laudo. O nome sai no laudo.</span></div>';
  };
  const camposIdent = (v, doCar, ajudaArea, soNome) => {
    const req = soNome ? '' : ' <i aria-hidden="true">*</i>';
    const n = seq += 1;
    const src = doCar ? '<span class="gi-src" data-gi-docar hidden>Do CAR</span>' : '';
    return `${campo('name', 'Nome do imóvel', v.name, { obrig: true, doCar, attrs: 'maxlength="160" placeholder="Ex.: Fazenda Água Limpa" autocomplete="off" data-gi-nome' })}
      <div class="gi-g2"><div class="gi-f"><label class="gi-lab" for="gi-uf-${n}">Estado${req}${src}</label><select class="gi-in" id="gi-uf-${n}" name="uf" data-gi-uf${soNome ? '' : ' required'}><option value="">Selecione o estado</option>${Object.entries(ESTADOS).map(([k, t]) => `<option value="${k}"${k === v.uf ? ' selected' : ''}>${t}</option>`).join('')}</select></div>
      <div class="gi-f"><label class="gi-lab" for="gi-mun-${n}">Município${req}${src}</label><input class="gi-in" id="gi-mun-${n}" name="municipio" value="${esc(v.municipio || '')}" maxlength="120" autocomplete="off" list="gi-cid-${n}" placeholder="Escolha o município" data-gi-mun${soNome ? '' : ' required'}><datalist id="gi-cid-${n}" data-gi-cidades></datalist></div></div>
      <div class="gi-g2">${campo('declared_area_ha', 'Área total (ha)', v.declared_area_ha ? num4(v.declared_area_ha) : '', { obrig: !soNome, doCar, ajuda: ajudaArea, attrs: haAttr })}</div>`;
  };
  // grade própria (12 colunas): CCIR e ITR lado a lado; matrícula com livro, folha e data na mesma linha; cartório na largura toda
  const camposRegistro = (v, doCar) => `<div class="gi-reg">`
    + campo('ccir_number', 'CCIR', mascaraCcir(v.ccir_number), { doCar, cls: 'is-6', ajuda: 'Certificado de Cadastro de Imóvel Rural, do Incra.', attrs: 'maxlength="17" inputmode="numeric" placeholder="000.000.000.000-0" autocomplete="off" data-gi-ccir' })
    + campo('itr_number', 'ITR / NIRF / CIB', v.itr_number, { doCar, cls: 'is-6', ajuda: 'Número do imóvel na Receita Federal.', attrs: 'maxlength="100" placeholder="0.000.000-0" autocomplete="off"' })
    + campo('registration', 'Matrícula', v.registration, { doCar, cls: 'is-4', attrs: 'maxlength="120" placeholder="Número" autocomplete="off"' })
    // livro, folha e data do registro: saem no contrato de cessão; a leitura da certidão preenche quando estão vazios
    + campo('registration_book', 'Livro', v.registration_book, { cls: 'is-2', attrs: 'maxlength="20" placeholder="2-VV" autocomplete="off"' })
    + campo('registration_sheet', 'Folha', v.registration_sheet, { cls: 'is-2', attrs: 'maxlength="20" placeholder="054" autocomplete="off"' })
    + campo('registration_date', 'Data do registro', v.registration_date, { cls: 'is-4', attrs: 'inputmode="numeric" maxlength="10" placeholder="dd/mm/aaaa" autocomplete="off" data-gi-data' })
    + campo('registry_office', 'Cartório de registro', v.registry_office, { doCar, cls: 'is-12', attrs: 'maxlength="180" placeholder="Ex.: Registro de Imóveis de…" autocomplete="off"' })
    + '</div>';
  const camposArea = (v, doCar) => `<div class="gi-g2">${campo('legal_reserve_ha', 'Reserva legal (ha)', v.legal_reserve_ha ? num4(v.legal_reserve_ha) : '', { doCar, ajuda: 'Conforme o recibo do CAR', attrs: haAttr })}${campo('app_ha', 'APP (ha)', v.app_ha ? num4(v.app_ha) : '', { doCar, ajuda: 'Conforme o recibo do CAR', attrs: haAttr })}</div>`;
  const camposAtividade = (v) => {
    const on = String(v.activities || '').split(',');
    return `<div class="gi-f" role="group" aria-label="Atividades da fazenda"><span class="gi-lab">Atividades da fazenda</span><div class="gi-chks">${ATIVIDADES.map(([k, t]) => `<label class="gi-chk"><span class="dt-chk"><input type="checkbox" class="dt-check" data-gi-atv value="${k}"${on.includes(k) ? ' checked' : ''}></span>${t}</label>`).join('')}</div></div>`;
  };
  const campoObs = (v) => { const n = seq += 1; return `<div class="gi-f"><label class="gi-lab" for="gi-obs-${n}">Observações gerais</label><textarea class="gi-in" id="gi-obs-${n}" name="notes" rows="3" maxlength="1500" placeholder="Acesso, ponto de referência, contato do administrador…">${esc(v.notes || '')}</textarea></div>`; };

  // Liga máscaras, municípios e o botão Novo cliente de um trecho de formulário.
  const liga = (el, o = {}) => {
    el.querySelectorAll('[data-gi-ha]').forEach((i) => i.addEventListener('input', () => mascaraHa(i)));
    el.querySelectorAll('[data-gi-data]').forEach((i) => i.addEventListener('input', () => mascaraData(i)));
    el.querySelectorAll('[data-gi-ccir]').forEach((i) => i.addEventListener('input', () => { i.value = mascaraCcir(i.value); }));
    el.querySelectorAll('[data-gi-nome]').forEach(arrumaNome);
    const uf = el.querySelector('[data-gi-uf]');
    if (uf) {
      const lista = el.querySelector('[data-gi-cidades]');
      uf.addEventListener('change', () => carregaCidades(uf.value, lista));
      carregaCidades(uf.value, lista);
    }
    const novo = el.querySelector('[data-gi-novo-cliente]');
    if (novo) {
      novo.addEventListener('click', () => abrir('cliente', {
        csrf: o.csrf, sub: 'Depois de salvar, você volta para o imóvel.', cidade: uf && uf.value ? juntaLocal(uf.value, el.querySelector('[data-gi-mun]').value) : '',
        aoSalvar: (out) => {
          if (o.clientes) o.clientes(out.data.clients);
          el.querySelector('[data-gi-cliente]').innerHTML = opcoesCliente(out.data.clients, out.id);
          if (o.avisa) o.avisa('Cliente cadastrado e já escolhido.');
        },
      }));
    }
  };
  const le = (el) => {
    const out = {};
    el.querySelectorAll('input[name],select[name],textarea[name]').forEach((i) => { out[i.name] = i.matches('[data-gi-nome]') ? nome(i.value) : i.value.trim(); });
    if (el.querySelector('[data-gi-atv]')) out.activities = [...el.querySelectorAll('[data-gi-atv]:checked')].map((i) => i.value).join(',');
    if ('uf' in out) { out.location = juntaLocal(out.uf, out.municipio); }
    return out;
  };
  // Devolve a mensagem do primeiro campo que falta e põe o cursor nele.
  const falta = (el, semArea) => {
    const msgs = { name: 'Informe o nome do imóvel.', uf: 'Escolha o estado.', municipio: 'Informe o município.', declared_area_ha: 'Informe a área total do imóvel.' };
    let first = '';
    el.querySelectorAll('[required]').forEach((i) => {
      const bad = !i.value.trim() && !(semArea && i.name === 'declared_area_ha');
      i.setAttribute('aria-invalid', String(bad));
      if (bad && !first) { first = msgs[i.name] || 'Preencha o campo.'; i.focus(); }
    });
    return first;
  };

  // ------------------------------------------------------------ gavetas
  const pilha = [];
  const abreGaveta = ({ titulo, sub, corpo, salvar = 'Salvar', larga, centro, classe, semRodape, pronto, aoEnviar }) => {
    // Editar imóvel e o cliente são modais no centro da tela; o que abre por cima dele também fica no centro.
    const noCentro = centro || (pilha.length > 0 && pilha[pilha.length - 1].centro);
    const host = document.createElement('div');
    host.className = 'gi';
    const t = `gi-t-${seq += 1}`;
    host.innerHTML = `<div class="gi-scrim"></div><section class="gi-dr${larga ? ' is-wide' : ''}${noCentro ? ' is-centro' : ''}${classe ? ` ${classe}` : ''}" role="dialog" aria-modal="true" aria-labelledby="${t}"><form novalidate style="display:contents">
      <div class="gi-dr-h"><div><h2 class="gi-h2" id="${t}">${esc(titulo)}</h2><p class="gi-desc">${esc(sub || '')}</p></div><button type="button" class="gi-x" data-gi-fecha aria-label="Fechar">${ic('x', 18, 2)}</button></div>
      <div class="gi-dr-b"><div class="gi-box is-err" role="alert" data-gi-erro hidden></div>${corpo}</div>
      <div class="gi-dr-f"${semRodape ? ' hidden' : ''}><button type="button" class="gi-btn" data-gi-fecha>Cancelar</button><button type="submit" class="gi-btn is-primary">${esc(salvar)}</button></div></form></section>`;
    document.body.appendChild(host);
    const z = 1300 + pilha.length * 10;
    const scrim = host.querySelector('.gi-scrim'); const dr = host.querySelector('.gi-dr');
    scrim.style.zIndex = z; dr.style.zIndex = z + 1;
    const antes = document.activeElement;
    const go = host.querySelector('[type=submit]');
    const erro = (m) => { const e = host.querySelector('[data-gi-erro]'); e.textContent = m || ''; e.hidden = !m; if (m) host.querySelector('.gi-dr-b').scrollTop = 0; };
    const g = {
      host, corpo: host.querySelector('.gi-dr-b'), erro, fechada: false, centro: noCentro,
      fecha(forca) {
        if (g.fechada || (go.disabled && !forca)) return;
        g.fechada = true;
        pilha.splice(pilha.indexOf(g), 1);
        scrim.classList.remove('is-on'); dr.classList.remove('is-on');
        setTimeout(() => host.remove(), reduce ? 0 : 240);
        if (antes && document.contains(antes)) antes.focus({ preventScroll: true });
      },
    };
    pilha.push(g);
    host.querySelectorAll('[data-gi-fecha]').forEach((b) => b.addEventListener('click', () => g.fecha()));
    scrim.addEventListener('click', () => g.fecha());
    host.querySelector('form').addEventListener('submit', async (e) => {
      e.preventDefault();
      e.stopPropagation();
      if (go.disabled) return;
      erro('');
      go.disabled = true; go.textContent = 'Salvando…';
      try { if (await aoEnviar(g) !== false) g.fecha(true); } catch (err) { erro(err.message); }
      go.disabled = false; go.textContent = salvar;
    });
    requestAnimationFrame(() => { scrim.classList.add('is-on'); dr.classList.add('is-on'); });
    if (pronto) pronto(g);
    setTimeout(() => { const f = g.corpo.querySelector('input:not([type=file]):not([type=checkbox]),select'); if (f && !g.fechada) f.focus({ preventScroll: true }); }, reduce ? 0 : 260);
    return g;
  };
  // Esc e Tab valem só para a gaveta de cima; a janela de baixo não fecha junto.
  window.addEventListener('keydown', (e) => {
    const g = pilha[pilha.length - 1];
    if (!g) return;
    if (document.querySelector('dialog[open]')) { if (e.key === 'Escape') e.stopImmediatePropagation(); return; } // o modal da busca cuida do próprio teclado
    if (e.key === 'Escape') { e.preventDefault(); e.stopImmediatePropagation(); g.fecha(); return; }
    if (e.key !== 'Tab') return;
    const f = [...g.host.querySelectorAll('button,input,select,textarea,a[href]')].filter((x) => !x.disabled && x.offsetParent);
    if (!f.length) return;
    const last = f[f.length - 1];
    if (!g.host.contains(document.activeElement)) { e.preventDefault(); f[0].focus(); } else if (e.shiftKey && document.activeElement === f[0]) { e.preventDefault(); last.focus(); } else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); f[0].focus(); }
  }, true);

  const achouCar = (d) => `<div class="gi-box is-ok">${ic('check', 18, 2.2)}<div><b>Imóvel encontrado no CAR</b>${esc([d.location, d.area_label].filter(Boolean).join(' · '))}</div></div>`;
  // Os servidores do CAR só respondem a acessos do Brasil e o nosso servidor fica fora: o navegador busca direto no
  // SICAR e o servidor confere a resposta. Sem resposta aqui (null), o servidor tenta sozinho.
  const carNoNavegador = async (numero) => {
    const c = String(numero || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
    if (c.length < 16) return null;
    const cod = `${c.slice(0, 2)}-${c.slice(2, 9)}-${c.slice(9)}`;
    const q = new URLSearchParams({ service: 'WFS', version: '1.0.0', request: 'GetFeature', typeName: `sicar:sicar_imoveis_${c.slice(0, 2).toLowerCase()}`,
      CQL_FILTER: `cod_imovel='${cod}'`, outputFormat: 'application/json', maxFeatures: '2' });
    // O banco do SICAR vive sobrecarregado ("too many connections"): metade das respostas vem com erro em
    // menos de 0,1 s. Tenta de novo, por até 8 s; falha de rede (bloqueio) não adianta repetir.
    const ctl = new AbortController(); const t = setTimeout(() => ctl.abort(), 8000);
    try {
      for (let i = 0; i < 8; i += 1) {
        if (i) await new Promise((ok) => setTimeout(ok, 250 + i * 150));
        const r = await fetch(`https://geoserver.car.gov.br/geoserver/sicar/wfs?${q}`, { signal: ctl.signal, credentials: 'omit' });
        const txt = await r.text();
        if (r.ok && txt.trim().startsWith('{')) return txt;
      }
      return null;
    } catch { return null; } finally { clearTimeout(t); }
  };
  const buscaCar = async (csrf, numero) => envia('/sisgeo/perimetro', csrf, { mode: 'car', car: numero, car_dados: await carNoNavegador(numero) }).then((o) => o.data);
  // Registro do imóvel no INCRA (SIGEF): { nome, cadastro: { ccir, matricula, cartorio } }, com textos vazios quando não há
  // registro ou a área tem vários imóveis. Sem resposta do INCRA, volta null.
  const registroNoIncra = (csrf, geometry) => envia('/sisgeo/sigef', csrf, { geometry: JSON.stringify(geometry) }).then((o) => (o.data.available ? o.data.grupos : null)).catch(() => null);
  // Preenche um campo vazio e mostra de onde veio. O que a pessoa digitou nunca é trocado. Devolve se preencheu.
  const preenche = (el, valor, origem) => {
    if (!valor || el.value.trim()) return false;
    el.value = valor;
    el.dataset.giAuto = valor;
    el.setAttribute('aria-invalid', 'false');
    const selo = el.closest('.gi-f').querySelector('[data-gi-docar]');
    if (selo) { selo.textContent = origem; selo.hidden = false; }
    return true;
  };
  // Tira só o que foi preenchido sozinho e ninguém mudou.
  const desfaz = (el) => {
    if (el.dataset.giAuto && el.value === el.dataset.giAuto) {
      el.value = '';
      const selo = el.closest('.gi-f').querySelector('[data-gi-docar]');
      if (selo) selo.hidden = true;
    }
    delete el.dataset.giAuto;
  };
  // Compara sem ligar para pontos, acentos e maiúsculas: "304.026" e "304026" são o mesmo número.
  const limpo = (v) => String(v || '').normalize('NFD').replace(/[^\p{L}\p{N}]/gu, '').toLowerCase();
  const poe = (x, rotulo, valor, origem) => ({ rotulo, valor, entrou: preenche(x, valor, origem), mantido: !!valor && limpo(x.value) !== limpo(valor) });
  const quantos = (lista) => lista.filter((x) => x.entrou).length;
  // Põe no cadastro o que veio do INCRA e da Receita (só em campo vazio) e devolve o que o modal da busca mostra.
  // `f(nome)` acha o campo. Inscrição cancelada na Receita não é usada.
  const poeRegistros = (f, g) => {
    const c = (g && g.cadastro) || {};
    const receita = (g && g.dono && g.dono.cafir) || {};
    const cancelado = receita.situacao_categoria === 'cancelado';
    const doNome = poe(f('name'), 'Nome do imóvel', g && g.nome, 'Do INCRA');
    const doItr = poe(f('itr_number'), 'ITR / NIRF / CIB', cancelado ? '' : c.itr, 'Da Receita');
    const doIncra = [['ccir_number', 'CCIR', c.ccir], ['registration', 'Matrícula', c.matricula], ['registry_office', 'Cartório', c.cartorio]].map(([n, t, v]) => ({ ...poe(f(n), t, v, 'Do INCRA'), larga: n === 'registry_office' }));
    const dados = [doNome, ...doIncra].filter((x) => x.valor);
    const naReceita = [doItr, { rotulo: 'Situação', valor: receita.situacao }].filter((x) => x.valor);
    return { c, receita, cancelado, achou: quantos([doItr, ...doIncra]),
      tela: { nome: f('name').value.trim(), dados, preenchidos: quantos(dados), receita: c.ccir ? { cancelado, fora: !!(g && g.receita_fora), dados: doItr.valor ? naReceita : [], preenchidos: quantos([doItr]) } : null } };
  };
  const areasDoCar = (el, d) => ['legal_reserve_ha', 'app_ha'].forEach((n) => { const i = el.querySelector(`[name="${n}"]`); desfaz(i); preenche(i, d[n] && num4(d[n]), 'Do CAR'); });

  /* abrir(parte, { csrf, imovel, clientes, aoSalvar, avisa, sub })
     Com imovel.id grava no cadastro; sem id devolve só os valores (laudo de área ainda não cadastrada). */
  // ------------------------------------------------------------ ler documento do cliente (CNH, RG, Cartão CNPJ, comprovante)
  // Arrastou um arquivo sobre a janela: a área cresce. Soltou: o documento é lido à vista e os campos se preenchem em sequência.
  const DOC_IC = '<svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="3" y="4" width="18" height="16" rx="3"/><circle cx="9" cy="11" r="2"/><path d="M14 9h4M14 13h4M6.5 16c.6-1.3 1.5-2 2.5-2s1.9.7 2.5 2"/></svg>';
  const DOC_TIPOS = 'Foto ou PDF de CNH, RG, Cartão CNPJ ou comprovante de residência.';
  const LEITOR = `<div class="ge-doc" data-doc-drop data-solta data-est="pronto">
      <div class="ge-doc-p is-linha"><div><div class="ge-doc-l"><span class="ge-doc-i">${DOC_IC}${ic('check', 20, 2.6)}</span>
        <div class="ge-doc-t" role="status"><b data-doc-tit>Preencher por documento</b><small data-doc-sub>${DOC_TIPOS}</small></div>
        <button type="button" class="ge-doc-b" data-doc-pick>Ler documento</button></div></div></div>
      <div class="ge-doc-p is-solta" aria-hidden="true"><div><div class="ge-doc-a"><svg class="ge-doc-fo" viewBox="0 0 76 92" width="62" height="75" fill="none" stroke="currentColor" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"><path class="ge-doc-fp" d="M8 2h40l20 20v62a6 6 0 0 1-6 6H8a6 6 0 0 1-6-6V8a6 6 0 0 1 6-6z"/><path d="M48 2v20h20"/><path data-doc-seta d="M35 40v28M24 58l11 11 11-11"/></svg><b data-doc-st></b><small data-doc-ss></small></div></div></div>
      <div class="ge-doc-p is-cena"><div><div class="ge-doc-c no-dark"><div class="ge-doc-m" aria-hidden="true"><div class="ge-doc-pg" data-doc-pg></div></div>
        <div class="ge-doc-n"><b data-doc-cn tabindex="-1"></b><p data-doc-cs aria-live="polite"></p><ul data-doc-ac></ul></div></div></div></div>
      <input type="file" accept="image/*,application/pdf,.pdf" data-doc-file hidden>
    </div>
    <div data-doc-msg role="alert" class="ge-doc-err" hidden></div>
    <div class="ge-gd" data-guarda role="group" aria-label="Documentos para guardar na ficha"><div><ul data-guarda-l></ul></div></div>`;
  const tamanho = (b) => (b >= 1048576 ? `${(b / 1048576).toFixed(1).replace('.', ',')} MB` : `${Math.max(1, Math.round(b / 1024))} KB`);
  const MAX_GUARDA = 6;
  // Cada documento lido entra aqui já marcado; só vai para a ficha ao salvar o cliente, e quem não quiser desmarca.
  const ligaGuarda = (g) => {
    const cx = g.corpo.querySelector('[data-guarda]'); const ul = cx.querySelector('ul'); const lista = [];
    return {
      poe(file, nomeDoc) {
        if (lista.length >= MAX_GUARDA) return;
        const n = lista.filter((x) => x.base === nomeDoc).length;
        const it = { file, base: nomeDoc, nome: n ? `${nomeDoc} (${n + 1})` : nomeDoc, vai: true };
        lista.push(it);
        const li = document.createElement('li');
        li.innerHTML = `<label><span class="dt-chk"><input type="checkbox" class="dt-check" checked></span><span class="ge-gd-t"><b>Guardar ${esc(it.nome)} na ficha do cliente</b><small>${ehPdf(file) ? 'PDF' : 'Foto'} · ${tamanho(file.size)} · dá para baixar depois</small></span></label>`;
        li.querySelector('input').addEventListener('change', (e) => { it.vai = e.target.checked; });
        ul.append(li);
        requestAnimationFrame(() => cx.classList.add('is-on'));
      },
      valores() { const v = lista.filter((x) => x.vai); return { documento: v.map((x) => x.file), documento_nome: v.map((x) => x.nome) }; },
    };
  };
  const ehPdf = (f) => f.type === 'application/pdf' || /\.pdf$/i.test(f.name || '');
  const ehHeic = (f) => /hei[cf]/i.test(f.type) || /\.hei[cf]$/i.test(f.name || '');
  const ehFoto = (f) => /^image\//.test(f.type) || ehHeic(f);
  const carrega = (url) => new Promise((ok, nao) => { const i = new Image(); i.onload = () => ok(i); i.onerror = nao; i.src = url; });
  // Foto grande ou do iPhone (HEIC) vira um JPG leve no próprio aparelho: sobe mais rápido e o leitor consegue abrir.
  const preparaFoto = async (f, img) => {
    if (!ehHeic(f) && f.size < 2.5e6) return f;
    if (!img) { if (ehHeic(f)) throw new Error('Esta foto está no formato HEIC do iPhone, que não abre neste navegador. Envie em JPG, PNG ou PDF.'); return f; }
    const k = Math.min(1, 2000 / Math.max(img.naturalWidth, img.naturalHeight));
    const cv = document.createElement('canvas'); cv.width = Math.round(img.naturalWidth * k); cv.height = Math.round(img.naturalHeight * k);
    cv.getContext('2d').drawImage(img, 0, 0, cv.width, cv.height);
    const blob = await new Promise((r) => { cv.toBlob(r, 'image/jpeg', 0.88); });
    return blob ? new File([blob], 'documento.jpg', { type: 'image/jpeg' }) : f;
  };
  const LETRAS = 'ABCDEFGHKMNPRSTUVXZ0123456789';
  // O campo já recebe o valor certo; por cima, o texto se decifra letra por letra, como na busca pelo CAR.
  const decifraCampo = (el) => {
    const caixa = el.closest('.ge-c'); const texto = el.value;
    if (!caixa || !texto) return;
    const capa = document.createElement('em'); capa.className = 'ge-dec'; capa.setAttribute('aria-hidden', 'true');
    caixa.append(capa); caixa.classList.add('is-dec');
    const passo = Math.max(0.9, texto.length / 18); let k = 0; let tempo = 0;
    const fim = () => { clearInterval(tempo); capa.remove(); caixa.classList.remove('is-dec'); el.removeEventListener('input', fim); el.removeEventListener('focus', fim); };
    const pinta = () => { const certo = Math.floor((k - 4) * passo); if (certo >= texto.length) { fim(); return; } capa.textContent = [...texto].map((c, j) => (j < certo || ' .,-/()@'.includes(c) ? c : LETRAS[(k * 7 + j * 5) % LETRAS.length])).join(''); k += 1; };
    el.addEventListener('input', fim); el.addEventListener('focus', fim);
    tempo = setInterval(pinta, 36); pinta();
  };
  const chegam = (els) => els.forEach((el, i) => {
    const campo = el.matches('input');
    if (reduce) return;
    el.style.setProperty('--i', i); el.classList.add('ge-chega');
    el.addEventListener('animationend', (e) => { if (e.animationName === 'ge-chega') el.classList.remove('ge-chega'); });
    if (campo) setTimeout(() => { if (el.isConnected) decifraCampo(el); }, i * 170);
  });

  function leitor(g, csrf, preenche, guarda) {
    const $ = (s) => g.corpo.querySelector(s);
    const cx = $('[data-doc-drop]'); const pick = $('[data-doc-pick]'); const finp = $('[data-doc-file]'); const msg = $('[data-doc-msg]');
    const espera = (ms) => new Promise((r) => { setTimeout(r, reduce ? 0 : ms); });
    let base = 'pronto'; let lendo = false; let sai = 0;
    const est = (v) => { cx.dataset.est = v; };
    const volta = (v) => { const foco = cx.contains(document.activeElement); est(v); pick.disabled = false; if (foco) pick.focus({ preventScroll: true }); };
    const erro = (t) => { msg.textContent = t || ''; msg.hidden = !t; };
    const topo = () => g.corpo.scrollTo({ top: 0, behavior: reduce ? 'auto' : 'smooth' });

    const ler = async (file) => {
      if (!file || lendo) return;
      erro('');
      if (!ehPdf(file) && !ehFoto(file)) { est(base); erro('Este arquivo não serve. Envie uma foto ou um PDF do documento.'); return; }
      lendo = true; pick.disabled = true;
      const pg = $('[data-doc-pg]'); const cn = $('[data-doc-cn]'); const cs = $('[data-doc-cs]'); const ac = $('[data-doc-ac]');
      const url = ehFoto(file) ? URL.createObjectURL(file) : '';
      cx.classList.remove('is-achou'); ac.innerHTML = '<li></li><li></li><li></li>';
      pg.className = 'ge-doc-pg is-pdf'; pg.innerHTML = '<i></i><i></i><i></i><i></i><i></i><i></i>';
      cn.textContent = 'Lendo o documento'; cs.textContent = 'Abrindo o arquivo…';
      est('lendo'); topo(); cn.focus({ preventScroll: true });
      const falas = [[900, 'Procurando o nome e o CPF ou CNPJ…'], [3200, 'Procurando datas e endereço…'], [8000, 'Está quase. Fotos maiores levam um pouco mais.']].map(([ms, t]) => setTimeout(() => { cs.textContent = t; }, ms));
      try {
        const img = url ? await carrega(url).catch(() => null) : null;
        if (img) { pg.className = `ge-doc-pg${img.naturalHeight > img.naturalWidth ? ' is-pe' : ''}`; pg.replaceChildren(img); }
        const fd = new FormData();
        fd.set('csrf_token', csrf);
        const pronto = url ? await preparaFoto(file, img) : file;
        fd.set('arquivo', pronto);
        const pede = async () => {
          let res;
          try { res = await fetch('/sisgeo/clientes/ler-documento', { method: 'POST', body: fd, credentials: 'same-origin', headers: { Accept: 'application/json' } }); } catch { throw new Error('Sem conexão com a internet. Confira e tente de novo.'); }
          const out = await res.json().catch(() => ({}));
          if (!res.ok || !out.ok) throw new Error(out.message || 'Não foi possível ler este documento. Tente de novo ou digite à mão.');
          return out.data || {};
        };
        // A resposta pode vir na hora: a leitura dura o mínimo para ser vista.
        const [data] = await Promise.all([pede(), espera(1800)]);
        if (g.fechada) return;
        falas.forEach(clearTimeout);
        const nomes = data.filled_labels || []; const tipo = data.document_type || 'Documento';
        const conta = `${nomes.length} ${nomes.length === 1 ? 'campo encontrado' : 'campos encontrados'}`;
        cx.classList.add('is-achou'); cn.textContent = tipo; cs.textContent = conta;
        ac.innerHTML = nomes.map((x, i) => `<li style="--i:${i}">${ic('check', 13, 3)}${esc(x)}</li>`).join('');
        await espera(1100 + nomes.length * 90);
        if (g.fechada) return;
        base = 'feito'; volta(base);
        $('[data-doc-tit]').textContent = `${tipo}: ${conta}`;
        $('[data-doc-sub]').textContent = 'Confira antes de salvar. Nada foi salvo ainda.';
        pick.textContent = 'Ler outro';
        guarda.poe(pronto, data.file_label || tipo);
        await espera(260);
        if (g.fechada) return;
        const els = preenche(data.fields || {});
        chegam(els);
        // O endereço fica mais abaixo: depois dos primeiros campos, a janela desce até ele.
        const ult = els[els.length - 1];
        if (ult && !ult.matches('input')) { await espera(els.length * 170 + 500); if (!g.fechada && !g.corpo.contains(document.activeElement.closest('.ge-c'))) ult.scrollIntoView({ block: 'nearest', behavior: reduce ? 'auto' : 'smooth' }); }
      } catch (e) {
        if (!g.fechada) { volta(base); erro(e.message || 'Não foi possível ler este documento. Tente de novo ou digite à mão.'); pick.textContent = 'Tentar de novo'; }
      } finally {
        falas.forEach(clearTimeout); lendo = false; pick.disabled = false;
        if (url) setTimeout(() => URL.revokeObjectURL(url), 1000);
      }
    };

    pick.addEventListener('click', () => { finp.value = ''; finp.click(); });
    finp.addEventListener('change', () => ler(finp.files[0]));

    // Vale soltar em qualquer ponto da tela enquanto a janela está aberta; a página de baixo não recebe o arquivo.
    const arquivos = (e) => e.dataTransfer && [...e.dataTransfer.types].includes('Files');
    const paraDeArrastar = () => { clearTimeout(sai); if (cx.dataset.est === 'solta') est(base); };
    const arrasta = (e) => {
      if (!arquivos(e)) return;
      e.preventDefault(); e.stopPropagation();
      if (lendo) { e.dataTransfer.dropEffect = 'none'; return; }
      const it = [...(e.dataTransfer.items || [])].filter((i) => i.kind === 'file');
      const ruim = it.length > 1 ? ['Solte um arquivo por vez', 'Frente e verso podem ir em duas leituras.'] : it.length && it[0].type && !/^image\/|^application\/pdf$/.test(it[0].type) ? ['Este arquivo não serve', 'Use uma foto ou um PDF do documento.'] : null;
      e.dataTransfer.dropEffect = ruim ? 'none' : 'copy';
      const [a, b] = ruim || ['Solte o documento aqui', 'Vale em qualquer lugar da janela, até 10 MB.'];
      if ($('[data-doc-st]').textContent !== a) { $('[data-doc-st]').textContent = a; $('[data-doc-ss]').textContent = b; $('[data-doc-seta]').setAttribute('d', ruim ? 'M25 45l20 20M45 45 25 65' : 'M35 40v28M24 58l11 11 11-11'); }
      cx.classList.toggle('is-ruim', !!ruim);
      if (cx.dataset.est !== 'solta') { erro(''); est('solta'); topo(); }
      clearTimeout(sai); sai = setTimeout(paraDeArrastar, 450);
    };
    g.host.addEventListener('dragenter', arrasta);
    g.host.addEventListener('dragover', arrasta);
    g.host.addEventListener('drop', (e) => {
      if (!arquivos(e)) return;
      e.preventDefault(); e.stopPropagation();
      const f = e.dataTransfer.files;
      if (lendo) return;
      clearTimeout(sai);
      if (f.length > 1) { est(base); erro('Solte um arquivo por vez.'); return; }
      ler(f[0]);
    });
  }

  // ------------------------------------------------------------ documento de identificação do cliente (recolhido, tudo opcional)
  // O que cada tipo tem além do número. Mesma lista de ID_DOC_TYPES em app/services/area_records.py.
  const DOCS = {
    cnh: { nome: 'CNH', num: 'Número de registro', tem: ['expiry', 'rg', 'issuer'] },
    rg: { nome: 'RG', num: 'Número do RG', tem: ['issuer'] },
    cin: { nome: 'CIN', longo: 'CIN (nova identidade)', num: 'Número (o mesmo do CPF)', tem: ['expiry', 'issuer'] },
    passaporte: { nome: 'Passaporte', num: 'Número do passaporte', tem: ['expiry'] },
    rnm: { nome: 'RNM', longo: 'RNM (estrangeiro)', num: 'Número do RNM', tem: ['expiry'] },
    profissional: { nome: 'Carteira profissional', longo: 'Carteira profissional (CREA, OAB…)', num: 'Número do registro', tem: ['issuer'] },
  };
  // sai nos contratos de cessão do imóvel; a mesma lista de app/services/area_cessions.py
  const ESTADO_CIVIL = ['Solteiro', 'Solteira', 'Casado', 'Casada', 'União estável', 'Divorciado', 'Divorciada', 'Viúvo', 'Viúva', 'Separado judicialmente', 'Separada judicialmente'];
  const CH_ID = ['type', 'number', 'expiry', 'rg', 'issuer', 'issuer_state'];
  const mascaraData = (el) => { const x = el.value.replace(/\D+/g, '').slice(0, 8); el.value = x.length > 4 ? `${x.slice(0, 2)}/${x.slice(2, 4)}/${x.slice(4)}` : x.length > 2 ? `${x.slice(0, 2)}/${x.slice(2)}` : x; };
  const dataDe = (t) => { const m = String(t || '').match(/^(\d{2})\/(\d{2})\/(\d{4})$/); if (!m) return null; const d = new Date(+m[3], +m[2] - 1, +m[1], 23, 59, 59); return d.getDate() === +m[1] && d.getMonth() === +m[2] - 1 ? d : null; };
  // Linhas prontas para a ficha do cliente: [rótulo, valor].
  const linhasDoc = (c) => {
    const t = DOCS[c.id_doc_type];
    if (!t) return [];
    const v = dataDe(c.id_doc_expiry);
    return [[t.nome, c.id_doc_number], ['Validade', c.id_doc_expiry && `${c.id_doc_expiry}${v && v < new Date() ? ' (vencida)' : ''}`], ['Identidade', c.id_doc_rg],
      ['Órgão emissor', [c.id_doc_issuer, c.id_doc_issuer_state].filter(Boolean).join('/')]].filter(([, x], i) => !i || x);
  };
  const campoSel = (rotulo, name, opcoes, valor, classe) => `<label class="ge-c is-sel ${classe || ''}"><select name="${name}">${opcoes.map(([v, t]) => `<option value="${v}"${v === (valor || '') ? ' selected' : ''}>${esc(t)}</option>`).join('')}</select><span>${rotulo}</span>${ic('chev', 16, 2)}</label>`;
  const camposDoc = (c, S) => {
    const E = window.SisgeoEndereco;
    return `<div class="ge-id" data-id>
      <button type="button" class="ge-id-b" aria-expanded="false" aria-controls="ge-id-p" data-id-abre><span class="ge-doc-i">${DOC_IC}</span><span class="ge-id-t"><b>Documento de identificação</b><small data-id-res></small></span><span class="ge-id-s">${ic('chev', 18, 2)}</span></button>
      <div class="ge-id-p" id="ge-id-p"><div><div class="ge-idg">
        ${campoSel('Tipo do documento', 'id_doc_type', [['', 'Escolha o tipo'], ...Object.entries(DOCS).map(([k, d]) => [k, d.longo || d.nome])], c.id_doc_type, 'is-3')}
        ${E.campo('Número', 'name="id_doc_number" maxlength="30" spellcheck="false"', c.id_doc_number, S, 'is-3')}
        ${E.campo('Validade (opcional)', 'name="id_doc_expiry" inputmode="numeric" maxlength="10"', c.id_doc_expiry, S, 'is-3')}
        <button type="button" class="ge-lk" data-id-rg>Incluir a identidade que está na CNH</button>
        ${E.campo('Identidade (RG)', 'name="id_doc_rg" maxlength="30" spellcheck="false"', c.id_doc_rg, S, 'is-3')}
        ${E.campo('Órgão emissor', 'name="id_doc_issuer" maxlength="20" autocapitalize="characters" spellcheck="false"', c.id_doc_issuer, S, 'is-2')}
        ${campoSel('UF', 'id_doc_issuer_state', [['', '–'], ...Object.keys(ESTADOS).map((u) => [u, u])], c.id_doc_issuer_state, 'is-1')}
        <p class="ge-id-v" role="status" data-id-venc hidden></p>
      </div></div></div></div>`;
  };
  const ligaDoc = (g) => {
    const cx = g.corpo.querySelector('[data-id]'); const bt = cx.querySelector('[data-id-abre]'); const maisRg = cx.querySelector('[data-id-rg]');
    const f = Object.fromEntries(CH_ID.map((k) => [k, cx.querySelector(`[name="id_doc_${k}"]`)]));
    const num1 = f.number.closest('.ge-c').querySelector('span');
    let comRg = !!(f.rg.value || f.issuer.value || f.issuer_state.value);
    const mostra = (el, v) => { if (el.hidden === !v) return; el.hidden = !v; el.classList.toggle('ge-vira', v); };
    const valores = () => Object.fromEntries(CH_ID.map((k) => [`id_doc_${k}`, f[k].value.trim()]));
    const pinta = () => {
      const t = DOCS[f.type.value]; const tem = t ? t.tem : []; const cnh = f.type.value === 'cnh';
      cx.querySelector('.ge-idg').dataset.tipo = f.type.value;
      num1.textContent = t ? t.num : 'Número';
      f.number.inputMode = cnh || f.type.value === 'cin' ? 'numeric' : 'text';
      const iden = tem.includes('issuer') && (!cnh || comRg);
      mostra(f.number.closest('.ge-c'), !!t); mostra(f.expiry.closest('.ge-c'), tem.includes('expiry'));
      mostra(maisRg, cnh && !comRg); mostra(f.rg.closest('.ge-c'), cnh && comRg);
      mostra(f.issuer.closest('.ge-c'), iden); mostra(f.issuer_state.closest('.ge-c'), iden);
      const v = tem.includes('expiry') ? dataDe(f.expiry.value) : null; const venc = !!v && v < new Date();
      const av = cx.querySelector('[data-id-venc]'); av.hidden = !venc; av.textContent = venc ? `Este documento venceu em ${f.expiry.value}. Você pode salvar assim mesmo.` : '';
      cx.querySelector('[data-id-res]').textContent = !t ? 'CNH, RG ou outro. Opcional.' : [t.nome, f.number.value.trim(), v && `${venc ? 'venceu em' : 'vale até'} ${f.expiry.value}`].filter(Boolean).join(' · ');
    };
    const abre = (v) => { cx.classList.toggle('is-on', v); bt.setAttribute('aria-expanded', String(v)); };
    bt.addEventListener('click', () => abre(!cx.classList.contains('is-on')));
    maisRg.addEventListener('click', () => { comRg = true; pinta(); f.rg.focus(); });
    f.expiry.addEventListener('input', () => { mascaraData(f.expiry); f.expiry.removeAttribute('aria-invalid'); });
    f.number.addEventListener('input', () => { if (f.type.value === 'cnh') f.number.value = f.number.value.replace(/\D/g, '').slice(0, 11); });
    cx.addEventListener('input', pinta); cx.addEventListener('change', pinta);
    pinta(); cx.querySelectorAll('.ge-vira').forEach((x) => x.classList.remove('ge-vira'));
    return {
      // Veio da leitura: abre a parte recolhida e devolve os campos que mudaram. Outro tipo de documento começa do zero.
      poe(fld) {
        if (!fld.id_doc_type || !DOCS[fld.id_doc_type]) return [];
        if (f.type.value !== fld.id_doc_type) { CH_ID.forEach((k) => { f[k].value = ''; }); comRg = false; }
        const novos = CH_ID.filter((k) => fld[`id_doc_${k}`]).map((k) => { f[k].value = fld[`id_doc_${k}`]; return f[k]; });
        comRg = comRg || !!(f.rg.value || f.issuer.value || f.issuer_state.value);
        pinta(); abre(true);
        return novos;
      },
      // Data digitada pela metade: mostra onde está.
      falta() {
        const t = DOCS[f.type.value]; const x = f.expiry.value.trim();
        if (!t || !t.tem.includes('expiry') || !x || dataDe(x)) return '';
        abre(true); f.expiry.setAttribute('aria-invalid', 'true'); f.expiry.focus();
        return 'Confira a validade do documento. Use dia, mês e ano, como 10/05/2030.';
      },
      valores,
    };
  };

  // Guardar um documento na ficha do cliente, ou trocar o nome e o arquivo de um já guardado (o.doc).
  function guardaDocumento(o) {
    const d = o.doc; let arq = null;
    return abreGaveta({
      titulo: d ? 'Trocar documento' : 'Guardar documento', sub: o.cliente.name, salvar: d ? 'Salvar' : 'Guardar', centro: true, classe: 'ge-m',
      corpo: `<button type="button" class="gi-drop" data-solta>${ic('up', 26)}<b data-ar-t>${d ? 'Escolher outro arquivo' : 'Escolher o arquivo'}</b><span data-ar-s>${d ? 'Sem escolher, fica o arquivo que já está guardado.' : 'Foto ou PDF, até 10 MB. Também dá para soltar aqui.'}</span></button>
        <input type="file" accept="image/*,application/pdf,.pdf" data-ar hidden>
        <label class="ge-c"><input type="text" name="nome" autocomplete="off" maxlength="60" placeholder=" " value="${esc(d ? d.name : '')}"><span>Nome do documento</span></label>
        <div class="ge-sg" role="group" aria-label="Nomes mais usados">${['CNH', 'RG', 'CPF', 'Comprovante de residência', 'Cartão CNPJ', 'Procuração'].map((x) => `<button type="button" data-sg>${x}</button>`).join('')}</div>`,
      pronto: (g) => {
        const $ = (s) => g.corpo.querySelector(s);
        const inp = $('[data-ar]'); const bt = $('[data-solta]'); const nm = $('[name=nome]');
        const pega = async (f) => {
          if (!f) return;
          g.erro('');
          if (!ehPdf(f) && !ehFoto(f)) { g.erro('Este arquivo não serve. Envie uma foto ou um PDF do documento.'); return; }
          const url = ehPdf(f) ? '' : URL.createObjectURL(f);
          try {
            const novo = url ? await preparaFoto(f, await carrega(url).catch(() => null)) : f;
            if (novo.size > 10 * 1024 * 1024) throw new Error('O arquivo passa de 10 MB. Envie um menor.');
            arq = novo;
            $('[data-ar-t]').textContent = f.name || 'Arquivo escolhido'; $('[data-ar-s]').textContent = `${ehPdf(f) ? 'PDF' : 'Foto'} · ${tamanho(novo.size)} · toque para trocar`;
            bt.classList.add('is-tem');
          } catch (e) { g.erro(e.message); } finally { if (url) URL.revokeObjectURL(url); }
        };
        bt.addEventListener('click', () => { inp.value = ''; inp.click(); });
        inp.addEventListener('change', () => pega(inp.files[0]));
        ['dragenter', 'dragover'].forEach((t) => g.host.addEventListener(t, (e) => { e.preventDefault(); bt.classList.add('is-sobre'); }));
        g.host.addEventListener('dragleave', (e) => { if (!g.host.contains(e.relatedTarget)) bt.classList.remove('is-sobre'); });
        g.host.addEventListener('drop', (e) => { e.preventDefault(); e.stopPropagation(); bt.classList.remove('is-sobre'); pega(e.dataTransfer.files[0]); });
        g.corpo.addEventListener('click', (e) => { const s = e.target.closest('[data-sg]'); if (s) { nm.value = s.textContent; nm.focus(); } });
      },
      aoEnviar: async (g) => {
        const nm = g.corpo.querySelector('[name=nome]');
        if (!d && !arq) { g.erro('Escolha uma foto ou um PDF do documento.'); g.corpo.querySelector('[data-solta]').focus(); return false; }
        if (!nm.value.trim()) { g.erro('Dê um nome ao documento, como CNH ou RG.'); nm.focus(); return false; }
        o.aoSalvar(await envia(`/sisgeo/clientes/${o.cliente.id}/documentos`, o.csrf, { nome: nm.value.trim(), documento_id: d ? d.id : null, arquivo: arq }));
        return true;
      },
    });
  }

  function abrir(parte, o) {
    const im = o.imovel || {};
    const grava = async (campos) => {
      if (!im.id) { o.aoSalvar({ valores: campos }); return; }
      o.aoSalvar(await envia('/sisgeo/imoveis/salvar', o.csrf, { id: im.id, ...campos }));
    };
    if (parte === 'cliente') {
      const c = o.cliente || {};
      const E = window.SisgeoEndereco; const S = { esc, reduce, separaLocal, abreGaveta };
      let ender; let idDoc; let guarda;
      return abreGaveta({
        titulo: c.id ? 'Editar cliente' : 'Novo cliente', sub: o.sub || 'Produtor ou empresa para quem você faz os laudos.', salvar: 'Salvar cliente', centro: true, classe: 'ge-m',
        corpo: LEITOR
          + E.campo('Nome completo ou razão social', 'name="name" maxlength="160" aria-required="true"', c.name, S)
          + `<div class="ge-g2">${E.campo('CPF ou CNPJ (opcional)', 'name="document" inputmode="numeric" maxlength="18" data-doc', c.document_label, S)}${E.campo('Telefone (opcional)', 'name="phone" inputmode="tel" maxlength="15" data-fone', c.phone, S)}</div>`
          + `<div class="ge-g2">${E.campo('Data de nascimento (opcional)', 'name="birth_date" inputmode="numeric" maxlength="10" data-nasc', c.birth_date_label, S)}${E.campo('E-mail (opcional)', 'name="email" inputmode="email" maxlength="160" autocapitalize="none"', c.email, S)}</div>`
          + `<div class="ge-g2">${campoSel('Estado civil (opcional)', 'marital_status', [['', 'Não informado'], ...ESTADO_CIVIL.map((x) => [x, x])], c.marital_status)}</div>`
          + camposDoc(c, S)
          + `<div class="ge-cima"><h3>Endereço</h3><span class="ge-op">Opcional</span></div><div class="ge" data-ge></div>
            <label class="ge-c"><textarea name="notes" rows="2" maxlength="1500" placeholder=" ">${esc(c.notes || '')}</textarea><span>Observações (opcional)</span></label>`,
        pronto: (g) => {
          const d = g.corpo.querySelector('[data-doc]'); d.addEventListener('input', () => mascaraDoc(d));
          const f = g.corpo.querySelector('[data-fone]'); f.addEventListener('input', () => mascaraFone(f));
          const b = g.corpo.querySelector('[data-nasc]');
          b.addEventListener('input', () => mascaraData(b));
          idDoc = ligaDoc(g);
          guarda = ligaGuarda(g);
          const n = g.corpo.querySelector('[name=name]'); n.addEventListener('input', () => { if (n.value.trim() && n.getAttribute('aria-invalid') === 'true') { n.removeAttribute('aria-invalid'); g.erro(''); } });
          const geEl = g.corpo.querySelector('[data-ge]');
          ender = E.monta(geEl, c, S, { cidade: o.cidade });

          // o que veio do documento entra nos campos, um depois do outro
          leitor(g, o.csrf, (fld) => {
            const ordem = [['[name=name]', fld.name], ['[data-doc]', fld.document_label || fld.document, mascaraDoc], ['[data-fone]', fld.phone, mascaraFone], ['[data-nasc]', fld.birth_date_label], ['[name=email]', fld.email]];
            // Comprovante de residência pode estar no nome de outra pessoa: só completa o que está vazio.
            const soVazio = !fld.id_doc_type && String(fld.document || '').replace(/\D+/g, '').length !== 14;
            let mantidos = 0;
            const cheios = ordem.map(([sel, val, mascara]) => {
              const el = val && g.corpo.querySelector(sel);
              if (!el) return null;
              if (soVazio && el.value.trim()) { if (limpo(el.value) !== limpo(val)) mantidos += 1; return null; }
              el.value = val; if (mascara) mascara(el);
              return el;
            }).filter(Boolean);
            if (fld.name && n.getAttribute('aria-invalid') === 'true') { n.removeAttribute('aria-invalid'); g.erro(''); }
            cheios.push(...idDoc.poe(fld));
            if (fld.postal_code || fld.street || fld.city || fld.district) {
              const tem = ender.valor() || {};
              const novo = { reference: tem.reference || '' };
              ['postal_code', 'street', 'number', 'complement', 'district', 'city', 'state'].forEach((k) => { novo[k] = fld[k] || tem[k] || ''; });
              ender = E.monta(geEl, novo, S, { cidade: o.cidade });
              cheios.push(...geEl.children);
            }
            if (mantidos) g.corpo.querySelector('[data-doc-sub]').textContent = 'O que já estava preenchido foi mantido. Confira antes de salvar.';
            return cheios;
          }, guarda);
        },
        aoEnviar: async (g) => {
          const v = le(g.corpo);
          const n = g.corpo.querySelector('[name=name]');
          n.setAttribute('aria-invalid', String(!v.name));
          if (!v.name) { g.erro('Informe o nome do cliente.'); n.focus(); return false; }
          const semData = idDoc.falta();
          if (semData) { g.erro(semData); return false; }
          const falta = ender.falta();
          if (falta) { g.erro(falta); ender.foca(); return false; }
          o.aoSalvar(await envia('/sisgeo/clientes/salvar', o.csrf, { ...v, ...idDoc.valores(), ...ender.valor(), ...guarda.valores(), id: c.id || '' }));
          return true;
        },
      });
    }
    if (parte === 'documento') return guardaDocumento(o);
    if (parte === 'imovel') return editaImovel(im, grava, o);
    if (parte === 'identificacao') {
      const loc = separaLocal(im.location);
      return abreGaveta({
        titulo: 'Editar identificação', sub: 'Cliente, nome, localização e área.',
        corpo: campoCliente(o.clientes || [], im.client_id) + camposIdent({ ...im, ...loc, declared_area_ha: im.total_area_ha }, false, im.has_geometry ? `A análise usa a área do mapa: ${im.area_label}.` : '', true) + camposAtividade(im) + campoObs(im),
        pronto: (g) => liga(g.corpo, { csrf: o.csrf, clientes: o.aoMudarClientes, avisa: o.avisa }),
        aoEnviar: async (g) => {
          const m = falta(g.corpo, true);
          if (m) { g.erro(m); return false; }
          const v = le(g.corpo);
          delete v.uf; delete v.municipio;
          await grava(v);
          return true;
        },
      });
    }
    if (parte === 'registros') {
      return abreGaveta({ titulo: 'Registros do imóvel', sub: 'Números oficiais da propriedade.', corpo: camposRegistro(im), aoEnviar: async (g) => { await grava(le(g.corpo)); return true; } });
    }
    if (parte === 'car') {
      return abreGaveta({
        titulo: 'CAR do imóvel', sub: 'Consulte e complete com o recibo.',
        corpo: `<div class="gi-f"><label class="gi-lab" for="gi-carn">Número do CAR</label><div class="gi-inl"><input id="gi-carn" class="gi-in is-mono" name="car_number" value="${esc(im.car_number || '')}" maxlength="80" spellcheck="false" autocomplete="off" placeholder="UF-0000000-XXXX…"><button type="button" class="gi-btn" data-gi-consulta>Consultar</button></div><span class="gi-help">Nada muda no imóvel até você salvar.</span></div><div data-gi-achou></div>${camposArea(im, true)}`,
        pronto: (g) => {
          liga(g.corpo);
          g.corpo.addEventListener('input', (e) => { const s = e.target.closest('.gi-f')?.querySelector('[data-gi-docar]'); if (s) s.hidden = true; });
          const b = g.corpo.querySelector('[data-gi-consulta]'); const inp = g.corpo.querySelector('#gi-carn');
          b.addEventListener('click', async () => {
            if (!inp.value.trim()) { g.erro('Informe o número do CAR.'); inp.focus(); return; }
            g.erro(''); b.disabled = true; b.textContent = 'Consultando…';
            try { const d = await buscaCar(o.csrf, inp.value.trim()); inp.value = d.car_number || inp.value; g.corpo.querySelector('[data-gi-achou]').innerHTML = achouCar(d); areasDoCar(g.corpo, d); } catch (err) { g.corpo.querySelector('[data-gi-achou]').innerHTML = ''; g.erro(err.message); }
            b.disabled = false; b.textContent = 'Consultar';
          });
        },
        aoEnviar: async (g) => { await grava(le(g.corpo)); return true; },
      });
    }
    if (parte === 'perimetro') {
      let per;
      // .zip baixado no portal do CAR: grava junto a reserva legal, a APP e o número do CAR, só onde o cadastro está vazio
      const doArquivoCar = () => {
        const a = per && per.modo() === 'arquivo' ? per.arquivoLido() : null;
        if (!a || !a.from_car_file) return null;
        const x = {};
        if (a.legal_reserve_ha && im.legal_reserve_ha == null) x.legal_reserve_ha = num4(a.legal_reserve_ha);
        if (a.app_ha && im.app_ha == null) x.app_ha = num4(a.app_ha);
        if (a.car_number && !im.car_number) x.car_number = a.car_number;
        const t = [x.legal_reserve_ha && `reserva legal ${x.legal_reserve_ha} ha`, x.app_ha && `APP ${x.app_ha} ha`, x.car_number && 'o número do CAR'].filter(Boolean);
        x.nota = t.length ? `Do arquivo do CAR, também vamos gravar: ${t.join(', ')}.`
          : a.legal_reserve_ha || a.app_ha ? 'A reserva legal e a APP do cadastro ficam como estão. Para trocar, use Editar imóvel.' : 'O arquivo do CAR não trouxe reserva legal nem APP.';
        return x;
      };
      return abreGaveta({
        titulo: 'Perímetro no mapa', sub: im.has_geometry ? `Hoje: ${im.area_label} · ${im.geometry_source || 'mapa do imóvel'}. O novo entra no lugar.` : 'É o contorno que o SiSGeo analisa.', larga: true, centro: o.centro, salvar: 'Salvar perímetro',
        corpo: '<div data-gi-per></div><p class="gi-desc" data-gi-carq hidden style="margin-top:12px"></p>',
        pronto: (g) => {
          const nota = g.corpo.querySelector('[data-gi-carq]');
          const mostra = () => { const x = doArquivoCar(); nota.hidden = !x; nota.textContent = x ? x.nota : ''; };
          per = perimetro(g.corpo.querySelector('[data-gi-per]'), { csrf: o.csrf, carNumero: () => im.car_number, local: () => separaLocal(im.location), erro: g.erro, mudou: mostra, doCar: mostra });
        },
        aoEnviar: async (g) => {
          const v = await per.valor();
          if (!v) { g.erro(per.modo() ? 'Marque pelo menos 3 cantos no mapa ou escolha o arquivo.' : 'Escolha como informar o perímetro.'); return false; }
          const { nota, ...extra } = doArquivoCar() || {};
          await grava({ ...v.campos, ...extra });
          return true;
        },
      });
    }
    return null;
  }

  // ------------------------------------------------------------ Editar imóvel: o cadastro inteiro num modal
  // A busca pelo CAR usa o mesmo modal do Novo imóvel e só completa o que está vazio. Vai para o servidor só o que mudou.
  function editaImovel(im, grava, o) {
    let antes = {}; let car = null; let usaPer = false;
    const valores = (g) => { const v = le(g.corpo); delete v.uf; delete v.municipio; return v; };
    const linhaPer = (g) => {
      const t = usaPer ? `${num4(car.area_ha)} ha, do CAR. Entra no mapa ao salvar.` : im.has_geometry ? `${im.area_label} · ${im.geometry_source || 'mapa do imóvel'}` : 'Sem perímetro. É o contorno que o SiSGeo analisa.';
      g.corpo.querySelector('[data-gi-linha-per]').innerHTML = `<div><h3 class="gi-h3">Perímetro no mapa</h3><p class="gi-desc">${esc(t)}</p></div><button type="button" class="gi-btn" data-gi-troca-per>${im.has_geometry ? 'Trocar' : 'Informar'}</button>`;
    };
    return abreGaveta({
      titulo: 'Editar imóvel', sub: im.name, larga: true, centro: true, salvar: 'Salvar alterações',
      corpo: `<div class="gi-carbox" style="margin:0"><h3 class="gi-h2">Completar pelo CAR</h3><p class="gi-desc">Buscamos no CAR, no INCRA e na Receita e preenchemos só o que estiver vazio. O que você já informou não muda.</p>
          <div class="gi-inl" style="margin-top:12px"><input class="gi-in is-mono" name="car_number" value="${esc(im.car_number || '')}" aria-label="Número do CAR" maxlength="80" spellcheck="false" autocomplete="off" placeholder="UF-0000000-XXXX…"><button type="button" class="gi-btn" data-gi-busca>Buscar dados</button></div></div>
        <div class="gi-col"><h3 class="gi-h2">Identificação</h3>${campoCliente(o.clientes || [], im.client_id)}${camposIdent({ ...im, ...separaLocal(im.location), declared_area_ha: im.total_area_ha }, true, im.has_geometry ? `A análise usa a área do mapa: ${im.area_label}.` : '', true)}</div>
        <div class="gi-grp gi-per-l" style="margin:4px 0 0" data-gi-linha-per></div>
        <div class="gi-grp" style="margin:4px 0 0"><h3 class="gi-h2" style="margin-bottom:12px">Registros do imóvel</h3>${camposRegistro(im, true)}</div>
        <div class="gi-grp" style="margin:4px 0 0"><h3 class="gi-h2" style="margin-bottom:12px">Áreas do CAR</h3>${camposArea(im, true)}</div>
        <div class="gi-grp gi-col" style="margin:4px 0 0">${camposAtividade(im)}${campoObs(im)}</div>`,
      pronto: (g) => {
        const f = (n) => g.corpo.querySelector(`[name="${n}"]`);
        const inp = f('car_number'); const b = g.corpo.querySelector('[data-gi-busca]');
        liga(g.corpo, { csrf: o.csrf, clientes: o.aoMudarClientes, avisa: o.avisa });
        linhaPer(g);
        antes = valores(g);
        const AUTO = ['name', 'uf', 'municipio', 'declared_area_ha', 'ccir_number', 'itr_number', 'registration', 'registry_office', 'legal_reserve_ha', 'app_ha'];
        const limpa = () => { car = null; usaPer = false; AUTO.map(f).forEach(desfaz); linhaPer(g); };
        const registros = async (d, tela) => {
          const r = await registroNoIncra(o.csrf, d.geometry);
          if (car !== d || g.fechada) return;
          if (!r) tela.incraFora(); else tela.incra(poeRegistros(f, r).tela);
        };
        // Fechado o modal, os campos que ele preencheu acendem no formulário.
        const pousa = () => {
          b.focus({ preventScroll: true });
          const novos = AUTO.map(f).filter((x) => x.dataset.giAuto && x.value === x.dataset.giAuto);
          novos.forEach((x, i) => { x.style.setProperty('--i', i); x.classList.add('bc-pousa'); x.addEventListener('animationend', () => x.classList.remove('bc-pousa'), { once: true }); });
          if (novos.length) novos[0].scrollIntoView({ block: 'center', behavior: reduce ? 'auto' : 'smooth' });
        };
        const busca = async () => {
          const numero = inp.value.trim();
          if (!numero) { g.erro('Informe o número do CAR para buscar os dados.'); inp.focus(); return; }
          g.erro(''); b.disabled = true; b.textContent = 'Buscando…';
          let falha = '';
          const tela = window.SisgeoBusca.abrir({ numero: numero.toUpperCase(), denovo: () => registros(car, tela),
            aoFechar: (estado) => { if (g.fechada) return; if (estado === 'erro') { g.erro(falha); inp.focus(); } else pousa(); } });
          try {
            const d = await buscaCar(o.csrf, numero);
            if (g.fechada) return;
            limpa();
            car = d; usaPer = !im.has_geometry;
            inp.value = d.car_number || numero;
            const loc = separaLocal(d.location); const uf = f('uf'); const mun = f('municipio');
            const livre = !mun.value.trim() && (!uf.value || uf.value === loc.uf);
            if (livre) { if (preenche(uf, loc.uf, 'Do CAR')) uf.dispatchEvent(new Event('change')); preenche(mun, loc.municipio, 'Do CAR'); }
            const ha = (n) => (n ? num4(n) : '');
            const area = poe(f('declared_area_ha'), 'Área total', ha(d.area_ha), 'Do CAR');
            const areas = [['legal_reserve_ha', 'Reserva legal'], ['app_ha', 'APP']].map(([n, t]) => poe(f(n), t, ha(d[n]), 'Do CAR'));
            const comHa = (x) => ({ ...x, valor: x.valor && `${x.valor} ha` });
            const dados = [{ rotulo: 'Município', valor: d.location, larga: true, entrou: livre, mantido: !livre && limpo(juntaLocal(uf.value, mun.value)) !== limpo(d.location) }, comHa(area),
              { rotulo: 'Perímetro', valor: usaPer ? 'No mapa' : `${num4(d.area_ha)} ha`, entrou: usaPer, mantido: !usaPer }, ...areas.map(comHa)].filter((x) => x.valor);
            linhaPer(g);
            tela.car({ geometry: d.geometry, reserva: d.legal_reserve_rings, app: d.app_rings, resumo: [d.area_ha ? `${num4(d.area_ha)} ha` : '', d.location].filter(Boolean).join(' · '), dados, preenchidos: quantos(dados) });
            registros(d, tela);
          } catch (err) { falha = err.message; if (tela.aberta()) tela.semCar(falha); else g.erro(falha); } finally { b.disabled = false; b.textContent = 'Buscar dados'; }
        };
        b.addEventListener('click', busca);
        inp.addEventListener('keydown', (e) => { if (e.key === 'Enter') { e.preventDefault(); b.click(); } });
        g.corpo.addEventListener('input', (e) => {
          if (e.target === inp && car && inp.value.trim() !== car.car_number) limpa();
          const s = e.target.closest('.gi-f')?.querySelector('[data-gi-docar]'); if (s) s.hidden = true;
        });
        // Trocar o perímetro abre por cima, sem perder o que já foi mudado aqui.
        g.corpo.addEventListener('click', (e) => {
          if (!e.target.closest('[data-gi-troca-per]')) return;
          abrir('perimetro', { ...o, imovel: { ...im, car_number: inp.value.trim() }, aoSalvar: (out) => {
            o.aoSalvar(out);
            const novo = (out.data.properties || []).find((x) => x.id === im.id);
            if (!novo) return;
            const el = f('declared_area_ha'); const intacta = el.value === antes.declared_area_ha;
            im = novo; usaPer = false; linhaPer(g);
            if (intacta) { el.value = novo.total_area_ha ? num4(novo.total_area_ha) : ''; antes.declared_area_ha = el.value; }
          } });
        });
        if (o.buscar) setTimeout(() => { if (g.fechada) return; if (inp.value.trim()) busca(); else inp.focus(); }, reduce ? 0 : 280);
      },
      aoEnviar: async (g) => {
        const m = falta(g.corpo, true);
        if (m) { g.erro(m); return false; }
        const v = valores(g);
        const mudou = Object.fromEntries(Object.entries(v).filter(([k, x]) => x !== antes[k]));
        if (usaPer) Object.assign(mudou, { geometry: JSON.stringify(car.geometry), geometry_from: 'car', geometry_name: '' });
        if (Object.keys(mudou).length) await grava(mudou);
        return true;
      },
    });
  }

  // ------------------------------------------------------------ perímetro: CAR, desenho ou arquivo
  const ESRI = 'https://server.arcgisonline.com/ArcGIS/rest/services/';
  const criaMapa = (el, opt = {}) => {
    const m = L.map(el, { zoomControl: !opt.parado, scrollWheelZoom: false, dragging: !opt.parado, doubleClickZoom: false, maxZoom: 19, ...(opt.parado ? { touchZoom: false, keyboard: false, boxZoom: false } : {}) }).setView([-14.5, -47], 4);
    if (m.zoomControl) m.zoomControl.setPosition('bottomright');
    L.tileLayer(`${ESRI}World_Imagery/MapServer/tile/{z}/{y}/{x}`, { maxNativeZoom: 19, attribution: 'Imagens &copy; Esri, Maxar, Earthstar Geographics' }).addTo(m);
    L.tileLayer(`${ESRI}Reference/World_Boundaries_and_Places/MapServer/tile/{z}/{y}/{x}`, { maxNativeZoom: 19, opacity: 0.85 }).addTo(m);
    return m;
  };
  const TRACO = { color: '#FFFFFF', weight: 3, fillColor: '#9BCB6B', fillOpacity: 0.28 };
  const areaHa = (pts) => {
    const R = 6378137; const rad = Math.PI / 180; let t = 0;
    pts.forEach((p, i) => { const q = pts[(i + 1) % pts.length]; t += (q.lng - p.lng) * rad * (2 + Math.sin(p.lat * rad) + Math.sin(q.lat * rad)); });
    return Math.abs((t * R * R) / 2) / 10000;
  };
  function perimetro(el, o) {
    const st = { modo: '', car: null, arquivo: null, pts: [], mapa: null, camada: null, cantos: [], centro: '' };
    el.innerHTML = `<div class="gi-opts${o.depois ? '' : ' is-3'}"></div><div data-corpo></div>`;
    const opts = el.querySelector('.gi-opts'); const corpo = el.querySelector('[data-corpo]');
    const pinta = () => {
      const car = st.car; const n = !car && (o.carNumero ? o.carNumero() : '');
      const op = (k, t, d, tag, off) => `<button type="button" class="gi-opt" data-modo="${k}" aria-pressed="${st.modo === k}"${off ? ' disabled' : ''}>${tag || ''}<b>${t}</b><span>${esc(d)}</span></button>`;
      const sf = car && car.origem === 'sisfarm'; // perímetro trazido da fazenda do SiSFarm usa o mesmo lugar do CAR
      opts.innerHTML = op('car', sf ? 'Usar o perímetro do SiSFarm' : 'Usar o perímetro do CAR', sf ? `${car.area_label}, da fazenda cadastrada` : car ? `${car.area_label}, já encontrado` : n ? 'Busca pelo número do cadastro' : o.depois ? 'Busque o CAR no passo 1' : 'Informe antes o número do CAR', car ? '<span class="gi-tag">Recomendado</span>' : '', !car && !n)
        + op('desenho', 'Desenhar no mapa', 'Marque os cantos da propriedade') + op('arquivo', 'Importar arquivo', 'KML, KMZ, GeoJSON ou .zip') + (o.depois ? op('depois', 'Fazer depois', 'O imóvel fica salvo sem mapa') : '');
    };
    const tira = () => { if (st.mapa) { st.mapa.remove(); st.mapa = null; } st.cantos = []; st.camada = null; };
    const mostra = (geo) => { st.camada = L.geoJSON(geo, { style: TRACO, interactive: false }).addTo(st.mapa); st.mapa.invalidateSize(); st.mapa.fitBounds(st.camada.getBounds(), { padding: [24, 24], animate: false }); };
    const redesenha = () => {
      st.cantos.forEach((c) => c.remove());
      if (st.camada) st.camada.remove();
      st.camada = st.pts.length > 2 ? L.polygon(st.pts, { ...TRACO, interactive: false }) : L.polyline(st.pts, { ...TRACO, interactive: false });
      st.camada.addTo(st.mapa);
      st.cantos = st.pts.map((p, i) => {
        const c = L.marker(p, { draggable: true, keyboard: false, icon: L.divIcon({ className: '', html: '<div class="gi-corner"></div>', iconSize: [16, 16] }) }).addTo(st.mapa);
        c.on('drag', () => { st.pts[i] = c.getLatLng(); st.camada.setLatLngs(st.pts); dica(); if (o.mudou) o.mudou(); });
        return c;
      });
      dica();
    };
    const dica = () => {
      const d = corpo.querySelector('[data-dica]'); if (!d) return;
      const n = st.pts.length;
      d.textContent = !n ? 'Toque no mapa para marcar o primeiro canto' : n < 3 ? `${n} ${n === 1 ? 'canto' : 'cantos'}. Continue pelo contorno` : `${n} cantos · cerca de ${num(areaHa(st.pts))} ha. Arraste um canto para ajustar`;
      corpo.querySelectorAll('[data-desfaz],[data-limpa]').forEach((b) => { b.hidden = !n; });
    };
    const centra = async () => {
      const l = o.local ? o.local() : {};
      if (!l.uf) return;
      let c = null;
      if (l.municipio) {
        try { const r = await fetch(`/sisgeo/municipios?uf=${encodeURIComponent(l.uf)}&cidade=${encodeURIComponent(l.municipio)}`, { credentials: 'same-origin' }); c = (await r.json()).center; } catch { /* fica no Brasil */ }
      }
      if (c && st.mapa && st.modo === 'desenho' && !st.pts.length) st.mapa.setView(c, 12, { animate: false });
    };
    const avisoArq = (t, sub) => `<button type="button" class="gi-drop" data-solta>${ic('up', 26)}<b>${esc(t)}</b><span>${esc(sub)}</span></button><input type="file" accept=".kml,.kmz,.geojson,.json,.zip" hidden data-arq>`;
    const leArquivo = async (f) => {
      if (!f) return;
      if (!/\.(kml|kmz|geojson|json|zip)$/i.test(f.name)) { o.erro('Esse arquivo não serve. Use KML, KMZ, GeoJSON ou .zip do shapefile.'); return; }
      o.erro('');
      const b = corpo.querySelector('[data-solta]'); b.disabled = true; b.querySelector('b').textContent = 'Lendo o arquivo…';
      try {
        const r = await envia('/sisgeo/perimetro', o.csrf, { mode: 'arquivo', arquivo: f }); st.arquivo = { ...r.data, nome: f.name }; if (o.mudou) o.mudou();
        if (r.data.from_car_file && o.doCar) o.doCar(r.data); // .zip baixado no portal do CAR: traz reserva legal e APP
      } catch (err) { o.erro(err.message); }
      if (st.modo === 'arquivo') vista();
    };
    const vista = () => {
      tira();
      const geo = st.modo === 'car' ? st.car : st.modo === 'arquivo' ? st.arquivo : null;
      if (st.modo === 'depois') corpo.innerHTML = `<div class="gi-box is-info">${ic('info')}<div><b>Tudo bem deixar para depois</b>Você pode pôr o perímetro quando quiser, na lista de Imóveis.</div></div>`;
      else if (st.modo === 'desenho') {
        corpo.innerHTML = `<div class="gi-map-w gi-pass"><div class="gi-map is-draw" aria-label="Mapa para desenhar o perímetro"></div><div class="gi-map-bar"><div class="gi-map-tip" aria-live="polite"><span data-dica></span></div><button type="button" class="gi-btn" data-desfaz aria-label="Desfazer o último canto" title="Desfazer">${ic('undo', 17)}</button><button type="button" class="gi-btn" data-limpa aria-label="Apagar o desenho" title="Apagar">${ic('trash', 17)}</button></div></div>`;
        st.mapa = criaMapa(corpo.querySelector('.gi-map'));
        st.mapa.scrollWheelZoom.enable();
        st.mapa.on('click', (e) => { st.pts.push(e.latlng); redesenha(); if (o.mudou) o.mudou(); });
        corpo.querySelector('[data-desfaz]').addEventListener('click', () => { st.pts.pop(); redesenha(); if (o.mudou) o.mudou(); });
        corpo.querySelector('[data-limpa]').addEventListener('click', () => { st.pts = []; redesenha(); if (o.mudou) o.mudou(); });
        redesenha();
        if (st.pts.length) st.mapa.fitBounds(L.latLngBounds(st.pts), { padding: [30, 30], maxZoom: 16, animate: false }); else centra();
      } else if (st.modo === 'arquivo' || geo) {
        const arq = st.modo === 'arquivo';
        corpo.innerHTML = (geo ? `<div class="gi-map-w gi-pass"><div class="gi-map" aria-label="Perímetro do imóvel no mapa"></div></div>` : '')
          + (arq ? `<div${geo ? ' style="margin-top:12px"' : ''}>${geo ? avisoArq(geo.nome, `${geo.area_label} · toque para trocar o arquivo`) : avisoArq('Arraste o arquivo do perímetro aqui', 'ou toque para procurar no aparelho')}</div>` : '');
        if (geo) { st.mapa = criaMapa(corpo.querySelector('.gi-map')); mostra(geo.geometry); }
        if (arq) {
          const inp = corpo.querySelector('[data-arq]'); const d = corpo.querySelector('[data-solta]');
          d.addEventListener('click', () => inp.click());
          inp.addEventListener('change', () => leArquivo(inp.files[0]));
          d.addEventListener('dragover', (e) => { e.preventDefault(); d.classList.add('is-drag'); });
          d.addEventListener('dragleave', () => d.classList.remove('is-drag'));
          d.addEventListener('drop', (e) => { e.preventDefault(); d.classList.remove('is-drag'); leArquivo(e.dataTransfer.files[0]); });
        }
      } else corpo.innerHTML = '';
    };
    const escolhe = async (k) => {
      o.erro('');
      st.modo = k; pinta(); vista();
      if (k === 'car' && !st.car) {
        corpo.innerHTML = `<div class="gi-box is-info">${ic('info')}<div><b>Buscando no CAR…</b>Pode levar alguns segundos.</div></div>`;
        try { st.car = await buscaCar(o.csrf, o.carNumero()); } catch (err) { o.erro(err.message); if (st.modo === 'car') st.modo = ''; }
        pinta(); vista();
      }
      if (o.mudou) o.mudou();
    };
    opts.addEventListener('click', (e) => { const b = e.target.closest('[data-modo]'); if (b && !b.disabled) { const k = b.dataset.modo; escolhe(k); const nb = opts.querySelector(`[data-modo="${k}"]`); if (nb) nb.focus({ preventScroll: true }); } });
    pinta();
    return {
      modo: () => st.modo,
      arquivoLido: () => st.arquivo,
      daSisfarm: () => !!(st.car && st.car.origem === 'sisfarm'),
      usaCar(d) { st.car = d; if (d) { st.modo = 'car'; } else if (st.modo === 'car') st.modo = ''; pinta(); tira(); corpo.innerHTML = ''; },
      mostrar() { pinta(); vista(); },
      esconder: tira,
      geometria() {
        if (st.modo === 'car') return st.car && st.car.geometry;
        if (st.modo === 'arquivo') return st.arquivo && st.arquivo.geometry;
        return st.modo === 'desenho' && st.pts.length > 2 ? { type: 'Polygon', coordinates: [[...st.pts, st.pts[0]].map((p) => [p.lng, p.lat])] } : null;
      },
      // Confere no servidor e devolve o que vai para o cadastro.
      async valor() {
        const geometry = this.geometria();
        if (!geometry) return null;
        const d = st.modo === 'desenho' ? (await envia('/sisgeo/perimetro', o.csrf, { mode: 'desenho', geometry: JSON.stringify(geometry) })).data : st.modo === 'car' ? st.car : st.arquivo;
        return { area_ha: d.area_ha, area_label: d.area_label, campos: { geometry: JSON.stringify(d.geometry), geometry_from: st.modo === 'car' && st.car.origem === 'sisfarm' ? 'sisfarm' : st.modo, geometry_name: st.modo === 'arquivo' ? st.arquivo.nome : '' } };
      },
    };
  }
  const miniMapa = (el, geometry) => {
    el.innerHTML = '<div class="gi-map-w"><div class="gi-map" aria-label="Perímetro do imóvel no mapa"></div></div>';
    const m = criaMapa(el.querySelector('.gi-map'), { parado: true });
    m.fitBounds(L.geoJSON(geometry, { style: TRACO, interactive: false }).addTo(m).getBounds(), { padding: [16, 16], animate: false });
    return m;
  };

  return { abrir, abreGaveta, chegam, mascaraFone, reduce, linhasDoc, tamanho, perimetro, miniMapa, buscaCar, carNoNavegador, registroNoIncra, poeRegistros, preenche, desfaz, areasDoCar, nome, arrumaNome, achouCar, envia, liga, le, falta, esc, ic, num, lerNum, separaLocal, juntaLocal, ESTADOS, ATIVIDADES,
    campos: { cliente: campoCliente, identificacao: camposIdent, registros: camposRegistro, areas: camposArea, atividades: camposAtividade, observacoes: campoObs } };
})();
