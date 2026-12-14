/* SiSGeo · Empresa de assistência técnica: cadastro, logotipo e técnicos que assinam os documentos (prefixo ep-). */
(() => {
  const raiz = document.querySelector('[data-ep]');
  if (!raiz) return;
  const SI = window.SisgeoImovel; const E = window.SisgeoEndereco;
  const { esc, reduce } = SI;
  const csrf = raiz.dataset.csrf;
  const pg = raiz.querySelector('[data-ep-pg]');
  const S = { esc, reduce, separaLocal: SI.separaLocal, abreGaveta: SI.abreGaveta };
  let D = JSON.parse(document.getElementById('ep-data').textContent);

  const P = {
    predio: 'M4 21V5a2 2 0 0 1 2-2h7a2 2 0 0 1 2 2v16M15 9h3a2 2 0 0 1 2 2v10M2 21h20M8 7h3M8 11h3M8 15h3', lapis: 'M4 20h4L19 9l-4-4L4 16zM13.5 6.500l4 4', mais: 'M12 5v14M5 12h14', lupa: 'M10.500 17a6.500 6.500 0 1 0 0-13 6.500 6.500 0 0 0 0 13zM15.500 15.500l5 5',
    tres: 'M5 12h.01M12 12h.01M19 12h.01', ok: 'M5 12l5 5 9-11', lixo: 'M4 7h16M10 11v6M14 11v6M6 7l1 13h10l1-13M9 7V4h6v3', doc: 'M7 3h7l4 4v14H7zM14 3v4h4M10 12h5M10 16h5', sobe: 'M12 16V4M7 9l5-5 5 5M4 20h16',
    boi: 'M6 8C4 8 3 6.500 3 5c2 0 3.500.500 4.500 2h9C17.500 5.500 19 5 21 5c0 1.500-1 3-3 3M7 8c0 5 1 8 2 10 .6 1.300 1.700 2 3 2s2.400-.7 3-2c1-2 2-5 2-10M10 16.500h.01M14 16.500h.01M9.500 11h.01M14.500 11h.01',
    nota: 'M4 6h16v12H4zM12 14.500a2.500 2.500 0 1 0 0-5 2.500 2.500 0 0 0 0 5M7 9h.01M17 15h.01', corte: 'M6 2v16h16M2 6h16v16', troca: 'M4 5h16v14H4zM4 16l5-5 4 4 2-2 5 5M15.500 9.500h.01',
  };
  const ic = (k, s = 18, w = 1.8) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;

  // ------------------------------------------------------------ máscaras e conferências
  const num = (v) => String(v || '').replace(/\D/g, '');
  const dv = (d, pesos) => { const r = pesos.reduce((t, p, i) => t + p * Number(d[i]), 0) % 11; return r < 2 ? 0 : 11 - r; };
  const cpfOk = (v) => { const d = num(v); return d.length === 11 && !/^(\d)\1+$/.test(d) && dv(d, [10, 9, 8, 7, 6, 5, 4, 3, 2]) === Number(d[9]) && dv(d, [11, 10, 9, 8, 7, 6, 5, 4, 3, 2]) === Number(d[10]); };
  const cnpjOk = (v) => { const d = num(v); const p = [5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2]; return d.length === 14 && !/^(\d)\1+$/.test(d) && dv(d, p) === Number(d[12]) && dv(d, [6, ...p]) === Number(d[13]); };
  const mCpf = (v) => { const d = num(v).slice(0, 11); return d.replace(/^(\d{3})(\d)/, '$1.$2').replace(/^(\d{3})\.(\d{3})(\d)/, '$1.$2.$3').replace(/^(\d{3}\.\d{3}\.\d{3})(\d)/, '$1-$2'); };
  const mCnpj = (v) => num(v).slice(0, 14).replace(/^(\d{2})(\d)/, '$1.$2').replace(/^(\d{2})\.(\d{3})(\d)/, '$1.$2.$3').replace(/\.(\d{3})(\d)/, '.$1/$2').replace(/(\d{4})(\d)/, '$1-$2');
  const mFone = (v) => { const el = { value: v }; SI.mascaraFone(el); return el.value; };
  // Registro: "12345d" vira "CREA-BA 12345/D". No CFTA, o número do técnico é o CPF dele.
  const UFS = Object.keys(SI.ESTADOS);
  const mReg = (v, antes, uf, tecnico) => {
    const t = String(v || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
    if (!t || (v.length < String(antes || '').length && !/\d/.test(t))) return '';
    const l0 = t.match(/^[A-Z]*/)[0];
    if (/^CF/.test(l0)) { const n = num(t); return `CFTA ${tecnico ? mCpf(n) : n.slice(0, 14)}`; }
    const n = num(t).slice(0, 10); const l = l0.replace(/^CREA/, ''); const x = l.slice(0, 2);
    if (!n && !UFS.includes(x)) { if (/^(C|CR|CRE)$/.test(l0)) return l0; return /^CREA/.test(l0) ? `CREA-${l.slice(0, 1)}` : l.slice(0, 1); }
    return `CREA-${UFS.includes(x) ? x : uf} ${n}${n && /\d[A-Z]*D$/.test(t) ? '/D' : ''}`;
  };
  const erros = {
    cpf: (v, saiu) => { const n = num(v).length; return !n || cpfOk(v) ? '' : n === 11 ? 'Este CPF não existe. Confira os números.' : saiu ? 'O CPF tem 11 números. Confira se falta algum.' : ''; },
    cnpj: (v, saiu) => { const n = num(v).length; return !n || cnpjOk(v) ? '' : n === 14 ? 'Este CNPJ não existe. Confira os números.' : saiu ? 'O CNPJ tem 14 números. Confira se falta algum.' : ''; },
    fone: (v, saiu) => { const n = num(v).length; return n && n < 10 && saiu ? 'Informe o DDD e o número.' : ''; },
    reg: (v, saiu, tecnico) => { const n = num(v); if (tecnico && /^CFTA/.test(v) && n.length === 11 && !cpfOk(n)) return 'No CFTA, o número é o CPF do técnico. Confira.'; if (!v || !saiu) return ''; return !n ? 'Falta o número do registro.' : tecnico && /^CFTA/.test(v) && !cpfOk(n) ? 'No CFTA, o número é o CPF do técnico. Confira.' : ''; },
    email: (v, saiu) => (v && saiu && !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(v) ? 'Confira o e-mail.' : ''),
  };
  const campo = (rotulo, nome, valor, cols, o = {}) => `<div class="ep-f is-${cols}" data-f="${nome}"${o.tipo ? ` data-tipo="${o.tipo}"` : ''}${o.obrig ? ` data-obrig="${o.obrig}"` : ''}>${E.campo(rotulo, `name="${nome}" maxlength="${o.max || 120}"${o.modo ? ` inputmode="${o.modo}"` : ''}${o.tipo === 'email' ? ' autocapitalize="none" spellcheck="false"' : ''}`, valor, S)}<p class="ep-er" data-er hidden></p></div>`;
  // Liga máscara e aviso de cada campo. Devolve a conferência usada ao salvar: põe o cursor no primeiro erro.
  const vigia = (el, uf, tecnico) => {
    const aviso = (f, t, bom) => { const p = f.querySelector('[data-er]'); const i = f.querySelector('input'); p.hidden = !t; p.classList.toggle('is-ok', bom === true); p.classList.toggle('is-al', bom === 'alerta'); if (p.textContent !== t) p.innerHTML = t ? `${bom === true ? ic('ok', 14, 2.4) : ''}${esc(t)}` : ''; i.setAttribute('aria-invalid', String(!!t && !bom)); };
    const ve = (f, saiu) => {
      const i = f.querySelector('input'); const v = i.value.trim(); const er = f.dataset.tipo ? erros[f.dataset.tipo](v, saiu, tecnico) : '';
      aviso(f, er || (saiu === 'salvar' && f.dataset.obrig && !v ? f.dataset.obrig : ''), false);
      if (!er && f.dataset.tipo === 'cpf' && cpfOk(v)) aviso(f, 'CPF válido', true);
      return f.querySelector('input').getAttribute('aria-invalid') !== 'true';
    };
    el.querySelectorAll('[data-f]').forEach((f) => {
      const i = f.querySelector('input'); let antes = i.value;
      i.addEventListener('input', () => {
        const t = f.dataset.tipo;
        if (t === 'cpf') i.value = mCpf(i.value); else if (t === 'cnpj') i.value = mCnpj(i.value); else if (t === 'fone') i.value = mFone(i.value); else if (t === 'reg') i.value = mReg(i.value, antes, uf(), tecnico);
        antes = i.value; ve(f, false);
      });
      i.addEventListener('change', () => ve(f, true));
      if (i.value) ve(f, false);
    });
    return {
      aviso, ve,
      confere: () => { const ruins = [...el.querySelectorAll('[data-f]')].filter((f) => !ve(f, 'salvar')); if (ruins[0]) { ruins[0].querySelector('input').focus({ preventScroll: true }); ruins[0].scrollIntoView({ block: 'center', behavior: reduce ? 'auto' : 'smooth' }); } return !ruins.length; },
    };
  };

  // ------------------------------------------------------------ página
  const avisa = (t) => { const x = raiz.querySelector('[data-ep-toast]'); x.textContent = t; x.classList.add('is-on'); clearTimeout(avisa.t); avisa.t = setTimeout(() => x.classList.remove('is-on'), 3200); };
  const uso = (k, t, s, breve) => `<div class="ep-us"><span class="ep-ri">${ic(k)}</span><div><b>${t}</b><small>${s}</small></div>${breve ? '<span class="ep-br">Em breve</span>' : ''}</div>`;
  const ONDE = `<h3>Onde estes dados entram</h3>${uso('doc', 'Laudo da análise', 'Logotipo, técnico e registro')}${uso('boi', 'Relação de semoventes', 'Empresa e técnico na assinatura')}${uso('nota', 'Proposta de crédito', 'Empresa, técnico e responsável legal', true)}`;
  const iniciais = (n) => n.split(/\s+/).filter((x, i, a) => i === 0 || i === a.length - 1).map((x) => x[0]).join('').toUpperCase();
  const dado = (t, v) => `<div><dt>${t}</dt><dd${v ? '' : ' class="is-falta"'}>${v ? esc(v) : 'Não informado'}</dd></div>`;
  const tecnico = (t) => `<li class="ep-te"><span class="ep-in" aria-hidden="true">${esc(iniciais(t.name))}</span><div class="ep-tt"><b>${esc(t.name)}</b><small>${esc([t.role, t.registry].filter(Boolean).join(' · ') || 'Sem profissão e registro')}</small></div>${t.is_default ? '<span class="ep-pi">Assina por padrão</span>' : ''}
      <div class="ep-me" data-menu><button type="button" class="ep-b3" aria-label="Opções de ${esc(t.name)}" aria-expanded="false" data-menu-bt>${ic('tres', 20, 2.6)}</button><div class="ep-pop"><button type="button" data-tec="edita" data-id="${t.id}">${ic('lapis')}Editar</button>${t.is_default ? '' : `<button type="button" data-tec="padrao" data-id="${t.id}">${ic('ok')}Assinar por padrão</button>`}<span aria-hidden="true"></span><button type="button" class="is-sai" data-tec="exclui" data-id="${t.id}">${ic('lixo')}Excluir</button></div></div></li>`;
  const cheia = () => {
    const c = D.company; const p = D.technicians.find((t) => t.is_default) || D.technicians[0];
    const legal = [c.manager_name, c.manager_document && `CPF ${c.manager_document}`].filter(Boolean).join(', ');
    const linha = [c.document && `CNPJ ${c.document}`, [c.city, c.state].filter(Boolean).join(', ')].filter(Boolean).join(' · ');
    return `<div class="ep-gr"><section class="ep-cd" aria-label="Cadastro da empresa">
        <div class="ep-tp"><div class="ep-lg no-dark">${c.logo ? `<img src="${c.logo}" alt="Logotipo de ${esc(c.name)}">` : ic('predio', 28, 1.6)}</div><div class="ep-no"><h2>${esc(c.name)}</h2>${linha ? `<p>${esc(linha)}</p>` : ''}</div><button type="button" class="gi-btn" data-edita>${ic('lapis', 17)}Editar</button></div>
        <div class="ep-se"><h3>Dados da empresa</h3><dl>${dado('Razão social', c.legal_name)}${dado('Registro da empresa no conselho', c.registry)}${dado('Telefone', c.phone)}${dado('E-mail', c.email)}${dado('Endereço', c.address_label)}${dado('Responsável legal', legal)}</dl></div>
        <div class="ep-se is-tec"><h3>Técnicos</h3><button type="button" class="gi-btn" data-tec="novo">${ic('mais', 17, 2.2)}Adicionar técnico</button></div>
        ${D.technicians.length ? `<ul class="ep-tl">${D.technicians.map(tecnico).join('')}</ul>` : '<p class="ep-nt">Adicione quem assina os laudos e as relações. O nome e o registro já vão preenchidos.</p>'}
      </section><aside class="ep-cd ep-on" aria-label="Uso nos documentos">${ONDE}<div class="ep-pv"><h3>Como sai no documento</h3><div class="ep-pa no-dark"><div class="ep-pl">${c.logo ? `<img src="${c.logo}" alt="">` : `<b>${esc(c.name)}</b>`}</div><i></i><i></i><i></i><div class="ep-as"><b>${esc(p ? p.name : 'Nome do técnico')}</b>${[p ? p.role : 'Profissão', p ? p.registry : 'Registro', c.name].filter(Boolean).map(esc).join('<br>')}</div></div></div></aside></div>`;
  };
  const vazia = () => `<div class="ep-gr"><section class="ep-cd ep-va"><span class="ep-ri">${ic('predio', 26)}</span><h2>Comece pelo CNPJ</h2><p>Buscamos a razão social e o endereço. Você confere antes de salvar.</p>
      <form class="ep-cj gi" novalidate data-pri><div class="ep-f" data-f="cnpj" data-tipo="cnpj">${E.campo('CNPJ da empresa', 'name="cnpj" inputmode="numeric" maxlength="18"', '', S)}<p class="ep-er" data-er role="alert" hidden></p></div><button type="submit" class="gi-btn is-primary">${ic('lupa', 17, 2)}Buscar</button></form>
      <button type="button" class="ep-lk" data-edita>Preencher sem buscar</button></section><aside class="ep-cd ep-on" aria-label="Uso nos documentos">${ONDE}</aside></div>`;
  const pinta = () => {
    pg.innerHTML = D.company ? cheia() : vazia();
    const f = pg.querySelector('[data-pri]');
    if (!f) return;
    const v = vigia(f, () => '', false); const i = f.querySelector('input');
    f.addEventListener('submit', (e) => {
      e.preventDefault();
      if (!num(i.value)) { v.aviso(f.querySelector('[data-f]'), 'Digite o CNPJ da empresa.'); i.focus(); return; }
      if (v.confere()) abreEmpresa(i.value);
    });
  };
  const recebe = (r) => { D = r.data; pinta(); avisa(r.message); };

  // ------------------------------------------------------------ dados da empresa
  function abreEmpresa(cnpjInicial) {
    const c = D.company || {};
    let ender; let confere; let caixaEnd; let logo; let buscando = false;
    const auto = {}; let endAuto = '';
    const chaveEnd = (a) => ['postal_code', 'street', 'number', 'city'].map((k) => a[k] || '').join('|');
    SI.abreGaveta({
      titulo: 'Dados da empresa', salvar: 'Salvar', centro: true, classe: 'ge-m ep-m',
      corpo: `<div class="ep-cj"><div class="ep-f" data-f="document" data-tipo="cnpj">${E.campo('CNPJ', 'name="document" inputmode="numeric" maxlength="18"', cnpjInicial || c.document, S)}<p class="ep-er" data-er role="status" hidden></p></div><button type="button" class="gi-btn" data-busca>${ic('lupa', 17, 2)}Buscar dados</button></div>
        <div class="ep-fs">${campo('Razão social', 'legal_name', c.legal_name, 6, { max: 180, obrig: 'Informe a razão social.' })}${campo('Nome nos documentos', 'name', c.name, 3)}${campo('Registro (CREA ou CFTA)', 'registry', c.registry, 3, { tipo: 'reg', max: 40 })}${campo('Telefone', 'phone', c.phone, 3, { tipo: 'fone', modo: 'tel', max: 15 })}${campo('E-mail', 'email', c.email, 3, { tipo: 'email', modo: 'email', max: 160 })}</div>
        <div class="ge-cima"><h3>Logotipo</h3></div><div data-logo></div>
        <div class="ge-cima" data-fim-emp><h3>Endereço</h3></div><div data-end></div>
        <div class="ge-cima"><h3>Responsável legal</h3></div><div class="ep-fs">${campo('Nome completo', 'manager_name', c.manager_name, 4, { max: 160 })}${campo('CPF', 'manager_document', c.manager_document, 2, { tipo: 'cpf', modo: 'numeric', max: 14 })}</div>`,
      pronto: (g) => {
        const $ = (s) => g.corpo.querySelector(s);
        const poeEnd = (a) => { caixaEnd = document.createElement('div'); caixaEnd.className = 'ge'; $('[data-end]').replaceChildren(caixaEnd); ender = E.monta(caixaEnd, a, S, {}); };
        poeEnd(c);
        confere = vigia(g.corpo, () => ender.valor().state || D.state || 'BA', false);
        logo = window.SisgeoLogotipo.campo($('[data-logo]'), { url: c.logo, original: '/sisgeo/empresa/logotipo/original', ajuste: c.logo_edit });
        const doc = $('[name=document]'); const fDoc = doc.closest('[data-f]'); const bt = $('[data-busca]'); const rotulo = bt.innerHTML;
        const busca = async () => {
          if (buscando) return;
          if (!cnpjOk(doc.value)) { if (confere.ve(fDoc, true)) confere.aviso(fDoc, 'Digite o CNPJ da empresa.'); doc.focus(); return; }
          buscando = true; bt.disabled = true; bt.setAttribute('aria-busy', 'true'); bt.innerHTML = '<span class="ep-gira" aria-hidden="true"></span>Buscando…';
          const pedido = doc.value;
          try {
            const [r] = await Promise.all([SI.envia('/sisgeo/empresa/cnpj', csrf, { cnpj: pedido }), new Promise((ok) => { setTimeout(ok, reduce ? 0 : 700); })]);
            if (g.fechada || doc.value !== pedido) return;
            const d = r.data; const cheios = [];
            // O que a pessoa digitou fica; só entra em campo vazio ou no que veio de uma busca anterior.
            const entra = (k) => { const i = $(`[name=${k}]`); if (!d[k] || (i.value.trim() && i.value !== auto[k])) return; i.value = k === 'phone' ? mFone(d[k]) : d[k]; auto[k] = i.value; confere.ve(i.closest('[data-f]'), false); cheios.push(i); };
            ['legal_name', 'name', 'phone', 'email'].forEach(entra);
            const atual = chaveEnd(ender.valor()); const temEnd = d.address.street || d.address.city;
            if (temEnd && !ender.falta() && (atual === '|||' || atual === endAuto)) { poeEnd(d.address); endAuto = chaveEnd(ender.valor()); cheios.push(...caixaEnd.children); }
            const antesDoFim = cheios.length;
            entra('manager_name');
            confere.aviso(fDoc, d.active ? 'Encontrado na Receita. Confira antes de salvar.' : 'Encontrado, mas não está ativo na Receita. Confira antes de salvar.', d.active || 'alerta');
            SI.chegam(cheios);
            if (temEnd && antesDoFim) setTimeout(() => { const a = document.activeElement; if (!g.fechada && !(a && a.closest('.ge-c') && a !== doc)) $('[data-fim-emp]').scrollIntoView({ block: 'start', behavior: reduce ? 'auto' : 'smooth' }); }, reduce ? 0 : 1400);
          } catch (er) { if (!g.fechada) confere.aviso(fDoc, er.message); } finally { buscando = false; bt.disabled = false; bt.removeAttribute('aria-busy'); bt.innerHTML = rotulo; }
        };
        bt.addEventListener('click', busca);
        doc.addEventListener('keydown', (e) => { if (e.key === 'Enter') { e.preventDefault(); busca(); } });
        if (cnpjInicial) setTimeout(busca, reduce ? 0 : 320);
      },
      aoEnviar: async (g) => {
        if (!confere.confere()) return false;
        const falta = ender.falta();
        if (falta) { g.erro(falta); ender.foca(); return false; }
        recebe(await SI.envia('/sisgeo/empresa/salvar', csrf, { ...SI.le(g.corpo), ...ender.valor(), ...await logo.valores() }));
        return true;
      },
    });
  }

  // ------------------------------------------------------------ técnicos
  const abreTecnico = (t = {}) => {
    const fixo = t.is_default || !D.technicians.length; let confere;
    SI.abreGaveta({
      titulo: t.id ? 'Editar técnico' : 'Novo técnico', salvar: 'Salvar técnico', centro: true, classe: 'ge-m ep-t',
      corpo: `<div class="ep-fs">${campo('Nome completo', 'name', t.name, 6, { obrig: 'Informe o nome do técnico.' })}${campo('Profissão', 'role', t.role, 3, { max: 80 })}${campo('Registro (CREA ou CFTA)', 'registry', t.registry, 3, { tipo: 'reg', max: 40 })}${campo('CPF', 'document', t.document, 3, { tipo: 'cpf', modo: 'numeric', max: 14 })}${campo('Telefone', 'phone', t.phone, 3, { tipo: 'fone', modo: 'tel', max: 15 })}</div>
        <label class="ep-ch"><span><b>Assina por padrão</b><small>${fixo ? (t.id && D.technicians.length > 1 ? 'Para mudar, escolha outro técnico na lista.' : 'É o único técnico: já vem escolhido em cada documento.') : 'Já vem escolhido em cada documento. Dá para trocar na hora.'}</small></span><input type="checkbox" role="switch" class="ge-sw" data-padrao${fixo ? ' checked disabled' : ''}></label>`,
      pronto: (g) => { confere = vigia(g.corpo, () => D.state || 'BA', true); },
      aoEnviar: async (g) => {
        if (!confere.confere()) return false;
        recebe(await SI.envia('/sisgeo/empresa/tecnicos/salvar', csrf, { ...SI.le(g.corpo), id: t.id || '', is_default: g.corpo.querySelector('[data-padrao]').checked ? '1' : '' }));
        return true;
      },
    });
  };
  const excluiTecnico = (t) => SI.abreGaveta({
    titulo: 'Excluir técnico?', salvar: 'Excluir', centro: true, classe: 'ge-m ep-t is-sai', corpo: `<p class="ep-tx"><b>${esc(t.name)}</b> sai da lista. Os documentos já emitidos não mudam.</p>`,
    aoEnviar: async () => { recebe(await SI.envia(`/sisgeo/empresa/tecnicos/${t.id}/excluir`, csrf)); return true; },
  });

  // ------------------------------------------------------------ toques
  const fechaMenus = (menos) => pg.querySelectorAll('[data-menu].is-on').forEach((m) => { if (m !== menos) { m.classList.remove('is-on'); m.querySelector('[data-menu-bt]').setAttribute('aria-expanded', 'false'); } });
  pg.addEventListener('click', async (e) => {
    const bt = e.target.closest('[data-menu-bt]');
    if (bt) {
      const m = bt.closest('[data-menu]'); const abre = !m.classList.contains('is-on');
      fechaMenus(m); m.classList.toggle('is-sobe', innerHeight - bt.getBoundingClientRect().bottom < 190);
      m.classList.toggle('is-on', abre); bt.setAttribute('aria-expanded', String(abre));
      return;
    }
    if (e.target.closest('[data-edita]')) { abreEmpresa(); return; }
    const x = e.target.closest('[data-tec]');
    if (!x) return;
    fechaMenus();
    const t = D.technicians.find((y) => String(y.id) === x.dataset.id);
    if (x.dataset.tec === 'novo') abreTecnico();
    else if (x.dataset.tec === 'edita') abreTecnico(t);
    else if (x.dataset.tec === 'exclui') excluiTecnico(t);
    else try { recebe(await SI.envia(`/sisgeo/empresa/tecnicos/${t.id}/padrao`, csrf)); } catch (er) { avisa(er.message); }
  });
  document.addEventListener('pointerdown', (e) => fechaMenus(e.target.closest('[data-menu]')));
  document.addEventListener('keydown', (e) => { const m = e.key === 'Escape' && pg.querySelector('[data-menu].is-on'); if (m) { fechaMenus(); m.querySelector('[data-menu-bt]').focus(); } });
  pinta();
})();
