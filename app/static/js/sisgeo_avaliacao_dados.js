/* SiSGeo · avaliação · Dados do laudo em 5 passos (Certidão, Imóvel, Ônus, Ambiente, Vistoria).
   O servidor junta o cadastro, a certidão de inteiro teor (lida pelo motor do SiSGeo), os proprietários e os dados
   públicos; aqui a pessoa confere e corrige. O cadastro manda: a certidão só confere e aponta diferença.
   Nada é gravado até "Salvar dados do laudo" (a leitura da certidão fica guardada só para não ler de novo). */
window.SisgeoLaudoDados = (() => {
  const contrato = (o) => /^(arrendamento|comodato|parceria)/i.test(o.tipo || '');
  const NOMES = ['Certidão', 'Imóvel', 'Ônus', 'Ambiente', 'Vistoria'];
  const DOMINIOS = ['Pleno, sem ônus', 'Pleno, com ônus', 'Com pendência'];
  const LIQUIDEZ = ['Alta', 'Normal', 'Baixa'];
  const SITU = [['vigor', 'Em vigor'], ['vencida', 'Vencida, sem baixa'], ['baixada', 'Baixada']];
  const brl = (v) => Number(v || 0).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const toDate = (s) => { const m = /^(\d{2})\/(\d{2})\/(\d{4})$/.exec(s || ''); return m ? new Date(+m[3], +m[2] - 1, +m[1]) : null; };
  const pl = (n, um, varios) => `${n} ${n === 1 ? um : varios}`;

  const abre = (cx) => {
    const { I, ic, esc, PID, csrf, toast, seg, ligaSeg, valSeg } = cx;
    const reduce = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    const st = { passo: 1, P: null, L: null, cmp: [], d: {}, f: {}, lendo: false, erroLeitura: '', verBx: false, abertoOnus: -1, editOnus: -1, carregando: true, cad: {}, guardar: true };

    // ---------------------------------------------------------- pecinhas
    const TAGS = {
      ct: ['doc', 'ct'], sg: ['mapa', 'sg'], su: ['raio', 'su'], ib: ['mapa', 'ib'], ok: ['check', 'ok'], dv: ['alert', 'dv'], gg: ['mapa', 'gg'], ia: ['raio', 'ia'], cd: ['casa', 'cd'], cl: ['pessoa', 'sg'],
    };
    const tag = (k, rot, tip = '') => {
      if (!k) return '';
      const [icon, cls] = TAGS[k];
      return tip
        ? `<i class="avd-tg t-${cls} avd-tip" tabindex="0" role="note" aria-label="${esc(`${rot}: ${tip}`)}" data-tip="${esc(tip)}">${ic(icon, 11, 2.2)}${esc(rot)}<b class="avd-ii" aria-hidden="true">i</b></i>`
        : `<i class="avd-tg t-${cls}">${ic(icon, 11, 2.2)}${esc(rot)}</i>`;
    };
    const tagDe = (k) => {
      const f = st.f[k];
      if (!f) return '';
      return tag(f.k, f.rot, f.tip || '');
    };
    const fd = (name, rot, val, tg = '', extra = '', cls = '') => `<label class="av-fd avd-fd${tg ? ' ok' : ''}${cls}"><span>${esc(rot)}</span>${tg}<input name="${name}" value="${esc(val ?? '')}" ${extra}></label>`;
    const cd = (rot, val, sit) => `<label class="av-fd avd-fd ok ro${sit === 'dv' ? ' dv' : ''}"><span>${esc(rot)}</span>${sit === 'ok' ? tag('ok', 'Confere') : sit === 'dv' ? tag('dv', 'Diferente') : tag('cd', 'Do cadastro')}<input value="${esc(val || '—')}" readonly aria-readonly="true" tabindex="-1"></label>`;
    // campo do cadastro: só leitura; se a certidão mostrou diferente, vira campo editável que vai para o cadastro ao salvar
    const CAD = { nome: 'name', municipio: 'location', matricula: 'registration', area: 'area' };
    const cdEd = (key, rot, sit) => {
      const orig = st.P.cadastro[CAD[key]] || '';
      if (sit !== 'dv') return cd(rot, orig, sit);
      const val = st.cad[key] ?? orig; const muda = val !== orig;
      const ex = key === 'area' ? 'inputmode="decimal" maxlength="14"' : key === 'nome' ? 'maxlength="160"' : key === 'municipio' ? 'maxlength="160"' : 'maxlength="120"';
      return `<label class="av-fd avd-fd ok dv${muda ? ' muda' : ''}" data-cad="${key}"><span>${esc(rot)}</span><i class="avd-cdt">${tag('dv', 'Diferente')}${tag('sg', 'Vai para o cadastro')}</i><input name="cad_${key}" value="${esc(val)}" data-orig="${esc(orig)}" ${ex} aria-describedby="avd-dv-nota"></label>`;
    };
    const ta = (name, rot, val, tg = '', rows = 2, cls = '', extra = '') => `<label class="avd-ta${tg ? ' ok' : ''}${cls}"><span>${esc(rot)}</span>${tg}<textarea name="${name}" rows="${rows}" ${extra}>${esc(val ?? '')}</textarea></label>`;
    const sw = (name, t, dsc, on) => `<label class="av-swl avd-sw"><span><b>${esc(t)}</b><small>${esc(dsc)}</small></span><input type="checkbox" class="ge-sw" role="switch" name="${name}"${on ? ' checked' : ''}></label>`;
    const h = (t, s = '', style = '') => `<div class="avd-h"${style}><h3>${esc(t)}</h3>${s ? `<small>${esc(s)}</small>` : ''}</div>`;
    const pill = (cls, txt, icon = '') => `<span class="avd-pl p-${cls}">${icon ? ic(icon, 12, 2.4) : ''}${esc(txt)}</span>`;

    // ---------------------------------------------------------- rascunho a partir do que veio
    const cert = (pg) => ({ k: 'ct', rot: pg ? `Certidão · p. ${pg}` : 'Certidão' });
    const monta = () => {
      const P = st.P; const L = st.L || {}; const s = P.dados || {}; const pub = P.publicos || {};
      const d = {}; const f = {};
      const pega = (k, salvo, sug, fonte) => { if (salvo) { d[k] = salvo; } else if (sug) { d[k] = sug; f[k] = fonte; } else d[k] = ''; };
      pega('livro_folha', s.livro_folha, L.livro_folha, cert(1));
      pega('aberta_em', s.aberta_em, L.aberta_em, cert(1));
      // confrontações
      const lados = L.lados || {};
      d.lados = { norte: lados.norte || '', sul: lados.sul || '', leste: lados.leste || '', oeste: lados.oeste || '' };
      if (s.confrontacoes && !L.confrontantes?.length) {
        const ach = {};
        s.confrontacoes.split(';').forEach((p) => { const m = /^\s*(norte|sul|leste|oeste)\s*:\s*(.+)$/i.exec(p); if (m) ach[m[1].toLowerCase()] = m[2].trim(); });
        if (Object.keys(ach).length) Object.assign(d.lados, ach); else d.confrLivre = s.confrontacoes;
      }
      // ônus
      d.onus = (s.onus && s.onus.length ? s.onus : (L.onus || [])).map((o) => ({ ...o }));
      d.dominio = s.dominio || (d.onus.some((o) => o.situacao !== 'baixada' && !o.safra) ? DOMINIOS[1] : (st.L ? DOMINIOS[0] : ''));
      if (!s.dominio && d.dominio) f.dominio = { k: 'su', rot: 'Sugerido' };
      // ambiente
      const rota = pub.rota;
      if (s.roteiro) d.roteiro = s.roteiro;
      else if (P.cadastro.roteiro) { d.roteiro = P.cadastro.roteiro; f.roteiro = { k: 'cd', rot: 'Do cadastro', tip: 'Roteiro guardado no cadastro do imóvel.' }; } else if (rota?.text) {
        d.roteiro = rota.text;
        f.roteiro = { k: 'gg', rot: 'Rota sugerida · Google', tip: `O cadastro não tinha roteiro, então o SiSGeo calculou a rota de carro da cidade até a porteira mais próxima: ${rota.km}, ${rota.min} min. Confira o trecho de terra, que o Google nem sempre conhece.` };
      } else d.roteiro = '';
      d.salvaRt = !P.cadastro.roteiro;
      const co = pub.coordenada;
      pega('coordenada', s.coordenada, co?.label, co ? { k: co.fonte === 'sede' ? 'sg' : 'su', rot: co.fonte === 'sede' ? 'Sede no mapa' : co.fonte === 'entrada' ? 'Entrada' : 'Centro', tip: co.tip } : null);
      pega('acesso', s.acesso, pub.acesso, { k: 'su', rot: 'Sugerido', tip: 'Distância em linha reta até o asfalto mais próximo, pelo mapa de estradas do IBGE (de 2017). Confirme a classe na vistoria.' });
      pega('bioma', s.bioma, pub.bioma, { k: 'ib', rot: 'IBGE', tip: 'Mapa de biomas do IBGE, pela coordenada do imóvel.' });
      pega('bacia', s.bacia, pub.bacia, { k: 'ib', rot: 'IBGE', tip: 'Regiões hidrográficas do IBGE, pela coordenada do imóvel.' });
      pega('reserva_exigida', s.reserva_exigida, pub.reserva, { k: 'su', rot: 'Sugerido', tip: pub.reserva_tip || 'Código Florestal.' });
      pega('solo', s.solo, pub.solo, { k: 'ib', rot: 'IBGE', tip: 'Mapa de solos do IBGE, indicativo. Confira na vistoria.' });
      d.rl_averbada = 'rl_averbada' in s ? s.rl_averbada : !!L.rl;
      d.geo_averbado = 'geo_averbado' in s ? s.geo_averbado : !!(L.geo || L.certificacao);
      d.restricoes = s.restricoes || '';
      // vistoria
      const dono = P.proprietarios[0]?.name || '';
      pega('solicitante', s.solicitante, dono, { k: 'cl', rot: 'Proprietário' });
      d.data_vistoria = s.data_vistoria || ''; d.acompanhante = s.acompanhante || '';
      d.liquidez = s.liquidez || '';
      d.observacoes = s.observacoes || '';
      d.riscos = s.riscos || '';
      if (!d.riscos) { const r = riscoSug(d.onus); if (r) { d.riscos = r; f.riscos = { k: 'su', rot: 'Sugerido', tip: 'Montado com os ônus sem baixa da certidão.' }; } }
      st.d = d; st.f = f;
    };
    const riscoSug = (onus) => {
      const vig = onus.filter((o) => o.situacao === 'vigor' && !o.safra); const ven = onus.filter((o) => o.situacao === 'vencida' && !o.safra);
      const um = (o) => `${o.credor || 'credor não identificado'} (${o.ref}${o.valor ? `, ${o.valor}` : ''})`;
      const out = [];
      if (vig.length) out.push(`Em garantia: ${vig.map(um).join('; ')}.`);
      if (ven.length) out.push(`${ven.length === 1 ? 'Ônus vencido' : 'Ônus vencidos'} ainda sem baixa no cartório: ${ven.map(um).join('; ')}.`);
      return out.join(' ');
    };

    // ---------------------------------------------------------- passo 1 · certidão
    const contaAchados = (L) => {
      if (!L) return 0;
      let n = ['matricula', 'livro_folha', 'aberta_em', 'denominacao', 'municipio', 'cartorio', 'ccir', 'car', 'certificacao'].filter((k) => L[k]).length;
      n += (L.area_ha ? 1 : 0) + (L.transmissao ? 1 : 0) + (L.rl ? 1 : 0) + (L.geo ? 1 : 0) + (L.fecho ? 1 : 0);
      n += (L.confrontantes || []).length + Object.keys(L.lados || {}).length + (L.onus || []).length;
      return n;
    };
    const itens = () => {
      const L = st.L; const P = st.P;
      const dv = st.cmp.filter((c) => c.situacao === 'dv').length;
      const on = L.onus || [];
      const vig = on.filter((o) => o.situacao === 'vigor').length; const ven = on.filter((o) => o.situacao === 'vencida').length; const bx = on.filter((o) => o.situacao === 'baixada').length;
      const semBx = on.filter((o) => o.situacao !== 'baixada' && !o.safra).length;
      const cr = L.confrontantes || []; const lados = Object.keys(L.lados || {});
      const pgOn = [...new Set(on.map((o) => o.pg))].sort((a, b) => a - b);
      const row = (t, dsc, n, pg, warn) => `<div class="avd-it"><span class="avd-oi${warn ? ' w' : ''}">${ic(warn ? 'alert' : 'check', 15, 2.4)}</span><div><b>${esc(t)}</b><small>${esc(dsc)}</small></div>${pill(warn ? 'a' : 'g', n)}<span class="avd-pg">${pg ? `p. ${esc(pg)}` : ''}</span></div>`;
      return [
        row('Imóvel e registro', dv ? `Conferido com o cadastro · ${pl(dv, 'dado está diferente', 'dados estão diferentes')}` : 'Conferido com o cadastro · tudo confere', dv ? pl(dv, 'diferença', 'diferenças') : 'Confere', '1', dv > 0),
        row('Confrontações', L.georreferenciada ? `Georreferenciada · ${pl(cr.length, 'vizinho', 'vizinhos')} em ${pl(cr.reduce((s, c) => s + c.trechos, 0), 'trecho', 'trechos')}${L.certificacao ? ' · certificação do INCRA' : ''}`
          : lados.length ? `Sem georreferenciamento · ${lados.join(', ')}` : 'Não achei na certidão · escreva no passo 2', L.georreferenciada ? pl(cr.length, 'vizinho', 'vizinhos') : `${lados.length} de 4`, '1', !L.georreferenciada && lados.length < 4),
        row('Proprietários', `${P.proprietarios.map((o) => o.name.split(' ').slice(0, 2).join(' ')).join(' e ') || 'Nenhum no cadastro'}${L.transmissao ? ` · ${L.transmissao.ref}` : ''}`, String(P.proprietarios.length), L.transmissao?.pg || '', !P.proprietarios.length),
        row('Ônus e garantias', on.length ? `${vig} em vigor · ${pl(ven, 'vencida sem baixa', 'vencidas sem baixa')} · ${pl(bx, 'baixada', 'baixadas')}` : 'Nenhum ônus achado', semBx ? `${semBx} sem baixa` : 'Livre', pgOn.join(' e '), semBx > 0),
        row('Averbações ambientais', [L.rl ? `Reserva legal (${L.rl.ref})` : '', L.geo ? `georreferenciamento (${L.geo.ref})` : ''].filter(Boolean).join(' e ') || 'Nada averbado sobre reserva e georreferenciamento', String((L.rl ? 1 : 0) + (L.geo ? 1 : 0)), [L.rl?.pg, L.geo?.pg].filter(Boolean).join(' e '), false),
      ].join('');
    };
    const guarda = () => `<label class="avd-gf"><span class="dt-chk"><input type="checkbox" class="dt-check" data-guardar${st.guardar ? ' checked' : ''}></span><span><b>Guardar na ficha do imóvel</b><small>A certidão enviada vira o inteiro teor da matrícula lida. Se já houver uma, a anterior fica no histórico.</small></span></label>`;
    const dz = () => `<label class="avd-dz" data-dz tabindex="0"><input type="file" accept="application/pdf,image/jpeg,image/png" hidden data-dz-in><span class="ic">${ic('up', 20)}</span><div><b>Arraste o PDF ou uma foto da certidão</b><small>ou <u>clique para escolher</u> · PDF, JPG ou PNG · a foto precisa estar reta e legível</small></div></label>`;
    const thumb = `<span class="avd-th" aria-hidden="true">${Array.from({ length: 7 }, (_, i) => `<i style="top:${8 + i * 7}px;right:${8 + (i % 3) * 7}px"></i>`).join('')}</span>`;
    // leitura com avanço de verdade: a barra só anda com o que o servidor avisa (envio, páginas lidas, regras, IA)
    const ETAPAS = [['envio', 'Enviando o arquivo'], ['paginas', 'Lendo as páginas'], ['regras', 'Entendendo registros e averbações'], ['ia', 'Completando um trecho com a IA']];
    const lendo = () => {
      const a = st.av; const ordem = ETAPAS.map((e) => e[0]); const i = ordem.indexOf(a.etapa);
      const item = ([k, t]) => {
        if (k === 'envio' && !a.arquivo) return '';
        if (k === 'ia' && !a.ia) return '';
        const j = ordem.indexOf(k); const est = j < i ? 'ok' : j === i ? 'on' : '';
        const det = k === 'paginas' ? a.detPag : k === 'envio' ? a.detEnvio : '';
        return `<div class="avd-rdi${est ? ` is-${est}` : ''}" data-et="${k}"><span class="avd-oi">${est === 'ok' ? ic('check', 14, 2.4) : est === 'on' ? '<i class="avd-gira"></i>' : ''}</span><b>${t}</b><small>${esc(det || '')}</small></div>`;
      };
      return `<p class="avd-q">Lendo a certidão de inteiro teor…</p><p class="avd-d">${a.imagem ? 'Ela veio escaneada: cada página é lida pela imagem, por isso demora um pouco mais.' : 'Leva alguns segundos. Se ela veio escaneada, um pouco mais.'}</p>
      <div class="avd-rd"><div class="avd-rd-doc" aria-hidden="true"><h4>REGISTRO DE IMÓVEIS · CERTIDÃO DE INTEIRO TEOR</h4>${'m s m m s m m s m m m s m m s m m s m m s'.split(' ').map((c, k) => `<i class="avd-ln ${c}" style="animation-delay:${(k * 0.25).toFixed(2)}s"></i>`).join('')}<span class="avd-scan"></span></div>
      <div class="avd-rd-r"><h3>${esc(a.titulo)}</h3><p>${a.pct}% concluído</p><div class="avd-bar" role="progressbar" aria-label="Leitura da certidão" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${a.pct}"><i style="width:${a.pct}%"></i></div>
      ${ETAPAS.map(item).join('')}</div></div>`;
    };
    const avanca = (g, ev) => {
      const a = st.av;
      if (ev.fase === 'envio') { a.etapa = 'envio'; a.pct = Math.max(a.pct, Math.round(15 * ev.feito / (ev.total || 1))); a.detEnvio = `${Math.round((100 * ev.feito) / (ev.total || 1))}%`; a.titulo = 'Enviando a certidão'; }
      else if (ev.fase === 'recebido') { a.etapa = 'paginas'; a.pct = Math.max(a.pct, 15); a.detEnvio = ''; a.titulo = 'Abrindo a certidão'; }
      else if (ev.fase === 'paginas') {
        a.etapa = 'paginas'; a.imagem = true; const n = ev.total || 1; const f = Math.min(ev.feitas, n);
        a.pct = Math.max(a.pct, 15 + Math.round((70 * f) / n)); a.detPag = `${f} de ${pl(n, 'página', 'páginas')}`;
        a.titulo = f < n ? `Lendo a certidão escaneada · ${f} de ${n} páginas prontas` : 'Páginas lidas';
      } else if (ev.fase === 'ocr') { a.etapa = 'paginas'; a.imagem = true; a.pct = Math.max(a.pct, 30); a.titulo = 'Lendo o texto da imagem'; }
      else if (ev.fase === 'regras') { a.etapa = 'regras'; a.pct = Math.max(a.pct, 88); if (!a.detPag && ev.paginas) a.detPag = pl(ev.paginas, 'página', 'páginas'); a.titulo = 'Entendendo registros e averbações'; }
      else if (ev.fase === 'ia') { a.etapa = 'ia'; a.ia = true; a.pct = Math.max(a.pct, 93); a.titulo = 'Completando um trecho com a IA (dados pessoais escondidos)'; }
      else return;
      const box = g.corpo.querySelector('[data-wz-b]');
      const r = box && st.lendo && st.passo === 1 ? box.querySelector('.avd-rd-r') : null;
      if (!r) return;
      const tmp = document.createElement('div'); tmp.innerHTML = lendo(); // só troca os textos e as etapas: a barra fica, para a largura andar suave
      const nr = tmp.querySelector('.avd-rd-r'); const bar = r.querySelector('.avd-bar');
      r.querySelector('h3').textContent = nr.querySelector('h3').textContent; r.querySelector('p').textContent = nr.querySelector('p').textContent;
      bar.setAttribute('aria-valuenow', a.pct); bar.firstElementChild.style.width = `${a.pct}%`;
      r.querySelectorAll('.avd-rdi').forEach((x) => x.remove()); nr.querySelectorAll('.avd-rdi').forEach((x) => r.append(x));
      const sub = box.querySelector('.avd-d'); const nsub = tmp.querySelector('.avd-d'); if (sub && nsub) sub.textContent = nsub.textContent;
    };
    const lerComAvanco = (campos, aoAvancar) => new Promise((resolve, reject) => {
      const body = new FormData(); body.append('csrf_token', csrf); body.append('progresso', '1');
      Object.entries(campos).forEach(([k, v]) => { if (v != null) body.append(k, v); });
      const xhr = new XMLHttpRequest(); let lido = 0; let buf = ''; let fim = null;
      const consome = () => {
        const t = xhr.responseText || ''; buf += t.slice(lido); lido = t.length; let i;
        while ((i = buf.indexOf('\n')) >= 0) {
          const ln = buf.slice(0, i).trim(); buf = buf.slice(i + 1);
          if (!ln) continue;
          let ev; try { ev = JSON.parse(ln); } catch { continue; }
          if (ev.fase === 'fim') fim = ev; else aoAvancar(ev);
        }
      };
      xhr.open('POST', `/sisgeo/imoveis/${PID}/avaliacao/dados/ler`);
      if (campos.certidao) xhr.upload.onprogress = (e) => { if (e.lengthComputable) aoAvancar({ fase: 'envio', feito: e.loaded, total: e.total }); };
      xhr.onprogress = consome;
      xhr.onload = () => {
        if (xhr.status >= 400) { let m = ''; try { m = JSON.parse(xhr.responseText).message; } catch { /* resposta sem JSON */ } reject(new Error(m || 'Não consegui ler a certidão agora. Tente de novo em alguns minutos.')); return; }
        consome(); if (!fim && buf.trim()) { try { fim = JSON.parse(buf.trim()); } catch { /* linha incompleta */ } }
        if (fim && fim.ok) resolve(fim); else reject(new Error((fim && fim.message) || 'A leitura parou no meio. Tente de novo.'));
      };
      xhr.onerror = () => reject(new Error('Sem conexão com o servidor. Confira a internet e tente de novo.'));
      xhr.send(body);
    });
    const p1 = () => {
      if (st.lendo) return lendo();
      const C = st.P.certidoes; const L = st.L;
      const fonte = L?.fonte || {};
      const c0 = C.find((c) => c.kind === fonte.kind) || C[0];
      const card = c0 ? `<div class="avd-src">${thumb}<div><b>${esc(c0.label)} · versão ${c0.version}</b><small>${esc([c0.sub, c0.pages ? pl(c0.pages, 'página', 'páginas') : '', 'guardada na ficha do imóvel'].filter(Boolean).join(' · '))}</small></div>
          ${c0.status === 'velho' ? pill('a', 'Passou do prazo', 'alert') : pill('g', 'Na ficha', 'check')}
          ${C.length > 1 ? `<label class="avd-sel"><span class="sr-only">Qual certidão</span><select data-cert>${C.map((c) => `<option value="${esc(c.kind)}"${c === c0 ? ' selected' : ''}>${esc(c.label)}</option>`).join('')}</select></label>` : ''}
          <button type="button" class="av-btn${L ? '' : ' is-primary'}" data-ler>${ic(L ? 'troca' : 'doc', 16)}${L ? 'Ler de novo' : 'Ler esta certidão'}</button></div><div class="avd-or">ou</div>` : '';
      const erro = st.erroLeitura ? `<div class="avd-war is-err">${ic('alert', 16)}<span>${esc(st.erroLeitura)}</span></div>` : '';
      if (!L) {
        return `<p class="avd-q">Comece pela certidão de inteiro teor</p><p class="avd-d">O SiSGeo lê a certidão e preenche o que achar. Você confere tudo nos próximos passos.</p>
          ${card}${dz()}${guarda()}${erro}
          <p class="avd-nt">Sem a certidão, siga em frente e digite os dados. O laudo sai do mesmo jeito.</p>`;
      }
      const n = contaAchados(L);
      const atencao = st.cmp.filter((c) => c.situacao === 'dv').length + (L.onus || []).filter((o) => o.situacao === 'vencida').length + (L.avisos || []).length;
      const ia = L.ia_trechos || 0;
      return `<p class="avd-q">Certidão lida</p><p class="avd-d">${esc(fonte.guardada_agora ? `Certidão enviada agora e guardada na ficha (versão ${fonte.version})` : fonte.origem === 'enviada' ? 'Certidão enviada agora' : (fonte.label || 'Certidão da ficha'))} · lida em ${esc(L.lida_em || '')}${L.ocr ? ' · veio escaneada' : ''}</p>
        ${card || ''}${dz()}${guarda()}${erro}
        <div class="avd-ok"><span class="ic">${ic('doc', 24)}</span><div><b>O SiSGeo leu ${pl(L.pages, 'página', 'páginas')} e achou ${pl(n, 'informação', 'informações')}</b><small>${atencao ? `${pl(atencao, 'precisa', 'precisam')} da sua atenção` : 'Nada fora do lugar'}${ia ? ` · ${pl(ia, 'trecho lido', 'trechos lidos')} com IA, sem dados pessoais` : ''}</small></div></div>
        <div class="avd-li">${itens()}</div>
        ${ia ? `<div class="avd-ia">${ic('raio', 16)}<span>${pl(ia, 'trecho difícil foi lido', 'trechos difíceis foram lidos')} com ajuda da IA. Nomes, CPF e endereços foram escondidos antes do envio.</span></div>` : ''}`;
    };

    // ---------------------------------------------------------- passo 2 · imóvel
    const mapa = () => {
      const g = st.P.cadastro.geometry;
      const polys = !g ? [] : g.type === 'Polygon' ? [g.coordinates] : g.type === 'MultiPolygon' ? g.coordinates : [];
      const pts = polys.flatMap((p) => p[0] || []);
      if (pts.length < 3) return '';
      const lat0 = pts.reduce((s, p) => s + p[1], 0) / pts.length; const kx = Math.cos(lat0 * Math.PI / 180);
      const xs = pts.map((p) => p[0] * kx); const ys = pts.map((p) => p[1]);
      const minx = Math.min(...xs); const maxy = Math.max(...ys); const w = Math.max(...xs) - minx || 1e-9; const hh = maxy - Math.min(...ys) || 1e-9;
      const k = Math.min(190 / w, 170 / hh); const ox = (230 - w * k) / 2; const oy = (205 - hh * k) / 2;
      const path = polys.map((p) => `M${(p[0] || []).map((q) => `${(ox + (q[0] * kx - minx) * k).toFixed(1)},${(oy + (maxy - q[1]) * k).toFixed(1)}`).join('L')}Z`).join('');
      return `<div class="avd-map"><svg viewBox="0 0 230 210" role="img" aria-label="Perímetro cadastrado do imóvel"><path d="${path}" fill="rgba(68,106,54,.12)" stroke="#446A36" stroke-width="2.2" stroke-linejoin="round"></path><path d="M214 14v14M209 19l5-5 5 5" stroke="#5B6660" stroke-width="1.4" fill="none"></path><text x="214" y="40" font-size="9" fill="#5B6660" text-anchor="middle">N</text></svg><small>Perímetro do cadastro · ${esc(st.P.cadastro.area)} ha</small></div>`;
    };
    const CORES = ['#446A36', '#1F5FA8', '#D18A00', '#8A5CC2', '#B42318', '#0E7C7B', '#5B6660'];
    const p2 = () => {
      const C = st.P.cadastro; const L = st.L || {}; const cmp = Object.fromEntries(st.cmp.map((c) => [c.key, c]));
      const dv = st.cmp.filter((c) => c.situacao === 'dv'); const ok = st.cmp.filter((c) => c.situacao === 'ok');
      const resumo = st.L ? `<div class="avd-cf2"><span class="ic">${ic('casa', 18)}</span><div><b>Cadastro do imóvel × certidão</b><small>${pl(ok.length, 'dado confere', 'dados conferem')}${dv.length ? ` · ${pl(dv.length, 'está diferente', 'estão diferentes')}` : ''}</small></div>${dv.length ? pill('a', pl(dv.length, 'diferença', 'diferenças'), 'alert') : pill('g', 'Tudo confere', 'check')}</div>` : '';
      const area = cmp.area;
      const dvBox = dv.length ? `<div class="avd-dv"><span>${ic('alert', 18)}</span><div><b>${dv.length === 1 ? `${esc(dv[0].label)}: a certidão é diferente do cadastro` : 'A certidão tem dados diferentes do cadastro'}</b><table>${dv.map((c) => `<tr><td>${esc(c.label)}</td><td>No cadastro <b>${esc(c.cadastro || '—')}</b></td><td>Na certidão <b>${esc(c.certidao)}</b></td><td>${CAD[c.key] ? `<button type="button" class="avd-us" data-usa="${esc(c.key)}">${ic('check', 13, 2.4)}Usar o da certidão</button>` : ''}</td></tr>`).join('')}</table><span id="avd-dv-nota">Se a certidão estiver certa, corrija nos campos marcados ou use o valor dela. Ao salvar os dados do laudo, o cadastro do imóvel é atualizado.</span></div><a class="avd-b2" href="${esc(C.url)}" target="_blank" rel="noopener">${ic('edit', 15)}Abrir o cadastro</a></div>` : '';
      let conf = '';
      const cr = L.confrontantes || [];
      if (L.georreferenciada && cr.length) {
        conf = `${h('Confrontações · georreferenciada', 'Vizinhos da certidão; o desenho é o do cadastro')}
          <div class="avd-geo">${mapa()}<div>${cr.map((c, i) => `<div class="avd-cr"><i style="background:${CORES[i % CORES.length]}"></i><div><b>${esc(c.nome)}</b><small>${esc([c.mat ? `Mat. ${c.mat}` : 'Sem matrícula', pl(c.trechos, 'trecho', 'trechos'), c.metros ? `${Math.round(c.metros).toLocaleString('pt-BR')} m` : ''].filter(Boolean).join(' · '))}</small></div></div>`).join('')}</div></div>
          <div class="avd-ar"><div><span>Desenho usado no laudo</span><b>Cadastro do imóvel</b></div><div><span>Vértices na certidão</span><b>${L.vertices || '—'}</b></div><div><span>Certificação do INCRA</span><b>${L.certificacao ? `${esc(L.certificacao.slice(0, 8))}…${esc(L.certificacao.slice(-4))}` : '—'}</b></div></div>
          <p class="avd-nt">A certidão só confere o desenho e diz quem faz divisa. No laudo sai a lista dos vizinhos.</p>`;
      } else if (st.d.confrLivre) {
        conf = `${h('Confrontações')}${ta('confr_livre', 'Confrontações (norte, sul, leste e oeste)', st.d.confrLivre, '', 3)}`;
      } else {
        const lad = st.d.lados; const fl = (k, rot) => fd(`lado_${k}`, rot, lad[k], lad[k] && (L.lados || {})[k] === lad[k] ? tag('ct', 'Certidão · p. 1') : '', `maxlength="120" placeholder="Quem faz divisa a ${rot.toLowerCase()}"`, st.L && !lad[k] ? ' falta' : '');
        const faltam = st.L ? ['norte', 'sul', 'leste', 'oeste'].filter((k) => !lad[k]) : [];
        conf = `${h(st.L ? 'Confrontações · sem georreferenciamento' : 'Confrontações', st.L ? 'A certidão só dá os nomes de cada lado' : '')}
          <div class="avd-g2">${fl('norte', 'Norte')}${fl('sul', 'Sul')}</div><div class="avd-g2">${fl('leste', 'Leste')}${fl('oeste', 'Oeste')}</div>
          ${faltam.length ? `<div class="avd-war">${ic('alert', 16)}<span>${faltam.length === 4 ? 'Não achei as confrontações na certidão.' : `O lado ${faltam.join(', ')} não ficou claro na certidão.`} Escreva à mão.</span></div>` : ''}`;
      }
      return `<p class="avd-q">Confira o imóvel e o registro</p><p class="avd-d">Os dados do imóvel vêm do cadastro. O que estiver diferente da certidão pode ser corrigido aqui e vai para o cadastro ao salvar.</p>
        ${resumo}
        <div class="avd-g2">${cdEd('nome', 'Nome do imóvel', cmp.nome?.situacao)}${cdEd('municipio', 'Município', cmp.municipio?.situacao)}</div>
        <div class="avd-g3">${cdEd('matricula', 'Matrícula', cmp.matricula?.situacao)}${fd('livro_folha', 'Livro e folha', st.d.livro_folha, tagDe('livro_folha'), 'maxlength="60" placeholder="Ex.: Livro 2 · fl. 10"')}${fd('aberta_em', 'Aberta em', st.d.aberta_em, tagDe('aberta_em'), 'inputmode="numeric" maxlength="10" placeholder="dd/mm/aaaa" data-data')}</div>
        <div class="avd-g3">${cd('Cartório', C.office, '')}${cdEd('area', 'Área na matrícula (ha)', area?.situacao)}<label class="av-fd avd-fd ok ro"><span>Área avaliada (ha)</span>${tag('sg', 'Do SiSGeo')}<input value="${esc(C.area || '—')}" readonly tabindex="-1"></label></div>
        ${dvBox}${conf}`;
    };

    // ---------------------------------------------------------- passo 3 · ônus
    // onde está na certidão: abre o PDF guardado na ficha naquela página; certidão só enviada (sem guardar) vira etiqueta
    const pgCert = (ref, pg) => {
      if (!ref && !pg) return '<span class="avd-pgl is-vz">—</span>';
      const t = `${esc(ref || 'Certidão')}${pg ? ` · p. ${pg}` : ''}`;
      const F = st.L?.fonte || {};
      if (F.origem === 'ficha' && F.kind && pg) {
        const url = `/sisgeo/imoveis/${PID}/documentos/pdf?tipo=${encodeURIComponent(F.kind)}&versao=${encodeURIComponent(F.version || '')}#page=${pg}`;
        return `<a class="avd-pgl" href="${url}" target="_blank" rel="noopener" aria-label="Abrir a certidão na página ${pg} (${esc(ref || '')})">${ic('doc', 13)}${t}</a>`;
      }
      return `<span class="avd-pgl">${ic('doc', 13)}${t}</span>`;
    };
    const onusCard = (o, i) => {
      const sit = o.situacao; const cls = sit === 'baixada' ? ' off' : sit === 'vencida' ? ' ven' : '';
      const pills = { vigor: pill('b', 'Em vigor'), vencida: pill('a', 'Sem baixa') };
      const aberto = st.abertoOnus === i; const editando = st.editOnus === i;
      const tit = o.credor || (contrato(o) ? (o.tipo || 'Contrato') : 'Credor não identificado');
      const sub = [o.credor || contrato(o) ? o.tipo : '', sit === 'baixada' && o.cedula ? o.cedula.replace(/^.*?(n[º°o]\.?\s*\S+)$/i, 'Cédula $1') : ''].filter(Boolean).join(' · ');
      const venc = sit === 'baixada' ? `<i class="avd-bxd">${ic('check', 13, 2.4)}Baixada${o.baixa_data ? ` em ${esc(o.baixa_data)}` : (o.baixa ? ` · ${esc(o.baixa)}` : '')}</i>`
        : o.vencimento ? `${sit === 'vencida' ? 'Venceu ' : ''}${esc(o.vencimento)}` : '<span class="avd-mut">Não lido</span>';
      const det = [
        o.cedula ? `<span>${esc(o.cedula)}${o.data ? ` · formalizada em ${esc(o.data)}` : ''}</span>` : (o.data ? `<span>Formalizada em ${esc(o.data)}</span>` : ''),
        ...(o.aditivos || []).map((a) => `<i class="avd-ch">${ic('doc', 12)}Aditivo ${esc(a)}</i>`),
        o.safra ? `<i class="avd-ch">${ic('folha', 12)}Penhor de safra · não grava a terra</i>` : '',
        o.leilao ? `<i class="avd-ch">${ic('balanca', 12)}Leilão ${esc(o.leilao)}</i>` : '',
        o.ia ? `<i class="avd-ch ia">${ic('raio', 12)}Lido com IA · confira</i>` : '',
      ].filter(Boolean).join('');
      const edit = editando ? `<div class="avd-oe" data-oe="${i}">
          <div class="avd-g2">${fd('o_tipo', 'Tipo', o.tipo, '', 'maxlength="60"')}${fd('o_credor', 'Credor', o.credor, '', 'maxlength="80" placeholder="Banco ou cooperativa"')}</div>
          <div class="avd-g3">${fd('o_valor', 'Valor', o.valor, '', 'maxlength="40" placeholder="R$ 0,00"')}${fd('o_venc', 'Vencimento', o.vencimento, '', 'inputmode="numeric" maxlength="10" placeholder="dd/mm/aaaa" data-data')}${fd('o_ref', 'Registro', o.ref, '', 'maxlength="12" placeholder="R-1"')}</div>
          ${seg('o_sit', SITU, sit, 'is-3')}
          <div class="avd-oe-a"><button type="button" class="av-lk is-danger" data-o-tira="${i}">${ic('trash', 15)}Tirar da lista</button><button type="button" class="av-btn is-primary" data-o-ok="${i}">${ic('check', 15, 2.4)}Pronto</button></div></div>` : '';
      const detBox = aberto && !editando ? `<div class="avd-odt">${det}<button type="button" class="avd-oc" data-o-cor="${i}">${ic('edit', 14)}Corrigir</button></div>` : '';
      const baixa = sit === 'baixada' && (o.baixa_ref || o.baixa) ? `<div class="avd-obl"><b>Baixa</b>${pgCert(o.baixa_ref || String(o.baixa).split(' ')[0], o.baixa_pg)}${o.baixa_motivo ? `<span>${esc(o.baixa_motivo)}</span>` : ''}${o.baixa_aviso ? `<span class="w">${ic('alert', 13)}${esc(o.baixa_aviso)}</span>` : ''}</div>` : '';
      const nota = sit === 'vencida' ? `<p class="avd-ont">${ic('alert', 13)}Grava o imóvel até a baixa. Peça ao banco o termo de quitação.</p>` : '';
      return `<div class="avd-ox${cls}${aberto ? ' is-ab' : ''}"><div class="avd-ox-r"><button type="button" class="avd-ox-b" data-o-ed="${i}" aria-expanded="${aberto}"><span class="bk">${ic('banco', 20)}</span><span class="avd-ox-t"><b>${esc(tit)}</b><small>${esc(sub || '—')}</small></span><span class="avd-ox-v">${esc(o.valor || '—')}</span><span class="avd-ox-d">${venc}</span></button><span class="avd-ox-c">${pgCert(o.ref, o.pg)}</span>${pills[sit] || '<span></span>'}<span class="avd-ox-cv" aria-hidden="true">${ic('chev', 16)}</span></div>${detBox}${baixa}${nota}${edit}</div>`;
    };
    const p3 = () => {
      const P = st.P; const L = st.L || {}; const on = st.d.onus;
      const ini = (n) => esc(n.split(' ').filter(Boolean).slice(0, 2).map((x) => x[0]).join('').toUpperCase());
      const own = P.proprietarios.length ? `<div class="avd-oo"><span class="avd-lb">Proprietários</span>${P.proprietarios.map((o) => `<span class="avd-pe"><span class="in">${ini(o.name)}</span>${esc(o.name)}${o.share ? ` <em>${esc(o.share)}</em>` : ''}</span>`).join('')}${L.transmissao ? `<span class="avd-oo-c">${pgCert(L.transmissao.ref, L.transmissao.pg)}</span>` : ''}</div>`
        : `<p class="avd-nt">Nenhum proprietário no cadastro. Cadastre em <a class="av-lk" href="${esc(P.cadastro.url)}" target="_blank" rel="noopener">Imóveis</a>.</p>`;
      const ativos = on.map((o, i) => [o, i]).filter(([o]) => o.situacao !== 'baixada');
      const vig = ativos.filter(([o]) => o.situacao === 'vigor'); const ven = ativos.filter(([o]) => o.situacao === 'vencida');
      const bx = on.map((o, i) => [o, i]).filter(([o]) => o.situacao === 'baixada');
      const semBx = ativos.filter(([o]) => !o.safra).map(([o]) => o);
      const soma = semBx.reduce((s, o) => s + Number(o.valor_num || 0), 0);
      const hoje = new Date();
      const prox = semBx.map((o) => toDate(o.vencimento)).filter((x) => x && x >= hoje).sort((a, b) => a - b)[0];
      const fc = L.fecho_check;
      // avisos que já aparecem dentro do card da baixa não se repetem soltos
      const noCard = on.filter((o) => o.baixa_aviso).map((o) => `${o.baixa_ref} cita o`);
      const avisos = (L.avisos || []).filter((a) => !noCard.some((t) => a.includes(t)));
      const lista = [...vig, ...ven].map(([o, i]) => onusCard(o, i)).join('');
      return `<div class="avd-ohd"><p class="avd-q">Proprietários, ônus e garantias</p>${fc ? (fc.ok ? pill('g', 'Fecho da certidão confere', 'check') : pill('a', 'Fecho não confere', 'alert')) : ''}</div>
        ${own}
        ${on.length ? `<div class="avd-sum is-4"><div><span>Sem baixa no cartório</span><b>R$ ${brl(soma)}</b></div><div><span>Em vigor</span><b>${vig.length}</b></div><div class="${ven.length ? 'a' : ''}"><span>Vencida, sem baixa</span><b>${ven.length}</b></div><div><span>Próximo vencimento</span><b>${prox ? prox.toLocaleDateString('pt-BR') : '—'}</b></div></div>`
          : `<p class="avd-vz">${st.L ? 'A certidão não tem ônus.' : 'Nenhum ônus na lista.'}</p>`}
        ${fc && !fc.ok ? `<div class="avd-war">${ic('alert', 16)}<span>${esc(fc.texto)}</span></div>` : ''}
        ${avisos.map((a) => `<div class="avd-war">${ic('alert', 16)}<span>${esc(a)}</span></div>`).join('')}
        ${lista ? `<div class="avd-oth" aria-hidden="true"><span></span><span>Ônus</span><span>Valor</span><span>Vencimento</span><span>Na certidão</span></div>${lista}` : ''}
        ${bx.length ? `<button type="button" class="avd-obx" data-bx aria-expanded="${st.verBx}">Baixados · ${bx.length}<span class="cv${st.verBx ? ' on' : ''}">${ic('chev', 16)}</span></button>` : ''}
        ${bx.length && st.verBx ? `<div class="avd-obxs">${bx.map(([o, i]) => onusCard(o, i)).join('')}</div>` : ''}
        <button type="button" class="avd-oadd" data-o-novo>${ic('mais', 15)}Adicionar ônus</button>
        <div class="avd-odm"><span class="avd-lb">Situação do domínio</span>${seg('dominio', DOMINIOS.map((x) => [x, x]), st.d.dominio, 'is-3')}</div>`;
    };

    // ---------------------------------------------------------- passo 4 · ambiente
    const p4 = () => {
      const d = st.d; const L = st.L || {}; const P = st.P;
      const semMapa = !P.cadastro.has_geometry ? `<div class="avd-war">${ic('alert', 16)}<span>O imóvel não tem perímetro no cadastro: coordenada, solo, bacia e acesso ficam para digitar.</span></div>` : '';
      return `<p class="avd-q">Localização e ambiente</p><p class="avd-d">O SiSGeo já trouxe quase tudo. Ajuste o que conhecer melhor. Passe o mouse no ⓘ de cada etiqueta para ver de onde veio.</p>
        ${semMapa}
        ${ta('roteiro', 'Roteiro de acesso', d.roteiro, tagDe('roteiro'), 2, ' is-rs', 'maxlength="600" placeholder="Saindo da cidade, por onde ir até a porteira"')}
        ${P.cadastro.roteiro && P.cadastro.roteiro === d.roteiro ? '' : sw('salvaRt', 'Guardar este roteiro no cadastro do imóvel', 'Assim o próximo laudo já sai com ele', d.salvaRt)}
        <div class="avd-g2">${fd('coordenada', 'Coordenada do imóvel', d.coordenada, tagDe('coordenada'), 'maxlength="60"')}${fd('acesso', 'Situação e acesso', d.acesso, tagDe('acesso'), 'maxlength="80" placeholder="Ex.: Boa · asfalto a 12 km"')}</div>
        <div class="avd-g3">${fd('bioma', 'Bioma', d.bioma, tagDe('bioma'), 'maxlength="60"')}${fd('bacia', 'Bacia hidrográfica', d.bacia, tagDe('bacia'), 'maxlength="120"')}${fd('reserva_exigida', 'Reserva exigida', d.reserva_exigida, tagDe('reserva_exigida'), 'maxlength="80"')}</div>
        ${fd('solo', 'Solo predominante', d.solo, tagDe('solo'), 'maxlength="200"')}
        ${sw('rl_averbada', 'Reserva legal averbada na matrícula', L.rl ? `Achada na ${L.rl.ref}${L.rl.ano ? `, de ${L.rl.ano}` : ''} · desligado sai “Nada consta”` : 'Desligado sai “Nada consta” no laudo', d.rl_averbada)}
        ${sw('geo_averbado', 'Georreferenciamento averbado', L.geo ? `Achado na ${L.geo.ref}${L.geo.ano ? `, de ${L.geo.ano}` : ''}${L.certificacao ? ' · certificação no INCRA' : ''}` : L.certificacao ? 'Certificação do INCRA na certidão' : 'Desligado sai “Nada consta” no laudo', d.geo_averbado)}
        ${ta('restricoes', 'Restrições físicas e ambientais', d.restricoes, '', 1, '', 'maxlength="400" placeholder="Ex.: Não há restrições de uso."')}`;
    };

    // ---------------------------------------------------------- passo 5 · vistoria
    const p5 = () => {
      const d = st.d;
      const temConfr = st.L && ((st.L.confrontantes || []).length || Object.values(d.lados).some(Boolean));
      const nCert = ['livro_folha', 'aberta_em'].filter((k) => st.f[k]?.k === 'ct').length + (st.L ? d.onus.length : 0) + (temConfr ? 1 : 0);
      const nSis = Object.values(st.f).filter((x) => x && ['sg', 'ib', 'su', 'gg'].includes(x.k)).length;
      return `<p class="avd-q">Vistoria e conclusão</p><p class="avd-d">O que só quem foi ao imóvel sabe.</p>
        <div class="avd-g3">${fd('solicitante', 'Solicitante', d.solicitante, tagDe('solicitante'), 'maxlength="120"')}${fd('data_vistoria', 'Data da vistoria', d.data_vistoria, '', 'inputmode="numeric" maxlength="10" placeholder="dd/mm/aaaa" data-data')}${fd('acompanhante', 'Quem acompanhou', d.acompanhante, '', 'maxlength="120"')}</div>
        ${h('Liquidez do imóvel', 'Facilidade de vender na região')}${seg('liquidez', LIQUIDEZ.map((x) => [x, x]), d.liquidez, 'is-3')}
        <div class="avd-sp">${ta('riscos', 'Garantias e pendências', d.riscos, tagDe('riscos'), 4, '', 'maxlength="800"')}</div>
        <div class="avd-sp">${ta('observacoes', 'Observações', d.observacoes, '', 6, '', 'maxlength="1500"')}</div>
        <div class="avd-cf">${nCert ? pill('b', `${nCert} da certidão`, 'doc') : ''}${nSis ? pill('g', `${nSis} do SiSGeo`, 'mapa') : ''}</div>`;
    };

    // ---------------------------------------------------------- ler campos do passo
    const lerOnus = (g) => {
      const box = g.corpo.querySelector('[data-oe]');
      if (!box) return;
      const i = Number(box.dataset.oe); const o = st.d.onus[i];
      const v = (n) => box.querySelector(`[name=${n}]`).value.trim();
      o.tipo = v('o_tipo'); o.credor = v('o_credor'); o.ref = v('o_ref').toUpperCase(); o.vencimento = v('o_venc');
      if (v('o_valor') !== (o.valor || '')) { o.valor = v('o_valor'); const m = /R\$\s*([\d.]+,\d{2})/.exec(o.valor); o.valor_num = m ? Number(m[1].replace(/\./g, '').replace(',', '.')) : 0; }
      o.situacao = valSeg(box, 'o_sit') || o.situacao;
      o.ia = false;
    };
    const lerPasso = (g) => {
      const v = (n) => { const el = g.corpo.querySelector(`[name=${n}]`); return el ? (el.type === 'checkbox' ? el.checked : el.value.trim()) : undefined; };
      const d = st.d;
      const set = (k, n = k) => { const x = v(n); if (x === undefined) return; if (x !== d[k] && st.f[k] && typeof x === 'string') delete st.f[k]; d[k] = x; };
      if (st.passo === 2) {
        set('livro_folha'); set('aberta_em');
        Object.keys(CAD).forEach((k) => {
          const x = v(`cad_${k}`); if (x === undefined) return;
          if (x === (st.P.cadastro[CAD[k]] || '')) { delete st.cad[k]; return; }
          if (!x) throw new Error('Preencha o campo marcado como diferente ou use o valor da certidão.');
          if (k === 'area' && !(Number(x.replace(/\./g, '').replace(',', '.')) > 0)) throw new Error('Confira a área na matrícula (ex.: 5,0410).');
          st.cad[k] = x;
        });
        ['norte', 'sul', 'leste', 'oeste'].forEach((k) => { const x = v(`lado_${k}`); if (x !== undefined) d.lados[k] = x; });
        if (v('confr_livre') !== undefined) d.confrLivre = v('confr_livre');
        if (d.aberta_em && !toDate(d.aberta_em)) throw new Error('Confira a data de abertura da matrícula (dd/mm/aaaa).');
      } else if (st.passo === 3) {
        lerOnus(g);
        const dm = valSeg(g.corpo, 'dominio'); if (dm && dm !== d.dominio) { d.dominio = dm; delete st.f.dominio; }
      } else if (st.passo === 4) {
        ['roteiro', 'coordenada', 'acesso', 'bioma', 'bacia', 'reserva_exigida', 'solo', 'restricoes'].forEach((k) => set(k));
        const s = v('salvaRt'); d.salvaRt = s === undefined ? false : s;
        d.rl_averbada = v('rl_averbada'); d.geo_averbado = v('geo_averbado');
      } else if (st.passo === 5) {
        ['solicitante', 'data_vistoria', 'acompanhante', 'riscos', 'observacoes'].forEach((k) => set(k));
        const lq = valSeg(g.corpo, 'liquidez'); if (lq) d.liquidez = lq;
        if (d.data_vistoria && !toDate(d.data_vistoria)) throw new Error('Confira a data da vistoria (dd/mm/aaaa).');
      }
    };
    const confrTexto = () => {
      const L = st.L || {};
      if (L.georreferenciada && (L.confrontantes || []).length) return L.confrontantes.map((c) => `${c.nome}${c.mat ? ` (matrícula ${c.mat})` : ''}`).join('; ');
      if (st.d.confrLivre) return st.d.confrLivre;
      return ['norte', 'sul', 'leste', 'oeste'].filter((k) => st.d.lados[k]).map((k) => `${k[0].toUpperCase()}${k.slice(1)}: ${st.d.lados[k]}`).join('; ');
    };

    // ---------------------------------------------------------- desenho
    const desenha = (g) => {
      g.corpo.querySelector('[data-wz-st]').innerHTML = NOMES.map((n, i) => `<li class="${i + 1 < st.passo ? 'is-ok' : i + 1 === st.passo ? 'is-on' : ''}"${i + 1 === st.passo ? ' aria-current="step"' : ''}><button type="button" data-ir="${i + 1}"${st.carregando || st.lendo ? ' disabled' : ''}><span>${i + 1 < st.passo ? ic('check', 13, 2.6) : i + 1}</span><b>${n}</b></button></li>`).join('');
      const b = g.corpo.querySelector('[data-wz-b]');
      b.innerHTML = st.carregando ? `<div class="avd-load" role="status"><span class="avd-sp-i" aria-hidden="true"></span><b>Juntando os dados do imóvel…</b><small>Cadastro, certidão e mapas públicos. Na primeira vez leva alguns segundos.</small></div>`
        : [p1, p2, p3, p4, p5][st.passo - 1]();
      b.classList.remove('is-in'); void b.offsetWidth; b.classList.add('is-in');
      g.corpo.querySelector('[data-wz-n]').textContent = `Passo ${st.passo} de 5`;
      const volta = g.corpo.querySelector('[data-wz-voltar]'); volta.hidden = st.passo === 1;
      const go = g.corpo.querySelector('[data-wz-go]');
      go.disabled = st.carregando || st.lendo;
      go.innerHTML = st.passo === 5 ? `${ic('check', 17, 2.4)}Salvar dados do laudo` : st.passo === 1 ? `${st.L ? 'Conferir os dados' : 'Continuar'}${ic('seta', 16, 2.2)}` : `Continuar${ic('seta', 16, 2.2)}`;
      liga(g);
      // o rótulo do campo para antes da etiqueta de origem (cada etiqueta tem um tamanho)
      b.querySelectorAll('.avd-fd>.avd-tg,.avd-ta>.avd-tg').forEach((t) => { const lab = t.parentElement.querySelector(':scope>span'); if (lab) lab.style.right = `${t.offsetWidth + 22}px`; });
      g.corpo.scrollTop = 0;
    };
    const ler = async (g, arquivo) => {
      st.erroLeitura = ''; st.lendo = true;
      st.av = { pct: 0, etapa: arquivo ? 'envio' : 'paginas', arquivo: !!arquivo, imagem: false, ia: false, detPag: '', detEnvio: '', titulo: arquivo ? 'Enviando a certidão' : 'Abrindo a certidão' };
      desenha(g);
      const sel = g.corpo.querySelector('[data-cert]');
      const kind = sel ? sel.value : (st.P.certidoes[0]?.kind || '');
      try {
        const out = await lerComAvanco(arquivo ? { certidao: arquivo, guardar: st.guardar ? '1' : '' } : { tipo: kind }, (ev) => avanca(g, ev));
        if (out.data.certidoes) st.P.certidoes = out.data.certidoes;
        st.av.pct = 100; st.av.etapa = 'fim';
        st.L = out.data.leitura; st.cmp = out.data.comparacao;
        const keep = { ...st.P.dados }; // a leitura nova manda nos campos que vêm da certidão
        ['onus', 'livro_folha', 'aberta_em', 'dominio', 'riscos', 'rl_averbada', 'geo_averbado', 'confrontacoes'].forEach((k) => delete keep[k]);
        st.P.dados = keep;
        monta();
      } catch (err) { st.erroLeitura = err.message; }
      st.lendo = false; desenha(g);
    };
    const liga = (g) => {
      const b = g.corpo.querySelector('[data-wz-b]');
      b.querySelectorAll('[data-data]').forEach((el) => el.addEventListener('input', () => { const x = el.value.replace(/\D/g, '').slice(0, 8); el.value = x.length > 4 ? `${x.slice(0, 2)}/${x.slice(2, 4)}/${x.slice(4)}` : x.length > 2 ? `${x.slice(0, 2)}/${x.slice(2)}` : x; }));
      ligaSeg(b);
      const marca = (el) => el.closest('[data-cad]').classList.toggle('muda', el.value.trim() !== el.dataset.orig);
      b.querySelectorAll('[data-cad] input').forEach((el) => el.addEventListener('input', () => marca(el)));
      b.querySelectorAll('[data-usa]').forEach((x) => x.addEventListener('click', () => {
        const k = x.dataset.usa; const c = st.cmp.find((r) => r.key === k); const el = b.querySelector(`[name=cad_${k}]`);
        if (!c || !el) return;
        let val = c.certidao || '';
        const uf = /^(.+?)\s*\(([A-Z]{2})\)$/.exec(val); // "Planalto (BA)" no jeito do cadastro
        if (k === 'municipio' && uf) val = / - [A-Z]{2}$/.test(el.dataset.orig) ? `${uf[1]} - ${uf[2]}` : `${uf[1]}, ${uf[2]}`;
        el.value = val; marca(el); el.focus({ preventScroll: true });
      }));
      const gd = b.querySelector('[data-guardar]'); if (gd) gd.addEventListener('change', () => { st.guardar = gd.checked; });
      const lb = b.querySelector('[data-ler]'); if (lb) lb.addEventListener('click', () => ler(g));
      const dzEl = b.querySelector('[data-dz]');
      if (dzEl) {
        const inp = dzEl.querySelector('[data-dz-in]');
        inp.addEventListener('change', () => { if (inp.files[0]) ler(g, inp.files[0]); });
        dzEl.addEventListener('keydown', (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); inp.click(); } });
        ['dragenter', 'dragover'].forEach((t) => dzEl.addEventListener(t, (e) => { e.preventDefault(); dzEl.classList.add('is-over'); }));
        ['dragleave', 'drop'].forEach((t) => dzEl.addEventListener(t, (e) => { e.preventDefault(); dzEl.classList.remove('is-over'); }));
        dzEl.addEventListener('drop', (e) => { const f = e.dataTransfer.files[0]; if (f) ler(g, f); });
      }
      const bx = b.querySelector('[data-bx]'); if (bx) bx.addEventListener('click', () => { lerOnus(g); st.abertoOnus = -1; st.verBx = !st.verBx; desenha(g); });
      b.querySelectorAll('[data-o-cor]').forEach((x) => x.addEventListener('click', () => { const i = Number(x.dataset.oCor); lerOnus(g); st.editOnus = i; desenha(g); b.querySelector(`[data-oe="${i}"] input`)?.focus({ preventScroll: true }); }));
      b.querySelectorAll('[data-o-ed]').forEach((x) => x.addEventListener('click', () => { const i = Number(x.dataset.oEd); lerOnus(g); st.abertoOnus = st.abertoOnus === i ? -1 : i; st.editOnus = -1; desenha(g); b.querySelector(`[data-oe="${i}"] input`)?.focus({ preventScroll: true }); }));
      b.querySelectorAll('[data-o-ok]').forEach((x) => x.addEventListener('click', () => { lerOnus(g); st.editOnus = -1; desenha(g); }));
      b.querySelectorAll('[data-o-tira]').forEach((x) => x.addEventListener('click', () => { st.d.onus.splice(Number(x.dataset.oTira), 1); st.abertoOnus = -1; st.editOnus = -1; desenha(g); }));
      const nv = b.querySelector('[data-o-novo]'); if (nv) nv.addEventListener('click', () => { lerOnus(g); st.d.onus.push({ ref: '', tipo: 'Hipoteca', credor: '', cedula: '', valor: '', valor_num: 0, data: '', vencimento: '', situacao: 'vigor', aditivos: [] }); st.abertoOnus = st.d.onus.length - 1; desenha(g); });
    };
    const salvar = async () => {
      const d = st.d;
      const onus = d.onus.filter((o) => o.tipo || o.credor || o.valor);
      const payload = {
        livro_folha: d.livro_folha, aberta_em: d.aberta_em, confrontacoes: confrTexto(), dominio: d.dominio, roteiro: d.roteiro, coordenada: d.coordenada, acesso: d.acesso,
        bioma: d.bioma, bacia: d.bacia, reserva_exigida: d.reserva_exigida, solo: d.solo, restricoes: d.restricoes, rl_averbada: !!d.rl_averbada, geo_averbado: !!d.geo_averbado,
        rl_ref: st.L?.rl?.ref || '', geo_ref: st.L?.geo?.ref || '', transmissao: st.L?.transmissao ? `${st.L.transmissao.ref}${st.L.transmissao.data ? ` · ${st.L.transmissao.data}` : ''}` : '',
        certidao: st.L ? `${st.L.fonte?.label || 'Certidão de inteiro teor'}${st.L.fonte?.version ? ` · versão ${st.L.fonte.version}` : ''} · lida em ${st.L.lida_em || ''}` : '',
        solicitante: d.solicitante, data_vistoria: d.data_vistoria, acompanhante: d.acompanhante, liquidez: d.liquidez, riscos: d.riscos, observacoes: d.observacoes,
        finalidade: st.P.dados.finalidade || '', onus, salvar_roteiro: !!d.salvaRt && !!d.roteiro, cadastro: st.cad,
      };
      await cx.salva('dados', payload);
    };

    I.abreGaveta({
      titulo: 'Dados do laudo', sub: cx.sub, centro: true, semRodape: true, classe: 'av-gv av-wz avd',
      corpo: `<ol class="av-wz-st avd-st" data-wz-st></ol><div class="av-wz-b" data-wz-b></div>
        <div class="av-wz-f"><span data-wz-n></span><button type="button" class="av-btn" data-wz-voltar>Voltar</button><button type="button" class="av-btn is-primary" data-wz-go></button></div>`,
      pronto: async (g) => {
        desenha(g);
        g.corpo.querySelector('[data-wz-st]').addEventListener('click', (e) => {
          const x = e.target.closest('[data-ir]'); if (!x || x.disabled) return;
          g.erro('');
          try { lerPasso(g); } catch (err) { g.erro(err.message); return; }
          st.abertoOnus = -1; st.passo = Number(x.dataset.ir); desenha(g);
        });
        g.corpo.querySelector('[data-wz-voltar]').addEventListener('click', () => { g.erro(''); try { lerPasso(g); } catch { /* volta mesmo assim */ } st.abertoOnus = -1; st.passo -= 1; desenha(g); });
        g.corpo.querySelector('[data-wz-go]').addEventListener('click', async (e) => {
          g.erro('');
          try { lerPasso(g); } catch (err) { g.erro(err.message); return; }
          if (st.passo < 5) { st.abertoOnus = -1; st.passo += 1; desenha(g); return; }
          const bt = e.currentTarget; bt.disabled = true;
          try { const cad = Object.keys(st.cad).length; await salvar(); g.fecha(true); toast(cad ? 'Dados do laudo guardados e cadastro do imóvel atualizado.' : 'Dados do laudo guardados.'); } catch (err) { g.erro(err.message); bt.disabled = false; }
        });
        try {
          const res = await fetch(`/sisgeo/imoveis/${PID}/avaliacao/dados`, { credentials: 'same-origin' });
          const out = await res.json().catch(() => ({}));
          if (!res.ok || !out.ok) throw new Error(out.message || 'Não consegui abrir os dados do laudo agora. Tente de novo.');
          st.P = out.data; st.L = out.data.leitura || null; st.cmp = out.data.comparacao || [];
          monta();
          st.carregando = false;
          if (!g.fechada) desenha(g);
        } catch (err) {
          if (!g.fechada) { g.erro(err.message); g.corpo.querySelector('[data-wz-b]').innerHTML = ''; }
        }
        if (reduce) g.corpo.classList.add('is-rm');
      },
      aoEnviar: async () => false,
    });
  };
  return { abre };
})();
