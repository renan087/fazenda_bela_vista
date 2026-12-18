/* SiSGeo · Teste da emissão automática (prefixo te-)
   Janela de teste da página Documentos: emite pela InfoSimples cada certidão ligada no servidor e deixa o PDF recebido
   para baixar ao lado. Nada daqui substitui os documentos do dossiê.
   Uso: SisgeoTesteEmissao.abrir({ cliente, csrf, avisa }) */
window.SisgeoTesteEmissao = (() => {
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const P = { x: 'm6 6 12 12M18 6 6 18', doc: 'M7 3h7l4 4v14H7zM14 3v4h4M10 12h5M10 16h5', desce: 'M12 4v12M7 11l5 5 5-5M4 20h16', raio: 'M13 3 5 13.5h6L10 21l8.5-11H12.5z' };
  const ic = (k, s = 18) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${P[k]}"/></svg>`;
  // o servidor grava a hora de Londres (UTC); aqui vira a hora do aparelho
  const hora = (v) => { const m = String(v || '').match(/^(\d{2})\/(\d{2})\/(\d{4}) (\d{2}):(\d{2})/); return m ? new Date(Date.UTC(+m[3], +m[2] - 1, +m[1], +m[4], +m[5])).toLocaleString('pt-BR', { day: '2-digit', month: '2-digit', year: 'numeric', hour: '2-digit', minute: '2-digit' }) : String(v || ''); };
  const cred = (n) => `${n} ${n === 1 ? 'crédito' : 'créditos'}`;
  let aberta = null;

  const abrir = (o) => {
    if (aberta) aberta();
    const st = { d: null, erro: '', aut: false, vai: {}, msg: {}, fila: false };
    const volta = document.activeElement;
    const raiz = document.createElement('div');
    raiz.className = 'te';
    raiz.innerHTML = `<div class="te-fd" data-te-fora></div><section class="te-mo" role="dialog" aria-modal="true" aria-labelledby="te-t">
      <header class="te-h"><div><h2 id="te-t" tabindex="-1">Testar emissão automática<span class="te-selo">Teste</span></h2><p>Emite pela InfoSimples as certidões que estão ligadas no servidor. O que chegar aqui fica só nesta janela e não troca os documentos do dossiê.</p></div>
        <button type="button" class="te-x" data-te-x aria-label="Fechar">${ic('x')}</button></header>
      <div class="te-b" data-te-b><p class="te-t"><small>Carregando…</small></p></div><footer class="te-pe" data-te-pe></footer></section>`;
    const $ = (s) => raiz.querySelector(s);

    const linha = (i) => {
      const r = i.resultado;
      const rodando = !!st.vai[i.key];
      const pode = i.ligada && !i.falta;
      const sub = !i.ligada ? '<small>Desligada no servidor</small>'
        : i.falta ? `<small class="is-warn">${esc(i.falta)}</small>`
          : rodando ? '<small>Consultando…</small>'
            : st.msg[i.key] ? `<small class="is-err">${esc(st.msg[i.key])}</small>`
              : r ? `<small class="${r.ok && r.has_pdf ? 'is-ok' : r.ok || r.code === 612 ? 'is-warn' : 'is-err'}">${esc(r.message)} · ${esc(hora(r.at))}${r.credits_charged ? '' : ' · sem custo'}</small>`
                : `<small>${esc(i.alvo || '')}${i.alvo ? ' · ' : ''}${cred(i.custo)}</small>`;
      const baixa = r && r.has_pdf && !rodando ? `<a class="te-bt" href="/sisgeo/teste-emissao/${r.id}/pdf" download aria-label="Baixar o PDF recebido: ${esc(i.nome)}">${ic('desce', 16)}Baixar</a>` : '';
      const emite = pode ? `<button type="button" class="te-bt${r ? '' : ' is-p'}" data-te-vai="${esc(i.key)}"${rodando || st.fila || !st.aut ? ' disabled' : ''}>${rodando ? '<span class="te-gira" aria-hidden="true"></span>' : ''}${r ? 'De novo' : 'Emitir'}</button>` : '';
      return `<li class="te-it${pode ? '' : ' is-off'}"><span class="te-ic">${ic('doc', 17)}</span><div class="te-t"><b>${esc(i.nome)}</b>${sub}</div><div class="te-a">${baixa}${emite}</div></li>`;
    };
    const pinta = () => {
      if (!st.d) { $('[data-te-b]').innerHTML = `<p class="te-t"><small class="${st.erro ? 'is-err' : ''}">${esc(st.erro || 'Carregando…')}</small></p>`; return; }
      const prontas = st.d.itens.filter((i) => i.ligada && !i.falta);
      const custo = prontas.reduce((a, i) => a + i.custo, 0);
      $('[data-te-b]').innerHTML = `<div class="te-topo"><div><b>${esc(st.d.cliente)}</b><br><small>${prontas.length ? `${prontas.length} prontas para testar · ${cred(custo)} para todas${st.d.credits_balance < custo ? ' · faltam créditos para todas' : ''}` : 'Nenhuma certidão pronta para testar'}</small></div><small>Seus créditos: <b>${st.d.credits_balance}</b></small></div>
        <label class="te-ck"><span class="dt-chk"><input type="checkbox" class="dt-check" data-te-aut${st.aut ? ' checked' : ''}${st.fila ? ' disabled' : ''}></span>O cliente autorizou estas consultas</label>
        <ul class="te-li">${st.d.itens.map(linha).join('')}</ul>`;
      const todas = prontas.length > 1 ? `<button type="button" class="cd-bt is-primary" data-te-todas${!st.aut || st.fila || st.d.credits_balance < custo ? ' disabled' : ''}>${st.fila ? '<span class="te-gira" aria-hidden="true"></span>Emitindo…' : `${ic('raio', 17)}Emitir todas`}</button>` : '';
      $('[data-te-pe]').innerHTML = `<button type="button" class="cd-bt" data-te-x>Fechar</button>${todas}`;
    };
    const carrega = async () => {
      try {
        const r = await fetch(`/sisgeo/clientes/${o.cliente}/teste-emissao`, { headers: { Accept: 'application/json' }, credentials: 'same-origin' });
        const out = await r.json();
        if (!r.ok || !out.ok) throw new Error(out.message || 'Não consegui abrir o teste.');
        st.d = out.data;
      } catch (e) { st.erro = e.message || 'Sem conexão. Tente de novo.'; }
      pinta();
    };
    const emite = async (key) => {
      st.vai[key] = true; delete st.msg[key]; pinta();
      try {
        const fd = new FormData();
        fd.set('csrf_token', o.csrf); fd.set('key', key); fd.set('consent', '1');
        const r = await fetch(`/sisgeo/clientes/${o.cliente}/teste-emissao/emitir`, { method: 'POST', body: fd, credentials: 'same-origin', headers: { Accept: 'application/json' } });
        const out = await r.json().catch(() => ({}));
        if (!r.ok || !out.ok) throw new Error(out.message || 'A consulta não respondeu.');
        const it = st.d.itens.find((i) => i.key === key);
        if (it) it.resultado = out.data.resultado;
        st.d.credits_balance = out.data.credits_balance;
      } catch (e) { st.msg[key] = e.message || 'Sem conexão. Tente de novo.'; }
      delete st.vai[key];
      if (raiz.isConnected) pinta();
    };
    const todas = async () => {
      st.fila = true; pinta();
      for (const i of st.d.itens.filter((x) => x.ligada && !x.falta)) {
        if (!raiz.isConnected) return;
        await emite(i.key); // uma por vez: a InfoSimples cobra cada chamada e não gosta de rajada
      }
      st.fila = false;
      if (raiz.isConnected) { pinta(); if (o.avisa) o.avisa('Teste terminado. Os PDFs ficam ao lado de cada certidão.'); }
    };

    const tecla = (e) => {
      if (e.key === 'Escape') { e.preventDefault(); fecha(); return; }
      if (e.key !== 'Tab') return;
      const f = [...raiz.querySelectorAll('button:not([disabled]),a[href],input:not([disabled])')].filter((x) => x.offsetParent);
      if (!f.length) return;
      if (e.shiftKey && document.activeElement === f[0]) { e.preventDefault(); f[f.length - 1].focus(); } else if (!e.shiftKey && document.activeElement === f[f.length - 1]) { e.preventDefault(); f[0].focus(); }
    };
    const fecha = () => {
      document.removeEventListener('keydown', tecla, true);
      document.documentElement.style.overflow = '';
      aberta = null;
      raiz.classList.add('is-sai');
      setTimeout(() => raiz.remove(), matchMedia('(prefers-reduced-motion: reduce)').matches ? 0 : 190);
      if (volta && document.contains(volta)) volta.focus({ preventScroll: true });
    };
    raiz.addEventListener('click', (e) => {
      const b = e.target.closest('[data-te-x],[data-te-fora],[data-te-vai],[data-te-todas]');
      if (!b) return;
      if ('teX' in b.dataset || 'teFora' in b.dataset) fecha();
      else if (b.dataset.teVai) emite(b.dataset.teVai);
      else if ('teTodas' in b.dataset) todas();
    });
    raiz.addEventListener('change', (e) => { if (e.target.matches('[data-te-aut]')) { st.aut = e.target.checked; pinta(); $('[data-te-aut]').focus(); } });
    document.addEventListener('keydown', tecla, true);
    aberta = fecha;
    document.body.appendChild(raiz);
    document.documentElement.style.overflow = 'hidden';
    $('#te-t').focus({ preventScroll: true });
    pinta();
    carrega();
  };

  return { abrir };
})();
