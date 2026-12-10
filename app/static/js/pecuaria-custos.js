/* SiSFarm Pecuária (etapa 6): Custos do gado (por lote, de onde vem o custo, vendas e rateio das despesas)
 * e Indicadores. Usa as peças de pecuaria.js (window.PK). O rateio só grava depois da prévia. */
(function () {
  'use strict';
  const P = window.PK;
  const page = document.querySelector('[data-pk-page]');
  if (!P || !page) return;
  const KIND = page.dataset.pkPage;
  const { S, esc, $, $$, api, toast, reloadWith, drawer, closeDrawer, livePreview } = P;
  const ICON = {
    chev: '<path d="m9 6 6 6-6 6"/>', check: '<path d="m5 12 5 5 9-10"/>', alert: '<path d="M12 4 2.5 20h19z"/><path d="M12 10v4M12 17h.01"/>',
    list: '<path d="M8 6h13M8 12h13M8 18h13M3 6h.01M3 12h.01M3 18h.01"/>', split: '<path d="M12 3v6M12 9 5 15v6M12 9l7 6v6"/>',
    trend: '<path d="m3 17 6-6 4 4 8-8"/><path d="M15 7h6v6"/>', coin: '<circle cx="12" cy="12" r="9"/><path d="M15 9.2c-.6-1-1.7-1.6-3-1.6-1.8 0-3 .9-3 2.2 0 3 6 1.6 6 4.6 0 1.3-1.3 2.2-3 2.2-1.4 0-2.6-.6-3.2-1.7M12 6v1.6M12 16.6V18"/>',
    truck: '<path d="M3 6h11v10H3zM14 9h4l3 3v4h-7"/><circle cx="7" cy="17.5" r="1.8"/><circle cx="17" cy="17.5" r="1.8"/>',
    leaf: '<path d="M5 19c0-8 6-14 15-14 0 9-6 15-14 15"/><path d="M5 19 13 11"/>', people: '<circle cx="9" cy="8" r="3.2"/><path d="M3 20a6 6 0 0 1 12 0"/><path d="M16 5.2a3 3 0 0 1 0 5.6M18 20a6 6 0 0 0-3-5.2"/>',
    grass: '<path d="M4 20c1-5 2-8 4-10M9 20c0-5 1-9 3-13M14 20c0-4 1-7 3-9M19 20c0-3 .5-5 2-7"/>', syringe: '<path d="m18 2 4 4M17 7l3-3M19 9 8.7 19.3a2.4 2.4 0 0 1-3.4 0l-.6-.6a2.4 2.4 0 0 1 0-3.4L15 5"/><path d="m9 11 4 4M14 4l6 6"/>',
    heart: '<path d="M12 20s-7.5-4.4-7.5-10A4.3 4.3 0 0 1 12 7.3 4.3 4.3 0 0 1 19.5 10c0 5.6-7.5 10-7.5 10z"/>', scale: '<path d="M6 7h12l2 13H4L6 7z"/><path d="M9 7a3 3 0 0 1 6 0"/>',
    cow: '<path d="M7 7.5C4.5 7.5 3 6 3 4c1.5 1 3 1.4 4.5 1.4M17 7.5c2.5 0 4-1.5 4-3.5-1.5 1-3 1.4-4.5 1.4"/><path d="M7 7h10l-.8 6.5M7 7l.8 6.5"/><rect x="7" y="13" width="10" height="7" rx="3.5"/>',
    chart: '<path d="M4 20V10M10 20V4M16 20v-7M22 20H2"/>', x: '<path d="M6 6l12 12M18 6 6 18"/>', info: '<circle cx="12" cy="12" r="9"/><path d="M12 11v5M12 8h.01"/>',
  };
  const ic = (n, s = 16) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${ICON[n] || ''}</svg>`;
  const narrow = () => window.matchMedia('(max-width: 1023px)').matches;
  const reduce = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const fade = (box) => { box.classList.remove('pk-fade'); void box.offsetWidth; box.classList.add('pk-fade'); };
  const toPanel = () => { if (narrow()) $('[data-pk-panel]').scrollIntoView({ behavior: reduce ? 'auto' : 'smooth', block: 'start' }); };
  const confirmAsk = async (title, text, ok) => (window.sfConfirm ? window.sfConfirm({ title, text, ok }) : window.confirm(`${title} ${text}`));
  const reloadParam = (k, v) => { const u = new URL(window.location.href); if (v) u.searchParams.set(k, v); else u.searchParams.delete(k); window.location.href = u.pathname + u.search; };
  $$('[data-pk-period]').forEach((s) => s.addEventListener('change', () => reloadParam('periodo', s.value)));
  const empty = (icon, title, text) => `<div class="pkc-panempty"><span class="pkc-ico t-mute">${ic(icon, 18)}</span><b>${esc(title)}</b><p>${esc(text)}</p></div>`;
  const lines = (list) => (list && list.length ? list.map((l) => `<div class="pks-ln"><small>${esc(l.day)}</small><div>${esc(l.label)}<span>${esc(l.sub)}</span></div><em>${esc(l.value)}${l.undo ? `<button type="button" class="pkr-stbtn" data-pk-undo="${esc(l.undo)}">desfazer rateio</button>` : ''}</em></div>`).join('')
    : '<p class="pk-muted" style="margin:0">Nenhum lançamento no período.</p>');

  // ============================================================ CUSTOS DO GADO
  function initCosts() {
    let tab = 'lotes';
    let selL = S.lots.length ? 0 : -1;
    let selO = S.origin.length ? 0 : -1;
    let selS = S.sales.length ? 0 : -1;
    const pend = S.pending || [];

    function drawLots() {
      $('[data-pk-lrows]').innerHTML = S.lots.map((r, i) => `<tr data-l="${i}" tabindex="0" class="${i === selL ? 'is-sel' : ''}">
        <td><b>${esc(r.name)}</b><small>${esc(r.sub)}</small></td><td class="n">${esc(r.at_text)}</td><td class="n">${esc(r.cost_text)}</td>
        <td class="n"><b class="${r.tone ? 'pks-' + esc(r.tone) : ''}">${esc(r.unit_text)}</b>${r.unit_sub ? `<small>${esc(r.unit_sub)}</small>` : ''}</td><td class="n pk-hide-sm">${esc(r.gmd_text)}</td></tr>`).join('')
        + (pend.length ? `<tr class="pks-pend" data-pk-share tabindex="0"><td><b>Sem lote</b><small>${pend.length} ${pend.length === 1 ? 'despesa' : 'despesas'} do Financeiro ou do estoque</small></td><td></td><td class="n"><b>${esc(S.pending_total)}</b></td><td colspan="2" class="n"><span class="pk-pill t-warn">Ratear entre os lotes</span></td></tr>` : '');
      $('[data-pk-lempty]').hidden = S.lots.length > 0 || pend.length > 0;
    }
    function drawOrigin() {
      $('[data-pk-orows]').innerHTML = S.origin.map((o, i) => `<button type="button" class="pks-cat${i === selO ? ' is-sel' : ''}" data-o="${i}">
        <span class="pkc-ico t-${esc(o.tone)}">${ic(o.icon, 17)}</span><span class="pks-ct"><b>${esc(o.label)}</b><span>${esc(o.sub)}</span></span>
        <span class="pks-hb" aria-hidden="true"><i style="width:${o.bar}%;background:${esc(o.color)}"></i></span><em>${esc(o.value_text)}<small>${esc(o.pct)}</small></em><span class="pkc-go">${ic('chev', 15)}</span></button>`).join('')
        + (pend.length ? `<button type="button" class="pks-cat is-pend" data-pk-share><span class="pkc-ico t-warn">${ic('alert', 17)}</span><span class="pks-ct"><b>Sem lote</b><span>${pend.length} ${pend.length === 1 ? 'despesa ainda não dividida' : 'despesas ainda não divididas'} entre os lotes</span></span><span></span><em>${esc(S.pending_total)}<small>ratear</small></em><span class="pkc-go">${ic('chev', 15)}</span></button>` : '');
      $('[data-pk-oempty]').hidden = S.origin.length > 0 || pend.length > 0;
    }
    function drawSales() {
      $('[data-pk-srows]').innerHTML = S.sales.map((s, i) => `<button type="button" class="pkc-q${i === selS ? ' is-sel' : ''}" data-s="${i}">
        <span class="pkc-av">${esc(s.title.slice(0, 2).toUpperCase())}</span><span class="pkc-qt"><b>${esc(s.title)}</b><span>${esc(s.sub)}</span>
        <span class="pkc-why"><span class="t-${s.margin >= 0 ? 'ok' : 'warn'}">${ic(s.margin >= 0 ? 'trend' : 'alert', 12)}${s.margin >= 0 ? 'Sobra' : 'Ficou abaixo do custo'} ${esc(s.margin_text.replace('− ', ''))}</span>${s.pct !== '—' ? `<span class="t-mute">${esc(s.pct)} sobre o custo</span>` : ''}${s.status !== 'fechada' ? '<span class="t-info">esperando o romaneio</span>' : ''}</span></span>
        <span class="pkc-when"><b class="is-${s.margin >= 0 ? 'ok' : 'late'}">${s.margin >= 0 ? '+ ' : ''}${esc(s.per_head)}</b>por cabeça</span><span class="pkc-go">${ic('chev', 15)}</span></button>`).join('');
      $('[data-pk-sempty]').hidden = S.sales.length > 0;
    }

    function lotPanel(r) {
      const stack = r.cats.map((c) => `<i style="width:${Math.max(c.pct, 1)}%;background:${esc(c.color)}"></i>`).join('');
      const leg = r.cats.map((c) => `<div class="pks-li"><i style="background:${esc(c.color)}"></i><div>${esc(c.label)}<span>${esc(c.sub)}</span></div><span>${c.pct}%</span><em>${esc(c.value_text)}</em></div>`).join('');
      return `<div class="pkc-ph2"><small>Lote</small><h2>${esc(r.name)} · ${r.heads} ${r.heads === 1 ? 'cabeça' : 'cabeças'}</h2><p>${esc(r.sub)} · ${esc(r.avg_kg)}</p></div>
        <div class="pkc-ps"><div class="pkc-mini"><div><small>Custo/cabeça/mês</small><b>${esc(r.per_head_month)}</b></div><div><small>@ produzidas</small><b>${esc(r.at_text)}</b></div><div><small>Ganho por dia</small><b>${esc(r.gmd_text)}</b></div></div></div>
        <div class="pkc-ps"><h3>Para onde foi o dinheiro</h3>${r.cats.length ? `<div class="pks-stack" aria-hidden="true">${stack}</div><div class="pks-leg">${leg}</div>` : '<p class="pk-muted" style="margin:0">Nenhum custo deste lote no período.</p>'}</div>
        ${r.forecast ? `<div class="pkc-ps"><h3>Se vender no ponto de abate</h3><div class="pkc-due"><span class="pkc-ico t-${r.forecast.good ? 'ok' : 'warn'}">${ic('trend', 16)}</span><div><b>${esc(r.forecast.title)}</b><span>${esc(r.forecast.sub)}</span></div></div></div>` : ''}
        <div class="pkc-pf2"><button type="button" class="sf-btn sf-btn-primary" data-pk-lines="l:${r.id}" data-title="${esc(r.name)}">${ic('list')}Ver os lançamentos do lote</button><a class="sf-btn sf-btn-secondary" href="/pecuaria/animais?aba=lotes">${ic('cow', 15)}Abrir os lotes</a></div>`;
    }
    function originPanel(o) {
      const g = (S.groups || {})[`c:${o.key}`] || [];
      return `<div class="pkc-ph2"><small>De onde vem o custo</small><h2>${esc(o.label)} · ${esc(o.value_text)}</h2><p>${esc(o.pct)} do custo do período</p></div>
        <div class="pkc-ps"><h3>Lançamentos</h3>${lines(g.slice(0, 12))}${g.length > 12 ? `<button type="button" class="pkr-stbtn" data-pk-lines="c:${esc(o.key)}" data-title="${esc(o.label)}">ver todos os ${g.length}</button>` : ''}</div>
        <div class="pkc-ps"><div class="pks-note"><span class="pkc-ico t-info">${ic('info', 14)}</span><span>${o.key === 'compra' || o.key === 'sanidade' || o.key === 'reproducao'
          ? 'Este custo entra sozinho: vem da compra do gado, das aplicações e das inseminações.'
          : 'Despesas do Financeiro e saídas do estoque sem lote entram pelo <b>Ratear despesas</b>. Desfazer o rateio devolve a despesa para Sem lote.'}</span></div></div>
        <div class="pkc-pf2">${['compra', 'sanidade', 'reproducao'].includes(o.key) ? '' : '<button type="button" class="sf-btn sf-btn-secondary" data-pk-share>' + ic('split', 15) + 'Ratear despesas</button>'}<a class="sf-btn sf-btn-secondary" href="/gestao-financeira">${ic('coin', 15)}Abrir o Financeiro</a></div>`;
    }
    function salePanel(s) {
      const wr = (label, sub, value, cls) => `<div class="pks-wr${cls ? ' ' + cls : ''}"><div>${label}${sub ? `<span>${esc(sub)}</span>` : ''}</div><em>${esc(value)}</em></div>`;
      return `<div class="pkc-ph2"><small>Resultado da venda · ${esc(s.date)}</small><h2>${esc(s.title)}</h2><p>${esc(s.lots)} · ${esc(s.buyer)}${s.days ? ' · ' + esc(s.days) : ''}</p></div>
        <div class="pkc-ps"><div class="pks-wf">
          ${wr('Recebido', s.received_sub, s.gross)}${wr('Funrural', 'descontado na venda', s.funrural, 'is-neg')}
          ${wr(`Custo ${s.heads === 1 ? 'do animal' : `dos ${s.heads} animais`}`, 'desde a compra até a venda', s.cost, 'is-neg')}
          ${s.breakdown.map((b) => wr(esc(b.label), '', b.value, 'is-sub')).join('')}
          <div class="pks-wr is-tot"><div><b>${s.margin >= 0 ? 'Sobrou' : 'Faltou'}</b><span>${s.pct !== '—' ? esc(s.pct) + ' sobre o custo' : ''}</span></div><b class="${s.margin >= 0 ? 'pks-good' : 'pks-bad'}">${esc(s.margin_text)}</b></div>
        </div>${s.no_cost ? `<div class="pks-note" style="margin-top:10px"><span class="pkc-ico t-warn">${ic('alert', 14)}</span><span>${esc(s.no_cost)}</span></div>` : ''}</div>
        <div class="pkc-ps"><div class="pkc-mini"><div><small>Custo da @ vendida</small><b>${esc(s.at_cost)}</b></div><div><small>Preço da @</small><b>${esc(s.at_price)}</b></div><div><small>Por cabeça</small><b>${esc(s.per_head)}</b></div></div></div>
        <div class="pkc-pf2"><a class="sf-btn sf-btn-secondary" href="/pecuaria/vendas">${ic('truck', 15)}Abrir a venda</a></div>`;
    }
    function drawPanel() {
      const box = $('[data-pk-panel]');
      let html = '';
      if (tab === 'lotes' && S.lots[selL]) html = lotPanel(S.lots[selL]);
      if (tab === 'origem' && S.origin[selO]) html = originPanel(S.origin[selO]);
      if (tab === 'vendas' && S.sales[selS]) html = salePanel(S.sales[selS]);
      box.innerHTML = html || (pend.length ? `<div class="pkc-panempty"><span class="pkc-ico t-warn">${ic('split', 18)}</span><b>${pend.length} ${pend.length === 1 ? 'despesa esperando' : 'despesas esperando'} rateio</b><p>Divida entre os lotes o que foi pago no Financeiro sem lote. No Financeiro nada muda.</p><button type="button" class="sf-btn sf-btn-primary" data-pk-share>${ic('split')}Ratear despesas</button></div>`
        : empty(tab === 'vendas' ? 'truck' : 'coin', tab === 'vendas' ? 'Nenhuma venda no período' : 'Nenhum custo no período', 'Troque o período no alto da página para ver outros meses.'));
      fade(box);
    }
    $('[data-pk-lrows]').addEventListener('click', (e) => { const tr = e.target.closest('[data-l]'); if (!tr) return; selL = Number(tr.dataset.l); drawLots(); drawPanel(); toPanel(); });
    $('[data-pk-lrows]').addEventListener('keydown', (e) => { if (e.key === 'Enter') e.target.click(); });
    $('[data-pk-orows]').addEventListener('click', (e) => { const b = e.target.closest('[data-o]'); if (!b) return; selO = Number(b.dataset.o); drawOrigin(); drawPanel(); toPanel(); });
    $('[data-pk-srows]').addEventListener('click', (e) => { const b = e.target.closest('[data-s]'); if (!b) return; selS = Number(b.dataset.s); drawSales(); drawPanel(); toPanel(); });
    $$('[data-pk-tab]').forEach((b) => b.addEventListener('click', () => {
      $$('[data-pk-tab]').forEach((x) => { const on = x === b; x.classList.toggle('is-on', on); x.setAttribute('aria-selected', String(on)); });
      $$('[data-pk-pane]').forEach((x) => { x.hidden = x.dataset.pkPane !== b.dataset.pkTab; });
      tab = b.dataset.pkTab; drawPanel();
    }));

    page.addEventListener('click', async (e) => {
      if (e.target.closest('[data-pk-share]')) { openShare(); return; }
      const ln = e.target.closest('[data-pk-lines]');
      if (ln) {
        drawer({ title: `Lançamentos · ${ln.dataset.title}`, sub: S.period_label, icon: 'list', size: 'm', as: 'drawer',
          body: `<div class="pks-lines">${lines((S.groups || {})[ln.dataset.pkLines])}</div>`, foot: '<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Fechar</button>' });
        return;
      }
      const un = e.target.closest('[data-pk-undo]');
      if (un) {
        if (!(await confirmAsk('Desfazer o rateio?', 'A despesa sai dos lotes e volta para Sem lote. No Financeiro nada muda.', 'Desfazer'))) return;
        try { const res = await api('/pecuaria/custos/desfazer', { ref: un.dataset.pkUndo }); reloadWith(res.message); } catch (err) { toast(err.message); }
      }
    });
    document.addEventListener('click', async (e) => {
      const un = e.target.closest('.pk-drawer [data-pk-undo]');
      if (!un) return;
      if (!(await confirmAsk('Desfazer o rateio?', 'A despesa sai dos lotes e volta para Sem lote. No Financeiro nada muda.', 'Desfazer'))) return;
      try { const res = await api('/pecuaria/custos/desfazer', { ref: un.dataset.pkUndo }); closeDrawer(); reloadWith(res.message); } catch (err) { toast(err.message); }
    });

    // ---------- janela: ratear despesas
    function openShare() {
      if (!pend.length) { toast('Nenhuma despesa sem lote no momento.'); return; }
      if (!(S.share_lots || []).length) { toast('Não há lote com animais para receber a despesa.'); return; }
      let method = 'ua';
      const catOpts = (S.cats || []).map((c) => `<option value="${esc(c.key)}">${esc(c.label)}</option>`).join('');
      const body = `<div class="pk-msplit"><div class="pk-mform">
        <section class="pk-msec"><div class="pk-mst">${ic('list', 15)}Quais despesas</div>
          <div class="pks-pick" data-pick>${pend.map((p) => `<label class="pks-pk"><span class="dt-chk"><input type="checkbox" class="dt-check" value="${esc(p.key)}" checked><span></span></span>
            <span><b>${esc(p.name)}</b><small>${esc(p.sub)}</small></span><em>${esc(p.amount_text)}</em></label>`).join('')}</div>
          <span class="pk-help">Pagas no Financeiro sem setor da lavoura e saídas do estoque para o gado. Desmarque o que não é do gado ou use “Não é do gado”.</span></section>
        <section class="pk-msec"><div class="pk-mst">${ic('split', 15)}Como dividir</div>
          <div class="pks-ways">${(S.methods || []).map((m) => `<button type="button" class="pkr-model${m.key === method ? ' is-on' : ''}" data-method="${esc(m.key)}" aria-pressed="${m.key === method}"><b>${esc(m.label)}</b><small>${esc(m.sub)}</small></button>`).join('')}</div>
          <div class="pks-manual" data-manual hidden>${S.share_lots.map((l) => `<label class="pk-field"><span class="pk-lab">${esc(l.name)}</span><span class="pks-pct"><input class="pk-in" inputmode="decimal" data-man="${l.id}" placeholder="0"><i>%</i></span></label>`).join('')}</div>
          <div class="pk-g2" style="margin-top:10px">
            <div class="pk-field"><label class="pk-lab" for="pks-gado">Quanto é do gado</label><span class="pks-pct"><input id="pks-gado" class="pk-in" inputmode="decimal" name="cattle_pct" value="100"><i>%</i></span><span class="pk-help">Ex.: diesel usado meio no café, meio no gado: 50%.</span></div>
            <div class="pk-field"><label class="pk-lab" for="pks-cat">Tipo de custo</label><select id="pks-cat" class="pk-in" name="category"><option value="">O SiSFarm escolhe pela categoria</option>${catOpts}</select></div>
          </div></section>
        <p class="pk-err" data-pk-err role="alert"></p></div>
        <aside class="pk-mimp" aria-live="polite"><div data-pk-impact></div>
          <div class="pk-mtip"><b>No Financeiro nada muda</b><span>A despesa só ganha a divisão entre os lotes. Dá para desfazer em De onde vem o custo.</span></div></aside></div>`;
      const d = drawer({
        title: 'Ratear despesas do gado', sub: 'Divide entre os lotes o que foi pago sem lote', icon: 'list', size: 'xl', bodyClass: 'pk-db-flush', left: '<span data-pk-sum></span>',
        body, foot: `<button type="button" class="sf-btn sf-btn-secondary" data-pk-dismiss>${ic('x', 15)}Não é do gado</button><button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-ok disabled>${ic('check', 16)} Ratear</button>`,
      });
      const keys = () => $$('[data-pick] input:checked', d).map((x) => x.value);
      const sum = () => { const ks = new Set(keys()); const t = pend.filter((p) => ks.has(p.key)).reduce((a, p) => a + p.amount, 0); $('[data-pk-sum]', d).textContent = `${ks.size} ${ks.size === 1 ? 'despesa' : 'despesas'} · ${t.toLocaleString('pt-BR', { style: 'currency', currency: 'BRL' })}`; };
      d.addEventListener('click', (e) => {
        const m = e.target.closest('[data-method]');
        if (m) { method = m.dataset.method; $$('[data-method]', d).forEach((x) => { const on = x === m; x.classList.toggle('is-on', on); x.setAttribute('aria-pressed', String(on)); }); $('[data-manual]', d).hidden = method !== 'manual'; d.dispatchEvent(new Event('pk-refresh')); }
      });
      d.addEventListener('change', sum);
      sum();
      livePreview(d, '/pecuaria/custos/ratear', () => {
        const ks = keys();
        if (!ks.length) throw new Error('Marque as despesas que são do gado.');
        const manual = {};
        $$('[data-man]', d).forEach((x) => { manual[x.dataset.man] = x.value; });
        return { keys: ks, method, manual, cattle_pct: $('[name=cattle_pct]', d).value, category: $('[name=category]', d).value };
      }, (res) => { closeDrawer(); reloadWith(res.message); }, (res) => `<div class="pk-mst">${ic('list', 15)}Como fica · ${esc(res.total)}</div>
        <table class="pk-t pks-prev"><thead><tr><th>Lote</th><th class="n">Parte</th><th class="n">Valor</th></tr></thead><tbody>${res.lines.map((l) => `<tr><td><b>${esc(l.lot)}</b><small>${esc(l.sub)}</small></td><td class="n">${esc(l.pct)}</td><td class="n"><b>${esc(l.value)}</b></td></tr>`).join('')}</tbody></table>`);
      $('[data-pk-dismiss]', d).addEventListener('click', async () => {
        const ks = keys();
        if (!ks.length) { $('[data-pk-err]', d).textContent = 'Marque as despesas que não são do gado.'; return; }
        if (!(await confirmAsk('Tirar da lista?', `${ks.length} ${ks.length === 1 ? 'despesa sai' : 'despesas saem'} de Sem lote e não entram no custo do gado. No Financeiro nada muda.`, 'Não é do gado'))) return;
        try { const res = await api('/pecuaria/custos/ratear', { keys: ks, dismiss: true, confirm: true }); closeDrawer(); reloadWith(res.message); } catch (err) { $('[data-pk-err]', d).textContent = err.message; }
      });
    }

    drawLots(); drawOrigin(); drawSales(); drawPanel();
    const q = new URLSearchParams(window.location.search);
    if (q.get('aba')) { const b = $(`[data-pk-tab="${q.get('aba')}"]`); if (b) b.click(); }
    if (q.get('ratear') === '1') openShare();
  }

  // ============================================================ INDICADORES
  function initIndicators() {
    const cards = [];
    S.sections.forEach((s) => s.cards.forEach((c) => cards.push(c)));
    let sel = 0;
    function draw() {
      let n = 0;
      $('[data-pk-ind]').innerHTML = S.sections.map((s) => `<div class="pks-sec">${ic(s.icon, 14)}${esc(s.title)}</div><div class="pks-grid">${s.cards.map((c) => { const i = n++; return `<button type="button" class="pks-ind${i === sel ? ' is-sel' : ''}" data-i="${i}" aria-pressed="${i === sel}">
        <small>${esc(c.label)}</small><b>${esc(c.value)}${c.unit && c.value !== '—' ? `<u>${esc(c.unit)}</u>` : ''}</b><span>${c.trend !== '—' ? `<span class="t ${esc(c.dir)}">${esc(c.trend)}</span> · ` : ''}${esc(c.ref)}</span></button>`; }).join('')}</div>`).join('');
    }
    function panel() {
      const c = cards[sel];
      const box = $('[data-pk-panel]');
      if (!c) { box.innerHTML = ''; return; }
      const lots = c.key === 'gmd' && (S.lot_gmd || []).length ? `<div class="pkc-ps"><h3>Por lote</h3><div class="pks-lots">${S.lot_gmd.map((l) => `<div class="pks-lot"><span>${esc(l.name)}</span><span class="pks-hb"><i style="width:${l.pct}%${l.low ? ';background:#D18A00' : ''}"></i></span><em>${esc(l.text)}</em></div>`).join('')}</div></div>` : '';
      const low = c.key === 'gmd' ? (S.lot_gmd || []).filter((l) => l.low).map((l) => l.name) : [];
      box.innerHTML = `<div class="pkc-ph2"><small>Indicador · ${esc(S.period_label)}</small><h2>${esc(c.label)}</h2><p>${esc(c.value)}${c.unit && c.value !== '—' ? ' ' + esc(c.unit) : ''}${c.trend !== '—' ? ' · ' + esc(c.trend) + ' sobre o período anterior' : ''}</p></div>
        <div class="pkc-ps"><h3>O que é</h3><p class="pk-muted" style="margin:0">${esc(c.explain)}</p></div>${lots}
        ${c.tip || low.length ? `<div class="pkc-ps"><div class="pks-note"><span class="pkc-ico t-warn">${ic('alert', 14)}</span><span>${low.length ? `<b>${esc(low.join(', '))}</b> ${low.length === 1 ? 'está' : 'estão'} ganhando pouco. ` : ''}${esc(c.tip)}</span></div></div>` : ''}
        <div class="pkc-pf2">${c.key === 'gmd' ? `<a class="sf-btn sf-btn-secondary" href="/pecuaria/pesagens">${ic('scale', 15)}Ver as pesagens</a>` : ''}${['prenhez', 'nat', 'ipp', 'desm'].includes(c.key) ? `<a class="sf-btn sf-btn-secondary" href="/pecuaria/reproducao">${ic('heart', 15)}Abrir a reprodução</a>` : ''}${['custo_at', 'preco_at', 'custo_cab'].includes(c.key) ? `<a class="sf-btn sf-btn-secondary" href="/pecuaria/custos">${ic('coin', 15)}Abrir os custos</a>` : ''}</div>`;
      fade(box);
    }
    $('[data-pk-ind]').addEventListener('click', (e) => { const b = e.target.closest('[data-i]'); if (!b) return; sel = Number(b.dataset.i); draw(); panel(); toPanel(); });
    $('[data-pk-chart]').innerHTML = (S.chart || []).map((m) => `<div title="${esc(m.m)}: custo ${esc(m.cost_text)}${m.price_text ? ' · preço ' + esc(m.price_text) : ''}"><span class="bb"><i class="c" style="height:${m.ch}%"></i><i class="p" style="height:${m.ph}%"></i></span><small>${esc(m.m)}</small></div>`).join('');
    const lot = $('[data-pk-lot]');
    if (lot) lot.addEventListener('change', () => reloadParam('lote', lot.value));
    const pr = $('[data-pk-print]');
    if (pr) pr.addEventListener('click', () => window.print());
    draw(); panel();
  }

  if (KIND === 'custos') initCosts();
  if (KIND === 'indicadores') initIndicators();
})();
