/* SiSFarm Pecuária (etapa 5): reprodução — Estação de monta e IATF (Para fazer, Matrizes, Protocolos, Novo protocolo,
 * Monta com touro, estação) e Partos e desmama. Usa as peças de pecuaria.js (window.PK). Nada é gravado sem prévia. */
(function () {
  'use strict';
  const P = window.PK;
  const page = document.querySelector('[data-pk-page]');
  if (!P || !page) return;
  const KIND = page.dataset.pkPage;
  const { S, esc, $, $$, api, toast, reloadWith, drawer, closeDrawer, impactHTML, livePreview, options } = P;
  const today = S.today || new Date().toISOString().slice(0, 10);
  const ICON = {
    alert: '<path d="M12 4 2.5 20h19z"/><path d="M12 10v4M12 17h.01"/>', check: '<path d="m5 12 5 5 9-10"/>', x: '<path d="M6 6l12 12M18 6 6 18"/>',
    plus: '<path d="M12 5v14M5 12h14"/>', chev: '<path d="m9 6 6 6-6 6"/>', list: '<path d="M8 6h13M8 12h13M8 18h13M3 6h.01M3 12h.01M3 18h.01"/>',
    heart: '<path d="M12 20s-7.5-4.4-7.5-10A4.3 4.3 0 0 1 12 7.3 4.3 4.3 0 0 1 19.5 10c0 5.6-7.5 10-7.5 10z"/>',
    syringe: '<path d="m18 2 4 4M17 7l3-3M19 9 8.7 19.3a2.4 2.4 0 0 1-3.4 0l-.6-.6a2.4 2.4 0 0 1 0-3.4L15 5"/><path d="m9 11 4 4M14 4l6 6"/>',
    scale: '<path d="M6 7h12l2 13H4L6 7z"/><path d="M9 7a3 3 0 0 1 6 0"/>', calendar: '<rect x="3" y="5" width="18" height="16" rx="2"/><path d="M3 10h18M8 3v4M16 3v4"/>',
    baby: '<circle cx="12" cy="8" r="4"/><path d="M6 21a6 6 0 0 1 12 0"/>', map: '<path d="m3 6 6-2 6 2 6-2v14l-6 2-6-2-6 2z"/><path d="M9 4v14M15 6v14"/>',
    idcard: '<rect x="3" y="5" width="18" height="14" rx="2.5"/><circle cx="9" cy="11" r="2"/><path d="M6 16a3 3 0 0 1 6 0M14 10h4M14 14h3"/>',
    cow: '<path d="M7 7.5C4.5 7.5 3 6 3 4c1.5 1 3 1.4 4.5 1.4M17 7.5c2.5 0 4-1.5 4-3.5-1.5 1-3 1.4-4.5 1.4"/><path d="M7 7h10l-.8 6.5M7 7l.8 6.5"/><rect x="7" y="13" width="10" height="7" rx="3.5"/>',
    venus: '<circle cx="12" cy="8.6" r="4.9"/><path d="M12 13.5v6.9M9 17.4h6"/>', move: '<path d="M5 12h14M13 6l6 6-6 6"/>',
    drop: '<path d="M12 3s6 6.4 6 11a6 6 0 0 1-12 0c0-4.6 6-11 6-11z"/>', pen: '<path d="M4 20h4L19 9l-4-4L4 16v4z"/><path d="m13.5 6.5 4 4"/>',
    shield: '<path d="M12 3 4 6v6c0 4.4 3.4 8.1 8 9 4.6-.9 8-4.6 8-9V6z"/>', swap: '<path d="M4 8h14l-4-4M20 16H6l4 4"/>',
  };
  const ic = (n, s = 16) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${ICON[n] || ''}</svg>`;
  const num = (v) => Number(v || 0).toLocaleString('pt-BR');
  const plural = (n, one, many) => `${num(n)} ${n === 1 ? one : many}`;
  const addDays = (iso, n) => { const d = new Date(iso + 'T12:00'); d.setDate(d.getDate() + n); return d.toISOString().slice(0, 10); };
  const br = (iso, year = false) => { if (!iso) return ''; const [y, m, d] = iso.split('-'); return year ? `${d}/${m}/${y}` : `${d}/${m}`; };
  const WEEK = ['dom', 'seg', 'ter', 'qua', 'qui', 'sex', 'sáb'];
  const narrow = () => window.matchMedia('(max-width: 1023px)').matches;
  const reduce = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const ACT_URL = { protocolo: 'protocolo', inseminar: 'inseminar', diagnostico: 'diagnostico' };
  const confirmAsk = async (title, text, ok) => (window.sfConfirm ? window.sfConfirm({ title, text, ok }) : window.confirm(`${title} ${text}`));

  function tabs(onShow) {
    $$('[data-pk-tab]').forEach((b) => b.addEventListener('click', () => {
      $$('[data-pk-tab]').forEach((x) => { const on = x === b; x.classList.toggle('is-on', on); x.setAttribute('aria-selected', String(on)); });
      $$('[data-pk-pane]').forEach((x) => { x.hidden = x.dataset.pkPane !== b.dataset.pkTab; });
      onShow(b.dataset.pkTab);
    }));
  }
  function showTab(t) { const b = $(`[data-pk-tab="${t}"]`); if (b) b.click(); }
  function fade(box) { box.classList.remove('pk-fade'); void box.offsetWidth; box.classList.add('pk-fade'); }
  function toPanel() { if (narrow()) $('[data-pk-panel]').scrollIntoView({ behavior: reduce ? 'auto' : 'smooth', block: 'start' }); }
  const qRow = (attrs, av, title, sub, why, when, whenSub, tone, sel) => `<button type="button" class="pkc-q${sel ? ' is-sel' : ''}" ${attrs}>
      <span class="pkc-av">${esc(av)}</span><span class="pkc-qt"><b>${esc(title)}</b><span>${esc(sub)}</span>
      <span class="pkc-why">${why.map((w) => `<span class="t-${esc(w.tone)}">${ic(w.icon, 12)}${esc(w.label)}</span>`).join('')}</span></span>
      <span class="pkc-when"><b class="is-${esc(tone || 'none')}">${esc(when)}</b>${esc(whenSub)}</span><span class="pkc-go">${ic('chev', 15)}</span></button>`;

  // ============================================================ ESTAÇÃO DE MONTA E IATF
  function initBreeding() {
    const TODO = S.todo || [];
    const MAT = S.matrizes || [];
    const PROTS = S.protocols || [];
    const byM = new Map(MAT.map((m) => [m.id, m]));
    const protById = new Map(PROTS.map((p) => [p.id, p]));
    let tab = 'todo'; let selT = TODO.length ? 0 : -1; let selM = -1; let selP = PROTS.length ? 0 : -1;
    const mf = { key: 'todas', q: '', lot: '', prot: null };

    // ---------- Para fazer
    function drawTodo() {
      $('[data-pk-todo]').innerHTML = TODO.map((t, i) => qRow(`data-t="${i}"`, t.initials, t.title, t.sub, t.why, t.when, t.when_sub, t.tone, i === selT)).join('');
      $('[data-pk-todoempty]').hidden = TODO.length > 0;
    }
    $('[data-pk-todo]').addEventListener('click', (e) => { const b = e.target.closest('[data-t]'); if (!b) return; selT = Number(b.dataset.t); drawTodo(); drawPanel(); toPanel(); });

    // ---------- Matrizes
    const lotSel = $('[data-pk-mlot]');
    const lots = [...new Map(MAT.map((m) => [m.lot_id, m.lot])).entries()].sort((a, b) => a[1].localeCompare(b[1]));
    lotSel.innerHTML += lots.map(([id, name]) => `<option value="${id}">${esc(name)}</option>`).join('');
    function shownM() {
      const q = mf.q.trim().toLowerCase();
      return MAT.filter((m) => (mf.key === 'todas' || m.key === mf.key) && (!q || m.tag.toLowerCase().includes(q)) && (!mf.lot || String(m.lot_id) === mf.lot)
        && (!mf.prot || m.protocol_id === mf.prot));
    }
    function drawChips() {
      const p = mf.prot ? protById.get(mf.prot) : null;
      $('[data-pk-chips]').innerHTML = (S.filters || []).map((f) => `<button type="button" class="pkr-chip${mf.key === f.key && !mf.prot ? ' is-on' : ''}" data-chip="${esc(f.key)}" aria-pressed="${mf.key === f.key && !mf.prot}">${esc(f.label)}<em>${num(f.count)}</em></button>`).join('')
        + (p ? `<button type="button" class="pkr-chip is-on" data-chip="__prot" aria-pressed="true">${esc(p.name)}${ic('x', 13)}</button>` : '');
    }
    function drawMat() {
      const rows = shownM();
      if (selM >= 0 && !rows.some((m) => m.id === selM)) selM = -1;
      $('[data-pk-mrows]').innerHTML = rows.map((m) => `<tr data-m="${m.id}" class="${m.id === selM ? 'is-sel' : ''}" tabindex="0">
        <td><b>${esc(m.tag)}</b><small>${esc(m.cat)} · ${esc(m.age)} · ${esc(m.lot)}</small></td>
        <td><span class="pkr-sit t-${esc(m.tone)}"><i></i>${esc(m.label)}</span><small>${esc(m.sub)}</small></td>
        <td class="pk-hide-sm">${esc(m.last_calving)}</td><td class="pk-hide-sm">${esc(m.ecc || '—')}</td>
        <td><span class="pkr-next${m.next_tone ? ' is-' + esc(m.next_tone) : ''}">${esc(m.next)}</span></td></tr>`).join('');
      $('[data-pk-mempty]').hidden = rows.length > 0;
      drawChips();
    }
    $('[data-pk-chips]').addEventListener('click', (e) => { const b = e.target.closest('[data-chip]'); if (!b) return; if (b.dataset.chip === '__prot') mf.prot = null; else { mf.key = b.dataset.chip; mf.prot = null; } drawMat(); });
    $('[data-pk-mf]').addEventListener('input', (e) => { mf.q = e.target.value; drawMat(); });
    lotSel.addEventListener('change', () => { mf.lot = lotSel.value; drawMat(); });
    const pickM = (tr) => { selM = Number(tr.dataset.m); drawMat(); drawPanel(); toPanel(); };
    $('[data-pk-mrows]').addEventListener('click', (e) => { const tr = e.target.closest('[data-m]'); if (tr) pickM(tr); });
    $('[data-pk-mrows]').addEventListener('keydown', (e) => { if (e.key === 'Enter' && e.target.matches('[data-m]')) pickM(e.target); });

    // ---------- Protocolos
    function drawProts() {
      $('[data-pk-prots]').innerHTML = `<div class="pkr-protos">${PROTS.map((p, i) => qRow(`data-p="${i}"`, p.kind === 'touro' ? 'TR' : 'IA', p.name,
        `${p.model_label} · ${plural(p.heads, 'fêmea', 'fêmeas')} · D0 ${p.d0}`, [{ label: p.status === 'ativo' ? p.done_text : 'Encerrado', icon: p.status === 'ativo' ? 'list' : 'check', tone: p.status === 'ativo' ? 'warn' : 'ok' }],
        p.status === 'ativo' ? 'Em andamento' : 'Encerrado', p.sire || '', p.status === 'ativo' ? 'soon' : '', i === selP)).join('')}</div>`;
      $('[data-pk-protempty]').hidden = PROTS.length > 0;
    }
    $('[data-pk-prots]').addEventListener('click', (e) => { const b = e.target.closest('[data-p]'); if (!b) return; selP = Number(b.dataset.p); drawProts(); drawPanel(); toPanel(); });

    // ---------- painel
    function stepsHTML(p, withButtons) {
      return `<div class="pkr-steps">${p.steps.map((s) => `<div class="pkr-st${s.done ? ' is-done' : (s.now ? ' is-now' : '')}"><i>${s.done ? ic('check', 14) : esc(s.day)}</i>
        <div><b>${esc(s.label)}</b><span>${s.done ? 'feito' : (s.iso < today ? 'atrasado' : (s.now ? 'próximo passo' : 'a fazer'))}${withButtons && p.status === 'ativo' ? ` · <button type="button" class="pkr-stbtn" data-step="${s.i}" data-done="${s.done ? '0' : '1'}">${s.done ? 'desfazer' : 'marcar como feito'}</button>` : ''}</span></div>
        <em>${esc(s.date)}${s.done ? ' ✓' : ''}</em></div>`).join('')}</div>`;
    }
    const curralUrl = (lots, act, pid, step) => `/pecuaria/curral?novo=1&lotes=${(lots || []).join(',')}&acoes=${act}${pid ? `&protocolo=${pid}&passo=${step}` : ''}`;
    function protoPanel(p, step, action) {
      const cur = step != null ? p.steps.find((s) => s.i === step) : p.steps.find((s) => s.now);
      const act = cur ? ACT_URL[cur.action] : null;
      const semen = p.semen ? `<div><small>Sêmen</small><b>${esc(p.semen.text)}</b></div>` : `<div><small>${p.kind === 'touro' ? 'Touro' : 'Sêmen'}</small><b>${esc(p.sire || '—')}</b></div>`;
      return `<div class="pkc-ph2"><small>${p.kind === 'touro' ? 'Monta com touro' : 'Protocolo de IATF'}</small><h2>${esc(p.name)}</h2><p>${plural(p.heads, 'fêmea', 'fêmeas')} · ${esc(p.model_label)} · D0 em ${esc(p.d0)}</p></div>
        <div class="pkc-ps"><h3>Passo a passo</h3>${stepsHTML(p, true)}</div>
        <div class="pkc-ps"><div class="pkc-mini">${semen}<div><small>Fêmeas</small><b>${num(p.heads)}</b></div><div><small>Andamento</small><b>${esc(p.done_text)}</b></div></div></div>
        <div class="pkc-pf2">${p.status === 'ativo' && cur ? `<a class="sf-btn sf-btn-primary" href="${curralUrl(p.lots, act, p.id, cur.i)}">${ic('scale')}Fazer "${esc(cur.label.toLowerCase())}" no curral</a><span>Abre o Novo manejo com as fêmeas e o passo já marcados.</span>` : ''}
          <div class="pkc-pf2 is-row" style="padding:0;background:none"><button type="button" class="sf-btn sf-btn-secondary" data-pk-seeprot="${p.id}">${ic('venus', 15)}Ver as fêmeas</button>
          ${p.status === 'ativo' ? `<button type="button" class="sf-btn sf-btn-secondary" data-pk-closeprot="${p.id}">${ic('check', 15)}Encerrar</button>` : ''}</div></div>`;
    }
    function listAnimals(ids) {
      const ms = ids.map((i) => byM.get(i)).filter(Boolean);
      return `<div class="pkc-ps"><h3>${plural(ms.length, 'fêmea', 'fêmeas')}</h3><p class="pk-muted" style="margin:0">${ms.slice(0, 30).map((m) => esc(m.tag)).join(', ')}${ms.length > 30 ? '…' : ''}</p></div>`;
    }
    function todoPanel(t) {
      if (t.kind === 'passo') { const p = protById.get(t.protocol_id); return p ? protoPanel(p, t.step) : ''; }
      if (t.kind === 'decidir') {
        return `<div class="pkc-ph2"><small>Vazias do diagnóstico</small><h2>O que fazer com elas?</h2><p>${plural(t.animal_ids.length, 'fêmea vazia', 'fêmeas vazias')} esperando decisão</p></div>
          ${listAnimals(t.animal_ids)}
          <div class="pkc-ps"><div class="pkc-due"><span class="pkc-ico t-warn">${ic('syringe', 16)}</span><div><b>Ressincronizar</b><span>novo protocolo de IATF, uns 22 dias depois da inseminação</span></div></div>
            <div class="pkc-due"><span class="pkc-ico t-brown">${ic('cow', 16)}</span><div><b>Mandar para o touro</b><span>monta natural até o fim da estação</span></div></div>
            <div class="pkc-due"><span class="pkc-ico t-err">${ic('alert', 16)}</span><div><b>Descartar</b><span>sai da reprodução; venda pela Compra e venda</span></div></div></div>
          <div class="pkc-pf2"><button type="button" class="sf-btn sf-btn-primary" data-pk-dec="ressinc">${ic('syringe')}Ressincronizar</button>
            <div class="pkc-pf2 is-row" style="padding:0;background:none"><button type="button" class="sf-btn sf-btn-secondary" data-pk-dec="touro">${ic('cow', 15)}Para o touro</button><button type="button" class="sf-btn sf-btn-secondary" data-pk-dec="descarte">${ic('alert', 15)}Descartar</button></div></div>`;
      }
      return `<div class="pkc-ph2"><small>Diagnóstico de prenhez</small><h2>${esc(t.title)}</h2><p>${esc(t.sub)} · a partir de ${esc(br(t.due))}</p></div>
        ${listAnimals(t.animal_ids || [])}
        <div class="pkc-pf2"><a class="sf-btn sf-btn-primary" href="${curralUrl(t.lots, 'diagnostico')}">${ic('scale')}Fazer o diagnóstico no curral</a><span>No tronco: Prenhe, Vazia ou Duvidosa em botões grandes.</span></div>`;
    }
    function matPanel(m) {
      const h = (S.history || {})[String(m.id)] || { items: [], calvings: 0, interval: '—', first: '—', wean: '—' };
      const canProt = ['apta', 'vazia'].includes(m.key);
      return `<div class="pkc-ph2"><small>Matriz</small><h2>${esc(m.tag)} · ${esc(m.cat)}</h2><p>${esc(m.age)} · ${esc(m.lot)} · ${plural(h.calvings, 'parto', 'partos')}</p></div>
        <div class="pkc-ps"><div class="pkc-mini"><div><small>Entre partos</small><b>${esc(h.interval)}</b></div><div><small>1º parto</small><b>${esc(h.first)}</b></div><div><small>Desmama média</small><b>${esc(h.wean)}</b></div></div></div>
        <div class="pkc-ps pkr-hist"><h3>Histórico reprodutivo</h3>${h.items.length ? h.items.slice(0, 12).map((x) => `<div class="pkc-due"><small>${esc(x.date)}</small><span class="pkc-ico t-${esc(x.tone)}">${ic(x.icon, 14)}</span><div><b>${esc(x.title)}</b><span>${esc(x.sub)}</span></div></div>`).join('')
          : '<p class="pk-muted" style="margin:0">Nada registrado ainda. Inseminações, diagnósticos e partos aparecem aqui.</p>'}</div>
        <div class="pkc-pf2">${canProt ? `<button type="button" class="sf-btn sf-btn-primary" data-pk-protone="${m.id}">${ic('plus')}Colocar num protocolo</button>` : ''}<a class="sf-btn sf-btn-secondary" href="/pecuaria/animais/${m.id}">${ic('idcard', 15)}Abrir ficha do animal</a></div>`;
    }
    function drawPanel() {
      const box = $('[data-pk-panel]');
      let html = '';
      if (tab === 'todo' && TODO[selT]) html = todoPanel(TODO[selT]);
      if (tab === 'mat' && byM.get(selM)) html = matPanel(byM.get(selM));
      if (tab === 'prot' && PROTS[selP]) html = protoPanel(PROTS[selP]);
      box.innerHTML = html || `<div class="pkc-panempty"><span class="pkc-ico t-mute">${ic(tab === 'mat' ? 'venus' : 'heart', 18)}</span><b>${tab === 'mat' ? 'Escolha uma fêmea' : (tab === 'todo' ? 'Nada para fazer agora' : 'Nenhum protocolo')}</b>
        <p>${tab === 'mat' ? 'Toque numa fêmea da lista para ver o histórico reprodutivo.' : 'Comece um protocolo de IATF ou coloque o touro no lote.'}</p>
        ${tab === 'mat' ? '' : `<button type="button" class="sf-btn sf-btn-primary" data-pk-newprot>${ic('plus')}Novo protocolo de IATF</button>`}</div>`;
      fade(box);
    }
    page.addEventListener('click', async (e) => {
      if (e.target.closest('[data-pk-newprot]')) openProtocol({});
      if (e.target.closest('[data-pk-bull]')) openProtocol({ model: 'touro' });
      if (e.target.closest('[data-pk-season]')) openSeason();
      const one = e.target.closest('[data-pk-protone]');
      if (one) openProtocol({ ids: [Number(one.dataset.pkProtone)] });
      const see = e.target.closest('[data-pk-seeprot]');
      if (see) { mf.prot = Number(see.dataset.pkSeeprot); mf.key = 'todas'; showTab('mat'); }
      const st = e.target.closest('[data-step]');
      if (st) {
        const p = tab === 'prot' ? PROTS[selP] : protById.get((TODO[selT] || {}).protocol_id);
        if (!p) return;
        st.disabled = true;
        try { const res = await api('/pecuaria/reproducao/passo', { protocol_id: p.id, step: Number(st.dataset.step), done: st.dataset.done === '1' }); reloadWith(res.message); } catch (err) { toast(err.message); st.disabled = false; }
      }
      const cl = e.target.closest('[data-pk-closeprot]');
      if (cl) {
        if (!(await confirmAsk('Encerrar o protocolo?', 'Os passos que faltam saem de Para fazer. As inseminações e diagnósticos já gravados continuam.', 'Encerrar'))) return;
        try { const res = await api('/pecuaria/reproducao/passo', { protocol_id: Number(cl.dataset.pkCloseprot), close: true }); reloadWith(res.message); } catch (err) { toast(err.message); }
      }
      const dec = e.target.closest('[data-pk-dec]');
      if (dec) {
        const t = TODO[selT];
        if (!t) return;
        if (dec.dataset.pkDec === 'ressinc') openProtocol({ model: 'ressinc', ids: t.animal_ids });
        else if (dec.dataset.pkDec === 'touro') openProtocol({ model: 'touro', ids: t.animal_ids });
        else {
          if (!(await confirmAsk('Marcar para descarte?', `${plural(t.animal_ids.length, 'fêmea sai', 'fêmeas saem')} da lista de decisão com a sugestão de venda. Nada sai do rebanho agora.`, 'Marcar para descarte'))) return;
          try { const res = await api('/pecuaria/reproducao/decidir', { result: 'descarte', animal_ids: t.animal_ids }); reloadWith(res.message); } catch (err) { toast(err.message); }
        }
      }
    });

    // ---------- janela: novo protocolo / monta com touro
    function openProtocol(ctx) {
      let model = ctx.model || '3';
      const bull = model === 'touro';
      const chosen = new Set(ctx.ids || []);
      const APT = ['apta', 'vazia'];
      const season = S.season;
      const models = (S.models || []).filter((m) => (bull ? m.key === 'touro' : m.key !== 'touro'));
      const byLot = new Map();
      MAT.forEach((m) => { if (!byLot.has(m.lot_id)) byLot.set(m.lot_id, { id: m.lot_id, name: m.lot, all: [], apt: [] }); const g = byLot.get(m.lot_id); g.all.push(m); if (APT.includes(m.key)) g.apt.push(m); });
      const semenOpts = (S.semen || []).map((s) => ({ id: s.input_id, name: `${s.name} · tem ${s.text}` }));
      const body = `<div class="pk-msplit"><div class="pk-mform">
        <section class="pk-msec"><div class="pk-mst">${ic('venus', 15)}Quem entra</div>
          <div class="pkr-pickbar">${[...byLot.values()].map((g) => `<button type="button" class="pkr-chip" data-lotpick="${g.id}">${esc(g.name)}<em>${g.apt.length} aptas</em></button>`).join('')}</div>
          <div class="pkr-pick" data-pick>${MAT.map((m) => { const ok = APT.includes(m.key); return `<label class="${ok ? '' : 'is-off'}"><span class="dt-chk"><input type="checkbox" class="dt-check" value="${m.id}" ${ok ? '' : 'disabled'} ${chosen.has(m.id) && ok ? 'checked' : ''}><span></span></span>
            <span><b>${esc(m.tag)}</b><small>${esc(m.cat)} · ${esc(m.lot)}</small></span><span class="pkr-sit t-${esc(m.tone)}"><i></i>${esc(ok ? m.label : m.label.toLowerCase())}</span></label>`; }).join('') || '<p class="pk-muted" style="padding:12px;margin:0">Nenhuma vaca ou novilha no rebanho.</p>'}</div>
          <span class="pk-help">Só fêmeas aptas podem entrar: parida há 40 dias ou mais, vazia ou novilha com 300 kg.</span></section>
        <section class="pk-msec"><div class="pk-mst">${ic('calendar', 15)}${bull ? 'Touro e datas' : 'Protocolo e datas'}</div>
          ${bull ? '' : `<div class="pkr-models">${models.map((m) => `<button type="button" class="pkr-model${m.key === model ? ' is-on' : ''}" data-model="${m.key}" aria-pressed="${m.key === model}"><b>${esc(m.label)}</b><small>${esc(m.sub)}</small></button>`).join('')}</div>`}
          <div class="pk-g2" style="margin-top:10px"><div class="pk-field"><label class="pk-lab" for="pkr-d0">${bull ? 'Touro entra no lote em' : 'D0 (começo)'}</label><input id="pkr-d0" type="date" class="pk-in" name="d0" value="${today}"></div>
            ${bull ? `<div class="pk-field"><label class="pk-lab" for="pkr-end">Tirar o touro em</label><input id="pkr-end" type="date" class="pk-in" name="end" value="${season && season.ends > today ? season.ends : addDays(today, 90)}"></div>` : ''}</div>
          <div class="pkr-cal" data-cal></div></section>
        <section class="pk-msec"><div class="pk-mst">${ic(bull ? 'cow' : 'drop', 15)}${bull ? 'Qual touro' : 'Sêmen'}</div>
          <div class="pk-g2">${bull
            ? `<div class="pk-field"><label class="pk-lab" for="pkr-sire">Touro</label><input id="pkr-sire" class="pk-in" name="sire" list="pkr-bulls" placeholder="Brinco ou nome do touro"><datalist id="pkr-bulls">${(S.bulls || []).map((b) => `<option value="${esc(b.tag)}">`).join('')}</datalist></div>`
            : `<div class="pk-field"><label class="pk-lab" for="pkr-semen">Sêmen do estoque</label><select id="pkr-semen" class="pk-in" name="semen_input_id">${options(semenOpts, '', semenOpts.length ? 'Escolher depois, no tronco' : 'Nenhum sêmen no estoque')}</select><span class="pk-help">Cadastre o sêmen em Insumos (unidade: dose) para dar baixa no tronco.</span></div>
               <div class="pk-field"><label class="pk-lab" for="pkr-sire">Touro do sêmen <em class="pk-optag">opcional</em></label><input id="pkr-sire" class="pk-in" name="sire" maxlength="80" placeholder="Ex.: Netuno"></div>`}
            <div class="pk-field"><label class="pk-lab" for="pkr-name">Nome <em class="pk-optag">opcional</em></label><input id="pkr-name" class="pk-in" name="name" maxlength="120" placeholder="O SiSFarm sugere um"></div></div></section>
        <p class="pk-err" data-pk-err role="alert"></p></div>
        <aside class="pk-mimp" aria-live="polite"><div data-pk-impact></div>
          <div class="pk-mtip"><b>Nada foi gravado ainda</b><span>Cada passo vira um item em Para fazer e aparece no curral.</span></div></aside></div>`;
      const d = drawer({
        title: bull ? 'Monta com touro' : (model === 'ressinc' ? 'Ressincronização' : 'Novo protocolo de IATF'),
        sub: bull ? 'O touro fica no lote das fêmeas; o diagnóstico no fim diz quem emprenhou.' : 'O SiSFarm monta as datas e avisa cada ida ao curral.',
        body, icon: bull ? 'cow' : 'heart', size: 'xl', bodyClass: 'pk-db-flush', left: '<span data-pk-sum></span>',
        foot: `<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-ok disabled>${ic('check', 16)} ${bull ? 'Colocar o touro' : 'Criar protocolo'}</button>`,
      });
      const ids = () => $$('[data-pick] input:checked', d).map((x) => Number(x.value));
      function drawCal() {
        const d0 = $('[name=d0]', d).value || today;
        const m = (S.models || []).find((x) => x.key === model) || { steps: [] };
        let steps = m.steps;
        if (bull) {
          const end = $('[name=end]', d).value || addDays(d0, 90);
          const days = Math.max(1, Math.round((new Date(end + 'T12:00') - new Date(d0 + 'T12:00')) / 86400000));
          steps = [{ day: 0, label: 'touro entra' }, { day: days, label: 'tirar o touro' }, { day: days + 45, label: 'diagnóstico' }];
        }
        $('[data-cal]', d).innerHTML = steps.map((s) => { const iso = addDays(d0, s.day); return `<div><small>D${s.day} · ${WEEK[new Date(iso + 'T12:00').getDay()]}</small><b>${br(iso, true)}</b><span>${esc(s.label.toLowerCase())}</span></div>`; }).join('');
        $('[data-pk-sum]', d).textContent = `${plural(ids().length, 'fêmea', 'fêmeas')}`;
      }
      d.addEventListener('click', (e) => {
        const mb = e.target.closest('[data-model]');
        if (mb) { model = mb.dataset.model; $$('[data-model]', d).forEach((x) => { const on = x === mb; x.classList.toggle('is-on', on); x.setAttribute('aria-pressed', String(on)); }); drawCal(); d.dispatchEvent(new Event('pk-refresh')); }
        const lb = e.target.closest('[data-lotpick]');
        if (lb) {
          const g = byLot.get(Number(lb.dataset.lotpick)) || byLot.get(lb.dataset.lotpick);
          if (!g) return;
          const allOn = g.apt.every((m) => $(`[data-pick] input[value="${m.id}"]`, d).checked);
          g.apt.forEach((m) => { $(`[data-pick] input[value="${m.id}"]`, d).checked = !allOn; });
          lb.classList.toggle('is-on', !allOn);
          drawCal(); d.dispatchEvent(new Event('pk-refresh'));
        }
      });
      d.addEventListener('change', drawCal);
      drawCal();
      livePreview(d, '/pecuaria/reproducao/protocolo', () => {
        const list = ids();
        if (!list.length) throw new Error('Marque as fêmeas que entram (ou toque num lote para marcar as aptas).');
        const v = (n) => ($(`[name=${n}]`, d) || {}).value || '';
        return { model, d0: v('d0'), end: v('end'), animal_ids: list, semen_input_id: v('semen_input_id') || null, sire: v('sire'), name: v('name') };
      }, (res) => { closeDrawer(); reloadWith(res.message); });
    }

    // ---------- janela: estação de monta
    function openSeason() {
      const s = S.season;
      const y = Number(today.slice(0, 4)); const m = Number(today.slice(5, 7));
      const start = s ? s.starts : `${m >= 3 ? y : y - 1}-11-01`;
      const end = s ? s.ends : `${m >= 3 ? y + 1 : y}-02-28`;
      const d = drawer({
        title: s ? 'Ajustar estação de monta' : 'Marcar estação de monta', sub: 'O período em que as fêmeas são inseminadas ou ficam com o touro.', icon: 'calendar', size: 's',
        body: `<div class="pk-field"><label class="pk-lab" for="pkr-sn">Nome</label><input id="pkr-sn" class="pk-in" name="name" maxlength="80" value="${esc(s ? s.name : '')}" placeholder="Ex.: Estação ${y}/${String(y + 1).slice(2)}"></div>
          <div class="pk-g2"><div class="pk-field"><label class="pk-lab" for="pkr-ss">Começa em</label><input id="pkr-ss" type="date" class="pk-in" name="starts_on" value="${start}"></div>
          <div class="pk-field"><label class="pk-lab" for="pkr-se">Termina em</label><input id="pkr-se" type="date" class="pk-in" name="ends_on" value="${end}"></div></div><p class="pk-err" data-pk-err role="alert"></p>`,
        foot: `<button type="button" class="sf-btn sf-btn-secondary" data-pk-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-pk-save>${ic('check', 16)} Salvar</button>`,
      });
      $('[data-pk-save]', d).addEventListener('click', async (e) => {
        e.currentTarget.disabled = true;
        try {
          const res = await api('/pecuaria/reproducao/estacao', { id: s ? s.id : null, name: $('[name=name]', d).value, starts_on: $('[name=starts_on]', d).value, ends_on: $('[name=ends_on]', d).value });
          closeDrawer(); reloadWith(res.message);
        } catch (err) { $('[data-pk-err]', d).textContent = err.message; e.currentTarget.disabled = false; }
      });
    }

    tabs((t) => { tab = t; if (t === 'mat') drawMat(); if (t === 'prot') drawProts(); drawPanel(); });
    drawTodo(); drawMat(); drawProts(); drawPanel();
    const params = new URLSearchParams(window.location.search);
    if (params.get('aba') === 'matrizes') showTab('mat');
    if (params.get('aba') === 'protocolos') showTab('prot');
    if (params.get('novo') === '1') openProtocol({});
  }

  // ============================================================ PARTOS E DESMAMA
  function initCalving() {
    const DUE = S.due || [];
    let tab = 'due'; let sel = DUE.findIndex((r) => r.days >= -30); if (sel < 0) sel = DUE.length ? 0 : -1;
    function drawDue() {
      let html = ''; let last = '';
      DUE.forEach((r, i) => {
        const grp = r.days < 0 ? 'Passou da data' : (r.days <= 30 ? 'Próximos 30 dias' : (r.days <= 60 ? 'De 30 a 60 dias' : 'Mais adiante'));
        if (grp !== last) { html += `<div class="pkc-day">${grp}</div>`; last = grp; }
        html += qRow(`data-r="${i}"`, '♀', `${r.tag} · ${r.cat} ${r.age}`, `${r.lot} · ${r.source ? r.source.toLowerCase() : 'prenhe'}${r.sire ? ' · ' + r.sire : ''}`, r.why, r.when === 'Atrasado' ? 'Passou' : r.when, r.when_sub, r.tone, i === sel);
      });
      $('[data-pk-due]').innerHTML = html;
    }
    $('[data-pk-due]').addEventListener('click', (e) => { const b = e.target.closest('[data-r]'); if (!b) return; sel = Number(b.dataset.r); drawDue(); drawPanel(); toPanel(); });
    function duePanel(r) {
      const near = r.days <= 30;
      return `<div class="pkc-ph2"><small>Parto previsto para ${esc(r.full)}</small><h2>${esc(r.tag)} · ${esc(r.cat)}</h2><p>${esc(r.age)} · ${esc(r.lot)} · ${esc(r.pasture)}</p></div>
        <div class="pkc-ps"><div class="pkc-mini"><div><small>Prenhe desde</small><b>${esc(r.since)}</b></div><div><small>Pai</small><b>${esc(r.sire || '—')}</b></div><div><small>Partos</small><b>${num(r.calvings)}</b></div></div></div>
        <div class="pkc-ps"><h3>Antes do parto</h3>
          <div class="pkc-due"><span class="pkc-ico t-${near ? 'warn' : 'mute'}">${ic('map', 16)}</span><div><b>Separar no pasto maternidade</b><span>uns 30 dias antes, perto da sede</span></div><em class="${near ? 'is-late' : ''}">${near ? 'agora' : 'a partir de ' + esc(br(addDays(r.iso, -30)))}</em></div>
          ${r.calvings ? '' : `<div class="pkc-due"><span class="pkc-ico t-info">${ic('heart', 16)}</span><div><b>Primeira cria</b><span>acompanhar mais de perto o parto</span></div></div>`}</div>
        <div class="pkc-ps"><h3>Quando nascer</h3><p class="pk-muted" style="margin:0">Em <b>Registrar parto desta vaca</b> a mãe e o pai já vêm preenchidos; você informa o sexo e o brinco do bezerro.</p></div>
        <div class="pkc-pf2"><a class="sf-btn sf-btn-primary" href="/pecuaria/animais?registrar=nascimento&mae=${r.id}&pai=${encodeURIComponent(r.sire || '')}&volta=partos">${ic('baby')}Registrar parto desta vaca</a>
          <a class="sf-btn sf-btn-secondary" href="/pecuaria/animais/${r.id}">${ic('idcard', 15)}Abrir ficha</a></div>`;
    }
    function weanPanel() {
      const n = (S.ready || []).length;
      const lots = S.ready_lots || [];
      return `<div class="pkc-ph2"><small>Desmama</small><h2>${plural(n, 'bezerro pronto', 'bezerros prontos')}</h2><p>com 7 meses ou mais</p></div>
        <div class="pkc-ps"><h3>Como fica a desmama no curral</h3>
          <div class="pkc-due"><span class="pkc-ico t-green">${ic('scale', 16)}</span><div><b>Pesar</b><span>peso à desmama e ajustado aos 205 dias</span></div><em>${num(n)}</em></div>
          <div class="pkc-due"><span class="pkc-ico t-warn">${ic('swap', 16)}</span><div><b>Separar das mães</b><span>apartar machos e fêmeas para os lotes de recria</span></div></div>
          ${S.b19 ? `<div class="pkc-due"><span class="pkc-ico t-pink">${ic('shield', 16)}</span><div><b>B19 nas bezerras</b><span>${plural(S.b19, 'na idade', 'na idade')} · só com o veterinário</span></div><em>${num(S.b19)}</em></div>` : ''}</div>
        <div class="pkc-pf2"><a class="sf-btn sf-btn-primary" href="/pecuaria/curral?novo=1&acoes=pesar,lote,desmama${lots.length ? '&lotes=' + lots.join(',') : ''}">${ic('scale')}Planejar desmama no curral</a><span>A categoria passa de bezerro para garrote ou novilha com a idade.</span></div>`;
    }
    function drawPanel() {
      const box = $('[data-pk-panel]');
      let html = '';
      if (tab === 'due' && DUE[sel]) html = duePanel(DUE[sel]);
      if (tab === 'wean') html = weanPanel();
      if (tab === 'born') html = `<div class="pkc-ph2"><small>Nascimentos</small><h2>${plural((S.births || []).length, 'bezerro', 'bezerros')}</h2><p>nos últimos 12 meses</p></div>
        <div class="pkc-ps"><p class="pk-muted" style="margin:0">Cada nascimento entra no rebanho ligado à mãe; a vaca passa a contar o intervalo entre partos na aba Matrizes.</p></div>
        <div class="pkc-pf2"><a class="sf-btn sf-btn-primary" href="/pecuaria/animais?registrar=nascimento">${ic('baby')}Registrar parto</a></div>`;
      box.innerHTML = html || `<div class="pkc-panempty"><span class="pkc-ico t-mute">${ic('calendar', 18)}</span><b>Nenhum parto previsto</b><p>Faça o diagnóstico de prenhez no curral: as prenhes aparecem aqui com a data.</p><a class="sf-btn sf-btn-secondary" href="/pecuaria/reproducao">${ic('heart', 15)}Estação de monta e IATF</a></div>`;
      fade(box);
    }
    tabs((t) => { tab = t; drawPanel(); });
    drawDue(); drawPanel();
    const params = new URLSearchParams(window.location.search);
    if (params.get('aba') === 'desmama') showTab('wean');
    if (params.get('aba') === 'nascimentos') showTab('born');
  }

  if (KIND === 'reproducao') initBreeding();
  if (KIND === 'partos') initCalving();
})();
