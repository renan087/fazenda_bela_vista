/* Análise de solo: lista por talhão, painel, ficha completa, registro do laudo em 3 passos e agenda. */
(function () {
  'use strict';
  var root = document.querySelector('[data-soil-page]');
  if (!root) return;
  var D = {};
  try { D = JSON.parse(document.getElementById('so-data').textContent || '{}'); } catch (e) { D = {}; }
  var details = D.details || {}, scales = D.scales || {}, canWrite = !!D.canWrite;

  function $(s, r) { return (r || root).querySelector(s); }
  function $$(s, r) { return Array.prototype.slice.call((r || root).querySelectorAll(s)); }
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function fmt(n, d) { return Number(n).toLocaleString('pt-BR', { minimumFractionDigits: d, maximumFractionDigits: d }); }
  function num(v) { if (v == null || v === '') return null; var n = parseFloat(String(v).replace(/\./g, '').replace(',', '.')); return isNaN(n) ? null : n; }
  function mask(raw) { var d = String(raw || '').replace(/\D/g, '').replace(/^0+(?=\d)/, ''); return d ? fmt(parseInt(d, 10) / 100, 2) : ''; }
  function plain(v) { var n = num(v); return n == null ? '' : String(n); }
  var TONE = { err: { fg: '#B42318', bg: '#FDECEA' }, warn: { fg: '#8A5A00', bg: '#FFF6E5' }, ok: { fg: '#1F7A3A', bg: '#E6F4E2' }, info: { fg: '#1F5FA8', bg: '#E8F1FB' }, muted: { fg: '#5B6660', bg: '#EEF1ED' } };
  var ZONE = { err: '#EDA098', warn: '#EDC772', ok: '#9ACD92', info: '#99BEE8', muted: '#D5DBD3' };
  var STD = ['err', 'err', 'warn', 'ok', 'info'];
  var MONTHS = ['jan', 'fev', 'mar', 'abr', 'mai', 'jun', 'jul', 'ago', 'set', 'out', 'nov', 'dez'];
  var MONTHS_L = ['Janeiro', 'Fevereiro', 'Março', 'Abril', 'Maio', 'Junho', 'Julho', 'Agosto', 'Setembro', 'Outubro', 'Novembro', 'Dezembro'];
  var WEEK = ['domingo', 'segunda', 'terça', 'quarta', 'quinta', 'sexta', 'sábado'];
  var SVG = function (d, w) { return '<svg viewBox="0 0 24 24" width="' + (w || 18) + '" height="' + (w || 18) + '" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + d + '</svg>'; };
  var IC = {
    x: SVG('<path d="M6 6l12 12M18 6L6 18"/>'),
    more: '<svg viewBox="0 0 24 24" width="18" height="18" fill="currentColor" aria-hidden="true"><circle cx="5" cy="12" r="1.8"/><circle cx="12" cy="12" r="1.8"/><circle cx="19" cy="12" r="1.8"/></svg>',
    expand: SVG('<path d="M14 4h6v6M10 20H4v-6M20 4l-7 7M4 20l7-7"/>'),
    cal: SVG('<rect x="3" y="5" width="18" height="16" rx="2"/><path d="M3 10h18M8 3v4M16 3v4"/>'),
    file: SVG('<path d="M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8z"/><path d="M14 3v5h5"/>'),
    plot: SVG('<path d="M3 9h18M3 14h18M3 19h18"/><path d="M8 4l2 5M15 4l-1 5"/>', 20),
    flask: SVG('<path d="M9 3h6M10 3v6L5 18a2 2 0 0 0 1.8 3h10.4a2 2 0 0 0 1.8-3l-5-9V3"/><path d="M7.5 14h9"/>', 20),
    cal20: SVG('<rect x="3" y="5" width="18" height="16" rx="2"/><path d="M3 10h18M8 3v4M16 3v4"/>', 20),
    file20: SVG('<path d="M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8z"/><path d="M14 3v5h5"/>', 20),
    check20: SVG('<path d="M5 12l4 4 10-10"/>', 20),
    check14: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="3" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M5 12l4 4 10-10"/></svg>',
    pen: SVG('<path d="M4 20h4L19 9l-4-4L4 16z"/>', 16),
    upload: SVG('<path d="M12 16V4M7 9l5-5 5 5"/><path d="M5 20h14"/>'),
    plus: '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" aria-hidden="true"><path d="M12 5v14M5 12h14"/></svg>'
  };
  var toastEl = $('[data-so-toast]'), toastT;
  function toast(msg) { if (!toastEl) return; toastEl.textContent = msg; toastEl.hidden = false; clearTimeout(toastT); toastT = setTimeout(function () { toastEl.hidden = true; }, 3800); }
  function wide() { return window.matchMedia('(min-width: 1400px)').matches; }

  /* ---------------- camadas (modais), rolagem travada e Esc ---------------- */
  var stack = [];
  function lockScroll() {
    var panelOpen = panel && !panel.hidden && !wide();
    var on = stack.length > 0 || panelOpen;
    document.documentElement.style.overflow = on ? 'hidden' : '';
    document.body.style.overflow = on ? 'hidden' : '';
  }
  function openLayer(name) {
    var el = $('[data-so-layer="' + name + '"]');
    if (!el) return null;
    el.hidden = false;
    stack = stack.filter(function (n) { return n !== name; }); stack.push(name);
    lockScroll();
    setTimeout(function () { var f = el.querySelector('[data-so-close]:not(.so-scrim), button, input'); if (f) try { f.focus({ preventScroll: true }); } catch (e) { /* ok */ } }, 30);
    return el;
  }
  function closeLayer(name) {
    var el = $('[data-so-layer="' + name + '"]');
    if (el) el.hidden = true;
    stack = stack.filter(function (n) { return n !== name; });
    lockScroll();
  }
  root.addEventListener('click', function (ev) {
    var c = ev.target.closest('[data-so-close]');
    if (c) { var layer = c.closest('[data-so-layer]'); if (layer) closeLayer(layer.getAttribute('data-so-layer')); }
  });
  document.addEventListener('keydown', function (ev) {
    if (ev.key !== 'Escape') return;
    if (closeMenus()) return;
    if (stack.length) { closeLayer(stack[stack.length - 1]); return; }
    if (panel && !panel.hidden) closePanel();
  });

  /* ---------------- menus "três pontinhos" ---------------- */
  function closeMenus(except) {
    var closed = false;
    $$('[data-so-menu]').forEach(function (w) {
      if (w === except) return;
      var m = w.querySelector('.so-menu'), b = w.querySelector('[data-so-menu-btn]');
      if (m && !m.hidden) { m.hidden = true; closed = true; if (b) b.setAttribute('aria-expanded', 'false'); }
    });
    return closed;
  }
  document.addEventListener('click', function (ev) {
    var btn = ev.target.closest('[data-so-menu-btn]');
    if (btn && root.contains(btn)) {
      var w = btn.closest('[data-so-menu]'), m = w.querySelector('.so-menu');
      closeMenus(w); m.hidden = !m.hidden; btn.setAttribute('aria-expanded', m.hidden ? 'false' : 'true');
      return;
    }
    if (!ev.target.closest('.so-menu')) closeMenus();
  });

  /* ---------------- abas e filtros ---------------- */
  var tab = D.tab || 'talhoes';
  function setTab(t) {
    tab = t;
    $$('[data-so-tab]').forEach(function (b) { var on = b.getAttribute('data-so-tab') === t; b.classList.toggle('is-on', on); b.setAttribute('aria-current', on ? 'page' : 'false'); });
    $$('[data-so-pane]').forEach(function (p) { p.hidden = p.getAttribute('data-so-pane') !== t; });
    syncUrl();
  }
  $$('[data-so-tab]').forEach(function (b) { b.addEventListener('click', function () { setTab(b.getAttribute('data-so-tab')); }); });
  var seg = null, q = $('[data-so-q]'), sortSel = $('[data-so-sort]'), rowsBox = $('[data-so-rows]');
  function applyFilters() {
    if (!rowsBox) return;
    var text = (q && q.value || '').trim().toLowerCase();
    var rows = $$('.so-row', rowsBox), shown = 0;
    rows.forEach(function (r) {
      var ok = (!seg || r.getAttribute('data-status') === seg) && (!text || r.getAttribute('data-search').indexOf(text) >= 0);
      r.hidden = !ok; if (ok) shown++;
    });
    var mode = sortSel ? sortSel.value : 'acao';
    rows.sort(function (a, b) {
      if (mode === 'nome') return a.getAttribute('data-name').localeCompare(b.getAttribute('data-name'), 'pt-BR', { numeric: true });
      if (mode === 'antigo') { var x = +a.getAttribute('data-age'), y = +b.getAttribute('data-age'); x = x < 0 ? 9999 : x; y = y < 0 ? 9999 : y; return y - x; }
      return (+a.getAttribute('data-order') - +b.getAttribute('data-order')) || a.getAttribute('data-name').localeCompare(b.getAttribute('data-name'), 'pt-BR', { numeric: true });
    }).forEach(function (r) { rowsBox.insertBefore(r, $('[data-so-none]', rowsBox)); });
    $('[data-so-none]').hidden = shown > 0;
    var filtered = !!(seg || text);
    $$('[data-so-clear]').forEach(function (b) { if (b.classList.contains('so-link')) b.hidden = !filtered; });
    var foot = $('[data-so-foot]');
    if (foot) { if (!foot.dataset.base) foot.dataset.base = foot.textContent; foot.textContent = filtered ? shown + ' de ' + rows.length + ' talhões' : foot.dataset.base; }
    $$('[data-so-seg]').forEach(function (b) { b.setAttribute('aria-pressed', b.getAttribute('data-so-seg') === seg ? 'true' : 'false'); });
  }
  $$('[data-so-seg]').forEach(function (b) { b.addEventListener('click', function () { var k = b.getAttribute('data-so-seg'); seg = seg === k ? null : k; if (tab !== 'talhoes') setTab('talhoes'); applyFilters(); }); });
  if (q) q.addEventListener('input', applyFilters);
  if (sortSel) sortSel.addEventListener('change', applyFilters);
  $$('[data-so-clear]').forEach(function (b) { b.addEventListener('click', function () { seg = null; if (q) q.value = ''; applyFilters(); }); });
  var lq = $('[data-so-lq]'), ldep = $('[data-so-ldep]'), lrows = $('[data-so-lrows]');
  function applyLaudos() {
    if (!lrows) return;
    var text = (lq && lq.value || '').trim().toLowerCase(), dep = ldep ? ldep.value : '', shown = 0;
    $$('.so-row', lrows).forEach(function (r) {
      var ok = (!text || r.getAttribute('data-search').indexOf(text) >= 0) && (!dep || (dep === 'sub') === (r.getAttribute('data-sub') === '1'));
      r.hidden = !ok; if (ok) shown++;
    });
    $('[data-so-lnone]').hidden = shown > 0;
    var f = $('[data-so-lfoot]'); if (f) f.textContent = shown + (shown === 1 ? ' laudo' : ' laudos');
  }
  if (lq) lq.addEventListener('input', applyLaudos);
  if (ldep) ldep.addEventListener('change', applyLaudos);

  /* ---------------- escalas, réguas e gráfico ---------------- */
  function scaleOf(key, det) {
    if (key === 'phosphorus') return det && det.pLimits ? { limits: det.pLimits, tones: STD, min: 0, words: (scales.phosphorus || {}).words } : null;
    return scales[key] || null;
  }
  function domain(sc) { var l = sc.limits, low = sc.min || 0; return { low: low, high: l[l.length - 1] + (l[l.length - 1] - l[l.length - 2]) }; }
  function classify(sc, v) { var i = 0; while (i < sc.limits.length && v > sc.limits[i]) i++; return i; }
  function zonesHTML(sc) {
    var dm = domain(sc), span = dm.high - dm.low, pts = [dm.low].concat(sc.limits, [dm.high]), out = '';
    sc.tones.forEach(function (t, i) { var w = (Math.min(pts[i + 1], dm.high) - Math.max(pts[i], dm.low)) / span * 100; if (w > 0.5) out += '<i style="width:' + w.toFixed(2) + '%;background:' + ZONE[t] + '"></i>'; });
    return out;
  }
  function markerPos(sc, v) { var dm = domain(sc); return Math.max(1, Math.min(99, (v - dm.low) / (dm.high - dm.low) * 100)); }
  function goodRange(sc) {
    var pts = [sc.min || 0].concat(sc.limits, [Infinity]), s = null, e = null;
    sc.tones.forEach(function (t, i) { if (t === 'ok') { if (s == null) s = pts[i]; e = pts[i + 1]; } });
    return s == null ? null : [s, e];
  }
  function barHTML(bar) {
    if (!bar) return '';
    return '<div class="so-rng-wrap" aria-hidden="true"><div class="so-rng">' + bar.zones.map(function (z) { return '<i style="width:' + z.w + '%;background:' + z.bg + '"></i>'; }).join('') + '</div><span class="so-rng-mk" style="left:' + bar.mk + '%"></span></div>';
  }
  var CHART_KEYS = [['base_saturation', 'V%', 'Saturação por bases'], ['ph', 'pH', 'pH'], ['phosphorus', 'P', 'Fósforo'], ['potassium', 'K', 'Potássio']];
  function fmtKey(k, v) { return k === 'base_saturation' ? fmt(v, 0) + '%' : fmt(v, k === 'potassium' ? 0 : 1); }
  function chartHTML(det, key) {
    var H = (det.history || []).filter(function (h) { return h[key] != null; });
    var label = CHART_KEYS.filter(function (c) { return c[0] === key; })[0][2];
    if (H.length < 2) return '<p class="so-muted" style="margin:0">' + (H.length ? 'Só há um laudo com este número. Com o próximo, a evolução aparece aqui.' : 'Este número não aparece nos laudos deste talhão.') + '</p>';
    var sc = scaleOf(key, det), vals = H.map(function (h) { return h[key]; });
    var lo, hi;
    if (sc) { var dm = domain(sc); lo = dm.low; hi = dm.high; } else { lo = Math.min.apply(null, vals) * 0.8; hi = Math.max.apply(null, vals) * 1.2; }
    lo = Math.min(lo, Math.min.apply(null, vals)); hi = Math.max(hi, Math.max.apply(null, vals));
    var y = function (v) { return 100 - (v - lo) / ((hi - lo) || 1) * 100; }, n = H.length;
    var dots = H.map(function (h, i) { return { x: 6 + i * (88 / (n - 1)), y: y(h[key]), v: fmtKey(key, h[key]), d: h.d }; });
    var band = '', gr = sc && goodRange(sc);
    if (gr) { var top = y(Math.min(gr[1], hi)), bot = y(Math.max(gr[0], lo)); band = '<div class="so-lc-band" style="top:' + top + '%;height:' + Math.max(0, bot - top) + '%"><span>faixa boa</span></div>'; }
    var first = vals[0], last = vals[n - 1], read;
    if (first === last) read = label + ' ficou igual desde ' + H[0].d + '.';
    else {
      var better = null;
      if (gr) { var dist = function (v) { return v >= gr[0] && v <= gr[1] ? 0 : Math.min(Math.abs(v - gr[0]), Math.abs(v - gr[1])); }; better = dist(last) <= dist(first); }
      read = label + (last > first ? ' subiu' : ' caiu') + ' de ' + fmtKey(key, first) + ' para ' + fmtKey(key, last) + ' desde ' + H[0].d + (better == null ? '.' : better ? ', chegando mais perto da faixa boa.' : ', ficando mais longe da faixa boa.');
    }
    return '<div class="so-lc" role="img" aria-label="' + esc(label + ' nos laudos: ' + H.map(function (h) { return h.d + ' ' + fmtKey(key, h[key]); }).join(', ')) + '">' + band +
      '<svg viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden="true"><polyline points="' + dots.map(function (d) { return d.x + ',' + d.y; }).join(' ') + '" fill="none" stroke="#446A36" stroke-width="2" vector-effect="non-scaling-stroke" stroke-linejoin="round" stroke-linecap="round"></polyline></svg>' +
      dots.map(function (d) { return '<span class="so-lc-dot" style="left:' + d.x + '%;top:' + d.y + '%" title="' + esc(d.d + ': ' + d.v) + '"></span><span class="so-lc-lab" style="left:' + d.x + '%;top:' + d.y + '%">' + esc(d.v) + '</span>'; }).join('') +
      '</div><div class="so-lc-x" aria-hidden="true">' + dots.map(function (d) { return '<span style="left:' + d.x + '%">' + esc(d.d) + '</span>'; }).join('') + '</div><p class="so-small so-muted" style="margin:8px 0 0">' + esc(read) + '</p>';
  }
  function chartTabs(key, attr) {
    return '<div class="so-seg2" role="group" aria-label="Indicador do gráfico">' + CHART_KEYS.map(function (c) { return '<button type="button" ' + attr + '="' + c[0] + '" aria-pressed="' + (c[0] === key) + '">' + c[1] + '</button>'; }).join('') + '</div>';
  }
  function badge(st) { return '<span class="so-badge" style="background:' + st.bg + ';color:' + st.fg + '">' + esc(st.label) + '</span>'; }
  function tone(t) { return TONE[t] || TONE.muted; }

  /* ---------------- painel lateral ---------------- */
  var panel = $('[data-so-panel]'), panelScrim = $('[data-so-panel-close]'), current = null, chartKey = 'base_saturation', fichaChart = 'base_saturation';
  function laudoMenu(det) {
    if (!det.hasLaudo) return '';
    var L = det.latest, items = [];
    if (canWrite) items.push('<button type="button" role="menuitem" data-act="edit">Corrigir valores do laudo</button>');
    if (L.hasPdf) items.push('<a role="menuitem" href="/analise-solo/' + L.id + '/pdf" target="_blank" rel="noopener">Abrir PDF do laboratório</a>');
    if (det.rec.has && det.rec.allowed) items.push('<a role="menuitem" href="/analise-solo/' + L.id + '/recomendacao.pdf">Baixar recomendação (PDF)</a>');
    if (canWrite) items.push('<button type="button" role="menuitem" data-act="regen">' + (det.rec.has ? 'Refazer a recomendação' : 'Calcular a recomendação') + '</button>');
    if (canWrite) items.push('<button type="button" role="menuitem" class="so-dan" data-act="del">Excluir laudo</button>');
    if (!items.length) return '';
    return '<div class="so-menu-wrap" data-so-menu><button type="button" class="so-btn so-btn-sec so-btn-ic" aria-label="Ações do laudo" aria-haspopup="menu" aria-expanded="false" data-so-menu-btn>' + IC.more + '</button><div class="so-menu" role="menu" hidden>' + items.join('') + '</div></div>';
  }
  function recHTML(det) {
    var r = det.rec, out = '';
    if (det.status.key === 'vencido') return '<p class="so-muted" style="margin:0">A recomendação deste laudo antigo não vale mais. Registre o novo laudo para receber o que corrigir e quanto adubar.</p>';
    if (r.has && !r.allowed) return '<p class="so-muted" style="margin:0">Seu acesso não inclui todos os módulos usados nesta recomendação. Peça ao responsável da fazenda.</p>';
    if (!r.has) return '<p class="so-muted" style="margin:0 0 10px">' + (r.error ? 'Não foi possível calcular a recomendação deste laudo. Confira os números e tente de novo.' : 'Este laudo ainda não tem recomendação.') + '</p>' + (canWrite ? '<button type="button" class="so-btn so-btn-pri" data-act="regen">Calcular a recomendação</button>' : '');
    if (r.outdated) out += '<div class="so-box so-box-warn so-small" style="margin-bottom:12px">Os números do laudo mudaram depois desta recomendação. Use “Refazer a recomendação”.</div>';
    out += r.priorities.length ? r.priorities.map(function (x) { return '<div class="so-pri"><span class="so-pri-n">' + x.i + '</span><div><strong class="so-block">' + esc(x.t) + '</strong><span class="so-small so-muted">' + esc(x.d) + '</span>' + (x.q ? '<span class="so-small so-block" style="color:#294127;font-weight:600;margin-top:2px">' + esc(x.q) + '</span>' : '') + '</div></div>'; }).join('') : '<p class="so-muted" style="margin:0">O solo está bem. Siga com a adubação de manutenção.</p>';
    out += '<div class="so-row-w" style="margin-top:14px">';
    if (det.canSchedule) out += '<button type="button" class="so-btn so-btn-pri" style="flex:1 1 220px" data-act="agenda">' + IC.cal + 'Colocar na agenda de adubação</button>';
    if (det.agenda) out += '<a class="so-btn so-btn-sec" style="flex:1 1 200px" href="/fertilizacao/agendamentos">Ver na agenda (' + det.agenda + ')</a>';
    out += '<a class="so-btn so-btn-sec" href="/analise-solo/' + det.latest.id + '/recomendacao.pdf">Recomendação completa</a></div>';
    out += '<p class="so-small so-muted" style="margin:10px 0 0">Calculado com a área, a variedade e o que já foi aplicado nesta safra. Confira com seu agrônomo.</p>';
    if (r.alerts && r.alerts.length) out += '<div class="so-box so-box-warn so-small" style="margin-top:10px">' + r.alerts.map(esc).join('<br>') + '</div>';
    return out;
  }
  function indHTML(x) {
    var t = tone(x.tone);
    return '<div class="so-ind"><div class="so-ind-top"><span><strong>' + esc(x.label) + '</strong> <span class="so-small so-muted">' + esc(x.unit ? '(' + x.unit + ')' : '') + '</span></span><span class="so-row-w"><strong style="font-size:15px">' + esc(x.value) + '</strong><span class="so-badge so-badge-sm" style="background:' + t.bg + ';color:' + t.fg + '">' + esc(x.word) + '</span></span></div>' +
      barHTML(x.bar) + '<div class="so-ind-foot"><span>' + (x.good ? 'Bom para café: ' + esc(x.good) : '') + '</span><span style="color:' + tone(x.deltaTone).fg + '">' + esc(x.delta) + '</span></div></div>';
  }
  function laudosHTML(det) {
    return (det.laudos || []).map(function (l) {
      return '<div class="so-lrow2"><span class="so-ico">' + IC.file + '</span><span class="so-minw so-grow1"><strong class="so-block">' + esc(l.when) + (l.sub ? ' · subsolo' : '') + '</strong><span class="so-small so-muted">' + esc(l.depth + (l.info ? ' · ' + l.info : '')) + '</span></span>' + (l.hasPdf ? '<a class="so-btn so-btn-ghost so-btn-sm" href="/analise-solo/' + l.id + '/pdf" target="_blank" rel="noopener">PDF</a>' : '') + '</div>';
    }).join('');
  }
  function renderPanel(det) {
    var h = '<div class="so-ph"><div class="so-minw">' + badge(det.status) + '<h2>' + esc(det.name) + '</h2><span class="so-muted">' + esc(det.sub) + '</span>' +
      '<button type="button" class="so-link so-small so-block" style="margin-top:6px;min-height:28px" data-act="ficha">Ver ficha completa</button></div>' +
      '<div class="so-row-w" style="flex-wrap:nowrap;align-items:flex-start"><button type="button" class="so-btn so-btn-sec so-btn-ic" aria-label="Abrir ficha completa do talhão" title="Abrir ficha completa" data-act="ficha">' + IC.expand + '</button>' + laudoMenu(det) +
      '<button type="button" class="so-btn so-btn-ghost so-btn-ic" aria-label="Fechar detalhes" data-act="close">' + IC.x + '</button></div></div>';
    if (!det.hasLaudo) {
      h += '<div class="so-sec"><div class="so-empty so-empty-sm"><div class="so-empty-ic">' + IC.flask + '</div><strong>Este talhão ainda não tem laudo</strong><p>Sem a análise, a adubação é feita no escuro. Colete a amostra pelo menos 60 dias antes da próxima adubação.</p>' +
        (canWrite ? '<button type="button" class="so-btn so-btn-pri" data-act="novo">Registrar laudo</button>' : '') + '<button type="button" class="so-link" data-act="guide">Como coletar a amostra</button></div></div>';
      panel.innerHTML = h; return;
    }
    var L = det.latest;
    h += '<div class="so-sec" style="padding-top:0;border-top:0"><div class="so-small so-muted so-row-w">' + IC.file + 'Laudo de ' + esc(L.date) + ' · ' + esc(L.lab) + ' · ' + esc(L.depth) + '</div></div>';
    if (det.status.key === 'vencido') h += '<div class="so-sec"><div class="so-box so-box-info"><strong>Este laudo tem ' + L.months + ' meses.</strong> <span class="so-muted">O solo muda com as adubações e a calagem. Faça nova coleta antes da próxima adubação.</span>' + (canWrite ? '<div class="so-row-w" style="margin-top:10px"><button type="button" class="so-btn so-btn-pri so-btn-sm" data-act="novo">Registrar novo laudo</button><button type="button" class="so-btn so-btn-ghost so-btn-sm" data-act="guide">Como coletar</button></div>' : '') + '</div></div>';
    h += '<div class="so-sec"><div class="so-hrow"><h3 class="so-h">O que fazer</h3>' + (det.agenda ? '<span class="so-badge" style="background:#E8F1FB;color:#1F5FA8">' + det.agenda + ' na agenda</span>' : '') + '</div>' + recHTML(det) + '</div>';
    h += '<div class="so-sec"><div class="so-hrow"><h3 class="so-h">Como está o solo</h3><span class="so-small so-muted">camada ' + esc(L.depth) + '</span></div><div>' + det.indicators.map(indHTML).join('') + '</div>';
    if (det.subsoil) h += '<div class="so-box so-box-warn" style="margin-top:12px"><strong>Subsolo (20–40 cm): ' + esc(det.subsoil.text) + '.</strong> <span class="so-muted">A gessagem leva cálcio para baixo e ajuda a raiz a buscar água na seca.</span></div>';
    if (det.extra.length) h += '<button type="button" class="so-togg" aria-expanded="false" data-act="extra">Ver todos os resultados do laudo</button><dl class="so-kv" style="margin-top:8px" data-extra hidden>' + det.extra.map(function (e) { return '<dt>' + esc(e.l) + '</dt><dd>' + esc(e.v) + '</dd>'; }).join('') + '</dl>';
    if (det.issues && det.issues.length) h += '<p class="so-small so-muted" style="margin:10px 0 0">' + det.issues.map(esc).join(' ') + '</p>';
    h += '</div>';
    h += '<div class="so-sec"><div class="so-hrow"><h3 class="so-h">Evolução</h3>' + chartTabs(chartKey, 'data-chart') + '</div><div data-chart-box>' + chartHTML(det, chartKey) + '</div></div>';
    h += '<div class="so-sec"><h3 class="so-h">Laudos deste talhão</h3><div>' + laudosHTML(det) + '</div></div>';
    panel.innerHTML = h;
  }
  function selectPlot(id, opts) {
    var det = details[String(id)];
    if (!det || !panel) return;
    current = det;
    $$('[data-so-plot]').forEach(function (r) { r.setAttribute('aria-pressed', r.getAttribute('data-so-plot') === String(id) && r.closest('[data-so-rows]') ? 'true' : 'false'); });
    renderPanel(det);
    panel.hidden = false;
    if (panelScrim) panelScrim.hidden = false;
    lockScroll();
    if (!(opts && opts.quiet)) syncUrl();
  }
  function closePanel() {
    if (!panel) return;
    panel.hidden = true; if (panelScrim) panelScrim.hidden = true; current = null;
    $$('[data-so-plot]').forEach(function (r) { r.setAttribute('aria-pressed', 'false'); });
    lockScroll(); syncUrl();
  }
  if (panelScrim) panelScrim.addEventListener('click', closePanel);
  $$('[data-so-plot]').forEach(function (r) { r.addEventListener('click', function () { selectPlot(r.getAttribute('data-so-plot')); }); });
  function syncUrl() {
    try {
      var u = new URL(window.location.href);
      ['plot_id', 'compare_plot_id', 'recommendation_id', 'ficha', 'novo', 'edit_id', 'agendar', 'aba'].forEach(function (k) { u.searchParams.delete(k); });
      if (tab === 'laudos') u.searchParams.set('aba', 'laudos');
      if (current) u.searchParams.set('plot_id', current.id);
      window.history.replaceState(null, '', u.pathname + (u.search ? u.search : ''));
    } catch (e) { /* sem history */ }
  }

  /* ações vindas do painel e da ficha */
  function handleAct(btn, det, fromFicha) {
    var a = btn.getAttribute('data-act');
    closeMenus();
    if (a === 'close') closePanel();
    else if (a === 'ficha') openFicha(det.id);
    else if (a === 'novo') openForm({ plotId: det.id, from: fromFicha ? 'ficha' : 'page' });
    else if (a === 'edit') openForm({ plotId: det.id, edit: det.edit, from: fromFicha ? 'ficha' : 'page' });
    else if (a === 'guide') openLayer('guide');
    else if (a === 'agenda') openAgenda(det, fromFicha);
    else if (a === 'regen') { var f = $('[data-so-regen]'); f.action = '/analise-solo/' + det.latest.id + '/regenerar'; btn.disabled = true; toast('Calculando a recomendação…'); f.submit(); }
    else if (a === 'del') openDelete(det);
    else if (a === 'extra') { var box = btn.parentNode.querySelector('[data-extra]'); box.hidden = !box.hidden; btn.setAttribute('aria-expanded', box.hidden ? 'false' : 'true'); btn.textContent = box.hidden ? 'Ver todos os resultados do laudo' : 'Esconder os outros resultados'; }
  }
  if (panel) panel.addEventListener('click', function (ev) {
    var c = ev.target.closest('[data-chart]');
    if (c && current) { chartKey = c.getAttribute('data-chart'); $$('[data-chart]', panel).forEach(function (b) { b.setAttribute('aria-pressed', b === c ? 'true' : 'false'); }); $('[data-chart-box]', panel).innerHTML = chartHTML(current, chartKey); return; }
    var b = ev.target.closest('[data-act]');
    if (b && current) handleAct(b, current, false);
  });

  /* ---------------- ficha completa ---------------- */
  var ficha = $('[data-so-ficha]'), fichaDet = null;
  function renderFicha(det) {
    var L = det.latest, h = '<div class="so-full-head"><button type="button" class="so-btn so-btn-ghost so-btn-ic so-full-x" aria-label="Fechar ficha" data-so-close>' + IC.x + '</button><div class="so-minw">' + badge(det.status) + '<h2>' + esc(det.name) + '</h2><span class="so-muted">' + esc(det.sub) + (det.hasLaudo ? ' · laudo de ' + esc(L.date) + ' · ' + esc(L.lab) + ' · ' + esc(L.depth) : '') + '</span></div><div class="so-full-acts">';
    if (det.canSchedule) h += '<button type="button" class="so-btn so-btn-pri" data-act="agenda">' + IC.cal + 'Colocar na agenda</button>';
    if (det.agenda) h += '<a class="so-btn so-btn-sec" href="/fertilizacao/agendamentos">Ver na agenda (' + det.agenda + ')</a>';
    if (det.hasLaudo && L.hasPdf) h += '<a class="so-btn so-btn-sec" href="/analise-solo/' + L.id + '/pdf" target="_blank" rel="noopener">PDF do laudo</a>';
    if (canWrite) h += '<button type="button" class="so-btn so-btn-sec" data-act="novo">Registrar novo laudo</button>';
    if (det.hasLaudo) h += laudoMenu(det);
    h += '</div></div><div class="so-fb">';
    if (!det.hasLaudo) {
      h += '<div class="so-fcard so-empty"><div class="so-empty-ic">' + IC.flask + '</div><strong>Este talhão ainda não tem laudo</strong><p>Colete a amostra pelo menos 60 dias antes da próxima adubação e registre o laudo aqui.</p><div class="so-row-c"><button type="button" class="so-btn so-btn-sec" data-act="guide">Como coletar</button>' + (canWrite ? '<button type="button" class="so-btn so-btn-pri" data-act="novo">Registrar laudo</button>' : '') + '</div></div></div>';
      ficha.innerHTML = h; return;
    }
    var vencido = det.status.key === 'vencido', p1 = det.rec.priorities[0];
    var nextT = vencido ? 'Coletar nova amostra de solo' : p1 ? p1.t : det.rec.has ? 'Seguir com a adubação de manutenção' : 'Calcular a recomendação';
    var nextD = vencido ? 'O laudo tem ' + L.months + ' meses. Colete 20 pontos na faixa da saia, de 0 a 20 cm.' : p1 ? [p1.d, (p1.q || '').replace('Quando: ', '')].filter(Boolean).join(' · ') : det.rec.has ? 'O solo está bem para o café.' : 'Use o laudo para saber o que corrigir e quanto adubar.';
    var btn = '';
    if (det.canSchedule) btn = '<button type="button" class="so-btn so-btn-pri" data-act="agenda">Colocar tudo na agenda</button>';
    else if (vencido && canWrite) btn = '<button type="button" class="so-btn so-btn-pri" data-act="novo">Registrar novo laudo</button>';
    else if (det.agenda) btn = '<a class="so-btn so-btn-pri" href="/fertilizacao/agendamentos">Ver na agenda (' + det.agenda + ')</a>';
    else if (!det.rec.has && canWrite) btn = '<button type="button" class="so-btn so-btn-pri" data-act="regen">Calcular a recomendação</button>';
    var tl = det.rec.timeline || [];
    h += '<section class="so-hero" aria-label="Próximo passo e cronograma"><div class="so-next"><h3 class="so-h">Próximo passo</h3><strong>' + esc(nextT) + '</strong><span class="so-next-d">' + esc(nextD) + '</span><div class="so-row-w" style="margin-top:auto">' + btn + '</div></div>' +
      '<div class="so-tl"><div class="so-hrow"><h3 class="so-h">Cronograma da safra</h3>' + (det.rec.has && det.rec.allowed ? '<a class="so-link so-small" href="/analise-solo/' + L.id + '/recomendacao.pdf">Recomendação completa (PDF)</a>' : '') + '</div>' +
      (tl.length ? '<div class="so-steps">' + tl.map(function (t, i) { return '<div class="so-step' + (t.fix ? ' is-fix' : '') + '"><span class="so-step-dot">' + (i + 1) + '</span><div class="so-minw"><span class="so-step-when">' + esc(t.day + ' ' + t.mon) + '</span><strong class="so-small so-block">' + esc(t.op) + '</strong><span class="so-small so-muted so-block">' + esc(t.qty) + '</span></div></div>'; }).join('') + '</div>'
        : '<p class="so-muted" style="margin:8px 0 0">' + (vencido ? 'Sem cronograma: o laudo deste talhão está vencido. Com o novo laudo, as aplicações aparecem aqui, mês a mês.' : 'Sem aplicações calculadas para esta safra.') + '</p>') + '</div></section>';
    h += '<section aria-label="Resultado do laudo"><div class="so-hrow"><h3 class="so-h">Resultado do laudo · ' + esc(L.date) + ' · ' + esc(L.depth) + '</h3><span class="so-small so-muted">barra: faixa boa para o café em verde</span></div><div class="so-tiles">' +
      det.indicators.map(function (x) { var t = tone(x.tone); return '<div class="so-tile"><div class="so-tile-top"><span class="so-small so-muted" style="font-weight:600;padding-top:2px">' + esc(x.label) + '</span><span class="so-badge so-badge-sm" style="background:' + t.bg + ';color:' + t.fg + '">' + esc(x.word) + '</span></div><span class="so-row-w" style="align-items:baseline;gap:6px"><span class="so-val">' + esc(x.value) + '</span><span class="so-small so-muted">' + esc(x.unit) + '</span></span>' + barHTML(x.bar) + '<span class="so-small" style="color:' + tone(x.deltaTone).fg + '">' + esc(x.delta || (x.good ? 'bom: ' + x.good : '')) + '</span></div>'; }).join('') + '</div>' +
      (det.subsoil ? '<div class="so-box so-box-warn" style="margin-top:12px"><strong>Subsolo (20–40 cm): ' + esc(det.subsoil.text) + '.</strong> <span class="so-muted">A gessagem leva cálcio para baixo e ajuda a raiz a buscar água na seca.</span></div>' : '') + '</section>';
    h += '<div class="so-frow"><section class="so-fcard" aria-label="Evolução"><div class="so-hrow"><h3 class="so-h">Evolução</h3>' + chartTabs(fichaChart, 'data-fchart') + '</div><div data-fchart-box>' + chartHTML(det, fichaChart) + '</div></section>' +
      '<section class="so-fcard" aria-label="Laudos do talhão"><h3 class="so-h">Laudos do talhão</h3><div>' + laudosHTML(det) + '</div>' +
      (det.extra.length ? '<h3 class="so-h" style="margin-top:16px">Outros resultados</h3><dl class="so-kv">' + det.extra.map(function (e) { return '<dt>' + esc(e.l) + '</dt><dd>' + esc(e.v) + '</dd>'; }).join('') + '</dl>' : '') + '</section></div>';
    if (det.rec.alerts && det.rec.alerts.length && !vencido) h += '<div class="so-box so-box-warn so-small">' + det.rec.alerts.map(esc).join('<br>') + '</div>';
    h += '</div>';
    ficha.innerHTML = h;
  }
  function openFicha(id) {
    var det = details[String(id)];
    if (!det || !ficha) return;
    fichaDet = det; renderFicha(det); openLayer('ficha');
  }
  if (ficha) ficha.addEventListener('click', function (ev) {
    var c = ev.target.closest('[data-fchart]');
    if (c && fichaDet) { fichaChart = c.getAttribute('data-fchart'); $$('[data-fchart]', ficha).forEach(function (b) { b.setAttribute('aria-pressed', b === c ? 'true' : 'false'); }); $('[data-fchart-box]', ficha).innerHTML = chartHTML(fichaDet, fichaChart); return; }
    var b = ev.target.closest('[data-act]');
    if (b && fichaDet) handleAct(b, fichaDet, true);
  });

  /* ---------------- excluir ---------------- */
  function openDelete(det) {
    var f = $('[data-so-delform]');
    f.action = '/analise-solo/' + det.latest.id + '/excluir';
    $('[data-del-title]').textContent = 'Excluir o laudo de ' + det.latest.date + '?';
    $('[data-del-text]').textContent = 'O laudo de ' + det.name + ' e a recomendação dele saem do sistema. As aplicações já agendadas continuam na agenda. Não dá para desfazer.';
    openLayer('excluir');
  }

  /* ---------------- formulário do laudo ---------------- */
  var form = $('[data-so-form]');
  var F = null;
  var CONV = { potassium: { 'mg/dm³': 1, 'cmolc/dm³': 391, 'mmolc/dm³': 39.1 }, calcium: { 'mmolc/dm³': 0.1 }, magnesium: { 'mmolc/dm³': 0.1 }, aluminum: { 'mmolc/dm³': 0.1 }, h_al: { 'mmolc/dm³': 0.1 }, ctc: { 'mmolc/dm³': 0.1 }, organic_matter: { 'dag/kg': 1, 'g/dm³': 0.1, '%': 1, 'g/kg': null } };
  var LABELS = { ph: 'pH', base_saturation: 'Saturação por bases', phosphorus: 'Fósforo', potassium: 'Potássio', calcium: 'Cálcio', magnesium: 'Magnésio', organic_matter: 'Matéria orgânica', aluminum: 'Alumínio', h_al: 'H + Al', ctc: 'CTC' };
  function unitOf(key) { var s = form && form.querySelector('[data-f-unit="' + key + '"]'); return s ? s.value : null; }
  function canonical(key, v) {
    if (v == null) return null;
    if (key === 'phosphorus' && unitOf(key) === 'mg/kg') return null;
    var c = CONV[key]; if (!c) return v;
    var f = c[unitOf(key)]; if (f === null) return null;
    return v * (f == null ? 1 : f);
  }
  function readVals() {
    var raw = {}, can = {};
    $$('[data-f-num]', form).forEach(function (i) { raw[i.getAttribute('data-f-num')] = num(i.value); });
    Object.keys(raw).forEach(function (k) { can[k] = canonical(k, raw[k]); });
    var ca = can.calcium, mg = can.magnesium, k = can.potassium, hal = can.h_al, calc = {};
    if (ca != null && mg != null && k != null) {
      var sb = ca + mg + k / 391;
      if (can.ctc == null && hal != null) { can.ctc = sb + hal; calc.ctc = true; }
      if (can.base_saturation == null && can.ctc) { can.base_saturation = sb / can.ctc * 100; calc.base_saturation = true; }
    }
    return { raw: raw, can: can, calc: calc };
  }
  function fplotDet() { var ids = F ? Array.from(F.plots) : []; return ids.length ? details[String(ids[0])] : null; }
  function interpretAll(vals) {
    var out = [], det = fplotDet();
    ['ph', 'base_saturation', 'phosphorus', 'potassium', 'calcium', 'magnesium', 'organic_matter', 'aluminum', 'h_al', 'ctc'].forEach(function (k) {
      var v = vals.can[k], sc = scaleOf(k, det);
      if (v == null || !sc) return;
      var i = classify(sc, v), t = sc.tones[Math.min(i, sc.tones.length - 1)];
      out.push({ key: k, v: v, tone: t, word: (sc.words || [])[i] || '', sc: sc });
    });
    return out;
  }
  function fmtCan(k, v) { return k === 'base_saturation' ? fmt(v, 0) + '%' : fmt(v, k === 'potassium' ? 0 : k === 'phosphorus' ? 1 : 2); }
  function goodTxt(k, sc) {
    var g = goodRange(sc); if (!g) return '';
    var d = k === 'potassium' || k === 'base_saturation' ? 0 : 1;
    if (k === 'aluminum' || k === 'h_al') return 'Bom: até ' + fmt(g[1], 2);
    var u = k === 'organic_matter' ? ' dag/kg' : '';
    return isFinite(g[1]) ? 'Bom para café: ' + fmt(g[0], d) + ' a ' + fmt(g[1], d) + u : 'Bom para café: acima de ' + fmt(g[0], d) + u;
  }
  function renderFields() {
    var vals = readVals(), det = fplotDet(), filled = 0;
    $$('[data-f-fc]', form).forEach(function (fc) {
      var k = fc.getAttribute('data-f-fc'), input = fc.querySelector('[data-f-num]'), sc = scaleOf(k, det), v = vals.can[k];
      var isCalc = !!vals.calc[k];
      if (isCalc) input.placeholder = fmt(v, 2); else input.placeholder = '0,00';
      if (vals.raw[k] != null) filled++;
      fc.classList.toggle('is-calc', isCalc); fc.classList.toggle('has-val', vals.raw[k] != null);
      fc.querySelector('[data-f-calc]').hidden = !isCalc;
      var b = fc.querySelector('[data-f-badge]'), bar = fc.querySelector('[data-f-bar]'), good = fc.querySelector('[data-f-good]');
      if (v != null && sc) {
        var i = classify(sc, v), t = tone(sc.tones[Math.min(i, sc.tones.length - 1)]);
        b.hidden = false; b.textContent = (sc.words || [])[i] || ''; b.style.background = t.bg; b.style.color = t.fg;
        bar.hidden = false;
        var z = fc.querySelector('[data-f-zones]'); if (z.dataset.k !== k + (det ? det.id : '')) { z.innerHTML = zonesHTML(sc); z.dataset.k = k + (det ? det.id : ''); }
        fc.querySelector('[data-f-mk]').style.left = markerPos(sc, v) + '%';
      } else { b.hidden = true; bar.hidden = true; }
      good.textContent = sc ? goodTxt(k, sc) : k === 'h_al' ? 'Entra no cálculo do V%' : k === 'phosphorus' ? 'A faixa depende da argila do talhão' : k === 'ctc' ? 'Calculada com Ca, Mg, K e H + Al' : '';
    });
    var att = interpretAll(vals).filter(function (x) { return x.tone !== 'ok'; });
    att.sort(function (a, b) { return (a.tone === 'err' ? 0 : 1) - (b.tone === 'err' ? 0 : 1); });
    var any = Object.keys(vals.raw).some(function (k) { return vals.raw[k] != null; });
    var live = att.length ? att.length + (att.length > 1 ? ' pontos de atenção' : ' ponto de atenção') : any ? 'Tudo na faixa boa até agora' : 'Os números aparecem aqui';
    $('[data-f-live]', form).textContent = live;
    $('[data-f-live-items]', form).innerHTML = att.slice(0, 5).map(function (a) { return '<div class="so-live-i"><span class="so-dot" style="background:' + tone(a.tone).fg + '"></span><span class="so-grow1 so-minw">' + esc(LABELS[a.key]) + '</span><strong>' + esc(fmtCan(a.key, a.v)) + '</strong></div>'; }).join('');
    F.filled = filled; F.any = any; F.att = att; F.vals = vals;
  }
  $$('[data-f-num]', form || document.createElement('div')).forEach(function (i) {
    i.addEventListener('input', function () { var m = mask(i.value); if (m !== i.value) i.value = m; renderFields(); renderStep(); });
  });
  $$('[data-f-unit]', form || document.createElement('div')).forEach(function (s) {
    s.addEventListener('change', function () { var l = form.querySelector('[data-f-unit-l="' + s.getAttribute('data-f-unit') + '"]'); if (l) l.textContent = s.value; renderFields(); });
  });

  function setDepth(v) { F.depth = v; $$('[data-f-depth]', form).forEach(function (b) { b.setAttribute('aria-pressed', b.getAttribute('data-f-depth') === v ? 'true' : 'false'); }); }
  function setLab(name, other) {
    F.lab = name; F.labOther = !!other;
    $$('[data-f-lab]', form).forEach(function (b) { var v = b.getAttribute('data-f-lab'); b.setAttribute('aria-pressed', (other ? v === '' : v === name && v !== '') ? 'true' : 'false'); });
    var inp = $('[data-f-labinp]', form); inp.hidden = !other; if (other) { inp.value = name || ''; }
  }
  function isoShift(n) { var p = (D.today || '').split('-').map(Number), d = new Date(p[0], p[1] - 1, p[2] - n); return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0') + '-' + String(d.getDate()).padStart(2, '0'); }
  function setDate(v) { F.date = v; $('[data-f-date]', form).value = v || ''; $$('[data-f-day]', form).forEach(function (b) { b.setAttribute('aria-pressed', isoShift(+b.getAttribute('data-f-day')) === v ? 'true' : 'false'); }); }
  function renderPlots() {
    var ids = Array.from(F.plots);
    $('[data-f-chips]', form).innerHTML = ids.length ? ids.map(function (id) { var d = details[String(id)]; return d ? '<span class="so-pchip">' + IC.plot.replace('width="20" height="20"', 'width="16" height="16"') + esc(d.name + (d.variety ? ' · ' + d.variety : '')) + (F.edit ? '' : '<button type="button" class="so-x" aria-label="Tirar ' + esc(d.name) + '" data-f-rm="' + id + '">' + IC.x + '</button>') + '</span>' : ''; }).join('') + (ids.length > 1 && !F.edit ? '<button type="button" class="so-link so-small" data-f-none>Limpar marcações</button>' : '') : '<span class="so-muted">Escolha pelo menos um talhão</span>';
    $$('[data-f-pcheck]', form).forEach(function (c) { c.checked = F.plots.has(+c.value); });
    var vis = $$('[data-f-popt]', form).filter(function (o) { return !o.hidden; });
    var allOn = vis.length && vis.every(function (o) { return F.plots.has(+o.querySelector('[data-f-pcheck]').value); });
    var allBtn = $('[data-f-all]', form), pq = $('[data-f-pq]', form).value.trim();
    allBtn.textContent = pq ? 'Marcar os ' + vis.length + ' da busca' : 'Marcar todos (' + $$('[data-f-popt]', form).length + ')';
    allBtn.disabled = !vis.length || allOn;
    $$('[data-f-none]', form).forEach(function (b) { b.disabled = !ids.length; });
    $('[data-f-selcount]', form).textContent = ids.length ? (ids.length === 1 ? '1 talhão marcado' : ids.length + ' talhões marcados') : 'Nenhum talhão marcado';
    $('[data-f-more]', form).hidden = !!F.edit;
  }
  function attachInfo(file) {
    var drop = $('[data-f-drop]', form);
    drop.classList.remove('is-drag', 'is-bad');
    if (F.bad) { drop.classList.add('is-bad'); $('[data-f-drop-t]', form).textContent = 'Esse arquivo não é PDF nem foto'; $('[data-f-drop-s]', form).textContent = 'Use um PDF, JPG ou PNG.'; return; }
    drop.classList.toggle('is-on', !!file || !!(F.edit && F.edit.pdf));
    if (file) { var kb = file.size / 1024; $('[data-f-drop-t]', form).textContent = file.name; $('[data-f-drop-s]', form).textContent = 'Anexado · ' + (kb > 1024 ? fmt(kb / 1024, 1) + ' MB' : Math.round(kb) + ' KB') + ' · arraste outro ou clique para trocar'; }
    else if (F.edit && F.edit.pdf) { $('[data-f-drop-t]', form).textContent = F.edit.pdf; $('[data-f-drop-s]', form).textContent = 'Já anexado · arraste outro ou clique para trocar'; }
    else { $('[data-f-drop-t]', form).textContent = 'Arraste o PDF ou a foto do laudo para cá'; $('[data-f-drop-s]', form).textContent = 'ou clique para escolher · PDF, JPG ou PNG'; }
  }
  function okFile(f) { return f && (/pdf|image\/(jpe?g|png)/i.test(f.type) || /\.(pdf|jpe?g|png)$/i.test(f.name)); }
  function brDate(iso) { if (!iso) return '—'; var p = iso.split('-'); return p[2] + '/' + p[1] + '/' + p[0]; }
  function summaryHTML() {
    var ids = Array.from(F.plots), ds = ids.map(function (id) { return details[String(id)]; }).filter(Boolean);
    var area = ds.reduce(function (a, d) { return a + (d.area || 0); }, 0);
    var chips = ds.length === 1 ? (ds[0].variety ? [ds[0].variety] : []) : ds.slice(0, 6).map(function (d) { return d.name; });
    var more = ds.length > 6 ? '<span class="is-more">+' + (ds.length - 6) + ' talhões</span>' : '';
    var edit = function (what) { return '<button type="button" class="so-fr-act" aria-label="Alterar ' + what + '" data-f-goto="1">' + IC.pen + 'Alterar</button>'; };
    var dateTxt = '—', weekTxt = '';
    if (F.date) {
      var p = F.date.split('-').map(Number), d = new Date(p[0], p[1] - 1, p[2]), t = (D.today || '').split('-').map(Number);
      var ago = Math.round((new Date(t[0], t[1] - 1, t[2]) - d) / 86400000);
      dateTxt = String(p[2]).padStart(2, '0') + ' ' + MONTHS[p[1] - 1] + ' ' + p[0];
      weekTxt = WEEK[d.getDay()] + (ago === 0 ? ' · hoje' : ago === 1 ? ' · ontem' : ago > 1 ? ' · há ' + ago + ' dias' : '');
    }
    var labBtn = $$('[data-f-lab]', form).filter(function (b) { return b.getAttribute('data-f-lab') === F.lab && F.lab; })[0];
    var labSub = labBtn ? labBtn.querySelector('.so-small').textContent.replace('Usado', 'Já usado') : 'Laboratório novo';
    var file = $('[data-f-file]', form).files[0], hasPdf = !!file || !!(F.edit && F.edit.pdf);
    var pdfT = file ? file.name : F.edit && F.edit.pdf ? F.edit.pdf : 'Não anexado';
    var pdfS = file ? 'Guardado com os números' : hasPdf ? 'Já anexado' : 'Opcional, mas ajuda a conferir depois';
    return '<div class="so-fr-row"><span class="so-fr-ic">' + IC.plot + '</span><div class="so-fr-main"><span class="so-fr-l">Talhões</span><div class="so-fr-v"><strong>' + esc(ds.length === 1 ? ds[0].name : ds.length + ' talhões') + '</strong><span class="so-fr-s">' + fmt(area, 1) + ' ha</span></div>' + (chips.length || more ? '<div class="so-pchips so-fr-extra">' + chips.map(function (c) { return '<span>' + esc(c) + '</span>'; }).join('') + more + '</div>' : '') + '</div>' + (F.edit ? '<span></span>' : edit('talhões')) + '</div>' +
      '<div class="so-fr-row"><span class="so-fr-ic">' + IC.cal20 + '</span><div class="so-fr-main"><span class="so-fr-l">Coleta</span><div class="so-fr-v"><strong>' + esc(dateTxt) + '</strong><span class="so-fr-s">' + esc(weekTxt) + '</span></div><div class="so-pchips so-fr-extra"><span>' + (F.depth === '20-40' ? 'Subsolo · 20–40 cm' : 'Superfície · 0–20 cm') + '</span></div></div>' + edit('coleta') + '</div>' +
      '<div class="so-fr-row"><span class="so-fr-ic">' + IC.flask + '</span><div class="so-fr-main"><span class="so-fr-l">Laboratório</span><div class="so-fr-v"><strong>' + esc(F.lab || '—') + '</strong><span class="so-fr-s">' + esc(labSub) + '</span></div></div>' + edit('laboratório') + '</div>' +
      '<div class="so-fr-row ' + (hasPdf ? 'is-pdf' : 'is-nopdf') + '"><span class="so-fr-ic">' + (hasPdf ? IC.check20 : IC.file20) + '</span><div class="so-fr-main"><span class="so-fr-l">Laudo em PDF</span><div class="so-fr-v"><strong>' + esc(pdfT) + '</strong><span class="so-fr-s">' + esc(pdfS) + '</span></div></div>' + (hasPdf ? '<span></span>' : '<button type="button" class="so-btn so-btn-sec so-btn-sm so-fr-btn" data-f-pick>' + IC.upload + 'Anexar agora</button>') + '</div>';
  }
  function renderStep() {
    if (!F) return;
    var s = F.step, ids = Array.from(F.plots);
    $$('[data-f-step]', form).forEach(function (sec) { sec.hidden = +sec.getAttribute('data-f-step') !== s; });
    var names = ids.map(function (id) { return (details[String(id)] || {}).name; }).filter(Boolean);
    $('[data-f-kick]', form).textContent = F.edit ? 'Corrigir laudo de solo' : 'Novo laudo de solo';
    $('[data-f-rail-title]', form).textContent = names.length === 1 ? names[0] : names.length ? names.length + ' talhões' : 'Escolha o talhão';
    var rail = [['Amostra', names.length ? (names.length === 1 ? names[0] : names.length + ' talhões') + (F.date ? ' · ' + brDate(F.date) : '') : 'Talhão, data e laboratório'], ['Resultados', F.filled ? F.filled + ' de 10 números' : 'Números do laudo'], ['Conferir', 'Leitura e cálculo']];
    $('[data-f-rail]', form).innerHTML = rail.map(function (r, i) {
      var n = i + 1, cls = 'so-fx-st' + (n === s ? ' is-on' : n < s ? ' is-done' : '');
      return '<li><button type="button" class="' + cls + '" data-f-goto="' + n + '"' + (n === s ? ' aria-current="step"' : '') + '><span class="so-fx-n">' + (n < s ? IC.check14 : n) + '</span><span class="so-minw"><strong class="so-block">' + r[0] + '</strong><span class="so-small so-muted so-block">' + esc(r[1]) + '</span></span></button></li>';
    }).join('');
    $('[data-f-stepn]', form).textContent = 'Passo ' + s + ' de 3';
    $('[data-f-title]', form).textContent = ['De onde é a amostra?', 'Digite os números do laudo', 'Confira antes de salvar'][s - 1];
    $('[data-f-prog]', form).style.width = Math.round(s / 3 * 100) + '%';
    var blocked = s === 1 ? !(ids.length && F.date && (F.lab || '').trim()) : s === 2 ? !F.any : false;
    var back = $('[data-f-back]', form), next = $('[data-f-next]', form);
    back.textContent = s === 1 ? 'Cancelar' : 'Voltar';
    next.textContent = s === 1 ? 'Continuar para os resultados' : s === 2 ? 'Conferir o laudo' : (F.edit ? 'Salvar correção' : 'Confirmar e salvar laudo');
    next.disabled = blocked;
    $('[data-f-hint]', form).textContent = s === 1 && blocked ? 'Escolha o talhão, a data e o laboratório' : s === 2 && blocked ? 'Preencha pelo menos um número' : '';
    if (s === 3) {
      $('[data-f-summary]', form).innerHTML = summaryHTML();
      var att = F.att || [];
      $('[data-f-live2]', form).textContent = $('[data-f-live]', form).textContent;
      $('[data-f-attn]', form).innerHTML = att.length ? att.map(function (a) { var t = tone(a.tone); return '<div class="so-at" style="background:' + t.bg + '"><span class="so-small" style="color:' + t.fg + ';font-weight:700">' + esc(a.word) + '</span><strong>' + esc(LABELS[a.key]) + '</strong><span class="so-muted">' + esc(fmtCan(a.key, a.v)) + '</span></div>'; }).join('') : '<p class="so-muted" style="margin:0">Todos os valores informados estão na faixa boa para o café.</p>';
      var det = ids.length === 1 ? details[String(ids[0])] : null, prev = det && det.history && det.history.length ? det.history[det.history.length - 1] : null, cmp = [];
      if (prev && !F.edit && F.depth === '0-20') {
        CHART_KEYS.forEach(function (c) {
          var k = c[0], a = prev[k], b = F.vals.can[k]; if (a == null || b == null) return;
          var sc = scaleOf(k, det), gr = sc && goodRange(sc), col = '#16201A';
          if (gr && a !== b) { var dist = function (v) { return v >= gr[0] && v <= gr[1] ? 0 : Math.min(Math.abs(v - gr[0]), Math.abs(v - gr[1])); }; col = dist(b) <= dist(a) ? '#1F7A3A' : '#B42318'; }
          cmp.push('<div><span class="so-small so-muted">' + esc(c[2]) + '</span><span><span class="so-muted">' + esc(fmtCan(k, a)) + '</span> → <strong style="color:' + col + '">' + esc(fmtCan(k, b)) + ' ' + (b > a ? '↑' : b < a ? '↓' : '=') + '</strong></span></div>');
        });
      }
      $('[data-f-cmpbox]', form).hidden = !cmp.length;
      $('[data-f-cmp]', form).innerHTML = cmp.join('');
      if (prev) $('[data-f-cmpwhen]', form).textContent = 'laudo de ' + prev.d;
      $('[data-f-gen]', form).hidden = !!F.edit;
    }
  }
  function openForm(opts) {
    if (!form || !canWrite) return;
    form.reset();
    F = { step: 1, plots: new Set(), date: '', depth: '0-20', lab: '', labOther: false, edit: opts.edit || null, from: opts.from || 'page', gen: true, bad: false };
    $('[data-f-pq]', form).value = '';
    $$('[data-f-popt]', form).forEach(function (o) { o.hidden = false; });
    $('[data-f-morebox]', form).hidden = true; $('[data-f-more]', form).setAttribute('aria-expanded', 'false');
    $$('[data-f-box]', form).forEach(function (b) { b.hidden = true; });
    $$('[data-f-toggle]', form).forEach(function (b) { b.setAttribute('aria-expanded', 'false'); });
    $$('[data-f-unit]', form).forEach(function (s) { var l = form.querySelector('[data-f-unit-l="' + s.getAttribute('data-f-unit') + '"]'); if (l) l.textContent = s.value; });
    var gen = $('[data-f-gen]', form); gen.classList.add('is-on'); gen.setAttribute('aria-checked', 'true');
    if (opts.plotId) F.plots.add(+opts.plotId);
    // Sem talhão vindo da tela: com um só, já marca; com vários, abre a lista para escolher.
    var plotOpts = $$('[data-f-popt]', form);
    if (!F.plots.size && plotOpts.length === 1) F.plots.add(+plotOpts[0].querySelector('[data-f-pcheck]').value);
    if (!F.plots.size && !F.edit && plotOpts.length) {
      var moreBtn = $('[data-f-more]', form);
      $('[data-f-morebox]', form).hidden = false;
      moreBtn.setAttribute('aria-expanded', 'true'); moreBtn.textContent = 'Fechar a lista de talhões';
    } else {
      $('[data-f-more]', form).textContent = 'A mesma amostra vale para outros talhões? Incluir';
    }
    var srcInp = $('[data-f-src-import]', form); if (srcInp) srcInp.value = '';
    var texInp = $('[data-f-texclass]', form); if (texInp) texInp.value = '';
    var codeInp = $('[data-f-samplecode]', form); if (codeInp) codeInp.value = '';
    var ldInp = $('[data-f-ldjson]', form); if (ldInp) ldInp.value = '';
    var impBanner = $('[data-f-import-banner]', form); if (impBanner) impBanner.hidden = !!F.edit;
    $$('[data-f-fc]', form).forEach(function (fc) { fc.classList.remove('soi-fc-warn', 'soi-fc-err'); var note = fc.querySelector('[data-soi-fc-note]'); if (note) note.remove(); });
    var labs = $$('[data-f-lab]', form).map(function (b) { return b.getAttribute('data-f-lab'); }).filter(Boolean);
    if (F.edit) {
      var E = F.edit;
      form.action = '/analise-solo/' + E.id + '/editar';
      F.plots = new Set([E.plotId]);
      setDate(E.collected || E.date);
      setDepth(E.depthFrom != null && +E.depthFrom >= 15 ? '20-40' : '0-20');
      if (labs.indexOf(E.lab) >= 0) setLab(E.lab, false); else setLab(E.lab, true);
      Object.keys(E.values || {}).forEach(function (k) { var i = form.querySelector('[data-f-num="' + k + '"]'); if (i && E.values[k] != null) i.value = fmt(E.values[k], 2); });
      Object.keys(E.units || {}).forEach(function (k) { var s = form.querySelector('[data-f-unit="' + k + '"]'); if (s && E.units[k]) { s.value = E.units[k]; var l = form.querySelector('[data-f-unit-l="' + k + '"]'); if (l) l.textContent = s.value; } });
      Object.keys(E.methods || {}).forEach(function (k) { var s = form.querySelector('[data-f-method="' + k + '"]'); if (s && E.methods[k]) s.value = E.methods[k]; });
      $('[data-f-notes]', form).value = E.notes || '';
    } else {
      form.action = '/analise-solo';
      setDate(D.today || '');
      setDepth('0-20');
      if (labs.length) setLab(labs[0], false); else setLab('', true);
    }
    attachInfo(null);
    renderFields(); renderPlots(); renderStep();
    openLayer('novo');
  }
  function submitForm() {
    var ids = Array.from(F.plots);
    $('[data-f-plot-main]', form).value = ids[0];
    $('[data-f-also]', form).innerHTML = ids.slice(1).map(function (id) { return '<input type="hidden" name="also_plot_id" value="' + id + '">'; }).join('');
    $('[data-f-adate]', form).value = F.date; $('[data-f-cdate]', form).value = F.date;
    $('[data-f-dfrom]', form).value = F.depth === '20-40' ? '20' : '0'; $('[data-f-dto]', form).value = F.depth === '20-40' ? '40' : '20';
    $('[data-f-lab-hidden]', form).value = (F.lab || '').trim();
    $('[data-f-return]', form).value = F.from === 'ficha' ? 'ficha' : '';
    $('[data-f-skip]', form).value = F.gen ? '0' : '1';
    $$('[data-f-num]', form).forEach(function (i) { i.value = plain(i.value); });
    var next = $('[data-f-next]', form); next.disabled = true; next.textContent = F.gen && !F.edit ? 'Salvando e calculando…' : 'Salvando…';
    form.submit();
  }
  if (form) {
    form.addEventListener('submit', function (ev) { ev.preventDefault(); });
    form.addEventListener('click', function (ev) {
      var t = ev.target;
      var g = t.closest('[data-f-goto]'); if (g) { var n = +g.getAttribute('data-f-goto'); if (n < F.step) { F.step = n; renderStep(); } return; }
      if (t.closest('[data-f-next]')) { if (F.step < 3) { F.step++; renderStep(); $('[data-f-body]', form).scrollTop = 0; } else submitForm(); return; }
      if (t.closest('[data-f-back]')) { if (F.step === 1) closeLayer('novo'); else { F.step--; renderStep(); } return; }
      var rm = t.closest('[data-f-rm]'); if (rm) { F.plots.delete(+rm.getAttribute('data-f-rm')); renderPlots(); renderStep(); renderFields(); return; }
      if (t.closest('[data-f-more]')) { var box = $('[data-f-morebox]', form); box.hidden = !box.hidden; t.closest('[data-f-more]').setAttribute('aria-expanded', box.hidden ? 'false' : 'true'); t.closest('[data-f-more]').textContent = box.hidden ? 'A mesma amostra vale para outros talhões? Incluir' : 'Fechar a lista de talhões'; return; }
      if (t.closest('[data-f-all]')) { $$('[data-f-popt]', form).forEach(function (o) { if (!o.hidden) F.plots.add(+o.querySelector('[data-f-pcheck]').value); }); renderPlots(); renderStep(); renderFields(); return; }
      if (t.closest('[data-f-none]')) { F.plots.clear(); renderPlots(); renderStep(); return; }
      var day = t.closest('[data-f-day]'); if (day) { setDate(isoShift(+day.getAttribute('data-f-day'))); renderStep(); return; }
      var dep = t.closest('[data-f-depth]'); if (dep) { setDepth(dep.getAttribute('data-f-depth')); return; }
      var lab = t.closest('[data-f-lab]'); if (lab) { var v = lab.getAttribute('data-f-lab'); if (v) setLab(v, false); else { setLab('', true); $('[data-f-labinp]', form).focus(); } renderStep(); return; }
      if (t.closest('[data-f-drop]') || t.closest('[data-f-pick]')) { $('[data-f-file]', form).click(); return; }
      var tg = t.closest('[data-f-toggle]'); if (tg) { var b2 = $('[data-f-box="' + tg.getAttribute('data-f-toggle') + '"]', form); b2.hidden = !b2.hidden; tg.setAttribute('aria-expanded', b2.hidden ? 'false' : 'true'); return; }
      var gen = t.closest('[data-f-gen]'); if (gen) { F.gen = !F.gen; gen.classList.toggle('is-on', F.gen); gen.setAttribute('aria-checked', F.gen ? 'true' : 'false'); }
    });
    form.addEventListener('change', function (ev) {
      var c = ev.target.closest('[data-f-pcheck]'); if (c) { if (c.checked) F.plots.add(+c.value); else F.plots.delete(+c.value); renderPlots(); renderStep(); renderFields(); return; }
      if (ev.target.matches('[data-f-date]')) { setDate(ev.target.value); renderStep(); return; }
      if (ev.target.matches('[data-f-file]')) { var f = ev.target.files[0]; F.bad = !!f && !okFile(f); if (F.bad) ev.target.value = ''; attachInfo(F.bad ? null : f); if (F.step === 3) renderStep(); }
    });
    $('[data-f-labinp]', form).addEventListener('input', function (ev) { F.lab = ev.target.value; renderStep(); });
    $('[data-f-pq]', form).addEventListener('input', function (ev) {
      var text = ev.target.value.trim().toLowerCase();
      $$('[data-f-popt]', form).forEach(function (o) { o.hidden = !!text && o.getAttribute('data-search').indexOf(text) < 0; });
      renderPlots();
    });
    var drop = $('[data-f-drop]', form);
    ['dragenter', 'dragover'].forEach(function (n) { drop.addEventListener(n, function (ev) { ev.preventDefault(); try { ev.dataTransfer.dropEffect = 'copy'; } catch (e) { /* ok */ } drop.classList.add('is-drag'); $('[data-f-drop-t]', form).textContent = 'Solte o arquivo aqui'; }); });
    drop.addEventListener('dragleave', function (ev) { ev.preventDefault(); attachInfo($('[data-f-file]', form).files[0]); });
    drop.addEventListener('drop', function (ev) {
      ev.preventDefault();
      var file = ev.dataTransfer && ev.dataTransfer.files && ev.dataTransfer.files[0], input = $('[data-f-file]', form);
      if (!file) { attachInfo(input.files[0]); return; }
      if (!okFile(file)) { F.bad = true; attachInfo(null); return; }
      F.bad = false;
      try { var dt = new DataTransfer(); dt.items.add(file); input.files = dt.files; } catch (e) { toast('Não deu para anexar arrastando neste navegador. Clique para escolher o arquivo.'); attachInfo(null); return; }
      attachInfo(file); if (F.step === 3) renderStep();
    });
  }

  /* ---------------- colocar na agenda ---------------- */
  var agForm = $('[data-so-agform]'), AG = null;
  function agRender() {
    var list = $('[data-ag-list]', agForm), stockBox = $('[data-ag-stock]', agForm);
    if (!AG.events.length) { list.innerHTML = '<p class="so-muted">Não há aplicações para agendar neste laudo.</p>'; stockBox.innerHTML = ''; $('[data-ag-submit]', agForm).disabled = true; return; }
    var bal = {}, need = {}, names = {}, units = {}, shortAny = false;
    AG.events.slice().sort(function (a, b) { return a.scheduled_date < b.scheduled_date ? -1 : 1; }).forEach(function (ev) {
      ev._short = [];
      ev.items.forEach(function (it) {
        var key = it.input_id ? 'i' + it.input_id : 'n' + it.recommended_name;
        names[key] = it.input_name; units[key] = it.unit;
        if (bal[key] == null) bal[key] = it.matched ? it.available : 0;
        if (!ev.selected) return;
        need[key] = (need[key] || 0) + it.quantity;
        bal[key] -= it.quantity;
        if (bal[key] < 0) { ev._short.push(it.input_name); shortAny = true; }
      });
    });
    var months = [];
    AG.events.slice().sort(function (a, b) { return a.scheduled_date < b.scheduled_date ? -1 : 1; }).forEach(function (ev) {
      var p = ev.scheduled_date.split('-'), key = p[0] + p[1], g = months.filter(function (m) { return m.key === key; })[0];
      if (!g) { g = { key: key, l: MONTHS_L[+p[1] - 1] + ' de ' + p[0], items: [] }; months.push(g); }
      g.items.push(ev);
    });
    list.innerHTML = months.map(function (m) {
      return '<div class="so-month"><span class="so-ml">' + esc(m.l) + '</span>' + m.items.map(function (ev) {
        var p = ev.scheduled_date.split('-');
        var items = ev.items.map(function (it) { return esc(it.input_name) + ' · <strong>' + fmt(it.quantity, it.quantity >= 100 ? 0 : 2) + ' ' + esc(it.unit) + '</strong>' + (it.matched ? '' : ' <span class="so-small so-muted">(novo no catálogo)</span>'); }).join('<br>');
        return '<div class="so-agc' + (ev.selected ? '' : ' is-off') + '"><span class="dt-chk"><input type="checkbox" class="dt-check" aria-label="Incluir ' + esc(ev.operation) + '" data-ag-on="' + ev.index + '"' + (ev.selected ? ' checked' : '') + '></span>' +
          '<span class="so-day"><strong>' + p[2] + '</strong><span>' + MONTHS[+p[1] - 1] + '</span></span><div class="so-minw so-grow1" style="display:flex;flex-direction:column;gap:4px"><strong>' + esc(ev.operation) + '</strong><span class="so-small so-muted">' + esc(ev.purpose || ev.when_label || '') + '</span><span class="so-small">' + items + '</span>' +
          (ev.selected && ev._short.length ? '<span><span class="so-badge so-badge-sm" style="background:#FFF6E5;color:#8A5A00">Falta no estoque: ' + esc(ev._short.join(', ')) + '</span></span>' : '') + '</div>' +
          '<input class="so-agdate" type="date" aria-label="Data de ' + esc(ev.operation) + '" value="' + ev.scheduled_date + '" data-ag-date="' + ev.index + '"></div>';
      }).join('') + '</div>';
    }).join('');
    stockBox.innerHTML = Object.keys(need).map(function (k) {
      var have = Math.max(0, (bal[k] || 0) + need[k]), miss = Math.max(0, need[k] - have), u = units[k] || '';
      var pctv = need[k] ? Math.min(100, have / need[k] * 100) : 100;
      return '<div class="so-stk"><div class="so-row-w" style="justify-content:space-between;flex-wrap:nowrap"><strong class="so-small">' + esc(names[k]) + '</strong><span class="so-small" style="font-weight:700;color:' + (miss > 0 ? '#8A5A00' : '#1F7A3A') + '">' + (miss > 0 ? 'falta ' + fmt(miss, miss >= 100 ? 0 : 2) + ' ' + esc(u) : 'suficiente') + '</span></div><div class="so-sbar" aria-hidden="true"><i style="width:' + pctv + '%;background:' + (miss > 0 ? '#D18A00' : '#446A36') + '"></i></div><span class="so-small so-muted">Precisa ' + fmt(need[k], need[k] >= 100 ? 0 : 2) + ' ' + esc(u) + ' · tem ' + fmt(have, have >= 100 ? 0 : 2) + ' ' + esc(u) + '</span></div>';
    }).join('') || '<p class="so-small so-muted">Nenhuma aplicação marcada.</p>';
    var n = AG.events.filter(function (e) { return e.selected; }).length;
    var first = months[0], last = months[months.length - 1];
    $('[data-ag-pills]', agForm).innerHTML = '<span class="so-pill">' + n + ' de ' + AG.events.length + ' aplicações</span>' + (first ? '<span class="so-pill">' + esc(first.l.split(' de ')[0] + (months.length > 1 ? ' a ' + last.l.split(' de ')[0].toLowerCase() : '')) + '</span>' : '') + (shortAny ? '<span class="so-pill" style="background:#FFF6E5;color:#8A5A00">Falta produto no estoque</span>' : '');
    var sub = $('[data-ag-submit]', agForm); sub.disabled = !n; sub.textContent = n ? 'Agendar ' + n + (n > 1 ? ' aplicações' : ' aplicação') : 'Agendar';
  }
  function openAgenda(det, fromFicha) {
    if (!agForm) return;
    agForm.action = '/analise-solo/' + det.latest.id + '/agendar';
    $('[data-ag-return]', agForm).value = fromFicha ? 'ficha' : 'solo';
    $('[data-ag-title]', agForm).textContent = 'Colocar na agenda · ' + det.name;
    $('[data-ag-list]', agForm).innerHTML = '<div class="so-skel"></div><div class="so-skel" style="width:80%"></div><div class="so-skel" style="width:60%"></div>';
    $('[data-ag-stock]', agForm).innerHTML = ''; $('[data-ag-pills]', agForm).innerHTML = ''; $('[data-ag-submit]', agForm).disabled = true;
    openLayer('agenda');
    fetch('/analise-solo/' + det.latest.id + '/agendar', { credentials: 'same-origin', headers: { Accept: 'application/json' } })
      .then(function (r) { return r.json(); })
      .then(function (data) {
        if (!data || !data.ok) { $('[data-ag-list]', agForm).innerHTML = '<div class="so-box so-box-warn">' + esc((data && data.error) || 'Não foi possível montar o rascunho.') + '</div>'; return; }
        AG = { events: (data.events || []).map(function (e) { return Object.assign({}, e, { selected: true }); }) };
        agRender();
      })
      .catch(function () { $('[data-ag-list]', agForm).innerHTML = '<div class="so-box so-box-warn">Sem conexão para montar o rascunho. Tente de novo.</div>'; });
  }
  if (agForm) {
    agForm.addEventListener('change', function (ev) {
      if (!AG) return;
      var on = ev.target.closest('[data-ag-on]'), dt = ev.target.closest('[data-ag-date]');
      if (on) { AG.events.forEach(function (e) { if (String(e.index) === on.getAttribute('data-ag-on')) e.selected = on.checked; }); agRender(); }
      if (dt && dt.value) { AG.events.forEach(function (e) { if (String(e.index) === dt.getAttribute('data-ag-date')) e.scheduled_date = dt.value; }); agRender(); }
    });
    agForm.addEventListener('submit', function (ev) {
      if (!AG) { ev.preventDefault(); return; }
      $('[data-ag-json]', agForm).value = JSON.stringify(AG.events.map(function (e) {
        return { selected: e.selected, scheduled_date: e.scheduled_date, method: e.method, operation: e.operation, purpose: e.purpose,
          items: e.items.map(function (it) { return { input_id: it.matched ? it.input_id : 'auto', recommended_name: it.recommended_name, input_name: it.input_name, unit: it.unit, quantity: it.quantity }; }) };
      }));
      var b = $('[data-ag-submit]', agForm); setTimeout(function () { b.disabled = true; b.textContent = 'Agendando…'; }, 0);
    });
  }

  /* ---------------- bridge para importação inteligente de laudos ---------------- */
  function hasFormValues() {
    if (!form || !F) return false;
    return $$('[data-f-num]', form).some(function (i) { return (i.value || '').trim() !== ''; });
  }
  function applyImportedSampleToForm(sample, opts) {
    if (!form || !canWrite) return false;
    var alreadyOpen = !$('[data-so-layer="novo"]').hidden;
    if (alreadyOpen && hasFormValues() && !(opts && opts.confirmedOverwrite)) {
      return 'needs_overwrite_confirm';
    }
    if (!alreadyOpen) {
      openForm({ plotId: sample.plot_id || (current ? current.id : null), from: 'page' });
    }
    if (sample.plot_id) {
      F.plots = new Set([+sample.plot_id]);
    }
    var dateVal = sample.collection_date || sample.analysis_date || sample.effective_date || D.today || '';
    if (dateVal) setDate(dateVal);
    var dFrom = sample.depth_from != null ? +sample.depth_from : 0;
    var dTo = sample.depth_to != null ? +sample.depth_to : 20;
    setDepth(dFrom >= 15 ? '20-40' : '0-20');
    $('[data-f-dfrom]', form).value = String(dFrom);
    $('[data-f-dto]', form).value = String(dTo);
    var labName = (sample.laboratory || '').trim();
    if (labName) {
      var labs = $$('[data-f-lab]', form).map(function (b) { return b.getAttribute('data-f-lab'); }).filter(Boolean);
      if (labs.indexOf(labName) >= 0) setLab(labName, false);
      else setLab(labName, true);
    }
    var units = sample.units || {}, methods = sample.methods || {}, values = sample.values || {}, fmeta = sample.field_meta || {};
    var hasExtra = false;
    Object.keys(units).forEach(function (k) {
      var s = form.querySelector('[data-f-unit="' + k + '"]');
      if (s && units[k]) {
        s.value = units[k];
        var l = form.querySelector('[data-f-unit-l="' + k + '"]');
        if (l) l.textContent = s.value;
      }
    });
    Object.keys(methods).forEach(function (k) {
      var s = form.querySelector('[data-f-method="' + k + '"]');
      if (s && methods[k]) s.value = methods[k];
    });
    $$('[data-f-num]', form).forEach(function (i) { i.value = ''; });
    $$('[data-f-fc]', form).forEach(function (fc) { fc.classList.remove('soi-fc-warn', 'soi-fc-err'); var note = fc.querySelector('[data-soi-fc-note]'); if (note) note.remove(); });
    Object.keys(values).forEach(function (k) {
      var v = values[k];
      if (v == null || v === '') return;
      var i = form.querySelector('[data-f-num="' + k + '"]');
      if (!i) return;
      var n = parseFloat(String(v).replace(',', '.'));
      if (!isNaN(n)) i.value = fmt(n, 2);
      if (i.closest('[data-f-box="micro"]')) hasExtra = true;
      var fc = i.closest('[data-f-fc]');
      var meta = fmeta[k];
      if (fc && meta && (meta.alert_level === 'warn' || meta.alert_level === 'error')) {
        fc.classList.add(meta.alert_level === 'error' ? 'soi-fc-err' : 'soi-fc-warn');
        var msg = (meta.messages && meta.messages[0]) || (meta.alert_level === 'error' ? 'Conferir este número com o laudo.' : 'Valor convertido ou calculado — confira.');
        var sp = document.createElement('span');
        sp.className = 'soi-fc-note';
        sp.setAttribute('data-soi-fc-note', '');
        sp.textContent = msg;
        fc.appendChild(sp);
      }
    });
    if (hasExtra) {
      var mbox = $('[data-f-box="micro"]', form), mtog = $('[data-f-toggle="micro"]', form);
      if (mbox) mbox.hidden = false;
      if (mtog) mtog.setAttribute('aria-expanded', 'true');
    }
    if (sample.observations) $('[data-f-notes]', form).value = sample.observations;
    var srcIds = sample.source_import_ids || [];
    var srcInp = $('[data-f-src-import]', form); if (srcInp) srcInp.value = srcIds.length ? String(srcIds[0]) : '';
    var texInp = $('[data-f-texclass]', form); if (texInp) texInp.value = sample.textural_class || '';
    var codeInp = $('[data-f-samplecode]', form); if (codeInp) codeInp.value = sample.sample_code || '';
    var ldInp = $('[data-f-ldjson]', form); if (ldInp) ldInp.value = sample.below_detection_limits && Object.keys(sample.below_detection_limits).length ? JSON.stringify(sample.below_detection_limits) : '';
    if (sample.source_filenames && sample.source_filenames.length) {
      var drop = $('[data-f-drop]', form);
      if (drop) {
        drop.classList.add('is-on');
        $('[data-f-drop-t]', form).textContent = sample.source_filenames[0];
        $('[data-f-drop-s]', form).textContent = 'Importado automaticamente · será anexado ao salvar';
      }
    }
    F.step = (F.plots.size && F.date && (F.lab || '').trim()) ? 2 : 1;
    renderPlots(); renderFields(); renderStep();
    toast('Campos preenchidos pelo laudo. Confira os números antes de salvar.');
    return true;
  }
  window.__soilPageBridge = {
    openLayer: openLayer,
    closeLayer: closeLayer,
    openForm: openForm,
    toast: toast,
    hasFormValues: hasFormValues,
    applyImportedSampleToForm: applyImportedSampleToForm,
    getCurrentPlotId: function () { return current ? current.id : null; }
  };

  /* ---------------- botões do cabeçalho e estado inicial ---------------- */
  $$('[data-so-open]').forEach(function (b) {
    b.addEventListener('click', function () {
      var k = b.getAttribute('data-so-open');
      closeMenus();
      if (k === 'guide') openLayer('guide');
      else if (k === 'novo') openForm({ plotId: current ? current.id : null, from: 'page' });
      else if (k === 'importar' && window.__soilImportOpen) window.__soilImportOpen();
    });
  });
  $$('[data-so-upgrade]').forEach(function (b) {
    b.addEventListener('click', function () { window.location.href = b.getAttribute('data-so-upgrade'); });
  });
  window.addEventListener('resize', lockScroll);
  applyFilters(); applyLaudos();
  var O = D.open || {};
  if (O.plot) selectPlot(O.plot, { quiet: true });
  if (O.ficha && O.plot) openFicha(O.plot);
  if (O.edit && O.plot && details[String(O.plot)] && details[String(O.plot)].edit && details[String(O.plot)].edit.id === O.edit) openForm({ plotId: O.plot, edit: details[String(O.plot)].edit });
  else if (O.novo) openForm({ plotId: O.plot, from: 'page' });
  if (O.agendar && O.plot && details[String(O.plot)] && details[String(O.plot)].hasLaudo) openAgenda(details[String(O.plot)], false);
  syncUrl();
})();
