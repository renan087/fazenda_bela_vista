/* Equipe e diárias (/equipe). Estado vem de #eq-state e de /equipe/dados; ações em JSON com CSRF.
   Nada é gravado sem conferir: apontamento, vale e acerto passam por uma prévia antes de confirmar. */
(function () {
  'use strict';
  var root = document.querySelector('[data-eq-page]');
  var stateEl = document.getElementById('eq-state');
  if (!root || !stateEl) return;
  var S = JSON.parse(stateEl.textContent);
  var csrf = root.dataset.csrf;
  var body = root.querySelector('[data-eq-body]');
  var drawer = root.querySelector('[data-eq-drawer]');
  var dTitle = root.querySelector('[data-eq-drawer-title]');
  var dBody = root.querySelector('[data-eq-drawer-body]');
  var dFoot = root.querySelector('[data-eq-drawer-foot]');
  var toastEl = root.querySelector('[data-eq-toast]');
  var params = new URLSearchParams(location.search);
  var ui = { tab: params.get('aba') || 'dias', q: '', filter: 'ativos', kind: 'todos', person: null, settlement: null, service: null };
  var lastFocus = null;
  /* o tojson ordena as chaves: a ordem de exibição fica aqui */
  var ORDER = {
    methods: ['igual', 'area', 'horas', 'producao', 'manual'],
    kinds: ['diaria', 'meia', 'hora', 'producao', 'empreita', 'fixo'],
    worker_kinds: ['diarista', 'fixo', 'producao', 'empreiteiro'],
    service_units: ['diaria', 'hora', 'producao', 'empreita'],
    criteria: ['uteis', 'd22', 'd30', 'horas', 'custom']
  };

  /* ---------- utilidades ---------- */
  function esc(v) { return String(v == null ? '' : v).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function brl(v) {
    if (v == null) return '—';
    var n = Math.round(Number(v) * 100) / 100, neg = n < 0, t = Math.abs(n).toFixed(2).split('.');
    t[0] = t[0].replace(/\B(?=(\d{3})+(?!\d))/g, '.');
    return (neg ? '−' : '') + 'R$ ' + t[0] + ',' + t[1];
  }
  function dec(v, d) { var t = Number(v || 0).toFixed(d == null ? 2 : d).split('.'); t[0] = t[0].replace(/\B(?=(\d{3})+(?!\d))/g, '.'); return t.length > 1 ? t[0] + ',' + t[1] : t[0]; }
  function qty(v) { var n = Number(v || 0); return Number.isInteger(n) ? String(n) : dec(n, n * 10 % 1 ? 2 : 1); }
  /* máscara numérica: 100 → 1,00 */
  function maskMoney(el) {
    el.addEventListener('input', function () {
      var d = el.value.replace(/\D/g, '').replace(/^0+(?=\d)/, '');
      if (!d) { el.value = ''; return; }
      while (d.length < 3) d = '0' + d;
      el.value = dec(Number(d.slice(0, -2) + '.' + d.slice(-2)));
    });
  }
  function digits(v) { return String(v || '').replace(/\D/g, ''); }
  function fmtCpf(v) {
    var d = digits(v).slice(0, 11);
    return d.replace(/^(\d{3})(\d)/, '$1.$2').replace(/^(\d{3})\.(\d{3})(\d)/, '$1.$2.$3').replace(/\.(\d{3})(\d{1,2})$/, '.$1-$2');
  }
  function fmtPhone(v) {
    var d = digits(v).slice(0, 11);
    if (d.length <= 2) return d.length ? '(' + d : '';
    var rest = d.slice(2), cut = d.length === 11 ? 5 : 4;
    return '(' + d.slice(0, 2) + ') ' + (rest.length > cut ? rest.slice(0, cut) + '-' + rest.slice(cut) : rest);
  }
  function cpfOk(v) {
    var d = digits(v);
    if (d.length !== 11 || /^(\d)\1{10}$/.test(d)) return false;
    for (var pos = 9; pos < 11; pos++) {
      var t = 0;
      for (var i = 0; i < pos; i++) t += Number(d[i]) * (pos + 1 - i);
      var r = (t * 10) % 11;
      if ((r === 10 ? 0 : r) !== Number(d[pos])) return false;
    }
    return true;
  }
  function maskWith(el, fmt) { if (!el) return; el.value = fmt(el.value); el.addEventListener('input', function () { el.value = fmt(el.value); }); }
  function parseMoney(s) { if (s == null || s === '') return null; return Number(String(s).replace(/\./g, '').replace(',', '.')); }
  function dmy(iso) { if (!iso) return ''; var p = iso.split('-'); return p[2] + '/' + p[1] + '/' + p[0]; }
  var WD = ['domingo', 'segunda', 'terça', 'quarta', 'quinta', 'sexta', 'sábado'];
  function dayLabel(iso) {
    if (iso === S.today) return 'Hoje, ' + dmy(iso).slice(0, 5);
    var d = new Date(iso + 'T12:00:00');
    return WD[d.getDay()].replace(/^./, function (c) { return c.toUpperCase(); }) + ', ' + dmy(iso).slice(0, 5);
  }
  function addDays(iso, n) { var d = new Date(iso + 'T12:00:00'); d.setDate(d.getDate() + n); return d.toISOString().slice(0, 10); }
  function byId(list, id) { for (var i = 0; i < list.length; i++) if (list[i].id === id) return list[i]; return null; }
  function workerName(id) { var w = byId(S.workers, id); return w ? w.display_name : ''; }
  function plural(n, one, many) { return n + ' ' + (n === 1 ? one : many); }
  function toast(msg) { toastEl.textContent = msg; toastEl.hidden = false; clearTimeout(toast.t); toast.t = setTimeout(function () { toastEl.hidden = true; }, 3200); }

  function api(url, payload) {
    return fetch(url, {
      method: 'POST', credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': csrf, 'Accept': 'application/json' },
      body: JSON.stringify(payload || {})
    }).then(function (r) {
      return r.json().catch(function () { return { ok: false, error: 'Não foi possível concluir. Atualize a página e tente de novo.' }; })
        .then(function (data) { data.status = r.status; return data; });
    }).catch(function () { return { ok: false, error: 'Sem conexão. Confira a internet e tente de novo.' }; });
  }
  function reload(day) {
    return fetch('/equipe/dados' + (day ? '?dia=' + encodeURIComponent(day) : ''), { credentials: 'same-origin', headers: { Accept: 'application/json' } })
      .then(function (r) { return r.json(); })
      .then(function (data) { if (data && data.farm) { S = data; render(); } });
  }

  /* ---------- resumo ---------- */
  function renderSummary() {
    var s = S.summary, el = root.querySelector('[data-eq-summary]');
    var k = [];
    k.push(['Trabalhando hoje', s.today_people == null ? '—' : plural(s.today_people, 'pessoa', 'pessoas'), s.today_people ? 'em ' + dmy(S.today).slice(0, 5) : 'Ninguém registrado ainda', !s.today_people && S.access.write]);
    if (S.access.values) {
      k.push(['Custo da semana', brl(s.week_cost), 'desde ' + dmy(S.week_start).slice(0, 5)]);
      k.push(['A acertar', brl(s.open_total), s.open_since ? 'dias desde ' + dmy(s.open_since).slice(0, 5) : 'Tudo acertado', !!s.open_since]);
    } else {
      k.push(['Dias registrados', String(S.recent_days.length), 'nos últimos 30 dias']);
      k.push(['Equipes', String(S.crews.length), S.crews.length ? S.crews.map(function (c) { return c.name; }).slice(0, 2).join(', ') : 'Nenhuma cadastrada']);
    }
    k.push(['Pessoas ativas', String(s.active_people), plural(S.workers.length - s.active_people, 'inativa', 'inativas')]);
    if (ui.tab === 'empreitas') k = empSummary();
    el.innerHTML = k.map(function (x) {
      return '<div class="eq-kpi"><div class="eq-kpi-label">' + esc(x[0]) + '</div><div class="eq-kpi-value eq-num">' + esc(x[1]) +
        '</div><div class="eq-kpi-note' + (x[3] ? ' is-warn' : '') + '">' + esc(x[2]) + '</div></div>';
    }).join('');
  }

  /* ---------- abas ---------- */
  function renderTabs() {
    root.querySelectorAll('[data-eq-tabs] button').forEach(function (b) { b.setAttribute('aria-selected', b.dataset.tab === ui.tab ? 'true' : 'false'); });
  }

  function listCard(title, head, rows, empty) {
    return '<section class="eq-card"><div class="eq-list-head"><h2>' + esc(title) + '</h2>' + (head || '') + '</div>' +
      (rows.length ? rows.join('') : '<div class="eq-empty"><p>' + esc(empty) + '</p></div>') + '</section>';
  }

  function tabDias() {
    var rows = S.day_entries.map(function (e) {
      var end = S.access.values ? '<div class="eq-row-end eq-num">' + brl(e.amount) + '</div>' : '';
      var cancel = S.access.write && e.status === 'apontado' ? '<button type="button" class="eq-link is-danger" data-cancel-entry="' + e.id + '">Cancelar</button>' : (e.status === 'acertado' ? '<span class="eq-pill is-ok">Acertado</span>' : '');
      var comb = e.kind === 'combinado';
      var how = comb ? '' : S.kinds[e.kind] + (e.kind === 'hora' || e.kind === 'producao' ? ' · ' + qty(e.quantity) + ' ' + (e.unit_label || '') : '');
      var tag = comb ? ' <span class="eq-pill is-warn">Combinado</span>' : '';
      return '<div class="eq-row"><div class="min-w-0"><div class="eq-row-title">' + esc(e.name) + tag + '</div><div class="eq-row-sub">' + [e.service, how, e.plots.join(', ')].filter(Boolean).map(esc).join(' · ') + '</div></div>' +
        '<div style="display:flex;align-items:center;gap:.75rem">' + end + cancel + '</div></div>';
    });
    var head = '<button type="button" class="eq-icon-btn" data-day-step="-1" aria-label="Dia anterior"><svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true"><path d="m15 6-6 6 6 6"/></svg></button>' +
      '<input type="date" class="eq-in is-sm" style="width:auto" value="' + esc(S.day) + '" max="' + esc(S.today) + '" data-day-pick aria-label="Escolher o dia">' +
      '<button type="button" class="eq-icon-btn" data-day-step="1" aria-label="Próximo dia"' + (S.day >= S.today ? ' disabled' : '') + '><svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true"><path d="m9 6 6 6-6 6"/></svg></button>';
    var total = S.day_entries.reduce(function (a, e) { return a + (e.amount || 0); }, 0);
    var empty = S.access.write ? 'Ninguém registrado neste dia. Use “Registrar trabalho” para marcar quem trabalhou.' : 'Ninguém registrado neste dia.';
    var main = listCard(dayLabel(S.day) + (S.day_entries.length ? ' · ' + plural(S.day_entries.length, 'lançamento', 'lançamentos') + (S.access.values ? ' · ' + brl(total) : '') : ''), head, rows, empty);
    var recent = S.recent_days.map(function (d) {
      return '<div class="eq-row is-click' + (d.date === S.day ? ' is-on' : '') + '" data-goto-day="' + d.date + '" tabindex="0" role="button"><div class="min-w-0"><div class="eq-row-title">' + esc(dayLabel(d.date)) + '</div><div class="eq-row-sub">' + plural(d.people, 'lançamento', 'lançamentos') + '</div></div>' +
        (S.access.values ? '<div class="eq-row-end eq-num">' + brl(d.total) + '</div>' : '') + '</div>';
    });
    var side = '<aside class="eq-card eq-side"><h3>Últimos 30 dias</h3>' + (recent.length ? '<div style="margin:0 -1.125rem">' + recent.join('') + '</div>' : '<p class="eq-muted">Os dias registrados aparecem aqui.</p>') + '</aside>';
    return main + side;
  }

  function filteredWorkers(anyKind) {
    var q = ui.q.trim().toLowerCase();
    return S.workers.filter(function (w) {
      if (!anyKind && ui.kind !== 'todos' && w.kind !== ui.kind) return false;
      if (ui.filter === 'ativos' && !w.is_active) return false;
      if (ui.filter === 'inativos' && w.is_active) return false;
      return !q || (w.display_name + ' ' + (w.crew || '') + ' ' + (w.role_title || '')).toLowerCase().indexOf(q) >= 0;
    });
  }

  function tabPessoas() {
    var list = filteredWorkers(), base = filteredWorkers(true), counts = { todos: base.length };
    base.forEach(function (w) { counts[w.kind] = (counts[w.kind] || 0) + 1; });
    var KINDS_PL = { todos: 'Todos', fixo: 'Fixos', diarista: 'Diaristas', producao: 'Por produção', empreiteiro: 'Empreiteiros' };
    var head = '<input type="search" class="eq-search eq-psearch" placeholder="Buscar pessoa ou equipe" value="' + esc(ui.q) + '" data-search aria-label="Buscar pessoa ou equipe">' +
      '<div class="eq-pfil"><div class="eq-kinds" role="group" aria-label="Tipo de pessoa">' + ['todos', 'fixo', 'diarista', 'producao', 'empreiteiro'].map(function (k) {
        return '<button type="button" class="eq-kchip" aria-pressed="' + (ui.kind === k) + '" data-kind-filter="' + k + '">' + KINDS_PL[k] + ' <span>' + (counts[k] || 0) + '</span></button>';
      }).join('') + '</div>' +
      '<select class="eq-pstatus" data-status aria-label="Situação">' + options([['ativos', 'Só ativos'], ['inativos', 'Só inativos'], ['todos', 'Ativos e inativos']], ui.filter) + '</select></div>';
    var rows = list.map(function (w) {
      var end = S.access.values ? (w.debt > 0 ? '<span class="eq-pill is-err">Deve ' + brl(w.debt) + '</span>' : '<div class="eq-row-end eq-num">' + brl(w.to_receive) + '</div>') : (w.is_active ? '' : '<span class="eq-pill">Inativo</span>');
      var sub = [S.worker_kinds[w.kind], w.crew, w.last_day ? 'último dia ' + dmy(w.last_day).slice(0, 5) : 'sem trabalho registrado'].filter(Boolean).join(' · ');
      return '<div class="eq-row is-click' + (ui.person === w.id ? ' is-on' : '') + '" data-person="' + w.id + '" tabindex="0" role="button"><div class="min-w-0"><div class="eq-row-title">' + esc(w.display_name) + '</div><div class="eq-row-sub">' + esc(sub) + '</div></div>' + end + '</div>';
    });
    var empty = S.workers.length ? 'Ninguém encontrado com esse filtro.' : 'Cadastre a primeira pessoa. Só o nome é obrigatório.';
    if (!list.length && ui.kind !== 'todos' && base.length) rows = ['<div class="eq-empty"><p>Ninguém ' + (KINDS_PL[ui.kind] === 'Por produção' ? 'por produção' : 'do tipo ' + KINDS_PL[ui.kind].toLowerCase()) + ' com esse filtro.</p><button type="button" class="sf-btn sf-btn-secondary" data-kind-filter="todos">Ver todos</button></div>'];
    return listCard(plural(list.length, 'pessoa', 'pessoas'), head, rows, empty) + personSide();
  }

  var SV = function (d) { return '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + d + '</svg>'; };
  var ICONS = {
    dots: '<svg viewBox="0 0 24 24" width="20" height="20" fill="currentColor" aria-hidden="true"><circle cx="5" cy="12" r="1.8"/><circle cx="12" cy="12" r="1.8"/><circle cx="19" cy="12" r="1.8"/></svg>',
    edit: SV('<path d="M4 20h4L19 9a2.8 2.8 0 0 0-4-4L4 16z"/><path d="m13.5 6.5 4 4"/>'),
    cash: SV('<rect x="3" y="6" width="18" height="12" rx="2.5"/><circle cx="12" cy="12" r="2.4"/>'),
    pause: SV('<circle cx="12" cy="12" r="9"/><path d="M10 9v6M14 9v6"/>'),
    play: SV('<circle cx="12" cy="12" r="9"/><path d="m10 8.5 5 3.5-5 3.5z"/>'),
    trash: SV('<path d="M4 7h16M10 11v6M14 11v6M6 7l1 13h10l1-13M9 7V4h6v3"/>'),
    info: '<svg class="eq-pm-info" viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" aria-hidden="true"><circle cx="12" cy="12" r="9"/><path d="M12 11v5M12 8v.01"/></svg>',
    copy: '<svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="9" y="9" width="11" height="11" rx="2.5"/><path d="M5 15V6a2 2 0 0 1 2-2h8"/></svg>',
    coin: '<svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><circle cx="12" cy="12" r="8.5"/><path d="M14.6 9.3c-.4-.9-1.4-1.4-2.6-1.4-1.5 0-2.6.8-2.6 1.9 0 2.6 5.4 1.4 5.4 4.2 0 1.1-1.2 2-2.8 2-1.3 0-2.4-.6-2.8-1.6M12 6.4v1.5M12 16.6v1.4"/></svg>',
    check: '<svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m5 12 5 5 9-10"/></svg>'
  };
  function personSide() {
    var w = ui.person && byId(S.workers, ui.person);
    if (!w) return '<aside class="eq-card eq-side"><h3>Pessoa</h3><p class="eq-muted">Escolha alguém na lista para ver o saldo, os dados e as ações.</p></aside>';
    var menu = '';
    if (S.access.write || (S.access.advances && w.is_active)) {
      var it = function (attr, icon, label, extra) { return '<button type="button" role="menuitem" class="eq-pm-item' + (extra || '') + '" ' + attr + '>' + ICONS[icon] + '<span>' + label + '</span></button>'; };
      menu = '<details class="eq-pmenu" data-eq-pmenu><summary class="eq-icon-btn eq-pmenu-btn" aria-label="Ações de ' + esc(w.display_name) + '" title="Ações">' + ICONS.dots + '</summary><div class="eq-pmenu-panel" role="menu">';
      if (S.access.write) menu += it('data-edit-person="' + w.id + '"', 'edit', 'Editar');
      if (S.access.advances && w.is_active) menu += it('data-vale-for="' + w.id + '"', 'cash', 'Lançar vale');
      if (S.access.write && w.is_active) menu += it('data-rt-for="' + w.id + '"', 'coin', 'Registrar trabalho');
      if (S.access.write) {
        menu += it('data-toggle-active="' + w.id + '"', w.is_active ? 'pause' : 'play', w.is_active ? 'Inativar' : 'Reativar');
      }
      if (S.access.delete) {
        menu += '<div class="eq-pm-sep" role="separator"></div>';
        menu += w.delete_block
          ? '<div class="eq-pm-del"><button type="button" role="menuitem" class="eq-pm-item is-danger is-off" aria-disabled="true" data-del-why aria-describedby="eq-del-why">' + ICONS.trash + '<span>Excluir</span>' + ICONS.info + '</button>' +
            '<div class="eq-pm-why" id="eq-del-why" role="tooltip"><strong>Não dá para excluir</strong><p>' + esc(w.delete_block) + '</p>' +
            (w.is_active ? '<button type="button" class="eq-pm-why-btn" data-toggle-active="' + w.id + '">' + ICONS.pause + '<span>Inativar ' + esc(w.display_name) + '</span></button>' : '') + '</div></div>'
          : it('data-delete-person="' + w.id + '"', 'trash', 'Excluir', ' is-danger');
      }
      menu += '</div></details>';
    }
    var h = '<aside class="eq-card eq-side"><div class="eq-side-head"><div class="eq-side-title"><h3>' + esc(w.display_name) + '</h3><div class="eq-muted">' + esc([S.worker_kinds[w.kind], w.role_title, w.crew].filter(Boolean).join(' · ')) + (w.is_active ? '' : ' <span class="eq-pill">Inativo</span>') + '</div></div>' + menu + '</div>';
    if (S.access.values) {
      h += '<div><div class="eq-kv"><span>Trabalhado a acertar</span><strong class="eq-num">' + brl(w.worked_open) + '</strong></div>' +
        '<div class="eq-kv"><span>Vales em aberto</span><strong class="eq-num">' + brl(w.advances_open) + '</strong></div>' +
        '<div class="eq-kv"><span>' + (w.debt > 0 ? 'Fica devendo' : 'A receber') + '</span><strong class="eq-num' + (w.debt > 0 ? ' eq-neg' : '') + '">' + brl(w.debt > 0 ? w.debt : w.to_receive) + '</strong></div>' +
        (w.kind === 'fixo' ? '<div class="eq-kv"><span>Salário</span><strong class="eq-num">' + brl(w.monthly_salary) + '</strong></div>' : '') + '</div>';
    }
    if (S.access.personal) {
      h += '<div>' + [['CPF', w.cpf ? fmtCpf(w.cpf) : ''], ['Telefone', w.phone ? fmtPhone(w.phone) : ''], ['E-mail', w.email], ['Pix', w.pix_key]].map(function (r) {
        return '<div class="eq-kv eq-kv-copy"><span>' + r[0] + '</span><strong title="' + esc(r[1] || '') + '">' + esc(r[1] || '—') + '</strong>' +
          (r[1] ? '<button type="button" class="eq-copy" data-copy="' + esc(r[1]) + '" data-copy-label="' + r[0] + '" aria-label="Copiar ' + r[0] + '" title="Copiar">' + ICONS.copy + '</button>' : '<span class="eq-copy-gap"></span>') + '</div>';
      }).join('') + '</div>';
    }
    return h + '</aside>';
  }

  function tabServicos() {
    var rows = S.services.map(function (s) {
      var unit = S.service_units[s.unit] + (s.unit_label ? ' · por ' + s.unit_label : '');
      return '<div class="eq-row"><div class="min-w-0"><div class="eq-row-title">' + esc(s.name) + '</div><div class="eq-row-sub">' + esc(unit) + '</div></div>' +
        (S.access.write ? '<button type="button" class="eq-link" data-edit-service="' + s.id + '">Editar</button>' : '') + '</div>';
    });
    return listCard('Serviços', '', rows, 'Cadastre os serviços que a equipe faz: roçagem, capina, colheita...');
  }

  function currentRates(serviceId) {
    return (S.rates || []).filter(function (r) { return r.service_id === serviceId && !r.valid_until; });
  }

  function tabValores() {
    var fixSel = isFixSel();
    var rows = S.services.map(function (s) {
      var cur = currentRates(s.id);
      var general = cur.filter(function (r) { return !r.worker_id && !r.plot_id; })[0];
      var special = cur.length - (general ? 1 : 0);
      var unitTxt = { diaria: 'por dia', hora: 'por hora', producao: 'por ' + (s.unit_label || 'unidade') }[general ? general.unit : 'diaria'];
      return '<div class="eq-row is-click' + (!fixSel && ui.service === s.id ? ' is-on' : '') + '" data-service="' + s.id + '" tabindex="0" role="button"><div class="min-w-0"><div class="eq-row-title">' + esc(s.name) + '</div><div class="eq-row-sub">' +
        esc(general ? 'desde ' + dmy(general.valid_from) + (special ? ' · ' + plural(special, 'valor especial', 'valores especiais') : '') : 'Sem valor: o trabalho registrado fica com custo zero') + '</div></div>' +
        '<div class="eq-row-end eq-num">' + (general ? brl(general.amount) + ' <span class="eq-muted">' + esc(unitTxt) + '</span>' : '<span class="eq-pill is-warn">Definir</span>') + '</div></div>';
    });
    if (S.fixed_rule) {
      var P = fxPeople(), cur = fxCur();
      var fixRow = '<div class="eq-row is-click' + (fixSel ? ' is-on' : '') + '" data-fx-open tabindex="0" role="button"><div class="min-w-0"><div class="eq-row-title">Custo do dia dos fixos</div><div class="eq-row-sub">' +
        esc(fxTitle(cur) + ' · ' + (P.all.length ? 'vale para ' + plural(P.all.length, 'fixo', 'fixos') : 'nenhum fixo ainda')) + '</div></div>' +
        '<div class="eq-row-end eq-num">' + fxRangeTxt(fxRange(cur, P.paid)) + ' <span class="eq-muted">por dia</span><div class="eq-muted">conforme o salário</div></div></div>';
      rows = ['<div class="eq-group">Regra do salário dos fixos</div>', fixRow].concat(rows.length ? ['<div class="eq-group">Diaristas e produção</div>'].concat(rows) : []);
    }
    return listCard('Serviços e valores', '', rows, 'Cadastre os serviços para definir quanto se paga por cada um.') + (fixSel ? fixosSide() : valoresSide());
  }

  /* custo do dia dos fixos: a regra numa frase (Trocar abre as formas), um total e a lista curta de quem é fixo */
  var FX = {
    uteis: ['Dias úteis do mês', function (f) { return monthName() + ' tem ' + f.business_days + ' dias úteis. Recomendado.'; }],
    d22: ['22 dias', function () { return 'O mesmo número todo mês.'; }],
    d30: ['30 dias', function () { return 'Conta também sábado e domingo.'; }],
    horas: ['Por hora', function () { return 'Salário ÷ horas no mês, vezes 8 horas.'; }],
    custom: ['Outro número de dias', function () { return 'Você escolhe por quantos dias dividir.'; }]
  };
  var FX_LIM = { custom: [1, 31], horas: [100, 300] };
  function isFixSel() { return !!S.fixed_rule && (ui.service === 'fixos' || ui.service == null); }
  function monthName() { return new Date(S.today + 'T12:00:00').toLocaleDateString('pt-BR', { month: 'long' }).replace(/^./, function (c) { return c.toUpperCase(); }); }
  function fxPeople() {
    var all = S.workers.filter(function (w) { return w.is_active && w.kind === 'fixo'; });
    return { all: all, paid: all.filter(function (w) { return w.monthly_salary > 0; }), missing: all.filter(function (w) { return !(w.monthly_salary > 0); }) };
  }
  function fxN(c) { return Number(c.n) || (c.k === 'horas' ? 220 : 26); }
  function fxPerUnit(c, sal) {  // mesmo cálculo de fixed_cost.day_cost
    if (c.k === 'horas') return sal / fxN(c);
    return sal / ({ uteis: S.fixed_rule.business_days, d22: 22, d30: 30 }[c.k] || fxN(c));
  }
  function fxDay(c, sal) { return c.k === 'horas' ? fxPerUnit(c, sal) * 8 : fxPerUnit(c, sal); }
  function fxTitle(c) {
    return { uteis: 'Salário ÷ ' + S.fixed_rule.business_days + ' dias úteis', d22: 'Salário ÷ 22 dias', d30: 'Salário ÷ 30 dias',
      horas: 'Salário ÷ ' + fxN(c) + ' h × 8 h', custom: 'Salário ÷ ' + fxN(c) + ' dias' }[c.k];
  }
  function fxCur() { var f = S.fixed_rule; return { k: f.criterion, n: f.divisor }; }
  function fxPick() { return ui.fxPick || fxCur(); }
  function fxEditN(p) { return !!ui.fxPick && !!FX_LIM[p.k]; }
  function fxBad() { var p = ui.fxPick, l = p && FX_LIM[p.k], n = p && Number(p.n); return !!l && !(n >= l[0] && n <= l[1]); }
  function fxChanged() { var c = fxCur(), p = fxPick(); return p.k !== c.k || (!!FX_LIM[p.k] && fxN(p) !== fxN(c)); }
  function fxRange(c, paid) {
    if (!paid.length) return null;
    var sals = paid.map(function (w) { return w.monthly_salary; });
    return [fxDay(c, Math.min.apply(null, sals)), fxDay(c, Math.max.apply(null, sals))];
  }
  function fxRangeTxt(r) { return !r ? '—' : (Math.abs(r[0] - r[1]) < 0.005 ? brl(r[0]) : brl(r[0]) + ' a ' + brl(r[1]).replace('R$ ', '')); }
  function fxCalc() { return fxBad() ? fxCur() : fxPick(); }  // número fora do limite: os valores seguem a regra de hoje
  function fxTotalsHtml() {
    var P = fxPeople(), pick = fxCalc(), cur = fxCur(), t = 0, tn = 0;
    P.paid.forEach(function (w) { t += fxDay(pick, w.monthly_salary); tn += fxDay(cur, w.monthly_salary); });
    var ch = fxChanged() && Math.abs(t - tn) >= 0.005;
    return '<span>Um dia com todos</span><span>' + (ch ? '<s class="eq-num" aria-label="hoje ' + brl(tn) + '">' + brl(tn) + '</s>' : '') + '<strong class="eq-num">' + (P.paid.length ? brl(t) : '—') + '</strong></span>';
  }
  function fxListHtml() {
    var P = fxPeople(), pick = fxCalc(), q = plain((ui.fxQ || '').trim()), rows;
    var people = q || P.paid.length <= 8;
    if (people) {
      var ws = q ? P.paid.filter(function (w) { return plain(w.display_name).indexOf(q) >= 0; }) : P.paid;
      rows = ws.slice(0, 60).map(function (w) {
        return '<div class="fx-r"><span class="fx-rn">' + esc(w.display_name) + (q ? ' <small>· ' + brl(w.monthly_salary).replace(',00', '') + '</small>' : '') + '</span><span class="fx-rv eq-num">' + brl(fxDay(pick, w.monthly_salary)) + '</span></div>';
      });
    } else {
      var groups = {};
      P.paid.forEach(function (w) { groups[w.monthly_salary] = (groups[w.monthly_salary] || 0) + 1; });
      rows = Object.keys(groups).sort(function (a, b) { return groups[b] - groups[a] || b - a; }).map(function (k) {
        return '<div class="fx-r"><span class="fx-rn">Salário ' + brl(Number(k)).replace(',00', '') + '</span><span class="fx-cnt" aria-label="' + plural(groups[k], 'pessoa', 'pessoas') + '">' + groups[k] + '</span><span class="fx-rv eq-num">' + brl(fxDay(pick, Number(k))) + '</span></div>';
      });
    }
    var head = '<div class="fx-lh"><span>' + (q ? 'Pessoas' : people ? plural(P.paid.length, 'fixo', 'fixos') : 'Salário · pessoas') + '</span><span>' + (pick.k === 'horas' ? 'dia de 8 h' : 'por dia') + (people ? '' : ', cada') + '</span></div>';
    if (!rows.length) return head + '<p class="eq-muted fx-none">' + (q ? 'Nenhum fixo com “' + esc(ui.fxQ.trim()) + '”.' : 'Nenhum fixo com salário cadastrado ainda.') + '</p>';
    return head + rows.join('');
  }
  function fxRuleHtml() {
    var f = S.fixed_rule, p = fxPick(), editing = !!ui.fxPick, lim = FX_LIM[p.k];
    var h = '<div class="fx-rule' + (editing ? ' is-new' : '') + '"><div class="fx-rtop"><div class="fx-rt">' + (editing ? 'Nova forma' : 'Cada fixo custa por dia') +
      '<b data-fx-title>' + esc(fxTitle(p)) + '</b>' +
      (editing && !lim ? '<small>' + esc(FX[p.k][1](f)) + '</small>' : '') + '</div>' +
      '<button type="button" class="sf-btn sf-btn-secondary fx-trocar" data-fx-trocar aria-expanded="false">Trocar</button></div>';
    if (fxEditN(p)) {
      var lbl = p.k === 'horas' ? 'Horas no mês' : 'Dividir por quantos dias';
      h += '<div class="fx-nrow"><span id="fx-nl">' + lbl + '</span><div class="fx-step"><button type="button" data-fx-step="-1" aria-label="Menos">−</button>' +
        '<input class="eq-num" inputmode="numeric" maxlength="3" data-fx-n value="' + (p.n == null ? '' : p.n) + '" aria-labelledby="fx-nl"><button type="button" data-fx-step="1" aria-label="Mais">+</button></div></div>' +
        '<p class="fx-nerr" data-fx-nerr' + (fxBad() ? '' : ' hidden') + '>' + (p.k === 'horas' ? 'Use de 100 a 300 horas.' : 'Use de 1 a 31 dias.') + '</p>';
    }
    return h + '</div>';
  }
  function fxOptsHtml() {
    var f = S.fixed_rule, p = fxPick();
    return '<div class="fx-opts" role="radiogroup" aria-label="Dividir o salário por">' + ORDER.criteria.map(function (k) {
      var on = p.k === k;
      return '<button type="button" class="fx-opt' + (on ? ' is-on' : '') + '" role="radio" aria-checked="' + on + '" data-fx-opt="' + k + '"><span class="fx-radio" aria-hidden="true"></span><span><b>' + esc(FX[k][0]) + '</b><small>' + esc(FX[k][1](f)) + '</small></span></button>';
    }).join('') + '</div>';
  }
  function fixosSide() {
    var f = S.fixed_rule, P = fxPeople(), nx = f.next;
    var nextHtml = !nx ? '' : ui.fxUndo
      ? '<div class="eq-info is-warn fx-next"><span>Desfazer a mudança de <strong>' + dmy(nx.valid_from) + '</strong>? A forma de hoje continua valendo.</span><div class="fx-nact"><button type="button" class="sf-btn sf-btn-secondary" data-fx-undo-no>Manter</button><button type="button" class="sf-btn sf-btn-primary" data-fx-undo-yes>Desfazer</button></div></div>'
      : '<div class="eq-info is-info fx-next"><span><strong>A partir de ' + dmy(nx.valid_from) + ':</strong> ' + esc(fxTitle({ k: nx.criterion, n: nx.divisor })) + '</span><div class="fx-nact"><button type="button" class="fx-lnk" data-fx-next-edit>Alterar</button><button type="button" class="fx-lnk" data-fx-undo>Desfazer</button></div></div>';
    return '<aside class="eq-card eq-side fx-side">' +
      '<div class="fx-head"><h3>Custo do dia dos fixos</h3><button type="button" class="fx-help" data-fx-help aria-label="O que é isso?" aria-expanded="' + !!ui.fxHelp + '">?</button></div>' +
      (ui.fxHelp ? '<p class="fx-tip">Não muda o que você paga. Só decide quanto do salário entra em cada setor nos dias trabalhados. No acerto do mês, a diferença vai para <strong>Geral da fazenda</strong>.</p>' : '') +
      (ui.fxList ? fxOptsHtml() : fxRuleHtml()) +
      nextHtml +
      '<div class="fx-tot" data-fx-totals>' + fxTotalsHtml() + '</div>' +
      (P.missing.length ? '<div class="fx-warn"><span>' + plural(P.missing.length, 'fixo sem salário', 'fixos sem salário') + '</span><button type="button" data-fx-missing>Completar</button></div>' : '') +
      (P.paid.length > 12 ? '<input type="search" class="eq-search fx-find" placeholder="Achar um fixo" value="' + esc(ui.fxQ || '') + '" data-fx-q aria-label="Achar um fixo">' : '') +
      '<div class="fx-list sf-scroll" data-fx-bands>' + fxListHtml() + '</div>' +
      '<div class="fx-change" data-fx-change' + (fxChanged() ? '' : ' hidden') + '>' + field('Vale a partir de', '<input type="date" class="eq-in" data-fx-from value="' + (ui.fxFrom || S.today) + '">') +
      '<p class="eq-muted">Dias já registrados não mudam.' + (nx ? ' Substitui a mudança agendada para ' + dmy(nx.valid_from) + '.' : '') + '</p><div class="fx-act"><button type="button" class="sf-btn sf-btn-secondary" data-fx-cancel>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-fx-save' + (fxBad() ? ' disabled' : '') + '>Usar esta</button></div></div>' +
      '</aside>';
  }
  function fxSave(btn) {
    if (fxBad()) return;
    var p = fxPick(), from = body.querySelector('[data-fx-from]');
    busy(btn, true);
    api('/equipe/custo-fixo', { criterion: p.k, valid_from: from ? from.value : '', divisor: FX_LIM[p.k] ? fxN(p) : null }).then(function (r) {
      busy(btn, false);
      if (!r.ok) { toast(r.error); return; }
      ui.fxPick = null; ui.fxList = false; ui.fxFrom = null; toast(from && from.value > S.today ? 'Mudança agendada para ' + dmy(from.value) : 'Forma do custo dos fixos salva'); reload(S.day);
    });
  }
  function fxLive() {  // ao mudar o número: atualiza a frase, o total e a lista sem redesenhar o painel (o campo não perde o foco)
    var q = function (s) { return body.querySelector(s); }, p = fxPick(), bad = fxBad();
    if (q('[data-fx-totals]')) q('[data-fx-totals]').innerHTML = fxTotalsHtml();
    if (q('[data-fx-bands]')) q('[data-fx-bands]').innerHTML = fxListHtml();
    if (q('[data-fx-title]')) q('[data-fx-title]').textContent = fxTitle(p);
    if (q('[data-fx-nerr]')) q('[data-fx-nerr]').hidden = !bad;
    if (q('[data-fx-change]')) q('[data-fx-change]').hidden = !fxChanged();
    if (q('[data-fx-save]')) q('[data-fx-save]').disabled = bad;
  }

  function valoresSide() {
    var s = ui.service && byId(S.services, ui.service);
    var h = '<aside class="eq-card eq-side">';
    if (!s) return h + '<h3>Serviço</h3><p class="eq-muted">Escolha um serviço na lista para ver os valores e o histórico.</p></aside>';
    if (s) {
      var hist = (S.rates || []).filter(function (r) { return r.service_id === s.id; });
      h += '<h3>' + esc(s.name) + '</h3><div>' + (hist.length ? hist.map(function (r) {
        var who = r.worker_id ? workerName(r.worker_id) : 'Todos';
        return '<div class="eq-kv"><span>' + esc(who) + ' · ' + dmy(r.valid_from) + (r.valid_until ? ' a ' + dmy(r.valid_until) : ' em diante') + '</span><strong class="eq-num">' + brl(r.amount) + '</strong></div>';
      }).join('') : '<p class="eq-muted">Ainda sem valor.</p>') + '</div>' +
        '<div style="display:flex;gap:.5rem;flex-wrap:wrap"><button type="button" class="sf-btn sf-btn-primary" data-new-rate="' + s.id + '">Novo valor</button><button type="button" class="eq-link" data-edit-service="' + s.id + '">Editar serviço</button></div>' +
        '<p class="eq-muted">Um valor novo vale da data de início em diante. Os dias já registrados guardam o valor da época.</p>';
    }
    return h + '</aside>';
  }

  function tabAcertos() {
    var rows = (S.settlements || []).map(function (s) {
      var pending = s.items.some(function (i) { return !i.paid; });
      var pill = s.status === 'cancelado' ? '<span class="eq-pill">Cancelado</span>' : (pending ? '<span class="eq-pill is-warn">' + (s.due_date ? 'Vence ' + dmy(s.due_date).slice(0, 5) : 'A pagar') + '</span>' : '<span class="eq-pill is-ok">Pago</span>');
      return '<div class="eq-row is-click' + (ui.settlement === s.id ? ' is-on' : '') + '" data-settlement="' + s.id + '" tabindex="0" role="button"><div class="min-w-0"><div class="eq-row-title">' + dmy(s.start).slice(0, 5) + ' a ' + dmy(s.end) + '</div><div class="eq-row-sub">' + plural(s.people, 'pessoa', 'pessoas') + '</div></div>' +
        '<div style="display:flex;align-items:center;gap:.75rem"><div class="eq-row-end eq-num">' + brl(s.total) + '</div>' + pill + '</div></div>';
    });
    return listCard('Acertos', '', rows, 'Nenhum acerto ainda. O acerto junta os dias registrados, abate os vales e manda para o Financeiro.') + settlementSide();
  }

  function settlementSide() {
    var s = ui.settlement && byId(S.settlements || [], ui.settlement);
    if (!s) return '<aside class="eq-card eq-side"><h3>Acerto</h3><p class="eq-muted">Escolha um acerto para ver quanto cada pessoa recebeu.</p></aside>';
    var pending = s.items.filter(function (i) { return !i.paid && i.net > 0; });
    var h = '<aside class="eq-card eq-side"><div><h3>' + dmy(s.start).slice(0, 5) + ' a ' + dmy(s.end) + '</h3><div class="eq-muted">' + (s.payment_when === 'paid' ? 'Pago na hora' : 'Em Contas a pagar') + '</div></div><div>' +
      s.items.map(function (i) {
        var extra = (i.deducted ? ' · vale −' + brl(i.deducted) : '') + (i.adjust ? ' · ajuste ' + brl(i.adjust) : '');
        var acts = '';
        if (s.status === 'confirmado') {
          acts = '<div class="eq-receipt"><a class="eq-link" href="/equipe/acertos/' + s.id + '/recibo/' + i.worker_id + '" target="_blank" rel="noopener">Recibo em PDF</a>';
          if (i.signing_document_id) acts += '<a class="eq-link" href="/assinatura-digital/documentos/' + esc(i.signing_document_id) + '">Assinatura enviada · ver</a>';
          else if (S.access.settle && i.net > 0) acts += '<button type="button" class="eq-link" data-sign="' + s.id + ':' + i.worker_id + '">Enviar para assinar</button>';
          acts += '</div>';
        }
        return '<div class="eq-kv"><span>' + esc(i.name) + ' <span class="eq-muted">' + qty(i.days) + ' d' + esc(extra) + '</span></span><strong class="eq-num">' + brl(i.net) + '</strong></div>' + acts;
      }).join('') + '<div class="eq-kv"><span><strong>Total</strong></span><strong class="eq-num">' + brl(s.total) + '</strong></div></div>';
    if (s.status === 'confirmado') {
      h += '<div style="display:flex;flex-wrap:wrap;gap:.5rem">';
      if (S.access.pay && pending.length) h += '<button type="button" class="sf-btn sf-btn-primary" data-pay-settlement="' + s.id + '">Confirmar pagamento</button>';
      if (S.access.settle && (s.payment_when === 'paid' || s.items.every(function (i) { return !i.net || !i.paid; })))
        h += '<button type="button" class="eq-link is-danger" data-cancel-settlement="' + s.id + '">Cancelar acerto</button>';
      h += '</div>';
    }
    return h + '</aside>';
  }

  function tabVales() {
    var rows = (S.advances || []).map(function (a) {
      var pill = a.status === 'cancelado' ? '<span class="eq-pill">Cancelado</span>' : (a.over_balance ? '<span class="eq-pill is-warn">Acima do saldo</span>' : '');
      return '<div class="eq-row"><div class="min-w-0"><div class="eq-row-title">' + esc(workerName(a.worker_id)) + '</div><div class="eq-row-sub">' + dmy(a.date) + ' · ' + esc(a.method) + ' · saldo antes ' + brl(a.balance_before) + '</div></div>' +
        '<div style="display:flex;align-items:center;gap:.75rem"><div class="eq-row-end eq-num">' + brl(a.amount) + '</div>' + pill +
        (S.access.advances && a.status === 'ativo' ? '<button type="button" class="eq-link is-danger" data-cancel-advance="' + a.id + '">Estornar</button>' : '') + '</div></div>';
    });

    var debts = S.workers.filter(function (w) { return w.debt > 0; });
    var side = '<aside class="eq-card eq-side"><h3>Quem está devendo</h3>' + (debts.length ? '<div>' + debts.map(function (w) {
      return '<div class="eq-kv"><span>' + esc(w.display_name) + '</span><strong class="eq-num eq-neg">' + brl(w.debt) + '</strong></div>';
    }).join('') + '</div><p class="eq-muted">A dívida é abatida nos próximos acertos, no todo ou em parte.</p>' : '<p class="eq-muted">Ninguém com vale maior que o saldo.</p>') + '</aside>';
    return listCard('Vales', '', rows, 'Nenhum vale lançado. O vale sai do caixa na hora e é abatido no acerto.') + side;
  }

  function render() {
    renderSummary();
    renderTabs();
    var tabs = { dias: tabDias, empreitas: tabEmpreitas, pessoas: tabPessoas, servicos: tabServicos, valores: tabValores, acertos: tabAcertos, vales: tabVales };
    if (!tabs[ui.tab] || (!S.access.values && /^(valores|acertos|vales)$/.test(ui.tab)) || (S.access.values && ui.tab === 'servicos')) ui.tab = 'dias';
    body.className = 'eq-body' + (ui.tab === 'servicos' ? ' is-single' : '');
    body.innerHTML = tabs[ui.tab]();
    renderTabs();
  }

  /* ---------- empreitas ---------- */
  function fq(v, unit) {  // mesmo formato de contracts.fmt_qty
    var n = Number(v || 0), c = Math.round(n * 100), d = c % 100 ? (c % 10 ? 2 : 1) : (unit === 'ha' ? 1 : 0);
    var U = (S.contract_units || {})[unit], t = dec(n, d);
    return !U ? t + '%' : t + ' ' + (Math.abs(n - 1) < 1e-9 ? U.one : U.many);
  }
  function empWho(c) {
    if (c.receiver === 'empreiteiro') return c.contractor ? c.contractor.name : '';
    var n = c.people.map(function (p) { return p.name; });
    return n.length > 2 ? n.slice(0, 2).join(', ') + ' e mais ' + (n.length - 2) : n.join(' e ');
  }
  function empPlots(c) { return c.plots.length ? c.plots.join(', ') : 'Geral da fazenda'; }
  function empPill(c) {
    if (c.status === 'concluida') return '<span class="eq-pill">Concluída</span>';
    if (c.status === 'cancelada') return '<span class="eq-pill is-err">Cancelada</span>';
    return c.has_due ? '<span class="eq-pill is-warn">Medição a pagar</span>' : '<span class="eq-pill is-ok">Aberta</span>';
  }
  function empBar(c, big) { return '<div class="emp-bar' + (big ? ' is-lg' : '') + '" aria-hidden="true"><i style="width:' + c.pct + '%"></i></div>'; }
  function empList() {
    var f = ui.empFilter || 'abertas';
    return (S.contracts || []).filter(function (c) { return f === 'todas' || (f === 'abertas' ? c.status === 'aberta' : c.status === 'concluida'); });
  }
  function tabEmpreitas() {
    var all = S.contracts || [], f = ui.empFilter || 'abertas';
    var n = { abertas: 0, concluidas: 0, todas: all.length };
    all.forEach(function (c) { if (c.status === 'aberta') n.abertas++; if (c.status === 'concluida') n.concluidas++; });
    var head = '<div class="eq-kinds" role="group" aria-label="Situação">' + [['abertas', 'Abertas'], ['concluidas', 'Concluídas'], ['todas', 'Todas']].map(function (x) {
      return '<button type="button" class="eq-kchip" aria-pressed="' + (f === x[0]) + '" data-emp-filter="' + x[0] + '">' + x[1] + ' <span>' + n[x[0]] + '</span></button>';
    }).join('') + '</div>' + (S.access.values ? '<button type="button" class="sf-btn sf-btn-primary emp-new" data-eq-open="empreita">Nova empreita</button>' : '');
    var list = empList();
    if (ui.contract && !byId(list, ui.contract)) ui.contract = null;
    if (!ui.contract && list.length && window.matchMedia('(min-width: 1024px)').matches) ui.contract = list[0].id;
    var rows = list.map(function (c) {
      var money = S.access.values ? '<div class="eq-num emp-money">' + brl((c.paid || 0) + (c.due || 0)) + ' <span>/ ' + brl(c.total) + '</span></div>' : '';
      return '<div class="eq-row is-click emp-row' + (ui.contract === c.id ? ' is-on' : '') + '" data-contract="' + c.id + '" tabindex="0" role="button"><div class="min-w-0 emp-main">' +
        '<div class="eq-row-title">' + esc(c.name) + '</div><div class="eq-row-sub">' + esc([empPlots(c), c.start ? 'desde ' + dmy(c.start).slice(0, 5) : '', empWho(c)].filter(Boolean).join(' · ')) + '</div>' +
        '<div class="emp-prog">' + empBar(c) + '<span>' + esc(c.done_txt + ' de ' + c.plan_txt) + '</span></div></div>' +
        '<div class="emp-end">' + money + empPill(c) + '</div></div>';
    });
    var empty = f === 'abertas' ? (S.access.values ? 'Nenhuma empreita aberta. Use “Nova empreita” para combinar um serviço por medida ou por valor fechado.' : 'Nenhuma empreita aberta. Quem cuida dos valores abre as empreitas; você registra as medições.') : 'Nenhuma empreita aqui.';
    var main = '<section class="eq-card"><div class="eq-list-head emp-head"><h2>Empreitas</h2>' + head + '</div>' + (rows.length ? rows.join('') : '<div class="eq-empty"><p>' + esc(empty) + '</p></div>') + '</section>';
    return main + empSide();
  }
  function empSide() {
    var c = ui.contract && byId(S.contracts || [], ui.contract);
    if (!c) return '<aside class="eq-card eq-side"><h3>Empreita</h3><p class="eq-muted">Escolha uma empreita na lista para ver o andamento, as medições e as ações.</p></aside>';
    var active = c.measurements.some(function (m) { return m.state !== 'cancelada'; });
    var it = function (attr, icon, label, extra) { return '<button type="button" role="menuitem" class="eq-pm-item' + (extra || '') + '" ' + attr + '>' + ICONS[icon] + '<span>' + label + '</span></button>'; };
    var items = '';
    if (S.access.values && c.status === 'aberta') items += it('data-emp-edit="' + c.id + '"', 'edit', 'Editar');
    if (S.access.write && c.status === 'aberta') items += it('data-emp-status="concluida"', 'check', 'Marcar como concluída');
    if (S.access.write && c.status !== 'aberta') items += it('data-emp-status="aberta"', 'play', 'Reabrir');
    if (S.access.values && c.status !== 'cancelada' && !active) items += '<div class="eq-pm-sep" role="separator"></div>' + it('data-emp-status="cancelada"', 'trash', 'Cancelar empreita', ' is-danger');
    var menu = items ? '<details class="eq-pmenu" data-eq-pmenu><summary class="eq-icon-btn eq-pmenu-btn" aria-label="Ações da empreita" title="Ações">' + ICONS.dots + '</summary><div class="eq-pmenu-panel" role="menu">' + items + '</div></details>' : '';
    var h = '<aside class="eq-card eq-side emp-side"><div class="eq-side-head"><div class="eq-side-title"><h3>' + esc(c.name) + '</h3><div class="eq-muted">' + esc(c.service) + ' ' + empPill(c) + '</div></div>' + menu + '</div>';
    h += '<div class="emp-pct"><strong class="eq-num">' + c.pct + '%</strong><span>' + esc(c.done_txt + ' de ' + c.plan_txt) + '</span></div>' + empBar(c, true);
    if (S.access.values) {
      h += '<div class="emp-boxes"><div><span>Previsto</span><strong class="eq-num">' + brl(c.total) + '</strong></div><div><span>Já acertado</span><strong class="eq-num">' + brl(c.paid) + '</strong></div>' +
        '<div class="' + (c.has_due ? 'is-warn' : '') + '"><span>A pagar</span><strong class="eq-num">' + brl(c.due) + '</strong></div></div>';
    }
    var how = c.pay_mode === 'fechado' ? 'Valor fechado, medido em %' : (S.access.values ? brl(c.unit_price) + ' por ' + S.contract_units[c.unit].one : 'Por medida (' + c.unit_name.toLowerCase() + ')');
    h += '<div>' + [['Quem faz', empWho(c)], ['Quem recebe', c.receiver === 'empreiteiro' ? (c.contractor ? c.contractor.name : '') : 'Cada pessoa pelo que fez'], ['Como paga', how], ['Onde', empPlots(c)], ['Começou', c.start ? dmy(c.start) : '—']].map(function (r) {
      return '<div class="eq-kv"><span>' + r[0] + '</span><strong>' + esc(r[1]) + '</strong></div>';
    }).join('') + '</div>';
    var ms = c.measurements.map(function (m) {
      var pill = m.state === 'a_pagar' ? '<span class="eq-pill is-warn">A pagar</span>' : (m.state === 'acertada' ? '<span class="eq-pill is-ok">Acertada' + (m.settled_on ? ' ' + dmy(m.settled_on).slice(0, 5) : '') + '</span>' : '<span class="eq-pill">Desfeita</span>');
      var ppl = m.people.length ? '<div class="emp-mppl">' + m.people.map(function (p) { return esc(p.name) + ' ' + esc(p.qty_txt) + (S.access.values ? ' · ' + brl(p.amount) : ''); }).join('<br>') + '</div>' : '';
      var undo = S.access.write && m.state === 'a_pagar' ? '<button type="button" class="eq-link is-danger" data-med-undo="' + m.id + '">Desfazer</button>' : '';
      return '<div class="emp-m' + (m.state === 'cancelada' ? ' is-off' : '') + '"><div class="min-w-0"><div class="emp-mt">' + dmy(m.date).slice(0, 5) + ' · ' + esc(m.qty_txt) + '</div>' +
        '<div class="eq-muted">' + esc(m.by ? 'Medido por ' + m.by : 'Medição') + (m.notes ? ' · ' + esc(m.notes) : '') + '</div>' + ppl + '</div>' +
        '<div class="emp-mend">' + (S.access.values ? '<strong class="eq-num">' + brl(m.amount) + '</strong>' : '') + pill + undo + '</div></div>';
    });
    h += '<div><h4 class="emp-h4">Medições</h4>' + (ms.length ? ms.join('') : '<p class="eq-muted">Nenhuma medição ainda. Cada medição entra no próximo acerto e no custo do talhão.</p>') + '</div>';
    if (S.access.write && c.status === 'aberta') h += '<button type="button" class="sf-btn sf-btn-primary emp-mbtn" data-med-new="' + c.id + '">Nova medição</button>';
    return h + '</aside>';
  }
  function empSummary() {
    var all = S.contracts || [], open = all.filter(function (c) { return c.status === 'aberta'; });
    var month = S.today.slice(0, 7), mm = 0, mq = 0, due = 0, withDue = 0;
    all.forEach(function (c) {
      if (c.has_due && c.status === 'aberta') withDue++;
      due += c.due || 0;
      c.measurements.forEach(function (m) { if (m.state !== 'cancelada' && m.date.slice(0, 7) === month) { mq++; mm += m.amount || 0; } });
    });
    var k = [['Empreitas abertas', String(open.length), withDue ? plural(withDue, 'com medição a pagar', 'com medição a pagar') : 'Nada a pagar', withDue > 0]];
    if (S.access.values) {
      k.push(['Medido no mês', brl(mm), plural(mq, 'medição', 'medições')]);
      k.push(['A pagar', brl(due), due > 0.004 ? 'entra no próximo acerto' : 'Tudo acertado', due > 0.004]);
    } else {
      k.push(['Medições no mês', String(mq), 'em ' + monthName().toLowerCase()]);
      k.push(['Quase prontas', String(open.filter(function (c) { return c.pct >= 80; }).length), 'com 80% ou mais medido']);
    }
    k.push(['Concluídas', String(all.filter(function (c) { return c.status === 'concluida'; }).length), 'no total']);
    return k;
  }

  /* --- nova empreita / editar --- */
  var emp = null;
  function empLocked() { return !!(emp && emp.c && emp.c.measurements.some(function (m) { return m.state !== 'cancelada'; })); }
  function qtyMask(el, unit) {
    if (unit === 'ha') return maskMoney(el);
    el.addEventListener('input', function () { var d = el.value.replace(/\D/g, '').replace(/^0+(?=\d)/, '').slice(0, 9); el.value = d ? dec(Number(d), 0) : ''; });
  }
  function parseQty(s) { return s ? parseMoney(s) : null; }
  function qtyVal(v, unit) { return v == null ? '' : dec(v, unit === 'ha' ? 2 : 0); }
  function segHtmlEmp(attr, list, sel, off) {
    return '<div class="rt-seg emp-seg" role="group">' + list.map(function (o) { return '<button type="button" class="' + (o[0] === sel ? 'is-on' : '') + '" data-' + attr + '="' + o[0] + '" aria-pressed="' + (o[0] === sel) + '"' + (off ? ' disabled' : '') + '>' + esc(o[1]) + '</button>'; }).join('') + '</div>';
  }
  function openEmp(c) {
    var lock = c && c.measurements.some(function (m) { return m.state !== 'cancelada'; });
    emp = { c: c || null, receiver: c ? c.receiver : 'empreiteiro', pay: c ? c.pay_mode : 'medida', unit: c && c.pay_mode === 'medida' ? c.unit : 'ha',
      plots: c ? c.plot_ids.slice() : [], people: c ? c.people.map(function (p) { return p.id; }) : [] };
    var active = S.workers.filter(function (w) { return w.is_active; });
    var contractors = active.filter(function (w) { return w.kind === 'empreiteiro'; }).concat(active.filter(function (w) { return w.kind !== 'empreiteiro'; }));
    var svc = S.services.filter(function (s) { return s.is_active !== false; });
    var h = '<div data-emp-form>' +
      (lock ? '<div class="eq-info">Esta empreita já tem medição: quem recebe, a forma de pagar e o valor não mudam mais. Dá para trocar o nome, os talhões e aumentar o previsto.</div>' : '') +
      '<div class="eq-grid2">' + field('Serviço', '<select class="eq-in" name="service_id">' + options(svc.map(function (s) { return [s.id, s.name]; }), c ? c.service_id : '', svc.length ? 'Escolha' : 'Cadastre um serviço') + '</select>') +
      field('Começa em', '<input type="date" class="eq-in" name="start_date" value="' + esc(c ? (c.start || '') : S.today) + '">') + '</div>' +
      field('Nome da empreita', '<input class="eq-in" name="name" maxlength="160" placeholder="Ex.: Arruação do T3" value="' + esc(c ? c.name : '') + '">') +
      '<div class="eq-field"><span>Quem recebe</span>' + segHtmlEmp('emp-recv', [['empreiteiro', 'Um empreiteiro'], ['pessoas', 'Cada pessoa']], emp.receiver, lock) + '</div>' +
      '<div data-emp-who></div>' +
      '<div class="eq-field"><span>Onde</span><div class="eq-chips">' + (S.plots.length ? S.plots.map(function (p) {
        return '<button type="button" class="eq-chip" data-emp-plot="' + p.id + '" aria-pressed="' + (emp.plots.indexOf(p.id) >= 0) + '">' + esc(p.name) + '</button>';
      }).join('') : '<span class="eq-muted">Sem talhões cadastrados.</span>') + '</div><small class="eq-muted">Sem talhão marcado, o custo vai para o geral da fazenda. Com mais de um, divide pela área.</small></div>' +
      '<div class="eq-field"><span>Como paga</span>' + segHtmlEmp('emp-pay', [['medida', 'Por medida'], ['fechado', 'Valor fechado']], emp.pay, lock) + '</div>' +
      '<div data-emp-pay-box></div>' +
      field('Observações', '<textarea class="eq-in" name="notes" rows="2" maxlength="2000" placeholder="Combinados, prazo, o que está incluído">' + esc(c ? c.notes : '') + '</textarea>') +
      '<div class="emp-live" data-emp-live aria-live="polite"></div></div><div data-emp-conf hidden></div>';
    openDrawer(c ? 'Editar empreita' : 'Nova empreita', h, empFoot(false), function () {
      empWhoBox(contractors, active); empPayBox(); empLive();
    });
  }
  function empFoot(conf) {
    return conf ? '<button type="button" class="sf-btn sf-btn-secondary" data-emp-back>Voltar e corrigir</button><button type="button" class="sf-btn sf-btn-primary" data-emp-save>' + (emp.c ? 'Salvar mudanças' : 'Abrir empreita') + '</button>'
      : '<button type="button" class="sf-btn sf-btn-secondary" data-eq-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-emp-check>Conferir e salvar</button>';
  }
  function empWhoBox(contractors, active) {
    var box = dBody.querySelector('[data-emp-who]'), lock = empLocked();
    if (emp.receiver === 'empreiteiro') {
      contractors = contractors || S.workers.filter(function (w) { return w.is_active; });
      box.innerHTML = field('Empreiteiro', '<select class="eq-in" name="contractor_worker_id"' + (lock ? ' disabled' : '') + '>' + options(contractors.map(function (w) { return [w.id, w.display_name + (w.kind === 'empreiteiro' ? '' : ' · ' + S.worker_kinds[w.kind].toLowerCase())]; }), emp.c && emp.c.contractor ? emp.c.contractor.id : '', 'Escolha quem recebe') + '</select>') +
        '<p class="eq-muted emp-hint">Ele recebe pelo que for medido e acerta com a turma dele.</p>';
    } else {
      active = active || S.workers.filter(function (w) { return w.is_active; });
      box.innerHTML = '<div class="eq-field"><span>Quem faz (' + emp.people.length + ')</span><div class="emp-people">' + active.map(function (w) {
        return '<div class="eq-check-row"><span class="dt-chk"><input type="checkbox" class="dt-check" id="emp-p' + w.id + '" data-emp-person="' + w.id + '"' + (emp.people.indexOf(w.id) >= 0 ? ' checked' : '') + (lock && emp.people.indexOf(w.id) >= 0 ? ' disabled' : '') + '></span><label for="emp-p' + w.id + '">' + esc(w.display_name) + '</label></div>';
      }).join('') + '</div><small class="eq-muted">Cada pessoa recebe pelo que mediu dela.</small></div>';
    }
  }
  function empPayBox() {
    var box = dBody.querySelector('[data-emp-pay-box]'), c = emp.c, lock = empLocked();
    if (emp.pay === 'medida') {
      var units = Object.keys(S.contract_units).map(function (k) { return [k, S.contract_units[k].name]; });
      box.innerHTML = '<div class="emp-grid3">' + field('Medido em', '<select class="eq-in" name="unit"' + (lock ? ' disabled' : '') + '>' + options(units, emp.unit) + '</select>') +
        field('Valor por ' + S.contract_units[emp.unit].one, '<input class="eq-in eq-num" name="unit_price" inputmode="numeric" placeholder="0,00"' + (lock ? ' disabled' : '') + ' value="' + (c && c.unit_price != null ? dec(c.unit_price) : '') + '">') +
        field('Previsto', '<input class="eq-in eq-num" name="planned_quantity" inputmode="numeric" placeholder="' + (emp.unit === 'ha' ? '0,00' : '0') + '" value="' + (c && c.pay_mode === 'medida' && c.unit === emp.unit ? qtyVal(c.plan, emp.unit) : '') + '">') + '</div>';
      maskMoney(box.querySelector('[name=unit_price]'));
      qtyMask(box.querySelector('[name=planned_quantity]'), emp.unit);
    } else {
      box.innerHTML = field('Valor total combinado', '<input class="eq-in eq-num" name="total_amount" inputmode="numeric" placeholder="0,00"' + (lock ? ' disabled' : '') + ' value="' + (c && c.pay_mode === 'fechado' && c.total != null ? dec(c.total) : '') + '">') +
        '<p class="eq-muted emp-hint">Nas medições você diz quanto % ficou pronto; cada medição paga a parte dela.</p>';
      maskMoney(box.querySelector('[name=total_amount]'));
    }
  }
  function empPayload() {
    var p = { id: emp.c ? emp.c.id : null, name: val('name'), service_id: val('service_id'), start_date: val('start_date'), receiver: emp.receiver,
      contractor_worker_id: emp.receiver === 'empreiteiro' ? val('contractor_worker_id') : null, worker_ids: emp.receiver === 'pessoas' ? emp.people : [],
      plot_ids: emp.plots, pay_mode: emp.pay, notes: val('notes') };
    if (emp.pay === 'medida') { p.unit = emp.unit; p.unit_price = parseMoney(val('unit_price')); p.planned_quantity = parseQty(val('planned_quantity')); }
    else p.total_amount = parseMoney(val('total_amount'));
    return p;
  }
  function empLive() {
    var el = dBody.querySelector('[data-emp-live]'); if (!el) return;
    var p = empPayload(), t = '';
    if (p.pay_mode === 'medida' && p.unit_price && p.planned_quantity) t = 'Previsto: ' + fq(p.planned_quantity, p.unit) + ' × ' + brl(p.unit_price) + ' = <strong>' + brl(p.unit_price * p.planned_quantity) + '</strong>';
    else if (p.pay_mode === 'fechado' && p.total_amount) t = 'Valor fechado: <strong>' + brl(p.total_amount) + '</strong> · 10% medido paga ' + brl(p.total_amount / 10);
    el.innerHTML = t;
  }
  function empCheck(btn) {
    var p = empPayload();
    if (!p.service_id) return err('Escolha o serviço.');
    if (p.receiver === 'empreiteiro' && !p.contractor_worker_id) return err('Escolha o empreiteiro que recebe.');
    if (p.receiver === 'pessoas' && !p.worker_ids.length) return err('Marque quem faz a empreita.');
    busy(btn, true);
    api('/equipe/empreitas/previa', p).then(function (r) {
      busy(btn, false);
      if (!r.ok) return err(r.error);
      var v = r.preview, how = p.pay_mode === 'medida' ? fq(p.planned_quantity, p.unit) + ' × ' + brl(p.unit_price) : 'Valor fechado, medido em %';
      var e = dBody.querySelector('[data-err]'); if (e) e.remove();
      dBody.querySelector('[data-emp-form]').hidden = true;
      var conf = dBody.querySelector('[data-emp-conf]');
      conf.hidden = false;
      conf.innerHTML = '<p class="eq-muted">Confira antes de ' + (emp.c ? 'salvar' : 'abrir') + '.</p><div class="emp-conf">' + [['Empreita', v.name], ['Serviço', v.service], ['Quem faz', v.who], ['Quem recebe', p.receiver === 'empreiteiro' ? v.who : 'Cada pessoa pelo que fez'], ['Onde', v.plots], ['Como paga', how]].map(function (x) {
        return '<div class="eq-kv"><span>' + x[0] + '</span><strong>' + esc(x[1]) + '</strong></div>';
      }).join('') + '<div class="eq-kv emp-total"><span>Valor previsto</span><strong class="eq-num">' + brl(v.total) + '</strong></div></div>' +
        '<p class="eq-muted">Nada é pago agora. Cada medição entra no acerto de quem recebe e no custo ' + (v.plots === 'Geral da fazenda' ? 'geral da fazenda' : (p.plot_ids.length > 1 ? 'dos talhões' : 'do talhão')) + '.</p>';
      dFoot.innerHTML = empFoot(true);
      emp.p = p;
    });
  }
  function empBack() { dBody.querySelector('[data-emp-conf]').hidden = true; dBody.querySelector('[data-emp-form]').hidden = false; dFoot.innerHTML = empFoot(false); }
  function empSave(btn) {
    busy(btn, true);
    api('/equipe/empreitas', emp.p).then(function (r) {
      busy(btn, false);
      if (!r.ok) { empBack(); return err(r.error); }
      var edit = !!emp.c; closeDrawer(); toast(edit ? 'Empreita atualizada' : 'Empreita aberta'); ui.tab = 'empreitas'; ui.empFilter = 'abertas'; ui.contract = r.id;
      history.replaceState(null, '', '?aba=empreitas'); reload(S.day);
    });
  }

  /* --- nova medição --- */
  var med = null;
  function openMed(c) {
    med = { c: c };
    var unit = c.pay_mode === 'fechado' ? '%' : c.unit, left = Math.max(0, c.plan - c.done);
    var how = c.receiver === 'empreiteiro'
      ? field('Quanto ficou pronto' + (unit === '%' ? ' (%)' : ' (' + S.contract_units[unit].many + ')'), '<input class="eq-in eq-num" name="quantity" inputmode="numeric" placeholder="' + (unit === 'ha' ? '0,00' : '0') + '">')
      : '<div class="eq-field"><span>Quanto cada pessoa fez' + (unit === '%' ? ' (%)' : ' (' + S.contract_units[unit].many + ')') + '</span><div class="emp-per">' + c.people.map(function (p) {
        return '<label class="emp-per-row"><span>' + esc(p.name) + '</span><input class="eq-in eq-num" data-med-p="' + p.id + '" inputmode="numeric" placeholder="' + (unit === 'ha' ? '0,00' : '0') + '" aria-label="Quanto ' + esc(p.name) + ' fez"></label>';
      }).join('') + '</div></div>';
    var h = '<div data-med-form><div class="emp-medhead"><strong>' + esc(c.name) + '</strong><span>Já medido ' + esc(c.done_txt + ' de ' + c.plan_txt) + ' · falta ' + esc(fq(left, unit)) + '</span>' + empBar(c) + '</div>' +
      '<div class="eq-grid2">' + field('Dia da medição', '<input type="date" class="eq-in" name="day" value="' + esc(S.today) + '" max="' + esc(S.today) + '">') +
      field('Quem mediu', '<input class="eq-in" name="measured_by" maxlength="120" placeholder="Nome de quem mediu">') + '</div>' + how +
      field('Observações', '<textarea class="eq-in" name="notes" rows="2" maxlength="2000" placeholder="Ex.: faltou a beirada do carreador"></textarea>') + '</div><div data-med-conf hidden></div>';
    openDrawer('Nova medição', h, medFoot(false), function () {
      dBody.querySelectorAll('[name=quantity],[data-med-p]').forEach(function (el) { qtyMask(el, unit); });
    });
  }
  function medFoot(conf) {
    return conf ? '<button type="button" class="sf-btn sf-btn-secondary" data-med-back>Voltar e corrigir</button><button type="button" class="sf-btn sf-btn-primary" data-med-save>Confirmar medição</button>'
      : '<button type="button" class="sf-btn sf-btn-secondary" data-eq-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-med-check>Conferir</button>';
  }
  function medPayload() {
    var p = { id: med.c.id, day: val('day'), measured_by: val('measured_by'), notes: val('notes') };
    if (med.c.receiver === 'empreiteiro') p.quantity = parseQty(val('quantity'));
    else { p.per_person = {}; dBody.querySelectorAll('[data-med-p]').forEach(function (el) { var q = parseQty(el.value); if (q) p.per_person[el.dataset.medP] = q; }); }
    return p;
  }
  function medCheck(btn) {
    var p = medPayload(), c = med.c, unit = c.pay_mode === 'fechado' ? '%' : c.unit;
    if (!p.day) return err('Escolha o dia da medição.');
    if (c.receiver === 'empreiteiro' ? !p.quantity : !Object.keys(p.per_person).length) return err(c.receiver === 'empreiteiro' ? 'Informe quanto ficou pronto.' : 'Informe quanto cada pessoa fez.');
    busy(btn, true);
    api('/equipe/empreitas/medicao/previa', p).then(function (r) {
      busy(btn, false);
      if (!r.ok) return err(r.error);
      var v = r.preview, pctAfter = v.plan ? Math.min(100, Math.round(v.after / v.plan * 100)) : 0;
      var e = dBody.querySelector('[data-err]'); if (e) e.remove();
      var rows = [['Medição de ' + dmy(p.day), fq(v.quantity, unit)], ['Andamento', fq(v.before, unit) + ' → ' + fq(v.after, unit) + ' (' + pctAfter + '%)']];
      if (S.access.values) rows.push(['Valor desta medição', brl(v.amount)]);
      var who = v.people.map(function (x) { return '<div class="eq-kv"><span>' + esc(x.name) + (S.access.values && v.people.length > 1 ? ' · ' + esc(fq(x.quantity, unit)) : '') + '</span><strong class="eq-num">' + (S.access.values ? brl(x.amount) : esc(fq(x.quantity, unit))) + '</strong></div>'; }).join('');
      var over = v.over ? '<div class="eq-over" role="alert"><strong class="eq-over-title">Passa ' + esc(fq(v.after - v.plan, unit)) + ' do previsto</strong>' +
        '<p class="eq-muted">O previsto sobe para ' + esc(fq(v.after, unit)) + (S.access.values && c.unit_price != null ? ' e o valor previsto para ' + brl(c.unit_price * v.after) : '') + '.</p>' +
        '<div class="eq-check-row"><span class="dt-chk"><input type="checkbox" class="dt-check" id="med-over" data-med-over></span><label for="med-over"><strong>Confirmo a medição acima do previsto</strong></label></div></div>' : '';
      dBody.querySelector('[data-med-form]').hidden = true;
      var conf = dBody.querySelector('[data-med-conf]');
      conf.hidden = false;
      conf.innerHTML = '<p class="eq-muted">Confira antes de salvar.</p><div class="emp-conf">' + rows.map(function (x) { return '<div class="eq-kv"><span>' + esc(x[0]) + '</span><strong class="eq-num">' + esc(x[1]) + '</strong></div>'; }).join('') + '</div>' +
        '<h4 class="emp-h4">Entra no acerto de</h4><div class="emp-conf">' + who + '</div>' +
        '<p class="eq-muted">O custo vai para ' + esc(c.plots.length ? c.plots.join(', ') + (c.plots.length > 1 ? ', dividido pela área' : '') : 'o geral da fazenda') + '.' + (pctAfter >= 100 && !v.over ? ' Com esta medição a empreita fica completa.' : '') + '</p>' + over;
      dFoot.innerHTML = medFoot(true);
      med.p = p;
    });
  }
  function medBack() { dBody.querySelector('[data-med-conf]').hidden = true; dBody.querySelector('[data-med-form]').hidden = false; dFoot.innerHTML = medFoot(false); }
  function medSave(btn) {
    var ack = dBody.querySelector('[data-med-over]');
    if (ack && !ack.checked) return err('Marque a confirmação para salvar acima do previsto.');
    med.p.confirm_over = !!(ack && ack.checked);
    busy(btn, true);
    api('/equipe/empreitas/medicao', med.p).then(function (r) {
      busy(btn, false);
      if (!r.ok) { medBack(); return err(r.error); }
      closeDrawer(); toast(r.saved && r.saved.complete ? 'Medição salva · empreita completa' : 'Medição salva'); reload(S.day);
    });
  }
  function empClick(t, d) {
    if (d.empFilter) { ui.empFilter = d.empFilter; ui.contract = null; render(); return true; }
    if (d.contract) { ui.contract = Number(d.contract); render(); var s = body.querySelector('.emp-side'); if (s && !window.matchMedia('(min-width: 1024px)').matches) s.scrollIntoView({ block: 'start', behavior: 'smooth' }); return true; }
    if (d.eqOpen === 'empreita') { openEmp(null); return true; }
    if (d.empEdit) { closePMenus(); openEmp(byId(S.contracts, Number(d.empEdit))); return true; }
    if (d.medNew) { openMed(byId(S.contracts, Number(d.medNew))); return true; }
    if (d.empStatus) {
      var c = byId(S.contracts, ui.contract), st = d.empStatus; closePMenus();
      var txt = { concluida: ['Marcar como concluída', c.name + ' sai da lista de abertas e não recebe mais medições. As medições a pagar continuam no acerto. Dá para reabrir depois.', 'Marcar como concluída', false],
        aberta: ['Reabrir empreita', c.name + ' volta para a lista de abertas e pode receber medições.', 'Reabrir', false],
        cancelada: ['Cancelar empreita', c.name + ' será cancelada. Ela não tem medição, então nada mais no sistema é afetado.', 'Cancelar empreita', true] }[st];
      confirmBox(txt[0], txt[1], txt[2], txt[3], simple('/equipe/empreitas/situacao', { id: c.id, status: st }, st === 'concluida' ? 'Empreita concluída' : (st === 'aberta' ? 'Empreita reaberta' : 'Empreita cancelada')));
      return true;
    }
    if (d.medUndo) {
      confirmBox('Desfazer medição', 'A medição sai do andamento, do acerto e do custo do talhão. Use quando ela foi registrada errada.', 'Desfazer medição', true, simple('/equipe/empreitas/medicao/desfazer', { id: Number(d.medUndo) }, 'Medição desfeita'));
      return true;
    }
    if (drawer.hidden) return false;
    if (emp && dTitle.textContent.indexOf('empreita') >= 0) {
      if (d.empRecv && !t.disabled) { emp.receiver = d.empRecv; t.parentNode.querySelectorAll('button').forEach(function (b) { b.classList.toggle('is-on', b === t); b.setAttribute('aria-pressed', b === t); }); empWhoBox(); return true; }
      if (d.empPay && !t.disabled) { emp.pay = d.empPay; t.parentNode.querySelectorAll('button').forEach(function (b) { b.classList.toggle('is-on', b === t); b.setAttribute('aria-pressed', b === t); }); empPayBox(); empLive(); return true; }
      if (d.empPlot) { var id = Number(d.empPlot), i = emp.plots.indexOf(id); if (i >= 0) emp.plots.splice(i, 1); else emp.plots.push(id); t.setAttribute('aria-pressed', i < 0); return true; }
      if (t.hasAttribute('data-emp-check')) { empCheck(t); return true; }
      if (t.hasAttribute('data-emp-back')) { empBack(); return true; }
      if (t.hasAttribute('data-emp-save')) { empSave(t); return true; }
    }
    if (med && dTitle.textContent === 'Nova medição') {
      if (t.hasAttribute('data-med-check')) { medCheck(t); return true; }
      if (t.hasAttribute('data-med-back')) { medBack(); return true; }
      if (t.hasAttribute('data-med-save')) { medSave(t); return true; }
    }
    return false;
  }
  function empInput(t) {
    if (!emp || drawer.hidden || dTitle.textContent.indexOf('empreita') < 0) return false;
    if (t.matches('[data-emp-person]')) {
      var id = Number(t.dataset.empPerson), i = emp.people.indexOf(id);
      if (t.checked && i < 0) emp.people.push(id); if (!t.checked && i >= 0) emp.people.splice(i, 1);
      var lab = t.closest('.eq-field').querySelector('span'); if (lab) lab.textContent = 'Quem faz (' + emp.people.length + ')';
      return true;
    }
    if (t.name === 'unit') { emp.unit = t.value; var keep = val('unit_price'); empPayBox(); dBody.querySelector('[name=unit_price]').value = keep; empLive(); return true; }
    if (/^(unit_price|planned_quantity|total_amount)$/.test(t.name)) { empLive(); return true; }
    return false;
  }

  /* ---------- gaveta ---------- */
  function openDrawer(title, html, foot, onMount) {
    var same = !drawer.hidden && dTitle.textContent === title;
    var keep = same ? dBody.scrollTop : 0;
    var focusKey = same && document.activeElement && dBody.contains(document.activeElement) ? focusId(document.activeElement) : null;
    if (!same) lastFocus = document.activeElement;
    drawerBox.classList.remove('is-wide');
    drawerBox.querySelectorAll('.rt-ok,[data-rt-veil]').forEach(function (x) { x.remove(); });
    dTitle.textContent = title;
    dBody.innerHTML = html;
    dFoot.innerHTML = foot;
    drawer.hidden = false;
    document.body.style.overflow = 'hidden';
    if (onMount) onMount();
    if (same) {
      dBody.scrollTop = keep;
      var back = focusKey && drawer.querySelector(focusKey);
      if (back) back.focus({ preventScroll: true });
      return;
    }
    var first = dBody.querySelector('input:not([type=hidden]),select,textarea,button');
    if (first) first.focus();
  }
  function focusId(el) {
    var attrs = ['id', 'name', 'data-method', 'data-crew', 'data-kind', 'data-when', 'data-rt-q', 'data-rt-pq', 'data-rt-x', 'data-rt-val', 'data-rt-qty', 'data-rt-kind', 'data-rt-cmethod'];
    for (var i = 0; i < attrs.length; i++) { var v = el.getAttribute(attrs[i]); if (v != null) return '[' + attrs[i] + '="' + v.replace(/"/g, '') + '"]'; }
    return null;
  }
  function closeDrawer() { clearTimeout(liveT); drawerBox.querySelectorAll('.rt-ok,[data-rt-veil]').forEach(function (x) { x.remove(); }); drawer.hidden = true; document.body.style.overflow = ''; if (lastFocus && lastFocus.focus) lastFocus.focus(); }
  function err(msg) { var b = dBody.querySelector('[data-err]'); if (!b) { b = document.createElement('div'); b.className = 'eq-info is-err'; b.setAttribute('data-err', ''); b.setAttribute('role', 'alert'); dBody.prepend(b); } b.textContent = msg; b.scrollIntoView({ block: 'nearest' }); }
  function busy(btn, on) { if (!btn) return; btn.disabled = on; if (on) { btn.dataset.label = btn.textContent; btn.textContent = 'Aguarde…'; } else if (btn.dataset.label) btn.textContent = btn.dataset.label; }
  function field(label, inner) { return '<label class="eq-field"><span>' + esc(label) + '</span>' + inner + '</label>'; }
  function options(list, sel, blank) { return (blank ? '<option value="">' + esc(blank) + '</option>' : '') + list.map(function (o) { return '<option value="' + esc(o[0]) + '"' + (String(o[0]) === String(sel) ? ' selected' : '') + '>' + esc(o[1]) + '</option>'; }).join(''); }
  function val(name) { var el = dBody.querySelector('[name="' + name + '"]'); return el ? el.value : ''; }

  /* --- registrar trabalho: um formulário só (setores, pessoas, tabela ou combinado, extras) --- */
  var day = null;
  var drawerBox = drawer.querySelector('.eq-drawer');
  var CHEV = '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m6 9 6 6 6-6"/></svg>';
  var XS = '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" aria-hidden="true"><path d="M6 6l12 12M18 6 6 18"/></svg>';
  // formas de trabalho que fazem sentido para o serviço: diária (inteira ou meia), hora, produção ou empreita; fixo só para quem é fixo
  function kindsFor(w, svc) {
    var ks = svc ? ({ hora: ['hora'], producao: ['producao'], empreita: ['empreita'] }[svc.unit] || ['diaria', 'meia']) : [];
    return w.kind === 'fixo' ? ['fixo'].concat(ks) : ks;
  }
  function defaultKind(w, svc) {
    var ks = kindsFor(w, svc), k = baseKind(w, svc);
    return ks.indexOf(k) >= 0 ? k : (ks[0] || 'diaria');
  }
  function baseKind(w, svc) {
    if (w.kind === 'fixo' && w.monthly_salary !== undefined) return 'fixo';
    if (svc && svc.unit === 'producao') return 'producao';
    if (svc && svc.unit === 'hora') return 'hora';
    if (svc && svc.unit === 'empreita') return 'empreita';
    return w.kind === 'fixo' ? 'fixo' : 'diaria';
  }
  function cents(v) { var d = String(v == null ? '' : v).replace(/\D/g, '').replace(/^0+/, ''); return d ? parseInt(d, 10) : 0; }
  function plotName(id) { if (id === 'geral' || id == null) return 'Geral da fazenda'; var p = byId(S.plots, Number(id)); return p ? p.name : ''; }
  function svcOf() { return byId(S.services, Number(day.service_id)); }
  function svcPrice(sid) {
    var best = null;
    (S.rates || []).forEach(function (r) {
      if (r.service_id !== sid || r.worker_id || r.plot_id || r.valid_from > day.day || (r.valid_until && r.valid_until < day.day)) return;
      if (!best || r.valid_from > best.valid_from) best = r;
    });
    return best;
  }
  function unitWord(svc) { return svc.unit === 'producao' ? (svc.unit_label || 'unidade') : (svc.unit === 'hora' ? 'hora' : 'dia'); }
  function openApontar(workerId) {
    day = { day: S.day <= S.today ? S.day : S.today, service_id: S.services.length === 1 ? S.services[0].id : '', plots: {}, method: S.default_method,
      manual: {}, people: {}, seq: 0, q: '', pq: '', step: 1, live: {}, liveSeq: 0, notes: '' };
    if (workerId) addPerson(byId(S.workers, workerId));
    drawApontar();
  }
  function addPerson(w, fresh) {
    if (!w) return;
    Object.keys(day.people).forEach(function (k) { day.people[k].open = false; });
    var p = day.people[w.id];
    if (p) { p.open = true; p.at = ++day.seq; return; }
    day.people[w.id] = { kind: defaultKind(w, svcOf()), quantity: '', mode: 'tab', value: 0, extras: [], open: true, at: ++day.seq, fresh: !!fresh };
  }
  function orderedIds() { return Object.keys(day.people).sort(function (a, b) { return day.people[b].at - day.people[a].at; }); }
  function lineOf(id, k) { var p = day.people[id]; return k ? p.extras[k - 1] : p; }
  function lineValue(id, k) {
    var L = lineOf(id, k);
    if (!L) return 0;
    if (L.mode === 'comb') return L.value / 100;
    var v = day.live[id + ':' + k];
    return v == null ? 0 : v;
  }
  function personSum(id) { var s = 0, p = day.people[id]; for (var k = 0; k <= p.extras.length; k++) s += lineValue(id, k); return s; }
  function combCount(id) { var p = day.people[id], n = p.mode === 'comb' ? 1 : 0; p.extras.forEach(function (x) { if (x.mode === 'comb') n++; }); return n; }
  function subTxt(id) {
    var w = byId(S.workers, Number(id)), p = day.people[id], base = [S.worker_kinds[w.kind], w.crew].filter(Boolean).join(' · ');
    if (p.open) return base;
    var ns = p.extras.length + 1, nc = S.access.values ? combCount(id) : 0;
    return base + ' · ' + plural(ns, 'serviço', 'serviços') + (nc ? ' · ' + plural(nc, 'combinado', 'combinados') : '');
  }
  function tabTxt(id, k) {
    var L = lineOf(id, k);
    if (!k && L.kind === 'empreita') return 'no acerto';
    if (!k && L.kind !== 'fixo' && !svcOf()) return '—';
    var v = day.live[id + ':' + k];
    return v == null ? '—' : dec(v);
  }

  /* desenho do passo 1 */
  function drawApontar() {
    if (day.step === 2) return drawConferir();
    var V = S.access.values, ids = orderedIds(), n = ids.length;
    var h = '<div class="eq-steps"><span class="is-on">1. Quem e o quê</span><span>›</span><span>2. Conferir</span></div>';
    h += '<div class="rt-top">' + field('Dia', '<input type="date" class="eq-in" name="day" value="' + esc(day.day) + '" max="' + esc(S.today) + '">') +
      field('Serviço do dia', '<select class="eq-in" name="service_id">' + options(S.services.map(function (s) { return [s.id, s.name]; }), day.service_id, S.services.length ? 'Escolha o serviço' : 'Cadastre um serviço') + '</select>') + '</div>';
    h += plotsHtml();
    var crewChips = S.crews.length ? '<div class="eq-chips">' + S.crews.map(function (c) { return '<button type="button" class="eq-chip" data-crew="' + c.id + '">+ ' + esc(c.name) + '</button>'; }).join('') + '</div>' : '';
    var anyOpen = ids.some(function (id) { return day.people[id].open; });
    h += '<div class="rt-sec"><div class="rt-lbl">Quem trabalhou <span class="eq-muted">· ' + plural(n, 'pessoa', 'pessoas') + '</span></div>' + crewChips +
      '<div class="rt-cbx"><input class="eq-in" data-rt-q placeholder="Buscar ou cadastrar pessoa" value="' + esc(day.q) + '" autocomplete="off" role="combobox" aria-expanded="false" aria-controls="rt-qdrop" aria-label="Buscar ou cadastrar pessoa"><div class="rt-drop sf-scroll" id="rt-qdrop" data-rt-qdrop role="listbox" hidden></div></div>' +
      (n > 1 ? '<div class="rt-bar"><span class="eq-muted">Quem entra por último fica no topo.</span><button type="button" class="rt-tog" data-rt-all>' + (anyOpen ? 'Recolher todos' : 'Abrir todos') + '</button></div>' : '') +
      '<div class="rt-cards' + (V ? '' : ' no-values') + '">' + ids.map(cardHtml).join('') + '</div>' +
      (n ? '' : '<div class="eq-empty"><p>Busque e marque quem trabalhou. Se a pessoa não estiver na equipe, cadastre por aqui mesmo.</p></div>') + '</div>';
    h += field('Observação (opcional)', '<input class="eq-in" name="notes" maxlength="300" value="' + esc(day.notes || '') + '">');
    var foot = '<div class="rt-foot"><div class="rt-foot-total">' + (V ? '<strong class="eq-num" data-rt-total></strong><span class="eq-muted" data-rt-totsub></span>' : '') + '</div>' +
      '<div class="rt-foot-btns"><button type="button" class="sf-btn sf-btn-secondary" data-eq-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-day-check' + (n ? '' : ' disabled') + '>Conferir</button></div></div>';
    openDrawer('Registrar trabalho', h, foot, function () {
      drawerBox.classList.add('is-wide');
      dBody.querySelectorAll('[data-rt-val]').forEach(maskMoney);
      updateTotals();
      if (day.pOpen) { var pin = dBody.querySelector('[data-rt-pq]'); if (pin) { pin.focus(); drawPDrop(); } }
    });
  }
  function plotsHtml() {
    var ids = Object.keys(day.plots);
    var tags = ids.map(function (id) {
      var p = id === 'geral' ? null : byId(S.plots, Number(id));
      return '<span class="rt-tag">' + esc(plotName(id)) + (p && p.area ? ' <small>' + dec(p.area, 1) + ' ha</small>' : '') + '<button type="button" data-rt-unplot="' + id + '" aria-label="Tirar ' + esc(plotName(id)) + '">' + XS + '</button></span>';
    }).join('');
    var h = '<div class="rt-sec"><div class="rt-lbl">Setores <span class="eq-muted">· ' + (ids.length ? plural(ids.length, 'escolhido', 'escolhidos') : 'sem setor, vai para Geral da fazenda') + '</span></div>' +
      '<div class="rt-cbx"><div class="rt-ms">' + tags + '<input class="rt-msin" data-rt-pq value="' + esc(day.pq) + '" placeholder="' + (ids.length ? 'Adicionar setor' : 'Buscar setor') + '" autocomplete="off" role="combobox" aria-expanded="false" aria-controls="rt-pdrop" aria-label="Buscar setor"></div>' +
      '<div class="rt-drop sf-scroll" id="rt-pdrop" data-rt-pdrop role="listbox" aria-multiselectable="true" hidden></div></div>';
    if (ids.length > 1) {
      var svc = svcOf();
      h += '<div class="rt-split"><span class="eq-muted">Custo dividido</span><div class="eq-chips">' + ORDER.methods.map(function (k) {
        var dis = (k === 'producao' && !(svc && svc.unit === 'producao')) || (k === 'manual' && !S.access.values);
        return '<button type="button" class="eq-chip" aria-pressed="' + (day.method === k) + '" data-method="' + k + '"' + (dis ? ' disabled' : '') + '>' + esc(S.methods[k]) + '</button>';
      }).join('') + '</div><span class="eq-muted eq-num">' + esc(splitTxt(ids)) + '</span></div>';
      if (day.method === 'horas' || day.method === 'producao') {
        h += ids.map(function (id) {
          var key = day.method === 'horas' ? 'hours' : 'quantity';
          return '<div class="eq-split"><span>' + esc(plotName(id)) + '</span><span class="eq-muted">' + (day.method === 'horas' ? 'horas' : esc((svc && svc.unit_label) || 'qtd.')) + '</span><input class="eq-in is-sm eq-num" inputmode="decimal" data-plot-w="' + id + '" data-key="' + key + '" value="' + esc(day.plots[id][key] || '') + '" aria-label="' + esc(plotName(id)) + '"></div>';
        }).join('');
      }
    }
    return h + '</div>';
  }
  function splitTxt(ids) {
    if (day.method === 'manual') return 'você digita o valor de cada setor no Conferir';
    if (day.method !== 'igual' && day.method !== 'area') return '';
    var areas = ids.map(function (id) { var p = id === 'geral' ? null : byId(S.plots, Number(id)); return p ? p.area : 0; });
    var tot = areas.reduce(function (a, b) { return a + b; }, 0);
    var out = ids.slice(0, 4).map(function (id, i) { var f = day.method === 'igual' || !tot ? 1 / ids.length : areas[i] / tot; return plotName(id) + ' ' + Math.round(f * 100) + '%'; });
    return out.join(' · ') + (ids.length > 4 ? ' · …' : '');
  }
  function cardHtml(id) {
    var w = byId(S.workers, Number(id)), p = day.people[id], svc = svcOf(), V = S.access.values;
    var kinds = kindsFor(w, svc), needQty = p.kind === 'hora' || p.kind === 'producao';
    var how = kinds.length > 1 ? '<select class="rt-kind" data-rt-kind="' + id + '" aria-label="Como ' + esc(w.display_name) + ' trabalhou">' + options(kinds.map(function (k) { return [k, S.kinds[k]]; }), p.kind) + '</select>'
      : (kinds.length ? '<span class="rt-kfix">' + esc(S.kinds[kinds[0]]) + '</span>' : '');
    var main = '<div class="rt-main">' + (svc ? '<span class="rt-svc">' + esc(svc.name) + '</span>' : '<span class="rt-svc is-empty">' + (kinds.length ? 'Sem serviço' : 'Escolha o serviço do dia, lá em cima') + '</span>') +
      (how || needQty ? '<span class="rt-kq">' + how +
      (needQty ? '<input class="eq-in rt-qty eq-num" data-rt-qty="' + id + '" inputmode="decimal" placeholder="' + (p.kind === 'hora' ? 'Horas' : esc((svc && svc.unit_label) || 'Qtd.')) + '" value="' + esc(p.quantity || '') + '" aria-label="' + (p.kind === 'hora' ? 'Horas' : 'Quantidade') + ' de ' + esc(w.display_name) + '">' : '') + '</span>' : '') + '</div>';
    var lines = lineHtml(id, 0, main);
    p.extras.forEach(function (x, i) {
      var key = id + ':' + (i + 1);
      lines += lineHtml(id, i + 1, '<div class="rt-cbx"><input class="eq-in rt-xin" data-rt-x="' + key + '" value="' + esc(x.what) + '" placeholder="O que mais fez?" autocomplete="off" role="combobox" aria-expanded="false" aria-controls="rt-xd-' + key.replace(':', '-') + '" aria-label="Outro serviço de ' + esc(w.display_name) + '"><div class="rt-drop sf-scroll" id="rt-xd-' + key.replace(':', '-') + '" data-rt-xdrop="' + key + '" role="listbox" hidden></div></div>');
    });
    return '<div class="rt-card' + (p.open ? '' : ' is-closed') + '" data-rt-card="' + id + '">' +
      '<div class="rt-head"><button type="button" class="rt-rm rt-off" data-rt-off="' + id + '" aria-label="Tirar ' + esc(w.display_name) + ' do registro" title="Tirar do registro">' + ICONS.trash + '</button>' +
      '<button type="button" class="rt-hd" data-rt-toggle="' + id + '" aria-expanded="' + p.open + '"><span class="rt-name">' + esc(w.display_name) + (p.fresh ? ' <span class="eq-pill is-ok">Nova</span>' : '') + '</span><span class="rt-sub" data-rt-sub="' + id + '">' + esc(subTxt(id)) + '</span></button>' +
      (V ? '<strong class="eq-num rt-sum" data-rt-sum="' + id + '"></strong>' : '') +
      '<button type="button" class="rt-chev" data-rt-toggle="' + id + '" aria-label="' + (p.open ? 'Recolher ' : 'Abrir ') + esc(w.display_name) + '">' + CHEV + '</button></div>' +
      '<div class="rt-body"><div>' +
      (V ? '<div class="rt-line rt-colh"><span>Serviço</span><span>Pagar por</span><span class="is-r">Valor</span><span></span></div>' : '') +
      lines + '<button type="button" class="rt-add" data-rt-add="' + id + '"><svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" aria-hidden="true"><path d="M12 5v14M5 12h14"/></svg>Fez mais alguma coisa</button></div></div></div>';
  }
  function segHtml(id, k) {
    var L = lineOf(id, k), key = id + ':' + k;
    var tabOk = k ? !!L.service_id : L.kind !== 'empreita', combOk = k ? true : L.kind !== 'empreita';
    return '<button type="button" class="' + (L.mode === 'tab' ? 'is-on' : '') + '" data-rt-mode="' + key + ':tab"' + (tabOk ? '' : ' disabled title="' + (k ? 'Este serviço não está na tabela' : 'Empreita: o valor entra no acerto') + '"') + '>Tabela</button>' +
      '<button type="button" class="' + (L.mode === 'comb' ? 'is-on is-amb' : '') + '" data-rt-mode="' + key + ':comb"' + (combOk ? '' : ' disabled title="Empreita: o valor entra no acerto"') + '>Combinado</button>';
  }
  function valHtml(id, k) {
    var L = lineOf(id, k), key = id + ':' + k;
    if (L.mode === 'comb') return '<div class="rt-val is-cb"><span aria-hidden="true">R$</span><input class="eq-in eq-num" inputmode="numeric" placeholder="0,00" data-rt-val="' + key + '" value="' + (L.value ? dec(L.value / 100) : '') + '" aria-label="Valor combinado"></div>';
    return '<div class="rt-val is-ro"><span aria-hidden="true">R$</span><div class="rt-box eq-num" data-rt-tab="' + key + '">' + esc(tabTxt(id, k)) + '</div></div>';
  }
  function lineHtml(id, k, desc) {
    var key = id + ':' + k;
    var rm = k ? '<button type="button" class="rt-rm" data-rt-rm="' + key + '" aria-label="Tirar este serviço">' + ICONS.trash + '</button>' : '<span></span>';
    if (!S.access.values) return '<div class="rt-line" data-rt-line="' + key + '"><div class="rt-desc">' + desc + '</div>' + rm + '</div>';
    return '<div class="rt-line' + (lineOf(id, k).mode === 'comb' ? ' is-cb' : '') + '" data-rt-line="' + key + '"><div class="rt-desc">' + desc + '</div><div class="rt-seg" role="group" aria-label="Pagar por" data-rt-seg="' + key + '">' + segHtml(id, k) + '</div><div data-rt-vcell="' + key + '">' + valHtml(id, k) + '</div>' + rm + '</div>';
  }
  function refreshLine(id, k) {
    var key = id + ':' + k, seg = dBody.querySelector('[data-rt-seg="' + key + '"]'), cell = dBody.querySelector('[data-rt-vcell="' + key + '"]');
    if (seg) { seg.innerHTML = segHtml(id, k); seg.parentNode.classList.toggle('is-cb', lineOf(id, k).mode === 'comb'); }
    if (cell) { cell.innerHTML = valHtml(id, k); var vi = cell.querySelector('[data-rt-val]'); if (vi) maskMoney(vi); }
    updateTotals();
  }
  function updateTotals() {
    if (!day || day.step !== 1) return;
    var total = 0, combs = 0;
    Object.keys(day.people).forEach(function (id) {
      var s = personSum(id); total += s; combs += combCount(id);
      var el = dBody.querySelector('[data-rt-sum="' + id + '"]'); if (el) el.textContent = brl(s);
      var sub = dBody.querySelector('[data-rt-sub="' + id + '"]'); if (sub) sub.textContent = subTxt(id);
    });
    var t = dFoot.querySelector('[data-rt-total]'), ts = dFoot.querySelector('[data-rt-totsub]');
    if (t) t.textContent = brl(total);
    if (ts) ts.textContent = combs ? plural(combs, 'valor combinado', 'valores combinados') + ' · o resto pela tabela' : 'Tudo pela tabela';
  }

  /* valores da tabela ao vivo: a prévia do servidor calcula (diária, fixo, produção, preço por pessoa/setor) */
  var liveT = null;
  function scheduleLive() { if (!S.access.values || !day) return; clearTimeout(liveT); liveT = setTimeout(runLive, 350); }
  function runLive() {
    if (!day || day.step !== 1) return;
    var body = dayPayload(true), map = dayPayload.keyMap;
    if (!body.people.length) { day.live = {}; return paintLive(); }
    var stamp = ++day.liveSeq;
    api('/equipe/apontar/previa', body).then(function (r) {
      if (!day || stamp !== day.liveSeq || !r.ok) return;
      day.live = {};
      r.preview.lines.forEach(function (l) { var k = map[l.key]; if (k) day.live[k] = l.amount; });
      paintLive();
    });
  }
  function paintLive() {
    dBody.querySelectorAll('[data-rt-tab]').forEach(function (el) { var p = el.dataset.rtTab.split(':'); el.textContent = tabTxt(p[0], Number(p[1])); });
    updateTotals();
  }
  function dayPayload(live) {
    var plots = {};
    Object.keys(day.plots).forEach(function (id) { plots[id] = { id: id === 'geral' ? null : Number(id), area: id === 'geral' ? 0 : (byId(S.plots, Number(id)) || {}).area, hours: day.plots[id].hours, quantity: day.plots[id].quantity }; });
    var keyMap = {};
    var people = orderedIds().map(function (id) {
      var p = day.people[id], q = p.kind === 'meia' ? 0.5 : (p.kind === 'hora' || p.kind === 'producao' ? String(p.quantity || '').replace(',', '.') : 1);
      if (live && !(Number(q) > 0)) q = 1; else keyMap[id + ':0'] = id + ':0';
      var row = { worker_id: Number(id), kind: p.kind, quantity: q };
      if (S.access.values && p.mode === 'comb' && p.kind !== 'empreita') row.unit_value = (p.value / 100) / (Number(q) || 1);
      if (live && p.mode === 'comb') delete keyMap[id + ':0'];
      var ex = [];
      p.extras.forEach(function (x, i) {
        var done = x.mode === 'comb' ? (x.what.trim() && x.value) : x.service_id;
        if (live && (!done || x.mode === 'comb')) return;
        ex.push(x.mode === 'comb' ? { what: x.what, service_id: x.service_id || null, value: x.value / 100 } : { what: x.what, service_id: x.service_id });
        keyMap[id + ':' + ex.length] = id + ':' + (i + 1);
      });
      row.extras = ex;
      return row;
    });
    dayPayload.keyMap = keyMap;
    var keyed = {};
    Object.keys(plots).forEach(function (k) { keyed[k] = plots[k]; });
    var manual = {};
    Object.keys(day.manual).forEach(function (k) { manual[k] = parseMoney(day.manual[k]); });
    var method = live ? 'igual' : day.method;
    return { day: day.day, service_id: day.service_id || null, plots: keyed, method: method, manual: method === 'manual' ? manual : null, people: people, notes: day.notes || '' };
  }

  /* listas suspensas: pessoas, setores e serviços a mais */
  function reduceMotion() { return window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches; }
  function setDrop(el, html) {
    if (!el) return;
    var input = el.parentNode.querySelector('input');
    if (html == null) { el.hidden = true; if (input) input.setAttribute('aria-expanded', 'false'); return; }
    var was = el.hidden;
    el.innerHTML = html; el.hidden = false; if (input) input.setAttribute('aria-expanded', 'true');
    if (was) {  // a lista inteira à vista, sem precisar rolar a gaveta
      var box = dBody.getBoundingClientRect(), r = el.getBoundingClientRect();
      if (r.bottom > box.bottom - 8) dBody.scrollBy({ top: Math.min(r.bottom - box.bottom + 16, r.top - box.top - 8), behavior: reduceMotion() ? 'auto' : 'smooth' });
    }
  }
  function qMatches() {
    var q = plain(day.q.trim());
    return S.workers.filter(function (w) { return w.is_active && !day.people[w.id] && (!q || plain(w.display_name + ' ' + (w.crew || '')).indexOf(q) >= 0); }).slice(0, 8);
  }
  function titleCase(t) { return t.trim().replace(/(^|\s)\S/g, function (c) { return c.toUpperCase(); }); }
  function drawQDrop() {
    var list = qMatches(), q = day.q.trim();
    var h = list.map(function (w) {
      var ini = w.display_name.split(/\s+/).map(function (x) { return x[0]; }).slice(0, 2).join('').toUpperCase();
      return '<button type="button" class="rt-opt" role="option" data-rt-pick="' + w.id + '"><span class="rt-av">' + esc(ini) + '</span><span class="rt-ot"><strong>' + esc(w.display_name) + '</strong><small>' + esc([S.worker_kinds[w.kind], w.crew].filter(Boolean).join(' · ')) + '</small></span></button>';
    }).join('');
    if (q && !list.length) h += '<div class="rt-none">Ninguém com “' + esc(q) + '” na equipe.' + (S.access.write ? ' Aperte Enter para cadastrar.' : '') + '</div>';
    if (!q && !list.length) h += '<div class="rt-none">Todas as pessoas ativas já estão marcadas.</div>';
    if (S.access.write) h += '<button type="button" class="rt-opt is-newp" data-rt-new><span class="rt-av is-add">+</span><span class="rt-ot"><strong>' + (q ? 'Cadastrar “' + esc(titleCase(q)) + '” como pessoa nova' : 'Cadastrar pessoa nova') + '</strong></span></button>';
    setDrop(dBody.querySelector('[data-rt-qdrop]'), h);
  }
  function pMatches() {
    var q = plain(day.pq.trim());
    return S.plots.filter(function (p) { return !q || plain(p.name).indexOf(q) >= 0; });
  }
  function drawPDrop() {
    var q = day.pq.trim(), h = '';
    if (!q) {
      var last = S.last_plots && S.last_plots.plot_ids.length ? S.last_plots : null;
      h += '<div class="rt-short">' + (last ? '<button type="button" class="eq-chip" data-rt-last>↺ Os mesmos do último dia · ' + esc(last.plot_ids.map(plotName).slice(0, 3).join(', ') + (last.plot_ids.length > 3 ? '…' : '')) + '</button>' : '') +
        '<button type="button" class="eq-chip" data-rt-geral>Geral da fazenda</button></div>';
    }
    var list = pMatches();
    h += list.map(function (p) {
      var on = !!day.plots[p.id];
      return '<label class="rt-opt rt-chk" role="option" aria-selected="' + on + '"><span class="dt-chk"><input type="checkbox" class="dt-check" data-rt-plot="' + p.id + '"' + (on ? ' checked' : '') + '></span><strong>' + esc(p.name) + '</strong><span class="rt-ha eq-num">' + (p.area ? dec(p.area, 1) + ' ha' : '') + '</span></label>';
    }).join('');
    if (!list.length) h += '<div class="rt-none">' + (S.plots.length ? 'Nenhum setor com “' + esc(q) + '”.' : 'Nenhum setor cadastrado. O custo vai para Geral da fazenda.') + '</div>';
    setDrop(dBody.querySelector('[data-rt-pdrop]'), h);
  }
  function xOpts(x) {
    var q = plain((x.what || '').trim());
    return S.services.filter(function (s) { return !q || plain(s.name).indexOf(q) >= 0; }).slice(0, 8);
  }
  function drawXDrop(key) {
    var p = key.split(':'), x = lineOf(p[0], Number(p[1]));
    if (!x) return;
    var list = xOpts(x), q = (x.what || '').trim(), exact = list.some(function (s) { return plain(s.name) === plain(q); });
    var h = list.length ? '<div class="rt-dh">Da tabela</div>' + list.map(function (s) {
      var r = svcPrice(s.id);
      return '<button type="button" class="rt-opt is-row" role="option" data-rt-xpick="' + key + '|' + s.id + '"><span>' + esc(s.name) + '</span><span class="eq-muted eq-num">' + (S.access.values && r ? brl(r.amount) + ' / ' + esc(unitWord(s)) : '') + '</span></button>';
    }).join('') : '';
    if (q && !list.length) h += '<div class="rt-nf"><svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true"><circle cx="11" cy="11" r="7"/><path d="m20 20-3.5-3.5"/></svg><span><strong>Não encontrado na tabela</strong><small>Este serviço não tem preço cadastrado.</small></span></div>';
    if (q && !exact && S.access.values) h += '<button type="button" class="rt-opt is-free" role="option" data-rt-xfree="' + key + '"><span class="rt-fi">+</span><span class="rt-ot"><strong>Usar “' + esc(q) + '”</strong><small>Com valor combinado: você digita quanto pagar</small></span></button>';
    if (!h) h = '<div class="rt-none">Digite o serviço.</div>';
    setDrop(dBody.querySelector('[data-rt-xdrop="' + key + '"]'), h);
  }
  function hideDrops(except) { dBody.querySelectorAll('.rt-drop').forEach(function (d) { if (d !== except) setDrop(d, null); }); }
  function xPick(key, sid) {
    var p = key.split(':'), x = lineOf(p[0], Number(p[1])), s = byId(S.services, Number(sid));
    x.service_id = s.id; x.what = s.name; x.mode = 'tab';
    var inp = dBody.querySelector('[data-rt-x="' + key + '"]'); if (inp) inp.value = s.name;
    hideDrops(); refreshLine(p[0], Number(p[1])); scheduleLive();
  }
  function xFree(key) {
    var p = key.split(':'), x = lineOf(p[0], Number(p[1]));
    x.service_id = null; x.mode = 'comb';
    hideDrops(); refreshLine(p[0], Number(p[1]));
    var vi = dBody.querySelector('[data-rt-val="' + key + '"]'); if (vi) vi.focus();
  }
  function togglePlot(id, on) {
    if (on) { if (id === 'geral') day.plots = {}; else delete day.plots.geral; day.plots[id] = {}; } else delete day.plots[id];
    if (day.method === 'manual') day.manual = {};
  }

  /* cadastro rápido de pessoa, por cima do formulário */
  function openQuick(name) {
    hideDrops();
    var kinds = ORDER.worker_kinds.map(function (k) { return '<button type="button" class="rt-kchip' + (k === 'diarista' ? ' is-on' : '') + '" data-rt-qk="' + k + '" aria-pressed="' + (k === 'diarista') + '">' + esc(S.worker_kinds[k]) + '</button>'; }).join('');
    drawerBox.insertAdjacentHTML('beforeend', '<div class="rt-veil" data-rt-veil><div class="rt-qc" role="dialog" aria-modal="true" aria-labelledby="rt-qc-t">' +
      '<div class="rt-qc-head"><div><h3 id="rt-qc-t">Pessoa nova</h3><p class="eq-muted">Só o básico. Ao salvar, ela já entra marcada no registro.</p></div><button type="button" class="eq-icon-btn" data-rt-qclose aria-label="Fechar">' + XS + '</button></div>' +
      '<div class="eq-grid2">' + field('Nome', '<input class="eq-in" data-rt-qn maxlength="160" value="' + esc(titleCase(name || '')) + '">') + field('Apelido (opcional)', '<input class="eq-in" data-rt-qa maxlength="80" placeholder="Como chamam">') + '</div>' +
      '<div class="eq-field"><span>Tipo</span><div class="rt-kinds" role="group" aria-label="Tipo">' + kinds + '</div></div>' +
      field('Telefone (opcional)', '<input class="eq-in" data-rt-qp inputmode="numeric" placeholder="(34) 99999-0000">') +
      '<p class="rt-qc-note">CPF, Pix e salário você completa depois, no cartão da pessoa.</p>' +
      '<div class="rt-qc-foot"><button type="button" class="sf-btn sf-btn-secondary" data-rt-qclose>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-rt-qsave>Salvar e marcar</button></div></div></div>');
    var veil = drawerBox.querySelector('[data-rt-veil]');
    maskWith(veil.querySelector('[data-rt-qp]'), fmtPhone);
    var nm = veil.querySelector('[data-rt-qn]'); nm.focus(); nm.setSelectionRange(nm.value.length, nm.value.length);
  }
  function closeQuick() { var v = drawerBox.querySelector('[data-rt-veil]'); if (v) v.remove(); var q = dBody.querySelector('[data-rt-q]'); if (q) q.focus(); }
  function saveQuick(btn) {
    var v = drawerBox.querySelector('[data-rt-veil]'), on = v.querySelector('.rt-kchip.is-on');
    var p = { name: v.querySelector('[data-rt-qn]').value.trim(), nickname: v.querySelector('[data-rt-qa]').value.trim(), kind: on ? on.dataset.rtQk : 'diarista', phone: v.querySelector('[data-rt-qp]').value };
    var box = v.querySelector('[data-rt-qerr]');
    var fail = function (m) { if (!box) { v.querySelector('.rt-qc-note').insertAdjacentHTML('beforebegin', '<div class="eq-info is-err" role="alert" data-rt-qerr></div>'); box = v.querySelector('[data-rt-qerr]'); } box.textContent = m; };
    if (!p.name) return fail('Digite o nome da pessoa.');
    if (p.phone && digits(p.phone).length < 10) return fail('Confira o telefone: DDD e número.');
    busy(btn, true);
    api('/equipe/pessoas', p).then(function (r) {
      if (!r.ok) { busy(btn, false); return fail(r.error); }
      return fetch('/equipe/dados?dia=' + encodeURIComponent(S.day), { credentials: 'same-origin', headers: { Accept: 'application/json' } })
        .then(function (x) { return x.json(); })
        .then(function (data) {
          if (data && data.farm) { S = data; render(); }
          var veil = drawerBox.querySelector('[data-rt-veil]'); if (veil) veil.remove();
          day.q = '';
          addPerson(byId(S.workers, r.worker_id), true);
          drawApontar(); hideDrops(); scheduleLive();
          var card = dBody.querySelector('[data-rt-card="' + r.worker_id + '"]'); if (card) card.scrollIntoView({ block: 'nearest', behavior: reduceMotion() ? 'auto' : 'smooth' });
          toast('Pessoa cadastrada e marcada');
        });
    });
  }

  /* eventos do formulário (chamados pelos tratadores gerais da página) */
  function rtClick(t, d) {
    if (d.rtPick) { addPerson(byId(S.workers, Number(d.rtPick))); day.q = ''; drawApontar(); scheduleLive(); var qi = dBody.querySelector('[data-rt-q]'); if (qi) qi.focus(); return true; }
    if (t.hasAttribute('data-rt-new')) { openQuick(day.q); return true; }
    if (t.hasAttribute('data-rt-qclose')) { closeQuick(); return true; }
    if (t.hasAttribute('data-rt-qsave')) { saveQuick(t); return true; }
    if (d.rtQk) { t.parentNode.querySelectorAll('.rt-kchip').forEach(function (b) { var on = b === t; b.classList.toggle('is-on', on); b.setAttribute('aria-pressed', on); }); return true; }
    if (d.rtToggle) {
      var p = day.people[d.rtToggle], card = dBody.querySelector('[data-rt-card="' + d.rtToggle + '"]');
      p.open = !p.open; card.classList.toggle('is-closed', !p.open);
      card.querySelectorAll('[data-rt-toggle]').forEach(function (b) { if (b.classList.contains('rt-hd')) b.setAttribute('aria-expanded', p.open); else b.setAttribute('aria-label', (p.open ? 'Recolher ' : 'Abrir ') + byId(S.workers, Number(d.rtToggle)).display_name); });
      updateTotals(); syncAll(); return true;
    }
    if (t.hasAttribute('data-rt-all')) {
      var open = !Object.keys(day.people).some(function (k) { return day.people[k].open; });
      Object.keys(day.people).forEach(function (k) { day.people[k].open = open; var c = dBody.querySelector('[data-rt-card="' + k + '"]'); if (c) c.classList.toggle('is-closed', !open); });
      updateTotals(); syncAll(); return true;
    }
    if (d.rtOff) {  // a lixeira tira a pessoa do registro, com a saída animada
      var gone = dBody.querySelector('[data-rt-card="' + d.rtOff + '"]'), drop = function () { delete day.people[d.rtOff]; drawApontar(); scheduleLive(); };
      if (gone && !reduceMotion()) { gone.classList.add('is-leaving'); setTimeout(drop, 220); } else drop();
      return true;
    }
    if (d.rtAdd) {
      var pp = day.people[d.rtAdd]; pp.open = true;
      pp.extras.push({ what: '', service_id: null, mode: 'tab', value: 0 });
      drawApontar();
      var xi = dBody.querySelector('[data-rt-x="' + d.rtAdd + ':' + pp.extras.length + '"]'); if (xi) xi.focus();
      return true;
    }
    if (d.rtRm) { var r = d.rtRm.split(':'); day.people[r[0]].extras.splice(Number(r[1]) - 1, 1); drawApontar(); scheduleLive(); return true; }
    if (d.rtMode) {
      var m = d.rtMode.split(':'), L = lineOf(m[0], Number(m[1]));
      if (L.mode === m[2]) return true;
      if (m[2] === 'comb' && !L.value) { var lv = day.live[m[0] + ':' + m[1]]; if (lv) L.value = Math.round(lv * 100); }
      L.mode = m[2]; refreshLine(m[0], Number(m[1]));
      if (m[2] === 'comb') { var vi = dBody.querySelector('[data-rt-val="' + m[0] + ':' + m[1] + '"]'); if (vi) { vi.focus(); vi.select(); } } else scheduleLive();
      return true;
    }
    if (d.rtXpick) { var xp = d.rtXpick.split('|'); xPick(xp[0], xp[1]); return true; }
    if (d.rtXfree) { xFree(d.rtXfree); return true; }
    if (d.rtUnplot) { togglePlot(d.rtUnplot, false); drawApontar(); scheduleLive(); return true; }
    if (t.hasAttribute('data-rt-last')) { day.plots = {}; S.last_plots.plot_ids.forEach(function (id) { day.plots[id] = {}; }); day.pOpen = false; day.pq = ''; drawApontar(); scheduleLive(); return true; }
    if (t.hasAttribute('data-rt-geral')) { day.plots = { geral: {} }; day.pOpen = false; day.pq = ''; drawApontar(); scheduleLive(); return true; }
    if (d.rtCmethod) return changeMethodOnCheck(d.rtCmethod), true;
    return false;
  }
  function syncAll() {
    var b = dBody.querySelector('[data-rt-all]');
    if (b) b.textContent = Object.keys(day.people).some(function (k) { return day.people[k].open; }) ? 'Recolher todos' : 'Abrir todos';
  }
  function rtInput(t) {
    if (t.matches('[data-rt-q]')) { day.q = t.value; drawQDrop(); return true; }
    if (t.matches('[data-rt-pq]')) { day.pq = t.value; day.pOpen = true; drawPDrop(); return true; }
    if (t.matches('[data-rt-x]')) {
      var p = t.dataset.rtX.split(':'), x = lineOf(p[0], Number(p[1])), hit = null;
      x.what = t.value;
      S.services.forEach(function (s) { if (plain(s.name) === plain(t.value.trim())) hit = s; });
      var was = x.mode;
      x.service_id = hit ? hit.id : null;
      if (!hit && S.access.values) x.mode = 'comb';
      if (hit && was === 'comb' && !x.value) x.mode = 'tab';
      if (x.mode !== was || S.access.values) refreshLine(p[0], Number(p[1]));
      drawXDrop(t.dataset.rtX);
      if (x.mode === 'tab') scheduleLive();
      return true;
    }
    if (t.matches('[data-rt-val]')) { var v = t.dataset.rtVal.split(':'); lineOf(v[0], Number(v[1])).value = cents(t.value); updateTotals(); return true; }
    if (t.matches('[data-rt-qty]')) { day.people[t.dataset.rtQty].quantity = t.value; scheduleLive(); return true; }
    return false;
  }
  function rtChange(t) {
    if (t.matches('[data-rt-plot]')) { togglePlot(t.dataset.rtPlot, t.checked); day.pOpen = true; drawApontar(); scheduleLive(); return true; }
    if (t.matches('[data-rt-kind]')) { var p = day.people[t.dataset.rtKind]; p.kind = t.value; if (p.kind === 'empreita') p.mode = 'tab'; drawApontar(); scheduleLive(); return true; }
    return false;
  }
  function rtKey(ev) {
    var t = ev.target;
    var veil = drawerBox.querySelector('[data-rt-veil]');
    if (veil && ev.key === 'Escape') { ev.preventDefault(); closeQuick(); return true; }
    if (veil && ev.key === 'Enter' && t.matches('[data-rt-qn],[data-rt-qa],[data-rt-qp]')) { ev.preventDefault(); saveQuick(veil.querySelector('[data-rt-qsave]')); return true; }
    if (t.matches('[data-rt-q]')) {
      var dq = dBody.querySelector('[data-rt-qdrop]');
      if (ev.key === 'Escape' && !dq.hidden) { ev.preventDefault(); setDrop(dq, null); return true; }
      if (ev.key === 'Enter') {
        ev.preventDefault();
        var list = qMatches();
        if (day.q.trim() && list.length) { addPerson(list[0]); day.q = ''; drawApontar(); scheduleLive(); var qi = dBody.querySelector('[data-rt-q]'); if (qi) qi.focus(); }
        else if (day.q.trim() && S.access.write) openQuick(day.q);
        return true;
      }
    }
    if (t.matches('[data-rt-pq]')) {
      if (ev.key === 'Escape' && day.pOpen) { ev.preventDefault(); day.pOpen = false; setDrop(dBody.querySelector('[data-rt-pdrop]'), null); return true; }
      if (ev.key === 'Backspace' && !t.value) { var ks = Object.keys(day.plots); if (ks.length) { togglePlot(ks[ks.length - 1], false); day.pOpen = true; drawApontar(); scheduleLive(); } return true; }
      if (ev.key === 'Enter') { ev.preventDefault(); var hit = day.pq.trim() && pMatches()[0]; if (hit && !day.plots[hit.id]) { togglePlot(String(hit.id), true); day.pq = ''; day.pOpen = true; drawApontar(); scheduleLive(); } return true; }
    }
    if (t.matches('[data-rt-x]')) {
      var dx = dBody.querySelector('[data-rt-xdrop="' + t.dataset.rtX + '"]');
      if (ev.key === 'Escape' && dx && !dx.hidden) { ev.preventDefault(); setDrop(dx, null); return true; }
      if (ev.key === 'Enter') {
        ev.preventDefault();
        var p = t.dataset.rtX.split(':'), x = lineOf(p[0], Number(p[1])), opts = xOpts(x);
        if (x.what.trim() && opts.length) xPick(t.dataset.rtX, opts[0].id);
        else if (x.what.trim() && S.access.values) xFree(t.dataset.rtX);
        return true;
      }
    }
    return false;
  }
  function rtFocus(t) {
    if (t.matches('[data-rt-q]')) { hideDrops(dBody.querySelector('[data-rt-qdrop]')); drawQDrop(); }
    else if (t.matches('[data-rt-pq]')) { day.pOpen = true; hideDrops(dBody.querySelector('[data-rt-pdrop]')); drawPDrop(); }
    else if (t.matches('[data-rt-x]')) { hideDrops(dBody.querySelector('[data-rt-xdrop="' + t.dataset.rtX + '"]')); drawXDrop(t.dataset.rtX); }
  }
  function rtBlur(t) {
    var box = t.closest('.rt-cbx');
    if (!box) return;
    setTimeout(function () {
      if (box.contains(document.activeElement)) return;
      if (t.matches('[data-rt-pq]')) day.pOpen = false;
      setDrop(box.querySelector('.rt-drop'), null);
    }, 150);
  }

  /* passo 2: conferir */
  function checkDay(btn) {
    var bad = null;
    if (!svcOf() && orderedIds().some(function (id) { return day.people[id].kind !== 'fixo'; })) {
      var sel = dBody.querySelector('[name="service_id"]'); if (sel) sel.focus();
      return err('Escolha o serviço do dia.');
    }
    orderedIds().forEach(function (id) {
      var p = day.people[id], w = byId(S.workers, Number(id));
      if (bad) return;
      if ((p.kind === 'hora' || p.kind === 'producao') && !(Number(String(p.quantity || '').replace(',', '.')) > 0)) bad = 'Informe ' + (p.kind === 'hora' ? 'as horas' : 'a quantidade') + ' de ' + w.display_name + '.';
      else if (S.access.values && p.mode === 'comb' && !p.value) bad = 'Digite o valor combinado de ' + w.display_name + '.';
      else p.extras.forEach(function (x) {
        if (bad) return;
        if (!x.what.trim()) bad = 'Escreva o que ' + w.display_name + ' fez a mais, ou tire a linha.';
        else if (x.mode === 'comb' && !x.value) bad = 'Digite o valor combinado de “' + x.what.trim() + '” para ' + w.display_name + '.';
        else if (x.mode === 'tab' && !x.service_id) bad = '“' + x.what.trim() + '” não está na tabela. Escolha um serviço da lista ou use valor combinado.';
      });
      if (bad) { p.open = true; var c = dBody.querySelector('[data-rt-card="' + id + '"]'); if (c) c.classList.remove('is-closed'); }
    });
    if (bad) return err(bad);
    preview(btn, false);
  }
  function preview(btn, keepStep) {
    busy(btn, true);
    // rateio manual ainda sem valores: calcula pela divisão igual e preenche os campos para a pessoa ajustar no Conferir
    var payload = dayPayload(), fill = day.method === 'manual' && !Object.keys(day.manual).length;
    if (fill) { payload.method = 'igual'; payload.manual = null; }
    api('/equipe/apontar/previa', payload).then(function (r) {
      busy(btn, false);
      if (!r.ok) return err(r.error);
      day.preview = r.preview; day.step = 2;
      if (fill) {
        r.preview.per_plot.forEach(function (p) { day.manual[p.plot_id == null ? 'geral' : p.plot_id] = dec(p.amount); });
        r.preview.method = 'manual';
      }
      drawApontar();
    });
  }
  function changeMethodOnCheck(m) {
    if (m === day.method) return;
    if (m === 'manual') { day.manual = {}; day.preview.per_plot.forEach(function (p) { day.manual[p.plot_id == null ? 'geral' : p.plot_id] = dec(p.amount); }); }
    day.method = m;
    preview(null, true);
  }
  function manualDiff() {
    var sum = Object.keys(day.manual).reduce(function (a, k) { return a + (parseMoney(day.manual[k]) || 0); }, 0);
    return { sum: sum, diff: Math.round((day.preview.total - sum) * 100) / 100 };
  }
  function drawConferir() {
    var pv = day.preview, svc = svcOf(), V = S.access.values, ids = Object.keys(day.plots);
    var h = '<div class="eq-steps"><span>1. Quem e o quê</span><span>›</span><span class="is-on">2. Conferir</span></div>';
    h += '<div class="eq-info is-info"><strong>' + esc(dayLabel(day.day)) + ' · ' + esc(ids.length ? ids.map(plotName).join(', ') : 'Geral da fazenda') + '</strong><br>' + plural(pv.people, 'pessoa', 'pessoas') + (V ? ' · ' + brl(pv.total) : '') + '</div>';
    pv.warnings.forEach(function (w) { h += '<div class="eq-info is-warn">' + esc(w) + '</div>'; });
    var groups = [], byW = {};
    pv.lines.forEach(function (l) { if (!byW[l.worker_id]) { byW[l.worker_id] = { name: l.name, lines: [], sum: 0 }; groups.push(byW[l.worker_id]); } byW[l.worker_id].lines.push(l); byW[l.worker_id].sum += l.amount || 0; });
    h += groups.map(function (g) {
      return '<div class="rt-card rt-ccard"><div class="rt-chead"><strong>' + esc(g.name) + '</strong>' + (V ? '<strong class="eq-num">' + brl(g.sum) + '</strong>' : '') + '</div>' +
        g.lines.map(function (l) {
          var what = l.what || ((svc ? svc.name : 'Sem serviço') + ' · ' + S.kinds[l.kind] + (l.kind === 'hora' || l.kind === 'producao' ? ' ' + qty(l.quantity) + ' ' + (l.unit_label || '') : ''));
          var tag = V ? (l.custom ? ' <span class="eq-pill is-warn">Combinado</span>' : ' <span class="eq-pill">tabela</span>') : '';
          return '<div class="rt-cline"><span>' + esc(what) + tag + (l.warning ? '<small class="rt-warn">' + esc(l.warning) + '</small>' : '') + '</span>' + (V ? '<span class="eq-num">' + brl(l.amount) + '</span>' : '') + '</div>';
        }).join('') + '</div>';
    }).join('');
    var manualBad = false;
    if (ids.length > 1) {
      var methods = ORDER.methods.filter(function (k) { return k === 'igual' || k === 'area' || (k === 'manual' && V) || k === day.method; });
      h += '<div class="rt-card rt-ccard"><div class="rt-chead"><strong>Custo por setor</strong><div class="eq-chips">' + methods.map(function (k) {
        return '<button type="button" class="eq-chip" aria-pressed="' + (pv.method === k) + '" data-rt-cmethod="' + k + '">' + esc(S.methods[k]) + '</button>';
      }).join('') + '</div></div>';
      if (pv.method === 'manual') {
        h += pv.per_plot.map(function (r) {
          var id = r.plot_id == null ? 'geral' : r.plot_id;
          return '<div class="rt-cline"><span>' + esc(plotName(id)) + '</span><div class="rt-val is-cb rt-mval"><span aria-hidden="true">R$</span><input class="eq-in eq-num" inputmode="numeric" data-manual="' + id + '" value="' + esc(day.manual[id] || '') + '" aria-label="Valor em ' + esc(plotName(id)) + '"></div></div>';
        }).join('');
        var md = manualDiff(); manualBad = Math.abs(md.diff) >= 0.005;
        h += '<div class="eq-split-sum ' + (manualBad ? 'is-err">' + (md.diff > 0 ? 'Faltam ' : 'Sobram ') + brl(Math.abs(md.diff)) + ' para fechar ' + brl(pv.total) : 'is-ok">Soma ' + brl(md.sum) + ' · igual ao total') + '</div>';
      } else {
        h += pv.per_plot.map(function (r) {
          var pct = V && pv.total ? dec((r.amount / pv.total) * 100, 0) + '%' : '';
          return '<div class="rt-cline"><span>' + esc(plotName(r.plot_id == null ? 'geral' : r.plot_id)) + ' <span class="eq-muted">' + pct + '</span></span>' + (V ? '<span class="eq-num">' + brl(r.amount) + '</span>' : '') + '</div>';
        }).join('');
        if (V) h += '<div class="eq-split-sum is-ok">Soma ' + brl(pv.total) + ' · igual ao total</div>';
      }
      h += '</div>';
    }
    h += '<p class="eq-muted">Valor combinado vale só para este registro; a tabela não muda. O custo entra nos setores agora e o pagamento acontece no acerto.</p>';
    var foot = '<div class="rt-foot"><div class="rt-foot-total">' + (V ? '<strong class="eq-num">' + brl(pv.total) + '</strong><span class="eq-muted">' + plural(pv.people, 'pessoa', 'pessoas') + '</span>' : '') + '</div>' +
      '<div class="rt-foot-btns"><button type="button" class="sf-btn sf-btn-secondary" data-day-back>Voltar</button><button type="button" class="sf-btn sf-btn-primary rt-go" data-day-confirm' + (manualBad ? ' disabled title="A soma dos setores precisa fechar no total"' : '') + '><span class="rt-spin" aria-hidden="true"></span><span>Confirmar</span></button></div></div>';
    openDrawer('Conferir o trabalho do dia', h, foot, function () {
      drawerBox.classList.add('is-wide');
      dBody.querySelectorAll('[data-manual]').forEach(maskMoney);
    });
  }
  function confirmDay(btn) {
    btn.disabled = true; btn.classList.add('is-busy'); btn.lastChild.textContent = 'Gravando…';
    var payload = dayPayload();
    payload.expected_total = S.access.values ? day.preview.total : null;
    api('/equipe/apontar', payload).then(function (r) {
      if (!r.ok) { btn.disabled = false; btn.classList.remove('is-busy'); btn.lastChild.textContent = 'Confirmar'; return err(r.error); }
      showSaved(r.saved);
    });
  }
  function showSaved(saved) {
    var pv = day.preview, V = S.access.values, ids = Object.keys(day.plots), when = day.day;
    var combs = pv.lines.filter(function (l) { return l.custom; }).length;
    drawerBox.insertAdjacentHTML('beforeend', '<div class="rt-ok" role="status" aria-live="polite">' +
      '<div class="rt-burst" aria-hidden="true"><i></i><i></i><i></i><i></i><i></i><i></i><i></i><i></i></div>' +
      '<svg class="rt-ok-ic" viewBox="0 0 72 72" width="88" height="88" aria-hidden="true"><circle class="rt-ok-c" cx="36" cy="36" r="32" fill="none" stroke="currentColor" stroke-width="4"/><path class="rt-ok-k" d="M22 37l10 10 19-21" fill="none" stroke="currentColor" stroke-width="5" stroke-linecap="round" stroke-linejoin="round"/></svg>' +
      '<h3 class="rt-ok-t">Trabalho registrado</h3>' +
      '<p class="rt-ok-s">' + plural(pv.people, 'pessoa', 'pessoas') + (V ? ' · ' + brl(pv.total) : '') + '<br>' + esc(dayLabel(when)) + ' · ' + esc(ids.length ? ids.map(plotName).join(', ') : 'Geral da fazenda') + '</p>' +
      '<div class="rt-ok-chips"><span class="eq-pill is-ok">Custo já nos setores</span>' + (V && combs ? '<span class="eq-pill is-warn">' + plural(combs, 'valor combinado', 'valores combinados') + '</span>' : '') + '<span class="eq-pill">Paga no acerto</span></div></div>');
    setTimeout(function () {
      drawer.classList.add('is-closing');
      setTimeout(function () {
        closeDrawer(); drawer.classList.remove('is-closing');
        ui.tab = 'dias'; reload(when);
      }, 450);
    }, 2300);
  }

  /* --- pessoa --- */
  function openPessoa(id) {
    var w = id ? byId(S.workers, id) : { kind: 'diarista' };
    var h = field('Nome', '<input class="eq-in" name="name" maxlength="160" required value="' + esc(w.name || '') + '">') +
      '<div class="eq-grid2">' + field('Apelido (opcional)', '<input class="eq-in" name="nickname" maxlength="80" value="' + esc(w.nickname || '') + '">') +
      field('Tipo', '<select class="eq-in" name="kind">' + options(ORDER.worker_kinds.map(function (k) { return [k, S.worker_kinds[k]]; }), w.kind) + '</select>') + '</div>' +
      '<div class="eq-grid2">' + field('Função (opcional)', '<input class="eq-in" name="role_title" maxlength="80" value="' + esc(w.role_title || '') + '">') +
      field('Equipe', '<select class="eq-in" name="crew_id">' + options(S.crews.map(function (c) { return [c.id, c.name]; }), w.crew_id, 'Sem equipe') + '<option value="__new">+ Nova equipe…</option></select>') + '</div>';
    if (S.access.values) h += '<div data-salary' + (w.kind === 'fixo' ? '' : ' hidden') + '>' + field('Salário mensal', '<div class="eq-money"><span aria-hidden="true">R$</span><input class="eq-in eq-num" name="monthly_salary" inputmode="numeric" placeholder="0,00" value="' + esc(w.monthly_salary ? dec(w.monthly_salary) : '') + '"></div>') + '</div>';
    if (S.access.personal) {
      h += '<div class="eq-section-title">Dados pessoais (opcional)</div><div class="eq-grid2">' + field('CPF', '<input class="eq-in eq-num" name="cpf" inputmode="numeric" maxlength="14" placeholder="000.000.000-00" autocomplete="off" value="' + esc(w.cpf || '') + '">') +
        field('Telefone', '<input class="eq-in eq-num" name="phone" inputmode="tel" maxlength="15" placeholder="(00) 00000-0000" autocomplete="off" value="' + esc(w.phone || '') + '">') + '</div>' +
        '<div class="eq-grid2">' + field('E-mail', '<input class="eq-in" name="email" type="email" maxlength="160" value="' + esc(w.email || '') + '">') +
        field('Chave Pix', '<input class="eq-in" name="pix_key" maxlength="140" value="' + esc(w.pix_key || '') + '">') + '</div>';
    } else if (S.access.write) {
      h += '<p class="eq-muted">CPF, telefone e Pix ficam com quem tem permissão para dados pessoais.</p>';
    }
    h += field('Observações (opcional)', '<textarea class="eq-in" name="notes" maxlength="2000">' + esc(w.notes || '') + '</textarea>');
    openDrawer(id ? 'Editar pessoa' : 'Nova pessoa', h, '<button type="button" class="sf-btn sf-btn-secondary" data-eq-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-save-person="' + (id || '') + '">Salvar</button>', function () {
      var s = dBody.querySelector('[name=monthly_salary]'); if (s) maskMoney(s);
      var sal = dBody.querySelector('[data-salary]');
      if (sal) dBody.querySelector('[name=kind]').addEventListener('change', function (e) { sal.hidden = e.target.value !== 'fixo'; if (!sal.hidden) sal.querySelector('input').focus(); });
      maskWith(dBody.querySelector('[name=cpf]'), fmtCpf); maskWith(dBody.querySelector('[name=phone]'), fmtPhone);
      dBody.querySelector('[name=crew_id]').addEventListener('change', function (e) {
        if (e.target.value !== '__new') return;
        var name = window.prompt('Nome da nova equipe');
        if (!name) { e.target.value = ''; return; }
        api('/equipe/equipes', { name: name }).then(function (r) {
          if (!r.ok) { e.target.value = ''; return err(r.error); }
          S.crews.push({ id: r.crew_id, name: name });
          var o = document.createElement('option'); o.value = r.crew_id; o.textContent = name; e.target.insertBefore(o, e.target.lastElementChild); e.target.value = r.crew_id;
        });
      });
    });
  }
  function savePessoa(btn, id) {
    var p = { id: id || null, name: val('name'), nickname: val('nickname'), kind: val('kind'), role_title: val('role_title'), crew_id: val('crew_id') === '__new' ? null : val('crew_id') || null, notes: val('notes') };
    if (S.access.values) p.monthly_salary = p.kind === 'fixo' ? parseMoney(val('monthly_salary')) : null;
    if (S.access.personal) { if (val('cpf') && !cpfOk(val('cpf'))) return err('CPF inválido. Confira os 11 números ou deixe em branco.'); if (val('phone') && digits(val('phone')).length < 10) return err('Confira o telefone: DDD e número.'); p.cpf = val('cpf'); p.phone = val('phone'); p.email = val('email'); p.pix_key = val('pix_key'); }
    if (!p.name.trim()) return err('Escreva o nome da pessoa.');
    busy(btn, true);
    api('/equipe/pessoas', p).then(function (r) {
      busy(btn, false);
      if (!r.ok) return err(r.error);
      closeDrawer(); toast(id ? 'Dados atualizados' : 'Pessoa cadastrada'); ui.person = r.worker_id; ui.tab = 'pessoas'; reload(S.day);
    });
  }

  /* --- serviço e valor --- */
  function openServico(id) {
    var s = id ? byId(S.services, id) : { unit: 'diaria' };
    var h = field('Nome do serviço', combo('name', 120, s.name, 'Digite para buscar: roçagem, capina…')) +
      '<div class="eq-grid2">' + field('Como é pago', '<select class="eq-in" name="unit">' + options(ORDER.service_units.map(function (k) { return [k, S.service_units[k]]; }), s.unit) + '</select>') +
      field('Medida da produção', combo('unit_label', 40, s.unit_label, 'litro, lata, balaio…')) + '</div>' +
      '<label class="eq-switch-row" for="eq-harv"><span><strong>É serviço de colheita</strong><small>Entra no custo da colheita, separado dos outros serviços.</small></span>' +
      '<input type="checkbox" class="eq-switch" role="switch" id="eq-harv" name="is_harvest"' + (s.is_harvest ? ' checked' : '') + '></label>';
    openDrawer(id ? 'Editar serviço' : 'Novo serviço', h, '<button type="button" class="sf-btn sf-btn-secondary" data-eq-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-save-service="' + (id || '') + '">Salvar</button>', function () {
      dBody.querySelectorAll('[data-combo]').forEach(initCombo);
      var nm = dBody.querySelector('[name=name]'), harv = dBody.querySelector('[name=is_harvest]');
      nm.addEventListener('combo-pick', function () {
        if (!id && /colheita|derri[cç]a|cata[cç][aã]o|abana[cç][aã]o|panha/i.test(nm.value)) harv.checked = true;
      });
    });
  }
  /* --- campo com sugestões: digita para buscar, mas pode manter o que digitou --- */
  var SUGGEST = {
    name: ['Roçagem', 'Roçada manual', 'Roçada mecanizada', 'Capina manual', 'Capina química', 'Trincha', 'Arruação', 'Esparramação', 'Varrição',
      'Colheita manual (derriça no pano)', 'Colheita mecanizada', 'Colheita semimecanizada', 'Repasse da colheita', 'Catação de café', 'Abanação',
      'Panha', 'Secagem no terreiro', 'Revolvimento no terreiro', 'Carregamento de café', 'Ensacamento', 'Beneficiamento',
      'Adubação manual', 'Adubação foliar', 'Calagem', 'Gessagem', 'Aplicação de defensivo', 'Pulverização costal', 'Pulverização tratorizada',
      'Controle de formiga', 'Desbrota', 'Poda', 'Recepa', 'Esqueletamento', 'Decote', 'Desponte', 'Arranquio de pés',
      'Plantio', 'Replantio', 'Coveamento', 'Sulcamento', 'Abertura de covas', 'Produção de mudas', 'Viveiro',
      'Irrigação', 'Manutenção da irrigação', 'Limpeza de canal', 'Conservação de curvas de nível', 'Terraceamento',
      'Cerca e manutenção de cerca', 'Construção', 'Manutenção de estradas', 'Limpeza de pasto', 'Ordenha', 'Trato de animais', 'Vaqueiro',
      'Operador de máquinas', 'Tratorista', 'Motorista', 'Serviços gerais', 'Vigia', 'Cozinheira', 'Diária de ajudante'],
    unit_label: ['litro', 'lata (20 litros)', 'balaio (60 litros)', 'medida (60 litros)', 'saco (60 kg)', 'saca beneficiada (60 kg)', 'quilo (kg)', 'arroba (15 kg)',
      'tonelada', 'caixa', 'bag', 'carreta', 'carga', 'cova', 'pé de café', 'muda', 'bandeja', 'metro', 'metro linear', 'rua', 'linha', 'hectare', 'alqueire', 'tarefa', 'hora']
  };
  function plain(t) { return String(t || '').toLowerCase().normalize('NFD').replace(/[̀-ͯ]/g, ''); }
  function combo(name, max, value, ph, src) {
    return '<div class="eq-combo" data-combo="' + name + '"' + (src ? ' data-src="' + src + '"' : '') + '><input class="eq-in" name="' + name + '" maxlength="' + max + '" value="' + esc(value || '') + '" placeholder="' + esc(ph) + '"' +
      ' role="combobox" aria-autocomplete="list" aria-expanded="false" aria-controls="eq-cb-' + name + '" autocomplete="off">' +
      '<ul class="eq-combo-list" id="eq-cb-' + name + '" role="listbox" hidden></ul></div>';
  }
  function initCombo(box) {
    var input = box.querySelector('input'), list = box.querySelector('ul'), all = SUGGEST[box.dataset.src || box.dataset.combo] || [], items = [], cur = -1;
    function close() { list.hidden = true; input.setAttribute('aria-expanded', 'false'); input.removeAttribute('aria-activedescendant'); cur = -1; }
    function mark(i) {
      cur = i;
      list.querySelectorAll('[role=option]').forEach(function (li, k) { li.classList.toggle('is-on', k === i); li.setAttribute('aria-selected', k === i ? 'true' : 'false'); });
      var on = list.querySelector('.is-on'); if (on) { input.setAttribute('aria-activedescendant', on.id); on.scrollIntoView({ block: 'nearest' }); }
    }
    function draw() {
      var q = plain(input.value).trim();
      items = all.filter(function (t) { return !q || plain(t).indexOf(q) >= 0; });
      items.sort(function (a, b) { return (plain(b).indexOf(q) === 0) - (plain(a).indexOf(q) === 0); });
      var typed = input.value.trim(), exact = items.some(function (t) { return plain(t) === plain(typed); });
      var html = items.slice(0, 40).map(function (t, i) {
        var lo = plain(t), at = q ? lo.indexOf(q) : -1;
        var label = at < 0 ? esc(t) : esc(t.slice(0, at)) + '<mark>' + esc(t.slice(at, at + q.length)) + '</mark>' + esc(t.slice(at + q.length));
        return '<li role="option" id="eq-cb-' + box.dataset.combo + '-' + i + '" data-v="' + esc(t) + '">' + label + '</li>';
      }).join('');
      if (typed && !exact) html += '<li class="eq-combo-keep" role="option" id="eq-cb-' + box.dataset.combo + '-k" data-v="' + esc(typed) + '">Usar “' + esc(typed) + '”</li>';
      if (!html) return close();
      list.innerHTML = html; list.hidden = false; input.setAttribute('aria-expanded', 'true'); mark(-1);
    }
    function pick(v) { input.value = v; close(); input.dispatchEvent(new Event('combo-pick')); }
    input.addEventListener('focus', draw);
    input.addEventListener('input', draw);
    input.addEventListener('keydown', function (ev) {
      var n = list.querySelectorAll('[role=option]').length;
      if (ev.key === 'ArrowDown') { ev.preventDefault(); if (list.hidden) draw(); else mark(Math.min(cur + 1, n - 1)); }
      else if (ev.key === 'ArrowUp') { ev.preventDefault(); mark(Math.max(cur - 1, 0)); }
      else if (ev.key === 'Enter' && !list.hidden && cur >= 0) { ev.preventDefault(); pick(list.querySelectorAll('[role=option]')[cur].dataset.v); }
      else if (ev.key === 'Escape' && !list.hidden) { ev.preventDefault(); ev.stopPropagation(); close(); }
      else if (ev.key === 'Tab') close();
    });
    list.addEventListener('mousedown', function (ev) { ev.preventDefault(); var li = ev.target.closest('[role=option]'); if (li) pick(li.dataset.v); });
    input.addEventListener('blur', function () { setTimeout(close, 120); });
  }
  function saveServico(btn, id) {
    busy(btn, true);
    api('/equipe/servicos', { id: id || null, name: val('name'), unit: val('unit'), unit_label: val('unit_label'), is_harvest: dBody.querySelector('[name=is_harvest]').checked }).then(function (r) {
      busy(btn, false);
      if (!r.ok) return err(r.error);
      closeDrawer(); toast('Serviço salvo'); ui.service = r.service_id; reload(S.day);
    });
  }
  function openValor(serviceId) {
    var s = byId(S.services, serviceId);
    var unit = s.unit === 'producao' ? 'producao' : (s.unit === 'hora' ? 'hora' : 'diaria');
    var h = '<div class="eq-info is-info">' + esc(s.name) + ' · ' + esc({ diaria: 'por dia', hora: 'por hora', producao: 'por ' + (s.unit_label || 'unidade') }[unit]) + '</div>' +
      '<div class="eq-grid2">' + field('Valor', '<input class="eq-in eq-num" name="amount" inputmode="numeric" placeholder="0,00">') +
      field('Vale a partir de', '<input type="date" class="eq-in" name="valid_from" value="' + esc(S.today) + '">') + '</div>' +
      field('Para quem', '<select class="eq-in" name="worker_id">' + options(S.workers.filter(function (w) { return w.is_active; }).map(function (w) { return [w.id, w.display_name]; }), '', 'Todos (valor padrão do serviço)') + '</select>') +
      '<p class="eq-muted">O valor anterior fica guardado até a véspera. Os dias já registrados não mudam.</p>';
    openDrawer('Novo valor', h, '<button type="button" class="sf-btn sf-btn-secondary" data-eq-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-save-rate="' + serviceId + '" data-unit="' + unit + '">Salvar valor</button>', function () { maskMoney(dBody.querySelector('[name=amount]')); });
  }
  function saveValor(btn) {
    busy(btn, true);
    api('/equipe/valores', { service_id: Number(btn.dataset.saveRate), unit: btn.dataset.unit, amount: parseMoney(val('amount')), valid_from: val('valid_from'), worker_id: val('worker_id') || null }).then(function (r) {
      busy(btn, false);
      if (!r.ok) return err(r.error);
      closeDrawer(); toast('Valor salvo'); reload(S.day);
    });
  }

  /* --- equipe --- */
  function openEquipe() {
    var h = field('Nome da equipe', '<input class="eq-in" name="name" maxlength="120" placeholder="Ex.: Turma do Zé, Equipe fixa">') +
      field('Encarregado ou responsável (opcional)', '<input class="eq-in" name="leader" maxlength="120">') +
      '<p class="eq-muted">Com a equipe cadastrada, dá para marcar todo mundo de uma vez ao registrar o trabalho.</p>';
    openDrawer('Nova equipe', h, '<button type="button" class="sf-btn sf-btn-secondary" data-eq-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-save-crew>Salvar</button>');
  }
  function saveEquipe(btn) {
    if (!val('name').trim()) return err('Dê um nome à equipe.');
    busy(btn, true);
    api('/equipe/equipes', { name: val('name'), leader: val('leader') }).then(function (r) {
      busy(btn, false);
      if (!r.ok) return err(r.error);
      closeDrawer(); toast('Equipe cadastrada'); reload(S.day);
    });
  }

  /* --- exportar --- */
  function openExport(format) {
    var first = S.today.slice(0, 8) + '01';
    var h = '<div class="eq-grid2">' + field('De', '<input type="date" class="eq-in" name="start" value="' + first + '" max="' + esc(S.today) + '">') +
      field('Até', '<input type="date" class="eq-in" name="end" value="' + esc(S.today) + '" max="' + esc(S.today) + '">') + '</div>' +
      '<p class="eq-muted">' + (format === 'pdf' ? 'Relatório com o resumo por pessoa e por setor e os dias registrados no período.' : 'Planilha com os dias registrados' + (S.access.values ? ', os vales e os acertos' : '') + ' no período, uma aba para cada.') +
      (S.access.values ? '' : ' Sem valores em R$, conforme a sua permissão.') + '</p>';
    openDrawer(format === 'pdf' ? 'Exportar PDF' : 'Exportar Excel', h, '<button type="button" class="sf-btn sf-btn-secondary" data-eq-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-export="' + format + '">Baixar ' + (format === 'pdf' ? 'PDF' : 'Excel') + '</button>');
  }
  function doExport(btn) {
    var s = val('start'), e = val('end');
    if (!s || !e || e < s) return err('Confira o período.');
    window.location.href = '/equipe/exportar.' + btn.dataset.export + '?de=' + encodeURIComponent(s) + '&ate=' + encodeURIComponent(e);
    closeDrawer();
  }

  /* --- vale --- */
  function openVale(workerId) {
    var h = field('Pessoa', '<select class="eq-in" name="worker_id">' + options(S.workers.filter(function (w) { return w.is_active; }).map(function (w) { return [w.id, w.display_name]; }), workerId || '', 'Escolha') + '</select>') +
      '<div data-vale-balance></div>' +
      '<div class="eq-grid2">' + field('Valor', '<input class="eq-in eq-num" name="amount" inputmode="numeric" placeholder="0,00">') +
      field('Dia', '<input type="date" class="eq-in" name="day" value="' + esc(S.today) + '" max="' + esc(S.today) + '">') + '</div>' +
      '<div class="eq-grid2">' + field('Forma', '<select class="eq-in" name="method">' + options([['PIX', 'Pix'], ['Dinheiro', 'Dinheiro'], ['Transferência', 'Transferência']], 'PIX') + '</select>') +
      field('Sai da conta', '<select class="eq-in" name="account_id">' + options((S.accounts || []).map(function (a) { return [a.id, a.name]; }), (S.accounts[0] || {}).id) + '</select>') + '</div>' +
      '<div data-vale-over></div><p class="eq-muted">O vale sai do caixa agora, como adiantamento (não é custo), e é abatido no acerto.</p>';
    openDrawer('Lançar vale', h, '<button type="button" class="sf-btn sf-btn-secondary" data-eq-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-save-vale>Lançar vale</button>', function () {
      maskMoney(dBody.querySelector('[name=amount]'));
      var showBal = function () {
        var w = byId(S.workers, Number(val('worker_id')));
        dBody.querySelector('[data-vale-balance]').innerHTML = w ? '<div class="eq-kv"><span>Saldo a receber hoje</span><strong class="eq-num">' + brl(w.to_receive) + '</strong></div>' : '';
        dBody.querySelector('[data-vale-over]').innerHTML = '';
      };
      dBody.querySelector('[name=worker_id]').addEventListener('change', showBal);
      dBody.querySelector('[name=amount]').addEventListener('input', function () { dBody.querySelector('[data-vale-over]').innerHTML = ''; });
      showBal();
    });
  }
  function saveVale(btn) {
    var ack = dBody.querySelector('[data-over-ack]');
    var p = { worker_id: val('worker_id'), amount: parseMoney(val('amount')), day: val('day'), method: val('method'), account_id: val('account_id') || null, confirm_over_balance: !!(ack && ack.checked) };
    if (!p.worker_id) return err('Escolha a pessoa.');
    if (!p.amount) return err('Digite o valor do vale.');
    if (ack && !ack.checked) return err('Marque a confirmação para lançar acima do saldo.');
    busy(btn, true);
    api('/equipe/vales', p).then(function (r) {
      busy(btn, false);
      if (r.over_balance && !r.ok) {
        dBody.querySelector('[data-vale-over]').innerHTML = '<div class="eq-over" role="alert"><strong class="eq-over-title">Adiantamento maior que o saldo</strong>' +
          '<div class="eq-kv" style="border-top:0"><span>Saldo atual</span><strong class="eq-num">' + brl(r.balance) + '</strong></div>' +
          '<div class="eq-kv"><span>Adiantamento</span><strong class="eq-num">' + brl(r.amount) + '</strong></div>' +
          '<div class="eq-kv"><span>Fica devendo</span><strong class="eq-num eq-neg">' + brl(r.debt) + '</strong></div>' +
          '<p class="eq-muted">A dívida passa para os próximos acertos; em cada um você escolhe abater tudo ou uma parte.</p>' +
          '<div class="eq-check-row"><span class="dt-chk"><input type="checkbox" class="dt-check" id="eq-over-ack" data-over-ack></span><label for="eq-over-ack"><strong>Confirmo o adiantamento acima do saldo</strong></label></div></div>';
        btn.textContent = 'Confirmar vale';
        return;
      }
      if (!r.ok) return err(r.error);
      closeDrawer(); toast('Vale lançado'); reload(S.day);
    });
  }

  /* --- acerto --- */
  var acerto = null;
  function openAcerto() {
    var start = S.summary.open_since || S.week_start;
    acerto = { start: start, end: S.today, deductions: {}, preview: null, when: 'due', due: S.today, account_id: (S.accounts[0] || {}).id };
    drawAcerto();
  }
  function drawAcerto() {
    var a = acerto, pv = a.preview;
    var h = '<div class="eq-grid2">' + field('De', '<input type="date" class="eq-in" name="start" value="' + esc(a.start) + '">') + field('Até', '<input type="date" class="eq-in" name="end" value="' + esc(a.end) + '" max="' + esc(S.today) + '">') + '</div>';
    if (!pv) {
      h += '<p class="eq-muted">Escolha o período e calcule. Só entram dias registrados que ainda não foram acertados.</p>';
      return openDrawer('Fazer acerto', h, '<button type="button" class="sf-btn sf-btn-secondary" data-eq-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-acerto-calc>Calcular</button>');
    }
    if (!pv.items.length) {
      h += '<div class="eq-info is-warn">Não há dias em aberto neste período.</div>';
      return openDrawer('Fazer acerto', h, '<button type="button" class="sf-btn sf-btn-secondary" data-eq-close>Fechar</button><button type="button" class="sf-btn sf-btn-primary" data-acerto-calc>Calcular de novo</button>');
    }
    h += '<div>' + pv.items.map(function (i) {
      var lines = '<div class="eq-row-sub">' + qty(i.days) + ' dias · trabalhado ' + brl(i.worked) + (i.fixed_adjustment ? ' · ajuste do mês ' + brl(i.fixed_adjustment) : '') + '</div>';
      var vale = i.advances_open > 0 ? '<div class="eq-split" style="border-top:0;padding-top:.25rem"><span class="eq-muted">Abater dos vales (' + brl(i.advances_open) + ' em aberto)</span><span></span><input class="eq-in is-sm eq-num" inputmode="numeric" data-deduct="' + i.worker_id + '" value="' + dec(i.deducted) + '" aria-label="Abater de ' + esc(i.name) + '"></div>' +
        (i.debt_after > 0 ? '<div class="eq-info is-warn" style="padding:.5rem .75rem">Continua devendo ' + brl(i.debt_after) + ' para o próximo acerto.</div>' : '') : '';
      return '<div class="eq-acerto-row"><div style="display:flex;justify-content:space-between;gap:.75rem"><strong>' + esc(i.name) + '</strong><strong class="eq-num">' + brl(i.net) + '</strong></div>' + lines + vale + '</div>';
    }).join('') + '<div class="eq-kv"><span><strong>Total a pagar</strong></span><strong class="eq-num">' + brl(pv.total_net) + '</strong></div></div>';
    h += '<div class="eq-section-title">Pagamento</div><div class="eq-chips">' +
      '<button type="button" class="eq-chip" aria-pressed="' + (a.when === 'due') + '" data-when="due">Fica em Contas a pagar</button>' +
      (S.access.pay ? '<button type="button" class="eq-chip" aria-pressed="' + (a.when === 'paid') + '" data-when="paid">Pago agora</button>' : '') + '</div>' +
      '<div class="eq-grid2">' + (a.when === 'due' ? field('Vence em', '<input type="date" class="eq-in" name="due" value="' + esc(a.due) + '">') : '') +
      field('Conta', '<select class="eq-in" name="account_id">' + options((S.accounts || []).map(function (x) { return [x.id, x.name]; }), a.account_id) + '</select>') + '</div>' +
      '<p class="eq-muted">Cada pessoa vira um lançamento no Financeiro (origem Equipe e diárias). Ele não soma de novo nos custos: o custo já veio do trabalho registrado. Os dias acertados ficam travados.</p>';
    openDrawer('Conferir acerto', h, '<button type="button" class="sf-btn sf-btn-secondary" data-acerto-back>Voltar</button><button type="button" class="sf-btn sf-btn-primary" data-acerto-confirm>Confirmar acerto de ' + brl(pv.total_net) + '</button>', function () {
      dBody.querySelectorAll('[data-deduct]').forEach(function (el) {
        maskMoney(el);
        el.addEventListener('change', function () { acerto.deductions[el.dataset.deduct] = parseMoney(el.value) || 0; calcAcerto(); });
      });
    });
  }
  function readAcerto() {
    var s = dBody.querySelector('[name=start]'), e = dBody.querySelector('[name=end]'), d = dBody.querySelector('[name=due]'), ac = dBody.querySelector('[name=account_id]');
    if (s) acerto.start = s.value; if (e) acerto.end = e.value; if (d) acerto.due = d.value; if (ac) acerto.account_id = ac.value;
  }
  function calcAcerto(btn) {
    readAcerto(); busy(btn, true);
    api('/equipe/acertos/previa', { start: acerto.start, end: acerto.end, deductions: acerto.deductions }).then(function (r) {
      busy(btn, false);
      if (!r.ok) return err(r.error);
      acerto.preview = r.preview; drawAcerto();
    });
  }
  function confirmAcerto(btn) {
    readAcerto(); busy(btn, true);
    api('/equipe/acertos', { start: acerto.start, end: acerto.end, deductions: acerto.deductions, expected_total: acerto.preview.total_net, payment_when: acerto.when, due_date: acerto.when === 'due' ? acerto.due : null, account_id: acerto.account_id }).then(function (r) {
      busy(btn, false);
      if (!r.ok) return err(r.error);
      closeDrawer(); toast('Acerto confirmado'); ui.tab = 'acertos'; ui.settlement = r.settlement_id; reload(S.day);
    });
  }

  /* --- recibo para assinar --- */
  function openSign(key) {
    var parts = key.split(':'), st = byId(S.settlements, Number(parts[0])), it = st.items.filter(function (i) { return i.worker_id === Number(parts[1]); })[0];
    var h = '<div class="eq-info is-info"><strong>' + esc(it.name) + '</strong> · ' + brl(it.net) + '<br>Recibo de ' + dmy(st.start).slice(0, 5) + ' a ' + dmy(st.end) + '</div>' +
      '<div class="eq-section-title">Enviar o link por</div><div class="eq-chips">' +
      '<button type="button" class="eq-chip" aria-pressed="' + (it.phone ? 'true' : 'false') + '" data-sign-ch="whatsapp"' + (it.phone ? '' : ' disabled') + '>WhatsApp</button>' +
      '<button type="button" class="eq-chip" aria-pressed="' + (!it.phone && it.email ? 'true' : 'false') + '" data-sign-ch="email"' + (it.email ? '' : ' disabled') + '>E-mail</button></div>' +
      (!it.phone && !it.email ? '<div class="eq-info is-warn">Cadastre o telefone ou o e-mail da pessoa para mandar o link. Ou baixe o recibo em PDF e assine no papel.</div>' : '') +
      '<p class="eq-muted">A pessoa recebe um link só dela, válido por 15 dias, confirma a identidade com um código e aceita o termo antes de assinar. O SiSFarm guarda as evidências. É assinatura eletrônica, não assinatura digital ICP-Brasil.</p>';
    openDrawer('Enviar recibo para assinar', h, '<button type="button" class="sf-btn sf-btn-secondary" data-eq-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-sign-send="' + key + '"' + (it.phone || it.email ? '' : ' disabled') + '>Enviar link</button>');
  }
  function sendSign(btn) {
    var parts = btn.dataset.signSend.split(':'), on = dBody.querySelector('[data-sign-ch][aria-pressed="true"]');
    if (!on) return err('Escolha como enviar.');
    busy(btn, true);
    api('/equipe/acertos/assinatura', { id: Number(parts[0]), worker_id: Number(parts[1]), channel: on.dataset.signCh }).then(function (r) {
      busy(btn, false);
      if (!r.ok) return err(r.error);
      if (r.whatsapp_share_url && !r.sent) window.open(r.whatsapp_share_url, '_blank', 'noopener');
      closeDrawer(); toast(r.sent ? 'Link de assinatura enviado' : 'Documento criado. Envie o link pelo WhatsApp que abriu.'); reload(S.day);
    });
  }

  function closePMenus(except) {
    root.querySelectorAll('[data-eq-pmenu][open]').forEach(function (m) { if (m !== except) { m.open = false; var x = m.querySelector('.eq-pm-del'); if (x) x.classList.remove('is-why'); } });
  }
  document.addEventListener('click', function (ev) { closePMenus(ev.target.closest ? ev.target.closest('[data-eq-pmenu]') : null); });
  document.addEventListener('keydown', function (ev) {
    var m = ev.key === 'Escape' && root.querySelector('[data-eq-pmenu][open]');
    if (m) { closePMenus(); m.querySelector('summary').focus(); }
  });
  function copyText(btn, text, label) {
    var done = function () {
      btn.innerHTML = ICONS.check; btn.classList.add('is-done'); toast(label + ' copiado');
      setTimeout(function () { btn.innerHTML = ICONS.copy; btn.classList.remove('is-done'); }, 1600);
    };
    var fail = function () { toast('Não deu para copiar. Selecione o texto e copie.'); };
    if (navigator.clipboard && window.isSecureContext) return navigator.clipboard.writeText(text).then(done, fail);
    var ta = document.createElement('textarea'); ta.value = text; ta.setAttribute('readonly', ''); ta.className = 'eq-copy-tmp';
    document.body.appendChild(ta); ta.select();
    try { if (document.execCommand('copy')) done(); else fail(); } catch (e) { fail(); }
    ta.remove();
  }

  /* --- confirmações simples --- */
  function confirmBox(title, text, label, danger, run) {
    openDrawer(title, '<p>' + esc(text) + '</p>', '<button type="button" class="sf-btn sf-btn-secondary" data-eq-close>Voltar</button><button type="button" class="sf-btn sf-btn-primary" data-run-confirm' + (danger ? ' data-danger' : '') + '>' + esc(label) + '</button>');
    confirmBox.run = run;
  }
  function simple(url, payload, msg) {
    return function (btn) {
      busy(btn, true);
      api(url, payload).then(function (r) { busy(btn, false); if (!r.ok) return err(r.error); closeDrawer(); toast(msg); reload(S.day); });
    };
  }

  /* ---------- eventos ---------- */
  root.addEventListener('click', function (ev) {
    var t = ev.target.closest('button,[data-contract],[data-person],[data-goto-day],[data-settlement],[data-service],[data-fx-open]');
    if (!t || !root.contains(t)) return;
    var d = t.dataset;
    if (t.hasAttribute('data-eq-close')) return closeDrawer();
    if (empClick(t, d)) return;
    if (day && !drawer.hidden && rtClick(t, d)) return;
    if (d.tab) { ui.tab = d.tab; history.replaceState(null, '', '?aba=' + d.tab); return render(); }
    if (d.eqOpen === 'apontar') return openApontar();
    if (d.eqOpen === 'pessoa') return openPessoa(null);
    if (d.eqOpen === 'vale') return openVale(null);
    if (d.eqOpen === 'acerto') return openAcerto();
    if (d.eqOpen === 'servico') return openServico(null);
    if (d.eqOpen === 'equipe') return openEquipe();
    if (d.eqOpen === 'custo-fixo') { ui.tab = 'valores'; ui.service = 'fixos'; history.replaceState(null, '', '?aba=valores'); render(); var fx = body.querySelector('.fx-side'); if (fx) fx.scrollIntoView({ block: 'nearest' }); return; }
    if (d.eqOpen === 'exportar') return openExport(d.format);
    if (d.person) { ui.person = Number(d.person); return render(); }
    if (d.gotoDay) return reload(d.gotoDay);
    if (d.dayStep) return reload(addDays(S.day, Number(d.dayStep)));
    if (d.kindFilter) { ui.kind = d.kindFilter; return render(); }
    if (d.settlement) { ui.settlement = Number(d.settlement); return render(); }
    if (t.hasAttribute('data-fx-open')) { ui.service = 'fixos'; return render(); }
    if (d.service && !d.editService) { ui.service = Number(d.service); return render(); }
    if (d.copy != null) return copyText(t, d.copy, d.copyLabel);
    if (t.hasAttribute('data-del-why')) { t.parentNode.classList.toggle('is-why'); return; }
    if (d.deletePerson) { var dw = byId(S.workers, Number(d.deletePerson)); closePMenus(); return confirmBox('Excluir pessoa', dw.display_name + ' será excluído de vez. Como não tem nenhum lançamento, nada mais no sistema é afetado. Não dá para desfazer.', 'Excluir', true, function (btn) {
      busy(btn, true);
      api('/equipe/pessoas/excluir', { id: dw.id }).then(function (r) { busy(btn, false); if (!r.ok) return err(r.error); closeDrawer(); toast(dw.display_name + ' foi excluído'); ui.person = null; reload(S.day); });
    }); }
    if (d.toggleActive || d.editPerson || d.valeFor || d.rtFor) closePMenus();
    if (d.editPerson) return openPessoa(Number(d.editPerson));
    if (d.valeFor) return openVale(Number(d.valeFor));
    if (d.rtFor) return openApontar(Number(d.rtFor));
    if (d.editService) return openServico(Number(d.editService));
    if (d.newRate) return openValor(Number(d.newRate));
    if (d.toggleActive) { var w = byId(S.workers, Number(d.toggleActive)); return confirmBox(w.is_active ? 'Inativar pessoa' : 'Reativar pessoa', w.is_active ? w.display_name + ' sai da lista do registro de trabalho. O histórico continua guardado.' : w.display_name + ' volta para a lista do registro de trabalho.', w.is_active ? 'Inativar' : 'Reativar', w.is_active, simple('/equipe/pessoas/situacao', { id: w.id, active: !w.is_active }, w.is_active ? 'Pessoa inativada' : 'Pessoa reativada')); }
    if (d.cancelEntry) return confirmBox('Cancelar este dia', 'O dia desta pessoa deixa de contar no custo dos setores. O registro fica no histórico como cancelado.', 'Cancelar o dia', true, simple('/equipe/apontamentos/cancelar', { id: Number(d.cancelEntry) }, 'Dia cancelado'));
    if (d.cancelAdvance) return confirmBox('Estornar vale', 'O vale é estornado no Financeiro e sai do saldo da pessoa.', 'Estornar vale', true, simple('/equipe/vales/cancelar', { id: Number(d.cancelAdvance) }, 'Vale estornado'));
    if (d.cancelSettlement) return confirmBox('Cancelar acerto', 'Os dias voltam a ficar em aberto e os lançamentos do Financeiro são estornados. Só é possível antes de qualquer pagamento.', 'Cancelar acerto', true, simple('/equipe/acertos/cancelar', { id: Number(d.cancelSettlement) }, 'Acerto cancelado'));
    if (d.paySettlement) { var st = byId(S.settlements, Number(d.paySettlement)); var tot = st.items.filter(function (i) { return !i.paid; }).reduce(function (a, i) { return a + i.net; }, 0); return confirmBox('Confirmar pagamento', 'Registra hoje o pagamento de ' + brl(tot) + ' deste acerto, na conta escolhida no acerto. Dá para desfazer em Contas a pagar.', 'Confirmar pagamento', false, simple('/equipe/acertos/pagar', { id: st.id }, 'Pagamento registrado')); }
    if (t.hasAttribute('data-run-confirm')) return confirmBox.run(t);
    // gaveta: apontar
    if (d.method) { day.method = d.method; return drawApontar(); }
    if (d.crew) { S.workers.forEach(function (w) { if (w.is_active && w.crew_id === Number(d.crew) && !day.people[w.id]) addPerson(w); }); drawApontar(); return scheduleLive(); }
    if (t.hasAttribute('data-day-check')) return checkDay(t);
    if (t.hasAttribute('data-day-back')) { day.step = 1; drawApontar(); return scheduleLive(); }
    if (t.hasAttribute('data-day-confirm')) {
      if (day.method === 'manual' && Object.keys(day.plots).length > 1) {
        var sum = Object.keys(day.manual).reduce(function (a, k) { return a + (parseMoney(day.manual[k]) || 0); }, 0);
        if (Math.abs(sum - day.preview.total) >= 0.005) return err('A soma dos setores precisa fechar no total.');
      }
      return confirmDay(t);
    }
    if (d.savePerson !== undefined) return savePessoa(t, d.savePerson ? Number(d.savePerson) : null);
    if (d.saveService !== undefined) return saveServico(t, d.saveService ? Number(d.saveService) : null);
    if (d.saveRate) return saveValor(t);
    if (t.hasAttribute('data-fx-save')) return fxSave(t);
    if (t.hasAttribute('data-fx-help')) { ui.fxHelp = !ui.fxHelp; render(); var hb = body.querySelector('[data-fx-help]'); if (hb) hb.focus(); return; }
    if (t.hasAttribute('data-fx-trocar')) { ui.fxList = true; render(); var on = body.querySelector('.fx-opt.is-on') || body.querySelector('.fx-opt'); if (on) on.focus(); return; }
    if (d.fxOpt) {
      var cur = fxCur(), k = d.fxOpt;
      ui.fxPick = k === cur.k && !FX_LIM[k] ? null : { k: k, n: k === cur.k ? cur.n : (k === 'horas' ? 220 : 26) };
      ui.fxList = false; render();
      var nf = body.querySelector('[data-fx-n]') || body.querySelector('[data-fx-trocar]'); if (nf) nf.focus();
      return;
    }
    if (d.fxStep) {
      var pk = fxPick(), lim = FX_LIM[pk.k], nv = Math.min(lim[1], Math.max(lim[0], fxN(pk) + Number(d.fxStep)));
      ui.fxPick = { k: pk.k, n: nv }; var ni = body.querySelector('[data-fx-n]'); if (ni) ni.value = nv; return fxLive();
    }
    if (t.hasAttribute('data-fx-missing')) { ui.tab = 'pessoas'; ui.kind = 'fixo'; ui.filter = 'ativos'; ui.q = ''; history.replaceState(null, '', '?aba=pessoas'); return render(); }
    if (t.hasAttribute('data-fx-cancel')) { ui.fxPick = null; ui.fxList = false; ui.fxFrom = null; return render(); }
    if (t.hasAttribute('data-fx-next-edit')) {
      var nx = S.fixed_rule.next; ui.fxPick = { k: nx.criterion, n: nx.divisor }; ui.fxFrom = nx.valid_from; ui.fxList = false; ui.fxUndo = false; render();
      var nf2 = body.querySelector('[data-fx-n]') || body.querySelector('[data-fx-from]'); if (nf2) nf2.focus(); return;
    }
    if (t.hasAttribute('data-fx-undo')) { ui.fxUndo = true; render(); var un = body.querySelector('[data-fx-undo-no]'); if (un) un.focus(); return; }
    if (t.hasAttribute('data-fx-undo-no')) { ui.fxUndo = false; return render(); }
    if (t.hasAttribute('data-fx-undo-yes')) {
      busy(t, true);
      return api('/equipe/custo-fixo/desfazer', {}).then(function (r) {
        busy(t, false); if (!r.ok) { toast(r.error); return; }
        ui.fxUndo = false; ui.fxPick = null; ui.fxFrom = null; toast('Mudança agendada desfeita'); reload(S.day);
      });
    }
    if (t.hasAttribute('data-save-vale')) return saveVale(t);
    if (t.hasAttribute('data-acerto-calc')) return calcAcerto(t);
    if (t.hasAttribute('data-acerto-back')) { acerto.preview = null; return drawAcerto(); }
    if (t.hasAttribute('data-acerto-confirm')) return confirmAcerto(t);
    if (d.when) { readAcerto(); acerto.when = d.when; return drawAcerto(); }
    if (d.sign) return openSign(d.sign);
    if (t.hasAttribute('data-save-crew')) return saveEquipe(t);
    if (d.export) return doExport(t);
    if (d.signCh) { dBody.querySelectorAll('[data-sign-ch]').forEach(function (b) { b.setAttribute('aria-pressed', b === t ? 'true' : 'false'); }); return; }
    if (d.signSend) return sendSign(t);
  });
  root.addEventListener('keydown', function (ev) {
    if (day && !drawer.hidden && rtKey(ev)) return;
    if (ev.key === 'Escape' && !drawer.hidden) return closeDrawer();
    if ((ev.key === 'Enter' || ev.key === ' ') && ev.target.matches('[role=button][tabindex]')) { ev.preventDefault(); ev.target.click(); }
  });
  root.addEventListener('focusin', function (ev) { if (day && !drawer.hidden && day.step === 1) rtFocus(ev.target); });
  root.addEventListener('focusout', function (ev) { if (day && !drawer.hidden) rtBlur(ev.target); });
  root.addEventListener('mousedown', function (ev) { if (ev.target.closest('.rt-drop')) ev.preventDefault(); });
  /* barra de rolagem: aparece ao rolar e some sozinha */
  dBody.addEventListener('scroll', function () { dBody.classList.add('is-scrolling'); clearTimeout(dBody._sb); dBody._sb = setTimeout(function () { dBody.classList.remove('is-scrolling'); }, 1200); }, { passive: true });
  root.addEventListener('input', function (ev) {
    var t = ev.target;
    if (empInput(t)) return;
    if (t.matches('[data-fx-q]')) { ui.fxQ = t.value; var fb = body.querySelector('[data-fx-bands]'); if (fb) fb.innerHTML = fxListHtml(); return; }
    if (t.matches('[data-fx-n]')) { t.value = t.value.replace(/\D/g, '').slice(0, 3); ui.fxPick = { k: fxPick().k, n: t.value === '' ? null : Number(t.value) }; return fxLive(); }
    if (t.matches('[data-search]')) { ui.q = t.value; var pos = t.selectionStart; render(); var n = root.querySelector('[data-search]'); n.focus(); n.setSelectionRange(pos, pos); }
    if (day && !drawer.hidden && rtInput(t)) return;
    if (t.matches('[data-plot-w]')) day.plots[t.dataset.plotW][t.dataset.key] = t.value.replace(',', '.');
    if (t.matches('[data-manual]')) {
      day.manual[t.dataset.manual] = t.value;
      var sum = Object.keys(day.manual).reduce(function (a, k) { return a + (parseMoney(day.manual[k]) || 0); }, 0);
      var diff = Math.round((day.preview.total - sum) * 100) / 100, box = dBody.querySelector('.eq-split-sum');
      if (box) { box.className = 'eq-split-sum ' + (Math.abs(diff) < 0.005 ? 'is-ok' : 'is-err'); box.textContent = Math.abs(diff) < 0.005 ? 'Soma ' + brl(sum) + ' · igual ao total' : (diff > 0 ? 'Faltam ' : 'Sobram ') + brl(Math.abs(diff)) + ' para fechar ' + brl(day.preview.total); }
      var go = dFoot.querySelector('[data-day-confirm]');
      if (go) { go.disabled = Math.abs(diff) >= 0.005; go.title = go.disabled ? 'A soma dos setores precisa fechar no total' : ''; }
    }
    if (t.name === 'notes' && day && !drawer.hidden && dTitle.textContent === 'Registrar trabalho') day.notes = t.value;
  });
  root.addEventListener('change', function (ev) {
    var t = ev.target;
    if (empInput(t)) return;
    if (t.matches('[data-status]')) { ui.filter = t.value; render(); var st = root.querySelector('[data-status]'); if (st) st.focus(); return; }
    if (t.matches('[data-day-pick]') && t.value) return reload(t.value);
    if (drawer.hidden || !day || dTitle.textContent !== 'Registrar trabalho') return;
    if (rtChange(t)) return;
    if (t.name === 'day') { day.day = t.value; return scheduleLive(); }
    if (t.name === 'service_id') { day.service_id = t.value; var svc = svcOf(); Object.keys(day.people).forEach(function (id) { day.people[id].kind = defaultKind(byId(S.workers, Number(id)), svc); }); if (day.method === 'producao' && !(svc && svc.unit === 'producao')) day.method = 'igual'; drawApontar(); return scheduleLive(); }
  });

  render();
})();
