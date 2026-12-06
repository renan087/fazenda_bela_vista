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
  var ui = { tab: params.get('aba') || 'dias', q: '', filter: 'ativos', person: null, settlement: null, service: null };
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

  function filteredWorkers() {
    var q = ui.q.trim().toLowerCase();
    return S.workers.filter(function (w) {
      if (ui.filter === 'ativos' && !w.is_active) return false;
      if (ui.filter === 'inativos' && w.is_active) return false;
      return !q || (w.display_name + ' ' + (w.crew || '') + ' ' + (w.role_title || '')).toLowerCase().indexOf(q) >= 0;
    });
  }

  function tabPessoas() {
    var list = filteredWorkers();
    var head = '<input type="search" class="eq-search" placeholder="Buscar pessoa ou equipe" value="' + esc(ui.q) + '" data-search aria-label="Buscar pessoa ou equipe">' +
      '<div class="eq-chips">' + [['ativos', 'Ativos'], ['inativos', 'Inativos'], ['todos', 'Todos']].map(function (f) {
        return '<button type="button" class="eq-chip" aria-pressed="' + (ui.filter === f[0]) + '" data-filter="' + f[0] + '">' + f[1] + '</button>';
      }).join('') + '</div>';
    var rows = list.map(function (w) {
      var end = S.access.values ? (w.debt > 0 ? '<span class="eq-pill is-err">Deve ' + brl(w.debt) + '</span>' : '<div class="eq-row-end eq-num">' + brl(w.to_receive) + '</div>') : (w.is_active ? '' : '<span class="eq-pill">Inativo</span>');
      var sub = [S.worker_kinds[w.kind], w.crew, w.last_day ? 'último dia ' + dmy(w.last_day).slice(0, 5) : 'sem trabalho registrado'].filter(Boolean).join(' · ');
      return '<div class="eq-row is-click' + (ui.person === w.id ? ' is-on' : '') + '" data-person="' + w.id + '" tabindex="0" role="button"><div class="min-w-0"><div class="eq-row-title">' + esc(w.display_name) + '</div><div class="eq-row-sub">' + esc(sub) + '</div></div>' + end + '</div>';
    });
    var empty = S.workers.length ? 'Ninguém encontrado com esse filtro.' : 'Cadastre a primeira pessoa. Só o nome é obrigatório.';
    return listCard(plural(list.length, 'pessoa', 'pessoas'), head, rows, empty) + personSide();
  }

  var SV = function (d) { return '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + d + '</svg>'; };
  var ICONS = {
    dots: '<svg viewBox="0 0 24 24" width="20" height="20" fill="currentColor" aria-hidden="true"><circle cx="5" cy="12" r="1.8"/><circle cx="12" cy="12" r="1.8"/><circle cx="19" cy="12" r="1.8"/></svg>',
    edit: SV('<path d="M4 20h4L19 9a2.8 2.8 0 0 0-4-4L4 16z"/><path d="m13.5 6.5 4 4"/>'),
    cash: SV('<rect x="3" y="6" width="18" height="12" rx="2.5"/><circle cx="12" cy="12" r="2.4"/>'),
    pause: SV('<circle cx="12" cy="12" r="9"/><path d="M10 9v6M14 9v6"/>'),
    play: SV('<circle cx="12" cy="12" r="9"/><path d="m10 8.5 5 3.5-5 3.5z"/>'),
    trash: SV('<path d="M4 7h16M10 11v6M14 11v6M6 7l1 12a2 2 0 0 0 2 2h6a2 2 0 0 0 2-2l1-12M9 7V4h6v3"/>'),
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
      if (S.access.write && S.access.values && w.is_active) menu += it('data-comb-for="' + w.id + '"', 'coin', 'Valor combinado');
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
    var rows = S.services.map(function (s) {
      var cur = currentRates(s.id);
      var general = cur.filter(function (r) { return !r.worker_id && !r.plot_id; })[0];
      var special = cur.length - (general ? 1 : 0);
      var unitTxt = { diaria: 'por dia', hora: 'por hora', producao: 'por ' + (s.unit_label || 'unidade') }[general ? general.unit : 'diaria'];
      return '<div class="eq-row is-click' + (ui.service === s.id ? ' is-on' : '') + '" data-service="' + s.id + '" tabindex="0" role="button"><div class="min-w-0"><div class="eq-row-title">' + esc(s.name) + '</div><div class="eq-row-sub">' +
        esc(general ? 'desde ' + dmy(general.valid_from) + (special ? ' · ' + plural(special, 'valor especial', 'valores especiais') : '') : 'Sem valor: o trabalho registrado fica com custo zero') + '</div></div>' +
        '<div class="eq-row-end eq-num">' + (general ? brl(general.amount) + ' <span class="eq-muted">' + esc(unitTxt) + '</span>' : '<span class="eq-pill is-warn">Definir</span>') + '</div></div>';
    });
    return listCard('Serviços e valores', '', rows, 'Cadastre os serviços para definir quanto se paga por cada um.') + valoresSide();
  }

  function valoresSide() {
    var s = ui.service && byId(S.services, ui.service);
    var h = '<aside class="eq-card eq-side">';
    if (s) {
      var hist = (S.rates || []).filter(function (r) { return r.service_id === s.id; });
      h += '<h3>' + esc(s.name) + '</h3><div>' + (hist.length ? hist.map(function (r) {
        var who = r.worker_id ? workerName(r.worker_id) : 'Todos';
        return '<div class="eq-kv"><span>' + esc(who) + ' · ' + dmy(r.valid_from) + (r.valid_until ? ' a ' + dmy(r.valid_until) : ' em diante') + '</span><strong class="eq-num">' + brl(r.amount) + '</strong></div>';
      }).join('') : '<p class="eq-muted">Ainda sem valor.</p>') + '</div>' +
        '<div style="display:flex;gap:.5rem;flex-wrap:wrap"><button type="button" class="sf-btn sf-btn-primary" data-new-rate="' + s.id + '">Novo valor</button><button type="button" class="eq-link" data-edit-service="' + s.id + '">Editar serviço</button></div>' +
        '<p class="eq-muted">Um valor novo vale da data de início em diante. Os dias já registrados guardam o valor da época.</p><hr class="eq-hr">';
    }
    var f = S.fixed_rule;
    h += '<h3>Custo do dia dos fixos</h3><div class="eq-chips" data-fix-chips>' + ORDER.criteria.map(function (k) {
      return '<button type="button" class="eq-chip" aria-pressed="' + (f.criterion === k) + '" data-fix="' + k + '">' + esc(f.criteria[k]) + (k === 'uteis' ? ' · padrão' : '') + '</button>';
    }).join('') + '</div>' +
      '<div class="eq-kv"><span>Em uso desde</span><strong>' + (f.valid_from ? dmy(f.valid_from) : 'sempre (padrão)') + '</strong></div>' +
      '<div class="eq-kv"><span>Este mês</span><strong>' + f.business_days + ' dias úteis</strong></div>' +
      '<p class="eq-muted">É só para o custo de cada setor, não é folha. No acerto do mês, o que sobrar do salário vai para Geral da fazenda: o total fica igual ao salário, nunca duas vezes.</p>';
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
    var tabs = { dias: tabDias, pessoas: tabPessoas, servicos: tabServicos, valores: tabValores, acertos: tabAcertos, vales: tabVales };
    if (!tabs[ui.tab] || (!S.access.values && /^(valores|acertos|vales)$/.test(ui.tab)) || (S.access.values && ui.tab === 'servicos')) ui.tab = 'dias';
    body.className = 'eq-body' + (ui.tab === 'servicos' ? ' is-single' : '');
    body.innerHTML = tabs[ui.tab]();
    renderTabs();
  }

  /* ---------- gaveta ---------- */
  function openDrawer(title, html, foot, onMount) {
    var same = !drawer.hidden && dTitle.textContent === title;
    var keep = same ? dBody.scrollTop : 0;
    var focusKey = same && document.activeElement && dBody.contains(document.activeElement) ? focusId(document.activeElement) : null;
    if (!same) lastFocus = document.activeElement;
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
    var attrs = ['id', 'name', 'data-method', 'data-crew', 'data-kind', 'data-when', 'data-day-q'];
    for (var i = 0; i < attrs.length; i++) { var v = el.getAttribute(attrs[i]); if (v != null) return '[' + attrs[i] + '="' + v.replace(/"/g, '') + '"]'; }
    return null;
  }
  function closeDrawer() { drawer.hidden = true; document.body.style.overflow = ''; if (lastFocus && lastFocus.focus) lastFocus.focus(); }
  function err(msg) { var b = dBody.querySelector('[data-err]'); if (!b) { b = document.createElement('div'); b.className = 'eq-info is-err'; b.setAttribute('data-err', ''); b.setAttribute('role', 'alert'); dBody.prepend(b); } b.textContent = msg; b.scrollIntoView({ block: 'nearest' }); }
  function busy(btn, on) { if (!btn) return; btn.disabled = on; if (on) { btn.dataset.label = btn.textContent; btn.textContent = 'Aguarde…'; } else if (btn.dataset.label) btn.textContent = btn.dataset.label; }
  function field(label, inner) { return '<label class="eq-field"><span>' + esc(label) + '</span>' + inner + '</label>'; }
  function options(list, sel, blank) { return (blank ? '<option value="">' + esc(blank) + '</option>' : '') + list.map(function (o) { return '<option value="' + esc(o[0]) + '"' + (String(o[0]) === String(sel) ? ' selected' : '') + '>' + esc(o[1]) + '</option>'; }).join(''); }
  function val(name) { var el = dBody.querySelector('[name="' + name + '"]'); return el ? el.value : ''; }

  /* --- apontar o dia --- */
  var day = null;
  function defaultKind(w, svc) {
    if (w.kind === 'fixo' && w.monthly_salary !== undefined) return 'fixo';
    if (svc && svc.unit === 'producao') return 'producao';
    if (svc && svc.unit === 'hora') return 'hora';
    if (svc && svc.unit === 'empreita') return 'empreita';
    return w.kind === 'fixo' ? 'fixo' : 'diaria';
  }
  function openApontar() {
    day = { day: S.day <= S.today ? S.day : S.today, service_id: S.services[0] ? S.services[0].id : '', plots: {}, method: S.default_method, manual: {}, people: {}, q: '', step: 1 };
    drawApontar();
  }
  function svcOf() { return byId(S.services, Number(day.service_id)); }
  function drawApontar() {
    if (day.step === 2) return drawConferir();
    var svc = svcOf();
    var plotIds = Object.keys(day.plots);
    var multi = plotIds.length > 1;
    var h = '<div class="eq-steps"><span class="is-on">1. Onde e quem</span><span>›</span><span>2. Conferir</span></div>';
    h += '<div class="eq-grid2">' + field('Dia', '<input type="date" class="eq-in" name="day" value="' + esc(day.day) + '" max="' + esc(S.today) + '">') +
      field('Serviço', '<select class="eq-in" name="service_id">' + options(S.services.map(function (s) { return [s.id, s.name]; }), day.service_id, S.services.length ? null : 'Cadastre um serviço') + '</select>') + '</div>';
    h += '<div><div class="eq-section-title">Setores</div><div class="eq-people" style="max-height:200px">' + S.plots.concat([{ id: 'geral', name: 'Geral da fazenda', area: 0 }]).map(function (p) {
      var on = !!day.plots[p.id];
      return '<div class="eq-check-row" style="padding:0 .75rem"><span class="dt-chk"><input type="checkbox" class="dt-check" id="eq-p-' + p.id + '" data-plot="' + p.id + '"' + (on ? ' checked' : '') + '></span><label for="eq-p-' + p.id + '">' + esc(p.name) + (p.area ? ' <span class="eq-muted">' + dec(p.area, 1) + ' ha</span>' : '') + '</label></div>';
    }).join('') + '</div></div>';
    if (multi) {
      h += '<div><div class="eq-section-title">Dividir entre os setores</div><div class="eq-chips" style="margin-top:.375rem">' + ORDER.methods.map(function (k) {
        var dis = (k === 'producao' && !(svc && svc.unit === 'producao')) || (k === 'manual' && !S.access.values);
        return '<button type="button" class="eq-chip" aria-pressed="' + (day.method === k) + '" data-method="' + k + '"' + (dis ? ' disabled' : '') + '>' + esc(S.methods[k]) + '</button>';
      }).join('') + '</div><p class="eq-muted" style="margin-top:.375rem">' + (S.default_method === 'igual' && day.method === 'igual' ? 'Primeira vez: dividido igual. Depois, o último jeito usado vira o padrão.' : 'Começa pelo último jeito usado. A soma sempre fecha no total.') + '</p>';
      if (day.method === 'horas' || day.method === 'producao') {
        h += plotIds.map(function (id) {
          var p = id === 'geral' ? { name: 'Geral da fazenda' } : byId(S.plots, Number(id));
          var key = day.method === 'horas' ? 'hours' : 'quantity';
          return '<div class="eq-split"><span>' + esc(p.name) + '</span><span class="eq-muted">' + (day.method === 'horas' ? 'horas' : esc(svc.unit_label || 'qtd.')) + '</span><input class="eq-in is-sm eq-num" inputmode="decimal" data-plot-w="' + id + '" data-key="' + key + '" value="' + esc(day.plots[id][key] || '') + '" aria-label="' + esc(p.name) + '"></div>';
        }).join('');
      }
      h += '</div>';
    }
    var crewChips = S.crews.length ? '<div class="eq-chips">' + S.crews.map(function (c) { return '<button type="button" class="eq-chip" data-crew="' + c.id + '">+ ' + esc(c.name) + '</button>'; }).join('') + '</div>' : '';
    var active = S.workers.filter(function (w) { return w.is_active; });
    var q = day.q.toLowerCase();
    var shown = active.filter(function (w) { return !q || w.display_name.toLowerCase().indexOf(q) >= 0 || (w.crew || '').toLowerCase().indexOf(q) >= 0; });
    var n = Object.keys(day.people).length;
    h += '<div><div class="eq-section-title">Quem trabalhou · ' + plural(n, 'pessoa marcada', 'pessoas marcadas') + '</div>' + crewChips +
      '<input type="search" class="eq-search" style="margin:.5rem 0;width:100%;max-width:none" placeholder="Buscar pessoa" value="' + esc(day.q) + '" data-day-q aria-label="Buscar pessoa">' +
      '<div class="eq-people">' + (shown.length ? shown.map(function (w) {
        var p = day.people[w.id];
        var kinds = ORDER.kinds.filter(function (k) { return k !== 'fixo' || w.kind === 'fixo'; });
        var sel = p ? '<select data-kind="' + w.id + '" aria-label="Como ' + esc(w.display_name) + ' trabalhou">' + options(kinds.map(function (k) { return [k, S.kinds[k]]; }), p.kind) + '</select>' : '<span></span>';
        var qtyIn = p && (p.kind === 'hora' || p.kind === 'producao') ? '<input class="eq-in is-sm eq-num" style="grid-column:2/-1" inputmode="decimal" placeholder="' + (p.kind === 'hora' ? 'Horas' : 'Quantidade (' + esc((svc && svc.unit_label) || 'medida') + ')') + '" data-qty="' + w.id + '" value="' + esc(p.quantity || '') + '" aria-label="Quantidade de ' + esc(w.display_name) + '">' : '';
        var swap = '';
        if (p && S.access.values && p.kind !== 'empreita') {
          swap = p.custom != null
            ? '<div class="eq-swap"><div class="eq-money"><span aria-hidden="true">R$</span><input class="eq-in is-sm eq-num" inputmode="numeric" placeholder="0,00" data-custom="' + w.id + '" value="' + esc(p.custom) + '" aria-label="Valor combinado ' + (p.kind === 'hora' ? 'por hora' : p.kind === 'producao' ? 'por medida' : 'do dia') + ' de ' + esc(w.display_name) + '"></div><span class="eq-pill is-warn">Combinado</span><button type="button" class="eq-link" data-custom-for="' + w.id + '">Voltar ao padrão</button></div>'
            : '<div class="eq-swap"><button type="button" class="eq-link" data-custom-for="' + w.id + '">Trocar valor</button></div>';
        }
        return '<div class="eq-person"><span class="dt-chk"><input type="checkbox" class="dt-check" id="eq-w-' + w.id + '" data-worker="' + w.id + '"' + (p ? ' checked' : '') + '></span><label for="eq-w-' + w.id + '" class="min-w-0"><div class="eq-row-title">' + esc(w.display_name) + '</div><div class="eq-row-sub">' + esc([S.worker_kinds[w.kind], w.crew].filter(Boolean).join(' · ')) + '</div></label>' + sel + qtyIn + swap + '</div>';
      }).join('') : '<div class="eq-empty"><p>' + (active.length ? 'Ninguém com esse nome.' : 'Cadastre as pessoas em Pessoas.') + '</p></div>') + '</div></div>';
    h += field('Observação (opcional)', '<input class="eq-in" name="notes" maxlength="300" value="' + esc(day.notes || '') + '">');
    openDrawer('Registrar trabalho', h, '<button type="button" class="sf-btn sf-btn-secondary" data-eq-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-day-check' + (n ? '' : ' disabled') + '>Conferir ' + plural(n, 'pessoa', 'pessoas') + '</button>', function () {
      dBody.querySelectorAll('[data-custom]').forEach(maskMoney);
    });
  }
  function dayPayload() {
    var plots = {};
    Object.keys(day.plots).forEach(function (id) { plots[id] = { id: id === 'geral' ? null : Number(id), area: id === 'geral' ? 0 : (byId(S.plots, Number(id)) || {}).area, hours: day.plots[id].hours, quantity: day.plots[id].quantity }; });
    var people = Object.keys(day.people).map(function (id) {
      var p = day.people[id], row = { worker_id: Number(id), kind: p.kind, quantity: p.kind === 'meia' ? 0.5 : (p.kind === 'hora' || p.kind === 'producao' ? String(p.quantity || '').replace(',', '.') : 1) };
      if (p.custom != null && p.kind !== 'empreita') row.unit_value = parseMoney(p.custom);
      return row;
    });
    var manual = {};
    Object.keys(day.manual).forEach(function (k) { manual[k] = parseMoney(day.manual[k]); });
    var list = Object.keys(plots).map(function (k) { return plots[k]; });
    var keyed = {};
    list.forEach(function (p, i) { keyed[p.id == null ? 'geral' : p.id] = p; });
    return { day: day.day, service_id: day.service_id || null, plots: keyed, method: day.method, manual: day.method === 'manual' ? manual : null, people: people, notes: day.notes || '' };
  }
  function drawConferir() {
    var pv = day.preview, svc = svcOf();
    var h = '<div class="eq-steps"><span>1. Onde e quem</span><span>›</span><span class="is-on">2. Conferir</span></div>';
    h += '<div class="eq-info is-info"><strong>' + esc(dayLabel(day.day)) + ' · ' + esc(svc ? svc.name : 'Sem serviço') + '</strong><br>' + plural(pv.people, 'pessoa', 'pessoas') + (S.access.values ? ' · ' + brl(pv.total) : '') + '</div>';
    pv.warnings.forEach(function (w) { h += '<div class="eq-info is-warn">' + esc(w) + '</div>'; });
    h += '<div>' + pv.lines.map(function (l) {
      var how = S.kinds[l.kind] + (l.kind === 'hora' || l.kind === 'producao' ? ' · ' + qty(l.quantity) + ' ' + (l.unit_label || '') : '');
      var sw = day.people[l.worker_id] && day.people[l.worker_id].custom != null ? ' <span class="eq-pill is-warn">Combinado</span>' : '';
      return '<div class="eq-kv"><span>' + esc(l.name) + ' <span class="eq-muted">' + esc(how) + '</span>' + sw + '</span><strong class="eq-num">' + (S.access.values ? brl(l.amount) : '') + '</strong></div>';
    }).join('') + '</div>';
    var plotIds = Object.keys(day.plots);
    if (plotIds.length > 1) {
      h += '<div><div class="eq-section-title">Por setor · ' + esc(S.methods[pv.method]) + '</div>';
      if (pv.method === 'manual') {
        var sum = 0;
        h += plotIds.map(function (id) {
          var p = id === 'geral' ? { name: 'Geral da fazenda' } : byId(S.plots, Number(id));
          sum += parseMoney(day.manual[id]) || 0;
          return '<div class="eq-split"><span>' + esc(p.name) + '</span><span></span><input class="eq-in is-sm eq-num" inputmode="numeric" data-manual="' + id + '" value="' + esc(day.manual[id] || '') + '" aria-label="Valor em ' + esc(p.name) + '"></div>';
        }).join('');
        var diff = Math.round((pv.total - sum) * 100) / 100;
        h += '<div class="eq-split-sum ' + (Math.abs(diff) < 0.005 ? 'is-ok">Soma ' + brl(sum) + ' · igual ao total' : 'is-err">' + (diff > 0 ? 'Faltam ' : 'Sobram ') + brl(Math.abs(diff)) + ' para fechar ' + brl(pv.total)) + '</div>';
      } else {
        h += pv.per_plot.map(function (r) {
          var p = r.plot_id == null ? { name: 'Geral da fazenda' } : byId(S.plots, r.plot_id);
          var pct = S.access.values && pv.total ? dec((r.amount / pv.total) * 100, 0) + '%' : '';
          return '<div class="eq-split"><span>' + esc(p ? p.name : '') + '</span><span class="eq-muted">' + pct + '</span><strong class="eq-num" style="text-align:right">' + (S.access.values ? brl(r.amount) : '') + '</strong></div>';
        }).join('');
        if (S.access.values) h += '<div class="eq-split-sum is-ok">Soma ' + brl(pv.total) + ' · igual ao total</div>';
      }
      h += '</div>';
    }
    h += '<p class="eq-muted">O custo entra nos setores na hora. O pagamento acontece no acerto; nada vai para o Financeiro agora.</p>';
    openDrawer('Conferir o trabalho do dia', h, '<button type="button" class="sf-btn sf-btn-secondary" data-day-back>Voltar</button><button type="button" class="sf-btn sf-btn-primary" data-day-confirm>Confirmar</button>', function () {
      dBody.querySelectorAll('[data-manual]').forEach(maskMoney);
    });
  }
  function checkDay(btn) {
    busy(btn, true);
    api('/equipe/apontar/previa', dayPayload()).then(function (r) {
      busy(btn, false);
      if (!r.ok) return err(r.error);
      day.preview = r.preview; day.step = 2;
      if (day.method === 'manual' && !Object.keys(day.manual).length) {
        r.preview.per_plot.forEach(function (p) { day.manual[p.plot_id == null ? 'geral' : p.plot_id] = dec(p.amount); });
      }
      drawApontar();
    });
  }
  function confirmDay(btn) {
    busy(btn, true);
    var payload = dayPayload();
    payload.expected_total = S.access.values ? day.preview.total : null;
    api('/equipe/apontar', payload).then(function (r) {
      busy(btn, false);
      if (!r.ok) return err(r.error);
      closeDrawer(); toast(plural(r.saved, 'pessoa registrada', 'pessoas registradas') + ' em ' + dmy(day.day).slice(0, 5));
      ui.tab = 'dias'; reload(day.day);
    });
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
  function openFixo(criterion) {
    var f = S.fixed_rule;
    var first = new Date(S.today + 'T12:00:00'); first.setMonth(first.getMonth() + 1); first.setDate(1);
    var h = '<div class="eq-info is-info">Novo critério: <strong>' + esc(f.criteria[criterion]) + '</strong></div>' +
      (criterion === 'custom' ? field('Dividir o salário por quantos dias', '<input class="eq-in eq-num" name="divisor" inputmode="numeric" value="26">') : '') +
      (criterion === 'horas' ? field('Horas no mês', '<input class="eq-in eq-num" name="divisor" inputmode="numeric" value="220">') : '') +
      field('Vale a partir de', '<input type="date" class="eq-in" name="valid_from" value="' + first.toISOString().slice(0, 10) + '">') +
      '<p class="eq-muted">Os dias já registrados continuam com o custo calculado na época. Só os novos usam o critério novo.</p>';
    openDrawer('Custo do dia dos fixos', h, '<button type="button" class="sf-btn sf-btn-secondary" data-eq-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-save-fix="' + criterion + '">Salvar critério</button>');
  }
  function saveFixo(btn) {
    busy(btn, true);
    api('/equipe/custo-fixo', { criterion: btn.dataset.saveFix, valid_from: val('valid_from'), divisor: val('divisor') || null }).then(function (r) {
      busy(btn, false);
      if (!r.ok) return err(r.error);
      closeDrawer(); toast('Critério salvo'); reload(S.day);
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
  /* --- trabalho com valor combinado --- */
  var comb = null;
  function openCombinado(workerId) {
    var names = S.services.map(function (s) { return s.name; });
    SUGGEST.what = names.concat(SUGGEST.name.filter(function (n) { return names.indexOf(n) < 0; }));
    comb = { worker_id: workerId || '', day: S.day && S.day <= S.today ? S.day : S.today, plot_id: '', items: [{ what: '', value: '' }], preview: null };
    drawComb();
  }
  function readComb() {
    if (!comb || comb.preview) return;
    comb.worker_id = val('worker_id'); comb.day = val('day'); comb.plot_id = val('plot_id');
    comb.items = comb.items.map(function (it, i) { return { what: val('what' + i), value: val('value' + i) }; });
  }
  function combTotal() { return comb.items.reduce(function (a, it) { return a + (parseMoney(it.value) || 0); }, 0); }
  function drawComb() {
    var steps = '<div class="eq-steps"><span' + (comb.preview ? '' : ' class="is-on"') + '>1. Lançar</span><span>›</span><span' + (comb.preview ? ' class="is-on"' : '') + '>2. Conferir</span></div>';
    var title = 'Trabalho com valor combinado';
    if (comb.preview) {
      var pv = comb.preview, plot = pv.plot_id ? byId(S.plots, pv.plot_id) : null;
      var h = steps + '<div class="eq-info is-info"><strong>' + esc(pv.name) + '</strong><br>' + esc(dayLabel(pv.day)) + ' · ' + esc(plot ? plot.name : 'Geral da fazenda') + '</div>';
      pv.warnings.forEach(function (w) { h += '<div class="eq-info is-warn">' + esc(w) + '</div>'; });
      h += '<div>' + pv.items.map(function (it) { return '<div class="eq-kv"><span>' + esc(it.what) + '</span><strong class="eq-num">' + brl(it.amount) + '</strong></div>'; }).join('') +
        '<div class="eq-kv eq-kv-total"><span>Total</span><strong class="eq-num">' + brl(pv.total) + '</strong></div></div>';
      h += '<div><div class="eq-section-title">O que muda</div>' +
        '<div class="eq-kv"><span>Saldo a acertar de ' + esc(pv.name) + '</span><strong class="eq-num">' + brl(pv.balance_before) + ' → ' + brl(pv.balance_after) + '</strong></div>' +
        (pv.plot_before != null ? '<div class="eq-kv"><span>Custo de ' + esc(plot ? plot.name : 'Geral da fazenda') + ' na safra</span><strong class="eq-num">' + brl(pv.plot_before) + ' → ' + brl(pv.plot_after) + '</strong></div>' : '') + '</div>';
      h += '<p class="eq-muted">O valor vale só para este lançamento; o preço padrão dos serviços não muda. O pagamento acontece no acerto.</p>';
      return openDrawer(title, h, '<button type="button" class="sf-btn sf-btn-secondary" data-comb-back>Voltar</button><button type="button" class="sf-btn sf-btn-primary" data-comb-confirm>Confirmar e gravar</button>');
    }
    var people = S.workers.filter(function (w) { return w.is_active; }).map(function (w) { return [w.id, w.display_name]; });
    var h2 = '<p class="eq-muted" style="margin-top:-.25rem">Para o que foi acertado só com essa pessoa, fora do preço de sempre.</p>' + steps +
      '<div class="eq-grid2">' + field('Pessoa', '<select class="eq-in" name="worker_id">' + options(people, comb.worker_id, 'Escolha') + '</select>') +
      field('Dia', '<input type="date" class="eq-in" name="day" value="' + esc(comb.day) + '" max="' + esc(S.today) + '">') + '</div>';
    h2 += '<div class="eq-comb-lines">' + comb.items.map(function (it, i) {
      return '<div class="eq-comb-line">' + field(i ? 'Serviço ' + (i + 1) : 'O que fez', combo('what' + i, 120, it.what, 'Digite: conserto de cerca, limpeza…', 'what')) +
        field('Valor', '<div class="eq-money"><span aria-hidden="true">R$</span><input class="eq-in eq-num" name="value' + i + '" inputmode="numeric" placeholder="0,00" value="' + esc(it.value) + '"></div>') +
        (comb.items.length > 1 ? '<button type="button" class="eq-icon-btn eq-comb-rm" data-comb-rm="' + i + '" aria-label="Tirar este serviço">' + ICONS.trash + '</button>' : '<span class="eq-comb-rm"></span>') + '</div>';
    }).join('') + '</div>' +
      (comb.items.length < 10 ? '<button type="button" class="eq-link" data-comb-add>+ Outro serviço no mesmo dia</button>' : '');
    h2 += field('Setor (opcional, entra no custo do talhão)', '<select class="eq-in" name="plot_id">' + options(S.plots.map(function (p) { return [p.id, p.name]; }), comb.plot_id, 'Geral da fazenda') + '</select>');
    h2 += '<div class="eq-kv eq-kv-total"><span>Total do dia</span><strong class="eq-num" data-comb-total>' + brl(combTotal()) + '</strong></div>';
    openDrawer(title, h2, '<button type="button" class="sf-btn sf-btn-secondary" data-eq-close>Cancelar</button><button type="button" class="sf-btn sf-btn-primary" data-comb-check>Conferir</button>', function () {
      dBody.querySelectorAll('[data-combo]').forEach(initCombo);
      dBody.querySelectorAll('[name^=value]').forEach(function (el) {
        maskMoney(el);
        el.addEventListener('input', function () { readComb(); var tt = dBody.querySelector('[data-comb-total]'); if (tt) tt.textContent = brl(combTotal()); });
      });
    });
  }
  function combPayload() {
    return { worker_id: Number(comb.worker_id) || null, day: comb.day, plot_id: comb.plot_id ? Number(comb.plot_id) : null,
      items: comb.items.map(function (it) { return { what: it.what, value: parseMoney(it.value) }; }) };
  }
  function checkComb(btn) {
    readComb();
    if (!comb.worker_id) return err('Escolha a pessoa.');
    busy(btn, true);
    api('/equipe/combinado/previa', combPayload()).then(function (r) {
      busy(btn, false);
      if (!r.ok) return err(r.error);
      comb.preview = r.preview; drawComb();
    });
  }
  function confirmComb(btn) {
    var p = combPayload(); p.expected_total = comb.preview.total;
    busy(btn, true);
    api('/equipe/combinado', p).then(function (r) {
      busy(btn, false);
      if (!r.ok) return err(r.error);
      var d0 = comb.day; closeDrawer(); toast('Trabalho registrado'); reload(d0);
    });
  }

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
    var t = ev.target.closest('button,[data-person],[data-goto-day],[data-settlement],[data-service]');
    if (!t || !root.contains(t)) return;
    var d = t.dataset;
    if (t.hasAttribute('data-eq-close')) return closeDrawer();
    if (d.tab) { ui.tab = d.tab; history.replaceState(null, '', '?aba=' + d.tab); return render(); }
    if (d.eqOpen === 'apontar') return openApontar();
    if (d.eqOpen === 'pessoa') return openPessoa(null);
    if (d.eqOpen === 'vale') return openVale(null);
    if (d.eqOpen === 'combinado') return openCombinado(null);
    if (d.eqOpen === 'acerto') return openAcerto();
    if (d.eqOpen === 'servico') return openServico(null);
    if (d.eqOpen === 'equipe') return openEquipe();
    if (d.eqOpen === 'custo-fixo') { ui.tab = 'valores'; history.replaceState(null, '', '?aba=valores'); render(); var fx = body.querySelector('[data-fix-chips]'); if (fx) { fx.scrollIntoView({ block: 'center' }); var on = fx.querySelector('[aria-pressed="true"]'); if (on) on.focus(); } return; }
    if (d.eqOpen === 'exportar') return openExport(d.format);
    if (d.person) { ui.person = Number(d.person); return render(); }
    if (d.gotoDay) return reload(d.gotoDay);
    if (d.dayStep) return reload(addDays(S.day, Number(d.dayStep)));
    if (d.filter) { ui.filter = d.filter; return render(); }
    if (d.settlement) { ui.settlement = Number(d.settlement); return render(); }
    if (d.service && !d.editService) { ui.service = Number(d.service); return render(); }
    if (d.copy != null) return copyText(t, d.copy, d.copyLabel);
    if (t.hasAttribute('data-del-why')) { t.parentNode.classList.toggle('is-why'); return; }
    if (d.deletePerson) { var dw = byId(S.workers, Number(d.deletePerson)); closePMenus(); return confirmBox('Excluir pessoa', dw.display_name + ' será excluído de vez. Como não tem nenhum lançamento, nada mais no sistema é afetado. Não dá para desfazer.', 'Excluir', true, function (btn) {
      busy(btn, true);
      api('/equipe/pessoas/excluir', { id: dw.id }).then(function (r) { busy(btn, false); if (!r.ok) return err(r.error); closeDrawer(); toast(dw.display_name + ' foi excluído'); ui.person = null; reload(S.day); });
    }); }
    if (d.toggleActive || d.editPerson || d.valeFor || d.combFor) closePMenus();
    if (d.editPerson) return openPessoa(Number(d.editPerson));
    if (d.valeFor) return openVale(Number(d.valeFor));
    if (d.combFor) return openCombinado(Number(d.combFor));
    if (t.hasAttribute('data-comb-add')) { readComb(); comb.items.push({ what: '', value: '' }); return drawComb(); }
    if (d.combRm) { readComb(); comb.items.splice(Number(d.combRm), 1); return drawComb(); }
    if (t.hasAttribute('data-comb-check')) return checkComb(t);
    if (t.hasAttribute('data-comb-back')) { comb.preview = null; return drawComb(); }
    if (t.hasAttribute('data-comb-confirm')) return confirmComb(t);
    if (d.customFor) { var cp = day.people[d.customFor]; if (cp.custom != null) delete cp.custom; else cp.custom = ''; drawApontar(); if (cp.custom != null) { var ci = dBody.querySelector('[data-custom="' + d.customFor + '"]'); if (ci) ci.focus(); } return; }
    if (d.editService) return openServico(Number(d.editService));
    if (d.newRate) return openValor(Number(d.newRate));
    if (d.fix) { if (d.fix === S.fixed_rule.criterion && d.fix !== 'custom' && d.fix !== 'horas') return; return openFixo(d.fix); }
    if (d.toggleActive) { var w = byId(S.workers, Number(d.toggleActive)); return confirmBox(w.is_active ? 'Inativar pessoa' : 'Reativar pessoa', w.is_active ? w.display_name + ' sai da lista do registro de trabalho. O histórico continua guardado.' : w.display_name + ' volta para a lista do registro de trabalho.', w.is_active ? 'Inativar' : 'Reativar', w.is_active, simple('/equipe/pessoas/situacao', { id: w.id, active: !w.is_active }, w.is_active ? 'Pessoa inativada' : 'Pessoa reativada')); }
    if (d.cancelEntry) return confirmBox('Cancelar este dia', 'O dia desta pessoa deixa de contar no custo dos setores. O registro fica no histórico como cancelado.', 'Cancelar o dia', true, simple('/equipe/apontamentos/cancelar', { id: Number(d.cancelEntry) }, 'Dia cancelado'));
    if (d.cancelAdvance) return confirmBox('Estornar vale', 'O vale é estornado no Financeiro e sai do saldo da pessoa.', 'Estornar vale', true, simple('/equipe/vales/cancelar', { id: Number(d.cancelAdvance) }, 'Vale estornado'));
    if (d.cancelSettlement) return confirmBox('Cancelar acerto', 'Os dias voltam a ficar em aberto e os lançamentos do Financeiro são estornados. Só é possível antes de qualquer pagamento.', 'Cancelar acerto', true, simple('/equipe/acertos/cancelar', { id: Number(d.cancelSettlement) }, 'Acerto cancelado'));
    if (d.paySettlement) { var st = byId(S.settlements, Number(d.paySettlement)); var tot = st.items.filter(function (i) { return !i.paid; }).reduce(function (a, i) { return a + i.net; }, 0); return confirmBox('Confirmar pagamento', 'Registra hoje o pagamento de ' + brl(tot) + ' deste acerto, na conta escolhida no acerto. Dá para desfazer em Contas a pagar.', 'Confirmar pagamento', false, simple('/equipe/acertos/pagar', { id: st.id }, 'Pagamento registrado')); }
    if (t.hasAttribute('data-run-confirm')) return confirmBox.run(t);
    // gaveta: apontar
    if (d.method) { day.method = d.method; return drawApontar(); }
    if (d.crew) { S.workers.forEach(function (w) { if (w.is_active && w.crew_id === Number(d.crew) && !day.people[w.id]) day.people[w.id] = { kind: defaultKind(w, svcOf()) }; }); return drawApontar(); }
    if (t.hasAttribute('data-day-check')) return checkDay(t);
    if (t.hasAttribute('data-day-back')) { day.step = 1; return drawApontar(); }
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
    if (d.saveFix) return saveFixo(t);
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
    if (ev.key === 'Escape' && !drawer.hidden) return closeDrawer();
    if ((ev.key === 'Enter' || ev.key === ' ') && ev.target.matches('[role=button][tabindex]')) { ev.preventDefault(); ev.target.click(); }
  });
  root.addEventListener('input', function (ev) {
    var t = ev.target;
    if (t.matches('[data-search]')) { ui.q = t.value; var pos = t.selectionStart; render(); var n = root.querySelector('[data-search]'); n.focus(); n.setSelectionRange(pos, pos); }
    if (t.matches('[data-day-q]')) { day.q = t.value; var p2 = t.selectionStart; drawApontar(); var m = dBody.querySelector('[data-day-q]'); m.focus(); m.setSelectionRange(p2, p2); }
    if (t.matches('[data-qty]')) day.people[t.dataset.qty].quantity = t.value;
    if (t.matches('[data-custom]')) day.people[t.dataset.custom].custom = t.value;
    if (t.matches('[data-plot-w]')) day.plots[t.dataset.plotW][t.dataset.key] = t.value.replace(',', '.');
    if (t.matches('[data-manual]')) {
      day.manual[t.dataset.manual] = t.value;
      var sum = Object.keys(day.manual).reduce(function (a, k) { return a + (parseMoney(day.manual[k]) || 0); }, 0);
      var diff = Math.round((day.preview.total - sum) * 100) / 100, box = dBody.querySelector('.eq-split-sum');
      if (box) { box.className = 'eq-split-sum ' + (Math.abs(diff) < 0.005 ? 'is-ok' : 'is-err'); box.textContent = Math.abs(diff) < 0.005 ? 'Soma ' + brl(sum) + ' · igual ao total' : (diff > 0 ? 'Faltam ' : 'Sobram ') + brl(Math.abs(diff)) + ' para fechar ' + brl(day.preview.total); }
    }
    if (t.name === 'notes' && day && !drawer.hidden && dTitle.textContent === 'Registrar trabalho') day.notes = t.value;
  });
  root.addEventListener('change', function (ev) {
    var t = ev.target;
    if (t.matches('[data-day-pick]') && t.value) return reload(t.value);
    if (drawer.hidden || !day || dTitle.textContent !== 'Registrar trabalho') return;
    if (t.name === 'day') day.day = t.value;
    if (t.name === 'service_id') { day.service_id = t.value; var svc = svcOf(); Object.keys(day.people).forEach(function (id) { day.people[id].kind = defaultKind(byId(S.workers, Number(id)), svc); }); if (day.method === 'producao' && !(svc && svc.unit === 'producao')) day.method = 'igual'; return drawApontar(); }
    if (t.matches('[data-plot]')) { if (t.checked) day.plots[t.dataset.plot] = {}; else delete day.plots[t.dataset.plot]; return drawApontar(); }
    if (t.matches('[data-worker]')) { var w = byId(S.workers, Number(t.dataset.worker)); if (t.checked) day.people[w.id] = { kind: defaultKind(w, svcOf()) }; else delete day.people[w.id]; return drawApontar(); }
    if (t.matches('[data-kind]')) { day.people[t.dataset.kind].kind = t.value; return drawApontar(); }
  });

  render();
})();
