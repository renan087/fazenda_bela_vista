/* Campo "Quem fez": troca o texto do responsável por pessoas e turmas de Equipe e diárias.
 * Monta em qualquer <input data-quem-fez="chave">, inclusive quando a tela é redesenhada por JS
 * (o estado fica guardado pela chave). Envia qf_present, qf_worker (ids), qf_other e, onde há
 * data-qf-launch, qf_launch e qf_half (meio dia). O texto do campo original continua sendo enviado. */
(function () {
  'use strict';
  var dataEl = document.getElementById('qf-data');
  if (!dataEl) return;
  var DATA;
  try { DATA = JSON.parse(dataEl.textContent || '{}'); } catch (e) { return; }
  var PEOPLE = DATA.people || [], CREWS = DATA.crews || [];
  if (!PEOPLE.length) return; // sem equipe cadastrada: fica o campo de texto de sempre
  var STORE = {}, uid = 0;
  var byId = {}; PEOPLE.forEach(function (p) { byId[p.id] = p; });
  var TONES = [['#FFF6E5', '#8A5A00'], ['#E8F1FB', '#1F5FA8'], ['#EEF3EB', '#294127'], ['#F3EEF9', '#5B3F8C'], ['#E6F4E2', '#1F7A3A'], ['#EEF1ED', '#3A4640']];

  function norm(s) { return String(s || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase(); }
  function esc(s) { return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function shortName(p) { return p.nick || p.name; }
  function tone(p) { return TONES[p.id % TONES.length]; }
  function av(p, cls) { var t = tone(p); return '<span class="qf-av' + (cls || '') + '" style="background:' + t[0] + ';color:' + t[1] + '" aria-hidden="true">' + esc(p.ini) + '</span>'; }
  var X = '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" aria-hidden="true"><path d="M6 6l12 12M18 6L6 18"/></svg>';
  var CREW_ICO = '<svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true"><circle cx="9" cy="8" r="3.5"/><path d="M2.5 20c.8-3.6 3.4-5.5 6.5-5.5s5.7 1.9 6.5 5.5"/><path d="M16 4.6a3.4 3.4 0 0 1 0 6.6M18 14.8c1.9.7 3.1 2.4 3.5 5.2"/></svg>';
  var PLUS = '<svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" aria-hidden="true"><path d="M12 5v14M5 12h14"/></svg>';
  var CHECK = '<svg viewBox="0 0 24 24" width="13" height="13" fill="none" stroke="#fff" stroke-width="3.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M5 12l5 5L20 7"/></svg>';

  function initialState(input) {
    var ids = String(input.getAttribute('data-qf-ids') || '').split(',').map(Number).filter(function (n) { return byId[n]; });
    var value = (input.value || '').trim(), other = '';
    if (ids.length) {
      var joined = ids.map(function (id) { return shortName(byId[id]); }).join(', ');
      if (value.indexOf(joined) === 0) other = value.slice(joined.length).replace(/^,\s*/, '').trim();
    } else if (value && value !== (input.getAttribute('data-qf-default') || '')) {
      var hit = PEOPLE.filter(function (p) { return norm(p.name) === norm(value) || (p.nick && norm(p.nick) === norm(value)); });
      if (hit.length === 1) ids = [hit[0].id]; else other = value;
    }
    return { ids: ids, other: other, launch: true, half: {}, q: '', open: false };
  }

  function mount(input) {
    if (input.__qf) return;
    input.__qf = true;
    var key = input.getAttribute('data-quem-fez') || ('qf' + (++uid));
    var form = input.form || input.closest('form');
    var st = STORE[key] || (STORE[key] = initialState(input));
    st.open = false;
    var launchable = input.hasAttribute('data-qf-launch') && DATA.can_launch;
    var label = input.closest('label');
    var listId = 'qf-list-' + key + '-' + (++uid);

    input.type = 'hidden';
    input.removeAttribute('required');
    var box = document.createElement('div');
    box.className = 'qf';
    box.innerHTML =
      '<div class="qf-field" data-qf-field>' +
      '<span class="qf-chips" data-qf-chips></span>' +
      '<input type="text" class="qf-q" data-qf-q autocomplete="off" role="combobox" aria-autocomplete="list" aria-expanded="false" aria-controls="' + listId + '" aria-label="Quem fez: buscar pessoa, apelido ou turma">' +
      '</div>' +
      '<div class="qf-pop" id="' + listId + '" role="listbox" aria-label="Pessoas e turmas" data-qf-pop hidden></div>' +
      (launchable ? '<div class="qf-launch" data-qf-launch-box hidden></div>' : '');
    // dentro de <label>, o clique no campo iria para o input escondido: o label vira um <div>
    if (label && label.contains(input)) {
      var wrap = document.createElement('div');
      wrap.className = (label.className || '') + ' qf-label';
      var cap = label.querySelector('span');
      if (cap) {
        var c2 = document.createElement('span');
        c2.className = cap.className || '';
        c2.textContent = input.getAttribute('data-qf-label') || 'Quem fez';
        wrap.appendChild(c2);
      }
      label.parentNode.replaceChild(wrap, label);
      wrap.appendChild(input);
      wrap.appendChild(box);
    } else {
      input.parentNode.insertBefore(box, input.nextSibling);
    }
    var field = box.querySelector('[data-qf-field]'), chips = box.querySelector('[data-qf-chips]');
    var q = box.querySelector('[data-qf-q]'), pop = box.querySelector('[data-qf-pop]');
    var launchBox = box.querySelector('[data-qf-launch-box]');

    var hold = form && form.querySelector('[data-qf-hold="' + key + '"]');
    if (form && !hold) {
      hold = document.createElement('div');
      hold.hidden = true;
      hold.setAttribute('data-qf-hold', key);
      form.appendChild(hold);
    }

    function text() {
      return st.ids.map(function (id) { return shortName(byId[id]); }).concat(st.other ? [st.other] : []).join(', ').slice(0, 160);
    }
    function sync(final) {
      var t = text();
      var changed = input.value !== t;
      input.value = t;
      if (hold) {
        var h = '<input type="hidden" name="qf_present" value="1"><input type="hidden" name="qf_other" value="' + esc(st.other) + '">';
        st.ids.forEach(function (id) { h += '<input type="hidden" name="qf_worker" value="' + id + '">'; });
        if (launchable && st.launch && launchOn()) {
          h += '<input type="hidden" name="qf_launch" value="1">';
          st.ids.forEach(function (id) { if (st.half[id]) h += '<input type="hidden" name="qf_half" value="' + id + '">'; });
        }
        hold.innerHTML = h;
      }
      if (changed) input.dispatchEvent(new Event('input', { bubbles: true }));
      if (final && st.dirty) { st.dirty = false; input.dispatchEvent(new Event('change', { bubbles: true })); }
    }
    function toggle(id) {
      var i = st.ids.indexOf(id);
      if (i >= 0) st.ids.splice(i, 1); else st.ids.push(id);
      st.dirty = true;
    }
    function matches(p, needle) { return !needle || norm(p.name + ' ' + p.nick + ' ' + p.crew + ' ' + p.kind_label).indexOf(needle) >= 0; }

    function renderChips() {
      var h = '';
      st.ids.forEach(function (id) {
        var p = byId[id];
        h += '<span class="qf-chip">' + av(p, ' is-sm') + '<span class="qf-chip-t">' + esc(shortName(p)) + '</span>' +
          '<button type="button" class="qf-chip-x" data-qf-rm="' + id + '" aria-label="Tirar ' + esc(shortName(p)) + '">' + X + '</button></span>';
      });
      if (st.other) {
        h += '<span class="qf-chip is-other"><span class="qf-chip-t">' + esc(st.other) + '</span><span class="qf-chip-s">de fora</span>' +
          '<button type="button" class="qf-chip-x" data-qf-rm="other" aria-label="Tirar ' + esc(st.other) + '">' + X + '</button></span>';
      }
      chips.innerHTML = h;
      q.placeholder = st.ids.length || st.other ? 'Adicionar mais alguém' : 'Busque pela pessoa, apelido ou turma';
    }
    function renderPop() {
      var needle = norm(q.value.trim()), h = '', n = 0;
      var crews = CREWS.filter(function (c) { return !needle || norm(c.name).indexOf(needle) >= 0; });
      if (crews.length) {
        h += '<p class="qf-pop-h">Turmas</p>';
        crews.forEach(function (c) {
          var all = c.members.every(function (id) { return st.ids.indexOf(id) >= 0; });
          h += '<button type="button" class="qf-opt" role="option" aria-selected="' + all + '" data-qf-crew="' + c.id + '">' +
            '<span class="qf-av is-crew" aria-hidden="true">' + CREW_ICO + '</span><span class="qf-opt-t"><b>' + esc(c.name) + '</b><small>' +
            esc(c.members.map(function (id) { return shortName(byId[id]); }).join(', ')) + '</small></span><span class="qf-opt-hint">' + (all ? 'já escolhida' : 'escolher todos') + '</span></button>';
          n++;
        });
      }
      var people = PEOPLE.filter(function (p) { return matches(p, needle); });
      if (people.length) {
        h += '<p class="qf-pop-h">Pessoas</p>';
        people.forEach(function (p) {
          var on = st.ids.indexOf(p.id) >= 0;
          var sub = [p.nick ? '“' + p.nick + '”' : '', p.kind_label, p.crew].filter(Boolean).join(' · ');
          h += '<button type="button" class="qf-opt" role="option" aria-selected="' + on + '" data-qf-person="' + p.id + '">' + av(p) +
            '<span class="qf-opt-t"><b>' + esc(p.name) + '</b><small>' + esc(sub) + '</small></span><span class="qf-box' + (on ? ' is-on' : '') + '" aria-hidden="true">' + (on ? CHECK : '') + '</span></button>';
          n++;
        });
      }
      var typed = q.value.trim();
      if (typed.length > 1 && !people.length) {
        h += '<div class="qf-pop-sep"><button type="button" class="qf-opt" data-qf-other><span class="qf-av is-plus" aria-hidden="true">' + PLUS + '</span>' +
          '<span class="qf-opt-t"><b>Usar “' + esc(typed) + '”</b><small>Prestador ou pessoa de fora da equipe · fica só como nome</small></span></button></div>';
        n++;
      }
      if (!n) h = '<p class="qf-pop-empty">Digite o nome para buscar na equipe.</p>';
      pop.innerHTML = h;
    }
    function plotsCount() {
      return form ? form.querySelectorAll('input[name="plot_id"]:checked, select[name="plot_id"]').length : 1;
    }
    function launchOn() {
      var s = form && form.querySelector('select[name="status"]');
      return !s || s.value !== 'planejada';
    }
    function renderLaunch() {
      if (!launchBox) return;
      var people = st.ids.map(function (id) { return byId[id]; });
      launchBox.hidden = !people.length || !launchOn();
      if (launchBox.hidden) return;
      var h = '<label class="qf-sw-row"><input type="checkbox" class="qf-sw-in" data-qf-launch-sw' + (st.launch ? ' checked' : '') + '>' +
        '<span class="qf-sw" aria-hidden="true"></span><span class="qf-sw-t"><b>Lançar o dia em Equipe e diárias</b>' +
        '<small>Assim o trabalho já entra no apontamento e no custo do talhão.</small></span></label>';
      if (st.launch) {
        var days = 0, count = 0;
        people.forEach(function (p) {
          var daily = p.kind === 'diarista' || p.kind === 'fixo';
          var sub = p.kind === 'fixo' ? 'Fixo · o dia entra no custo do talhão, o salário não muda'
            : p.kind === 'empreiteiro' ? 'Empreita · o valor vem da medição, não do dia'
              : p.kind === 'producao' ? 'Por produção · entra pela medida, não pelo dia' : 'Diarista';
          h += '<div class="qf-ln">' + av(p) + '<span class="qf-opt-t"><b>' + esc(p.name) + '</b><small>' + esc(sub) + '</small></span>';
          if (daily) {
            var half = !!st.half[p.id];
            days += half ? 0.5 : 1; count++;
            h += '<span class="qf-seg" role="radiogroup" aria-label="Quanto ' + esc(shortName(p)) + ' trabalhou">' +
              '<button type="button" role="radio" aria-checked="' + !half + '" data-qf-half="' + p.id + '" data-v="0">Dia inteiro</button>' +
              '<button type="button" role="radio" aria-checked="' + half + '" data-qf-half="' + p.id + '" data-v="1">Meio dia</button></span>';
          } else {
            h += '<span class="qf-tag">' + (p.kind === 'empreiteiro' ? 'entra pela medição' : 'entra pela produção') + '</span>';
          }
          h += '</div>';
        });
        var dateEl = form && form.querySelector('input[name="operation_date"]');
        var dt = dateEl && dateEl.value ? dateEl.value.split('-').reverse().slice(0, 2).join('/') : 'do dia';
        var plots = plotsCount();
        var fmt = String(days).replace('.', ',');
        h += '<p class="qf-impact">' + (count
          ? 'Entra no apontamento de ' + esc(dt) + ': ' + count + (count > 1 ? ' pessoas' : ' pessoa') + ' · ' + fmt + (days === 1 ? ' dia' : ' dias') +
            (plots > 1 ? ', rateado entre ' + plots + ' talhões pela área.' : '.') + ' Os valores seguem a tabela da Equipe.'
          : 'Ninguém para apontar por dia.') + '</p>';
      }
      launchBox.innerHTML = h;
    }
    function render() { renderChips(); if (st.open) renderPop(); renderLaunch(); sync(false); }
    function open() { if (st.open) return; st.open = true; pop.hidden = false; q.setAttribute('aria-expanded', 'true'); field.classList.add('is-open'); renderPop(); }
    function close() { if (!st.open) return; st.open = false; pop.hidden = true; q.setAttribute('aria-expanded', 'false'); field.classList.remove('is-open'); q.value = ''; sync(true); }

    field.addEventListener('click', function (e) { if (!e.target.closest('[data-qf-rm]')) { q.focus(); open(); } });
    q.addEventListener('focus', open);
    q.addEventListener('input', function () { open(); renderPop(); });
    q.addEventListener('keydown', function (e) {
      if (e.key === 'Escape') { e.preventDefault(); close(); }
      else if (e.key === 'Enter') { e.preventDefault(); var first = pop.querySelector('.qf-opt'); if (first) first.click(); }
      else if (e.key === 'ArrowDown') { e.preventDefault(); var o = pop.querySelector('.qf-opt'); if (o) o.focus(); }
      else if (e.key === 'Backspace' && !q.value) {
        if (st.other) st.other = ''; else if (st.ids.length) st.ids.pop(); else return;
        st.dirty = true; render();
      }
    });
    pop.addEventListener('keydown', function (e) {
      var opts = Array.prototype.slice.call(pop.querySelectorAll('.qf-opt')), i = opts.indexOf(document.activeElement);
      if (e.key === 'ArrowDown' && i < opts.length - 1) { e.preventDefault(); opts[i + 1].focus(); }
      else if (e.key === 'ArrowUp') { e.preventDefault(); (i > 0 ? opts[i - 1] : q).focus(); }
      else if (e.key === 'Escape') { e.preventDefault(); close(); q.focus(); }
    });
    pop.addEventListener('mousedown', function (e) { e.preventDefault(); });
    pop.addEventListener('click', function (e) {
      var b = e.target.closest('button');
      if (!b) return;
      if (b.hasAttribute('data-qf-person')) toggle(Number(b.getAttribute('data-qf-person')));
      else if (b.hasAttribute('data-qf-crew')) {
        var c = CREWS.filter(function (x) { return x.id === Number(b.getAttribute('data-qf-crew')); })[0];
        var all = c.members.every(function (id) { return st.ids.indexOf(id) >= 0; });
        c.members.forEach(function (id) { var i = st.ids.indexOf(id); if (all && i >= 0) st.ids.splice(i, 1); else if (!all && i < 0) st.ids.push(id); });
        st.dirty = true;
      } else if (b.hasAttribute('data-qf-other')) { st.other = q.value.trim().slice(0, 160); st.dirty = true; close(); render(); return; }
      q.value = '';
      render();
      renderPop();
      q.focus();
    });
    chips.addEventListener('click', function (e) {
      var b = e.target.closest('[data-qf-rm]');
      if (!b) return;
      e.stopPropagation();
      var v = b.getAttribute('data-qf-rm');
      if (v === 'other') st.other = ''; else toggle(Number(v));
      st.dirty = true;
      render();
      sync(true);
    });
    if (launchBox) {
      launchBox.addEventListener('change', function (e) {
        if (e.target.hasAttribute('data-qf-launch-sw')) { st.launch = e.target.checked; renderLaunch(); sync(false); }
      });
      launchBox.addEventListener('click', function (e) {
        var b = e.target.closest('[data-qf-half]');
        if (!b) return;
        st.half[b.getAttribute('data-qf-half')] = b.getAttribute('data-v') === '1';
        renderLaunch(); sync(false);
      });
      if (form) form.addEventListener('change', function (e) {
        var n = e.target && e.target.name;
        if (n === 'status' || n === 'plot_id' || n === 'operation_date') { renderLaunch(); sync(false); }
      });
    }
    document.addEventListener('pointerdown', function (e) { if (box.isConnected && st.open && !box.contains(e.target)) close(); });
    box.addEventListener('focusout', function () {
      setTimeout(function () { if (st.open && !box.contains(document.activeElement)) close(); }, 0);
    });
    render();
  }

  function scan(root) {
    (root.querySelectorAll ? root.querySelectorAll('input[data-quem-fez]') : []).forEach(mount);
  }
  function start() {
    scan(document);
    new MutationObserver(function (list) {
      list.forEach(function (m) { m.addedNodes.forEach(function (n) { if (n.nodeType === 1) { if (n.matches && n.matches('input[data-quem-fez]')) mount(n); else scan(n); } }); });
    }).observe(document.body, { childList: true, subtree: true });
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start); else start();

  /* ---------------- Ligar registros antigos (nome só escrito → pessoa da equipe) ---------------- */
  function legacy(btn) {
    var dlg = document.createElement('dialog');
    dlg.className = 'qf-dlg';
    dlg.setAttribute('aria-labelledby', 'qf-dlg-t');
    dlg.innerHTML = '<div class="qf-dlg-in"><p class="qf-pop-empty">Carregando os nomes…</p></div>';
    document.body.appendChild(dlg);
    dlg.showModal();
    var G = [], choice = {}, on = {}, confirm = false;
    function closeDlg() { dlg.close(); }
    dlg.addEventListener('close', function () { dlg.remove(); });
    dlg.addEventListener('click', function (e) { if (e.target === dlg) closeDlg(); });
    function label(v) {
      if (!v) return 'Deixar como está escrito';
      if (v.charAt(0) === 'c') { var c = CREWS.filter(function (x) { return 'c' + x.id === v; })[0]; return c ? c.name + ' (' + c.members.length + ' pessoas)' : ''; }
      var p = byId[Number(v)]; return p ? p.name + (p.nick ? ' · ' + p.nick : '') : '';
    }
    function opts(v) {
      var h = '<option value="">Deixar como está escrito</option>';
      CREWS.forEach(function (c) { h += '<option value="c' + c.id + '"' + (v === 'c' + c.id ? ' selected' : '') + '>Turma · ' + esc(c.name) + '</option>'; });
      PEOPLE.forEach(function (p) { h += '<option value="' + p.id + '"' + (v === String(p.id) ? ' selected' : '') + '>' + esc(p.name + (p.nick ? ' · ' + p.nick : '')) + '</option>'; });
      return h;
    }
    function selected() { return G.filter(function (g) { return on[g.key] && choice[g.key]; }); }
    function render() {
      var sel = selected(), regs = sel.reduce(function (a, g) { return a + g.count; }, 0);
      var head = '<div class="qf-dlg-bar" aria-hidden="true"></div><div class="qf-dlg-head"><div><p class="qf-dlg-eb">Equipe e diárias</p>' +
        '<h2 id="qf-dlg-t">' + (confirm ? 'Ligar ' + regs + (regs === 1 ? ' registro' : ' registros') + ' à equipe?' : 'Ligar registros antigos à equipe') + '</h2>';
      var h;
      if (!confirm) {
        h = head + '<p class="qf-dlg-sub">Nos registros de antes, o responsável foi escrito à mão. Diga quem é cada nome e o SiSFarm passa a mostrar quem fez. <b>Nenhum dia é lançado na Equipe</b> e o texto antigo fica guardado.</p></div>' +
          '<button type="button" class="qf-dlg-x" data-x aria-label="Fechar">' + X + '</button></div>';
        if (!G.length) {
          h += '<div class="qf-dlg-body"><p class="qf-pop-empty">Todos os registros já mostram quem fez.</p></div><div class="qf-dlg-foot"><span></span><button type="button" class="sf-btn sf-btn-primary" data-x>Fechar</button></div>';
        } else {
          h += '<div class="qf-dlg-body"><div class="qf-lg-row is-h" aria-hidden="true"><span></span><span>Nome escrito</span><span></span><span>É quem na equipe</span></div>';
          G.forEach(function (g, i) {
            var v = choice[g.key] || '', isOn = !!(on[g.key] && v);
            var p = v && v.charAt(0) !== 'c' ? byId[Number(v)] : null;
            h += '<div class="qf-lg-row' + (isOn ? '' : ' is-off') + '">' +
              '<button type="button" class="qf-lg-chk" role="checkbox" aria-checked="' + isOn + '" aria-label="Ligar ' + esc(g.text) + '" data-on="' + i + '"' + (v ? '' : ' disabled') + '><span class="qf-box' + (isOn ? ' is-on' : '') + '">' + (isOn ? CHECK : '') + '</span></button>' +
              '<span class="qf-opt-t"><b class="qf-lg-old">“' + esc(g.text) + '”</b><small>' + g.count + (g.count === 1 ? ' registro' : ' registros') + ' · ' + esc(g.where) + '</small></span>' +
              '<svg class="qf-lg-arrow" viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true"><path d="M5 12h14M13 6l6 6-6 6"/></svg>' +
              '<span class="qf-lg-pick">' + (p ? av(p) : '<span class="qf-av ' + (v ? 'is-crew' : 'is-plus') + '" aria-hidden="true">' + (v ? CREW_ICO : '—') + '</span>') +
              '<select class="qf-lg-sel" data-pick="' + i + '" aria-label="Pessoa da equipe para ' + esc(g.text) + '">' + opts(v) + '</select>' +
              (g.suggest && v === g.suggest ? '<span class="qf-lg-sug">sugestão</span>' : '') + '</span></div>';
          });
          h += '</div><div class="qf-dlg-foot"><span class="qf-dlg-count">' + (sel.length ? sel.length + (sel.length > 1 ? ' nomes' : ' nome') + ' · ' + regs + (regs === 1 ? ' registro vai' : ' registros vão') + ' mostrar quem fez' : 'Escolha a pessoa de pelo menos um nome') + '</span>' +
            '<span class="qf-dlg-acts"><button type="button" class="sf-btn sf-btn-secondary" data-x>Agora não</button><button type="button" class="sf-btn sf-btn-primary" data-ask' + (sel.length ? '' : ' disabled') + '>' + (sel.length ? 'Ligar ' + regs + (regs === 1 ? ' registro' : ' registros') : 'Ligar registros') + '</button></span></div>';
        }
      } else {
        h = head + '<p class="qf-dlg-sub">Os registros passam a mostrar a pessoa em “Quem fez”.</p></div><button type="button" class="qf-dlg-x" data-x aria-label="Fechar">' + X + '</button></div>' +
          '<div class="qf-dlg-body"><div class="qf-lg-sum"><p class="qf-pop-h">O que muda</p>';
        sel.forEach(function (g) { h += '<div class="qf-lg-sum-r"><span class="qf-lg-old">“' + esc(g.text) + '” (' + g.count + ')</span><span aria-hidden="true">→</span><b>' + esc(label(choice[g.key])) + '</b></div>'; });
        h += '</div><p class="qf-lg-note">Não lança dias nem valores na Equipe: o histórico de antes fica só como consulta.</p></div>' +
          '<form method="post" action="/operacoes/ligar-antigos" class="qf-dlg-foot"><input type="hidden" name="csrf_token" value="' + esc(btn.getAttribute('data-csrf')) + '"><input type="hidden" name="next_url" value="' + esc(btn.getAttribute('data-back') || '') + '">';
        sel.forEach(function (g) { h += '<input type="hidden" name="legacy_key" value="' + esc(g.key) + '"><input type="hidden" name="legacy_who" value="' + esc(choice[g.key]) + '">'; });
        h += '<span></span><span class="qf-dlg-acts"><button type="button" class="sf-btn sf-btn-secondary" data-back>Voltar</button><button type="submit" class="sf-btn sf-btn-primary">Ligar registros</button></span></form>';
      }
      dlg.innerHTML = '<div class="qf-dlg-in">' + h + '</div>';
    }
    dlg.addEventListener('click', function (e) {
      var t = e.target.closest('button');
      if (!t) return;
      if (t.hasAttribute('data-x')) closeDlg();
      else if (t.hasAttribute('data-ask')) { confirm = true; render(); }
      else if (t.hasAttribute('data-back')) { confirm = false; render(); }
      else if (t.hasAttribute('data-on')) { var g = G[Number(t.getAttribute('data-on'))]; on[g.key] = !on[g.key]; render(); }
    });
    dlg.addEventListener('change', function (e) {
      var s = e.target.closest('[data-pick]');
      if (!s) return;
      var g = G[Number(s.getAttribute('data-pick'))];
      choice[g.key] = s.value; on[g.key] = !!s.value; render();
      var again = dlg.querySelector('[data-pick="' + s.getAttribute('data-pick') + '"]'); if (again) again.focus();
    });
    fetch('/operacoes/ligar-antigos', { credentials: 'same-origin', headers: { Accept: 'application/json' } })
      .then(function (r) { if (!r.ok) throw new Error(); return r.json(); })
      .then(function (d) {
        G = d.groups || [];
        G.forEach(function (g) { choice[g.key] = g.suggest || ''; on[g.key] = !!g.suggest; });
        render();
      })
      .catch(function () { dlg.innerHTML = '<div class="qf-dlg-in"><p class="qf-pop-empty">Não foi possível carregar os registros. Atualize a página e tente de novo.</p><div class="qf-dlg-foot"><span></span><button type="button" class="sf-btn sf-btn-primary" data-x>Fechar</button></div></div>'; });
  }
  document.addEventListener('click', function (e) {
    var b = e.target.closest && e.target.closest('[data-qf-legacy-open]');
    if (b) legacy(b);
  });
  window.SFQuemFez = { mount: mount, store: STORE };
})();
