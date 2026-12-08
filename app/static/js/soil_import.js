/* Leitura automática de laudos de solo: upload drag-and-drop, animação em etapas reais,
 * associação químico+físico com confirmação, visualização do documento original e revisão editável. */
(function () {
  'use strict';
  var pageRoot = document.querySelector('[data-soil-page]');
  var modal = document.querySelector('[data-soi-root]');
  if (!pageRoot || !modal) return;

  var D = {};
  try { D = JSON.parse(document.getElementById('so-data').textContent || '{}'); } catch (e) { D = {}; }
  if (!D.canWrite) return;

  var B = function () { return window.__soilPageBridge || {}; };
  function $(s, r) { return (r || modal).querySelector(s); }
  function $$(s, r) { return Array.prototype.slice.call((r || modal).querySelectorAll(s)); }
  function esc(v) {
    return String(v == null ? '' : v).replace(/[&<>"']/g, function (c) {
      return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c];
    });
  }
  function fmtSize(bytes) {
    if (bytes >= 1024 * 1024) return (bytes / (1024 * 1024)).toFixed(1).replace('.', ',') + ' MB';
    return Math.max(1, Math.round(bytes / 1024)) + ' KB';
  }
  function okFile(f) {
    return f && (/^(application\/pdf|image\/(jpe?g|png|webp))$/i.test(f.type) || /\.(pdf|jpe?g|png|webp)$/i.test(f.name || ''));
  }

  var MAX_FILES = 6;
  var MAX_MB = 12;
  var SOIL_FIELDS = D.soilFields || {};
  var SOIL_EXTRA = D.soilExtraFields || {};
  var SOIL_METHODS = D.soilMethods || {};
  var PLOTS = D.plots || [];

  var FIELD_GROUPS = [
    {
      title: 'Acidez, nutrientes, matéria orgânica e bases',
      sub: 'O que o calcário e o adubo corrigem',
      keys: ['ph', 'phosphorus', 'potassium', 'calcium', 'magnesium', 'aluminum', 'h_al', 'organic_matter', 'ctc', 'base_saturation']
    },
    {
      title: 'Enxofre, micronutrientes e P remanescente',
      sub: 'Ajustes finos da adubação',
      keys: ['sulfur', 'boron', 'zinc', 'copper', 'manganese', 'iron', 'p_rem']
    },
    {
      title: 'Análise física (granulometria)',
      sub: 'Argila, silte e areia definem a textura',
      keys: ['clay', 'silt', 'sand_total', 'sand_coarse', 'sand_fine']
    },
    {
      title: 'Índices complementares do laudo',
      sub: 'Valores extras que o laboratório informou',
      keys: ['sb', 't_effective', 'm_saturation', 'sodium', 'organic_carbon', 'smp', 'pst']
    }
  ];

  var LABELS = { ph: 'pH' };
  Object.keys(SOIL_FIELDS).forEach(function (k) { LABELS[k] = SOIL_FIELDS[k][0]; });
  Object.keys(SOIL_EXTRA).forEach(function (k) { LABELS[k] = SOIL_EXTRA[k][0]; });

  var UNIT_OPTS = {};
  Object.keys(SOIL_FIELDS).forEach(function (k) { UNIT_OPTS[k] = SOIL_FIELDS[k][1]; });
  Object.keys(SOIL_EXTRA).forEach(function (k) { UNIT_OPTS[k] = SOIL_EXTRA[k][1]; });

  var STEP_ORDER = ['validating', 'extracting', 'interpreting', 'validating_agronomy', 'matching'];

  var S = {
    stage: 'upload',
    files: [],
    documents: [],
    samples: [],
    mergeSuggestions: [],
    warnings: [],
    activeSampleIdx: 0,
    activeDocIdx: 0,
    imgZoom: 1,
    imgRot: 0,
    mobilePane: 'fields',
    busy: false
  };

  function setStage(name) {
    S.stage = name;
    $$('[data-soi-stage]').forEach(function (el) {
      el.hidden = el.getAttribute('data-soi-stage') !== name;
    });
    var titleEl = $('[data-soi-title]');
    var eyeEl = $('[data-soi-eyebrow]');
    if (name === 'upload') {
      titleEl.textContent = 'Ler laudo de solo (PDF ou foto)';
      eyeEl.textContent = 'Leitura inteligente de laudos · revisão obrigatória antes de salvar';
    } else if (name === 'processing') {
      titleEl.textContent = 'Lendo e conferindo os laudos…';
      eyeEl.textContent = 'Acompanhe as etapas reais do processamento';
    } else {
      var n = S.samples.length;
      titleEl.textContent = n === 1 ? 'Confira os dados do laudo' : 'Confira as ' + n + ' amostras encontradas';
      eyeEl.textContent = 'Revise e edite o que precisar antes de salvar · nada é alterado sem sua confirmação';
    }
  }

  function showUploadError(msg) {
    var box = $('[data-soi-err]');
    if (!box) return;
    if (!msg) { box.hidden = true; box.textContent = ''; return; }
    box.textContent = msg;
    box.hidden = false;
  }

  function renderFileList() {
    var box = $('[data-soi-files]');
    var startBtn = $('[data-soi-start]');
    var hint = $('[data-soi-upload-hint]');
    var reproc = $('[data-soi-reproc-wrap]');
    if (!S.files.length) {
      box.hidden = true;
      box.innerHTML = '';
      startBtn.disabled = true;
      reproc.hidden = true;
      hint.textContent = 'Selecione 1 ou mais arquivos para começar';
      return;
    }
    box.hidden = false;
    reproc.hidden = false;
    startBtn.disabled = false;
    hint.textContent = S.files.length === 1
      ? '1 arquivo pronto para leitura'
      : S.files.length + ' arquivos prontos · laudo químico e físico serão verificados juntos';
    box.innerHTML = S.files.map(function (f, i) {
      var isPdf = /pdf/i.test(f.type) || /\.pdf$/i.test(f.name);
      return '<div class="soi-fitem">' +
        '<span class="soi-fbadge ' + (isPdf ? 'is-pdf' : 'is-img') + '">' + (isPdf ? 'PDF' : 'FOTO') + '</span>' +
        '<div class="so-minw so-grow1"><strong class="so-block soi-fname">' + esc(f.name) + '</strong>' +
        '<span class="so-small so-muted">' + fmtSize(f.size) + '</span></div>' +
        '<button type="button" class="so-btn so-btn-ghost so-btn-sm" data-soi-rm-file="' + i + '" aria-label="Remover ' + esc(f.name) + '">Remover</button>' +
        '</div>';
    }).join('');
  }

  function addFiles(fileList) {
    showUploadError('');
    var incoming = Array.prototype.slice.call(fileList || []);
    if (!incoming.length) return;
    var errs = [];
    incoming.forEach(function (f) {
      if (!okFile(f)) {
        errs.push('“' + f.name + '” não é PDF nem imagem (JPG, PNG ou WEBP).');
        return;
      }
      if (f.size > MAX_MB * 1024 * 1024) {
        errs.push('“' + f.name + '” passa do limite de ' + MAX_MB + ' MB.');
        return;
      }
      if (S.files.length >= MAX_FILES) {
        errs.push('Limite de ' + MAX_FILES + ' arquivos por envio atingido.');
        return;
      }
      var dup = S.files.some(function (e) { return e.name === f.name && e.size === f.size; });
      if (!dup) S.files.push(f);
    });
    if (errs.length) showUploadError(errs[0]);
    renderFileList();
  }

  /* ---------------- Animação de etapas reais ---------------- */
  function resetProgress() {
    var pbar = $('[data-soi-pbar]');
    if (pbar) pbar.style.width = '10%';
    $('[data-soi-proc-title]').textContent = 'Iniciando leitura dos arquivos…';
    $('[data-soi-proc-sub]').textContent = 'Acompanhe cada etapa em tempo real. Nenhuma recomendação é gerada nesta etapa.';
    $$('[data-soi-steps] li').forEach(function (li) {
      li.classList.remove('is-active', 'is-done');
    });
  }

  function applyProgressEvent(ev) {
    var idx = STEP_ORDER.indexOf(ev.code);
    if (idx < 0) return;
    var pct = Math.min(96, Math.round(((idx + 0.6) / STEP_ORDER.length) * 100));
    var pbar = $('[data-soi-pbar]');
    if (pbar) pbar.style.width = pct + '%';
    if (ev.label) $('[data-soi-proc-title]').textContent = ev.label;
    if (ev.detail) $('[data-soi-proc-sub]').textContent = ev.detail;
    $$('[data-soi-steps] li').forEach(function (li, i) {
      li.classList.toggle('is-done', i < idx);
      li.classList.toggle('is-active', i === idx);
      if (i === idx && ev.detail) {
        var span = li.querySelector('span:last-child');
        if (span) span.textContent = ev.detail;
      }
    });
  }

  function startProcessing() {
    if (S.busy || !S.files.length) return;
    S.busy = true;
    showUploadError('');
    resetProgress();
    setStage('processing');

    var fd = new FormData();
    fd.append('csrf_token', D.csrf || '');
    fd.append('stream', '1');
    fd.append('force_reprocess', $('[data-soi-force]').checked ? '1' : '0');
    S.files.forEach(function (f) { fd.append('files', f, f.name); });

    fetch('/analise-solo/importar-laudos', {
      method: 'POST',
      credentials: 'same-origin',
      body: fd
    }).then(function (resp) {
      if (!resp.ok && (resp.headers.get('content-type') || '').indexOf('application/json') >= 0) {
        return resp.json().then(function (j) { throw new Error((j && j.error) || 'Não foi possível ler o laudo.'); });
      }
      if (!resp.body || !resp.body.getReader) {
        return resp.text().then(function (txt) {
          var lines = txt.split('\n').filter(Boolean);
          var last = null;
          lines.forEach(function (line) {
            try {
              var ev = JSON.parse(line);
              if (ev.type === 'stage') applyProgressEvent(ev);
              else last = ev;
            } catch (e) { /* ignore */ }
          });
          return last;
        });
      }
      var reader = resp.body.getReader();
      var dec = new TextDecoder();
      var buf = '';
      var finalEv = null;
      function pump() {
        return reader.read().then(function (res) {
          if (res.value) {
            buf += dec.decode(res.value, { stream: !res.done });
            var parts = buf.split('\n');
            buf = parts.pop();
            parts.forEach(function (line) {
              line = line.trim();
              if (!line) return;
              try {
                var ev = JSON.parse(line);
                if (ev.type === 'stage') applyProgressEvent(ev);
                else finalEv = ev;
              } catch (e) { /* ignore */ }
            });
          }
          if (res.done) {
            if (buf.trim()) {
              try {
                var tail = JSON.parse(buf.trim());
                if (tail.type === 'stage') applyProgressEvent(tail);
                else finalEv = tail;
              } catch (e) { /* ignore */ }
            }
            return finalEv;
          }
          return pump();
        });
      }
      return pump();
    }).then(function (result) {
      S.busy = false;
      if (!result || result.type === 'error' || !result.ok) {
        setStage('upload');
        showUploadError((result && result.error) || 'Não foi possível concluir a leitura do laudo.');
        return;
      }
      var pbar = $('[data-soi-pbar]');
      if (pbar) pbar.style.width = '100%';
      $$('[data-soi-steps] li').forEach(function (li) { li.classList.remove('is-active'); li.classList.add('is-done'); });
      loadReviewData(result);
    }).catch(function (err) {
      S.busy = false;
      setStage('upload');
      showUploadError((err && err.message) || 'Falha de conexão ao ler o laudo. Tente novamente.');
    });
  }

  /* ---------------- Revisão, associação Químico+Físico e Visualizador ---------------- */
  function loadReviewData(result) {
    S.documents = result.documents || [];
    S.warnings = result.warnings || [];
    S.mergeSuggestions = (result.merge_suggestions || []).map(function (m) {
      return Object.assign({}, m, { status: 'pending' });
    });
    S.samples = (result.samples || []).map(function (s) {
      var defPlot = s.suggested_plot_id || (B().getCurrentPlotId && B().getCurrentPlotId()) || (PLOTS.length === 1 ? PLOTS[0].id : '');
      return Object.assign({}, s, {
        selected: true,
        plot_id: defPlot ? String(defPlot) : '',
        collection_date: s.collection_date || s.effective_date || D.today || '',
        depth_from: s.depth_from_cm != null ? s.depth_from_cm : 0,
        depth_to: s.depth_to_cm != null ? s.depth_to_cm : 20,
        observations: s.notes || ''
      });
    });
    S.activeSampleIdx = 0;
    S.activeDocIdx = 0;
    S.imgZoom = 1;
    S.imgRot = 0;
    S.mobilePane = 'fields';
    setStage('review');
    renderReview();
  }

  function renderViewer() {
    var tabsEl = $('[data-soi-doc-tabs]');
    var frameEl = $('[data-soi-vframe]');
    var ctrls = $('[data-soi-img-ctrls]');
    var rawLink = $('[data-soi-open-raw]');
    if (!S.documents.length) {
      tabsEl.innerHTML = '';
      frameEl.innerHTML = '<div class="so-empty so-empty-sm"><p class="so-muted">Documento indisponível para prévia.</p></div>';
      ctrls.hidden = true;
      rawLink.hidden = true;
      return;
    }
    if (S.activeDocIdx >= S.documents.length) S.activeDocIdx = 0;
    var doc = S.documents[S.activeDocIdx];
    tabsEl.innerHTML = S.documents.map(function (d, i) {
      var kindLbl = d.document_type === 'granulometric' || d.document_type === 'physical' ? 'Físico' : d.document_type === 'mixed' ? 'Completo' : 'Químico';
      return '<button type="button" class="soi-vtab' + (i === S.activeDocIdx ? ' is-on' : '') + '" data-soi-doc-idx="' + i + '" title="' + esc(d.filename) + '">' +
        esc(kindLbl + ' · ' + d.filename) + '</button>';
    }).join('');
    rawLink.href = doc.preview_url;
    rawLink.hidden = false;

    if (doc.kind === 'pdf') {
      ctrls.hidden = true;
      frameEl.innerHTML = '<iframe class="soi-pdf-frame" src="' + esc(doc.preview_url) + '#view=FitH" title="Visualização do documento ' + esc(doc.filename) + '"></iframe>';
    } else {
      ctrls.hidden = false;
      $('[data-soi-zoom-lbl]').textContent = Math.round(S.imgZoom * 100) + '%';
      frameEl.innerHTML = '<div class="soi-img-wrap"><img class="soi-img" src="' + esc(doc.preview_url) + '" alt="Foto do laudo ' + esc(doc.filename) + '" style="transform:scale(' + S.imgZoom + ') rotate(' + S.imgRot + 'deg)"></div>';
    }
  }

  function applyMerge(suggestionIdx) {
    var sug = S.mergeSuggestions[suggestionIdx];
    if (!sug || sug.status !== 'pending') return;
    var chemIdx = -1, physIdx = -1;
    S.samples.forEach(function (s, i) {
      if (s.uid === sug.chemical_uid) chemIdx = i;
      if (s.uid === sug.physical_uid) physIdx = i;
    });
    if (chemIdx < 0 || physIdx < 0) return;
    var chem = S.samples[chemIdx], phys = S.samples[physIdx];
    // Mescla no cliente preservando origens e sem sobrescrever químicos já existentes
    chem.analysis_type = 'mixed';
    chem.source_import_ids = Array.from(new Set((chem.source_import_ids || []).concat(phys.source_import_ids || [])));
    chem.source_filenames = Array.from(new Set((chem.source_filenames || []).concat(phys.source_filenames || [])));
    Object.keys(phys.values || {}).forEach(function (k) {
      if (phys.values[k] != null && (chem.values[k] == null || chem.values[k] === '')) {
        chem.values[k] = phys.values[k];
        if (phys.units && phys.units[k]) chem.units[k] = phys.units[k];
        if (phys.field_meta && phys.field_meta[k]) chem.field_meta[k] = phys.field_meta[k];
      }
    });
    Object.keys(phys.methods || {}).forEach(function (k) {
      if (phys.methods[k] && phys.methods[k] !== 'Não informado' && (!chem.methods[k] || chem.methods[k] === 'Não informado')) {
        chem.methods[k] = phys.methods[k];
      }
    });
    if (phys.below_detection_limits) {
      chem.below_detection_limits = Object.assign({}, chem.below_detection_limits || {}, phys.below_detection_limits);
    }
    if (!chem.textural_class && phys.textural_class) chem.textural_class = phys.textural_class;
    if (!chem.collection_date && phys.collection_date) chem.collection_date = phys.collection_date;
    if (phys.sample_code && phys.sample_code !== chem.sample_code) {
      chem.sample_code = (chem.sample_code ? chem.sample_code + ' + ' : '') + phys.sample_code;
    }
    if (phys.observations) {
      chem.observations = [chem.observations, phys.observations].filter(Boolean).join(' · ');
    }
    var seenMsg = {};
    (chem.issues || []).forEach(function (it) { seenMsg[it.message] = true; });
    (phys.issues || []).forEach(function (it) { if (!seenMsg[it.message]) chem.issues.push(it); });
    chem.field_count = Object.keys(chem.values || {}).filter(function (k) { return chem.values[k] != null && chem.values[k] !== ''; }).length;
    S.samples.splice(physIdx, 1);
    sug.status = 'merged';
    S.activeSampleIdx = Math.min(chemIdx, S.samples.length - 1);
    if (B().toast) B().toast('Laudo químico e físico associados na mesma amostra.');
    renderReview();
  }

  function renderDocBadges() {
    var modeMap = {
      local_text: 'Texto local + IA econômica',
      multimodal_vision: 'Leitura visual (IA)',
      cached: 'Leitura em cache'
    };
    $('[data-soi-doc-badges]').innerHTML = S.documents.map(function (d) {
      var lbl = modeMap[d.extraction_mode] || d.extraction_mode;
      return '<span class="soi-pill">' + esc(d.filename) + ' · ' + esc(lbl) + (d.escalated ? ' · revisão avançada' : '') + '</span>';
    }).join('');

    var warnHtml = '';
    if (S.warnings.length) {
      warnHtml += '<div class="so-box so-box-warn so-small" style="margin-bottom:12px">' + S.warnings.map(esc).join('<br>') + '</div>';
    }
    $('[data-soi-global-warns]').innerHTML = warnHtml;
  }

  function renderMergeBox() {
    var pending = S.mergeSuggestions.map(function (m, i) { return { m: m, i: i }; }).filter(function (x) { return x.m.status === 'pending'; });
    var box = $('[data-soi-merge-box]');
    if (!pending.length) {
      box.innerHTML = '';
      return;
    }
    box.innerHTML = pending.map(function (item) {
      var m = item.m;
      return '<div class="soi-merge-card" role="region" aria-label="Sugestão de associação entre laudos">' +
        '<div class="so-minw"><strong>Encontramos laudo químico e físico da mesma amostra</strong>' +
        '<p class="so-small so-muted" style="margin:4px 0 0">Químico <strong>' + esc(m.chemical_code) + '</strong> + Físico/Granulométrico <strong>' + esc(m.physical_code) + '</strong> · ' + esc(m.reason) + '. Deseja juntar os dois no mesmo registro?</p></div>' +
        '<div class="so-row-w" style="margin-top:10px">' +
        '<button type="button" class="so-btn so-btn-pri so-btn-sm" data-soi-merge-ok="' + item.i + '">Confirmar união</button>' +
        '<button type="button" class="so-btn so-btn-sec so-btn-sm" data-soi-merge-no="' + item.i + '">Manter separados</button>' +
        '</div></div>';
    }).join('');
  }

  function renderSampleTabs() {
    var el = $('[data-soi-sample-tabs]');
    if (S.samples.length <= 1) {
      el.innerHTML = '';
      return;
    }
    el.innerHTML = S.samples.map(function (s, i) {
      var title = s.sample_code || s.sample_label || ('Amostra ' + (i + 1));
      var depth = (s.depth_from != null && s.depth_to != null) ? (s.depth_from + '–' + s.depth_to + ' cm') : '';
      var dot = s.low_count > 0 ? '#B42318' : (s.warn_count > 0 ? '#D18A00' : '#1F7A3A');
      return '<div class="soi-stab' + (i === S.activeSampleIdx ? ' is-on' : '') + (s.selected ? '' : ' is-off') + '">' +
        '<input type="checkbox" class="dt-check" aria-label="Incluir ' + esc(title) + '" data-soi-sample-on="' + i + '"' + (s.selected ? ' checked' : '') + '>' +
        '<button type="button" class="soi-stab-btn" data-soi-sample-idx="' + i + '">' +
        '<span class="so-dot" style="background:' + dot + '"></span>' +
        '<span>' + esc(title) + (depth ? ' · ' + esc(depth) : '') + '</span></button></div>';
    }).join('');
  }

  function renderActiveSample() {
    var body = $('[data-soi-sample-body]');
    if (!S.samples.length) {
      body.innerHTML = '<div class="so-empty so-empty-sm"><strong>Nenhuma amostra de solo encontrada</strong>' +
        '<p class="so-muted">Verifique se o arquivo enviado é um laudo de análise de solo legível ou preencha os números manualmente.</p>' +
        '<button type="button" class="so-btn so-btn-sec" data-soi-manual>Preencher manualmente</button></div>';
      return;
    }
    if (S.activeSampleIdx >= S.samples.length) S.activeSampleIdx = 0;
    var s = S.samples[S.activeSampleIdx];
    var h = '';

    if (s.existing_duplicate) {
      h += '<div class="so-box so-box-warn so-small" style="margin-bottom:12px">' +
        '<strong>Atenção: já existe um laudo parecido cadastrado</strong> (' + esc(s.existing_duplicate.date) +
        (s.existing_duplicate.laboratory ? ' · ' + esc(s.existing_duplicate.laboratory) : '') +
        '). Salvar aqui criará um novo registro sem apagar o anterior.</div>';
    }

    // Cabeçalho editável da amostra
    var plotOpts = '<option value="">Selecione o talhão…</option>' + PLOTS.map(function (p) {
      return '<option value="' + p.id + '"' + (String(p.id) === String(s.plot_id) ? ' selected' : '') + '>' + esc(p.name) + '</option>';
    }).join('');

    h += '<div class="so-g soi-g"><div class="so-gh"><strong>Dados da amostra</strong><span class="so-small so-muted">Talhão, laboratório e coleta</span></div><div class="so-fields soi-meta-grid">' +
      '<label class="soi-mf"><span class="so-fl">Talhão *' + (s.suggested_plot_reason ? ' <em class="soi-sug">(' + esc(s.suggested_plot_reason) + ')</em>' : '') + '</span>' +
      '<select class="so-inp" data-soi-meta="plot_id">' + plotOpts + '</select></label>' +
      '<label class="soi-mf"><span class="so-fl">Laboratório *</span>' +
      '<input class="so-inp" type="text" maxlength="180" value="' + esc(s.laboratory || '') + '" placeholder="Nome do laboratório" data-soi-meta="laboratory"></label>' +
      '<label class="soi-mf"><span class="so-fl">Data da coleta *</span>' +
      '<input class="so-inp" type="date" max="' + esc(D.today || '') + '" value="' + esc(s.collection_date || '') + '" data-soi-meta="collection_date"></label>' +
      '<div class="soi-mf"><span class="so-fl">Profundidade (cm)</span><div class="soi-depth-pair">' +
      '<input class="so-inp" type="number" min="0" max="999" step="1" aria-label="Profundidade inicial em cm" value="' + esc(s.depth_from != null ? s.depth_from : 0) + '" data-soi-meta="depth_from">' +
      '<span class="so-muted">a</span>' +
      '<input class="so-inp" type="number" min="1" max="1000" step="1" aria-label="Profundidade final em cm" value="' + esc(s.depth_to != null ? s.depth_to : 20) + '" data-soi-meta="depth_to">' +
      '</div></div>' +
      '<label class="soi-mf"><span class="so-fl">Código da amostra</span>' +
      '<input class="so-inp" type="text" maxlength="80" value="' + esc(s.sample_code || '') + '" placeholder="Ex.: 468-E" data-soi-meta="sample_code"></label>' +
      '<label class="soi-mf"><span class="so-fl">Classe textural</span>' +
      '<input class="so-inp" type="text" maxlength="80" value="' + esc(s.textural_class || '') + '" placeholder="Ex.: Franco Argilo Arenosa" data-soi-meta="textural_class"></label>' +
      '</div></div>';

    // Avisos e consistência agronômica
    if (s.issues && s.issues.length) {
      var errs = s.issues.filter(function (x) { return x.level === 'error'; });
      var warns = s.issues.filter(function (x) { return x.level !== 'error'; });
      if (errs.length) {
        h += '<div class="so-box so-box-err so-small" role="alert" style="margin:12px 0"><strong>Divergências ou valores para revisar:</strong><ul class="soi-iss-list">' +
          errs.map(function (x) { return '<li>' + esc(x.message) + '</li>'; }).join('') + '</ul></div>';
      }
      if (warns.length) {
        h += '<div class="so-box so-box-warn so-small" style="margin:12px 0"><strong>Observações da leitura:</strong><ul class="soi-iss-list">' +
          warns.map(function (x) { return '<li>' + esc(x.message) + '</li>'; }).join('') + '</ul></div>';
      }
    }

    // Grupos de campos
    var vals = s.values || {}, units = s.units || {}, fmeta = s.field_meta || {}, bld = s.below_detection_limits || {};
    FIELD_GROUPS.forEach(function (grp, gIdx) {
      var hasAny = grp.keys.some(function (k) { return vals[k] != null || bld[k]; });
      // Mostra sempre o grupo principal e qualquer grupo que tenha dados; os demais em botão expansível
      var cards = grp.keys.map(function (k) {
        var val = vals[k];
        var meta = fmeta[k] || null;
        var ldTxt = bld[k] || null;
        var alertCls = '';
        var tagHtml = '';
        if (meta) {
          if (meta.alert_level === 'error') {
            alertCls = ' soi-fc-err';
            tagHtml = '<span class="so-badge so-badge-sm soi-ftag is-err">Conferir</span>';
          } else if (meta.below_detection_limit) {
            alertCls = ' soi-fc-warn';
            tagHtml = '<span class="so-badge so-badge-sm soi-ftag is-warn">Abaixo LD (' + esc(ldTxt || meta.raw_value) + ')</span>';
          } else if (meta.derived) {
            alertCls = ' is-calc';
            tagHtml = '<span class="so-tag">calculado</span>';
          } else if (meta.alert_level === 'warn') {
            alertCls = ' soi-fc-warn';
            tagHtml = '<span class="so-badge so-badge-sm soi-ftag is-warn">Atenção</span>';
          } else if (val != null) {
            tagHtml = '<span class="so-badge so-badge-sm soi-ftag is-ok">Lido</span>';
          }
        }
        var uOpts = UNIT_OPTS[k] || [];
        var curUnit = units[k] || (uOpts[0] || '');
        var unitCtrl = '';
        if (k === 'ph') {
          unitCtrl = '<span class="soi-u-ro">' + esc((s.methods && s.methods.ph && s.methods.ph !== 'Não informado') ? s.methods.ph : 'pH') + '</span>';
        } else if (uOpts.length > 1) {
          unitCtrl = '<select class="so-usel" aria-label="Unidade de ' + esc(LABELS[k] || k) + '" data-soi-unit="' + k + '">' +
            uOpts.map(function (u) { return '<option value="' + esc(u) + '"' + (u === curUnit ? ' selected' : '') + '>' + esc(u) + '</option>'; }).join('') + '</select>';
        } else if (uOpts.length === 1 && uOpts[0]) {
          unitCtrl = '<span class="soi-u-ro">' + esc(uOpts[0]) + '</span>';
        }
        var displayVal = val != null && val !== '' ? String(val).replace('.', ',') : '';
        var refParts = [];
        if (meta && meta.raw_value) refParts.push('Original: ' + meta.raw_value + (meta.raw_unit ? ' ' + meta.raw_unit : ''));
        if (meta && meta.source_reference) refParts.push(meta.source_reference);
        var msgTxt = (meta && meta.messages && meta.messages.length) ? meta.messages[0] : '';

        return '<div class="so-fc soi-fc' + alertCls + (val != null ? ' has-val' : '') + '">' +
          '<div class="so-ft"><label class="so-fl" for="soi-' + k + '">' + esc(LABELS[k] || k) + '</label>' + tagHtml + '</div>' +
          '<div class="so-uinp"><input id="soi-' + k + '" type="text" inputmode="decimal" autocomplete="off" placeholder="—" value="' + esc(displayVal) + '" data-soi-val="' + k + '"><span>' + unitCtrl + '</span></div>' +
          (msgTxt ? '<span class="so-small soi-fmsg">' + esc(msgTxt) + '</span>' : '') +
          (refParts.length ? '<span class="soi-fref" title="' + esc(refParts.join(' · ')) + '">' + esc(refParts.join(' · ')) + '</span>' : '') +
          '</div>';
      }).join('');

      if (gIdx === 0 || hasAny) {
        h += '<div class="so-g soi-g"><div class="so-gh"><strong>' + esc(grp.title) + '</strong><span class="so-small so-muted">' + esc(grp.sub || '') + '</span></div><div class="so-fields">' + cards + '</div></div>';
      } else {
        h += '<details class="so-g soi-g soi-det"><summary class="so-gh"><strong>' + esc(grp.title) + '</strong><span class="so-small so-muted">Nenhum valor no laudo · toque para preencher</span></summary><div class="so-fields">' + cards + '</div></details>';
      }
    });

    // Métodos de extração identificados
    var methCards = Object.keys(SOIL_METHODS).map(function (mk) {
      var spec = SOIL_METHODS[mk];
      var cur = (s.methods && s.methods[mk]) || spec[1][0];
      return '<label class="soi-mf"><span class="so-fl">' + esc(spec[0]) + '</span>' +
        '<select class="so-inp" data-soi-method="' + mk + '">' +
        spec[1].map(function (opt) { return '<option value="' + esc(opt) + '"' + (opt === cur ? ' selected' : '') + '>' + esc(opt) + '</option>'; }).join('') +
        '</select></label>';
    }).join('');
    h += '<details class="so-g soi-g soi-det"><summary class="so-gh"><strong>Métodos de extração</strong><span class="so-small so-muted">Como o laboratório mediu cada valor</span></summary><div class="so-fields soi-meta-grid">' + methCards + '</div></details>';

    h += '<label class="so-g soi-g soi-mf"><span class="so-fl">Observações do laudo</span>' +
      '<textarea class="so-inp so-ta" rows="2" maxlength="2000" data-soi-meta="observations">' + esc(s.observations || '') + '</textarea></label>';

    body.innerHTML = h;
  }

  function updateReviewFooter() {
    var selected = S.samples.filter(function (s) { return s.selected; });
    var btnConfirm = $('[data-soi-confirm]');
    var btnWizard = $('[data-soi-to-wizard]');
    btnWizard.hidden = selected.length !== 1;
    btnConfirm.disabled = !selected.length || S.busy;
    btnConfirm.textContent = selected.length <= 1
      ? 'Confirmar e salvar laudo'
      : 'Confirmar e salvar ' + selected.length + ' laudos';
  }

  function applyMobilePane() {
    var split = $('[data-soi-split]');
    if (!split) return;
    split.setAttribute('data-mobile-pane', S.mobilePane);
    $$('[data-soi-pane-btn]').forEach(function (b) {
      var on = b.getAttribute('data-soi-pane-btn') === S.mobilePane;
      b.classList.toggle('is-on', on);
      b.setAttribute('aria-selected', on ? 'true' : 'false');
    });
  }

  function renderReview() {
    renderDocBadges();
    renderMergeBox();
    renderSampleTabs();
    renderActiveSample();
    renderViewer();
    updateReviewFooter();
    applyMobilePane();
  }

  function sanitizeNumberInput(raw) {
    var s = String(raw == null ? '' : raw).trim();
    if (!s || s === '-' || s === '—') return null;
    var n = parseFloat(s.replace(/\./g, '').replace(',', '.'));
    return isNaN(n) ? null : n;
  }

  function confirmSaveAll() {
    var selected = S.samples.filter(function (s) { return s.selected; });
    if (!selected.length || S.busy) return;
    for (var i = 0; i < selected.length; i++) {
      var s = selected[i];
      var lbl = s.sample_code || s.sample_label || ('Amostra ' + (i + 1));
      if (!s.plot_id) {
        S.activeSampleIdx = S.samples.indexOf(s);
        renderReview();
        if (B().toast) B().toast('Escolha o talhão de “' + lbl + '” antes de salvar.');
        return;
      }
      if (!(s.laboratory || '').trim()) {
        S.activeSampleIdx = S.samples.indexOf(s);
        renderReview();
        if (B().toast) B().toast('Informe o laboratório de “' + lbl + '” antes de salvar.');
        return;
      }
      if (!s.collection_date) {
        S.activeSampleIdx = S.samples.indexOf(s);
        renderReview();
        if (B().toast) B().toast('Informe a data da coleta de “' + lbl + '” antes de salvar.');
        return;
      }
    }

    S.busy = true;
    var btn = $('[data-soi-confirm]');
    var genRec = $('[data-soi-gen-rec]').checked;
    btn.disabled = true;
    btn.textContent = genRec ? 'Salvando e calculando…' : 'Salvando…';

    var payload = selected.map(function (s) {
      var cleanVals = {};
      Object.keys(s.values || {}).forEach(function (k) {
        var v = s.values[k];
        if (v != null && v !== '') cleanVals[k] = v;
      });
      return {
        plot_id: +s.plot_id,
        laboratory: (s.laboratory || '').trim(),
        analysis_date: s.collection_date,
        collection_date: s.collection_date,
        report_date: s.report_date || null,
        depth_from: s.depth_from != null ? +s.depth_from : 0,
        depth_to: s.depth_to != null ? +s.depth_to : 20,
        sample_code: s.sample_code || null,
        textural_class: s.textural_class || null,
        observations: s.observations || '',
        values: cleanVals,
        units: s.units || {},
        methods: s.methods || {},
        below_detection_limits: s.below_detection_limits || {},
        source_import_ids: s.source_import_ids || []
      };
    });

    var fd = new FormData();
    fd.append('csrf_token', D.csrf || '');
    fd.append('samples_json', JSON.stringify(payload));
    fd.append('generate_recommendation', genRec ? '1' : '0');

    fetch('/analise-solo/importar-laudos/confirmar', {
      method: 'POST',
      credentials: 'same-origin',
      body: fd
    }).then(function (r) { return r.json(); }).then(function (data) {
      S.busy = false;
      if (!data || !data.ok) {
        updateReviewFooter();
        if (B().toast) B().toast((data && data.error) || 'Não foi possível salvar os laudos.');
        return;
      }
      window.location.href = data.redirect_url || '/analise-solo';
    }).catch(function () {
      S.busy = false;
      updateReviewFooter();
      if (B().toast) B().toast('Erro de conexão ao salvar os laudos. Tente novamente.');
    });
  }

  /* ---------------- Eventos ---------------- */
  var drop = $('[data-soi-drop]');
  var fileInp = $('[data-soi-input]');

  drop.addEventListener('click', function () { fileInp.click(); });
  drop.addEventListener('keydown', function (ev) {
    if (ev.key === 'Enter' || ev.key === ' ') { ev.preventDefault(); fileInp.click(); }
  });
  fileInp.addEventListener('change', function () { addFiles(fileInp.files); fileInp.value = ''; });
  ['dragenter', 'dragover'].forEach(function (evName) {
    drop.addEventListener(evName, function (ev) {
      ev.preventDefault();
      drop.classList.add('is-drag');
    });
  });
  ['dragleave', 'drop'].forEach(function (evName) {
    drop.addEventListener(evName, function (ev) {
      ev.preventDefault();
      drop.classList.remove('is-drag');
    });
  });
  drop.addEventListener('drop', function (ev) {
    if (ev.dataTransfer && ev.dataTransfer.files) addFiles(ev.dataTransfer.files);
  });

  modal.addEventListener('click', function (ev) {
    var t = ev.target;
    var rm = t.closest('[data-soi-rm-file]');
    if (rm) {
      S.files.splice(+rm.getAttribute('data-soi-rm-file'), 1);
      renderFileList();
      return;
    }
    if (t.closest('[data-soi-start]')) { startProcessing(); return; }
    if (t.closest('[data-soi-back-upload]')) { setStage('upload'); return; }
    if (t.closest('[data-soi-manual]')) {
      if (B().closeLayer) B().closeLayer('importar');
      if (B().openForm) B().openForm({ plotId: B().getCurrentPlotId ? B().getCurrentPlotId() : null, from: 'page' });
      return;
    }
    var mok = t.closest('[data-soi-merge-ok]');
    if (mok) { applyMerge(+mok.getAttribute('data-soi-merge-ok')); return; }
    var mno = t.closest('[data-soi-merge-no]');
    if (mno) {
      var idx = +mno.getAttribute('data-soi-merge-no');
      if (S.mergeSuggestions[idx]) S.mergeSuggestions[idx].status = 'dismissed';
      renderMergeBox();
      return;
    }
    var sidx = t.closest('[data-soi-sample-idx]');
    if (sidx) {
      S.activeSampleIdx = +sidx.getAttribute('data-soi-sample-idx');
      var cur = S.samples[S.activeSampleIdx];
      if (cur && cur.source_import_ids && cur.source_import_ids.length) {
        var foundDoc = S.documents.findIndex(function (d) { return d.import_id === cur.source_import_ids[0]; });
        if (foundDoc >= 0) { S.activeDocIdx = foundDoc; S.imgZoom = 1; S.imgRot = 0; }
      }
      renderReview();
      return;
    }
    var didx = t.closest('[data-soi-doc-idx]');
    if (didx) {
      S.activeDocIdx = +didx.getAttribute('data-soi-doc-idx');
      S.imgZoom = 1; S.imgRot = 0;
      renderViewer();
      return;
    }
    var zm = t.closest('[data-soi-zoom]');
    if (zm) {
      var dir = zm.getAttribute('data-soi-zoom');
      S.imgZoom = Math.max(0.5, Math.min(3, S.imgZoom + (dir === 'in' ? 0.25 : -0.25)));
      renderViewer();
      return;
    }
    if (t.closest('[data-soi-rotate]')) {
      S.imgRot = (S.imgRot + 90) % 360;
      renderViewer();
      return;
    }
    var pbtn = t.closest('[data-soi-pane-btn]');
    if (pbtn) {
      S.mobilePane = pbtn.getAttribute('data-soi-pane-btn');
      applyMobilePane();
      return;
    }
    if (t.closest('[data-soi-to-wizard]')) {
      var chosen = S.samples.filter(function (s) { return s.selected; })[0];
      if (!chosen || !B().applyImportedSampleToForm) return;
      var res = B().applyImportedSampleToForm(chosen, { confirmedOverwrite: false });
      var closeImport = function () { if (B().closeLayer) B().closeLayer('importar'); };
      if (res === 'needs_overwrite_confirm') {
        var q = 'O formulário já tem valores preenchidos. Deseja substituí-los pelos dados lidos deste laudo?';
        (window.sfConfirm
          ? window.sfConfirm({ title: 'Substituir os valores do formulário?', text: 'Os valores já preenchidos dão lugar aos dados lidos deste laudo.', ok: 'Substituir', tone: 'neutral' })
          : Promise.resolve(window.confirm(q))).then(function (yes) {
          if (!yes) return;
          B().applyImportedSampleToForm(chosen, { confirmedOverwrite: true });
          closeImport();
        });
        return;
      }
      closeImport();
      return;
    }
    if (t.closest('[data-soi-confirm]')) { confirmSaveAll(); return; }
  });

  modal.addEventListener('change', function (ev) {
    var t = ev.target;
    if (t.matches('[data-soi-sample-on]')) {
      var idx = +t.getAttribute('data-soi-sample-on');
      if (S.samples[idx]) S.samples[idx].selected = t.checked;
      renderSampleTabs();
      updateReviewFooter();
      return;
    }
    var s = S.samples[S.activeSampleIdx];
    if (!s) return;
    if (t.matches('[data-soi-meta]')) {
      var k = t.getAttribute('data-soi-meta');
      s[k] = (k === 'depth_from' || k === 'depth_to') ? (t.value === '' ? null : +t.value) : t.value;
      return;
    }
    if (t.matches('[data-soi-unit]')) {
      s.units = s.units || {};
      s.units[t.getAttribute('data-soi-unit')] = t.value;
      return;
    }
    if (t.matches('[data-soi-method]')) {
      s.methods = s.methods || {};
      s.methods[t.getAttribute('data-soi-method')] = t.value;
      if (t.getAttribute('data-soi-method') === 'ph') renderActiveSample();
      return;
    }
  });

  modal.addEventListener('input', function (ev) {
    var t = ev.target;
    var s = S.samples[S.activeSampleIdx];
    if (!s) return;
    if (t.matches('[data-soi-val]')) {
      var k = t.getAttribute('data-soi-val');
      s.values = s.values || {};
      var parsed = sanitizeNumberInput(t.value);
      if (parsed == null) delete s.values[k];
      else s.values[k] = parsed;
      return;
    }
    if (t.matches('[data-soi-meta]') && (t.tagName === 'INPUT' || t.tagName === 'TEXTAREA')) {
      var mk = t.getAttribute('data-soi-meta');
      s[mk] = (mk === 'depth_from' || mk === 'depth_to') ? (t.value === '' ? null : +t.value) : t.value;
    }
  });

  window.__soilImportOpen = function () {
    S.files = [];
    S.busy = false;
    showUploadError('');
    renderFileList();
    setStage('upload');
    if (B().openLayer) B().openLayer('importar');
  };
})();
