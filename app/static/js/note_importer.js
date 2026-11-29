/* Importador de nota fiscal compartilhado (Nova compra do Estoque e Cadastro de máquinas e bens).
   Um só campo para chave da NF-e, PDF, XML ou foto: confere a chave no navegador, mostra as etapas da leitura,
   tenta de novo quando a nota ainda não foi liberada e avisa pelo Toast. O que fazer com a nota lida
   fica com cada tela, pelos ganchos (hooks):
     apply(payload, ctx)  · nota lida; ctx = { key } ou { viaFile, upload, fileBefore }
     sameNote(upload)     · o arquivo é da nota já importada pela chave
     importedKey()        · chave da nota já importada (evita reler o PDF da mesma nota)
     getFileName() / setFileName(nome) · nome do anexo exibido na tela
     onReset()            · botão "Trocar nota"
   Canvas "Importação de NF-e — Nova Compra". */
(function () {
  'use strict';

  window.SisNoteImporter = function createNoteImporter(opts) {
    const hooks = opts.hooks || {};
    const scope = opts.root || document;
    const $ = (s, el) => (el || scope).querySelector(s);
    const $$ = (s, el) => Array.from((el || scope).querySelectorAll(s));
    const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
    const file = opts.file;
    const nfi = $('[data-nfi]');
    const frame = $('[data-nfi-frame]');
    const keyInput = $('[data-nfi-key]');
    const keyCount = $('[data-nfi-count]');
    const searchBtn = $('[data-nfi-search]');
    const attachBtn = $('[data-nfi-attach]');
    const hintEl = $('[data-nfi-hint]');
    const toastTpl = opts.toastTemplate || document.querySelector('[data-cw-nfe-toast]');
    const HINT_DEFAULT = hintEl ? hintEl.textContent : '';
    const reduced = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    const MAX_FILE = 12 * 1024 * 1024;
    const RETRY_WAIT = [3, 6, 12];
    const UF = { 11: 'RO', 12: 'AC', 13: 'AM', 14: 'RR', 15: 'PA', 16: 'AP', 17: 'TO', 21: 'MA', 22: 'PI', 23: 'CE', 24: 'RN', 25: 'PB', 26: 'PE', 27: 'AL', 28: 'SE', 29: 'BA', 31: 'MG', 32: 'ES', 33: 'RJ', 35: 'SP', 41: 'PR', 42: 'SC', 43: 'RS', 50: 'MS', 51: 'MT', 52: 'GO', 53: 'DF' };
    const MES = ['jan', 'fev', 'mar', 'abr', 'mai', 'jun', 'jul', 'ago', 'set', 'out', 'nov', 'dez'];
    const STAGES = {
      key: [['Conferindo a chave', 'Chave conferida'], ['Procurando a nota', 'Nota encontrada'], ['Preenchendo os campos', 'Campos preenchidos']],
      file: [['Enviando o arquivo', 'Arquivo recebido'], ['Procurando a chave na nota', 'Nota identificada'], ['Lendo itens e valores', 'Itens lidos'], ['Preenchendo os campos', 'Campos preenchidos']],
    };
    const ICON = {
      done: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="3.5" stroke-linecap="round" stroke-linejoin="round"><path d="M5 12l5 5L20 7"/></svg>',
      warn: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="3.5" stroke-linecap="round"><path d="M12 7v6M12 17h.01"/></svg>',
    };
    const ORIGIN = { oficial: 'Dados oficiais da nota', ia: 'Leitura por IA · confira os valores' };
    const NOTE_FIELDS = ['supplier', 'invoice', 'date', 'notes'];
    let mode = 'idle';
    let current = null;       // AbortController da consulta em andamento
    let stage = null;         // etapas exibidas durante a leitura
    let fileBefore = '';      // anexo que existia antes de escolher outro arquivo
    let autoTimer = null;
    let retryTimer = null;
    let lastLen = 0;
    let activeFile = null;    // arquivo cuja leitura está valendo

    const cleanKey = (raw) => String(raw || '').replace(/\D/g, '').slice(0, 44);
    const groupKey = (k) => k.replace(/(.{4})/g, '$1 ').trim();
    const dvOk = (k) => {
      if (k.length !== 44) return false;
      let s = 0;
      for (let i = 0; i < 43; i += 1) s += Number(k[42 - i]) * (2 + (i % 8));
      const r = s % 11;
      return (r < 2 ? 0 : 11 - r) === Number(k[43]);
    };
    const parseKey = (k) => ({
      uf: UF[k.slice(0, 2)] || k.slice(0, 2), ano: k.slice(2, 4), mes: MES[Number(k.slice(4, 6)) - 1] || k.slice(4, 6),
      modelo: k.slice(20, 22), serie: String(Number(k.slice(22, 25))), numero: Number(k.slice(25, 34)).toLocaleString('pt-BR'),
    });
    const csrf = () => (typeof opts.csrf === 'function' ? opts.csrf() : '');
    const later = (fn, ms) => setTimeout(fn, reduced ? 0 : ms);

    function setHint(text, tone, html) {
      if (!hintEl) return;
      hintEl.classList.toggle('is-bad', tone === 'bad');
      hintEl.classList.toggle('is-warn', tone === 'warn');
      if (html) hintEl.innerHTML = html; else hintEl.textContent = text;
    }

    function setMode(next) {
      mode = next;
      if (!nfi) return;
      $$('[data-nfi-sec]', nfi).forEach((el) => { el.hidden = el.dataset.nfiSec !== next; });
      nfi.classList.toggle('is-reading', next === 'reading');
      frame.classList.toggle('is-reading', next === 'reading');
      frame.classList.toggle('is-drag', next === 'drag');
      frame.classList.toggle('is-done', next === 'done');
      frame.classList.toggle('is-swap', next === 'confirm');
      if (next !== 'idle') frame.classList.remove('is-ok', 'is-bad');
      if (next === 'idle') syncKey();
      if (next === 'reading') setHint('');
    }

    function syncKey() {
      if (!keyInput) return;
      const d = cleanKey(keyInput.value);
      const full = d.length === 44;
      const info = full ? parseKey(d) : null;
      const ok = full && dvOk(d) && info.modelo === '55';
      keyCount.hidden = !(d.length && !full);
      keyCount.textContent = `${d.length}/44`;
      searchBtn.hidden = !ok;
      attachBtn.hidden = ok;
      frame.classList.toggle('is-ok', ok);
      frame.classList.toggle('is-bad', full && !ok);
      if (!d.length) setHint(HINT_DEFAULT);
      else if (!full) setHint(`Faltam ${44 - d.length} dígitos. A chave fica na parte de cima do DANFE, abaixo do código de barras.`);
      else if (!dvOk(d)) setHint('O último dígito não confere com o restante da chave. Confira a chave — nenhuma consulta foi feita.', 'bad');
      else if (info.modelo !== '55') setHint(`Essa chave é de outro tipo de documento (modelo ${info.modelo}). Use a chave de uma nota fiscal eletrônica.`, 'bad');
      else {
        setHint('', '', `<span class="nfi-chip">✓ Chave válida</span><span class="nfi-chip">NF ${esc(info.numero)} · Série ${esc(info.serie)}</span><span class="nfi-chip">${esc(info.uf)} · ${esc(info.mes)}/${esc(info.ano)}</span>`);
      }
      return ok ? d : '';
    }

    // ---- etapas exibidas enquanto a resposta não chega; a resposta ajusta pela origem real
    function paintStages() {
      if (!stage) return;
      const list = STAGES[stage.kind];
      const items = list.map((s, i) => {
        const mark = stage.marks[i];
        const st = mark ? mark.status : i < stage.idx ? 'done' : i === stage.idx ? 'now' : 'todo';
        return { st, text: mark ? mark.label : (i < stage.idx ? s[1] : s[0]) };
      });
      const cur = items[stage.idx];
      const curText = cur.st === 'now' ? `${list[stage.idx][0]}…` : cur.text;
      $('[data-nfi-now]').textContent = curText;
      $('[data-nfi-sub]').textContent = `${stage.sub} · etapa ${stage.idx + 1} de ${list.length}`;
      $('[data-nfi-list]').innerHTML = items.map((it) => `<li class="is-${it.st}"><span class="nfi-dot ${it.st}" aria-hidden="true">${ICON[it.st] || ''}</span>${esc(it.text)}</li>`).join('');
      $('[data-nfi-tick]').innerHTML = `<span class="nfi-dot ${cur.st}" aria-hidden="true">${ICON[cur.st] || ''}</span><span class="nfi-tick-tx is-${cur.st}">${esc(curText)}</span>`;
      $('[data-nfi-seg]').innerHTML = items.map((it) => `<i class="is-${it.st}"></i>`).join('');
      const doneCount = items.filter((it) => it.st === 'done' || it.st === 'warn').length;
      $('[data-nfi-bar]').style.width = `${Math.min(100, Math.round(((doneCount + 0.5) / list.length) * 100))}%`;
    }
    function stageStart(kind, sub) {
      stageStop();
      stage = { kind, sub, idx: 0, marks: [], timers: [] };
      setMode('reading');
      paintStages();
      // Avança sozinho até a etapa que depende da resposta do servidor.
      const plan = kind === 'key' ? [450] : [900, 2400];
      let at = 0;
      plan.forEach((ms) => { at += ms; stage.timers.push(setTimeout(() => stageMark('done'), reduced ? 0 : at)); });
    }
    function stageClearTimers() { if (stage) { stage.timers.forEach(clearTimeout); stage.timers = []; } }
    function stageStop() { stageClearTimers(); stage = null; }
    // Fecha a etapa atual com ✓ ou ! por um instante e passa para a próxima.
    function stageMark(status, label) {
      const s = stage;
      if (!s) return Promise.resolve();
      const list = STAGES[s.kind];
      s.marks[s.idx] = { status, label: label || (status === 'warn' ? list[s.idx][0] : list[s.idx][1]) };
      paintStages();
      return new Promise((resolve) => {
        later(() => {
          if (stage === s && s.idx < list.length - 1 && status === 'done') { s.idx += 1; paintStages(); }
          resolve();
        }, status === 'warn' ? 700 : 450);
      });
    }
    async function stageFinish(waitLabel) {
      const s = stage;
      if (!s) return;
      stageClearTimers();
      const last = STAGES[s.kind].length - 1;
      while (stage === s && s.idx < last) await stageMark('done', s.idx === last - 1 ? waitLabel : undefined);
      if (stage === s) await stageMark('done');
    }
    async function stageFail() {
      const s = stage;
      if (!s) return;
      stageClearTimers();
      await stageMark('warn');
      if (stage === s) stageStop();
    }

    // ---- Toast da importação (padrão cg-toast, visual renovado)
    let toastTimer = null;
    const TOAST_ICON = {
      ok: ICON.done.replace('stroke-width="3.5"', 'stroke-width="3"'),
      error: ICON.warn.replace('stroke-width="3.5"', 'stroke-width="3"'),
      wait: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.6" stroke-linecap="round"><circle cx="12" cy="12" r="8"/><path d="M12 8v4l3 2"/></svg>',
      info: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"><path d="M9 14l-4-4 4-4M5 10h9a5 5 0 010 10h-2"/></svg>',
    };
    function closeToast() {
      clearTimeout(toastTimer);
      const t = document.querySelector('.cw-nfe-toast');
      if (!t || t.classList.contains('is-out')) return;
      t.classList.add('is-out');
      setTimeout(() => t.remove(), 250);
    }
    function showToast({ kind = 'ok', title, detail = '', origin = '', action = null, ms = 0 }) {
      clearTimeout(toastTimer);
      document.querySelector('.cw-nfe-toast')?.remove();
      const toast = toastTpl.content.firstElementChild.cloneNode(true);
      toast.classList.add(`is-${kind === 'error' ? 'error' : kind}`);
      if (kind === 'error') toast.setAttribute('role', 'alert');
      $('[data-cg-toast-icon]', toast).innerHTML = TOAST_ICON[kind] || TOAST_ICON.ok;
      $('[data-cw-toast-title]', toast).textContent = title;
      const reason = $('[data-cw-toast-reason]', toast);
      reason.textContent = detail;
      reason.hidden = !detail;
      const src = $('[data-cw-toast-src]', toast);
      src.textContent = ORIGIN[origin] || '';
      src.hidden = !ORIGIN[origin];
      const act = $('[data-cw-toast-act]', toast);
      if (action) {
        act.textContent = action.label;
        act.hidden = false;
        act.addEventListener('click', () => { closeToast(); action.fn(); }, { once: true });
      }
      $('[data-cg-toast-close]', toast).addEventListener('click', closeToast);
      if (ms) {
        // A linha de tempo pausa com o mouse em cima; o fechamento acompanha.
        toast.classList.add('is-timed');
        toast.style.setProperty('--nfi-ms', `${ms}ms`);
        let left = ms;
        let since = Date.now();
        const arm = () => { since = Date.now(); toastTimer = setTimeout(closeToast, left); };
        toast.addEventListener('mouseenter', () => { clearTimeout(toastTimer); left -= Date.now() - since; });
        toast.addEventListener('mouseleave', arm);
        arm();
      }
      document.body.appendChild(toast);
      return toast;
    }

    // 202: a nota ainda não foi liberada. Tenta de novo sozinho (3 s, 6 s, 12 s) e oferece "Tentar agora".
    function scheduleRetry(attempt, run) {
      clearInterval(retryTimer);
      if (attempt >= RETRY_WAIT.length) {
        showToast({ kind: 'error', title: 'A nota ainda não foi liberada', detail: 'Notas emitidas há poucos minutos podem demorar. Tente de novo mais tarde ou preencha à mão.', action: { label: 'Tentar de novo', fn: () => run(0) } });
        return;
      }
      let left = RETRY_WAIT[attempt];
      const toast = showToast({ kind: 'wait', title: 'A nota ainda está sendo liberada', detail: `Vamos tentar de novo sozinhos em ${left} s.`, action: { label: 'Tentar agora', fn: () => { clearInterval(retryTimer); run(attempt + 1); } } });
      toast.addEventListener('click', (e) => { if (e.target.closest('[data-cg-toast-close]')) clearInterval(retryTimer); });
      retryTimer = setInterval(() => {
        left -= 1;
        if (left > 0) { $('[data-cw-toast-reason]', toast).textContent = `Vamos tentar de novo sozinhos em ${left} s.`; return; }
        clearInterval(retryTimer);
        closeToast();
        run(attempt + 1);
      }, 1000);
    }

    function abortCurrent() {
      clearTimeout(autoTimer);
      clearInterval(retryTimer);
      if (current) current.abort();
      current = null;
    }

    async function request(url, fd, ctl) {
      const resp = await fetch(url, { method: 'POST', body: fd, headers: { 'X-Requested-With': 'fetch' }, signal: ctl.signal });
      const payload = await resp.json().catch(() => ({}));
      const relogin = [401, 403].includes(resp.status) || resp.redirected;
      return { resp, payload, message: payload.message || (relogin ? 'Recarregue a página e tente novamente.' : '') };
    }

    async function lookupKey(key, attempt = 0) {
      abortCurrent();
      const ctl = new AbortController();
      current = ctl;
      stageStart('key', `Chave ${key.slice(0, 4)} … ${key.slice(-4)}`);
      const fd = new FormData();
      fd.append('csrf_token', csrf());
      fd.append('access_key', key);
      let r;
      try {
        r = await request(opts.keyUrl || '/insumos/comprados/consultar-chave', fd, ctl);
      } catch {
        if (ctl.signal.aborted) return;
        await stageFail(); setMode('idle');
        showToast({ kind: 'error', title: 'A consulta foi interrompida', detail: 'Confira a internet e tente de novo.', action: { label: 'Tentar de novo', fn: () => lookupKey(key) } });
        return;
      }
      if (current !== ctl) return;
      current = null;
      if (r.resp.status === 202) { await stageFail(); setMode('idle'); scheduleRetry(attempt, (n) => lookupKey(key, n)); return; }
      if (!r.resp.ok || !r.payload.ok) {
        await stageFail(); setMode('idle');
        showToast({ kind: 'error', title: 'Não foi possível importar a nota', detail: r.message || 'A consulta está indisponível no momento. Tente de novo ou anexe a foto ou o PDF.', action: r.resp.status >= 500 ? { label: 'Tentar de novo', fn: () => lookupKey(key) } : null });
        return;
      }
      await stageFinish('Nota encontrada');
      if (current) return;
      stageStop();
      hooks.apply(r.payload, { key });
    }

    async function readNoteFile(chosen, attempt = 0) {
      if (!chosen) return;
      abortCurrent();
      const ctl = new AbortController();
      current = ctl;
      stageStart('file', chosen.name);
      const fd = new FormData();
      fd.append('csrf_token', csrf());
      fd.append('file', chosen);
      const imported = hooks.importedKey ? hooks.importedKey() : '';
      if (imported) fd.append('imported_key', imported);
      const keepHint = () => setHint(`${chosen.name} continua anexado. Preencha à mão ou envie outro arquivo.`, 'warn');
      let r;
      try {
        r = await request(opts.fileUrl || '/insumos/comprados/ler-nota', fd, ctl);
      } catch {
        if (ctl.signal.aborted) return;
        await stageFail(); setMode('idle'); keepHint();
        showToast({ kind: 'error', title: 'A leitura foi interrompida', detail: 'Confira a internet e tente de novo, ou preencha os dados à mão.', action: { label: 'Tentar de novo', fn: () => readNoteFile(chosen) } });
        return;
      }
      if (current !== ctl || activeFile !== chosen) return;
      current = null;
      if (r.resp.status === 202) { await stageFail(); setMode('idle'); keepHint(); scheduleRetry(attempt, (n) => readNoteFile(chosen, n)); return; }
      if (!r.resp.ok || !r.payload.ok) {
        await stageFail(); setMode('idle'); keepHint();
        showToast({ kind: 'error', title: 'Não conseguimos ler esta nota', detail: r.message || 'Envie um arquivo mais nítido ou preencha os dados à mão.', action: r.resp.status === 503 ? { label: 'Tentar de novo', fn: () => readNoteFile(chosen) } : null });
        return;
      }
      const upload = r.payload.upload_token ? { token: r.payload.upload_token, name: chosen.name } : null;
      if (r.payload.same_note) {
        await stageFinish('Mesma nota já importada');
        stageStop();
        hooks.sameNote?.(upload);
        showToast({ kind: 'info', title: 'Arquivo anexado', detail: 'É a mesma nota que você já importou pela chave. Nada foi alterado.', ms: 4500 });
        return;
      }
      await stageFinish(r.payload.origem === 'ia' ? 'Itens lidos com IA' : 'Dados oficiais recebidos');
      if (current) return;
      stageStop();
      hooks.apply(r.payload, { viaFile: true, upload, fileBefore });
    }

    function chooseFile(chosen) {
      if (!chosen) return;
      const okType = /pdf$/i.test(chosen.type) || /\.(pdf|xml)$/i.test(chosen.name) || /xml$/i.test(chosen.type) || /^image\/(jpeg|png|webp|heic|heif)$/i.test(chosen.type) || /\.(jpe?g|png|webp|heic)$/i.test(chosen.name);
      if (!okType) {
        showToast({ kind: 'error', title: 'Tipo de arquivo não aceito', detail: 'Envie a nota em PDF, XML ou uma foto (JPG, PNG ou WEBP).' });
        return;
      }
      if (chosen.size > MAX_FILE) {
        showToast({ kind: 'error', title: 'Arquivo muito grande', detail: 'Envie um PDF ou uma foto de até 12 MB.' });
        return;
      }
      if (file.files[0] !== chosen) {
        try { const dt = new DataTransfer(); dt.items.add(chosen); file.files = dt.files; } catch (err) { /* navegador antigo: segue só com a leitura */ }
      }
      fileBefore = hooks.getFileName();
      hooks.setFileName(chosen.name);
      activeFile = chosen;
      readNoteFile(chosen);
    }

    if (nfi && file && keyInput) {
      keyInput.addEventListener('input', (e) => {
        clearTimeout(autoTimer);
        const d = cleanKey(keyInput.value);
        const pasted = (e.inputType || '').startsWith('insertFromPaste') || d.length - lastLen > 8;
        lastLen = d.length;
        if (pasted && d.length === 44) keyInput.value = groupKey(d);
        const ok = syncKey();
        // Colou uma chave válida: busca sozinha.
        if (pasted && ok) autoTimer = setTimeout(() => lookupKey(ok), 600);
      });
      keyInput.addEventListener('keydown', (e) => {
        if (e.key !== 'Enter') return;
        e.preventDefault();
        const ok = syncKey();
        if (ok) lookupKey(ok);
      });
      keyInput.addEventListener('blur', () => { const d = cleanKey(keyInput.value); if (d.length === 44) keyInput.value = groupKey(d); });
      searchBtn.addEventListener('click', () => { const ok = syncKey(); if (ok) lookupKey(ok); });
      attachBtn.addEventListener('click', () => file.click());
      file.addEventListener('change', () => { if (file.files && file.files[0]) chooseFile(file.files[0]); });
      $('[data-nfi-cancel]').addEventListener('click', () => {
        const viaFile = stage && stage.kind === 'file';
        abortCurrent();
        stageStop();
        setMode('idle');
        const name = hooks.getFileName();
        if (viaFile && name) setHint(`${name} continua anexado. Preencha à mão ou tente de novo.`, 'warn');
        keyInput.focus();
      });
      $('[data-nfi-reset]').addEventListener('click', () => {
        hooks.onReset?.();
        keyInput.value = '';
        lastLen = 0;
        setMode('idle');
        keyInput.focus();
      });
      // Arrastar e soltar o PDF ou a foto em cima do campo
      nfi.addEventListener('dragover', (e) => {
        if (!e.dataTransfer || ![...e.dataTransfer.types].includes('Files') || mode === 'reading') return;
        e.preventDefault();
        if (mode !== 'drag') { nfi.dataset.prev = mode; setMode('drag'); }
      });
      nfi.addEventListener('dragleave', (e) => {
        if (mode === 'drag' && !nfi.contains(e.relatedTarget)) setMode(nfi.dataset.prev || 'idle');
      });
      nfi.addEventListener('drop', (e) => {
        if (mode !== 'drag') return;
        e.preventDefault();
        const chosen = e.dataTransfer.files && e.dataTransfer.files[0];
        setMode(nfi.dataset.prev || 'idle');
        chooseFile(chosen);
      });
      document.addEventListener('keydown', (e) => { if (e.key === 'Escape' && document.querySelector('.cw-nfe-toast')) closeToast(); });
      setMode('idle');
    }

    return {
      setMode, setHint, syncKey, parseKey, showToast, closeToast, ORIGIN,
      get mode() { return mode; },
      clearKey() { if (keyInput) keyInput.value = ''; lastLen = 0; },
      forgetFile() { if (file) file.value = ''; activeFile = null; },
      // Faixa "Nota importada" (título, resumo e origem) e anexo.
      paintDone(info, fileName) {
        $('[data-nfi-done-title]').textContent = info.title;
        $('[data-nfi-done-sub]').textContent = info.sub;
        $('[data-nfi-done-src]').textContent = (ORIGIN[info.origem] || ORIGIN.oficial).split(' · ')[0];
        const chip = $('[data-nfi-done-file]');
        chip.hidden = !fileName;
        chip.textContent = fileName ? `${fileName} · anexada` : '';
        setMode('done');
      },
      // Outra nota já está aqui: uma pergunta curta dentro do próprio campo.
      askSwap(title, sub) {
        $('[data-nfi-swap-title]').textContent = title;
        $('[data-nfi-swap-sub]').textContent = sub;
        setMode('confirm');
        const yes = $('[data-nfi-swap-yes]');
        const no = $('[data-nfi-swap-no]');
        yes.focus({ preventScroll: true });
        return new Promise((resolve) => {
          const done = (answer) => {
            yes.removeEventListener('click', onYes); no.removeEventListener('click', onNo);
            document.removeEventListener('keydown', onKey);
            resolve(answer);
          };
          const onYes = () => done(true);
          const onNo = () => done(false);
          const onKey = (e) => { if (e.key === 'Escape') done(false); };
          yes.addEventListener('click', onYes); no.addEventListener('click', onNo);
          document.addEventListener('keydown', onKey);
        });
      },
    };
  };
})();
