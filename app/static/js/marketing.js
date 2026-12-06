// Marketing do SiSFarm: menu, ficha do lead, formulários e aprovações. As regras ficam no servidor.
(() => {
  const app = document.querySelector('[data-mk-app]');
  if (!app) return;
  const csrf = app.dataset.csrf || '';
  const $ = (sel, root = document) => root.querySelector(sel);
  const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));

  // ---------- aviso e chamadas ----------
  const toastEl = $('[data-mk-toast]');
  let toastTimer = null;
  const toast = (text, error = false) => {
    if (!toastEl) return;
    toastEl.textContent = text;
    toastEl.classList.toggle('is-error', error);
    toastEl.hidden = false;
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => { toastEl.hidden = true; }, error ? 6000 : 3500);
  };
  const post = async (url, payload = {}) => {
    let res;
    try {
      res = await fetch(url, {
        method: 'POST', credentials: 'same-origin',
        headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': csrf },
        body: JSON.stringify(payload),
      });
    } catch (e) {
      throw new Error('Sem conexão. Confira a internet e tente de novo.');
    }
    let data = {};
    try { data = await res.json(); } catch (e) { /* resposta sem JSON */ }
    if (!res.ok || !data.ok) throw new Error(data.error || 'Não deu certo. Atualize a página e tente de novo.');
    return data;
  };
  const busy = (btn, on) => { if (btn) { btn.disabled = on; btn.classList.toggle('is-busy', on); } };
  const confirmBox = (opts) => (window.sfConfirm ? window.sfConfirm(opts) : Promise.resolve(window.confirm(opts.title)));
  const reloadSoon = (ms = 700) => setTimeout(() => window.location.reload(), ms);

  // ---------- menu no celular ----------
  const side = $('[data-mk-side]');
  const menuBtn = $('[data-mk-menu]');
  const setMenu = (open) => {
    if (!side || !menuBtn) return;
    side.classList.toggle('is-open', open);
    menuBtn.setAttribute('aria-expanded', String(open));
    menuBtn.setAttribute('aria-label', open ? 'Fechar o menu' : 'Abrir o menu');
  };
  menuBtn?.addEventListener('click', () => setMenu(!side.classList.contains('is-open')));
  document.addEventListener('click', (e) => { if (side?.classList.contains('is-open') && !side.contains(e.target)) setMenu(false); });
  document.addEventListener('keydown', (e) => { if (e.key === 'Escape') setMenu(false); });

  // ---------- copiar ----------
  document.addEventListener('click', async (e) => {
    const btn = e.target.closest('[data-mk-copy]');
    if (!btn || !btn.dataset.mkCopy) return;
    try { await navigator.clipboard.writeText(btn.dataset.mkCopy); toast('Copiado.'); }
    catch (err) { toast('Não deu para copiar. Selecione e copie à mão.', true); }
  });

  // ---------- rodar agora ----------
  $$('[data-mk-run]').forEach((btn) => btn.addEventListener('click', async () => {
    busy(btn, true);
    try { const data = await post('/marketing/rodar'); toast(data.message); reloadSoon(1600); }
    catch (err) { toast(err.message, true); busy(btn, false); }
  }));

  // ---------- filtros ----------
  $$('[data-mk-autosubmit]').forEach((el) => el.addEventListener('change', () => el.form?.submit()));

  // ---------- máscara decimal (100 -> 1,00) ----------
  const maskDecimal = (input) => {
    const digits = input.value.replace(/\D/g, '').replace(/^0+(?=\d)/, '');
    if (!digits) { input.value = ''; return; }
    const padded = digits.padStart(3, '0');
    const int = padded.slice(0, -2).replace(/\B(?=(\d{3})+(?!\d))/g, '.');
    input.value = `${int},${padded.slice(-2)}`;
  };
  document.addEventListener('input', (e) => { if (e.target.matches?.('[data-mk-decimal]')) maskDecimal(e.target); });
  const toNumber = (text) => (text ? Number(String(text).replace(/\./g, '').replace(',', '.')) : null);
  const fromNumber = (num) => (num === '' || num === null || num === undefined ? '' : Number(num).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 }));

  // ---------- leads: ficha ----------
  const panel = $('[data-mk-ficha-panel]');
  const loadFicha = async (id, push = true) => {
    if (!panel) return;
    const current = $('[data-mk-ficha]', panel);
    current?.classList.add('is-loading');
    try {
      const res = await fetch(`/marketing/leads/${id}/ficha`, { credentials: 'same-origin' });
      if (!res.ok) throw new Error();
      panel.innerHTML = await res.text();
      $$('[data-mk-row]').forEach((row) => row.classList.toggle('is-open', row.dataset.mkRow === String(id)));
      if (push) {
        const url = new URL(window.location.href);
        url.searchParams.set('lead', id);
        history.replaceState(null, '', url);
      }
      if (window.matchMedia('(max-width: 1023px)').matches) panel.scrollIntoView({ behavior: 'smooth', block: 'start' });
    } catch (err) {
      current?.classList.remove('is-loading');
      toast('Não deu para abrir a ficha. Tente de novo.', true);
    }
  };
  document.addEventListener('click', (e) => {
    const link = e.target.closest('[data-mk-open]');
    if (!link || e.metaKey || e.ctrlKey || e.shiftKey) return;
    e.preventDefault();
    loadFicha(link.dataset.mkOpen);
  });
  const fichaLead = () => { const el = $('[data-mk-ficha]'); return el ? JSON.parse(el.dataset.lead || '{}') : null; };

  panel?.addEventListener('click', async (e) => {
    const lead = fichaLead();
    if (!lead) return;
    const pauseBtn = e.target.closest('[data-mk-pause]');
    if (pauseBtn) {
      busy(pauseBtn, true);
      try { const data = await post(`/marketing/leads/${lead.id}/pausa`, { paused: pauseBtn.dataset.mkPause === '1' }); toast(data.message); loadFicha(lead.id, false); }
      catch (err) { toast(err.message, true); busy(pauseBtn, false); }
      return;
    }
    if (e.target.closest('[data-mk-edit]')) { openLeadDialog(lead); return; }
    if (e.target.closest('[data-mk-delete]')) {
      const yes = await confirmBox({ title: `Apagar ${lead.name}? O lead e todo o histórico dele saem do Marketing. Não dá para desfazer.`, ok: 'Apagar' });
      if (!yes) return;
      try { const data = await post(`/marketing/leads/${lead.id}/apagar`); toast(data.message); const url = new URL(window.location.href); url.searchParams.delete('lead'); setTimeout(() => { window.location.href = url; }, 700); }
      catch (err) { toast(err.message, true); }
    }
  });
  panel?.addEventListener('change', async (e) => {
    const select = e.target.closest('[data-mk-stage]');
    const lead = fichaLead();
    if (!select || !lead) return;
    const label = select.options[select.selectedIndex].text;
    const yes = await confirmBox({ title: `Mover ${lead.name} para ${label}?`, text: 'A régua da etapa nova passa a valer na próxima rodada.', ok: 'Mover', tone: 'neutral' });
    if (!yes) { loadFicha(lead.id, false); return; }
    try { const data = await post(`/marketing/leads/${lead.id}/etapa`, { stage: select.value }); toast(data.message); reloadSoon(); }
    catch (err) { toast(err.message, true); loadFicha(lead.id, false); }
  });

  // ---------- leads: seleção em lote ----------
  const bulk = $('[data-mk-bulk]');
  const checks = () => $$('[data-mk-check]');
  const syncBulk = () => {
    if (!bulk) return;
    const n = checks().filter((c) => c.checked).length;
    bulk.hidden = n === 0;
    $('[data-mk-bulk-count]', bulk).textContent = `${n} selecionado${n === 1 ? '' : 's'}`;
  };
  document.addEventListener('change', (e) => { if (e.target.matches?.('[data-mk-check]')) syncBulk(); });
  $('[data-mk-bulk-clear]')?.addEventListener('click', () => { checks().forEach((c) => { c.checked = false; }); syncBulk(); });
  $$('[data-mk-bulk-action]').forEach((btn) => btn.addEventListener('click', async () => {
    const ids = checks().filter((c) => c.checked).map((c) => c.value);
    const action = btn.dataset.mkBulkAction;
    if (action === 'pausar') {
      const yes = await confirmBox({ title: `Pausar as automações de ${ids.length} pessoa${ids.length === 1 ? '' : 's'}?`, text: 'As mensagens pendentes delas são canceladas.', ok: 'Pausar', tone: 'neutral' });
      if (!yes) return;
    }
    busy(btn, true);
    try { const data = await post('/marketing/leads-em-lote', { ids, action }); toast(data.message); reloadSoon(); }
    catch (err) { toast(err.message, true); busy(btn, false); }
  }));

  // ---------- leads: novo / editar ----------
  const dialog = $('[data-mk-lead-dialog]');
  const form = $('[data-mk-lead-form]');
  let editingId = null;
  const openLeadDialog = (lead = null) => {
    if (!dialog || !form) return;
    form.reset();
    editingId = lead ? lead.id : null;
    $('[data-mk-lead-title]', dialog).textContent = lead ? 'Editar lead' : 'Novo lead';
    if (lead) {
      ['name', 'email', 'phone', 'farm_name', 'city', 'state', 'coffee_type', 'source', 'notes'].forEach((k) => {
        const field = form.elements[k];
        if (!field) return;
        if (k === 'source' && ![...field.options].some((o) => o.value === lead[k])) return;
        field.value = lead[k] || '';
      });
      form.elements.area_ha.value = fromNumber(lead.area_ha);
    }
    $('[data-mk-form-error]', form).hidden = true;
    dialog.showModal();
    form.elements.name.focus();
  };
  $$('[data-mk-new-lead]').forEach((btn) => btn.addEventListener('click', () => openLeadDialog()));
  dialog?.addEventListener('click', (e) => { if (e.target === dialog || e.target.closest('[data-mk-close]')) dialog.close(); });
  form?.addEventListener('submit', async (e) => {
    e.preventDefault();
    const payload = Object.fromEntries(new FormData(form).entries());
    payload.area_ha = toNumber(payload.area_ha);
    const error = $('[data-mk-form-error]', form);
    const btn = form.querySelector('[type="submit"]');
    busy(btn, true);
    try {
      const data = await post(editingId ? `/marketing/leads/${editingId}` : '/marketing/leads', payload);
      dialog.close();
      toast(data.message);
      setTimeout(() => { window.location.href = `/marketing/leads?lead=${data.id}`; }, 500);
    } catch (err) {
      error.textContent = err.message;
      error.hidden = false;
      busy(btn, false);
    }
  });

  // ---------- réguas ----------
  $$('[data-mk-flow]').forEach((btn) => btn.addEventListener('click', async () => {
    const on = btn.dataset.mkFlowOn === '1';
    const yes = await confirmBox({ title: btn.dataset.confirmTitle, text: btn.dataset.confirmText, ok: on ? 'Ligar' : 'Desligar', tone: on ? 'neutral' : 'danger' });
    if (!yes) return;
    busy(btn, true);
    try { const data = await post(`/marketing/reguas/${btn.dataset.mkFlow}/${on ? 'ligar' : 'desligar'}`); toast(data.message); reloadSoon(1400); }
    catch (err) { toast(err.message, true); busy(btn, false); }
  }));

  // ---------- links ----------
  const linkForm = $('[data-mk-link-form]');
  const slugify = (text) => text.normalize('NFKD').replace(/[̀-ͯ]/g, '').toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 40).replace(/-+$/, '');
  const preview = $('[data-mk-link-preview]');
  const host = preview ? preview.dataset.base.replace(/^https?:\/\//, '') : '';
  const updatePreview = () => {
    if (!linkForm || !preview || linkForm.dataset.created) return;
    const f = linkForm.elements;
    const slug = slugify(`${f.source.value}-${f.campaign.value.trim() || f.destination.value}`);
    preview.textContent = `${host}/l/${slug}`;
    preview.title = preview.textContent;
  };
  linkForm?.addEventListener('input', updatePreview);
  linkForm?.addEventListener('change', updatePreview);
  updatePreview();
  linkForm?.addEventListener('submit', async (e) => {
    e.preventDefault();
    const payload = Object.fromEntries(new FormData(linkForm).entries());
    const error = $('[data-mk-form-error]', linkForm);
    const btn = linkForm.querySelector('[type="submit"]');
    busy(btn, true);
    error.hidden = true;
    try {
      const data = await post('/marketing/links', payload);
      linkForm.dataset.created = '1';
      preview.textContent = data.url.replace(/^https?:\/\//, '');
      preview.title = data.url;
      const copy = $('[data-mk-link-copy]', linkForm);
      copy.dataset.mkCopy = data.url;
      copy.hidden = false;
      const qr = $('[data-mk-qr]', linkForm);
      const img = new Image();
      img.alt = `QR Code de /l/${data.slug}`;
      img.src = `/marketing/links/${data.id}/qr.svg`;
      qr.replaceChildren(img);
      const dl = $('[data-mk-qr-download]', linkForm);
      dl.href = `/marketing/links/${data.id}/qr.svg?baixar=1`;
      dl.hidden = false;
      btn.textContent = 'Criar outro link';
      busy(btn, false);
      toast('Link criado. Ele já aparece na lista quando você atualizar a página.');
      btn.addEventListener('click', (ev) => { ev.preventDefault(); window.location.reload(); }, { once: true });
    } catch (err) {
      error.textContent = err.message;
      error.hidden = false;
      busy(btn, false);
    }
  });
  $$('[data-mk-archive]').forEach((btn) => btn.addEventListener('click', async () => {
    const yes = await confirmBox({ title: btn.dataset.confirmTitle, text: 'Ele sai da lista, mas quem clicar continua chegando ao destino.', ok: 'Arquivar' });
    if (!yes) return;
    try { const data = await post(`/marketing/links/${btn.dataset.mkArchive}/arquivar`); toast(data.message); reloadSoon(); }
    catch (err) { toast(err.message, true); }
  }));

  // ---------- relatório da IA ----------
  $$('[data-mk-message]').forEach((item) => {
    const id = item.dataset.mkMessage;
    const finish = (text) => {
      item.classList.add('is-done');
      $$('button, input, textarea', item).forEach((el) => { el.disabled = true; });
      const done = document.createElement('p');
      done.className = 'mk-small';
      done.setAttribute('role', 'status');
      done.textContent = text;
      $('.mk-approval-actions', item).replaceWith(done);
    };
    $('[data-mk-approve]', item)?.addEventListener('click', async (e) => {
      const payload = {};
      const body = $('[data-mk-body]', item);
      const subject = $('[data-mk-subject]', item);
      if (body) payload.body = body.value;
      if (subject) payload.subject = subject.value;
      busy(e.currentTarget, true);
      try { const data = await post(`/marketing/mensagens/${id}/aprovar`, payload); finish(data.message); toast(data.message); }
      catch (err) { toast(err.message, true); busy(e.currentTarget, false); }
    });
    $('[data-mk-discard]', item)?.addEventListener('click', async (e) => {
      const btn = e.currentTarget;
      const yes = await confirmBox({ title: 'Descartar esta mensagem?', text: 'Ela não sai, e a régua segue para o próximo passo.', ok: 'Descartar' });
      if (!yes) return;
      busy(btn, true);
      try { const data = await post(`/marketing/mensagens/${id}/descartar`); finish(data.message); toast(data.message); }
      catch (err) { toast(err.message, true); busy(btn, false); }
    });
  });
  $$('[data-mk-ai-pause]').forEach((btn) => btn.addEventListener('click', async () => {
    const pause = btn.dataset.mkAiPause === '1';
    if (pause) {
      const yes = await confirmBox({ title: btn.dataset.confirmTitle, text: btn.dataset.confirmText, ok: 'Pausar', tone: 'neutral' });
      if (!yes) return;
    }
    busy(btn, true);
    try { const data = await post('/marketing/ia/pausa', { paused: pause }); toast(data.message); reloadSoon(); }
    catch (err) { toast(err.message, true); busy(btn, false); }
  }));
  // ---------- níveis da IA e sugestões do Piloto ----------
  $$('[data-mk-level]').forEach((btn) => btn.addEventListener('click', async () => {
    const yes = await confirmBox({ title: btn.dataset.confirmTitle, text: btn.dataset.confirmText, ok: 'Mudar o nível', tone: 'neutral' });
    if (!yes) return;
    busy(btn, true);
    try { const data = await post(`/marketing/reguas/${btn.dataset.mkLevelFlow}/nivel`, { level: btn.dataset.mkLevel }); toast(data.message); reloadSoon(1400); }
    catch (err) { toast(err.message, true); busy(btn, false); }
  }));
  $$('[data-mk-sug]').forEach((btn) => btn.addEventListener('click', async () => {
    const box = btn.closest('[data-mk-suggestion]');
    $$('button', box).forEach((b) => { b.disabled = true; });
    try {
      const data = await post(`/marketing/sugestoes/${btn.dataset.id}/${btn.dataset.mkSug}`);
      const done = document.createElement('p');
      done.className = 'mk-small';
      done.setAttribute('role', 'status');
      done.textContent = data.message;
      $('.mk-suggest-actions', box).replaceWith(done);
      toast(data.message);
    } catch (err) { toast(err.message, true); $$('button', box).forEach((b) => { b.disabled = false; }); }
  }));
  $$('[data-mk-retry]').forEach((btn) => btn.addEventListener('click', async () => {
    busy(btn, true);
    try { const data = await post(`/marketing/mensagens/${btn.dataset.mkRetry}/aprovar`); toast(data.message); reloadSoon(1400); }
    catch (err) { toast(err.message, true); busy(btn, false); }
  }));

  // ---------- campanhas ----------
  const camp = $('[data-mk-campaign]');
  if (camp) {
    let step = 1;
    let info = null;
    let timer = null;
    const field = (name) => camp.elements.namedItem(name);
    const errBox = $('[data-mk-camp-error]', camp);
    const showError = (text) => { errBox.textContent = text || ''; errBox.hidden = !text; };
    const data = () => {
      const out = { id: camp.dataset.id || null };
      ['name', 'audience', 'coffee_type', 'state', 'channel', 'intent', 'subject', 'body', 'cta_label', 'cta_destination']
        .forEach((k) => { out[k] = field(k) ? field(k).value : ''; });
      return out;
    };
    const channel = () => field('channel').value;
    const paint = () => {
      if (!info) return;
      const reach = $('[data-mk-reach]', camp);
      ['count', 'held', 'unsubscribed', 'no_contact'].forEach((k) => { $(`[data-k="${k}"]`, reach).textContent = info[k]; });
      $('[data-mk-nocontact]', camp).textContent = channel() === 'email' ? 'sem e-mail' : 'sem telefone';
      $('[data-mk-sample]', camp).textContent = info.sample;
      const mail = channel() === 'email';
      $('[data-mk-pv-mail]', camp).hidden = !mail;
      $('[data-mk-pv-zap]', camp).hidden = mail;
      const cta = field('cta_label').value.trim();
      $('[data-mk-pv-subject]', camp).textContent = info.subject || 'Assunto do e-mail';
      $('[data-mk-pv-body]', camp).textContent = info.body || 'O texto aparece aqui.';
      $('[data-mk-pv-cta]', camp).textContent = cta;
      $('[data-mk-pv-cta]', camp).hidden = !cta;
      $('[data-mk-pv-zbody]', camp).textContent = (info.body || 'O texto aparece aqui.') + (cta ? '\nlink rastreável' : '');
      $('[data-mk-pv-template]', camp).textContent = info.template ? `Enviado pelo modelo “${info.template}” aprovado na Meta.` : 'Enviado pelo modelo de mensagem aprovado na Meta (configure em Configurações de envio).';
      const list = $('[data-mk-checks]', camp);
      list.replaceChildren(...info.checks.map((t) => { const li = document.createElement('li'); li.textContent = t; return li; }));
      $('[data-r="to"]', camp).textContent = `${info.count} pessoa${info.count === 1 ? '' : 's'} · ${info.label}`;
      $('[data-r="channel"]', camp).textContent = mail ? 'E-mail' : 'WhatsApp';
      $('[data-r="when"]', camp).textContent = `${info.when}, no horário em que o produtor lê`;
      $('[data-r="mode"]', camp).textContent = info.real ? 'De verdade' : 'Simulado (ligue o envio real em Configurações de envio)';
      const probs = $('[data-mk-problems]', camp);
      probs.textContent = info.problems.length ? `Antes de confirmar: ${info.problems.join(' ')}` : '';
      probs.hidden = !info.problems.length;
    };
    const refresh = async () => {
      try { info = await post('/marketing/campanhas/publico', data()); paint(); }
      catch (err) { showError(err.message); }
    };
    const refreshSoon = () => { clearTimeout(timer); timer = setTimeout(refresh, 350); };
    const go = (n) => {
      step = Math.max(1, Math.min(3, n));
      $$('[data-mk-step]', camp).forEach((el) => { el.hidden = Number(el.dataset.mkStep) !== step; });
      $$('[data-mk-step-go]', camp).forEach((b) => {
        const k = Number(b.dataset.mkStepGo);
        b.classList.toggle('is-on', k === step);
        b.classList.toggle('is-done', k < step);
        if (k === step) b.setAttribute('aria-current', 'step'); else b.removeAttribute('aria-current');
        $('.mk-wz-n', b).textContent = k < step ? '✓' : String(k);
      });
      $('[data-mk-back]', camp).textContent = step === 1 ? 'Salvar rascunho' : 'Voltar';
      $('[data-mk-next]', camp).textContent = step < 3 ? 'Continuar' : 'Confirmar envio';
      $('[data-mk-subject-field]', camp).hidden = channel() !== 'email';
      showError('');
      refresh();
    };
    const save = async (confirm = false) => {
      const payload = { ...data(), confirm };
      const result = await post('/marketing/campanhas', payload);
      camp.dataset.id = result.id;
      const saved = $('[data-mk-camp-saved]');
      if (saved && !confirm) saved.textContent = 'Rascunho salvo agora';
      return result;
    };
    $$('[data-mk-step-go]', camp).forEach((b) => b.addEventListener('click', () => go(Number(b.dataset.mkStepGo))));
    $$('[data-mk-channel]', camp).forEach((b) => b.addEventListener('click', () => {
      field('channel').value = b.dataset.mkChannel;
      $$('[data-mk-channel]', camp).forEach((x) => x.setAttribute('aria-pressed', String(x === b)));
      $('[data-mk-subject-field]', camp).hidden = channel() !== 'email';
      refresh();
    }));
    $$('[data-mk-aud]', camp).forEach((el) => el.addEventListener('change', refresh));
    ['subject', 'body', 'cta_label'].forEach((k) => field(k)?.addEventListener('input', refreshSoon));
    $('[data-mk-back]', camp).addEventListener('click', async (e) => {
      if (step > 1) { go(step - 1); return; }
      const btn = e.currentTarget;
      busy(btn, true);
      try { const r = await save(false); toast(r.message); history.replaceState(null, '', `/marketing/campanhas?campanha=${r.id}`); }
      catch (err) { showError(err.message); }
      busy(btn, false);
    });
    $('[data-mk-next]', camp).addEventListener('click', async (e) => {
      const btn = e.currentTarget;
      if (step === 1 && field('name').value.trim().length < 3) { showError('Dê um nome para a campanha.'); field('name').focus(); return; }
      if (step < 3) { go(step + 1); return; }
      await refresh();
      if (info && info.problems.length) return;
      const yes = await confirmBox({ title: 'Confirmar o envio da campanha?', text: `${info ? info.count : 0} pessoa(s) vão receber ${info && info.real ? 'de verdade' : '(envio simulado)'}, ${info ? info.when : ''}. Dá para cancelar até sair.`, ok: 'Confirmar envio', tone: 'neutral' });
      if (!yes) return;
      busy(btn, true);
      try {
        const r = await save(true);
        const done = $('[data-mk-done]', camp);
        done.textContent = r.message;
        done.hidden = false;
        btn.textContent = 'Agendada ✓';
        toast(r.message);
        reloadSoon(2500);
      } catch (err) { showError(err.message); busy(btn, false); }
    });
    $('[data-mk-write]', camp)?.addEventListener('click', async (e) => {
      const btn = e.currentTarget;
      const label = $('[data-mk-write-label]', btn);
      busy(btn, true);
      label.textContent = 'Escrevendo…';
      try {
        const r = await post('/marketing/campanhas/escrever', data());
        if (r.subject) field('subject').value = r.subject;
        field('body').value = r.body;
        if (r.cta_label) field('cta_label').value = r.cta_label;
        label.textContent = 'Escrever outra versão';
        toast(r.message);
        refresh();
      } catch (err) { showError(err.message); label.textContent = 'Escrever com a IA'; }
      busy(btn, false);
    });
    camp.addEventListener('submit', (e) => e.preventDefault());
    go(1);
  }
  $$('[data-mk-camp-cancel], [data-mk-camp-del]').forEach((btn) => btn.addEventListener('click', async () => {
    const cancel = btn.hasAttribute('data-mk-camp-cancel');
    const yes = await confirmBox({ title: btn.dataset.confirmTitle, text: btn.dataset.confirmText, ok: cancel ? 'Cancelar campanha' : 'Apagar', cancel: 'Voltar' });
    if (!yes) return;
    busy(btn, true);
    const id = cancel ? btn.dataset.mkCampCancel : btn.dataset.mkCampDel;
    try { const r = await post(`/marketing/campanhas/${id}/${cancel ? 'cancelar' : 'apagar'}`); toast(r.message); reloadSoon(); }
    catch (err) { toast(err.message, true); busy(btn, false); }
  }));

  // ---------- configurações de envio ----------
  const settingsForm = $('[data-mk-settings]');
  if (settingsForm) {
    const errBox = $('[data-mk-settings-error]', settingsForm);
    const startReal = { email: settingsForm.elements.email_mode.value, zap: settingsForm.elements.whatsapp_mode.value };
    settingsForm.addEventListener('submit', async (e) => {
      e.preventDefault();
      const f = settingsForm.elements;
      const payload = { email_mode: f.email_mode.value, whatsapp_mode: f.whatsapp_mode.value, whatsapp_template: f.whatsapp_template.value,
        reply_to: f.reply_to.value, weekly_limit: f.weekly_limit.value };
      const turningOn = (payload.email_mode === 'real' && startReal.email !== 'real') || (payload.whatsapp_mode === 'real' && startReal.zap !== 'real');
      if (turningOn) {
        const yes = await confirmBox({ title: 'Ligar o envio de verdade?', text: 'A partir da próxima rodada, as mensagens aprovadas e as das réguas automáticas saem para as pessoas de verdade.', ok: 'Ligar o envio', tone: 'neutral' });
        if (!yes) return;
      }
      const btn = $('button[type="submit"]', settingsForm);
      busy(btn, true);
      errBox.hidden = true;
      try { const r = await post('/marketing/configuracoes', payload); toast(r.message); reloadSoon(); }
      catch (err) { errBox.textContent = err.message; errBox.hidden = false; busy(btn, false); }
    });
    $('[data-mk-test-email]', settingsForm)?.addEventListener('click', async (e) => {
      const btn = e.currentTarget;
      busy(btn, true);
      try { const r = await post('/marketing/configuracoes/teste'); toast(r.message); }
      catch (err) { toast(err.message, true); }
      busy(btn, false);
    });
  }
  // ---------- réguas próprias: pedir à IA, apagar e editor ----------
  const askDialog = $('[data-mk-ask-dialog]');
  const askForm = $('[data-mk-ask-form]');
  $$('[data-mk-ask-flow]').forEach((btn) => btn.addEventListener('click', () => {
    askForm.reset();
    $('[data-mk-form-error]', askForm).hidden = true;
    askDialog.showModal();
    askForm.elements.request.focus();
  }));
  askDialog?.addEventListener('click', (e) => { if (e.target === askDialog || e.target.closest('[data-mk-close]')) askDialog.close(); });
  askForm?.addEventListener('submit', async (e) => {
    e.preventDefault();
    const btn = askForm.querySelector('[type="submit"]');
    const error = $('[data-mk-form-error]', askForm);
    error.hidden = true;
    busy(btn, true);
    btn.textContent = 'A IA está montando…';
    try {
      const r = await post('/marketing/reguas/pedir-ia', { request: askForm.elements.request.value });
      askDialog.close();
      toast(r.message);
      setTimeout(() => { window.location.href = `/marketing/reguas?regua=${r.key}`; }, 500);
    } catch (err) { error.textContent = err.message; error.hidden = false; busy(btn, false); btn.textContent = 'Montar régua'; }
  });
  $$('[data-mk-flow-del]').forEach((btn) => btn.addEventListener('click', async () => {
    const yes = await confirmBox({ title: btn.dataset.confirmTitle, text: btn.dataset.confirmText, ok: btn.textContent.trim() });
    if (!yes) return;
    busy(btn, true);
    try { const r = await post(`/marketing/reguas/${btn.dataset.mkFlowDel}/apagar`); toast(r.message); setTimeout(() => { window.location.href = '/marketing/reguas'; }, 700); }
    catch (err) { toast(err.message, true); busy(btn, false); }
  }));

  const editor = $('[data-mk-flow-editor]');
  if (editor) {
    const esc = (t) => String(t ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
    const def = JSON.parse($('[data-mk-flow-data]', editor).textContent);
    const opts = JSON.parse($('[data-mk-flow-options]', editor).textContent);
    const max = Number(editor.dataset.max || 10);
    const list = $('[data-mk-steps]', editor);
    const error = $('[data-mk-form-error]', editor);
    const LABEL = { email: 'E-mail', whatsapp: 'WhatsApp', equipe: 'Avisar a equipe', esperar: 'Esperar', se: 'Se' };
    const blank = (type) => {
      if (type === 'esperar') return { type, days: 3 };
      if (type === 'se') return { type, cond: 'clicou', yes: blank('email'), no: null };
      if (type === 'equipe') return { type, subject: 'Ligar para {nome}', body: '' };
      return { type, subject: type === 'email' ? '{nome}, ' : '', body: 'Oi, {nome}! ', cta_label: 'Ver como funciona', cta_destination: 'inicio' };
    };
    let steps = (def.steps || []).map((x) => JSON.parse(JSON.stringify(x)));
    const destSelect = (value, attr) => `<select class="mk-input" ${attr}>${opts.destinations.map(([k, l]) => `<option value="${k}"${k === (value || 'inicio') ? ' selected' : ''}>${esc(l)}</option>`).join('')}</select>`;
    const msgFields = (m, path) => {
      if (!m) return '';
      const subject = m.type === 'whatsapp' ? '' : `<label class="mk-field">${m.type === 'equipe' ? 'O que a equipe deve fazer' : 'Assunto'}<input class="mk-input" data-f="${path}.subject" maxlength="200" value="${esc(m.subject)}"></label>`;
      const body = `<label class="mk-field">${m.type === 'equipe' ? 'Detalhes (opcional)' : 'Mensagem'}<textarea class="mk-input" data-f="${path}.body" rows="${m.type === 'equipe' ? 2 : 4}" maxlength="2000">${esc(m.body)}</textarea></label>`;
      const cta = m.type === 'equipe' ? '' : `<div class="mk-grid2"><label class="mk-field">Texto do botão<input class="mk-input" data-f="${path}.cta_label" maxlength="60" value="${esc(m.cta_label || '')}"></label><label class="mk-field">O botão leva para${destSelect(m.cta_destination, `data-f="${path}.cta_destination"`)}</label></div>`;
      return subject + body + cta;
    };
    const branch = (m, path, label) => {
      const pick = ['', 'email', 'whatsapp', 'equipe'].map((t) => `<option value="${t}"${(m ? m.type : '') === t ? ' selected' : ''}>${t ? LABEL[t] : 'Segue sem mensagem'}</option>`).join('');
      return `<div class="mk-ed-branch"><label class="mk-field">${label}<select class="mk-input" data-branch="${path}">${pick}</select></label>${msgFields(m, path)}</div>`;
    };
    const render = () => {
      list.innerHTML = steps.map((st, i) => {
        let inner = '';
        if (st.type === 'esperar') inner = `<label class="mk-field">Quantos dias<input class="mk-input mk-ed-days" data-f="${i}.days" inputmode="numeric" maxlength="2" value="${esc(st.days)}"></label>`;
        else if (st.type === 'se') inner = `<label class="mk-field">Condição<select class="mk-input" data-f="${i}.cond">${Object.entries(opts.conditions).map(([k, l]) => `<option value="${k}"${k === st.cond ? ' selected' : ''}>${esc(l)}</option>`).join('')}</select></label><div class="mk-ed-branches">${branch(st.yes, `${i}.yes`, 'Se sim')}${branch(st.no, `${i}.no`, 'Se não')}</div>`;
        else inner = msgFields(st, String(i));
        return `<li class="mk-ed-step is-${st.type}"><div class="mk-ed-step-head"><span class="mk-ed-n">${i + 1}</span><strong>${LABEL[st.type]}</strong>
          <span class="mk-ed-tools"><button type="button" class="mk-icon-btn" data-move="${i}" data-dir="-1" aria-label="Subir o passo ${i + 1}"${i === 0 ? ' disabled' : ''}><svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true"><path d="M18 15l-6-6-6 6"/></svg></button>
          <button type="button" class="mk-icon-btn" data-move="${i}" data-dir="1" aria-label="Descer o passo ${i + 1}"${i === steps.length - 1 ? ' disabled' : ''}><svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true"><path d="M6 9l6 6 6-6"/></svg></button>
          <button type="button" class="mk-icon-btn is-danger" data-remove="${i}" aria-label="Tirar o passo ${i + 1}"><svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true"><path d="M3 6h18M8 6V4h8v2M6 6l1 14h10l1-14"/></svg></button></span></div>${inner}</li>`;
      }).join('') || '<li class="mk-empty"><strong>Nenhum passo ainda</strong><span>Comece com um e-mail ou WhatsApp.</span></li>';
      $('[data-mk-step-count]', editor).textContent = `${steps.length} de ${max} passos`;
      $$('[data-mk-add]', editor).forEach((b) => { b.disabled = steps.length >= max; });
    };
    const setPath = (path, value) => {
      const parts = path.split('.');
      let obj = steps;
      parts.slice(0, -1).forEach((p) => { obj = obj[/^\d+$/.test(p) ? Number(p) : p]; });
      obj[parts[parts.length - 1]] = value;
    };
    list.addEventListener('input', (e) => { const f = e.target.dataset.f; if (f) setPath(f, e.target.value); });
    list.addEventListener('change', (e) => {
      const f = e.target.dataset.f;
      if (f) setPath(f, e.target.value);
      const br = e.target.dataset.branch;
      if (br !== undefined) { setPath(br, e.target.value ? blank(e.target.value) : null); render(); }
    });
    list.addEventListener('click', (e) => {
      const mv = e.target.closest('[data-move]');
      const rm = e.target.closest('[data-remove]');
      if (mv) {
        const i = Number(mv.dataset.move); const j = i + Number(mv.dataset.dir);
        [steps[i], steps[j]] = [steps[j], steps[i]];
        render();
        $(`[data-move="${j}"][data-dir="${mv.dataset.dir}"]`, list)?.focus();
      } else if (rm) { steps.splice(Number(rm.dataset.remove), 1); render(); }
    });
    $$('[data-mk-add]', editor).forEach((b) => b.addEventListener('click', () => {
      if (steps.length >= max) return;
      steps.push(blank(b.dataset.mkAdd));
      render();
      list.lastElementChild?.querySelector('input, textarea, select')?.focus();
    }));
    const trigger = $('[data-mk-trigger]', editor);
    trigger.addEventListener('change', () => {
      $('[data-mk-season]', editor).hidden = trigger.value !== 'calendario';
      $('[data-mk-stop]', editor).textContent = trigger.selectedOptions[0].dataset.stop;
    });
    editor.addEventListener('submit', async (e) => {
      e.preventDefault();
      const f = editor.elements;
      const payload = { name: f.name.value, description: f.description.value, trigger: trigger.value, steps };
      if (trigger.value === 'calendario') {
        payload.season = { month: f.month.value, from: f.from.value, to: f.to.value, coffee: f.coffee.value || null,
          stages: $$('input[name="stages"]:checked', editor).map((x) => x.value) };
      }
      const key = editor.dataset.key;
      const btn = editor.querySelector('[type="submit"]');
      error.hidden = true;
      busy(btn, true);
      try {
        const r = await post(key ? `/marketing/reguas/${key}/salvar` : '/marketing/reguas', payload);
        toast(r.message);
        setTimeout(() => { window.location.href = `/marketing/reguas?regua=${r.key}`; }, 500);
      } catch (err) { error.textContent = err.message; error.hidden = false; busy(btn, false); error.scrollIntoView({ block: 'center', behavior: 'smooth' }); }
    });
    render();
  }
  // ---------- testar a régua com um lead (só simulação) ----------
  const tryDialog = $('[data-mk-try-dialog]');
  if (tryDialog) {
    let flowKey = '';
    let timer = null;
    const q = $('[data-mk-try-q]', tryDialog);
    const listEl = $('[data-mk-try-list]', tryDialog);
    const pick = $('[data-mk-try-pick]', tryDialog);
    const out = $('[data-mk-try-out]', tryDialog);
    const again = $('[data-mk-try-again]', tryDialog);
    const get = async (url) => {
      const res = await fetch(url, { credentials: 'same-origin' });
      if (!res.ok) throw new Error('Não deu certo. Atualize a página e tente de novo.');
      return res;
    };
    const showPick = () => { pick.hidden = false; out.hidden = true; again.hidden = true; q.focus(); };
    const search = async () => {
      try {
        const data = await (await get(`/marketing/leads/busca?q=${encodeURIComponent(q.value)}`)).json();
        listEl.replaceChildren(...data.leads.map((l) => {
          const li = document.createElement('li');
          const b = document.createElement('button');
          b.type = 'button';
          b.className = 'mk-try-pick';
          b.dataset.id = l.id;
          const n = document.createElement('strong'); n.textContent = l.name;
          const d = document.createElement('small'); d.textContent = l.detail;
          b.append(n, d);
          li.append(b);
          return li;
        }));
        if (!data.leads.length) {
          const li = document.createElement('li');
          li.className = 'mk-small';
          li.textContent = 'Ninguém encontrado. Tente outro nome.';
          listEl.replaceChildren(li);
        }
      } catch (err) { toast(err.message, true); }
    };
    $$('[data-mk-try]').forEach((btn) => btn.addEventListener('click', () => {
      flowKey = btn.dataset.mkTry;
      q.value = '';
      showPick();
      tryDialog.showModal();
      search();
    }));
    q.addEventListener('input', () => { clearTimeout(timer); timer = setTimeout(search, 250); });
    listEl.addEventListener('click', async (e) => {
      const b = e.target.closest('[data-id]');
      if (!b) return;
      busy(b, true);
      try {
        out.innerHTML = await (await get(`/marketing/reguas/${flowKey}/testar?lead=${b.dataset.id}`)).text();
        pick.hidden = true; out.hidden = false; again.hidden = false;
      } catch (err) { toast(err.message, true); }
      busy(b, false);
    });
    again.addEventListener('click', showPick);
    tryDialog.addEventListener('click', (e) => { if (e.target === tryDialog || e.target.closest('[data-mk-close]')) tryDialog.close(); });
  }
})();
