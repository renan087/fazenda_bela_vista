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
  window.MK = { post: (...a) => post(...a), toast: (...a) => toast(...a), csrf };
  const busy = (btn, on) => { if (btn) { btn.disabled = on; btn.classList.toggle('is-busy', on); } };
  const confirmBox = (opts) => (window.sfConfirm ? window.sfConfirm(opts) : Promise.resolve(window.confirm(opts.title)));
  window.MK.confirm = confirmBox;

  // Entrar no editor desliza da direita; voltar dele desliza da esquerda.
  document.addEventListener('click', (e) => {
    const a = e.target.closest('a[data-mk-fwd]');
    if (!a || e.metaKey || e.ctrlKey || e.shiftKey) return;
    try { sessionStorage.setItem('mkNav', 'fwd'); } catch (_) { /* ok */ }
  });
  if (!document.querySelector('[data-mc]')) {
    let nav = ''; try { nav = sessionStorage.getItem('mkNav') || ''; sessionStorage.removeItem('mkNav'); } catch (_) { /* ok */ }
    const main = document.querySelector('.mk-main');
    if (nav === 'back' && main && main.animate && !matchMedia('(prefers-reduced-motion: reduce)').matches) {
      main.animate([{ opacity: 0, transform: 'translateX(-40px)' }, { opacity: 1, transform: 'none' }], { duration: 320, easing: 'cubic-bezier(.2,.8,.2,1)' });
    }
    let back = ''; try { back = sessionStorage.getItem('mkReturn') || ''; sessionStorage.removeItem('mkReturn'); } catch (_) { /* ok */ }
    if (back === 'saved') setTimeout(() => toast('Mensagem guardada na régua.'), 200);
  }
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
    const untag = e.target.closest('[data-mk-untag]');
    if (untag) {
      busy(untag, true);
      try { const data = await post(`/marketing/leads/${lead.id}/etiquetas`, { tag: untag.dataset.mkUntag, remove: true }); toast(data.message); loadFicha(lead.id, false); }
      catch (err) { toast(err.message, true); busy(untag, false); }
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
  panel?.addEventListener('submit', async (e) => {
    const form = e.target.closest('[data-mk-tagform]');
    const lead = fichaLead();
    if (!form || !lead) return;
    e.preventDefault();
    const tag = form.tag.value.trim();
    if (tag.length < 2) { toast('Escreva a etiqueta (pelo menos 2 letras).', true); form.tag.focus(); return; }
    const btn = form.querySelector('button');
    busy(btn, true);
    try { const data = await post(`/marketing/leads/${lead.id}/etiquetas`, { tag }); toast(data.message); loadFicha(lead.id, false); }
    catch (err) { toast(err.message, true); busy(btn, false); }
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
    let pvDevice = 'desktop';
    const field = (name) => camp.elements.namedItem(name);
    const errBox = $('[data-mk-camp-error]', camp);
    const showError = (text) => { errBox.textContent = text || ''; errBox.hidden = !text; };
    const collectDesign = (form) => {
      const f = (n) => form.elements.namedItem(n);
      return {
        preheader: f('preheader') ? f('preheader').value : '',
        badge: f('badge') ? f('badge').value : '',
        banner_id: f('banner_id') ? f('banner_id').value : '',
        card_id: f('card_id') ? f('card_id').value : '',
        mobile: {
          banner: f('mobile_banner') ? f('mobile_banner').value : 'normal',
          font: f('mobile_font') ? f('mobile_font').value : 'normal',
          cta: f('mobile_cta') ? f('mobile_cta').value : 'full',
          pad: f('mobile_pad') ? f('mobile_pad').value : 'normal',
        },
      };
    };
    const data = () => {
      const out = { id: camp.dataset.id || null };
      ['name', 'audience', 'coffee_type', 'state', 'channel', 'intent', 'subject', 'body', 'cta_label', 'cta_destination']
        .forEach((k) => { out[k] = field(k) ? field(k).value : ''; });
      out.design = collectDesign(camp);
      return out;
    };
    const channel = () => field('channel').value;
    const syncEmailOnly = () => {
      const mail = channel() === 'email';
      $('[data-mk-subject-field]', camp).hidden = !mail;
      $$('[data-mk-email-only]', camp).forEach((el) => { el.hidden = !mail; });
      const sw = $('[data-mk-pv-switch]', camp);
      if (sw) sw.hidden = !mail;
    };
    const paintPreview = async () => {
      if (channel() !== 'email') return;
      const frame = $('[data-mk-pv-iframe]', camp);
      const stage = $('[data-mk-pv-stage]', camp);
      if (!frame) return;
      if (stage) stage.classList.toggle('is-mobile', pvDevice === 'mobile');
      try {
        const res = await post('/marketing/previa-email', {
          subject: field('subject').value || 'Assunto do e-mail',
          body: field('body').value || 'O texto aparece aqui.',
          cta_label: field('cta_label').value.trim(),
          design: collectDesign(camp),
          mobile_preview: pvDevice === 'mobile',
        });
        frame.srcdoc = res.html || '';
        const pre = $('[data-mk-pv-preheader]', camp);
        if (pre) pre.textContent = res.preheader || 'Pré-cabeçalho automático baseado na primeira frase do e-mail…';
      } catch (_err) { /* mantém última prévia */ }
    };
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
      if (mail) paintPreview();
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
      syncEmailOnly();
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
      syncEmailOnly();
      refresh();
    }));
    $$('[data-mk-pv-dev]', camp).forEach((b) => b.addEventListener('click', () => {
      pvDevice = b.dataset.mkPvDev;
      $$('[data-mk-pv-dev]', camp).forEach((x) => x.classList.toggle('is-on', x === b));
      paintPreview();
    }));
    $$('[data-mk-aud], [data-mk-design-input]', camp).forEach((el) => el.addEventListener('change', refresh));
    ['subject', 'body', 'cta_label', 'preheader', 'badge'].forEach((k) => field(k)?.addEventListener('input', refreshSoon));
    $('[data-mk-camp-test]')?.addEventListener('click', async (e) => {
      const btn = e.currentTarget;
      busy(btn, true);
      try { const r = await post('/marketing/campanhas/teste', data()); toast(r.message); }
      catch (err) { toast(err.message, true); }
      busy(btn, false);
    });
    $('[data-mk-back]', camp).addEventListener('click', async (e) => {
      if (step > 1) { go(step - 1); return; }
      const btn = e.currentTarget;
      busy(btn, true);
      try { const r = await save(false); toast(r.message); history.replaceState(null, '', `/marketing/campanhas/nova?campanha=${r.id}`); }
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
        setTimeout(() => { window.location.href = '/marketing/campanhas'; }, 1800);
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
    const resizer = $('[data-mk-camp-resizer]', camp);
    if (resizer) {
      const STORE_KEY = 'sf-mk-camp-side-w';
      const MIN_MAIN = 340;
      const MIN_SIDE = 380;
      const MAX_SIDE_ABS = 1040;
      const clampWidth = (wanted) => {
        const total = camp.getBoundingClientRect().width;
        const maxAllowed = Math.max(MIN_SIDE, Math.min(MAX_SIDE_ABS, Math.floor(total - 18 - MIN_MAIN)));
        return Math.max(MIN_SIDE, Math.min(maxAllowed, Math.round(wanted)));
      };
      const applyWidth = (px, persist = false) => {
        if (window.innerWidth < 1100) return;
        const w = clampWidth(px);
        camp.style.setProperty('--mk-side-w', `${w}px`);
        if (persist) { try { localStorage.setItem(STORE_KEY, String(w)); } catch (_e) {} }
      };
      try {
        const saved = Number(localStorage.getItem(STORE_KEY));
        if (saved >= MIN_SIDE) applyWidth(saved, false);
      } catch (_e) {}
      let dragging = false;
      resizer.addEventListener('pointerdown', (e) => {
        if (window.innerWidth < 1100) return;
        dragging = true;
        camp.classList.add('is-resizing');
        resizer.setPointerCapture(e.pointerId);
        e.preventDefault();
      });
      resizer.addEventListener('pointermove', (e) => {
        if (!dragging) return;
        const rect = camp.getBoundingClientRect();
        applyWidth(rect.right - e.clientX, false);
      });
      const stopDrag = (e) => {
        if (!dragging) return;
        dragging = false;
        camp.classList.remove('is-resizing');
        const current = parseInt(getComputedStyle(camp).getPropertyValue('--mk-side-w'), 10);
        if (current) applyWidth(current, true);
        if (e && resizer.hasPointerCapture?.(e.pointerId)) resizer.releasePointerCapture(e.pointerId);
      };
      resizer.addEventListener('pointerup', stopDrag);
      resizer.addEventListener('pointercancel', stopDrag);
      resizer.addEventListener('dblclick', () => {
        camp.style.removeProperty('--mk-side-w');
        try { localStorage.removeItem(STORE_KEY); } catch (_e) {}
      });
      resizer.addEventListener('keydown', (e) => {
        if (e.key !== 'ArrowLeft' && e.key !== 'ArrowRight') return;
        e.preventDefault();
        const side = $('.mk-camp-side', camp);
        const cur = side ? side.getBoundingClientRect().width : 500;
        applyWidth(cur + (e.key === 'ArrowLeft' ? 28 : -28), true);
      });
      window.addEventListener('resize', () => {
        const cur = parseInt(camp.style.getPropertyValue('--mk-side-w'), 10);
        if (cur && window.innerWidth >= 1100) applyWidth(cur, false);
      });
    }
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
  $$('[data-mk-camp-dup]').forEach((btn) => btn.addEventListener('click', async () => {
    busy(btn, true);
    try {
      const r = await post(`/marketing/campanhas/${btn.dataset.mkCampDup}/duplicar`);
      toast(r.message);
      setTimeout(() => { window.location.href = r.redirect || '/marketing/campanhas'; }, 500);
    } catch (err) { toast(err.message, true); busy(btn, false); }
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
        reply_to: f.reply_to.value, weekly_limit: f.weekly_limit.value, email_daily_limit: f.email_daily_limit.value,
        email_monthly_limit: f.email_monthly_limit.value, email_warmup_initial: f.email_warmup_initial.value };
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
  $('[data-mk-resume-email]')?.addEventListener('click', async (e) => {
    const btn = e.currentTarget;
    const yes = await confirmBox({ title: 'Retomar o envio de e-mail?', text: 'As mensagens seguradas voltam a sair no próximo horário de envio. Confira antes se os endereços com problema saíram da lista.', ok: 'Retomar envio', tone: 'neutral' });
    if (!yes) return;
    busy(btn, true);
    try { const r = await post('/marketing/configuracoes/retomar-email'); toast(r.message); reloadSoon(); }
    catch (err) { toast(err.message, true); busy(btn, false); }
  });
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

  // ---------- barra rica de formatação (Campanhas e Réguas) ----------
  const EMOJI_GROUPS = {
    cafe: ['☕', '🌱', '🌿', '🌾', '🚜', '🌧️', '☀️', '⛰️', '🧺', '🍒', '🌳', '🏡'],
    gestao: ['📊', '📈', '✅', '📋', '🧾', '💰', '🧮', '📦', '🗓️', '🎯', '⚖️', '🔒'],
    acao: ['👋', '✨', '🚀', '📱', '💬', '👉', '🔔', '💡', '🤝', '⭐', '🎉', '⏱️'],
    badges: [
      { label: '✓ Confirmado', insert: '[check] ' },
      { label: '★ Destaque', insert: '[estrela] ' },
      { label: '⚡ Rápido', insert: '[raio] ' },
      { label: 'ℹ Dica', insert: '[info] ' },
      { label: '● Novo', insert: '[novo] ' },
    ],
  };
  $$('[data-mk-rtb]').forEach((bar) => {
    const scope = bar.closest('form') || document;
    const ta = $(bar.dataset.target || '[name="body"]', scope);
    if (!ta) return;
    const insertAt = (before, after = '') => {
      const start = ta.selectionStart ?? ta.value.length;
      const end = ta.selectionEnd ?? ta.value.length;
      const sel = ta.value.slice(start, end);
      const placeholder = after ? 'texto' : '';
      const rep = before + (sel || placeholder) + after;
      ta.value = ta.value.slice(0, start) + rep + ta.value.slice(end);
      ta.focus();
      const pos = !sel && after ? start + before.length : start + rep.length;
      ta.setSelectionRange(pos, !sel && after ? pos + placeholder.length : pos);
      ta.dispatchEvent(new Event('input', { bubbles: true }));
    };
    const prefixLine = (prefix) => {
      const start = ta.selectionStart ?? ta.value.length;
      const before = ta.value.slice(0, start);
      insertAt((before.length > 0 && !before.endsWith('\n') ? '\n' : '') + prefix);
    };
    $$('[data-wrap]', bar).forEach((b) => b.addEventListener('click', () => insertAt(b.dataset.wrap, b.dataset.wrap)));
    $$('[data-line]', bar).forEach((b) => b.addEventListener('click', () => prefixLine(b.dataset.line)));
    $$('[data-block]', bar).forEach((b) => b.addEventListener('click', () => insertAt(`\n\n${b.dataset.block}\n\n`)));
    $$('[data-insert]', bar).forEach((b) => b.addEventListener('click', () => insertAt(b.dataset.insert)));
    $('[data-mk-clean-fmt]', bar)?.addEventListener('click', () => {
      ta.value = ta.value
        .replace(/\*\*(.+?)\*\*/g, '$1').replace(/__(.+?)__/g, '$1').replace(/~~(.+?)~~/g, '$1')
        .replace(/==(.+?)==/g, '$1').replace(/\*(.+?)\*/g, '$1').replace(/^##\s+/gm, '').replace(/^>\s+/gm, '');
      ta.dispatchEvent(new Event('input', { bubbles: true }));
    });
    ta.addEventListener('keydown', (e) => {
      if (!(e.ctrlKey || e.metaKey)) return;
      const k = e.key.toLowerCase();
      if (k === 'b') { e.preventDefault(); insertAt('**', '**'); }
      else if (k === 'i') { e.preventDefault(); insertAt('*', '*'); }
      else if (k === 'u') { e.preventDefault(); insertAt('__', '__'); }
    });
    const pop = $('[data-mk-emoji-pop]', bar);
    const grid = $('[data-mk-emoji-grid]', bar);
    const toggleBtn = $('[data-mk-emoji-toggle]', bar);
    let cat = 'cafe';
    const renderEmojis = () => {
      if (!grid) return;
      grid.replaceChildren(...(EMOJI_GROUPS[cat] || []).map((item) => {
        const b = document.createElement('button');
        b.type = 'button';
        if (typeof item === 'string') {
          b.className = 'mk-emoji-btn';
          b.textContent = item;
          b.addEventListener('click', () => insertAt(`${item} `));
        } else {
          b.className = 'mk-emoji-btn is-badge';
          b.textContent = item.label;
          b.addEventListener('click', () => insertAt(item.insert));
        }
        return b;
      }));
    };
    toggleBtn?.addEventListener('click', () => {
      pop.hidden = !pop.hidden;
      toggleBtn.setAttribute('aria-expanded', String(!pop.hidden));
      if (!pop.hidden) renderEmojis();
    });
    $$('[data-ecat]', bar).forEach((b) => b.addEventListener('click', () => {
      cat = b.dataset.ecat;
      $$('[data-ecat]', bar).forEach((x) => x.classList.toggle('is-on', x === b));
      renderEmojis();
    }));
  });

  // ---------- personalizar passo da régua (prontas e próprias) ----------
  const stepDialog = $('[data-mk-step-dialog]');
  if (stepDialog) {
    const form = $('[data-mk-step-form]', stepDialog);
    const f = (n) => form.elements.namedItem(n);
    const err = $('[data-mk-form-error]', form);
    $$('[data-mk-step-edit]').forEach((btn) => btn.addEventListener('click', () => {
      let item = {};
      try { item = JSON.parse(btn.dataset.mkStepEdit || '{}'); } catch (_e) { return; }
      const d = item.design || {};
      const m = d.mobile || {};
      f('flow_key').value = item.flow_key || '';
      f('step_key').value = item.step_key || '';
      f('channel').value = item.channel || 'email';
      f('subject').value = item.subject || '';
      f('body').value = item.body || '';
      f('cta_label').value = item.cta_label || '';
      f('cta_destination').value = item.cta_destination || 'inicio';
      if (f('preheader')) f('preheader').value = d.preheader || '';
      if (f('badge')) f('badge').value = d.badge || '';
      if (f('banner_id')) f('banner_id').value = d.banner_id || '';
      if (f('card_id')) f('card_id').value = d.card_id || '';
      if (f('mobile_banner')) f('mobile_banner').value = m.banner || 'normal';
      if (f('mobile_font')) f('mobile_font').value = m.font || 'normal';
      if (f('mobile_cta')) f('mobile_cta').value = m.cta || 'full';
      if (f('mobile_pad')) f('mobile_pad').value = m.pad || 'normal';
      const isMail = (item.channel || 'email') === 'email';
      $('[data-mk-step-subj-wrap]', form).hidden = !isMail;
      $$('[data-mk-email-only]', form).forEach((el) => { el.hidden = !isMail; });
      err.hidden = true;
      stepDialog.showModal();
    }));
    form.addEventListener('submit', async (e) => {
      e.preventDefault();
      err.hidden = true;
      const submit = $('[type="submit"]', form);
      busy(submit, true);
      try {
        const payload = {
          subject: f('subject').value,
          body: f('body').value,
          cta_label: f('cta_label').value,
          cta_destination: f('cta_destination').value,
          design: {
            preheader: f('preheader')?.value || '',
            badge: f('badge')?.value || '',
            banner_id: f('banner_id')?.value || '',
            card_id: f('card_id')?.value || '',
            mobile: {
              banner: f('mobile_banner')?.value || 'normal',
              font: f('mobile_font')?.value || 'normal',
              cta: f('mobile_cta')?.value || 'full',
              pad: f('mobile_pad')?.value || 'normal',
            },
          },
        };
        const r = await post(`/marketing/reguas/${f('flow_key').value}/passo/${f('step_key').value}`, payload);
        toast(r.message);
        stepDialog.close();
        reloadSoon();
      } catch (ex) {
        err.textContent = ex.message;
        err.hidden = false;
        busy(submit, false);
      }
    });
    stepDialog.addEventListener('click', (e) => { if (e.target === stepDialog || e.target.closest('[data-mk-close]')) stepDialog.close(); });
  }

  // ---------- biblioteca: cartões de destaque e banners ----------
  const escHtml = (s) => String(s || '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  const cardPreviewHtml = (c) => {
    const tones = {
      brand: { bg: '#F6F8F5', bd: '#DCE6D8', ac: '#446A36', ti: '#16201A', tx: '#5B6660', ey: '#446A36', ic: '#EEF3EB' },
      warm:  { bg: '#FFF9EE', bd: '#F0D9A6', ac: '#D18A00', ti: '#16201A', tx: '#634A1A', ey: '#996300', ic: '#FDECC8' },
      info:  { bg: '#F1F7FD', bd: '#C7DCF5', ac: '#1F5FA8', ti: '#16201A', tx: '#365273', ey: '#1F5FA8', ic: '#E1EEF9' },
      dark:  { bg: '#16201A', bd: '#294127', ac: '#9BCB6B', ti: '#FFFFFF', tx: '#D0D8D2', ey: '#9BCB6B', ic: '#294127' },
    };
    const t = tones[c.tone] || tones.brand;
    const body = escHtml(c.body || '').replace(/\*\*(.+?)\*\*/g, '<b>$1</b>');
    return `<div style="background:${t.bg};border:1px solid ${t.bd};border-left:4px solid ${t.ac};border-radius:12px;padding:12px 14px;display:flex;gap:12px;align-items:flex-start">`
      + (c.icon ? `<div style="width:34px;height:34px;border-radius:9px;background:${t.ic};display:flex;align-items:center;justify-content:center;font-size:17px;flex-shrink:0">${escHtml(c.icon)}</div>` : '')
      + `<div style="min-width:0;flex:1">`
      + (c.eyebrow ? `<div style="font-size:10px;font-weight:700;letter-spacing:.05em;text-transform:uppercase;color:${t.ey};margin-bottom:2px">${escHtml(c.eyebrow)}</div>` : '')
      + `<div style="font-size:14px;font-weight:700;color:${t.ti};margin-bottom:3px">${escHtml(c.title || 'Título do cartão')}</div>`
      + `<div style="font-size:13px;line-height:1.45;color:${t.tx}">${body || 'Descrição do cartão.'}</div>`
      + `</div></div>`;
  };
  const bannerPreviewHtml = (b) => {
    if (b.kind === 'image') {
      if (!b.image_url) return '<div style="padding:24px;text-align:center;font-size:12px;color:#5B6660">Escolha uma imagem para visualizar.</div>';
      return `<img src="${escHtml(b.image_url)}" alt="${escHtml(b.name)}" style="display:block;width:100%;max-height:175px;object-fit:cover">`;
    }
    let bg = 'background:linear-gradient(135deg,#21361F 0%,#446A36 100%);color:#FFFFFF';
    let ey = '#CBE8A8'; let ti = '#FFFFFF';
    if (b.theme === 'soft') { bg = 'background:linear-gradient(135deg,#EEF3EB 0%,#E1ECD9 100%);color:#16201A'; ey = '#446A36'; ti = '#16201A'; }
    else if (b.theme === 'coffee') { bg = 'background:linear-gradient(135deg,#332014 0%,#5B3822 100%);color:#FFFFFF'; ey = '#F2C57C'; }
    else if (b.theme === 'dark') { bg = 'background:linear-gradient(135deg,#0F1513 0%,#24332A 100%);color:#FFFFFF'; ey = '#9BCB6B'; }
    else if (b.theme === 'photo' && b.image_url) { bg = `background:linear-gradient(rgba(15,21,19,.68),rgba(15,21,19,.68)),url('${escHtml(b.image_url)}') center/cover;color:#FFFFFF`; }
    const right = (b.right_label || b.right_value)
      ? `<div style="background:rgba(255,255,255,.14);border:1px solid rgba(255,255,255,.22);border-radius:10px;padding:8px 10px;text-align:center;flex-shrink:0"><div style="font-size:10px;color:${ey};font-weight:600">${escHtml(b.right_label)}</div><div style="font-size:13px;font-weight:700">${escHtml(b.right_value)}</div></div>`
      : (b.icon ? `<div style="font-size:28px;line-height:1;flex-shrink:0">${escHtml(b.icon)}</div>` : '');
    return `<div style="${bg};padding:18px 20px;display:flex;align-items:center;justify-content:space-between;gap:12px"><div style="min-width:0;flex:1">`
      + (b.eyebrow ? `<div style="font-size:10px;font-weight:700;letter-spacing:.05em;text-transform:uppercase;color:${ey};margin-bottom:3px">${escHtml(b.eyebrow)}</div>` : '')
      + `<div style="font-size:16px;font-weight:700;line-height:1.25;color:${ti}">${escHtml(b.title || 'Título do banner')}</div></div>${right}</div>`;
  };

  const libCardsRoot = $('[data-mk-lib-cards]');
  if (libCardsRoot) {
    let items = JSON.parse(libCardsRoot.dataset.items || '[]');
    const listEl = $('[data-mk-card-list]', libCardsRoot);
    const dialog = $('[data-mk-card-dialog]', libCardsRoot);
    const form = $('[data-mk-card-form]', libCardsRoot);
    const f = (n) => form.elements.namedItem(n);
    const err = $('[data-mk-card-error]', form);
    const pv = $('[data-mk-card-preview]', form);
    const paintPv = () => {
      pv.innerHTML = cardPreviewHtml({
        icon: f('icon').value, eyebrow: f('eyebrow').value, title: f('title').value,
        body: f('body').value, tone: f('tone').value,
      });
    };
    const reset = () => {
      f('id').value = ''; f('icon').value = '🌱'; f('name').value = ''; f('eyebrow').value = '';
      f('title').value = ''; f('body').value = ''; f('tone').value = 'brand';
      $$('[data-mk-card-tone]', form).forEach((b) => b.classList.toggle('is-on', b.dataset.mkCardTone === 'brand'));
      $('[data-mk-card-heading]', libCardsRoot).textContent = 'Novo cartão de destaque';
      $('[data-mk-card-submit]', form).textContent = 'Salvar cartão na biblioteca';
      err.hidden = true;
      paintPv();
    };
    const renderList = () => {
      listEl.innerHTML = items.map((c) => `
        <article class="mk-card mk-lib-card">
          <div class="mk-lib-card-head">
            <strong>${escHtml(c.name)}</strong>
            <div class="mk-lib-actions">
              <button type="button" class="mk-link-btn" data-edit-c="${c.id}">Editar</button>
              <button type="button" class="mk-link-btn is-danger" data-del-c="${c.id}">Excluir</button>
            </div>
          </div>
          <div class="mk-lib-preview">${cardPreviewHtml(c)}</div>
        </article>`).join('');
      $$('[data-edit-c]', listEl).forEach((b) => b.addEventListener('click', () => {
        const c = items.find((x) => String(x.id) === b.dataset.editC);
        if (!c) return;
        f('id').value = c.id; f('icon').value = c.icon || ''; f('name').value = c.name || '';
        f('eyebrow').value = c.eyebrow || ''; f('title').value = c.title || ''; f('body').value = c.body || '';
        f('tone').value = c.tone || 'brand';
        $$('[data-mk-card-tone]', form).forEach((x) => x.classList.toggle('is-on', x.dataset.mkCardTone === f('tone').value));
        $('[data-mk-card-heading]', libCardsRoot).textContent = `Editando: ${c.name}`;
        $('[data-mk-card-submit]', form).textContent = 'Atualizar cartão';
        err.hidden = true;
        paintPv();
        dialog.showModal();
      }));
      $$('[data-del-c]', listEl).forEach((b) => b.addEventListener('click', async () => {
        const yes = await confirmBox({ title: 'Excluir este cartão?', text: 'Ele sai da biblioteca. E-mails já enviados não mudam.', ok: 'Excluir' });
        if (!yes) return;
        try {
          const r = await post(`/marketing/biblioteca/cartoes/${b.dataset.delC}/apagar`);
          items = items.filter((x) => String(x.id) !== b.dataset.delC);
          if (f('id').value === b.dataset.delC) reset();
          renderList(); toast(r.message);
        } catch (ex) { toast(ex.message, true); }
      }));
    };
    ['icon', 'eyebrow', 'title', 'body'].forEach((k) => f(k).addEventListener('input', paintPv));
    $$('[data-mk-card-em]', form).forEach((b) => b.addEventListener('click', () => { f('icon').value = b.dataset.mkCardEm; paintPv(); }));
    $$('[data-mk-card-tone]', form).forEach((b) => b.addEventListener('click', () => {
      f('tone').value = b.dataset.mkCardTone;
      $$('[data-mk-card-tone]', form).forEach((x) => x.classList.toggle('is-on', x === b));
      paintPv();
    }));
    $$('[data-mk-card-new]').forEach((b) => b.addEventListener('click', () => { reset(); dialog.showModal(); f('name').focus(); }));
    dialog.addEventListener('click', (e) => { if (e.target === dialog || e.target.closest('[data-mk-close]')) dialog.close(); });
    form.addEventListener('submit', async (e) => {
      e.preventDefault(); err.hidden = true;
      const btn = $('[data-mk-card-submit]', form); busy(btn, true);
      try {
        const id = f('id').value;
        const url = id ? `/marketing/biblioteca/cartoes/${id}` : '/marketing/biblioteca/cartoes';
        const r = await post(url, {
          name: f('name').value, icon: f('icon').value, eyebrow: f('eyebrow').value,
          title: f('title').value, body: f('body').value, tone: f('tone').value,
        });
        if (id) items = items.map((x) => (String(x.id) === String(id) ? r.card : x));
        else items.unshift(r.card);
        reset(); renderList(); dialog.close(); toast(r.message);
      } catch (ex) { err.textContent = ex.message; err.hidden = false; }
      busy(btn, false);
    });
    renderList(); paintPv();
  }

  const libBannersRoot = $('[data-mk-lib-banners]');
  if (libBannersRoot) {
    let items = JSON.parse(libBannersRoot.dataset.items || '[]');
    let previewUrl = '';
    const listEl = $('[data-mk-ban-list]', libBannersRoot);
    const dialog = $('[data-mk-ban-dialog]', libBannersRoot);
    const form = $('[data-mk-ban-form]', libBannersRoot);
    const f = (n) => form.elements.namedItem(n);
    const err = $('[data-mk-ban-error]', form);
    const pv = $('[data-mk-ban-preview]', form);
    const syncFields = () => {
      const isImg = f('kind').value === 'image';
      $('[data-mk-ban-text-fields]', form).hidden = isImg;
      $('[data-mk-ban-upload-box]', form).hidden = !(isImg || f('theme').value === 'photo');
    };
    const paintPv = () => {
      syncFields();
      pv.innerHTML = bannerPreviewHtml({
        name: f('name').value, kind: f('kind').value, theme: f('theme').value,
        eyebrow: f('eyebrow').value, title: f('title').value, icon: f('icon').value,
        right_label: f('right_label').value, right_value: f('right_value').value,
        image_url: previewUrl,
      });
    };
    const reset = () => {
      f('id').value = ''; f('kind').value = 'text'; f('theme').value = 'green';
      f('name').value = ''; f('eyebrow').value = ''; f('title').value = '';
      f('icon').value = ''; f('right_label').value = ''; f('right_value').value = '';
      const fileInp = $('[data-mk-ban-file]', form); if (fileInp) fileInp.value = '';
      previewUrl = '';
      $$('[data-mk-ban-kind]', form).forEach((b) => b.classList.toggle('is-on', b.dataset.mkBanKind === 'text'));
      $$('[data-mk-ban-theme]', form).forEach((b) => b.classList.toggle('is-on', b.dataset.mkBanTheme === 'green'));
      $('[data-mk-ban-heading]', libBannersRoot).textContent = 'Novo banner';
      $('[data-mk-ban-submit]', form).textContent = 'Salvar banner na biblioteca';
      err.hidden = true;
      paintPv();
    };
    const loadForEdit = (b) => {
      f('id').value = b.id; f('kind').value = b.kind || 'text'; f('theme').value = b.theme || 'green';
      f('name').value = b.name || ''; f('eyebrow').value = b.eyebrow || ''; f('title').value = b.title || '';
      f('icon').value = b.icon || ''; f('right_label').value = b.right_label || ''; f('right_value').value = b.right_value || '';
      previewUrl = b.image_url || '';
      $$('[data-mk-ban-kind]', form).forEach((x) => x.classList.toggle('is-on', x.dataset.mkBanKind === f('kind').value));
      $$('[data-mk-ban-theme]', form).forEach((x) => x.classList.toggle('is-on', x.dataset.mkBanTheme === f('theme').value));
      $('[data-mk-ban-heading]', libBannersRoot).textContent = `Editando: ${b.name}`;
      $('[data-mk-ban-submit]', form).textContent = 'Atualizar banner';
      err.hidden = true;
      paintPv();
      dialog.showModal();
    };
    const renderList = () => {
      listEl.innerHTML = items.map((b) => `
        <article class="mk-card mk-lib-card">
          <div class="mk-lib-card-head">
            <strong>${escHtml(b.name)}</strong>
            <div class="mk-lib-actions">
              <button type="button" class="mk-link-btn" data-edit-b="${b.id}">Editar</button>
              <button type="button" class="mk-link-btn" data-dup-b="${b.id}">Duplicar</button>
              <button type="button" class="mk-link-btn is-danger" data-del-b="${b.id}">Excluir</button>
            </div>
          </div>
          <div class="mk-lib-preview is-flush">${bannerPreviewHtml(b)}</div>
        </article>`).join('');
      $$('[data-edit-b]', listEl).forEach((btn) => btn.addEventListener('click', () => {
        const b = items.find((x) => String(x.id) === btn.dataset.editB);
        if (b) loadForEdit(b);
      }));
      $$('[data-dup-b]', listEl).forEach((btn) => btn.addEventListener('click', async () => {
        try {
          const r = await post(`/marketing/biblioteca/banners/${btn.dataset.dupB}/duplicar`);
          items.unshift(r.banner); renderList(); loadForEdit(r.banner); toast(r.message);
        } catch (ex) { toast(ex.message, true); }
      }));
      $$('[data-del-b]', listEl).forEach((btn) => btn.addEventListener('click', async () => {
        const yes = await confirmBox({ title: 'Excluir este banner?', text: 'Ele sai da biblioteca. E-mails já enviados não mudam.', ok: 'Excluir' });
        if (!yes) return;
        try {
          const r = await post(`/marketing/biblioteca/banners/${btn.dataset.delB}/apagar`);
          items = items.filter((x) => String(x.id) !== btn.dataset.delB);
          if (f('id').value === btn.dataset.delB) reset();
          renderList(); toast(r.message);
        } catch (ex) { toast(ex.message, true); }
      }));
    };
    ['name', 'eyebrow', 'title', 'icon', 'right_label', 'right_value'].forEach((k) => f(k).addEventListener('input', paintPv));
    $$('[data-mk-ban-kind]', form).forEach((b) => b.addEventListener('click', () => {
      f('kind').value = b.dataset.mkBanKind;
      $$('[data-mk-ban-kind]', form).forEach((x) => x.classList.toggle('is-on', x === b));
      paintPv();
    }));
    $$('[data-mk-ban-theme]', form).forEach((b) => b.addEventListener('click', () => {
      f('theme').value = b.dataset.mkBanTheme;
      $$('[data-mk-ban-theme]', form).forEach((x) => x.classList.toggle('is-on', x === b));
      paintPv();
    }));
    $('[data-mk-ban-file]', form)?.addEventListener('change', (e) => {
      const file = e.target.files?.[0];
      if (!file) return;
      const reader = new FileReader();
      reader.onload = () => { previewUrl = reader.result; paintPv(); };
      reader.readAsDataURL(file);
    });
    $$('[data-mk-ban-new]').forEach((b) => b.addEventListener('click', () => { reset(); dialog.showModal(); f('name').focus(); }));
    dialog.addEventListener('click', (e) => { if (e.target === dialog || e.target.closest('[data-mk-close]')) dialog.close(); });
    form.addEventListener('submit', async (e) => {
      e.preventDefault(); err.hidden = true;
      const btn = $('[data-mk-ban-submit]', form); busy(btn, true);
      try {
        const id = f('id').value;
        const url = id ? `/marketing/biblioteca/banners/${id}` : '/marketing/biblioteca/banners';
        const fd = new FormData(form);
        const resp = await fetch(url, { method: 'POST', credentials: 'same-origin', headers: { 'X-CSRF-Token': csrf }, body: fd });
        const r = await resp.json().catch(() => ({ ok: false, error: 'Erro ao salvar banner.' }));
        if (!resp.ok || !r.ok) throw new Error(r.error || 'Erro ao salvar banner.');
        if (id) items = items.map((x) => (String(x.id) === String(id) ? r.banner : x));
        else items.unshift(r.banner);
        reset(); renderList(); dialog.close(); toast(r.message);
      } catch (ex) { err.textContent = ex.message; err.hidden = false; }
      busy(btn, false);
    });
    renderList(); paintPv();
  }

  // ---------- divisória arrastável no Relatório da IA ----------
  const iaGrid = $('[data-mk-ia-grid]');
  const iaResizer = iaGrid ? $('[data-mk-ia-resizer]', iaGrid) : null;
  if (iaGrid && iaResizer) {
    const STORE_KEY = 'sf-mk-ia-side-w';
    const MIN_MAIN = 420;
    const MIN_SIDE = 340;
    const MAX_SIDE_ABS = 720;
    const clampWidth = (wanted) => {
      const total = iaGrid.getBoundingClientRect().width;
      const maxAllowed = Math.max(MIN_SIDE, Math.min(MAX_SIDE_ABS, Math.floor(total - 18 - MIN_MAIN)));
      return Math.max(MIN_SIDE, Math.min(maxAllowed, Math.round(wanted)));
    };
    const applyWidth = (px, persist = false) => {
      if (window.innerWidth < 1024) return;
      const w = clampWidth(px);
      iaGrid.style.setProperty('--mk-side-w', `${w}px`);
      if (persist) { try { localStorage.setItem(STORE_KEY, String(w)); } catch (_e) {} }
    };
    try {
      const saved = Number(localStorage.getItem(STORE_KEY));
      if (saved >= MIN_SIDE) applyWidth(saved, false);
    } catch (_e) {}
    let dragging = false;
    iaResizer.addEventListener('pointerdown', (e) => {
      if (window.innerWidth < 1024) return;
      dragging = true;
      iaGrid.classList.add('is-resizing');
      iaResizer.setPointerCapture(e.pointerId);
      e.preventDefault();
    });
    iaResizer.addEventListener('pointermove', (e) => {
      if (!dragging) return;
      const rect = iaGrid.getBoundingClientRect();
      applyWidth(rect.right - e.clientX, false);
    });
    const stopDrag = (e) => {
      if (!dragging) return;
      dragging = false;
      iaGrid.classList.remove('is-resizing');
      const current = parseInt(getComputedStyle(iaGrid).getPropertyValue('--mk-side-w'), 10);
      if (current) applyWidth(current, true);
      if (e && iaResizer.hasPointerCapture?.(e.pointerId)) iaResizer.releasePointerCapture(e.pointerId);
    };
    iaResizer.addEventListener('pointerup', stopDrag);
    iaResizer.addEventListener('pointercancel', stopDrag);
    iaResizer.addEventListener('dblclick', () => {
      iaGrid.style.removeProperty('--mk-side-w');
      try { localStorage.removeItem(STORE_KEY); } catch (_e) {}
    });
    iaResizer.addEventListener('keydown', (e) => {
      if (e.key !== 'ArrowLeft' && e.key !== 'ArrowRight') return;
      e.preventDefault();
      const side = $('.mk-ia-side', iaGrid);
      const cur = side ? side.getBoundingClientRect().width : 420;
      applyWidth(cur + (e.key === 'ArrowLeft' ? 28 : -28), true);
    });
    window.addEventListener('resize', () => {
      const cur = parseInt(iaGrid.style.getPropertyValue('--mk-side-w'), 10);
      if (cur && window.innerWidth >= 1024) applyWidth(cur, false);
    });
  }

  // ---------- gaveta "Criar link" na página Links rastreáveis ----------
  const linkDialog = $('[data-mk-link-dialog]');
  if (linkDialog) {
    $$('[data-mk-link-new]').forEach((b) => b.addEventListener('click', () => {
      linkDialog.showModal();
      $('[name="campaign"]', linkDialog)?.focus();
    }));
    linkDialog.addEventListener('click', (e) => {
      if (e.target === linkDialog || e.target.closest('[data-mk-close]')) linkDialog.close();
    });
  }

  // ---------- textos de botão prontos (Campanhas e Réguas) ----------
  $$('[data-mk-cta-group]').forEach((group) => {
    const presetSel = $('[data-mk-cta-preset]', group);
    const labelInp = $('[name="cta_label"]', group);
    const destSel = $('[name="cta_destination"]', group);
    const quickSave = $('[data-mk-cta-quick-save]', group);
    if (presetSel && labelInp) {
      presetSel.addEventListener('change', () => {
        const opt = presetSel.selectedOptions[0];
        if (!opt || !opt.value) return;
        labelInp.value = opt.value;
        if (destSel && opt.dataset.dest) {
          destSel.value = opt.dataset.dest;
          destSel.dispatchEvent(new Event('change', { bubbles: true }));
        }
        labelInp.dispatchEvent(new Event('input', { bubbles: true }));
      });
    }
    if (quickSave && labelInp) {
      quickSave.addEventListener('click', async () => {
        const text = labelInp.value.trim();
        if (text.length < 2) { toast('Escreva um texto para o botão antes de salvar.', true); labelInp.focus(); return; }
        busy(quickSave, true);
        try {
          const r = await post('/marketing/biblioteca/botoes', {
            label: text,
            destination: destSel ? destSel.value : 'inicio',
          });
          if (presetSel && r.cta) {
            const opt = document.createElement('option');
            opt.value = r.cta.label;
            opt.dataset.dest = r.cta.destination;
            opt.textContent = `${r.cta.label} (${r.cta.destination_label})`;
            presetSel.appendChild(opt);
            presetSel.value = r.cta.label;
          }
          toast(r.message);
        } catch (ex) { toast(ex.message, true); }
        busy(quickSave, false);
      });
    }
  });

  // ---------- biblioteca: textos de botão (CTAs) ----------
  const libCtasRoot = $('[data-mk-lib-ctas]');
  if (libCtasRoot) {
    let items = JSON.parse(libCtasRoot.dataset.items || '[]');
    const listEl = $('[data-mk-cta-list]', libCtasRoot);
    const dialog = $('[data-mk-cta-dialog]', libCtasRoot);
    const form = $('[data-mk-cta-form]', libCtasRoot);
    const f = (n) => form.elements.namedItem(n);
    const err = $('[data-mk-cta-error]', form);
    const pv = $('[data-mk-cta-preview]', form);
    const ctaButtonHtml = (label) => `<span style="display:inline-block;background:#446A36;color:#FFFFFF;font-weight:600;font-size:14px;padding:11px 20px;border-radius:11px">${escHtml(label || 'Texto do botão')} →</span>`;
    const paintPv = () => { pv.innerHTML = ctaButtonHtml(f('label').value); };
    const reset = () => {
      f('id').value = ''; f('label').value = ''; f('destination').value = 'teste';
      $('[data-mk-cta-heading]', libCtasRoot).textContent = 'Novo texto de botão';
      $('[data-mk-cta-submit]', form).textContent = 'Salvar na biblioteca';
      err.hidden = true;
      paintPv();
    };
    const renderList = () => {
      listEl.innerHTML = items.map((c) => `
        <article class="mk-card mk-lib-card">
          <div class="mk-lib-card-head">
            <div><strong>${escHtml(c.label)}</strong><div class="mk-small">Leva para: ${escHtml(c.destination_label || '')}</div></div>
            <div class="mk-lib-actions">
              <button type="button" class="mk-link-btn" data-edit-cta="${c.id}">Editar</button>
              <button type="button" class="mk-link-btn is-danger" data-del-cta="${c.id}">Excluir</button>
            </div>
          </div>
          <div class="mk-lib-preview">${ctaButtonHtml(c.label)}</div>
        </article>`).join('');
      $$('[data-edit-cta]', listEl).forEach((b) => b.addEventListener('click', () => {
        const c = items.find((x) => String(x.id) === b.dataset.editCta);
        if (!c) return;
        f('id').value = c.id; f('label').value = c.label || ''; f('destination').value = c.destination || 'inicio';
        $('[data-mk-cta-heading]', libCtasRoot).textContent = 'Editar texto de botão';
        $('[data-mk-cta-submit]', form).textContent = 'Atualizar texto';
        err.hidden = true;
        paintPv();
        dialog.showModal();
      }));
      $$('[data-del-cta]', listEl).forEach((b) => b.addEventListener('click', async () => {
        const yes = await confirmBox({ title: 'Excluir este texto de botão?', text: 'Ele sai da biblioteca. Campanhas já criadas não mudam.', ok: 'Excluir' });
        if (!yes) return;
        try {
          const r = await post(`/marketing/biblioteca/botoes/${b.dataset.delCta}/apagar`);
          items = items.filter((x) => String(x.id) !== b.dataset.delCta);
          if (f('id').value === b.dataset.delCta) reset();
          renderList(); toast(r.message);
        } catch (ex) { toast(ex.message, true); }
      }));
    };
    f('label').addEventListener('input', paintPv);
    $$('[data-mk-cta-new]').forEach((b) => b.addEventListener('click', () => { reset(); dialog.showModal(); f('label').focus(); }));
    dialog.addEventListener('click', (e) => { if (e.target === dialog || e.target.closest('[data-mk-close]')) dialog.close(); });
    form.addEventListener('submit', async (e) => {
      e.preventDefault(); err.hidden = true;
      const btn = $('[data-mk-cta-submit]', form); busy(btn, true);
      try {
        const id = f('id').value;
        const url = id ? `/marketing/biblioteca/botoes/${id}` : '/marketing/biblioteca/botoes';
        const r = await post(url, { label: f('label').value, destination: f('destination').value });
        if (id) items = items.map((x) => (String(x.id) === String(id) ? r.cta : x));
        else items.unshift(r.cta);
        reset(); renderList(); dialog.close(); toast(r.message);
      } catch (ex) { err.textContent = ex.message; err.hidden = false; }
      busy(btn, false);
    });
    renderList(); paintPv();
  }
})();
