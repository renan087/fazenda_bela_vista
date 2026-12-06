// Caixa de confirmação padrão do SiSFarm. Ver partials/confirm_dialog.html.
(() => {
  const dialog = document.querySelector('[data-sf-confirm]');
  if (!dialog) return;
  const box = dialog.querySelector('.sfc-box');
  const title = dialog.querySelector('[data-sfc-title]');
  const text = dialog.querySelector('[data-sfc-text]');
  const impact = dialog.querySelector('[data-sfc-impact]');
  const ok = dialog.querySelector('[data-sfc-ok]');
  const cancel = dialog.querySelector('[data-sfc-cancel]');
  let resolver = null;
  let returnFocus = null;

  const finish = (value) => {
    if (dialog.open) dialog.close();
    const done = resolver;
    resolver = null;
    if (returnFocus && typeof returnFocus.focus === 'function') returnFocus.focus();
    if (done) done(value);
  };

  const parseImpact = (raw) => {
    if (!raw) return [];
    if (Array.isArray(raw)) return raw;
    try { const list = JSON.parse(raw); return Array.isArray(list) ? list : []; } catch (e) { return []; }
  };

  // "Excluir X? Não dá para desfazer." vira título + texto; o botão leva o verbo da pergunta.
  const VERBS = ['Excluir', 'Remover', 'Revogar', 'Desativar', 'Desvincular', 'Arquivar', 'Encerrar', 'Estornar', 'Substituir'];
  const normalize = (opts) => {
    const o = { ...opts };
    const t = String(o.title || '');
    const cut = t.indexOf('? ');
    if (!o.text && cut > 0) { o.title = t.slice(0, cut + 1); o.text = t.slice(cut + 2).trim(); }
    if (!o.ok) { const verb = t.split(/\s+/)[0]; if (VERBS.includes(verb)) o.ok = verb; }
    return o;
  };

  window.sfConfirm = (raw = {}) => new Promise((resolve) => {
    const opts = normalize(raw);
    if (resolver) resolver(false);
    resolver = resolve;
    returnFocus = document.activeElement;
    box.dataset.tone = opts.tone === 'neutral' ? 'neutral' : 'danger';
    title.textContent = opts.title || 'Tem certeza?';
    text.textContent = opts.text || '';
    text.hidden = !opts.text;
    ok.textContent = opts.ok || 'Confirmar';
    const rows = parseImpact(opts.impact);
    impact.replaceChildren(...rows.map(([k, v]) => {
      const row = document.createElement('div');
      const key = document.createElement('span');
      const val = document.createElement('strong');
      key.textContent = k;
      val.textContent = v;
      row.append(key, val);
      return row;
    }));
    impact.hidden = rows.length === 0;
    dialog.showModal();
    cancel.focus();
  });

  ok.addEventListener('click', () => finish(true));
  cancel.addEventListener('click', () => finish(false));
  dialog.addEventListener('cancel', (event) => { event.preventDefault(); finish(false); });
  dialog.addEventListener('click', (event) => {
    if (event.target === dialog || event.target.hasAttribute('data-sfc-backdrop')) finish(false);
  });

  // Formulários com data-confirm pedem confirmação antes de enviar.
  document.addEventListener('submit', (event) => {
    const form = event.target;
    if (!(form instanceof HTMLFormElement)) return;
    const submitter = event.submitter || null;
    // O botão clicado pode ter a própria pergunta (vários botões no mesmo formulário).
    const source = submitter && submitter.hasAttribute('data-confirm') ? submitter : form;
    if (!source.hasAttribute('data-confirm')) return;
    if (form.dataset.sfcConfirmed === '1') { delete form.dataset.sfcConfirmed; return; }
    event.preventDefault();
    event.stopImmediatePropagation();
    window.sfConfirm({
      title: source.dataset.confirm,
      text: source.dataset.confirmText,
      ok: source.dataset.confirmOk,
      tone: source.dataset.confirmTone,
      impact: source.dataset.confirmImpact,
    }).then((yes) => {
      if (!yes) return;
      form.dataset.sfcConfirmed = '1';
      if (typeof form.requestSubmit === 'function') form.requestSubmit(submitter || undefined);
      else form.submit();
    });
  }, true);
})();
