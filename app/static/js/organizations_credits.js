/* Gestão visual de Créditos SiSGeo (carteira de certidões por organização — exclusivo super admin). */
(() => {
  const page = document.querySelector('[data-og-page]');
  const dlg = document.querySelector('[data-og-credits-dialog]');
  const openBtn = document.querySelector('[data-og-credits-open]');
  if (!page || !dlg || !openBtn) return;

  const csrf = page.dataset.csrf || '';
  const form = dlg.querySelector('[data-og-credits-form]');
  const orgSel = dlg.querySelector('[data-og-credits-org]');
  const balEl = dlg.querySelector('[data-og-cr-bal]');
  const inEl = dlg.querySelector('[data-og-cr-in]');
  const outEl = dlg.querySelector('[data-og-cr-out]');
  const kindSel = dlg.querySelector('[data-og-cr-kind]');
  const amtInp = dlg.querySelector('[data-og-cr-amount]');
  const descInp = dlg.querySelector('[data-og-cr-desc]');
  const msgEl = dlg.querySelector('[data-og-cr-msg]');
  const listEl = dlg.querySelector('[data-og-cr-list]');
  const submitBtn = dlg.querySelector('[data-og-cr-submit]');

  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const showMsg = (text, err = false) => {
    if (!text) { msgEl.hidden = true; msgEl.textContent = ''; return; }
    msgEl.textContent = text;
    msgEl.style.background = err ? '#FDECEA' : '#E6F4E2';
    msgEl.style.color = err ? '#B42318' : '#1F7A3A';
    msgEl.hidden = false;
  };

  const renderEntries = (entries) => {
    if (!entries || !entries.length) {
      listEl.innerHTML = '<div style="padding:14px;color:#5B6660;text-align:center">Nenhuma movimentação registrada ainda para esta organização.</div>';
      return;
    }
    const labels = { compra: 'Compra', consumo: 'Consumo', estorno: 'Estorno', ajuste_admin: 'Ajuste' };
    listEl.innerHTML = entries.map((e, idx) => {
      const pos = Number(e.delta) > 0;
      const deltaTxt = pos ? `+${e.delta}` : String(e.delta);
      const color = pos ? '#1F7A3A' : '#B42318';
      return `<div style="display:flex;align-items:center;justify-content:space-between;gap:10px;padding:10px 12px;${idx ? 'border-top:1px solid #EEF1ED;' : ''}background:#fff">
        <div style="min-width:0">
          <div style="font-weight:600;color:#16201A">${esc(labels[e.kind] || e.kind)} · <span style="font-weight:400;color:#5B6660">${esc(e.description || e.service || '—')}</span></div>
          <div style="font-size:11.5px;color:#7A857E">${esc(e.created_at || '')}${e.actor_email ? ` · ${esc(e.actor_email)}` : ''}</div>
        </div>
        <div style="text-align:right;white-space:nowrap;font-variant-numeric:tabular-nums">
          <strong style="color:${color}">${esc(deltaTxt)}</strong>
          <div style="font-size:11.5px;color:#7A857E">Saldo: ${esc(e.balance_after)}</div>
        </div>
      </div>`;
    }).join('');
  };

  const updateOptionBalances = (balances) => {
    if (!balances) return;
    [...orgSel.options].forEach((opt) => {
      const base = opt.dataset.baseLabel || opt.textContent;
      opt.dataset.baseLabel = base;
      const bal = balances[opt.value];
      opt.textContent = typeof bal === 'number' ? `${base} · ${bal} créd.` : base;
    });
  };

  const loadSummary = async () => {
    balEl.textContent = '…';
    inEl.textContent = '…';
    outEl.textContent = '…';
    try {
      const q = orgSel.value ? `?organization_id=${encodeURIComponent(orgSel.value)}` : '';
      const res = await fetch(`/sisgeo/admin/creditos${q}`, { headers: { Accept: 'application/json' }, credentials: 'same-origin' });
      const out = await res.json().catch(() => ({}));
      if (!res.ok || !out.ok) throw new Error(out.message || 'Não foi possível carregar o saldo.');
      balEl.textContent = String(out.data.balance ?? 0);
      inEl.textContent = String(out.data.total_purchased ?? 0);
      outEl.textContent = String(out.data.total_consumed ?? 0);
      renderEntries(out.data.entries || []);
      updateOptionBalances(out.data.balances);
    } catch (err) {
      showMsg(err.message || 'Falha ao consultar carteira.', true);
    }
  };

  openBtn.addEventListener('click', () => {
    showMsg('');
    if (typeof dlg.showModal === 'function') dlg.showModal();
    else dlg.setAttribute('open', 'open');
    loadSummary();
  });
  dlg.querySelectorAll('[data-og-credits-close]').forEach((btn) => {
    btn.addEventListener('click', () => {
      if (typeof dlg.close === 'function') dlg.close();
      else dlg.removeAttribute('open');
    });
  });
  orgSel.addEventListener('change', () => { showMsg(''); loadSummary(); });
  dlg.querySelectorAll('[data-og-cr-quick]').forEach((btn) => {
    btn.addEventListener('click', () => { amtInp.value = btn.dataset.ogCrQuick; });
  });

  form.addEventListener('submit', async (ev) => {
    ev.preventDefault();
    showMsg('');
    const amount = Number(amtInp.value);
    if (!Number.isInteger(amount) || amount === 0) {
      showMsg('Informe uma quantidade inteira diferente de zero.', true);
      return;
    }
    const prevTxt = submitBtn.textContent;
    submitBtn.disabled = true;
    submitBtn.textContent = 'Salvando…';
    try {
      const fd = new FormData();
      fd.set('csrf_token', csrf);
      fd.set('organization_id', orgSel.value);
      fd.set('amount', String(amount));
      fd.set('kind', kindSel.value);
      fd.set('description', descInp.value.trim());
      const res = await fetch('/sisgeo/admin/creditos/ajustar', { method: 'POST', body: fd, headers: { Accept: 'application/json' }, credentials: 'same-origin' });
      const out = await res.json().catch(() => ({}));
      if (!res.ok || !out.ok) throw new Error(out.message || 'Não foi possível ajustar os créditos.');
      descInp.value = '';
      showMsg(`Saldo atualizado com sucesso: ${out.data.balance} crédito(s).`);
      await loadSummary();
    } catch (err) {
      showMsg(err.message || 'Erro ao salvar créditos.', true);
    } finally {
      submitBtn.disabled = false;
      submitBtn.textContent = prevTxt;
    }
  });
})();
