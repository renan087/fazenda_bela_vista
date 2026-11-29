(() => {
  const root = document.querySelector('[data-ex-root]');
  if (!root) return;

  const esc = (value) =>
    String(value ?? '').replace(/[&<>"']/g, (ch) => (
      { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[ch]
    ));

  const formatMoney = (value) => {
    const num = Number(value || 0);
    const abs = Math.abs(num).toLocaleString('pt-BR', {
      minimumFractionDigits: 2,
      maximumFractionDigits: 2,
    });
    return (num < 0 ? '- R$ ' : 'R$ ') + abs;
  };

  // Carrega dados serializados pelo servidor
  let allRows = [];
  const dataEl = root.querySelector('[data-ex-rows]');
  if (dataEl) {
    try {
      allRows = JSON.parse(dataEl.textContent || '[]');
    } catch (_err) {
      allRows = [];
    }
  }

  const periodLabelDefault = root.dataset.exPeriodLabel || 'Período filtrado';
  const serverFiltersActive = root.dataset.exServerFilters === 'true';
  const clearServerUrl = root.dataset.exClearUrl || '/gestao-financeira';

  const form = root.querySelector('[data-ex-form]');
  const rangeInput = root.querySelector('[data-ex-range-input]');
  const seasonSelect = root.querySelector('[data-ex-season-select]');
  const accountSelect = root.querySelector('[data-ex-account-select]');
  const typeSelect = root.querySelector('[data-ex-type-select]');
  const customBox = root.querySelector('[data-ex-custom-box]');
  const dateStartInput = root.querySelector('[data-ex-date-start]');
  const dateEndInput = root.querySelector('[data-ex-date-end]');
  const applyCustomBtn = root.querySelector('[data-ex-apply-custom]');
  const searchInput = root.querySelector('[data-ex-search]');

  const countAllEl = root.querySelector('[data-ex-count-all]');
  const countInEl = root.querySelector('[data-ex-count-in]');
  const countOutEl = root.querySelector('[data-ex-count-out]');
  const resultCountEl = root.querySelector('[data-ex-result-count]');
  const clearBtn = root.querySelector('[data-ex-clear]');
  const emptyClearBtn = root.querySelector('[data-ex-empty-clear]');

  const tableWrap = root.querySelector('[data-ex-table-wrap]');
  const tableBody = root.querySelector('[data-ex-table-body]');
  const mobileList = root.querySelector('[data-ex-mobile-list]');
  const emptyState = root.querySelector('[data-ex-empty]');

  const paginationBar = root.querySelector('[data-ex-pagination]');
  const pageRangeEl = root.querySelector('[data-ex-page-range]');
  const pageInfoEl = root.querySelector('[data-ex-page-info]');
  const pageSizeSelect = root.querySelector('[data-ex-page-size]');
  const btnFirst = root.querySelector('[data-ex-first]');
  const btnPrev = root.querySelector('[data-ex-prev]');
  const btnNext = root.querySelector('[data-ex-next]');
  const btnLast = root.querySelector('[data-ex-last]');

  const detailDialog = root.querySelector('[data-ex-dialog]');
  const dlgOrigin = root.querySelector('[data-ex-dlg-origin]');
  const dlgTitle = root.querySelector('[data-ex-dlg-title]');
  const dlgTypeLabel = root.querySelector('[data-ex-dlg-type-label]');
  const dlgAmount = root.querySelector('[data-ex-dlg-amount]');
  const dlgBalance = root.querySelector('[data-ex-dlg-balance]');
  const dlgDate = root.querySelector('[data-ex-dlg-date]');
  const dlgModule = root.querySelector('[data-ex-dlg-module]');
  const dlgDetail = root.querySelector('[data-ex-dlg-detail]');

  const state = {
    dir: 'all',
    search: '',
    page: 1,
    pageSize: 10,
  };

  // Persistência suave do tamanho de página escolhido pelo produtor
  try {
    const savedSize = Number(window.sessionStorage.getItem('sf_extract_page_size') || '10');
    if ([10, 30, 50, 100].includes(savedSize)) {
      state.pageSize = savedSize;
      if (pageSizeSelect) pageSizeSelect.value = String(savedSize);
    }
  } catch (_err) {
    // ignore storage errors
  }

  // Controle de abertura/fechamento suave do período personalizado (0,9s + fade/collapse)
  let customDelayTimer = null;
  let customHideTimer = null;
  const cancelCustomTimers = () => {
    window.clearTimeout(customDelayTimer);
    window.clearTimeout(customHideTimer);
    customDelayTimer = null;
    customHideTimer = null;
  };

  const openCustomBox = () => {
    if (!customBox) return;
    cancelCustomTimers();
    if (applyCustomBtn) applyCustomBtn.textContent = 'Aplicar';
    customBox.hidden = false;
    customBox.classList.add('is-closing');
    window.requestAnimationFrame(() => {
      window.requestAnimationFrame(() => customBox.classList.remove('is-closing'));
    });
  };

  const closeCustomBoxSmooth = (onDone) => {
    if (!customBox) {
      if (onDone) onDone();
      return;
    }
    cancelCustomTimers();
    if (customBox.hidden) {
      if (onDone) onDone();
      return;
    }
    customBox.classList.add('is-closing');
    customHideTimer = window.setTimeout(() => {
      customBox.hidden = true;
      customBox.classList.remove('is-closing');
      if (applyCustomBtn) applyCustomBtn.textContent = 'Aplicar';
      if (onDone) onDone();
    }, 300);
  };

  // Botões de período rápido (submetem ao servidor)
  root.querySelectorAll('[data-ex-period-btn]').forEach((btn) => {
    btn.addEventListener('click', () => {
      const value = btn.dataset.exPeriodBtn || '';
      if (value === 'custom') {
        if (customBox && !customBox.hidden && !customBox.classList.contains('is-closing')) {
          closeCustomBoxSmooth();
        } else {
          openCustomBox();
        }
        return;
      }
      if (!form || !rangeInput) return;
      rangeInput.value = value;
      if (dateStartInput) dateStartInput.disabled = true;
      if (dateEndInput) dateEndInput.disabled = true;
      if (value !== 'all' && seasonSelect) {
        // Mantém safra se já selecionada; se escolher "all", limpa safra apenas no botão Limpar
      }
      form.submit();
    });
  });

  // Aplicar período personalizado: retorno visual por 0,9s + recolhimento suave + envio
  if (applyCustomBtn && form) {
    applyCustomBtn.addEventListener('click', () => {
      cancelCustomTimers();
      if (rangeInput) rangeInput.value = 'custom';
      if (dateStartInput) dateStartInput.disabled = false;
      if (dateEndInput) dateEndInput.disabled = false;
      applyCustomBtn.textContent = 'Aplicado ✓';
      applyCustomBtn.disabled = true;
      customDelayTimer = window.setTimeout(() => {
        closeCustomBoxSmooth(() => {
          form.submit();
        });
      }, 900);
    });
  }

  // Seletores de servidor (Safra, Conta, Categoria) submetem imediatamente
  [seasonSelect, accountSelect, typeSelect].forEach((sel) => {
    if (!sel || !form) return;
    sel.addEventListener('change', () => {
      if (sel === seasonSelect && sel.value && rangeInput && rangeInput.value === 'current_month') {
        // Ao escolher uma safra, libera o intervalo completo da safra automaticamente
        rangeInput.value = '';
        if (dateStartInput) dateStartInput.disabled = true;
        if (dateEndInput) dateEndInput.disabled = true;
      } else if (rangeInput && rangeInput.value !== 'custom') {
        if (dateStartInput) dateStartInput.disabled = true;
        if (dateEndInput) dateEndInput.disabled = true;
      }
      form.submit();
    });
  });

  // Filtros instantâneos no cliente (Tudo / Entradas / Saídas + Busca) e Paginação
  const openDetail = (row) => {
    if (!detailDialog || !row) return;
    const isIn = row.direction === 'in';
    if (dlgOrigin) dlgOrigin.textContent = row.module || 'Movimentação';
    if (dlgTitle) dlgTitle.textContent = row.description || 'Lançamento';
    if (dlgTypeLabel) dlgTypeLabel.textContent = isIn ? 'Entrada' : 'Saída';
    if (dlgAmount) {
      dlgAmount.textContent = row.value_signed_fmt || formatMoney(isIn ? row.credit : -row.debit);
      dlgAmount.classList.toggle('is-in', isIn);
      dlgAmount.classList.toggle('is-out', !isIn);
    }
    if (dlgBalance) {
      dlgBalance.textContent = row.balance_fmt || formatMoney(row.balance);
      dlgBalance.classList.toggle('is-neg', Number(row.balance || 0) < 0);
    }
    if (dlgDate) dlgDate.textContent = row.date_label || '—';
    if (dlgModule) dlgModule.textContent = row.module || '—';
    if (dlgDetail) dlgDetail.textContent = row.detail || 'Sem observações adicionais.';
    if (typeof detailDialog.showModal === 'function') {
      detailDialog.showModal();
    } else {
      detailDialog.setAttribute('open', 'open');
    }
  };

  const render = () => {
    const query = state.search.trim().toLowerCase();
    const searched = allRows.filter((row) => {
      if (!query) return true;
      const hay = `${row.description || ''} ${row.detail || ''} ${row.module || ''} ${row.date_label || ''}`.toLowerCase();
      return hay.includes(query);
    });

    const inCount = searched.filter((r) => r.direction === 'in').length;
    const outCount = searched.filter((r) => r.direction === 'out').length;
    if (countAllEl) countAllEl.textContent = String(searched.length);
    if (countInEl) countInEl.textContent = String(inCount);
    if (countOutEl) countOutEl.textContent = String(outCount);

    const visible = searched.filter((row) => {
      if (state.dir === 'in') return row.direction === 'in';
      if (state.dir === 'out') return row.direction === 'out';
      return true;
    });

    const totalRows = visible.length;
    const hasClientFilter = state.dir !== 'all' || Boolean(query);
    if (clearBtn) clearBtn.hidden = !(serverFiltersActive || hasClientFilter);
    if (resultCountEl) {
      resultCountEl.textContent = `Mostrando ${totalRows} lançamento${totalRows === 1 ? '' : 's'} · ${periodLabelDefault}`;
    }

    const isEmpty = totalRows === 0;
    if (emptyState) emptyState.hidden = !isEmpty;
    if (tableWrap) tableWrap.hidden = isEmpty;
    if (mobileList) mobileList.hidden = isEmpty;
    if (paginationBar) paginationBar.hidden = isEmpty;

    if (isEmpty) {
      if (tableBody) tableBody.innerHTML = '';
      if (mobileList) mobileList.innerHTML = '';
      return;
    }

    const totalPages = Math.max(1, Math.ceil(totalRows / state.pageSize));
    if (state.page > totalPages) state.page = totalPages;
    if (state.page < 1) state.page = 1;
    const startIdx = (state.page - 1) * state.pageSize;
    const endIdx = Math.min(startIdx + state.pageSize, totalRows);
    const pageRows = visible.slice(startIdx, endIdx);

    if (pageRangeEl) {
      pageRangeEl.textContent = `Mostrando ${startIdx + 1}–${endIdx} de ${totalRows} lançamento${totalRows === 1 ? '' : 's'}`;
    }
    if (pageInfoEl) {
      pageInfoEl.textContent = `Página ${state.page} de ${totalPages}`;
    }
    if (btnFirst) btnFirst.disabled = state.page <= 1;
    if (btnPrev) btnPrev.disabled = state.page <= 1;
    if (btnNext) btnNext.disabled = state.page >= totalPages;
    if (btnLast) btnLast.disabled = state.page >= totalPages;

    const arrowIn = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M12 19V5m0 0-5 5m5-5 5 5"/></svg>';
    const arrowOut = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M12 5v14m0 0 5-5m-5 5-5-5"/></svg>';

    if (tableBody) {
      tableBody.innerHTML = pageRows.map((row) => {
        const isIn = row.direction === 'in';
        const isNegBal = Number(row.balance || 0) < 0;
        return `
          <tr data-ex-row-idx="${row.row_idx}" tabindex="0">
            <td>
              <div class="ex-date-cell">
                <span class="ex-dir ${isIn ? 'is-in' : 'is-out'}" aria-hidden="true">${isIn ? arrowIn : arrowOut}</span>
                <span class="ex-date-text">${esc(row.date_label)}</span>
              </div>
            </td>
            <td>
              <p class="ex-desc-title">${esc(row.description)}</p>
              ${row.detail ? `<p class="ex-desc-sub">${esc(row.detail)}</p>` : ''}
            </td>
            <td><span class="ex-pill ${esc(row.pill_tone || '')}">${esc(row.module)}</span></td>
            <td class="is-r ${isIn ? 'ex-val-in' : 'ex-val-out'}">${esc(row.value_signed_fmt)}</td>
            <td class="is-r ex-bal ${isNegBal ? 'is-neg' : ''}">${esc(row.balance_fmt)}</td>
          </tr>
        `;
      }).join('');
    }

    if (mobileList) {
      mobileList.innerHTML = pageRows.map((row) => {
        const isIn = row.direction === 'in';
        const isNegBal = Number(row.balance || 0) < 0;
        return `
          <article class="ex-mcard" data-ex-row-idx="${row.row_idx}" tabindex="0">
            <div class="ex-mcard-top">
              <span class="ex-mcard-date">${esc(row.date_label)}</span>
              <span class="ex-pill ${esc(row.pill_tone || '')}">${esc(row.module)}</span>
            </div>
            <div>
              <p class="ex-desc-title">${esc(row.description)}</p>
              ${row.detail ? `<p class="ex-desc-sub">${esc(row.detail)}</p>` : ''}
            </div>
            <div class="ex-mcard-foot">
              <span class="${isIn ? 'ex-val-in' : 'ex-val-out'}">${esc(row.value_signed_fmt)}</span>
              <span class="ex-mcard-bal">Saldo: <strong class="${isNegBal ? 'is-neg' : ''}">${esc(row.balance_fmt)}</strong></span>
            </div>
          </article>
        `;
      }).join('');
    }

    const rowMap = new Map(pageRows.map((r) => [String(r.row_idx), r]));
    root.querySelectorAll('[data-ex-row-idx]').forEach((el) => {
      const open = () => openDetail(rowMap.get(el.dataset.exRowIdx));
      el.addEventListener('click', open);
      el.addEventListener('keydown', (e) => {
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault();
          open();
        }
      });
    });
  };

  // Chips Tudo / Entradas / Saídas
  root.querySelectorAll('[data-ex-dir-btn]').forEach((btn) => {
    btn.addEventListener('click', () => {
      state.dir = btn.dataset.exDirBtn || 'all';
      state.page = 1;
      root.querySelectorAll('[data-ex-dir-btn]').forEach((b) => {
        b.setAttribute('aria-pressed', String(b === btn));
      });
      render();
    });
  });

  if (searchInput) {
    searchInput.addEventListener('input', (e) => {
      state.search = e.target.value || '';
      state.page = 1;
      render();
    });
  }

  // Paginação
  if (pageSizeSelect) {
    pageSizeSelect.addEventListener('change', (e) => {
      const next = Number(e.target.value) || 10;
      state.pageSize = [10, 30, 50, 100].includes(next) ? next : 10;
      state.page = 1;
      try {
        window.sessionStorage.setItem('sf_extract_page_size', String(state.pageSize));
      } catch (_err) {
        // ignore
      }
      render();
    });
  }

  const goToPage = (nextPage) => {
    state.page = nextPage;
    render();
    const listSection = root.querySelector('[data-ex-list-section]');
    if (listSection) {
      listSection.scrollIntoView({ behavior: 'smooth', block: 'start' });
    }
  };

  if (btnFirst) btnFirst.addEventListener('click', () => goToPage(1));
  if (btnPrev) btnPrev.addEventListener('click', () => goToPage(Math.max(1, state.page - 1)));
  if (btnNext) btnNext.addEventListener('click', () => goToPage(state.page + 1));
  if (btnLast) btnLast.addEventListener('click', () => goToPage(999999));

  // Limpar filtros
  const handleClear = () => {
    if (state.dir !== 'all' || state.search.trim()) {
      state.dir = 'all';
      state.search = '';
      state.page = 1;
      if (searchInput) searchInput.value = '';
      root.querySelectorAll('[data-ex-dir-btn]').forEach((b) => {
        b.setAttribute('aria-pressed', String(b.dataset.exDirBtn === 'all'));
      });
      if (!serverFiltersActive) {
        render();
        return;
      }
    }
    window.location.href = clearServerUrl;
  };
  if (clearBtn) clearBtn.addEventListener('click', handleClear);
  if (emptyClearBtn) emptyClearBtn.addEventListener('click', handleClear);

  // Fechar modal de detalhe
  if (detailDialog) {
    root.querySelectorAll('[data-ex-dlg-close]').forEach((btn) => {
      btn.addEventListener('click', () => detailDialog.close());
    });
    detailDialog.addEventListener('click', (e) => {
      if (e.target === detailDialog) detailDialog.close();
    });
  }

  render();
})();
