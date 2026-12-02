(() => {
  'use strict';

  const root = document.querySelector('[data-rf-page]');
  if (!root) return;

  const pageType = root.dataset.rfPage;
  const TODAY = root.dataset.rfToday || new Date().toISOString().slice(0, 10);

  // =========================================================================
  // UTILITÁRIOS DE FORMATAÇÃO, MÁSCARA BANCÁRIA E CÁLCULO MCR (365/366)
  // =========================================================================
  const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (m) => ({
    '&': '&amp;',
    '<': '&lt;',
    '>': '&gt;',
    '"': '&quot;',
    "'": '&#39;'
  }[m]));

  const round2 = (v) => Math.round((Number(v || 0) + Number.EPSILON) * 100) / 100;

  const money = (v) => Number(v || 0).toLocaleString('pt-BR', { style: 'currency', currency: 'BRL' });

  const fmtDec = (v) => Number(v || 0).toLocaleString('pt-BR', {
    minimumFractionDigits: 2,
    maximumFractionDigits: 2
  });

  const pct = (v, d = 2) => `${Number(v || 0).toLocaleString('pt-BR', {
    minimumFractionDigits: d,
    maximumFractionDigits: d
  })}%`;

  const parseDec = (str) => {
    if (typeof str === 'number') return Number.isFinite(str) ? round2(str) : 0;
    const raw = String(str ?? '').trim().replace(/R\$/g, '').replace(/%/g, '').replace(/\s+/g, '');
    if (!raw) return 0;
    const clean = raw.includes(',') ? raw.replace(/\./g, '').replace(',', '.') : raw;
    const n = Number(clean);
    return Number.isFinite(n) ? round2(n) : 0;
  };

  // Máscara decimal bancária (direita para esquerda): 100 -> 1,00 | 100000 -> 1.000,00
  const digitsToDec = (raw) => {
    const digits = String(raw ?? '').replace(/\D/g, '').slice(0, 13);
    const num = Number(digits || '0') / 100;
    return { formatted: fmtDec(num), value: round2(num) };
  };

  function bindDecimalMask(el, onUpdate) {
    if (!el || el.dataset.rfMaskBound === '1') return;
    el.dataset.rfMaskBound = '1';
    el.addEventListener('input', () => {
      const { formatted, value } = digitsToDec(el.value);
      el.value = formatted;
      if (onUpdate) onUpdate(value, formatted);
    });
    el.addEventListener('focus', () => {
      requestAnimationFrame(() => {
        const len = el.value.length;
        try { el.setSelectionRange(len, len); } catch (_) { /* ignore */ }
      });
    });
  }

  const fmtDate = (iso) => {
    if (!iso || iso.length < 10) return '—';
    const [y, m, d] = iso.slice(0, 10).split('-');
    return `${d}/${m}/${y}`;
  };

  const isValidIsoDate = (iso) => {
    if (!iso || iso.length !== 10 || !/^\d{4}-\d{2}-\d{2}$/.test(iso)) return false;
    const y = Number(iso.slice(0, 4));
    return Number.isFinite(y) && y >= 1990 && y <= 2099;
  };

  const daysDiff = (a, b) => {
    const da = new Date(a + 'T12:00:00');
    const db = new Date(b + 'T12:00:00');
    return Math.round((da - db) / 86400000);
  };

  const addMonthsISO = (iso, months) => {
    const base = isValidIsoDate(iso) ? iso : TODAY;
    const d = new Date(base + 'T12:00:00');
    const origDay = d.getDate();
    d.setMonth(d.getMonth() + months);
    if (d.getDate() !== origDay) d.setDate(0);
    return d.toISOString().slice(0, 10);
  };

  const freqLabel = (f) => ({
    mensal: 'Mensal',
    trimestral: 'Trimestral',
    semestral: 'Semestral',
    anual: 'Anual',
    unica: 'Parcela única'
  }[f] || f);

  const freqStepMonths = (f) => ({
    mensal: 1,
    trimestral: 3,
    semestral: 6,
    anual: 12,
    unica: 12
  }[f] || 1);

  const amortLabel = (a) => ({
    sac: 'Tabela SAC',
    price: 'Tabela Price',
    bullet: 'Bullet (no final)',
    personalizado: 'Personalizado'
  }[a] || a);

  const isLeapYear = (y) => (y % 4 === 0 && y % 100 !== 0) || (y % 400 === 0);

  // Fração exata pro rata die MCR (ano civil 365/366, exclui dia inicial e inclui dia final)
  function mcrProRataFactor(startISO, endISO, rateAnnualPct) {
    if (!isValidIsoDate(startISO) || !isValidIsoDate(endISO) || endISO <= startISO) {
      return { days: 0, factor: 0 };
    }
    const r = Math.max(0, Number(rateAnnualPct) || 0) / 100;
    const start = new Date(startISO + 'T12:00:00');
    const end = new Date(endISO + 'T12:00:00');
    const totalDays = Math.max(0, Math.round((end - start) / 86400000));
    if (r <= 0 || totalDays <= 0) return { days: totalDays, factor: 0 };

    let yearFraction = 0;
    let cursor = new Date(start.getTime());
    while (cursor < end) {
      const y = cursor.getFullYear();
      const nextYearStart = new Date(Date.UTC(y + 1, 0, 1, 12, 0, 0));
      const segEnd = nextYearStart < end ? nextYearStart : end;
      const segDays = Math.round((segEnd - cursor) / 86400000);
      yearFraction += segDays / (isLeapYear(y) ? 366 : 365);
      cursor = segEnd;
    }
    return { days: totalDays, factor: Math.pow(1 + r, yearFraction) - 1 };
  }

  function detectGraceDates(baseDateISO, firstDueDateISO, frequency) {
    if (!isValidIsoDate(baseDateISO) || !isValidIsoDate(firstDueDateISO) || firstDueDateISO <= baseDateISO) return [];
    if (frequency === 'unica') return [];
    const step = freqStepMonths(frequency);
    // Exige ao menos meio período (mensal: 25d, trimestral: 45d, semestral: 90d, anual: 180d)
    // para não contar o próprio mês/ano da contratação como um período de carência.
    const minDays = Math.max(25, step * 15);
    const dates = [];
    let k = 1;
    while (k <= 60) {
      const candidate = addMonthsISO(firstDueDateISO, -k * step);
      if (candidate <= baseDateISO) break;
      if (daysDiff(candidate, baseDateISO) >= minDays) dates.unshift(candidate);
      k += 1;
    }
    return dates;
  }

  function formatDurationMonths(months) {
    const m = Math.max(0, Math.round(months || 0));
    if (m === 0) return 'Sem carência';
    if (m % 12 === 0) {
      const yrs = m / 12;
      return `${yrs} ano${yrs > 1 ? 's' : ''}`;
    }
    if (m > 12) {
      const yrs = Math.floor(m / 12);
      const rem = m % 12;
      return `${yrs} ano${yrs > 1 ? 's' : ''} e ${rem} m`;
    }
    return `${m} ${m === 1 ? 'mês' : 'meses'}`;
  }

  function computeTerms(baseDt, firstDueDate, frequency, installmentsCount) {
    const graceDates = detectGraceDates(baseDt, firstDueDate, frequency);
    const step = freqStepMonths(frequency);
    const capitalParcels = frequency === 'unica' ? 1 : Math.max(1, parseInt(installmentsCount, 10) || 1);
    const graceMonths = graceDates.length * step;
    const totalMonths = graceMonths + (capitalParcels * step);
    return {
      baseDt,
      graceDates,
      capitalParcels,
      graceMonths,
      totalMonths,
      graceLabel: graceMonths > 0 ? formatDurationMonths(graceMonths) : 'Sem carência',
      totalLabel: formatDurationMonths(totalMonths)
    };
  }

  function generateSchedule({
    principal,
    rateAnnual,
    frequency,
    count,
    firstDueDate,
    amortization,
    baseDate,
    interestDuringGrace = true,
    interestCalcMode = 'integral'
  }) {
    const P = Math.max(0, Number(principal) || 0);
    const n = frequency === 'unica' ? 1 : Math.max(1, Math.min(120, parseInt(count, 10) || 1));
    const step = freqStepMonths(frequency);
    const rAnnual = Math.max(0, Number(rateAnnual) || 0) / 100;
    const effectiveBase = isValidIsoDate(baseDate) ? baseDate : TODAY;
    const rows = [];

    if (P <= 0 || !isValidIsoDate(firstDueDate)) return rows;

    const graceDates = detectGraceDates(effectiveBase, firstDueDate, frequency);
    let cursorDate = effectiveBase;
    let lastInterestResetDate = effectiveBase;
    let balance = P;
    let seq = 0;

    if (graceDates.length > 0 && interestDuringGrace) {
      graceDates.forEach((gDate, gi) => {
        const { days, factor } = mcrProRataFactor(cursorDate, gDate, rateAnnual);
        const intr = round2(balance * factor);
        rows.push({
          number: ++seq,
          amortIndex: 0,
          isGrace: true,
          graceIndex: gi + 1,
          dueDate: gDate,
          days,
          principal: 0,
          interest: intr,
          amount: intr
        });
        cursorDate = gDate;
        lastInterestResetDate = gDate;
      });
    } else if (graceDates.length > 0 && !interestDuringGrace) {
      graceDates.forEach((gDate, gi) => {
        const { days } = mcrProRataFactor(cursorDate, gDate, rateAnnual);
        rows.push({
          number: ++seq,
          amortIndex: 0,
          isGrace: true,
          graceIndex: gi + 1,
          dueDate: gDate,
          days,
          principal: 0,
          interest: 0,
          amount: 0
        });
        cursorDate = gDate;
      });
      if (interestCalcMode === 'integral') {
        const lastGraceDate = graceDates[graceDates.length - 1];
        const { factor } = mcrProRataFactor(effectiveBase, lastGraceDate, rateAnnual);
        balance = round2(balance * (1 + factor));
        cursorDate = lastGraceDate;
      } else {
        cursorDate = effectiveBase;
      }
    }

    if (amortization === 'bullet' || frequency === 'unica') {
      const { days, factor } = mcrProRataFactor(cursorDate, firstDueDate, rateAnnual);
      const intr = round2(balance * factor);
      rows.push({
        number: ++seq,
        amortIndex: 1,
        isGrace: false,
        dueDate: firstDueDate,
        days,
        principal: round2(balance),
        interest: intr,
        amount: round2(balance + intr)
      });
      return rows;
    }

    const basePrincipal = balance / n;
    const rPeriodNominal = Math.pow(1 + rAnnual, step / 12) - 1;
    const pmtPrice = rPeriodNominal > 0
      ? balance * (rPeriodNominal / (1 - Math.pow(1 + rPeriodNominal, -n)))
      : balance / n;
    let rem = balance;

    for (let i = 0; i < n; i++) {
      const dueDate = addMonthsISO(firstDueDate, i * step);
      const { days, factor } = mcrProRataFactor(cursorDate, dueDate, rateAnnual);
      let prin = 0;
      let intr = 0;

      if (interestCalcMode === 'proporcional') {
        prin = i === n - 1 ? round2(rem) : round2(basePrincipal);
        const propBase = interestDuringGrace ? lastInterestResetDate : effectiveBase;
        const prop = mcrProRataFactor(propBase, dueDate, rateAnnual);
        intr = round2(prin * prop.factor);
        rows.push({
          number: ++seq,
          amortIndex: i + 1,
          isGrace: false,
          dueDate,
          days: prop.days,
          principal: prin,
          interest: intr,
          amount: round2(prin + intr)
        });
      } else if (amortization === 'price') {
        intr = round2(rem * factor);
        prin = i === n - 1 ? round2(rem) : round2(Math.max(0, pmtPrice - intr));
        rows.push({
          number: ++seq,
          amortIndex: i + 1,
          isGrace: false,
          dueDate,
          days,
          principal: prin,
          interest: intr,
          amount: round2(prin + intr)
        });
      } else {
        prin = i === n - 1 ? round2(rem) : round2(basePrincipal);
        intr = round2(rem * factor);
        rows.push({
          number: ++seq,
          amortIndex: i + 1,
          isGrace: false,
          dueDate,
          days,
          principal: prin,
          interest: intr,
          amount: round2(prin + intr)
        });
      }

      rem = Math.max(0, round2(rem - prin));
      cursorDate = dueDate;
    }

    return rows;
  }

  function safeParseJSON(str, fallback) {
    try {
      return str ? JSON.parse(str) : fallback;
    } catch (_) {
      return fallback;
    }
  }

  // Bloqueio de rolagem da página ao fundo quando qualquer modal/gaveta estiver aberta
  function syncBodyScrollLock() {
    const anyOpen = Array.from(document.querySelectorAll('.rf-modal-backdrop, .rf-dw')).some((el) => !el.hidden);
    document.body.style.overflow = anyOpen ? 'hidden' : '';
  }

  // Cache local de referências por data (Plano Safra + índices BCB/SGS)
  const refsCache = new Map();
  const initialRefs = safeParseJSON(root.dataset.rfRefs, null);
  if (initialRefs && initialRefs.contract_date) {
    refsCache.set(initialRefs.contract_date, initialRefs);
  }

  async function fetchReferencesForDate(isoDate) {
    if (!isValidIsoDate(isoDate)) return initialRefs;
    if (refsCache.has(isoDate)) return refsCache.get(isoDate);
    try {
      const resp = await fetch(`/gestao-financeira/financiamentos/api/referencias?data=${encodeURIComponent(isoDate)}`, {
        headers: { Accept: 'application/json' },
        credentials: 'same-origin'
      });
      if (!resp.ok) return initialRefs;
      const data = await resp.json();
      if (data && data.indexes) {
        refsCache.set(isoDate, data);
        return data;
      }
    } catch (_) {
      /* fallback para bundle inicial */
    }
    return initialRefs;
  }

  function findIndexMeta(bundle, indexerId) {
    const list = (bundle && Array.isArray(bundle.indexes)) ? bundle.indexes : [];
    const fallback = { id: 'Prefixada', short: 'Prefixada', rate_annual: 0, label: 'Prefixada (taxa fixa)', sgs: null, source: 'Taxa fixa contratada', ref_year: Number(TODAY.slice(0, 4)) };
    if (!list.length) return fallback;
    if (!indexerId) return list[0];
    const norm = String(indexerId).toUpperCase();
    return list.find((x) => x.id.toUpperCase() === norm || norm.startsWith(x.id.toUpperCase())) || list[0];
  }

  function effectiveAnnualRate(contractRate, indexerId, bundle) {
    const idx = findIndexMeta(bundle, indexerId);
    const rContract = Math.max(0, Number(contractRate) || 0) / 100;
    const rIndex = Math.max(0, Number(idx.rate_annual) || 0) / 100;
    if (rIndex <= 0) return round2(rContract * 100);
    return round2((((1 + rIndex) * (1 + rContract)) - 1) * 100);
  }

  // Garante limite de 4 dígitos no ano em todos os campos de data
  document.querySelectorAll('input[type="date"]').forEach((d) => {
    if (!d.min) d.min = '1990-01-01';
    if (!d.max) d.max = '2099-12-31';
  });

  // =========================================================================
  // MODO 1: VISÃO GERAL (SIMULADOR COMPLETO + MODAL DE PARCELAS)
  // =========================================================================
  if (pageType === 'overview') {
    const simBackdrop = document.getElementById('rf-sim-backdrop');
    const simBody = document.getElementById('rf-sim-body');
    const simToWizardBtn = document.getElementById('rf-sim-to-wizard');
    const schedBackdrop = document.getElementById('rf-sim-sched-backdrop');
    const schedTitle = document.getElementById('rf-sim-sched-title');
    const schedSub = document.getElementById('rf-sim-sched-sub');
    const schedBody = document.getElementById('rf-sim-sched-body');

    let simRefs = initialRefs;
    let simReqSeq = 0;
    let lastSimSnapshot = null;

    const closeSim = () => {
      if (simBackdrop) simBackdrop.hidden = true;
      if (schedBackdrop) schedBackdrop.hidden = true;
      syncBodyScrollLock();
    };
    const closeSimSched = () => {
      if (schedBackdrop) schedBackdrop.hidden = true;
      syncBodyScrollLock();
    };

    document.querySelectorAll('[data-rf-sim-close]').forEach((b) => b.addEventListener('click', closeSim));
    document.querySelectorAll('[data-rf-sim-sched-close]').forEach((b) => b.addEventListener('click', closeSimSched));
    if (simBackdrop) {
      simBackdrop.addEventListener('click', (e) => { if (e.target === simBackdrop) closeSim(); });
    }
    if (schedBackdrop) {
      schedBackdrop.addEventListener('click', (e) => { if (e.target === schedBackdrop) closeSimSched(); });
    }
    document.addEventListener('keydown', (e) => {
      if (e.key !== 'Escape') return;
      if (schedBackdrop && !schedBackdrop.hidden) { closeSimSched(); return; }
      if (simBackdrop && !simBackdrop.hidden) closeSim();
    });

    const openSimScheduleModal = () => {
      if (!lastSimSnapshot || !schedBackdrop || !schedBody) return;
      const { rows, capitalParcels, graceLabel, totalLabel, totalInterest, totalPaid, effRate, idxMeta, cfg } = lastSimSnapshot;
      if (schedTitle) {
        schedTitle.textContent = `Parcelas simuladas (${capitalParcels} parcela${capitalParcels > 1 ? 's' : ''})`;
      }
      if (schedSub) {
        schedSub.textContent = `${money(cfg.principal)} · ${pct(effRate, 2)} a.a.${idxMeta.rate_annual > 0 ? ` (${idxMeta.short} + contrato)` : ''} · Carência: ${graceLabel} · Prazo total: ${totalLabel}`;
      }
      schedBody.innerHTML = `
        <div class="rf-schedule-head">
          <strong style="font-size:14px;color:var(--sf-ink);">Detalhamento por vencimento</strong>
          <span class="sf-tabular rf-schedule-totals">Juros estimados: <strong>${money(totalInterest)}</strong> · Total: <strong>${money(totalPaid)}</strong></span>
        </div>
        <div class="rf-schedule-shell" role="table" aria-label="Parcelas simuladas">
          <div class="rf-sched-grid rf-sched-cols" role="row">
            <span role="columnheader">Parcela</span>
            <span role="columnheader">Vencimento</span>
            <span role="columnheader">Valor financiado</span>
            <span role="columnheader">Juros</span>
            <span role="columnheader" class="text-right">Total a pagar</span>
          </div>
          <div class="rf-sched-body" role="rowgroup">
            ${rows.map((row) => `
              <div class="rf-sched-grid rf-sched-row ${row.isGrace ? 'is-grace' : ''}" role="row">
                <span role="cell" class="sf-tabular whitespace-nowrap">
                  ${row.isGrace
                    ? `<span class="pd-chip is-muted">${row.amount > 0 ? 'Carência · só juros' : 'Carência · sem cobrança'}</span>`
                    : `<strong style="font-weight:600;">Parcela ${row.amortIndex || row.number}/${capitalParcels}</strong>`}
                </span>
                <span role="cell" class="sf-tabular whitespace-nowrap">${fmtDate(row.dueDate)}</span>
                <span role="cell" class="sf-tabular ${row.principal > 0 ? '' : 'rf-muted'}">${row.principal > 0 ? money(row.principal) : '—'}</span>
                <span role="cell" class="sf-tabular rf-muted">${money(row.interest)}</span>
                <span role="cell" class="sf-tabular text-right whitespace-nowrap rf-bold ${row.amount === 0 ? 'rf-muted' : ''}">${money(row.amount)}</span>
              </div>
            `).join('')}
          </div>
        </div>
      `;
      schedBackdrop.hidden = false;
      syncBodyScrollLock();
    };

    const renderSimResult = (cfg) => {
      const idxMeta = findIndexMeta(simRefs, cfg.indexer);
      const effRate = effectiveAnnualRate(cfg.rate, cfg.indexer, simRefs);
      const terms = computeTerms(cfg.baseDate, cfg.firstDue, cfg.freq, cfg.count);
      const rows = generateSchedule({
        principal: cfg.principal,
        rateAnnual: effRate,
        frequency: cfg.freq,
        count: terms.capitalParcels,
        firstDueDate: cfg.firstDue,
        amortization: cfg.amort,
        baseDate: cfg.baseDate,
        interestDuringGrace: cfg.interestDuringGrace,
        interestCalcMode: cfg.interestCalcMode
      });
      const graceRows = rows.filter((r) => r.isGrace && r.amount > 0);
      const capRows = rows.filter((r) => !r.isGrace);
      const totalPaid = rows.reduce((s, x) => s + x.amount, 0);
      const totalInterest = rows.reduce((s, x) => s + x.interest, 0);
      const prinPct = totalPaid > 0 ? Math.max(5, Math.min(100, Math.round((cfg.principal / totalPaid) * 100))) : 100;
      const intrPct = 100 - prinPct;

      lastSimSnapshot = {
        rows,
        capitalParcels: terms.capitalParcels,
        graceLabel: terms.graceLabel,
        totalLabel: terms.totalLabel,
        totalInterest,
        totalPaid,
        effRate,
        idxMeta,
        cfg
      };

      const firstCapVal = capRows[0] ? money(capRows[0].amount) : '—';
      const firstCapSub = capRows[0]
        ? `${fmtDate(capRows[0].dueDate)}${capRows.length > 1 ? ` · última ${money(capRows[capRows.length - 1].amount)}` : ''}`
        : '—';
      const totalPaidStr = money(totalPaid);
      const totalInterestSub = `${money(totalInterest)} em juros (${intrPct}%)`;
      const graceChipText = graceRows.length
        ? `1º juros na carência (${fmtDate(graceRows[0].dueDate)}): ${money(graceRows[0].amount)}`
        : '';
      const effChipText = idxMeta.rate_annual > 0
        ? `Taxa efetiva: ${pct(effRate, 2)} a.a. (${idxMeta.short} ${pct(idxMeta.rate_annual, 2)} + contrato)`
        : '';

      return `
        <div class="rf-sim-summary">
          <div class="rf-grid-2 rf-sim-kpis">
            <div class="rf-sim-kpi-card">
              <span class="pd-eyebrow">1ª parcela de capital</span>
              <strong class="sf-tabular rf-sim-kpi-val is-brand" title="${esc(firstCapVal)}">${esc(firstCapVal)}</strong>
              <span class="rf-sim-kpi-sub" title="${esc(firstCapSub)}">${esc(firstCapSub)}</span>
            </div>
            <div class="rf-sim-kpi-card">
              <span class="pd-eyebrow">Total pago ao banco</span>
              <strong class="sf-tabular rf-sim-kpi-val" title="${esc(totalPaidStr)}">${esc(totalPaidStr)}</strong>
              <span class="rf-sim-kpi-sub" title="${esc(totalInterestSub)}">${esc(totalInterestSub)}</span>
            </div>
          </div>

          <div class="rf-sim-bar-wrap">
            <div class="rf-bar rf-bar-xs">
              <div class="rf-bar-seg is-paid" style="width:${prinPct}%;"></div>
              <div class="rf-bar-seg is-open" style="width:${intrPct}%;"></div>
            </div>
            <div class="rf-sim-bar-labels">
              <span>Capital financiado (${prinPct}%)</span>
              <span>Juros estimados (${intrPct}%)</span>
            </div>
          </div>

          <div class="rf-sim-terms">
            <div>
              <span>Parcelas</span>
              <strong class="sf-tabular">${terms.capitalParcels}x (${esc(freqLabel(cfg.freq))})</strong>
            </div>
            <div>
              <span>Carência</span>
              <strong class="sf-tabular">${esc(terms.graceLabel)}</strong>
            </div>
            <div>
              <span>Prazo total</span>
              <strong class="sf-tabular rf-brand-dark">${esc(terms.totalLabel)}</strong>
            </div>
          </div>

          ${(graceChipText || effChipText) ? `
            <div class="rf-sim-chips">
              ${graceChipText ? `<span class="pd-chip is-muted rf-sim-chip" title="${esc(graceChipText)}">${esc(graceChipText)}</span>` : ''}
              ${effChipText ? `<span class="pd-chip is-ok rf-sim-chip" title="${esc(effChipText)}">${esc(effChipText)}</span>` : ''}
            </div>
          ` : ''}

          <div class="rf-sim-foot-link">
            <button type="button" class="rf-sim-text-btn" id="rf-sim-open-sched">
              Ver listagem de parcelas (${rows.length}) →
            </button>
          </div>
        </div>
      `;
    };

    const readSimCfg = () => ({
      principal: parseDec(document.getElementById('rf-sim-p')?.value),
      baseDate: document.getElementById('rf-sim-base')?.value || TODAY,
      firstDue: document.getElementById('rf-sim-first')?.value || addMonthsISO(TODAY, 36),
      indexer: document.getElementById('rf-sim-idx')?.value || 'Prefixada',
      rate: parseDec(document.getElementById('rf-sim-r')?.value),
      freq: document.getElementById('rf-sim-f')?.value || 'anual',
      count: Number(document.getElementById('rf-sim-n')?.value) || 1,
      amort: document.getElementById('rf-sim-a')?.value || 'sac',
      interestDuringGrace: Boolean(document.getElementById('rf-sim-grace')?.checked),
      interestCalcMode: document.getElementById('rf-sim-mode')?.value || 'integral'
    });

    const openSimulatorModal = () => {
      if (!simBackdrop || !simBody) return;
      const defaultFirst = addMonthsISO(TODAY, 36);
      const initCfg = {
        principal: 300000,
        baseDate: TODAY,
        firstDue: defaultFirst,
        indexer: 'Prefixada',
        rate: 8.0,
        freq: 'anual',
        count: 6,
        amort: 'sac',
        interestDuringGrace: true,
        interestCalcMode: 'integral'
      };
      const idxList = (simRefs && Array.isArray(simRefs.indexes)) ? simRefs.indexes : [];

      simBody.innerHTML = `
        <div class="rf-sim-split">
          <div class="rf-sim-form">
            <div class="rf-grid-2">
              <label class="rf-field">
                <span class="rf-label">Valor financiado</span>
                <span class="rf-affix"><span>R$</span><input id="rf-sim-p" type="text" inputmode="numeric" data-rf-mask="decimal" value="${fmtDec(initCfg.principal)}" class="sf-tabular" autocomplete="off"></span>
              </label>
              <label class="rf-field">
                <span class="rf-label">Data da contratação</span>
                <input id="rf-sim-base" type="date" min="1990-01-01" max="2099-12-31" value="${initCfg.baseDate}" class="rf-input">
              </label>
            </div>
            <div class="rf-grid-2">
              <label class="rf-field">
                <span class="rf-label">Taxa de juros do contrato</span>
                <span class="rf-affix is-end"><input id="rf-sim-r" type="text" inputmode="numeric" data-rf-mask="decimal" value="${fmtDec(initCfg.rate)}" class="sf-tabular" autocomplete="off"><span>% a.a.</span></span>
              </label>
              <label class="rf-field">
                <span class="rf-label">Indexador</span>
                <select id="rf-sim-idx" class="rf-select">
                  ${idxList.map((ix) => `<option value="${esc(ix.id)}" ${ix.id === initCfg.indexer ? 'selected' : ''}>${esc(ix.label)}</option>`).join('')}
                </select>
              </label>
            </div>
            <div class="rf-grid-3">
              <label class="rf-field">
                <span class="rf-label">Periodicidade</span>
                <select id="rf-sim-f" class="rf-select">
                  <option value="mensal">Mensal</option>
                  <option value="trimestral">Trimestral</option>
                  <option value="semestral">Semestral</option>
                  <option value="anual" selected>Anual</option>
                  <option value="unica">Única</option>
                </select>
              </label>
              <label class="rf-field">
                <span class="rf-label">Parcelas</span>
                <span class="rf-affix is-end"><input id="rf-sim-n" type="number" inputmode="numeric" min="1" max="120" value="${initCfg.count}" class="sf-tabular"><span>x</span></span>
              </label>
              <label class="rf-field">
                <span class="rf-label">1º vencimento</span>
                <input id="rf-sim-first" type="date" min="1990-01-01" max="2099-12-31" value="${initCfg.firstDue}" class="rf-input">
              </label>
            </div>
            <label class="rf-sw-row is-compact">
              <span class="rf-sw-text">
                <strong>Pagar juros durante a carência</strong>
              </span>
              <input id="rf-sim-grace" type="checkbox" role="switch" class="rf-sw-input" checked>
              <span class="rf-sw-track" aria-hidden="true"></span>
            </label>
            <div class="rf-grid-2">
              <label class="rf-field">
                <span class="rf-label">Cobrança dos juros</span>
                <select id="rf-sim-mode" class="rf-select">
                  <option value="integral" selected>Sobre tudo que falta pagar</option>
                  <option value="proporcional">Proporcional à parcela</option>
                </select>
              </label>
              <label class="rf-field">
                <span class="rf-label">Tipo de cálculo</span>
                <select id="rf-sim-a" class="rf-select">
                  <option value="sac" selected>SAC (parcelas diminuem)</option>
                  <option value="price">Tabela Price (fixas)</option>
                  <option value="bullet">Tudo no final (Bullet)</option>
                </select>
              </label>
            </div>
          </div>
          <div id="rf-sim-out" style="min-width:0;">${renderSimResult(initCfg)}</div>
        </div>
      `;

      const bindScheduleLink = () => {
        const btn = document.getElementById('rf-sim-open-sched');
        if (btn) btn.addEventListener('click', openSimScheduleModal);
      };

      const updateSimOutput = () => {
        const cfg = readSimCfg();
        const nEl = document.getElementById('rf-sim-n');
        if (nEl) {
          if (cfg.freq === 'unica') {
            nEl.value = '1';
            nEl.disabled = true;
          } else {
            nEl.disabled = false;
          }
        }
        const outEl = document.getElementById('rf-sim-out');
        if (outEl) {
          outEl.innerHTML = renderSimResult(cfg);
          bindScheduleLink();
        }
      };

      let lastSyncedBase = initCfg.baseDate;
      const syncSimIndexesForDate = async () => {
        const baseVal = document.getElementById('rf-sim-base')?.value || '';
        if (!isValidIsoDate(baseVal) || baseVal === lastSyncedBase) {
          updateSimOutput();
          return;
        }
        lastSyncedBase = baseVal;
        const seq = ++simReqSeq;
        const bundle = await fetchReferencesForDate(baseVal);
        if (seq !== simReqSeq || !bundle || !Array.isArray(bundle.indexes)) return;
        simRefs = bundle;
        const idxSel = document.getElementById('rf-sim-idx');
        if (idxSel) {
          const cur = idxSel.value;
          idxSel.innerHTML = bundle.indexes
            .map((ix) => `<option value="${esc(ix.id)}" ${cur === ix.id ? 'selected' : ''}>${esc(ix.label)}</option>`)
            .join('');
        }
        updateSimOutput();
      };

      bindScheduleLink();
      bindDecimalMask(document.getElementById('rf-sim-p'), updateSimOutput);
      bindDecimalMask(document.getElementById('rf-sim-r'), updateSimOutput);
      const simBaseEl = document.getElementById('rf-sim-base');
      if (simBaseEl) {
        simBaseEl.addEventListener('input', syncSimIndexesForDate);
        simBaseEl.addEventListener('change', syncSimIndexesForDate);
      }
      ['rf-sim-first', 'rf-sim-idx', 'rf-sim-f', 'rf-sim-n', 'rf-sim-grace', 'rf-sim-mode', 'rf-sim-a'].forEach((id) => {
        const el = document.getElementById(id);
        if (!el) return;
        el.addEventListener('input', updateSimOutput);
        el.addEventListener('change', updateSimOutput);
      });

      simBackdrop.hidden = false;
      syncBodyScrollLock();
    };

    document.querySelectorAll('[data-rf-open-simulator]').forEach((btn) => {
      btn.addEventListener('click', openSimulatorModal);
    });

    if (simToWizardBtn) {
      simToWizardBtn.addEventListener('click', () => {
        const cfg = readSimCfg();
        const params = new URLSearchParams({
          sim_principal: String(cfg.principal || 300000),
          sim_base: cfg.baseDate,
          sim_first: cfg.firstDue,
          sim_indexer: cfg.indexer,
          sim_rate: String(cfg.rate),
          sim_freq: cfg.freq,
          sim_count: String(cfg.count),
          sim_amort: cfg.amort,
          sim_grace: cfg.interestDuringGrace ? '1' : '0',
          sim_mode: cfg.interestCalcMode
        });
        window.location.href = `/gestao-financeira/financiamentos/novo?${params.toString()}`;
      });
    }
    return;
  }

  // =========================================================================
  // MODO 2: WIZARD 4 PASSOS (/gestao-financeira/financiamentos/novo)
  // =========================================================================
  if (pageType === 'wizard') {
    const form = document.getElementById('rf-wizard-form');
    if (!form) return;

    const banks = safeParseJSON(root.dataset.rfBanks, []);
    let accounts = safeParseJSON(root.dataset.rfAccounts, []);
    let refsBundle = initialRefs || { plano_safra: { cycle: '2026/27', presets: [] }, indexes: [] };
    const prefill = safeParseJSON(root.dataset.rfPrefill, {});
    const presets = () => (refsBundle.plano_safra && Array.isArray(refsBundle.plano_safra.presets)) ? refsBundle.plano_safra.presets : [];

    const firstPreset = presets()[0] || {
      key: 'pronamp_custeio',
      name: 'PRONAMP Custeio',
      tag: 'Plano Safra · Controlado',
      purpose: 'Custeio',
      instrument: 'CCR — Cédula de Crédito Rural',
      resource_origin: 'Controlados (Plano Safra)',
      rate_annual: 10.0,
      default_frequency: 'anual',
      default_amortization: 'bullet',
      default_installments: 1,
      default_grace_months: 12
    };

    const initDate = isValidIsoDate(prefill.contract_date) ? prefill.contract_date : TODAY;
    const initCycle = (refsBundle.plano_safra && refsBundle.plano_safra.cycle) || '2026/27';

    const w = {
      step: 1,
      presetKey: prefill.has_sim ? 'outro' : firstPreset.key,
      lineName: prefill.has_sim ? 'Personalizado / Outro' : firstPreset.name,
      title: prefill.has_sim ? '' : `${firstPreset.name} Safra ${initCycle}`,
      titleIsAuto: !prefill.has_sim,
      purpose: prefill.has_sim ? 'Investimento' : firstPreset.purpose,
      instrument: firstPreset.instrument,
      resourceOrigin: firstPreset.resource_origin || 'Controlados (Plano Safra)',
      contractNumber: '',
      contractBankCode: (banks[0] && banks[0].code) || '001',
      accountId: accounts[0] ? accounts[0].id : '',
      seasonLabel: prefill.active_season_name || `Safra ${initCycle}`,
      contractDate: initDate,
      principal: prefill.has_sim && prefill.principal > 0 ? prefill.principal : 0,
      rateAnnual: prefill.has_sim && prefill.rate_annual !== null && prefill.rate_annual !== undefined
        ? Number(prefill.rate_annual)
        : Number(firstPreset.rate_annual || 0),
      indexer: prefill.has_sim ? (prefill.indexer || 'Prefixada') : 'Prefixada',
      releaseStatus: 'liberado',
      releaseDate: initDate,
      tranche1Pct: 60,
      tranche2Date: addMonthsISO(initDate, 2),
      feeProagro: 0,
      feeIof: 0,
      feeTac: 0,
      feeMode: 'separate',
      frequency: prefill.has_sim ? (prefill.frequency || 'anual') : firstPreset.default_frequency,
      installmentsCount: prefill.has_sim ? (prefill.installments_count || 1) : firstPreset.default_installments,
      firstDueDate: prefill.has_sim && isValidIsoDate(prefill.first_due_date)
        ? prefill.first_due_date
        : addMonthsISO(initDate, Math.max(freqStepMonths(firstPreset.default_frequency), firstPreset.default_grace_months || 12)),
      amortization: prefill.has_sim ? (prefill.amortization || 'sac') : firstPreset.default_amortization,
      interestDuringGrace: prefill.has_sim ? Boolean(prefill.interest_during_grace) : true,
      interestCalcMode: prefill.has_sim ? (prefill.interest_calc_mode || 'integral') : 'integral',
      customSchedule: null,
      guaranteeType: 'Penhor Agrícola (Safra Futura)',
      insuranceInfo: '',
      guaranteeDetail: '',
      files: []
    };

    const getBankMeta = (code) => banks.find((b) => b.code === code) || banks[0] || { code: '001', name: 'Banco do Brasil' };
    const getAccount = (id) => accounts.find((a) => String(a.id) === String(id)) || null;

    const getBaseDate = () => (w.releaseStatus !== 'aguardando' ? (w.releaseDate || w.contractDate) : w.contractDate);

    const getSchedule = () => {
      if (w.amortization === 'personalizado' && Array.isArray(w.customSchedule) && w.customSchedule.length) {
        return w.customSchedule;
      }
      const eff = effectiveAnnualRate(w.rateAnnual, w.indexer, refsBundle);
      return generateSchedule({
        principal: w.principal,
        rateAnnual: eff,
        frequency: w.frequency,
        count: w.installmentsCount,
        firstDueDate: w.firstDueDate,
        amortization: w.amortization,
        baseDate: getBaseDate(),
        interestDuringGrace: w.interestDuringGrace,
        interestCalcMode: w.interestCalcMode
      });
    };

    // Elementos do formulário
    const errorBox = document.getElementById('rf-wizard-error');
    const showError = (msg) => {
      if (!errorBox) return;
      errorBox.textContent = msg;
      errorBox.hidden = !msg;
      if (msg) errorBox.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
    };

    const syncHiddenInputs = () => {
      const setVal = (id, v) => { const el = document.getElementById(id); if (el) el.value = v; };
      setVal('rf-h-line-key', w.presetKey);
      setVal('rf-h-line-name', w.lineName);
      setVal('rf-h-purpose', w.purpose);
      setVal('rf-h-release-status', w.releaseStatus);
      setVal('rf-h-fee-mode', w.feeMode);
      setVal('rf-h-frequency', w.frequency);
      setVal('rf-h-interest-grace', w.interestDuringGrace ? '1' : '0');
      setVal('rf-h-interest-mode', w.interestCalcMode);
      if (w.amortization === 'personalizado' && Array.isArray(w.customSchedule)) {
        setVal('rf-h-custom-json', JSON.stringify(w.customSchedule.map((r) => ({
          due_date: r.dueDate,
          principal: r.principal,
          interest: r.interest,
          amount: r.amount,
          is_grace: Boolean(r.isGrace)
        }))));
      } else {
        setVal('rf-h-custom-json', '');
      }
      const relInput = document.getElementById('rf-release-date');
      if (relInput && w.releaseDate) relInput.value = w.releaseDate;
    };

    // Renderizar pills do Plano Safra
    const renderPresets = () => {
      const box = document.querySelector('[data-rf-presets]');
      if (!box) return;
      const cycleEl = document.querySelector('[data-rf-ps-cycle]');
      const metaEl = document.querySelector('[data-rf-ps-meta]');
      const ps = refsBundle.plano_safra || { cycle: '2026/27', presets: [] };
      if (cycleEl) cycleEl.textContent = ps.cycle || '2026/27';

      const list = ps.presets || [];
      const activePreset = list.find((p) => p.key === w.presetKey);
      if (metaEl) {
        metaEl.textContent = activePreset
          ? `${activePreset.tag} · ${pct(activePreset.rate_annual, 2)} a.a. · ${freqLabel(activePreset.default_frequency)}`
          : 'Preenchimento manual livre';
      }

      box.innerHTML = list.map((p) => `
        <button type="button" class="rf-qpill" data-rf-preset="${esc(p.key)}" aria-pressed="${w.presetKey === p.key ? 'true' : 'false'}" title="${esc(p.hint || p.name)}">
          ${esc(p.short)}
        </button>
      `).join('') + `
        <button type="button" class="rf-qpill" data-rf-preset="outro" aria-pressed="${w.presetKey === 'outro' ? 'true' : 'false'}">
          Outro
        </button>
      `;

      box.querySelectorAll('[data-rf-preset]').forEach((btn) => {
        btn.addEventListener('click', () => {
          const key = btn.dataset.rfPreset;
          if (key === 'outro') {
            w.presetKey = 'outro';
            w.lineName = 'Personalizado / Outro';
            if (w.titleIsAuto) {
              w.title = '';
              const titleEl = form.querySelector('[data-rf-field="title"]');
              if (titleEl) titleEl.value = '';
            }
            renderPresets();
            refreshAllUI();
            return;
          }
          const p = presets().find((x) => x.key === key);
          if (!p) return;
          w.presetKey = p.key;
          w.lineName = p.name;
          const cyc = (refsBundle.plano_safra && refsBundle.plano_safra.cycle) || initCycle;
          if (w.titleIsAuto || !w.title.trim()) {
            w.title = `${p.name} Safra ${cyc}`;
            w.titleIsAuto = true;
            const titleEl = form.querySelector('[data-rf-field="title"]');
            if (titleEl) titleEl.value = w.title;
          }
          w.purpose = p.purpose;
          w.instrument = p.instrument;
          w.resourceOrigin = p.resource_origin || 'Controlados (Plano Safra)';
          w.rateAnnual = Number(p.rate_annual || 0);
          w.indexer = 'Prefixada';
          w.amortization = p.default_amortization;
          w.frequency = p.default_frequency;
          w.installmentsCount = Number(p.default_installments || 1);
          w.firstDueDate = addMonthsISO(w.contractDate || TODAY, Math.max(freqStepMonths(p.default_frequency), Number(p.default_grace_months || 12)));
          w.customSchedule = null;
          syncFieldsFromState();
          renderPresets();
          refreshAllUI();
        });
      });
    };

    // Renderizar selects de indexador (Passo 1 + Passo 3 espelho)
    const renderIndexSelects = () => {
      const list = Array.isArray(refsBundle.indexes) ? refsBundle.indexes : [];
      const opts = list.map((ix) => `<option value="${esc(ix.id)}" ${w.indexer === ix.id ? 'selected' : ''}>${esc(ix.label)}</option>`).join('');
      const sel1 = document.getElementById('rf-indexer-select');
      const sel3 = document.getElementById('rf-step3-indexer-mirror');
      if (sel1) sel1.innerHTML = opts;
      if (sel3) sel3.innerHTML = opts;

      const idxMeta = findIndexMeta(refsBundle, w.indexer);
      const eff = effectiveAnnualRate(w.rateAnnual, w.indexer, refsBundle);
      const rateLbl = document.querySelector('[data-rf-rate-label]');
      if (rateLbl) {
        rateLbl.textContent = idxMeta.rate_annual > 0 ? 'Juros adicionais do contrato' : 'Taxa de juros';
      }
      const hintText = idxMeta.rate_annual > 0
        ? `<span>Índice atualizado${idxMeta.sgs ? ` (${esc(idxMeta.sgs)})` : ''}: <strong class="rf-ink">${esc(idxMeta.short)} ${pct(idxMeta.rate_annual, 2)} a.a.</strong> · ${esc(idxMeta.source || '')}</span><span class="sf-tabular">Taxa efetiva estimada: <strong class="rf-brand-dark">${pct(eff, 2)} a.a.</strong></span>`
        : '';
      ['rf-step1-index-hint', 'rf-step3-index-hint'].forEach((id) => {
        const el = document.getElementById(id);
        if (!el) return;
        el.innerHTML = hintText;
        el.hidden = !hintText;
      });
    };

    // Renderizar select de contas vinculadas no SiSFarm
    const renderAccountsSelect = () => {
      const sel = document.getElementById('rf-account-select');
      const emptyBtn = document.getElementById('rf-empty-account-btn');
      const inlineBtn = document.getElementById('rf-inline-add-account');
      if (!sel) return;
      if (!accounts.length) {
        sel.hidden = true;
        if (emptyBtn) emptyBtn.hidden = false;
        if (inlineBtn) inlineBtn.hidden = true;
        w.accountId = '';
        return;
      }
      sel.hidden = false;
      if (emptyBtn) emptyBtn.hidden = true;
      if (inlineBtn) inlineBtn.hidden = false;
      if (!accounts.some((a) => String(a.id) === String(w.accountId))) {
        w.accountId = accounts[0].id;
      }
      sel.innerHTML = accounts.map((a) => `
        <option value="${a.id}" ${String(a.id) === String(w.accountId) ? 'selected' : ''}>${esc(a.name)} — ${esc(a.bank)}</option>
      `).join('') + `<option value="__nova__">+ Cadastrar outra conta…</option>`;
    };

    const syncFieldsFromState = () => {
      const setF = (name, val) => {
        const el = form.querySelector(`[data-rf-field="${name}"]`);
        if (el) el.value = val;
      };
      setF('title', w.title);
      setF('contract_date', w.contractDate);
      setF('principal', fmtDec(w.principal));
      setF('rate_annual', fmtDec(w.rateAnnual));
      setF('contract_bank_code', w.contractBankCode);
      setF('instrument', w.instrument);
      setF('resource_origin', w.resourceOrigin);
      setF('release_date', w.releaseDate);
      setF('release_date_tranche', w.releaseDate);
      setF('tranche1_pct', String(w.tranche1Pct));
      setF('tranche2_date', w.tranche2Date);
      setF('fee_proagro', fmtDec(w.feeProagro));
      setF('fee_iof', fmtDec(w.feeIof));
      setF('fee_tac', fmtDec(w.feeTac));
      setF('installments_count', String(w.installmentsCount));
      setF('first_due_date', w.firstDueDate);
      setF('amortization', w.amortization);
      setF('guarantee_type', w.guaranteeType);

      const graceSw = document.getElementById('rf-grace-switch');
      if (graceSw) graceSw.checked = Boolean(w.interestDuringGrace);

      // Botões segmentados
      form.querySelectorAll('[data-rf-seg]').forEach((btn) => {
        const [k, v] = btn.dataset.rfSeg.split(':');
        const map = {
          purpose: w.purpose,
          release_status: w.releaseStatus,
          frequency: w.frequency,
          interest_calc_mode: w.interestCalcMode
        };
        btn.setAttribute('aria-pressed', map[k] === v ? 'true' : 'false');
      });

      // Switches de encargos
      form.querySelectorAll('[data-rf-fee-switch]').forEach((sw) => {
        sw.checked = sw.dataset.rfFeeSwitch === w.feeMode;
      });

      // Min das datas de crédito >= data de contratação
      ['rf-release-date', 'rf-tranche1-date', 'rf-tranche2-date'].forEach((id) => {
        const el = document.getElementById(id);
        if (el && isValidIsoDate(w.contractDate)) el.min = w.contractDate;
      });
      const minHint = document.querySelector('[data-rf-release-min-hint]');
      if (minHint) minHint.textContent = isValidIsoDate(w.contractDate) ? `A partir de ${fmtDate(w.contractDate)}` : '';

      renderIndexSelects();
    };

    const renderStep2Visibility = () => {
      const relLib = document.getElementById('rf-rel-liberado');
      const relTr = document.getElementById('rf-rel-tranches');
      const relAg = document.getElementById('rf-rel-aguardando');
      if (relLib) relLib.hidden = w.releaseStatus !== 'liberado';
      if (relTr) relTr.hidden = w.releaseStatus !== 'tranches';
      if (relAg) relAg.hidden = w.releaseStatus !== 'aguardando';

      const acc = getAccount(w.accountId);
      const accNameEl = document.querySelector('[data-rf-step2-account-name]');
      if (accNameEl) accNameEl.textContent = acc ? acc.name : 'vinculada';

      const totalFees = round2((Number(w.feeProagro) || 0) + (Number(w.feeIof) || 0) + (Number(w.feeTac) || 0));
      const feesSummary = document.querySelector('[data-rf-fees-summary]');
      if (feesSummary) feesSummary.textContent = (totalFees > 0 ? `- ${money(totalFees)}` : 'Sem encargos') + ' ▾';

      const feeBox = document.getElementById('rf-fee-mode-box');
      if (feeBox) feeBox.hidden = !(totalFees > 0);

      const credPrev = document.getElementById('rf-credit-preview');
      if (credPrev) {
        const credVal = w.feeMode === 'net' ? Math.max(0, w.principal - totalFees) : w.principal;
        credPrev.textContent = `+ ${money(credVal)}`;
      }

      const trSum = document.getElementById('rf-tranches-summary');
      if (trSum) {
        const pct1 = Math.max(10, Math.min(90, Number(w.tranche1Pct) || 60));
        const p1 = round2(w.principal * (pct1 / 100));
        const p2 = round2(w.principal - p1);
        trSum.innerHTML = `1ª tranche entra agora: <strong class="sf-tabular rf-ok">+ ${money(p1)}</strong> · 2ª tranche fica aguardando liberação: <strong class="sf-tabular">${money(p2)}</strong>`;
      }
    };

    const renderStep3Schedule = () => {
      const nInput = document.getElementById('rf-installments-count');
      if (nInput) {
        if (w.frequency === 'unica') {
          nInput.value = '1';
          nInput.disabled = true;
        } else {
          nInput.disabled = false;
        }
      }

      const eff = effectiveAnnualRate(w.rateAnnual, w.indexer, refsBundle);
      const roRate = document.getElementById('rf-step3-rate-ro');
      if (roRate) roRate.value = fmtDec(eff);

      const terms = computeTerms(getBaseDate(), w.firstDueDate, w.frequency, w.installmentsCount);
      const graceRow = document.getElementById('rf-grace-switch-row');
      const graceSub = document.getElementById('rf-grace-switch-sub');
      if (graceRow) graceRow.hidden = !(terms.graceDates.length > 0);
      if (graceSub && terms.graceDates.length > 0) {
        const datesStr = terms.graceDates.map(fmtDate).join(', ');
        graceSub.textContent = w.interestDuringGrace
          ? `Carência de ${terms.graceLabel} (${datesStr}) · vence só os juros`
          : `Carência de ${terms.graceLabel} (${datesStr}) · sem pagamento na carência (juros somam no principal)`;
      }

      const advMeta = document.querySelector('[data-rf-adv-meta]');
      if (advMeta) advMeta.textContent = `${amortLabel(w.amortization)} · ${findIndexMeta(refsBundle, w.indexer).short} ▾`;

      const schedule = getSchedule();
      const totalInterest = schedule.reduce((s, r) => s + r.interest, 0);
      const totalAmt = schedule.reduce((s, r) => s + r.amount, 0);

      const titleEl = document.getElementById('rf-schedule-title');
      if (titleEl) {
        titleEl.textContent = `Cronograma (${terms.capitalParcels} parcela${terms.capitalParcels > 1 ? 's' : ''}${terms.graceMonths > 0 ? ` · Carência: ${terms.graceLabel}` : ''} · Prazo total: ${terms.totalLabel})`;
      }
      const totEl = document.getElementById('rf-schedule-totals');
      if (totEl) {
        totEl.innerHTML = `Juros estimados: <strong>${money(totalInterest)}</strong> · Total: <strong>${money(totalAmt)}</strong>`;
      }

      const body = document.getElementById('rf-schedule-body');
      if (!body) return;
      if (!schedule.length) {
        body.innerHTML = `<div class="rf-sched-empty">Informe o valor contratado no Passo 1 e o 1º vencimento para visualizar as parcelas.</div>`;
        return;
      }

      const isCustom = w.amortization === 'personalizado';
      body.innerHTML = schedule.map((row, idx) => `
        <div class="rf-sched-grid rf-sched-row ${row.isGrace ? 'is-grace' : ''}" role="row">
          <span role="cell" class="sf-tabular whitespace-nowrap">
            ${row.isGrace
              ? `<span class="pd-chip is-muted">${row.amount > 0 ? 'Carência · só juros' : 'Carência · sem cobrança'}</span>`
              : `<strong style="font-weight:600;">Parcela ${row.amortIndex || row.number}/${terms.capitalParcels}</strong>`}
          </span>
          <span role="cell" class="sf-tabular whitespace-nowrap">
            ${isCustom && !row.isGrace
              ? `<input type="date" class="rf-input rf-input-xs" min="1990-01-01" max="2099-12-31" value="${esc(row.dueDate)}" data-rf-custom-due="${idx}">`
              : fmtDate(row.dueDate)}
          </span>
          <span role="cell" class="sf-tabular ${row.principal > 0 ? '' : 'rf-muted'}">${row.principal > 0 ? money(row.principal) : '—'}</span>
          <span role="cell" class="sf-tabular rf-muted">${money(row.interest)}</span>
          <span role="cell" class="sf-tabular text-right whitespace-nowrap rf-bold ${row.amount === 0 ? 'rf-muted' : ''}">
            ${isCustom && !row.isGrace
              ? `<input type="text" inputmode="numeric" data-rf-mask="decimal" class="rf-input rf-input-xs text-right sf-tabular" value="${fmtDec(row.amount)}" data-rf-custom-amt="${idx}">`
              : money(row.amount)}
          </span>
        </div>
      `).join('');

      if (isCustom) {
        body.querySelectorAll('[data-rf-custom-due]').forEach((el) => {
          el.addEventListener('change', () => {
            const i = Number(el.dataset.rfCustomDue);
            if (w.customSchedule && w.customSchedule[i]) {
              w.customSchedule[i].dueDate = el.value;
              syncHiddenInputs();
            }
          });
        });
        body.querySelectorAll('[data-rf-custom-amt]').forEach((el) => {
          const i = Number(el.dataset.rfCustomAmt);
          bindDecimalMask(el, (val) => {
            if (w.customSchedule && w.customSchedule[i]) {
              w.customSchedule[i].amount = val;
              w.customSchedule[i].principal = round2(Math.max(0, val - w.customSchedule[i].interest));
              refreshSidebar();
              syncHiddenInputs();
            }
          });
        });
      }
    };

    const renderStep4Review = () => {
      const reviewEl = document.getElementById('rf-review-grid');
      const impactEl = document.getElementById('rf-impact-box');
      const bank = getBankMeta(w.contractBankCode);
      const acc = getAccount(w.accountId);
      const terms = computeTerms(getBaseDate(), w.firstDueDate, w.frequency, w.installmentsCount);
      const schedule = getSchedule();
      const totalFees = round2((Number(w.feeProagro) || 0) + (Number(w.feeIof) || 0) + (Number(w.feeTac) || 0));
      const releaseNow = w.releaseStatus === 'liberado'
        ? w.principal
        : (w.releaseStatus === 'tranches' ? round2(w.principal * ((Number(w.tranche1Pct) || 60) / 100)) : 0);
      const creditNow = releaseNow > 0 ? (w.feeMode === 'net' ? Math.max(0, releaseNow - totalFees) : releaseNow) : 0;
      const debitFeesNow = (w.releaseStatus !== 'aguardando' && w.feeMode === 'separate' && totalFees > 0) ? totalFees : 0;
      const balBefore = acc ? Number(acc.balance || 0) : 0;
      const balAfter = round2(balBefore + creditNow - debitFeesNow);
      const payableRows = schedule.filter((r) => r.amount > 0);
      const totalPayable = payableRows.reduce((s, r) => s + r.amount, 0);

      const gMeta = document.querySelector('[data-rf-guarantee-meta]');
      if (gMeta) gMeta.textContent = `${w.guaranteeType || 'Garantias'} ▾`;

      if (reviewEl) {
        reviewEl.innerHTML = `
          <div><dt>Contrato / Linha</dt><dd>${esc(w.title || 'Novo financiamento')} · ${esc(w.lineName)}</dd></div>
          <div><dt>Banco do contrato</dt><dd>${esc(bank.name)} (${esc(bank.code)})</dd></div>
          <div><dt>Conta vinculada no SiSFarm</dt><dd>${acc ? `${esc(acc.name)} (${esc(acc.bank)})` : 'Nenhuma conta vinculada'}</dd></div>
          <div><dt>Prazo e parcelas</dt><dd class="sf-tabular">${terms.capitalParcels} parcela${terms.capitalParcels > 1 ? 's' : ''} (${esc(freqLabel(w.frequency))}) · Carência: ${esc(terms.graceLabel)} · Prazo total: ${esc(terms.totalLabel)}</dd></div>
        `;
      }
      if (impactEl) {
        impactEl.innerHTML = `
          <strong style="font-size:13.5px;color:var(--sf-ink);">Impacto imediato no Financeiro</strong>
          <div class="rf-impact-row">
            <span>Saldo de <strong>${acc ? esc(acc.name) : 'conta vinculada'}</strong> (antes → depois)</span>
            <strong class="sf-tabular">${money(balBefore)} → <span class="rf-ok">${money(balAfter)}</span></strong>
          </div>
          <div class="rf-impact-row">
            <span>Entrada no <strong>Extrato (+)</strong></span>
            <strong class="sf-tabular rf-ok">${creditNow > 0 ? `+ ${money(creditNow)}` : 'R$ 0,00 (aguardando liberação)'}</strong>
          </div>
          <div class="rf-impact-row">
            <span>Saída de encargos no <strong>Extrato (-)</strong></span>
            <strong class="sf-tabular rf-err">${debitFeesNow > 0 ? `- ${money(debitFeesNow)}` : 'R$ 0,00'}</strong>
          </div>
          <div class="rf-impact-row">
            <span>Compromisso criado no <strong>Contas a Pagar</strong></span>
            <strong class="sf-tabular">${payableRows.length} vencimento${payableRows.length === 1 ? '' : 's'} · ${money(totalPayable)}</strong>
          </div>
        `;
      }
    };

    const refreshSidebar = () => {
      const box = document.getElementById('rf-sidebar-summary');
      if (!box) return;
      const bank = getBankMeta(w.contractBankCode);
      const acc = getAccount(w.accountId);
      const terms = computeTerms(getBaseDate(), w.firstDueDate, w.frequency, w.installmentsCount);
      const schedule = getSchedule();
      const totalAmt = schedule.reduce((s, r) => s + r.amount, 0);
      const totalFees = round2((Number(w.feeProagro) || 0) + (Number(w.feeIof) || 0) + (Number(w.feeTac) || 0));
      const releaseNow = w.releaseStatus === 'liberado'
        ? w.principal
        : (w.releaseStatus === 'tranches' ? round2(w.principal * ((Number(w.tranche1Pct) || 60) / 100)) : 0);
      const idxMeta = findIndexMeta(refsBundle, w.indexer);
      const eff = effectiveAnnualRate(w.rateAnnual, w.indexer, refsBundle);

      const set = (k, txt, cls) => {
        const el = box.querySelector(`[data-rf-sum="${k}"]`);
        if (!el) return;
        el.textContent = txt;
        if (cls !== undefined) {
          el.classList.remove('rf-ok', 'rf-err', 'rf-info', 'rf-muted');
          if (cls) el.classList.add(cls);
        }
      };

      set('title', w.title || 'Novo financiamento');
      set('sub', `${bank.name} · ${w.purpose}`);
      set('account', acc ? acc.name : 'Cadastrar conta');
      set('principal', money(w.principal));
      set('release', releaseNow > 0 ? `+ ${money(releaseNow)}` : 'Pendente', releaseNow > 0 ? 'rf-ok' : 'rf-info');
      set('fees', totalFees > 0 ? `- ${money(totalFees)}` : 'R$ 0,00', totalFees > 0 ? 'rf-err' : 'rf-muted');
      set('rate', idxMeta.rate_annual > 0 ? `${idxMeta.short} + ${pct(w.rateAnnual, 2)} (${pct(eff, 2)})` : `${pct(w.rateAnnual, 2)} a.a.`);
      set('parcels', `${terms.capitalParcels} parcela${terms.capitalParcels > 1 ? 's' : ''} (${freqLabel(w.frequency)})`);
      set('grace', terms.graceLabel);
      set('term', terms.totalLabel);
      set('total', money(totalAmt));

      const moreMeta = document.querySelector('[data-rf-step1-more-meta]');
      if (moreMeta) {
        const shortInst = (w.instrument || 'CCR').split(' ')[0];
        moreMeta.textContent = `${shortInst} · ${w.seasonLabel || 'Safra'} ▾`;
      }
    };

    const refreshAllUI = () => {
      syncHiddenInputs();
      renderStep2Visibility();
      renderStep3Schedule();
      renderStep4Review();
      refreshSidebar();
    };

    const goToStep = (targetStep) => {
      const next = Math.max(1, Math.min(4, Number(targetStep) || 1));
      showError('');
      w.step = next;
      form.querySelectorAll('[data-rf-step-pane]').forEach((pane) => {
        pane.hidden = Number(pane.dataset.rfStepPane) !== w.step;
      });
      document.querySelectorAll('[data-rf-step-btn]').forEach((btn) => {
        const s = Number(btn.dataset.rfStepBtn);
        btn.classList.toggle('is-active', s === w.step);
        btn.classList.toggle('is-done', s < w.step);
        if (s === w.step) btn.setAttribute('aria-current', 'step');
        else btn.removeAttribute('aria-current');
      });
      const cancelBtn = document.getElementById('rf-btn-cancel');
      const prevBtn = document.getElementById('rf-btn-prev');
      const nextBtn = document.getElementById('rf-btn-next');
      const submitBtn = document.getElementById('rf-btn-submit');
      if (cancelBtn) cancelBtn.hidden = w.step > 1;
      if (prevBtn) prevBtn.hidden = w.step === 1;
      if (nextBtn) nextBtn.hidden = w.step === 4;
      if (submitBtn) submitBtn.hidden = w.step !== 4;
      refreshAllUI();
      window.scrollTo({ top: 0, behavior: 'smooth' });
    };

    const validateCurrentStep = (stepNum) => {
      if (stepNum === 1) {
        if (!w.title.trim()) {
          showError('Informe uma identificação para o contrato antes de continuar.');
          return false;
        }
        if (!isValidIsoDate(w.contractDate)) {
          showError('Informe uma data de contratação válida (ano com 4 dígitos).');
          return false;
        }
        if (!(w.principal > 0)) {
          showError('Informe o valor contratado maior que zero.');
          return false;
        }
        if (!w.accountId) {
          showError('Cadastre ou selecione a conta bancária vinculada no SiSFarm.');
          openAccountDrawer();
          return false;
        }
      }
      if (stepNum === 2) {
        if (w.releaseStatus !== 'aguardando' && isValidIsoDate(w.releaseDate) && isValidIsoDate(w.contractDate) && w.releaseDate < w.contractDate) {
          showError(`A data do crédito na conta não pode ser inferior à data do contrato (${fmtDate(w.contractDate)}).`);
          return false;
        }
      }
      if (stepNum === 3) {
        if (!isValidIsoDate(w.firstDueDate)) {
          showError('Informe a data do 1º vencimento do valor financiado.');
          return false;
        }
        if (isValidIsoDate(w.contractDate) && w.firstDueDate < w.contractDate) {
          showError(`O 1º vencimento não pode ser anterior à data do contrato (${fmtDate(w.contractDate)}).`);
          return false;
        }
      }
      showError('');
      return true;
    };

    // Navegação entre passos
    document.querySelectorAll('[data-rf-step-btn]').forEach((btn) => {
      btn.addEventListener('click', () => {
        const target = Number(btn.dataset.rfStepBtn);
        if (target > w.step && !validateCurrentStep(w.step)) return;
        goToStep(target);
      });
    });
    document.getElementById('rf-btn-prev')?.addEventListener('click', () => goToStep(w.step - 1));
    document.getElementById('rf-btn-next')?.addEventListener('click', () => {
      if (validateCurrentStep(w.step)) goToStep(w.step + 1);
    });

    form.addEventListener('submit', (e) => {
      for (const s of [1, 2, 3]) {
        if (!validateCurrentStep(s)) {
          e.preventDefault();
          goToStep(s);
          return;
        }
      }
      syncHiddenInputs();
      // Garante que os arquivos acumulados do drag & drop estejam no input file
      const fileInput = document.getElementById('rf-wizard-file-input');
      if (fileInput && typeof DataTransfer !== 'undefined' && w.files.length) {
        const dt = new DataTransfer();
        w.files.forEach((f) => dt.items.add(f));
        fileInput.files = dt.files;
      }
    });

    // Controles segmentados
    form.querySelectorAll('[data-rf-seg]').forEach((btn) => {
      btn.addEventListener('click', () => {
        const [k, v] = btn.dataset.rfSeg.split(':');
        if (k === 'purpose') w.purpose = v;
        else if (k === 'release_status') w.releaseStatus = v;
        else if (k === 'frequency') {
          w.frequency = v;
          if (v === 'unica') w.installmentsCount = 1;
          w.customSchedule = null;
        } else if (k === 'interest_calc_mode') {
          w.interestCalcMode = v;
          w.customSchedule = null;
        }
        syncFieldsFromState();
        refreshAllUI();
      });
    });

    // Switches mutuamente exclusivos para encargos
    form.querySelectorAll('[data-rf-fee-switch]').forEach((sw) => {
      sw.addEventListener('change', () => {
        const mode = sw.dataset.rfFeeSwitch;
        w.feeMode = sw.checked ? mode : (mode === 'separate' ? 'net' : 'separate');
        form.querySelectorAll('[data-rf-fee-switch]').forEach((o) => {
          o.checked = o.dataset.rfFeeSwitch === w.feeMode;
        });
        refreshAllUI();
      });
    });

    // Switch de juros durante a carência
    const graceSwitch = document.getElementById('rf-grace-switch');
    if (graceSwitch) {
      graceSwitch.addEventListener('change', () => {
        w.interestDuringGrace = graceSwitch.checked;
        w.customSchedule = null;
        refreshAllUI();
      });
    }

    // Atualização dinâmica da data de contratação -> Plano Safra + Indexadores + Identificação sugerida
    let wizRefSeq = 0;
    const handleContractDateChange = async (val) => {
      if (!isValidIsoDate(val) || w.contractDate === val) return;
      w.contractDate = val;
      if (!w.releaseDate || w.releaseDate < val) {
        w.releaseDate = val;
        const relEl = document.getElementById('rf-release-date');
        const tr1El = document.getElementById('rf-tranche1-date');
        if (relEl) relEl.value = val;
        if (tr1El) tr1El.value = val;
      }
      if (w.tranche2Date && w.tranche2Date < val) {
        w.tranche2Date = val;
        const tr2El = document.getElementById('rf-tranche2-date');
        if (tr2El) tr2El.value = val;
      }
      ['rf-release-date', 'rf-tranche1-date', 'rf-tranche2-date'].forEach((id) => {
        const el = document.getElementById(id);
        if (el) el.min = val;
      });
      const minHint = document.querySelector('[data-rf-release-min-hint]');
      if (minHint) minHint.textContent = `A partir de ${fmtDate(val)}`;

      const seq = ++wizRefSeq;
      const bundle = await fetchReferencesForDate(val);
      if (seq !== wizRefSeq || !bundle) return;
      refsBundle = bundle;

      // Atualiza taxas dos indexadores e ciclo Plano Safra sem perder foco do campo de data
      renderIndexSelects();
      renderPresets();

      if (w.presetKey && w.presetKey !== 'outro') {
        const p = presets().find((x) => x.key === w.presetKey);
        if (p) {
          w.rateAnnual = Number(p.rate_annual || 0);
          w.customSchedule = null;
          const rateEl = form.querySelector('[data-rf-field="rate_annual"]');
          if (rateEl) rateEl.value = fmtDec(w.rateAnnual);
          if (w.titleIsAuto) {
            const cyc = (refsBundle.plano_safra && refsBundle.plano_safra.cycle) || initCycle;
            w.title = `${p.name} Safra ${cyc}`;
            const titleEl = form.querySelector('[data-rf-field="title"]');
            if (titleEl) titleEl.value = w.title;
          }
        }
      }
      refreshAllUI();
    };

    // Bind de todos os campos [data-rf-field]
    form.querySelectorAll('[data-rf-field]').forEach((el) => {
      const field = el.dataset.rfField;
      if (el.dataset.rfMask === 'decimal') {
        bindDecimalMask(el, (val) => {
          if (field === 'principal') { w.principal = val; w.customSchedule = null; }
          else if (field === 'rate_annual') { w.rateAnnual = val; w.customSchedule = null; renderIndexSelects(); }
          else if (field === 'fee_proagro') w.feeProagro = val;
          else if (field === 'fee_iof') w.feeIof = val;
          else if (field === 'fee_tac') w.feeTac = val;
          refreshAllUI();
        });
        return;
      }

      if (el.type === 'date') {
        const onDate = () => {
          const val = el.value;
          if (!isValidIsoDate(val)) return;
          if (field === 'contract_date') {
            handleContractDateChange(val);
            return;
          }
          if (field === 'release_date' || field === 'release_date_tranche' || field === 'tranche2_date') {
            if (isValidIsoDate(w.contractDate) && val < w.contractDate) {
              el.value = w.contractDate;
              showError(`A data do crédito não pode ser inferior à data do contrato (${fmtDate(w.contractDate)}).`);
              if (field === 'tranche2_date') w.tranche2Date = w.contractDate;
              else w.releaseDate = w.contractDate;
              refreshAllUI();
              return;
            }
            showError('');
            if (field === 'tranche2_date') {
              w.tranche2Date = val;
            } else {
              w.releaseDate = val;
              const otherId = field === 'release_date' ? 'rf-tranche1-date' : 'rf-release-date';
              const other = document.getElementById(otherId);
              if (other) other.value = val;
            }
            w.customSchedule = null;
            refreshAllUI();
            return;
          }
          if (field === 'first_due_date') {
            w.firstDueDate = val;
            w.customSchedule = null;
            refreshAllUI();
          }
        };
        el.addEventListener('input', onDate);
        el.addEventListener('change', onDate);
        return;
      }

      const evName = el.tagName === 'SELECT' ? 'change' : 'input';
      el.addEventListener(evName, () => {
        if (field === 'title') {
          w.title = el.value;
          w.titleIsAuto = !String(el.value || '').trim();
        } else if (field === 'indexer' || field === 'indexer_mirror') {
          w.indexer = el.value;
          w.customSchedule = null;
          renderIndexSelects();
        } else if (field === 'contract_bank_code') {
          w.contractBankCode = el.value;
        } else if (field === 'finance_account_id') {
          if (el.value === '__nova__') {
            el.value = String(w.accountId || '');
            openAccountDrawer();
            return;
          }
          w.accountId = el.value;
        } else if (field === 'contract_number') {
          w.contractNumber = el.value;
        } else if (field === 'instrument') {
          w.instrument = el.value;
        } else if (field === 'resource_origin') {
          w.resourceOrigin = el.value;
        } else if (field === 'season_label') {
          w.seasonLabel = el.value;
        } else if (field === 'tranche1_pct') {
          w.tranche1Pct = Math.max(10, Math.min(90, Number(el.value) || 60));
        } else if (field === 'installments_count') {
          w.installmentsCount = Math.max(1, Math.min(120, parseInt(el.value, 10) || 1));
          w.customSchedule = null;
        } else if (field === 'amortization') {
          w.amortization = el.value;
          if (el.value === 'personalizado') {
            const eff = effectiveAnnualRate(w.rateAnnual, w.indexer, refsBundle);
            w.customSchedule = generateSchedule({
              principal: w.principal,
              rateAnnual: eff,
              frequency: w.frequency,
              count: w.installmentsCount,
              firstDueDate: w.firstDueDate,
              amortization: 'sac',
              baseDate: getBaseDate(),
              interestDuringGrace: w.interestDuringGrace,
              interestCalcMode: w.interestCalcMode
            });
          } else {
            w.customSchedule = null;
          }
        } else if (field === 'guarantee_type') {
          w.guaranteeType = el.value;
        } else if (field === 'insurance_info') {
          w.insuranceInfo = el.value;
        } else if (field === 'guarantee_detail') {
          w.guaranteeDetail = el.value;
        }
        refreshAllUI();
      });
    });

    // Drag & drop de múltiplos anexos no Passo 4
    const dropzone = document.getElementById('rf-wizard-dropzone');
    const fileInput = document.getElementById('rf-wizard-file-input');
    const fileList = document.getElementById('rf-wizard-file-list');

    const renderFileChips = () => {
      if (!fileList) return;
      if (!w.files.length) {
        fileList.innerHTML = '';
        return;
      }
      fileList.innerHTML = w.files.map((f, idx) => {
        const sizeLbl = f.size >= 1048576 ? `${(f.size / 1048576).toFixed(1)} MB` : `${Math.max(1, Math.round(f.size / 1024))} KB`;
        return `
          <span class="rf-file-chip">
            <span class="rf-file-chip-name">${esc(f.name)}</span>
            <small>${sizeLbl}</small>
            <button type="button" data-rf-rm-file="${idx}" aria-label="Remover ${esc(f.name)}">×</button>
          </span>
        `;
      }).join('');
      fileList.querySelectorAll('[data-rf-rm-file]').forEach((btn) => {
        btn.addEventListener('click', () => {
          w.files.splice(Number(btn.dataset.rfRmFile), 1);
          renderFileChips();
        });
      });
    };

    const addFiles = (incoming) => {
      Array.from(incoming || []).forEach((f) => {
        if (f && f.name) w.files.push(f);
      });
      renderFileChips();
    };

    if (dropzone && fileInput) {
      ['dragenter', 'dragover'].forEach((ev) => {
        dropzone.addEventListener(ev, (e) => {
          e.preventDefault();
          e.stopPropagation();
          dropzone.classList.add('is-dragover');
        });
      });
      ['dragleave', 'drop'].forEach((ev) => {
        dropzone.addEventListener(ev, (e) => {
          e.preventDefault();
          e.stopPropagation();
          dropzone.classList.remove('is-dragover');
        });
      });
      dropzone.addEventListener('drop', (e) => addFiles(e.dataTransfer?.files));
      fileInput.addEventListener('change', () => {
        addFiles(fileInput.files);
        fileInput.value = '';
      });
    }

    // Gaveta lateral: Nova conta bancária (POST /gestao-financeira/financiamentos/conta-rapida)
    const drawer = document.getElementById('rf-account-drawer');
    const drawerForm = document.getElementById('rf-account-drawer-form');
    const dwBank = document.getElementById('rf-dw-bank');
    const dwName = document.getElementById('rf-dw-name');
    const dwBalance = document.getElementById('rf-dw-balance');
    const dwError = document.getElementById('rf-dw-error');
    const dwSubmit = document.getElementById('rf-dw-submit');

    bindDecimalMask(dwBalance);

    const openAccountDrawer = () => {
      if (!drawer) return;
      if (drawerForm) drawerForm.reset();
      if (dwBalance) dwBalance.value = '0,00';
      if (dwBank && w.contractBankCode) dwBank.value = w.contractBankCode;
      if (dwError) { dwError.hidden = true; dwError.textContent = ''; }
      drawer.hidden = false;
      syncBodyScrollLock();
      requestAnimationFrame(() => dwName?.focus());
    };
    const closeAccountDrawer = () => {
      if (!drawer) return;
      drawer.hidden = true;
      syncBodyScrollLock();
    };

    document.querySelectorAll('[data-rf-open-account-drawer]').forEach((b) => b.addEventListener('click', openAccountDrawer));
    document.querySelectorAll('[data-rf-dw-close]').forEach((b) => b.addEventListener('click', closeAccountDrawer));
    document.addEventListener('keydown', (e) => {
      if (e.key === 'Escape' && drawer && !drawer.hidden) closeAccountDrawer();
    });

    if (drawerForm) {
      drawerForm.addEventListener('submit', async (e) => {
        e.preventDefault();
        if (dwError) { dwError.hidden = true; dwError.textContent = ''; }
        const nome = (dwName?.value || '').trim();
        const bankCode = (dwBank?.value || '').trim();
        if (!nome || !bankCode) {
          if (dwError) {
            dwError.textContent = 'Informe o nome da conta e escolha o banco para continuar.';
            dwError.hidden = false;
          }
          return;
        }
        if (dwSubmit) dwSubmit.disabled = true;
        try {
          const resp = await fetch('/gestao-financeira/financiamentos/conta-rapida', {
            method: 'POST',
            body: new FormData(drawerForm),
            credentials: 'same-origin'
          });
          const data = await resp.json().catch(() => ({}));
          if (!resp.ok || !data.id) {
            if (dwError) {
              dwError.textContent = data.error || 'Não foi possível salvar a conta bancária.';
              dwError.hidden = false;
            }
            return;
          }
          accounts.push(data);
          w.accountId = data.id;
          renderAccountsSelect();
          refreshAllUI();
          closeAccountDrawer();
        } catch (_) {
          if (dwError) {
            dwError.textContent = 'Erro de conexão ao salvar a conta bancária.';
            dwError.hidden = false;
          }
        } finally {
          if (dwSubmit) dwSubmit.disabled = false;
        }
      });
    }

    // Inicialização do Wizard
    renderPresets();
    renderAccountsSelect();
    syncFieldsFromState();
    goToStep(1);
    return;
  }

  // =========================================================================
  // MODO 3: FICHA DO CONTRATO (MODAIS DE BAIXA, LIBERAÇÃO, AMORTIZAÇÃO, ANEXOS)
  // =========================================================================
  if (pageType === 'detail') {
    document.querySelectorAll('[data-rf-mask="decimal"]').forEach((el) => bindDecimalMask(el));

    const closeAllDetailModals = () => {
      document.querySelectorAll('.rf-modal-backdrop').forEach((m) => { m.hidden = true; });
      syncBodyScrollLock();
    };
    document.querySelectorAll('[data-rf-modal-close]').forEach((btn) => btn.addEventListener('click', closeAllDetailModals));
    document.querySelectorAll('.rf-modal-backdrop').forEach((bg) => {
      bg.addEventListener('click', (e) => { if (e.target === bg) closeAllDetailModals(); });
    });
    document.addEventListener('keydown', (e) => {
      if (e.key === 'Escape') closeAllDetailModals();
    });

    // Modal Dar baixa
    const settleModal = document.getElementById('rf-settle-modal');
    const settleForm = document.getElementById('rf-settle-form');
    const settleSub = document.getElementById('rf-settle-sub');
    const settleAmount = document.getElementById('rf-settle-amount');
    const settleAccount = document.getElementById('rf-settle-account');

    // Valor menor que a parcela só é aceito quando o usuário marca que houve desconto
    const settleDiscount = document.getElementById('rf-settle-discount');
    const settleDiscountInput = settleDiscount?.querySelector('input');
    const toCents = (v) => Number(String(v || '').replace(/\D/g, ''));
    let settleDue = 0;
    const syncSettleDiscount = () => {
      if (!settleDiscount || !settleDiscountInput || !settleAmount) return;
      const isLess = toCents(settleAmount.value) > 0 && toCents(settleAmount.value) < settleDue;
      settleDiscount.hidden = !isLess;
      settleDiscountInput.required = isLess;
      if (!isLess) settleDiscountInput.checked = false;
    };
    settleAmount?.addEventListener('input', () => setTimeout(syncSettleDiscount, 0));

    document.querySelectorAll('[data-rf-open-settle]').forEach((btn) => {
      btn.addEventListener('click', () => {
        if (!settleModal || !settleForm) return;
        settleForm.action = btn.dataset.action || '';
        if (settleSub) settleSub.textContent = `${btn.dataset.title || ''} · vencimento ${btn.dataset.due || ''}`;
        if (settleAmount) settleAmount.value = btn.dataset.amount || '0,00';
        settleDue = toCents(btn.dataset.amount);
        syncSettleDiscount();
        if (settleAccount && btn.dataset.accountId) settleAccount.value = btn.dataset.accountId;
        settleModal.hidden = false;
        syncBodyScrollLock();
      });
    });

    // Modal Confirmar liberação
    const relModal = document.getElementById('rf-release-modal');
    const relForm = document.getElementById('rf-release-form');
    const relSub = document.getElementById('rf-rel-sub');
    const relAccount = document.getElementById('rf-rel-account');

    document.querySelectorAll('[data-rf-open-release]').forEach((btn) => {
      btn.addEventListener('click', () => {
        if (!relModal || !relForm) return;
        relForm.action = btn.dataset.action || '';
        if (relSub) relSub.textContent = `${btn.dataset.label || ''} · Valor bruto R$ ${btn.dataset.gross || '0,00'}`;
        if (relAccount && btn.dataset.accountId) relAccount.value = btn.dataset.accountId;
        relModal.hidden = false;
        syncBodyScrollLock();
      });
    });

    // Modal Amortização extraordinária
    const extraModal = document.getElementById('rf-extra-modal');
    document.querySelectorAll('[data-rf-open-extra]').forEach((btn) => {
      btn.addEventListener('click', () => {
        if (!extraModal) return;
        extraModal.hidden = false;
        syncBodyScrollLock();
      });
    });

    // Drag & Drop real na aba Documentos do Contrato (auto-envio ao soltar ou selecionar)
    const docForm = document.getElementById('rf-detail-doc-form');
    const docZone = document.getElementById('rf-detail-dropzone');
    const docInput = document.getElementById('rf-detail-file-input');
    if (docForm && docZone && docInput) {
      ['dragenter', 'dragover'].forEach((ev) => {
        docZone.addEventListener(ev, (e) => {
          e.preventDefault();
          e.stopPropagation();
          docZone.classList.add('is-dragover');
        });
      });
      ['dragleave', 'drop'].forEach((ev) => {
        docZone.addEventListener(ev, (e) => {
          e.preventDefault();
          e.stopPropagation();
          docZone.classList.remove('is-dragover');
        });
      });
      docZone.addEventListener('drop', (e) => {
        const files = e.dataTransfer?.files;
        if (!files || !files.length) return;
        if (typeof DataTransfer !== 'undefined') {
          const dt = new DataTransfer();
          Array.from(files).forEach((f) => dt.items.add(f));
          docInput.files = dt.files;
        }
        docForm.submit();
      });
      docInput.addEventListener('change', () => {
        if (docInput.files && docInput.files.length) docForm.submit();
      });
    }
  }
})();
