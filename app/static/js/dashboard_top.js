// Dashboard — topo (safra + pendências) e modal "Todas as pendências".
(() => {
    const $ = (s, r = document) => r.querySelector(s);
    const $$ = (s, r = document) => Array.from(r.querySelectorAll(s));
    const reduce = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    const money = (v, cents = true) => (v < 0 ? '− ' : '') + 'R$ ' + Math.abs(v).toLocaleString('pt-BR', { minimumFractionDigits: cents ? 2 : 0, maximumFractionDigits: cents ? 2 : 0 });

    // Números que contam do zero ao abrir.
    const countUp = (el) => {
        const target = Number(el.dataset.count) || 0;
        const isMoney = el.hasAttribute('data-money') || el.hasAttribute('data-dt-margin');
        const fmt = (v) => (isMoney ? money(v) : String(Math.round(v)));
        if (reduce || !target) { el.textContent = fmt(target); return; }
        const start = performance.now();
        const step = (now) => {
            const k = Math.min(1, (now - start) / 1100);
            el.textContent = fmt(target * (1 - Math.pow(1 - k, 3)));
            if (k < 1) requestAnimationFrame(step);
        };
        requestAnimationFrame(step);
    };

    // ---- Safra ----
    const season = $('[data-dt-season]');
    if (season) {
        const marginEl = $('[data-dt-margin]', season);
        const fit = (el) => el && el.classList.toggle('is-long', el.textContent.length > 12);
        if (marginEl) { countUp(marginEl); fit(marginEl); }
        const input = $('[data-dt-price]', season);
        if (input) {
            // Simulador: arrastar o preço da saca recalcula a sobra na hora.
            const sacks = Number(season.dataset.sacks) || 0, cost = Number(season.dataset.cost) || 0, base = Number(season.dataset.price) || 0;
            const label = $('[data-dh-hero-label]', season), reset = $('[data-dt-price-reset]', season), pct = $('[data-dt-margin-pct]', season);
            let price = base, raf = null;
            const update = () => {
                const revenue = sacks * price, margin = revenue - cost;
                const top = Math.max(revenue, cost) || 1, costPct = Math.min(100, cost / top * 100);
                const atBase = Math.abs(price - base) < 0.5;
                $('[data-dt-price-label]', season).textContent = money(price);
                $('[data-dt-revenue]', season).textContent = money(revenue);
                $('[data-dt-cost-bar]', season).style.width = costPct.toFixed(1) + '%';
                $('[data-dt-margin-bar]', season).style.width = (margin >= 0 ? 100 - costPct : 0).toFixed(1) + '%';
                marginEl.textContent = money(margin);
                fit(marginEl);
                pct.textContent = revenue ? Math.round(margin / revenue * 100) + '% da receita' : '—';
                [marginEl, pct].forEach((el) => el.classList.toggle('is-bad', margin < 0));
                label.textContent = atBase ? (margin < 0 ? 'Prejuízo previsto no fim da safra' : 'Sobra prevista no fim da safra') : `${margin < 0 ? 'Prejuízo' : 'Sobra'} se a saca valer ${money(price)}`;
                reset.disabled = atBase;
                input.setAttribute('aria-valuetext', money(price) + ' por saca');
            };
            input.addEventListener('input', () => { cancelAnimationFrame(raf); price = Number(input.value) || 0; update(); });
            reset.addEventListener('click', () => {
                cancelAnimationFrame(raf);
                const from = price, start = performance.now();
                if (reduce) { price = base; input.value = Math.round(base); update(); return; }
                const step = (now) => {
                    const k = Math.min(1, (now - start) / 600);
                    price = k === 1 ? base : from + (base - from) * (1 - Math.pow(1 - k, 3));
                    input.value = Math.round(price);
                    update();
                    if (k < 1) raf = requestAnimationFrame(step);
                };
                raf = requestAnimationFrame(step);
            });
            reset.disabled = true;
        }
    }

    // ---- Filtros (cartão e modal) ----
    const bindTabs = (root, onChange) => {
        const tabs = $$('[data-dt-tab]', root);
        tabs.forEach((tab) => tab.addEventListener('click', () => {
            tabs.forEach((t) => t.setAttribute('aria-selected', t === tab ? 'true' : 'false'));
            onChange(tab.dataset.dtTab);
        }));
        return (kind) => tabs.forEach((t) => t.setAttribute('aria-selected', t.dataset.dtTab === kind ? 'true' : 'false'));
    };

    const pend = $('[data-dt-pend]');
    if (pend) {
        $$('[data-count]', pend).forEach(countUp);
        const rows = $$('[data-dt-row]', pend);
        const list = $('[data-dt-list]', pend);
        let current = 'all';
        // Mostra só as linhas que cabem inteiras no cartão (nenhuma fica cortada).
        const fitRows = () => {
            if (!list) return;
            const limit = list.getBoundingClientRect().bottom + 1;
            rows.filter((row) => !row.hidden).forEach((row, i) => {
                if (i > 0 && row.getBoundingClientRect().bottom > limit) row.hidden = true;
            });
        };
        const show = (kind) => {
            current = kind;
            let shown = 0;
            rows.forEach((row) => {
                const ok = (kind === 'all' || row.dataset.kind === kind) && shown < 4;
                row.hidden = !ok;
                if (ok) { shown += 1; const r = $('.dt-row', row); r.style.animation = 'none'; void r.offsetWidth; r.style.animation = ''; r.style.animationDelay = (shown * 60) + 'ms'; }
            });
            fitRows();
        };
        show('all');
        bindTabs(pend, show);
        let t;
        window.addEventListener('resize', () => { clearTimeout(t); t = setTimeout(() => show(current), 150); });
    }

    // ---- Modal ----
    const modal = $('[data-dt-modal]');
    if (!modal) return;
    let kind = 'all';
    const search = $('[data-dt-search]', modal);
    const mrows = $$('[data-dt-row]', modal);
    const filter = () => {
        const q = (search.value || '').trim().toLowerCase();
        let any = false;
        $$('[data-dt-sec]', modal).forEach((sec) => {
            const secRows = $$('[data-dt-row]', sec);
            let n = 0;
            secRows.forEach((row) => {
                const ok = (kind === 'all' || row.dataset.kind === kind) && (!q || row.dataset.search.includes(q));
                row.hidden = !ok;
                if (ok) n += 1;
            });
            any = any || n > 0;
            const empty = $('[data-dt-sec-empty]', sec);
            empty.hidden = n > 0 || Boolean(q) || kind === 'field';
            sec.hidden = n === 0 && (Boolean(q) || kind === 'field');
        });
        $('[data-dt-noresult]', modal).hidden = any || !q;
    };
    const setKind = bindTabs(modal, (k) => { kind = k; filter(); });
    search.addEventListener('input', filter);
    $$('[data-dt-go]', modal).forEach((b) => b.addEventListener('click', () => { kind = b.dataset.dtGo; setKind(kind); search.value = ''; filter(); }));

    $$('[data-dt-expand]', modal).forEach((b) => b.addEventListener('click', () => {
        const open = b.getAttribute('aria-expanded') !== 'true';
        b.setAttribute('aria-expanded', open ? 'true' : 'false');
        b.closest('[data-dt-row]').querySelector('.dt-kids').hidden = !open;
    }));

    const selbar = $('[data-dt-selbar]', modal), foot = $('[data-dt-foot]', modal);
    const checks = $$('[data-dt-select]', modal);
    const syncSel = () => {
        const on = checks.filter((c) => c.checked);
        const total = on.reduce((a, c) => a + (Number(c.dataset.amount) || 0), 0);
        checks.forEach((c) => c.closest('[data-dt-row]').classList.toggle('is-sel', c.checked));
        selbar.hidden = on.length === 0;
        foot.hidden = on.length > 0;
        $('[data-dt-sel-label]', modal).textContent = `${on.length} selecionada${on.length === 1 ? '' : 's'} · ${money(total)}`;
    };
    checks.forEach((c) => c.addEventListener('change', syncSel));
    $('[data-dt-sel-clear]', modal).addEventListener('click', () => { checks.forEach((c) => { c.checked = false; }); syncSel(); });

    const close = () => modal.close();
    $$('[data-dt-pend-open]').forEach((b) => b.addEventListener('click', () => {
        modal.showModal();
        $$('[data-count]', modal).forEach(countUp);
        mrows.forEach((row, i) => { const r = $('.dt-row', row); r.style.animation = 'none'; void r.offsetWidth; r.style.animation = ''; r.style.animationDelay = Math.min(i, 12) * 35 + 'ms'; });
    }));
    $$('[data-dt-pend-close]', modal).forEach((b) => b.addEventListener('click', close));
    modal.addEventListener('click', (e) => { if (e.target === modal) close(); });
})();
