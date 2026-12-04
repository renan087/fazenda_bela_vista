// Dashboard: painel de comando da safra.
(() => {
    const dataEl = document.getElementById('db-data');
    if (!dataEl) return;
    const D = JSON.parse(dataEl.textContent || '{}');
    const $ = (sel, root = document) => root.querySelector(sel);
    const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));
    const brl = (v, dec = 2) => 'R$ ' + Number(v || 0).toLocaleString('pt-BR', { minimumFractionDigits: dec, maximumFractionDigits: dec });
    const compact = (v) => {
        const sign = v < 0 ? '− ' : '';
        const a = Math.abs(v);
        if (a >= 1e6) return sign + 'R$ ' + (a / 1e6).toLocaleString('pt-BR', { maximumFractionDigits: 2 }) + ' mi';
        if (a >= 1e3) return sign + 'R$ ' + Math.round(a / 1e3).toLocaleString('pt-BR') + ' mil';
        return sign + 'R$ ' + Math.round(a).toLocaleString('pt-BR');
    };
    const esc = (v) => String(v ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

    const attentionModal = document.getElementById('db-attention-modal');
    if (attentionModal) {
        $$('[data-db-attention-open]').forEach((button) => button.addEventListener('click', () => attentionModal.showModal()));
        $$('[data-db-attention-close]', attentionModal).forEach((button) => button.addEventListener('click', () => attentionModal.close()));
        attentionModal.addEventListener('click', (event) => { if (event.target === attentionModal) attentionModal.close(); });
    }

    // Saudação conforme a hora
    const greet = $('[data-db-greeting]');
    if (greet) { const h = new Date().getHours(); greet.textContent = h < 12 ? 'Bom dia' : h < 18 ? 'Boa tarde' : 'Boa noite'; }

    // Modais: abrem e fecham com animação, travam a rolagem do fundo e crescem/encolhem com suavidade
    const reduce = Boolean(window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches);
    const root = document.documentElement;
    $$('dialog.dh-modal').forEach((dlg) => {
        const nativeShow = dlg.showModal.bind(dlg), nativeClose = dlg.close.bind(dlg);
        let closing = false;
        dlg.showModal = () => {
            if (dlg.open) return;
            const gap = window.innerWidth - root.clientWidth;
            if (gap > 0) document.body.style.paddingRight = gap + 'px';
            root.classList.add('dh-lock');
            nativeShow();
        };
        dlg.close = () => {
            if (!dlg.open || closing) return;
            if (reduce) { nativeClose(); return; }
            closing = true;
            dlg.classList.add('is-closing');
            window.setTimeout(() => { dlg.classList.remove('is-closing'); closing = false; nativeClose(); }, 300);
        };
        dlg.addEventListener('cancel', (e) => { e.preventDefault(); dlg.close(); });
        dlg.addEventListener('close', () => {
            if ($$('dialog.dh-modal[open]').length) return;
            root.classList.remove('dh-lock');
            document.body.style.paddingRight = '';
        });
    });
    const smooth = (dlg, fn) => {
        if (reduce || !dlg.open) { fn(); return; }
        const from = dlg.offsetHeight;
        dlg.style.transition = ''; dlg.style.height = '';
        fn();
        const to = dlg.offsetHeight;
        if (Math.abs(to - from) < 2) return;
        dlg.style.height = from + 'px';
        dlg.getBoundingClientRect();
        dlg.style.transition = 'height .5s cubic-bezier(.32,.72,0,1)';
        dlg.style.height = to + 'px';
        window.clearTimeout(dlg._dhTimer);
        dlg._dhTimer = window.setTimeout(() => { dlg.style.transition = ''; dlg.style.height = ''; }, 520);
    };

    // Atividade recente: lista que abre e fecha
    const act = $('[data-dh-act]');
    if (act) {
        const toggle = $('[data-dh-act-toggle]', act);
        toggle.addEventListener('click', () => {
            const open = !act.classList.contains('is-open');
            act.classList.toggle('is-open', open);
            toggle.setAttribute('aria-expanded', open ? 'true' : 'false');
            if (open) window.setTimeout(() => act.scrollIntoView({ behavior: reduce ? 'auto' : 'smooth', block: 'nearest' }), 380);
        });
    }

    // Mapa vivo dos setores: lista ordenada pelo que está sendo comparado
    const secRoot = $('[data-db-tiles]');
    const secList = secRoot && $('[data-db-sector-list]', secRoot);
    if (secList) {
        const rows = $$('[data-db-tile]', secList);
        const hints = { prod: 'Do setor que mais produz ao que menos produz', cost: 'Do setor que mais custa ao que menos custa, por hectare', health: 'Setores com pragas ou doenças aparecem primeiro' };
        const rank = { critico: 2, atencao: 1, ok: 0 };
        const num = (el, key) => Number(el.dataset[key]) || 0;
        const paint = (metric, first) => {
            const max = Math.max(1e-9, ...rows.map((r) => num(r, metric === 'cost' ? 'cost' : 'prod')));
            const sorted = rows.slice().sort((a, b) => (metric === 'health' ? (rank[b.dataset.health] || 0) - (rank[a.dataset.health] || 0) : num(b, metric) - num(a, metric)));
            sorted.forEach((r, i) => {
                secList.appendChild(r);
                r.hidden = i >= 5;
                const bar = $('[data-db-tile-bar]', r), val = $('[data-db-tile-value]', r), h = r.dataset.health;
                const tone = h === 'critico' ? 'is-bad' : h === 'atencao' ? 'is-warn' : 'is-ok';
                let width, cls, text;
                if (metric === 'prod') { width = num(r, 'prod') / max * 100; cls = h === 'ok' ? 'is-prod' : 'is-warn'; text = num(r, 'prod').toLocaleString('pt-BR', { maximumFractionDigits: 1 }) + ' sc/ha'; }
                else if (metric === 'cost') { width = num(r, 'cost') / max * 100; cls = 'is-cost'; text = r.dataset.costLabel; }
                else { width = h === 'atencao' ? 66 : 100; cls = tone; text = r.dataset.healthLabel; }
                bar.className = cls;
                val.className = 'dh-sector-value' + (metric === 'health' ? ' ' + tone : '');
                val.textContent = text;
                const apply = () => { bar.style.width = Math.max(width, 2).toFixed(1) + '%'; };
                if (first && !reduce) window.setTimeout(apply, 250 + i * 70); else apply();
            });
            const hint = $('[data-db-metric-label]', secRoot);
            if (hint) hint.textContent = hints[metric];
        };
        $$('[data-db-metric]', secRoot).forEach((b) => b.addEventListener('click', () => {
            $$('[data-db-metric]', secRoot).forEach((x) => x.setAttribute('aria-pressed', x === b ? 'true' : 'false'));
            paint(b.dataset.dbMetric, false);
        }));
        paint('prod', true);
    }

    const history = D.history || {};
    const names = { arabica: 'Arábica', robusta: 'Robusta' };
    const pct1 = (v) => v.toLocaleString('pt-BR', { maximumFractionDigits: 1 });
    const pathOf = (pts) => pts.map((p, i) => `${i ? 'L' : 'M'}${p[0].toFixed(1)} ${p[1].toFixed(1)}`).join(' ');

    // Cartão Mercado do café
    const market = $('[data-db-market]');
    if (market) {
        let type = 'arabica', pts = [], quote = null;
        const spark = $('[data-db-spark]', market), line = $('[data-db-spark-line]', market), area = $('[data-db-spark-area]', market);
        const veil = $('[data-db-spark-veil]', market), guide = $('[data-db-spark-guide]', market), dot = $('[data-db-spark-dot]', market);
        const axis = $('[data-db-spark-axis]', market), priceEl = $('[data-db-coffee-price]', market), dateEl = $('[data-db-coffee-date]', market);
        const sacks = Number(market.dataset.sacks) || 0;
        const point = (p, hovering) => {
            if (!p) return;
            dot.style.left = guide.style.left = veil.style.left = p.x + '%';
            dot.style.top = p.y + '%';
            spark.classList.toggle('is-hover', hovering);
            priceEl.textContent = hovering ? brl(p.v) : (quote ? brl(quote.price) : '—');
            dateEl.textContent = hovering ? 'em ' + p.label : (quote ? 'em ' + quote.date : '');
            $$('span', axis).forEach((s, i) => s.classList.toggle('is-on', hovering ? i === p.i : i === axis.children.length - 1));
        };
        const rest = () => point(pts[pts.length - 1], false);
        const render = () => {
            const h = history['12m'] || { labels: [], arabica: [], robusta: [] };
            const labels = h.labels || [], vals = h[type] || [], n = labels.length;
            const valid = vals.map((v, i) => [v, i]).filter(([v]) => v != null);
            const ok = valid.length >= 2;
            quote = (D.quotes || {})[type];
            $('[data-db-coffee-name]', market).textContent = names[type];
            $('[data-db-spark-empty]', market).hidden = ok;
            spark.classList.toggle('is-ready', ok);
            const pill = $('[data-db-var]', market);
            pts = [];
            if (ok) {
                const all = valid.map(([v]) => v), lo = Math.min(...all), hi = Math.max(...all), pad = (hi - lo) * 0.12 || hi * 0.05 || 1;
                pts = valid.map(([v, i]) => ({ i, v, label: labels[i], x: n <= 1 ? 0 : i / (n - 1) * 100, y: (1 - (v - lo + pad) / (hi - lo + 2 * pad)) * 100 }));
                const d = pathOf(pts.map((p) => [p.x * 3, p.y * 0.96]));
                line.setAttribute('d', d);
                area.setAttribute('d', `${d} L${(pts[pts.length - 1].x * 3).toFixed(1)} 96 L${(pts[0].x * 3).toFixed(1)} 96 Z`);
                const svg = line.ownerSVGElement; svg.style.animation = 'none'; svg.getBoundingClientRect(); svg.style.animation = '';
                const min = valid.reduce((a, b) => (b[0] < a[0] ? b : a)), max = valid.reduce((a, b) => (b[0] > a[0] ? b : a));
                const change = (valid[valid.length - 1][0] / valid[0][0] - 1) * 100;
                $('[data-db-min]', market).textContent = brl(min[0]); $('[data-db-min-when]', market).textContent = labels[min[1]];
                $('[data-db-max]', market).textContent = brl(max[0]); $('[data-db-max-when]', market).textContent = labels[max[1]];
                pill.textContent = `${change >= 0 ? '+' : '−'}${pct1(Math.abs(change))}% em 12 meses`;
                pill.classList.toggle('is-down', change < 0);
                pill.hidden = false;
            } else {
                line.setAttribute('d', ''); area.setAttribute('d', '');
                ['min', 'max'].forEach((k) => { $(`[data-db-${k}]`, market).textContent = '—'; $(`[data-db-${k}-when]`, market).textContent = ''; });
                pill.hidden = true;
            }
            axis.innerHTML = ok ? labels.map((l) => `<span>${esc(String(l).split('/')[0])}</span>`).join('') : '';
            const own = $('[data-db-own]', market);
            if (own) own.textContent = quote && sacks ? brl(sacks * quote.price) : '—';
            priceEl.textContent = quote ? brl(quote.price) : '—';
            dateEl.textContent = quote ? 'em ' + quote.date : '';
            rest();
        };
        const move = (clientX) => {
            if (!pts.length) return;
            const r = spark.getBoundingClientRect(), x = (clientX - r.left) / r.width * 100;
            point(pts.reduce((a, b) => (Math.abs(b.x - x) < Math.abs(a.x - x) ? b : a)), true);
        };
        spark.addEventListener('mousemove', (e) => move(e.clientX));
        spark.addEventListener('touchstart', (e) => { if (e.touches[0]) move(e.touches[0].clientX); }, { passive: true });
        spark.addEventListener('touchmove', (e) => { if (e.touches[0]) move(e.touches[0].clientX); }, { passive: true });
        spark.addEventListener('mouseleave', rest);
        spark.addEventListener('touchend', rest);
        $$('[data-db-coffee]', market).forEach((b) => b.addEventListener('click', () => {
            type = b.dataset.dbCoffee;
            $$('[data-db-coffee]', market).forEach((x) => x.setAttribute('aria-pressed', x === b ? 'true' : 'false'));
            render();
        }));
        render();
    }

    // Janela de histórico de preços
    const modal = document.getElementById('db-history-modal');
    if (modal) {
        let type = 'arabica', range = '12m', showCost = true, G = null, cur = null, target = 0, raf = null;
        const plot = $('[data-db-h-chart]', modal), tip = $('[data-db-h-tip]', modal);
        const veil = $('[data-db-h-veil]', modal), cursor = $('[data-db-h-guide]', modal);
        const marks = { arabica: [$('[data-db-h-dot-a]', modal), $('[data-db-h-halo-a]', modal)], robusta: [$('[data-db-h-dot-b]', modal), $('[data-db-h-halo-b]', modal)] };
        const lines = { arabica: $('[data-db-h-line-a]', modal), robusta: $('[data-db-h-line-b]', modal) };
        const leave = () => { plot.classList.remove('is-hover'); window.cancelAnimationFrame(raf); raf = null; cur = null; };
        const valueAt = (values, f) => {
            const i0 = Math.floor(f), i1 = Math.min(values.length - 1, i0 + 1), a = values[i0], b = values[i1];
            if (a == null && b == null) return null;
            if (a == null) return b;
            if (b == null) return a;
            return a + (b - a) * (f - i0);
        };
        const paintHover = (f) => {
            if (!G) return;
            const x = G.n <= 1 ? 0 : f / (G.n - 1) * 100;
            cursor.style.left = veil.style.left = tip.style.left = x + '%';
            tip.classList.toggle('is-flip', x > 56);
            const rows = [];
            Object.keys(marks).forEach((key) => {
                const s = G.series.find((it) => it.key === key), v = s ? valueAt(s.values, f) : null;
                marks[key].forEach((el) => {
                    el.classList.toggle('is-on', v != null);
                    if (v != null) { el.style.left = x + '%'; el.style.top = G.Y(v) + '%'; }
                });
                if (s) rows.push([key, v]);
            });
            const [mainKey, mainV] = rows[0];
            let html = `<small>${esc(G.labels[Math.round(f)])}</small><b>${G.series.length > 1 ? names[mainKey] + ' ' : ''}${mainV == null ? '—' : brl(mainV)}</b>`;
            if (rows[1]) html += `<span class="is-b">${names[rows[1][0]]} ${rows[1][1] == null ? '—' : brl(rows[1][1])}</span>`;
            if (mainV != null && G.first) {
                const d = (mainV / G.first - 1) * 100;
                html += `<span class="is-delta${d < 0 ? ' is-down' : ''}">${d >= 0 ? '▲' : '▼'} ${pct1(Math.abs(d))}% desde ${esc(G.firstLabel)}</span>`;
            }
            tip.innerHTML = html;
        };
        const scrub = (t) => {
            if (!G) return;
            target = t;
            plot.classList.add('is-hover');
            if (reduce || cur == null) { cur = t; paintHover(cur); return; }
            if (raf) return;
            const step = () => {
                const d = target - cur;
                if (Math.abs(d) < 0.01) { cur = target; paintHover(cur); raf = null; return; }
                cur += d * 0.2;
                paintHover(cur);
                raf = window.requestAnimationFrame(step);
            };
            raf = window.requestAnimationFrame(step);
        };
        const fromX = (clientX) => { const r = plot.getBoundingClientRect(); return Math.max(0, Math.min(G.n - 1, (clientX - r.left) / r.width * (G.n - 1))); };
        plot.addEventListener('mousemove', (e) => { if (G) scrub(fromX(e.clientX)); });
        plot.addEventListener('touchstart', (e) => { if (G && e.touches[0]) scrub(fromX(e.touches[0].clientX)); }, { passive: true });
        plot.addEventListener('touchmove', (e) => { if (G && e.touches[0]) scrub(fromX(e.touches[0].clientX)); }, { passive: true });
        plot.addEventListener('mouseleave', leave);
        plot.addEventListener('touchend', leave);
        const render = () => {
            leave();
            const h = history[range] || { labels: [], arabica: [], robusta: [] };
            const types = type === 'both' ? ['arabica', 'robusta'] : [type];
            const labels = h.labels || [], n = labels.length;
            const series = types.map((key) => ({ key, values: h[key] || [] }));
            const main = series[0].values;
            const all = series.flatMap((s) => s.values.filter((v) => v != null));
            const ok = all.length >= 2;
            const cost = ok && showCost && type !== 'robusta' && D.costPerSack ? Number(D.costPerSack) : 0;
            const costEl = $('[data-db-h-costline]', modal);
            $('[data-db-h-empty]', modal).hidden = ok;
            Object.values(lines).forEach((el) => el.setAttribute('d', ''));
            G = null;
            if (ok) {
                if (cost) all.push(cost);
                const lo = Math.min(...all), hi = Math.max(...all), pad = (hi - lo) * 0.1 || hi * 0.05 || 1, span = hi - lo + 2 * pad;
                const Y = (v) => (1 - (v - lo + pad) / span) * 100;
                series.forEach((s) => lines[s.key].setAttribute('d', pathOf(s.values.map((v, i) => (v == null ? null : [n <= 1 ? 0 : i / (n - 1) * 1000, Y(v) * 3])).filter(Boolean))));
                $('[data-db-h-grid]', modal).innerHTML = [0, 25, 50, 75, 100].map((t) => `<span style="top:${t}%"><span>${brl(hi + pad - span * t / 100, 0)}</span></span>`).join('');
                const idx = n > 6 ? [0, 1, 2, 3, 4, 5].map((k) => Math.round((n - 1) * k / 5)) : labels.map((_, i) => i);
                $('[data-db-h-axis]', modal).innerHTML = idx.map((i) => `<span>${esc(labels[i])}</span>`).join('');
                const firstIdx = main.findIndex((v) => v != null);
                G = { labels, n, series, Y, first: firstIdx >= 0 ? main[firstIdx] : 0, firstLabel: firstIdx >= 0 ? labels[firstIdx] : '' };
                if (cost) costEl.style.top = Y(cost) + '%';
            } else {
                $('[data-db-h-grid]', modal).innerHTML = '';
                $('[data-db-h-axis]', modal).innerHTML = '';
            }
            costEl.hidden = !cost;
            $('[data-db-h-legend]', modal).innerHTML = types.map((k) => `<span><i class="is-${k === 'arabica' ? 'a' : 'b'}"></i>${names[k]}</span>`).join('') + (cost ? '<span><i class="is-cost"></i>Seu custo por saca</span>' : '');
            const valid = main.filter((v) => v != null);
            const q = (D.quotes || {})[types[0]];
            const stat = (l, v, s = '', cls = '', box = '') => `<div class="${box}"><dt>${l}</dt><dd class="${cls}">${v}</dd><dd class="dh-sub">${esc(s)}</dd></div>`;
            let html = stat('Preço atual', q ? brl(q.price) : '—', names[types[0]], '', 'is-main');
            if (valid.length) {
                const min = Math.min(...valid), max = Math.max(...valid), avg = valid.reduce((a, b) => a + b, 0) / valid.length;
                const ch = valid.length >= 2 ? (valid[valid.length - 1] / valid[0] - 1) * 100 : 0;
                html += stat('Mínima', brl(min), labels[main.indexOf(min)]) + stat('Máxima', brl(max), labels[main.indexOf(max)]) + stat('Média', brl(avg), 'no período')
                    + stat('Variação', `${ch >= 0 ? '+' : '−'}${pct1(Math.abs(ch))}%`, 'no período', ch >= 0 ? 'is-up' : 'is-down');
            } else {
                html += stat('Mínima', '—') + stat('Máxima', '—') + stat('Média', '—') + stat('Variação', '—');
            }
            $('[data-db-h-stats]', modal).innerHTML = html;
            const tableType = type === 'robusta' ? 'robusta' : 'arabica';
            const t = history['12m'] || { labels: [], arabica: [], robusta: [] };
            const tv = t[tableType] || [];
            $('[data-db-h-table-name]', modal).textContent = names[tableType];
            const rowsHtml = (t.labels || []).map((label, i) => {
                const v = tv[i], prev = i ? tv[i - 1] : null;
                const d = v != null && prev ? (v / prev - 1) * 100 : null;
                return `<div><span>${esc(label)}</span><b>${v == null ? '—' : brl(v)}</b><span class="${d == null ? '' : d >= 0 ? 'is-up' : 'is-down'}">${d == null ? '—' : `${d >= 0 ? '+' : '−'}${pct1(Math.abs(d))}%`}</span></div>`;
            }).reverse();
            if (rowsHtml.length) rowsHtml[0] = rowsHtml[0].replace('<div>', '<div class="is-now">');
            $('[data-db-h-table]', modal).innerHTML = rowsHtml.join('') || '<p class="dh-sub">Sem cotações salvas.</p>';
        };
        const pick = (attr, set) => $$(`[${attr}]`, modal).forEach((b) => b.addEventListener('click', () => {
            $$(`[${attr}]`, modal).forEach((x) => x.setAttribute('aria-pressed', x === b ? 'true' : 'false'));
            set(b.getAttribute(attr));
            smooth(modal, render);
        }));
        pick('data-db-h-type', (v) => { type = v; });
        pick('data-db-h-range', (v) => { range = v; });
        $('[data-db-h-cost]', modal)?.addEventListener('change', (e) => { showCost = e.target.checked; smooth(modal, render); });
        $$('[data-db-history-open]').forEach((b) => b.addEventListener('click', () => { modal.showModal(); render(); }));
        $$('[data-db-history-close]', modal).forEach((b) => b.addEventListener('click', () => modal.close()));
        modal.addEventListener('click', (e) => { if (e.target === modal) modal.close(); });
    }

    // Calendário de aplicações
    const cal = $('[data-db-calendar]');
    if (cal) {
        const items = D.calendar || [];
        const today = D.today ? new Date(D.today + 'T12:00:00') : new Date();
        const iso = (d) => `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
        const monthsLong = ['janeiro', 'fevereiro', 'março', 'abril', 'maio', 'junho', 'julho', 'agosto', 'setembro', 'outubro', 'novembro', 'dezembro'];
        const weekdays = ['Domingo', 'Segunda', 'Terça', 'Quarta', 'Quinta', 'Sexta', 'Sábado'];
        const colors = { plan: '#446a36', late: '#d9480f', done: '#a3ada6' };
        const statusLabel = { plan: 'Programada', late: 'Atrasada', done: 'Concluída' };
        const firstPending = items.find((i) => i.status !== 'done' && i.date >= iso(today));
        let view = new Date(today.getFullYear(), today.getMonth(), 1);
        let selected = firstPending ? firstPending.date : iso(today);
        const render = () => {
            const y = view.getFullYear(), m = view.getMonth();
            $('[data-db-cal-title]', cal).textContent = `${monthsLong[m][0].toUpperCase()}${monthsLong[m].slice(1)} de ${y}`;
            const monthItems = items.filter((i) => i.date.startsWith(`${y}-${String(m + 1).padStart(2, '0')}`));
            const late = monthItems.filter((i) => i.status === 'late').length, plan = monthItems.filter((i) => i.status === 'plan').length;
            const pl = (k, one, many) => `${k} ${k === 1 ? one : many}`;
            $('[data-db-cal-summary]', cal).textContent = monthItems.length ? [plan ? pl(plan, 'programada', 'programadas') : '', late ? pl(late, 'atrasada', 'atrasadas') : '', monthItems.length - plan - late ? pl(monthItems.length - plan - late, 'concluída', 'concluídas') : ''].filter(Boolean).join(' · ') : 'Nenhuma aplicação neste mês';
            const first = new Date(y, m, 1).getDay(), days = new Date(y, m + 1, 0).getDate();
            let html = '';
            for (let i = 0; i < first; i++) html += '<span></span>';
            for (let d = 1; d <= days; d++) {
                const key = `${y}-${String(m + 1).padStart(2, '0')}-${String(d).padStart(2, '0')}`;
                const evs = items.filter((i) => i.date === key);
                const cls = ['db-cal-day-btn', key === selected ? 'is-selected' : '', key === iso(today) ? 'is-today' : '', key < iso(today) ? 'is-past' : ''].join(' ');
                html += `<button type="button" class="${cls}" data-day="${key}" aria-label="${d} de ${monthsLong[m]}, ${evs.length} aplicação(ões)"><span>${d}</span><span class="db-cal-dots">${evs.slice(0, 3).map((e) => `<i style="background:${colors[e.status]}"></i>`).join('')}</span></button>`;
            }
            const grid = $('[data-db-cal-grid]', cal);
            grid.innerHTML = html;
            $$('[data-day]', grid).forEach((b) => b.addEventListener('click', () => { selected = b.dataset.day; render(); }));
            const sel = new Date(selected + 'T12:00:00');
            $('[data-db-cal-day-title]', cal).textContent = `${selected === iso(today) ? 'Hoje' : weekdays[sel.getDay()]}, ${sel.getDate()} de ${monthsLong[sel.getMonth()]}`;
            const dayItems = items.filter((i) => i.date === selected);
            $('[data-db-cal-day-list]', cal).innerHTML = dayItems.length ? dayItems.map((e) => `
                <article class="db-cal-item is-${e.status}">
                    <div class="db-cal-item-head"><strong>${esc(e.method)} — ${esc(e.plot)}</strong><span class="db-cal-pill is-${e.status}">${statusLabel[e.status]}</span></div>
                    <p class="db-muted">${esc(e.products)}</p>
                    <div class="db-cal-actions">
                        ${e.status !== 'done' ? `<form method="post" action="/fertilizacao/agendamentos/${e.id}/concluir"><input type="hidden" name="csrf_token" value="${esc(D.csrf)}"><input type="hidden" name="redirect_to" value="${esc(D.redirectTo)}"><button class="sf-btn sf-btn-primary db-btn-sm">Concluir</button></form>` : ''}
                        <a class="sf-btn sf-btn-secondary db-btn-sm" href="${esc(e.link)}">${e.status === 'done' ? 'Ver' : 'Reagendar'}</a>
                    </div>
                </article>`).join('') : items.length ? '<p class="db-cal-empty">Nada programado para este dia.</p>'
                : '<div class="dh-cal-none"><b>Nenhuma aplicação programada</b><span>Programe a primeira e acompanhe as datas por aqui.</span><a class="sf-btn sf-btn-secondary dh-btn" href="/fertilizacao/agendamentos">Programar aplicação</a></div>';
        };
        $('[data-db-cal-prev]', cal).addEventListener('click', () => { view = new Date(view.getFullYear(), view.getMonth() - 1, 1); render(); });
        $('[data-db-cal-next]', cal).addEventListener('click', () => { view = new Date(view.getFullYear(), view.getMonth() + 1, 1); render(); });
        render();
    }

    // Janela de pluviometria
    const rainModal = document.getElementById('db-rain-modal');
    if (rainModal && D.rain) {
        const R = D.rain, S = R.settings || {};
        const heavy = Number(S.heavy_rain_mm) || 30, rainyMin = Number(S.rainy_day_mm) || 0, since = S.average_since_year ? Number(S.average_since_year) : null;
        const today = new Date(D.today + 'T12:00:00');
        const iso = (d) => `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
        const mShort = ['jan', 'fev', 'mar', 'abr', 'mai', 'jun', 'jul', 'ago', 'set', 'out', 'nov', 'dez'];
        const mLong = ['janeiro', 'fevereiro', 'março', 'abril', 'maio', 'junho', 'julho', 'agosto', 'setembro', 'outubro', 'novembro', 'dezembro'];
        const mmFmt = (v) => Number(v || 0).toLocaleString('pt-BR', { maximumFractionDigits: 1 }) + ' mm';
        let gauge = '', period = '12m', cmp = 'avg';
        const gaugeSel = $('[data-db-r-gauge]', rainModal);
        [...new Set(R.records.map((r) => r.src).filter(Boolean))].sort().forEach((src) => { const o = document.createElement('option'); o.value = src; o.textContent = src; gaugeSel.appendChild(o); });
        const sinceSel = $('[data-db-r-since]', rainModal);
        [...new Set(R.records.map((r) => Number(r.d.slice(0, 4))))].sort().forEach((y) => { const o = document.createElement('option'); o.value = y; o.textContent = y; if (since === y) o.selected = true; sinceSel.appendChild(o); });
        const fromInput = $('[data-db-r-from]', rainModal), toInput = $('[data-db-r-to]', rainModal);
        fromInput.value = `${today.getFullYear()}-01-01`; toInput.value = iso(today);
        const recs = () => R.records.filter((r) => !gauge || r.src === gauge);
        const byDay = () => { const m = {}; recs().forEach((r) => { m[r.d] = (m[r.d] || 0) + r.mm; }); return m; };
        const sumRange = (days, a, b) => Object.entries(days).reduce((t, [d, v]) => (d >= a && d <= b ? t + v : t), 0);
        const monthKey = (y, m) => `${y}-${String(m + 1).padStart(2, '0')}`;
        const monthTotals = (days) => { const m = {}; Object.entries(days).forEach(([d, v]) => { const k = d.slice(0, 7); m[k] = (m[k] || 0) + v; }); return m; };
        const histAvg = (totalsByKey, matchFn, untilYear) => {
            const vals = Object.entries(totalsByKey).filter(([k]) => { const y = Number(k.slice(0, 4)); return matchFn(k) && y < untilYear && (!since || y >= since); }).map(([, v]) => v);
            return vals.length ? vals.reduce((a, b) => a + b, 0) / vals.length : null;
        };
        const build = () => {
            const days = byDay(), months = monthTotals(days);
            const bars = [];
            const addMonth = (y, m, partial) => {
                const k = monthKey(y, m);
                bars.push({ x: mShort[m] + ((period === '12m' || period === 'custom') && window.innerWidth >= 640 ? `/${String(y).slice(2)}` : ''), label: `${mLong[m]} de ${y}${partial ? ' (até hoje)' : ''}`, v: months[k] || 0,
                    avg: histAvg(months, (kk) => kk.slice(5) === k.slice(5), y), prev: months[monthKey(y - 1, m)] || 0, day: false });
            };
            let a, b;
            if (period === 'month') {
                const y = today.getFullYear(), m = today.getMonth();
                a = iso(new Date(y, m, 1)); b = iso(today);
                for (let d = 1; d <= today.getDate(); d++) {
                    const k = `${monthKey(y, m)}-${String(d).padStart(2, '0')}`;
                    const sameDay = Object.entries(days).filter(([dd]) => dd.slice(5) === k.slice(5) && Number(dd.slice(0, 4)) < y && (!since || Number(dd.slice(0, 4)) >= since));
                    const yearsWithData = new Set(Object.keys(days).map((dd) => dd.slice(0, 4)).filter((yy) => Number(yy) < y && (!since || Number(yy) >= since))).size;
                    bars.push({ x: String(d), label: `${d} de ${mLong[m]}`, v: days[k] || 0, avg: yearsWithData ? sameDay.reduce((t, [, v]) => t + v, 0) / yearsWithData : null, prev: days[`${y - 1}${k.slice(4)}`] || 0, day: true });
                }
            } else if (period === '5y') {
                const y0 = today.getFullYear() - 4; a = `${y0}-01-01`; b = iso(today);
                const years = {}; Object.entries(days).forEach(([d, v]) => { const y = Number(d.slice(0, 4)); years[y] = (years[y] || 0) + v; });
                for (let y = y0; y <= today.getFullYear(); y++) {
                    const prevYears = Object.entries(years).filter(([yy]) => Number(yy) < y && Number(yy) < today.getFullYear() && (!since || Number(yy) >= since)).map(([, v]) => v);
                    bars.push({ x: String(y), label: y === today.getFullYear() ? `${y} (até hoje)` : String(y), v: years[y] || 0, avg: prevYears.length ? prevYears.reduce((p, q) => p + q, 0) / prevYears.length : null, prev: years[y - 1] || 0, day: false });
                }
            } else {
                let start, end;
                if (period === '12m') { start = new Date(today.getFullYear(), today.getMonth() - 11, 1); end = today; }
                else if (period === 'season') { start = R.season.start ? new Date(R.season.start + 'T12:00:00') : new Date(today.getFullYear(), 0, 1); end = R.season.end ? new Date(Math.min(new Date(R.season.end + 'T12:00:00'), today)) : today; }
                else { start = fromInput.value ? new Date(fromInput.value + 'T12:00:00') : new Date(today.getFullYear(), 0, 1); end = toInput.value ? new Date(toInput.value + 'T12:00:00') : today; }
                if (end < start) [start, end] = [end, start];
                a = iso(start); b = iso(end);
                const spanDays = (end - start) / 864e5;
                if (period === 'custom' && spanDays <= 62) {
                    for (let d = new Date(start); d <= end; d.setDate(d.getDate() + 1)) { const k = iso(d); bars.push({ x: String(d.getDate()), label: `${d.getDate()} de ${mLong[d.getMonth()]}`, v: days[k] || 0, avg: null, prev: days[`${d.getFullYear() - 1}${k.slice(4)}`] || 0, day: true }); }
                } else {
                    for (let d = new Date(start.getFullYear(), start.getMonth(), 1); d <= end; d.setMonth(d.getMonth() + 1)) addMonth(d.getFullYear(), d.getMonth(), d.getFullYear() === today.getFullYear() && d.getMonth() === today.getMonth());
                }
            }
            return { bars, a, b, days };
        };
        const render = () => {
            const { bars, a, b, days } = build();
            const cmpVals = cmp === 'none' ? null : bars.map((x) => (cmp === 'avg' ? x.avg : x.prev));
            const top = Math.max(1, ...bars.map((x) => x.v), ...(cmpVals || []).filter((v) => v != null)) * 1.15;
            const chart = $('[data-db-r-chart]', rainModal);
            chart.style.setProperty('--n', bars.length);
            chart.innerHTML = `<div class="db-rain-yaxis">${[1, .75, .5, .25, 0].map((t) => `<span>${Math.round(top * t)}</span>`).join('')}</div><div class="db-rain-plot">${bars.map((x, i) => {
                const c = cmpVals ? cmpVals[i] : null;
                const isHeavy = x.day && x.v >= heavy;
                return `<div class="db-rain-col" data-i="${i}">${c != null && c > 0 ? `<span class="dh-r-ghost" style="height:${c / top * 100}%"></span>` : ''}<span class="db-rain-bar${isHeavy ? ' is-heavy' : ''}" style="height:${Math.max(0.5, x.v / top * 100)}%;animation-delay:${Math.min(i, 30) * 18}ms"></span><span class="db-rain-x">${esc(x.x)}</span></div>`;
            }).join('')}</div><div class="dh-r-tip" aria-hidden="true"></div>`;
            const plotEl = $('.db-rain-plot', chart), tipEl = $('.dh-r-tip', chart);
            const showTip = (col) => {
                const i = Number(col.dataset.i), x = bars[i], c = cmpVals ? cmpVals[i] : null;
                $$('.db-rain-col', chart).forEach((el) => el.classList.toggle('is-hov', el === col));
                plotEl.classList.add('is-hover');
                tipEl.innerHTML = `<small>${esc(x.label)}</small><b>${mmFmt(x.v)}</b>${c != null ? `<span>${cmp === 'avg' ? 'Média' : 'Ano anterior'}: ${mmFmt(c)}</span>` : ''}`;
                const cr = chart.getBoundingClientRect(), r = col.getBoundingClientRect();
                const tallest = Math.max(x.v, c || 0) / top * r.height;
                const half = tipEl.offsetWidth / 2;
                tipEl.style.left = Math.max(half, Math.min(cr.width - half, r.left - cr.left + r.width / 2)) + 'px';
                tipEl.style.top = Math.max(0, r.bottom - cr.top - tallest - tipEl.offsetHeight - 10) + 'px';
                tipEl.classList.add('is-on');
            };
            $$('.db-rain-col', chart).forEach((col) => {
                col.addEventListener('mouseenter', () => showTip(col));
                col.addEventListener('click', () => showTip(col));
            });
            chart.onmouseleave = () => { plotEl.classList.remove('is-hover'); tipEl.classList.remove('is-on'); $$('.db-rain-col.is-hov', chart).forEach((el) => el.classList.remove('is-hov')); };
            const total = bars.reduce((t, x) => t + x.v, 0);
            const cmpTotal = cmpVals && cmpVals.some((v) => v != null) ? cmpVals.reduce((t, v) => t + (v || 0), 0) : null;
            const diff = cmpTotal ? (total / cmpTotal - 1) * 100 : null;
            const inRange = Object.entries(days).filter(([d]) => d >= a && d <= b);
            const rainy = inRange.filter(([, v]) => v >= Math.max(rainyMin, 0.01)).length;
            const maxDay = inRange.reduce((m, e) => (e[1] > m[1] ? e : m), ['', 0]);
            const lastRain = Object.entries(days).filter(([d, v]) => v >= Math.max(rainyMin, 0.01) && d <= iso(today)).map(([d]) => d).sort().pop();
            const sinceDays = lastRain ? Math.round((today - new Date(lastRain + 'T12:00:00')) / 864e5) : null;
            const fmtDate = (d) => (d ? `${d.slice(8, 10)}/${d.slice(5, 7)}/${d.slice(0, 4)}` : '—');
            const stat = (l, v, s = '', cls = '', box = '') => `<div class="${box}"><dt>${l}</dt><dd class="${cls}">${v}</dd><dd class="dh-sub">${s || '&nbsp;'}</dd></div>`;
            $('[data-db-r-stats]', rainModal).innerHTML = stat('Total no período', mmFmt(total), `${bars.length} ${bars[0] && bars[0].day ? 'dias' : period === '5y' ? 'anos' : 'meses'}`, '', 'is-main')
                + stat(cmp === 'prev' ? 'Ano anterior' : 'Média histórica', cmpTotal == null ? '—' : mmFmt(cmpTotal), cmp === 'none' ? 'sem comparação' : 'mesmo período')
                + stat('Diferença', diff == null ? '—' : (diff >= 0 ? '+' : '') + Math.round(diff) + '%', diff == null ? '' : diff >= 0 ? 'acima' : 'abaixo', diff == null ? '' : diff >= 0 ? 'is-up' : 'is-down')
                + stat('Dias com chuva', String(rainy), `≥ ${rainyMin.toLocaleString('pt-BR')} mm`)
                + stat('Maior chuva', maxDay[1] ? mmFmt(maxDay[1]) : '—', fmtDate(maxDay[0]))
                + stat('Sem chuva há', sinceDays == null ? '—' : sinceDays === 0 ? 'hoje choveu' : `${sinceDays} dia(s)`, lastRain ? 'último: ' + fmtDate(lastRain) : '');
            $('[data-db-r-cmp-legend]', rainModal).hidden = cmp === 'none';
            $('[data-db-r-cmp-name]', rainModal).textContent = cmp === 'avg' ? 'Média histórica' : 'Ano anterior';
            const list = recs().slice().sort((x, y) => (x.d < y.d ? 1 : -1)).slice(0, 5);
            $('[data-db-r-records]', rainModal).innerHTML = list.length ? list.map((r) => `<div class="db-rain-rec"><span class="db-rain-rec-mm"><strong>${Number(r.mm).toLocaleString('pt-BR', { maximumFractionDigits: 1 })}</strong><small>mm</small></span><span class="min-w-0"><span class="db-inbox-title">${fmtDate(r.d)}</span><span class="db-muted block">${esc([r.src, r.notes].filter(Boolean).join(' · ') || 'Registro manual')}</span></span></div>`).join('') : '<p class="db-muted">Nenhum registro de chuva.</p>';
        };
        const pick = (attr, setter) => $$(`[${attr}]`, rainModal).forEach((btn) => btn.addEventListener('click', () => {
            $$(`[${attr}]`, rainModal).forEach((x) => x.setAttribute('aria-pressed', x === btn ? 'true' : 'false'));
            smooth(rainModal, () => { setter(btn.getAttribute(attr)); render(); });
        }));
        pick('data-db-r-period', (v) => { period = v; $('[data-db-r-custom]', rainModal).hidden = v !== 'custom'; });
        pick('data-db-r-cmp', (v) => { cmp = v; });
        gaugeSel.addEventListener('change', () => { gauge = gaugeSel.value; render(); });
        [fromInput, toInput].forEach((el) => el.addEventListener('change', render));
        const settingsForm = $('[data-db-r-settings]', rainModal), mainSide = $('[data-db-r-main-side]', rainModal);
        $('[data-db-r-settings-open]', rainModal)?.addEventListener('click', () => smooth(rainModal, () => { settingsForm.hidden = false; mainSide.hidden = true; }));
        $$('[data-db-r-settings-close]', rainModal).forEach((b2) => b2.addEventListener('click', () => smooth(rainModal, () => { settingsForm.hidden = true; mainSide.hidden = false; settingsForm.reset(); })));
        $$('[data-db-rain-open]').forEach((b2) => b2.addEventListener('click', () => { rainModal.showModal(); render(); }));
        $$('[data-db-rain-close]', rainModal).forEach((b2) => b2.addEventListener('click', () => rainModal.close()));
        rainModal.addEventListener('click', (e) => { if (e.target === rainModal) rainModal.close(); });
    }

    // Janela da agenda completa
    const agendaModal = document.getElementById('db-agenda-modal');
    if (agendaModal) {
        const allowed = new Set(D.agendaTypes || []);
        const events = (D.agenda || []).filter((e) => allowed.has(e.type));
        const T = { app: ['Aplicações', 'Aplicação', '#446a36', '#eef7ed', '#294127'], pay: ['Pagamentos', 'Pagamento', '#b42318', '#fef3f2', '#912018'], rec: ['Recebimentos', 'Recebimento', '#1f7a3a', '#e3f1df', '#1f5a22'], maint: ['Manutenção', 'Manutenção', '#5b6660', '#eef1ed', '#3c4741'] };
        const TD = { app: ['#1D2A1D', '#9BCB6B'], pay: ['#2C1715', '#F4A097'], rec: ['#12261A', '#7FD69B'], maint: ['#1A231F', '#A3ADA6'] };
        const isDark = () => document.documentElement.dataset.sfTheme === 'dark';
        const statusLabel = { plan: 'Programada', late: 'Atrasada', done: 'Concluída' };
        const today = new Date(D.today + 'T12:00:00');
        const iso = (d) => `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
        const mLong = ['janeiro', 'fevereiro', 'março', 'abril', 'maio', 'junho', 'julho', 'agosto', 'setembro', 'outubro', 'novembro', 'dezembro'];
        const wd = ['Domingo', 'Segunda-feira', 'Terça-feira', 'Quarta-feira', 'Quinta-feira', 'Sexta-feira', 'Sábado'];
        let view = new Date(today.getFullYear(), today.getMonth(), 1), sel = iso(today), type = 'all';
        const filtered = () => events.filter((e) => type === 'all' || e.type === type);
        const render = (dir) => {
            const y = view.getFullYear(), m = view.getMonth();
            $('[data-db-a-title]', agendaModal).textContent = `${mLong[m][0].toUpperCase()}${mLong[m].slice(1)} de ${y}`;
            const types = ['all', ...Object.keys(T).filter((k) => allowed.has(k))];
            $('[data-db-a-filters]', agendaModal).innerHTML = types.map((k) => {
                const n = events.filter((e) => k === 'all' || e.type === k).length;
                const color = k === 'all' ? (isDark() ? '#E8EDE9' : '#16201a') : T[k][2];
                return `<button type="button" class="db-a-chip" aria-pressed="${type === k}" data-type="${k}"><i style="background:${type === k ? '#fff' : color}"></i>${k === 'all' ? 'Todas' : T[k][0]} <span>${n}</span></button>`;
            }).join('');
            $$('[data-type]', agendaModal).forEach((b2) => b2.addEventListener('click', () => { type = b2.dataset.type; smooth(agendaModal, () => render()); }));
            const first = new Date(y, m, 1).getDay(), days = new Date(y, m + 1, 0).getDate();
            const list = filtered();
            let html = '';
            for (let i = 0; i < first; i++) html += '<span class="db-a-cell is-empty"></span>';
            for (let d = 1; d <= days; d++) {
                const key = `${y}-${String(m + 1).padStart(2, '0')}-${String(d).padStart(2, '0')}`;
                const evs = list.filter((e) => e.date === key);
                const chips = evs.slice(0, 2).map((e) => { const t = T[e.type]; const late = e.status === 'late'; const dk = isDark(); return `<span class="db-a-ev${e.status === 'done' ? ' is-done' : ''}" style="background:${late ? (dk ? '#2A2110' : '#fff0e8') : (dk ? TD[e.type][0] : t[3])};color:${late ? (dk ? '#F2BD5C' : '#b43c0b') : (dk ? TD[e.type][1] : t[4])}"><i style="background:${late ? '#d9480f' : t[2]}"></i><span>${esc(e.title)}</span></span>`; }).join('');
                html += `<button type="button" class="db-a-cell${key === sel ? ' is-selected' : ''}${key < iso(today) ? ' is-past' : ''}" data-day="${key}" aria-label="${d} de ${mLong[m]}, ${evs.length} atividade(s)"><span class="db-a-num${key === iso(today) ? ' is-today' : ''}">${d}</span>${chips}${evs.length > 2 ? `<span class="db-a-more">+${evs.length - 2}</span>` : ''}</button>`;
            }
            const grid = $('[data-db-a-grid]', agendaModal);
            grid.innerHTML = html;
            grid.classList.remove('is-slide-l', 'is-slide-r');
            if (dir && !reduce) { grid.getBoundingClientRect(); grid.classList.add(dir > 0 ? 'is-slide-r' : 'is-slide-l'); }
            $$('[data-day]', grid).forEach((b2) => b2.addEventListener('click', () => { sel = b2.dataset.day; smooth(agendaModal, () => render()); }));
            const sd = new Date(sel + 'T12:00:00');
            $('[data-db-a-weekday]', agendaModal).textContent = wd[sd.getDay()] + (sel === iso(today) ? ' · hoje' : '');
            $('[data-db-a-day-title]', agendaModal).textContent = `${sd.getDate()} de ${mLong[sd.getMonth()]}`;
            const dayList = list.filter((e) => e.date === sel);
            $('[data-db-a-day-list]', agendaModal).innerHTML = dayList.length ? dayList.map((e) => {
                const t = T[e.type];
                const action = e.type === 'app' && e.status !== 'done'
                    ? `<form method="post" action="/fertilizacao/agendamentos/${e.schedule_id}/concluir"><input type="hidden" name="csrf_token" value="${esc(D.csrf)}"><input type="hidden" name="redirect_to" value="${esc(D.redirectTo)}"><button class="sf-btn sf-btn-primary db-btn-sm">Concluir</button></form>`
                    : (e.type === 'pay' || e.type === 'rec') && e.status !== 'done' ? `<a class="sf-btn sf-btn-primary db-btn-sm" href="${esc(e.link)}">${e.type === 'pay' ? 'Pagar' : 'Confirmar'}</a>` : '';
                return `<article class="db-a-item${e.status === 'late' ? ' is-late' : ''}"><div class="db-a-item-type"><i style="background:${t[2]}"></i>${t[1]}<span class="db-cal-pill is-${e.status}">${statusLabel[e.status]}</span></div><p class="db-inbox-title">${esc(e.title)}</p><p class="db-muted">${esc(e.meta)}</p><div class="db-cal-actions">${action}<a class="sf-btn sf-btn-secondary db-btn-sm" href="${esc(e.link)}">Abrir</a></div></article>`;
            }).join('') : '<p class="db-cal-empty">Nada programado neste dia.</p>';
        };
        $('[data-db-a-prev]', agendaModal).addEventListener('click', () => smooth(agendaModal, () => { view = new Date(view.getFullYear(), view.getMonth() - 1, 1); render(-1); }));
        $('[data-db-a-next]', agendaModal).addEventListener('click', () => smooth(agendaModal, () => { view = new Date(view.getFullYear(), view.getMonth() + 1, 1); render(1); }));
        $('[data-db-a-today]', agendaModal).addEventListener('click', () => { view = new Date(today.getFullYear(), today.getMonth(), 1); sel = iso(today); smooth(agendaModal, () => render()); });
        $$('[data-db-agenda-open]').forEach((b2) => b2.addEventListener('click', () => { agendaModal.showModal(); render(); }));
        $$('[data-db-agenda-close]', agendaModal).forEach((b2) => b2.addEventListener('click', () => agendaModal.close()));
        agendaModal.addEventListener('click', (e) => { if (e.target === agendaModal) agendaModal.close(); });
    }

    // Sincronização diária da cotação do CEPEA pelo navegador (mantida do Dashboard anterior)
    (() => {
        if (!market || !D.csrf) return;
        const syncKey = `sisfarm:cepea-browser-sync:${new Date().toISOString().slice(0, 10)}`;
        try { if (sessionStorage.getItem(syncKey) === 'done') return; } catch (e) { return; }
        const parseNumber = (value) => { const n = Number.parseFloat(String(value || '').replace(/[^\d,.-]/g, '').replace(/\./g, '').replace(',', '.')); return Number.isFinite(n) ? n : null; };
        const normalizeDate = (value) => { const p = String(value || '').trim().split('/'); return p.length === 3 ? `${p[2].padStart(4, '0')}-${p[1].padStart(2, '0')}-${p[0].padStart(2, '0')}` : ''; };
        const currentMax = () => Object.values(D.quoteDates || {}).filter(Boolean).sort().pop() || '';
        const parseWidget = (doc) => Array.from(doc?.querySelectorAll('tr') || []).map((row) => {
            const cells = Array.from(row.querySelectorAll('td')).map((c) => c.textContent.trim());
            if (cells.length < 3) return null;
            const quote_date = normalizeDate(cells[0]), price_brl = parseNumber(cells[2]);
            const product = cells[1].normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase();
            return quote_date && price_brl ? { quote_type: product.includes('robusta') || product.includes('conillon') ? 'robusta' : 'arabica', quote_date, price_brl } : null;
        }).filter(Boolean);
        const submit = async (quotes) => {
            if (!quotes.length || (quotes.map((q) => q.quote_date).sort().pop() || '') <= currentMax()) return;
            const response = await fetch('/api/dashboard/cotacao-cafe/sincronizar-navegador', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ csrf_token: D.csrf, quotes }) });
            const payload = await response.json().catch(() => ({}));
            if (!response.ok || !payload.ok) return;
            try { sessionStorage.setItem(syncKey, 'done'); } catch (e) { /* segue */ }
            location.reload();
        };
        const frame = document.createElement('iframe');
        frame.className = 'hidden';
        frame.setAttribute('aria-hidden', 'true');
        frame.srcdoc = `<!doctype html><html><body><script src="https://www.cepea.org.br/br/widgetproduto.js.php?fonte=arial&tamanho=10&largura=400px&corfundo=dbd6b2&cortexto=333333&corlinha=ede7bf&id_indicador%5B%5D=23&id_indicador%5B%5D=24"><\/script></body></html>`;
        frame.addEventListener('load', () => {
            window.setTimeout(() => {
                try { submit(parseWidget(frame.contentDocument || frame.contentWindow?.document)).finally(() => frame.remove()); } catch (e) { frame.remove(); }
            }, 900);
        }, { once: true });
        document.body.appendChild(frame);
    })();
})();
