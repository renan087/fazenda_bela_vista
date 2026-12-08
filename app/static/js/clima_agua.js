/* Clima e Água: formulários (chuva e irrigação em 3 passos), gaveta de detalhe, previsão e filtros. */
(() => {
    'use strict';
    const dataEl = document.getElementById('cw-data');
    if (!dataEl) return;
    let DATA = {};
    try { DATA = JSON.parse(dataEl.textContent || '{}'); } catch (e) { DATA = {}; }
    const PAGE = DATA.page || {};
    const CAN_WRITE = !!window.CW_CAN_WRITE;
    const PLOTS = {};
    (DATA.plots || []).forEach((p) => { PLOTS[p.id] = p; });

    // ------------------------------------------------------------ utilidades
    const $ = (sel, root = document) => root.querySelector(sel);
    const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));
    const fmt = (n, d = 1) => Number(n || 0).toLocaleString('pt-BR', { minimumFractionDigits: d, maximumFractionDigits: d });
    const hm = (min) => { const t = Math.round(min || 0); return `${Math.floor(t / 60)}h${String(t % 60).padStart(2, '0')}`; };
    const brDate = (iso) => (iso ? iso.split('-').reverse().join('/') : '');
    const norm = (s) => String(s || '').toLowerCase().normalize('NFD').replace(/[̀-ͯ]/g, '');
    const h = (tag, attrs, ...children) => {
        const node = document.createElement(tag);
        Object.entries(attrs || {}).forEach(([k, v]) => {
            if (v === null || v === undefined || v === false) return;
            if (k === 'class') node.className = v;
            else if (k === 'style') node.setAttribute('style', v);
            else if (k.startsWith('on')) node.addEventListener(k.slice(2), v);
            else node.setAttribute(k, v === true ? '' : v);
        });
        children.flat().forEach((c) => {
            if (c === null || c === undefined || c === false) return;
            node.appendChild(typeof c === 'string' || typeof c === 'number' ? document.createTextNode(String(c)) : c);
        });
        return node;
    };
    const status = (total, need, irrigated) => {
        const pct = need > 0 ? total / need : 1;
        if (pct >= 0.9) return { label: 'Em dia', cls: 'is-ok' };
        if (!irrigated) return { label: 'Depende da chuva', cls: 'is-neutral' };
        if (pct >= 0.6) return { label: 'Atenção', cls: 'is-err' };
        return { label: 'Precisa de água', cls: 'is-crit' };
    };
    const reduceMotion = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;

    // ------------------------------------------------------------ rolagem e camadas
    const layers = [];
    const syncLock = () => { document.documentElement.style.overflow = layers.length ? 'hidden' : ''; document.body.style.overflow = layers.length ? 'hidden' : ''; };
    const pushLayer = (layer) => { layers.push(layer); syncLock(); };
    const popLayer = (layer) => { const i = layers.indexOf(layer); if (i >= 0) layers.splice(i, 1); syncLock(); };
    document.addEventListener('keydown', (e) => {
        if (e.key !== 'Escape' || !layers.length) return;
        e.preventDefault();
        layers[layers.length - 1].close();
    });

    // ------------------------------------------------------------ máscara numérica (1250 -> 12,50)
    const bindMask = (input, get, set) => {
        const toEnd = () => { const go = () => { try { const n = input.value.length; input.setSelectionRange(n, n); } catch (e) { /* tipo sem seleção */ } }; go(); requestAnimationFrame(go); };
        const paint = (focused) => {
            const v = get();
            input.value = v ? fmt(v, 2) : (focused ? '0,00' : '');
            input.classList.toggle('is-empty', !v);
        };
        input.addEventListener('focus', () => { paint(true); toEnd(); });
        input.addEventListener('click', toEnd);
        input.addEventListener('keyup', toEnd);
        input.addEventListener('blur', () => paint(false));
        input.addEventListener('input', () => {
            const digits = input.value.replace(/\D/g, '').replace(/^0+/, '').slice(0, 7);
            set(digits ? parseInt(digits, 10) / 100 : 0);
            paint(true);
            toEnd();
        });
        return paint;
    };

    // ------------------------------------------------------------ janela genérica
    const makeModal = (name) => {
        const wrap = $(`[data-cw-modal="${name}"]`);
        if (!wrap) return null;
        let opener = null;
        const layer = {
            wrap,
            open() {
                opener = document.activeElement;
                wrap.hidden = false;
                pushLayer(layer);
                wrap.scrollTop = 0;
            },
            close() {
                wrap.hidden = true;
                popLayer(layer);
                if (layer.onClose) layer.onClose();
                if (opener && opener.focus) opener.focus();
            },
        };
        wrap.addEventListener('mousedown', (e) => { if (e.target === wrap) layer.close(); });
        $$('[data-cw-close]', wrap).forEach((b) => b.addEventListener('click', () => layer.close()));
        return layer;
    };

    // ------------------------------------------------------------ seleção de talhões
    const makePicker = (root, onChange) => {
        if (!root) return null;
        const rows = $$('[data-cw-prow]', root);
        const master = $('[data-cw-master]', root);
        const masterLbl = $('[data-cw-master-lbl]', root);
        const count = $('[data-cw-count]', root);
        const search = $('[data-cw-psearch]', root);
        const empty = $('[data-cw-pempty]', root);
        let single = false;
        const checks = () => rows.map((r) => $('[data-cw-pcheck]', r));
        const visible = () => rows.filter((r) => !r.hidden);
        const selected = () => checks().filter((c) => c.checked).map((c) => parseInt(c.value, 10));
        const refresh = () => {
            const vis = visible().map((r) => $('[data-cw-pcheck]', r));
            const on = vis.filter((c) => c.checked).length;
            if (master) {
                master.checked = vis.length > 0 && on === vis.length;
                master.indeterminate = on > 0 && on < vis.length;
            }
            if (masterLbl) masterLbl.textContent = master && master.checked ? 'Desmarcar todos' : 'Marcar todos';
            const total = selected().length;
            if (count) count.textContent = `${total} de ${rows.length}`;
            rows.forEach((r) => r.classList.toggle('is-on', $('[data-cw-pcheck]', r).checked));
            if (empty) empty.hidden = vis.length > 0;
            onChange && onChange(selected());
        };
        rows.forEach((r) => {
            const c = $('[data-cw-pcheck]', r);
            c.addEventListener('change', () => {
                if (single && c.checked) checks().forEach((o) => { if (o !== c) o.checked = false; });
                refresh();
            });
        });
        if (master) {
            master.addEventListener('change', () => {
                const vis = visible().map((r) => $('[data-cw-pcheck]', r));
                const all = vis.length > 0 && vis.every((c) => c.checked);
                vis.forEach((c) => { c.checked = !all; });
                refresh();
            });
        }
        if (search) {
            search.addEventListener('input', () => {
                const q = norm(search.value.trim());
                rows.forEach((r) => { r.hidden = !!q && !norm(r.dataset.search).includes(q); });
                refresh();
            });
            search.addEventListener('keydown', (e) => { if (e.key === 'Enter') e.preventDefault(); });
        }
        return {
            rows,
            selected,
            refresh,
            set(ids) { const set = new Set((ids || []).map(Number)); checks().forEach((c) => { c.checked = set.has(parseInt(c.value, 10)); }); refresh(); },
            setSingle(v) { single = v; const head = $('[data-cw-master-row]', root); if (head) head.hidden = v; },
            clearSearch() { if (search) { search.value = ''; rows.forEach((r) => { r.hidden = false; }); } refresh(); },
            selectWhere(fn) { visible().forEach((r) => { $('[data-cw-pcheck]', r).checked = fn(r); }); refresh(); },
        };
    };

    // ------------------------------------------------------------ passos (rodapé e indicador)
    const setStep = (modal, step) => {
        $$('[data-cw-step]', modal.wrap).forEach((s) => { s.hidden = Number(s.dataset.cwStep) !== step; });
        $$('.cw-step', modal.wrap).forEach((s, i) => {
            s.classList.toggle('is-on', i + 1 === step);
            s.classList.toggle('is-done', i + 1 < step);
        });
        const show = { back: step === 2, cancel: step === 1, next: step === 1, confirm: step === 2, again: step === 3, list: step === 3 };
        Object.entries(show).forEach(([k, v]) => { const b = $(`[data-cw-act="${k}"]`, modal.wrap); if (b) b.hidden = !v; });
        modal.wrap.scrollTop = 0;
    };

    const impactTable = (rows) => {
        const box = document.createDocumentFragment();
        box.appendChild(h('div', { class: 'cw-impact-head' }, h('span', {}, 'Talhão'), h('span', {}, 'Antes'), h('span', {}), h('span', {}, 'Depois')));
        rows.forEach((x) => {
            box.appendChild(h('div', { class: 'cw-impact-row' },
                h('span', {}, h('b', {}, x.name), h('small', {}, x.sub)),
                h('span', { class: 'cw-iv' }, h('b', {}, `${fmt(x.before)} mm`), h('span', { class: `cw-chip ${x.st0.cls}` }, x.st0.label)),
                h('span', { class: 'cw-arrow', 'aria-hidden': 'true' }, '→'),
                h('span', { class: 'cw-iv' }, h('b', { class: x.color }, `${fmt(x.after)} mm`), h('span', { class: `cw-chip ${x.st1.cls}` }, x.st1.label))));
        });
        const dot = (cls, label, txt) => h('span', {}, h('i', { class: cls }), h('b', {}, label), ` ${txt}`);
        box.appendChild(h('div', { class: 'cw-impact-help' },
            dot('is-ok-dot', 'Em dia', '90% ou mais'), dot('is-err-dot', 'Atenção', '60% a 89%'), dot('is-crit-dot', 'Precisa de água', 'abaixo de 60%')));
        return box;
    };

    const dayChips = (root, state, onChange) => {
        const other = $('[data-cw-date-other]', root);
        const chips = $$('[data-cw-day]', root);
        const paint = () => {
            chips.forEach((c) => { const on = c.dataset.cwDay === state.day; c.classList.toggle('is-on', on); c.setAttribute('aria-pressed', on ? 'true' : 'false'); });
            if (other) other.hidden = state.day !== 'outra';
        };
        chips.forEach((c) => c.addEventListener('click', () => {
            state.day = c.dataset.cwDay;
            paint();
            if (state.day === 'outra' && other) other.focus();
            onChange && onChange();
        }));
        if (other) other.addEventListener('change', () => onChange && onChange());
        return {
            paint,
            iso() { return state.day === 'hoje' ? DATA.today : state.day === 'ontem' ? DATA.yesterday : (other && other.value) || ''; },
            label() {
                if (state.day === 'hoje') return `Hoje, ${brDate(DATA.today).slice(0, 5)}`;
                if (state.day === 'ontem') return `Ontem, ${brDate(DATA.yesterday).slice(0, 5)}`;
                return brDate(other && other.value) || '—';
            },
            setIso(iso) {
                if (iso === DATA.today) state.day = 'hoje';
                else if (iso === DATA.yesterday) state.day = 'ontem';
                else { state.day = 'outra'; if (other) other.value = iso; }
                paint();
            },
        };
    };

    const doneTitles = {
        chuva: 'Chuva registrada', 'chuva-editada': 'Alterações salvas',
        irrigacao: 'Irrigação registrada', 'irrigacao-editada': 'Alterações salvas',
    };

    // ------------------------------------------------------------ formulário de chuva
    const rain = (() => {
        const modal = makeModal('chuva');
        if (!modal) return null;
        const w = modal.wrap;
        const form = $('[data-cw-form="chuva"]', w);
        const st = { mm: 0, day: 'hoje', where: 'fazenda', open: false, needMsg: false, edit: null, step: 1 };
        const mmInput = $('[data-cw-mask="mm"]', w);
        const paintMm = bindMask(mmInput, () => st.mm, (v) => { st.mm = v; if (v) st.needMsg = false; render(); });
        const days = dayChips(w, st, () => render());
        const picker = makePicker($('[data-cw-picker="chuva"]', w), () => render());
        const nextBtn = $('[data-cw-act="next"]', w);
        const whereInputs = $$('[data-cw-where]', w);

        const targets = () => {
            if (st.where === 'fazenda') return { ids: [], all: true };
            if (st.where === 'talhoes') return { ids: picker ? picker.selected() : [], all: false };
            const input = whereInputs.find((i) => i.value === st.where);
            return { ids: (input && input.dataset.cwIds ? input.dataset.cwIds.split(',').map(Number) : []), all: false };
        };
        const whereLabel = () => {
            if (st.where === 'fazenda') return 'Fazenda inteira';
            const t = targets();
            if (st.where === 'talhoes') {
                const names = t.ids.map((id) => (PLOTS[id] || {}).name).filter(Boolean);
                return names.length > 2 ? `${names.length} talhões` : names.join(' e ') || '—';
            }
            const input = whereInputs.find((i) => i.value === st.where);
            return input ? input.closest('label').querySelector('b').textContent : '—';
        };
        const compact = () => st.where === 'talhoes' && !st.open && st.mm > 0 && !st.edit;

        function render() {
            const isCompact = compact();
            const top = $('[data-cw-rtop]', w);
            const sum = $('[data-cw-rsum]', w);
            top.classList.toggle('is-closed', isCompact);
            top.setAttribute('aria-hidden', isCompact ? 'true' : 'false');
            sum.classList.toggle('is-closed', !isCompact);
            sum.setAttribute('aria-hidden', isCompact ? 'false' : 'true');
            $('[data-cw-rsum-mm]', w).textContent = `${fmt(st.mm, 2)} mm`;
            $('[data-cw-rsum-day]', w).textContent = `· ${days.label()}`;
            $$('[data-cw-where-wrap]', w).forEach((wrap) => {
                const key = wrap.dataset.cwWhereWrap;
                const editHidden = st.edit && wrap.hasAttribute('data-cw-new-only');
                const hide = editHidden || (isCompact && key !== st.where);
                wrap.classList.toggle('is-closed', hide);
                wrap.setAttribute('aria-hidden', hide ? 'true' : 'false');
                $$('input', wrap).forEach((i) => { i.tabIndex = hide ? -1 : 0; });
            });
            whereInputs.forEach((i) => { i.checked = i.value === st.where; i.closest('.cw-opt').classList.toggle('is-on', i.checked); });
            $('[data-cw-more]', w).hidden = !isCompact;
            const pk = $('[data-cw-picker="chuva"]', w);
            if (pk) pk.hidden = st.where !== 'talhoes';
            const lbl = $('[data-cw-talhoes-lbl]', w);
            if (lbl) lbl.textContent = st.edit ? 'Um talhão' : 'Escolher talhões';
            $('[data-cw-mm-msg]', w).hidden = !(st.needMsg && !st.mm);
            const t = targets();
            const dayOk = !!days.iso();
            nextBtn.disabled = !(st.mm > 0 && dayOk && (st.where === 'fazenda' || t.ids.length > 0));
        }

        whereInputs.forEach((input) => input.addEventListener('change', () => {
            if (!input.checked) return;
            st.where = input.value;
            if (st.where === 'talhoes' && !st.mm && !st.edit) {
                st.open = true;
                st.needMsg = true;
                render();
                setTimeout(() => { mmInput.focus(); mmInput.scrollIntoView({ block: 'center', behavior: reduceMotion ? 'auto' : 'smooth' }); }, 30);
                return;
            }
            st.open = false;
            st.needMsg = false;
            render();
        }));
        mmInput.addEventListener('blur', () => {
            if (st.needMsg === false && st.where === 'talhoes' && st.mm > 0 && st.open && !st.edit && st._fromMsg) { st.open = false; st._fromMsg = false; render(); }
        });
        mmInput.addEventListener('input', () => { if (st.where === 'talhoes' && st.open) st._fromMsg = true; });
        $$('[data-cw-expand]', w).forEach((b) => b.addEventListener('click', () => { st.open = true; render(); }));

        const fillReview = () => {
            $('[data-cw-kv="mm"]', w).replaceChildren(document.createTextNode(fmt(st.mm, 2)), h('em', {}, 'mm'));
            $('[data-cw-kv="day"]', w).textContent = days.label();
            $('[data-cw-kv="where"]', w).textContent = whereLabel();
            $('[data-cw-kv="src"]', w).textContent = $('[data-cw-src]', w).value;
            $('[data-cw-strong]', w).hidden = st.mm < (DATA.heavy_mm || 30);
            const t = targets();
            const list = (t.all ? (DATA.plots || []) : t.ids.map((id) => PLOTS[id]).filter(Boolean));
            const rows = list.map((p) => {
                const isSame = st.edit && st.edit.plot_id === p.id && st.edit.iso === days.iso();
                const before = Math.max(0, p.total - (isSame ? st.edit.mm : 0));
                const after = before + st.mm;
                return { name: p.name, sub: p.setor || p.type_label, before, after, color: 'cw-c-blue',
                    st0: status(before, p.need, p.irrigated), st1: status(after, p.need, p.irrigated) };
            });
            const box = $('[data-cw-impact]', w);
            box.replaceChildren(rows.length ? impactTable(rows) : h('p', { class: 'cw-impact-help' }, 'Nenhum talhão cadastrado para mostrar o balanço.'));
        };

        const fillHidden = () => {
            $('[data-cw-h="mm"]', w).value = st.mm.toFixed(2);
            $('[data-cw-h="date"]', w).value = days.iso();
            const box = $('[data-cw-h="plots"]', w);
            box.replaceChildren();
            const t = targets();
            if (st.edit) {
                box.appendChild(h('input', { type: 'hidden', name: 'plot_id', value: t.all ? '' : String(t.ids[0] || '') }));
            } else {
                t.ids.forEach((id) => box.appendChild(h('input', { type: 'hidden', name: 'plot_ids', value: String(id) })));
            }
        };

        $('[data-cw-act="next"]', w).addEventListener('click', () => { if (nextBtn.disabled) return; fillReview(); st.step = 2; setStep(modal, 2); });
        $('[data-cw-act="back"]', w).addEventListener('click', () => { st.step = 1; setStep(modal, 1); });
        $('[data-cw-act="cancel"]', w).addEventListener('click', () => modal.close());
        $('[data-cw-act="again"]', w).addEventListener('click', () => api.open());
        form.addEventListener('submit', (e) => {
            if (st.step !== 2) { e.preventDefault(); return; }
            fillHidden();
            $('[data-cw-act="confirm"]', w).disabled = true;
        });

        const api = {
            open(opts = {}) {
                st.mm = opts.mm || 0; st.where = 'fazenda'; st.open = false; st.needMsg = false; st._fromMsg = false; st.edit = opts.edit || null; st.step = 1;
                form.action = st.edit ? `/pluviometria/${st.edit.id}/editar` : '/pluviometria';
                $('[data-cw-title]', w).textContent = st.edit ? 'Editar leitura de chuva' : 'Registrar chuva';
                $('[data-cw-act="confirm"]', w).textContent = st.edit ? 'Salvar alterações' : 'Confirmar chuva';
                $('[data-cw-act="confirm"]', w).disabled = false;
                $$('[data-cw-new-only]', w).forEach((n) => { if (!n.hasAttribute('data-cw-where-wrap')) n.hidden = !!st.edit; });
                if (picker) { picker.setSingle(!!st.edit); picker.clearSearch(); picker.set([]); }
                $('[data-cw-src]', w).value = (st.edit && st.edit.source && st.edit.source !== '—') ? st.edit.source : 'Pluviômetro';
                $('[data-cw-notes]', w).value = st.edit ? (st.edit.notes || '') : '';
                days.setIso(st.edit ? st.edit.iso : DATA.today);
                if (st.edit && st.edit.plot_id) { st.where = 'talhoes'; picker && picker.set([st.edit.plot_id]); }
                if (opts.where) st.where = opts.where;
                paintMm(false);
                render();
                setStep(modal, 1);
                modal.open();
                setTimeout(() => mmInput.focus(), 40);
            },
            done(kind) {
                api.open();
                $('[data-cw-done-title]', w).textContent = doneTitles[kind] || 'Pronto';
                st.step = 3;
                setStep(modal, 3);
            },
        };
        return api;
    })();

    // ------------------------------------------------------------ formulário de irrigação
    const irr = (() => {
        const modal = makeModal('irr');
        if (!modal) return null;
        const w = modal.wrap;
        const form = $('[data-cw-form="irr"]', w);
        const st = { day: 'hoje', mode: 'tempo', minutes: 120, vol: 0, edit: null, step: 1, dist: 'auto', man: {} };
        const nextBtn = $('[data-cw-act="next"]', w);
        const days = dayChips(w, st, () => render());
        const picker = makePicker($('[data-cw-picker="irr"]', w), () => render());
        const volInput = $('[data-cw-mask="vol"]', w);
        const paintVol = volInput ? bindMask(volInput, () => st.vol, (v) => { st.vol = v; render(); }) : () => {};

        // Hidrômetro com vários talhões: o total é dividido (mesma regra do servidor, em centésimos de litro).
        const flowOf = (p) => Number(p.flow_lph) || 0;
        const autoOk = (ps) => ps.length > 0 && ps.every((p) => flowOf(p) > 0);
        const splitAuto = (ps, liters) => {
            const total = Math.round(liters * 100);
            const sum = ps.reduce((a, p) => a + flowOf(p), 0);
            const raw = ps.map((p) => total * flowOf(p) / sum);
            const parts = raw.map((r) => Math.floor(r));
            const rest = total - parts.reduce((a, b) => a + b, 0);
            raw.map((r, i) => [r - parts[i], i]).sort((a, b) => b[0] - a[0] || a[1] - b[1]).slice(0, rest).forEach(([, i]) => { parts[i] += 1; });
            return parts.map((c) => c / 100);
        };
        const selPlots = () => (picker ? picker.selected() : []).map((id) => PLOTS[id]).filter(Boolean);
        const distMode = (ps) => (autoOk(ps) ? st.dist : 'manual');
        const manCents = (ps) => ps.reduce((a, p) => a + Math.round((st.man[p.id] || 0) * 100), 0);
        const calc = () => {
            const ps = selPlots();
            const multi = st.mode === 'volume' && ps.length > 1;
            const auto = multi && distMode(ps) === 'auto';
            const autoL = auto ? splitAuto(ps, st.vol * 1000) : null;
            const flowSum = ps.reduce((a, p) => a + flowOf(p), 0);
            return ps.map((p, i) => {
                let liters = 0; let minutes = 0; let missing = false;
                if (st.mode === 'tempo') {
                    if (p.flow_lph) { liters = p.flow_lph * st.minutes / 60; minutes = st.minutes; } else missing = true;
                } else if (!multi) {
                    liters = st.vol * 1000;
                    minutes = p.flow_lph ? liters / p.flow_lph * 60 : 0;
                } else if (auto) {
                    liters = autoL[i];
                    minutes = flowSum ? st.vol * 1000 / flowSum * 60 : 0;
                } else {
                    liters = (st.man[p.id] || 0) * 1000;
                    minutes = p.flow_lph ? liters / p.flow_lph * 60 : 0;
                    missing = !liters;
                }
                const mm = p.area > 0 ? liters / (p.area * 10000) : 0;
                return { p, liters, minutes, mm, missing };
            });
        };
        const renderDist = () => {
            const box = $('[data-cw-dist]', w);
            if (!box) return true;
            const ps = selPlots();
            const multi = st.mode === 'volume' && ps.length > 1;
            box.hidden = !multi;
            if (!multi) return true;
            const can = autoOk(ps);
            const mode = distMode(ps);
            $$('[data-cw-distmode]', w).forEach((b) => {
                const on = b.dataset.cwDistmode === mode;
                b.classList.toggle('is-on', on);
                b.setAttribute('aria-pressed', on ? 'true' : 'false');
                if (b.dataset.cwDistmode === 'auto') b.disabled = !can;
            });
            const hint = $('[data-cw-dist-hint]', w);
            const warn = $('[data-cw-dist-warn]', w);
            const noFlow = ps.filter((p) => !flowOf(p)).map((p) => p.name);
            // Sem vazão em algum talhão: aviso âmbar com o caminho para cadastrar (em vez da dica cinza).
            hint.hidden = !can;
            warn.hidden = can;
            hint.textContent = mode === 'auto'
                ? 'Cada talhão recebe uma parte proporcional à vazão, como se todos ficassem ligados o mesmo tempo.'
                : 'Informe quanto foi para cada talhão. A soma precisa fechar com o total.';
            $('[data-cw-dist-warn-text]', w).textContent = `${noFlow.join(', ')} ${noFlow.length === 1 ? 'está' : 'estão'} sem vazão cadastrada, então a divisão automática não dá. Informe quanto foi para cada talhão.`;
            const list = $('[data-cw-dist-list]', w);
            const sum = $('[data-cw-dist-sum]', w);
            list.hidden = mode !== 'manual';
            sum.hidden = mode !== 'manual';
            if (mode !== 'manual') return st.vol > 0;
            const key = ps.map((p) => p.id).join(',');
            if (list.dataset.key !== key) {
                list.dataset.key = key;
                list.replaceChildren(...ps.map((p) => {
                    const input = h('input', { type: 'text', inputmode: 'numeric', autocomplete: 'off', placeholder: '0,00', 'aria-label': `Volume do ${p.name}, em m³` });
                    const paint = bindMask(input, () => st.man[p.id] || 0, (v) => { st.man[p.id] = v; render(); });
                    paint(false);
                    return h('label', { class: 'cw-field' },
                        h('span', { class: 'cw-label' }, p.name, ' ', h('small', {}, p.flow_lph ? `${fmt(p.flow_lph / 1000, 1)} m³/h` : 'sem vazão')),
                        h('span', { class: 'cw-big is-sm' }, input, h('span', {}, 'm³')));
                }));
            }
            const total = Math.round(st.vol * 100);
            const got = manCents(ps);
            const gap = total - got;
            const closed = gap === 0 && total > 0;
            sum.classList.toggle('is-ok', closed);
            sum.classList.toggle('is-err', !closed && total > 0);
            sum.classList.toggle('is-neutral', total <= 0);
            $('[data-cw-dist-fill]', w).style.width = `${total > 0 ? Math.min(100, (got / total) * 100) : 0}%`;
            $('[data-cw-dist-sum-text]', w).textContent = total <= 0 ? 'Informe primeiro o total do hidrômetro.'
                : closed ? `Soma confere: ${fmt(total / 100, 2)} m³`
                    : `Distribuído ${fmt(got / 100, 2)} de ${fmt(total / 100, 2)} m³ · ${gap > 0 ? 'faltam' : 'sobram'} ${fmt(Math.abs(gap) / 100, 2)} m³`;
            return total > 0 && gap === 0 && ps.every((p) => (st.man[p.id] || 0) > 0);
        };

        function render() {
            $$('[data-cw-mode]', w).forEach((b) => { const on = b.dataset.cwMode === st.mode; b.classList.toggle('is-on', on); b.setAttribute('aria-pressed', on ? 'true' : 'false'); });
            $$('[data-cw-mode-box]', w).forEach((b) => { b.hidden = b.dataset.cwModeBox !== st.mode; });
            const time = $('[data-cw-time]', w);
            if (time) time.textContent = hm(st.minutes);
            const longCount = $('[data-cw-count-long]', w);
            const sel = picker ? picker.selected() : [];
            if (longCount && picker) longCount.textContent = `${sel.length} ${sel.length === 1 ? 'talhão marcado' : 'talhões marcados'} de ${picker.rows.length}`;
            const rows = calc();
            const box = $('[data-cw-icalc]', w);
            if (box) {
                box.hidden = rows.length === 0;
                box.replaceChildren(...rows.map((x) => h('div', { class: 'cw-impact-row is-2' },
                    h('span', {}, h('b', {}, x.p.name), h('small', {}, x.missing ? 'Sem vazão cadastrada: informe pelo hidrômetro (m³)' : `${fmt(x.liters / 1000, 1)} m³${x.minutes ? ' · ' + hm(x.minutes) : ''}`)),
                    h('b', { class: x.missing ? 'cw-c-red' : 'cw-c-green' }, x.missing ? '—' : `${fmt(x.mm, 1)} mm`))));
            }
            const distOk = renderDist();
            const ok = rows.length > 0 && !!days.iso() && (st.mode === 'tempo' ? rows.every((x) => !x.missing) && st.minutes > 0 : st.vol > 0 && distOk);
            nextBtn.disabled = !ok;
        }

        $$('[data-cw-mode]', w).forEach((b) => b.addEventListener('click', () => { st.mode = b.dataset.cwMode; render(); if (st.mode === 'volume' && volInput) volInput.focus(); }));
        $$('[data-cw-distmode]', w).forEach((b) => b.addEventListener('click', () => { if (b.disabled) return; st.dist = b.dataset.cwDistmode; render(); }));
        $$('[data-cw-min]', w).forEach((b) => b.addEventListener('click', () => { st.minutes = Math.min(720, Math.max(15, st.minutes + Number(b.dataset.cwMin))); render(); }));
        const needy = $('[data-cw-needy]', w);
        if (needy && picker) needy.addEventListener('click', () => picker.selectWhere((r) => r.dataset.needy === '1'));

        const fillReview = () => {
            const rows = calc();
            $('[data-cw-kv="day"]', w).textContent = days.label();
            const total = rows.reduce((a, x) => a + x.liters, 0) / 1000;
            $('[data-cw-kv="vol"]', w).replaceChildren(document.createTextNode(fmt(total, total < 10 ? 1 : 0)), h('em', {}, 'm³'));
            const list = rows.map((x) => {
                const isSame = st.edit && st.edit.plot_id === x.p.id;
                const before = Math.max(0, x.p.total - (isSame ? st.edit.mm : 0));
                const after = before + x.mm;
                return { name: x.p.name, sub: `+${fmt(x.mm, 1)} mm · ${fmt(x.liters / 1000, 1)} m³`, before, after, color: 'cw-c-green',
                    st0: status(before, x.p.need, true), st1: status(after, x.p.need, true) };
            });
            $('[data-cw-impact]', w).replaceChildren(impactTable(list));
        };
        const fillHidden = () => {
            const rows = calc();
            $('[data-cw-h="date"]', w).value = days.iso();
            $('[data-cw-h="mode"]', w).value = st.mode;
            $('[data-cw-h="vol"]', w).value = st.mode === 'volume' ? st.vol.toFixed(2) : '';
            const first = rows[0];
            $('[data-cw-h="min"]', w).value = String(Math.max(1, Math.round(st.mode === 'tempo' ? st.minutes : (first && first.minutes) || (st.edit ? st.edit.minutes : 0) || 1)));
            $('[data-cw-h="liters"]', w).value = st.mode === 'volume' && first ? first.liters.toFixed(2) : '';
            const ps = selPlots();
            const manual = st.mode === 'volume' && ps.length > 1 && distMode(ps) === 'manual';
            $('[data-cw-h="dist"]', w).value = manual ? 'manual' : 'auto';
            const box = $('[data-cw-h="plots"]', w);
            box.replaceChildren(
                ...(picker ? picker.selected() : []).map((id) => h('input', { type: 'hidden', name: 'plot_id', value: String(id) })),
                ...(manual ? ps.map((p) => h('input', { type: 'hidden', name: `plot_liters_${p.id}`, value: ((st.man[p.id] || 0) * 1000).toFixed(2) })) : []),
            );
        };
        $('[data-cw-act="next"]', w).addEventListener('click', () => { if (nextBtn.disabled) return; fillReview(); st.step = 2; setStep(modal, 2); });
        $('[data-cw-act="back"]', w).addEventListener('click', () => { st.step = 1; setStep(modal, 1); });
        $('[data-cw-act="cancel"]', w).addEventListener('click', () => modal.close());
        $('[data-cw-act="again"]', w).addEventListener('click', () => api.open());
        form.addEventListener('submit', (e) => {
            if (st.step !== 2) { e.preventDefault(); return; }
            fillHidden();
            $('[data-cw-act="confirm"]', w).disabled = true;
        });

        const api = {
            open(opts = {}) {
                st.edit = opts.edit || null; st.step = 1; st.vol = 0; st.dist = 'auto'; st.man = {};
                const distList = $('[data-cw-dist-list]', w);
                if (distList) distList.dataset.key = '';
                st.mode = st.edit && !(PLOTS[st.edit.plot_id] || {}).flow_lph ? 'volume' : 'tempo';
                st.minutes = st.edit ? Math.max(15, st.edit.minutes || 120) : 120;
                if (st.edit && st.mode === 'volume') st.vol = st.edit.m3 || 0;
                form.action = st.edit ? `/irrigacao/${st.edit.id}/editar` : '/irrigacao';
                $('[data-cw-title]', w).textContent = st.edit ? 'Editar turno de irrigação' : 'Registrar irrigação';
                $('[data-cw-act="confirm"]', w).textContent = st.edit ? 'Salvar alterações' : 'Confirmar irrigação';
                $('[data-cw-act="confirm"]', w).disabled = false;
                $$('[data-cw-new-only]', w).forEach((n) => { n.hidden = !!st.edit; });
                $('[data-cw-notes]', w).value = st.edit ? (st.edit.notes || '') : '';
                if (picker) {
                    picker.setSingle(!!st.edit);
                    picker.clearSearch();
                    const pre = st.edit ? [st.edit.plot_id] : (opts.plots || []);
                    picker.set(pre.filter((id) => (PLOTS[id] || {}).can_irrigate || (st.edit && id === st.edit.plot_id)));
                }
                days.setIso(st.edit ? st.edit.iso : DATA.today);
                paintVol(false);
                render();
                setStep(modal, 1);
                modal.open();
            },
            done(kind) {
                api.open();
                $('[data-cw-done-title]', w).textContent = doneTitles[kind] || 'Pronto';
                st.step = 3;
                setStep(modal, 3);
            },
        };
        return api;
    })();

    const alerts = makeModal('alertas');

    // ------------------------------------------------------------ gaveta de detalhe
    const drawer = (() => {
        const panel = $('[data-cw-drawer]');
        const bg = $('[data-cw-drawer-bg]');
        if (!panel) return null;
        let opener = null; let activeRow = null;
        const layer = {
            close() {
                panel.hidden = true; bg.hidden = true; popLayer(layer);
                if (activeRow) activeRow.classList.remove('is-on');
                if (opener && opener.focus) opener.focus();
            },
        };
        bg.addEventListener('click', () => layer.close());
        $('[data-cw-dr-close]', panel).addEventListener('click', () => layer.close());
        const kv = (pairs) => h('div', { class: 'cw-dkv' }, pairs.map(([k, v, cls]) => h('div', {}, h('span', {}, k), h('b', { class: cls || null }, v))));
        const show = ({ kicker, title, sub, body, foot, row }) => {
            opener = document.activeElement;
            if (activeRow) activeRow.classList.remove('is-on');
            activeRow = row || null;
            if (activeRow) activeRow.classList.add('is-on');
            $('[data-cw-dr-kicker]', panel).textContent = kicker;
            $('[data-cw-dr-title]', panel).textContent = title;
            $('[data-cw-dr-sub]', panel).textContent = sub || '';
            $('[data-cw-dr-body]', panel).replaceChildren(...body);
            $('[data-cw-dr-foot]', panel).replaceChildren(...foot);
            panel.hidden = false; bg.hidden = false;
            if (!layers.includes(layer)) pushLayer(layer);
            setTimeout(() => $('[data-cw-dr-close]', panel).focus(), 30);
        };
        const del = (url, what) => {
            const q = `Excluir ${what}? Não dá para desfazer.`;
            (window.sfConfirm ? window.sfConfirm({ title: q }) : Promise.resolve(window.confirm(q))).then((yes) => {
                if (!yes) return;
                const f = $('[data-cw-delete]');
                f.action = url;
                f.submit();
            });
        };
        return {
            close: () => layer.close(),
            plot(id, row) {
                const p = (PAGE.plots || {})[id];
                if (!p) return;
                const need = DATA.need_day || 3.5;
                const mini = h('div', { class: 'cw-mini', role: 'img', 'aria-label': 'Chuva e irrigação por dia nos últimos 15 dias' },
                    h('span', { class: 'cw-mini-need', style: `bottom: ${Math.min(100, need / 20 * 100)}%` }),
                    (p.series || []).map((x) => h('div', { class: 'cw-mini-col', title: x.tip }, h('i', { class: 'is-r', style: `height: ${x.rh}%` }), h('i', { class: 'is-g', style: `height: ${x.ih}%` }))));
                const body = [
                    h('div', { class: `cw-note ${p.status.cls === 'is-crit' ? 'is-err' : p.status.cls}` }, h('p', {}, h('b', {}, `${p.status.label}. `), p.advice)),
                    h('div', {},
                        h('div', { class: 'cw-sec-head' }, h('b', {}, 'Água dia a dia · 15 dias'), h('span', { class: 'cw-legend' }, h('span', { class: 'cw-leg' }, h('i', { class: 'is-blue' }), 'Chuva'), h('span', { class: 'cw-leg' }, h('i', { class: 'is-green' }), 'Irrigação'))),
                        mini,
                        h('div', { class: 'cw-mini-lbl' }, h('span', {}, '15 dias atrás'), h('span', {}, `Linha laranja: consumo do café (${fmt(need)} mm/dia)`), h('span', {}, 'Hoje'))),
                    kv([['Chuva', `${fmt(p.rain)} mm`, 'cw-c-blue'], ['Irrigação', `${fmt(p.irr)} mm`, 'cw-c-green'], ['Total recebido', `${fmt(p.total)} de ${fmt(p.need, 0)} mm`], ['Água em falta', `${fmt(p.gap)} mm`]]),
                    kv([['Sistema', p.type_label], ['Área', `${fmt(p.area)} ha`], ['Vazão', p.flow_lph ? `${fmt(p.flow_lph / 1000)} m³/h` : 'Não cadastrada'], ['Última irrigação', p.last_irr || '—']]),
                    h('a', { href: '/setores', class: 'cw-btn is-sm is-ghost', style: 'align-self:flex-start' }, 'Editar sistema de irrigação em Setores'),
                ];
                const foot = [];
                if (p.irrigated && CAN_WRITE && irr) foot.push(h('button', { type: 'button', class: 'cw-btn is-primary', onclick: () => { layer.close(); irr.open({ plots: [Number(id)] }); } }, 'Registrar irrigação'));
                show({ kicker: 'Balanço do talhão', title: p.name, sub: `${p.setor ? p.setor + ' · ' : ''}últimos 15 dias`, body, foot, row });
            },
            rain(id, row) {
                const r = (PAGE.rain || {})[id];
                if (!r) return;
                const body = [
                    kv([['Chuva', `${fmt(r.mm, 1)} mm`, 'cw-c-blue'], ['Data', r.date], ['Onde', r.where], ['Como foi medida', r.source]]),
                    h('div', {}, h('b', {}, 'Entrou no balanço de'), h('p', { class: 'cw-sub' }, r.plot_id ? r.where : 'Todos os talhões da fazenda')),
                ];
                if (r.notes) body.push(h('div', {}, h('b', {}, 'Observação'), h('p', { class: 'cw-sub' }, r.notes)));
                body.push(h('sf-field-photos', { src: `/pluviometria/${r.id}/fotos`, 'data-title': `${fmt(r.mm, 1)} mm de chuva` }));
                const foot = [];
                if (CAN_WRITE) {
                    foot.push(h('button', { type: 'button', class: 'cw-btn is-danger', onclick: () => del(`/pluviometria/${r.id}/excluir`, 'esta leitura de chuva') }, 'Excluir'));
                    if (rain) foot.push(h('button', { type: 'button', class: 'cw-btn is-primary', onclick: () => { layer.close(); rain.open({ edit: r, mm: r.mm }); } }, 'Editar'));
                }
                show({ kicker: 'Leitura de chuva', title: `${fmt(r.mm, 1)} mm em ${r.date_short}`, sub: `${r.ago}${r.strong ? ' · chuva forte' : ''}`, body, foot, row });
            },
            irr(id, row) {
                const r = (PAGE.irr || {})[id];
                if (!r) return;
                const body = [kv([['Lâmina', `${fmt(r.mm, 1)} mm`, 'cw-c-green'], ['Volume', `${fmt(r.m3, 1)} m³`], ['Tempo ligado', r.time], ['Data', r.date]])];
                if (r.fert) body.push(h('div', { class: 'cw-note is-ok' }, h('p', {}, h('b', {}, 'Veio de uma fertirrigação. '), 'Para mudar este turno, edite a aplicação na Adubação — assim o adubo e a água ficam iguais.')));
                if (r.notes) body.push(h('div', {}, h('b', {}, 'Observação'), h('p', { class: 'cw-sub' }, r.notes)));
                const foot = [];
                if (r.fert) foot.push(h('a', { class: 'cw-btn is-primary', href: '/fertilizacao' }, 'Abrir na Adubação'));
                else if (CAN_WRITE) {
                    foot.push(h('button', { type: 'button', class: 'cw-btn is-danger', onclick: () => del(`/irrigacao/${r.id}/excluir`, 'este turno de irrigação') }, 'Excluir'));
                    if (irr && (PLOTS[r.plot_id] || {}).irrigated) foot.push(h('button', { type: 'button', class: 'cw-btn is-primary', onclick: () => { layer.close(); irr.open({ edit: r }); } }, 'Editar'));
                }
                show({ kicker: 'Turno de irrigação', title: r.plot, sub: `${r.date} · ${r.origin_label}`, body, foot, row });
            },
        };
    })();

    // ------------------------------------------------------------ gatilhos
    document.addEventListener('click', (e) => {
        const open = e.target.closest('[data-cw-open]');
        if (open) {
            const which = open.dataset.cwOpen;
            if (which === 'chuva' && rain) rain.open();
            else if (which === 'irr' && irr) irr.open();
            else if (which === 'alertas' && alerts) alerts.open();
            return;
        }
        const irrigate = e.target.closest('[data-cw-irrigate]');
        if (irrigate && irr) { irr.open({ plots: [Number(irrigate.dataset.cwIrrigate)] }); return; }
        const plotBtn = e.target.closest('[data-cw-plot]');
        if (plotBtn && drawer) { drawer.plot(plotBtn.dataset.cwPlot, plotBtn.closest('.cw-plot')); return; }
        const rainRow = e.target.closest('[data-cw-rain]');
        if (rainRow && drawer) { drawer.rain(rainRow.dataset.cwRain, rainRow); return; }
        const irrRow = e.target.closest('[data-cw-irr]');
        if (irrRow && drawer) { drawer.irr(irrRow.dataset.cwIrr, irrRow); }
    });

    // previsão: detalhe do dia
    const dayBtns = $$('[data-cw-dayidx]');
    dayBtns.forEach((b) => b.addEventListener('click', () => {
        const d = (PAGE.days || [])[Number(b.dataset.cwDayidx)];
        if (!d) return;
        dayBtns.forEach((o) => { o.classList.toggle('is-on', o === b); o.setAttribute('aria-pressed', o === b ? 'true' : 'false'); });
        const set = (k, v) => { const n = $(`[data-cw-dd="${k}"]`); if (n) n.textContent = v; };
        set('title', d.title); set('text', d.text); set('mm', `${fmt(d.mm, 0)} mm`); set('prob', `${d.prob}%`);
    }));

    // painel: filtro por setor
    const setorBtns = $$('[data-cw-setor]');
    setorBtns.forEach((b) => b.addEventListener('click', () => {
        setorBtns.forEach((o) => { o.classList.toggle('is-on', o === b); o.setAttribute('aria-pressed', o === b ? 'true' : 'false'); });
        $$('[data-cw-plot-setor]').forEach((row) => { row.hidden = !!b.dataset.cwSetor && row.dataset.cwPlotSetor !== b.dataset.cwSetor; });
    }));

    // filtros: envio automático do seletor
    $$('[data-cw-autosubmit]').forEach((s) => s.addEventListener('change', () => s.form && s.form.submit()));

    // botão "Período"
    $$('[data-cw-per]').forEach((root) => {
        const btn = $('[data-cw-per-btn]', root);
        const pop = $('[data-cw-per-pop]', root);
        const bg = $('[data-cw-per-bg]', root);
        const form = $('[data-cw-per-form]', root);
        const from = $('[data-cw-per-from]', root);
        const to = $('[data-cw-per-to]', root);
        const err = $('[data-cw-per-err]', root);
        const layer = { close() { pop.hidden = true; bg.hidden = true; btn.setAttribute('aria-expanded', 'false'); popLayer(layer); btn.focus(); } };
        const isPhone = () => window.matchMedia('(max-width: 639px)').matches;
        btn.addEventListener('click', () => {
            if (!pop.hidden) { layer.close(); return; }
            pop.hidden = false; bg.hidden = false; btn.setAttribute('aria-expanded', 'true');
            if (isPhone()) pushLayer(layer); else layers.push(layer);
            form.hidden = !root.querySelector('[data-cw-per-custom].is-on');
            const first = $('.cw-pop-opt.is-on', pop) || $('.cw-pop-opt', pop);
            if (first) first.focus();
        });
        bg.addEventListener('click', () => layer.close());
        $('[data-cw-per-custom]', root).addEventListener('click', () => { form.hidden = false; from.focus(); });
        $('[data-cw-per-cancel]', root).addEventListener('click', () => layer.close());
        const check = () => { const bad = from.value && to.value && from.value > to.value; err.hidden = !bad; return !bad; };
        from.addEventListener('change', check); to.addEventListener('change', check);
        form.addEventListener('submit', (e) => { if (!check()) e.preventDefault(); });
    });

    // aberturas automáticas: ?novo=1 e confirmação depois de salvar
    if (DATA.done) {
        const kind = DATA.done;
        try { const u = new URL(window.location.href); u.searchParams.delete('feito'); window.history.replaceState(null, '', u.toString()); } catch (e) { /* navegador antigo */ }
        if (kind.startsWith('chuva') && rain) rain.done(kind);
        else if (kind.startsWith('irrigacao') && irr) irr.done(kind);
    } else if (DATA.open === 'irr' && irr && CAN_WRITE) {
        irr.open({ plots: DATA.preselect ? [DATA.preselect] : [] });
    } else if (DATA.open === 'chuva' && rain && CAN_WRITE) {
        rain.open();
    }
})();
