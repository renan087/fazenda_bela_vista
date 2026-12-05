// Dashboard: previsao do tempo da fazenda (Open-Meteo; ECMWF principal, GFS/ICON so como reserva no backend).
(() => {
    const root = document.querySelector('[data-db-weather]');
    if (!root) return;
    const card = root.closest('.dh-card');
    const meta = card.querySelector('[data-db-wx-meta]');
    const src = card.querySelector('[data-db-wx-src]');
    const heavy = Number(root.dataset.heavy) || 30;
    let data = null;
    let timer = null;

    const esc = (v) => String(v ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
    const num = (v, d = 0) => Number(v).toLocaleString('pt-BR', { minimumFractionDigits: d, maximumFractionDigits: d });
    const mm = (v) => (v == null ? '—' : num(v, v > 0 && v < 10 ? 1 : 0));
    const today = new Date().toLocaleDateString('sv-SE');

    // Ícones animados (as cores e os movimentos ficam no styles.css, classes dh-wx-*)
    const RAYS = 'M16 2.5v3.5M16 26v3.5M2.5 16H6M26 16h3.5M6.5 6.5 9 9M23 23l2.5 2.5M6.5 25.5 9 23M23 9l2.5-2.5';
    const CLOUD = 'M9 25a5 5 0 0 1 .6-9.96A7 7 0 0 1 23 14.5 5.2 5.2 0 0 1 23 25Z';
    const ICONS = {
        sun: `<path class="dh-wx-ray" d="${RAYS}"/><circle class="dh-wx-sun is-pulse" cx="16" cy="16" r="6"/>`,
        partly: `<g transform="translate(1 -1) scale(.72)"><path class="dh-wx-ray" d="${RAYS}"/><circle class="dh-wx-sun" cx="16" cy="16" r="6"/></g><g transform="translate(3 3)"><path class="dh-wx-cloud" d="${CLOUD}"/></g>`,
        cloudy: `<g transform="translate(6 -5) scale(.8)"><path class="dh-wx-cloud is-back" d="${CLOUD}"/></g><g transform="translate(-1 2)"><path class="dh-wx-cloud" d="${CLOUD}"/></g>`,
        rain: `<g transform="translate(0 -5)"><path class="dh-wx-cloud is-rain" d="${CLOUD}"/></g><path class="dh-wx-drop" d="M10.5 23l-1.2 3.5"/><path class="dh-wx-drop" style="animation-delay:.35s" d="M16.5 23l-1.2 3.5"/><path class="dh-wx-drop" style="animation-delay:.7s" d="M22.5 23l-1.2 3.5"/>`,
        storm: `<g transform="translate(0 -5)"><path class="dh-wx-cloud is-storm" d="${CLOUD}"/></g><path class="dh-wx-bolt" d="M17.5 19.5l-4.5 6h3.5l-1.5 5 5.5-7h-3.5l2-4z"/><path class="dh-wx-drop" d="M9.5 23l-1.2 3.5"/><path class="dh-wx-drop" style="animation-delay:.5s" d="M24 23l-1.2 3.5"/>`,
    };
    const icon = (d) => {
        const p = d.precip ?? 0, prob = d.prob ?? 0;
        const kind = p >= heavy ? 'storm' : (p >= 1 || prob >= 60) ? 'rain' : prob >= 45 ? 'cloudy' : (p > 0 || prob >= 30) ? 'partly' : 'sun';
        const label = { storm: 'Chuva forte', rain: 'Chuva', cloudy: 'Nublado', partly: 'Sol entre nuvens', sun: 'Tempo firme' }[kind];
        return `<svg class="dh-wx-ico" viewBox="0 0 32 32" role="img" aria-label="${label}">${ICONS[kind]}</svg>`;
    };
    const empty = (html, iconPath) => `<div class="dh-wx-empty"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">${iconPath}</svg><div>${html}</div></div>`;
    const INFO = '<circle cx="12" cy="12" r="9"/><path d="M12 8h.01M11 12h1v4h1"/>';

    const FULL = { Seg: 'na segunda', Ter: 'na terça', Qua: 'na quarta', Qui: 'na quinta', Sex: 'na sexta', 'Sáb': 'no sábado', Dom: 'no domingo' };
    function renderForecast() {
        // Escala da semana: a barra de cada dia fica entre a mínima e a máxima.
        const his = data.days.map((d) => d.tmax).filter((v) => v != null), los = data.days.map((d) => d.tmin).filter((v) => v != null);
        const hi = his.length ? Math.max(...his) : 0, lo = los.length ? Math.min(...los) : 0, span = (hi - lo) || 1;
        const days = data.days.map((d, i) => {
            const p = d.precip, isToday = d.date === today, wd = isToday ? 'Hoje' : esc(d.weekday);
            const hv = p != null && p >= heavy, wet = p != null && p >= 0.5;
            const tip = `<b>${wd}</b> · ${p == null ? '—' : `${mm(p)} mm`}${d.prob == null ? '' : ` · ${num(d.prob)}% de chance`}${d.tmax == null ? '' : `<br><span>Máx. ${num(d.tmax)}°${d.tmin == null ? '' : ` · Mín. ${num(d.tmin)}°`}</span>`}`;
            const range = d.tmax == null || d.tmin == null ? '' : `<i style="top:${((hi - d.tmax) / span * 100).toFixed(1)}%;height:${Math.max(6, (d.tmax - d.tmin) / span * 100).toFixed(1)}%"></i>`;
            const pos = i === 0 ? ' is-start' : i === data.days.length - 1 ? ' is-end' : '';
            return `<div class="dh-wx-day${isToday ? ' is-today' : ''}${pos}" tabindex="0" style="animation-delay:${i * 60}ms">
                <span class="dh-wx-wd">${wd}</span>${icon(d)}
                <span class="dh-wx-t">${d.tmax == null ? '—' : `${num(d.tmax)}°`}</span>
                <span class="dh-wx-track" aria-hidden="true">${range}</span>
                <span class="dh-wx-t is-min">${d.tmin == null ? '—' : `${num(d.tmin)}°`}</span>
                <span class="dh-wx-mm${hv ? ' is-heavy' : wet ? '' : ' is-dry'}">${wet ? `${mm(p)} mm` : '—'}</span>
                ${d.prob == null ? '' : `<span class="dh-wx-prob${d.prob >= 45 ? ' is-likely' : ''}"><svg viewBox="0 0 8 10" aria-hidden="true"><path d="M4 .6C2.4 2.9.8 4.6.8 6.4a3.2 3.2 0 0 0 6.4 0C7.2 4.6 5.6 2.9 4 .6Z"/></svg>${num(d.prob)}%</span>`}
                <span class="dh-wx-tip" role="tooltip">${tip}</span></div>`;
        }).join('');
        const first = data.days.find((d) => (d.precip ?? 0) >= heavy);
        const alert = first ? `<div class="dh-wx-alert"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true"><path d="M12 3 2.5 20h19L12 3Z"/><path d="M12 10v4M12 17h.01"/></svg><span><b>Chuva forte ${first.date === today ? 'hoje' : `${FULL[first.weekday] || `na ${esc(first.weekday)}`}`}</b> · ${mm(first.precip)} mm previstos</span></div>` : '';
        return `${alert}<div class="dh-wx-days">${days}</div>`;
    }

    function render() {
        if (!data) return;
        const ok = data.status === 'ok' || data.status === 'stale';
        if (!ok) {
            meta.textContent = 'Previsão para os próximos 7 dias';
            src.hidden = true;
            if (data.status === 'no_farm') root.innerHTML = empty('Selecione uma fazenda no topo da página para ver a previsão do tempo.', INFO);
            else if (data.status === 'no_coords') root.innerHTML = empty(`A previsão usa a localização da fazenda no mapa. <a href="/fazendas?edit_id=${encodeURIComponent(data.farm_id)}">Desenhe o contorno da ${esc(data.farm)}</a> ou dos setores para ativar.`, '<path d="M12 21s-7-6.2-7-11.5a7 7 0 0 1 14 0C19 14.8 12 21 12 21Z"/><circle cx="12" cy="9.5" r="2.5"/>');
            else root.innerHTML = empty('Previsão do tempo indisponível no momento. Tentaremos de novo em alguns minutos. <button type="button" data-db-wx-retry>Tentar agora</button>', INFO);
            return;
        }
        meta.innerHTML = `Próximos 7 dias · <strong>${mm(data.total_precip)} mm</strong> previstos`;
        const hour = String(data.updated_at || '').split('às ')[1] || '';
        src.textContent = `Open-Meteo${hour ? ` · ${hour}` : ''}`;
        src.title = `Previsão Open-Meteo para ${data.farm || 'a fazenda'} · atualizada em ${data.updated_at || '—'}`;
        src.hidden = false;
        root.innerHTML = renderForecast()
            + (data.status === 'stale' ? '<p class="dh-wx-stale">Não foi possível atualizar agora; exibindo a última previsão disponível.</p>' : '');
    }

    async function load() {
        clearTimeout(timer);
        let next = 10 * 60;
        try {
            const res = await fetch('/api/dashboard/clima', { headers: { Accept: 'application/json' }, credentials: 'same-origin' });
            if (res.status === 403) { card.querySelector('[data-db-weather]').remove(); return; }
            data = res.ok ? await res.json() : { status: 'error' };
            if (data.next_refresh_seconds) next = data.next_refresh_seconds + 30;
        } catch (e) {
            data = data && (data.status === 'ok' || data.status === 'stale') ? { ...data, status: 'stale' } : { status: 'error' };
        }
        render();
        if (data.status !== 'no_farm' && data.status !== 'no_coords') timer = setTimeout(load, next * 1000);
    }

    root.addEventListener('click', (e) => { if (e.target.closest('[data-db-wx-retry]')) load(); });
    // Ao voltar para a aba depois de muito tempo, confere se ja passou da hora de atualizar.
    let hiddenAt = 0;
    document.addEventListener('visibilitychange', () => {
        if (document.hidden) hiddenAt = Date.now();
        else if (hiddenAt && Date.now() - hiddenAt > 30 * 60 * 1000) load();
    });
    load();
})();
