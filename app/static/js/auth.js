// Telas de acesso (login, cadastro, recuperação): pequenos comportamentos sem dependências.
(() => {
    const reduce = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;

    // Painel com foto: a "câmera" desliza do enquadramento anterior até o desta etapa.
    document.querySelectorAll('[data-au-aside]').forEach((aside) => {
        if (reduce) { aside.classList.add('is-on'); return; }
        setTimeout(() => aside.classList.add('is-on'), 120);
    });

    // Mostrar / esconder senha.
    document.querySelectorAll('[data-au-pw-toggle]').forEach((btn) => {
        const input = btn.parentElement.querySelector('input');
        if (!input) return;
        btn.addEventListener('click', () => {
            const show = input.type === 'password';
            input.type = show ? 'text' : 'password';
            btn.setAttribute('aria-pressed', show ? 'true' : 'false');
            btn.setAttribute('aria-label', show ? 'Esconder senha' : 'Mostrar senha');
            btn.querySelector('.au-eye')?.classList.toggle('is-hidden', show);
            btn.querySelector('.au-eyeoff')?.classList.toggle('is-hidden', !show);
            const label = btn.querySelector('[data-au-pw-label]');
            if (label) label.textContent = show ? 'Esconder' : 'Mostrar';
            input.focus({ preventScroll: true });
        });
    });

    // Aviso de Caps Lock ligado.
    document.querySelectorAll('[data-au-caps]').forEach((input) => {
        const msg = document.getElementById(input.dataset.auCaps);
        if (!msg) return;
        const check = (event) => {
            if (typeof event.getModifierState === 'function') msg.hidden = !event.getModifierState('CapsLock');
        };
        input.addEventListener('keydown', check);
        input.addEventListener('keyup', check);
        input.addEventListener('blur', () => { msg.hidden = true; });
    });

    // Força da senha + regras.
    const score = (v) => {
        let s = 0;
        if (v.length >= 8) s += 1;
        if (/[a-zA-Z]/.test(v) && /\d/.test(v)) s += 1;
        if (v.length >= 12) s += 1;
        if (/[^a-zA-Z0-9]/.test(v) || /[A-Z]/.test(v) && /[a-z]/.test(v)) s += 1;
        return v ? Math.max(1, s) : 0;
    };
    const LABELS = ['', 'Senha fraca', 'Pode melhorar', 'Senha boa', 'Senha forte'];
    const COLORS = ['', '#B42318', '#8A5A00', '#3E6B2A', '#1F7A3A'];
    document.querySelectorAll('[data-au-meter-for]').forEach((box) => {
        const input = document.getElementById(box.dataset.auMeterFor);
        if (!input) return;
        const meter = box.querySelector('.au-meter');
        const label = box.querySelector('[data-au-meter-label]');
        const rules = document.querySelectorAll(`[data-au-rule-for="${input.id}"]`);
        const update = () => {
            const v = input.value;
            const s = score(v);
            box.hidden = !v;
            meter.className = 'au-meter' + (s ? ' s' + s : '');
            label.textContent = LABELS[s];
            label.style.color = COLORS[s];
            rules.forEach((li) => {
                const ok = li.dataset.auRule === 'len' ? v.length >= Number(li.dataset.min || 8) : /[a-zA-Z]/.test(v) && /\d/.test(v);
                li.classList.toggle('ok', ok);
            });
        };
        input.addEventListener('input', update);
        update();
    });

    // Confirmação de senha.
    document.querySelectorAll('[data-au-match]').forEach((input) => {
        const other = document.getElementById(input.dataset.auMatch);
        const msg = document.getElementById(input.id + '-err');
        if (!other || !msg) return;
        const check = () => {
            const bad = Boolean(input.value) && input.value !== other.value;
            msg.hidden = !bad;
            input.classList.toggle('is-err', bad);
            input.setAttribute('aria-invalid', bad ? 'true' : 'false');
        };
        input.addEventListener('blur', check);
        input.addEventListener('input', () => { if (!msg.hidden) check(); });
        input.form?.addEventListener('submit', (event) => {
            check();
            if (!msg.hidden) { event.preventDefault(); input.focus(); }
        });
    });

    // Máscara de WhatsApp: (35) 99999-9999.
    document.querySelectorAll('[data-phone-mask]').forEach((input) => {
        input.addEventListener('input', () => {
            const d = input.value.replace(/\D/g, '').slice(0, 11);
            if (d.length < 3) { input.value = d ? '(' + d : ''; return; }
            const mid = d.length > 10 ? 5 : 4;
            input.value = '(' + d.slice(0, 2) + ') ' + d.slice(2, 2 + mid) + (d.length > 2 + mid ? '-' + d.slice(2 + mid) : '');
        });
    });

    // Código de 6 números em caixas separadas (o valor vai num campo escondido).
    document.querySelectorAll('[data-au-code]').forEach((wrap) => {
        const hidden = wrap.parentElement.querySelector('[data-au-code-value]');
        const boxes = [...wrap.querySelectorAll('.au-cd')];
        if (!hidden || !boxes.length) return;
        const sync = () => {
            hidden.value = boxes.map((b) => b.value).join('');
            boxes.forEach((b) => b.classList.toggle('is-fill', Boolean(b.value)));
        };
        const fill = (start, digits) => {
            digits.split('').forEach((d, i) => { if (boxes[start + i]) boxes[start + i].value = d; });
            sync();
            const next = boxes.find((b) => !b.value) || boxes[boxes.length - 1];
            next.focus();
            if (hidden.value.length === boxes.length && wrap.dataset.auCode === 'auto') hidden.form?.requestSubmit();
        };
        boxes.forEach((box, i) => {
            box.addEventListener('input', () => {
                const digits = box.value.replace(/\D/g, '');
                box.value = '';
                if (digits) fill(i, digits); else sync();
            });
            box.addEventListener('keydown', (event) => {
                if (event.key === 'Backspace' && !box.value && boxes[i - 1]) { boxes[i - 1].value = ''; boxes[i - 1].focus(); sync(); event.preventDefault(); }
                if (event.key === 'ArrowLeft' && boxes[i - 1]) boxes[i - 1].focus();
                if (event.key === 'ArrowRight' && boxes[i + 1]) boxes[i + 1].focus();
            });
            box.addEventListener('paste', (event) => {
                const digits = (event.clipboardData?.getData('text') || '').replace(/\D/g, '');
                if (!digits) return;
                event.preventDefault();
                fill(0, digits.slice(0, boxes.length));
            });
        });
    });

    // Contagem para reenviar (botão desativado até zerar).
    document.querySelectorAll('[data-au-countdown]').forEach((btn) => {
        let left = Number(btn.dataset.auCountdown || 0);
        const base = btn.dataset.auLabel || btn.textContent.trim();
        // Modo no texto: "Reenviar em 0:42" enquanto conta; depois aparece o botão "Enviar novo código".
        const wait = 'auInline' in btn.dataset ? btn.parentElement.querySelector('[data-au-wait]') : null;
        const tick = () => {
            if (wait) {
                const on = left > 0;
                wait.hidden = !on; btn.hidden = on; btn.disabled = on;
                if (on) { wait.textContent = `Reenviar em ${Math.floor(left / 60)}:${String(left % 60).padStart(2, '0')}`; left -= 1; setTimeout(tick, 1000); }
                return;
            }
            if (left <= 0) { btn.disabled = false; btn.textContent = base; return; }
            btn.disabled = true;
            btn.textContent = `${base} em ${Math.floor(left / 60)}:${String(left % 60).padStart(2, '0')}`;
            left -= 1;
            setTimeout(tick, 1000);
        };
        tick();
    });

    // Evita clique duplo nos formulários (mostra "carregando" no botão).
    document.querySelectorAll('form[data-au-busy]').forEach((form) => {
        form.addEventListener('submit', (event) => {
            if (event.defaultPrevented) return;
            const btn = form.querySelector('button[type="submit"], button:not([type])');
            if (!btn || btn.dataset.busy) return;
            btn.dataset.busy = '1';
            btn.classList.add('is-loading');
            btn.setAttribute('aria-busy', 'true');
            const label = btn.dataset.auBusyLabel;
            if (label) btn.innerHTML = '<span class="au-spin" aria-hidden="true"></span>' + label;
        });
    });

    // Entrar: depois de enviar, o quadro de etapas vai sendo conferido com calma até a página abrir.
    // "Entrando na fazenda": quadro com as 3 etapas e depois abre o sistema.
    const enter = (scope, url) => {
        scope.classList.add('is-busy');
        const btn = scope.querySelector('button[type=submit]');
        if (btn) { btn.disabled = true; btn.classList.add('is-loading'); btn.innerHTML = '<span class="au-spin" aria-hidden="true"></span>Entrando…'; }
        const rows = [...scope.querySelectorAll('.lc-row')];
        const bar = scope.querySelector('.lc-prog i');
        const plan = [[0, 0, 'act', 12], [700, 0, 'ok', 38], [700, 1, 'act', 38], [1700, 1, 'ok', 70], [1700, 2, 'act', 82]];
        plan.forEach(([t, i, cls, pct]) => setTimeout(() => {
            const row = rows[i];
            if (!row) return;
            row.classList.remove('act');
            row.classList.add(cls);
            if (cls === 'ok' && row.dataset.done) row.querySelector('.lc-tx').textContent = row.dataset.done;
            if (bar) bar.style.width = pct + '%';
        }, reduce ? 0 : t));
        // Sai um pouco depois de começar: a animação segue na tela enquanto o painel carrega.
        setTimeout(() => { window.location.href = url; }, reduce ? 0 : 1200);
    };
    // Envia o formulário sem sair da página para saber o destino. Erro: o servidor devolve a página
    // com a mensagem, que substitui esta. Falha de rede: devolve null (o chamador envia do jeito normal).
    const post = async (form) => {
        try {
            const res = await fetch(form.action, { method: 'POST', body: new FormData(form), credentials: 'same-origin', headers: { 'X-SF-Fetch': '1' } });
            if ((res.headers.get('content-type') || '').includes('application/json')) {
                const data = await res.json();
                if (data.redirect) return data.redirect;
            }
            const html = await res.text();
            document.open(); document.write(html); document.close();
            return '';
        } catch (_err) {
            return null;
        }
    };
    window.SFAuth = { enter, post };

    const login = document.querySelector('form[data-au-login]');
    if (login) {
        login.addEventListener('submit', async (event) => {
            if (login.dataset.native) return;
            event.preventDefault();
            if (login.classList.contains('is-sending')) return;
            login.classList.add('is-sending');
            login.setAttribute('aria-busy', 'true');
            login.querySelectorAll('input:not([type=hidden])').forEach((i) => { i.readOnly = true; });
            const btn = login.querySelector('[data-au-login-btn]');
            if (btn) {
                btn.classList.add('is-loading');
                btn.innerHTML = '<span class="au-spin" aria-hidden="true"></span>Entrando…';
            }
            const url = await post(login);
            if (url === null) { login.dataset.native = '1'; login.submit(); return; }
            if (!url) return;
            // Com verificação em duas etapas, a animação só aparece depois do código certo.
            if (new URL(url, window.location.href).pathname.startsWith('/login/verificacao')) window.location.href = url;
            else enter(login, url);
        });
        // Ao voltar pelo histórico, a página reaparece sem o estado de carregando.
        window.addEventListener('pageshow', (event) => { if (event.persisted) window.location.reload(); });
    }
})();
