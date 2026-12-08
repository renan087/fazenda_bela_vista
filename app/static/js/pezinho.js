(() => {
    // Pezinho: mascote da IA no canto da tela.
    const root = document.querySelector('[data-pzw]');
    if (!root) return;
    const $ = (sel) => root.querySelector(sel);
    const store = {
        get(k) { try { return localStorage.getItem(k); } catch (e) { return null; } },
        set(k, v) { try { localStorage.setItem(k, v); } catch (e) { /* sem armazenamento */ } },
        sget(k) { try { return sessionStorage.getItem(k); } catch (e) { return null; } },
        sset(k, v) { try { sessionStorage.setItem(k, v); } catch (e) { /* sem armazenamento */ } },
    };
    const today = new Date().toISOString().slice(0, 10);
    const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    try { localStorage.removeItem('sf-pz-hidden'); } catch (e) { /* versão antiga: "esconder por hoje" */ }
    const peeking = store.get('sf-pz-peek') === '1';
    root.hidden = false;

    const base = root.dataset.imgBase;
    const img = $('[data-pzw-img]');
    const fab = $('[data-pzw-fab]');
    const panel = $('[data-pzw-panel]');
    const scrim = $('[data-pzw-scrim]');
    const bubble = $('[data-pzw-bubble]');
    const head = $('[data-pzw-head]');
    const dot = $('[data-pzw-dot]');
    const available = root.dataset.available === 'true';
    const pending = root.dataset.pending;
    const name = root.dataset.name;
    const STATES = ['acenando', 'pronto', 'falando', 'pensando', 'alerta', 'comemorando', 'dormindo', 'zangado'];
    let current = '';
    let timer = null;
    let bubbleKind = '';

    const set = (state, ms, next) => {
        if (!STATES.includes(state)) return;
        clearTimeout(timer);
        if (state !== current) { img.src = `${base}${state}.svg`; current = state; root.dataset.state = state; }
        if (ms) timer = setTimeout(() => set(next || (available ? 'pronto' : 'dormindo')), ms);
    };
    // Pré-carrega as outras poses quando o navegador estiver livre.
    const preload = () => STATES.forEach((s) => { const i = new Image(); i.src = `${base}${s}.svg`; });
    (window.requestIdleCallback || ((fn) => setTimeout(fn, 1500)))(preload);

    // Balão de aviso: uma vez por dia, ou quando surge um rascunho novo.
    const showBubble = (text) => {
        $('[data-pzw-bubble-text]').innerHTML = text;
        bubble.hidden = false;
    };
    const hideBubble = () => { bubble.hidden = true; bubbleKind = ''; };
    const hello = new Date().getHours() < 12 ? 'Bom dia' : new Date().getHours() < 18 ? 'Boa tarde' : 'Boa noite';
    const who = name ? `${hello}, ${name.replace(/[<>&"]/g, '')}!` : `${hello}!`;

    set(available ? 'pronto' : 'dormindo');

    // Ao entrar, a tela vem primeiro: o Pezinho só puxa conversa depois de um tempo na sessão
    // e nunca enquanto o aviso de cookies estiver aberto.
    const INTRO_DELAY = 25000;
    let since = Number(store.sget('sf-pz-since'));
    if (!since) { since = Date.now(); store.sset('sf-pz-since', String(since)); }
    let introReady = false;
    const cookieOpen = () => !!document.getElementById('cookie-consent');
    const intro = () => {
        introReady = true;
        if (!available || store.get('sf-pz-peek') === '1' || isOpen() || !bubble.hidden) return;
        if (pending && store.sget('sf-pz-knocked') !== pending) {
            store.sset('sf-pz-knocked', pending);
            set('alerta', 6000);
            showBubble(`<b>${who}</b> Tem um lançamento esperando você confirmar.`);
        } else if (store.get('sf-pz-greeted') !== today) {
            store.set('sf-pz-greeted', today);
            set('acenando', 4500);
            showBubble(`<b>${who}</b> Precisa lançar alguma coisa? É só me chamar.`);
            setTimeout(hideBubble, 12000);
        } else {
            checkReminders();
        }
    };
    const waitIntro = () => {
        if (cookieOpen()) {
            document.addEventListener('sisfarm:cookies', () => setTimeout(waitIntro, 4000), { once: true });
            return;
        }
        const left = since + INTRO_DELAY - Date.now();
        if (left > 0) setTimeout(waitIntro, left);
        else intro();
    };
    setTimeout(waitIntro, Math.max(0, since + INTRO_DELAY - Date.now()));
    bubble.addEventListener('click', (e) => {
        if (e.target.closest('[data-pzw-dismiss]')) return;
        if (bubbleKind === 'reminder') {
            hideBubble();
            document.querySelector('[data-reminders-open]')?.click();
        } else open(true);
    });
    $('[data-pzw-dismiss]').addEventListener('click', (e) => { e.stopPropagation(); hideBubble(); });

    // Painel
    const isOpen = () => !panel.hidden;
    const open = (on) => {
        panel.hidden = !on;
        scrim.hidden = !on;
        root.classList.toggle('is-open', on);
        fab.setAttribute('aria-expanded', on ? 'true' : 'false');
        if (on) {
            hideBubble();
            if (available) set('falando', 2600);
            const input = $('[data-pzw-input]');
            if (input && window.matchMedia('(min-width: 640px)').matches) input.focus({ preventScroll: true });
        } else if (available && current !== 'pensando') {
            set('pronto');
        }
    };
    fab.addEventListener('click', () => open(!isOpen()));
    $('[data-pzw-close]').addEventListener('click', () => { open(false); fab.focus(); });
    scrim.addEventListener('click', () => open(false));
    document.addEventListener('keydown', (e) => { if (e.key === 'Escape' && isOpen()) { open(false); fab.focus(); } });
    // Botões que somem ao serem clicados (ex.: confirmar nova conversa) não contam como clique fora.
    document.addEventListener('click', (e) => { if (isOpen() && e.target.isConnected && !root.contains(e.target)) open(false); });

    // Esconder: ele desliza para fora e fica espiando na borda; um clique traz de volta.
    const peek = $('[data-pzw-peek]');
    const after = (ms, fn) => setTimeout(fn, reduced ? 0 : ms);
    const showPeek = (animate) => {
        fab.hidden = true; fab.classList.remove('is-leaving', 'is-returning');
        peek.hidden = false; peek.classList.remove('is-leaving');
        peek.classList.toggle('is-entering', animate);
        root.classList.add('is-peeking');
    };
    const hide = () => {
        open(false); hideBubble();
        store.set('sf-pz-peek', '1');
        fab.classList.add('is-leaving');
        after(450, () => showPeek(true));
    };
    const comeBack = () => {
        store.set('sf-pz-peek', '');
        peek.classList.remove('is-entering'); peek.classList.add('is-leaving');
        after(280, () => {
            peek.hidden = true; peek.classList.remove('is-leaving');
            root.classList.remove('is-peeking');
            fab.hidden = false; fab.classList.add('is-returning');
            if (available) set('acenando', 2600);
            after(650, () => fab.classList.remove('is-returning'));
            fab.focus({ preventScroll: true });
        });
    };
    $('[data-pzw-hide]').addEventListener('click', hide);
    peek.addEventListener('click', comeBack);
    if (peeking) showPeek(false);

    // Lembretes são conferidos apenas com a página visível e respeitam o Pezinho recolhido.
    let checkingReminders = false;
    let remindersStopped = !root.dataset.scope;
    let reminderTimer = null;
    const stopReminders = () => {
        remindersStopped = true;
        if (reminderTimer) { clearInterval(reminderTimer); reminderTimer = null; }
    };
    const checkReminders = async () => {
        if (remindersStopped || !introReady || checkingReminders || document.hidden || store.get('sf-pz-peek') === '1' || isOpen() || !bubble.hidden || !root.dataset.scope) return;
        checkingReminders = true;
        try {
            const url = `/mobile/assistente/pezinho/lembretes?context=${encodeURIComponent(root.dataset.scope)}`;
            const response = await fetch(url, {credentials: 'same-origin', cache: 'no-store'});
            if (!response.ok) {
                if (response.status === 400 || response.status === 401 || response.status === 403 || response.status === 409) stopReminders();
                return;
            }
            const data = await response.json();
            if (document.hidden || store.get('sf-pz-peek') === '1' || isOpen() || !bubble.hidden) return;
            const reminders = Array.isArray(data.reminders) ? data.reminders : [];
            const item = reminders.find((entry) => !store.sget(`sf-pz-reminder:${root.dataset.scope}:${entry.id}:${entry.due_version}:${entry.state}`));
            if (!item) return;
            store.sset(`sf-pz-reminder:${root.dataset.scope}:${item.id}:${item.due_version}:${item.state}`, '1');
            const text = $('[data-pzw-bubble-text]');
            text.replaceChildren();
            const title = document.createElement('b');
            title.textContent = item.state === 'vencido' ? 'Lembrete vencido' : 'Lembrete próximo';
            text.append(title, document.createTextNode(`: ${item.description} · ${item.time}. Toque para gerenciar.`));
            bubbleKind = 'reminder'; bubble.hidden = false;
            set(reduced ? 'pronto' : 'alerta', 6000);
        } catch (e) { /* A central de notificações continua disponível. */ }
        finally { checkingReminders = false; }
    };
    if (!remindersStopped) {
        reminderTimer = setInterval(checkReminders, 60000);
        document.addEventListener('visibilitychange', () => { if (!document.hidden) checkReminders(); });
    }

    // A conversa usa o mesmo motor e os mesmos rascunhos da página do assistente.
    const form = $('[data-pzw-form]');
    if (form) {
        const input = $('[data-pzw-input]');
        const body = $('[data-pzw-body]');
        const welcome = $('[data-pzw-welcome]');
        const messages = $('[data-pzw-messages]');
        const full = $('[data-pzw-full]');
        const send = $('[data-pzw-send]');
        const csrf = form.querySelector('[name="csrf_token"]').value;
        const key = `sf-pz-thread:${root.dataset.scope}`;
        let threadId = store.get(key) || '';
        let busy = false;
        let restored = false;
        const make = (tag, css, text) => {
            const element = document.createElement(tag);
            if (css) element.className = css;
            if (text != null) element.textContent = text;
            return element;
        };
        const scroll = () => { body.scrollTop = body.scrollHeight; };
        // mood: pose de reação ao fim do pedido (falando, alerta, comemorando, zangado); depois volta a "pronto".
        const setBusy = (on, mood) => {
            busy = on; send.disabled = on; input.readOnly = on;
            if (fileInput) fileInput.disabled = on;
            if (on) { set('pensando'); if (head) head.src = `${base}cabeca-pensando.svg`; return; }
            if (head) head.src = `${base}cabeca-pronto.svg`;
            if (!available) set('dormindo');
            else if (mood) set(mood, mood === 'alerta' ? 4500 : 3000);
            else set('pronto');
        };
        const moodOf = (data) => {
            const last = (data && data.messages || []).slice(-1)[0] || {};
            if (last.error) return 'zangado';
            if ((last.draft && last.draft.state === 'pending') || (last.team_draft && last.team_draft.state === 'pending')) return 'alerta';
            return 'falando';
        };
        const showError = (text) => { messages.append(make('p', 'pzw-error', text)); scroll(); };

        // Frases do Pezinho enquanto a resposta não chega
        const THINKING = [
            'Esticando as raízes até o estoque...', 'Fazendo fotossíntese nas ideias...', 'Regando o raciocínio...',
            'Contando as cerejas, uma por uma...', 'Balançando as folhas pra pensar melhor...', 'Perguntando pra minhoca do vaso...',
            'Tirando o barro das luvas...', 'Puxando água lá do fundo do vaso...', 'Conferindo se a cereja já tá madura...',
            'Coçando a cabeça com a folha...', 'Esperando o sol bater nas folhas...', 'Afofando a terra do vasinho...',
            'Pedindo ajuda pro pé de café vizinho...', 'Espantando a broca daqui de perto...', 'Torcendo pra geada passar longe...',
            'Desembolando os galhos...', 'Trocando a luva da esquerda pela da direita...', 'Brotando uma resposta...',
            'Lustrando as cerejas pra caprichar...', 'Mexendo na terra atrás de uma pista...', 'Medindo a chuva na folha...',
            'Fazendo a conta na ponta da folha...', 'Ajeitando o vaso pra não tombar...', 'Tomando um golinho de água...',
        ];
        let thinkingTimer = null;
        const startThinking = (label) => {
            const pool = THINKING.slice().sort(() => Math.random() - 0.5);
            let index = 0;
            label.textContent = pool[index++];
            clearInterval(thinkingTimer);
            thinkingTimer = setInterval(() => {
                if (!label.isConnected) { clearInterval(thinkingTimer); return; }
                label.classList.add('is-swapping');
                setTimeout(() => { label.textContent = pool[index++ % pool.length]; label.classList.remove('is-swapping'); }, 200);
            }, 2400);
        };
        const thinkingRow = () => {
            const row = make('div', 'pzw-thinking');
            row.append(make('i'), make('i'), make('i'));
            const label = make('span');
            row.append(label);
            startThinking(label);
            return row;
        };

        // Anexo (foto ou PDF de até 5 MB), pelo clipe ou arrastando para o painel
        const fileInput = $('[data-pzw-file]');
        const chip = $('[data-pzw-attach]');
        let file = null;
        const TYPES = ['image/jpeg', 'image/png', 'image/webp', 'application/pdf'];
        const setFile = (picked) => {
            if (picked && !TYPES.includes(picked.type)) { showError('Envie um PDF ou uma imagem JPG, PNG ou WEBP.'); picked = null; }
            if (picked && picked.size > 5 * 1024 * 1024) { showError('O arquivo precisa ter até 5 MB.'); picked = null; }
            file = picked || null;
            if (!file && fileInput) fileInput.value = '';
            chip.hidden = !file;
            $('[data-pzw-attach-name]').textContent = file ? file.name : '';
            if (file) input.focus({ preventScroll: true });
        };
        if (fileInput) fileInput.addEventListener('change', () => setFile(fileInput.files && fileInput.files[0]));
        $('[data-pzw-attach-clear]').addEventListener('click', () => setFile(null));
        panel.addEventListener('dragover', (e) => { if (e.dataTransfer && [...e.dataTransfer.types].includes('Files')) { e.preventDefault(); panel.classList.add('is-drop'); } });
        panel.addEventListener('dragleave', (e) => { if (!panel.contains(e.relatedTarget)) panel.classList.remove('is-drop'); });
        panel.addEventListener('drop', (e) => {
            panel.classList.remove('is-drop');
            const dropped = e.dataTransfer && e.dataTransfer.files && e.dataTransfer.files[0];
            if (dropped) { e.preventDefault(); setFile(dropped); }
        });
        const request = async (url, options) => {
            const response = await fetch(url, { credentials: 'same-origin', ...options });
            let data;
            try { data = await response.json(); } catch (e) { throw new Error('Não consegui concluir agora. Tente novamente.'); }
            if (!response.ok) {
                const error = new Error(typeof data.detail === 'string' ? data.detail : 'Não consegui concluir agora. Tente novamente.');
                error.status = response.status;
                throw error;
            }
            return data;
        };
        const render = (data) => {
            threadId = data.thread_id; store.set(key, threadId);
            full.href = `/mobile/assistente?c=${encodeURIComponent(threadId)}`;
            full.textContent = 'Abrir conversa completa';
            welcome.hidden = true; messages.replaceChildren();
            const entries = data.messages || [];
            for (const [index, entry] of entries.entries()) {
                const row = make('div', `pzw-message ${entry.role === 'user' ? 'is-user' : 'is-assistant'}`);
                // html vem do servidor já escapado (só negrito e listas).
                const text = make('div', 'pzw-message-text', entry.html == null ? (entry.content || '') : null);
                if (entry.html != null) text.innerHTML = entry.html;
                row.append(text);
                if (data.shared_url && index === entries.length - 1 && entry.role === 'assistant') {
                    const label = make('div', 'pzw-draft-hint', 'Link para compartilhar:');
                    const link = make('a', 'pzw-file', data.shared_url);
                    link.href = data.shared_url; link.target = '_blank'; link.rel = 'noopener noreferrer';
                    row.append(label, link);
                }
                if (entry.attachment_id && entry.attachment_name) {
                    const link = make('a', 'pzw-file', `Abrir ${entry.attachment_name}`);
                    link.href = `/mobile/assistente/arquivo/${encodeURIComponent(entry.attachment_id)}`;
                    link.target = '_blank'; link.rel = 'noopener noreferrer'; row.append(link);
                }
                if (entry.audio_id) {
                    const audio = document.createElement('audio'); audio.controls = true; audio.preload = 'none';
                    audio.src = `/mobile/assistente/audio/${encodeURIComponent(entry.audio_id)}`; row.append(audio);
                }
                const d = entry.draft;
                if (d) {
                    const card = make('div', 'pzw-draft');
                    card.append(make('strong', '', d.kind === 'compra' ? 'Compra para conferir' : 'Consumo para conferir'));
                    const details = [d.item, d.is_new ? `Novo cadastro · ${d.category || ''}` : '',
                        d.packs_label || (d.quantity ? `${d.quantity} ${d.unit || ''}` : ''),
                        d.packs_label && d.quantity ? `Total: ${d.quantity} ${d.unit || ''}` : '',
                        d.total, d.unit_price ? `${d.unit_price} por embalagem` : '',
                        d.plot && d.kind !== 'compra' ? d.plot : '', d.date_label, d.payment, d.finance,
                        d.supplier ? `Fornecedor: ${d.supplier}` : '', d.lot,
                        d.minimum ? `Avisar estoque baixo: ${d.minimum}` : '', d.notes,
                        d.balance != null ? `Estoque: ${d.balance} → ${d.after} ${d.unit || ''}` : ''].filter(Boolean);
                    details.forEach((value) => card.append(make('div', 'pzw-draft-line', value)));
                    if (d.state === 'pending') {
                        card.append(make('p', 'pzw-draft-hint', 'Nada será registrado sem sua confirmação.'));
                        const actions = make('div', 'pzw-actions');
                        for (const [action, label] of [['confirmar', 'Confirmar'], ['ajustar', 'Ajustar'], ['descartar', 'Descartar']]) {
                            const button = make('button', action === 'confirmar' ? 'is-primary' : '', label);
                            button.type = 'button'; button.dataset.action = action; button.dataset.draftId = d.id; actions.append(button);
                        }
                        card.append(actions);
                    } else card.append(make('p', 'pzw-draft-hint', ({confirmed: 'Registrado', discarded: 'Descartado', replaced: 'Substituído', expired: 'Expirado'})[d.state] || 'Indisponível'));
                    row.append(card);
                }
                const t = entry.team_draft;
                if (t) {
                    const card = make('div', 'pzw-draft pzw-team');
                    card.append(make('strong', '', t.title || 'Lançamento da equipe'));
                    const dl = make('dl', 'pzw-team-rows');
                    (t.lines || []).forEach(([label, value]) => { dl.append(make('dt', '', label)); dl.append(make('dd', '', value)); });
                    card.append(dl);
                    (t.impact || []).forEach((value) => card.append(make('div', 'pzw-draft-line pzw-team-impact', value)));
                    if (t.warn && t.state === 'pending') card.append(make('p', 'pzw-team-warn', t.warn));
                    if (t.state === 'pending') {
                        card.append(make('p', 'pzw-draft-hint', 'Nada será registrado sem sua confirmação.'));
                        const actions = make('div', 'pzw-actions');
                        for (const [action, label] of [['confirmar', t.ok_label || 'Confirmar'], ['ajustar', 'Ajustar'], ['descartar', 'Descartar']]) {
                            const button = make('button', action === 'confirmar' ? 'is-primary' : '', label);
                            button.type = 'button'; button.dataset.action = action; button.dataset.draftId = t.id; button.dataset.team = '1'; actions.append(button);
                        }
                        card.append(actions);
                    } else card.append(make('p', 'pzw-draft-hint', ({confirmed: 'Registrado', discarded: 'Descartado', expired: 'Expirado · peça de novo ao Pezinho'})[t.state] || 'Indisponível'));
                    row.append(card);
                }
                messages.append(row);
            }
            scroll();
        };
        const loadThread = async (id) => {
            if (!id || busy) return;
            setBusy(true);
            try { render(await request(`/mobile/assistente/pezinho?thread_id=${encodeURIComponent(id)}`)); }
            catch (error) {
                if (error.status === 404) { store.set(key, ''); threadId = ''; }
                else restored = false;
                showError(error.message);
            }
            finally { setBusy(false); }
        };
        fab.addEventListener('click', () => {
            if (isOpen() && !restored && threadId) { restored = true; loadThread(threadId); }
        });
        bubble.addEventListener('click', (event) => {
            if (!event.target.closest('[data-pzw-dismiss]') && isOpen() && !restored && threadId) {
                restored = true; loadThread(threadId);
            }
        });
        const pendingLink = $('[data-pzw-pending-thread]');
        if (pendingLink) pendingLink.addEventListener('click', (event) => {
            event.preventDefault(); restored = true; loadThread(pendingLink.dataset.pzwPendingThread);
        });
        root.querySelectorAll('[data-pzw-suggestion]').forEach((button) => button.addEventListener('click', () => {
            if (busy) return;
            input.value = button.dataset.pzwSuggestion; form.requestSubmit();
        }));
        messages.addEventListener('click', async (event) => {
            const button = event.target.closest('[data-action]');
            if (!button || busy) return;
            if (button.dataset.action === 'ajustar') { input.value = 'Quero ajustar: '; input.focus(); grow(); return; }
            if (button.dataset.action === 'confirmar' && !(await (window.sfConfirm ? window.sfConfirm({ title: 'Confirmar este lançamento?', text: 'Ele será registrado no SiSFarm.', ok: 'Confirmar', tone: 'neutral' }) : Promise.resolve(window.confirm('Confirmar este lançamento?'))))) return;
            const data = new FormData(); data.append('csrf_token', csrf); data.append('thread_id', threadId);
            setBusy(true);
            let mood = null;
            try {
                render(await request(`/mobile/assistente/pezinho/${button.dataset.team ? 'equipe/' : ''}${encodeURIComponent(button.dataset.draftId)}/${button.dataset.action}`, {method: 'POST', body: data}));
                if (button.dataset.action === 'confirmar') mood = 'comemorando';
            }
            catch (error) { showError(error.message); mood = 'zangado'; }
            finally { setBusy(false, mood); }
        });
        // Encerrar a conversa: quando o usuário pede (ou dá a entender), o Pezinho confirma antes de limpar o balão.
        const plain = (t) => t.toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/[^a-z0-9 ]+/g, ' ').replace(/\s+/g, ' ').trim();
        const ENDING = [
            /\b(encerr|finaliz|termin|fech|zer|limp|apag|reinici|recomec|resete?)\w*\b.*\b(conversa|chat|papo|historico)\b/,
            /\b(nova|outra|novo) (conversa|chat|papo|assunto)\b/,
            /\b(comecar|comeca|comece|iniciar|inicia|recomecar|recomeca) (de novo|do zero|tudo de novo|outra|uma nova|um novo|novamente)\b/,
            /\b(mudar|mudando|trocar|trocando) de assunto\b/,
            /\b(esquece|esqueca) (tudo|isso|essa conversa)\b/,
            /^(pode )?(encerrar|encerra|encerre|finalizar|finaliza|terminar|termina)( por aqui| por hoje)?$/,
            /^((ok|beleza|valeu|obrigad[oa]|brigad[oa])( )?)*(tchau|ate mais|ate logo|ate amanha|falou|era so isso|e so isso|so isso)( (obrigad[oa]|valeu))?$/,
        ];
        const wantsToEnd = (text) => { const t = plain(text); return t.length > 0 && t.length <= 90 && ENDING.some((re) => re.test(t)); };
        const askToEnd = (text) => {
            welcome.hidden = true;
            messages.querySelectorAll('[data-pzw-end-ask]').forEach((old) => old.remove());
            const mine = make('div', 'pzw-message is-user');
            mine.append(make('p', 'pzw-message-text', text));
            const row = make('div', 'pzw-message is-assistant');
            row.dataset.pzwEndAsk = '';
            row.append(make('p', 'pzw-message-text', 'Quer encerrar esta conversa e começar uma nova? O balão fica limpinho, e esta conversa continua guardada no assistente.'));
            const actions = make('div', 'pzw-actions');
            for (const [answer, label] of [['sim', 'Sim, começar nova'], ['nao', 'Não, continuar']]) {
                const button = make('button', answer === 'sim' ? 'is-primary' : '', label);
                button.type = 'button'; button.dataset.pzwEnd = answer; actions.append(button);
            }
            row.append(actions);
            messages.append(mine, row); scroll();
            set('falando', 3000);
            actions.querySelector('button').focus({ preventScroll: true });
        };
        // As mensagens saem em cascata (de baixo para cima) e a boas-vindas entra suave, sem fechar o balão.
        const startNewConversation = () => {
            threadId = ''; store.set(key, ''); restored = true;
            input.value = ''; grow(); setFile(null);
            busy = true; send.disabled = true;
            set('acenando', 2600);
            const rows = [...messages.children].reverse();
            rows.forEach((row, index) => {
                row.style.transitionDelay = `${Math.min(index, 8) * 45}ms`;
                row.classList.add('is-leaving');
            });
            const wait = rows.length ? 300 + Math.min(rows.length - 1, 8) * 45 : 0;
            after(wait, () => {
                messages.replaceChildren();
                full.href = '/mobile/assistente'; full.textContent = 'Nova conversa no assistente';
                body.scrollTop = 0;
                welcome.classList.remove('is-entering');
                welcome.hidden = false;
                void welcome.offsetWidth;
                welcome.classList.add('is-entering');
                after(900, () => welcome.classList.remove('is-entering'));
                busy = false; send.disabled = false;
                input.focus({ preventScroll: true });
            });
        };
        messages.addEventListener('click', (event) => {
            const button = event.target.closest('[data-pzw-end]');
            if (!button || busy) return;
            const row = button.closest('[data-pzw-end-ask]');
            if (button.dataset.pzwEnd === 'sim') { startNewConversation(); return; }
            if (row) row.querySelector('.pzw-actions').replaceWith(make('p', 'pzw-draft-hint', 'Beleza, seguimos nesta conversa.'));
            set('pronto');
            input.focus({ preventScroll: true });
        });
        const grow = () => { input.style.height = ''; input.style.height = Math.min(input.scrollHeight, 120) + 'px'; };
        input.addEventListener('input', grow);
        input.addEventListener('keydown', (e) => {
            if (e.key === 'Enter' && !e.shiftKey && !e.isComposing) { e.preventDefault(); if (input.value.trim() || file) form.requestSubmit(); }
        });
        form.addEventListener('submit', async (e) => {
            e.preventDefault();
            const text = input.value.trim();
            if ((!text && !file) || busy) return;
            if (text && !file && threadId && wantsToEnd(text)) { input.value = ''; grow(); askToEnd(text); return; }
            const sending = file;
            const data = new FormData(); data.append('csrf_token', csrf); data.append('message', text);
            if (threadId) data.append('thread_id', threadId);
            if (sending) data.append('photo', sending, sending.name);
            welcome.hidden = true;
            const mine = make('div', 'pzw-message is-user');
            if (text) mine.append(make('p', 'pzw-message-text', text));
            if (sending) mine.append(make('span', 'pzw-file', sending.name));
            messages.append(mine);
            const thinking = thinkingRow(); messages.append(thinking); scroll();
            input.value = ''; grow(); setFile(null); setBusy(true);
            let mood = null;
            try { const reply = await request('/mobile/assistente/pezinho', {method: 'POST', body: data}); render(reply); restored = true; mood = moodOf(reply); }
            catch (error) { mine.remove(); thinking.remove(); input.value = text; grow(); setFile(sending); showError(error.message); mood = 'zangado'; }
            finally { clearInterval(thinkingTimer); setBusy(false, mood); }
        });
    }

    // Outras telas podem mudar a pose: window.Pezinho.set('comemorando', 3000)
    window.Pezinho = {
        set: (state, ms) => set(state, ms),
        say: (html, state) => { if (state) set(state, 4000); showBubble(html); },
        badge: (on) => { if (dot) dot.hidden = !on; },
        // Abre o painel; com texto, já envia a pergunta (usado pela Central de Ajuda).
        ask: (text) => {
            open(true);
            const field = $('[data-pzw-input]');
            if (!text || !form || !field) return;
            field.value = text;
            form.requestSubmit();
        },
    };
})();
