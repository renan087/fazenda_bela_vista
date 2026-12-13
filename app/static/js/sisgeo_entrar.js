/* Entrada do SiSGeo: troca as etapas (login, código, senha) sem recarregar o planeta e, no fim, desce até o mapa. */
(() => {
  'use strict';
  const root = document.querySelector('[data-lg]');
  const col = root.querySelector('.lg-col');
  const $ = (s, el = col) => el.querySelector(s);
  const wait = (ms) => new Promise((ok) => { setTimeout(ok, ms); });
  const calm = matchMedia('(prefers-reduced-motion: reduce)').matches;
  let globe = null;
  let busy = false;
  let timer = 0;

  // O planeta só carrega depois do formulário, e fica só a foto em aparelho simples ou internet lenta.
  const net = navigator.connection || {};
  const light = net.saveData || /(^|-)2g$|^3g$/.test(net.effectiveType || '') || (navigator.deviceMemory && navigator.deviceMemory <= 2);
  if (!light) {
    const tag = document.createElement('script');
    tag.src = root.dataset.globe;
    tag.onload = () => {
      globe = new window.SisgeoGlobo({ root, canvas: root.querySelector('.lg-canvas'), pin: root.querySelector('.lg-pin') });
      globe.step(root.dataset.step);
    };
    document.body.append(tag);
  }

  // No celular a camada do formulário fica por cima para a página rolar; o toque fora dos campos segue para o planeta.
  const canvas = root.querySelector('.lg-canvas');
  const layer = root.querySelector('.lg-scroll');
  const logo = root.querySelector('.lg-top');
  layer.addEventListener('scroll', () => { logo.style.transform = layer.scrollTop ? `translateY(${-layer.scrollTop}px)` : ''; }, { passive: true });
  layer.addEventListener('pointerdown', (e) => {
    if (!e.target.closest('.lg-s > *')) canvas.dispatchEvent(new PointerEvent('pointerdown', e));
  });

  const ICON = '<svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="#FFB4A8" stroke-width="2" stroke-linecap="round" aria-hidden="true"><circle cx="12" cy="12" r="9"/><path d="M12 7.5v5.5M12 16.4v.1"/></svg>';
  const fail = (text) => {
    const step = $('.lg-s');
    step.querySelectorAll('.lg-err, .lg-ok').forEach((e) => e.remove());
    const box = document.createElement('div');
    box.className = 'lg-err';
    box.setAttribute('role', 'alert');
    box.innerHTML = ICON;
    box.append(Object.assign(document.createElement('span'), { textContent: text }));
    $('.lg-sub').after(box);
  };

  // ---- campos da etapa
  const eye = () => {
    const btn = $('[data-lg-eye]');
    if (!btn) return;
    const inputs = [...col.querySelectorAll('input[type="password"]')];
    btn.addEventListener('click', () => {
      const show = btn.getAttribute('aria-pressed') !== 'true';
      inputs.forEach((i) => { i.type = show ? 'text' : 'password'; });
      btn.setAttribute('aria-pressed', String(show));
      btn.setAttribute('aria-label', show ? 'Esconder senha' : 'Mostrar senha');
      btn.querySelector('span').textContent = show ? 'Esconder' : 'Mostrar';
      inputs[0].focus({ preventScroll: true });
    });
  };

  const code = () => {
    const raw = $('[data-lg-code]');
    if (!raw) return;
    const wrap = $('[data-lg-boxes]');
    const boxes = [...wrap.querySelectorAll('input')];
    const sync = () => { raw.value = boxes.map((b) => b.value).join(''); };
    const fill = (from, text) => {
      const digits = text.replace(/\D/g, '').slice(0, 6 - from);
      [...digits].forEach((d, i) => { boxes[from + i].value = d; });
      sync();
      if (digits) boxes[Math.min(5, from + digits.length)].focus();
    };
    boxes.forEach((box, i) => {
      box.addEventListener('focus', () => box.select());
      box.addEventListener('input', () => { const v = box.value; box.value = ''; sync(); fill(v.length >= 6 ? 0 : i, v); });
      box.addEventListener('paste', (e) => { e.preventDefault(); fill(0, e.clipboardData.getData('text')); });
      box.addEventListener('keydown', (e) => {
        if (e.key === 'Backspace' && !box.value && i) { e.preventDefault(); boxes[i - 1].value = ''; boxes[i - 1].focus(); sync(); }
        else if (e.key === 'ArrowLeft' && i) { e.preventDefault(); boxes[i - 1].focus(); }
        else if (e.key === 'ArrowRight' && i < 5) { e.preventDefault(); boxes[i + 1].focus(); }
      });
    });
    $('[data-lg-recovery]')?.addEventListener('click', (e) => {
      const on = wrap.hidden === false;
      wrap.hidden = on;
      raw.classList.toggle('is-on', on);
      raw.value = '';
      raw.placeholder = 'Ex.: ABCD-1234';
      boxes.forEach((b) => { b.value = ''; });
      $('[data-lg-method]').value = on ? 'recovery' : 'totp';
      $('[data-lg-code-label]').textContent = on ? 'Código de recuperação' : 'Código de verificação';
      $('[data-lg-code-sub]').textContent = on ? 'Digite um dos códigos de recuperação que você guardou.' : 'Digite o código de 6 números do seu aplicativo autenticador.';
      e.currentTarget.textContent = on ? 'Usar o aplicativo' : 'Usar código de recuperação';
      (on ? raw : boxes[0]).focus();
    });
    const again = $('[data-lg-resend]');
    let left = Number(again?.dataset.lgResend || 0);
    const tick = () => {
      again.disabled = left > 0;
      again.textContent = left > 0 ? `Reenviar em ${Math.floor(left / 60)}:${String(left % 60).padStart(2, '0')}` : 'Reenviar código';
      if (left <= 0) clearInterval(timer);
      left -= 1;
    };
    if (again && left > 0) { tick(); timer = setInterval(tick, 1000); }
  };

  const rules = () => {
    const a = $('[data-lg-new]');
    if (!a) return;
    const b = $('[data-lg-again]');
    const note = $('[data-lg-note]');
    const check = () => {
      const miss = 8 - a.value.length;
      const same = a.value === b.value;
      note.textContent = !a.value ? '' : miss > 0 ? (miss === 1 ? 'Falta 1 caractere.' : `Faltam ${miss} caracteres.`) : !b.value ? 'Boa. Agora repita a senha.' : same ? 'As senhas conferem.' : 'As senhas ainda não são iguais.';
      note.classList.toggle('is-ok', miss <= 0 && same);
      return miss <= 0 && same;
    };
    [a, b].forEach((i) => i.addEventListener('input', check));
    a.form.addEventListener('lg-check', (e) => { if (!check()) { e.preventDefault(); (a.value.length < 8 ? a : b).focus(); } });
  };

  const ready = (focus) => {
    clearInterval(timer);
    eye(); code(); rules();
    if (!focus) return;
    const filled = $('input[type="email"]')?.value;
    const first = (filled && $('input[type="password"]')) || $('.lg-cd') || $('.lg-in');
    if (first && matchMedia('(hover: hover)').matches) first.focus({ preventScroll: true });
    else { const h = $('h1'); h.tabIndex = -1; h.style.outline = 'none'; h.focus({ preventScroll: true }); }
  };

  // ---- troca de etapa
  const show = async (html) => {
    const doc = new DOMParser().parseFromString(html, 'text/html');
    const next = doc.querySelector('.lg-s');
    if (!next) return false;
    const now = $('.lg-s');
    const step = doc.querySelector('[data-lg]').dataset.step;
    const same = step === root.dataset.step;
    if (!same) { now.classList.add('is-out'); await wait(calm ? 0 : 220); next.classList.add('is-in'); }
    now.replaceWith(next);
    root.dataset.step = step;
    document.title = doc.title;
    root.querySelector('.lg-scroll').scrollTop = 0;
    globe?.step(step);
    if (!same) { void next.offsetWidth; next.classList.add('is-go'); next.classList.remove('is-in'); }
    ready(true);
    return true;
  };

  const open = (url) => {
    const go = () => { location.href = url; };
    root.dataset.phase = 'descer';
    document.activeElement?.blur();
    root.querySelector('[data-lg-open]').textContent = 'Abrindo o mapa…';
    if (!globe?.live) { root.classList.add('is-still'); root.dataset.phase = 'abrir'; setTimeout(go, calm ? 0 : 350); return; }
    globe.dive(() => { root.dataset.phase = 'abrir'; go(); });
  };

  // Destino dado pelo servidor: outra etapa continua nesta tela; o mapa abre com a descida; o resto abre direto.
  const follow = async (url) => {
    const to = new URL(url, location.href);
    if (to.origin !== location.origin) { location.href = to.href; return; }
    if (/^\/(login\/|sisgeo\/entrar)/.test(to.pathname)) {
      const res = await fetch(to.href, { credentials: 'same-origin' });
      if (res.redirected && !/^\/(login\/|sisgeo\/entrar)/.test(new URL(res.url).pathname)) { location.href = res.url; return; }
      if (await show(await res.text())) history.replaceState(null, '', res.url);
      else location.href = to.href;
    } else if (/^\/sisgeo(\/|$)/.test(to.pathname)) open(to.href);
    else location.href = to.href;
  };

  col.addEventListener('submit', async (e) => {
    const form = e.target.closest('[data-lg-form]');
    if (!form) return;
    e.preventDefault();
    if (busy) return;
    const by = e.submitter;
    const other = by?.hasAttribute('formaction');
    if (!other) {
      const raw = $('[data-lg-code]');
      if (raw && !raw.value.trim()) { (raw.classList.contains('is-on') ? raw : $('.lg-cd')).focus(); return; }
      if (!form.dispatchEvent(new CustomEvent('lg-check', { cancelable: true }))) return;
    }
    busy = true;
    const btn = form.querySelector('.lg-go');
    const label = btn.textContent;
    const body = new URLSearchParams(new FormData(form));
    if (!other) { btn.classList.add('is-busy'); btn.innerHTML = '<span class="lg-spin" aria-hidden="true"></span>'; btn.append(form.dataset.busy); }
    form.setAttribute('aria-busy', 'true');
    try {
      const res = await fetch(other ? by.formAction : form.action, { method: 'POST', body, credentials: 'same-origin', headers: { 'X-SF-Fetch': '1' } });
      const json = (res.headers.get('content-type') || '').includes('application/json');
      const data = json ? await res.json() : null;
      if (data?.redirect) await follow(data.redirect);
      else if (json) location.href = '/sisgeo/entrar'; // a página ficou aberta demais e a sessão venceu
      else if (res.redirected) await follow(res.url);
      else if (!(await show(await res.text()))) fail('Não deu certo agora. Tente de novo em alguns minutos.');
    } catch (_err) {
      fail('Sem conexão. Confira a internet e tente de novo.');
    }
    busy = false;
    if (form.isConnected && !root.dataset.phase) { form.removeAttribute('aria-busy'); btn.classList.remove('is-busy'); btn.textContent = label; }
  });

  col.addEventListener('click', (e) => {
    const a = e.target.closest('[data-lg-link]');
    if (!a || e.metaKey || e.ctrlKey || e.shiftKey || busy) return;
    e.preventDefault();
    busy = true;
    follow(a.href).catch(() => { location.href = a.href; }).finally(() => { busy = false; });
  });

  // Voltar do navegador depois de entrar: a página reaparece limpa.
  window.addEventListener('pageshow', (e) => { if (e.persisted) location.reload(); });
  ready(false);
})();
