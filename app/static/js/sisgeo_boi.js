/* SiSGeo · onde fica a marca a ferro: Nelore de perfil (esquerdo ou direito) com seis pontos para tocar.
   Uma marca só por animal, contando os dois lados: escolher outro ponto tira a anterior; tocar de novo no marcado limpa.
   SisgeoBoi.monta(el, { lado, regiao, marca, aoMudar }) → { valor() } com { side: 'esquerda'|'direita', place } ou null. */
window.SisgeoBoi = (() => {
  const LARGURA = 960; // largura do desenho original: espelhar = translate(960 0) scale(-1 1)
  const NS = 'http://www.w3.org/2000/svg';
  const ARTIGO = { pescoco: 'o', quarto: 'o' };
  const LADO = { esquerda: 'esquerdo', direita: 'direito' };
  // ferro de exemplo, quando o cliente ainda não tem o desenho da marca
  const FERRO = '<path fill-rule="evenodd" d="M-21 0 A21 21 0 1 1 21 0 A21 21 0 1 1 -21 0 Z M-18 0 A18 18 0 1 1 18 0 A18 18 0 1 1 -18 0 Z"/><path transform="scale(.76)" d="M-16-13 C-14.7-8.5-11.8-6.4-8-6.4 H-6.9 L6.7 7.3 V-6.4 C11.4-6.1 14.5-8.6 16-13 C16.4-7.6 13.8-3.9 10.3-3.1 V13 H6.4 L-6.7-.5 V13 H-10.3 V-3.1 C-13.8-3.9-16.4-7.6-16-13 Z"/>';
  let desenho = null; // o SVG é baixado uma vez só
  const baixa = () => {
    if (!desenho) desenho = fetch('/static/images/sisgeo/nelore.svg?v=1').then((r) => (r.ok ? r.text() : Promise.reject(new Error('sem desenho')))).catch((e) => { desenho = null; throw e; });
    return desenho;
  };
  const esc = (v) => String(v == null ? '' : v).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

  function monta(el, o = {}) {
    const reduz = () => matchMedia('(prefers-reduced-motion: reduce)').matches;
    let lado = o.lado === 'direita' ? 'direita' : 'esquerda';
    let marca = o.regiao && o.lado ? { lado: o.lado, regiao: o.regiao } : null;
    let pontos = [];
    el.classList.add('boi');
    el.innerHTML = `<div class="boi-h"><span class="smv-lb" id="boi-t">Onde fica no animal?</span>
        <div class="boi-lados" role="radiogroup" aria-label="Lado do animal">${['esquerda', 'direita'].map((k) => `<button type="button" role="radio" data-lado="${k}" aria-checked="${k === lado}">${k === 'esquerda' ? 'Esquerdo' : 'Direito'}</button>`).join('')}</div></div>
      <div class="boi-pn no-dark" data-pn><span class="boi-carrega" aria-hidden="true"></span></div>
      <div class="boi-rg" role="group" aria-labelledby="boi-t" data-rg></div>
      <p class="boi-st" role="status" data-st></p>`;
    const pn = el.querySelector('[data-pn]');
    const rg = el.querySelector('[data-rg]');
    const st = el.querySelector('[data-st]');
    const frase = () => {
      if (!marca) return 'Toque no ponto do animal onde fica a marca.';
      const p = pontos.find((x) => x.regiao === marca.regiao);
      const nome = p ? p.nome.toLowerCase() : marca.regiao;
      const outro = marca.lado !== lado ? ` Vire para o lado ${LADO[marca.lado]} para ver.` : '';
      return `Marca n${ARTIGO[marca.regiao] || 'a'} ${nome}, lado ${LADO[marca.lado]}.${outro}`;
    };
    const pinta = () => {
      pontos.forEach((p) => {
        const on = !!marca && marca.lado === lado && marca.regiao === p.regiao;
        p.alvo.setAttribute('aria-pressed', String(on));
        p.chip.setAttribute('aria-pressed', String(on));
      });
      el.querySelectorAll('[data-lado]').forEach((b) => b.setAttribute('aria-checked', String(b.dataset.lado === lado)));
      st.textContent = frase();
    };
    const para = (p) => [...p.carimbo.getAnimations(), ...p.onda.getAnimations()].forEach((a) => a.cancel());
    const carimba = (p) => {
      if (reduz() || !p.carimbo.animate) return;
      p.carimbo.animate([
        { opacity: 0, transform: 'translateY(-13px) scale(1.6)' },
        { opacity: 1, transform: 'translateY(0) scale(.9)', offset: 0.52 },
        { opacity: 1, transform: 'scale(1.06)', offset: 0.78 },
        { opacity: 1, transform: 'scale(1)' },
      ], { duration: 420, easing: 'cubic-bezier(.19,.66,.4,1)' });
      p.onda.animate([{ opacity: 0.68, transform: 'scale(.75)' }, { opacity: 0, transform: 'scale(1.95)' }], { duration: 420, delay: 110, easing: 'ease-out' });
    };
    const toca = (p) => {
      const tira = !!marca && marca.lado === lado && marca.regiao === p.regiao;
      marca = tira ? null : { lado, regiao: p.regiao };
      pontos.forEach(para);
      pinta();
      if (!tira) carimba(p);
      if (o.aoMudar) o.aoMudar(marca);
    };
    const vira = (novo) => {
      lado = novo;
      const svg = pn.querySelector('svg');
      if (svg) svg.querySelector('[data-perfil]').setAttribute('transform', lado === 'direita' ? `translate(${LARGURA} 0) scale(-1 1)` : 'translate(0 0)');
      pontos.forEach((p) => { para(p); p.alvo.setAttribute('transform', `translate(${lado === 'direita' ? LARGURA - p.x : p.x} ${p.y})`); });
      pinta();
    };
    el.querySelector('.boi-lados').addEventListener('click', (e) => { const b = e.target.closest('[data-lado]'); if (b && b.dataset.lado !== lado) vira(b.dataset.lado); });
    el.querySelector('.boi-lados').addEventListener('keydown', (e) => {
      if (!['ArrowLeft', 'ArrowRight'].includes(e.key)) return;
      e.preventDefault();
      vira(lado === 'esquerda' ? 'direita' : 'esquerda');
      el.querySelector(`[data-lado="${lado}"]`).focus();
    });

    baixa().then((txt) => {
      pn.innerHTML = txt;
      const svg = pn.querySelector('svg');
      svg.removeAttribute('width'); svg.removeAttribute('height');
      svg.setAttribute('viewBox', '151 10 658 475');
      svg.setAttribute('role', 'group');
      svg.querySelector('title').textContent = 'Nelore de perfil com os pontos da marca';
      const defs = svg.querySelector('defs');
      const g = document.createElementNS(NS, 'g'); g.id = 'boi-ferro'; g.innerHTML = FERRO; defs.append(g);
      const camada = document.createElementNS(NS, 'g');
      svg.append(camada);
      pontos = [...svg.querySelectorAll('[data-marcacoes] circle')].map((c, i) => {
        const regiao = c.dataset.regiao;
        const nome = c.querySelector('title').textContent;
        const alvo = document.createElementNS(NS, 'g');
        alvo.setAttribute('class', 'boi-pt');
        alvo.setAttribute('role', 'button');
        alvo.setAttribute('tabindex', '0');
        alvo.setAttribute('aria-label', nome);
        const selo = o.marca ? `<g class="boi-cb"><circle r="21" class="boi-cb-f"/><image href="${esc(o.marca)}" x="-17" y="-17" width="34" height="34" preserveAspectRatio="xMidYMid meet"/></g>` : '<use class="boi-cb" href="#boi-ferro"/>';
        alvo.innerHTML = `<circle class="boi-al" r="44"/><circle class="boi-fo" r="26"/><circle class="boi-on" r="19"/><g class="boi-gu"><circle class="boi-di" r="14"/><text class="boi-nu" y="5.5">${i + 1}</text></g>${selo}`;
        camada.append(alvo);
        const chip = document.createElement('button');
        chip.type = 'button'; chip.className = 'boi-ch';
        chip.innerHTML = `<span aria-hidden="true">${i + 1}</span>${esc(nome)}`;
        rg.append(chip);
        const p = { regiao, nome, x: c.cx.baseVal.value, y: c.cy.baseVal.value, alvo, chip, carimbo: alvo.querySelector('.boi-cb'), onda: alvo.querySelector('.boi-on') };
        alvo.addEventListener('click', () => toca(p));
        alvo.addEventListener('keydown', (e) => { if ((e.key === 'Enter' || e.key === ' ') && !e.repeat) { e.preventDefault(); toca(p); } });
        chip.addEventListener('click', () => toca(p));
        return p;
      });
      // marca gravada de antes: abre já no lado dela
      vira(marca ? marca.lado : lado);
    }).catch(() => { pn.innerHTML = '<p class="boi-erro">Não consegui abrir o desenho do animal. Atualize a página.</p>'; });
    st.textContent = frase();

    return { valor: () => (marca ? { side: marca.lado, place: marca.regiao } : null) };
  }
  return { monta };
})();
