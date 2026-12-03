/* <sf-field-photos src="/modulo/ID/fotos" data-title="...">: fotos tiradas no app, com ampliação. Só consulta. */
(function () {
  'use strict';
  if (!window.customElements || customElements.get('sf-field-photos')) return;
  const icon = (d, size) => `<svg width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${d}</svg>`;
  const el = (tag, cls, text) => { const n = document.createElement(tag); if (cls) n.className = cls; if (text) n.textContent = text; return n; };
  const cache = new Map(); // a troca de abas do painel redesenha o bloco: não busca a lista de novo
  const load = (src) => {
    if (!cache.has(src)) {
      const request = fetch(src, { headers: { Accept: 'application/json' }, credentials: 'same-origin' })
        .then((r) => { if (!r.ok || r.redirected) throw new Error('fotos'); return r.json(); }).then((d) => d.photos || []);
      request.catch(() => cache.delete(src));
      cache.set(src, request);
    }
    return cache.get(src);
  };

  // ---- foto ampliada
  let view = null;
  let photos = [];
  let at = 0;
  let title = '';
  const part = (s) => view.querySelector(s);
  function paint() {
    const p = photos[at];
    part('h2').textContent = title;
    part('[data-fp-pos]').textContent = `Foto ${at + 1} de ${photos.length}`;
    part('[data-fp-by]').textContent = p.by;
    part('[data-fp-at]').textContent = `enviada em ${p.at}`;
    const img = el('img');
    img.alt = `Foto ${at + 1} de ${photos.length}: ${title}`;
    img.onerror = () => img.replaceWith(el('p', '', 'Não deu para abrir a foto. Feche, confira a internet e tente de novo.'));
    img.src = p.url;
    part('.fp-stage').replaceChildren(img);
    part('[data-fp-go="-1"]').disabled = at === 0;
    part('[data-fp-go="1"]').disabled = at === photos.length - 1;
  }
  function go(step) {
    const next = at + step;
    if (next < 0 || next >= photos.length) return;
    at = next;
    paint();
  }
  function openView(list, index, name) {
    if (!view) {
      view = el('dialog', 'fp-view no-dark');
      view.setAttribute('aria-label', 'Foto ampliada');
      view.innerHTML = `<header><div><h2></h2><p data-fp-pos aria-live="polite"></p></div><button type="button" data-fp-close aria-label="Fechar foto">${icon('<path d="M6 6l12 12M18 6L6 18"/>', 20)}</button></header>
        <div class="fp-stage"></div>
        <footer><button type="button" data-fp-go="-1" aria-label="Foto anterior">${icon('<path d="M15 5l-7 7 7 7"/>', 22)}</button><p><strong data-fp-by></strong><br><span data-fp-at></span></p><button type="button" data-fp-go="1" aria-label="Próxima foto">${icon('<path d="M9 5l7 7-7 7"/>', 22)}</button></footer>`;
      document.body.appendChild(view);
      view.addEventListener('click', (e) => {
        const step = e.target.closest('[data-fp-go]');
        if (step) go(Number(step.dataset.fpGo));
        else if (e.target.closest('[data-fp-close]') || e.target.matches('.fp-view, .fp-stage')) view.close();
      });
      view.addEventListener('keydown', (e) => {
        if (e.key === 'ArrowLeft') go(-1);
        else if (e.key === 'ArrowRight') go(1);
        else if (e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); view.close(); } // fecha só a foto, não o painel de trás
      });
    }
    photos = list; at = index; title = name;
    paint();
    view.showModal();
  }

  customElements.define('sf-field-photos', class extends HTMLElement {
    connectedCallback() { this.refresh(); }

    heading(count) { return el('h3', 'fp-title', `Fotos do campo${count ? ` (${count})` : ''}`); }

    refresh() {
      this.replaceChildren(this.heading(), el('p', 'fp-note', 'Carregando fotos…'));
      load(this.getAttribute('src')).then((list) => this.show(list), () => {
        const retry = el('button', 'fp-retry', 'Tentar de novo');
        retry.type = 'button';
        retry.addEventListener('click', () => this.refresh());
        this.replaceChildren(this.heading(), el('p', 'fp-note', 'Não deu para carregar as fotos agora.'), retry);
      });
    }

    show(list) {
      if (!list.length) {
        const empty = el('div', 'fp-empty');
        empty.innerHTML = icon('<path d="M4 8h3l2-3h6l2 3h3v11H4z"/><circle cx="12" cy="13" r="3.5"/>', 22);
        empty.appendChild(el('p', 'fp-note', 'Nenhuma foto. As fotos tiradas no app aparecem aqui depois de enviadas.'));
        this.replaceChildren(this.heading(), empty);
        return;
      }
      const grid = el('div', 'fp-grid');
      list.forEach((p, i) => {
        const b = el('button', 'fp-thumb');
        b.type = 'button';
        b.setAttribute('aria-label', `Ampliar foto ${i + 1} de ${list.length}`);
        const img = el('img');
        img.loading = 'lazy';
        img.alt = '';
        img.onerror = () => { b.classList.add('is-bad'); b.textContent = 'Foto indisponível agora'; };
        img.src = p.url;
        b.appendChild(img);
        b.addEventListener('click', () => openView(list, i, this.dataset.title || 'Foto do campo'));
        grid.appendChild(b);
      });
      const last = list[list.length - 1];
      this.replaceChildren(this.heading(list.length), grid, el('p', 'fp-note', `${list.length > 1 ? 'Última: ' : ''}${last.by} · enviada em ${last.at}`));
    }
  });
}());
