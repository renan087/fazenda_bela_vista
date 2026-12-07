// Biblioteca do Marketing: vitrine de peças (modelos, capas, quadros e botões), painel da peça escolhida e ações.
// As gavetas de capa, quadro e botão continuam as de antes (marketing.js); aqui só abrimos cada uma.
(() => {
  const root = document.querySelector('[data-lb]');
  if (!root) return;
  const cfg = JSON.parse(root.querySelector('[data-lb-config]').textContent || '{}');
  const $ = (s, el = document) => el.querySelector(s);
  const $$ = (s, el = document) => Array.from(el.querySelectorAll(s));
  const MK = window.MK || {};
  const say = (t, e) => (MK.toast ? MK.toast(t, e) : null);
  const reduce = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const A = (el, k, o) => (!el || !el.animate || reduce ? null : el.animate(k, Object.assign({ duration: 240, easing: 'cubic-bezier(.2,.8,.2,1)' }, o)));
  const esc = (t) => String(t ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const ic = (d, cls = '') => `<svg class="lb-i ${cls}" viewBox="0 0 24 24" aria-hidden="true"><path d="${d}"/></svg>`;
  const SAMPLE = { nome: 'Pedro', fazenda: 'Fazenda Boa Vista', cidade: 'Cacoal' };
  const fill = (t) => String(t || '').replace(/\{(nome|fazenda|cidade)\}/g, (_, k) => SAMPLE[k]);
  const plain = (t) => fill(t).replace(/\[(?:cor|marca)=[^\]]+\]|\[\/(?:cor|marca)\]/g, '').replace(/\[([^\]]+)\]\([^)]+\)/g, '$1')
    .replace(/\*\*|__|~~|==/g, '').replace(/^(#{1,2}|\^|->|>|-|\d+\.)\s+/gm, '').replace(/\s+/g, ' ').trim();
  const K = {
    model: { label: 'Modelo de mensagem', short: 'Modelos', d: 'M4 4h16v16H4zM4 9h16M9 9v11', hint: 'Uma campanha que deu certo, pronta para repetir' },
    cover: { label: 'Capa', short: 'Capas', d: 'M3 5h18v14H3zM3 15l5-5 4 4 3-3 6 6M15.5 9.5a1.5 1.5 0 1 0 0-.01', hint: 'Faixa com foto ou cor no topo do e-mail' },
    card: { label: 'Quadro de destaque', short: 'Quadros', d: 'M4 5h16v14H4zM8 10h8M8 14h5', hint: 'Um benefício em destaque antes do botão' },
    btn: { label: 'Texto de botão', short: 'Botões', d: 'M4 8h16v8H4zM9 12h6', hint: 'Texto pronto e para onde o botão leva' },
  };
  const P = {
    all: 'M4 4h7v7H4zM13 4h7v7h-7zM4 13h7v7H4zM13 13h7v7h-7z', more: 'M5 12h.01M12 12h.01M19 12h.01',
    dup: 'M9 9h11v11H9zM5 15H4V4h11v1', eye: 'M2 12s3.5-7 10-7 10 7 10 7-3.5 7-10 7S2 12 2 12zM12 15a3 3 0 1 0 0-6a3 3 0 1 0 0 6',
    arch: 'M3 4h18v4H3zM5 8v12h14V8M10 12h4', edit: 'M12 20h9M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4z',
    send: 'M22 2 11 13M22 2l-7 20-4-9-9-4z', x: 'M18 6 6 18M6 6l12 12', camp: 'M3 11l18-5v12L3 13v-2zM11.6 16.8a3 3 0 1 1-5.8-1.6',
  };
  const TONE = { brand: '#446A36', warm: '#D18A00', info: '#1F5FA8', dark: '#16201A' };
  const DEST = Object.fromEntries((cfg.dests || []).map((d) => [d[0], d[1]]));
  const items = cfg.items || [];
  const key = (it) => `${it.k}:${it.id}`;
  let saved = ''; try { saved = sessionStorage.getItem('lbSel') || ''; sessionStorage.removeItem('lbSel'); } catch (_) { /* ok */ }
  const st = { tab: cfg.tab || 'all', q: '', sort: 'uso', sel: saved || (items[0] ? key(items[0]) : ''), menu: null, sheet: false };
  const cur = () => items.find((x) => key(x) === st.sel);
  const metaOf = (it) => (it.used ? `Usada em ${it.used} ${it.k === 'model' ? (it.used > 1 ? 'campanhas' : 'campanha') : (it.used > 1 ? 'envios' : 'envio')}` : 'Ainda não usada');

  // ---------- prévias ----------
  const coverHTML = (b, big) => {
    const bg = (b.kind === 'image' || b.theme === 'photo') && b.image_url ? ` style="background-image:linear-gradient(rgba(15,21,19,.3),rgba(15,21,19,.3)),url('${esc(b.image_url)}')"` : '';
    const seal = b.right_label || b.right_value ? `<span class="lb-seal"><small>${esc(b.right_label)}</small><b>${esc(b.right_value)}</b></span>` : '';
    if (b.kind === 'image') return `<div class="lb-cov is-img${big ? ' is-big' : ''}"${bg}></div>`;
    return `<div class="lb-cov lb-th-${esc(b.theme)}${big ? ' is-big' : ''}"${bg}><span class="lb-cov-t"><small>${esc(fill(b.eyebrow || ''))}</small><b>${esc(fill(b.title || b.name))}</b></span>${seal}</div>`;
  };
  const cardHTML = (c) => `<div class="lb-card" style="border-left-color:${TONE[c.tone] || TONE.brand}">${c.eyebrow ? `<small>${esc(c.eyebrow)}</small>` : ''}<b>${esc(fill(c.title))}</b><span>${esc(plain(c.body))}</span></div>`;
  const btnHTML = (c) => `<div class="lb-btnpv"><span class="lb-btn-mock">${esc(c.label)} →</span><small>Leva para: ${esc(DEST[c.destination] || 'o SiSFarm')}</small></div>`;
  const modelHTML = (m, big) => `<div class="lb-mail${big ? ' is-big' : ''}"><span class="lb-mail-ch">${m.channel === 'whatsapp' ? 'WhatsApp' : 'E-mail'}</span>${m.subject ? `<b>${esc(fill(m.subject))}</b>` : ''}<p>${esc(plain(m.body)).slice(0, big ? 400 : 120)}</p>${m.cta_label ? `<span class="lb-btn-mock is-sm">${esc(m.cta_label)}</span>` : ''}</div>`;
  const pv = (it, big) => (it.k === 'cover' ? coverHTML(it, big) : it.k === 'card' ? cardHTML(it) : it.k === 'btn' ? btnHTML(it) : modelHTML(it, big));

  // ---------- resumo, abas e vitrine ----------
  const paintSum = () => {
    const used = items.filter((x) => x.used).sort((a, b) => b.used - a.used)[0];
    const best = items.filter((x) => x.rate !== null && x.rate !== undefined).sort((a, b) => b.rate - a.rate)[0];
    const idle = items.filter((x) => !x.used).length;
    const box = (label, v, sub, k) => `<button type="button" class="lb-sum-it" ${k ? `data-sum="${k}"` : 'disabled'}><span>${label}</span><b>${esc(v)}</b><small>${esc(sub)}</small></button>`;
    $('[data-lb-sum]').innerHTML = box('Peças na biblioteca', items.length, (() => { const n = items.filter((x) => x.k === 'model').length; return n === 1 ? '1 modelo de mensagem' : `${n} modelos de mensagem`; })(), 'all')
      + box('Mais usada', used ? used.name : '—', used ? metaOf(used) : 'Nenhuma usada ainda', used ? key(used) : '')
      + box('Melhor resultado', best ? `${best.rate}% cliques` : '—', best ? best.name : 'Aparece depois dos primeiros envios', best ? key(best) : '')
      + box('Ainda sem uso', idle, idle ? 'Aparecem ao escrever a mensagem' : 'Tudo já foi usado', idle ? 'idle' : '');
  };
  const list = () => {
    const q = st.q.trim().toLowerCase();
    let out = items.filter((x) => (st.tab === 'all' || st.tab === 'idle' ? true : x.k === st.tab) && (st.tab !== 'idle' || !x.used)
      && (!q || `${x.name} ${x.title || ''} ${x.subject || ''} ${x.label || ''}`.toLowerCase().includes(q)));
    out = out.slice().sort((a, b) => (st.sort === 'uso' ? b.used - a.used : st.sort === 'res' ? (b.rate ?? -1) - (a.rate ?? -1) : b.n - a.n));
    return out;
  };
  const paintTabs = () => {
    const cnt = (k) => items.filter((x) => x.k === k).length;
    const tabs = [['all', 'Tudo', items.length, P.all]].concat(Object.keys(K).map((k) => [k, K[k].short, cnt(k), K[k].d]));
    $('[data-lb-tabs]').innerHTML = tabs.map(([k, l, n, d]) => `<button type="button" class="lb-tab${st.tab === k ? ' is-on' : ''}" data-tab="${k}" aria-pressed="${st.tab === k}">${ic(d)}${l}<span>${n}</span></button>`).join('');
  };
  const paintGallery = (anim) => {
    const rows = list();
    const g = $('[data-lb-gallery]');
    const newK = K[st.tab] ? st.tab : null;
    g.innerHTML = rows.map((it) => `<button type="button" class="lb-tile${key(it) === st.sel ? ' is-on' : ''}" role="option" aria-selected="${key(it) === st.sel}" data-sel="${key(it)}">
        <span class="lb-tile-pv">${pv(it)}</span>
        <span class="lb-tile-ft"><span class="lb-kind lb-k-${it.k}">${ic(K[it.k].d)}</span><span class="lb-tile-t"><b>${esc(it.name)}</b><small>${metaOf(it)}${it.rate != null ? ` · ${it.rate}% cliques` : ''}</small></span></span>
      </button>`).join('')
      + (rows.length ? (newK ? `<button type="button" class="lb-tile lb-tile-new" data-create="${newK}">${ic('M12 5v14M5 12h14')}<b>Novo: ${K[newK].label.toLowerCase()}</b><small>${K[newK].hint}</small></button>` : '')
        : `<div class="lb-empty"><p>Nenhuma peça com esse nome. Tente outra palavra ou veja todos os tipos.</p><button type="button" class="mk-btn mk-btn-2 mk-btn-sm" data-clear>Limpar busca</button></div>`);
    if (anim) $$('.lb-tile', g).forEach((t, i) => A(t, [{ opacity: 0, transform: 'translateY(8px)' }, { opacity: 1, transform: 'none' }], { duration: 260, delay: Math.min(i, 10) * 22, fill: 'backwards' }));
  };

  // ---------- painel da peça ----------
  const actionsOf = (it) => [
    { k: 'dup', label: 'Duplicar', d: P.dup },
    { k: 'uses', label: 'Ver onde foi usada', d: P.eye },
    { k: 'arch', label: it.k === 'model' ? 'Arquivar' : 'Apagar da biblioteca', d: P.arch, danger: true },
  ];
  const paintSide = (anim) => {
    const it = cur();
    const side = $('[data-lb-side]');
    if (!it) { side.innerHTML = '<div class="lb-side-empty"><p>Escolha uma peça para ver a prévia, onde foi usada e as ações.</p></div>'; return; }
    const uses = it.uses || [];
    side.innerHTML = `<div class="lb-side-in">
      <header class="lb-side-h">
        <span class="lb-kind lb-k-${it.k} is-lg">${ic(K[it.k].d)}</span>
        <span class="lb-side-t"><small>${K[it.k].label}</small><b>${esc(it.name)}</b>${it.created ? `<small>Criada em ${esc(it.created)}</small>` : ''}</span>
        <span class="lb-more"><button type="button" class="mk-icon-btn" aria-label="Mais ações" aria-haspopup="menu" aria-expanded="${st.menu === 'more'}" data-more>${ic(P.more, 'is-dots')}</button>
          <div class="lb-menu" role="menu" data-moremenu ${st.menu === 'more' ? '' : 'hidden'}>${actionsOf(it).map((a) => `<button type="button" role="menuitem" class="lb-mi${a.danger ? ' is-danger' : ''}" data-act="${a.k}">${ic(a.d)}<span>${a.label}</span></button>`).join('')}</div></span>
        <button type="button" class="mk-icon-btn lb-close" aria-label="Fechar" data-closeside>${ic(P.x)}</button>
      </header>
      <div class="lb-stats"><div><span>Usada em</span><b>${it.used ? `${it.used} ${it.k === 'model' ? (it.used > 1 ? 'campanhas' : 'campanha') : (it.used > 1 ? 'envios' : 'envio')}` : 'Nenhum'}</b></div>
        <div><span>Cliques</span><b class="${it.rate >= 15 ? 'is-good' : ''}">${it.rate != null ? `${it.rate}%` : '—'}</b></div></div>
      <div class="lb-side-pv">${pv(it, true)}</div>
      <p class="lb-hint">Prévia com os dados de Pedro, Cacoal-RO.</p>
      <h3 class="lb-h3" data-useshead>Onde foi usada</h3>
      ${uses.length ? `<ul class="lb-uses">${uses.map((u) => `<li><a href="${esc(u.href)}">${ic(P.send)}<span><b>${esc(u.name)}</b><small>${esc(u.res)}</small></span></a></li>`).join('')}</ul>`
        : `<p class="lb-hint">${it.k === 'model' ? (it.used ? `Começou ${it.used} campanha(s).` : 'Ainda não foi usado. Comece uma campanha com ele.') : 'Ainda não foi usada. Ela aparece como opção ao escrever a mensagem.'}</p>`}
      <div class="lb-side-act">
        <button type="button" class="mk-btn" data-use>${ic(P.camp)}${it.k === 'model' ? 'Começar campanha com ele' : 'Usar numa campanha'}</button>
        <button type="button" class="mk-btn mk-btn-2" data-edit>${ic(P.edit)}Editar</button>
      </div></div>`;
    if (anim) A($('.lb-side-in', side), [{ opacity: 0, transform: 'translateX(14px)' }, { opacity: 1, transform: 'none' }], { duration: 260 });
  };
  const openSheet = () => { if (matchMedia('(max-width: 1023px)').matches) { st.sheet = true; root.classList.add('is-sheet'); A($('[data-lb-side]'), [{ transform: 'translateY(40px)', opacity: 0 }, { transform: 'none', opacity: 1 }], { duration: 280 }); } };
  const closeSheet = () => { st.sheet = false; root.classList.remove('is-sheet'); };

  // ---------- ações ----------
  const keepSel = () => { try { sessionStorage.setItem('lbSel', st.sel); } catch (_) { /* ok */ } };
  const reload = (sel) => { if (sel) st.sel = sel; keepSel(); setTimeout(() => window.location.reload(), 650); };
  const busy = async (fn) => { try { await fn(); } catch (err) { say(err.message, true); } };
  const legacy = (attr, id) => { const b = id == null ? $(`[${attr}]`) : $(`[${attr}="${id}"]`); if (b) { keepSel(); b.click(); } else say('Atualize a página e tente de novo.', true); };
  const create = (k) => {
    st.menu = null; paintMenus();
    if (k === 'model') openModel(); else legacy({ cover: 'data-mk-ban-new', card: 'data-mk-card-new', btn: 'data-mk-cta-new' }[k]);
  };
  const edit = (it) => (it.k === 'model' ? openModel(it) : legacy({ cover: 'data-edit-b', card: 'data-edit-c', btn: 'data-edit-cta' }[it.k], it.id));
  const dup = (it) => busy(async () => {
    let r;
    if (it.k === 'model') { r = await MK.post(`/marketing/modelos/${it.id}/duplicar`, {}); say(r.message); reload(`model:${r.model.id}`); return; }
    if (it.k === 'cover') { r = await MK.post(`/marketing/biblioteca/banners/${it.id}/duplicar`, {}); say('Cópia criada. Edite o que quiser.'); reload(`cover:${r.banner.id}`); return; }
    if (it.k === 'card') { r = await MK.post('/marketing/biblioteca/cartoes', { name: `${it.name} (cópia)`.slice(0, 80), icon: it.icon, eyebrow: it.eyebrow, title: it.title, body: it.body, tone: it.tone }); say('Cópia criada. Edite o que quiser.'); reload(`card:${r.card.id}`); return; }
    r = await MK.post('/marketing/biblioteca/botoes', { label: `${it.label} (cópia)`.slice(0, 60), destination: it.destination }); say('Cópia criada. Edite o que quiser.'); reload(`btn:${r.cta.id}`);
  });
  const archive = (it) => busy(async () => {
    const isModel = it.k === 'model';
    const ok = await (MK.confirm ? MK.confirm({ title: isModel ? `Arquivar “${it.name}”?` : `Apagar “${it.name}” da biblioteca?`, text: isModel ? 'Some das opções, mas as campanhas já criadas com ele não mudam.' : 'Some das opções ao escrever. Campanhas já enviadas não mudam.', ok: isModel ? 'Arquivar' : 'Apagar', tone: 'danger' }) : Promise.resolve(window.confirm('Confirmar?')));
    if (!ok) return;
    const url = isModel ? `/marketing/modelos/${it.id}/arquivar` : { cover: `/marketing/biblioteca/banners/${it.id}/apagar`, card: `/marketing/biblioteca/cartoes/${it.id}/apagar`, btn: `/marketing/biblioteca/botoes/${it.id}/apagar` }[it.k];
    const r = await MK.post(url, {});
    say(r.message || 'Pronto.');
    const tile = $(`[data-sel="${key(it)}"]`);
    const a = A(tile, [{ opacity: 1, transform: 'none' }, { opacity: 0, transform: 'scale(.94)' }], { duration: 220, fill: 'forwards' });
    const idx = items.indexOf(it); items.splice(idx, 1);
    const next = list()[0]; st.sel = next ? key(next) : '';
    const done = () => { paintAll(); };
    if (a) a.onfinish = done; else done();
  });
  const use = (it) => busy(async () => {
    if (it.k === 'model') {
      const r = await MK.post(`/marketing/modelos/${it.id}/usar`, {});
      try { sessionStorage.setItem('mkNav', 'fwd'); } catch (_) { /* ok */ }
      window.location.href = r.href; return;
    }
    const q = { cover: `capa=${it.id}`, card: `quadro=${it.id}`, btn: `botao=${it.id}` }[it.k];
    try { sessionStorage.setItem('mkNav', 'fwd'); } catch (_) { /* ok */ }
    window.location.href = `/marketing/campanhas/nova?${q}`;
  });

  // ---------- gaveta do modelo ----------
  const mDlg = $('[data-lb-model-dialog]'), mForm = $('[data-lb-model-form]');
  let mEdit = null;
  const camps = cfg.camps || [];
  const paintModelPv = () => {
    const c = camps.find((x) => String(x.id) === mForm.campaign_id.value);
    $('[data-lb-model-pv]').innerHTML = c ? modelHTML({ channel: c.channel, subject: c.subject, body: c.body, cta_label: '' }, true) : '';
  };
  const openModel = (it) => {
    mEdit = it || null;
    $('[data-lb-model-heading]').textContent = it ? 'Editar modelo' : 'Novo modelo de mensagem';
    $('[data-lb-model-campwrap]').hidden = !!it;
    $('[data-lb-model-error]').hidden = true;
    mForm.name.value = it ? it.name : '';
    $('[data-lb-model-camp]').innerHTML = camps.length ? camps.map((c) => `<option value="${c.id}">${esc(c.name)} · ${c.channel === 'whatsapp' ? 'WhatsApp' : 'E-mail'} · ${esc(c.status)}</option>`).join('') : '<option value="">Nenhuma campanha com texto ainda</option>';
    if (it) $('[data-lb-model-pv]').innerHTML = modelHTML(it, true); else paintModelPv();
    mDlg.showModal(); mForm.name.focus();
  };
  mForm.campaign_id.addEventListener('change', () => { paintModelPv(); if (!mForm.name.value.trim()) { const c = camps.find((x) => String(x.id) === mForm.campaign_id.value); if (c) mForm.name.value = c.name; } });
  $$('[data-mk-close]', mDlg).forEach((b) => b.addEventListener('click', () => mDlg.close()));
  mForm.addEventListener('submit', (e) => {
    e.preventDefault();
    const err = $('[data-lb-model-error]');
    busy(async () => {
      try {
        const r = mEdit ? await MK.post(`/marketing/modelos/${mEdit.id}`, { name: mForm.name.value })
          : await MK.post('/marketing/modelos', { name: mForm.name.value || (camps.find((x) => String(x.id) === mForm.campaign_id.value) || {}).name, campaign_id: mForm.campaign_id.value });
        mDlg.close(); say(r.message); reload(`model:${r.model.id}`);
      } catch (ex) { err.textContent = ex.message; err.hidden = false; }
    });
  });

  // ---------- menus ----------
  const newBtn = $('[data-lb-new]'), newMenu = $('[data-lb-newmenu]');
  newMenu.innerHTML = Object.keys(K).map((k) => `<button type="button" role="menuitem" class="lb-mi is-2" data-create="${k}"><span class="lb-kind lb-k-${k}">${ic(K[k].d)}</span><span><b>${K[k].label}</b><small>${K[k].hint}</small></span></button>`).join('');
  const paintMenus = () => {
    newMenu.hidden = st.menu !== 'new'; newBtn.setAttribute('aria-expanded', String(st.menu === 'new'));
    const mm = $('[data-moremenu]'); if (mm) { mm.hidden = st.menu !== 'more'; $('[data-more]').setAttribute('aria-expanded', String(st.menu === 'more')); }
    const open = st.menu === 'new' ? newMenu : st.menu === 'more' ? mm : null;
    if (open) {
      open.classList.toggle('is-up', open.getBoundingClientRect().bottom > window.innerHeight - 12 && open.parentElement.getBoundingClientRect().top > open.offsetHeight + 20);
      A(open, [{ opacity: 0, transform: 'translateY(-4px) scale(.98)' }, { opacity: 1, transform: 'none' }], { duration: 160 });
    }
  };
  newBtn.addEventListener('click', () => { st.menu = st.menu === 'new' ? null : 'new'; paintMenus(); });
  document.addEventListener('pointerdown', (e) => { if (st.menu && !e.target.closest('[data-lb-newmenu],[data-lb-new],[data-moremenu],[data-more]')) { st.menu = null; paintMenus(); } });
  document.addEventListener('keydown', (e) => { if (e.key !== 'Escape') return; if (st.menu) { st.menu = null; paintMenus(); } else if (st.sheet) closeSheet(); });

  root.addEventListener('click', (e) => {
    const t = e.target;
    const c = t.closest('[data-create]'); if (c) { create(c.dataset.create); return; }
    const s = t.closest('[data-sel]'); if (s) { if (st.sel !== s.dataset.sel) { st.sel = s.dataset.sel; st.menu = null; $$('.lb-tile').forEach((x) => { const on = x.dataset.sel === st.sel; x.classList.toggle('is-on', on); x.setAttribute('aria-selected', String(on)); }); paintSide(true); } openSheet(); return; }
    const tb = t.closest('[data-tab]'); if (tb) { st.tab = tb.dataset.tab; paintTabs(); paintGallery(true); return; }
    const sm = t.closest('[data-sum]'); if (sm) { const k = sm.dataset.sum; if (k === 'all' || k === 'idle') { st.tab = k; paintTabs(); paintGallery(true); } else { st.sel = k; paintAll(); openSheet(); $(`[data-sel="${k}"]`)?.scrollIntoView({ block: 'nearest', behavior: reduce ? 'auto' : 'smooth' }); } return; }
    if (t.closest('[data-clear]')) { st.q = ''; $('[data-lb-q]').value = ''; st.tab = 'all'; paintTabs(); paintGallery(true); return; }
    if (t.closest('[data-more]')) { st.menu = st.menu === 'more' ? null : 'more'; paintMenus(); return; }
    if (t.closest('[data-closeside]')) { closeSheet(); return; }
    const it = cur(); if (!it) return;
    const act = t.closest('[data-act]');
    if (act) {
      st.menu = null; paintMenus();
      if (act.dataset.act === 'dup') dup(it);
      else if (act.dataset.act === 'arch') archive(it);
      else { const h = $('[data-useshead]'); h.scrollIntoView({ block: 'nearest', behavior: reduce ? 'auto' : 'smooth' }); A(h.nextElementSibling, [{ background: '#EEF3EB' }, { background: 'transparent' }], { duration: 900 }); }
      return;
    }
    if (t.closest('[data-use]')) { use(it); return; }
    if (t.closest('[data-edit]')) edit(it);
  });
  $('[data-lb-q]').addEventListener('input', (e) => { st.q = e.target.value; paintGallery(); });
  $('[data-lb-sort]').addEventListener('change', (e) => { st.sort = e.target.value; paintGallery(true); });

  const paintAll = () => { paintSum(); paintTabs(); paintGallery(); paintSide(); };
  if (!cur() && items[0]) st.sel = key(items[0]);
  paintAll();
  paintGallery(true);
  if (saved) $(`[data-sel="${saved}"]`)?.scrollIntoView({ block: 'nearest' });
})();
