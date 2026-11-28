(() => {
  const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  const csrf = document.querySelector('meta[name="csrf-token"]')?.content || "";
  const pezImg = "/static/img/pezinho/icone-cabecalho.png";
  const icons = { leaf: "M5 19c8 0 14-6 14-14-8 0-14 5-14 12v2zM5 19l7-7" };

  // Registra a busca que levou ao tutorial (alimenta “Mais buscados” e “Mais procurados”).
  const track = (q, slug, total) => {
    if (!csrf || !q) return;
    const body = new URLSearchParams({ csrf_token: csrf, q, slug: slug || "", total: String(total || 0) });
    if (navigator.sendBeacon) navigator.sendBeacon("/ajuda/api/busca", body);
    else fetch("/ajuda/api/busca", { method: "POST", body, keepalive: true, credentials: "same-origin" }).catch(() => {});
  };

  const askPezinho = (text) => {
    if (window.Pezinho && typeof window.Pezinho.ask === "function") window.Pezinho.ask(text || "");
    else window.location.href = "/mobile/assistente";
  };
  document.addEventListener("click", (ev) => {
    const btn = ev.target.closest("[data-hc-ask]");
    if (!btn) return;
    ev.preventDefault();
    askPezinho(btn.dataset.hcAsk || "");
  });

  // Resultados da página de busca
  document.querySelectorAll("[data-hc-result]").forEach((link) => {
    link.addEventListener("click", () => track(link.dataset.hcQuery, link.dataset.hcResult, link.dataset.hcTotal));
  });

  // Menu do cabeçalho no celular
  const menuBtn = document.querySelector("[data-hc-menu]");
  const nav = document.querySelector("[data-hc-nav]");
  if (menuBtn && nav) {
    const setMenu = (on) => { nav.classList.toggle("is-open", on); menuBtn.setAttribute("aria-expanded", on ? "true" : "false"); };
    menuBtn.addEventListener("click", (ev) => { ev.stopPropagation(); setMenu(!nav.classList.contains("is-open")); });
    document.addEventListener("click", (ev) => { if (!nav.contains(ev.target)) setMenu(false); });
    document.addEventListener("keydown", (ev) => { if (ev.key === "Escape") setMenu(false); });
    nav.addEventListener("click", (ev) => { if (ev.target.closest("a")) setMenu(false); });
  }

  // Sugestões enquanto digita
  document.querySelectorAll("[data-hc-search-wrap]").forEach((wrap) => {
    const input = wrap.querySelector("[data-hc-input]");
    const box = wrap.querySelector("[data-hc-suggest]");
    if (!input || !box) return;
    let timer = null;
    let controller = null;
    let items = [];
    let active = -1;

    const hide = () => { box.hidden = true; box.innerHTML = ""; active = -1; input.setAttribute("aria-expanded", "false"); };
    const links = () => Array.from(box.querySelectorAll(".hc-sug"));
    const mark = () => links().forEach((el, i) => el.classList.toggle("is-active", i === active));

    const render = (q) => {
      const rows = items.map((it) => `
        <a class="hc-sug" href="${esc(it.url)}" data-slug="${esc(it.slug)}">
          <span class="hc-sug-ico"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${icons.leaf}"/></svg></span>
          <span class="hc-sug-txt"><strong>${esc(it.title)}</strong><small>${esc(it.category)} · ${esc(it.read_time)} min</small></span>
        </a>`).join("");
      const pez = window.Pezinho ? `
        <div class="hc-sug-sep"></div>
        <button type="button" class="hc-sug hc-sug-pez" data-hc-ask="${esc(q)}">
          <img src="${pezImg}" alt=""><span>Perguntar ao Pezinho: <strong>“${esc(q)}”</strong></span>
        </button>` : "";
      box.innerHTML = (items.length
        ? `<div class="hc-sug-h">Tutoriais que podem ajudar</div>${rows}`
        : `<p class="hc-sug-empty">Não achamos um tutorial com essas palavras. Tente outra palavra${window.Pezinho ? " ou pergunte ao Pezinho" : ""}.</p>`) + pez;
      box.hidden = false;
      input.setAttribute("aria-expanded", "true");
      active = -1;
      box.querySelectorAll("a.hc-sug").forEach((a) => a.addEventListener("click", () => track(q, a.dataset.slug, items.length)));
    };

    const load = async (q) => {
      if (controller) controller.abort();
      controller = new AbortController();
      try {
        const res = await fetch(`/ajuda/api/sugestoes?q=${encodeURIComponent(q)}`, { signal: controller.signal, credentials: "same-origin" });
        if (!res.ok) return hide();
        items = (await res.json()).items || [];
        if (input.value.trim() === q) render(q);
      } catch (err) {
        if (err.name !== "AbortError") hide();
      }
    };

    input.addEventListener("input", () => {
      clearTimeout(timer);
      const q = input.value.trim();
      if (q.length < 2) return hide();
      timer = setTimeout(() => load(q), 180);
    });
    input.addEventListener("focus", () => { if (input.value.trim().length >= 2 && box.hidden) load(input.value.trim()); });
    input.addEventListener("keydown", (ev) => {
      const list = links();
      if (ev.key === "Escape") return hide();
      if (box.hidden || !list.length) return;
      if (ev.key === "ArrowDown") { ev.preventDefault(); active = (active + 1) % list.length; mark(); }
      else if (ev.key === "ArrowUp") { ev.preventDefault(); active = (active - 1 + list.length) % list.length; mark(); }
      else if (ev.key === "Enter" && active >= 0) { ev.preventDefault(); list[active].click(); }
    });
    document.addEventListener("click", (ev) => { if (!wrap.contains(ev.target)) hide(); });
  });
})();
