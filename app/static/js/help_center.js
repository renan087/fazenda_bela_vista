(() => {
  const esc = (v) =>
    String(v || "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");

  // Filtro instantâneo por módulo (chips)
  const chipGroup = document.querySelector("[data-hc-chips]");
  const modulesWrap = document.querySelector("[data-hc-modules]");
  if (chipGroup && modulesWrap) {
    const chips = Array.from(chipGroup.querySelectorAll("[data-hc-filter]"));
    const cards = Array.from(modulesWrap.querySelectorAll("[data-hc-module]"));
    chips.forEach((btn) => {
      btn.addEventListener("click", () => {
        const chosen = btn.dataset.hcFilter;
        chips.forEach((c) => c.setAttribute("aria-pressed", c === btn ? "true" : "false"));
        cards.forEach((card) => {
          card.hidden = chosen !== "all" && card.dataset.hcModule !== chosen;
        });
      });
    });
  }

  // Sugestões instantâneas na busca
  const input = document.querySelector("[data-hc-input]");
  const box = document.querySelector("[data-hc-suggest]");
  const wrap = document.querySelector("[data-hc-search-wrap]");
  if (!input || !box || !wrap) return;

  let timer = null;
  let controller = null;

  const hide = () => {
    box.hidden = true;
    box.innerHTML = "";
  };

  const render = (items) => {
    if (!items || !items.length) {
      hide();
      return;
    }
    box.innerHTML = items
      .map(
        (it) =>
          `<a href="${esc(it.url)}">` +
          `<small>${esc(it.category)}${it.menu_path ? " · " + esc(it.menu_path) : ""}</small>` +
          `<strong>${esc(it.title)}</strong>` +
          `<span>${esc(it.summary)}</span>` +
          `</a>`
      )
      .join("");
    box.hidden = false;
  };

  input.addEventListener("input", () => {
    const q = input.value.trim();
    clearTimeout(timer);
    if (q.length < 2) {
      hide();
      return;
    }
    timer = setTimeout(async () => {
      if (controller) controller.abort();
      controller = new AbortController();
      try {
        const res = await fetch(`/ajuda/api/sugestoes?q=${encodeURIComponent(q)}`, {
          signal: controller.signal,
          headers: { Accept: "application/json" },
        });
        if (!res.ok) return hide();
        const data = await res.json();
        render(data.items || []);
      } catch (_) {
        // Ignora abort/rede
      }
    }, 180);
  });

  document.addEventListener("click", (ev) => {
    if (!wrap.contains(ev.target)) hide();
  });

  input.addEventListener("keydown", (ev) => {
    if (ev.key === "Escape") hide();
  });
})();
