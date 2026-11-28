(() => {
  // Demonstração animada: só carrega o GIF quando a pessoa pede.
  document.querySelectorAll("[data-hc-demo]").forEach((btn) => {
    btn.addEventListener("click", () => {
      if (btn.classList.contains("is-playing")) return;
      const img = document.createElement("img");
      img.src = btn.dataset.hcDemo;
      img.alt = btn.closest("figure")?.querySelector("figcaption")?.textContent || "Demonstração animada";
      btn.replaceChildren(img);
      btn.classList.add("is-playing");
      btn.removeAttribute("aria-label");
    });
  });

  // Ampliar capturas de tela
  const dialog = document.querySelector("[data-hc-lightbox]");
  const imgEl = document.querySelector("[data-hc-lightbox-img]");
  const capEl = document.querySelector("[data-hc-lightbox-caption]");
  if (dialog && imgEl) {
    document.querySelectorAll("[data-hc-zoom]").forEach((btn) => {
      btn.addEventListener("click", () => {
        imgEl.src = btn.dataset.hcZoom || "";
        imgEl.alt = btn.dataset.hcZoomCaption || "";
        if (capEl) capEl.textContent = btn.dataset.hcZoomCaption || "Tela do SiSFarm";
        if (typeof dialog.showModal === "function") dialog.showModal();
      });
    });
    document.querySelector("[data-hc-lightbox-close]")?.addEventListener("click", () => dialog.close());
    dialog.addEventListener("click", (ev) => { if (ev.target === dialog) dialog.close(); });
  }

  // Avaliação do tutorial
  const box = document.querySelector("[data-hc-rate]");
  if (!box) return;
  const csrf = box.querySelector('[name="csrf_token"]').value;
  const step = (name) => box.querySelectorAll("[data-hc-rate-step]").forEach((el) => { el.hidden = el.dataset.hcRateStep !== name; });
  const form = box.querySelector("form");
  const err = box.querySelector("[data-hc-rate-err]");
  const msg = box.querySelector("[data-hc-rate-msg]");
  const pez = box.querySelector("[data-hc-rate-pez]");

  const send = async (helpful) => {
    const body = new URLSearchParams({ csrf_token: csrf, util: helpful ? "sim" : "nao" });
    if (!helpful) {
      body.set("motivo", form.querySelector('[name="motivo"]:checked')?.value || "");
      body.set("comentario", form.querySelector('[name="comentario"]').value.trim());
    }
    err.hidden = true;
    try {
      const res = await fetch(box.dataset.url, { method: "POST", body, credentials: "same-origin" });
      if (!res.ok) throw new Error(String(res.status));
    } catch (e) {
      if (helpful) { step("no"); }
      err.hidden = false;
      return;
    }
    msg.textContent = helpful
      ? "Obrigado! Que bom que deu certo."
      : "Obrigado por avisar. Vamos melhorar este tutorial. Enquanto isso, o Pezinho pode ajudar agora.";
    if (pez) pez.hidden = helpful;
    step("done");
  };

  box.querySelector("[data-hc-rate-yes]").addEventListener("click", () => send(true));
  box.querySelector("[data-hc-rate-no]").addEventListener("click", () => { step("no"); form.querySelector("input, textarea")?.focus(); });
  box.querySelector("[data-hc-rate-cancel]").addEventListener("click", () => { err.hidden = true; step("ask"); });
  box.querySelector("[data-hc-rate-change]").addEventListener("click", () => step("ask"));
  form.addEventListener("submit", (ev) => { ev.preventDefault(); send(false); });
})();
