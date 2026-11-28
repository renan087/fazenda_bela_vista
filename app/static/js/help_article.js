(() => {
  // Abrir inicia o GIF; recolher descarrega a imagem e interrompe a animação.
  document.querySelectorAll(".kb-demo, .hc-demo").forEach((details) => {
    details.addEventListener("toggle", () => {
      const image = details.querySelector("img");
      if (!image) return;
      if (details.open) image.src = image.dataset.demoSrc || "";
      else image.removeAttribute("src");
    });
  });

  // Lightbox para ampliar capturas de tela
  const dialog = document.querySelector("[data-hc-lightbox]");
  const imgEl = document.querySelector("[data-hc-lightbox-img]");
  const capEl = document.querySelector("[data-hc-lightbox-caption]");
  const closeBtn = document.querySelector("[data-hc-lightbox-close]");
  if (!dialog || !imgEl) return;

  document.querySelectorAll("[data-hc-zoom]").forEach((btn) => {
    btn.addEventListener("click", () => {
      imgEl.src = btn.dataset.hcZoom || "";
      imgEl.alt = btn.dataset.hcZoomCaption || "";
      if (capEl) capEl.textContent = btn.dataset.hcZoomCaption || "Tela do SiSFarm";
      if (typeof dialog.showModal === "function") dialog.showModal();
    });
  });

  if (closeBtn) {
    closeBtn.addEventListener("click", () => dialog.close());
  }
  dialog.addEventListener("click", (ev) => {
    if (ev.target === dialog) dialog.close();
  });
})();
