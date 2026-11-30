// Janela "Gerar relatório do estoque": mostra só os ajustes do relatório escolhido e a prévia.
(() => {
  const dialog = document.querySelector('[data-rp]');
  if (!dialog) return;
  const form = dialog.querySelector('[data-rp-form]');
  const $ = (sel) => dialog.querySelector(sel);
  const periodo = $('[data-rp-periodo]');
  const vencidos = $('[data-rp-vencidos]');
  const valores = $('[data-rp-valores]');
  const today = new Date(`${dialog.dataset.today}T12:00:00`);
  const seasonStart = dialog.dataset.seasonStart ? new Date(`${dialog.dataset.seasonStart}T12:00:00`) : null;
  const br = (d) => d.toLocaleDateString('pt-BR');

  const rangeLabel = (key) => {
    const start = new Date(today);
    if (key === 'mes') { start.setDate(1); return `${br(start)} a ${br(today)}`; }
    if (key === 'passado') {
      const end = new Date(today); end.setDate(0);
      const first = new Date(end); first.setDate(1);
      return `${br(first)} a ${br(end)}`;
    }
    if (key === 'safra' && seasonStart) return `${br(seasonStart)} a ${br(today)} (safra em andamento)`;
    start.setDate(start.getDate() - 89);
    return `${br(start)} a ${br(today)}`;
  };

  const update = () => {
    const input = form.querySelector('input[name="modelo"]:checked') || form.querySelector('input[name="modelo"]');
    if (!input) return;
    const opt = input.closest('.rp-opt');
    const key = input.value;
    dialog.querySelectorAll('[data-rp-for]').forEach((el) => {
      el.hidden = !el.dataset.rpFor.split(' ').includes(key);
    });
    $('[data-rp-title]').textContent = opt.dataset.title;
    $('[data-rp-pages]').textContent = opt.dataset.pages;
    const img = $('[data-rp-preview]');
    const src = key === 'validades' && vencidos && !vencidos.checked ? opt.dataset.imgOff : opt.dataset.img;
    if (src && img.getAttribute('src') !== src) img.setAttribute('src', src);
    const withValues = key === 'completo' || (opt.dataset.values === '1' && !!valores && valores.checked);
    const chip = $('[data-rp-chip]');
    chip.textContent = withValues ? 'Com valores em R$' : 'Sem valores em R$';
    chip.classList.toggle('is-on', withValues);
    const hint = $('[data-rp-values-hint]');
    if (hint) hint.textContent = key === 'compras' ? 'Estimativa da compra pelo custo médio.' : 'Custo médio e valor de cada item.';
    if (periodo) {
      const custom = periodo.value === 'datas';
      $('[data-rp-dates]').hidden = !custom;
      $('[data-rp-range]').hidden = custom;
      $('[data-rp-range]').textContent = custom ? '' : rangeLabel(periodo.value);
    }
  };

  const open = () => {
    document.querySelectorAll('details.io-menu[open]').forEach((d) => { d.open = false; });
    update();
    dialog.showModal();
  };
  const close = () => dialog.close();

  document.querySelectorAll('[data-rp-open]').forEach((b) => b.addEventListener('click', open));
  dialog.querySelectorAll('[data-rp-close]').forEach((b) => b.addEventListener('click', close));
  // clicar fora da janela fecha (Esc já fecha pelo próprio <dialog>)
  dialog.addEventListener('click', (e) => { if (e.target === dialog) close(); });
  form.addEventListener('change', update);
  form.addEventListener('submit', () => setTimeout(close, 50));
  if (new URLSearchParams(location.search).get('relatorio') === '1') open();
})();
