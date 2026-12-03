/* Ficha da máquina: corrigir ou excluir uma leitura avulsa, mostrando o que muda antes de confirmar. */
(function () {
  'use strict';
  const dataEl = document.querySelector('[data-mr-data]');
  const dlg = document.querySelector('[data-mr-drawer]');
  if (!dataEl || !dlg) return;
  const DATA = JSON.parse(dataEl.textContent);
  const $ = (s) => dlg.querySelector(s);
  const form = $('[data-mr-form]');
  const value = $('[data-mr-value]');
  const submit = $('[data-mr-submit]');
  const error = $('[data-mr-error]');
  let row = null;
  let id = null;
  let mode = 'editar';

  const qty = (n) => `${Number(n || 0).toLocaleString('pt-BR', { maximumFractionDigits: 2 })} ${DATA.unit}`;
  const typed = () => (Number(value.value.replace(/\D/g, '')) || 0) / 100;
  const mask = (n) => Number(n).toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const due = (plan, meter) => {
    const left = Math.round((plan.due - meter) * 100) / 100;
    if (!meter) return 'sem leitura';
    return left < 0 ? `passou ${qty(-left)}` : left === 0 ? 'vence agora' : `faltam ${qty(left)}`;
  };
  function line(label, before, after) {
    const el = document.createElement('div');
    const name = document.createElement('span');
    const now = document.createElement('span');
    const next = document.createElement('strong');
    name.textContent = label;
    next.textContent = after;
    now.append(before === after ? '' : `${before} → `, next);
    el.append(name, now);
    return el;
  }
  function problem() {
    if (mode === 'excluir') return '';
    const n = typed();
    if (!n) return 'Informe o valor certo da leitura.';
    if (Math.abs(n - row.reading) < 0.005) return 'Digite o valor certo: este é o que já estava.';
    if (n < row.low) return `Não pode ser menor que a leitura anterior (${qty(row.low)}).`;
    if (row.high !== null && n > row.high) return `Não pode ser maior que uma leitura feita depois (${qty(row.high)}).`;
    return '';
  }
  function showError(text) {
    error.textContent = text;
    error.classList.toggle('io-hidden', !text);
  }
  function render() {
    const bad = problem();
    const box = $('[data-mr-impact]');
    box.replaceChildren();
    const title = document.createElement('strong');
    title.textContent = 'O que muda';
    box.append(title);
    if (bad) {
      const p = document.createElement('p');
      p.textContent = 'Informe o valor certo para ver o resultado.';
      box.append(p);
    } else {
      const before = Math.max(row.rest, row.reading);
      const after = mode === 'excluir' ? row.rest : Math.max(row.rest, typed());
      box.append(line(DATA.unit === 'km' ? 'Hodômetro da máquina' : 'Horímetro da máquina', qty(before), after ? qty(after) : 'sem leitura'));
      DATA.plans.forEach((p) => box.append(line(p.name, due(p, before), due(p, after))));
    }
  }
  function setMode(next) {
    mode = next;
    dlg.querySelectorAll('[data-mr-mode]').forEach((b) => {
      const on = b.dataset.mrMode === mode;
      b.classList.toggle('is-on', on);
      b.setAttribute('aria-pressed', on ? 'true' : 'false');
    });
    dlg.querySelectorAll('[data-mr-only]').forEach((el) => el.classList.toggle('io-hidden', el.dataset.mrOnly !== mode));
    form.action = `${form.dataset.base}${id}/${mode}`;
    submit.textContent = mode === 'excluir' ? 'Excluir leitura' : 'Confirmar correção';
    submit.classList.toggle('is-danger', mode === 'excluir');
    showError('');
    render();
  }
  function open(trigger) {
    id = trigger.dataset.mrOpen;
    row = DATA.readings[id];
    if (!row) return;
    form.reset();
    submit.disabled = false;
    value.value = mask(row.reading);
    $('[data-mr-date]').textContent = row.read_on;
    $('[data-mr-old]').textContent = qty(row.reading);
    $('[data-mr-hint]').textContent = `Estava ${qty(row.reading)}.${row.low ? ` A leitura anterior é ${qty(row.low)}.` : ''}${row.high !== null ? ` A seguinte é ${qty(row.high)}.` : ''}`;
    trigger.closest('.io-tl').classList.add('is-fixing');
    setMode('editar');
    dlg.showModal();
    value.focus();
    value.select();
  }
  document.addEventListener('click', (e) => {
    const trigger = e.target.closest('[data-mr-open]');
    if (trigger) open(trigger);
  });
  dlg.addEventListener('click', (e) => { if (e.target === dlg || e.target.closest('[data-mr-close]')) dlg.close(); });
  dlg.addEventListener('close', () => document.querySelectorAll('.io-tl.is-fixing').forEach((el) => el.classList.remove('is-fixing')));
  dlg.querySelectorAll('[data-mr-mode]').forEach((b) => b.addEventListener('click', () => setMode(b.dataset.mrMode)));
  value.addEventListener('input', () => { // máscara decimal do SiSFarm: digitar 100 mostra 1,00
    const digits = value.value.replace(/\D/g, '').replace(/^0+/, '').slice(0, 11);
    value.value = digits ? mask(Number(digits) / 100) : '';
    showError('');
    render();
  });
  form.addEventListener('submit', (e) => {
    const bad = problem();
    if (bad) { e.preventDefault(); showError(bad); value.focus(); return; }
    submit.disabled = true;
  });
}());
