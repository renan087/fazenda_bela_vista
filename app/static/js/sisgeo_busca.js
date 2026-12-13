/* SiSGeo · modal animado da busca pelo CAR. Só mostra: quem consulta e preenche o cadastro é a página.
   const tela = SisgeoBusca.abrir({ numero, aoFechar, denovo });
   tela.car({...}) ou tela.semCar(mensagem); depois tela.incra({...}) ou tela.incraFora(). Fechado o modal, as chamadas não fazem nada. */
window.SisgeoBusca = (() => {
  const esc = (t) => String(t == null ? '' : t).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const ic = (p, n = 20, w = 1.9) => `<svg width="${n}" height="${n}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="${w}" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${p}</svg>`;
  const OK = '<path d="m5 12.5 4.5 4.5L19 7.5"/>';
  const INFO = '<path d="M12 8v5"/><path d="M12 16.5v.01"/><circle cx="12" cy="12" r="9"/>';
  const FONTES = [
    ['CAR', 'Cadastro Ambiental Rural', '<path d="M5 19c0-8 5-13 14-14 0 9-5 14-12 14"/><path d="M5 19c2-4 5-7 9-9"/>', 3],
    ['INCRA', 'Registro do imóvel no SIGEF', '<path d="M12 3v18"/><path d="M6 21h12"/><path d="m12 4 7 3-7 3"/>', 2],
    ['Receita Federal', 'Inscrição do imóvel para o ITR', '<path d="M6 3h8l4 4v14H6z"/><path d="M14 3v4h4"/><path d="M9 12h6M9 16h6"/>', 2],
  ];
  const CURVAS = ['M-4 70C40 40 90 92 140 60S240 20 304 58', 'M-4 108C50 78 92 130 150 98S250 62 304 96', 'M-4 150C46 122 100 170 152 140S246 108 304 138', 'M-4 196C52 166 96 214 156 184S250 152 304 182', 'M-4 238C48 212 104 256 158 228S252 198 304 226', 'M-4 276C52 254 110 292 160 270S250 244 304 268'];
  const LETRAS = 'ABCDEFGHKMNPRSTUVXZ0123456789';

  // ------------------------------------------------------------ desenho da divisa (quadro de 300 x 300)
  const simplifica = (pts, tol) => {
    if (pts.length < 3) return pts;
    const [a, b] = [pts[0], pts[pts.length - 1]]; const dx = b[0] - a[0]; const dy = b[1] - a[1]; const n = Math.hypot(dx, dy);
    let maior = 0; let k = 0;
    for (let i = 1; i < pts.length - 1; i += 1) {
      const d = n ? Math.abs(dy * (pts[i][0] - a[0]) - dx * (pts[i][1] - a[1])) / n : Math.hypot(pts[i][0] - a[0], pts[i][1] - a[1]);
      if (d > maior) { maior = d; k = i; }
    }
    return maior <= tol ? [a, b] : [...simplifica(pts.slice(0, k + 1), tol).slice(0, -1), ...simplifica(pts.slice(k), tol)];
  };
  const desenho = (geometry) => {
    const poligonos = geometry.type === 'Polygon' ? [geometry.coordinates] : geometry.coordinates;
    const aneis = poligonos.flat();
    const todos = aneis.flat(); const lats = todos.map((p) => p[1]); const meio = (Math.min(...lats) + Math.max(...lats)) / 2;
    const k = Math.cos((meio * Math.PI) / 180); const xs = todos.map((p) => p[0] * k);
    const [x0, x1, y0, y1] = [Math.min(...xs), Math.max(...xs), Math.min(...lats), Math.max(...lats)];
    const s = 240 / (Math.max(x1 - x0, y1 - y0) || 1);
    const leva = (anel) => anel.map((p) => [150 + (p[0] * k - (x0 + x1) / 2) * s, 150 - (p[1] - (y0 + y1) / 2) * s]);
    const linha = (pts) => `M${pts.map((p) => `${p[0].toFixed(1)} ${p[1].toFixed(1)}`).join('L')}Z`;
    const caminho = (lista) => lista.map((a) => linha(simplifica(leva(a), 0.4))).join('');
    const maior = leva(aneis.reduce((a, b) => (b.length > a.length ? b : a)));
    let tol = 1; let marcos = simplifica(maior, tol);
    while (marcos.length > 17 && tol < 60) { tol *= 1.5; marcos = simplifica(maior, tol); }
    return { divisa: caminho(aneis), marcos: marcos.slice(0, -1), caminho };
  };
  const folha = (n, cor, rgb, corpo) => `<svg viewBox="0 0 300 300" aria-hidden="true"><rect class="bc-chapa" x="1" y="1" width="298" height="298" rx="24" fill="rgba(${rgb},.1)" stroke="${cor}" stroke-opacity=".55"/>${corpo}</svg>`;

  const molde = (numero) => `<div class="bc-cena"><div class="bc-conta"><b data-total>0</b><span data-total-txt>campos preenchidos</span></div>
    <div class="bc-palco"><div class="bc-pilha">
      <div class="bc-fo is-chao"><svg viewBox="0 0 300 300" aria-hidden="true"><defs><clipPath id="bc-corte"><rect width="300" height="300" rx="24"/></clipPath></defs><rect width="300" height="300" rx="24" fill="#1B2D22"/><g clip-path="url(#bc-corte)" fill="none" stroke="#3C5C47" stroke-width="1.6">${CURVAS.map((c) => `<path d="${c}"/>`).join('')}</g></svg><div class="bc-luz" data-luz></div></div>
      <div class="bc-fo f1" data-folha="1">${folha(1, '#9BCB6B', '155,203,107', '')}</div>
      <div class="bc-fo f2" data-folha="2">${folha(2, '#8DBBF0', '141,187,240', '')}</div>
      <div class="bc-fo f3" data-folha="3">${folha(3, '#F2C14E', '242,193,78', '<g class="bc-selo"><circle cx="150" cy="150" r="43" fill="#F2C14E"/><circle cx="150" cy="150" r="36" fill="none" stroke="#5A3F00" stroke-width="2" stroke-dasharray="3 4"/><path d="m132 151 13 13 24-27" fill="none" stroke="#3B2A00" stroke-width="7" stroke-linecap="round" stroke-linejoin="round"/></g>')}</div>
      <div class="bc-onda"></div></div></div>
    <div class="bc-pino" aria-hidden="true"><b data-pino></b><span data-pino-sub></span></div><p class="bc-narra" data-narra aria-live="polite"></p></div>
    <div class="bc-lado"><div class="bc-topo"><div><h2 id="bc-titulo" data-titulo tabindex="-1" autofocus>Buscando os dados do imóvel</h2><p>CAR ${esc(numero.length > 30 ? `${numero.slice(0, 15)}…${numero.slice(-4)}` : numero)}</p></div><button type="button" class="bc-x" data-fecha aria-label="Fechar">${ic('<path d="M6 6l12 12M18 6 6 18"/>')}</button></div>
    <ol class="bc-lista">${FONTES.map(([nome, sub, icone, cols], i) => `<li class="bc-fon" data-fonte="${i + 1}"><span class="bc-bo">${ic(icone)}${ic(OK, 20, 2.8)}</span><div class="bc-cab"><div><b>${nome}</b><small>${sub}</small></div><span class="bc-st" data-st>Na fila</span></div><div class="bc-abre" data-abre><div data-corpo style="--cols:${cols}"></div></div></li>`).join('')}</ol>
    <div class="bc-pe"><p data-rodape>Costuma levar alguns segundos.</p><button type="button" class="bc-b" data-denovo hidden>Tentar de novo</button><button type="button" class="bc-b" data-seguir data-fecha>Continuar preenchendo</button><button type="button" class="bc-b is-pri" data-pronto data-fecha hidden></button></div></div><i class="bc-raio" data-raio></i>`;

  function abrir({ numero, aoFechar, denovo }) {
    const calmo = matchMedia('(prefers-reduced-motion:reduce)').matches;
    const d = document.createElement('dialog');
    d.className = 'bc'; d.setAttribute('aria-labelledby', 'bc-titulo'); d.innerHTML = molde(numero);
    document.body.append(d);
    const $ = (s) => d.querySelector(s);
    const espera = (ms) => new Promise((r) => { setTimeout(r, calmo ? 0 : ms); });
    const promessa = () => { const p = {}; p.vem = new Promise((r) => { p.chega = r; }); return p; };
    // A resposta pode vir na hora: cada passo dura o mínimo para dar tempo de ler.
    const resposta = async (p, minimo) => (await Promise.all([p.vem, espera(minimo)]))[0];
    let pCar = promessa(); let pIncra = promessa(); let total = 0; let aberto = true; let estado = 'buscando'; let cifra = 0;

    const narra = (t) => { const el = $('[data-narra]'); el.textContent = t; if (!calmo) el.animate([{ opacity: 0, transform: 'translateY(8px)' }, { opacity: 1, transform: 'none' }], { duration: 400, easing: 'ease-out' }); };
    const soma = (n) => {
      if (!n) return;
      total += n; const el = $('[data-total]'); el.textContent = total;
      $('[data-total-txt]').textContent = total === 1 ? 'campo preenchido' : 'campos preenchidos';
      if (!calmo) el.animate([{ transform: 'none' }, { transform: 'scale(1.16)', color: '#B9E48A', offset: 0.35 }, { transform: 'none' }], { duration: 450, easing: 'ease-out' });
    };
    // Os valores se decifram na tela, letra por letra.
    const decifra = (els) => {
      clearInterval(cifra);
      const textos = els.map((el) => el.dataset.v); let k = 0;
      const passo = textos.map((t) => Math.max(0.9, t.length / 30)); // texto longo se decifra no mesmo tempo
      const pinta = () => els.forEach((el, i) => {
        const certo = calmo ? Infinity : Math.floor((k - 6 - i * 4) * passo[i]);
        el.textContent = certo >= textos[i].length ? textos[i] : [...textos[i]].map((c, j) => (j < certo || ' .,-'.includes(c) ? c : LETRAS[(k * 7 + j * 5 + i * 3) % LETRAS.length])).join('');
      });
      pinta();
      if (!calmo) cifra = setInterval(() => { k += 1; pinta(); if (k > 70) { clearInterval(cifra); els.forEach((el, i) => { el.textContent = textos[i]; }); } }, 40);
    };
    const marca = (n, cls, st) => {
      [$(`[data-fonte="${n}"]`), $(`[data-folha="${n}"]`)].forEach((el) => { el.classList.remove('is-lendo', 'is-ok', 'is-alerta', 'is-ruim'); if (cls) el.classList.add(cls); });
      $(`[data-fonte="${n}"] [data-st]`).textContent = st;
      const luz = $('[data-luz]'); luz.className = `bc-luz l${n}${cls === 'is-lendo' ? ' is-on' : ''}`;
    };
    const abreCorpo = (n, html) => {
      const li = $(`[data-fonte="${n}"]`); li.querySelector('[data-corpo]').innerHTML = html; li.querySelector('[data-abre]').classList.toggle('is-on', !!html);
      setTimeout(() => { if (aberto) li.scrollIntoView({ block: 'nearest', behavior: calmo ? 'auto' : 'smooth' }); }, calmo ? 0 : 560);
    };
    const aviso = (n, cls, st, texto) => { marca(n, cls, st); abreCorpo(n, `<div class="bc-box">${ic(INFO, 18, 2)}<span>${esc(texto)}</span></div>`); };
    const lendo = (n, texto) => { abreCorpo(n, ''); marca(n, 'is-lendo', 'Consultando…'); narra(texto); };
    const achou = (n, { dados, preenchidos }, texto, nota) => {
      marca(n, 'is-ok', preenchidos ? `${preenchidos} ${preenchidos === 1 ? 'preenchido' : 'preenchidos'}` : 'Encontrado');
      abreCorpo(n, `<dl class="bc-vals">${dados.map((x) => `<div${x.larga ? ' class="is-larga"' : ''}><dt>${esc(x.rotulo)}${x.mantido ? ' · mantido o seu' : ''}</dt><dd data-v="${esc(x.valor)}" title="${esc(x.valor)}"></dd></div>`).join('')}</dl>${nota ? `<div class="bc-box">${ic(INFO, 18, 2)}<span>${esc(nota)}</span></div>` : ''}`);
      decifra([...$(`[data-fonte="${n}"]`).querySelectorAll('dd')]);
      const raio = $('[data-raio]'); const bo = $(`[data-fonte="${n}"] .bc-bo`);
      raio.style.top = `${bo.getBoundingClientRect().top - d.getBoundingClientRect().top + 20}px`;
      raio.classList.remove('is-on'); void raio.offsetWidth; raio.classList.add('is-on');
      soma(preenchidos); narra(texto);
    };
    const encerra = ({ titulo, rodape, botao, repete }) => {
      $('[data-titulo]').textContent = titulo; $('[data-rodape]').textContent = rodape;
      $('[data-seguir]').hidden = true; $('[data-denovo]').hidden = !repete;
      const b = $('[data-pronto]'); b.hidden = false; b.textContent = botao;
      b.focus({ preventScroll: true });
    };

    const doCar = (r) => {
      const g = desenho(r.geometry); const areas = [[r.reserva, '#2E6B34'], [r.app, '#3E8F9E']].filter(([a]) => a && a.length);
      $('[data-folha="1"] svg').insertAdjacentHTML('beforeend', `<clipPath id="bc-divisa"><path d="${g.divisa}" clip-rule="evenodd"/></clipPath><g class="bc-ench" clip-path="url(#bc-divisa)"><path d="${g.divisa}" fill="#7FB352" fill-opacity=".78" fill-rule="evenodd"/>${areas.map(([a, cor]) => `<path d="${g.caminho(a)}" fill="${cor}"/>`).join('')}</g><path class="bc-des" pathLength="1" d="${g.divisa}" fill="none" stroke="#E4FFC4" stroke-width="4" stroke-linejoin="round"/>`);
      $('[data-folha="2"] svg').insertAdjacentHTML('beforeend', `<path d="${g.divisa}" fill="none" stroke="#8DBBF0" stroke-width="2" stroke-dasharray="7 5"/>${g.marcos.map((p, i) => `<circle class="bc-mk" style="--i:${i}" cx="${p[0].toFixed(1)}" cy="${p[1].toFixed(1)}" r="6" fill="#CFE3FB" stroke="#1F5FA8" stroke-width="2.5"/>`).join('')}`);
      $('[data-folha="1"]').getBoundingClientRect(); // a linha parte do zero
      $('[data-pino]').textContent = 'Seu imóvel'; $('[data-pino-sub]').textContent = r.resumo;
      const extras = [r.reserva && r.reserva.length && 'a reserva legal', r.app && r.app.length && 'a APP'].filter(Boolean);
      achou(1, r, `Achamos. Desenhando ${extras.length ? `a divisa${extras.length > 1 ? ', ' : ' e '}${extras.join(' e ')}` : 'a divisa do imóvel'}.`);
    };
    const registros = async () => {
      lendo(2, 'Procurando o registro certificado no INCRA…');
      marca(3, '', 'Na fila'); marca(2, 'is-lendo', 'Consultando…');
      const r = await resposta(pIncra, 1300);
      if (!aberto) return;
      if (r.fora) {
        estado = 'parcial';
        aviso(2, 'is-alerta', 'Não respondeu', 'O INCRA está fora do ar neste momento. Você pode tentar de novo ou preencher à mão depois.');
        marca(3, '', 'Precisa do INCRA'); narra('Ficamos com os dados do CAR. O resto pode vir depois.');
        encerra({ titulo: 'Parte dos dados já chegou', rodape: 'O que já veio do CAR continua preenchido.', botao: 'Continuar', repete: true });
        return;
      }
      let completo = true;
      if (r.nome) $('[data-pino]').textContent = r.nome;
      if (r.dados.length) { achou(2, r, 'Marcos no lugar. Este é o registro do imóvel.'); await espera(2200); } else {
        completo = false;
        aviso(2, '', 'Sem registro', 'Não achamos um registro único no INCRA para esta área. Preencha com os documentos do imóvel.');
      }
      if (!aberto) return;
      const rec = r.receita;
      if (!rec) { completo = false; marca(3, '', 'Precisa do INCRA'); await espera(900); } else {
        lendo(3, 'Levando o código do INCRA até a Receita…'); await espera(1200);
        if (!aberto) return;
        if (rec.cancelado) { completo = false; aviso(3, 'is-alerta', 'Cancelada', 'A inscrição ligada a este imóvel está cancelada na Receita, por isso não usamos. Confira o ITR / NIRF / CIB.'); await espera(900); }
        else if (rec.fora) { completo = false; aviso(3, 'is-alerta', 'Não respondeu', 'A consulta à Receita não está disponível agora. Preencha com o documento do ITR, se tiver.'); await espera(900); }
        else if (!rec.dados.length) { completo = false; aviso(3, '', 'Não encontrada', 'Não achamos a inscrição deste imóvel. Preencha com o documento do ITR, se tiver.'); await espera(900); }
        else { achou(3, rec, 'Inscrição encontrada na Receita.'); await espera(1700); }
      }
      if (!aberto) return;
      estado = 'pronto'; d.classList.add('is-fim'); narra('Tudo junto no mesmo terreno.');
      encerra({ titulo: !total ? 'Nada novo para preencher' : completo ? 'Cadastro preenchido' : 'Dados encontrados', rodape: 'Nada foi salvo ainda. Confira antes de salvar.', botao: 'Conferir os dados' });
    };
    const roda = async () => {
      lendo(1, 'Procurando o terreno no mapa do CAR…');
      const r = await resposta(pCar, 1500);
      if (!aberto) return;
      if (r.erro) {
        estado = 'erro'; d.classList.add('is-erro');
        aviso(1, 'is-ruim', 'Sem resultado', r.erro); marca(2, '', 'Não consultado'); marca(3, '', 'Não consultado');
        narra('Nenhum dado foi preenchido.');
        encerra({ titulo: 'Não conseguimos buscar esse CAR', rodape: r.numero ? 'Confira no recibo se o número foi copiado inteiro.' : 'Você também pode preencher à mão.', botao: r.numero ? 'Corrigir o número' : 'Voltar ao cadastro' });
        return;
      }
      doCar(r); await espera(2300);
      if (aberto) await registros();
    };
    const fecha = () => {
      if (!aberto) return;
      aberto = false; clearInterval(cifra);
      d.classList.add('is-saindo');
      setTimeout(() => { d.close(); d.remove(); if (aoFechar) aoFechar(estado); }, calmo ? 0 : 220);
    };
    d.addEventListener('cancel', (e) => { e.preventDefault(); fecha(); });
    d.querySelectorAll('[data-fecha]').forEach((b) => b.addEventListener('click', fecha));
    $('[data-denovo]').addEventListener('click', () => {
      pIncra = promessa(); estado = 'buscando';
      $('[data-denovo]').hidden = true; $('[data-pronto]').hidden = true; $('[data-seguir]').hidden = false;
      $('[data-titulo]').textContent = 'Buscando os dados do imóvel'; $('[data-rodape]').textContent = 'Costuma levar alguns segundos.'; $('[data-titulo]').focus();
      denovo(); registros();
    });
    d.showModal();
    roda();
    return {
      car: (r) => pCar.chega(r), semCar: (erro) => pCar.chega({ erro, numero: /válido|encontrado|estado/.test(erro) }),
      incra: (r) => pIncra.chega(r), incraFora: () => pIncra.chega({ fora: true }),
      aberta: () => aberto,
    };
  }
  return { abrir };
})();
