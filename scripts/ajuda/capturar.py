"""Captura todas as telas reais e GIFs da Central de Ajuda usando Chrome Headless + CDP."""
from __future__ import annotations

import asyncio
import base64
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

import websockets

ROOT = Path(__file__).resolve().parents[2]
CHROME_CANDIDATES = (
    os.environ.get("HELP_CHROME", ""),
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/usr/bin/google-chrome",
    "/usr/bin/chromium",
    "/usr/bin/chromium-browser",
)


def _find_chrome() -> str:
    for path in CHROME_CANDIDATES:
        if path and Path(path).exists():
            return path
    raise RuntimeError("Google Chrome / Chromium não encontrado. Defina HELP_CHROME.")


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class CDPClient:
    def __init__(self, ws_url: str):
        self.ws_url = ws_url
        self.ws = None
        self._id = 0

    async def __aenter__(self):
        self.ws = await websockets.connect(self.ws_url, max_size=30 * 1024 * 1024)
        await self.send("Page.enable")
        await self.send("Runtime.enable")
        await self.send("Network.enable")
        await self.send("Emulation.setEmulatedMedia", {"features": [{"name": "prefers-reduced-motion", "value": "reduce"}]})
        return self

    async def __aexit__(self, *args):
        if self.ws:
            await self.ws.close()

    async def send(self, method: str, params: dict | None = None) -> dict:
        self._id += 1
        req_id = self._id
        await self.ws.send(json.dumps({"id": req_id, "method": method, "params": params or {}}))
        while True:
            raw = await self.ws.recv()
            msg = json.loads(raw)
            if msg.get("id") == req_id:
                if "error" in msg:
                    raise RuntimeError(f"CDP {method} erro: {msg['error']}")
                return msg.get("result", {})

    async def set_viewport(self, width: int, height: int, mobile: bool = False) -> None:
        await self.send(
            "Emulation.setDeviceMetricsOverride",
            {"width": width, "height": height, "deviceScaleFactor": 1, "mobile": mobile},
        )

    async def set_cookie(self, name: str, value: str, url: str) -> None:
        await self.send("Network.setCookie", {"name": name, "value": value, "url": url, "httpOnly": True})

    async def clear_cookies(self) -> None:
        await self.send("Network.clearBrowserCookies")

    async def goto(self, url: str, wait: float = 0.55) -> None:
        await self.send("Page.navigate", {"url": url})
        # Aguarda readyState complete
        for _ in range(40):
            res = await self.eval("document.readyState")
            if res == "complete":
                break
            await asyncio.sleep(0.1)
        await asyncio.sleep(wait)
        # Oculta banner de cookies/consentimento para não poluir capturas da Central de Ajuda
        await self.eval("""(() => {
          document.querySelectorAll('[id*="cookie"], [class*="cookie"], [data-cookie-banner]').forEach(el => {
            if (el.offsetHeight > 0 && el.offsetHeight < 260) el.style.display = 'none';
          });
        })()""")

    async def eval(self, expr: str):
        res = await self.send(
            "Runtime.evaluate",
            {"expression": expr, "returnByValue": True, "awaitPromise": True},
        )
        return res.get("result", {}).get("value")

    async def box_of(self, selector: str) -> dict | None:
        if not selector:
            return None
        js = f"""(() => {{
          const list = document.querySelectorAll({json.dumps(selector)});
          for (const el of list) {{
            const r = el.getBoundingClientRect();
            const st = getComputedStyle(el);
            if (r.width > 2 && r.height > 2 && st.visibility !== 'hidden' && st.display !== 'none') {{
              return {{x: r.left, y: r.top, width: r.width, height: r.height}};
            }}
          }}
          return null;
        }})()"""
        return await self.eval(js)

    async def click(self, selector: str) -> bool:
        js = f"""(() => {{
          const list = document.querySelectorAll({json.dumps(selector)});
          for (const el of list) {{
            const r = el.getBoundingClientRect();
            const st = getComputedStyle(el);
            if (r.width > 2 && r.height > 2 && st.visibility !== 'hidden' && st.display !== 'none') {{
              el.click();
              return true;
            }}
          }}
          return false;
        }})()"""
        ok = bool(await self.eval(js))
        await asyncio.sleep(0.45)
        return ok

    async def fill(self, selector: str, value: str) -> bool:
        js = f"""(() => {{
          const el = document.querySelector({json.dumps(selector)});
          if (!el) return false;
          el.focus();
          el.value = {json.dumps(value)};
          el.dispatchEvent(new Event('input', {{bubbles: true}}));
          el.dispatchEvent(new Event('change', {{bubbles: true}}));
          return true;
        }})()"""
        ok = bool(await self.eval(js))
        await asyncio.sleep(0.25)
        return ok

    async def screenshot(self, path: Path) -> None:
        res = await self.send("Page.captureScreenshot", {"format": "png"})
        path.write_bytes(base64.b64decode(res["data"]))


async def capture_all() -> None:
    chrome_bin = _find_chrome()
    temp_dir = Path(tempfile.mkdtemp(prefix="sisfarm-help-cap-"))
    user_data = temp_dir / "chrome-profile"
    server = subprocess.Popen(
        [sys.executable, str(ROOT / "scripts/ajuda/ambiente.py")],
        stdout=subprocess.PIPE,
        stderr=sys.stderr,
        text=True,
    )
    chrome = None
    try:
        line = server.stdout.readline()
        if not line:
            raise RuntimeError("Servidor efêmero não retornou porta.")
        conn = json.loads(line)
        base = f"http://127.0.0.1:{conn['port']}"
        cdp_port = _free_port()

        chrome = subprocess.Popen(
            [
                chrome_bin,
                "--headless=new",
                f"--remote-debugging-port={cdp_port}",
                f"--user-data-dir={user_data}",
                "--no-first-run",
                "--no-default-browser-check",
                "--disable-gpu",
                "--disable-background-networking",
                "--window-size=1280,820",
                "about:blank",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

        # Aguarda endpoint CDP subir
        ws_url = None
        for _ in range(50):
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{cdp_port}/json/list", timeout=1) as resp:
                    tabs = json.loads(resp.read().decode())
                    page_tab = next((t for t in tabs if t.get("type") == "page"), None)
                    if page_tab and page_tab.get("webSocketDebuggerUrl"):
                        ws_url = page_tab["webSocketDebuggerUrl"]
                        break
            except Exception:
                time.sleep(0.15)
        if not ws_url:
            raise RuntimeError("Chrome Headless não respondeu no CDP.")

        frames: list[dict] = []

        async with CDPClient(ws_url) as cdp:
            async def snap(slug: str, caption: str, selector: str = "", photo: str | None = None,
                           gif: str | None = None, step: int | None = None) -> None:
                img_path = temp_dir / f"f_{len(frames)}.png"
                box = await cdp.box_of(selector) if selector else None
                await cdp.screenshot(img_path)
                frames.append(
                    {
                        "slug": slug,
                        "file": gif,
                        "photo": photo,
                        "image": str(img_path),
                        "box": box,
                        "caption": caption,
                        "step": step,
                    }
                )

            await cdp.set_viewport(1280, 800, mobile=False)

            # 1) Recuperar acesso (público, antes do login)
            await cdp.goto(f"{base}/login/recuperar-senha")
            await cdp.fill("input[name=email]", "ana@example.test")
            await snap("recuperar-acesso", "Digite seu e-mail de acesso e clique em Enviar link", "input[name=email]", photo="email.webp", step=1)

            # 2) Selecionar fazenda e safra (sem contexto pré-definido)
            await cdp.set_cookie("help_demo", conn["cookie_no_ctx"], base)
            await cdp.goto(f"{base}/producao")
            await snap("selecionar-fazenda-e-safra", "1. Escolha a fazenda onde vai trabalhar", "[role=radio]", gif="trocar.gif", step=1)
            await cdp.click("[role=radio]")
            await snap("selecionar-fazenda-e-safra", "2. Selecione a safra ativa da fazenda", "button[type=submit], .cg-btn-primary", photo="escolha.webp", gif="trocar.gif", step=2)

            # Ativa cookie com fazenda e safra já selecionadas para o restante das capturas
            await cdp.set_cookie("help_demo", conn["cookie"], base)
            await cdp.goto(f"{base}/dashboard")
            await snap("selecionar-fazenda-e-safra", "3. Confira a fazenda e a safra no topo da tela", "[data-context-picker-open]", gif="trocar.gif", step=3)
            await snap("primeiro-acesso-e-navegacao", "Menu lateral à esquerda e seletor de fazenda/safra no topo", "[data-context-picker-open]", photo="painel.webp", step=1)

            # Mobile seletor de contexto
            await cdp.set_viewport(390, 740, mobile=True)
            await cdp.goto(f"{base}/dashboard")
            await cdp.click("[data-context-picker-open]")
            await snap("selecionar-fazenda-e-safra", "No celular, escolha fazenda/safra e toque em Aplicar", "[data-context-picker-apply]", photo="celular.webp", step=2)
            await cdp.set_viewport(1280, 800, mobile=False)

            # 3) Fazendas + GIF
            await cdp.goto(f"{base}/fazendas")
            await snap("cadastrar-fazenda", "1. Em Propriedade › Fazendas, clique em Nova fazenda", 'a[href="/fazendas/nova"]', gif="fazenda.gif", step=1)
            await cdp.goto(f"{base}/fazendas/nova")
            await cdp.fill("input[name=name]", "Fazenda Bela Vista")
            await snap("cadastrar-fazenda", "2. Preencha nome, município, área e importe o CAR/KML", "input[name=name]", photo="cadastro.webp", gif="fazenda.gif", step=2)

            # 4) Safras
            await cdp.goto(f"{base}/safras")
            await snap("cadastrar-safra", "Clique em Nova safra para criar um novo ciclo produtivo", 'a[href="/safras/nova"], .sf-btn-primary', photo="lista.webp", step=1)

            # 5) Talhões + GIF
            await cdp.goto(f"{base}/setores")
            await snap("cadastrar-talhao", "1. Em Setores e talhões, clique em Novo setor", "[data-plots-launch-open]", gif="cadastro.gif", step=1)
            await cdp.click("[data-plots-launch-open]")
            await cdp.fill("[data-stw-name]", "Gleba do Mirante")
            await snap("cadastrar-talhao", "2. Informe o nome do setor e a área em hectares", "[data-stw-area]", photo="identificacao.webp", gif="cadastro.gif", step=2)
            await cdp.fill("[data-stw-area]", "4,20")
            await cdp.click("[data-stw-next]")
            await snap("cadastrar-talhao", "3. Avance pelas etapas de Mapa, Plantio e Manejo até Conferir", "[data-stw-next]", gif="cadastro.gif", step=3)

            # 6) Mapa e Variedades
            await cdp.goto(f"{base}/mapa")
            await snap("mapa-da-fazenda", "Visualize os talhões e camadas no Mapa da fazenda", "main h1, .sf-page-title", photo="mapa.webp", step=1)

            await cdp.goto(f"{base}/variedades")
            await snap("gerenciar-variedades", "Cadastre as cultivares de café plantadas na fazenda", "button[type=submit], .sf-btn-primary, main h1", photo="variedades.webp", step=1)

            # 7) Lavoura e Clima
            await cdp.goto(f"{base}/lavoura")
            await snap("visao-geral-lavoura", "Acompanhe nutrição, solo e pragas de cada talhão em um só lugar", "main h1, .lv-head, .sf-page-title", photo="visao-geral.webp", step=1)

            await cdp.goto(f"{base}/fertilizacao")
            await snap("registrar-adubacao", "1. Em Lavoura › Adubação, clique em Nova adubação", 'a[href="/fertilizacao/nova"], .sf-btn-primary', gif="adubacao.gif", step=1)
            await cdp.goto(f"{base}/fertilizacao/nova")
            await snap("registrar-adubacao", "2. Escolha o talhão, o adubo do estoque e a quantidade aplicada", "form, main h1", photo="nova-adubacao.webp", gif="adubacao.gif", step=2)

            await cdp.goto(f"{base}/fertilizacao/agendamentos")
            await snap("consultar-agenda", "Programe e acompanhe as atividades planejadas na Agenda", 'a[href="/fertilizacao/agendamentos/novo"], .sf-btn-primary, main h1', photo="agenda.webp", step=1)

            await cdp.goto(f"{base}/analise-solo")
            await snap("analise-de-solo", "1. Importe o laudo em PDF com IA ou cadastre os valores manualmente", "main [data-soil-import-open], main .sf-btn-primary, main button", photo="solo.webp", gif="solo.gif", step=1)
            await snap("analise-de-solo", "2. Confira os nutrientes extraídos e salve no histórico do talhão", "main h1", gif="solo.gif", step=2)
            await snap("recomendacao-de-solo", "Abra uma análise de solo salva para gerar a recomendação agronômica", "main h1", photo="recomendacao.webp", step=1)

            await cdp.goto(f"{base}/pragas")
            await snap("pragas-e-pulverizacoes", "1. Acompanhe os focos de pragas por nível de controle", "main h1, .sf-btn-primary", photo="pragas.webp", gif="pragas.gif", step=1)
            await cdp.goto(f"{base}/pragas/pulverizacoes")
            await snap("pragas-e-pulverizacoes", "2. Registre pulverizações com calda, dose e período de carência", "main h1, .sf-btn-primary", gif="pragas.gif", step=2)

            await cdp.goto(f"{base}/pluviometria")
            await snap("registrar-chuva", "Anote a data e os milímetros de chuva lidos no pluviômetro", ".sf-btn-primary, main h1", photo="chuva.webp", step=1)

            await cdp.goto(f"{base}/irrigacao")
            await snap("registrar-irrigacao", "Registre a lâmina de água e duração por talhão", ".sf-btn-primary, main h1", photo="irrigacao.webp", step=1)

            # 8) Colheita, Classificação e Venda
            await cdp.goto(f"{base}/producao")
            await snap("registrar-colheita", "1. Em Lotes e colheitas, clique em Registrar colheita", 'a[href="/producao/colheitas/nova"]', gif="colheita.gif", step=1)
            await cdp.goto(f"{base}/producao/colheitas/nova")
            await cdp.click(".hf-plot")
            await cdp.fill("input[name=harvest_date]", "2026-09-02")
            await snap("registrar-colheita", "2. Escolha o talhão, a data e avance para Quantidade", ".hf-plot", gif="colheita.gif", step=2)
            await cdp.click("[data-vw-next]")
            await cdp.fill("[data-hf-qty]", "480")
            await snap("registrar-colheita", "3. Escolha a unidade (Litros, Sacos ou Sacas) e informe o volume", "[data-hf-qty]", photo="quantidade.webp", gif="colheita.gif", step=3)
            await cdp.click("[data-vw-next]")
            await snap("registrar-colheita", "4. Revise tudo na etapa Conferir e clique em Confirmar colheita", "[data-vw-submit]", gif="colheita.gif", step=4)

            await cdp.goto(f"{base}/producao/lotes/1")
            await snap("conferir-lote", "Confira o saldo livre do lote e informe o beneficiamento real", "h2, .lt-kpi, main h1", photo="ficha.webp", step=1)

            await cdp.goto(f"{base}/producao/classificacao")
            await snap("classificar-cafe", "1. Em Classificação do café, clique em Nova análise", 'a[href="/producao/classificacao/nova"]', photo="classificacao.webp", gif="classificacao.gif", step=1)
            await snap("atributos-sensoriais", "Acompanhe bebida, peneira, defeitos e nota SCA dos seus lotes", "main h1, .sf-page-title", photo="atributos.webp", step=1)
            await cdp.goto(f"{base}/producao/classificacao/nova")
            await snap("classificar-cafe", "2. Selecione o lote e preencha os dados físicos e sensoriais", "select, form, main h1", gif="classificacao.gif", step=2)

            await cdp.goto(f"{base}/producao/comercializacao")
            await snap("registrar-venda", "1. Em Comercialização, clique em Nova venda", 'a[href="/producao/vendas/nova"]', gif="venda.gif", step=1)
            await cdp.goto(f"{base}/producao/vendas/nova")
            await snap("registrar-venda", "2. Escolha comprador, lote, quantidade de sacas e preço por saca", "form, main h1", photo="venda.webp", gif="venda.gif", step=2)

            await cdp.goto(f"{base}/producao/compradores")
            await snap("gerenciar-compradores", "Cadastre cooperativas e corretoras com busca automática de CNPJ/CEP", ".sf-btn-primary, main h1", photo="compradores.webp", step=1)

            await cdp.goto(f"{base}/notas-fiscais")
            await snap("notas-fiscais", "Acompanhe rascunhos fiscais, prévia XML e configuração de NF-e", "main h1, .sf-page-title", photo="notas-fiscais.webp", step=1)

            # 9) Insumos, Máquinas e Financeiro
            await cdp.goto(f"{base}/insumos")
            await snap("registrar-compra-insumo", "1. Em Insumos e máquinas, clique em Nova compra", 'a[href="/insumos/comprados/nova"], .sf-btn-primary', gif="compra.gif", step=1)
            await cdp.goto(f"{base}/insumos/comprados/nova")
            await snap("registrar-compra-insumo", "2. Informe produto, embalagens, valor e forma de pagamento", "form, main h1", photo="nova-compra.webp", gif="compra.gif", step=2)

            await cdp.goto(f"{base}/insumos/estoque")
            await snap("movimentar-estoque", "Consulte saldos por item, alertas de estoque baixo e registre saídas", "main h1, .sf-page-title", photo="estoque.webp", step=1)

            await cdp.goto(f"{base}/insumos/patrimonio")
            await snap("maquinas-e-manutencoes", "Gerencie tratores, máquinas, benfeitorias e revisões preventivas", ".sf-btn-primary, main h1", photo="patrimonio.webp", step=1)

            await cdp.goto(f"{base}/gestao-financeira")
            await snap("extrato-financeiro", "Acompanhe entradas, saídas e saldo líquido da fazenda", "main h1, .sf-page-title", photo="extrato.webp", step=1)

            await cdp.goto(f"{base}/gestao-financeira/contas")
            await snap("contas-pagar-receber", "Controle contas a pagar e receber, vencimentos e baixas de parcelas", ".sf-btn-primary, main h1", photo="contas.webp", step=1)

            await cdp.goto(f"{base}/custos-por-setor")
            await snap("custos-por-setor", "Compare o custo por hectare e por saca entre os talhões da safra", "main h1, .sf-page-title", photo="custos-setor.webp", step=1)

            # 10) Pezinho, Documentos e Conta
            await cdp.goto(f"{base}/mobile/assistente")
            await snap("conversar-com-pezinho", "Envie mensagens, áudio ou foto de nota fiscal para o Pezinho", "textarea, input, main", photo="pezinho.webp", step=1)

            await cdp.goto(f"{base}/mobile/assistente/whatsapp")
            await snap("vincular-whatsapp", "Informe seu número com DDD e conclua o vínculo no WhatsApp", "form, main h1", photo="whatsapp.webp", step=1)

            await cdp.goto(f"{base}/assinatura-digital")
            await snap("assinatura-digital", "Envie PDFs para assinatura eletrônica e acompanhe o status", ".sf-btn-primary, main h1", photo="assinatura.webp", step=1)

            await cdp.goto(f"{base}/certificados-digitais")
            await snap("certificados-digitais", "Cadastre certificados A1 (.pfx/.p12) e acompanhe a validade", ".sf-btn-primary, main h1", photo="certificados.webp", step=1)

            await cdp.goto(f"{base}/meu-perfil")
            await snap("alterar-perfil-e-seguranca", "Edite nome, senha e configure o Autenticador (2FA)", "main h1, form", photo="perfil.webp", step=1)

            await cdp.goto(f"{base}/usuarios")
            await snap("cadastrar-usuario", "Convide sua equipe e defina permissões por módulo", ".sf-btn-primary, main h1", photo="usuarios.webp", step=1)

            await cdp.goto(f"{base}/minha-assinatura")
            await snap("minha-assinatura", "Consulte seu plano, limites de uso e faturas (Pix ou Cartão)", "main h1, .sf-page-title", photo="assinatura-plano.webp", step=1)

        (temp_dir / "frames.json").write_text(json.dumps(frames, ensure_ascii=False), encoding="utf-8")
        subprocess.run([sys.executable, str(ROOT / "scripts/ajuda/exportar.py"), str(temp_dir)], check=True)
        print(f"Captura concluída: {len(frames)} quadros exportados com sucesso.")
    finally:
        if chrome:
            chrome.terminate()
            try:
                chrome.wait(timeout=5)
            except Exception:
                chrome.kill()
        server.terminate()
        try:
            server.wait(timeout=5)
        except Exception:
            server.kill()
        shutil.rmtree(temp_dir, ignore_errors=True)


if __name__ == "__main__":
    asyncio.run(capture_all())
