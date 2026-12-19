# SiSFarm Scanner (agente local)

Programa pequeno que roda no computador da pessoa (Windows e Mac), acha o scanner e entrega as páginas à página do
SiSFarm/SiSGeo, que manda para `/api/scanner` no servidor. Não guarda documentos e só escuta em `127.0.0.1`.

## Caminhos até o scanner

| Caminho | Sistema | Arquivo | Para quê |
|---|---|---|---|
| TWAIN | Windows | `backends/twain_win.py` | scanners de documentos (Kodak i940, Fujitsu fi, Canon DR, Avision) |
| WIA | Windows | `backends/wia_win.py` | multifuncionais (HP, Epson, Canon, Brother) |
| ICA | Mac | `backends/ica_mac.py` | driver do fabricante (Kodak i940M) ou AirScan do macOS |
| eSCL | os dois | `backends/escl.py` | scanner na rede sem driver (HP Smart Tank, EcoTank...) |
| USB | os dois | `backends/usb.py` | acha o aparelho sem driver, para indicar onde baixar |

Conferido num aparelho real: HP Smart Tank 510 series (família da 517) no Mac, por eSCL, ICA e USB (código 03f0:1954);
digitalização de verdade pelo vidro a 300 DPI em cinza: eSCL em 23 s e ICA em 8 s, A4 inteiro.
TWAIN e WIA ainda precisam do teste no Windows com o Kodak i940 e a HP.

## Rotas locais (porta 47920, ou 47921/47922 se ocupada)

- `GET /status`: versão, sistema e se o site já foi autorizado.
- `POST /parear`: abre uma janela do sistema perguntando se o site pode usar o scanner; se sim, devolve a chave.
- `GET /scanners` (chave): aparelhos achados, no formato de `POST /api/scanner/identificar`.
- `POST /escanear` (chave): `{source, address, dpi, color: cinza|cor|pb, feeder, duplex}` → páginas JPEG em base64.

Só responde a `https://sisfarm.com.br`, `https://www.sisfarm.com.br` e ao endereço do Render. Com
`SISFARM_SCANNER_DEV=1`, aceita também `http://localhost:8000`. A chave vai no cabeçalho `X-Scanner-Token`. Para tirar a
autorização de um site: `python -m scanner_agent --esquecer https://sisfarm.com.br`.

## Rodar na máquina

```bash
python3 -m venv .venv-scanner && .venv-scanner/bin/pip install -r scanner_agent/requirements.txt
.venv-scanner/bin/python -m scanner_agent
```

No Windows: `.venv-scanner\Scripts\python -m scanner_agent`. O registro fica em `agente.log`, na pasta de dados:
`%APPDATA%\SiSFarm Scanner` no Windows e `~/Library/Application Support/SiSFarm Scanner` no Mac.

## Programa instalado (passo 3)

- **Ícone com menu** (`tray.py`): ao lado do relógio no Windows e na barra de cima no Mac. Mostra a versão, o aviso de
  versão nova, a opção "Abrir junto com o computador" e "Tirar a autorização dos sites".
- **Abrir junto com o computador** (`autostart.py`): no Windows, pela lista de programas que iniciam com o usuário
  (a caixinha do instalador já vem marcada). No Mac, por um item em `~/Library/LaunchAgents`, ligado na primeira vez.
- **Uma cópia só**: se já há uma respondendo nas portas, a segunda fecha.
- **Versão nova** (`updates.py`): consulta `https://sisfarm.com.br/api/scanner/agente` ao abrir e duas vezes por dia.
  Não instala sozinho: avisa e leva ao download.
- **Sem assinatura (por decisão de 18/12/2026)**: no Windows aparece "O Windows protegeu o computador" (clicar em
  "Mais informações" e depois em "Executar assim mesmo"). No Mac, o programa abre pelo botão direito e "Abrir" ou por
  Ajustes > Privacidade e Segurança > "Abrir mesmo assim". O Mac recebe só a assinatura local gratuita (ad hoc), sem a
  qual o chip Apple não abre o programa.

## Montar os instaladores

Os três saem pelo GitHub (`.github/workflows/scanner-agent.yml`): mudar `VERSION` em `scanner_agent/__init__.py`,
fazer o commit e criar a etiqueta `scanner-vX.Y.Z`. O GitHub monta e publica no Releases:

- `SiSFarm-Scanner-Windows.exe` (Inno Setup, `build/windows.iss`; instala sem pedir administrador)
- `SiSFarm-Scanner-Mac-Apple.dmg` e `SiSFarm-Scanner-Mac-Intel.dmg` (`build/build_mac.sh`)

O site manda baixar por `/api/scanner/agente/baixar/windows`, `/mac_apple` e `/mac_intel`. Para montar o do Mac
nesta máquina: `scanner_agent/build/build_mac.sh Apple` (sai em `dist-scanner/`).

## Driver do scanner

Não guardamos nem repassamos driver (decisão de 18/12/2026). O site mostra o link oficial do fabricante, avisa se ele
não estiver respondendo e explica como achar o driver. Depois que a pessoa baixa, a página chama `POST /driver`
com `{"marca": "hp"}`: abre uma janela do sistema para escolher o arquivo, confere a assinatura digital (Windows:
Authenticode; Mac: Gatekeeper, que exige Developer ID e notarização) e só abre o instalador se quem assinou for o
fabricante da marca (`driver_signers` em `app/data/scanners.json`). A autorização de administrador quem dá é a pessoa.
