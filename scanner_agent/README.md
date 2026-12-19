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

## Empacotar (passo 3)

Cada sistema gera o seu: o instalador do Windows sai de uma máquina Windows e o do Mac, de um Mac.

```bash
pyinstaller --name "SiSFarm Scanner" --windowed --noconfirm scanner_agent/__main__.py
```

Pendente no passo 3: ícone, abrir junto com o computador, assinatura do instalador (Windows) e notarização (Mac) e a
página de download no SiSFarm.
