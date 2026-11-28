# Central de Ajuda do SiSFarm

A Central de Ajuda em `/ajuda`, o endpoint de sugestões `/ajuda/api/sugestoes` e a ferramenta `consultar_ajuda_sisfarm` do Pezinho leem os mesmos arquivos em [artigos](ajuda/artigos/).

## Estrutura dos artigos

- O nome do arquivo `.md` é o identificador público estável (`slug`) do tutorial.
- O cabeçalho YAML define `title`, `category`, `journey`, `level`, `read_time`, `menu_path`, `path`, `write`, `pezinho_can_execute`, `summary`, `aliases`, `prerequisites`, `related`, `redirect_from` e `demo_gif`.
- No corpo Markdown, os passos usam `### 1. Título` dentro de `## Passo a passo`, podendo embutir capturas diretamente no passo com `![Legenda](arquivo.webp)`.
- As mídias ficam em `docs/ajuda/midias/<slug>/` e são servidas por `/ajuda/midias/<slug>/<arquivo>` respeitando as permissões do artigo.

## Atualizar capturas e GIFs reais

O pipeline em `scripts/ajuda/capturar.py` sobe um servidor efêmero com SQLite descartável e dados fictícios (`scripts/ajuda/ambiente.py`), percorre as telas reais no Google Chrome Headless (via CDP) e exporta WebPs e GIFs anotados com fonte TrueType UTF-8 (`scripts/ajuda/exportar.py`):

```bash
source .venv/bin/activate && python scripts/ajuda/capturar.py
```
