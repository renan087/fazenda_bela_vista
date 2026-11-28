# Central de Ajuda do SiSFarm

A Central em `/ajuda` e a ferramenta do Pezinho leem os mesmos arquivos em [artigos](ajuda/artigos/). O nome do arquivo é o identificador público estável do tutorial. Mantenha os passos, o resultado e as soluções no corpo do artigo. No cabeçalho YAML, associe o destino, termos equivalentes, artigos relacionados e mídias. As imagens ficam em `docs/ajuda/midias/<identificador>/` e são servidas com a visibilidade do artigo.

## Atualizar as mídias do piloto

O roteiro Playwright em `scripts/ajuda/capturar.cjs` cria um banco SQLite descartável e percorre as telas com dados fictícios. Rode com Node, Playwright, Chromium e o ambiente Python do projeto. Defina `HELP_TAILWIND` com o caminho de uma cópia local do script de estilos usado em `base.html` e, se necessário, `HELP_CHROME` e `HELP_PYTHON` com os executáveis. A partir da raiz, execute `node scripts/ajuda/capturar.cjs`. O roteiro exporta as mídias e abre cada tutorial para verificar o carregamento das imagens, a reprodução dos GIFs e a busca no celular.
