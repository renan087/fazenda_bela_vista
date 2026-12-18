# Motor 8 e grade de culturas

A grade é opcional e deve ser preparada antes da consulta. O serviço Web lê o cache de SISGEO_SEASONS_DIR (por padrão ~/.cache/sisgeo/seasons) e envia só a janela necessária na tarefa. O worker não precisa da conta do Earth Engine. Mantenha os dados e as saídas fora do Git.

1. Em um ambiente com Earth Engine e acesso à Esri, execute `python -m scripts.sisgeo_preparar_motor8 --grade-agricola area.geojson` para cada região. Use o mesmo volume de cache do Web. Atualize quando a imagem mudar e no início do ano. O ano civil anterior identifica a safra de dados Sentinel-2.
2. Para a comparação, use um arquivo JSON privado com nomes como chaves e geometrias GeoJSON como valores. Verifique o plano com `python -m scripts.sisgeo_comparar_motores areas.json`.
3. Depois de publicar a versão do workflow com grade, execute `python -m scripts.sisgeo_comparar_motores areas.json --render /caminho/privado/bateria` no cliente configurado com RENDER_API_KEY e SISGEO_RENDER_TASK. Cada par gera duas tarefas faturáveis. Reutilize a pasta para retomar, crie outra para repetir a medição. Não configure a chave no worker.

A grade de 72 células de 30 m usa margem de seis células em cada direção. Cada bloco é classificado com a mesma extensão em zoom 17. O arquivo guarda somente o interior agrícola homogêneo da grade fina, a pelo menos duas células da transição. A troca de votos entre anual e perene antecede a revisão dos pivôs. Não há substituição direta de pasto ou vegetação nativa. Etapas posteriores de agrupamento ainda podem alterar bordas.

Sem blocos preparados ou com fator abaixo de três, a análise segue o caminho multiescala original do Motor 8. A classificação de outras classes e a seleção de detalhe continuam dependendo da cena. Verifique engine.multiscale, fontes, esri_missing_tiles, a versão efetiva e os tempos do worker. Uma quantidade nula de células agrícolas pode significar ausência de bloco ou ausência de interior agrícola. O custo de preparação é separado do tempo do worker.

## O que cada análise registra

Em `engine`, no resultado guardado em `sisgeo_jobs.result`, e em uma linha do log do Web e do executor:

- `esri_zoom`, `esri_mpp`, `esri_tiles`, `esri_retried_tiles` e `esri_full_detail` (falso quando a foto ficou abaixo do zoom 17).
- `fontes` e `fontes_faltando`: MapBiomas, dossel, WorldCover e, no Motor 8, Sentinel-2 e grade agrícola.
- `multiscale.s2_source` e `multiscale.crop_source`: `tarefa` (veio do Web), `disco` (cache do executor) ou `ausente`.
- `build`: versão do código do executor (`RENDER_GIT_COMMIT`). `reserva` e `reserva_de` quando outro motor respondeu.

Foto incompleta não é mais preenchida: a parte que falha ganha uma segunda rodada e, se continuar faltando, a análise é recusada como "satélite indisponível" e a fila tenta de novo. O mesmo vale para as imagens de detalhe em zoom 17.

O cache é lido pela safra mais recente preparada, entre o ano anterior e o que veio antes dele. Na virada do ano a safra antiga continua valendo até a nova ser preparada.
