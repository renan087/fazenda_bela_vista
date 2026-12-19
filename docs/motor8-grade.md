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

## Definição da foto Esri

No executor a foto é lida em zoom 17 sempre que o retângulo do imóvel couber em 640 partes (`EXECUTOR_MAX_TILES`), o que cobre qualquer imóvel compacto até os 4.500 ha por análise. Acima disso o zoom cai um nível e `esri_full_detail` fica falso. Fora do executor (servidor Web e scripts) o limite continua em 144 partes, para preservar a memória.

`SISGEO_ESRI_MAX_TILES` no Workflow troca o limite sem novo deploy do código: 144 volta ao comportamento anterior. O valor usado em cada análise fica em `esri_tile_budget`.

Medido em um Mac (17/12/2026), antes → depois: 1.000 ha 2,5 → 3,2 s; 2.000 ha 3,0 → 4,4 s; 4.000 ha 3,7 → 7,5 s, com pico de 0,8 GB. Imóveis que já cabiam em zoom 17 não mudam. A concordância entre o imóvel inteiro e o recorte subiu de 82 para 91% em Araguari, de 83 para 92% em Angico e de 92 para 97% em Três Lagoas. O acerto agregado nas cinco janelas ficou em 76,2% (antes 76,5%): lavoura perene e anual melhoram; pastagem e silvicultura recuam, porque o imóvel grande passa a ter os mesmos erros que o recorte em zoom 17 já tinha.

Causas conhecidas e ainda abertas em zoom 17: estrada reta com cercas gera sinal de fileiras e vira lavoura perene; talhão de eucalipto com altura de dossel baixa ou desigual no mapa de 10 m fica como vegetação nativa. Um filtro de largura mínima para as fileiras foi testado e descartado: derrubaria metade da evidência de café em lavouras estreitas.

## Construções do Google (18/12/2026)

Nos motores 7 e 8 a classe "Construções" segue o Google Open Buildings, o mesmo das benfeitorias. Antes, o mapa final herdava a
área urbana da base (MapBiomas ou WorldCover, em blocos de 30 m) e a regra do telhado claro, e chegava a 2,6 vezes a medida real.

- O Web manda os contornos na tarefa (`buildings`): os que a tela já trouxe em `/sisgeo/benfeitorias` (guardados 30 dias) ou uma
  consulta nova (`sisgeo_saved.buildings_for_task`). Lista cortada (mais de 3.000) ou maior que 1,2 MB não vai; se o Google não
  responder, a revisão segue como antes.
- No executor (`area_esri_engine._google_buildings`): pixel de 10 m coberto pelo menos pela metade vira construção; construção
  menor, com pelo menos 50 m², fica com o pixel mais coberto; nos 30 m em volta, a foto não pode chamar nada de construção.
  Longe delas, a leitura da foto continua valendo (obra depois de 2023).
- No mapa final (`build_consolidated_10m`): construção da base que o Google não confirma volta para a classe que o motor viu,
  antes de guardar a base da confirmação (prévia e confirmação continuam iguais). Sugestões aceitas ainda podem cobrir uma casa.
- `engine.construcoes_google` registra se a lista veio, quantos contornos e quantos pixels.

Medido nos cinco imóveis de referência (Google → mapa final, antes → depois): Vila Valério 2,61 ha → 6,85 → 2,31;
Bebedouro 0,67 → 4,23 → 1,21; Araguari 2,90 → 2,61 → 2,70; Três Lagoas 0,69 → 0,22 → 0,45; Angico 5,93 → 19,79 → 5,64.
