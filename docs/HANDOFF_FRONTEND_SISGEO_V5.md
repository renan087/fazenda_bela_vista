# HANDOFF FRONTEND — SiSGeo Motor 5 (`HANDOFF_FRONTEND_SISGEO_V5.md`)

> **Destinatário:** Equipe / agente de frontend (Claude) responsável pela camada visual (`HTML`, `CSS`, `JavaScript` e templates Jinja2).  
> **Escopo:** Integração visual dos novos recursos do backend do **SiSGeo Motor 5** já implementados, testados e homologados em backend (commits locais na branch `main`).  
> **Regra de ouro:** Nenhuma alteração de uso do solo é gravada sem confirmação explícita do usuário (**rascunho → conferir → confirmar**).

---

## 1. O que mudou no Backend (resumo executivo)

1. **Motor 5 é agora o motor principal padrão** de `POST /analise-area/conferir` para **todos os usuários** com acesso ao SiSGeo (não exige mais `?motor=5` nem ser super admin).
   - Os motores anteriores (`motor=1|2|3|4`) continuam funcionando integralmente para comparação/auditoria.
   - Em caso de falha inesperada no Earth Engine, o backend faz **reserva automática (`V5 → V4 → V1`)** e sinaliza `engine.reserva = true` e `engine.reserva_de = 5`.
   - Flags de diagnóstico/experimento (`fontes`, `diag`, `perfil`, `cache`) continuam **restritas ao super admin**.
2. **Visão computacional CBERS-4A 2 m (`CC-BY 4.0`) + refinamento de bordas 2 m** roda integrada ao Motor 5 com cache persistente em 3 níveis (disco local → **Cloudflare R2** separado em `dev/` vs. `prod/` → INPE/BDC) e degradação graciosa se o INPE estiver indisponível.
3. **Consolidação nativa em 10 m mutuamente exclusiva (`data.consolidated`)**: devolve todas as classes somando **exatamente** `perimeter.area_ha` (com eventual `sem_classificacao`), diferenciando área mantida da base, sugestões de alta confiança, dúvidas pendentes e confirmações do usuário.
4. **IA multimodal em cascata Anthropic (`data.vision_ai`)**: acionada **somente** quando houver dúvidas inconclusivas (`status == "ia"`), usando **Claude Haiku (`claude-haiku-5-5`) → Claude Opus (`claude-opus-5-5`)** exclusivamente via `ai_models.py` sobre recortes CBERS-4A 2 m (`CC-BY 4.0`). Pode devolver `evidencia_insuficiente` (`status: "incerto"`).
5. **Módulo Solo (`POST /analise-area/solo`)**: corrigido para **MapBiomas Solo Coleção 4 (`_psd_`)** com fallback automático para Coleção 3, expondo `is_estimate: true` e profundidades (`0–10`, `10–20`, `20–30 cm`) sempre como **estimativa geoespacial** (nunca laudo laboratorial).
6. **Módulo Benfeitorias (`POST /analise-area/benfeitorias`)**: integrado a **Open Buildings v3 + Open Buildings 2.5D Temporal (`2023`)**, sem duplicidade, trazendo `height_m` (altura estimada), `reference_year` (`2023`) e faixas estritamente descritivas de **porte** (nunca inferindo automaticamente "casa" vs. "galpão" só pela altura).

---

## 2. Contratos de API (Endpoints, Parâmetros e JSON)

Todos os endpoints `POST` exigem:
- Sessão web autenticada com permissão ao módulo SiSGeo (`_area_analysis_denied`);
- `csrf_token` no `FormData` (`validate_csrf`);
- `geometry`: string JSON GeoJSON (`Polygon` ou `MultiPolygon` em WGS84 `EPSG:4326`).

---

### 2.1 `POST /analise-area/conferir` (Motor 5 padrão)

**FormData de entrada:**
- `csrf_token` *(obrigatório)*
- `geometry` *(obrigatório, GeoJSON string)*
- `motor` *(opcional: `""` ou `"5"` = Motor 5 padrão; `"1"|"2"|"3"|"4"` = motores anteriores)*
- Flags **somente super admin** (ignoradas para demais usuários):
  - `fontes`: ex. `svm_lin`, `sem_visao`, `sem_ia`, `mb11`
  - `perfil`: `"1"` retorna `eecu_s`
  - `diag`: `"1"` retorna diagnóstico fenológico por mancha
  - `cache`: `"1"` (somente `motor=4`)

**Resposta `200 OK` (`{ "ok": true, "data": { ... } }`):**

```json
{
  "year": 2024,
  "engine_version": 5,
  "elapsed_s": 18.4,
  "eecu_s": 1197.8,
  "source": "Motor SiSFarm v5 (SVM RBF + concordância por cosseno, 10 m...) · ... · Imagens CBERS-4A WPM 2 m © INPE / Brazil Data Cube (CC-BY 4.0)",
  "note": "Sugestões automáticas: ...",
  "suggestions": [
    {
      "id": "v1",
      "to": "lavoura_perene",
      "to_name": "Lavoura perene",
      "to_color": "#8E3B7E",
      "kind": "pomar",
      "source_origin": "visao_cbers_2m",
      "from": "pastagem",
      "from_name": "Pastagem",
      "from_color": "#F2C230",
      "hectares": 46.53,
      "hectares_label": "46,53 ha",
      "confidence": "alta",
      "score": 0.968,
      "reason": "Pomar/lavoura perene confirmado por visão CBERS-4A 2 m (fileiras ~6,9 m) e cobertura estável no ano.",
      "center": [-14.091498, -43.688501],
      "geometry": { "type": "MultiPolygon", "coordinates": [...] },
      "shape": { "type": "MultiPolygon", "coordinates": [...] },
      "vision_metrics": {
        "fft_log_z": 7.48,
        "fft_conc": 0.48,
        "coherence": 0.622,
        "row_spacing_m": 6.9,
        "stable_green_frac": 0.972
      }
    }
  ],
  "doubts": [
    {
      "id": "dv1",
      "from": "pastagem",
      "to": "lavoura_perene",
      "kind": "pomar_visao",
      "source_origin": "visao_cbers_2m",
      "hectares": 4.96,
      "score": 0.68,
      "reason": "Sinal limítrofe de fileiras na imagem CBERS-4A 2 m; requer verificação visual ou IA multimodal.",
      "status": "ia",
      "center": [-14.096766, -43.68057],
      "bbox_px": [2616, 1164, 3092, 1328],
      "shape": { "type": "MultiPolygon", "coordinates": [...] }
    }
  ],
  "engine": {
    "classes": [ { "key": "vegetacao", "name": "Vegetação nativa", "color": "#2F8F4E", "hectares": 296.11, "hectares_label": "296,11 ha", "share": 55.4 } ],
    "agreement_pct": 88.5,
    "classified_pct": 96.1,
    "classifier": "svm_rbf",
    "auxiliary_classifier": "cosine_minimum_distance",
    "agreement_metric": "concordancia_discreta_entre_classificadores",
    "calibrated_probability": false,
    "classifier_agreement_pct": 96.1,
    "fontes": ["agro", "ch", "emb"],
    "fontes_faltando": [],
    "radar": false,
    "imagem_insuficiente": false,
    "reserva": false,
    "overlay": "data:image/png;base64,...",
    "overlay_bounds": [[-14.0986, -43.7311], [-14.0762, -43.6726]]
  },
  "vision": {
    "status": "ok",
    "available": true,
    "scene_id": "CBERS4A_WPM_PCA_RGB321_20261019_201_131",
    "collection": "CB4A-WPM-PCA-FUSED-1",
    "scene_date": "2026-10-19",
    "resolution_m": 2.0,
    "epsg": 32723,
    "cache_hit": true,
    "cache_tier": "r2",
    "radiometry": { "nodata_pct": 0.0, "cloud_pct": 0.04, "shadow_pct": 0.0, "usable_pct": 99.96 },
    "detected_perennial_ha": 46.53,
    "candidates": [ ... ],
    "inconclusive": [ ... ],
    "rejected": [ ... ],
    "license": "CC-BY 4.0",
    "attribution": "Imagens CBERS-4A WPM 2 m © INPE / Brazil Data Cube (CC-BY 4.0)",
    "elapsed_s": 7.58
  },
  "vision_ai": {
    "ran": true,
    "provider": "anthropic",
    "fast_model": "claude-haiku-5-5",
    "opus_model": "claude-opus-5-5",
    "escalations": 1,
    "total_cost_usd": 0.013828,
    "total_latency_s": 7.77,
    "resolved": [
      {
        "doubt_id": "dv1",
        "status": "incerto",
        "classe": "evidencia_insuficiente",
        "confianca": 0.0,
        "justificativa": "O contorno mistura coberturas sem uma predominante clara...",
        "model": "claude-opus-5-5",
        "escalated": true,
        "image_license": "CC-BY 4.0 (CBERS-4A WPM 2 m, INPE/BDC)"
      }
    ]
  },
  "consolidated": {
    "resolution_m": 10.0,
    "mutually_exclusive": true,
    "min_ha_by_class": { "construcoes": 0.05, "agua": 0.05, "vegetacao": 0.15, "lavoura_perene": 0.25, "lavoura": 0.25, "pastagem": 0.50 },
    "total_ha": 534.48,
    "perimeter_area_ha": 534.48,
    "classes": [
      { "key": "vegetacao", "name": "Vegetação nativa", "color": "#2F8F4E", "hectares": 294.97, "hectares_label": "294,97 ha", "share": 55.19 }
    ],
    "by_status_ha": {
      "base_mapbiomas": 429.40,
      "sugestao_alta_confianca": 99.75,
      "duvida_pendente": 5.33,
      "confirmado_usuario": 0.00
    },
    "overlay": "data:image/png;base64,...",
    "overlay_bounds": [[-14.0986, -43.7311], [-14.0762, -43.6726]],
    "grid_shape": [651, 249]
  }
}
```

**Estados de erro/degradação que o frontend DEVE tratar sem quebrar a tela:**
- `422` (`{"ok": false, "message": "..."}`): erro de validação/satélite com mensagem pronta em pt-BR.
- `502`: erro inesperado de infraestrutura (exibir botão "Tentar de novo").
- `vision.available === false` (`status` em `"sem_cena"`, `"nublado_ou_incompleto"`, `"ignorado_area_grande"`, `"indisponivel"`): **não é erro fatal** — exibir aviso discreto ("Visão 2 m indisponível nesta área/momento; exibindo conferência de 10 m") e manter normalmente `suggestions`, `doubts`, `engine` e `consolidated`.
- `engine.reserva === true`: o Motor 5 caiu no plano de reserva (`engine_version: 4` ou `1`) — `vision` e `consolidated` podem estar ausentes; renderizar o layout clássico do Motor 4 sem erro.
- `vision_ai` pode estar ausente ou ter `ran: false` (sem dúvidas pendentes ou sem chave Anthropic).

---

### 2.2 `POST /analise-area/solo` (MapBiomas Solo Coleção 4 + fallback Coleção 3)

**Novos/garantidos campos em `data`:**
- `collection`: `"4"` (ou `"3"` no fallback)
- `is_estimate`: `true` *(sempre)*
- `disclaimer`: texto explícito informando que são **estimativas geoespaciais** e não substituem análise laboratorial
- `mix`: `{ "sand": 67, "silt": 12, "clay": 21 }` *(percentuais `0–100` na camada 0–30 cm)*
- `by_depth`: lista por profundidade (`0–10 cm`, `10–20 cm`, `20–30 cm`) com percentuais de areia/silte/argila
- `units` / `scale_validated`: metadados de unidade (`%` convertida a partir de `g/kg ÷ 10`)

---

### 2.3 `POST /analise-area/benfeitorias` (Open Buildings v3 + 2.5D Temporal)

**Novos campos em `data`:**
- `reference_year`: `2023`
- `reference_period`: `"2016–2023"`
- `temporal_25d_used`: `true | false`
- `temporal_25d_added`: inteiro (construções novas recuperadas pelo 2.5D Temporal sem duplicar v3)
- `temporal_25d_deduped`: inteiro (sobreposições deduplicadas contra o v3)
- `height_summary`: `{ "measured_count": 9, "mean_m": 5.7, "max_m": 8.2, "note": "Altura estimada por satélite (2.5D Temporal); não define automaticamente se a edificação é casa ou galpão." }`
- `sizes`: faixas descritivas de **porte** (`Construções de pequeno porte`, `Construções de médio porte`, `Estruturas de grande porte` — **nunca** rotular automaticamente "casa" ou "galpão" apenas pela altura)
- Cada item em `largest[]` e `buildings[].properties` agora inclui: `height_m` (pode ser `null`), `reference_year`, `source` (`"open_buildings_v3"` ou `"open_buildings_25d_temporal"`).

---

## 3. Diretrizes de UX e Regras Obrigatórias para o Frontend (Claude)

1. **Conformidade visual (`GEMINI.md`):** usar a paleta oficial do SiSFarm (`#16201A`, `#5B6660`, `#F3F5F2`, `#FFFFFF`, `#446A36`, `#294127`, semântico `#1F7A3A` / `#D18A00` / `#B42318` / `#1F5FA8`), zero rolagem horizontal, alvos de toque `≥ 44px` no mobile, cache busting `?v=` obrigatório ao editar CSS/JS e **não alterar o menu lateral (`base.html`)**.
2. **Hierarquia de confiança na UI:**
   - **Sugestões de alta confiança (`suggestions` com `confidence === "alta"`):** podem vir pré-selecionadas para aceite em lote, sempre mostrando *antes → depois* em hectares antes de aplicar no botão de confirmar. Destacar quando `source_origin === "visao_cbers_2m"` com selo discreto (ex.: *"Confirmado em 2 m"*).
   - **Dúvidas pendentes (`doubts`):** nunca pré-selecionar nem alterar áreas automaticamente. Se houver entrada correspondente em `vision_ai.resolved` por `doubt_id`, exibir a `justificativa` e o `status` (`"incerto"` = *"Sem evidência suficiente — confira na imagem"* vs. `"resolvido_ia"` = sugestão para conferência do usuário).
   - **Áreas confirmadas pelo usuário:** distinguir claramente no resumo consolidado (`consolidated.by_status_ha.confirmado_usuario`).
3. **Concordância entre classificadores (`engine.classifier_agreement_pct`):**
   - **NUNCA** exibir como "probabilidade calibrada" ou "certeza estatística". Usar rótulo claro como *"Concordância entre modelos (SVM × Cosseno)"* quando exibido em detalhes técnicos (`engine.calibrated_probability === false`).
4. **Atribuições obrigatórias de licença (rodapé do painel / laudo):**
   - Exibir `data.source` (que já concatena automaticamente as atribuições obrigatórias `CC-BY 4.0` para CBERS-4A/INPE, AlphaEarth Google/DeepMind, Meta/WRI CanopyHeight, Dynamic World, Open Buildings e `CC-BY-SA 4.0` para MapBiomas).
5. **Solo e Benfeitorias:**
   - Em **Solo**, manter o selo/nota de **Estimativa por satélite (não substitui análise laboratorial)** e exibir a tabela de profundidades (`0–10`, `10–20`, `20–30 cm`) quando presente.
   - Em **Benfeitorias**, mostrar o ano de referência (`2023`) e a altura estimada (`média` / `máxima` e no tooltip de cada construção quando `height_m != null`), sem classificar automaticamente casa vs. galpão.
6. **Diferença entre `consolidated.classes` e `engine.classes`:**
   - Sempre usar **`consolidated.classes`** (e `consolidated.overlay`) para exibir o quadro consolidado de áreas do Motor 5 — ele garante soma exata = `perimeter.area_ha` com classes mutuamente exclusivas. `engine.classes` é apenas a leitura bruta do classificador antes do cruzamento/visão 2 m (não soma 100% do imóvel).
