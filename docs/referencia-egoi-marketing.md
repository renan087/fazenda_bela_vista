# Estudo de Referência — E-goi (Marketing Multicanal)

Documento de referência gerado a partir da navegação exploratória (somente leitura) na conta autenticada do **E-goi** (`https://bo.egoiapp.com`), para servir de inspiração de UX, fluxos e recursos na evolução do módulo **Marketing do SiSFarm**.

---

## 1. Arquitetura Geral do Painel

O E-goi organiza o produto em **5 áreas principais** na barra superior, separando claramente **base de contatos**, **captação**, **comunicação**, **análise** e **recursos reutilizáveis**:

- **Contatos:** Listas (com contadores de *Ativos*, *Desativados*, *Por confirmar*, *Removidos*, *Esperando reconfirmação*), *Lista de supressão* e *Tags*.
- **Capturar:** *Páginas de captura*, *Formulários*, *Formulário Pop-up*, *Formulário WhatsApp*, *Click-to-Call* e *NPS*.
- **Comunicar:** *Campanhas* (com visões *Todas*, *Calendário* e *Planner*), *Automações*, *Testes A/B* e atalhos diretos por canal (*Email*, *SMS*, *SmartSMS*, *WhatsApp*, *Push*, *Web push*, *Voz*, *Post social*, *On-site Messaging*).
- **Relatórios:** *Dashboard*, *Relatório de comunicação*, *Atribuição de vendas*, *Perfis RFM*, *Mensagens transacionais*, *Tracking* e *Relatórios avançados*.
- **Meus recursos:** *Modelos* (organizados por canal + *Cabeçalho e rodapé*), *Grupos de teste*, *Arquivos e Imagens* e *Catálogo de produtos*.

### Listagem de Campanhas
- Filtros laterais por **Estado** (*Todas, Por publicar, Em espera, Enviando, Enviada, Pausada, Cancelada, Aprovada, Em aprovação, Ação necessária*) e por **Canal**.
- Ações rápidas por item: *Enviar*, *Duplicar*, *Pré-visualizar*, *Link para compartilhar*, *Associar a um grupo*, *Opções* e *Eliminar*.

---

## 2. E-mail Marketing

### 2.1 Fluxo de Criação (Wizard em 5 etapas)
Antes de abrir o wizard, um modal rápido pergunta **"Que vai enviar e para quem?"**:
- **Passo 1:** escolher o **canal** e a **lista de contatos**.
- **Passo 2:** escolher o **tipo de envio** (*Um só envio*, *Recorrente*, *RSS* ou *Teste A/B*).

Dentro da campanha de e-mail, o fluxo segue 5 etapas claras na barra inferior:
1. **Escolher ("De que jeito?"):** *Do zero*, *Modelos E-goi*, *Meus modelos* ou *Importar*.
2. **Opções:**
   - **Assunto (Título):** campo com **gerador de assunto por IA**, botão `{}` de **códigos de personalização** e botão **Variação** (para variações/testes).
   - **Remetente** e **Reply-to:** perfis cadastrados com opção de criar/editar na hora e *Variação*.
   - **+ Mais opções:** **Snippet automático** (pré-cabeçalho / *preheader* que aparece ao lado do assunto na caixa de entrada), *Versão em texto automática* e *Gestão Inteligente de Respostas*.
   - **Integrações e compartilhamento:** *Google Analytics*, *Miniatura* (imagem social), *Favicon* e *Associar a um grupo de campanhas*.
3. **Editar:** abre o **Email Builder** (arrastar e soltar) ou o **HTML Builder**.
4. **Comportamento:** regras de disparo/agendamento.
5. **Resumo:** revisão final antes do envio.

### 2.2 Editor Drag-and-Drop (*Email Builder*)
O editor visual divide a interface em **paleta lateral de blocos**, **canvas central** e **inspetor de propriedades do bloco selecionado**:

- **Aba `Widgets` (4 categorias):**
  - **Simples:** *Texto, Título, Imagem, Botão, Separador, Vídeo, Countdown, HTML*.
  - **Avançados:** *Cabeçalho, Rodapé, Colunas, Imagem com legenda, Vídeo com legenda, Bloco de conteúdo, Código de barras, Código QR, RSS, Redes sociais, Compartilhar, Evento, Feedback, Voucher*.
  - **Ecommerce:** *Produtos, Produtos dinâmicos*.
  - **Modelos (Reutilização de blocos):**
    - **Meus modelos:** biblioteca de **blocos/seções salvos pelo usuário**, com campo de busca (*Filtrar por*) para reutilizar com facilidade em qualquer e-mail.
    - **Modelos E-goi:** seções pré-montadas por finalidade (*Banner, Notificação, Promoção, Produto, Cabeçalho, Redes sociais, Rodapé, Blog, Comentário, Condições*).
- **Aba `Estilos Globais`:** permite padronizar de uma só vez a identidade do e-mail inteiro (*Global* — alinhamento, espaçamento e cor/imagem de fundo —, *Títulos*, *Textos*, *Links*, *Imagens*, *Botões*, *Separador* e *Redes sociais*).
- **Inspetor do bloco selecionado:** abas *Opções* e *Estilos* (espaçamentos vertical/horizontal, fundo interno/externo, cantos arredondados, tipografia com **aviso de compatibilidade de fontes** entre leitores de e-mail, tamanho, cor de texto/link, sublinhado, altura de linha e alinhamento).

### 2.3 Barra de Edição de Texto e Personalização
No **HTML Builder** (que oferece modos *Visual*, *Dividido Visual + Código* e *Código HTML*, com abas separadas para *Conteúdo* e *Cabeçalho e Rodapé*), a barra de edição inclui:
- **Formatação:** *Negrito (`B`), Itálico (`I`), menu expandido de texto (`A⋮`), Alinhamento, Espaçamento/Parágrafo (`¶⋮`)*.
- **Inserção:** *Imagem, Vídeo, Tabela, Link, Códigos de personalização (`{!}`), Caracteres especiais (`Ω`), Linha horizontal (`—`)*.
- **Utilidades:** *Desfazer, Refazer, Mais opções (`⋮`)*.
- **Códigos de personalização (`{}` / `{!}`):** separados em **Lista** (`!remove`, `!edit_sub`) e **Contato** (`!uid`, `!dateadd`, `!lang`, `!email`, `!cellphone`, `!telephone`, `!fname`, `!lname`, `!birth_date`).

### 2.4 Conferência, Prévia e Segurança antes do Envio
- **Pré-visualização completa:** abas **Desktop**, **Tablet** e **Mobile**, painel lateral com os metadados da campanha (*De, Para, Reply-to, Domínio, Título, Snippet*) e botões para **Baixar** ou **Enviar PDF da campanha**.
- **Enviar teste:** modal dedicado permitindo disparar para um e-mail avulso ou **Grupo de teste** (com opção *Simular envio para segmento* e *Adicionar comentário*).
- **Análise da campanha:** conferência automática antes do disparo (alerta para conteúdo vazio ou pontos de melhoria).
- **Salvamento contínuo e segurança:** *autosave* constante (*"Guardado há X segundos"*) + histórico de **Versões**.

---

## 3. SMS (e SmartSMS)

- **Fluxo (4 etapas):** *Escolher* (*Do zero, Modelos E-goi, Meus modelos, Importar*) → *Editar* → *Comportamento* → *Resumo*.
- **Tela de edição de SMS:**
  - **Remetente** (número/identificador cadastrado, com opção de *Variação*).
  - **Caixa de mensagem** com **contador dinâmico de caracteres** (ex.: `16 / 159 caracteres`), **códigos de personalização (`{}`)** e botão de **IA integrado** (*Gerar, Opções de texto, Mudar o tom, Traduzir*).
  - **Codificação da mensagem:** seletor explícito entre **GSM**, **GSM Extended** e **Unicode** (importante porque acentos/emojis em Unicode reduzem o limite de caracteres por SMS).
  - **Ocupar quantas SMS?:** controle explícito de limite de segmentos/custo por envio (padrão `1`).
  - **SmartSMS:** canal separado no E-goi para quando se deseja combinar SMS com página visual/mídia e rastreamento avançado de cliques.

---

## 4. WhatsApp

- **Observação na conta analisada:** o canal **WhatsApp** aparecia bloqueado por **Upgrade** no plano atual da conta (tanto em *Comunicar → WhatsApp* quanto no modal *Criar campanha → WhatsApp*), exibindo apenas o modal de upgrade de plano.
- No menu **Capturar**, existe o recurso *Formulário WhatsApp* para captação de leads pelo canal.
- **Referência já adotada no SiSFarm:** o envio proativo via Meta API exige **modelo aprovado (categoria Marketing)** com variáveis (`{{1}}`, `{{2}}`), e quando o contato responde a régua para automaticamente para atendimento humano.

---

## 5. Automações (Autobots)

- Organizadas em **Jornadas** (*Minhas jornadas* e *Jornadas de Sistema*) e **Campanhas automáticas** (*Recorrentes* e *RSS*).
- **Catálogo de modelos prontos** por objetivo (*Boas-vindas*, *Recuperar contatos desinteressados*, *Feedback pós-compra*, *Pontuar leads*, *Aniversário*, *Recuperar clientes*, etc.).
- **Editor visual (Autobot Builder):**
  - **21 Gatilhos (Triggers):** *Cadastro, Edição do cadastro, Conversão, Clique, Abertura, Resposta, Descadastro, Data, Condição, Tag adicionada/retirada, WhatsApp recebido, Compra, Campanha enviada*, entre outros.
  - **Condições e sequências:** *Esperar*, *Condição*, *Teste A/B*, *Saltar para*, *Parar outra automação*, *Webhook*.
  - **Ações de Mensagem:** *Enviar campanha*, *Notificar*.
  - **Gestão de contatos:** *Editar contato*, *Adicionar/Remover tag*, *Remover/Inativar*, *Lista de supressão*.
  - **Usabilidade do canvas:** chave *Ativo/Parado*, minimapa, zoom, *Alinhar automaticamente*, *Mostrar toda a automação* e *Exportar como imagem*.

---

## 6. O que vale trazer para o Marketing do SiSFarm

Mantendo a simplicidade que o produtor rural precisa (sem transformar o SiSFarm em uma ferramenta pesada e complexa), os maiores ganhos inspirados no E-goi são:

1. **Biblioteca de Blocos / Cartões Reutilizáveis ("Meus modelos"):**
   - Assim como o E-goi permite salvar e reutilizar blocos prontos, ter uma página dedicada de **Cartões de destaque reutilizáveis** no SiSFarm (ex.: *Teste grátis 14 dias*, *Dica do Pezinho*, *Fechamento de safra*) inseridos com 1 clique economiza tempo e garante padrão visual.
2. **Editor de texto rico e amigável:**
   - Barra completa com **negrito, itálico, sublinhado, tachado, destaque, subtítulos, listas com ícone de check/numeradas, citação, divisor, seletor categorizado de emojis/ícones** e inserção de **variáveis (`{nome}`, `{fazenda}`, `{cidade}`)** com 1 clique.
3. **Pré-cabeçalho (Snippet) opcional no e-mail:**
   - Campo curto de apoio ao assunto que aumenta muito a taxa de abertura no Gmail/celular.
4. **Banner/imagem de capa + galeria própria ("Arquivos e Imagens"):**
   - Permitir escolher banners prontos do SiSFarm ou subir imagem própria, com **Estilos Globais** já alinhados à identidade visual da fazenda/SiSFarm.
5. **Prévia multi-dispositivo (Desktop / Celular) e Envio de teste:**
   - Ter prévia ao vivo em **Computador e Celular** direto na edição (além de *Testar com um lead*) e envio de teste para um e-mail avulso ou grupo interno antes de disparar.
6. **Assistente de IA no texto (como no SMS/Assunto do E-goi):**
   - Além de gerar o texto inteiro, oferecer botões rápidos como **Melhorar texto**, **Deixar mais curto** e **Mudar o tom** (mais direto, mais acolhedor).
7. **Contador e codificação caso o SiSFarm adote SMS no futuro:**
   - Mostrar sempre o contador de caracteres, alerta de acentos/Unicode e quantos SMS a mensagem vai consumir.
