from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    app_name: str = "Fazenda Bela Vista"
    secret_key: str = "troque-esta-chave-em-producao"
    access_token_expire_minutes: int = 60
    session_idle_timeout_hours: int = 4
    environment: str = "development"
    port: int = 8000
    app_timezone: str = "America/Sao_Paulo"
    session_cookie_name: str = "fazenda_session"
    database_url_override: str | None = None
    postgres_server: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "fazenda_cafe"
    postgres_user: str = "postgres"
    postgres_password: str = "postgres"
    admin_name: str = "Renan Terra Castro Correia"
    admin_email: str = "renan087@gmail.com"
    super_admin_email: str | None = None
    openai_api_key: str | None = None
    openai_recommendation_model: str = "gpt-6.1-terra"
    openai_assistant_model: str = "gpt-6-luna"
    openai_timeout_seconds: float = 25.0
    # Leitura automática de laudos de análise de solo (arquitetura híbrida)
    soil_import_provider: str | None = None
    soil_import_fast_model: str | None = None
    soil_import_strong_model: str | None = None
    soil_import_max_file_mb: int = 12
    soil_import_max_files_per_batch: int = 6
    soil_import_max_per_hour: int = 30
    soil_import_max_per_day: int = 100
    soil_import_cache_hours: int = 72
    # --- App mobile (SiSFarm Mobile) ---
    # Quem pode usar o app: e-mails separados por vírgula ("*" = todos). Em produção, vazio = ninguém.
    mobile_allowed_emails: str = ""
    mobile_access_token_minutes: int = 15
    mobile_refresh_token_days: int = 60
    # Autorizacao offline: padrao da organizacao e teto absoluto (dias sem conexao).
    mobile_offline_default_days: int = 7
    mobile_offline_max_days: int = 30
    # Chave privada Ed25519 (hex, 32 bytes) que assina a autorizacao offline. Sem ela, deriva do SECRET_KEY.
    mobile_grant_signing_key: str | None = None
    # Primeiro acesso de um aparelho novo confirma por e-mail (quando há SMTP).
    mobile_new_device_email_check: bool = True
    # Contas de demonstração para a revisão e o teste fechado da Google Play (e-mails separados por vírgula).
    # Só valem se a conta for da organização de demonstração; entram sem o código de aparelho novo.
    mobile_review_emails: str = ""
    mobile_sync_max_ops_per_push: int = 100
    mobile_sync_max_payload_kb: int = 512
    mobile_sync_change_retention_days: int = 120
    # --- Cloudflare R2 (anexos novos) ---
    r2_account_id: str | None = None
    r2_access_key_id: str | None = None
    r2_secret_access_key: str | None = None
    r2_endpoint_url: str | None = None
    r2_bucket_name: str | None = None
    media_uploads_enabled: bool = True
    media_max_file_mb: int = 10
    media_max_image_mb: int = 6
    media_max_files_per_record: int = 10
    media_max_uploads_per_user_day: int = 300
    media_org_monthly_upload_mb: int = 2048
    media_org_storage_mb: int = 5120
    # Teto global do bucket (protege a franquia gratuita do R2: 10 GB).
    media_global_storage_mb: int = 9216
    media_presign_seconds: int = 300
    # Apaga do bucket o que não está no banco. Ligar só com o banco íntegro (nunca após restaurar backup).
    media_orphan_sweep_enabled: bool = False
    # Prefixo das chaves no bucket (testes de integração usam um prefixo próprio e apagam tudo no fim).
    media_key_prefix: str = ""
    whatsapp_verify_token: str | None = None
    whatsapp_access_token: str | None = None
    whatsapp_phone_number_id: str | None = None
    whatsapp_app_secret: str | None = None
    whatsapp_graph_version: str = "v23.0"
    whatsapp_display_number: str | None = None
    whatsapp_signing_invite_template: str | None = "sisfarm_convite_assinatura"
    whatsapp_signing_otp_template: str | None = "sisfarm_codigo_assinatura"
    whatsapp_template_language: str = "pt_BR"
    whatsapp_idle_minutes: int = 30
    whatsapp_closing_minutes: int = 10
    whatsapp_survey_minutes: int = 30
    smtp_host: str | None = None
    smtp_port: int = 587
    smtp_username: str | None = None
    smtp_password: str | None = None
    smtp_from_email: str | None = None
    smtp_from_name: str = "SiSFarm"
    smtp_use_tls: bool = True
    # Provedor de envio: "smtp" (Brevo/Amelu pelas variáveis SMTP_*) ou "ses" (Amazon SES v2).
    # EMAIL_PROVIDER vale para os e-mails do sistema; MARKETING_EMAIL_PROVIDER (vazio = o mesmo) para o Marketing.
    email_provider: str = "smtp"
    marketing_email_provider: str | None = None
    # Se o SES recusar com certeza um e-mail do sistema, ele sai pelo SMTP (enquanto o SMTP existir).
    email_smtp_fallback: bool = True
    aws_access_key_id: str | None = None
    aws_secret_access_key: str | None = None
    aws_region: str = "us-east-1"
    aws_ses_from_email: str | None = None
    aws_ses_from_name: str = "SiSFarm"
    aws_ses_configuration_set: str | None = None
    aws_ses_max_send_rate: float = 12.0  # por segundo; a conta permite 14 — sobra folga
    aws_ses_marketing_max_rate: float = 6.0  # o Marketing nunca usa toda a vazão: o transacional tem prioridade
    aws_ses_price_per_1000_usd: float = 0.10
    aws_ses_daily_quota: int = 50_000  # cota da conta em 24 h (o Marketing usa no máximo 90%)
    # Tópico SNS autorizado para o webhook (um ou mais ARNs separados por vírgula).
    aws_ses_sns_topic_arn: str | None = None
    two_factor_code_minutes: int = 10
    two_factor_max_attempts: int = 5
    totp_encryption_key: str | None = None
    password_reset_token_minutes: int = 60
    trusted_browser_days: int = 5
    trusted_browser_cookie_name: str = "fazenda_trusted_browser"
    google_client_id: str | None = None
    google_client_secret: str | None = None
    google_redirect_uri: str | None = None
    # Maps Static API (satélite + path) para prévia de fazenda; opcional — sem chave usa fallback Esri
    google_maps_api_key: str | None = None
    # Análise de área: mapa-base do Google pela Map Tiles API (chave própria, só para isso) e
    # limites de consumo para ficar na franquia gratuita (100 mil tiles/mês).
    google_map_tiles_api_key: str | None = None
    # SiSGeo laudo: roteiro de acesso pela Routes API (chave só do servidor, restrita à Routes API, faixa Essentials)
    google_routes_api_key: str | None = None
    google_map_tiles_daily_limit: int = 3000
    google_map_tiles_monthly_limit: int = 95000
    # Análise de área: conta de serviço do Google Earth Engine (JSON inteiro ou caminho do arquivo),
    # projeto do Google Cloud registrado para uso não comercial e o mapa do MapBiomas usado.
    earthengine_service_account: str | None = None
    earthengine_project: str | None = None
    # SiSGeo — cache experimental de blocos (motor 4): conta separada, só para gravar; o sistema lê com a conta acima.
    earthengine_cache_service_account: str | None = None
    sisgeo_cache_folder: str = "sisgeo_cache"
    sisgeo_cache_max_gb: float = 200.0  # dos 250 GB do projeto no Earth Engine
    sisgeo_cache_max_eecu_h_month: float = 30.0  # gravação de blocos por mês
    # SiSGeo — motor padrão da conferência (1 a 6), trocado pela variável SISGEO_DEFAULT_ENGINE no painel do Render.
    # Texto, e não número, para um valor digitado errado não impedir o sistema de subir (ver area_check.default_engine).
    sisgeo_default_engine: str = "5"
    # Liberação do SiSGeo: "admin" (só o super admin e os acessos provisórios) ou "todos" (quem tem o módulo no plano e a
    # página liberada). É também o botão de voltar atrás. Com "todos", a fila de análises vale para todo mundo.
    sisgeo_release: str = "admin"
    sisgeo_org_monthly_limit: int = 30  # análises por mês de cada conta, quando o plano não define; 0 = sem limite
    sisgeo_user_monthly_limit: int = 20  # análises por mês de cada usuário; 0 = sem limite
    sisgeo_org_monthly_queries: int = 400  # consultas leves por conta no mês (uso do solo, relevo, solo, clima…); 0 = sem limite
    # SiSGeo — fila de análises (app/services/sisgeo_jobs.py). Sem executor, a análise roda na própria requisição.
    sisgeo_executor: str = ""  # vazio = desligada; "render" = Render Workflows; "local" = só em desenvolvimento
    sisgeo_queue_scope: str = "admin"  # quem usa a fila: "admin" (só o super admin) ou "todos"
    render_api_key: str | None = None  # permissões: Workflows (Read) e Run workflow tasks (Run)
    sisgeo_render_task: str = "sisgeo-worker/analyze"  # nome do Workflow no painel / nome da tarefa
    sisgeo_jobs_max_global: int = 3  # análises ao mesmo tempo
    sisgeo_jobs_max_per_org: int = 1
    sisgeo_jobs_max_per_user: int = 1
    sisgeo_jobs_timeout_min: int = 20  # por tentativa
    sisgeo_jobs_max_attempts: int = 3  # tentativas no total
    sisgeo_jobs_monthly_limit: int = 0  # análises por mês no sistema todo; 0 = sem limite
    sisgeo_jobs_monthly_usd: float = 5.0  # gasto estimado por mês (Render, IA e Earth Engine); 0 = sem limite
    sisgeo_job_max_usd: float = 0.15  # teto por análise: limita o tempo e as novas tentativas; 0 = sem teto
    sisgeo_ee_usd_per_eecu_h: float = 0.0  # preço do Earth Engine: 0 no uso não comercial; 0.40 no plano comercial
    sisgeo_job_max_ha: float = 4_500.0  # acima disso, o super admin usa um motor leve no Web e o cliente recebe um aviso
    # SiSGeo — cache persistente de recortes CBERS-4A 2 m no Cloudflare R2 (separado entre dev e produção).
    # Quando vazios, reutiliza as credenciais/bucket R2 já configurados no SiSFarm com prefixo isolado por ambiente.
    sisgeo_cbers_r2_enabled: bool = True
    sisgeo_cbers_r2_bucket_name: str | None = None
    sisgeo_cbers_r2_prefix: str = "sisgeo/cbers-cache"
    sisgeo_cbers_r2_max_object_mb: int = 40
    sisgeo_cbers_r2_ttl_days: int = 180
    sisgeo_cafir_r2_prefix: str = "sisgeo/cafir-index"
    sisgeo_cafir_local_dir: str = ""
    # SiSGeo — modelos multimodais Anthropic via gerenciador central (ai_models.py); sem GPT-4o-mini no SiSGeo.
    sisgeo_vision_fast_model: str | None = None
    sisgeo_vision_opus_model: str | None = None
    sisgeo_vision_opus_enabled: bool = False  # o SiSGeo usa só o Haiku
    mapbiomas_asset: str = "projects/mapbiomas-public/assets/brazil/lulc/collection10/mapbiomas_brazil_collection10_coverage_v2"
    # Alertas do MapBiomas (SiSGeo): conta gratuita da plataforma; sem as duas variáveis a base não aparece na tela.
    mapbiomas_alerta_email: str | None = None
    mapbiomas_alerta_password: str | None = None
    # Consulta CAF/UFPA (MDA) via API Infosimples — credencial exclusiva no backend, com cache, HMAC-SHA256 e controle de custos.
    infosimples_api_token: str | None = None
    infosimples_cpf_hash_key: str | None = None  # chave dedicada para HMAC-SHA256 dos CPFs; se vazia, usa SECRET_KEY
    infosimples_caf_enabled: bool = False  # desativada por padrão até a homologação
    infosimples_caf_timeout_s: int = 45
    infosimples_caf_cache_days: int = 30
    infosimples_caf_credit_cost: int = 1  # créditos da carteira por consulta paga ao CAF
    infosimples_caf_refresh_cooldown_min: int = 10
    # Certidão Negativa de Embargos (CNE) do IBAMA em PDF via Infosimples — cobrada em créditos da carteira da ASTEC.
    infosimples_ibama_cne_enabled: bool = False  # desativada por padrão até a homologação
    infosimples_ibama_cne_cache_days: int = 15
    infosimples_ibama_cne_credit_cost: int = 1
    infosimples_cnd_federal_enabled: bool = False  # desativada por padrão até a homologação
    infosimples_cnd_federal_cache_days: int = 30
    infosimples_cnd_federal_credit_cost: int = 1
    infosimples_ccir_enabled: bool = False  # emissão do CCIR (SNCR) pelo SiSGeo; desativada até a homologação
    infosimples_ccir_credit_cost: int = 1
    infosimples_itr_enabled: bool = False  # certidão do ITR (receita-federal/nirf) pelo SiSGeo; desativada até a homologação
    infosimples_itr_credit_cost: int = 1
    supabase_url: str | None = None
    supabase_service_role_key: str | None = None
    # Token da Management API. Usado exclusivamente no backend ao executar backups.
    supabase_access_token: str | None = None
    supabase_organization_slug: str | None = None
    supabase_bucket_db: str = "backups-db"
    supabase_bucket_files: str = "anexos"
    # Verificacao diaria do repositorio de backups no PostgreSQL do Supabase.
    supabase_backup_monitor_enabled: bool = True
    backup_local_dirs: str | None = None
    backup_failure_alert_email: str | None = None
    # Asaas (assinaturas / clientes). Opcional: sem ASAAS_API_KEY o formulário só valida e exibe o JSON.
    asaas_api_key: str | None = None
    asaas_api_base_url: str = "https://api-sandbox.asaas.com"
    # Ambiente das assinaturas: "sandbox" (testes) ou "production". Producao exige tambem
    # ASAAS_API_BASE_URL=https://api.asaas.com, para nao ativar cobrancas reais por engano.
    asaas_environment: str = "sandbox"
    asaas_live_enabled: bool = False
    asaas_pilot_organization_ids: str = ""
    # Endereco publico do SiSFarm, usado no retorno do checkout do Asaas.
    app_public_url: str = "https://app.sisfarm.com.br"
    # Contato exibido ao cliente na pagina "Minha assinatura" (opcional).
    support_email: str | None = None
    # Tag do Google (Google Ads/GTM). Vazio desliga a tag.
    google_tag_id: str | None = "GTM-P9XTDXZW"
    maintenance_mode: str | None = None  # plano B: "leitura" ou "fora_do_ar" pelo painel do Render
    # Dias de atraso tolerados antes do modo somente leitura.
    subscription_grace_days: int = 10
    # Token do webhook (campo "Token de autenticação" no Asaas); enviado no header asaas-access-token.
    asaas_webhook_token: str | None = None
    mercadopago_public_key: str | None = None
    mercadopago_access_token: str | None = None
    mercadopago_webhook_secret: str | None = None
    mercadopago_sandbox: bool = False
    mercadopago_live_enabled: bool = False
    mercadopago_live_checkout_enabled: bool = False
    mercadopago_live_seller_id: int | None = None
    mercadopago_live_access_token: str | None = None
    mercadopago_live_webhook_secret: str | None = None
    # Mercado Pago Pix (aplicação independente via Checkout Transparente / API de Orders).
    mercadopago_pix_enabled: bool = False
    mercadopago_pix_application_id: str = "7441327382083069"
    mercadopago_pix_seller_id: int = 82986976
    mercadopago_pix_access_token: str | None = None
    mercadopago_pix_public_key: str | None = None
    mercadopago_pix_webhook_secret: str | None = None
    mercadopago_pix_test_access_token: str | None = None
    mercadopago_pix_test_public_key: str | None = None
    mercadopago_pix_test_webhook_secret: str | None = None
    # Chave mestra do cofre de certificados A1 (AES-256-GCM). Mínimo 32 caracteres; nunca vai ao banco.
    # Não troque depois de enviar certificados: os já guardados deixam de abrir.
    nfe_cert_master_key: str | None = None
    # Integração MeuDanfe (API v2 — consulta de NF-e pela chave de 44 dígitos + repositório central)
    meudanfe_api_key: str | None = None
    meudanfe_enabled: bool = False
    meudanfe_api_base_url: str = "https://api.meudanfe.com.br/v2"
    meudanfe_unit_cost_brl: float = 0.03
    meudanfe_timeout_seconds: float = 20.0
    meudanfe_poll_interval_seconds: float = 1.5
    meudanfe_max_poll_attempts: int = 8
    meudanfe_rate_limit_per_hour: int = 60
    digital_certificate_key: str | None = None
    digital_document_key: str | None = None
    digital_signing_iti_receipts: str | None = None
    digital_signing_pilot_farm_ids: str = ""
    digital_validation_hosts: str = ""
    memory_monitor_enabled: bool = True
    memory_monitor_interval_seconds: int = 60
    coffee_quote_sync_enabled: bool = True
    coffee_quote_sync_retry_interval_seconds: int = 120
    coffee_quote_sync_max_attempts_per_burst: int = 15
    coffee_quote_sync_max_burst_seconds: int = 1800
    coffee_quote_sync_idle_interval_seconds: int = 3600
    automated_tests_state_file: str = ".cache/automated_tests_state.json"
    coffee_quote_market_poll_start_hour: int = 18
    coffee_quote_market_poll_start_minute: int = 30
    coffee_quote_market_poll_interval_seconds: int = 1800

    @property
    def is_production(self) -> bool:
        return self.environment.lower() == "production"

    @property
    def session_idle_timeout_seconds(self) -> int:
        return self.session_idle_timeout_hours * 60 * 60

    @property
    def trusted_browser_seconds(self) -> int:
        return self.trusted_browser_days * 24 * 60 * 60

    model_config = SettingsConfigDict(
        env_file=".env",
        case_sensitive=False,
        extra="ignore",
    )

    @property
    def database_url(self) -> str:
        if self.database_url_override:
            if self.database_url_override.startswith("postgresql://"):
                return self.database_url_override.replace("postgresql://", "postgresql+psycopg://", 1)
            if self.database_url_override.startswith("postgres://"):
                return self.database_url_override.replace("postgres://", "postgresql+psycopg://", 1)
            return self.database_url_override
        return (
            f"postgresql+psycopg://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_server}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def database_backup_url(self) -> str:
        if self.database_url_override:
            if self.database_url_override.startswith("postgresql+psycopg://"):
                return self.database_url_override.replace("postgresql+psycopg://", "postgresql://", 1)
            if self.database_url_override.startswith("postgres+psycopg://"):
                return self.database_url_override.replace("postgres+psycopg://", "postgres://", 1)
            return self.database_url_override
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_server}:{self.postgres_port}/{self.postgres_db}"
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()
