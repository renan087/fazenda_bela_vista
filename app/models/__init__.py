from app.models.audit_log import AuditLog
from app.models.authenticator import AuthenticatorChallenge, AuthenticatorRecoveryCode
from app.models.assistant_thread import AssistantThread
from app.models.monthly_usage import MonthlyUsage
from app.models.assistant_audio import AssistantAudio
from app.models.assistant_attachment import AssistantAttachment
from app.models.automated_test_run import AutomatedTestRun, AutomatedTestSuiteResult
from app.models.agronomic_profile import AgronomicProfile
from app.models.agricultural_operation import AgriculturalOperation
from app.models.backup_automation_setting import BackupAutomationSetting
from app.models.backup_run import BackupRun
from app.models.coffee_buyer import CoffeeBuyer
from app.models.coffee_commercialization import CoffeeCommercializationRecord, CoffeeSaleSequence
from app.models.coffee_quote import CoffeeQuote
from app.models.coffee_variety import CoffeeVariety
from app.models.crop_season import CropSeason
from app.models.equipment_asset import EquipmentAsset
from app.models.equipment_asset_attachment import EquipmentAssetAttachment
from app.models.equipment_maintenance import EquipmentMaintenance
from app.models.equipment_maintenance_attachment import EquipmentMaintenanceAttachment
from app.models.equipment_maintenance_part import EquipmentMaintenancePart
from app.models.equipment_maintenance_plan import EquipmentMaintenancePlan
from app.models.equipment_fueling import EquipmentFueling
from app.models.stock_count_draft import StockCountDraft
from app.models.farm import Farm
from app.models.farm_attachment import FarmAttachment
from app.models.farm_preview_cache import FarmPreviewCache
from app.models.area_cache import AreaCacheBlock, AreaCacheUse, MapbiomasAlertCache
from app.models.area_cession import AreaCession, AreaContractClause, AreaContractTemplate, AreaPropertyOwner
from app.models.area_company import AreaCompany, AreaTechnician
from app.models.area_report_settings import AreaReportNumber, AreaReportSettings
from app.models.area_livestock import AreaLivestockBrandLink, AreaLivestockDeclaration, AreaLivestockDocument, AreaLivestockGroup, AreaLivestockSheet
from app.models.area_production import AreaPastureSetup, AreaProduction, AreaProductionSheet
from app.models.area_record import AreaClient, AreaClientDocument, AreaGleba, AreaProperty, AreaPropertyDocEvent, AreaPropertyDocument, AreaPropertyDocVersion, AreaSavedReport, AreaValuation, AreaValuationPhoto, AreaValuationReport
from app.models.caf_consultation import CafConsultation, CafConsultationLog
from app.models.cnd_federal import CndFederalConsultation
from app.models.ibama_cne import IbamaCneConsultation
from app.models.ccir_emission import CcirEmission
from app.models.infosimples_test import InfosimplesTestDoc
from app.models.sisgeo_credits import SisgeoCreditLedger, SisgeoCreditWallet
from app.models.sisgeo_analysis import SisgeoAnalysisPart
from app.models.sisgeo_job import SisgeoJob
from app.models.area_report_job import AreaReportJob
from app.models.sisgeo_release import SisgeoRelease
from app.models.finance_account import FinanceAccount
from app.models.finance_credit_card import FinanceCreditCard
from app.models.finance_custom_bank import FinanceCustomBank
from app.models.finance_recurrence import FinanceRecurrence
from app.models.finance_transaction import FinanceTransaction
from app.models.finance_transaction_attachment import FinanceTransactionAttachment
from app.models.finance_transaction_installment import FinanceTransactionInstallment
from app.models.fertilization_item import FertilizationItem
from app.models.fertilization_schedule import FertilizationSchedule
from app.models.fertilization_schedule_item import FertilizationScheduleItem
from app.models.fertilization_stock_allocation import FertilizationStockAllocation
from app.models.fertilization import FertilizationRecord
from app.models.harvest import HarvestRecord, HarvestLotEvent
from app.models.input_catalog import InputCatalog
from app.models.input_recommendation import InputRecommendation
from app.models.input_recommendation_item import InputRecommendationItem
from app.models.irrigation import IrrigationRecord
from app.models.login_verification_code import LoginVerificationCode
from app.models.organization import Organization
from app.models.organization_billing import OrganizationBilling
from app.models.organization_subscription import OrganizationSubscription
from app.models.subscription_plan import SubscriptionPlan
from app.models.organization_access_grant import OrganizationAccessGrant
from app.models.account_deletion_request import AccountDeletionRequest
from app.models.system_maintenance import SystemMaintenance
from app.models.subscription_notice import SubscriptionNotice
from app.models.organization_card_migration import OrganizationCardMigration
from app.models.organization_subscription_payment import OrganizationSubscriptionPayment, AsaasWebhookEvent
from app.models.mercadopago_event import MercadoPagoEvent
from app.models.password_reset_token import PasswordResetToken
from app.models.password_change_verification import PasswordChangeVerification
from app.models.pesticide import PestIncident, PestInspection, PestRound
from app.models.plot import Plot
from app.models.plot_attachment import PlotAttachment
from app.models.plot_planting import PlotPlanting
from app.models.rbac import Permission, Role
from app.models.purchased_input import PurchasedInput
from app.models.purchased_input_attachment import PurchasedInputAttachment
from app.models.purchase_note_upload import PurchaseNoteUpload
from app.models.equipment_asset_document import EquipmentAssetDocument
from app.models.equipment_meter_reading import EquipmentMeterReading
from app.models.rainfall import RainfallRecord
from app.models.farm_rain_settings import FarmRainSettings
from app.models.cost_classification import CostClassification
from app.models.soil_analysis import SoilAnalysis
from app.models.soil_report_import import SoilReportImport
from app.models.stock_output import StockOutput
from app.models.stock_assistant_draft import StockAssistantConversation, StockAssistantDraft
from app.models.stock_inventory_item import StockInventoryItem
from app.models.stock_inventory_session import StockInventorySession
from app.models.trusted_browser_token import TrustedBrowserToken
from app.models.user import User
from app.models.whatsapp import WhatsAppInboundMessage, WhatsAppLink, WhatsAppRecordAccess
from app.models.notification_read import NotificationRead
from app.models.shared_report import SharedReport
from app.models.assistant_reminder import AssistantReminder
from app.models.assistant_action_draft import AssistantActionDraft
from app.models.coffee_classification import CoffeeClassification
from app.models.coffee_sensory_profile import CoffeeSensoryProfile
from app.models.coffee_sensory_attribute import CoffeeClassificationSetting, CoffeeSensoryAttribute
from app.models.nfe_repository import CentralNfeDocument, CentralNfeLookupLog
from app.models.scanner_scan import ScannerScan

__all__ = [
    "EmailDelivery",
    "EmailRateSlot",
    "EmailSuppression",
    "EmailWebhookEvent",
    "CentralNfeDocument",
    "CentralNfeLookupLog",
    "NotificationRead",
    "SharedReport",
    "WhatsAppInboundMessage",
    "WhatsAppLink",
    "WhatsAppRecordAccess",
    "AssistantThread",
    "MonthlyUsage",
    "AutomatedTestRun",
    "AutomatedTestSuiteResult",
    "AuditLog",
    "AuthenticatorChallenge",
    "AuthenticatorRecoveryCode",
    "OrganizationBilling",
    "OrganizationSubscription",
    "SubscriptionPlan",
    "OrganizationAccessGrant",
    "SisgeoAnalysisPart",
    "SisgeoRelease",
    "CafConsultation",
    "CafConsultationLog",
    "IbamaCneConsultation",
    "CcirEmission",
    "InfosimplesTestDoc",
    "SisgeoCreditWallet",
    "SisgeoCreditLedger",
    "AccountDeletionRequest",
    "SystemMaintenance",
    "SubscriptionNotice",
    "OrganizationCardMigration",
    "OrganizationSubscriptionPayment",
    "AsaasWebhookEvent",
    "AgronomicProfile",
    "AgriculturalOperation",
    "BackupAutomationSetting",
    "BackupRun",
    "CoffeeBuyer",
    "CoffeeCommercializationRecord",
    "CoffeeSaleSequence",
    "CoffeeQuote",
    "CoffeeVariety",
    "CropSeason",
    "EquipmentAsset",
    "EquipmentAssetAttachment",
    "EquipmentMaintenance",
    "EquipmentMaintenanceAttachment",
    "EquipmentMaintenancePlan",
    "EquipmentFueling",
    "StockCountDraft",
    "Farm",
    "FarmAttachment",
    "FarmPreviewCache",
    "AreaCacheBlock",
    "AreaCacheUse",
    "FinanceAccount",
    "FinanceCreditCard",
    "FinanceCustomBank",
    "FinanceRecurrence",
    "FinanceTransaction",
    "FinanceTransactionAttachment",
    "FinanceTransactionInstallment",
    "FertilizationItem",
    "FertilizationSchedule",
    "FertilizationScheduleItem",
    "FertilizationStockAllocation",
    "FertilizationRecord",
    "HarvestLotEvent",
    "HarvestRecord",
    "InputCatalog",
    "InputRecommendation",
    "InputRecommendationItem",
    "IrrigationRecord",
    "LoginVerificationCode",
    "Organization",
    "PasswordResetToken",
    "PasswordChangeVerification",
    "PestIncident",
    "PestInspection",
    "PestRound",
    "Plot",
    "PlotAttachment",
    "PlotPlanting",
    "Permission",
    "Role",
    "PurchasedInput",
    "PurchasedInputAttachment",
    "PurchaseNoteUpload",
    "EquipmentAssetDocument",
    "EquipmentMeterReading",
    "EquipmentMaintenancePart",
    "RainfallRecord",
    "FarmRainSettings",
    "CostClassification",
    "SoilAnalysis",
    "SoilReportImport",
    "StockOutput",
    "StockInventoryItem",
    "StockInventorySession",
    "TrustedBrowserToken",
    "User",
    "ScannerScan",
]

from app.models.assistant_capability import AssistantCapability
from app.models.nfe_draft import (
    NfeCertificateVault,
    NfeClientFiscalConfig,
    NfeDraft,
    NfeDraftDetails,
    NfeDraftEvent,
    NfeDraftExtraData,
    NfeDraftIdentification,
    NfeDraftSnapshot,
    NfeDraftTechnicalData,
    NfeIssuerProfile,
    NfeStoredDocument,
    NfeTaxProfile,
    NfeTestSequence,
    NfeTransmissionAttempt,
    NfeFiscalProduct,
    NfeFiscalOperation,
    NfeIssuerLogo,
    NfeFarmFiscalPrefs,
)

from app.models.digital_certificate import CertificatePurpose, DigitalCertificate, FiscalCertificateSelection
from app.models.signed_document import (
    InstitutionalSealingCertificate,
    SigningChallenge,
    SigningDocument,
    SigningElectronicChallenge,
    SigningEvidence,
    SigningExternalSigner,
    SigningParticipant,
    SigningRevision,
)
from app.models.help_center_activity import HelpArticleRating, HelpCenterEvent
from app.models.mobile import MediaObject, MediaUsageMonthly, MobileDevice, MobileOfflineGrant, MobileOrganizationSettings, MobileRefreshToken, SyncOperation
from app.models.rural_financing import (
    EconomicIndexRate,
    RuralCreditProgramRate,
    RuralFinancing,
    RuralFinancingDisbursement,
    RuralFinancingDocument,
    RuralFinancingExtraAmortization,
    RuralFinancingInstallment,
)
from app.models.team import (
    LaborAdvance,
    LaborAllocation,
    LaborContract,
    LaborEntry,
    LaborMeasurement,
    LaborRate,
    LaborService,
    LaborSettlement,
    LaborSettlementItem,
    TeamCrew,
    TeamFixedCostRule,
    TeamSettings,
    TeamWorker,
    TeamWorkerFarm,
    TeamWorkLink,
)
from app.models.email_delivery import EmailDelivery, EmailRateSlot, EmailSuppression, EmailWebhookEvent
from app.models.marketing import (
    MarketingBanner,
    MarketingCampaign,
    MarketingCard,
    MarketingCtaPreset,
    MarketingEnrollment,
    MarketingEvent,
    MarketingFlow,
    MarketingLead,
    MarketingLink,
    MarketingLinkClick,
    MarketingMessage,
    MarketingSetting,
    MarketingSuggestion,
    MarketingTemplate,
)
from app.models.livestock import (LivestockAnimal, LivestockApplication, LivestockHealthRule, LivestockHealthTask, LivestockLot, LivestockMovement,
                                  LivestockPasture, LivestockProduct, LivestockSession, LivestockWeighing, livestock_movement_animals,
                                  LivestockDocument, LivestockPurchase, LivestockSale, LivestockSaleItem, LivestockBreedingSeason,
                                  LivestockProtocol, LivestockBreedingEvent, livestock_protocol_animals, LivestockCostShare, LivestockFeedPlan, LivestockFeeding, LivestockPastureCheck,
                                  LivestockTagRange, LivestockTagEvent, LivestockDevice)
