import os

from dotenv import load_dotenv


class Config:
    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._load_config()
        return cls._instance

    def _load_config(self):
        load_dotenv(".env")

        # Connections
        self.HANA_CONNECTION = os.getenv("HANA_CONNECTION")
        self.DW_CONNECTION = os.getenv("DW_CONNECTION")

        # Paths
        self.COSTING_PATH = os.getenv("COSTING_PATH")
        self.JOB_CONFIG_PATH = os.getenv("JOB_CONFIG_PATH", "jobs_config.json")

        # Whatsapp API Key
        self.API_KEY = os.getenv("API_KEY")
        self.API_URL = os.getenv("API_URL")

        # Email Configuration
        self.SMTP_HOST = os.getenv("SMTP_HOST", "localhost")
        self.EMAIL_SENDER = os.getenv("EMAIL_SENDER", "concentrol@concentrol.com")
        self.EMAIL_RECIPIENTS = os.getenv("EMAIL_RECIPIENTS", "").split(",")
        self.SMTP_USERNAME = os.getenv("SMTP_USERNAME", "concentrol@concentrol.com")
        self.SMTP_PASSWORD = os.getenv("SMTP_PASSWORD", "")

        # Validation
        if not self.HANA_CONNECTION:
            raise ValueError("HANA_CONNECTION not set in environment.")
        if not self.DW_CONNECTION:
            raise ValueError("DW_CONNECTION not set in environment.")
        if not self.COSTING_PATH:
            raise ValueError("COSTING_PATH not set in environment.")

        # ETL Table Names
        self.TABLE_COSTING_FACT = "CostingFact"
        self.TABLE_AGENT_DIM = "AgentDim"
        self.TABLE_ETL_INFO = "ETLInfo"
        self.TABLE_CUSTOMER_DIM = "CustomerDim"
        self.TABLE_MATERIAL_DIM = "MaterialsDim"
        self.TABLE_VENDOR_DIM = "VendorDim"
        self.TABLE_CONTACT_DIM = "ContactDim"
        self.TABLE_WORK_CENTER_DIM = "WorkCenterDim"
        self.TABLE_CONTAINER_DIM = "ContainerDim"
        self.TABLE_CONTAINER_HIERARCHY = "ContainerHierarchy"
        self.TABLE_EWM_TASK_FACT = "EWMTaskFact"
        self.TABLE_EXTENDED_STOCK_FACT = "ExtendedStockFact"
        self.TABLE_EXTENDED_BATCH_STOCK_FACT = "ExtendedBatchStockFact"
        self.TABLE_SALES_FACT = "SalesFact"
        self.TABLE_MONITOR_STOCK_FACT = "StockLocationFact"
        self.TABLE_QM_ADJUSTMENT_FACT = "QMAdjustmentFact"
        self.TABLE_QM_INSPECTION_LOT_FACT = "QMInspectionLot"
        self.TABLE_QM_NOTIFICATION_FACT = "QMNotificationFact"
        self.TABLE_NOTIFICATION_MEASURE_FACT = "QMNotificationMeasureFact"
        self.TABLE_QM_SAMPLE_ANALYSIS_FACT = "QMSampleAnalysisFact"
        self.TABLE_CUSTOMER_PRICE_FACT = "CustomerPriceFact"
        self.TABLE_PLANNED_ORDERS_QTY_FACT = "ProcessOrderQtyFact"
        self.TABLE_SALES_OPEN_ORDERS_FACT = "SalesOpenOrdersFact"
        self.TABLE_SALES_OPEN_ORDERS_FACT_HIST = "SalesOpenOrdersFactHist"
        self.TABLE_PRODUCTION_DATA_FACT = "ProductionDataFact"
        self.TABLE_PRODUCTION_OF_STATE_CHANGE_FACT = "ProductionOFStateChangeFact"
        self.TABLE_AVAILABILITY_CALCULATION_FACT = "AvailabilityCalculation"
        self.TABLE_MATERIAL_REAL_PRICE_FACT = "MaterialRealPriceFact"
        self.TABLE_REGULARIZATION_FACT = "RegularizationFact"
        self.TABLE_CONSUMPTION_FACT = "ConsumptionFact"
        self.TABLE_CONSUMPTION_CECO_FACT = "ConsumptionCeCoFact"
        self.TABLE_SAMPLE_DELIVERY_FACT = "SampleDeliveryFact"
        self.TABLE_SALES_DATE_CHANGE_FACT = "SalesDateChangeFact"
        self.TABLE_PENDING_ORDERS_FACT = "PendingOrdersFact"
        self.TABLE_EWM_LOCATIONS_FACT = "EWMLocationFact"
        self.TABLE_CONSUMPTION_FORECAST_FACT = "ComsumptionForecastFact"
        self.TABLE_DOCUMENT_FLOW_FACT = "DocumentFlowFact"
        self.TABLE_PURCHASE_MOVEMENTS_FACT = "PurchaseQuantityFact"
        self.TABLE_RECOVERY_PRODUCTS_FACT = "RecoveredProductsFact"
        self.TABLE_IMMOBILIZED_HIST_FACT = "NewImmobilizedHistFact"
        self.TABLE_PURCH_DELV_DATE_FACT = "PurchDeliveryDate"
        self.TABLE_VENDOR_ASSESMENT_FACT = "VendorAssesmentFact"
        self.TABLE_SUSTAINABILITY_DATA_FACT = "SustainabilityDataFact"
        self.TABLE_SALES_ORDER_FACT = "SalesOrderFact"
        self.TABLE_PURCH_AVG_PRICE_FACT = "PurchAvgPriceFact"
        self.TABLE_CUSTOMER_DM = "CustomerDMFact"
        self.TABLE_LAST_SALES_PRICE_FACT = "LastSalesPriceFact"
        self.TABLE_NOTIFICATION_CATALOG_DIM = "NotificationCatalogDim"
        self.TABLE_FI_OPEN_ITEMS_FACT = "FinanceOpenItemsFact"
        self.TABLE_FORECAST_REQUIREMENTS_SOURCE_FACT = "ForecastRequirementsSourceFact"
        self.TABLE_FI_EXPENSES_ACCOUNT_BALANCE_FACT = (
            "FinanceExpenseAccountBalancesFact"
        )
        self.TABLE_SALES_FORECAST_FACT = "SalesForecastFact"

        # Standard Constants
        self.DEFAULT_SALES_ORG = "1000"
        self.DEFAULT_CHANNEL = "10"
        self.DEFAULT_DIVISION = "10"
        self.INTERCOMPANY_CHANNEL = "90"

        # Quality Management Constants
        self.QM_DEFECT_CATALOG = "9"
        self.QM_CODIFICATION_CATALOG = "D"
        self.QM_CAUSE_CATALOG = "5"

        # Economic Sales Type
        self.ECONOMIC_SALES_TYPE = "ZCRP"

    @classmethod
    def get_instance(cls):
        return cls()
