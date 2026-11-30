from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from sqlalchemy import Engine

from etl.dimensions.agent_dim import AgentDim
from etl.dimensions.contact_dim import ContactDim
from etl.dimensions.container_dim import ContainerDim
from etl.dimensions.customer_dim import CustomerDim
from etl.dimensions.material_dim import MaterialDim
from etl.dimensions.notificactions_catalog_dim import NotificationCatalogDim
from etl.dimensions.vendor_dim import VendorDim
from etl.dimensions.work_center_dim import WorkCenterDim
from etl.facts.availability_calculation_fact import AvailabilityCalculationFactETL
from etl.facts.calculate_real_margin_fact import CalculateRealMarginFactETL
from etl.facts.consumption_ceco_fact import ConsumptionCeCoFactETL
from etl.facts.consumption_fact import ConsumptionFactETL
from etl.facts.costing_fact import CostingFactETL
from etl.facts.customer_dm_fact import CustomerDMFactETL
from etl.facts.customer_price_fact import CustomerPriceFactETL
from etl.facts.document_flow_fact import DocumentFlowFactETL
from etl.facts.ewm_locations_fact import EWMLocationsFactETL
from etl.facts.ewm_task_fact import EWMTasksFactETL
from etl.facts.extended_batch_stock_fact import ExtendedBatchStockFactETL
from etl.facts.extended_stock_fact import ExtendedStockFactETL
from etl.facts.fi_monthly_expenses import FinanceExpensesFactETL
from etl.facts.fi_open_items import FinanceOpenItemsFactETL
from etl.facts.forecast_consumptions_fact import ForecastConsumptionsFactETL
from etl.facts.forecast_requirements_source import ForecastRequirementsSourceETL
from etl.facts.inmobilized_hist_fact import ImmobilizedHistFactETL
from etl.facts.last_sales_price_fact import LastSalesPriceFactETL
from etl.facts.material_real_price_fact import MaterialRealPriceFactETL
from etl.facts.monitor_stock_fact import MonitorStockFactETL
from etl.facts.planned_orders_qty_fact import PlannedOrdersQtyFactETL
from etl.facts.production_data_fact import ProductionDataFactETL
from etl.facts.production_orders_state_change_fact import (
    ProductonOrdersStateChangeFactETL,
)
from etl.facts.purch_average_price_fact import PurchAvgPriceFactETL
from etl.facts.purch_delivery_date_fact import PurchDeliveryDateFactETL
from etl.facts.purchase_movements_fact import PurchaseMovementsFactETL
from etl.facts.purchase_pending_orders_fact import PurchasePendingOrdersFactETL
from etl.facts.qm_adjustment_fact import QMAdjustmentFactETL
from etl.facts.qm_inspection_lot_fact import QMInspectionLotFactETL
from etl.facts.qm_notification_fact import QMNotificationFactETL
from etl.facts.qm_notification_measure_fact import QMNotificationMeasureFactETL
from etl.facts.qm_sample_fact import QMSampleFactETL
from etl.facts.recovery_products_fact import RecoveryProductsFactETL
from etl.facts.regularization_fact import RegularizationFactETL
from etl.facts.sales_delivery_date_change_fact import SalesDeliveryDateChangeFactETL
from etl.facts.sales_fact import SalesFactETL
from etl.facts.sales_open_orders_fact import SalesOpenOrdersFactETL
from etl.facts.sales_order_hist_fact import SalesOrderHistFactETL
from etl.facts.sample_delivery_fact import SampleDeliveryFactETL
from etl.facts.sustainability_data_fact import SustainabilityDataFactETL
from etl.facts.vendor_assesment_fact import VendorAssesmentFactETL
from utils.config import Config
from utils.dimension_lookup import DimensionLookup
from utils.job_runner import safe_run_job
from utils.logger import Logger
from utils.message_sender import EmailSender
from utils.new_sale_checker import NewSaleChecker
from utils.result_sender import ProcessExecutionNotifier


@dataclass(frozen=True)
class RuntimeContext:
    con_dw: Engine
    con_sap: Engine
    lookup: DimensionLookup


@dataclass(frozen=True)
class JobDefinition:
    name: str
    times: tuple[str, ...]
    runner: Callable[[], None]
    frequency: str = "daily"


@dataclass(frozen=True)
class JobConfigEntry:
    name: str
    enabled: bool
    times: tuple[str, ...]
    frequency: str = "daily"


def _build_job_factories(context: RuntimeContext) -> dict[str, Callable[[], None]]:
    config = Config.get_instance()
    # whatsapp_sender = WhatsAppSender(
    #     api_url=config.API_URL,
    #     api_key=config.API_KEY,
    # )

    process_status_mailer = EmailSender(
        smtp_host=config.SMTP_HOST,
        sender=config.EMAIL_SENDER,
        recipients="dmartin@concentrol.com",
        subject="Process Status",
        username=config.SMTP_USERNAME,
        password=config.SMTP_PASSWORD,
    )
    sales_outside_forecast_mailer = EmailSender(
        smtp_host=config.SMTP_HOST,
        sender=config.EMAIL_SENDER,
        recipients=config.EMAIL_RECIPIENTS,
        subject="New Sales Orders Outside Forecast",
        username=config.SMTP_USERNAME,
        password=config.SMTP_PASSWORD,
    )
    return {
        "agents_dim": AgentDim(context.con_dw, context.con_sap, context.lookup).run,
        "customer_dim": CustomerDim(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "material_dim": MaterialDim(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "vendor_dim": VendorDim(context.con_dw, context.con_sap, context.lookup).run,
        "contact_dim": ContactDim(context.con_dw, context.con_sap, context.lookup).run,
        "work_center_dim": WorkCenterDim(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "container_dim": ContainerDim(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "invalidate_dimension_caches": context.lookup.invalidate_caches,
        "costing_fact": CostingFactETL(context.con_dw, context.lookup).run,
        "document_flow_fact": DocumentFlowFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "purchase_movements_fact": PurchaseMovementsFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "recovery_products_fact": RecoveryProductsFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "purch_delivery_date_fact": PurchDeliveryDateFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "immobilized_hist_fact": ImmobilizedHistFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "vendor_assesment_fact": VendorAssesmentFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "sustainability_data_fact": SustainabilityDataFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "sales_order_hist_fact": SalesOrderHistFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "purch_average_price_fact": PurchAvgPriceFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "ewm_tasks_fact": EWMTasksFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "ewm_locations_fact": EWMLocationsFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "extended_stock_fact": ExtendedStockFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "sales_fact": SalesFactETL(context.con_dw, context.con_sap, context.lookup).run,
        "extended_batch_stock_fact": ExtendedBatchStockFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "qm_adjustment_fact": QMAdjustmentFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "qm_notification_fact": QMNotificationFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "qm_notification_measures_fact": QMNotificationMeasureFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "qm_sample_fact": QMSampleFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "qm_inspection_lot_fact": QMInspectionLotFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "customer_price_fact": CustomerPriceFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "planned_orders_qty_fact": PlannedOrdersQtyFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "sales_open_orders_fact": SalesOpenOrdersFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "availability_calculation_fact": AvailabilityCalculationFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "production_data_fact": ProductionDataFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "prod_orders_state_change_fact": ProductonOrdersStateChangeFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "material_real_price_fact": MaterialRealPriceFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "calculate_real_margin_fact": CalculateRealMarginFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "regularization_fact": RegularizationFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "consumption_fact": ConsumptionFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "consumption_ceco_fact": ConsumptionCeCoFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "sample_delivery_fact": SampleDeliveryFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "sales_delivery_date_change_fact": SalesDeliveryDateChangeFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "purchase_pending_orders_fact": PurchasePendingOrdersFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "forecast_consumptions_fact": ForecastConsumptionsFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "monitor_stock_fact": MonitorStockFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "customer_dm_fact": CustomerDMFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "last_sales_price_fact": LastSalesPriceFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "notification_catalog_dim": NotificationCatalogDim(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "fi_open_items_fact": FinanceOpenItemsFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "result_sender": ProcessExecutionNotifier(
            context.con_dw, process_status_mailer
        ).send_result,
        "forecast_requirements_source_fact": ForecastRequirementsSourceETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "fi_monthly_expenses_fact": FinanceExpensesFactETL(
            context.con_dw, context.con_sap, context.lookup
        ).run,
        "new_sale_checker": NewSaleChecker(
            context.con_dw,
            context.con_sap,
            context.lookup,
            sales_outside_forecast_mailer,
        ).run,
    }


def _validate_time_format(value: str) -> None:
    try:
        datetime.strptime(value, "%H:%M")
    except ValueError as exc:
        raise ValueError(f"Invalid schedule time '{value}'. Expected HH:MM.") from exc


def load_job_config(
    config_path: str | None = None,
    valid_job_names: set[str] | None = None,
) -> list[JobConfigEntry]:
    resolved_path = Path(config_path or Config.get_instance().JOB_CONFIG_PATH)
    if not resolved_path.exists():
        raise FileNotFoundError(f"Job configuration file not found: {resolved_path}")

    with resolved_path.open("r", encoding="utf-8") as file:
        payload = json.load(file)

    raw_jobs = payload.get("jobs")
    if not isinstance(raw_jobs, list):
        raise ValueError("Job configuration must contain a top-level 'jobs' list.")

    seen_names: set[str] = set()
    entries: list[JobConfigEntry] = []

    for raw_job in raw_jobs:
        if not isinstance(raw_job, dict):
            raise ValueError("Each job config entry must be an object.")

        name = raw_job.get("name")
        enabled = raw_job.get("enabled", True)
        times = raw_job.get("times", [])
        frequency = raw_job.get("frequency", "daily")

        if not isinstance(name, str) or not name:
            raise ValueError(
                "Each job config entry must define a non-empty string 'name'."
            )
        if name in seen_names:
            raise ValueError(f"Job '{name}' is defined more than once in the config.")
        if valid_job_names is not None and name not in valid_job_names:
            raise ValueError(f"Job '{name}' is not registered in the codebase.")
        if not isinstance(enabled, bool):
            raise ValueError(
                f"Job '{name}' has invalid 'enabled' value; expected boolean."
            )
        if not isinstance(times, list) or not all(
            isinstance(item, str) for item in times
        ):
            raise ValueError(f"Job '{name}' must define 'times' as a list of strings.")
        if enabled and not times:
            raise ValueError(
                f"Enabled job '{name}' must define at least one schedule time."
            )

        for scheduled_time in times:
            _validate_time_format(scheduled_time)

        seen_names.add(name)
        entries.append(
            JobConfigEntry(
                name=name, enabled=enabled, times=tuple(times), frequency=frequency
            )
        )

    return entries


def build_job_definitions(
    context: RuntimeContext,
    config_path: str | None = None,
    include_disabled: bool = False,
) -> list[JobDefinition]:
    job_factories = _build_job_factories(context)
    job_config = load_job_config(config_path, set(job_factories))

    jobs = [
        JobDefinition(
            name=entry.name,
            times=entry.times,
            runner=job_factories[entry.name],
            frequency=entry.frequency,
        )
        for entry in job_config
        if entry.enabled or include_disabled
    ]

    return jobs


def register_jobs(scheduler, jobs: list[JobDefinition]) -> None:
    logger = Logger()
    for job in jobs:
        for scheduled_time in job.times:
            logger.info(
                "Registering job '%s' frequency %s at %s",
                job.name,
                job.frequency,
                scheduled_time,
            )
            if job.frequency == "daily":
                scheduler.every().day.at(scheduled_time).do(
                    safe_run_job,
                    job_name=job.name,
                    job_callable=job.runner,
                )
            elif job.frequency == "weekly":
                scheduler.every().monday.at(scheduled_time).do(
                    safe_run_job,
                    job_name=job.name,
                    job_callable=job.runner,
                )


def get_job_by_name(jobs: list[JobDefinition], job_name: str) -> JobDefinition | None:
    for job in jobs:
        if job.name == job_name:
            return job
    return None
