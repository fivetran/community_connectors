"""Destination tables for the Vercel Platform connector.

TABLE_CONFIG declares every table, its primary key and its columns. Every row builder in transforms.py returns
exactly these columns, so a field Vercel adds to a response never reaches the destination until it is added here.
"""

# Destination table names, used by schema() and by every upsert and delete
TEAM_TABLE = "team"
PROJECT_TABLE = "project"
PROJECT_CRON_JOB_TABLE = "project_cron_job"
PROJECT_DOMAIN_TABLE = "project_domain"
DOMAIN_TABLE = "domain"
DEPLOYMENT_TABLE = "deployment"
EVENT_TABLE = "event"
BILLING_CHARGE_TABLE = "billing_charge"

# FOCUS columns of a billing charge, by the field name in the API response. Each cost and quantity field arrives
# as a whole number on some rows and a fraction on others, so every one of them is a DOUBLE column.
BILLING_NUMBER_FIELDS = {
    "BilledCost": "billed_cost",
    "EffectiveCost": "effective_cost",
    "ListCost": "list_cost",
    "ContractedCost": "contracted_cost",
    "PricingQuantity": "pricing_quantity",
    "ConsumedQuantity": "consumed_quantity",
}
BILLING_TEXT_FIELDS = {
    "BillingAccountId": "billing_account_id",
    "BillingCurrency": "billing_currency",
    "ChargeCategory": "charge_category",
    "ChargeClass": "charge_class",
    "ChargeDescription": "charge_description",
    "ConsumedUnit": "consumed_unit",
    "HostProviderName": "host_provider_name",
    "InvoiceIssuerName": "invoice_issuer_name",
    "PricingCategory": "pricing_category",
    "PricingCurrency": "pricing_currency",
    "PricingUnit": "pricing_unit",
    "ProviderName": "provider_name",
    "PublisherName": "publisher_name",
    "RegionId": "region_id",
    "RegionName": "region_name",
    "ServiceCategory": "service_category",
    "ServiceName": "service_name",
    "ServiceProviderName": "service_provider_name",
    "SkuId": "sku_id",
    "SkuPriceId": "sku_price_id",
    "SubAccountId": "sub_account_id",
    "SubAccountType": "sub_account_type",
    "x_ServiceCategory": "x_service_category",
}
BILLING_TIME_FIELDS = {
    "BillingPeriodStart": "billing_period_start",
    "BillingPeriodEnd": "billing_period_end",
    "ChargePeriodStart": "charge_period_start",
    "ChargePeriodEnd": "charge_period_end",
}

TABLE_CONFIG = {
    TEAM_TABLE: {
        "primary_key": ["id"],
        "columns": {
            "id": "STRING",
            "slug": "STRING",
            "name": "STRING",
            "plan": "STRING",
            "created_at": "UTC_DATETIME",
            "updated_at": "UTC_DATETIME",
        },
    },
    PROJECT_TABLE: {
        "primary_key": ["id"],
        "columns": {
            "id": "STRING",
            "name": "STRING",
            "account_id": "STRING",
            "framework": "STRING",
            "node_version": "STRING",
            "root_directory": "STRING",
            "output_directory": "STRING",
            "serverless_function_region": "STRING",
            "live": "BOOLEAN",
            "paused": "BOOLEAN",
            "git_provider": "STRING",
            "git_repo_id": "STRING",
            "git_production_branch": "STRING",
            "crons_deployment_id": "STRING",
            "crons_enabled_at": "UTC_DATETIME",
            "crons_disabled_at": "UTC_DATETIME",
            "crons_updated_at": "UTC_DATETIME",
            "created_at": "UTC_DATETIME",
            "updated_at": "UTC_DATETIME",
        },
    },
    PROJECT_CRON_JOB_TABLE: {
        "primary_key": ["project_id", "path", "schedule"],
        "columns": {
            "project_id": "STRING",
            "path": "STRING",
            "schedule": "STRING",
            "host": "STRING",
        },
    },
    PROJECT_DOMAIN_TABLE: {
        "primary_key": ["project_id", "name"],
        "columns": {
            "project_id": "STRING",
            "name": "STRING",
            "apex_name": "STRING",
            "verified": "BOOLEAN",
            "redirect": "STRING",
            "redirect_status_code": "INT",
            "git_branch": "STRING",
            "custom_environment_id": "STRING",
            "created_at": "UTC_DATETIME",
            "updated_at": "UTC_DATETIME",
        },
    },
    DOMAIN_TABLE: {
        "primary_key": ["id"],
        "columns": {
            "id": "STRING",
            "name": "STRING",
            "service_type": "STRING",
            "verified": "BOOLEAN",
            "renew": "BOOLEAN",
            "expires_at": "UTC_DATETIME",
            "bought_at": "UTC_DATETIME",
            "transferred_at": "UTC_DATETIME",
            "created_at": "UTC_DATETIME",
        },
    },
    DEPLOYMENT_TABLE: {
        "primary_key": ["id"],
        "columns": {
            "id": "STRING",
            "project_id": "STRING",
            "name": "STRING",
            "url": "STRING",
            "ready_state": "STRING",
            "ready_substate": "STRING",
            "target": "STRING",
            "source": "STRING",
            "type": "STRING",
            "error_code": "STRING",
            "checks_state": "STRING",
            "checks_conclusion": "STRING",
            "is_rollback_candidate": "BOOLEAN",
            "creator_id": "STRING",
            "commit_sha": "STRING",
            "commit_ref": "STRING",
            "commit_repo": "STRING",
            "created_at": "UTC_DATETIME",
            "building_at": "UTC_DATETIME",
            "ready_at": "UTC_DATETIME",
        },
    },
    EVENT_TABLE: {
        "primary_key": ["id"],
        "columns": {
            "id": "STRING",
            "type": "STRING",
            "user_id": "STRING",
            "principal_id": "STRING",
            "text": "STRING",
            "created_at": "UTC_DATETIME",
        },
    },
    BILLING_CHARGE_TABLE: {
        "primary_key": ["charge_id"],
        "columns": {
            "charge_id": "STRING",
            "project_id": "STRING",
            **{column: "STRING" for column in BILLING_TEXT_FIELDS.values()},
            **{column: "UTC_DATETIME" for column in BILLING_TIME_FIELDS.values()},
            **{column: "DOUBLE" for column in BILLING_NUMBER_FIELDS.values()},
        },
    },
}
