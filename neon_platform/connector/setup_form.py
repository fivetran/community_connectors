"""Setup form for the Neon Platform connector. One field per configuration.json key."""

# For declaring the setup form and its fields
from fivetran_connector_sdk import ConfigurationForm, form_field


def build_form(defaults: dict, tests: list) -> ConfigurationForm:
    """
    Build the setup form from the connector's defaults and setup tests.

    Args:
        defaults: the default and the limit of every optional configuration key, shown in the field descriptions
        tests: (label, function) pairs; each function takes the configuration dict and returns
            Test().success() or Test().failure(reason)

    Returns:
        ConfigurationForm with one field per configuration key and the given setup tests
    """
    form = ConfigurationForm()
    form.add_field(
        form_field.TextField(
            "api_key",
            label="Neon API key",
            required=True,
            field_type=form_field.TextField.password,
            description=(
                "An organization API key, or a personal API key of a member of the organization. "
                "The connector only reads."
            ),
        )
    )
    form.add_field(
        form_field.TextField(
            "org_id",
            label="Organization ID",
            required=True,
            description=(
                "The ID of the Neon organization to sync, shown on the organization's Settings page. "
                "One connection syncs one organization."
            ),
            placeholder="org-example-12345678",
        )
    )
    form.add_field(
        form_field.TextField(
            "project_ids",
            label="Project IDs",
            description=(
                "Comma-separated project IDs to limit the sync to. Optional. "
                "Defaults to every project of the organization."
            ),
            placeholder="example-project-12345678",
        )
    )
    form.add_field(
        form_field.ToggleField(
            "sync_hourly_consumption",
            label="Sync hourly consumption",
            description=(
                "Off by default. Also writes project_consumption_hourly and branch_consumption_hourly, "
                f"which Neon keeps for {defaults['hourly_retention_hours']} hours."
            ),
        )
    )
    form.add_field(
        form_field.TextField(
            "consumption_lookback_days",
            label="Days of consumption history on the first sync",
            description=(
                f"Optional. Defaults to {defaults['consumption_lookback_days']}, the most the API "
                "returns for daily usage."
            ),
            placeholder=str(defaults["consumption_lookback_days"]),
        )
    )
    form.add_field(
        form_field.TextField(
            "max_windows_per_sync",
            label="Consumption windows per table per sync",
            description=(
                "The most time windows one sync reads for each consumption table. The next sync "
                f"continues where this one stopped. Optional. Defaults to {defaults['max_windows_per_sync']}."
            ),
            placeholder=str(defaults["max_windows_per_sync"]),
        )
    )
    for label, func in tests:
        form.add_test(label=label, func=func)
    return form
