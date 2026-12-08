"""Setup form for the Vercel Platform connector. One field per configuration.json key."""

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
            "api_token",
            label="Vercel access token",
            required=True,
            field_type=form_field.TextField.password,
            description=(
                "A token scoped to the team, not to one project: a project-scoped token cannot read billing, "
                "the team or its domains. Vercel tokens can also write, so pick the shortest expiry that fits "
                "the sync schedule. The connector sends GET requests only."
            ),
        )
    )
    form.add_field(
        form_field.TextField(
            "team_id",
            label="Team ID",
            description=(
                "The team to sync, from the team's Settings page. Optional with a token scoped to one team."
            ),
            placeholder="team_exampleTeamId0001",
        )
    )
    form.add_field(
        form_field.TextField(
            "project_ids",
            label="Project IDs",
            description=(
                "Comma-separated project IDs to limit projects, cron jobs, project domains, deployments and "
                "events to. Optional. Defaults to every project. Billing charges always cover the whole team."
            ),
            placeholder="prj_exampleProjectId01",
        )
    )
    form.add_field(
        form_field.TextField(
            "deployment_history_days",
            label="Days of deployments with no saved creation time",
            description=(
                "How far back a deployment window starts for the team, or a configured project, before any "
                "deployment creation time has been saved for it, on every such sync. "
                f"Optional. Defaults to {defaults['deployment_history_days']}, at most "
                f"{defaults['max_deployment_history_days']}."
            ),
            placeholder=str(defaults["deployment_history_days"]),
        )
    )
    form.add_field(
        form_field.TextField(
            "deployment_lookback_hours",
            label="Hours of deployments to read again",
            description=(
                "Deployments change state after they are created and have no update time, so a window starts "
                "this many hours before the newest deployment creation time already saved. "
                f"Optional. Defaults to {defaults['deployment_lookback_hours']}, at "
                f"most {defaults['max_deployment_lookback_hours']}."
            ),
            placeholder=str(defaults["deployment_lookback_hours"]),
        )
    )
    form.add_field(
        form_field.TextField(
            "billing_history_days",
            label="Days of billing charges on the first sync",
            description=(
                f"Optional. Defaults to {defaults['billing_history_days']}, at most "
                f"{defaults['max_billing_history_days']}."
            ),
            placeholder=str(defaults["billing_history_days"]),
        )
    )
    form.add_field(
        form_field.TextField(
            "billing_lookback_days",
            label="Days of billing charges to read again",
            description=(
                "Each sync reads this many recent days again, because their charges can still change. "
                f"Optional. Defaults to {defaults['billing_lookback_days']}, at most "
                f"{defaults['max_billing_lookback_days']}."
            ),
            placeholder=str(defaults["billing_lookback_days"]),
        )
    )
    form.add_field(
        form_field.ToggleField(
            "include_event_text",
            label="Include event text",
            description=(
                "Off by default. Writes each event's text, which names people, projects and URLs. Treat it as "
                "untrusted text."
            ),
        )
    )
    for label, func in tests:
        form.add_test(label=label, func=func)
    return form
