"""Configuration constants for the SAP SuccessFactors connector."""

BASE_URL = ""  # Set at runtime from configuration["sf_api_url"]; see build_session()
LAST_MODIFIED_FIELD = "lastModifiedDateTime"
LAST_MODIFIED_COLUMN = "last_modified_date_time"
INCREMENTAL_OVERLAP_SECONDS = 60
# Above this share of entities failing in one sync, the run is reported as failed
# instead of partially succeeding. Isolated entity failures are expected and
# tolerated; a broad failure means credentials, the source, or the connector is
# broken, and a "successful" sync would hide that the destination went stale.
MAX_FAILED_ENTITY_RATIO = 0.25
# Destination table recording per-entity sync failures, so they are queryable in the
# warehouse instead of only visible in the Fivetran dashboard log.
SYNC_ISSUE_TABLE = "connector_sync_issues"
# A full pass over every entity runs for hours, and a single large entity can page for
# hours on its own, so progress is checkpointed on a time cadence *while paging* rather
# than only between entities. Fivetran's guidance is to checkpoint long operations
# roughly every 10 minutes and never more than once a minute.
CHECKPOINT_INTERVAL_SECONDS = 300
# SuccessFactors applies an implicit `asOfDate=today` to every effective-dated
# entity when no date parameter is supplied, so an unqualified query silently
# returns only the slice of each record effective right now (e.g. EmpJob
# returns one current row per employment instead of its full job history).
# Sending a standalone, maximal `fromDate`/`toDate` window instead makes SAP
# return every past, current, and future-dated record. These are standalone
# query parameters, not `$filter` expressions, and they combine with `$filter`,
# `$orderby`, and `__next` pagination.
HISTORY_FROM_DATE = "1900-01-01"
HISTORY_TO_DATE = "9999-12-31"
# Effective-dated entities are identified generically from live `$metadata`:
# SuccessFactors models effective dating by putting an effective-start date of
# type `Edm.DateTime` in the entity's key. SAP uses three names for it across
# EC (`startDate`), MDF (`effectiveStartDate`), and system-effective MDF
# (`mdfSystemEffectiveStartDate`) entities, plus parent-qualified forms on
# child entities (e.g. `PaymentInformationV3_effectiveStartDate`). Matching
# these platform-wide field names - never a hand-maintained list of entity
# names - keeps detection correct as entities are added or reconfigured.
EFFECTIVE_START_DATE_KEY_FIELDS = frozenset(
    {"startDate", "effectiveStartDate", "mdfSystemEffectiveStartDate"}
)
# v5: bumped from v4 to force a one-time full historical resync after fixing
# effective-dated extraction. Records that were only ever visible outside SAP's
# implicit `asOfDate=today` window were never synced at all, and their
# `lastModifiedDateTime` is usually older than the saved v4 cursor, so an
# incremental sync alone would never pick them up.
#
# v4: bumped from v3 to force a one-time full historical resync after adding
# full metadata-field completeness (None-filled missing fields), navigation-
# link columns, and UTC ISO 8601 date normalization to build_row(). Without
# this bump, the ~640K rows already synced under v3 would keep their old raw
# `/Date(...)/` values and missing nav columns until each row is next updated
# upstream, since incremental syncs only touch changed records.
STATE_VERSION = "v5"
# Full-field (no $select) pages return substantially more bytes per row than
# the old curated allowlists, so requests need more time to complete.
REQUEST_TIMEOUT_SECONDS = 180
LARGE_ENTITY_PAGE_SIZE = 1000
# Sync all configured entities while retaining the Review/360 form hierarchy handling.
ACTIVE_SOURCE_PREFIXES = None
# Entities the business owner confirmed are not required. They stay in ENTITIES so
# metadata coverage remains complete, but are neither declared nor synced.
NOT_REQUIRED_ENTITIES = {
    source: "Not required (PMGM owner, 2026-10-05): Career Development Planning is not enabled"
    for source in (
        "Achievement",
        "AchievementDevGoalDetail",
        "AchievementGoalDetail",
        "Activity",
        "ActivityFeedback",
        "ActivityStatus",
        "ContinuousPerformanceUserPermission",
        "DevGoalAchievements",
        "DevGoalAchievementsList",
        "DevGoalDetail",
    )
}
# Entities SAP will not serve usefully to this integration, verified live on 2026-10-05
# (see EXCLUSIONS.md and entity_failures_2026-10-05.xlsx). Requesting them only adds a
# guaranteed HTTP 400 to connector_sync_issues every run.
_SAP_NOT_QUERYABLE = "SAP does not support querying this entity"
_CPM_UNSUPPORTED = "SAP: not supported by this version of Continuous Performance Management"
_OWN_USER_ONLY = "Requires a per-key parameter and only returns the API user's own settings"
UNSUPPORTED_ENTITIES = {
    **{
        source: _SAP_NOT_QUERYABLE
        for source in (
            "InlineResult",
            "InnerMessage",
            "MessageDetail",
            "UpsertResult",
            "DGExpression",
            "DGFieldOperator",
            "DGFieldValue",
            "DGFilter",
            "DGPeoplePool",
            "MDFLocalizedValue",
            "ThemeTemplate",
        )
    },
    **{
        source: _CPM_UNSUPPORTED
        for source in (
            "FeedbackFlag",
            "GoalAchievements",
            "GoalAchievementsList",
            "GoalDetail",
        )
    },
    **{f"GoalPermission_{suffix}": _OWN_USER_ONLY for suffix in (*range(1, 14), 1000)},
    "GoalPlanState": _OWN_USER_ONLY,
    "WorkflowAllowedActionList": "Requires wfRequestId per call (444,595 workflow requests)",
    "GoalWeight": "Requires businessKey per goal; Goal_1 holds no goals",
    "MDFEnumValue": "Requires key eq '<enum>' per picklist; PickListValueV2 is synced instead",
    "WfRequestUIData": "Only reachable by expanding all 444,595 WfRequest rows; UI payload",
    "UserPermissions": "Only reachable via User/Permissions expand; permission metadata",
    "PersonKey": "Only reachable via User navigation; duplicates PerPerson keys",
    "SuccessStoreContentBlob": "Only reachable via SuccessStoreContent expand; binary SAP content",
    "ONB2ActivityNudgeDetails": "Requires activityId; the parent onboarding activity entity does not exist",
    "SuccessStoreContent": "Requires an undocumented query parameter; SAP content store, not HR data",
}
# Entities SAP can serve, but whose cost or sensitivity needs a decision before syncing.
DEFERRED_ENTITIES = {
    "EmpCompensationCalculated": (
        "Expand-only from EmpCompensation; measured ~80 min per sync as a full reload"
    ),
    "EmpCompensationGroupSumCalculated": (
        "Expand-only from EmpCompensation; measured ~37 min per sync as a full reload"
    ),
    "ComplianceFormDataFieldValue": (
        "Holds compliance form answers (disability self-ID, tax worksheets); needs "
        "data-owner approval and a composite key (its id repeats across forms)"
    ),
    "EmpTimeAccountBalance": (
        "Requires userId and timeAccountType per call (employees x 78 account types)"
    ),
}
SKIPPED_ENTITIES = {**NOT_REQUIRED_ENTITIES, **UNSUPPORTED_ENTITIES, **DEFERRED_ENTITIES}
# SAP lists lastModifiedDateTime for these but rejects it in $filter and $orderby
# ("not filterable"/"not sortable"), so every incremental request failed with HTTP 400.
# They are small and reload in full each sync instead.
NO_CURSOR_ENTITIES = frozenset(
    {
        "CalibrationSession",
        "CalibrationSessionSubject",
        "CalibrationSubjectComment",
        "CalibrationTemplate",
    }
)
FORM_EXPANSION_PAGE_SIZE = 10
# Measured live: ~1.1 s/form sequentially vs ~0.35 s/form with 4 concurrent pages,
# with no errors. Kept modest to avoid overloading the SAP API.
FORM_FETCH_WORKERS = 4
FORM_PAGE_MAX_ATTEMPTS = 4
FORM_TYPES = {
    "Review": "pmReviewContentDetail",
    "360": "form360ReviewContentDetail",
}
FORM_EXPANSION_EXCLUSIONS = {
    "FormRaterListSection": (
        "SAP returned 'Rater list is not visible' for the integration user; "
        "the 360 rater-list expansion is omitted."
    ),
}
# Navigations expanded in addition to the breadth-first tree. The tree reaches every
# entity once, so FormUserRatingComment arrives via a competency section and the overall
# form ratings ("Highly Effective", "1.8") are never read. These carry the reported
# ratings, so they are expanded explicitly and kept inline on the parent row as JSON.
FORM_SUPPLEMENTARY_NAVIGATIONS = {
    "FormSummarySection": (
        "overallFormRating",
        "calculatedFormRating",
        "overallAdjustedRating",
        "selfRatingComment",
    ),
    "FormObjCompSummarySection": (
        "overallFormRating",
        "calculatedFormRating",
        "overallAdjustedRating",
    ),
    "FormPerfPotSummarySection": (
        "overallFormRating",
        "calculatedFormRating",
        "overallAdjustedRating",
    ),
    "FormCompetency": ("officialRating",),
}
# Expanded payloads worth keeping on the parent row. BigQuery stores these as JSON, so
# the rating stays queryable next to its section instead of collapsing to a link URI.
FORM_INLINE_EXPANSIONS = frozenset(
    navigation
    for navigations in FORM_SUPPLEMENTARY_NAVIGATIONS.values()
    for navigation in navigations
)
FORM_TYPE_ONLY_ENTITIES = {
    "Review": frozenset(
        {
            "Form360Participant",
            "Form360ParticipantCategory",
            "Form360ParticipantColumn",
            "Form360ParticipantConfig",
            "Form360ParticipantDetail",
            "Form360ParticipantSection",
            "Form360Rater",
            "Form360RaterSection",
            "Form360ReviewContentDetail",
            "Form360SummaryViewCategory",
            "Form360SummaryViewRater",
            "Form360SummaryViewSection",
            "FormJobDescSection",
            "FormJobRole",
            "FormReviewInfoSection",
            "FormReviewerInfoSection",
        }
    ),
    "360": frozenset(
        {
            "FormCustomizedWeightedRatingSection",
            "FormObjCompSummarySection",
            "FormPMReviewContentDetail",
            "FormPerfPotSummarySection",
        }
    ),
}
OAUTH_GRANT_TYPE = "urn:ietf:params:oauth:grant-type:saml2-bearer"
OAUTH_FIELDS = ("sf_client_id", "sf_company_id", "sf_user_id", "sf_private_key")
# SAP reuses a token until it lapses; refuse one this close to expiry and wait it out.
OAUTH_MIN_TOKEN_LIFETIME_SECONDS = 300
OAUTH_REFRESH_ATTEMPTS = 4
# Rate limit matching the native SuccessFactors connector: 40 requests per second.
SAP_RATE_LIMIT_RPS = 40
# Parallel page prefetch workers for large entities (matches form phase worker count).
ENTITY_FETCH_WORKERS = 4
# Entities where 30-day windowed time-slice fetch replaces the single-cursor stream.
# The native connector uses this pattern; it turns one massive sequential read (e.g.
# 1.6 M EmployeeTime rows) into ~300 small targeted requests, each checkpointed.
WINDOWED_FETCH_ENTITIES = frozenset(
    {
        "EmployeeTime",
        "EmployeeTimeSheet",
        "EmployeeTimeSheetEntry",
        "EmployeeTimeValuationResult",
        "TimeAccount",
        "TimeAccountDetail",
        "TimeAccountSnapshot",
        "TimeAccountSummary",
    }
)
WINDOW_INITIAL_VALUE = "2001-01-01T00:00:00Z"
WINDOW_STEP_DAYS = 30

# Source entity -> metadata fields that must be left out of the request.
#
# Requesting these fields makes SAP silently drop records from the response rather
# than returning them with a null value, so asking for them costs rows. Because
# OData v2 has no "exclude" operator, the only way to omit a field is to switch
# that entity to an explicit `$select` of every other property.
#
# Photo: measured at `$top=200&$skip=50000`, SAP returned 93 records without
# `photoHash` but only 61 with it -- roughly a third of the page suppressed by a
# field that is null on 99% of the rows it does return. `personUUID` is listed for
# a different reason: SAP rejects it inside `$select` outright
# (COE_BAD_PROPERTY_EXPRESSION), and it never appears in the payload anyway, so
# naming it would fail the request without costing any real data.
EXCLUDED_FIELDS = {
    "Photo": frozenset({"photoHash", "personUUID"}),
}

# Source entity -> a mandatory `$filter` predicate applied to every request.
#
# User: SAP's User entity silently returns **only active users** unless the query
# carries a status predicate. That default hid 11,237 of 14,343 users (78%), so
# `EmpJob` and every other historical entity referencing a terminated employee had
# no matching user row to join to. Filtering on an impossible status value is SAP's
# documented idiom for "all statuses": the tenant's real values are `t`, `f`, `T`,
# `active_external_suite`, and `inactive_external_suite`, and an
# `active`/`inactive` predicate would still drop the 206 external-suite users.
# The sentinel is deliberately not a plausible status string.
ENTITY_FILTERS = {
    "User": "status ne 'fivetran_all_statuses_sentinel'",
}

# Source entity -> scope tag, for entities whose *query scope* widened after rows had
# already been synced.
#
# A widened scope exposes rows that were always there but invisible, so their
# `lastModifiedDateTime` is old and an incremental run filtering on the stored cursor
# would never fetch them. Changing the tag abandons that entity's cursor once, forcing
# a single full re-read. Bumping the global STATE_VERSION would do the same thing for
# all entities, which is a multi-hour resync for a two-entity change.
ENTITY_SCOPE_VERSION = {
    "User": "allstatus",  # now returns inactive and external-suite users, not just active
    "Photo": "nohash",  # photoHash removed from the projection, un-suppressing previously omitted rows
    # The 2026-09-28 initial read landed only 21 of ~31,030 headers, and the saved
    # formLastModifiedDate cursor means older forms (e.g. formDataId 6467, last
    # modified 2021) would never be re-requested. Forces one full re-read.
    "FormHeader": "fullreread1",
}

# Source entity -> modification timestamp to use when SAP does not expose the standard
# `lastModifiedDateTime` property.
#
# Without an entry here these entities have no cursor at all, so every sync truncates
# and reloads the whole table. Each field below was verified against live SAP: the
# filter is accepted, a far-future bound returns zero rows, a mid-range bound returns a
# genuine subset, and no landed row has a null value in the field. Acceptance alone is
# not sufficient -- a field SAP accepts but ignores would silently return everything and
# make the sync look incremental while reloading the table.
ALTERNATIVE_CURSOR_FIELDS = {
    "Background_CompStatements": "lastModifiedDate",
    "Background_CustomPerfHist": "lastModifiedDate",
    "Background_PotentialForNextRole": "lastModifiedDate",
    "Background_VarPayEmpHistDataSWI": "lastModifiedDate",
    "Background_VarPayEmpHistDataSWI2022": "lastModifiedDate",
    "Background_VarPayEmpHistDataSWI2024": "lastModifiedDate",
    "DynamicGroup": "lastModifiedDate",
    "FormContent": "lastModifiedDate",
    "FormHeader": "formLastModifiedDate",
    "GoalComment_1": "lastModified",
    "GoalComment_2": "lastModified",
    "GoalComment_3": "lastModified",
    "GoalComment_4": "lastModified",
    "GoalComment_5": "lastModified",
    "GoalComment_6": "lastModified",
    "GoalComment_7": "lastModified",
    "GoalComment_8": "lastModified",
    "GoalComment_9": "lastModified",
    "GoalComment_10": "lastModified",
    "GoalComment_11": "lastModified",
    "GoalComment_12": "lastModified",
    "GoalComment_13": "lastModified",
    "GoalComment_1000": "lastModified",
    "TrendData_SysOverallPerformance": "lastModified",
    "TrendData_SysOverallPotential": "lastModified",
}

# Source entity -> destination table. Fields, primary keys, and pagination
# order are all discovered from live metadata in discover_entities(); do not
# add per-entity field allowlists here.
ENTITIES = [
    # Custom MDF objects.
    {"source": "cust_GeoZone", "table": "cust_geo_zone"},
    {"source": "cust_GeoZone_Location", "table": "cust_geo_zone_location"},
    {"source": "cust_CashRetentionAward", "table": "cust_cash_retention_award"},
    {"source": "cust_CashSettledRSU", "table": "cust_cash_settled_rsu"},
    {"source": "cust_LTI_Award", "table": "cust_lti_award"},
    {"source": "cust_PPUPIU", "table": "cust_ppupiu"},
    {"source": "cust_salesQuota", "table": "cust_sales_quota"},
    {"source": "cust_salesQuotaMon", "table": "cust_sales_quota_mon"},
    {"source": "cust_salesQuotaYrQtr", "table": "cust_sales_quota_yr_qtr"},
    # Core standard entities.
    {"source": "EmpEmployment", "table": "emp_employment"},
    {"source": "EmpJob", "table": "emp_job"},
    {"source": "PerPerson", "table": "per_person"},
    {
        "source": "PersonEmpTerminationInfo",
        "table": "person_emp_termination_info",
        "expand_parent": "PerPerson",
        "expand_navigation": "personEmpTerminationInfoNav",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "FOCompany", "table": "fo_company"},
    {"source": "FOBusinessUnit", "table": "fo_business_unit"},
    {"source": "FODivision", "table": "fo_division"},
    {"source": "FODepartment", "table": "fo_department"},
    {"source": "FOCostCenter", "table": "fo_cost_center"},
    {"source": "FOLocation", "table": "fo_location"},
    {"source": "FOJobCode", "table": "fo_job_code"},
    {"source": "Position", "table": "position"},
    {"source": "FOPayComponent", "table": "fo_pay_component"},
    {"source": "FOPayComponentGroup", "table": "fo_pay_component_group"},
    {"source": "User", "table": "users"},
    {"source": "ExternalUser", "table": "external_users"},
    # Geozone foundation object.
    {"source": "FOGeozone", "table": "fo_geozone"},
    # Structural/reference pay tables (no employee-level pay amounts).
    {"source": "FOPayGrade", "table": "fo_pay_grade"},
    {"source": "FOPayGroup", "table": "fo_pay_group"},
    {"source": "FOPayRange", "table": "fo_pay_range"},
    {"source": "PayScaleArea", "table": "pay_scale_area"},
    {"source": "PayScaleGroup", "table": "pay_scale_group"},
    {"source": "PayScaleLevel", "table": "pay_scale_level"},
    {"source": "PayScaleType", "table": "pay_scale_type"},
    {"source": "PayScalePayComponent", "table": "pay_scale_pay_component"},
    # Additional approved HR entities.
    # See EXCLUSIONS.md for the entities deliberately left out
    # (system/admin/UI-config tables, slow time-account tables, and a
    # small number of entities that are structurally unqueryable or
    # gated behind SF modules/features not enabled on this tenant).
    {
        "source": "CompetencyRating",
        "table": "competency_rating",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "PerAddressDEFLT",
        "table": "per_address_deflt",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "PerGlobalInfoARE", "table": "per_global_info_are"},
    {"source": "PerGlobalInfoARG", "table": "per_global_info_arg"},
    {"source": "PerGlobalInfoAUS", "table": "per_global_info_aus"},
    {"source": "PerGlobalInfoAUT", "table": "per_global_info_aut"},
    {"source": "PerGlobalInfoBEL", "table": "per_global_info_bel"},
    {"source": "PerGlobalInfoBGD", "table": "per_global_info_bgd"},
    {"source": "PerGlobalInfoBGR", "table": "per_global_info_bgr"},
    {"source": "PerGlobalInfoBLR", "table": "per_global_info_blr"},
    {"source": "PerGlobalInfoBRA", "table": "per_global_info_bra"},
    {"source": "PerGlobalInfoBWA", "table": "per_global_info_bwa"},
    {"source": "PerGlobalInfoCAN", "table": "per_global_info_can"},
    {"source": "PerGlobalInfoCHE", "table": "per_global_info_che"},
    {"source": "PerGlobalInfoCHL", "table": "per_global_info_chl"},
    {"source": "PerGlobalInfoCHN", "table": "per_global_info_chn"},
    {"source": "PerGlobalInfoCOL", "table": "per_global_info_col"},
    {"source": "PerGlobalInfoCRI", "table": "per_global_info_cri"},
    {"source": "PerGlobalInfoCZE", "table": "per_global_info_cze"},
    {"source": "PerGlobalInfoDEU", "table": "per_global_info_deu"},
    {"source": "PerGlobalInfoDNK", "table": "per_global_info_dnk"},
    {"source": "PerGlobalInfoDOM", "table": "per_global_info_dom"},
    {"source": "PerGlobalInfoECU", "table": "per_global_info_ecu"},
    {"source": "PerGlobalInfoEGY", "table": "per_global_info_egy"},
    {"source": "PerGlobalInfoESP", "table": "per_global_info_esp"},
    {"source": "PerGlobalInfoEST", "table": "per_global_info_est"},
    {"source": "PerGlobalInfoFIN", "table": "per_global_info_fin"},
    {"source": "PerGlobalInfoFRA", "table": "per_global_info_fra"},
    {"source": "PerGlobalInfoGBR", "table": "per_global_info_gbr"},
    {"source": "PerGlobalInfoGRC", "table": "per_global_info_grc"},
    {"source": "PerGlobalInfoGTM", "table": "per_global_info_gtm"},
    {"source": "PerGlobalInfoHKG", "table": "per_global_info_hkg"},
    {"source": "PerGlobalInfoHND", "table": "per_global_info_hnd"},
    {"source": "PerGlobalInfoHRV", "table": "per_global_info_hrv"},
    {"source": "PerGlobalInfoHUN", "table": "per_global_info_hun"},
    {"source": "PerGlobalInfoIDN", "table": "per_global_info_idn"},
    {"source": "PerGlobalInfoIND", "table": "per_global_info_ind"},
    {"source": "PerGlobalInfoIRL", "table": "per_global_info_irl"},
    {"source": "PerGlobalInfoIRQ", "table": "per_global_info_irq"},
    {"source": "PerGlobalInfoISR", "table": "per_global_info_isr"},
    {"source": "PerGlobalInfoITA", "table": "per_global_info_ita"},
    {"source": "PerGlobalInfoJOR", "table": "per_global_info_jor"},
    {"source": "PerGlobalInfoJPN", "table": "per_global_info_jpn"},
    {"source": "PerGlobalInfoKAZ", "table": "per_global_info_kaz"},
    {"source": "PerGlobalInfoKEN", "table": "per_global_info_ken"},
    {"source": "PerGlobalInfoKHM", "table": "per_global_info_khm"},
    {"source": "PerGlobalInfoKOR", "table": "per_global_info_kor"},
    {"source": "PerGlobalInfoKWT", "table": "per_global_info_kwt"},
    {"source": "PerGlobalInfoLBN", "table": "per_global_info_lbn"},
    {"source": "PerGlobalInfoLKA", "table": "per_global_info_lka"},
    {"source": "PerGlobalInfoLTU", "table": "per_global_info_ltu"},
    {"source": "PerGlobalInfoLUX", "table": "per_global_info_lux"},
    {"source": "PerGlobalInfoLVA", "table": "per_global_info_lva"},
    {"source": "PerGlobalInfoMAR", "table": "per_global_info_mar"},
    {"source": "PerGlobalInfoMEX", "table": "per_global_info_mex"},
    {"source": "PerGlobalInfoMLT", "table": "per_global_info_mlt"},
    {"source": "PerGlobalInfoMMR", "table": "per_global_info_mmr"},
    {"source": "PerGlobalInfoMYS", "table": "per_global_info_mys"},
    {"source": "PerGlobalInfoNAM", "table": "per_global_info_nam"},
    {"source": "PerGlobalInfoNGA", "table": "per_global_info_nga"},
    {"source": "PerGlobalInfoNIC", "table": "per_global_info_nic"},
    {"source": "PerGlobalInfoNLD", "table": "per_global_info_nld"},
    {"source": "PerGlobalInfoNOR", "table": "per_global_info_nor"},
    {"source": "PerGlobalInfoNZL", "table": "per_global_info_nzl"},
    {"source": "PerGlobalInfoOMN", "table": "per_global_info_omn"},
    {"source": "PerGlobalInfoPAK", "table": "per_global_info_pak"},
    {"source": "PerGlobalInfoPAN", "table": "per_global_info_pan"},
    {"source": "PerGlobalInfoPER", "table": "per_global_info_per"},
    {"source": "PerGlobalInfoPHL", "table": "per_global_info_phl"},
    {"source": "PerGlobalInfoPOL", "table": "per_global_info_pol"},
    {"source": "PerGlobalInfoPRI", "table": "per_global_info_pri"},
    {"source": "PerGlobalInfoPRT", "table": "per_global_info_prt"},
    {"source": "PerGlobalInfoQAT", "table": "per_global_info_qat"},
    {"source": "PerGlobalInfoROU", "table": "per_global_info_rou"},
    {"source": "PerGlobalInfoRUS", "table": "per_global_info_rus"},
    {"source": "PerGlobalInfoSAU", "table": "per_global_info_sau"},
    {"source": "PerGlobalInfoSGP", "table": "per_global_info_sgp"},
    {"source": "PerGlobalInfoSLV", "table": "per_global_info_slv"},
    {"source": "PerGlobalInfoSRB", "table": "per_global_info_srb"},
    {"source": "PerGlobalInfoSSD", "table": "per_global_info_ssd"},
    {"source": "PerGlobalInfoSVK", "table": "per_global_info_svk"},
    {"source": "PerGlobalInfoSVN", "table": "per_global_info_svn"},
    {"source": "PerGlobalInfoSWE", "table": "per_global_info_swe"},
    {"source": "PerGlobalInfoTHA", "table": "per_global_info_tha"},
    {"source": "PerGlobalInfoTUR", "table": "per_global_info_tur"},
    {"source": "PerGlobalInfoTWN", "table": "per_global_info_twn"},
    {"source": "PerGlobalInfoTZA", "table": "per_global_info_tza"},
    {"source": "PerGlobalInfoUGA", "table": "per_global_info_uga"},
    {"source": "PerGlobalInfoUKR", "table": "per_global_info_ukr"},
    {"source": "PerGlobalInfoURY", "table": "per_global_info_ury"},
    {"source": "PerGlobalInfoUSA", "table": "per_global_info_usa"},
    {"source": "PerGlobalInfoVEN", "table": "per_global_info_ven"},
    {"source": "PerGlobalInfoVNM", "table": "per_global_info_vnm"},
    {"source": "PerGlobalInfoXKX", "table": "per_global_info_xkx"},
    {"source": "PerGlobalInfoZAF", "table": "per_global_info_zaf"},
    {"source": "CurrencyExchangeRate", "table": "currency_exchange_rate"},
    {"source": "HireDateChange", "table": "hire_date_change"},
    {"source": "DepartmentApprenticeDetail", "table": "department_apprentice_detail"},
    {"source": "ApprenticeEventType", "table": "apprentice_event_type"},
    {"source": "ApprenticeGroup", "table": "apprentice_group"},
    {"source": "Apprentice", "table": "apprentice"},
    {"source": "ApprenticeInternalTrainingEvent", "table": "apprentice_internal_training_event"},
    {"source": "ApprenticePracticalTrainingEvent", "table": "apprentice_practical_training_event"},
    {"source": "ApprenticeSchool", "table": "apprentice_school"},
    {"source": "ApprenticeSchoolEvent", "table": "apprentice_school_event"},
    {"source": "SecondaryAssignments", "table": "secondary_assignments"},
    {"source": "SecondaryAssignmentsItem", "table": "secondary_assignments_item"},
    {"source": "Background_Awards", "table": "background_awards"},
    {"source": "Background_Benefitselection", "table": "background_benefitselection"},
    {"source": "Background_Certificates", "table": "background_certificates"},
    {"source": "Background_Community", "table": "background_community"},
    {"source": "Background_Courses", "table": "background_courses"},
    {"source": "Background_CustomPerfHist", "table": "background_custom_perf_hist"},
    {"source": "Background_Documents", "table": "background_documents"},
    {"source": "Background_Education", "table": "background_education"},
    {"source": "Background_Fsaelection", "table": "background_fsaelection"},
    {"source": "Background_FuncExperience", "table": "background_func_experience"},
    {"source": "Background_Googledocs", "table": "background_googledocs"},
    {"source": "Background_InsideWorkExperience", "table": "background_inside_work_experience"},
    {"source": "Background_Languages", "table": "background_languages"},
    {"source": "Background_LeadExperience", "table": "background_lead_experience"},
    {"source": "Background_Memberships", "table": "background_memberships"},
    {"source": "Background_Mobility", "table": "background_mobility"},
    {"source": "Background_OutsideWorkExperience", "table": "background_outside_work_experience"},
    {"source": "Background_PIPSWO", "table": "background_pipswo"},
    {"source": "Background_PotentialForNextRole", "table": "background_potential_for_next_role"},
    {"source": "Background_PreferredNextMove", "table": "background_preferred_next_move"},
    {"source": "Background_Promotability", "table": "background_promotability"},
    {"source": "Background_SpecialAssign", "table": "background_special_assign"},
    {
        "source": "Background_SysScoreCardDevelopmentObjectivesPortlet",
        "table": "background_sys_score_card_development_objectives_portlet",
    },
    {"source": "EmployeeProfileBlockContent", "table": "employee_profile_block_content"},
    {"source": "EmployeeProfileBlockLink", "table": "employee_profile_block_link"},
    {"source": "EmployeeProfileFieldConfig", "table": "employee_profile_field_config"},
    {"source": "EmployeeProfileHeaderConfig", "table": "employee_profile_header_config"},
    {"source": "EmployeeProfilePageConfig", "table": "employee_profile_page_config"},
    {"source": "EmployeeProfileSectionConfig", "table": "employee_profile_section_config"},
    {"source": "EmployeeProfileSubSectionConfig", "table": "employee_profile_sub_section_config"},
    {"source": "EPCustomBackgroundPortlet", "table": "ep_custom_background_portlet"},
    {"source": "TrendData_SysOverallCompetency", "table": "trend_data_sys_overall_competency"},
    {"source": "TrendData_SysOverallObjective", "table": "trend_data_sys_overall_objective"},
    {"source": "TrendData_SysOverallPerformance", "table": "trend_data_sys_overall_performance"},
    {"source": "TrendData_SysOverallPotential", "table": "trend_data_sys_overall_potential"},
    {"source": "EmpEmploymentTermination", "table": "emp_employment_termination"},
    {"source": "EmpJobRelationships", "table": "emp_job_relationships"},
    {"source": "EmpWorkPermit", "table": "emp_work_permit"},
    {"source": "BudgetGroup", "table": "budget_group"},
    {"source": "CompanyContactDetails", "table": "company_contact_details"},
    {"source": "FODynamicRole", "table": "fo_dynamic_role"},
    {"source": "FOEventReason", "table": "fo_event_reason"},
    {"source": "FOCorporateAddressDEFLT", "table": "fo_corporate_address_deflt"},
    {"source": "FOJobClassLocalDEFLT", "table": "fo_job_class_local_deflt"},
    {"source": "FOLegalEntityLocalDEFLT", "table": "fo_legal_entity_local_deflt"},
    {"source": "FOFrequency", "table": "fo_frequency"},
    {"source": "FOJobClassLocalAUS", "table": "fo_job_class_local_aus"},
    {"source": "JobClassificationAUS", "table": "job_classification_aus"},
    {"source": "JobClassificationBOL", "table": "job_classification_bol"},
    {"source": "FOJobClassLocalBRA", "table": "fo_job_class_local_bra"},
    {"source": "JobClassificationBRA", "table": "job_classification_bra"},
    {"source": "FOJobClassLocalCAN", "table": "fo_job_class_local_can"},
    {"source": "JobClassificationCAN", "table": "job_classification_can"},
    {"source": "JobClassificationCHL", "table": "job_classification_chl"},
    {"source": "JobClassificationCountry", "table": "job_classification_country"},
    {"source": "FOJobClassLocalFRA", "table": "fo_job_class_local_fra"},
    {"source": "JobClassificationFRA", "table": "job_classification_fra"},
    {"source": "FOJobClassLocalITA", "table": "fo_job_class_local_ita"},
    {"source": "JobClassificationITA", "table": "job_classification_ita"},
    {"source": "JobClassificationZAF", "table": "job_classification_zaf"},
    {"source": "FOJobClassLocalGBR", "table": "fo_job_class_local_gbr"},
    {"source": "JobClassificationGBR", "table": "job_classification_gbr"},
    {"source": "FOJobClassLocalUSA", "table": "fo_job_class_local_usa"},
    {"source": "JobClassificationUSA", "table": "job_classification_usa"},
    {"source": "FOJobFunction", "table": "fo_job_function"},
    {"source": "JobClassificationBGR", "table": "job_classification_bgr"},
    {"source": "FOLegalEntityLocalARG", "table": "fo_legal_entity_local_arg"},
    {"source": "LegalEntityARG", "table": "legal_entity_arg"},
    {"source": "LegalEntityBLR", "table": "legal_entity_blr"},
    {"source": "LegalEntityBOL", "table": "legal_entity_bol"},
    {"source": "LegalEntityCAN", "table": "legal_entity_can"},
    {"source": "FOLegalEntityLocalFRA", "table": "fo_legal_entity_local_fra"},
    {"source": "LegalEntityFRA", "table": "legal_entity_fra"},
    {"source": "FOLegalEntityLocalDEU", "table": "fo_legal_entity_local_deu"},
    {"source": "LegalEntityDEU", "table": "legal_entity_deu"},
    {"source": "LegalEntityPRY", "table": "legal_entity_pry"},
    {"source": "LegalEntityRUS", "table": "legal_entity_rus"},
    {"source": "LegalEntitySAU", "table": "legal_entity_sau"},
    {"source": "LegalEntitySGP", "table": "legal_entity_sgp"},
    {"source": "LegalEntitySVN", "table": "legal_entity_svn"},
    {"source": "FOLegalEntityLocalESP", "table": "fo_legal_entity_local_esp"},
    {"source": "LegalEntityESP", "table": "legal_entity_esp"},
    {"source": "LegalEntityTHA", "table": "legal_entity_tha"},
    {"source": "LegalEntityTUN", "table": "legal_entity_tun"},
    {"source": "FOLegalEntityLocalUSA", "table": "fo_legal_entity_local_usa"},
    {"source": "LegalEntityUSA", "table": "legal_entity_usa"},
    {"source": "FOLocationGroup", "table": "fo_location_group"},
    {"source": "PayCalendar", "table": "pay_calendar"},
    {"source": "PayPeriod", "table": "pay_period"},
    {"source": "NAReportingEntity", "table": "na_reporting_entity"},
    {"source": "Territory", "table": "territory"},
    {"source": "EmpEmploymentHigherDuty", "table": "emp_employment_higher_duty"},
    {"source": "Allowance", "table": "allowance"},
    {"source": "AllowanceRecording", "table": "allowance_recording"},
    {"source": "AllowanceType", "table": "allowance_type"},
    {"source": "AvailableAllowanceType", "table": "available_allowance_type"},
    # Deferred (too slow for a full sync at current scale) — see PHASE2_EXCLUSIONS.md.
    {"source": "ExternalAllowance", "table": "external_allowance"},
    {"source": "ExternalTimeData", "table": "external_time_data"},
    {"source": "ExternalTimeRecord", "table": "external_time_record"},
    {"source": "ExternalTimeSegment", "table": "external_time_segment"},
    {"source": "TimeCollector", "table": "time_collector"},
    {"source": "TimeContainer", "table": "time_container"},
    {"source": "TimeRecording", "table": "time_recording"},
    # Deferred (too slow for a full sync at current scale) — see PHASE2_EXCLUSIONS.md.
    {"source": "PerPersonRelationship", "table": "per_person_relationship"},
    {"source": "PerEmail", "table": "per_email"},
    {"source": "NameFormatGO", "table": "name_format_go"},
    {"source": "NameElementGO", "table": "name_element_go"},
    {"source": "PerNationalId", "table": "per_national_id"},
    {"source": "PerPersonal", "table": "per_personal"},
    {"source": "PerPhone", "table": "per_phone"},
    {"source": "PerEmergencyContacts", "table": "per_emergency_contacts"},
    {"source": "PerSocialAccount", "table": "per_social_account"},
    {"source": "PositionMatrixRelationship", "table": "position_matrix_relationship"},
    {"source": "PositionRightToReturn", "table": "position_right_to_return"},
    {"source": "AbsenceCountingMethod", "table": "absence_counting_method"},
    {"source": "AvailableTimeType", "table": "available_time_type"},
    {"source": "EmployeeTimeAUS", "table": "employee_time_aus"},
    {"source": "EmployeeTimeCAN", "table": "employee_time_can"},
    {"source": "EmployeeTimeCOL", "table": "employee_time_col"},
    {"source": "EmployeeTimeDEU", "table": "employee_time_deu"},
    {"source": "EmployeeTimeESP", "table": "employee_time_esp"},
    {"source": "EmployeeTimeITA", "table": "employee_time_ita"},
    {"source": "EmployeeTimeMEX", "table": "employee_time_mex"},
    {"source": "EmployeeTimeNLD", "table": "employee_time_nld"},
    {"source": "EmployeeTimeNOR", "table": "employee_time_nor"},
    {"source": "EmployeeTimePOL", "table": "employee_time_pol"},
    {"source": "EmployeeTimeSWE", "table": "employee_time_swe"},
    {"source": "EmployeeTimeUSA", "table": "employee_time_usa"},
    {"source": "EmployeeTimeGroup", "table": "employee_time_group"},
    {"source": "EmployeeTimeGroupItem", "table": "employee_time_group_item"},
    {
        "source": "ElectronicSicknessCertificateExclusionReasonDEU",
        "table": "electronic_sickness_certificate_exclusion_reason_deu",
    },
    {"source": "Holiday", "table": "holiday"},
    {"source": "HolidayAssignment", "table": "holiday_assignment"},
    {"source": "HolidayCalendar", "table": "holiday_calendar"},
    {"source": "HolidayCategory", "table": "holiday_category"},
    {"source": "ShiftClassification", "table": "shift_classification"},
    {"source": "TemporaryTimeInformation", "table": "temporary_time_information"},
    {"source": "TimeManagementAlert", "table": "time_management_alert"},
    {"source": "TimeManagementAlertMessage", "table": "time_management_alert_message"},
    {
        "source": "TimeManagementTerminationEndHandlingConfiguration",
        "table": "time_management_termination_end_handling_configuration",
    },
    {
        "source": "TimeManagementTerminationEndHandlingExcludedEventReason",
        "table": "time_management_termination_end_handling_excluded_event_reason",
    },
    {
        "source": "TimeManagementTerminationEndHandlingExcludedTimeAccountType",
        "table": "time_management_termination_end_handling_excluded_time_account_type",
    },
    {
        "source": "TimeManagementTerminationEndHandlingExclusion",
        "table": "time_management_termination_end_handling_exclusion",
    },
    {
        "source": "TimeManagementTerminationEndHandlingLegalEntityConfiguration",
        "table": "time_management_termination_end_handling_legal_entity_configuration",
    },
    {"source": "TimeTypeProfile", "table": "time_type_profile"},
    {"source": "TimeType", "table": "time_type"},
    {"source": "TimeTypeAUS", "table": "time_type_aus"},
    {"source": "TimeTypeCAN", "table": "time_type_can"},
    {"source": "TimeTypeDEU", "table": "time_type_deu"},
    {"source": "TimeTypeITA", "table": "time_type_ita"},
    {"source": "TimeTypeNLD", "table": "time_type_nld"},
    {"source": "TimeTypeNOR", "table": "time_type_nor"},
    {"source": "TimeTypeSWE", "table": "time_type_swe"},
    {"source": "TimeTypeUSA", "table": "time_type_usa"},
    {"source": "WorkSchedule", "table": "work_schedule"},
    {"source": "WorkScheduleDay", "table": "work_schedule_day"},
    {"source": "WorkScheduleDayModel", "table": "work_schedule_day_model"},
    {"source": "WorkScheduleDayModelAssignment", "table": "work_schedule_day_model_assignment"},
    {
        "source": "WorkScheduleDayModelAssignmentSegment",
        "table": "work_schedule_day_model_assignment_segment",
    },
    {"source": "WorkScheduleDayModelSegment", "table": "work_schedule_day_model_segment"},
    {
        "source": "WorkScheduleDayModelVariantAssignment",
        "table": "work_schedule_day_model_variant_assignment",
    },
    {
        "source": "WorkScheduleDayModelVariantIdentifier",
        "table": "work_schedule_day_model_variant_identifier",
    },
    {"source": "AlertMessage", "table": "alert_message"},
    {"source": "ExtAddressInfo", "table": "ext_address_info"},
    {"source": "Country", "table": "country"},
    {"source": "Currency", "table": "currency"},
    {"source": "ExtEmailInfo", "table": "ext_email_info"},
    {"source": "ExtPersonalInfo", "table": "ext_personal_info"},
    {"source": "ExtPhoneInfo", "table": "ext_phone_info"},
    {"source": "TimeZone", "table": "time_zone"},
    {"source": "VendorInfo", "table": "vendor_info"},
    {"source": "cust_additionalEmployeeData", "table": "cust_additional_employee_data"},
    {"source": "cust_ONB_AMERICAS_PoliciesList", "table": "cust_onb_americas_policies_list"},
    {"source": "cust_ONB_APAC_PoliciesList", "table": "cust_onb_apac_policies_list"},
    {"source": "cust_SalesBusinessUnit", "table": "cust_sales_business_unit"},
    {"source": "cust_CareerLevel", "table": "cust_career_level"},
    {"source": "cust_CaseManagement_ER_PIP", "table": "cust_case_management_er_pip"},
    {"source": "cust_Category", "table": "cust_category"},
    {"source": "cust_CertificateOfEmployment", "table": "cust_certificate_of_employment"},
    {"source": "cust_ConsentDisclaimer", "table": "cust_consent_disclaimer"},
    {"source": "cust_DirectDeposit", "table": "cust_direct_deposit"},
    {"source": "cust_notification_6months", "table": "cust_notification_6months"},
    {"source": "cust_OffboardingGuide", "table": "cust_offboarding_guide"},
    {
        "source": "cust_ONB_CZE_PersonalQuestionnaire",
        "table": "cust_onb_cze_personal_questionnaire",
    },
    {"source": "cust_ONB_GBR_BUPAHealthCare", "table": "cust_onb_gbr_bupa_health_care"},
    {
        "source": "cust_ONB_GBR_GLDBenefitsNomination",
        "table": "cust_onb_gbr_gld_benefits_nomination",
    },
    {"source": "cust_ONB_GBR_GPPNomination", "table": "cust_onb_gbr_gpp_nomination"},
    {"source": "cust_ONB_GBR_P46", "table": "cust_onb_gbr_p46"},
    {"source": "cust_ONB_GPPRetirementPlan", "table": "cust_onb_gpp_retirement_plan"},
    {"source": "cust_ONB_IND_Upload_Documents", "table": "cust_onb_ind_upload_documents"},
    {"source": "cust_ONB_IRL_WishesForm", "table": "cust_onb_irl_wishes_form"},
    {"source": "cust_ONB_Medicash_HeathCare", "table": "cust_onb_medicash_heath_care"},
    {"source": "cust_ONB_POL_ChildrenDeclaration", "table": "cust_onb_pol_children_declaration"},
    {"source": "cust_ONB_POL_Questionnaire", "table": "cust_onb_pol_questionnaire"},
    {
        "source": "cust_ONB_POL_SocialSecuritiesBasisStatement",
        "table": "cust_onb_pol_social_securities_basis_statement",
    },
    {"source": "cust_ONB_POL_TaxStatement", "table": "cust_onb_pol_tax_statement"},
    {"source": "cust_ONB_POL_ZUS_EnrollmentForm", "table": "cust_onb_pol_zus_enrollment_form"},
    {"source": "cust_ONB_PoliciesList", "table": "cust_onb_policies_list"},
    {"source": "cust_ONB_PolicyForms", "table": "cust_onb_policy_forms"},
    {"source": "cust_ONB_SGP_ALLIANZ", "table": "cust_onb_sgp_allianz"},
    {"source": "cust_ONB_USA_401K", "table": "cust_onb_usa_401_k"},
    {"source": "cust_RTO_Report", "table": "cust_rto_report"},
    {"source": "cust_SW_VehicleRegistration", "table": "cust_sw_vehicle_registration"},
    {
        "source": "DependentGlobalInfoConfigurationImpl",
        "table": "dependent_global_info_configuration_impl",
    },
    {
        "source": "DependentGlobalInfoFieldConfigurationImpl",
        "table": "dependent_global_info_field_configuration_impl",
    },
    {"source": "cust_DependentMDF", "table": "cust_dependent_mdf"},
    {"source": "DomainEventAlert", "table": "domain_event_alert"},
    {"source": "cust_ONB_EMEA_PoliciesList", "table": "cust_onb_emea_policies_list"},
    {"source": "cust_ONB_GLOBAL_PoliciesList", "table": "cust_onb_global_policies_list"},
    {"source": "cust_JobTDCRanges", "table": "cust_job_tdc_ranges"},
    {"source": "cust_JobGrade", "table": "cust_job_grade"},
    {"source": "cust_SubFunction", "table": "cust_sub_function"},
    {
        "source": "cust_JPNAccrualLookupBySeniority",
        "table": "cust_jpn_accrual_lookup_by_seniority",
    },
    {
        "source": "cust_PerformanceRatingIntegrationObjectV2",
        "table": "cust_performance_rating_integration_object_v2",
    },
    {"source": "cust_PersDataHist", "table": "cust_pers_data_hist"},
    {"source": "cust_PHLWorkingTimezoneLookup", "table": "cust_phl_working_timezone_lookup"},
    {"source": "cust_PHL_OE_Dependent", "table": "cust_phl_oe_dependent"},
    {"source": "cust_PHL_OE_Header", "table": "cust_phl_oe_header"},
    {"source": "cust_RTO", "table": "cust_rto"},
    {"source": "cust_RTO_MANAGER", "table": "cust_rto_manager"},
    {"source": "cust_SalesRegion", "table": "cust_sales_region"},
    {"source": "cust_TR_Benefits", "table": "cust_tr_benefits"},
    {"source": "cust_TR_Perks", "table": "cust_tr_perks"},
    {"source": "PersonType", "table": "person_type"},
    {"source": "PersonTypeUsage", "table": "person_type_usage"},
    # SAP's own OData metadata declares this entity's key as (payComponentCode,
    # payDate, userId), but SAP SuccessFactors data can contain distinct records
    # that collide on that triple — two different pay amounts sharing one key.
    # The API also returns a `sequenceNumber` field that is not part of the
    # declared key but does distinguish them. This is the one confirmed exception
    # to "primary keys are always derived purely from metadata" — see key_override.
    {
        "source": "EmpPayCompNonRecurring",
        "table": "emp_pay_comp_non_recurring",
        "key_override": ["payComponentCode", "payDate", "userId", "sequenceNumber"],
    },
    {"source": "EmpPayCompRecurring", "table": "emp_pay_comp_recurring"},
    {"source": "EmpCompensation", "table": "emp_compensation"},
    {"source": "EmployeePayrollRunResults", "table": "employee_payroll_run_results"},
    {"source": "EmployeePayrollRunResultsItems", "table": "employee_payroll_run_results_items"},
    {"source": "Background_Compensation", "table": "background_compensation"},
    {"source": "Background_CompStatements", "table": "background_comp_statements"},
    {"source": "Background_VarPayEmpHistData", "table": "background_var_pay_emp_hist_data"},
    {"source": "Background_VarPayEmpHistDataSWI", "table": "background_var_pay_emp_hist_data_swi"},
    {
        "source": "Background_VarPayEmpHistDataSWI2022",
        "table": "background_var_pay_emp_hist_data_swi2022",
    },
    {
        "source": "Background_VarPayEmpHistDataSWI2024",
        "table": "background_var_pay_emp_hist_data_swi2024",
    },
    {"source": "Bank", "table": "bank"},
    {"source": "CustomPayType", "table": "custom_pay_type"},
    {"source": "CustomPayTypeAssignment", "table": "custom_pay_type_assignment"},
    {"source": "PaymentInformationV3", "table": "payment_information_v3"},
    {"source": "PaymentInformationDetailV3", "table": "payment_information_detail_v3"},
    {"source": "PaymentInformationDetailV3ARG", "table": "payment_information_detail_v3_arg"},
    {"source": "PaymentInformationDetailV3BLR", "table": "payment_information_detail_v3_blr"},
    {"source": "PaymentInformationDetailV3BOL", "table": "payment_information_detail_v3_bol"},
    {"source": "PaymentInformationDetailV3BRA", "table": "payment_information_detail_v3_bra"},
    {"source": "PaymentInformationDetailV3CHL", "table": "payment_information_detail_v3_chl"},
    {"source": "PaymentInformationDetailV3COL", "table": "payment_information_detail_v3_col"},
    {"source": "PaymentInformationDetailV3CZE", "table": "payment_information_detail_v3_cze"},
    {"source": "PaymentInformationDetailV3ECU", "table": "payment_information_detail_v3_ecu"},
    {"source": "PaymentInformationDetailV3ESP", "table": "payment_information_detail_v3_esp"},
    {"source": "PaymentInformationDetailV3FRA", "table": "payment_information_detail_v3_fra"},
    {"source": "PaymentInformationDetailV3GBR", "table": "payment_information_detail_v3_gbr"},
    {"source": "PaymentInformationDetailV3GHA", "table": "payment_information_detail_v3_gha"},
    {"source": "PaymentInformationDetailV3IRQ", "table": "payment_information_detail_v3_irq"},
    {"source": "PaymentInformationDetailV3ISR", "table": "payment_information_detail_v3_isr"},
    {"source": "PaymentInformationDetailV3ITA", "table": "payment_information_detail_v3_ita"},
    {"source": "PaymentInformationDetailV3JPN", "table": "payment_information_detail_v3_jpn"},
    {"source": "PaymentInformationDetailV3KEN", "table": "payment_information_detail_v3_ken"},
    {"source": "PaymentInformationDetailV3MEX", "table": "payment_information_detail_v3_mex"},
    {"source": "PaymentInformationDetailV3MKD", "table": "payment_information_detail_v3_mkd"},
    {"source": "PaymentInformationDetailV3MMR", "table": "payment_information_detail_v3_mmr"},
    {"source": "PaymentInformationDetailV3MOZ", "table": "payment_information_detail_v3_moz"},
    {"source": "PaymentInformationDetailV3MWI", "table": "payment_information_detail_v3_mwi"},
    {"source": "PaymentInformationDetailV3NAM", "table": "payment_information_detail_v3_nam"},
    {"source": "PaymentInformationDetailV3NGA", "table": "payment_information_detail_v3_nga"},
    {"source": "PaymentInformationDetailV3NZL", "table": "payment_information_detail_v3_nzl"},
    {"source": "PaymentInformationDetailV3PER", "table": "payment_information_detail_v3_per"},
    {"source": "PaymentInformationDetailV3PRY", "table": "payment_information_detail_v3_pry"},
    {"source": "PaymentInformationDetailV3SUR", "table": "payment_information_detail_v3_sur"},
    {"source": "PaymentInformationDetailV3SVK", "table": "payment_information_detail_v3_svk"},
    {"source": "PaymentInformationDetailV3SVN", "table": "payment_information_detail_v3_svn"},
    {"source": "PaymentInformationDetailV3TUN", "table": "payment_information_detail_v3_tun"},
    {"source": "PaymentInformationDetailV3USA", "table": "payment_information_detail_v3_usa"},
    {"source": "PaymentInformationDetailV3VEN", "table": "payment_information_detail_v3_ven"},
    {"source": "PaymentInformationDetailV3ZAF", "table": "payment_information_detail_v3_zaf"},
    {"source": "PaymentInformationDetailV3ZWE", "table": "payment_information_detail_v3_zwe"},
    {"source": "PaymentMethodV3", "table": "payment_method_v3"},
    {"source": "PaymentMethodAssignmentV3", "table": "payment_method_assignment_v3"},
    {"source": "cust_EquityAnnualGrant", "table": "cust_equity_annual_grant"},
    {"source": "cust_RSUUnvestGrant", "table": "cust_rsu_unvest_grant"},
    {"source": "cust_BonusAllowances", "table": "cust_bonus_allowances"},
    {"source": "cust_CompensationData", "table": "cust_compensation_data"},
    {"source": "cust_EquityDiscretionaryGrant", "table": "cust_equity_discretionary_grant"},
    {"source": "cust_EquityHireGrantDetail", "table": "cust_equity_hire_grant_detail"},
    {"source": "cust_LastComp", "table": "cust_last_comp"},
    {"source": "cust_RSU", "table": "cust_rsu"},
    {"source": "cust_Total_Comp_Report", "table": "cust_total_comp_report"},
    {"source": "cust_TR_Compensation", "table": "cust_tr_compensation"},
    # Newly added entities from the latest live metadata probe.
    {"source": "AssignedComplianceForm", "table": "assigned_compliance_form"},
    {"source": "AutoDelegateConfig", "table": "auto_delegate_config"},
    {"source": "AutoDelegateDetail", "table": "auto_delegate_detail"},
    {"source": "ComplianceDocumentFlow", "table": "compliance_document_flow"},
    {"source": "ComplianceFormData", "table": "compliance_form_data"},
    {"source": "ComplianceFormSignature", "table": "compliance_form_signature"},
    {"source": "ComplianceProcess", "table": "compliance_process"},
    {"source": "ComplianceProcessTask", "table": "compliance_process_task"},
    {"source": "ComplianceUserFormData", "table": "compliance_user_form_data"},
    {"source": "DigitalSupportIncident", "table": "digital_support_incident"},
    {"source": "DigitalSupportSystemInformation", "table": "digital_support_system_information"},
    {"source": "EMMonitoredProcess", "table": "em_monitored_process"},
    {"source": "EmpWfRequest", "table": "emp_wf_request"},
    {"source": "FormAuditTrail", "table": "form_audit_trail"},
    {"source": "FormBehaviorRatingComment", "table": "form_behavior_rating_comment"},
    {"source": "FormCompetencyBehavior", "table": "form_competency_behavior"},
    {"source": "FormContent", "table": "form_content"},
    {
        "source": "FormCustomizedWeightedRatingSection",
        "table": "form_customized_weighted_rating_section",
    },
    {"source": "FormFolder", "table": "form_folder"},
    {"source": "FormHeader", "table": "form_header"},
    {"source": "FormIntroductionSection", "table": "form_introduction_section"},
    {"source": "FormObjCompSummarySection", "table": "form_obj_comp_summary_section"},
    {"source": "FormObjective", "table": "form_objective"},
    {"source": "FormObjectiveComment", "table": "form_objective_comment"},
    {"source": "FormObjectiveDetails", "table": "form_objective_details"},
    {"source": "FormObjectiveOtherDetails", "table": "form_objective_other_details"},
    {"source": "FormObjectiveOtherDetailsItem", "table": "form_objective_other_details_item"},
    {
        "source": "FormObjectiveOtherDetailsItemCol",
        "table": "form_objective_other_details_item_col",
    },
    {
        "source": "FormObjectiveOtherDetailsItemValueCell",
        "table": "form_objective_other_details_item_value_cell",
    },
    {"source": "FormObjectiveSection", "table": "form_objective_section"},
    {"source": "FormPerfPotSummarySection", "table": "form_perf_pot_summary_section"},
    {"source": "FormRatingScale", "table": "form_rating_scale"},
    {"source": "FormRatingScaleValue", "table": "form_rating_scale_value"},
    {"source": "FormReviewFeedback", "table": "form_review_feedback"},
    {"source": "FormReviewFeedbackList", "table": "form_review_feedback_list"},
    {"source": "FormRouteMap", "table": "form_route_map"},
    {"source": "FormRouteStep", "table": "form_route_step"},
    {"source": "FormRouteSubStep", "table": "form_route_sub_step"},
    {"source": "FormSignature", "table": "form_signature"},
    {"source": "FormSummarySection", "table": "form_summary_section"},
    {"source": "FormTemplate", "table": "form_template"},
    {"source": "FormUserInformationSection", "table": "form_user_information_section"},
    {"source": "FormUserRatingComment", "table": "form_user_rating_comment"},
    # SAP does not scope GoalComment_<templateId> by template: every GoalComment_N
    # endpoint returns the same tenant-wide comment set (verified identical across
    # multiple endpoints). Only this one is configured, and it is named `goal_comment`
    # rather than `goal_comment_1` because its contents are not specific to template 1.
    {"source": "GoalComment_1", "table": "goal_comment"},
    {"source": "GoalEnum", "table": "goal_enum"},
    {"source": "GoalPlanTemplate", "table": "goal_plan_template"},
    {"source": "Goal_1", "table": "goal_1"},
    {"source": "Goal_10", "table": "goal_10"},
    {"source": "Goal_11", "table": "goal_11"},
    {"source": "Goal_12", "table": "goal_12"},
    {"source": "Goal_13", "table": "goal_13"},
    {"source": "Goal_2", "table": "goal_2"},
    {"source": "Goal_4", "table": "goal_4"},
    {"source": "Goal_5", "table": "goal_5"},
    {"source": "Goal_6", "table": "goal_6"},
    {"source": "Goal_7", "table": "goal_7"},
    {"source": "Goal_8", "table": "goal_8"},
    {"source": "Goal_9", "table": "goal_9"},
    {"source": "JobLocation", "table": "job_location"},
    {"source": "JobLocationLongFormat", "table": "job_location_long_format"},
    {"source": "JobLocationLongFormatConfigGO", "table": "job_location_long_format_config_go"},
    {"source": "JobLocationShortFormat", "table": "job_location_short_format"},
    {"source": "JobLocationShortFormatConfigGO", "table": "job_location_short_format_config_go"},
    {"source": "MarketingBrand", "table": "marketing_brand"},
    {"source": "MentoringProgram", "table": "mentoring_program"},
    {
        "source": "MentoringProgramMatchedParticipant",
        "table": "mentoring_program_matched_participant",
    },
    {"source": "MyPendingWorkflow", "table": "my_pending_workflow"},
    {"source": "ONB2BuddyActivity", "table": "onb2_buddy_activity"},
    {"source": "ONB2BuddyActivityResponsible", "table": "onb2_buddy_activity_responsible"},
    {"source": "ONB2DataCollectionUserConfig", "table": "onb2_data_collection_user_config"},
    {"source": "ONB2EquipmentActivity", "table": "onb2_equipment_activity"},
    {"source": "ONB2EquipmentActivityResponsible", "table": "onb2_equipment_activity_responsible"},
    {"source": "ONB2EquipmentType", "table": "onb2_equipment_type"},
    {"source": "ONB2EquipmentTypeValue", "table": "onb2_equipment_type_value"},
    {"source": "ONB2Process", "table": "onb2_process"},
    {"source": "ONB2ProcessResponsible", "table": "onb2_process_responsible"},
    {"source": "ONB2ProcessTask", "table": "onb2_process_task"},
    {"source": "ONB2ProcessTrigger", "table": "onb2_process_trigger"},
    {"source": "ONB2ProcessUserTask", "table": "onb2_process_user_task"},
    {"source": "ONB2ProcessVariant", "table": "onb2_process_variant"},
    {"source": "OnboardingCandidateInfo", "table": "onboarding_candidate_info"},
    {"source": "OnboardingEquipment", "table": "onboarding_equipment"},
    {"source": "OnboardingEquipmentActivity", "table": "onboarding_equipment_activity"},
    {"source": "OnboardingEquipmentType", "table": "onboarding_equipment_type"},
    {"source": "OnboardingEquipmentTypeValue", "table": "onboarding_equipment_type_value"},
    {"source": "OnboardingGoal", "table": "onboarding_goal"},
    {"source": "OnboardingGoalActivity", "table": "onboarding_goal_activity"},
    {"source": "OnboardingGoalCategory", "table": "onboarding_goal_category"},
    {"source": "OnboardingInfo", "table": "onboarding_info"},
    {"source": "OnboardingMeetingActivity", "table": "onboarding_meeting_activity"},
    {"source": "OnboardingMeetingEvent", "table": "onboarding_meeting_event"},
    {"source": "OnboardingNewHireActivitiesStep", "table": "onboarding_new_hire_activities_step"},
    {"source": "OnboardingProcess", "table": "onboarding_process"},
    {"source": "Photo", "table": "photo"},
    {"source": "PickListV2", "table": "pick_list_v2"},
    {"source": "PickListValueV2", "table": "pick_list_value_v2"},
    {"source": "SimpleGoal", "table": "simple_goal"},
    {"source": "StateProvince", "table": "state_province"},
    {"source": "TodoEntryV2", "table": "todo_entry_v2"},
    {"source": "UserAccount", "table": "user_account"},
    {"source": "UserBadges", "table": "user_badges"},
    {"source": "WorkOrder", "table": "work_order"},
    {"source": "cust_Focus", "table": "cust_focus"},
    {"source": "cust_InvestmentPillar", "table": "cust_investment_pillar"},
    {"source": "cust_NationalIDAlertItems", "table": "cust_national_id_alert_items"},
    {"source": "cust_NationalIDAlerts", "table": "cust_national_id_alerts"},
    {"source": "cust_ONB_Payroll_Form", "table": "cust_onb_payroll_form"},
    {"source": "cust_Payroll_Forms", "table": "cust_payroll_forms"},
    {"source": "cust_Severance", "table": "cust_severance"},
    {"source": "cust_SeverancePaymentDetails", "table": "cust_severance_payment_details"},
    {"source": "cust_SubCategory", "table": "cust_sub_category"},
    {
        "source": "cust_costCenterSubCategoryMapping",
        "table": "cust_cost_center_sub_category_mapping",
    },
    # All remaining non-time entity sets from live SAP metadata.
    {"source": "Achievement", "table": "achievement", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "AchievementDevGoalDetail",
        "table": "achievement_dev_goal_detail",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "AchievementGoalDetail",
        "table": "achievement_goal_detail",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "Activity", "table": "activity", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "ActivityFeedback",
        "table": "activity_feedback",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "ActivityStatus", "table": "activity_status", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "Attachment", "table": "attachment", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "BadgeTemplates", "table": "badge_templates", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "Challenge", "table": "challenge", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "ChallengeInvitation",
        "table": "challenge_invitation",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "CompanyProvisioner",
        "table": "company_provisioner",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "ComplianceFormDataFieldValue",
        "table": "compliance_form_data_field_value",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "ContinuousPerformanceUserPermission",
        "table": "continuous_performance_user_permission",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "CustomNav", "table": "custom_nav", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "DGExpression", "table": "dg_expression", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "DGField", "table": "dg_field", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "DGFieldOperator",
        "table": "dg_field_operator",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "DGFieldValue", "table": "dg_field_value", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "DGFilter", "table": "dg_filter", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "DGPeoplePool", "table": "dg_people_pool", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "DRTMPurgeFreeze",
        "table": "drtm_purge_freeze",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "DevGoalAchievements",
        "table": "dev_goal_achievements",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "DevGoalAchievementsList",
        "table": "dev_goal_achievements_list",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "DevGoalDetail", "table": "dev_goal_detail", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "DynamicGroup", "table": "dynamic_group", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "EMEvent", "table": "em_event", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "EMEventAttribute",
        "table": "em_event_attribute",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "EMEventPayload", "table": "em_event_payload", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "EmpCompensationCalculated",
        "table": "emp_compensation_calculated",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "EmpCompensationGroupSumCalculated",
        "table": "emp_compensation_group_sum_calculated",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "ExternalLearner",
        "table": "external_learner",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "ExternalLearnerAddressInfo",
        "table": "external_learner_address_info",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "ExternalLearnerEmailInfo",
        "table": "external_learner_email_info",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "ExternalLearnerPersonalInfo",
        "table": "external_learner_personal_info",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "ExternalLearnerPhoneInfo",
        "table": "external_learner_phone_info",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "FOWfConfig", "table": "fo_wf_config", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "FOWfConfigStepApprover",
        "table": "fo_wf_config_step_approver",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "FeedbackFlag", "table": "feedback_flag", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "FoTranslation", "table": "fo_translation", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "Form360Participant",
        "table": "form360_participant",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "Form360ParticipantCategory",
        "table": "form360_participant_category",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "Form360ParticipantColumn",
        "table": "form360_participant_column",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "Form360ParticipantConfig",
        "table": "form360_participant_config",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "Form360ParticipantDetail",
        "table": "form360_participant_detail",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "Form360ParticipantSection",
        "table": "form360_participant_section",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "Form360Rater", "table": "form360_rater", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "Form360RaterSection",
        "table": "form360_rater_section",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "Form360ReviewContentDetail",
        "table": "form360_review_content_detail",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "Form360SummaryViewCategory",
        "table": "form360_summary_view_category",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "Form360SummaryViewRater",
        "table": "form360_summary_view_rater",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "Form360SummaryViewSection",
        "table": "form360_summary_view_section",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "FormCompetency", "table": "form_competency", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "FormCompetencySection",
        "table": "form_competency_section",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "FormCustomElement",
        "table": "form_custom_element",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "FormCustomElementListValue",
        "table": "form_custom_element_list_value",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "FormCustomSection",
        "table": "form_custom_section",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "FormItemConfiguration",
        "table": "form_item_configuration",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "FormJobDescSection",
        "table": "form_job_desc_section",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "FormJobRole", "table": "form_job_role", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "FormPMReviewContentDetail",
        "table": "form_pm_review_content_detail",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "FormRaterListSection",
        "table": "form_rater_list_section",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "FormReviewInfoSection",
        "table": "form_review_info_section",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "FormReviewerInfoSection",
        "table": "form_reviewer_info_section",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "FormSectionConfiguration",
        "table": "form_section_configuration",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "FormSignatureSection",
        "table": "form_signature_section",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "GoalAchievements",
        "table": "goal_achievements",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "GoalAchievementsList",
        "table": "goal_achievements_list",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "GoalDetail", "table": "goal_detail", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "GoalPermission_1",
        "table": "goal_permission_1",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "GoalPermission_10",
        "table": "goal_permission_10",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "GoalPermission_1000",
        "table": "goal_permission_1000",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "GoalPermission_11",
        "table": "goal_permission_11",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "GoalPermission_12",
        "table": "goal_permission_12",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "GoalPermission_13",
        "table": "goal_permission_13",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "GoalPermission_2",
        "table": "goal_permission_2",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "GoalPermission_3",
        "table": "goal_permission_3",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "GoalPermission_4",
        "table": "goal_permission_4",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "GoalPermission_5",
        "table": "goal_permission_5",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "GoalPermission_6",
        "table": "goal_permission_6",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "GoalPermission_7",
        "table": "goal_permission_7",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "GoalPermission_8",
        "table": "goal_permission_8",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "GoalPermission_9",
        "table": "goal_permission_9",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "GoalPlanState", "table": "goal_plan_state", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "GoalWeight", "table": "goal_weight", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "Goal_1000", "table": "goal_1000", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "Goal_3", "table": "goal_3", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "InitiativeAlignmentBean",
        "table": "initiative_alignment_bean",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "JobApplicationOnboardingData",
        "table": "job_application_onboarding_data",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "JobApplicationOnboardingStatus",
        "table": "job_application_onboarding_status",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "LocalizedData", "table": "localized_data", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "MDFBlockConfig", "table": "mdf_block_config", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "MDFEnumValue", "table": "mdf_enum_value", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "MDFLocalizedValue",
        "table": "mdf_localized_value",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "MDFTenantPreferredTimeZone",
        "table": "mdf_tenant_preferred_time_zone",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "ONB2ActivityNudgeDetails",
        "table": "onb2_activity_nudge_details",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "PPXOIDCConfig", "table": "ppxoidc_config", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "PersonKey", "table": "person_key", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "Picklist", "table": "picklist", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "PicklistLabel", "table": "picklist_label", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "PicklistOption", "table": "picklist_option", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "RBPBasicPermission",
        "table": "rbp_basic_permission",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "RBPRole", "table": "rbp_role", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "RBPRule", "table": "rbp_rule", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "SAPSystemConfiguration",
        "table": "sap_system_configuration",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "SuccessStoreContent",
        "table": "success_store_content",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "SuccessStoreContentBlob",
        "table": "success_store_content_blob",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TRBizxSuiteAnonymizationConfig",
        "table": "tr_bizx_suite_anonymization_config",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TRBizxSuiteAnonymizationFieldConfig",
        "table": "tr_bizx_suite_anonymization_field_config",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TRBizxSuiteExecutionParamValueSource",
        "table": "tr_bizx_suite_execution_param_value_source",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TRBizxSuiteExecutionParamsSource",
        "table": "tr_bizx_suite_execution_params_source",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TRBizxSuiteExecutionSource",
        "table": "tr_bizx_suite_execution_source",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TRBizxSuiteExecutionTarget",
        "table": "tr_bizx_suite_execution_target",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TRBizxSuiteLifeCycleStageEventForServiceErrorSource",
        "table": "tr_bizx_suite_life_cycle_stage_event_for_service_error_source",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TRBizxSuiteLifeCycleStageEventForServiceSource",
        "table": "tr_bizx_suite_life_cycle_stage_event_for_service_source",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TRBizxSuiteLifeCycleStageEventForServiceWarningSource",
        "table": "tr_bizx_suite_life_cycle_stage_event_for_service_warning_source",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TRBizxSuiteLifeCycleStageEventForServiceWarningSourceArguments",
        "table": "tr_bizx_suite_life_cycle_stage_event_for_service_warning_source_arguments",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TRBizxSuiteStageExecutionSource",
        "table": "tr_bizx_suite_stage_execution_source",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TRBizxSuiteStageExecutionSourceError",
        "table": "tr_bizx_suite_stage_execution_source_error",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TRBizxSuiteStageExecutionSourceWarning",
        "table": "tr_bizx_suite_stage_execution_source_warning",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TRBizxSuiteStageExecutionSourceWarningsArgument",
        "table": "tr_bizx_suite_stage_execution_source_warnings_argument",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TRBizxSuiteStageExecutionTarget",
        "table": "tr_bizx_suite_stage_execution_target",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "ThemeConfig", "table": "theme_config", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "ThemeInfo", "table": "theme_info", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "ThemeTemplate", "table": "theme_template", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "Todo", "table": "todo", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "UserPermissions",
        "table": "user_permissions",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "UserRewardInfo", "table": "user_reward_info", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "WfRequest", "table": "wf_request", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "WfRequestComments",
        "table": "wf_request_comments",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "WfRequestParticipator",
        "table": "wf_request_participator",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "WfRequestStep", "table": "wf_request_step", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "WfRequestUIData",
        "table": "wf_request_ui_data",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "WorkflowAllowedActionList",
        "table": "workflow_allowed_action_list",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "cust_CSFJobAtt", "table": "cust_csf_job_att", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "cust_TR_TotalRewards",
        "table": "cust_tr_total_rewards",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    # Remaining metadata entity sets. Time tracking and time accounts were previously
    # deferred for sync duration; they are now in scope.
    #
    # The highest-volume members here (EmployeeTime, EmployeeTimeSheetEntry,
    # EmployeeTimeValuationResult, TimeAccountDetail, EmployeeTimeSheet) all expose
    # the standard `lastModifiedDateTime`, so only the first sync pays full cost;
    # later runs are incremental.
    {
        "source": "AccrualCalculationBase",
        "table": "accrual_calculation_base",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "EmpTimeAccountBalance",
        "table": "emp_time_account_balance",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "EmployeeTime", "table": "employee_time", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "EmployeeTimeCalendar",
        "table": "employee_time_calendar",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "EmployeeTimeSheet",
        "table": "employee_time_sheet",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "EmployeeTimeSheetEntry",
        "table": "employee_time_sheet_entry",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "EmployeeTimeValuationResult",
        "table": "employee_time_valuation_result",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "PeriodicTimeAccountUpdateProfile",
        "table": "periodic_time_account_update_profile",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "RecalculationBasedField",
        "table": "recalculation_based_field",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "TimeAccount", "table": "time_account", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "TimeAccountDetail",
        "table": "time_account_detail",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TimeAccountPayout",
        "table": "time_account_payout",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TimeAccountPayoutProfile",
        "table": "time_account_payout_profile",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TimeAccountPostingRule",
        "table": "time_account_posting_rule",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TimeAccountPurchaseProfile",
        "table": "time_account_purchase_profile",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TimeAccountPurchaseProfilePayComponentAssignment",
        "table": "time_account_purchase_profile_pay_component_assignment",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TimeAccountSnapshot",
        "table": "time_account_snapshot",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TimeAccountSummary",
        "table": "time_account_summary",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TimeAccountType",
        "table": "time_account_type",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "TimeAccountTypeAUS",
        "table": "time_account_type_aus",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    # Calibration.
    {
        "source": "CalibrationSession",
        "table": "calibration_session",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "CalibrationSessionParticipantsInfo",
        "table": "calibration_session_participants_info",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "CalibrationSessionReviewer",
        "table": "calibration_session_reviewer",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "CalibrationSessionSubject",
        "table": "calibration_session_subject",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "CalibrationSubjectComment",
        "table": "calibration_subject_comment",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "CalibrationSubjectRank",
        "table": "calibration_subject_rank",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "CalibrationTemplate",
        "table": "calibration_template",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    # Recruiting and onboarding; most are gated on Admin Center export switches.
    {
        "source": "CandidateComments",
        "table": "candidate_comments",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "JobApplicationAssessmentOrder",
        "table": "job_application_assessment_order",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "JobApplicationAssessmentReport",
        "table": "job_application_assessment_report",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "JobApplicationBackgroundCheckRequest",
        "table": "job_application_background_check_request",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "JobApplicationBackgroundCheckResult",
        "table": "job_application_background_check_result",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "JobApplicationStatusAuditTrail",
        "table": "job_application_status_audit_trail",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "JobApplicationStatusLabel",
        "table": "job_application_status_label",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "JobReqQuestion", "table": "job_req_question", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "JobReqScreeningQuestionChoice",
        "table": "job_req_screening_question_choice",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "JobRequisitionAssessment",
        "table": "job_requisition_assessment",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "JobRequisitionLocale",
        "table": "job_requisition_locale",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "JobRequisitionLocaleFieldControls",
        "table": "job_requisition_locale_field_controls",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "RcmCompetency", "table": "rcm_competency", "page_size": LARGE_ENTITY_PAGE_SIZE},
    # Succession and talent.
    {
        "source": "NominationTarget",
        "table": "nomination_target",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "NomineeHistory", "table": "nominee_history", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "Successor", "table": "successor", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "TalentGraphicOption",
        "table": "talent_graphic_option",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    # TalentRatings has no timestamp property at all (14 fields, none date-like), so
    # it cannot sync incrementally and reloads all ~724K rows every run.
    {"source": "TalentRatings", "table": "talent_ratings", "page_size": LARGE_ENTITY_PAGE_SIZE},
    # Remaining singletons.
    {
        "source": "CurrencyConversion",
        "table": "currency_conversion",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {"source": "Entity", "table": "entity", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "LegacyPositionEntity",
        "table": "legacy_position_entity",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "MentoringProgramParticipantInfo",
        "table": "mentoring_program_participant_info",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    {
        "source": "cust_JobHistory",
        "table": "cust_job_history",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
    # SAP operation-response types. `$top=1` returns
    # `COE_UNSUPPORTED_FEATURE: Unsupported feature: queryable`, so these can never
    # return rows. Declared only so the connector covers all metadata entity sets;
    # they are expected permanent members of `connector_sync_issues`.
    {"source": "InlineResult", "table": "inline_result", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "InnerMessage", "table": "inner_message", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "MessageDetail", "table": "message_detail", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "UpsertResult", "table": "upsert_result", "page_size": LARGE_ENTITY_PAGE_SIZE},
    # Every GoalComment_<templateId> endpoint returns the same tenant-wide comment set
    # (verified identical across multiple endpoints). They are declared for complete
    # metadata entity coverage; `goal_comment` above remains the copy to query.
    {"source": "GoalComment_2", "table": "goal_comment_2", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "GoalComment_3", "table": "goal_comment_3", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "GoalComment_4", "table": "goal_comment_4", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "GoalComment_5", "table": "goal_comment_5", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "GoalComment_6", "table": "goal_comment_6", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "GoalComment_7", "table": "goal_comment_7", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "GoalComment_8", "table": "goal_comment_8", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "GoalComment_9", "table": "goal_comment_9", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "GoalComment_10", "table": "goal_comment_10", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "GoalComment_11", "table": "goal_comment_11", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "GoalComment_12", "table": "goal_comment_12", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {"source": "GoalComment_13", "table": "goal_comment_13", "page_size": LARGE_ENTITY_PAGE_SIZE},
    {
        "source": "GoalComment_1000",
        "table": "goal_comment_1000",
        "page_size": LARGE_ENTITY_PAGE_SIZE,
    },
]

FORM_ACCESS_DENIED_MARKER = "COE0018"
FORM_SERVER_BUG_MARKER = "ServerErrorException"
# Expanding this navigation makes SAP throw for many forms; see FormExpansionUnsupportedError.
FORM_FRAGILE_EXPANSION_SEGMENT = "metricLookupTables"
# The entities reached only through that navigation, and so incomplete when it is dropped.
FORM_FRAGILE_ENTITIES = (
    "FormObjectiveDetails",
    "FormObjectiveOtherDetailsItem",
    "FormObjectiveOtherDetailsItemCol",
    "FormObjectiveOtherDetailsItemValueCell",
)
# Off since 2026-10-02: SAP failed 1,904 batched pages on this navigation, yet every
# form succeeded individually and returned no rows. Requesting it only cost ~19k
# extra requests per sync. Set True to resume syncing the entities above.
FORM_REQUEST_FRAGILE_EXPANSIONS = False

# Incremental form loading. Each sync re-fetches only forms whose FormHeader or
# FormContent date moved since the last successful form phase (minus an overlap for
# SAP save lag), plus forms that could not be retrieved last time. A full pass over
# every form runs when the last one is older than the interval, or on demand via
# the `force_full_form_pass` configuration value. Neither mode truncates: removed
# child rows are identified by their FORM_FETCHED_AT_COLUMN stamp instead.
FORM_STATE_CURSOR_KEY = "form_hierarchy_v1_phase_started_at"
FORM_STATE_LAST_FULL_KEY = "form_hierarchy_v1_last_full_pass_started_at"
FORM_STATE_RETRY_KEY = "form_hierarchy_v1_retry_form_ids"
FORM_INCREMENTAL_OVERLAP_SECONDS = 2 * 60 * 60
FORM_FULL_PASS_INTERVAL_DAYS = 7
FORM_RETRY_ID_LIMIT = 5000
FORM_ID_LOOKUP_CHUNK = 500
FORM_CHANGE_PROBE_PAGE_SIZE = 1000
FORM_FETCHED_AT_COLUMN = "form_fetched_at"
FORM_FETCHED_ID_COLUMN = "fetched_form_data_id"
FORM_FETCH_LOG_TABLE = "form_fetch_log"
FORM_SYNC_RUNS_TABLE = "form_sync_runs"

__all__ = [name for name in dir() if not name.startswith("_")]
