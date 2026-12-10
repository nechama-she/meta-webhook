"""Pipeline: new_lead - actions to run when a fresh lead arrives."""

from pipeline.branch import Branch
from pipeline.actions.check_pickup_zip import check_pickup_zip
from pipeline.actions.date_parser import format_move_date
from pipeline.actions.log_to_borat_sheet import log_to_borat_sheet
from pipeline.actions.send_to_granot import send_to_granot
from pipeline.actions.send_to_moving_crm import send_to_moving_crm
from pipeline.actions.smartmoving import send_to_smartmoving, send_to_smartmoving_by_branch

# Gorilla Haulers - no longer sent to SmartMoving (still goes to our CRM)
_GORILLA_PAGE_ID = "101598038182773"

# Default field remapping applied to all companies.
# Standard field names: full_name, phone_number, email, ozip, dzip, move_date, move_size
_DEFAULT_FIELD_MAP: dict[str, str] = {
    "phone": "phone_number",
    "name": "full_name",
    "pickup_zip": "ozip",
    "delivery_zip": "dzip",
    "when_is_the_move?": "move_date",
    "when_is_the_move": "move_date",
    "move_size": "move_size",
}

# Per-page overrides: {page_id: {facebook_field_name: standard_field_name}}
# TODO: move this to DB
_PAGE_FIELD_MAP: dict[str, dict[str, str]] = {
    "517722408094755": {  # Wilson Bros Van Lines
        "FULL_NAME": "full_name",
        "EMAIL": "email",
        "PHONE": "phone_number",
        "Pickup Zip": "ozip",
        "Delivery Zip": "dzip",
    },
}


def _remap_fields(data: dict) -> dict:
    """Rename Facebook field names to standard field names (default + per-page overrides)."""
    page_id = str(data.get("page_id") or "")
    mapping = {**_DEFAULT_FIELD_MAP, **_PAGE_FIELD_MAP.get(page_id, {})}
    for fb_field, standard_field in mapping.items():
        if fb_field in data and standard_field not in data:
            data[standard_field] = data[fb_field]
            print(f"Field remap [{page_id}]: {fb_field!r} → {standard_field!r}")
    return data


# Fields that should NOT have underscores replaced
_SKIP_NORMALIZE = frozenset({
    "leadgen_id", "page_id", "form_id", "email", "source",
    "phone_number", "inbox_url", "created_time",
    "campaign", "adset", "ad",
})


def _normalize_facebook_fields(data: dict) -> dict:
    """Replace underscores with spaces in Facebook form text values."""
    for key, val in data.items():
        if key in _SKIP_NORMALIZE or not isinstance(val, str):
            continue
        if "_" in val:
            data[key] = val.replace("_", " ").title()
    return data


def _scope_in_service_area(data: dict) -> dict:
    """Apply in_service_area check only to Gorilla Haulers (primary company)."""
    data["in_service_area"] = True
    return data
    


# Per-page campaign routing: {page_id: {campaign name (lowercase): crm}}.
# Campaigns not listed here fall through to the company's default CRM.
_CAMPAIGN_CRM: dict[str, dict[str, str]] = {
    "1194752063710686": {  # Top Tier (TTVL)
        "ttvl campaign - south east": "granot",
    },
}


def _campaign_crm(data: dict) -> str:
    """Return the CRM forced by the lead's campaign, or '' for the company default."""
    page_id = str(data.get("page_id") or "")
    campaign = " ".join(str(data.get("campaign") or "").lower().split())
    return _CAMPAIGN_CRM.get(page_id, {}).get(campaign, "")


def _send_to_crm_by_company(data: dict) -> dict:
    """Route to SmartMoving or Granot by campaign, else by company configuration."""
    if _campaign_crm(data) == "granot":
        print(f"CRM routing: campaign {data.get('campaign')!r} → Granot for company={data.get('company_name')}")
        return send_to_granot(data)
    if str(data.get("page_id") or "") == _GORILLA_PAGE_ID:
        print("CRM routing: Gorilla Haulers no longer sends to SmartMoving, skipping")
        return data
    if data.get("smartmoving_branch_id"):
        return send_to_smartmoving_by_branch(data)
    if data.get("granot_api_id") and data.get("granot_mover_ref"):
        return send_to_granot(data)
    print(f"CRM routing: no SmartMoving branch or Granot credentials for company={data.get('company_name')}, skipping")
    return data


ACTIONS = [
    _remap_fields,
    _scope_in_service_area,
    format_move_date,
    _normalize_facebook_fields,
    Branch(
        "in_service_area",
        if_true=[
            _send_to_crm_by_company,
            send_to_moving_crm,
        ],
        if_false=[
            send_to_granot,
            log_to_borat_sheet,
            send_to_smartmoving,
            send_to_moving_crm,
        ],
    ),
]
