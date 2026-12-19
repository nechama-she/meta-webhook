"""Moving CRM admin API client: authentication and company lookup."""

import json
import os
import boto3
from datetime import datetime, timedelta

from http_client import request
from db import cache_get, cache_set

_BASE_URL = os.environ.get("MOVING_CRM_API_BASE_URL", "")
_ADMIN_EMAIL = os.environ.get("MOVING_CRM_ADMIN_EMAIL", "admin@gorillamove.com")
_ADMIN_PASSWORD_PARAM = os.environ.get(
    "MOVING_CRM_ADMIN_PASSWORD_PARAM",
    "/meta-webhook/MOVINGCRM_ADMIN_PASSWORD",
)
_AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
_API_SECRET = os.environ.get("MOVING_CRM_API_SECRET", "")
_COMPANIES_CACHE_KEY = "moving_crm_companies_cache"

_admin_password_cache: str | None = None
_admin_token_cache: str | None = None


def _get_admin_password() -> str | None:
    global _admin_password_cache
    if _admin_password_cache:
        print("Moving CRM auth: using cached admin password")
        return _admin_password_cache

    try:
        print(f"Moving CRM auth: reading SSM param {_ADMIN_PASSWORD_PARAM} in region {_AWS_REGION}")
        ssm = boto3.client("ssm", region_name=_AWS_REGION)
        resp = ssm.get_parameter(Name=_ADMIN_PASSWORD_PARAM, WithDecryption=True)
        password = (resp.get("Parameter") or {}).get("Value")
        if password:
            _admin_password_cache = password
            print(f"Moving CRM auth: loaded admin password from SSM (length={len(password)})")
            return password
    except Exception as exc:
        print(f"Moving CRM auth: failed to read SSM param {_ADMIN_PASSWORD_PARAM}: {repr(exc)}")
    return None


def _extract_token(payload: dict | None) -> str | None:
    if not isinstance(payload, dict):
        return None
    direct = payload.get("token")
    if isinstance(direct, str) and direct:
        return direct
    data = payload.get("data")
    if isinstance(data, dict):
        nested = data.get("token")
        if isinstance(nested, str) and nested:
            return nested
    return None


def _get_cached_companies() -> list[dict] | None:
    """Get cached companies from DynamoDB if not expired (< 24 hours old)."""
    try:
        raw = cache_get(_COMPANIES_CACHE_KEY)
        item = json.loads(raw) if raw else None
        if not item:
            return None
        
        cached_time = item.get("cached_at")
        companies = item.get("companies")
        
        if not cached_time or not companies:
            return None
        
        # Check if cache is still valid (< 24 hours)
        try:
            cached_dt = datetime.fromisoformat(cached_time)
            if datetime.utcnow() - cached_dt < timedelta(days=1):
                print(f"Moving CRM companies: cache hit (age={datetime.utcnow() - cached_dt})")
                return companies
        except (ValueError, TypeError):
            pass
        
        return None
    except Exception as exc:
        print(f"Moving CRM companies cache get error: {repr(exc)}")
        return None


def _cache_companies(companies: list[dict]) -> None:
    """Cache companies list in DynamoDB."""
    try:
        cache_set(
            _COMPANIES_CACHE_KEY,
            json.dumps(
                {
                    "companies": companies,
                    "cached_at": datetime.utcnow().isoformat(),
                }
            ),
        )
        print(f"Moving CRM companies: cached {len(companies)} companies")
    except Exception as exc:
        print(f"Moving CRM companies cache set error: {repr(exc)}")


def _login(request_logs: list[dict] | None = None) -> str | None:
    global _admin_token_cache

    if not _BASE_URL:
        print("Moving CRM auth: MOVING_CRM_API_BASE_URL is not configured")
        return None

    print(
        "Moving CRM auth: attempting login "
        f"base_url={_BASE_URL} email={_ADMIN_EMAIL} password_param={_ADMIN_PASSWORD_PARAM}"
    )

    password = _get_admin_password()
    if not password:
        return None

    url = f"{_BASE_URL.rstrip('/')}/api/auth/login"
    body = json.dumps({"email": _ADMIN_EMAIL, "password": password}).encode("utf-8")
    
    payload = request(
        url,
        method="POST",
        body=body,
        headers={"Content-Type": "application/json"},
        timeout=10,
        request_logs=request_logs,
    )
    
    if not isinstance(payload, dict):
        print(f"Moving CRM auth: unexpected response type: {type(payload)}")
        return None
    
    token = _extract_token(payload)
    if token:
        _admin_token_cache = token
        print("Moving CRM auth: login successful")
        return token
    
    print(f"Moving CRM auth: login response missing token: {payload}")
    return None


def get_company(page_id: str) -> dict | None:
    """Return a single company by facebook_page_id, using the cached companies list."""
    if not page_id:
        return None
    companies = get_companies()
    for company in companies:
        if company.get("facebook_page_id") == str(page_id):
            return company
    print(f"Moving CRM companies: no company found for page_id={page_id!r}")
    return None


def get_companies(request_logs: list[dict] | None = None) -> list[dict]:
    """Return all companies from the Moving CRM API (cached for 24 hours)."""
    global _admin_token_cache

    # Check cache first
    cached = _get_cached_companies()
    if cached is not None:
        return cached

    if not _BASE_URL:
        print("Moving CRM companies: MOVING_CRM_API_BASE_URL is not configured")
        return []

    token = _admin_token_cache or _login(request_logs=request_logs)
    if not token:
        return []

    url = f"{_BASE_URL.rstrip('/')}/api/companies"
    
    payload = request(
        url,
        method="GET",
        headers={"Authorization": f"Bearer {token}"},
        timeout=10,
        request_logs=request_logs,
    )
    
    if payload is None:
        # Try refreshing token once on error
        print("Moving CRM companies: request failed, refreshing token")
        _admin_token_cache = None
        refreshed = _login(request_logs=request_logs)
        if not refreshed:
            return []
        payload = request(
            url,
            method="GET",
            headers={"Authorization": f"Bearer {refreshed}"},
            timeout=10,
            request_logs=request_logs,
        )
    
    if not isinstance(payload, (dict, list)):
        print(f"Moving CRM companies: unexpected response type: {type(payload)}")
        return []
    
    # Handle API response that may have data wrapped
    data = payload.get("data") if isinstance(payload, dict) and "data" in payload else payload
    if not isinstance(data, list):
        print(f"Moving CRM companies: data is not list: {type(data)}")
        return []
    
    # Cache the result
    _cache_companies(data)
    
    return data


def get_users() -> list[dict] | None:
    """Return Moving CRM users for SmartMoving representative ID mapping."""
    global _admin_token_cache

    if not _BASE_URL:
        print("Moving CRM users: MOVING_CRM_API_BASE_URL is not configured")
        return None

    token = _admin_token_cache or _login()
    if not token:
        return None

    url = f"{_BASE_URL.rstrip('/')}/api/users"
    payload = request(
        url,
        method="GET",
        headers={"Authorization": f"Bearer {token}"},
        timeout=10,
    )
    if payload is None:
        _admin_token_cache = None
        refreshed = _login()
        if not refreshed:
            return None
        payload = request(
            url,
            method="GET",
            headers={"Authorization": f"Bearer {refreshed}"},
            timeout=10,
        )

    data = payload.get("data") if isinstance(payload, dict) and "data" in payload else payload
    if not isinstance(data, list):
        print(f"Moving CRM users: data is not list: {type(data)}")
        return None
    return data


def lead_exists_by_leadgen_id(leadgen_id: str) -> bool:
    """Return True if a lead with this leadgen_id exists in Moving CRM."""
    global _admin_token_cache

    if not _BASE_URL or not leadgen_id:
        return False

    token = _admin_token_cache or _login()
    if not token:
        return False

    url = f"{_BASE_URL.rstrip('/')}/api/leads/by-leadgen/{leadgen_id}"
    try:
        payload = request(
            url,
            method="GET",
            headers={"Authorization": f"Bearer {token}"},
            timeout=10,
        )
        if payload is None:
            _admin_token_cache = None
            refreshed = _login()
            if not refreshed:
                return False
            payload = request(
                url,
                method="GET",
                headers={"Authorization": f"Bearer {refreshed}"},
                timeout=10,
            )
        return payload is not None
    except Exception as exc:
        print(f"Moving CRM lead_exists_by_leadgen_id error: {repr(exc)}")
        return False


def patch_lead(
    lead_id: str,
    payload: dict,
    request_logs: list[dict] | None = None,
) -> bool:
    """Patch a lead by CRM lead id. Returns True on success."""
    global _admin_token_cache

    if not _BASE_URL or not lead_id:
        return False

    token = _admin_token_cache or _login(request_logs=request_logs)
    if not token:
        return False

    url = f"{_BASE_URL.rstrip('/')}/api/leads/{lead_id}"
    body = json.dumps(payload).encode("utf-8")

    resp = request(
        url,
        method="PATCH",
        body=body,
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {token}",
        },
        timeout=20,
        request_logs=request_logs,
    )
    if resp is not None:
        return True

    # Refresh token and retry once.
    _admin_token_cache = None
    refreshed = _login(request_logs=request_logs)
    if not refreshed:
        return False

    body = json.dumps(payload).encode("utf-8")
    resp = request(
        url,
        method="PATCH",
        body=body,
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {refreshed}",
        },
        timeout=20,
        request_logs=request_logs,
    )
    return resp is not None


def delete_lead_by_smartmoving(smartmoving_id: str) -> bool:
    """Delete a lead by SmartMoving id. Returns True on success."""
    global _admin_token_cache

    if not _BASE_URL or not smartmoving_id:
        return False

    token = _admin_token_cache or _login()
    if not token:
        return False

    url = f"{_BASE_URL.rstrip('/')}/api/leads/by-smartmoving/{smartmoving_id}"
    resp = request(
        url,
        method="DELETE",
        headers={"Authorization": f"Bearer {token}"},
        timeout=20,
    )
    if resp is not None:
        return True

    # Refresh token and retry once.
    _admin_token_cache = None
    refreshed = _login()
    if not refreshed:
        return False

    resp = request(
        url,
        method="DELETE",
        headers={"Authorization": f"Bearer {refreshed}"},
        timeout=20,
    )
    return resp is not None


def sync_smartmoving_documents(smartmoving_id: str) -> bool:
    """Trigger Moving CRM to sync SmartMoving documents for a lead."""
    global _admin_token_cache

    if not _BASE_URL or not smartmoving_id:
        return False

    token = _admin_token_cache or _login()
    if not token:
        return False

    url = (
        f"{_BASE_URL.rstrip('/')}/api/leads/by-smartmoving/"
        f"{smartmoving_id}/sync-smartmoving-documents"
    )
    resp = request(
        url,
        method="POST",
        headers={"Authorization": f"Bearer {token}"},
        timeout=20,
    )
    if resp is not None:
        return True

    # Refresh token and retry once.
    _admin_token_cache = None
    refreshed = _login()
    if not refreshed:
        return False

    resp = request(
        url,
        method="POST",
        headers={"Authorization": f"Bearer {refreshed}"},
        timeout=20,
    )
    return resp is not None


def post_chat_reply(payload: dict) -> dict | None:
    """The chat's reply to a customer's Messenger or Instagram message, handed to the CRM (POST
    /api/meta/messenger/chat-reply): the CRM sends it when every chat switch is on and saves it with whether it was
    sent. Returns the CRM's answer ({status, message_id, reason}), or None when the CRM could not be reached. Asking
    again is safe: the CRM answers each customer message once."""
    global _admin_token_cache

    if not _BASE_URL:
        return None
    url = f"{_BASE_URL.rstrip('/')}/api/meta/messenger/chat-reply"
    body = json.dumps(payload).encode("utf-8")
    for attempt in range(2):
        token = (_admin_token_cache if attempt == 0 else None) or _login()
        if not token:
            return None
        resp = request(url, method="POST", body=body, timeout=25,
                       headers={"Content-Type": "application/json", "Authorization": f"Bearer {token}"})
        if isinstance(resp, dict):
            return resp
        _admin_token_cache = None  # Expired, maybe: sign in again and ask once more.
    return None
