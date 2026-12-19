# Databricks notebook source
# ═══════════════════════════════════════════════════════
# MODULE — Oracle Integration Cloud API
# Retrieves PO/SO (OC/OS) details from Fabrikam Oracle.
# Does not modify the external API; adds a local defensive wrapper.
# ═══════════════════════════════════════════════════════

import time
from datetime import datetime, timezone, timedelta
import httpx

# ── OAuth2 credentials ──
ORACLE_CLIENT_ID     = "<ORACLE_CLIENT_ID>"
ORACLE_CLIENT_SECRET = "<REPLACE_SECRET>"
ORACLE_TOKEN_URL     = "https://<idcs-tenant>.identity.oraclecloud.com/oauth2/v1/token"
ORACLE_SCOPE         = "https://<oic-resource-id>.integration.<region>.ocp.oraclecloud.com:443urn:opc:resource:consumer::all"

# ── PO (OC) endpoint ──
ORACLE_PO_URL = "https://<oic-instance>.integration.<region>.ocp.oraclecloud.com/ic/api/integration/v1/flows/rest/FABRIKAM_DATABR_EXTRAC_PO_DETAIL/1.0/extractPODetails"

_ORACLE_TOKEN_CACHE = {"token": None, "expires_at": None}


def _is_retryable_exception(exc: Exception) -> bool:
    msg = str(exc).lower()
    return any(x in msg for x in ["timeout", "connection", "502", "503", "504", "429", "temporarily", "unavailable"])


def _with_retry(fn, *, max_attempts=3, sleep_seconds=2.0):
    last_exc = None
    for attempt in range(1, max_attempts + 1):
        try:
            return fn()
        except Exception as exc:
            last_exc = exc
            if attempt >= max_attempts or not _is_retryable_exception(exc):
                raise
            wait_s = sleep_seconds * (2 ** (attempt - 1))
            print(f"  [ORACLE] Retry {attempt}/{max_attempts} in {wait_s:.1f}s: {exc}")
            time.sleep(wait_s)
    raise last_exc


def get_oracle_token() -> str:
    """Gets an Oracle OAuth2 token using client credentials, cached per run."""
    now = datetime.now(timezone.utc)
    cached_token = _ORACLE_TOKEN_CACHE.get("token")
    expires_at = _ORACLE_TOKEN_CACHE.get("expires_at")
    if cached_token and expires_at and now < expires_at:
        return cached_token

    def request_token():
        response = httpx.post(
            ORACLE_TOKEN_URL,
            data={
                "grant_type":    "client_credentials",
                "client_id":     ORACLE_CLIENT_ID,
                "client_secret": ORACLE_CLIENT_SECRET,
                "scope":         ORACLE_SCOPE,
            },
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=30
        )
        response.raise_for_status()
        return response.json()

    data = _with_retry(request_token, max_attempts=3)
    token = data["access_token"]
    expires_in = int(data.get("expires_in", 3300))
    _ORACLE_TOKEN_CACHE["token"] = token
    _ORACLE_TOKEN_CACHE["expires_at"] = now + timedelta(seconds=max(expires_in - 120, 60))
    return token


def get_po_details_safe(po_number: str = None) -> dict:
    """
    Local defensive wrapper so that a technical Oracle outage is not mistaken for 'PO not found'.

    Returns:
        {
          ok: bool,
          is_retryable: bool,
          error_type: str | None,
          error_message: str | None,
          data: dict | None
        }
    """
    try:
        token = get_oracle_token()
        params = {"poNumber": po_number} if po_number else {}

        def request_details():
            response = httpx.get(
                ORACLE_PO_URL,
                headers={"Authorization": f"Bearer {token}"},
                params=params,
                timeout=60
            )
            response.raise_for_status()
            return response.json()

        data = _with_retry(request_details, max_attempts=3)
        print("  [ORACLE] ✓ PO details retrieved")
        return {
            "ok": True,
            "is_retryable": False,
            "error_type": None,
            "error_message": None,
            "data": data,
        }

    except Exception as exc:
        retryable = _is_retryable_exception(exc)
        error_type = "transient_error" if retryable else "oracle_error"
        print(f"  [ORACLE] ✗ Failed ({error_type}): {exc}")
        return {
            "ok": False,
            "is_retryable": retryable,
            "error_type": error_type,
            "error_message": str(exc),
            "data": None,
        }


def get_po_details(po_number: str = None) -> dict:
    """Backward compatibility with previous code: returns data or {}."""
    result = get_po_details_safe(po_number)
    return result["data"] if result.get("ok") and result.get("data") else {}
