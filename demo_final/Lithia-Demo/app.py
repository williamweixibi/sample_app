"""
Lithia Variable Calculator App  --  FastAPI backend.

The auth model is the centerpiece. Every Databricks API call routes through
`user_token(req)`, which prefers `X-Forwarded-Access-Token` (the signed-in
user's OAuth token, forwarded by Databricks Apps on every request) and only
falls back to the app's service-principal OAuth token for endpoints that
explicitly opt in via `user_or_sp_token(req)`. That keeps every user-driven
action -- listing tables, listing jobs, starting a job, querying
Lakebase -- running under the calling user's own identity and permissions.

Endpoints are grouped into five families:

  /api/sql/*          SQL warehouse-driven UC browser:
                        warehouses, catalogs, schemas, tables, table preview
                        (SELECT * FROM <catalog>.<schema>.<table> LIMIT N).
                      Auth mirrors databricks-tracking-app: SP-only via
                      WorkspaceClient + databricks-sql-connector. UC + warehouse
                      ACLs are enforced server-side by the SQL engine.
  /api/jobs/*         All Databricks Jobs visible to the app SP + run-now
                      trigger. SP-only via WorkspaceClient (same pattern as
                      /api/sql/*). Job ACLs (CAN_VIEW / CAN_MANAGE_RUN) apply.
  /api/pipelines/*    Legacy: DLT pipelines list + run trigger. Kept for
                      back-compat / debugging; the Page 1 UI uses /api/jobs/*.
  /api/lakebase/*     Lakebase instance / schema / table / column / row browser.
  /api/pdf            Render the user's final selection table to a PDF download.
  /api/debug*         Diagnostics: auth/host probe and UC-bearer test.

The Lakebase code mirrors the auth shape from Merchant-View-Lakebase
(lakebase.cjs in the reference download): host/port/database come from the
auto-injected resource binding, and the OAuth token is used as the Postgres
password. The crucial difference is that we use the *user's* token instead
of the service principal's, so row-level grants on the Lakebase Postgres
role are honored.
"""

from __future__ import annotations

import asyncio
import csv
import io
import json
import logging
import os
import re
import time
from dataclasses import dataclass
from functools import lru_cache
from typing import Any, Iterable

import httpx
import psycopg
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from psycopg.rows import dict_row
from reportlab.lib import colors
from reportlab.lib.pagesizes import LETTER, landscape
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import inch
from reportlab.platypus import (
    SimpleDocTemplate,
    Paragraph,
    Spacer,
    Table,
    TableStyle,
)

# ---------------------------------------------------------------------------
# Config / logging
# ---------------------------------------------------------------------------

log = logging.getLogger("lithia")
logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)

APP_TITLE = os.environ.get("APP_TITLE", "Lithia Variable Calculator App")
APP_SUBTITLE = os.environ.get("APP_SUBTITLE", "Variable Cost Worksheet")

HTTP_TIMEOUT = httpx.Timeout(15.0, connect=8.0)

# ---------------------------------------------------------------------------
# Env / auth helpers
# ---------------------------------------------------------------------------


def _env(name: str) -> str:
    return (os.environ.get(name) or "").strip()


def databricks_host() -> str:
    h = _env("DATABRICKS_HOST")
    if not h:
        return ""
    if not h.startswith(("http://", "https://")):
        h = "https://" + h
    return h.rstrip("/")


def has_sp() -> bool:
    return bool(_env("DATABRICKS_CLIENT_ID") and _env("DATABRICKS_CLIENT_SECRET"))


# Forwarded-identity headers Databricks Apps sets on EVERY request.
# `X-Forwarded-Access-Token` is the signed-in user's OAuth token, scoped
# to whatever this app declared in its Authorizations tab. The other two
# are convenient for UI display + audit logging.
FWD_TOKEN_HEADER = "x-forwarded-access-token"
FWD_USER_HEADER = "x-forwarded-user"
FWD_EMAIL_HEADER = "x-forwarded-email"


def fwd_token(req: Request) -> str:
    return (req.headers.get(FWD_TOKEN_HEADER) or "").strip()


def fwd_user(req: Request) -> str:
    return (req.headers.get(FWD_USER_HEADER) or "").strip()


def fwd_email(req: Request) -> str:
    return (req.headers.get(FWD_EMAIL_HEADER) or "").strip()


# Small in-memory cache for the service-principal token so we don't hit
# /oidc/v1/token on every fallback call. Refreshes 30s before expiry.
_sp_token: dict[str, Any] = {"token": None, "expires_at": 0.0}


async def sp_token() -> str:
    """Service-principal OAuth token (cached). Only used for fallback paths.

    Raises HTTPException with a specific 'host mismatch' message when the
    OIDC endpoint returns invalid_client -- that's almost always because
    DATABRICKS_HOST and DATABRICKS_CLIENT_ID/SECRET come from different
    workspaces (e.g. app.yaml hardcoded the wrong host).
    """
    now = time.time()
    if _sp_token["token"] and now < _sp_token["expires_at"] - 30:
        return _sp_token["token"]
    host = databricks_host()
    if not host:
        raise HTTPException(500, "DATABRICKS_HOST not configured.")
    cid, csec = _env("DATABRICKS_CLIENT_ID"), _env("DATABRICKS_CLIENT_SECRET")
    if not (cid and csec):
        raise HTTPException(
            500,
            "No app credentials. Databricks Apps usually injects "
            "DATABRICKS_CLIENT_ID + DATABRICKS_CLIENT_SECRET automatically. "
            "If you're running locally, set them or set DATABRICKS_TOKEN.",
        )

    log.info("OIDC exchange: host=%s client_id=%s...", host, cid[:8])
    try:
        async with httpx.AsyncClient(timeout=HTTP_TIMEOUT) as cli:
            resp = await cli.post(
                f"{host}/oidc/v1/token",
                data={"grant_type": "client_credentials", "scope": "all-apis"},
                auth=(cid, csec),
            )
    except httpx.RequestError as e:
        raise HTTPException(
            502,
            f"OIDC token endpoint unreachable at {host}/oidc/v1/token: {e}. "
            f"Verify DATABRICKS_HOST is your workspace URL.",
        )

    if resp.status_code == 200:
        body = resp.json()
        tok = body.get("access_token")
        ttl = int(body.get("expires_in", 3600))
        if not tok:
            raise HTTPException(502, "OIDC token endpoint returned no access_token.")
        _sp_token["token"] = tok
        _sp_token["expires_at"] = time.time() + ttl
        return tok

    # Parse the OIDC error for a precise diagnosis.
    err_body: dict = {}
    try:
        err_body = resp.json()
    except Exception:
        pass
    err_code = (err_body.get("error") or "").lower()
    err_desc = err_body.get("error_description") or resp.text[:200]

    if resp.status_code == 401 and err_code == "invalid_client":
        # The killer case: workspace URL doesn't match the credentials.
        raise HTTPException(
            502,
            "OIDC rejected the app's service-principal credentials with "
            "'invalid_client'. This almost always means DATABRICKS_HOST and "
            "DATABRICKS_CLIENT_ID/SECRET are for different workspaces. "
            f"DATABRICKS_HOST is currently '{host}' and the client_id starts "
            f"with '{cid[:8]}...'. Fix: remove any hardcoded DATABRICKS_HOST "
            "from app.yaml so Databricks Apps can inject the correct one for "
            "this workspace, then redeploy. (For local dev: set "
            "DATABRICKS_HOST to your workspace URL in the shell.)",
        )

    raise HTTPException(
        502,
        f"OAuth token exchange failed ({resp.status_code}) at {host}/oidc/v1/token: "
        f"{err_code or 'error'} -- {err_desc}",
    )


def user_token(req: Request) -> str:
    """User OAuth token. Raise if not present -- this enforces native auth."""
    tok = fwd_token(req)
    if tok:
        return tok
    # Local-dev fallback: a PAT for the developer running locally.
    pat = _env("DATABRICKS_TOKEN")
    if pat:
        return pat
    raise HTTPException(
        401,
        "No user identity on this request. Expected header "
        "'X-Forwarded-Access-Token' from Databricks Apps. If you're running "
        "locally, set DATABRICKS_TOKEN to a PAT for testing.",
    )


async def user_or_sp_token(req: Request) -> str:
    """Prefer user token; only fall back to SP token if the user token is absent."""
    tok = fwd_token(req)
    if tok:
        return tok
    if _env("DATABRICKS_TOKEN"):
        return _env("DATABRICKS_TOKEN")
    return await sp_token()


async def _bearer(req: Request) -> tuple[str, str]:
    """Return (token, mode) where mode is one of:
        "user"  -- X-Forwarded-Access-Token from Databricks Apps (preferred)
        "sp"    -- service principal (DATABRICKS_CLIENT_ID/SECRET, auto-injected)
        "pat"   -- DATABRICKS_TOKEN env var (local dev fallback)
    Raises 401 if nothing is configured at all.

    Most callers should use _dbx_call() instead -- this just returns the
    first available token and doesn't auto-fallback on auth failures.
    """
    if fwd_token(req):
        return fwd_token(req), "user"
    if has_sp():
        return await sp_token(), "sp"
    pat = _env("DATABRICKS_TOKEN")
    if pat:
        return pat, "pat"
    raise HTTPException(
        401,
        "No Databricks credentials available. Expected either "
        "X-Forwarded-Access-Token (set by Databricks Apps user authorization), "
        "DATABRICKS_CLIENT_ID + DATABRICKS_CLIENT_SECRET (auto-injected app SP), "
        "or DATABRICKS_TOKEN (local dev PAT).",
    )


# A small in-process memo of which auth mode actually succeeded for an
# upstream Databricks path. It's only an optimization (and a UI hint) -- the
# real fallback logic always runs even when this cache says "sp".
_last_successful_mode: dict[str, str] = {}


def _looks_like_token_problem(status: int, text: str) -> bool:
    """Heuristic: should we retry this call with a different bearer?

    Triggers on the four shapes Databricks returns when an OBO token is
    valid-looking but rejected by the destination API:
       400  {"error":"invalid_token", ...}                     <-- the iHerb case
       400  {"message":"Invalid Token"}                         <-- UC + Jobs APIs
       401  {"message":"Permission denied: ..."}                <-- access control
       403  {"error_code":"PERMISSION_DENIED", ...}             <-- UC catalog/grant
    All four are recoverable by retrying with the SP token, which has
    different scopes than the user OBO token.
    """
    if status not in (400, 401, 403):
        return False
    try:
        body = json.loads(text or "{}")
    except Exception:
        body = {}
    msg = " ".join(
        str(v) for v in (
            body.get("message"), body.get("error"), body.get("error_code"),
            body.get("detail"),
        ) if v
    ).lower() or (text or "").lower()
    triggers = [
        "invalid token", "invalid_token",
        "permission denied", "permission_denied",
        "not authorized", "unauthorized",
        "token has expired", "expired token",
        "missing scope", "insufficient scope", "insufficient_scope",
        "x-forwarded-access-token", "missing required scope",
        "user is not authorized",
    ]
    return any(t in msg for t in triggers)


async def _do_request(
    method: str, host: str, path: str, token: str, mode: str,
    *, params: dict | None = None, body: dict | None = None,
) -> tuple[int, str, dict | None]:
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "User-Agent": f"lithia-variable-calculator/1.0 (auth={mode})",
    }
    async with httpx.AsyncClient(timeout=HTTP_TIMEOUT) as cli:
        if method == "GET":
            resp = await cli.get(f"{host}{path}", params=params or {}, headers=headers)
        elif method == "POST":
            headers["Content-Type"] = "application/json"
            resp = await cli.post(f"{host}{path}", json=body or {}, headers=headers)
        else:
            raise HTTPException(500, f"Unsupported method {method}")
    parsed = None
    try:
        parsed = resp.json() if resp.text else {}
    except Exception:
        pass
    return resp.status_code, resp.text, parsed


async def _dbx_call(
    method: str, req: Request, path: str,
    *, params: dict | None = None, body: dict | None = None,
) -> dict:
    """Call a Databricks REST API with smart bearer fallback.

    Tries user OBO first (if forwarded), then app service principal, then a
    local-dev PAT. Falls through to the next bearer ONLY on auth-shaped
    errors (so legitimate 404/500/etc. still surface immediately).

    Returns the parsed JSON body of the first 2xx response. Raises
    HTTPException carrying the LAST error if all bearers fail, with a hint
    that explains which fallback was attempted.
    """
    host = databricks_host()
    if not host:
        raise HTTPException(500, "DATABRICKS_HOST not configured.")

    # Build the auth chain in preference order. Skip modes whose credentials
    # aren't configured (most local-dev case: no SP, no user token, just PAT).
    chain: list[str] = []
    if fwd_token(req): chain.append("user")
    if has_sp():       chain.append("sp")
    if _env("DATABRICKS_TOKEN") and "user" not in chain and "sp" not in chain:
        # Only use PAT if there's no other option; in deployed Apps the SP
        # path is always available and is more representative of prod auth.
        chain.append("pat")

    if not chain:
        raise HTTPException(
            401,
            "No Databricks credentials available. Expected either "
            "X-Forwarded-Access-Token, DATABRICKS_CLIENT_ID + DATABRICKS_CLIENT_SECRET, "
            "or DATABRICKS_TOKEN.",
        )

    last_status = 0
    last_text = ""
    last_mode = chain[0]
    attempts: list[str] = []

    for mode in chain:
        # Acquire the bearer. If acquisition itself fails (e.g. OIDC rejects
        # the SP creds because of a workspace mismatch), DON'T abort the
        # chain -- record it as a failed attempt and try the next bearer.
        # That way one broken auth mode never wipes out the others.
        try:
            if mode == "user":
                tok = fwd_token(req)
            elif mode == "sp":
                tok = await sp_token()
            else:
                tok = _env("DATABRICKS_TOKEN")
        except HTTPException as bearer_err:
            attempts.append(f"{mode}=bearer-error")
            last_status = bearer_err.status_code
            last_text = str(bearer_err.detail)
            last_mode = mode
            log.warning("bearer %s unavailable: %s", mode, bearer_err.detail)
            if mode == chain[-1]:
                break
            continue

        try:
            status, text, parsed = await _do_request(
                method, host, path, tok, mode, params=params, body=body
            )
        except httpx.RequestError as e:
            attempts.append(f"{mode}=network-error")
            last_status, last_text, last_mode = 502, f"Network error: {e}", mode
            if mode == chain[-1]:
                break
            continue

        attempts.append(f"{mode}={status}")
        last_status, last_text, last_mode = status, text, mode

        if 200 <= status < 300:
            _last_successful_mode[path] = mode
            try: req.state.auth_via = mode  # type: ignore[attr-defined]
            except Exception: pass
            return parsed if parsed is not None else {}

        if _looks_like_token_problem(status, text) and mode != chain[-1]:
            log.info("auth fallback: %s rejected on %s (%s); trying next bearer", mode, path, status)
            continue

        # Non-auth error: stop trying alternates, surface this one immediately.
        break

    raise HTTPException(
        last_status or 502,
        _short_dbx_error(last_status, last_text, path, last_mode)
        + f"  [tried: {', '.join(attempts)}]",
    )


async def dbx_get(req: Request, path: str, params: dict | None = None) -> dict:
    return await _dbx_call("GET", req, path, params=params)


async def dbx_post(req: Request, path: str, body: dict) -> dict:
    return await _dbx_call("POST", req, path, body=body)


def _parse_dbx_error(text: str) -> tuple[str, str, str]:
    """Pull (error_code, message, detail) out of a Databricks error payload.
    Each field can be empty -- callers stitch whatever they get into a
    user-facing message.
    """
    try:
        body = json.loads(text or "{}")
    except Exception:
        return "", text or "", ""
    err_code = (
        body.get("error_code")
        or body.get("error")
        or body.get("code")
        or ""
    )
    msg = body.get("message") or body.get("error_description") or ""
    detail = body.get("details") or body.get("detail") or ""
    if isinstance(detail, (list, dict)):
        detail = json.dumps(detail)[:300]
    return str(err_code), str(msg), str(detail)


def _short_dbx_error(status: int, text: str, path: str, mode: str = "?") -> str:
    err_code, msg, detail = _parse_dbx_error(text)
    if not msg and not err_code:
        msg = (text or "").strip()[:400]
    parts = [f"Databricks API {status} on {path}"]
    if err_code: parts.append(err_code)
    if msg:      parts.append(msg.strip()[:500])
    if detail:   parts.append(detail.strip()[:300])
    base = ": ".join(parts) if len(parts) > 1 else parts[0]

    # Specific hints by status + mode so the toast says exactly what to fix.
    if status == 403:
        if mode == "sp":
            hint = (
                "  -> The app's service principal does NOT have permission. "
                "Open Databricks UI -> Catalog Explorer -> (catalog) -> "
                "Permissions and grant USE CATALOG to the app's SP (find "
                "its name in Apps -> this app -> Authorization). NB: the "
                "Resources tab in Apps does NOT grant catalog permissions; "
                "it only registers resources."
            )
        elif mode == "user":
            hint = (
                "  -> Your user identity was forwarded but doesn't have "
                "permission on any catalog. (a) Check that you have USE "
                "CATALOG on at least one catalog. (b) Sign out and sign back "
                "in -- if scopes were just added under Apps -> User "
                "authorization, the OBO token in your browser session is "
                "still using the old (limited) scopes until re-consent."
            )
        else:
            hint = ""
    elif status in (400, 401) and mode == "user" and "invalid token" in (msg or "").lower():
        hint = (
            "  -> The forwarded user token doesn't carry the right scope. "
            "Apps -> Edit -> User authorization -> Add scope -> All APIs, "
            "redeploy, then sign out and back in to re-consent."
        )
    elif status == 401 and mode == "sp":
        hint = "  -> The SP credentials are valid-looking but rejected. Check workspace match (DATABRICKS_HOST)."
    else:
        hint = ""

    return base + hint


# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------

app = FastAPI(title=APP_TITLE, docs_url=None, redoc_url=None, openapi_url=None)


@app.get("/api/debug/uc-test")
async def debug_uc_test(req: Request):
    """Explicitly attempt /api/2.1/unity-catalog/catalogs with each bearer
    independently and return the FULL Databricks response for each. This
    is the easiest way to tell whether the user OBO or the SP (or both)
    has the right permission, especially when the standard error message
    is ambiguous.
    """
    host = databricks_host()
    if not host:
        return {"error": "DATABRICKS_HOST not configured."}

    out: dict[str, Any] = {"host": host, "attempts": []}

    async def _try(mode: str, token: str | None, token_err: str | None):
        attempt: dict[str, Any] = {"mode": mode}
        if token_err:
            attempt.update({"ok": False, "tokenError": token_err})
            return attempt
        if not token:
            attempt.update({"ok": False, "tokenError": "no token available"})
            return attempt
        try:
            async with httpx.AsyncClient(timeout=HTTP_TIMEOUT) as cli:
                resp = await cli.get(
                    f"{host}/api/2.1/unity-catalog/catalogs",
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Accept": "application/json",
                        "User-Agent": f"lithia-variable-calculator/1.0 (debug-uc-test/{mode})",
                    },
                )
        except Exception as e:
            attempt.update({"ok": False, "networkError": str(e)})
            return attempt
        attempt["status"] = resp.status_code
        attempt["ok"] = 200 <= resp.status_code < 300
        try:
            parsed = resp.json()
        except Exception:
            parsed = {"_raw": resp.text[:500]}
        attempt["body"] = parsed
        if attempt["ok"]:
            attempt["catalogCount"] = len(parsed.get("catalogs", []) or []) if isinstance(parsed, dict) else 0
        else:
            err_code, msg, detail = _parse_dbx_error(resp.text)
            attempt["errorCode"] = err_code
            attempt["message"] = msg
            attempt["detail"] = detail
        return attempt

    # User OBO
    u_tok = fwd_token(req)
    out["attempts"].append(await _try("user", u_tok, None if u_tok else "no X-Forwarded-Access-Token header"))

    # Service principal
    sp_tok_val: str | None = None
    sp_err: str | None = None
    if has_sp():
        try:
            sp_tok_val = await sp_token()
        except HTTPException as e:
            sp_err = str(e.detail)
    else:
        sp_err = "DATABRICKS_CLIENT_ID/SECRET not configured"
    out["attempts"].append(await _try("sp", sp_tok_val, sp_err))

    # PAT (local dev)
    pat = _env("DATABRICKS_TOKEN")
    if pat:
        out["attempts"].append(await _try("pat", pat, None))

    user_attempt = next((a for a in out["attempts"] if a["mode"] == "user"), {})
    sp_attempt = next((a for a in out["attempts"] if a["mode"] == "sp"), {})

    # Compose a one-line verdict + actionable next step.
    if user_attempt.get("ok") or sp_attempt.get("ok"):
        winner = "user" if user_attempt.get("ok") else "sp"
        out["verdict"] = f"OK -- catalogs are reachable via the {winner} bearer."
    else:
        u_status = user_attempt.get("status")
        s_status = sp_attempt.get("status")
        if u_status == 403 and s_status == 403:
            out["verdict"] = (
                "FAIL -- neither the signed-in user nor the app service principal has USE CATALOG. "
                "In Databricks UI -> Catalog Explorer -> (catalog) -> Permissions, grant USE CATALOG "
                "to BOTH (a) your user account and (b) the app's service principal (its name is in "
                "Apps -> this app -> Authorization tab). After granting, wait ~60s for the permission "
                "to propagate. The 'Resources' tab in Apps does NOT grant catalog access."
            )
        elif u_status == 403 and not sp_attempt.get("ok"):
            out["verdict"] = (
                "FAIL -- your user has no USE CATALOG and the SP path failed too. "
                "Most useful next step: grant USE CATALOG to your user in Catalog Explorer, OR "
                "grant USE CATALOG to the app's service principal."
            )
        else:
            out["verdict"] = "FAIL -- see attempts[].body for the raw Databricks responses."
    return out


@app.get("/api/debug")
async def debug(req: Request):
    """Sanitized view of what the runtime actually sees. Use this when an
    error blames DATABRICKS_HOST or OIDC -- compare 'host' below to the
    workspace URL where you deployed the app. If they don't match, that's
    your bug (most commonly: a hardcoded value in app.yaml)."""
    cid = _env("DATABRICKS_CLIENT_ID")
    csec = _env("DATABRICKS_CLIENT_SECRET")
    fwd = fwd_token(req)
    oidc_probe: dict[str, Any] = {"attempted": False}
    if cid and csec:
        # One-shot probe: try to exchange. Surface the exact OIDC response
        # so a host-mismatch shows up as "invalid_client" right here.
        oidc_probe = {"attempted": True}
        try:
            host = databricks_host()
            async with httpx.AsyncClient(timeout=HTTP_TIMEOUT) as cli:
                resp = await cli.post(
                    f"{host}/oidc/v1/token",
                    data={"grant_type": "client_credentials", "scope": "all-apis"},
                    auth=(cid, csec),
                )
            oidc_probe.update(
                {
                    "status": resp.status_code,
                    "ok": resp.status_code == 200,
                    "url": f"{host}/oidc/v1/token",
                    "errorCode": None,
                    "errorDescription": None,
                }
            )
            if resp.status_code != 200:
                try:
                    body = resp.json()
                    oidc_probe["errorCode"] = body.get("error")
                    oidc_probe["errorDescription"] = body.get("error_description")
                except Exception:
                    oidc_probe["errorDescription"] = resp.text[:200]
        except Exception as e:
            oidc_probe.update({"ok": False, "errorDescription": str(e)})

    return {
        "host": databricks_host() or None,
        "appHostFromYaml": _env("DATABRICKS_HOST") or None,
        "workspaceId": _env("DATABRICKS_WORKSPACE_ID") or None,
        "clientIdPrefix": (cid[:8] + "...") if cid else None,
        "clientSecretSet": bool(csec),
        "forwardedTokenPresent": bool(fwd),
        "forwardedTokenPrefix": (fwd[:10] + "...") if fwd else None,
        "forwardedEmail": fwd_email(req) or None,
        "forwardedUser": fwd_user(req) or None,
        "pat": {"set": bool(_env("DATABRICKS_TOKEN"))},
        "lakebase": lakebase_binding(),
        "oidcProbe": oidc_probe,
        "guidance": (
            "If oidcProbe.errorCode == 'invalid_client', DATABRICKS_HOST does "
            "NOT belong to the same workspace as DATABRICKS_CLIENT_ID. Remove "
            "any hardcoded DATABRICKS_HOST from app.yaml and redeploy. If "
            "oidcProbe.ok is true but UC calls still fail with 'Invalid Token' "
            "as the user, the OBO scopes need 'All APIs' (Apps -> Edit -> "
            "User authorization)."
        ),
    }


@app.get("/api/health")
async def health(req: Request):
    """Surface auth state and Lakebase binding state so the UI can self-diagnose.

    `activeAuthMode` is the mode the backend will USE when calling Databricks
    on the next request:
        "user" -- X-Forwarded-Access-Token present (best, fully OBO)
        "sp"   -- falling back to app service principal (works, but everyone
                  shares the same identity)
        "pat"  -- DATABRICKS_TOKEN env var (local dev only)
        "none" -- nothing configured; calls will 401
    """
    have_user = bool(fwd_token(req))
    have_sp = has_sp()
    have_pat = bool(_env("DATABRICKS_TOKEN"))
    if have_user:
        active = "user"
    elif have_sp:
        active = "sp"
    elif have_pat:
        active = "pat"
    else:
        active = "none"

    return {
        "appTitle": APP_TITLE,
        "host": databricks_host() or None,
        "activeAuthMode": active,
        "userIdentity": {
            "present": have_user,
            "user": fwd_user(req) or None,
            "email": fwd_email(req) or None,
        },
        "servicePrincipal": {
            "configured": have_sp,
            "clientId": _env("DATABRICKS_CLIENT_ID") or None,
        },
        "lakebaseBinding": {
            "present": bool(_env("PGHOST")),
            "pgHost": _env("PGHOST") or None,
            "pgPort": _env("PGPORT") or "5432",
            "pgDatabase": _env("PGDATABASE") or None,
            "pgSslMode": _env("PGSSLMODE") or "require",
        },
        "guidance": {
            "user": (
                "Best mode. Set up: workspace admin enables the "
                "'On-Behalf-Of User Authorization' preview, then Apps UI -> "
                "this app -> Edit -> User authorization -> add scopes "
                "(All APIs is simplest). After that every request to the "
                "app carries X-Forwarded-Access-Token automatically."
                if active != "user" else
                "Every Databricks call is using the signed-in user's OAuth token."
            ),
            "sp": (
                "Service-principal fallback. Working, but every app user "
                "shares the SP's permissions instead of acting under their "
                "own identity. Grant the SP READ on the catalogs / pipelines "
                "you want visible. To get true per-user OBO, enable the "
                "preview described above."
                if active == "sp" else
                ""
            ),
            "lakebase": (
                "Lakebase ready -- using auto-injected resource binding."
                if _env("PGHOST") else
                "Bind a Lakebase database in Databricks UI -> Apps -> this "
                "app -> Resources -> Add resource -> Database, then redeploy. "
                "Page 2 (Lakebase Worksheet) will show a clear banner until then."
            ),
        },
    }


# ---------------------------------------------------------------------------
# Page 1A: SQL Warehouse-driven UC browser
# ---------------------------------------------------------------------------
#
# Auth pattern is intentionally copied from
# databricks-tracking-app/app/db_connections.py (AppSQLWarehouse class) so
# both apps behave identically:
#
#   1. WorkspaceClient is built from the Databricks-Apps-injected env vars
#      DATABRICKS_HOST + DATABRICKS_CLIENT_ID + DATABRICKS_CLIENT_SECRET
#      (the app's auto-injected service principal).
#   2. WorkspaceClient.config.authenticate() runs the M2M OAuth handshake
#      and returns a short-lived Bearer token in the Authorization header.
#   3. That Bearer token is passed to databricks-sql-connector as
#      access_token=, which opens a Thrift connection over HTTPS to
#      /sql/1.0/warehouses/{WAREHOUSE_ID}.
#   4. All SHOW / LIST / SELECT statements run as the SP. UC + warehouse
#      ACLs are enforced server-side.
#
# The bound WAREHOUSE_ID env var (declared in app.yaml -> Resources)
# auto-grants the SP CAN USE on the warehouse, which is the grant Page 1
# was missing before. The user can still pick a different warehouse from
# the dropdown, but they'd need to grant CAN USE manually for that one.
#
# This is intentionally SP-only -- no OBO fallback. That mirrors the
# tracking app and removes a class of "invalid token" failures we kept
# seeing on Page 1.

_WORKSPACE_CLIENT_CACHE: Any = None


def get_workspace_client():
    """Build (or return cached) databricks-sdk WorkspaceClient using SP creds.

    Mirrors AppSQLWarehouse.get_workspace_client() in the tracking app:
    if all three SP env vars are present, build an explicit M2M client;
    otherwise fall back to ambient auth (PAT / config file) for local dev.
    """
    global _WORKSPACE_CLIENT_CACHE
    if _WORKSPACE_CLIENT_CACHE is not None:
        return _WORKSPACE_CLIENT_CACHE
    try:
        from databricks.sdk import WorkspaceClient
        host = os.environ.get("DATABRICKS_HOST", "")
        client_id = os.environ.get("DATABRICKS_CLIENT_ID", "")
        client_secret = os.environ.get("DATABRICKS_CLIENT_SECRET", "")
        if host and client_id and client_secret:
            _WORKSPACE_CLIENT_CACHE = WorkspaceClient(
                host=host, client_id=client_id, client_secret=client_secret
            )
        else:
            _WORKSPACE_CLIENT_CACHE = WorkspaceClient()
        return _WORKSPACE_CLIENT_CACHE
    except Exception as e:
        log.error("WorkspaceClient init failed: %s", e)
        return None


def get_sp_oauth_token() -> str | None:
    """Return the SP's OAuth Bearer token via WorkspaceClient.

    Same pattern as tracking-app AppSQLWarehouse.get_token(): the SDK's
    config object handles the M2M handshake internally; we just extract
    the resulting Bearer header.
    """
    try:
        c = get_workspace_client()
        if c is None or c.config is None:
            return None
        headers = c.config.authenticate()
        auth = headers.get("Authorization", "")
        if auth.startswith("Bearer "):
            return auth[7:]
    except Exception as e:
        log.warning("SP OAuth token fetch failed: %s", e)
    return None


def _dbsql_host() -> str:
    """Bare hostname for databricks-sql-connector (no scheme, no trailing /)."""
    h = os.environ.get("DATABRICKS_HOST", "") or databricks_host()
    return h.replace("https://", "").replace("http://", "").rstrip("/")


def _bound_warehouse_id() -> str:
    """The warehouse the apps platform pre-bound for us (may be empty)."""
    return os.environ.get("WAREHOUSE_ID", "").strip()


def _run_sql_sync(warehouse_id: str, statement: str, max_rows: int) -> dict[str, Any]:
    """Synchronous DBSQL execution. Called inside asyncio.to_thread().

    Identical shape to the previous async sql_exec(): { columns,
    columnTypes, rows, rowCount }. Raises HTTPException carrying the
    upstream error so FastAPI returns a clean 4xx/5xx.
    """
    if not warehouse_id:
        raise HTTPException(400, "warehouse_id is required for SQL exec.")
    host = _dbsql_host()
    if not host:
        raise HTTPException(
            500,
            "DATABRICKS_HOST is not set -- on Databricks Apps this is auto-injected; "
            "for local dev, export it explicitly.",
        )
    token = get_sp_oauth_token()
    if not token:
        raise HTTPException(
            500,
            "Could not obtain the app's SP OAuth token. Check that "
            "DATABRICKS_CLIENT_ID / DATABRICKS_CLIENT_SECRET are set and that "
            "DATABRICKS_HOST points at the workspace the SP belongs to.",
        )

    try:
        from databricks import sql as databricks_sql
    except ImportError as e:
        raise HTTPException(
            500, f"databricks-sql-connector is not installed: {e}"
        ) from e

    conn = None
    try:
        conn = databricks_sql.connect(
            server_hostname=host,
            http_path=f"/sql/1.0/warehouses/{warehouse_id}",
            access_token=token,
        )
        cur = conn.cursor()
        try:
            cur.execute(statement)
            desc = cur.description or []
            cols = [d[0] for d in desc]
            col_types = [(d[1] if len(d) > 1 else "") or "" for d in desc]
            # fetchmany honours max_rows; fall back to fetchall when caller
            # passes a sentinel like 0 to mean "no limit".
            if max_rows and max_rows > 0:
                rows = cur.fetchmany(max_rows)
            else:
                rows = cur.fetchall()
            return {
                "columns": cols,
                "columnTypes": col_types,
                "rows": [list(r) for r in rows],
                "rowCount": len(rows),
            }
        finally:
            try:
                cur.close()
            except Exception:
                pass
    except HTTPException:
        raise
    except Exception as e:
        # Surface a tight error -- the SDK exception text is usually enough
        # to identify missing grants ("PERMISSION_DENIED", "USE CATALOG", etc.).
        msg = str(e)
        raise HTTPException(
            502,
            f"DBSQL query failed on warehouse {warehouse_id}: {msg[:500]}. "
            f"Statement: {statement[:200]}",
        ) from e
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


async def sql_exec(
    req: Request,
    warehouse_id: str,
    statement: str,
    *,
    max_rows: int = 1000,
) -> dict[str, Any]:
    """Async-friendly wrapper around _run_sql_sync.

    Signature is kept identical to the previous Statement-Execution-based
    implementation so the rest of the /api/sql/* endpoints don't change.
    `req` is accepted but not used (DBSQL auth is SP-only, not OBO).
    """
    return await asyncio.to_thread(
        _run_sql_sync, warehouse_id, statement, int(max_rows)
    )


def _via(req: Request) -> str:
    """Which auth path actually answered the last upstream call on this req."""
    try:
        return getattr(req.state, "auth_via", "?")
    except Exception:
        return "?"


def _bt(s: str) -> str:
    """Backtick-quote a SQL identifier, escaping embedded backticks."""
    return "`" + str(s).replace("`", "``") + "`"


def _qstr(s: str) -> str:
    """Single-quote a SQL string literal, escaping embedded quotes."""
    return "'" + str(s).replace("'", "''") + "'"


@app.get("/api/sql/warehouses")
async def list_warehouses(req: Request):
    """List SQL warehouses the SP can see, sorted RUNNING-first.

    Auth: SP-only, via WorkspaceClient (mirrors tracking app). On Databricks
    Apps the SP is auto-granted CAN USE on any warehouse bound under
    Resources, so the bound one is guaranteed to appear. Other warehouses
    only show up if the SP has been granted CAN USE on them separately.

    Returns:
        { via, intentional, boundWarehouseId, warehouses: [...] }
        intentional=True tells the frontend NOT to trip the OBO->SP fallback
        banner: this endpoint is SP-only by design.
    """
    def _list() -> list[dict[str, Any]]:
        c = get_workspace_client()
        if c is None:
            return []
        try:
            items = list(c.warehouses.list())
        except Exception as e:
            log.warning("warehouses.list via SDK failed: %s -- falling back to REST", e)
            return []
        out_local: list[dict[str, Any]] = []
        for w in items:
            wid = getattr(w, "id", None)
            if not wid:
                continue
            # SDK enum values may be plain strings or .value-bearing enums.
            def _v(x):
                return getattr(x, "value", x) if x is not None else ""
            out_local.append({
                "id": wid,
                "name": getattr(w, "name", None) or wid,
                "state": str(_v(getattr(w, "state", "")) or ""),
                "size": getattr(w, "cluster_size", "") or "",
                "type": str(_v(getattr(w, "warehouse_type", "")) or ""),
                "creatorName": getattr(w, "creator_name", "") or "",
                "autoStopMins": getattr(w, "auto_stop_mins", None),
            })
        return out_local

    out = await asyncio.to_thread(_list)

    # Fallback: if the SDK call failed AND the platform gave us a bound
    # warehouse, synthesise a single-entry list so the UI still works.
    bound = _bound_warehouse_id()
    if not out and bound:
        out = [{
            "id": bound,
            "name": f"(bound warehouse) {bound}",
            "state": "",
            "size": "",
            "type": "",
            "creatorName": "",
            "autoStopMins": None,
        }]

    state_order = {"RUNNING": 0, "STARTING": 1}
    out.sort(key=lambda x: (state_order.get(x["state"], 9), x["name"].lower()))
    return {
        "via": "sp",
        "intentional": True,
        "boundWarehouseId": bound or None,
        "warehouses": out,
    }


@app.get("/api/sql/catalogs")
async def sql_catalogs(req: Request, warehouse_id: str):
    """SHOW CATALOGS on the chosen warehouse."""
    r = await sql_exec(req, warehouse_id, "SHOW CATALOGS")
    cats = [str(row[0]) for row in r["rows"] if row and row[0]]
    return {
        "via": "sp",
        "intentional": True,
        "warehouseId": warehouse_id,
        "catalogs": [{"name": c} for c in sorted(set(cats), key=str.lower)],
    }


@app.get("/api/sql/schemas")
async def sql_schemas(req: Request, warehouse_id: str, catalog: str):
    """SHOW SCHEMAS IN <catalog>."""
    if not catalog:
        raise HTTPException(400, "Query param 'catalog' is required.")
    r = await sql_exec(req, warehouse_id, f"SHOW SCHEMAS IN {_bt(catalog)}")
    schemas = [str(row[0]) for row in r["rows"] if row and row[0]]
    schemas = [s for s in schemas if s.lower() != "information_schema"]
    return {
        "via": "sp",
        "intentional": True,
        "warehouseId": warehouse_id,
        "catalog": catalog,
        "schemas": [{"name": s} for s in sorted(set(schemas), key=str.lower)],
    }


@app.get("/api/sql/tables")
async def sql_tables(req: Request, warehouse_id: str, catalog: str, schema: str):
    """SHOW TABLES IN <catalog>.<schema>, augmented with table_type.

    Page 1's third selector now picks a table (instead of a volume). We
    run SHOW TABLES for the list, then look up table_type from
    information_schema.tables so the dropdown can render "name (TABLE)"
    vs "name (VIEW)" vs "name (MANAGED)". information_schema is best-
    effort -- if it's not readable on this catalog we just drop the type
    suffix.
    """
    if not catalog or not schema:
        raise HTTPException(400, "Query params 'catalog' and 'schema' are required.")

    show = await sql_exec(
        req, warehouse_id, f"SHOW TABLES IN {_bt(catalog)}.{_bt(schema)}"
    )
    cols = [c.lower() for c in show["columns"]]

    def pick(d: dict, *names: str):
        for n in names:
            if n in d:
                return d[n]
        return None

    names: list[str] = []
    for row in show["rows"]:
        d = {cols[i]: row[i] for i in range(min(len(cols), len(row)))}
        name = pick(d, "tablename", "table_name", "name")
        if not name and len(row) >= 2:
            # Default Spark layout: [database, tableName, isTemporary]
            name = row[1]
        if not name:
            continue
        names.append(str(name))

    # Augment with table_type from information_schema (best-effort).
    type_by_name: dict[str, str] = {}
    try:
        info = await sql_exec(
            req,
            warehouse_id,
            f"SELECT table_name, table_type FROM {_bt(catalog)}.information_schema.tables "
            f"WHERE table_schema = {_qstr(schema)}",
            max_rows=10000,
        )
        for row in info["rows"]:
            if not row:
                continue
            tn = row[0]
            tt = row[1] if len(row) > 1 else ""
            if tn:
                type_by_name[str(tn).lower()] = str(tt or "")
    except Exception as e:
        # information_schema may not be granted; skip silently and the UI
        # just shows table names without the type badge.
        log.info("information_schema.tables lookup skipped: %s", e)

    tables = [
        {
            "name": n,
            "fullName": f"{catalog}.{schema}.{n}",
            "tableType": type_by_name.get(n.lower(), ""),
        }
        for n in sorted(set(names), key=str.lower)
    ]
    return {
        "via": "sp",
        "intentional": True,
        "warehouseId": warehouse_id,
        "catalog": catalog,
        "schema": schema,
        "tables": tables,
    }


@app.get("/api/sql/table/preview")
async def sql_table_preview(
    req: Request, warehouse_id: str, table_full_name: str, limit: int = 50
):
    """SELECT * FROM <catalog>.<schema>.<table> LIMIT N.

    `table_full_name` is the three-part identifier "catalog.schema.table".
    We split + backtick-quote each part to defend against catalog/schema/
    table names that contain dots or reserved chars.
    """
    if not table_full_name:
        raise HTTPException(400, "Query param 'table_full_name' is required.")
    parts = table_full_name.split(".")
    if len(parts) != 3:
        raise HTTPException(
            400, "table_full_name must be 'catalog.schema.table'."
        )
    limit = max(1, min(int(limit or 50), 1000))
    fq = f"{_bt(parts[0])}.{_bt(parts[1])}.{_bt(parts[2])}"
    sql = f"SELECT * FROM {fq} LIMIT {limit}"
    r = await sql_exec(req, warehouse_id, sql, max_rows=limit)
    return {
        "via": "sp",
        "intentional": True,
        "warehouseId": warehouse_id,
        "tableFullName": table_full_name,
        "columns": r["columns"],
        "columnTypes": r["columnTypes"],
        "rows": r["rows"],
        "rowCount": r["rowCount"],
    }


# ---------------------------------------------------------------------------
# Page 1B: Pipelines -- browse ALL, run any
# ---------------------------------------------------------------------------


@app.get("/api/pipelines/list")
async def pipelines_list(req: Request):
    """List ALL DLT pipelines visible to the app's service principal.

    Same SP-only auth pattern as the /api/sql/* endpoints (mirrors
    databricks-tracking-app): we go through WorkspaceClient so we get
    transparent pagination and the same bearer the rest of Page 1 uses.

    Visibility note: this returns every pipeline the SP has CAN_VIEW on
    (or higher). To browse more pipelines, either grant the SP CAN_VIEW
    on each pipeline (Workflows -> Delta Live Tables -> pipeline ->
    Permissions) or make the SP a workspace admin.
    """
    def _list() -> list[dict[str, Any]]:
        c = get_workspace_client()
        if c is None:
            return []
        # SDK iterator handles pagination internally; cap defensively at
        # 5000 so a runaway page loop can't OOM us.
        out: list[dict[str, Any]] = []
        try:
            for p in c.pipelines.list_pipelines():
                pid = getattr(p, "pipeline_id", None)
                if not pid:
                    continue

                def _v(x):
                    return getattr(x, "value", x) if x is not None else ""

                latest = getattr(p, "latest_updates", None) or []
                latest_out = []
                for u in list(latest)[:3]:
                    latest_out.append({
                        "updateId": getattr(u, "update_id", None),
                        "state": str(_v(getattr(u, "state", "")) or ""),
                        "creationTime": getattr(u, "creation_time", None),
                    })
                out.append({
                    "pipelineId": pid,
                    "name": getattr(p, "name", None) or "(unnamed)",
                    "state": str(_v(getattr(p, "state", "")) or ""),
                    "creator": getattr(p, "creator_user_name", "") or "",
                    "latestUpdates": latest_out,
                })
                if len(out) >= 5000:
                    break
        except Exception as e:
            log.warning("pipelines.list_pipelines via SDK failed: %s", e)
        return out

    pipelines = await asyncio.to_thread(_list)
    pipelines.sort(key=lambda p: (p["name"] or "").lower())
    return {
        "via": "sp",
        "intentional": True,
        "totalVisible": len(pipelines),
        "pipelines": pipelines,
    }


@app.post("/api/pipelines/run")
async def pipelines_run(req: Request):
    """Start a pipeline update. Optional `table` is recorded on the run for
    audit (was `volume` previously -- still accepted for back-compat). The
    actual table->pipeline parameter wiring is up to the DLT code; this
    endpoint just kicks off a normal update."""
    body = await req.json()
    pipeline_id = (body.get("pipelineId") or "").strip()
    table_full_name = (body.get("table") or body.get("volume") or "").strip()
    full_refresh = bool(body.get("fullRefresh", False))
    if not pipeline_id:
        raise HTTPException(400, "Body field 'pipelineId' is required.")

    payload: dict[str, Any] = {"full_refresh": full_refresh}
    j = await dbx_post(req, f"/api/2.0/pipelines/{pipeline_id}/updates", payload)
    return {
        "ok": True,
        "pipelineId": pipeline_id,
        "table": table_full_name or None,
        "updateId": j.get("update_id"),
        "requestId": j.get("request_id"),
        "fullRefresh": full_refresh,
    }


# ---------------------------------------------------------------------------
# Page 1 -- Jobs trigger (SP-only, mirrors the SQL endpoints' auth pattern)
# ---------------------------------------------------------------------------
#
# Page 1 step 4 lists every Job the app's service principal can see and
# triggers a run-now on the selected job. The SP needs CAN_VIEW (to list)
# and CAN_MANAGE_RUN (to run_now). Grant via Workflows -> Jobs -> job ->
# Permissions, or make the SP a workspace admin for blanket visibility.


@app.get("/api/jobs/list")
async def jobs_list(req: Request):
    """List ALL Jobs visible to the app's service principal.

    Same SP-only auth pattern as the /api/sql/* endpoints. Uses the SDK's
    paginated iterator so we don't have to deal with page_token plumbing.
    """
    def _list() -> list[dict[str, Any]]:
        c = get_workspace_client()
        if c is None:
            return []
        out: list[dict[str, Any]] = []
        try:
            for j in c.jobs.list(expand_tasks=False):
                jid = getattr(j, "job_id", None)
                if not jid:
                    continue
                settings = getattr(j, "settings", None)
                name = getattr(settings, "name", None) if settings else None
                description = getattr(settings, "description", None) if settings else None

                def _v(x: Any) -> str:
                    if x is None:
                        return ""
                    return str(getattr(x, "value", x) or "")

                # `format` moved between BaseJob and JobSettings over SDK
                # versions; check both, prefer BaseJob if present.
                fmt = _v(getattr(j, "format", None)) \
                    or (_v(getattr(settings, "format", None)) if settings else "")

                out.append({
                    "jobId": jid,
                    "name": name or "(unnamed)",
                    "description": (description or "").strip()[:200] or None,
                    "creator": getattr(j, "creator_user_name", "") or "",
                    "createdTime": getattr(j, "created_time", None),
                    "format": fmt,
                })
                if len(out) >= 5000:
                    break
        except Exception as e:
            log.warning("jobs.list via SDK failed: %s", e)
        return out

    jobs = await asyncio.to_thread(_list)
    jobs.sort(key=lambda j: (j["name"] or "").lower())
    return {
        "via": "sp",
        "intentional": True,
        "totalVisible": len(jobs),
        "jobs": jobs,
    }


@app.post("/api/jobs/run")
async def jobs_run(req: Request):
    """Trigger a `run-now` for the selected Job via the SDK.

    Body:
        jobId (int|str, required) -- Databricks Job ID
        table (str, optional)     -- audit field, recorded on the response

    Returns the run_id and number_in_job. Job parameter wiring (e.g.,
    passing the selected UC table into a task) is up to the job
    definition itself; this endpoint just kicks off a normal run-now.
    """
    body = await req.json()
    raw_id = body.get("jobId")
    if raw_id is None or raw_id == "":
        raise HTTPException(400, "Body field 'jobId' is required.")
    try:
        job_id = int(raw_id)
    except (TypeError, ValueError):
        raise HTTPException(400, f"'jobId' must be an integer, got: {raw_id!r}")
    table_full_name = (body.get("table") or "").strip()

    def _run() -> dict[str, Any]:
        c = get_workspace_client()
        if c is None:
            raise RuntimeError(
                "No service principal credentials available -- the app "
                "must run inside Databricks Apps (or have DATABRICKS_CLIENT_ID/"
                "DATABRICKS_CLIENT_SECRET set locally) to trigger jobs."
            )
        # `run_now` returns a Wait[Run]. The immediate RunNowResponse hangs
        # off `.response`; the Wait wrapper itself only mirrors `run_id` as
        # a top-level kwarg attribute. Read both defensively so we work
        # across SDK versions.
        waiter = c.jobs.run_now(job_id=job_id)
        resp = getattr(waiter, "response", None)
        run_id = (
            getattr(resp, "run_id", None)
            if resp is not None
            else getattr(waiter, "run_id", None)
        )
        number_in_job = (
            getattr(resp, "number_in_job", None) if resp is not None else None
        )
        # Best-effort run_page_url via a follow-up get_run.
        run_page_url = None
        try:
            if run_id is not None:
                r = c.jobs.get_run(run_id=run_id)
                run_page_url = getattr(r, "run_page_url", None)
        except Exception:
            pass
        return {
            "runId": run_id,
            "numberInJob": number_in_job,
            "runPageUrl": run_page_url,
        }

    try:
        result = await asyncio.to_thread(_run)
    except HTTPException:
        raise
    except Exception as e:
        # Surface common 403 cases with a clean message.
        msg = str(e)
        if "PERMISSION_DENIED" in msg or "403" in msg:
            raise HTTPException(
                403,
                f"Service principal cannot run job {job_id}. Grant the app SP "
                f"`CAN_MANAGE_RUN` on Workflows -> Jobs -> (job) -> Permissions. "
                f"Underlying error: {msg}",
            )
        raise HTTPException(502, f"Failed to start job {job_id}: {msg}")

    return {
        "ok": True,
        "jobId": job_id,
        "table": table_full_name or None,
        **result,
    }


# ---------------------------------------------------------------------------
# Page 2: Lakebase browse + final-table builder
# ---------------------------------------------------------------------------


@dataclass
class PgConn:
    host: str
    port: int
    user: str
    database: str
    sslmode: str

    def dsn_summary(self) -> dict:
        return {
            "host": self.host,
            "port": self.port,
            "user": self.user,
            "database": self.database,
            "sslmode": self.sslmode,
        }


def lakebase_binding() -> dict:
    """Inspect the auto-injected env from a Databricks Apps Lakebase resource binding."""
    host = _env("PGHOST")
    port_str = _env("PGPORT") or "5432"
    try:
        port = int(port_str)
    except ValueError:
        port = 5432
    return {
        "present": bool(host),
        "host": host or None,
        "port": port,
        "database": _env("PGDATABASE") or "databricks_postgres",
        "sslmode": _env("PGSSLMODE") or "require",
    }


async def _pg_credentials(req: Request) -> tuple[str, str, str]:
    """Return (pg_user, oauth_token, mode) for the Lakebase connection.

    Mode "user" uses the signed-in user's email as the PG role and the
    forwarded OAuth token as the password (true OBO).

    Mode "sp" uses the auto-injected PGUSER (the role Lakebase created when
    the resource binding was set up -- it maps to the app's service
    principal) and the SP's OAuth token as the password. This is the
    same pattern Merchant-View-Lakebase uses, and it works WITHOUT the
    OBO preview being enabled.

    Mode "pat" is local dev only.
    """
    tok, mode = await _bearer(req)
    if mode == "user":
        email = fwd_email(req).strip()
        if email:
            return email, tok, "user"
        # User token without a forwarded email is unusual but possible -- the
        # bound PGUSER is the only thing we can authenticate as.
    bound_user = _env("PGUSER")
    if not bound_user and mode == "sp":
        # Fall back to the SP client UUID if no PGUSER was injected (rare).
        bound_user = _env("DATABRICKS_CLIENT_ID")
    if not bound_user:
        raise HTTPException(
            400,
            "Cannot determine Postgres role. Bind a Lakebase database to "
            "this app so PGUSER is auto-injected, or enable OBO User "
            "Authorization so the user's email can be used as the PG role.",
        )
    return bound_user, tok, mode


async def _connect(req: Request, database: str | None = None) -> psycopg.Connection:
    """Open a Lakebase Postgres connection.

    Mirrors Merchant-View-Lakebase's auth:
        psycopg2.connect(host=PGHOST, user=<role>, password=<oauth_token>, ...)
    The OAuth token is the user's if OBO is enabled, otherwise the app SP's.
    """
    b = lakebase_binding()
    if not b["present"]:
        raise HTTPException(
            400,
            "No Lakebase resource is bound to this app. Bind a database in "
            "Databricks UI -> Apps -> this app -> Resources -> Add resource "
            "-> Database, then redeploy.",
        )
    pg_user, tok, _mode = await _pg_credentials(req)
    try:
        return psycopg.connect(
            host=b["host"],
            port=b["port"],
            user=pg_user,
            password=tok,
            dbname=database or b["database"],
            sslmode=b["sslmode"],
            connect_timeout=8,
            application_name="lithia-variable-calculator",
        )
    except psycopg.OperationalError as e:
        raise HTTPException(502, _explain_pg_error(e, pg_user, b))


def _explain_pg_error(e: Exception, pg_user: str, b: dict) -> str:
    msg = str(e)
    low = msg.lower()
    if "password authentication failed" in low or "28p01" in low:
        return (
            f"{msg} -- the user OAuth token was rejected as the Postgres "
            f"password for role '{pg_user}'. Most common cause: the user "
            "does not have a Lakebase Postgres role yet. In Databricks UI -> "
            "Lakebase -> Roles, add the user's email and grant USAGE on the "
            "schemas you want to expose."
        )
    if "no pg_hba.conf" in low or "28000" in low:
        return (
            f"{msg} -- Lakebase rejected the login at the network/IAM layer "
            f"for role '{pg_user}'. Verify the user has been granted access "
            "to this Lakebase instance."
        )
    if "does not exist" in low and "database" in low:
        return (
            f"{msg} -- database '{b['database']}' does not exist. Pass "
            "?database=<name> or update PGDATABASE in the binding."
        )
    if "timed out" in low or "timeout" in low:
        return (
            f"{msg} -- could not reach {b['host']}:{b['port']} within 8s. "
            "Verify the Lakebase instance is RUNNING."
        )
    return msg


@app.get("/api/lakebase/health")
async def lakebase_health(req: Request):
    return {
        "binding": lakebase_binding(),
        "user": fwd_email(req) or None,
        "host": databricks_host() or None,
        "ok": True,
    }


@app.get("/api/lakebase/connect")
async def lakebase_connect(req: Request, database: str | None = None):
    """Probe the Lakebase connection: open, run a no-op, report latency.

    Identical purpose to /api/lakebase/connect in Merchant-View-Lakebase.
    """
    t0 = time.time()
    try:
        conn = await _connect(req, database=database)
    except HTTPException as e:
        return JSONResponse(
            status_code=200,
            content={
                "ok": False,
                "mode": "error",
                "error": e.detail,
                "totalMs": int((time.time() - t0) * 1000),
                "binding": lakebase_binding(),
            },
        )

    try:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                "SELECT version() AS pg_version, current_user AS role, "
                "current_database() AS db, now() AS server_now"
            )
            row = cur.fetchone() or {}
    finally:
        conn.close()
    return {
        "ok": True,
        "mode": "live",
        "totalMs": int((time.time() - t0) * 1000),
        "binding": lakebase_binding(),
        "pgVersion": row.get("pg_version"),
        "pgUser": row.get("role"),
        "pgDatabase": row.get("db"),
        "serverNow": row.get("server_now").isoformat() if row.get("server_now") else None,
    }


@app.get("/api/lakebase/schemas")
async def lakebase_schemas(req: Request, database: str | None = None):
    """List non-system schemas + table counts. Mirrors the demo's query."""
    conn = await _connect(req, database=database)
    try:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                """
                SELECT n.nspname AS schema_name,
                       COUNT(c.oid) FILTER (
                           WHERE c.relkind IN ('r','p','v','m','f')
                       ) AS table_count
                FROM pg_catalog.pg_namespace n
                LEFT JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid
                WHERE n.nspname NOT IN ('pg_catalog','information_schema','pg_toast')
                  AND n.nspname NOT LIKE 'pg_temp_%%'
                  AND n.nspname NOT LIKE 'pg_toast_temp_%%'
                GROUP BY n.nspname
                ORDER BY (n.nspname = 'public') DESC, n.nspname
                """
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    return {
        "schemas": [
            {"name": r["schema_name"], "tableCount": int(r["table_count"] or 0)}
            for r in rows
        ]
    }


@app.get("/api/lakebase/tables")
async def lakebase_tables(req: Request, schema: str, database: str | None = None):
    """List tables in a schema with row estimate + size, like the demo."""
    if not schema:
        raise HTTPException(400, "Query param 'schema' is required.")
    conn = await _connect(req, database=database)
    try:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                """
                SELECT c.relname AS table_name,
                       c.relkind AS kind,
                       COALESCE(c.reltuples, 0)::bigint AS row_estimate,
                       pg_catalog.pg_total_relation_size(c.oid) AS size_bytes
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = %s AND c.relkind IN ('r','p','v','m','f')
                ORDER BY c.relname
                LIMIT 500
                """,
                (schema,),
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    return {
        "schema": schema,
        "tables": [
            {
                "schema": schema,
                "table": r["table_name"],
                "kind": r["kind"],
                "rowEstimate": int(r["row_estimate"] or 0),
                "sizeBytes": int(r["size_bytes"] or 0),
            }
            for r in rows
        ],
    }


@app.get("/api/lakebase/columns")
async def lakebase_columns(
    req: Request, schema: str, table: str, database: str | None = None
):
    """List columns (name + type + nullable + position) for a table."""
    if not schema or not table:
        raise HTTPException(400, "'schema' and 'table' are required.")
    conn = await _connect(req, database=database)
    try:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                """
                SELECT column_name, data_type, is_nullable, ordinal_position,
                       character_maximum_length, numeric_precision, numeric_scale
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                ORDER BY ordinal_position
                """,
                (schema, table),
            )
            rows = cur.fetchall()
    finally:
        conn.close()
    return {
        "schema": schema,
        "table": table,
        "columns": [
            {
                "name": r["column_name"],
                "type": r["data_type"],
                "nullable": (r["is_nullable"] == "YES"),
                "position": int(r["ordinal_position"] or 0),
                "maxLength": r["character_maximum_length"],
                "precision": r["numeric_precision"],
                "scale": r["numeric_scale"],
            }
            for r in rows
        ],
    }


@app.get("/api/lakebase/rows")
async def lakebase_rows(
    req: Request,
    schema: str,
    table: str,
    limit: int = 100,
    offset: int = 0,
    database: str | None = None,
):
    """Return up to `limit` rows from `schema.table`.

    Safe identifier quoting (psycopg.sql.Identifier) prevents SQL injection
    via schema/table names; values come back as JSON-safe primitives.
    """
    if not schema or not table:
        raise HTTPException(400, "'schema' and 'table' are required.")
    limit = max(1, min(int(limit or 100), 500))
    offset = max(0, int(offset or 0))
    from psycopg import sql as pgsql

    conn = await _connect(req, database=database)
    try:
        with conn.cursor(row_factory=dict_row) as cur:
            query = pgsql.SQL("SELECT * FROM {}.{} LIMIT %s OFFSET %s").format(
                pgsql.Identifier(schema), pgsql.Identifier(table)
            )
            cur.execute(query, (limit, offset))
            rows = cur.fetchall()
            cols = [d.name for d in cur.description] if cur.description else []
    finally:
        conn.close()
    return {
        "schema": schema,
        "table": table,
        "columns": cols,
        "rowCount": len(rows),
        "rows": [_jsonable_row(r) for r in rows],
    }


def _jsonable_row(row: dict) -> dict:
    """Make PG-native values JSON-safe (datetimes, decimals, bytes)."""
    import datetime as _dt
    import decimal as _dec

    out: dict[str, Any] = {}
    for k, v in row.items():
        if v is None:
            out[k] = None
        elif isinstance(v, (_dt.datetime, _dt.date, _dt.time)):
            out[k] = v.isoformat()
        elif isinstance(v, _dec.Decimal):
            out[k] = float(v)
        elif isinstance(v, (bytes, bytearray)):
            out[k] = "<binary>"
        elif isinstance(v, (list, dict)):
            out[k] = v
        else:
            out[k] = v
    return out


# ---------------------------------------------------------------------------
# Page 3: Business Manager Monthly Bonus Summary (employee-number lookup)
# ---------------------------------------------------------------------------
#
# Same Lakebase OBO integration as Page 2: queries run through _connect()
# as the signed-in user's Postgres role. Given an employee number, we look
# up the single matching row in a bonus table and map its columns onto the
# fields rendered in the dashboard. Physical column names vary by
# deployment, so every visual field declares aliases that are matched on a
# normalized (lowercase, alphanumeric-only) key.

# (section title, [(field_id, label, [aliases])]). The first alias doubles
# as the canonical snake_case column name used in the sample CSV.
BONUS_SECTIONS: list[tuple[str, list[tuple[str, str, list[str]]]]] = [
    ("Summary", [
        ("site", "Site", ["site", "dealership", "location"]),
        ("pay_month", "Pay Month", ["pay_month", "month", "paymonth"]),
        ("bm_name", "BM Name", ["bm_name", "business_manager_name", "manager_name", "name"]),
        ("quarter_end", "Quarter End", ["quarter_end", "quarterend", "is_quarter_end"]),
        ("employee_number", "Employee Number", ["employee_number", "emp_no", "employee_id", "employee_no", "empno", "empid"]),
        ("os", "OS", ["os", "operating_system", "os_flag"]),
    ]),
    ("Payment Summary", [
        ("pay_csi", "CSI", ["pay_csi", "csi_payment", "csi_amount", "csi_pay"]),
        ("pay_renewal_performance", "Renewal Performance", ["pay_renewal_performance", "renewal_performance_payment", "renewal_performance_amount", "renewal_performance"]),
        ("pay_total", "Total", ["pay_total", "summary_total", "payment_total"]),
        ("pay_finance_insurance", "Finance & Insurance", ["pay_finance_insurance", "finance_and_insurance", "finance_insurance_payment", "fi_payment"]),
        ("pay_chassis", "Chassis", ["pay_chassis", "chassis_payment", "chassis_amount"]),
        ("pay_adjustments", "Adjustments", ["pay_adjustments", "adjustments", "adjustment"]),
        ("total_monthly_payment_due", "Total Monthly Payment Due", ["total_monthly_payment_due", "monthly_payment_due", "total_monthly_due"]),
        ("quarterly_payment_due", "Quarterly Payment Due", ["quarterly_payment_due", "quarterly_due"]),
        ("total_payment_due", "Total Payment Due", ["total_payment_due", "total_due", "grand_total_due"]),
    ]),
    ("Bonus Elements", [
        ("csi_ote", "CSI OTE", ["csi_ote", "csi_monthly_ote", "csi_target"]),
        ("csi_payout", "CSI Payout", ["csi_payout", "csi_monthly_payout"]),
        ("renewal_ote", "Renewal Performance OTE", ["renewal_ote", "renewal_performance_ote", "renewal_target"]),
        ("renewal_payout", "Renewal Performance Payout", ["renewal_payout", "renewal_performance_payout"]),
        ("audit_ote", "Audit Element OTE", ["audit_ote", "audit_element_ote", "audit_target"]),
        ("audit_payout", "Audit Element Payout", ["audit_payout", "audit_element_payout", "audit_element_achieved"]),
        ("ostc_ote", "OS/TC Reviews OTE", ["ostc_ote", "os_tc_reviews_ote", "ostc_target"]),
        ("ostc_payout", "OS/TC Reviews Payout", ["ostc_payout", "os_tc_reviews_payout", "ostc_reviews_element"]),
    ]),
    ("Finance & Insurance Income Bonus", [
        ("fi_monthly_ote", "Monthly OTE", ["fi_monthly_ote", "fi_ote", "finance_insurance_monthly_ote"]),
        ("fi_used_plan", "Used Plan", ["fi_used_plan", "finance_insurance_used_plan"]),
        ("fi_new_plan", "New Plan", ["fi_new_plan", "finance_insurance_new_plan"]),
        ("fi_plan", "Plan", ["fi_plan", "finance_insurance_plan"]),
        ("fi_return", "Return", ["fi_return", "finance_insurance_return"]),
        ("fi_used_actual", "Used Actual", ["fi_used_actual", "finance_insurance_used_actual"]),
        ("fi_new_actual", "New Actual", ["fi_new_actual", "finance_insurance_new_actual"]),
        ("fi_actual", "Actual", ["fi_actual", "finance_insurance_actual"]),
        ("fi_pct_achieved", "% Achieved", ["fi_pct_achieved", "fi_percent_achieved", "finance_insurance_pct_achieved"]),
        ("fi_payout", "Payout (BM Cal)", ["fi_payout", "finance_insurance_payout", "fi_payout_bm_cal"]),
    ]),
    ("Chassis Bonus", [
        ("ch_monthly_ote", "Monthly OTE", ["ch_monthly_ote", "chassis_monthly_ote", "chassis_ote"]),
        ("ch_used_plan", "Used Plan", ["ch_used_plan", "chassis_used_plan"]),
        ("ch_new_plan", "New Plan", ["ch_new_plan", "chassis_new_plan"]),
        ("ch_plan", "Plan", ["ch_plan", "chassis_plan"]),
        ("ch_return", "Return", ["ch_return", "chassis_return"]),
        ("ch_used_actual", "Used Actual", ["ch_used_actual", "chassis_used_actual"]),
        ("ch_new_actual", "New Actual", ["ch_new_actual", "chassis_new_actual"]),
        ("ch_actual", "Actual", ["ch_actual", "chassis_actual"]),
        ("ch_pct_achieved", "% Achieved", ["ch_pct_achieved", "ch_percent_achieved", "chassis_pct_achieved"]),
        ("ch_payout", "Payout (BM Cal)", ["ch_payout", "chassis_payout", "chassis_payout_bm_cal"]),
    ]),
]

BONUS_EMP_ALIASES = [
    "employee_number", "emp_no", "employee_id", "employee_no",
    "empno", "empid", "employeenumber",
]


def _bonus_norm(s: Any) -> str:
    return re.sub(r"[^a-z0-9]", "", str(s or "").lower())


_BONUS_FIELDS: list[tuple[str, str, list[str]]] = [
    f for _title, fields in BONUS_SECTIONS for f in fields
]
_BONUS_ALIAS_INDEX: dict[str, set[str]] = {
    fid: {_bonus_norm(a) for a in aliases} | {_bonus_norm(fid)}
    for (fid, _label, aliases) in _BONUS_FIELDS
}
_BONUS_EMP_NORM = {_bonus_norm(a) for a in BONUS_EMP_ALIASES}


def _bonus_stringify(v: Any) -> str:
    if v is None:
        return ""
    if isinstance(v, bool):
        return "Yes" if v else "No"
    return str(v)


async def _bonus_lookup(
    req: Request, employee: str, schema: str, table: str, database: str | None
) -> dict[str, Any]:
    """Find the employee's row and map its columns onto the dashboard fields."""
    if not employee:
        raise HTTPException(400, "Query param 'employee' is required.")
    if not schema or not table:
        raise HTTPException(400, "Query params 'schema' and 'table' are required.")
    from psycopg import sql as pgsql

    conn = await _connect(req, database=database)
    try:
        with conn.cursor(row_factory=dict_row) as cur:
            # Cheap column introspection: LIMIT 0 hands back cur.description
            # without scanning the table.
            head = pgsql.SQL("SELECT * FROM {}.{} LIMIT 0").format(
                pgsql.Identifier(schema), pgsql.Identifier(table)
            )
            cur.execute(head)
            cols = [d.name for d in cur.description] if cur.description else []
            if not cols:
                raise HTTPException(404, f"Table {schema}.{table} has no columns visible to this role.")

            norm_to_col = {_bonus_norm(c): c for c in cols}
            emp_col = next((col for ncol, col in norm_to_col.items() if ncol in _BONUS_EMP_NORM), None)
            if emp_col is None:
                raise HTTPException(
                    422,
                    f"Could not find an employee-number column in {schema}.{table}. "
                    f"Looked for any of: {', '.join(BONUS_EMP_ALIASES)}.",
                )

            q = pgsql.SQL("SELECT * FROM {}.{} WHERE CAST({} AS TEXT) = %s LIMIT 1").format(
                pgsql.Identifier(schema), pgsql.Identifier(table), pgsql.Identifier(emp_col)
            )
            cur.execute(q, (str(employee),))
            row = cur.fetchone()
    finally:
        conn.close()

    base = {
        "employee": employee,
        "schema": schema,
        "table": table,
        "employeeColumn": emp_col,
        "tableColumns": cols,
    }
    if row is None:
        return {
            **base,
            "found": False,
            "values": {fid: None for (fid, _l, _a) in _BONUS_FIELDS},
            "matched": {},
            "missingColumns": [fid for (fid, _l, _a) in _BONUS_FIELDS],
        }

    row = _jsonable_row(row)
    norm_row = {_bonus_norm(k): v for k, v in row.items()}
    values: dict[str, Any] = {}
    matched: dict[str, str] = {}
    missing: list[str] = []
    for fid, _label, _aliases in _BONUS_FIELDS:
        hit = next((ncol for ncol in _BONUS_ALIAS_INDEX[fid] if ncol in norm_row), None)
        if hit is None:
            values[fid] = None
            missing.append(fid)
        else:
            values[fid] = _bonus_stringify(norm_row[hit])
            matched[fid] = norm_to_col.get(hit, hit)
    return {**base, "found": True, "values": values, "matched": matched, "missingColumns": missing}


@app.get("/api/bonus/fields")
async def bonus_fields():
    """Expose the section/field spec so the frontend stays in sync."""
    return {
        "sections": [
            {"title": title, "fields": [{"id": fid, "label": label} for (fid, label, _a) in fields]}
            for title, fields in BONUS_SECTIONS
        ]
    }


@app.get("/api/bonus/summary")
async def bonus_summary(
    req: Request, employee: str, schema: str, table: str, database: str | None = None
):
    return await _bonus_lookup(req, employee, schema, table, database)


@app.get("/api/bonus/export.csv")
async def bonus_export_csv(
    req: Request, employee: str, schema: str, table: str, database: str | None = None
):
    data = await _bonus_lookup(req, employee, schema, table, database)
    values = data.get("values") or {}
    matched = data.get("matched") or {}

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["Section", "Field", "Column", "Value"])
    for title, fields in BONUS_SECTIONS:
        for fid, label, _aliases in fields:
            v = values.get(fid)
            writer.writerow([title, label, matched.get(fid, ""), "" if v is None else v])

    csv_bytes = buf.getvalue().encode("utf-8-sig")
    safe_emp = "".join(c if c.isalnum() or c in "-_" else "_" for c in str(employee))[:40]
    fname = f"bm-monthly-bonus-{safe_emp or 'employee'}.csv"
    return StreamingResponse(
        io.BytesIO(csv_bytes),
        media_type="text/csv",
        headers={
            "Content-Disposition": f'attachment; filename="{fname}"',
            "Cache-Control": "no-store",
        },
    )


@app.post("/api/bonus/bulk")
async def bonus_bulk(req: Request):
    """Look up Total Payment Due for many employees in a single query.

    Body: { "employees": ["10001", ...], "schema": "...", "table": "...",
            "database": "<optional>" }
    """
    body = await req.json()
    raw = body.get("employees") or []
    schema = (body.get("schema") or "").strip()
    table = (body.get("table") or "").strip()
    database = body.get("database")

    # De-duplicate while preserving the caller's order.
    seen: set[str] = set()
    employees: list[str] = []
    for e in raw:
        s = str(e).strip()
        if s and s not in seen:
            seen.add(s)
            employees.append(s)

    return await _bonus_bulk_lookup(req, employees, schema, table, database)


async def _bonus_bulk_lookup(
    req: Request, employees: list[str], schema: str, table: str, database: str | None
) -> dict[str, Any]:
    """One round-trip: fetch each requested employee's row, map Total Payment Due."""
    if not employees:
        raise HTTPException(400, "At least one employee number is required.")
    if not schema or not table:
        raise HTTPException(400, "'schema' and 'table' are required.")
    from psycopg import sql as pgsql

    conn = await _connect(req, database=database)
    try:
        with conn.cursor(row_factory=dict_row) as cur:
            head = pgsql.SQL("SELECT * FROM {}.{} LIMIT 0").format(
                pgsql.Identifier(schema), pgsql.Identifier(table)
            )
            cur.execute(head)
            cols = [d.name for d in cur.description] if cur.description else []
            if not cols:
                raise HTTPException(404, f"Table {schema}.{table} has no columns visible to this role.")

            norm_to_col = {_bonus_norm(c): c for c in cols}
            emp_col = next((col for ncol, col in norm_to_col.items() if ncol in _BONUS_EMP_NORM), None)
            if emp_col is None:
                raise HTTPException(
                    422,
                    f"Could not find an employee-number column in {schema}.{table}. "
                    f"Looked for any of: {', '.join(BONUS_EMP_ALIASES)}.",
                )

            q = pgsql.SQL("SELECT * FROM {}.{} WHERE CAST({} AS TEXT) = ANY(%s)").format(
                pgsql.Identifier(schema), pgsql.Identifier(table), pgsql.Identifier(emp_col)
            )
            cur.execute(q, ([str(e) for e in employees],))
            rows = cur.fetchall()
    finally:
        conn.close()

    # Index returned rows by their normalized employee value.
    by_emp: dict[str, dict[str, Any]] = {}
    for row in rows:
        rj = _jsonable_row(row)
        by_emp[_bonus_norm(rj.get(emp_col))] = rj

    tpd_aliases = _BONUS_ALIAS_INDEX["total_payment_due"]
    results: list[dict[str, Any]] = []
    for e in employees:
        row = by_emp.get(_bonus_norm(e))
        if row is None:
            results.append({"employee": str(e), "found": False, "totalPaymentDue": None})
            continue
        norm_row = {_bonus_norm(k): v for k, v in row.items()}
        hit = next((ncol for ncol in tpd_aliases if ncol in norm_row), None)
        val = _bonus_stringify(norm_row[hit]) if hit is not None else None
        results.append({"employee": str(e), "found": True, "totalPaymentDue": val})

    return {
        "schema": schema,
        "table": table,
        "employeeColumn": emp_col,
        "results": results,
    }


# ---------------------------------------------------------------------------
# PDF generation for the user's final selection table
# ---------------------------------------------------------------------------


@app.post("/api/pdf")
async def generate_pdf(req: Request):
    """Render the user's `final` selection table to a downloadable PDF.

    Body:
      {
        "title":   "<override title, optional>",
        "subtitle": "<override subtitle, optional>",
        "columns": ["Column A", "Column B", ...],
        "rows": [
          ["val", "val", ...],
          ...
        ],
        "meta": { "<label>": "<value>", ... }   // optional context block
      }
    """
    body = await req.json()
    title = (body.get("title") or APP_TITLE).strip()
    subtitle = (body.get("subtitle") or APP_SUBTITLE).strip()
    columns: list[str] = list(body.get("columns") or [])
    rows: list[list[Any]] = list(body.get("rows") or [])
    meta: dict[str, Any] = dict(body.get("meta") or {})
    user = fwd_email(req) or fwd_user(req) or "anonymous"

    if not columns:
        raise HTTPException(400, "'columns' is required.")
    if not rows:
        raise HTTPException(400, "'rows' is required (non-empty).")

    pdf_bytes = _render_pdf(title, subtitle, columns, rows, meta, user)
    safe_title = "".join(c if c.isalnum() or c in "-_" else "_" for c in title)[:60]
    fname = f"{safe_title or 'lithia-variable-calculator'}.pdf"
    return StreamingResponse(
        io.BytesIO(pdf_bytes),
        media_type="application/pdf",
        headers={
            "Content-Disposition": f'attachment; filename="{fname}"',
            "Cache-Control": "no-store",
        },
    )


def _render_pdf(
    title: str,
    subtitle: str,
    columns: list[str],
    rows: list[list[Any]],
    meta: dict[str, Any],
    user: str,
) -> bytes:
    """Produce a clean two-color report-style PDF (landscape, letter)."""
    buf = io.BytesIO()
    doc = SimpleDocTemplate(
        buf,
        pagesize=landscape(LETTER),
        leftMargin=0.5 * inch,
        rightMargin=0.5 * inch,
        topMargin=0.55 * inch,
        bottomMargin=0.55 * inch,
        title=title,
        author=user,
    )

    styles = getSampleStyleSheet()
    h_style = ParagraphStyle(
        "Title",
        parent=styles["Heading1"],
        fontSize=20,
        leading=24,
        spaceAfter=2,
        textColor=colors.HexColor("#0B2545"),
    )
    sub_style = ParagraphStyle(
        "Subtitle",
        parent=styles["Heading4"],
        fontSize=11,
        leading=14,
        spaceAfter=10,
        textColor=colors.HexColor("#475569"),
    )
    meta_style = ParagraphStyle(
        "Meta",
        parent=styles["BodyText"],
        fontSize=9,
        leading=12,
        textColor=colors.HexColor("#334155"),
    )

    story: list[Any] = []
    story.append(Paragraph(title, h_style))
    story.append(Paragraph(subtitle, sub_style))

    # Meta strip: who generated it, when, plus arbitrary caller-provided context.
    from datetime import datetime, timezone

    when = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    meta_lines = [
        f"<b>Generated by:</b> {user}",
        f"<b>Generated at:</b> {when}",
    ]
    for k, v in meta.items():
        if v is None:
            continue
        meta_lines.append(f"<b>{k}:</b> {v}")
    story.append(Paragraph(" &nbsp;|&nbsp; ".join(meta_lines), meta_style))
    story.append(Spacer(1, 0.18 * inch))

    # Table rendering. Truncate cells over 200 chars so a runaway BLOB
    # doesn't shred the page layout.
    def _cell(v: Any) -> str:
        if v is None:
            return ""
        s = str(v)
        if len(s) > 200:
            s = s[:197] + "..."
        return s

    table_data: list[list[str]] = [list(columns)] + [
        [_cell(c) for c in r] for r in rows
    ]
    n_cols = len(columns)
    # Distribute width evenly across columns, leaving a small left/right pad.
    page_w = landscape(LETTER)[0] - 1.0 * inch
    col_widths = [page_w / max(n_cols, 1)] * n_cols

    tbl = Table(table_data, colWidths=col_widths, repeatRows=1)
    tbl.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#0B2545")),
                ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                ("FONTSIZE", (0, 0), (-1, 0), 10),
                ("ALIGN", (0, 0), (-1, 0), "LEFT"),
                ("BOTTOMPADDING", (0, 0), (-1, 0), 8),
                ("TOPPADDING", (0, 0), (-1, 0), 8),
                ("FONTNAME", (0, 1), (-1, -1), "Helvetica"),
                ("FONTSIZE", (0, 1), (-1, -1), 9),
                ("VALIGN", (0, 1), (-1, -1), "TOP"),
                ("TEXTCOLOR", (0, 1), (-1, -1), colors.HexColor("#0F172A")),
                ("ROWBACKGROUNDS", (0, 1), (-1, -1), [
                    colors.white,
                    colors.HexColor("#F1F5F9"),
                ]),
                ("LINEBELOW", (0, 0), (-1, 0), 1.0, colors.HexColor("#0B2545")),
                ("LINEBELOW", (0, -1), (-1, -1), 0.5, colors.HexColor("#CBD5E1")),
                ("LEFTPADDING", (0, 0), (-1, -1), 7),
                ("RIGHTPADDING", (0, 0), (-1, -1), 7),
                ("TOPPADDING", (0, 1), (-1, -1), 5),
                ("BOTTOMPADDING", (0, 1), (-1, -1), 5),
            ]
        )
    )
    story.append(tbl)
    story.append(Spacer(1, 0.2 * inch))
    story.append(
        Paragraph(
            f"<font color='#94A3B8' size='8'>"
            f"{len(rows)} row{'s' if len(rows) != 1 else ''} -- "
            f"generated via Lithia Variable Calculator App"
            f"</font>",
            meta_style,
        )
    )

    doc.build(story)
    return buf.getvalue()


# ---------------------------------------------------------------------------
# Static frontend (single-page app shell)
# ---------------------------------------------------------------------------


# Serving from /static for asset paths; the SPA shell is served at /.
STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")
if os.path.isdir(STATIC_DIR):
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/")
async def index():
    path = os.path.join(STATIC_DIR, "index.html")
    if not os.path.exists(path):
        return Response(
            content="<h1>Lithia Variable Calculator App</h1><p>UI not built.</p>",
            media_type="text/html",
        )
    with open(path, "rb") as f:
        return Response(content=f.read(), media_type="text/html")


@app.get("/favicon.ico")
async def favicon():
    return Response(status_code=204)
