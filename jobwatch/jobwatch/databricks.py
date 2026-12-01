"""Minimal Databricks REST client. Only uses Jobs + Permissions APIs (no system tables needed).

Permissions the token/service principal needs in the client workspace:
  - CAN_VIEW on jobs to monitor (to list runs / read settings / read permissions)
  - CAN_MANAGE_RUN to cancel runs, CAN_MANAGE to pause triggers on "reject"
"""
import logging
import time

import requests

log = logging.getLogger("jobwatch.databricks")


class DatabricksError(Exception):
    def __init__(self, status, message):
        super().__init__(f"HTTP {status}: {message}")
        self.status = status


class DatabricksClient:
    def __init__(self, host, auth, timeout=30):
        self.host = host.rstrip("/")
        self.auth = auth or {}
        self.timeout = timeout
        self.session = requests.Session()
        self._oauth_token = None
        self._oauth_exp = 0
        self.workspace_id = None   # filled from the X-Databricks-Org-Id response header

    # ---------- auth ----------
    def _bearer(self):
        kind = self.auth.get("type", "pat")
        if kind == "pat":
            return self.auth["token"]
        if kind == "oauth_m2m":  # service principal client-credentials flow
            if not self._oauth_token or time.time() > self._oauth_exp - 60:
                r = self.session.post(
                    f"{self.host}/oidc/v1/token",
                    data={"grant_type": "client_credentials", "scope": "all-apis"},
                    auth=(self.auth["client_id"], self.auth["client_secret"]),
                    timeout=self.timeout)
                if r.status_code != 200:
                    raise DatabricksError(r.status_code, f"OAuth token request failed: {r.text[:200]}")
                body = r.json()
                self._oauth_token = body["access_token"]
                self._oauth_exp = time.time() + int(body.get("expires_in", 3600))
            return self._oauth_token
        raise ValueError(f"Unknown auth type: {kind}")

    def _req(self, method, path, params=None, json=None, retries=3):
        url = f"{self.host}{path}"
        for attempt in range(retries):
            try:
                r = self.session.request(method, url, params=params, json=json, timeout=self.timeout,
                                         headers={"Authorization": f"Bearer {self._bearer()}"})
            except requests.RequestException as e:
                if attempt == retries - 1:
                    raise DatabricksError(0, str(e))
                time.sleep(2 ** attempt)
                continue
            if r.status_code in (429, 500, 502, 503, 504) and attempt < retries - 1:
                time.sleep(int(r.headers.get("Retry-After", 2 ** attempt)))
                continue
            if not self.workspace_id and r.headers.get("X-Databricks-Org-Id"):
                self.workspace_id = r.headers.get("X-Databricks-Org-Id")
            if r.status_code >= 400:
                try:
                    msg = r.json().get("message", r.text)
                except ValueError:
                    msg = r.text
                raise DatabricksError(r.status_code, msg[:300])
            return r.json() if r.content else {}
        raise DatabricksError(0, "retries exhausted")

    # ---------- runs ----------
    def list_runs(self, active_only=False, start_time_from=None, max_pages=40):
        params = {"limit": 25}
        if active_only:
            params["active_only"] = "true"
        if start_time_from:
            params["start_time_from"] = int(start_time_from)
        for _ in range(max_pages):
            body = self._req("GET", "/api/2.1/jobs/runs/list", params=params)
            for run in body.get("runs", []) or []:
                yield run
            token = body.get("next_page_token")
            if not body.get("has_more") or not token:
                return
            params["page_token"] = token

    def get_run(self, run_id):
        return self._req("GET", "/api/2.1/jobs/runs/get", params={"run_id": run_id})

    def cancel_run(self, run_id):
        return self._req("POST", "/api/2.1/jobs/runs/cancel", json={"run_id": run_id})

    # ---------- jobs ----------
    def list_jobs(self, max_pages=200):
        params = {"limit": 100}
        for _ in range(max_pages):
            body = self._req("GET", "/api/2.1/jobs/list", params=params)
            for job in body.get("jobs", []) or []:
                yield job
            token = body.get("next_page_token")
            if not body.get("has_more") or not token:
                return
            params["page_token"] = token

    def get_job(self, job_id):
        return self._req("GET", "/api/2.1/jobs/get", params={"job_id": job_id})

    def update_job(self, job_id, new_settings):
        return self._req("POST", "/api/2.1/jobs/update",
                         json={"job_id": job_id, "new_settings": new_settings})

    def get_job_permissions(self, job_id):
        return self._req("GET", f"/api/2.0/permissions/jobs/{job_id}")

    def group_member_emails(self, group_name):
        body = self._req("GET", "/api/2.0/preview/scim/v2/Groups",
                         params={"filter": f'displayName eq "{group_name}"'})
        emails = []
        for g in body.get("Resources", []) or []:
            for m in g.get("members", []) or []:
                ref = m.get("$ref", "")
                if ref.startswith("Users/"):
                    u = self._req("GET", f"/api/2.0/preview/scim/v2/{ref}")
                    emails.append(u.get("userName"))
        return [e for e in emails if e]

    # ---------- SQL (only used for the optional cost feature) ----------
    def list_warehouses(self):
        return self._req("GET", "/api/2.0/sql/warehouses").get("warehouses", []) or []

    def run_sql(self, warehouse_id, statement, timeout_s=120):
        """Runs a SQL statement on a warehouse; returns a list of dict rows."""
        body = self._req("POST", "/api/2.0/sql/statements", json={
            "statement": statement, "warehouse_id": warehouse_id, "wait_timeout": "30s",
            "disposition": "INLINE", "format": "JSON_ARRAY", "on_wait_timeout": "CONTINUE"})
        deadline = time.time() + timeout_s
        while (body.get("status") or {}).get("state") in ("PENDING", "RUNNING"):
            if time.time() > deadline:
                raise DatabricksError(0, "SQL statement timed out")
            time.sleep(3)
            body = self._req("GET", f"/api/2.0/sql/statements/{body['statement_id']}")
        status = body.get("status") or {}
        if status.get("state") != "SUCCEEDED":
            err = status.get("error") or {}
            raise DatabricksError(403 if "PERMISSION" in str(err.get("error_code", "")).upper()
                                  or "INSUFFICIENT" in str(err.get("error_code", "")).upper() else 400,
                                  err.get("message") or status.get("state") or "SQL failed")
        cols = [c["name"] for c in ((body.get("manifest") or {}).get("schema") or {}).get("columns", [])]
        rows = ((body.get("result") or {}).get("data_array")) or []
        return [dict(zip(cols, r)) for r in rows]
