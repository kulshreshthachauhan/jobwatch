"""Loads config.yaml, substitutes ${ENV_VARS}, and merges per-workspace overrides."""
import copy
import os
import re

import yaml
from dotenv import load_dotenv

_ENV = re.compile(r"\$\{([A-Za-z0-9_]+)\}")

DEFAULTS = {
    "app": {
        "base_url": "http://localhost:8000",
        "poll_interval_seconds": 60,
        "db_path": "jobwatch.db",
        "secret_key": "",
        "dashboard_users": {},
        "action_link_ttl_hours": 72,
    },
    "smtp": {
        "host": "smtp.office365.com",
        "port": 587,
        "username": "",
        "password": "",
        "from_addr": "",
        "use_tls": True,
        "dry_run": False,          # True = write emails to ./outbox instead of sending
        "outbox_dir": "outbox",
    },
    "defaults": {
        # Used when a job has no manual threshold, no health rule and too little history
        "max_runtime_minutes": 120,
        "warn_at_percent": 80,
        "adaptive": {"enabled": True, "min_runs": 3, "multiplier": 1.5, "floor_minutes": 15},
        "loop_detection": {"enabled": True, "max_runs_per_hour": 6},
        # Trigger types that need a one-time "is this intended?" approval
        "watched_triggers": ["PERIODIC", "FILE_ARRIVAL", "TABLE", "CONTINUOUS",
                             "CONTINUOUS_RESTART", "RUN_JOB_TASK"],
        # Optional policy: automatically cancel a run this many minutes after it crosses
        # its threshold. null = never auto-cancel (humans decide).
        "auto_cancel_grace_minutes": None,
        # On first connect, import this many days of run history (no alerts) for adaptive limits
        "backfill_days": 7,
        # Who gets alerts: "owner" = only the job's owner (tag > team tag > Databricks owner >
        # creator), leads only on escalation. "managers" = everyone with CAN_MANAGE (old behaviour).
        "routing": "owner",
        # If the owner doesn't act or click "I'm on it" within this many minutes, email the leads
        # (alert_emails). null = never escalate.
        "escalate_after_minutes": 30,
        # Lets an owner tag hold just a name: owner=kulshreshtha -> kulshreshtha@<domain>
        "default_email_domain": "",
        # Optional cost figures from system.billing (needs SELECT on system.billing + a SQL warehouse).
        # enabled: auto = try it, show "Not available (no system table access)" if it fails; false = off
        "cost": {"enabled": "auto", "warehouse_id": None, "refresh_minutes": 180},
    },
    # team tag -> emails, e.g. {"amagi-data": ["a@eucloid.com", "b@eucloid.com"]}
    "teams": {},
    "workspaces": [],
}


def _sub(v):
    if isinstance(v, str):
        return _ENV.sub(lambda m: os.environ.get(m.group(1), ""), v)
    if isinstance(v, dict):
        return {k: _sub(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_sub(x) for x in v]
    return v


def deep_merge(base, override):
    out = copy.deepcopy(base)
    for k, v in (override or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = deep_merge(out[k], v)
        else:
            out[k] = copy.deepcopy(v)
    return out


class ConfigError(ValueError):
    pass


def _clean_host(host):
    """Accepts a pasted browser URL and keeps only https://<host>."""
    from urllib.parse import urlparse
    h = host.strip()
    while h.lower().startswith("httpshttps"):
        h = h[5:]
    if "://" not in h:
        h = "https://" + h
    p = urlparse(h)
    return f"{p.scheme}://{p.netloc}"


def load_config(path="config.yaml", data=None):
    """Load config from a YAML file (or a dict, for tests)."""
    load_dotenv()
    if data is None:
        with open(path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}
    cfg = deep_merge(DEFAULTS, _sub(data))

    if not cfg["app"]["secret_key"]:
        raise ConfigError("app.secret_key is empty - set JOBWATCH_SECRET in .env")
    if not cfg["workspaces"]:
        raise ConfigError("No workspaces configured")

    names = set()
    for ws in cfg["workspaces"]:
        for key in ("name", "host", "auth"):
            if not ws.get(key):
                raise ConfigError(f"Workspace missing '{key}': {ws}")
        if ws["name"] in names:
            raise ConfigError(f"Duplicate workspace name: {ws['name']}")
        names.add(ws["name"])
        ws["host"] = _clean_host(ws["host"])
        emails = ws.get("alert_emails") or []
        if isinstance(emails, str):  # allow "a@x.com" or "a@x.com, b@y.com" without brackets
            emails = [e.strip() for e in emails.split(",") if e.strip()]
        ws["alert_emails"] = emails
        auth = ws["auth"]
        if auth.get("type", "pat") == "pat" and not auth.get("token"):
            raise ConfigError(f"Workspace '{ws['name']}': token is empty - check DATABRICKS_TOKEN in .env")
        ws.setdefault("use_job_permissions", True)
        ws.setdefault("expand_groups", False)
        ws["settings"] = deep_merge(cfg["defaults"], ws.get("overrides") or {})
        ws["teams"] = {str(k).lower(): v for k, v in deep_merge(cfg["teams"], ws.get("teams") or {}).items()}
    return cfg
