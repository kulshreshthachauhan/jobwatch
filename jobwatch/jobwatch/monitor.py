"""The monitoring engine: polls each workspace, applies thresholds, sends alerts, runs actions."""
import json
import re
import logging
import threading
from datetime import datetime
from html import escape

from .compute import describe_compute
from .databricks import DatabricksClient, DatabricksError
from .db import ACTIVE_STATES, now_ms
from .notifier import link, render_email
from .thresholds import fmt_duration, resolve_threshold
from .tokens import make_token

log = logging.getLogger("jobwatch.monitor")

HOUR_MS = 3600 * 1000
META_TTL_MS = HOUR_MS          # re-read job settings/permissions at most hourly
OVERLAP_MS = 5 * 60 * 1000     # re-scan window overlap so no run is missed between polls


def money(v, currency="USD"):
    sym = {"USD": "$", "EUR": "€", "GBP": "£", "INR": "₹"}.get(str(currency).upper(), str(currency) + " ")
    return f"{sym}{float(v or 0):,.2f}"


def fmt_time(ms):
    return datetime.fromtimestamp(ms / 1000).strftime("%d %b %Y, %H:%M:%S") if ms else "-"


def describe_trigger(settings):
    """Returns (has_active_trigger, human description) from job settings."""
    parts = []
    sch = settings.get("schedule")
    if sch and sch.get("pause_status") != "PAUSED":
        parts.append(f"schedule: {sch.get('quartz_cron_expression')} ({sch.get('timezone_id', 'UTC')})")
    trg = settings.get("trigger")
    if trg and trg.get("pause_status") != "PAUSED":
        if "file_arrival" in trg:
            parts.append(f"file arrival: {trg['file_arrival'].get('url')}")
        elif "table_update" in trg or "table" in trg:
            t = trg.get("table_update") or trg.get("table") or {}
            parts.append(f"table update: {', '.join(t.get('table_names', []))}")
        elif "periodic" in trg:
            p = trg["periodic"]
            parts.append(f"periodic: every {p.get('interval')} {str(p.get('unit', '')).lower()}")
        else:
            parts.append("trigger")
    cont = settings.get("continuous")
    if cont and cont.get("pause_status") != "PAUSED":
        parts.append("continuous")
    return bool(parts), "; ".join(parts)


class Monitor:
    def __init__(self, cfg, db, notifier, client_factory=None):
        self.cfg = cfg
        self.db = db
        self.notifier = notifier
        self.workspaces = {ws["name"]: ws for ws in cfg["workspaces"]}
        factory = client_factory or (lambda ws: DatabricksClient(ws["host"], ws["auth"]))
        self.clients = {n: factory(ws) for n, ws in self.workspaces.items()}
        self.secret = cfg["app"]["secret_key"]
        self.base_url = cfg["app"]["base_url"].rstrip("/")
        self.ttl = int(cfg["app"]["action_link_ttl_hours"]) * 3600
        self.last_error = {}
        self.cost_status = {}
        self.last_poll = {}
        self._stop = threading.Event()

    # ================= loop =================
    def run_forever(self):
        interval = int(self.cfg["app"]["poll_interval_seconds"])
        while not self._stop.is_set():
            self.poll_all()
            self._stop.wait(interval)

    def stop(self):
        self._stop.set()

    def poll_all(self):
        for name in self.workspaces:
            try:
                self.poll_workspace(name)
                self.last_error.pop(name, None)
            except Exception as e:
                log.exception("poll failed for %s", name)
                self.last_error[name] = str(e)
            self.last_poll[name] = now_ms()

    def poll_workspace(self, name):
        ws = self.workspaces[name]
        client = self.clients[name]
        now = now_ms()

        if not self.db.get_state(name, "bootstrapped"):
            self._bootstrap(name)
            return

        self._refresh_costs(name)   # every few hours; first, so alerts below can show cost
        last = int(self.db.get_state(name, "last_poll_ms", now - HOUR_MS))
        jobs_with_new_runs = set()
        triggered = {}

        # 1) every run that started since the last poll (catches short triggered runs too)
        for run in client.list_runs(start_time_from=last - OVERLAP_MS):
            is_new = not self.db.run_exists(name, run["run_id"])
            self.db.upsert_run(name, run)
            if is_new:
                self._on_new_run(name, run, triggered)
                if run.get("job_id"):
                    jobs_with_new_runs.add(run["job_id"])

        # 2) currently active runs -> runtime threshold checks
        active_ids = set()
        for run in client.list_runs(active_only=True):
            active_ids.add(run["run_id"])
            is_new = not self.db.run_exists(name, run["run_id"])
            self.db.upsert_run(name, run)
            if is_new:
                self._on_new_run(name, run, triggered)
            self._check_runtime(name, run)
        self._flush_triggers(name, triggered)

        # fill in owner / compute for jobs we only know from onboarding (a few per poll)
        for j in self.db.all("SELECT job_id FROM jobs WHERE workspace=? AND (owner_source IS NULL OR compute IS NULL) "
                             "LIMIT 20", (name,)):
            try:
                self._ensure_job(name, j["job_id"])
            except DatabricksError as e:
                log.warning("could not refresh job %s in %s: %s", j["job_id"], name, e)

        # 3) runs we thought were active but aren't any more -> record final state
        for r in self.db.open_runs(name):
            if r["run_id"] in active_ids:
                continue
            try:
                self.db.upsert_run(name, client.get_run(r["run_id"]))
            except DatabricksError as e:
                if e.status in (400, 404):
                    self.db.execute("UPDATE runs SET life_cycle_state='TERMINATED', result_state="
                                    "COALESCE(result_state,'UNKNOWN') WHERE workspace=? AND run_id=?",
                                    (name, r["run_id"]))
                else:
                    raise

        # 4) trigger-loop detection
        if ws["settings"]["loop_detection"].get("enabled"):
            for job_id in jobs_with_new_runs:
                self._check_loop(name, job_id)

        self._escalate(name)
        self.db.set_state(name, "last_poll_ms", now)

    # ================= onboarding =================
    def _bootstrap(self, name):
        """First time we see a workspace: record what's running, list every job that has an
        active trigger, mark them 'pending', and send ONE summary email instead of a flood."""
        ws = self.workspaces[name]
        client = self.clients[name]
        now = now_ms()
        # backfill recent history (no emails) so adaptive limits work from day one
        days = int(ws["settings"].get("backfill_days") or 0)
        if days:
            for run in client.list_runs(start_time_from=now - days * 24 * HOUR_MS):
                self.db.upsert_run(name, run)
        for run in client.list_runs(active_only=True):
            self.db.upsert_run(name, run)

        pending = []
        for job in client.list_jobs():
            settings = job.get("settings") or {}
            has, desc = describe_trigger(settings)
            if not has:
                continue
            self.db.upsert_job_meta(name, job["job_id"], settings.get("name") or f"job {job['job_id']}",
                                    True, desc, settings.get("timeout_seconds"), None, [])
            # force a full refresh (health rules, permissions) the first time it's needed
            self.db.execute("UPDATE jobs SET meta_refreshed=0 WHERE workspace=? AND job_id=?",
                            (name, job["job_id"]))
            if self.db.get_job(name, job["job_id"])["approval_status"] == "none":
                self.db.set_approval(name, job["job_id"], "pending")
            pending.append((job["job_id"], settings.get("name"), desc))

        if pending and ws["alert_emails"]:
            subject = f"[JobWatch] {name}: {len(pending)} job(s) with active triggers need review"
            for to in ws["alert_emails"]:
                rows = [("Workspace", escape(name)),
                        ("What to do", "Approve the triggers that are intended. Approved jobs stop "
                                       "sending trigger emails. Unapproved jobs email on every trigger.")]
                for job_id, jname, desc in pending:
                    rows.append((f"#{job_id}", f"<b>{escape(jname or '')}</b><br><span style='color:#666'>"
                                 f"{escape(desc)}</span><br>"
                                 f"{link(self._action_url('approve', name, job_id, None, to), 'Approve')} &nbsp; "
                                 f"{link(self._action_url('reject', name, job_id, None, to), 'Reject & pause')}"))
                html = render_email("info", f"{len(pending)} triggered job(s) found in {name}", rows,
                                     [("Open dashboard", self.base_url + "/", "#37474f")])
                self.notifier.send(to, subject, html)

        self.db.set_state(name, "bootstrapped", 1)
        self.db.set_state(name, "last_poll_ms", now)
        self.db.audit("system", "bootstrap", name, detail=f"{len(pending)} triggered jobs pending review")

    # ================= job metadata =================
    def _ensure_job(self, name, job_id, force=False):
        j = self.db.get_job(name, job_id)
        if (j and not force and j.get("owner_source") is not None and j.get("compute") is not None
                and now_ms() - (j.get("meta_refreshed") or 0) < META_TTL_MS):
            return j
        client = self.clients[name]
        try:
            job = client.get_job(job_id)
        except DatabricksError as e:
            if j:
                return j
            if e.status in (400, 403, 404):
                self.db.upsert_job_meta(name, job_id, f"job {job_id}", False, "", None, None, [], "unknown")
                return self.db.get_job(name, job_id)
            raise
        settings = job.get("settings") or {}
        has, desc = describe_trigger(settings)
        health = None
        for rule in (settings.get("health") or {}).get("rules", []) or []:
            if rule.get("metric") == "RUN_DURATION_SECONDS" and rule.get("op") == "GREATER_THAN":
                health = rule.get("value")
        owners, source = self._resolve_owners(name, job_id, job)
        self.db.upsert_job_meta(name, job_id, settings.get("name") or f"job {job_id}", has, desc,
                                settings.get("timeout_seconds"), health, owners, source)
        self.db.set_compute(name, job_id, describe_compute(settings))
        return self.db.get_job(name, job_id)

    def _emails_from(self, value, domain):
        out = []
        for part in re.split(r"[,;\s]+", str(value or "")):
            part = part.strip()
            if not part:
                continue
            if "@" not in part and domain:
                part = f"{part}@{domain}"
            if "@" in part:
                out.append(part)
        return out

    def _resolve_owners(self, name, job_id, job):
        """Who is responsible for this job? Returns (emails, source).
        Order: owner tag > team tag > Databricks owner (a person) > creator (a person).
        Service principals have no mailbox, so they are skipped."""
        ws = self.workspaces[name]
        settings = job.get("settings") or {}
        domain = ws["settings"].get("default_email_domain") or ""
        tags = {str(k).lower(): v for k, v in (settings.get("tags") or {}).items()}

        if ws["settings"].get("routing") == "managers":
            emails = self._job_recipients(name, job_id)
            return emails, "managers" if emails else "unknown"

        for key in ("jobwatch_owner", "owner", "owner_email"):
            emails = self._emails_from(tags.get(key), domain)
            if emails:
                return emails, f"tag '{key}'"
        team = str(tags.get("team") or tags.get("jobwatch_team") or "").lower()
        if team and ws["teams"].get(team):
            return list(ws["teams"][team]), f"team '{team}'"

        try:
            acl = self.clients[name].get_job_permissions(job_id).get("access_control_list", []) or []
        except DatabricksError as e:
            log.warning("cannot read permissions for job %s in %s: %s", job_id, name, e)
            acl = []
        for entry in acl:
            levels = {p.get("permission_level") for p in entry.get("all_permissions", []) or []}
            if "IS_OWNER" in levels and "@" in (entry.get("user_name") or ""):
                return [entry["user_name"]], "Databricks owner"
        creator = job.get("creator_user_name") or ""
        if "@" in creator:
            return [creator], "job creator"
        return [], "unknown"

    def _job_recipients(self, name, job_id):
        """Users with CAN_MANAGE / IS_OWNER on the job (optionally expanding groups)."""
        ws = self.workspaces[name]
        if not ws["use_job_permissions"]:
            return []
        client = self.clients[name]
        try:
            acl = client.get_job_permissions(job_id).get("access_control_list", []) or []
        except DatabricksError as e:
            log.warning("cannot read permissions for job %s in %s: %s", job_id, name, e)
            return []
        emails = []
        for entry in acl:
            levels = {p.get("permission_level") for p in entry.get("all_permissions", []) or []}
            if not levels & {"CAN_MANAGE", "IS_OWNER"}:
                continue
            if entry.get("user_name"):
                emails.append(entry["user_name"])
            elif entry.get("group_name") and ws["expand_groups"] and entry["group_name"] != "admins":
                try:
                    emails.extend(client.group_member_emails(entry["group_name"]))
                except DatabricksError as e:
                    log.warning("cannot expand group %s: %s", entry["group_name"], e)
        return [e for e in emails if e and "@" in e]

    def recipients(self, name, job):
        """Returns (emails, routed): the job's owners, or the leads if no owner is known."""
        owners = list((job or {}).get("recipients") or [])
        if owners:
            return owners, "owner"
        return list(self.workspaces[name]["alert_emails"]), "lead"

    def leads(self, name, exclude=()):
        ex = {e.lower() for e in exclude}
        return [e for e in self.workspaces[name]["alert_emails"] if e.lower() not in ex]

    def threshold_for(self, name, job):
        durations = self.db.successful_durations(name, job["job_id"]) if job else []
        return resolve_threshold(job, durations, self.workspaces[name]["settings"])

    # ================= cost (optional) =================
    COST_SQL = """
SELECT CAST(u.usage_metadata.job_id AS BIGINT)      AS job_id,
       CAST(u.usage_metadata.job_run_id AS BIGINT)  AS run_id,
       SUM(u.usage_quantity)                        AS dbus,
       SUM(u.usage_quantity * p.pricing.default)    AS list_cost,
       MAX(p.currency_code)                         AS currency,
       MAX(CAST(u.product_features.is_serverless AS INT)) AS is_serverless,
       MAX(u.product_features.performance_target)   AS performance_target,
       MAX(u.sku_name)                              AS sku
FROM system.billing.usage u
JOIN system.billing.list_prices p
  ON u.cloud = p.cloud AND u.sku_name = p.sku_name
 AND u.usage_start_time >= p.price_start_time
 AND (u.usage_end_time <= p.price_end_time OR p.price_end_time IS NULL)
WHERE u.billing_origin_product = 'JOBS'
  AND u.usage_metadata.job_run_id IS NOT NULL
  AND u.usage_date >= CURRENT_DATE() - INTERVAL 30 DAY
  {ws_filter}
GROUP BY 1, 2
"""

    def _cost_cfg(self, name):
        return self.workspaces[name]["settings"].get("cost") or {}

    def cost_state(self, name):
        if name not in self.cost_status:
            raw = self.db.get_state(name, "cost_status")
            self.cost_status[name] = json.loads(raw) if raw else {"ok": False, "msg": "Not checked yet"}
        return self.cost_status[name]

    def _set_cost_state(self, name, ok, msg):
        self.cost_status[name] = {"ok": ok, "msg": msg}
        self.db.set_state(name, "cost_status", json.dumps(self.cost_status[name]))

    def _refresh_costs(self, name, force=False):
        cfg = self._cost_cfg(name)
        if str(cfg.get("enabled", "auto")).lower() in ("false", "off", "0", "no"):
            self._set_cost_state(name, False, "Cost is turned off in config")
            return
        every = int(float(cfg.get("refresh_minutes") or 180) * 60 * 1000)
        last = int(self.db.get_state(name, "cost_refreshed_ms", 0) or 0)
        if not force and now_ms() - last < every:
            return
        self.db.set_state(name, "cost_refreshed_ms", now_ms())
        client = self.clients[name]
        try:
            wh = cfg.get("warehouse_id")
            if not wh:
                whs = client.list_warehouses()
                if not whs:
                    self._set_cost_state(name, False, "Not available (no SQL warehouse to read system tables)")
                    return
                whs.sort(key=lambda w: (w.get("state") != "RUNNING", not w.get("enable_serverless_compute")))
                wh = whs[0]["id"]
            ws_id = getattr(client, "workspace_id", None)
            ws_filter = f"AND CAST(u.workspace_id AS STRING) = '{int(ws_id)}'" if ws_id and str(ws_id).isdigit() else ""
            rows = client.run_sql(wh, self.COST_SQL.format(ws_filter=ws_filter))
        except DatabricksError as e:
            text = str(e).lower()
            if e.status in (401, 403) or "permission" in text or "not found" in text or "does not exist" in text:
                msg = "Not available (no system table access)"
            else:
                if "warehouse" in text or "quota" in text or e.status in (0, 400, 429, 500, 502, 503, 504):
                    msg = ("Not available right now (the SQL warehouse couldn't run the cost query; "
                           "it may be stopped, starting or out of quota). Retrying in 15 min.")
                else:
                    msg = f"Not available ({str(e)[:120]}). Retrying in 15 min."
                # temporary problem: try again in 15 minutes instead of waiting the full refresh interval
                self.db.set_state(name, "cost_refreshed_ms", now_ms() - every + 15 * 60 * 1000)
            log.info("cost refresh for %s: %s -> %s", name, e, msg)
            self._set_cost_state(name, False, msg)
            return
        except Exception as e:  # cost is optional: never let it break monitoring
            log.warning("cost refresh for %s failed: %s", name, e)
            self._set_cost_state(name, False, "Not available (could not read system tables)")
            return
        with self.db.lock:
            self.db.conn.execute("DELETE FROM run_costs WHERE workspace=?", (name,))
            self.db.conn.commit()
        for r in rows:
            if r.get("run_id") is not None:
                self.db.upsert_run_cost(name, r)
        self._set_cost_state(name, True, f"From system.billing, list price ({len(rows)} runs, last 30 days)")

    def cost_info(self, name, job, elapsed_s=None):
        """What to show in the Cost section for a job (and a running run, if elapsed_s is given)."""
        compute = json.loads((job or {}).get("compute") or "null") or {"label": "Unknown", "tasks": [], "tips": []}
        st = self.cost_state(name)
        out = {"compute": compute, "available": st["ok"], "status": st["msg"],
               "last": None, "total_30d": None, "per_hour": None, "so_far": None, "billing_mode": None}
        if not st["ok"] or not job:
            return out
        summ = self.db.job_cost_summary(name, job["job_id"], now_ms() - 30 * 24 * HOUR_MS)
        cur = (summ["last"] or {}).get("currency") or "USD"
        out.update(last=summ["last"] and money(summ["last"]["list_cost"], cur),
                   total_30d=summ["total_30d"] is not None and money(summ["total_30d"], cur) or None,
                   runs_30d=summ["runs_30d"],
                   per_hour=summ["per_hour"] and money(summ["per_hour"], cur))
        if summ["last"]:
            l = summ["last"]
            if l.get("is_serverless") == 1:
                pt = str(l.get("performance_target") or "").upper()
                out["billing_mode"] = "Serverless · " + ("Standard" if pt == "STANDARD" else "Performance optimized")
            elif l.get("is_serverless") == 0:
                out["billing_mode"] = "Classic compute" + (" · Photon" if "PHOTON" in str(l.get("sku") or "").upper() else "")
        if elapsed_s is not None and summ["per_hour"]:
            out["so_far"] = money(summ["per_hour"] * elapsed_s / 3600, cur)
        return out

    def _cost_rows(self, name, job, elapsed_s=None):
        """Email rows for the Cost section."""
        c = self.cost_info(name, job, elapsed_s)
        rows = [("Compute", escape(c["compute"]["label"]))]
        if c["available"]:
            if c["so_far"]:
                rows.append(("Cost so far", f"<b>~{c['so_far']}</b> (about {c['per_hour']}/hour, list price)"))
            elif c["last"]:
                rows.append(("Cost", f"Last run {c['last']} · last 30 days {c['total_30d']} (list price)"))
            else:
                rows.append(("Cost", "No cost history for this job yet"))
        else:
            rows.append(("Cost", escape(c["status"])))
        for tip in c["compute"].get("tips", []):
            rows.append(("Tip", escape(tip)))
        return rows

    # ================= rules =================
    def _on_new_run(self, name, run, batch):
        """Collect triggered runs of unapproved jobs; emails go out once per job per poll."""
        settings = self.workspaces[name]["settings"]
        trig, job_id = run.get("trigger"), run.get("job_id")
        if not job_id or trig not in settings["watched_triggers"]:
            return
        batch.setdefault(job_id, []).append(run)

    def _flush_triggers(self, name, batch):
        for job_id, runs in batch.items():
            job = self._ensure_job(name, job_id)
            if job["approval_status"] == "approved":
                continue
            runs.sort(key=lambda r: r.get("start_time") or 0)
            self._trigger_email(name, job, runs[-1], len(runs))

    def _trigger_email(self, name, job, run, count):
        job_id, trig = job["job_id"], run.get("trigger")
        status = job["approval_status"]
        if status == "none":
            self.db.set_approval(name, job_id, "pending")
        rejected = status == "rejected"
        jname = job["name"] or run.get("run_name")
        times = f" {count} times" if count > 1 else ""
        subject = (f"[UNEXPECTED trigger again] {jname} ({trig}){times} - {name}" if rejected
                   else f"[Approve trigger?] {jname} was triggered{times} ({trig}) - {name}")

        def build(to, extra):
            rows = [("Job", f"<b>{escape(jname)}</b> (#{job_id})"), ("Workspace", escape(name)),
                    ("Trigger type", escape(trig)), ("Trigger config", escape(job.get("trigger_desc") or "-")),
                    ("New runs since last check", str(count)),
                    ("Latest run started", fmt_time(run.get("start_time"))),
                    ("Run", link(run.get("run_page_url") or "", "Open in Databricks") if run.get("run_page_url") else "-")]
            if rejected:
                rows.insert(0, ("Note", "<b>This job's trigger was marked unexpected earlier but fired again.</b>"))
            buttons = [("Yes, intended - stop emailing", self._action_url("approve", name, job_id, run["run_id"], to), "#2e7d32"),
                       ("No - stop run & pause trigger", self._action_url("reject", name, job_id, run["run_id"], to), "#c62828"),
                       ("Stop this run only", self._action_url("cancel", name, job_id, run["run_id"], to), "#555")]
            return render_email("trigger", f"Was this trigger intended? - {jname}", rows + extra["rows"],
                                 buttons + extra["buttons"],
                                 "You get this email every time this job is triggered until someone approves it. "
                                 + extra["note"])

        self._alert(name, job, run["run_id"], "trigger", f"trigger:{name}:{run['run_id']}", subject, build)

    def _check_runtime(self, name, run):
        start, job_id, run_id = run.get("start_time"), run.get("job_id"), run["run_id"]
        lcs = (run.get("state") or {}).get("life_cycle_state") or (run.get("status") or {}).get("state")
        if not start or lcs not in ACTIVE_STATES:
            return
        settings = self.workspaces[name]["settings"]
        elapsed = (now_ms() - start) / 1000
        job = self._ensure_job(name, job_id) if job_id else None
        thr, src = self.threshold_for(name, job)
        warn = thr * float(settings["warn_at_percent"]) / 100
        level = "critical" if elapsed >= thr else ("warning" if elapsed >= warn else None)
        if not level:
            return
        jname = (job or {}).get("name") or run.get("run_name") or f"run {run_id}"

        if level == "critical":
            subject = f"[CRITICAL] {jname} running {fmt_duration(elapsed)} (limit {fmt_duration(thr)}) - {name}"
        else:
            subject = f"[Warning] {jname} at {int(elapsed / thr * 100)}% of its runtime limit - {name}"

        def build(to, extra):
            rows = [("Job", f"<b>{escape(jname)}</b>" + (f" (#{job_id})" if job_id else "")),
                    ("Workspace", escape(name)), ("Running for", f"<b>{fmt_duration(elapsed)}</b>"),
                    ("Limit", f"{fmt_duration(thr)} <span style='color:#888'>({escape(src)})</span>"),
                    ("Started", fmt_time(start)), ("Trigger", escape(run.get("trigger") or "-")),
                    ("Run", link(run.get("run_page_url"), "Open in Databricks") if run.get("run_page_url") else "-")]
            rows += self._cost_rows(name, job, elapsed)
            buttons = [("Stop this run", self._action_url("cancel", name, job_id, run_id, to), "#c62828"),
                       ("Open dashboard", self.base_url + "/", "#37474f")]
            return render_email(level, f"{'Runtime limit exceeded' if level == 'critical' else 'Approaching runtime limit'} - {jname}",
                                 rows + extra["rows"], buttons + extra["buttons"],
                                 "Wrong limit? Set a per-job limit in the dashboard. " + extra["note"])

        self._alert(name, job, run_id, level, f"{level}:{name}:{run_id}", subject, build)

        grace = settings.get("auto_cancel_grace_minutes")
        if grace is not None and elapsed >= thr + float(grace) * 60:
            key = f"autocancel:{name}:{run_id}"
            if self.db.record_alert(name, job_id, run_id, "autocancel", key, "auto-cancel", []):
                try:
                    self.cancel_run(name, run_id, "auto-policy", job_id)
                    msg = f"[Auto-stopped] {jname} after {fmt_duration(elapsed)} - {name}"
                    for to in self.recipients(name, job)[0]:
                        self.notifier.send(to, msg, render_email("critical", msg, [
                            ("Reason", f"Exceeded limit {fmt_duration(thr)} + {grace} min grace (auto-cancel policy)")]))
                except DatabricksError as e:
                    log.error("auto-cancel failed for %s/%s: %s", name, run_id, e)

    def _check_loop(self, name, job_id):
        lim = int(self.workspaces[name]["settings"]["loop_detection"]["max_runs_per_hour"])
        n = self.db.runs_since(name, job_id, now_ms() - HOUR_MS)
        if n <= lim:
            return
        job = self._ensure_job(name, job_id)
        jname = job["name"]
        subject = f"[Possible trigger loop] {jname} started {n} times in the last hour - {name}"

        def build(to, extra):
            rows = [("Job", f"<b>{escape(jname)}</b> (#{job_id})"), ("Workspace", escape(name)),
                    ("Runs in last hour", f"<b>{n}</b> (limit {lim})"),
                    ("Trigger config", escape(job.get("trigger_desc") or "-")),
                    ("Common cause", "A file-arrival/table trigger watching the same location the job writes to.")]
            buttons = [("Stop runs & pause trigger", self._action_url("reject", name, job_id, None, to), "#c62828"),
                       ("Open dashboard", self.base_url + "/", "#37474f")]
            return render_email("critical", f"Possible trigger loop - {jname}", rows + extra["rows"],
                                 buttons + extra["buttons"], extra["note"])

        self._alert(name, job, None, "loop", f"loop:{name}:{job_id}:{now_ms() // HOUR_MS}", subject, build)

    ESCALATING_KINDS = ("trigger", "critical", "loop")

    def _alert(self, name, job, run_id, kind, key, subject, build_html):
        recips, routed = self.recipients(name, job)
        job_id = (job or {}).get("job_id")
        if not self.db.record_alert(name, job_id, run_id, kind, key, subject, recips, routed):
            return False  # already alerted
        if not recips:
            log.warning("no recipients for alert %s (tag the job with an owner or set alert_emails for %s)", key, name)
            self.db.mark_alert_sent(key, False)
            return True
        src = (job or {}).get("owner_source") or ""
        if routed == "owner":
            prefix, note = "[YOUR JOB] ", f"You're getting this because you own this job ({src})."
        else:
            prefix, note = "[OWNER UNKNOWN] ", ("No owner found for this job, so it came to the project lead. "
                                                "Add an 'owner' tag to the job in Databricks.")
        mins = self.workspaces[name]["settings"].get("escalate_after_minutes")
        esc = kind in self.ESCALATING_KINDS and routed == "owner" and mins is not None and self.leads(name, recips)
        if esc:
            note += f" If nobody responds within {mins} min, the project lead is notified."
        ok = True
        for to in recips:
            extra = {"rows": [], "note": note,
                     "buttons": [("I'm on it", self._action_url("ack", name, job_id, run_id, to, key), "#1f5fbf")]}
            ok = self.notifier.send(to, prefix + subject, build_html(to, extra)) and ok
        self.db.mark_alert_sent(key, ok)
        return True

    def _escalate(self, name):
        """Send unanswered owner alerts to the project leads after escalate_after_minutes."""
        mins = self.workspaces[name]["settings"].get("escalate_after_minutes")
        if mins is None:
            return
        cutoff = now_ms() - int(float(mins) * 60 * 1000)
        q = ",".join("?" * len(self.ESCALATING_KINDS))
        rows = self.db.all(f"SELECT * FROM alerts WHERE workspace=? AND routed='owner' AND acked_by IS NULL "
                           f"AND COALESCE(escalated,0)=0 AND created<=? AND kind IN ({q})",
                           (name, cutoff, *self.ESCALATING_KINDS))
        for a in rows:
            job = self.db.get_job(name, a["job_id"]) if a["job_id"] else None
            if not self._still_needs_attention(name, a, job):
                self.db.execute("UPDATE alerts SET escalated=2 WHERE id=?", (a["id"],))  # resolved by itself
                continue
            owners = json.loads(a["recipients"] or "[]")
            leads = self.leads(name, exclude=owners)
            self.db.execute("UPDATE alerts SET escalated=1 WHERE id=?", (a["id"],))
            if not leads:
                continue
            age = fmt_duration((now_ms() - a["created"]) / 1000)
            subject = f"[ESCALATION - no response in {age}] {a['message']}"
            for to in leads:
                rows_ = [("Alert", escape(a["message"])), ("Owner(s)", escape(", ".join(owners))),
                         ("Sent to owner", fmt_time(a["created"]) + f" ({age} ago)"),
                         ("Owner response", "<b>none yet</b>")]
                buttons = []
                if a["kind"] == "critical" and a["run_id"]:
                    buttons.append(("Stop this run", self._action_url("cancel", name, a["job_id"], a["run_id"], to), "#c62828"))
                elif a["job_id"]:
                    buttons.append(("Stop runs & pause trigger", self._action_url("reject", name, a["job_id"], None, to), "#c62828"))
                buttons.append(("I'm on it", self._action_url("ack", name, a["job_id"], a["run_id"], to, a["dedupe_key"]), "#1f5fbf"))
                buttons.append(("Open dashboard", self.base_url + "/", "#37474f"))
                self.notifier.send(to, subject, render_email("critical", "Owner hasn't responded - please check", rows_, buttons,
                                                             "You're getting this as the project lead for this workspace."))
            self.db.audit("system", "escalate", name, a["job_id"], a["run_id"], detail=f"to {', '.join(leads)}")

    def _still_needs_attention(self, name, alert, job):
        if alert["kind"] == "critical":
            r = self.db.one("SELECT life_cycle_state FROM runs WHERE workspace=? AND run_id=?", (name, alert["run_id"]))
            return bool(r) and r["life_cycle_state"] in ACTIVE_STATES
        status = (job or {}).get("approval_status")
        if alert["kind"] == "trigger":
            return status not in ("approved", "rejected")
        if alert["kind"] == "loop":
            return status != "rejected"
        return True

    def _action_url(self, act, name, job_id, run_id, to, key=None):
        payload = {"act": act, "ws": name, "job": job_id, "run": run_id, "to": to}
        if key:
            payload["key"] = key
        tok = make_token(self.secret, payload, self.ttl)
        return f"{self.base_url}/a/{tok}"

    # ================= actions (dashboard + email) =================
    def cancel_run(self, name, run_id, actor, job_id=None):
        self.clients[name].cancel_run(run_id)
        self.db.execute("UPDATE runs SET life_cycle_state='TERMINATING' WHERE workspace=? AND run_id=?",
                        (name, run_id))
        self.db.audit(actor, "cancel_run", name, job_id, run_id)
        self.db.ack_alerts(actor, name, run_id=run_id)

    def approve_job(self, name, job_id, actor):
        self._ensure_job(name, job_id)
        self.db.set_approval(name, job_id, "approved", actor)
        self.db.audit(actor, "approve_trigger", name, job_id)
        self.db.ack_alerts(actor, name, job_id=job_id)

    def reset_approval(self, name, job_id, actor):
        self.db.set_approval(name, job_id, "pending", actor)
        self.db.audit(actor, "reset_approval", name, job_id)

    def reject_job(self, name, job_id, actor):
        """Mark trigger as unexpected: cancel its active runs and pause its schedule/trigger."""
        client = self.clients[name]
        self._ensure_job(name, job_id)
        cancelled = []
        for run in client.list_runs(active_only=True):
            if run.get("job_id") == job_id:
                try:
                    client.cancel_run(run["run_id"])
                    cancelled.append(run["run_id"])
                except DatabricksError as e:
                    log.error("cancel %s failed: %s", run["run_id"], e)
        settings = (client.get_job(job_id).get("settings") or {})
        new = {k: dict(settings[k], pause_status="PAUSED")
               for k in ("schedule", "trigger", "continuous") if settings.get(k)}
        if new:
            client.update_job(job_id, new)
        self.db.set_approval(name, job_id, "rejected", actor)
        self._ensure_job(name, job_id, force=True)
        detail = f"cancelled runs {cancelled or 'none'}; paused {', '.join(new) or 'nothing'}"
        self.db.audit(actor, "reject_trigger", name, job_id, detail=detail)
        self.db.ack_alerts(actor, name, job_id=job_id)
        return detail

    def ack_alert(self, name, key, actor, job_id=None, run_id=None):
        """'I'm on it' - the person takes ownership; stops escalation for this alert."""
        a = self.db.get_alert(key) if key else None
        if a and a["acked_by"]:
            return f"Already being handled by {a['acked_by']}."
        if key:
            self.db.ack_alerts(actor, dedupe_key=key)
        elif run_id is not None:
            self.db.ack_alerts(actor, name, run_id=run_id)
        elif job_id is not None:
            self.db.ack_alerts(actor, name, job_id=job_id)
        self.db.audit(actor, "ack_alert", name, job_id, run_id, detail=key or "")
        return "Thanks - you're marked as handling this. It won't be escalated."

    def set_threshold(self, name, job_id, minutes, actor):
        self.db.set_threshold(name, job_id, minutes)
        self.db.audit(actor, "set_threshold", name, job_id, detail=f"{minutes} min" if minutes else "cleared")

    # ================= dashboard data =================
    def snapshot(self):
        now = now_ms()
        active = []
        for name in self.workspaces:
            for r in self.db.open_runs(name):
                job = self.db.get_job(name, r["job_id"]) if r["job_id"] else None
                thr, src = self.threshold_for(name, job)
                elapsed = (now - (r["start_time"] or now)) / 1000
                ci = self.cost_info(name, job, elapsed)
                active.append(dict(r, job_name=(job or {}).get("name") or r["run_name"], elapsed=elapsed, cost=ci,
                                   elapsed_fmt=fmt_duration(elapsed), threshold_fmt=fmt_duration(thr),
                                   threshold_src=src, pct=min(999, int(elapsed / thr * 100)) if thr else 0,
                                   started_fmt=fmt_time(r["start_time"])))
        active.sort(key=lambda x: -x["pct"])
        jobs = self.db.all("SELECT * FROM jobs ORDER BY CASE approval_status WHEN 'pending' THEN 0 "
                           "WHEN 'rejected' THEN 1 ELSE 2 END, workspace, name")
        for j in jobs:
            j["recipients"] = json.loads(j.get("recipients") or "[]")
            thr, src = self.threshold_for(j["workspace"], j)
            j["threshold_fmt"], j["threshold_src"] = fmt_duration(thr), src
            j["runs_last_hour"] = self.db.runs_since(j["workspace"], j["job_id"], now - HOUR_MS)
            j["cost"] = self.cost_info(j["workspace"], j)
        alerts = self.db.all("SELECT * FROM alerts WHERE kind!='autocancel' ORDER BY id DESC LIMIT 30")
        for a in alerts:
            a["created_fmt"] = fmt_time(a["created"])
            a["recipients_list"] = json.loads(a.get("recipients") or "[]")
        audit = self.db.all("SELECT * FROM audit ORDER BY id DESC LIMIT 30")
        for a in audit:
            a["ts_fmt"] = fmt_time(a["ts"])
        status = [{"name": n, "host": ws["host"], "error": self.last_error.get(n), "cost": self.cost_state(n),
                   "last_poll": fmt_time(self.last_poll.get(n))} for n, ws in self.workspaces.items()]
        return {"active": active, "jobs": jobs, "alerts": alerts, "audit": audit, "workspaces": status,
                "pending_count": sum(1 for j in jobs if j["approval_status"] == "pending"),
                "over_count": sum(1 for a in active if a["pct"] >= 100)}
