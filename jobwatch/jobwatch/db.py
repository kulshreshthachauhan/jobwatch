"""SQLite storage: run history, job metadata/approvals, alerts (deduped), audit log."""
import json
import sqlite3
import threading
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    workspace TEXT NOT NULL, run_id INTEGER NOT NULL, job_id INTEGER, run_name TEXT,
    trigger TEXT, start_time INTEGER, end_time INTEGER, life_cycle_state TEXT,
    result_state TEXT, run_page_url TEXT, creator TEXT, last_seen INTEGER,
    PRIMARY KEY (workspace, run_id)
);
CREATE INDEX IF NOT EXISTS ix_runs_job ON runs(workspace, job_id, start_time);
CREATE TABLE IF NOT EXISTS jobs (
    workspace TEXT NOT NULL, job_id INTEGER NOT NULL, name TEXT,
    has_trigger INTEGER DEFAULT 0, trigger_desc TEXT, timeout_seconds INTEGER,
    health_seconds INTEGER, recipients TEXT DEFAULT '[]',
    threshold_override_min REAL,
    approval_status TEXT DEFAULT 'none',   -- none | pending | approved | rejected
    approval_by TEXT, approval_at INTEGER, meta_refreshed INTEGER DEFAULT 0,
    PRIMARY KEY (workspace, job_id)
);
CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT, workspace TEXT, job_id INTEGER, run_id INTEGER,
    kind TEXT, dedupe_key TEXT UNIQUE, message TEXT, recipients TEXT, created INTEGER,
    sent INTEGER DEFAULT 0
);
CREATE TABLE IF NOT EXISTS audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER, actor TEXT, action TEXT,
    workspace TEXT, job_id INTEGER, run_id INTEGER, detail TEXT
);
CREATE TABLE IF NOT EXISTS run_costs (
    workspace TEXT NOT NULL, run_id INTEGER NOT NULL, job_id INTEGER, dbus REAL, list_cost REAL,
    currency TEXT, is_serverless INTEGER, performance_target TEXT, sku TEXT, refreshed INTEGER,
    PRIMARY KEY (workspace, run_id)
);
CREATE TABLE IF NOT EXISTS state (
    workspace TEXT NOT NULL, key TEXT NOT NULL, value TEXT,
    PRIMARY KEY (workspace, key)
);
"""

ACTIVE_STATES = {"PENDING", "QUEUED", "RUNNING", "TERMINATING", "BLOCKED", "WAITING_FOR_RETRY"}


def now_ms():
    return int(time.time() * 1000)


class DB:
    def __init__(self, path):
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.lock = threading.RLock()
        with self.lock:
            self.conn.executescript(SCHEMA)
            self._migrate()
            self.conn.commit()

    def _migrate(self):
        """Add columns introduced after v1 so existing jobwatch.db files keep working."""
        wanted = {"jobs": [("owner_source", "TEXT"), ("compute", "TEXT")],
                  "alerts": [("acked_by", "TEXT"), ("acked_at", "INTEGER"),
                             ("escalated", "INTEGER DEFAULT 0"), ("routed", "TEXT")]}
        for table, cols in wanted.items():
            have = {r[1] for r in self.conn.execute(f"PRAGMA table_info({table})").fetchall()}
            for col, typ in cols:
                if col not in have:
                    self.conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {typ}")

    def execute(self, sql, params=()):
        with self.lock:
            cur = self.conn.execute(sql, params)
            self.conn.commit()
            return cur

    def all(self, sql, params=()):
        with self.lock:
            return [dict(r) for r in self.conn.execute(sql, params).fetchall()]

    def one(self, sql, params=()):
        with self.lock:
            r = self.conn.execute(sql, params).fetchone()
            return dict(r) if r else None

    # ---- state ----
    def get_state(self, ws, key, default=None):
        r = self.one("SELECT value FROM state WHERE workspace=? AND key=?", (ws, key))
        return r["value"] if r else default

    def set_state(self, ws, key, value):
        self.execute("INSERT INTO state(workspace,key,value) VALUES(?,?,?) "
                     "ON CONFLICT(workspace,key) DO UPDATE SET value=excluded.value",
                     (ws, key, str(value)))

    # ---- runs ----
    def run_exists(self, ws, run_id):
        return self.one("SELECT 1 AS x FROM runs WHERE workspace=? AND run_id=?", (ws, run_id)) is not None

    def upsert_run(self, ws, run):
        state = run.get("state") or {}
        lcs = state.get("life_cycle_state") or (run.get("status") or {}).get("state")
        res = state.get("result_state")
        end = run.get("end_time") or None
        if end == 0:
            end = None
        self.execute(
            """INSERT INTO runs(workspace,run_id,job_id,run_name,trigger,start_time,end_time,
                   life_cycle_state,result_state,run_page_url,creator,last_seen)
               VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(workspace,run_id) DO UPDATE SET
                   end_time=COALESCE(excluded.end_time, runs.end_time),
                   life_cycle_state=excluded.life_cycle_state,
                   result_state=COALESCE(excluded.result_state, runs.result_state),
                   run_name=COALESCE(excluded.run_name, runs.run_name),
                   last_seen=excluded.last_seen""",
            (ws, run["run_id"], run.get("job_id"), run.get("run_name"), run.get("trigger"),
             run.get("start_time"), end, lcs, res, run.get("run_page_url"),
             run.get("creator_user_name"), now_ms()))

    def open_runs(self, ws):
        q = ",".join("?" * len(ACTIVE_STATES))
        return self.all(f"SELECT * FROM runs WHERE workspace=? AND life_cycle_state IN ({q})",
                        (ws, *ACTIVE_STATES))

    def successful_durations(self, ws, job_id, limit=30):
        rows = self.all(
            """SELECT (end_time-start_time)/1000.0 AS d FROM runs
               WHERE workspace=? AND job_id=? AND result_state='SUCCESS'
                 AND end_time IS NOT NULL AND start_time IS NOT NULL
               ORDER BY start_time DESC LIMIT ?""", (ws, job_id, limit))
        return [r["d"] for r in rows if r["d"] and r["d"] > 0]

    def runs_since(self, ws, job_id, since_ms):
        r = self.one("SELECT COUNT(*) AS n FROM runs WHERE workspace=? AND job_id=? AND start_time>=?",
                     (ws, job_id, since_ms))
        return r["n"]

    # ---- jobs ----
    def get_job(self, ws, job_id):
        j = self.one("SELECT * FROM jobs WHERE workspace=? AND job_id=?", (ws, job_id))
        if j:
            j["recipients"] = json.loads(j.get("recipients") or "[]")
        return j

    def upsert_job_meta(self, ws, job_id, name, has_trigger, trigger_desc, timeout_seconds,
                        health_seconds, recipients, owner_source=None):
        uniq = []
        for e in recipients:
            if e.lower() not in {u.lower() for u in uniq}:
                uniq.append(e)
        self.execute(
            """INSERT INTO jobs(workspace,job_id,name,has_trigger,trigger_desc,timeout_seconds,
                   health_seconds,recipients,owner_source,meta_refreshed) VALUES(?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(workspace,job_id) DO UPDATE SET name=excluded.name,
                   has_trigger=excluded.has_trigger, trigger_desc=excluded.trigger_desc,
                   timeout_seconds=excluded.timeout_seconds, health_seconds=excluded.health_seconds,
                   recipients=excluded.recipients, owner_source=excluded.owner_source,
                   meta_refreshed=excluded.meta_refreshed""",
            (ws, job_id, name, int(bool(has_trigger)), trigger_desc, timeout_seconds,
             health_seconds, json.dumps(uniq), owner_source, now_ms()))

    def set_approval(self, ws, job_id, status, actor=None):
        self.execute("UPDATE jobs SET approval_status=?, approval_by=?, approval_at=? "
                     "WHERE workspace=? AND job_id=?", (status, actor, now_ms(), ws, job_id))

    def set_threshold(self, ws, job_id, minutes):
        self.execute("UPDATE jobs SET threshold_override_min=? WHERE workspace=? AND job_id=?",
                     (minutes, ws, job_id))

    # ---- alerts / audit ----
    def record_alert(self, ws, job_id, run_id, kind, dedupe_key, message, recipients, routed=None):
        """Returns True if this alert is new (not a duplicate). routed = 'owner' | 'lead' | None."""
        try:
            self.execute("INSERT INTO alerts(workspace,job_id,run_id,kind,dedupe_key,message,"
                         "recipients,created,routed) VALUES(?,?,?,?,?,?,?,?,?)",
                         (ws, job_id, run_id, kind, dedupe_key, message,
                          json.dumps(recipients), now_ms(), routed))
            return True
        except sqlite3.IntegrityError:
            return False

    def get_alert(self, dedupe_key):
        return self.one("SELECT * FROM alerts WHERE dedupe_key=?", (dedupe_key,))

    def ack_alerts(self, actor, ws=None, job_id=None, run_id=None, dedupe_key=None):
        """Mark open alerts as handled so they don't escalate."""
        if dedupe_key:
            where, params = "dedupe_key=?", [dedupe_key]
        elif run_id is not None:
            where, params = "workspace=? AND run_id=?", [ws, run_id]
        else:
            where, params = "workspace=? AND job_id=?", [ws, job_id]
        self.execute(f"UPDATE alerts SET acked_by=?, acked_at=? WHERE acked_by IS NULL AND {where}",
                     (actor, now_ms(), *params))

    def mark_alert_sent(self, dedupe_key, ok=True):
        self.execute("UPDATE alerts SET sent=? WHERE dedupe_key=?", (1 if ok else -1, dedupe_key))

    def audit(self, actor, action, ws, job_id=None, run_id=None, detail=""):
        self.execute("INSERT INTO audit(ts,actor,action,workspace,job_id,run_id,detail) "
                     "VALUES(?,?,?,?,?,?,?)", (now_ms(), actor, action, ws, job_id, run_id, detail))

    # ---- cost (optional, from system.billing) ----
    def set_compute(self, ws, job_id, compute):
        self.execute("UPDATE jobs SET compute=? WHERE workspace=? AND job_id=?",
                     (json.dumps(compute), ws, job_id))

    def upsert_run_cost(self, ws, row):
        self.execute(
            """INSERT INTO run_costs(workspace,run_id,job_id,dbus,list_cost,currency,is_serverless,
                   performance_target,sku,refreshed) VALUES(?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(workspace,run_id) DO UPDATE SET dbus=excluded.dbus, list_cost=excluded.list_cost,
                   currency=excluded.currency, is_serverless=excluded.is_serverless,
                   performance_target=excluded.performance_target, sku=excluded.sku, refreshed=excluded.refreshed""",
            (ws, int(row["run_id"]), int(row["job_id"]) if row.get("job_id") is not None else None,
             float(row.get("dbus") or 0), float(row.get("list_cost") or 0), row.get("currency") or "USD",
             int(row["is_serverless"]) if row.get("is_serverless") not in (None, "") else None,
             row.get("performance_target"), row.get("sku"), now_ms()))

    def job_cost_summary(self, ws, job_id, since_ms):
        """Last finished run's cost, 30-day total, and cost per hour (for live estimates)."""
        last = self.one("""SELECT c.list_cost, c.currency, c.is_serverless, c.performance_target, c.sku
                           FROM run_costs c JOIN runs r ON r.workspace=c.workspace AND r.run_id=c.run_id
                           WHERE c.workspace=? AND c.job_id=? ORDER BY r.start_time DESC LIMIT 1""", (ws, job_id))
        if not last:
            last = self.one("""SELECT list_cost, currency, is_serverless, performance_target, sku FROM run_costs
                               WHERE workspace=? AND job_id=? ORDER BY run_id DESC LIMIT 1""", (ws, job_id))
        total = self.one("SELECT SUM(list_cost) AS t, COUNT(*) AS n FROM run_costs WHERE workspace=? AND job_id=?",
                         (ws, job_id))
        rate = self.one("""SELECT SUM(c.list_cost) AS cost, SUM((r.end_time-r.start_time)/3600000.0) AS hours
                           FROM run_costs c JOIN runs r ON r.workspace=c.workspace AND r.run_id=c.run_id
                           WHERE c.workspace=? AND c.job_id=? AND r.end_time IS NOT NULL AND r.start_time IS NOT NULL
                             AND r.end_time > r.start_time""", (ws, job_id))
        per_hour = (rate["cost"] / rate["hours"]) if rate and rate["hours"] else None
        return {"last": last, "total_30d": (total or {}).get("t"), "runs_30d": (total or {}).get("n") or 0,
                "per_hour": per_hour}
