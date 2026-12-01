"""End-to-end tests: real HTTP client against the mock Databricks workspace."""
import os
import re
import socket
import sys
import threading
import time

import pytest
import requests
import uvicorn
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from jobwatch.config import load_config  # noqa: E402
from jobwatch.db import DB  # noqa: E402
from jobwatch.monitor import Monitor  # noqa: E402
from jobwatch.thresholds import p95, resolve_threshold  # noqa: E402
from jobwatch.tokens import make_token, read_token  # noqa: E402
from jobwatch.web import create_app  # noqa: E402
from tools.mock_databricks import build_app  # noqa: E402


class CaptureNotifier:
    def __init__(self):
        self.sent = []

    def send(self, to, subject, html):
        self.sent.append((to, subject, html))
        return True

    def subjects(self, contains=""):
        return [s for _, s, _ in self.sent if contains in s]

    def clear(self):
        self.sent.clear()


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


@pytest.fixture()
def env(tmp_path):
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(build_app(), host="127.0.0.1", port=port, log_level="error"))
    t = threading.Thread(target=server.run, daemon=True)
    t.start()
    for _ in range(50):
        if server.started:
            break
        time.sleep(0.1)
    mock = f"http://127.0.0.1:{port}"
    cfg = load_config(data={
        "app": {"secret_key": "test-secret", "db_path": str(tmp_path / "t.db"), "base_url": "http://jw"},
        "defaults": {"default_email_domain": "eucloid.com"},
        "teams": {"amagi-data": ["t1@eucloid.com", "t2@eucloid.com"]},
        "workspaces": [{"name": "client-a", "host": mock, "auth": {"type": "pat", "token": "dapi-x"},
                        "alert_emails": ["lead@eucloid.com"]}],
    })
    notifier = CaptureNotifier()
    mon = Monitor(cfg, DB(cfg["app"]["db_path"]), notifier)
    yield mon, notifier, mock
    server.should_exit = True


def poll(mon):
    mon.poll_all()
    assert not mon.last_error, mon.last_error


def test_full_flow(env):
    mon, mail, mock = env

    # --- 1. onboarding: one summary email, triggered jobs pending, history imported ---
    poll(mon)
    assert len(mail.sent) == 1 and "3 job(s) with active triggers" in mail.sent[0][1]
    statuses = {j["job_id"]: j["approval_status"] for j in mon.db.all("SELECT * FROM jobs")}
    assert statuses == {101: "pending", 102: "pending", 104: "pending"}
    assert len(mon.db.successful_durations("client-a", 104)) == 6
    mail.clear()

    # --- 2. runtime checks ---
    poll(mon)
    crit = mail.subjects("[CRITICAL]")
    assert any("nightly_sales_etl" in s and "limit 2h 00m" in s for s in crit)       # default limit
    assert any("hourly_kpi_refresh" in s and "limit 16m 30s" in s for s in crit)     # adaptive p95(11m)*1.5
    assert any("dev_converted_notebook" in s for s in mail.subjects("[Warning]"))    # 100/120 = 83%
    to_101 = {to for to, s, _ in mail.sent if "nightly_sales_etl" in s}
    assert to_101 == {"abhishek.suman@eucloid.com"}                                  # owner only, not the lead
    assert all(s.startswith("[YOUR JOB]") for s in mail.subjects())
    mail.clear()
    poll(mon)
    assert mail.sent == []                                                           # deduped

    # --- 3. trigger approval flow ---
    requests.post(f"{mock}/mock/trigger/102")
    poll(mon)
    assert [to for to, s, _ in mail.sent if "[Approve trigger?] file_ingest_raw" in s] == ["data-eng@eucloid.com"]
    mail.clear()
    requests.post(f"{mock}/mock/trigger/102?count=3")
    poll(mon)
    assert len(mail.subjects("[Approve trigger?] file_ingest_raw was triggered 3 times")) == 1  # burst collapsed
    mon.approve_job("client-a", 102, "tester")
    mail.clear()
    requests.post(f"{mock}/mock/trigger/102")
    poll(mon)
    assert mail.subjects("[Approve trigger?]") == []                                 # approved -> silent

    # --- 4. trigger loop detection (fires even for approved jobs) ---
    requests.post(f"{mock}/mock/trigger/102?count=5")
    poll(mon)
    loops = mail.subjects("[Possible trigger loop] file_ingest_raw")
    assert loops and "10 times" in loops[0]
    mail.clear()

    # --- 5. reject: cancels active run and pauses schedule in Databricks ---
    detail = mon.reject_job("client-a", 104, "tester")
    assert "paused schedule" in detail
    state = requests.get(f"{mock}/mock/state").json()
    assert state["jobs"]["104"]["settings"]["schedule"]["pause_status"] == "PAUSED"
    run104 = [r for r in state["runs"] if r["job_id"] == 104 and r["state"].get("result_state") == "CANCELED"]
    assert len(run104) == 1
    requests.post(f"{mock}/mock/trigger/104")      # someone unpaused it / it fires anyway
    poll(mon)
    assert mail.subjects("[UNEXPECTED trigger again] hourly_kpi_refresh")

    # --- 6. manual threshold override ---
    mon.set_threshold("client-a", 101, 300, "tester")
    thr, src = mon.threshold_for("client-a", mon.db.get_job("client-a", 101))
    assert thr == 300 * 60 and src == "manual"


def test_dashboard_and_email_links(env):
    mon, mail, mock = env
    poll(mon)
    poll(mon)
    app = create_app(mon, start_loop=False)
    with TestClient(app) as c:
        r = c.get("/")
        assert r.status_code == 200
        assert "nightly_sales_etl" in r.text and "Running jobs" in r.text and "adaptive" in r.text

        # take the Stop button URL from the critical email for job 101
        html = next(h for to, s, h in mail.sent if "nightly_sales_etl" in s and to == "abhishek.suman@eucloid.com")
        stop_url = re.search(r'href="http://jw(/a/[^"]+)"[^>]*>Stop this run', html).group(1)
        r = c.get(stop_url)                                       # GET only shows confirmation
        assert r.status_code == 200 and "Confirm" in r.text
        st = requests.get(f"{mock}/mock/state").json()
        assert all(r["state"]["life_cycle_state"] == "RUNNING" for r in st["runs"] if r["job_id"] == 101)
        r = c.post(stop_url)                                      # POST performs it
        assert "Stop requested" in r.text
        st = requests.get(f"{mock}/mock/state").json()
        assert any(r["state"].get("result_state") == "CANCELED" for r in st["runs"] if r["job_id"] == 101)
        audit = mon.db.all("SELECT * FROM audit WHERE action='cancel_run'")
        assert audit[0]["actor"] == "abhishek.suman@eucloid.com (email link)"
        # stopping the run counts as handling the alert -> no escalation for it
        assert mon.db.get_alert("critical:client-a:%d" % audit[0]["run_id"])["acked_by"]

        assert c.get("/a/garbage.token").status_code == 400
        # dashboard actions
        r = c.post("/jobs/client-a/102/approve", follow_redirects=True)
        assert "Trigger approved" in r.text
        r = c.post("/jobs/client-a/101/threshold", data={"minutes": "45"}, follow_redirects=True)
        assert "set to 45 min" in r.text
        assert c.post("/jobs/nope/1/approve").status_code == 404


def test_dashboard_login_required(env, tmp_path):
    mon, _, _ = env
    mon.cfg["app"]["dashboard_users"] = {"admin": "pw"}
    with TestClient(create_app(mon, start_loop=False)) as c:
        assert c.get("/").status_code == 401
        assert c.get("/", auth=("admin", "bad")).status_code == 401
        assert c.get("/", auth=("admin", "pw")).status_code == 200


def test_auto_cancel_policy(env):
    mon, mail, mock = env
    mon.workspaces["client-a"]["settings"]["auto_cancel_grace_minutes"] = 20  # 101 is 30 min over
    poll(mon)
    poll(mon)
    st = requests.get(f"{mock}/mock/state").json()
    assert any(r["state"].get("result_state") == "CANCELED" for r in st["runs"] if r["job_id"] == 101)
    assert all(r["state"]["life_cycle_state"] == "RUNNING" for r in st["runs"] if r["job_id"] == 103)
    assert mail.subjects("[Auto-stopped] nightly_sales_etl")


def test_thresholds_and_tokens():
    s = {"max_runtime_minutes": 120, "adaptive": {"enabled": True, "min_runs": 3, "multiplier": 1.5, "floor_minutes": 15}}
    assert resolve_threshold(None, [], s) == (7200, "default")                       # brand-new job
    assert resolve_threshold({"threshold_override_min": 30}, [600] * 9, s)[1] == "manual"
    assert resolve_threshold({"health_seconds": 900}, [], s) == (900, "job health rule")
    assert resolve_threshold({}, [60, 60, 60], s)[0] == 900                          # floor 15 min
    assert resolve_threshold({}, [3600] * 5, s)[0] == 5400                           # long job -> 1.5h
    assert p95(list(range(1, 101))) == 95
    tok = make_token("k", {"act": "cancel"}, 60)
    assert read_token("k", tok)["act"] == "cancel"
    assert read_token("other", tok) is None
    assert read_token("k", tok[:-2] + "00") is None
    assert read_token("k", make_token("k", {"a": 1}, -1)) is None                    # expired


def test_owner_resolution(env):
    mon, mail, mock = env
    j = mon._ensure_job("client-a", 106)            # bundle job run as a service principal, owner tag
    assert j["recipients"] == ["kulshreshtha@eucloid.com"] and j["owner_source"] == "tag 'owner'"
    j = mon._ensure_job("client-a", 105)            # team tag
    assert j["recipients"] == ["t1@eucloid.com", "t2@eucloid.com"] and j["owner_source"].startswith("team")
    j = mon._ensure_job("client-a", 101)            # Databricks owner (IS_OWNER), not the other managers
    assert j["recipients"] == ["abhishek.suman@eucloid.com"] and j["owner_source"] == "Databricks owner"
    assert mon.recipients("client-a", {"recipients": []}) == (["lead@eucloid.com"], "lead")  # unknown -> lead


def test_escalation_and_im_on_it(env):
    mon, mail, mock = env
    s = mon.workspaces["client-a"]["settings"]
    s["escalate_after_minutes"] = 1000
    poll(mon)
    poll(mon)                                        # owners alerted, nothing escalated yet
    assert not any(to == "lead@eucloid.com" for to, _, _ in mail.sent if "[ESCALATION" in _)
    crit101 = next(a for a in mon.db.all("SELECT * FROM alerts WHERE kind='critical'") if a["job_id"] == 101)

    # owner of 101 clicks "I'm on it" from the email
    html = next(h for to, sub, h in mail.sent if "nightly_sales_etl" in sub and "CRITICAL" in sub)
    url = re.search(r'href="http://jw(/a/[^"]+)"[^>]*>I&#x27;m on it|href="http://jw(/a/[^"]+)"[^>]*>I\'m on it', html)
    path = url.group(1) or url.group(2)
    with TestClient(create_app(mon, start_loop=False)) as c:
        assert "marked as handling" in c.post(path).text
        assert "Already being handled" in c.get(path).text

    mail.clear()
    s["escalate_after_minutes"] = 0
    poll(mon)
    esc = [(to, sub) for to, sub, _ in mail.sent if sub.startswith("[ESCALATION")]
    assert any("hourly_kpi_refresh" in sub for _, sub in esc)              # 104 ignored -> lead
    assert not any("nightly_sales_etl" in sub for _, sub in esc)           # 101 acked -> no escalation
    assert not any("dev_converted_notebook" in sub for _, sub in esc)      # warnings never escalate
    assert {to for to, _ in esc} == {"lead@eucloid.com"}
    mail.clear()
    poll(mon)
    assert not [1 for _, sub, _ in mail.sent if sub.startswith("[ESCALATION")]   # only once


def test_compute_detection_and_cost(env):
    mon, mail, mock = env
    poll(mon)
    poll(mon)
    label = lambda jid: mon.cost_info("client-a", mon._ensure_job("client-a", jid))["compute"]["label"]
    assert label(101) == "Classic job cluster · Standard_D4ds_v5 · 2–8 workers · Photon on"
    assert label(102) == "Serverless · Performance optimized"
    assert label(103) == "All-purpose cluster ⚠"
    assert label(104) == "Serverless · Standard"
    assert label(105) == "SQL warehouse"
    assert label(106) == "Mixed (2 tasks)"
    assert any("all-purpose" in t for t in mon.cost_info("client-a", mon.db.get_job("client-a", 103))["compute"]["tips"])

    # cost from system tables (mock): 104 costs $1.20/hour
    assert mon.cost_state("client-a")["ok"]
    c = mon.cost_info("client-a", mon.db.get_job("client-a", 104), elapsed_s=3600)
    assert c["billing_mode"] == "Serverless · Standard" and c["per_hour"] == "$1.20" and c["so_far"] == "$1.20"
    assert c["last"].startswith("$") and c["total_30d"].startswith("$")
    html = next(h for _, sub, h in mail.sent if "CRITICAL" in sub and "hourly_kpi_refresh" in sub)
    assert "Compute" in html and "Serverless · Standard" in html and "Cost so far" in html

    with TestClient(create_app(mon, start_loop=False)) as cl:
        page = cl.get("/").text
        assert "Compute &amp; cost" in page and "list price" in page and "Photon on" in page

    # no system-table access -> clear message, everything else keeps working
    requests.post(f"{mock}/mock/sql_access?allowed=false")
    mon._refresh_costs("client-a", force=True)
    st = mon.cost_state("client-a")
    assert not st["ok"] and st["msg"] == "Not available (no system table access)"
    rows = dict(mon._cost_rows("client-a", mon.db.get_job("client-a", 101), 600))
    assert rows["Cost"] == "Not available (no system table access)" and "Photon on" in rows["Compute"]
    with TestClient(create_app(mon, start_loop=False)) as cl:
        assert "no system table access" in cl.get("/").text


def test_describe_compute_edge_cases():
    from jobwatch.compute import describe_compute
    assert describe_compute({})["label"] == "Unknown"
    one_node = describe_compute({"tasks": [{"task_key": "a", "new_cluster": {"node_type_id": "m5.large", "num_workers": 0}}]})
    assert one_node["label"] == "Classic job cluster · m5.large · single node · Photon off"
    loop = describe_compute({"tasks": [{"task_key": "f", "for_each_task": {"task": {"task_key": "i"}}},
                                       {"task_key": "c", "condition_task": {}}]})
    assert loop["label"] == "Serverless · Performance optimized"
