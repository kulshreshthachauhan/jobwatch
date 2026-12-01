"""A fake Databricks workspace for demos and tests (no real workspace needed).

    python tools/mock_databricks.py            -> serves on http://127.0.0.1:8999
    POST /mock/trigger/{job_id}?count=3        -> simulate new triggered runs

Seeded scenario:
  101 nightly_sales_etl     schedule      running 2h30m           -> CRITICAL (default 2h limit)
  102 file_ingest_raw       file arrival  (use /mock/trigger to simulate a loop)
  103 dev_converted_notebook manual       running 1h40m           -> WARNING (83% of 2h)
  104 hourly_kpi_refresh    schedule      history ~10 min, now 20m -> CRITICAL (adaptive 15m limit)
"""
import time

from fastapi import FastAPI, Header, HTTPException, Request

MIN = 60_000


def now():
    return int(time.time() * 1000)


def build_app():
    app = FastAPI()
    S = {"jobs": {}, "runs": [], "next_run": 5000, "sql_allowed": True}
    RATE = {101: 6.0, 102: 0.8, 103: 4.5, 104: 1.2, 105: 0.5, 106: 2.0}  # fake list $/hour per job

    def add_job(job_id, name, extra, managers, creator=None, acl=None):
        S["jobs"][job_id] = {"job_id": job_id, "created_time": now(),
                             "creator_user_name": creator or (managers[0] if managers else "a1b2c3d4-sp-uuid"),
                             "settings": {"name": name, **extra}, "managers": managers, "acl": acl}

    def add_run(job_id, trigger, started_min_ago, duration_min=None, result="SUCCESS"):
        S["next_run"] += 1
        rid = S["next_run"]
        start = now() - int(started_min_ago * MIN)
        run = {"run_id": rid, "job_id": job_id, "run_name": S["jobs"][job_id]["settings"]["name"],
               "trigger": trigger, "start_time": start, "creator_user_name": "dev@eucloid.com",
               "run_page_url": f"http://127.0.0.1:8999/#job/{job_id}/run/{rid}", "run_type": "JOB_RUN"}
        if duration_min is None:
            run.update(state={"life_cycle_state": "RUNNING"}, end_time=0)
        else:
            run.update(state={"life_cycle_state": "TERMINATED", "result_state": result},
                       end_time=start + int(duration_min * MIN))
        S["runs"].append(run)
        return run

    add_job(101, "nightly_sales_etl", {"schedule": {"quartz_cron_expression": "0 0 1 * * ?",
            "timezone_id": "Asia/Kolkata", "pause_status": "UNPAUSED"}}, ["abhishek.suman@eucloid.com"])
    add_job(102, "file_ingest_raw", {"trigger": {"pause_status": "UNPAUSED",
            "file_arrival": {"url": "abfss://raw@lake.dfs.core.windows.net/landing/"}}}, ["data-eng@eucloid.com"])
    add_job(103, "dev_converted_notebook", {}, ["abhishek.suman@eucloid.com"])
    add_job(104, "hourly_kpi_refresh", {"schedule": {"quartz_cron_expression": "0 0 * * * ?",
            "timezone_id": "UTC", "pause_status": "UNPAUSED"}}, ["bi@eucloid.com"])
    add_job(105, "monthly_archive", {"tags": {"team": "amagi-data"}}, [])
    # deployed by an Asset Bundle, runs as a service principal; owner given by tag (name only)
    add_job(106, "bundle_sales_job", {"tags": {"owner": "kulshreshtha"},
            "run_as": {"service_principal_name": "a1b2c3d4-sp-uuid"}}, [], creator="a1b2c3d4-sp-uuid",
            acl=[{"service_principal_name": "a1b2c3d4-sp-uuid", "all_permissions": [{"permission_level": "IS_OWNER"}]}])

    TASKS = {
        101: {"tasks": [{"task_key": "etl", "notebook_task": {"notebook_path": "/etl"},
                         "new_cluster": {"spark_version": "15.4.x-scala2.12", "node_type_id": "Standard_D4ds_v5",
                                         "autoscale": {"min_workers": 2, "max_workers": 8}, "runtime_engine": "PHOTON"}}]},
        102: {"tasks": [{"task_key": "ingest", "notebook_task": {"notebook_path": "/ingest"}}]},
        103: {"tasks": [{"task_key": "convert", "notebook_task": {"notebook_path": "/convert"},
                         "existing_cluster_id": "0101-abc-allpurpose"}]},
        104: {"performance_target": "STANDARD", "tasks": [{"task_key": "kpi", "notebook_task": {"notebook_path": "/kpi"}}]},
        105: {"tasks": [{"task_key": "archive", "sql_task": {"warehouse_id": "wh1", "query": {"query_id": "q"}}}]},
        106: {"job_clusters": [{"job_cluster_key": "main", "new_cluster": {"spark_version": "15.4.x-scala2.12",
                                 "node_type_id": "i3.xlarge", "num_workers": 4}}],
              "tasks": [{"task_key": "load", "job_cluster_key": "main", "notebook_task": {"notebook_path": "/load"}},
                        {"task_key": "report", "notebook_task": {"notebook_path": "/report"}}]},
    }
    for jid, extra in TASKS.items():
        S["jobs"][jid]["settings"].update(extra)

    for i in range(6):   # history for job 104: ~10 minute runs
        add_run(104, "PERIODIC", 60 * (i + 2), duration_min=9 + i % 3)
    add_run(101, "PERIODIC", 150)
    add_run(103, "ONE_TIME", 100)
    add_run(104, "PERIODIC", 20)

    def auth(h):
        if not h or not h.startswith("Bearer "):
            raise HTTPException(401, "missing token")

    def page(items, key, limit, token):
        off = int(token or 0)
        chunk = items[off:off + limit]
        more = off + limit < len(items)
        return {key: chunk, "has_more": more, **({"next_page_token": str(off + limit)} if more else {})}

    @app.get("/api/2.1/jobs/runs/list")
    def runs_list(active_only: bool = False, start_time_from: int = 0, job_id: int = None,
                  limit: int = 25, page_token: str = None, authorization: str = Header(None)):
        auth(authorization)
        rs = sorted(S["runs"], key=lambda r: -r["start_time"])
        if active_only:
            rs = [r for r in rs if r["state"]["life_cycle_state"] in ("RUNNING", "PENDING", "QUEUED", "TERMINATING")]
        if start_time_from:
            rs = [r for r in rs if r["start_time"] >= start_time_from]
        if job_id:
            rs = [r for r in rs if r["job_id"] == job_id]
        return page(rs, "runs", min(limit, 25), page_token)

    @app.get("/api/2.1/jobs/runs/get")
    def runs_get(run_id: int, authorization: str = Header(None)):
        auth(authorization)
        for r in S["runs"]:
            if r["run_id"] == run_id:
                return r
        raise HTTPException(404, "run not found")

    @app.post("/api/2.1/jobs/runs/cancel")
    async def runs_cancel(request: Request, authorization: str = Header(None)):
        auth(authorization)
        rid = (await request.json())["run_id"]
        for r in S["runs"]:
            if r["run_id"] == rid:
                r["state"] = {"life_cycle_state": "TERMINATED", "result_state": "CANCELED"}
                r["end_time"] = now()
                return {}
        raise HTTPException(404, "run not found")

    @app.get("/api/2.1/jobs/list")
    def jobs_list(limit: int = 25, page_token: str = None, authorization: str = Header(None)):
        auth(authorization)
        jobs = [{k: v for k, v in j.items() if k not in ("managers", "acl")} for j in S["jobs"].values()]
        return page(jobs, "jobs", limit, page_token)

    @app.get("/api/2.1/jobs/get")
    def jobs_get(job_id: int, authorization: str = Header(None)):
        auth(authorization)
        if job_id not in S["jobs"]:
            raise HTTPException(404, "job not found")
        return {k: v for k, v in S["jobs"][job_id].items() if k not in ("managers", "acl")}

    @app.post("/api/2.1/jobs/update")
    async def jobs_update(request: Request, authorization: str = Header(None)):
        auth(authorization)
        body = await request.json()
        S["jobs"][body["job_id"]]["settings"].update(body["new_settings"])
        return {}

    @app.get("/api/2.0/permissions/jobs/{job_id}")
    def perms(job_id: int, authorization: str = Header(None)):
        auth(authorization)
        job = S["jobs"][job_id]
        if job.get("acl"):
            return {"object_id": f"/jobs/{job_id}", "access_control_list": job["acl"]}
        acl = [{"user_name": m, "all_permissions": [{"permission_level": "IS_OWNER" if i == 0 else "CAN_MANAGE"}]}
               for i, m in enumerate(job["managers"])]
        acl.append({"group_name": "admins", "all_permissions": [{"permission_level": "CAN_MANAGE", "inherited": True}]})
        return {"object_id": f"/jobs/{job_id}", "access_control_list": acl}

    @app.post("/mock/trigger/{job_id}")
    def mock_trigger(job_id: int, count: int = 1, running: bool = False):
        out = []
        for i in range(count):
            trig = "FILE_ARRIVAL" if "trigger" in S["jobs"][job_id]["settings"] else "PERIODIC"
            out.append(add_run(job_id, trig, started_min_ago=0.1 * (count - i),
                               duration_min=None if running and i == count - 1 else 0.05)["run_id"])
        return {"created": out}

    @app.middleware("http")
    async def org_header(request, call_next):
        resp = await call_next(request)
        resp.headers["X-Databricks-Org-Id"] = "7474654779092626"
        return resp

    @app.get("/api/2.0/sql/warehouses")
    def warehouses(authorization: str = Header(None)):
        auth(authorization)
        return {"warehouses": [{"id": "wh1", "name": "Starter Warehouse", "state": "STOPPED", "enable_serverless_compute": True}]}

    @app.post("/api/2.0/sql/statements")
    async def statements(request: Request, authorization: str = Header(None)):
        auth(authorization)
        body = await request.json()
        if not S["sql_allowed"]:
            return {"statement_id": "s1", "status": {"state": "FAILED", "error": {
                "error_code": "INSUFFICIENT_PERMISSIONS", "message": "User does not have USE SCHEMA on system.billing"}}}
        assert "system.billing.usage" in body["statement"]
        rows = []
        for r in S["runs"]:
            if not r.get("end_time"):
                continue
            hours = (r["end_time"] - r["start_time"]) / 3_600_000
            settings = S["jobs"][r["job_id"]]["settings"]
            serverless = not any(k in t for t in settings.get("tasks", []) for k in ("new_cluster", "job_cluster_key", "existing_cluster_id"))
            cost = RATE[r["job_id"]] * hours
            rows.append([str(r["job_id"]), str(r["run_id"]), f"{cost / 0.55:.4f}", f"{cost:.4f}", "USD",
                         "1" if serverless else "0",
                         settings.get("performance_target", "PERFORMANCE_OPTIMIZED") if serverless else None,
                         "JOBS_SERVERLESS_COMPUTE" if serverless else "PREMIUM_JOBS_COMPUTE_(PHOTON)"])
        cols = ["job_id", "run_id", "dbus", "list_cost", "currency", "is_serverless", "performance_target", "sku"]
        return {"statement_id": "s1", "status": {"state": "SUCCEEDED"},
                "manifest": {"schema": {"columns": [{"name": c} for c in cols]}},
                "result": {"data_array": rows}}

    @app.post("/mock/sql_access")
    def sql_access(allowed: bool = True):
        S["sql_allowed"] = allowed
        return {"sql_allowed": allowed}

    @app.get("/mock/state")
    def mock_state():
        return S

    return app


app = build_app()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=8999, log_level="warning")
