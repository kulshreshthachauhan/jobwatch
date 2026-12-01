"""Works out what compute a job runs on, from its settings (Jobs API only, no system tables).

Returns e.g.
  {"label": "Serverless · Performance optimized", "kind": "serverless",
   "tasks": [...], "tips": ["Not time-critical? Standard mode costs less."]}
"""

NO_COMPUTE_TASKS = ("condition_task", "run_job_task")


def _classic(cluster, how):
    node = cluster.get("node_type_id") or ("instance pool" if cluster.get("instance_pool_id") else "")
    if cluster.get("autoscale"):
        a = cluster["autoscale"]
        workers = f"{a.get('min_workers', 0)}–{a.get('max_workers', 0)} workers"
    elif "num_workers" in cluster:
        n = cluster.get("num_workers") or 0
        workers = "single node" if n == 0 else f"{n} worker{'s' if n != 1 else ''}"
    else:
        workers = ""
    photon = (str(cluster.get("runtime_engine", "")).upper() == "PHOTON"
              or "photon" in str(cluster.get("spark_version", "")).lower())
    parts = [p for p in (how, node, workers, "Photon on" if photon else "Photon off") if p]
    return " · ".join(parts)


def _task_compute(task, job_clusters, perf):
    """(kind, label) for one task."""
    if task.get("for_each_task", {}).get("task"):
        return _task_compute(task["for_each_task"]["task"], job_clusters, perf)
    if any(k in task for k in NO_COMPUTE_TASKS):
        return None
    if task.get("pipeline_task"):
        return "pipeline", "Lakeflow / DLT pipeline (its own compute)"
    if task.get("sql_task") or (task.get("dbt_task") or {}).get("warehouse_id"):
        return "sql_warehouse", "SQL warehouse"
    if task.get("existing_cluster_id"):
        return "all_purpose", "All-purpose cluster ⚠"
    if task.get("new_cluster"):
        return "classic", _classic(task["new_cluster"], "Classic job cluster")
    key = task.get("job_cluster_key")
    if key:
        spec = job_clusters.get(key, {})
        return "classic", _classic(spec, "Classic job cluster")
    mode = "Standard" if str(perf or "").upper() == "STANDARD" else "Performance optimized"
    return f"serverless_{mode.split()[0].lower()}", f"Serverless · {mode}"


def describe_compute(settings):
    settings = settings or {}
    job_clusters = {c.get("job_cluster_key"): c.get("new_cluster", {})
                    for c in settings.get("job_clusters", []) or []}
    perf = settings.get("performance_target")
    tasks = []
    for t in settings.get("tasks", []) or []:
        r = _task_compute(t, job_clusters, perf)
        if r:
            tasks.append({"task": t.get("task_key", "task"), "kind": r[0], "label": r[1]})
    if not tasks:
        return {"label": "Unknown", "kind": "unknown", "tasks": [], "tips": []}

    kinds = {t["kind"] for t in tasks}
    labels = {t["label"] for t in tasks}
    if len(labels) == 1:
        label, kind = tasks[0]["label"], tasks[0]["kind"]
    else:
        label, kind = f"Mixed ({len(tasks)} tasks)", "mixed"

    tips = []
    if "all_purpose" in kinds:
        tips.append("Runs on an all-purpose (interactive) cluster: a job cluster or serverless "
                    "is cheaper per DBU for scheduled work.")
    if "serverless_performance" in kinds:
        tips.append("Not time-critical? Serverless Standard mode costs less than Performance optimized.")
    return {"label": label, "kind": kind, "tasks": tasks, "tips": tips}
