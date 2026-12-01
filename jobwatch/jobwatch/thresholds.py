"""Decides the max allowed runtime for a job.

Order of precedence (first match wins):
  1. Manual override set by a person in the dashboard        -> "manual"
  2. The job's own Databricks health rule (RUN_DURATION)     -> "job health rule"
  3. Adaptive: p95 of past successful runs x multiplier      -> "adaptive"
     (only once the job has >= min_runs successful runs recorded)
  4. Workspace default (e.g. 120 min) - covers brand-new jobs -> "default"
"""
import math


def p95(values):
    if not values:
        return None
    s = sorted(values)
    idx = max(0, math.ceil(0.95 * len(s)) - 1)
    return s[idx]


def resolve_threshold(job, durations_sec, settings):
    """Returns (threshold_seconds, source_label)."""
    if job and job.get("threshold_override_min"):
        return float(job["threshold_override_min"]) * 60, "manual"
    if job and job.get("health_seconds"):
        return float(job["health_seconds"]), "job health rule"
    ad = settings.get("adaptive") or {}
    if ad.get("enabled") and len(durations_sec) >= int(ad.get("min_runs", 3)):
        base = p95(durations_sec) * float(ad.get("multiplier", 1.5))
        floor = float(ad.get("floor_minutes", 15)) * 60
        return max(base, floor), f"adaptive (p95 of {len(durations_sec)} runs)"
    return float(settings["max_runtime_minutes"]) * 60, "default"


def fmt_duration(seconds):
    seconds = int(max(0, seconds or 0))
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{h}h {m:02d}m"
    if m:
        return f"{m}m {s:02d}s"
    return f"{s}s"
