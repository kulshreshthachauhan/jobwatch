# JobWatch: Databricks job monitor

JobWatch watches every job in one or more Databricks workspaces. It needs only a token: no system tables and no changes inside the client workspace.

- **Runtime alerts.** It sends a warning at 80% of a job's limit and a critical alert when the limit is crossed. Emails go only to the job's owner (see "Who gets the alerts").
- **Stop button.** You can stop a run from the dashboard or straight from the alert email.
- **Trigger approval.** The first time a job with a schedule, file-arrival, table or continuous trigger fires, the job's owner gets an email asking "was this intended?":
  - **Approve:** no more trigger emails for that job.
  - **Reject:** stops the active runs and pauses the job's trigger in Databricks.
  - **No answer:** an email is sent on every trigger, at most one per job per poll, so a burst doesn't flood inboxes.
- **Trigger-loop detection.** It alerts when a job starts more than N times per hour, even if the job was approved. This catches the classic file-arrival loop.
- **Audit log.** It records who stopped, approved or rejected what, including clicks made from email links.

## Who gets the alerts

Each alert goes to the **owner of that job only**, never to the whole workspace. Owners are found in this order:

1. A job tag `owner` (or `jobwatch_owner`) with an email, or just a name if `default_email_domain` is set. This works for Asset Bundles and service-principal jobs. In a bundle, set it in `databricks.yml` under `resources.jobs.<job>.tags`.
2. A job tag `team`, mapped to people in `teams:` in `config.yaml`.
3. The person shown as **Owner** of the job in Databricks. Service principals are skipped, since they have no mailbox.
4. The job's creator, if it's a person, e.g. bundles deployed in `development` mode.
5. If none of these is found, the alert goes to the project lead(s) in `alert_emails`, marked `[OWNER UNKNOWN]`.

Owner emails start with `[YOUR JOB]` and have an **I'm on it** button.

**Escalation:** if the owner doesn't click Stop, Approve, Reject or I'm on it within `escalate_after_minutes` (default 30), the project lead gets an `[ESCALATION]` email. This happens once per alert. If the problem has already resolved itself by then, for example the run finished, nothing is sent. Warnings never escalate.

## Compute and cost section

Every job on the dashboard, and every runtime alert email, shows a **Compute & cost** section.

**Compute** is read from the job's settings, so it works without system tables:

| Job settings | Shown as |
|---|---|
| No cluster, serverless | `Serverless · Performance optimized`, or `Serverless · Standard` if `performance_target: STANDARD` |
| `new_cluster` or a job cluster | `Classic job cluster · <node type> · <workers / autoscale> · Photon on/off` |
| `existing_cluster_id` | `All-purpose cluster ⚠`, with a tip that a job cluster or serverless is cheaper |
| SQL task | `SQL warehouse` |
| Different compute per task | `Mixed (N tasks)`, with one line per task |

**Cost** comes from `system.billing.usage` × `system.billing.list_prices`. It is read through a SQL warehouse every 3 hours and shows:

- the last run's cost and the last 30 days' cost
- for running jobs, `~$X so far`, worked out from the job's historical cost per hour

All figures are **list price**: they don't include discounts, egress, or the cloud VM bill for classic clusters.

If the token can't read system tables, it shows **"Not available (no system table access)"** and everything else works as normal. To enable cost, grant `USE` + `SELECT` on `system.billing` and CAN USE on one SQL warehouse. Note that the query can start a stopped warehouse every few hours.

## How the runtime limit is chosen (works for brand-new jobs)

| Priority | Source | When |
|---|---|---|
| 1 | Manual limit set in the dashboard | Someone knows the job (e.g. "this conversion takes ~3h") |
| 2 | The job's own Databricks health rule (`RUN_DURATION_SECONDS`) | It was configured in the job |
| 3 | Adaptive: p95 of past successful runs × 1.5 (min 15 min) | After 3+ successful runs |
| 4 | Workspace default (120 min) | New or first-time jobs, e.g. dev work with no history |

A brand-new job running for 10 hours therefore gets a warning at 1h36m and a critical alert at 2h. On first connect, JobWatch imports 7 days of run history, so adaptive limits work from day one.

## Setup on Windows (PowerShell)

```powershell
cd jobwatch
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy config.example.yaml config.yaml
copy .env.example .env      # then fill in the secrets
notepad config.yaml         # add workspace URLs + emails
python run.py               # open http://localhost:8000
```

Keep `smtp.dry_run: true` at first. Emails are then written to `outbox\` as HTML files, so you can check them before anything is sent.

### Try it without a real workspace

```powershell
python tools\mock_databricks.py          # terminal 1: fake workspace on :8999
python run.py --config config.demo.yaml  # terminal 2: dashboard on :8000
# simulate a trigger burst / loop:
curl.exe -X POST "http://127.0.0.1:8999/mock/trigger/102?count=7"
```

### Run the tests

```powershell
pip install pytest httpx
python -m pytest -q
```

## What access the token needs in a client workspace

| Feature | Permission on the job |
|---|---|
| See runs, settings, who manages it | CAN_VIEW |
| Stop a run | CAN_MANAGE_RUN |
| Reject (pause the trigger) | CAN_MANAGE |
| Expand groups into emails (optional) | Workspace SCIM read |

A service principal (`auth.type: oauth_m2m`) is better than a personal token for long-term use, because it doesn't expire when someone leaves.

## Email (SMTP)

- **Office 365:** use `smtp.office365.com:587` with a mailbox that has SMTP AUTH enabled.
- **Gmail:** use `smtp.gmail.com:587` with an App Password.

## Current limits (local MVP) and next steps

1. **Machine must be on.** While it runs on a laptop, it only monitors while that machine is on. Email buttons point to `base_url`, so they only work on a machine that can reach it. To fix both, move it to a small always-on VM or container and set `base_url` to that address.
2. **No cost figures.** There's no system-table access, so the dashboard shows runtime and runs per hour rather than money.
3. **Possible next additions:**
   - Teams or Slack webhook alerts
   - Escalation if nobody acts within X minutes
   - A daily digest email
   - SSO login instead of basic auth
   - Optional auto-stop policy (`auto_cancel_grace_minutes`, already built in and off by default)
