"""FastAPI app: dashboard + action endpoints. The monitor loop runs in a background thread."""
import logging
import os
import secrets
import threading
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from fastapi.templating import Jinja2Templates

from .databricks import DatabricksError
from .tokens import read_token

log = logging.getLogger("jobwatch.web")
TEMPLATES = Jinja2Templates(directory=os.path.join(os.path.dirname(__file__), "templates"))
ACTION_LABELS = {"approve": "Approve trigger (intended) - stop trigger emails for this job",
                 "reject": "Mark trigger as UNEXPECTED - stop active runs and pause the job's trigger",
                 "cancel": "Stop this run",
                 "ack": "I'm on it - mark this alert as handled by me (stops escalation to the lead)"}


def create_app(monitor, start_loop=True):
    users = {u: p for u, p in (monitor.cfg["app"].get("dashboard_users") or {}).items() if p}
    basic = HTTPBasic(auto_error=bool(users))

    def current_user(creds: HTTPBasicCredentials = Depends(basic)):
        if not users:
            return "local-user"
        if creds and creds.username in users and secrets.compare_digest(
                creds.password.encode(), users[creds.username].encode()):
            return creds.username
        raise HTTPException(401, "Unauthorized", headers={"WWW-Authenticate": "Basic"})

    @asynccontextmanager
    async def lifespan(app):
        t = None
        if start_loop:
            t = threading.Thread(target=monitor.run_forever, name="jobwatch-monitor", daemon=True)
            t.start()
        yield
        monitor.stop()

    app = FastAPI(title="JobWatch", lifespan=lifespan)

    def ws_or_404(ws):
        if ws not in monitor.workspaces:
            raise HTTPException(404, "Unknown workspace")
        return ws

    def back(msg):
        return RedirectResponse(f"/?msg={msg}", status_code=303)

    @app.get("/health")
    def health():
        return {"ok": True, "errors": monitor.last_error}

    @app.get("/", response_class=HTMLResponse)
    def dashboard(request: Request, msg: str = "", user: str = Depends(current_user)):
        return TEMPLATES.TemplateResponse(request, "dashboard.html",
                                          {"s": monitor.snapshot(), "msg": msg, "user": user})

    @app.post("/poll")
    def poll_now(user: str = Depends(current_user)):
        monitor.poll_all()
        return back("Refreshed")

    @app.post("/runs/{ws}/{run_id}/cancel")
    def cancel(ws: str, run_id: int, job_id: int = Form(None), user: str = Depends(current_user)):
        try:
            monitor.cancel_run(ws_or_404(ws), run_id, user, job_id)
        except DatabricksError as e:
            return back(f"Stop failed: {e}")
        return back(f"Stop requested for run {run_id}")

    @app.post("/jobs/{ws}/{job_id}/{action}")
    def job_action(ws: str, job_id: int, action: str, minutes: str = Form(""),
                   user: str = Depends(current_user)):
        ws_or_404(ws)
        try:
            if action == "approve":
                monitor.approve_job(ws, job_id, user)
                return back(f"Trigger approved for job {job_id}")
            if action == "reject":
                return back(f"Job {job_id}: {monitor.reject_job(ws, job_id, user)}")
            if action == "reset":
                monitor.reset_approval(ws, job_id, user)
                return back(f"Approval reset for job {job_id}")
            if action == "threshold":
                val = float(minutes) if minutes.strip() else None
                if val is not None and val <= 0:
                    return back("Threshold must be positive")
                monitor.set_threshold(ws, job_id, val, user)
                return back(f"Threshold for job {job_id} {'set to ' + minutes + ' min' if val else 'cleared'}")
        except (DatabricksError, ValueError) as e:
            return back(f"Action failed: {e}")
        raise HTTPException(404, "Unknown action")

    # ---- email action links: GET shows confirmation, POST performs it ----
    def _token(tok):
        data = read_token(monitor.secret, tok)
        if not data or data.get("act") not in ACTION_LABELS or data.get("ws") not in monitor.workspaces:
            raise HTTPException(400, "This link is invalid or has expired. Use the dashboard instead.")
        return data

    @app.get("/a/{tok}", response_class=HTMLResponse)
    def action_confirm(request: Request, tok: str):
        d = _token(tok)
        job = monitor.db.get_job(d["ws"], d["job"]) if d.get("job") else None
        alert = monitor.db.get_alert(d["key"]) if d.get("key") else None
        note = f"Already being handled by {alert['acked_by']}." if alert and alert.get("acked_by") else None
        return TEMPLATES.TemplateResponse(request, "action.html", {
            "d": d, "label": ACTION_LABELS[d["act"]], "job": job, "done": None, "error": None, "note": note})

    @app.post("/a/{tok}", response_class=HTMLResponse)
    def action_do(request: Request, tok: str):
        d = _token(tok)
        actor = f"{d['to']} (email link)"
        error, done = None, None
        try:
            if d["act"] == "approve":
                monitor.approve_job(d["ws"], d["job"], actor)
                done = "Trigger approved. You won't get trigger emails for this job any more."
            elif d["act"] == "reject":
                done = "Marked unexpected: " + monitor.reject_job(d["ws"], d["job"], actor)
            elif d["act"] == "cancel":
                monitor.cancel_run(d["ws"], d["run"], actor, d.get("job"))
                done = f"Stop requested for run {d['run']}."
            elif d["act"] == "ack":
                done = monitor.ack_alert(d["ws"], d.get("key"), d["to"], d.get("job"), d.get("run"))
        except DatabricksError as e:
            error = str(e)
        job = monitor.db.get_job(d["ws"], d["job"]) if d.get("job") else None
        return TEMPLATES.TemplateResponse(request, "action.html", {
            "d": d, "label": ACTION_LABELS[d["act"]], "job": job, "done": done, "error": error, "note": None})

    return app
