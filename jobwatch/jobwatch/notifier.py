"""Email sending over SMTP (Office 365 / Gmail), plus HTML email templates."""
import logging
import os
import re
import smtplib
import time
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from html import escape

log = logging.getLogger("jobwatch.notifier")


class Notifier:
    def __init__(self, smtp_cfg):
        self.cfg = smtp_cfg

    def send(self, to_addr, subject, html):
        msg = MIMEMultipart("alternative")
        msg["Subject"] = subject
        msg["From"] = self.cfg.get("from_addr") or self.cfg.get("username")
        msg["To"] = to_addr
        msg.attach(MIMEText(_html_to_text(html), "plain", "utf-8"))
        msg.attach(MIMEText(html, "html", "utf-8"))

        if self.cfg.get("dry_run"):
            out = self.cfg.get("outbox_dir", "outbox")
            os.makedirs(out, exist_ok=True)
            safe = re.sub(r"[^A-Za-z0-9]+", "_", f"{to_addr}_{subject}")[:120]
            path = os.path.join(out, f"{int(time.time()*1000)}_{safe}.html")
            with open(path, "w", encoding="utf-8") as f:
                f.write(f"<!-- To: {escape(to_addr)} | Subject: {escape(subject)} -->\n{html}")
            log.info("[dry-run] email to %s: %s", to_addr, subject)
            return True
        try:
            with smtplib.SMTP(self.cfg["host"], int(self.cfg["port"]), timeout=30) as s:
                if self.cfg.get("use_tls", True):
                    s.starttls()
                if self.cfg.get("username"):
                    s.login(self.cfg["username"], self.cfg["password"])
                s.send_message(msg)
            log.info("email sent to %s: %s", to_addr, subject)
            return True
        except Exception as e:  # never let email failure crash monitoring
            log.error("email to %s failed: %s", to_addr, e)
            return False


def _html_to_text(html):
    text = re.sub(r"<a [^>]*href=\"([^\"]+)\"[^>]*>(.*?)</a>", r"\2: \1", html, flags=re.S)
    text = re.sub(r"<(br|/p|/tr|/h2|/div)>", "\n", text)
    text = re.sub(r"<[^>]+>", "", text)
    return re.sub(r"\n{3,}", "\n\n", text).strip()


# ---------------- templates ----------------
_COLORS = {"critical": "#c62828", "warning": "#b26a00", "trigger": "#1f5fbf", "info": "#37474f"}


def _button(label, url, color):
    return (f'<a href="{escape(url)}" style="display:inline-block;margin:4px 6px 4px 0;padding:10px 16px;'
            f'background:{color};color:#fff;text-decoration:none;border-radius:6px;font-weight:600;'
            f'font-family:Segoe UI,Arial,sans-serif;font-size:14px">{escape(label)}</a>')


def render_email(kind, title, rows, buttons=(), footer=""):
    color = _COLORS.get(kind, _COLORS["info"])
    table = "".join(
        f'<tr><td style="padding:6px 12px 6px 0;color:#666;white-space:nowrap;vertical-align:top">{escape(k)}</td>'
        f'<td style="padding:6px 0;color:#111">{v}</td></tr>' for k, v in rows)
    btns = "".join(_button(lbl, url, c) for lbl, url, c in buttons)
    return f"""<div style="font-family:Segoe UI,Arial,sans-serif;max-width:640px;margin:0 auto;border:1px solid #e3e3e3;border-radius:8px;overflow:hidden">
<div style="background:{color};color:#fff;padding:14px 20px;font-size:17px;font-weight:600">{escape(title)}</div>
<div style="padding:16px 20px"><table style="border-collapse:collapse;font-size:14px">{table}</table>
<div style="margin-top:16px">{btns}</div>
<p style="color:#888;font-size:12px;margin-top:18px">{footer}</p></div></div>"""


def link(url, text=None):
    return f'<a href="{escape(url)}">{escape(text or url)}</a>'
