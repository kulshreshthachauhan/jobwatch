"""Start JobWatch:  python run.py            (dashboard + monitor at http://localhost:8000)
                   python run.py --once     (single poll, no web server - handy for testing)"""
import argparse
import logging

import uvicorn

from jobwatch.config import load_config
from jobwatch.db import DB
from jobwatch.monitor import Monitor
from jobwatch.notifier import Notifier
from jobwatch.web import create_app


def build(config_path):
    cfg = load_config(config_path)
    monitor = Monitor(cfg, DB(cfg["app"]["db_path"]), Notifier(cfg["smtp"]))
    return cfg, monitor


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config.yaml")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--once", action="store_true", help="poll all workspaces once and exit")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    cfg, monitor = build(args.config)
    if args.once:
        monitor.poll_all()
        print("Errors:", monitor.last_error or "none")
        return
    uvicorn.run(create_app(monitor), host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
