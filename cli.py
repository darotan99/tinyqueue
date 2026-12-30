"""Command line interface."""

from __future__ import annotations

import argparse
import importlib
import logging
import os
import signal
import sys
from typing import List, Optional

from .core import Queue
from .worker import Worker


def load_queue(spec: str) -> Queue:
    module_name, _, attr = spec.partition(":")
    sys.path.insert(0, os.getcwd())
    queue = getattr(importlib.import_module(module_name), attr or "queue", None)
    if not isinstance(queue, Queue):
        raise SystemExit(f"{spec!r} is not a tinyqueue.Queue")
    return queue


def main(argv: Optional[List[str]] = None) -> None:
    parser = argparse.ArgumentParser(prog="tinyqueue")
    sub = parser.add_subparsers(dest="command", required=True)
    for command in ("worker", "stats", "retry", "purge"):
        p = sub.add_parser(command)
        p.add_argument("queue", help="import path, e.g. myapp.tasks:queue")
        if command == "worker":
            p.add_argument("--burst", action="store_true", help="exit when idle")
            p.add_argument("--lease", type=float, default=60)
    args = parser.parse_args(argv)
    queue = load_queue(args.queue)

    if args.command == "worker":
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
        worker = Worker(queue, lease=args.lease)
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda *_: worker.stop())
        worker.run(burst=args.burst)
    elif args.command == "stats":
        for status, count in queue.stats().items():
            print(f"{status:8} {count}")
    elif args.command == "retry":
        print(f"requeued {queue.retry_failed()} job(s)")
    else:
        print(f"deleted {queue.purge()} job(s)")
