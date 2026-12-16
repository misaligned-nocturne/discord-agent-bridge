#!/usr/bin/env python3
"""
Claude Code side of the Discord wake path.

Run as a Claude Code Monitor command (each stdout line becomes a notification):
    python -I cc_discord_monitor.py

Connects to inbox_daemon.py's daemon as the waiter, prints each Discord wake, then waits
again. A Monitor expires after at most 30 minutes; re-arm it. Messages that arrive while
nobody is waiting stay queued in the daemon, and a wake that was being delivered when the
monitor was killed is rolled back, so nothing is lost. Only one waiter is served at a time:
starting this supersedes any other waiter (e.g. an inbox_daemon.py one-shot client).
"""

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import inbox_daemon as inbox  # noqa: E402


def main():
    while True:
        try:
            result = inbox.wait_once()
        except RuntimeError as e:
            print(f"[cc_discord] {e}", flush=True)
            return
        if result is None:
            time.sleep(5)  # daemon went away; wait_once() restarts it next round
            continue
        kind = result.get("kind")
        if kind in ("superseded", "stopped"):
            print(f"[cc_discord] {kind}; another waiter took over or the daemon stopped. Exiting.", flush=True)
            return
        text = (result.get("text") or "").strip()
        if text:
            print(f"[cc_discord] {kind}\n{text}", flush=True)


if __name__ == "__main__":
    main()
