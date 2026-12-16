#!/usr/bin/env python3
"""
Local inbox daemon for Discord wakes (Discord-only cut of the author's heartbeat script).

Why a daemon: some agent hosts (e.g. AntiGravity) kill everything a command started when
the turn ends, and a Claude Code Monitor is killed when it expires. The daemon keeps the
relay's Gateway connection and the message queue alive across those restarts; clients
just connect, wait, print, and can come and go.

  1. ensure_daemon() starts a detached daemon on 127.0.0.1:INBOX_PORT if none is running.
     The daemon launches discord-relay as a child and receives its events (discord_wake.py).
  2. A client blocks on GET /wait until Discord messages are queued, prints the wake text,
     and (in one-shot mode) exits so hosts that wake on "background command finished" wake up.

Only one waiter is served at a time: a new waiter supersedes the old one (it gets
"superseded" and exits). If a waiter disconnects before delivery, the events are rolled
back into the queue, so nothing is lost.

Usage:
    python -I inbox_daemon.py            # one-shot: wait for the next Discord wake, print it, exit
    python -I inbox_daemon.py --status   # daemon & relay status
    python -I inbox_daemon.py --stop     # stop daemon & relay

Env: DISCORD_BOT_TOKEN (inherited by the relay), INBOX_PORT (default 8766),
DISCORD_WAKE_PORT (default 8765), DISCORD_RELAY_EXE (default ../bin/discord-relay[.exe]).
"""

import ctypes
import datetime
import json
import os
import secrets
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from ctypes import wintypes
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Optional

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

from discord_wake import (  # noqa: E402
    DISCORD_WAKE_DEBOUNCE_SECONDS,
    DISCORD_WAKE_MIN_GAP_SECONDS,
    build_discord_message,
    start_relay,
    start_wake_server,
)

if sys.stdout is not None:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if sys.stderr is not None:
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

INBOX_PORT = int(os.getenv("INBOX_PORT", "8766"))
TOKEN_PATH = os.path.join(SCRIPT_DIR, ".inbox_token")
LOG_PATH = os.path.join(SCRIPT_DIR, ".inbox.log")
WAIT_TIMEOUT = 3600.0  # client re-polls after this long with nothing to deliver

# Bypass system HTTP proxies when talking to 127.0.0.1
_LOCAL_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
_JOB_HANDLE = None


def _bind_kill_on_close_job(log_fn) -> None:
    """Windows: put the daemon in a KILL_ON_JOB_CLOSE job so the relay child dies with it."""
    global _JOB_HANDLE
    if sys.platform != "win32":
        return
    try:
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)

        class IO_COUNTERS(ctypes.Structure):
            _fields_ = [(n, ctypes.c_ulonglong) for n in (
                "ReadOperationCount", "WriteOperationCount", "OtherOperationCount",
                "ReadTransferCount", "WriteTransferCount", "OtherTransferCount")]

        class JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
            _fields_ = [
                ("PerProcessUserTimeLimit", ctypes.c_longlong),
                ("PerJobUserTimeLimit", ctypes.c_longlong),
                ("LimitFlags", wintypes.DWORD),
                ("MinimumWorkingSetSize", ctypes.c_size_t),
                ("MaximumWorkingSetSize", ctypes.c_size_t),
                ("ActiveProcessLimit", wintypes.DWORD),
                ("Affinity", ctypes.c_size_t),
                ("PriorityClass", wintypes.DWORD),
                ("SchedulingClass", wintypes.DWORD),
            ]

        class JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
            _fields_ = [
                ("BasicLimitInformation", JOBOBJECT_BASIC_LIMIT_INFORMATION),
                ("IoInfo", IO_COUNTERS),
                ("ProcessMemoryLimit", ctypes.c_size_t),
                ("JobMemoryLimit", ctypes.c_size_t),
                ("PeakProcessMemoryUsed", ctypes.c_size_t),
                ("PeakJobMemoryUsed", ctypes.c_size_t),
            ]

        kernel32.CreateJobObjectW.restype = wintypes.HANDLE
        kernel32.GetCurrentProcess.restype = wintypes.HANDLE
        # Without argtypes ctypes passes handles as C int and 64-bit handle values overflow
        kernel32.SetInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD]
        kernel32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        job = kernel32.CreateJobObjectW(None, None)
        if not job:
            return
        info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
        info.BasicLimitInformation.LimitFlags = 0x2000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        if not kernel32.SetInformationJobObject(job, 9, ctypes.byref(info), ctypes.sizeof(info)):
            kernel32.CloseHandle(job)
            return
        if not kernel32.AssignProcessToJobObject(job, kernel32.GetCurrentProcess()):
            kernel32.CloseHandle(job)
            return
        _JOB_HANDLE = job
    except Exception as e:
        log_fn(f"[WARN] job object bind skipped: {e}")


class DaemonState:
    """One Condition guarding the Discord queue, wake pacing and the current waiter."""

    def __init__(self):
        self.stopping = False
        self._cond = threading.Condition()
        self._events: list[dict] = []
        self._first_event_at = 0.0
        self._next_discord_wake_at = 0.0
        self._waiter_id = 0

    def push(self, event: dict):
        with self._cond:
            if not self._events:
                self._first_event_at = time.monotonic()
            self._events.append(event)
            self._cond.notify_all()

    def request_stop(self):
        with self._cond:
            self.stopping = True
            self._cond.notify_all()

    def mark_delivered(self):
        with self._cond:
            self._next_discord_wake_at = time.monotonic() + DISCORD_WAKE_MIN_GAP_SECONDS

    def rollback(self, events: list):
        if not events:
            return
        with self._cond:
            # rolled-back events were already debounced; don't make them wait for newer ones
            backdated = time.monotonic() - DISCORD_WAKE_DEBOUNCE_SECONDS
            self._first_event_at = min(self._first_event_at, backdated) if self._events else backdated
            self._events = events + self._events
            self._cond.notify_all()

    def wait_next(self, timeout: float) -> dict:
        deadline = time.monotonic() + timeout
        with self._cond:
            self._waiter_id += 1
            my_id = self._waiter_id
            self._cond.notify_all()
            while True:
                if self.stopping:
                    return {"kind": "stopped", "events": []}
                if self._waiter_id != my_id:
                    return {"kind": "superseded", "events": []}
                now = time.monotonic()
                if now >= deadline:
                    return {"kind": "timeout", "events": []}
                wake_at = deadline
                if self._events:
                    ready_at = max(
                        self._first_event_at + DISCORD_WAKE_DEBOUNCE_SECONDS,
                        self._next_discord_wake_at,
                    )
                    if now >= ready_at:
                        events, self._events = self._events, []
                        return {"kind": "discord", "events": events}
                    wake_at = min(wake_at, ready_at)
                self._cond.wait(timeout=max(0.05, wake_at - now))


def run_daemon():
    log_fh = open(LOG_PATH, "a", encoding="utf-8")

    def dlog(msg: str):
        ts = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        log_fh.write(f"[{ts}] {msg}\n")
        log_fh.flush()

    token = secrets.token_urlsafe(24)
    state = DaemonState()
    relay_lock = threading.Lock()
    relay_holder: list = [None]
    wake_server_ok = False
    server_ref: list = []

    def ensure_relay():
        if not wake_server_ok:
            return
        with relay_lock:
            proc = relay_holder[0]
            if proc is None or proc.poll() is not None:
                relay_holder[0] = start_relay(log_fn=dlog, no_window=True)

    class InboxHandler(BaseHTTPRequestHandler):
        def _authorized(self) -> bool:
            if self.headers.get("X-Inbox-Token") != token:
                self.send_response(403)
                self.end_headers()
                return False
            return True

        def _send_json(self, obj: dict) -> bool:
            raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            try:
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return True
            except OSError:
                return False

        def do_GET(self):
            if not self._authorized():
                return
            path = self.path.rstrip("/")
            if path == "/status":
                proc = relay_holder[0]
                alive = proc is not None and proc.poll() is None
                self._send_json({"pid": os.getpid(), "relay_pid": proc.pid if alive else None})
                return
            if path == "/wait":
                ensure_relay()
                result = state.wait_next(WAIT_TIMEOUT)
                kind = result["kind"]
                events = result["events"]
                text = build_discord_message(events) if kind == "discord" else ""
                if self._send_json({"kind": kind, "text": text}):
                    if kind == "discord":
                        state.mark_delivered()
                        dlog("delivered discord wake")
                elif events:
                    state.rollback(events)
                    dlog(f"waiter left before delivery; rolled back {len(events)} event(s)")
                return
            self.send_response(404)
            self.end_headers()

        def do_POST(self):
            if not self._authorized():
                return
            if self.path.rstrip("/") == "/stop":
                state.request_stop()
                self._send_json({"ok": True})
                dlog("stopping on /stop")
                proc = relay_holder[0]
                if proc is not None and proc.poll() is None:
                    proc.terminate()
                threading.Thread(target=server_ref[0].shutdown, daemon=True).start()
                return
            self.send_response(404)
            self.end_headers()

        def log_message(self, *args):
            pass

    # Bind the inbox port first: it is the single-instance lock
    try:
        server = ThreadingHTTPServer(("127.0.0.1", INBOX_PORT), InboxHandler)
    except OSError as e:
        dlog(f"port {INBOX_PORT} in use ({e}); exiting")
        log_fh.close()
        return
    server_ref.append(server)
    _bind_kill_on_close_job(dlog)
    with open(TOKEN_PATH, "w", encoding="utf-8") as fh:
        fh.write(token)

    if start_wake_server(state, log_fn=dlog):
        wake_server_ok = True
        ensure_relay()

        def watch_relay():  # restart the relay if it dies, instead of waiting for the next /wait
            while not state.stopping:
                time.sleep(30)
                if not state.stopping:
                    ensure_relay()

        threading.Thread(target=watch_relay, daemon=True).start()

    dlog(f"daemon started (PID {os.getpid()}) on 127.0.0.1:{INBOX_PORT}")
    try:
        server.serve_forever()
    finally:
        proc = relay_holder[0]
        if proc is not None and proc.poll() is None:
            proc.terminate()
        dlog("daemon exited")
        log_fh.close()


def _read_token() -> str:
    try:
        with open(TOKEN_PATH, encoding="utf-8") as fh:
            return fh.read().strip()
    except OSError:
        return ""


def call_daemon(path: str, method: str = "GET", timeout: float = 5.0) -> Optional[dict]:
    token = _read_token()
    if not token:
        return None
    req = urllib.request.Request(
        f"http://127.0.0.1:{INBOX_PORT}{path}", headers={"X-Inbox-Token": token}, method=method
    )
    try:
        with _LOCAL_OPENER.open(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, OSError, ValueError):
        return None


def _spawn_detached_daemon():
    script = os.path.abspath(__file__)
    if sys.platform == "win32":
        pyw = os.path.join(os.path.dirname(sys.executable), "pythonw.exe")
        exe = pyw if os.path.exists(pyw) else sys.executable
        cmd_str = f'"{exe}" -I "{script}" --daemon'
        # WMI Win32_Process.Create starts the daemon outside the host's per-command job object,
        # so it survives after the client (and the host's turn) ends.
        ps_cmd = (
            "$c = @'\n"
            f"{cmd_str}\n"
            "'@\n"
            "$r = Invoke-CimMethod -ClassName Win32_Process -MethodName Create -Arguments @{ CommandLine = $c }\n"
            "if ($r.ReturnValue -ne 0) { exit 1 }"
        )
        shell = shutil.which("pwsh") or shutil.which("powershell")
        if not shell:
            raise RuntimeError("neither pwsh nor powershell found; cannot start the daemon")
        try:
            subprocess.run([shell, "-NoProfile", "-Command", ps_cmd], check=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except (OSError, subprocess.CalledProcessError) as e:
            raise RuntimeError(f"failed to start the daemon via WMI: {e}") from e
    else:
        subprocess.Popen([sys.executable, "-I", script, "--daemon"], stdin=subprocess.DEVNULL,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                         close_fds=True, start_new_session=True)


def ensure_daemon() -> dict:
    status = call_daemon("/status", timeout=2.0)
    if status is not None:
        return status
    _spawn_detached_daemon()
    for _ in range(30):
        time.sleep(0.2)
        status = call_daemon("/status", timeout=2.0)
        if status is not None:
            return status
    raise RuntimeError(f"failed to start inbox daemon (see {LOG_PATH})")


def wait_once() -> Optional[dict]:
    """Block until the next Discord wake. Returns the daemon's reply, or None if it went away."""
    ensure_daemon()
    while True:
        result = call_daemon("/wait", timeout=WAIT_TIMEOUT + 60)
        if result is None or result.get("kind") != "timeout":
            return result


def main():
    if "--daemon" in sys.argv:
        run_daemon()
        return
    if "--status" in sys.argv:
        status = call_daemon("/status", timeout=2.0)
        print("stopped" if status is None else json.dumps(status))
        return
    if "--stop" in sys.argv:
        print("stopped" if call_daemon("/stop", method="POST", timeout=3.0) else "not running")
        return

    result = wait_once()
    if result is None:
        print("[inbox] daemon connection closed.", flush=True)
    elif result["kind"] in ("superseded", "stopped"):
        print(f"[inbox] {result['kind']}.", flush=True)
    else:
        print(result.get("text") or "", flush=True)


if __name__ == "__main__":
    main()
