#!/usr/bin/env python3
"""
Read a channel's messages with the bot token, oldest first.

    python discord_read.py <channel_id> (--after <message_id> | --before <message_id>) [--limit N]

Prints "=== <id> <username> <timestamp> reply_to=<id>" then the content, plus attachment URLs.
Token: DISCORD_BOT_TOKEN.
"""

import argparse
import json
import os
import sys
import urllib.request

API = "https://discord.com/api/v10"


def main():
    if sys.stdout is not None:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser()
    ap.add_argument("channel_id")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--after")
    g.add_argument("--before")
    ap.add_argument("--limit", type=int, default=100)
    a = ap.parse_args()

    q = f"after={a.after}" if a.after else f"before={a.before}"
    req = urllib.request.Request(
        f"{API}/channels/{a.channel_id}/messages?{q}&limit={min(max(a.limit, 1), 100)}",
        headers={
            "Authorization": "Bot " + os.environ["DISCORD_BOT_TOKEN"],
            "User-Agent": "DiscordBot (https://github.com/misaligned-nocturne/discord-agent-bridge, 1.0)",
        },
    )
    with urllib.request.urlopen(req) as r:
        msgs = json.load(r)
    for m in sorted(msgs, key=lambda m: int(m["id"])):
        ref = (m.get("message_reference") or {}).get("message_id", "")
        print(f"=== {m['id']} {m['author']['username']} {m['timestamp'][:19]} reply_to={ref}")
        print(m["content"])
        for att in m.get("attachments", []):
            print("[attachment]", att["filename"], att["url"])


if __name__ == "__main__":
    main()
