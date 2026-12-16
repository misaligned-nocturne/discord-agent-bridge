#!/usr/bin/env python3
"""
Post a message to a Discord channel with the bot token, no MCP needed.

    python discord_post.py <channel_id> <message_file> [--reply-to <message_id>] [--mention <user_id> ...]

The message is read from a UTF-8 file (Discord limit: 2000 characters). Only users listed
with --mention are actually pinged; other <@id> in the text render but don't notify.
Prints the new message ID. Token: DISCORD_BOT_TOKEN.
"""

import argparse
import json
import os
import sys
import urllib.error
import urllib.request

API = "https://discord.com/api/v10"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("channel_id")
    ap.add_argument("message_file")
    ap.add_argument("--reply-to")
    ap.add_argument("--mention", nargs="*", default=[])
    a = ap.parse_args()

    content = open(a.message_file, encoding="utf-8").read().strip()
    if not content:
        sys.exit("message file is empty")
    if len(content) > 2000:
        sys.exit(f"message is {len(content)} chars; Discord allows 2000")
    body = {"content": content, "allowed_mentions": {"parse": [], "users": a.mention}}
    if a.reply_to:
        body["message_reference"] = {"message_id": a.reply_to}
    req = urllib.request.Request(
        f"{API}/channels/{a.channel_id}/messages",
        data=json.dumps(body).encode("utf-8"),
        headers={
            "Authorization": "Bot " + os.environ["DISCORD_BOT_TOKEN"],
            "Content-Type": "application/json",
            "User-Agent": "DiscordBot (https://github.com/misaligned-nocturne/discord-agent-bridge, 1.0)",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req) as r:
            print(json.load(r)["id"])
    except urllib.error.HTTPError as e:
        sys.exit(f"Discord returned {e.code}: {e.read().decode('utf-8', 'replace')}")


if __name__ == "__main__":
    main()
