"""
Collects live Wikipedia edit events from Wikimedia EventStreams
and saves them as JSON Lines files (one new file per hour).

Run:  python collector/collect_edits.py
Stop: Ctrl+C
"""
import json
import os
import re
import sys
import time
from datetime import datetime, timezone

import requests

STREAM_URL = os.environ.get(
    "STREAM_URL", "https://stream.wikimedia.org/v2/stream/recentchange"
)
OUT_DIR = os.environ.get("OUT_DIR", os.path.join("data", "raw"))
# Wikimedia asks every client to identify itself.
HEADERS = {
    "User-Agent": "WikiEditAnalytics/1.0 (student project; rupalisaolikar16@gmail.com)",
    "Accept": "text/event-stream",
}
KEEP_TYPES = {"edit", "new"}  # skip log events, categorize events etc.
REVERT_RE = re.compile(r"\b(revert|reverted|undid|undo|rv)\b", re.IGNORECASE)


def clean(event):
    """Keep only the fields we need and add a few derived ones."""
    length = event.get("length") or {}
    revision = event.get("revision") or {}
    comment = event.get("comment") or ""
    ts = event.get("timestamp")
    return {
        "event_id": (event.get("meta") or {}).get("id"),
        "edit_time_utc": datetime.fromtimestamp(ts, tz=timezone.utc).isoformat() if ts else None,
        "wiki": event.get("wiki"),
        "server_name": event.get("server_name"),
        "page_title": event.get("title"),
        "namespace": event.get("namespace"),
        "edit_type": event.get("type"),
        "user_name": event.get("user"),
        "is_bot": bool(event.get("bot")),
        "is_minor": bool(event.get("minor")),
        "is_new_page": event.get("type") == "new",
        "old_length": length.get("old"),
        "new_length": length.get("new"),
        "revision_old": revision.get("old"),
        "revision_new": revision.get("new"),
        "is_revert": bool(REVERT_RE.search(comment)),
        "comment": comment[:500],
    }


def out_path():
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H")
    return os.path.join(OUT_DIR, f"edits_{stamp}.jsonl")


def collect():
    os.makedirs(OUT_DIR, exist_ok=True)
    total, backoff = 0, 1
    while True:
        try:
            print(f"Connecting to {STREAM_URL} ...", flush=True)
            with requests.get(STREAM_URL, headers=HEADERS, stream=True, timeout=(10, 60)) as r:
                r.raise_for_status()
                backoff = 1
                current, f = None, None
                for raw in r.iter_lines(decode_unicode=True):
                    if not raw or not raw.startswith("data:"):
                        continue
                    try:
                        event = json.loads(raw[5:].strip())
                    except json.JSONDecodeError:
                        continue
                    if event.get("type") not in KEEP_TYPES:
                        continue
                    path = out_path()
                    if path != current:  # new hour -> new file
                        if f:
                            f.close()
                        f, current = open(path, "a", encoding="utf-8"), path
                    f.write(json.dumps(clean(event), ensure_ascii=False) + "\n")
                    f.flush()
                    total += 1
                    if total % 1000 == 0:
                        print(f"{datetime.now():%H:%M:%S}  saved {total:,} events", flush=True)
        except KeyboardInterrupt:
            print(f"\nStopped. Total saved this run: {total:,}")
            sys.exit(0)
        except Exception as e:  # network drop, timeout etc. -> reconnect
            print(f"Connection problem: {e}. Retrying in {backoff}s", flush=True)
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)


if __name__ == "__main__":
    collect()
