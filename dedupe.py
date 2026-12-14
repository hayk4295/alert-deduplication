"""Label repeated event notifications in a bounded local JSON Lines batch."""
from __future__ import annotations

import argparse
from contextlib import closing
import json
from pathlib import Path
import re
import sqlite3
import sys

LIMIT_BYTES_PER_LINE = 16_384
LIMIT_LINES = 2_000
MAX_EPOCH = 4_102_444_800
SCHEMA = """
CREATE TABLE IF NOT EXISTS alert_history (
    source TEXT NOT NULL,
    alert_key TEXT NOT NULL,
    last_state TEXT NOT NULL,
    last_observed INTEGER NOT NULL,
    last_forwarded INTEGER NOT NULL,
    PRIMARY KEY(source,alert_key)
);
"""


def reject_constant(_):
    raise ValueError("nonstandard JSON value")


def read_events(handle):
    accepted = []
    for line_no in range(1, LIMIT_LINES + 2):
        raw = handle.readline(LIMIT_BYTES_PER_LINE + 1)
        if not raw:
            return accepted
        if line_no > LIMIT_LINES or len(raw) > LIMIT_BYTES_PER_LINE:
            raise ValueError("batch exceeds 2,000 physical lines or 16,384 bytes per line")
        if not raw.strip():
            continue
        try:
            item = json.loads(raw.decode("utf-8"), parse_constant=reject_constant)
            if not isinstance(item, dict) or "dedupe_decision" in item:
                raise ValueError
            for name in ("source", "key"):
                value = item.get(name)
                if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:/ -]{0,127}", value):
                    raise ValueError
            stamp = item.get("timestamp")
            if type(stamp) is not int or not 0 <= stamp <= MAX_EPOCH:
                raise ValueError
            # Reject payloads that cannot be safely emitted before committing state.
            json.dumps(item, allow_nan=False)
            if item.get("state") not in ("firing", "resolved"):
                raise ValueError
        except (ValueError, RecursionError, UnicodeError):
            raise ValueError(f"line {line_no}: expected valid source, key, timestamp, and state") from None
        accepted.append(item)
    return accepted


def decide(conn, events, window_seconds):
    output = []
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        for row in events:
            source, key, stamp, state = (row[k] for k in ("source", "key", "timestamp", "state"))
            prev = conn.execute(
                "SELECT last_state,last_observed,last_forwarded FROM alert_history WHERE source=? AND alert_key=?",
                (source, key),
            ).fetchone()
            if prev is not None and stamp < prev[1]:
                output.append({**row, "dedupe_decision": "out_of_order"})
                continue
            forward = prev is None or state != prev[0] or stamp - prev[2] >= window_seconds
            if forward:
                conn.execute(
                    "INSERT INTO alert_history VALUES(?,?,?,?,?) ON CONFLICT(source,alert_key) DO UPDATE SET "
                    "last_state=excluded.last_state,last_observed=excluded.last_observed,"
                    "last_forwarded=excluded.last_forwarded", (source, key, state, stamp, stamp),
                )
            else:
                conn.execute("UPDATE alert_history SET last_observed=? WHERE source=? AND alert_key=?",
                             (stamp, source, key))
            output.append({**row, "dedupe_decision": "forward" if forward else "suppress"})
    return output


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", type=Path, help="JSONL file; default is stdin")
    p.add_argument("--db", default=":memory:", help="SQLite state path; default is ephemeral")
    p.add_argument("--window-seconds", type=int, default=300)
    p.add_argument("--only-forwarded", action="store_true")
    args = p.parse_args()
    try:
        if not 1 <= args.window_seconds <= 604800:
            raise ValueError("window-seconds must be 1–604800")
        if args.input is None:
            events = read_events(sys.stdin.buffer)
        else:
            with args.input.open("rb") as f:
                events = read_events(f)
        with closing(sqlite3.connect(args.db)) as conn:
            conn.executescript(SCHEMA)
            result = decide(conn, events, args.window_seconds)
        for row in result:
            if not args.only_forwarded or row["dedupe_decision"] == "forward":
                print(json.dumps(row, separators=(",", ":"), allow_nan=False))
    except (OSError, sqlite3.Error, ValueError) as exc:
        print(f"Cannot process alerts: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
