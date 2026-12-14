# Alert Deduplication

A local Python CLI for replaying or filtering JSON Lines notification batches. It labels which events should be forwarded, suppressed, or reviewed for timestamp ordering. It does not send notifications or reach any external service.

Requires Python 3.10+; no extra dependencies.

    python dedupe.py --input events.jsonl --window-seconds 60

JSONL uses one object per line, with `source`, `key`, an integer Unix timestamp in UTC seconds, and `state` (`firing` or `resolved`). Extra fields pass through unchanged, so use only data you intend to print. Input defaults to stdin. Add `--only-forwarded` to emit only events marked `forward`; review late events in unfiltered output.

## Decision rule

- The first event per source/key and any state change are always forwarded.
- Repeats of the same state are suppressed until the stated number of seconds since the last forwarded event. A suppressed repeat does not extend the window.
- A timestamp older than the most recent observed timestamp for that source/key is marked `out_of_order` without changing state. Equal timestamps are processed in input order.
- The entire bounded input is validated before a database write. No external delivery is attempted. For cross-run state, use a local `--db alert-history.sqlite3`. Without that flag, each run starts fresh.
- SQLite keeps one row per source/key until you retire the state file. Do not use keys containing unique IDs for every individual repeat. A crash after committing state but before downstream consumption can lose forwarding decisions; this is not a transactional delivery queue.

## Exercise

Run the example. The second line is suppressed, the disk alert is independent, the recovery goes through, and the late alert is marked out of order. Increase the second line’s timestamp and adjust the following timestamps to remain ordered; confirm when the second event crosses the repeat window. Try the same event twice in separate invocations with a fresh persistent state file and compare the outputs.

## Tests

    python -m unittest discover -v
