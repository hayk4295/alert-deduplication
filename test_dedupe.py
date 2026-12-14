import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

CLI = Path(__file__).resolve().parent / "dedupe.py"


def event(t, state="firing", key="web", source="unit"):
    return {"timestamp": t, "source": source, "key": key, "state": state}


def execute(*events, args=(), exit_code=0):
    body = "".join(json.dumps(e) + "\n" for e in events)
    r = subprocess.run([sys.executable, str(CLI), "--window-seconds", "10", *args],
                       input=body, capture_output=True, text=True, timeout=5)
    if r.returncode != exit_code:
        raise AssertionError(r)
    return [json.loads(line)["dedupe_decision"] for line in r.stdout.splitlines()]


class DedupeTests(unittest.TestCase):
    def test_window_not_extended_by_duplicate_and_exact_boundary(self):
        self.assertEqual(execute(event(100), event(106), event(109), event(110)),
                         ["forward", "suppress", "suppress", "forward"])

    def test_recovery_and_late_events(self):
        self.assertEqual(execute(event(100), event(104, "resolved"), event(103), event(105)),
                         ["forward", "forward", "out_of_order", "forward"])

    def test_namespaces(self):
        self.assertEqual(execute(event(100), event(100,key="disk"), event(100,source="other")),
                         ["forward", "forward", "forward"])

    def test_invalid_batch_does_not_poison_persistent_state(self):
        with tempfile.TemporaryDirectory() as tmp:
            opts = ("--db", str(Path(tmp) / "history.sqlite3"))
            self.assertEqual(execute(event(100), event("bad"), args=opts, exit_code=2), [])
            self.assertEqual(execute(event(100), args=opts), ["forward"])
            self.assertEqual(execute(event(105), args=opts), ["suppress"])

    def test_forward_only(self):
        self.assertEqual(execute(event(100), event(101), event(105, "resolved"),
                                 args=("--only-forwarded",)), ["forward", "forward"])
