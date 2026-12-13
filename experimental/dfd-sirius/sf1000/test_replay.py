"""CPU-only regression test for the two replay schedules and the timing boundary."""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

with patch.dict(os.environ, DATA="/", OUT="/", CARGO_TARGET_DIR="/"):
    import replay


class ReplayTest(unittest.TestCase):
    def test_schedules(self):
        def run(label, engine, cases):
            path = replay.output / label
            path.mkdir()
            rows = [{"kind": "prime", "case": "q6", "elapsed_ms": 80000}]
            counts = {"q1": 4, "q6": 1, "q3": 10, "q5": 5, "q12": 2, "q12-filter": 2}
            for case in cases:
                rows.append(
                    {
                        "kind": "trial",
                        "case": case,
                        "elapsed_ms": 1000,
                        "setup_ms": 5000,
                        "rows": counts[case],
                    }
                )
            (path / "raw.jsonl").write_text("\n".join(map(json.dumps, rows)))
            (path / "meta.jsonl").write_text('{"success":true}\n')

        for mode, rounds in [("fastest", [5]), ("five", [1, 2, 3, 4, 5])]:
            with (
                self.subTest(mode=mode),
                tempfile.TemporaryDirectory() as tmp,
                patch.object(replay, "output", Path(tmp)),
                patch.object(replay, "session", autospec=True, side_effect=run),
                patch.object(replay, "log"),
            ):
                replay.run_pairs(mode)
                rows = json.loads((Path(tmp) / "results.json").read_text())
                self.assertEqual(
                    [r["round"] for r in rows], [n for n in rounds for _ in range(2)]
                )
                for i, n in enumerate(rounds):
                    pair = rows[2 * i : 2 * i + 2]
                    expected = ["dfd", "native"] if n % 2 else ["native", "dfd"]
                    self.assertEqual([r["engine"] for r in pair], expected)
                    for r in pair:
                        self.assertEqual(r["suite_s"], 6)
                        self.assertEqual(r["setup_s"], 5)
                        self.assertEqual(
                            list(r["seconds"]), replay.orders[n - 1].split()
                        )
                self.assertEqual(
                    list(rows[-1]["seconds"]),
                    ["q3", "q5", "q6", "q1", "q12", "q12-filter"],
                )


if __name__ == "__main__":
    unittest.main()
