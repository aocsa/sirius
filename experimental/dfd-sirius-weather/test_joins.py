"""CPU checks for the four-rank bridge. Use unittest with BRIDGE_BUILD set."""
import asyncio
import json
import os
from pathlib import Path
import struct
import subprocess
import tempfile
import unittest

from join_reference import validate_result
from run import execute, frames
from validate_datasets import check_manifest

BASE = Path("/tmp/dist/tpch-joins")


class Contracts(unittest.TestCase):
    def test_frame_truncation_and_missing_rank(self):
        frame = struct.pack("<I", 4) + b"TPA2"
        self.assertEqual(len(frames(frame * 4)), 4)
        for blob in (frame * 3, frame * 3 + frame[:-1], frame * 5):
            with self.assertRaises(ValueError):
                frames(blob)

    def test_duplicate_output_key_and_out_of_order(self):
        with tempfile.TemporaryDirectory() as tmp:
            ref = Path(tmp, "ref")
            ref.write_text(json.dumps([["MAIL", 12, 4], ["SHIP", 3, 6]]))
            result = Path(tmp, "result")
            for rows in ("MAIL\t12\t4\nMAIL\t12\t4\n", "SHIP\t3\t6\nMAIL\t12\t4\n"):
                result.write_text(rows)
                with self.assertRaises(ValueError):
                    validate_result(result, ref)

    def test_worker_timeout_cancels_peers(self):
        # These children never initialize a GPU. The supervisor must still
        # release every process if a rank misses the readiness barrier.
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp)
            worker = dest / "stall"
            worker.write_text("#!/bin/sh\necho $$ > pid-$SIRIUS_EXCHANGE_WORKER\nexec cat >/dev/null\n")
            worker.chmod(0o700)
            with self.assertRaises(TimeoutError):
                asyncio.run(asyncio.wait_for(execute(worker, [b"x"] * 4, dest, "fused"), 1))
            for i in range(4):
                pid = int((dest / f"pid-{i}").read_text())
                self.assertFalse(Path(f"/proc/{pid}").exists())

    @unittest.skipUnless((BASE/"validation/sf10.json").exists(), "requires NVMe manifest")
    def test_stale_metadata(self):
        data = json.loads((BASE/"validation/sf10.json").read_text())
        data["files"][0]["mtime_ns"] += 1
        with tempfile.TemporaryDirectory() as tmp:
            bad = Path(tmp, "stale.json")
            bad.write_text(json.dumps(data))
            with self.assertRaisesRegex(ValueError, "stale"):
                check_manifest("/tmp/tpch/sf10", bad)

    @unittest.skipUnless(os.getenv("BRIDGE_BUILD") and (BASE/"fixtures/refs").exists(),
                         "requires a planner and the join fixture")
    def test_planner(self):
        planner = Path(os.environ["BRIDGE_BUILD"]) / "target/debug/weather-planner"
        for q, variant in [(12,"broadcast"), (12,"partitioned"), (3,"orders-copy"),
                           (3,"customer-copy"), (5,"asia-copy"), (5,"native")]:
            sql = (BASE / f"fixtures/refs/q{q}.sql").read_text()
            cmd = [planner, BASE / "fixtures", "1", sql, "joins"]
            env = dict(os.environ, JOIN_STRATEGY=variant, JOIN_FILTER="off")
            output = subprocess.check_output(cmd, env=env, stderr=subprocess.PIPE, timeout=15)
            self.assertTrue(all(f[4:8] == b"TPA2" for f in frames(output)))
            if variant == "asia-copy":
                cmd[3] = sql.replace("AND c_nationkey = s_nationkey", "")
                bad = subprocess.run(cmd, env=env, capture_output=True, timeout=15)
                self.assertNotEqual(bad.returncode, 0)
                self.assertFalse(bad.stdout)
