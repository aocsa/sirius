import hashlib
import struct
import tempfile
import unittest
from pathlib import Path
from uuid import uuid4

from join_stats import overlap
from phase2_host import fingerprint
from phase2_io import _duration, _outside
from phase2_ledger import _compare, _totals
from validate_datasets import check_replica


class Phase2Tests(unittest.TestCase):
    def test_overlapping_windows_are_not_additive(self):
        spans = [("read", -2, 7), ("read", 3, 5), ("compute", 5, 9)]
        ms = overlap(spans, 0, 10)
        self.assertEqual(ms, {"read": 5e-6, "compute+read": 2e-6,
                              "compute": 2e-6, "other": 1e-6})
        self.assertEqual(_duration([(0, 7), (3, 5), (4, 8)]), 8)
        self.assertEqual(list(_outside([(0, 10)], [(2, 3), (3, 7)])), [(0, 2), (7, 10)])

    def test_fingerprint_preserves_split_bounds(self):
        def digest(root, size):
            path = f"{root}/lineitem/part-000.parquet".encode()
            body = (b"TPA2"+str(uuid4()).encode()+struct.pack("<I", len(path))
                    +path+struct.pack("<QQ",0,size))
            return fingerprint((struct.pack("<I",len(body))+body)*4, Path(root))
        self.assertEqual(digest("/short", 22), digest("/a/longer/root", 22))
        self.assertNotEqual(digest("/short", 22), digest("/short", 23))

    def test_replica_rejects_extra_or_modified_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = dict(sf=100, validated=True, root="/original", files=[])
            for table in ("orders", "lineitem"):
                (root/table).mkdir()
                (root/table/"a.parquet").write_bytes(b"ok")
                source["files"].append(dict(path=f"{table}/a.parquet", size=2,
                                            sha256=hashlib.sha256(b"ok").hexdigest()))
            pin = check_replica(root, source)
            path = root/"orders/a.parquet"
            path.write_bytes(b"no")
            with self.assertRaises(ValueError):
                check_replica(root, source)
            (root/"orders/unexpected").touch()
            with self.assertRaises(ValueError):
                check_replica(root, source, pin)

    def test_no_padding_attribution_without_transport_proof(self):
        sender = dict(logical=92, packed=96, transfer=96, bytes=92, headers=1,
                      writes=1, rows=3, alignment_ok=1, tier="gpu")
        receiver = dict(sender, tier="host", bytes=96)
        self.assertEqual(_compare(sender, receiver, _totals()), "host_alignment_padding")
        for change in (dict(transfer=95), dict(rows=4), dict(alignment_ok=0)):
            self.assertEqual(_compare(sender, dict(receiver, **change), _totals()),
                             "inconsistent_transport")
        self.assertEqual(_compare(sender, dict(receiver, bytes=97), _totals()),
                         "host_unexplained")
