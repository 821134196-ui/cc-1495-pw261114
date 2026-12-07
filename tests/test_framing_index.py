"""帧格式与索引代际的单元测试。"""

import os
import tempfile
import unittest
from pathlib import Path

from logobj.errors import IndexCorrupt
from logobj.framing import (
    atomic_write_bytes,
    encode_record,
    scan_segment,
    sha256_bytes,
)
from logobj.index import (
    IndexGeneration,
    IndexEntry,
    SegmentRef,
    inject_torn_write,
    recover_generations,
    write_current_pointer,
    CurrentPointer,
)


class TestFraming(unittest.TestCase):
    def test_roundtrip_records(self):
        frames = b"".join([
            encode_record(1, "k1", b"hello"),
            encode_record(2, b"\x00\xff", b"bin\x00value"),
            encode_record(3, "del", b"", tombstone=True),
        ])
        scan = scan_segment(frames)
        self.assertTrue(scan.clean)
        self.assertEqual([r.seq for r in scan.records], [1, 2, 3])
        self.assertEqual(scan.records[0].key, b"k1")
        self.assertEqual(scan.records[0].value, b"hello")
        self.assertEqual(scan.records[1].key, b"\x00\xff")
        self.assertEqual(scan.records[2].tombstone, True)
        # offset/length 可精确切回帧
        r0 = scan.records[0]
        self.assertEqual(frames[r0.offset:r0.offset + r0.length],
                         encode_record(1, "k1", b"hello"))

    def test_crc_corruption_detected(self):
        frame = bytearray(encode_record(1, "k", b"v"))
        frame[-5] ^= 0xFF  # 翻转 CRC 前的数据字节
        scan = scan_segment(bytes(frame))
        self.assertFalse(scan.clean)
        self.assertEqual(scan.records, [])  # 首帧即坏

    def test_torn_tail_keeps_complete_prefix(self):
        good = encode_record(1, "k1", b"x" * 20)
        second = encode_record(2, "k2", b"y" * 20)
        data = good + second[: len(second) // 2]  # 第二帧只写一半
        scan = scan_segment(data)
        self.assertFalse(scan.clean)
        self.assertEqual(len(scan.records), 1)
        self.assertEqual(scan.records[0].seq, 1)
        self.assertIsNotNone(scan.torn_offset)

    def test_atomic_write_is_complete_or_absent(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "a" / "f.bin"
            atomic_write_bytes(p, b"hello")
            self.assertEqual(p.read_bytes(), b"hello")
            leftovers = list(Path(td).rglob(".*.tmp.*"))
            self.assertEqual(leftovers, [])


class TestIndexGeneration(unittest.TestCase):
    def _gen(self, gen=1):
        return IndexGeneration(
            gen=gen, created_at=1.0, max_seq=3,
            entries=[IndexEntry(b"k", 3, 7, 0, 100)],
            refs=[SegmentRef(7, "compact", 100, sha256_bytes(b"seg"))],
            parent=gen - 1 or None,
        )

    def test_encode_decode_roundtrip(self):
        g = self._gen()
        wire = g.encode()
        g2 = IndexGeneration.decode(wire, expected_gen=1)
        self.assertEqual(g2.gen, 1)
        self.assertEqual(g2.entries[0].key, b"k")
        self.assertEqual(g2.refs[0].sha256, sha256_bytes(b"seg"))
        self.assertEqual(g2.digest, g.digest)

    def test_torn_index_rejected(self):
        g = self._gen(2)
        wire = g.encode()
        for cut in (10, len(wire) // 2, len(wire) - 5):
            with self.assertRaises(IndexCorrupt):
                IndexGeneration.decode(wire[:cut], expected_gen=2)

    def test_scan_picks_latest_valid_with_closure(self):
        with tempfile.TemporaryDirectory() as td:
            idx = Path(td) / "index"
            g1 = self._gen(1)
            g2 = self._gen(2)
            g1.save_atomic(idx)
            g2.save_atomic(idx)
            # 把 gen2 文件截成半写
            inject_torn_write(idx / f"index-gen-000002.json", 0.3)
            write_current_pointer(idx, CurrentPointer(
                gen=2, file="index-gen-000002.json", sha256="x", updated_at=2.0))
            report = recover_generations(idx)
            self.assertEqual(report.selected_gen, 1)
            self.assertEqual(set(report.valid), {1})
            self.assertTrue(any("gen-000002" in c.path for c in report.corrupt))

    def test_pointer_to_valid_new_gen_wins(self):
        with tempfile.TemporaryDirectory() as td:
            idx = Path(td)
            self._gen(1).save_atomic(idx)
            g2 = self._gen(2)
            g2.save_atomic(idx)
            write_current_pointer(idx, CurrentPointer(
                gen=2, file="index-gen-000002.json", sha256=g2.digest or "",
                updated_at=2.0))
            report = recover_generations(idx)
            self.assertEqual(report.selected_gen, 2)


if __name__ == "__main__":
    unittest.main()
