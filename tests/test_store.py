"""对象库写入、合并压缩、恢复重建的测试。"""

import tempfile
import unittest
from pathlib import Path

from logobj.index import IndexGeneration, index_filename
from logobj.segments import STATE_DELETED, STATE_RETIRED
from logobj.store import ObjectStore, recover_store


def make_store(td: str, clock=lambda: 100.0) -> ObjectStore:
    return ObjectStore(Path(td) / "primary", clock=clock)


class TestStoreBasics(unittest.TestCase):
    def test_put_get_delete_and_seal(self):
        with tempfile.TemporaryDirectory() as td:
            s = make_store(td)
            s.put("a", b"alpha")
            s.put(b"b", "beta")
            self.assertEqual(s.get("a"), b"alpha")
            self.assertEqual(s.get(b"b"), b"beta")
            self.assertIsNone(s.get("missing"))
            meta = s.seal_active()
            self.assertIsNotNone(meta)
            self.assertEqual(meta.id, 1)
            self.assertTrue((s.seg_dir / meta.file).exists())
            g = s.publish_generation()
            self.assertEqual(g.gen, 1)
            self.assertEqual(g.key_count(), 2)
            # 删除后不可读
            s.delete("a")
            s.seal_active()
            s.publish_generation()
            self.assertIsNone(s.get("a"))
            self.assertEqual(s.get("b"), b"beta")

    def test_auto_roll_by_size(self):
        with tempfile.TemporaryDirectory() as td:
            s = ObjectStore(Path(td) / "p", max_segment_bytes=200)
            try:
                for i in range(20):
                    s.put(f"k{i:02d}", b"v" * 40)
                self.assertGreaterEqual(s.catalog.next_segment_id, 2)
            finally:
                s.close()


class TestCompaction(unittest.TestCase):
    def _build(self, td):
        s = make_store(td)
        # S1: k01 v1, k02 v1
        s.put("k01", "k01@v1".encode())
        s.put("k02", "k02@v1".encode())
        s.seal_active()
        # S2: k01 v2（跨段更新）, k03 v1
        s.put("k01", "k01@v2".encode())
        s.put("k03", "k03@v1".encode())
        s.seal_active()
        # S3（不参与合并）: k02 v2（比 S1 新的更新在选择集外）
        s.put("k02", "k02@v2".encode())
        s.seal_active()
        s.publish_generation()  # gen1
        return s

    def test_compact_subset_preserves_newer_outside_version(self):
        with tempfile.TemporaryDirectory() as td:
            s = self._build(td)
            g, stats = s.compact([1, 2])  # 只合并 S1/S2
            self.assertEqual(stats.compact_id, 4)  # 段号 1,2,3 已用
            # k01 的最新值在合并集内（S2 v2）-> 指向 C4
            self.assertEqual(s.get("k01"), b"k01@v2")
            entry_k01 = s.index_map[b"k01"]
            self.assertEqual(entry_k01.segment, 4)
            # k02 的最新值在未入选的 S3 -> 仍指向 #3，不能被合并段里的旧值覆盖
            self.assertEqual(s.get("k02"), b"k02@v2")
            self.assertEqual(s.index_map[b"k02"].segment, 3)
            self.assertEqual(s.get("k03"), b"k03@v1")
            # 代际闭包 = {3(S3), 4(C)}
            self.assertEqual(g.ref_ids, {3, 4})
            # 旧段状态
            self.assertEqual(s.catalog.get(1).state, STATE_RETIRED)
            self.assertEqual(s.catalog.get(2).state, STATE_RETIRED)
            self.assertEqual(s.catalog.get(1).superseded_by, 4)
            self.assertEqual(s.catalog.get(3).state, "active")
            # 合并去重确实省空间（9? 帧：S1 两帧 + S2 两帧 -> 3 个唯一键 k01/k02旧?）
            # best 键: k01(v2), k02(v1 in S1), k03 -> 3 帧；k02 活索引不指向 C4
            self.assertEqual(stats.merged_keys, 3)
            self.assertLess(stats.output_bytes, stats.input_bytes)

    def test_compact_then_full_merge_chain(self):
        with tempfile.TemporaryDirectory() as td:
            s = self._build(td)
            s.compact([1, 2])  # C4
            g2, st2 = s.compact([3, 4])  # 再合并 S3 + C4 -> C5
            self.assertEqual(g2.ref_ids, {5})
            for k, expect in [("k01", b"k01@v2"), ("k02", b"k02@v2"), ("k03", b"k03@v1")]:
                self.assertEqual(s.get(k), expect)


class TestRecovery(unittest.TestCase):
    def test_torn_latest_index_falls_back_and_rebuilds(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "db"
            clock = [2000.0]

            def clk():
                return clock[0]

            s = ObjectStore(root, clock=clk)
            s.put("a", b"a1"); s.put("b", b"b1"); s.seal_active()
            s.put("a", b"a2"); s.put("c", b"c1"); s.seal_active()
            s.publish_generation()          # gen1 refs {1,2}
            s.compact([1, 2])               # C3, gen2 refs {3}
            s.put("d", b"d1"); s.seal_active()
            g3 = s.publish_generation()     # gen3 refs {3,4}
            self.assertEqual(g3.gen, 3)

            # 半写 gen3
            from logobj.index import inject_torn_write
            inject_torn_write(root / "index" / index_filename(3), 0.4)

            recovered, report = recover_store(root, clock=clk, quarantine=True)
            self.assertEqual(report.selected_gen, 2)
            self.assertEqual(recovered.current_gen, 2)
            self.assertEqual(recovered.get("a"), b"a2")  # C3 中合并的最新值
            self.assertIsNone(recovered.get("d"))        # gen3 新键属于未生效代
            self.assertTrue((root / "quarantine" / index_filename(3)).exists())

            n = recovered.rebuild_index_from_segments()
            self.assertEqual(n, 4)  # a,b,c,d
            g3b = recovered.publish_generation()
            self.assertEqual(g3b.gen, 3)  # 坏代已隔离，编号复用
            recovered2, report2 = recover_store(root, clock=clk, quarantine=False)
            self.assertEqual(report2.selected_gen, 3)
            self.assertEqual(recovered2.get("d"), b"d1")
            self.assertEqual(recovered2.get("a"), b"a2")

    def test_crash_between_index_rename_and_current_switch(self):
        """索引文件已完整写好但 CURRENT 还指旧代：发布点以 CURRENT 为准。"""
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "db"
            s = ObjectStore(root)
            s.put("a", b"1"); s.seal_active()
            g1 = s.publish_generation()
            s.put("b", b"2"); s.seal_active()
            g2 = s.publish_generation()
            # 模拟：把 CURRENT 回滚到 gen1（gen2 文件是孤儿的已写索引）
            from logobj.index import write_current_pointer, CurrentPointer
            write_current_pointer(s.idx_dir, CurrentPointer(
                gen=1, file=index_filename(1), sha256=g1.digest or "", updated_at=0))
            recovered, report = recover_store(root, quarantine=False)
            self.assertEqual(report.selected_gen, 1)
            self.assertEqual(recovered.get("b"), None)
            # 重新提交 CURRENT -> gen2 即恢复
            write_current_pointer(s.idx_dir, CurrentPointer(
                gen=2, file=index_filename(2), sha256=g2.digest or "", updated_at=1))
            recovered2, report2 = recover_store(root, quarantine=False)
            self.assertEqual(report2.selected_gen, 2)
            self.assertEqual(recovered2.get("b"), b"2")


if __name__ == "__main__":
    unittest.main()
