"""把完整剧本当作回归测试：run_demo 的全部断言必须通过。"""

import tempfile
import unittest
from pathlib import Path

from logobj.scenario import run_demo


class TestFullScenario(unittest.TestCase):
    def test_demo_script_all_checks_pass(self):
        with tempfile.TemporaryDirectory() as td:
            result = run_demo(Path(td) / "demo-run", verbose=False)
            failures = [(c.name, c.detail) for c in result.checks if not c.ok]
            self.assertEqual(failures, [], msg=f"场景断言失败: {failures}")
            self.assertGreaterEqual(len(result.checks), 35)

            cl = result.cluster
            self.assertIsNotNone(cl)
            # 所有副本最终都到 gen6，且 17 键可读由剧本断言覆盖
            self.assertEqual({r.active_gen for r in cl.replicas.values()}, {6})
            reasons = {(e.successor_gen, e.reason) for e in cl.coord.reclaim_events}
            self.assertIn((4, "grace_expired"), reasons)       # 慢副本 + 宽限兜底
            self.assertIn((6, "all_replicas_confirmed"), reasons)  # 引用确认快路径
            reclaimed = {s for ev in cl.coord.reclaim_events for s in ev.segment_ids}
            self.assertEqual(reclaimed, {1, 2, 3, 4, 5, 6, 7})

            # 半写索引恢复：首次恢复选择 gen2，修复重发后再次恢复选 gen3
            crash = result.crash
            self.assertEqual(crash["report"].selected_gen, 2)
            q = Path(td) / "demo-run" / "crash" / "quarantine"
            self.assertTrue((q / "index-gen-000003.json").exists())

            # 产物文件真实落盘
            primary = Path(td) / "demo-run" / "cluster" / "primary"
            self.assertTrue((primary / "index" / "CURRENT").exists())
            self.assertTrue((primary / "catalog.json").exists())
            self.assertTrue((primary / "segments" / "seg-000008.seg").exists())

    def test_demo_is_deterministic_across_runs(self):
        with tempfile.TemporaryDirectory() as td1, tempfile.TemporaryDirectory() as td2:
            r1 = run_demo(Path(td1) / "d", verbose=False)
            r2 = run_demo(Path(td2) / "d", verbose=False)
            self.assertTrue(r1.success and r2.success)
            self.assertEqual([c.name for c in r1.checks], [c.name for c in r2.checks])


if __name__ == "__main__":
    unittest.main()
