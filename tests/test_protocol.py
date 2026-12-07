"""复制协议测试：闭包门禁、损坏重试、保留触发、晚 ACK、运行时降级、重启恢复。"""

import tempfile
import unittest
from pathlib import Path

from logobj.protocol import Ack, Clock, Cluster
from logobj.segments import segment_filename


def build_cluster(td: str, grace: float = 30.0, t0: float = 1000.0) -> Cluster:
    return Cluster(Path(td) / "cl", clock=Clock(t0), grace=grace)


class TestClosureGate(unittest.TestCase):
    def test_pending_generation_keeps_serving_old_generation(self):
        """索引/段未拉齐前，副本绝不切换 CURRENT，旧代读持续可用。"""
        with tempfile.TemporaryDirectory() as td:
            c = build_cluster(td)
            st = c.store
            st.put("k", b"v1")
            st.seal_active()                 # S1 id=1
            g1 = st.publish_generation()    # gen1 refs {1}
            r = c.add_replica("r", "incremental")
            c.announce(g1)
            c.reconcile("r")
            self.assertEqual(r.active_gen, 1)
            self.assertEqual(r.get("k"), b"v1")

            g2, stats = c.compact([1])      # C2 id=2, gen2 refs {2}
            self.assertEqual(stats.compact_id, 2)

            c.net.stall("r")
            c.announce(g2)                  # 公告排队
            c.reconcile("r")
            self.assertEqual(r.active_gen, 1)
            self.assertEqual(c.net.pending_jobs("r"), 1)

            c.pump("r")                     # 投递公告
            c.reconcile("r")                # 规划并请求索引（请求仍排队）
            self.assertIsNone(r.pending_index)
            self.assertEqual(r.active_gen, 1)
            self.assertEqual(r.get("k"), b"v1")  # 旧代仍服务

            c.pump("r")                     # 投递索引
            c.reconcile("r")                # 索引就绪，请求段 C2（排队）
            self.assertIsNotNone(r.pending_index)
            self.assertEqual(r.pending_index.gen, 2)
            self.assertEqual(r.active_gen, 1)
            self.assertEqual(r.get("k"), b"v1")  # 关键：pending 期间读不中断

            c.pump("r")                     # 投递段
            c.reconcile("r")                # 校验闭包 -> 安装 + ACK
            self.assertEqual(r.active_gen, 2)
            self.assertEqual(r.get("k"), b"v1")
            self.assertIn(2, r.have)

    def test_corrupt_segment_is_rejected_and_retried(self):
        with tempfile.TemporaryDirectory() as td:
            c = build_cluster(td)
            st = c.store
            for k in ("a", "b", "c"):
                st.put(k, b"x" * 32)
            st.seal_active()
            g1 = st.publish_generation()
            r = c.add_replica("r", "incremental")
            c.net.corrupt_next_segment("r", 1)
            c.announce(g1)
            c.reconcile("r")
            bad = [e for e in r.events if e["kind"] == "segment_bad_hash"]
            self.assertEqual(len(bad), 1)
            self.assertEqual(r.active_gen, 1)
            self.assertEqual(r.get("a"), b"x" * 32)


class TestRetentionAndLateAck(unittest.TestCase):
    def test_all_acks_confirmed_reclaims_before_grace(self):
        with tempfile.TemporaryDirectory() as td:
            c = build_cluster(td, grace=300)
            st = c.store
            st.put("a", b"1")
            st.seal_active()                # S1
            g1 = st.publish_generation()
            r1 = c.add_replica("r1", "incremental")
            r2 = c.add_replica("r2", "snapshot")
            c.announce(g1)
            c.reconcile_all()
            self.assertEqual({r.active_gen for r in c.replicas.values()}, {1})

            g2, _ = c.compact([1])          # C2，hold gen2 {1}，deadline=1300
            c.announce(g2)
            c.reconcile_all()

            evs = c.coord.reclaim_events
            self.assertEqual(len(evs), 1)
            self.assertEqual(evs[0].reason, "all_replicas_confirmed")
            self.assertEqual(evs[0].at, 1000.0)
            self.assertFalse((st.seg_dir / segment_filename(1)).exists())
            self.assertTrue((st.seg_dir / segment_filename(2)).exists())
            self.assertTrue(c.coord.holds[2].closed)

    def test_grace_expiry_reclaims_despite_slow_replica(self):
        with tempfile.TemporaryDirectory() as td:
            c = build_cluster(td, grace=30)
            st = c.store
            st.put("a", b"1")
            st.seal_active()
            g1 = st.publish_generation()
            slow = c.add_replica("slow", "incremental")
            c.announce(g1)
            c.reconcile("slow")
            # 主端直接换代并退役 S1（slow 不再跟进）
            g2, _ = c.compact([1])
            c.announce(g2)
            # 不 reconcile slow；把时钟推过宽限
            c.clock.advance(31)
            evs = c.evaluate_retention()
            self.assertEqual(len(evs), 1)
            self.assertEqual(evs[0].reason, "grace_expired")
            self.assertEqual(evs[0].blockers, {"slow": 1})
            self.assertFalse((st.seg_dir / segment_filename(1)).exists())

            # 晚到的 gen1 ACK（回收之后）：只记录，不复活空间、不新增回收
            c.net.post_ack(Ack("slow", 1, [1], ts=999.0))
            self.assertTrue(any(e.kind == "late_ack" for e in c.coord.events))
            self.assertFalse((st.seg_dir / segment_filename(1)).exists())
            c.evaluate_retention()
            self.assertEqual(len(c.coord.reclaim_events), 1)
            self.assertEqual(c.coord.replicas["slow"].last_confirmed_gen, 1)

    def test_slow_recovers_via_compacted_path_after_reclaim(self):
        """端到端：落后副本的增量链所需旧段已回收 -> 规划改选压缩快照并追平。"""
        with tempfile.TemporaryDirectory() as td:
            c = build_cluster(td, grace=30)
            st = c.store
            # gen1 三段 {1,2,3}
            for batch in (("a", "b"), ("c",), ("d",)):
                for k in batch:
                    st.put(k, b"v1")
                st.seal_active()
            g1 = st.publish_generation()
            r = c.add_replica("slow", "incremental")
            c.announce(g1)
            c.reconcile("slow")
            self.assertEqual(r.have, {1, 2, 3})

            # gen2 增加 S4、S5
            st.put("e", b"v1"); st.seal_active()   # id4
            st.put("f", b"v1"); st.seal_active()   # id5
            st.publish_generation()                # gen2 refs 1..5
            # gen3 合并 [2,3,4] -> C6，闭包 {1,5,6}
            g3, stats = c.compact([2, 3, 4])
            self.assertEqual(stats.compact_id, 6)

            # 回收前，副本按真实状态机入口制定“逐代增量链”计划：
            # 此时 S4 仍在盘，规划器判定 chain 可行，且链条确实要拉 #4。
            r.desired_gen = 3
            r._make_plan(c.net)
            self.assertEqual(r.plan.route, "chain")
            self.assertEqual(r.plan.stages, [2, 3])
            self.assertIn(4, r.plan.fetch_segments)
            chain_plan_event = [e for e in r.events if e["kind"] == "plan"][-1]

            # 宽限到期回收 {2,3,4}（slow 仍在 gen1，其 gen1 ACK 已确认到 gen1）
            c.clock.advance(31)
            c.evaluate_retention()
            self.assertFalse((st.seg_dir / segment_filename(4)).exists())

            # 执行中，chain 对 #4 的拉取在传输面真实撞上 SegmentReclaimed：
            # ErrorMsg -> _on_error 记录 fetch_error/replan -> 强制直取快照。
            c.reconcile("slow")

            self.assertEqual(r.active_gen, 3)
            fetch_errors = [e for e in r.events if e["kind"] == "fetch_error"]
            self.assertEqual(len(fetch_errors), 1, msg=f"events={[e['kind'] for e in r.events]}")
            self.assertIn("segment 4 reclaimed", fetch_errors[0]["detail"])
            self.assertTrue(any(e["kind"] == "replan" for e in r.events))
            replan_events = [e for e in r.events if e["kind"] == "plan"]
            self.assertTrue(replan_events[-1]["detail"].startswith("选择路线 snapshot"),
                            msg=replan_events[-1]["detail"])
            # 恢复后全部键可读（含经 C6 的 c/d/e 与经 S5 的 f）
            for k in ("a", "b", "c", "d", "e", "f"):
                self.assertEqual(r.get(k), b"v1", k)
            self.assertEqual(c.coord.replicas["slow"].last_confirmed_gen, 3)
            # 链计划与降级计划都留下了决策痕迹
            self.assertIn("选择路线 chain", chain_plan_event["detail"])


class TestReplicaRestart(unittest.TestCase):
    def test_replica_reloads_installed_generation_from_disk(self):
        with tempfile.TemporaryDirectory() as td:
            c = build_cluster(td)
            st = c.store
            st.put("k", b"persist")
            st.seal_active()
            g1 = st.publish_generation()
            r = c.add_replica("r", "incremental")
            c.announce(g1)
            c.reconcile("r")
            root = r.root
            # 用同一目录新建副本对象（模拟副本进程重启）
            from logobj.protocol import Replica
            r2 = Replica("r", "incremental", root, c.clock)
            self.assertEqual(r2.active_gen, 1)
            self.assertEqual(r2.have, {1})
            self.assertEqual(r2.get("k"), b"persist")


if __name__ == "__main__":
    unittest.main()
