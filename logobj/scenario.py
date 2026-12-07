"""端到端剧本：用真实文件与确定性网络演练题目要求的全部场景。

六幕
----
1. 初始三个封闭段 -> gen1；fast/slow 两个副本同步（slow 的 ACK 被网络扣留）。
2. 后台追加 S4/S5 并两次发代 -> gen2/gen3；slow 被滞留，停在 gen1 读旧值，
   直观展示“复制落后”与旧代仍可服务。
3. 合并 S2/S3/S4 为压缩段 C6 -> gen4（闭包 {S1,S5,C6}）。先做“索引先到、
   段未到”的朴素读法对照（找不到对象），再让 fast 经哈希失败重试后按门禁
   安装；新副本 snap 直接取压缩段闭包。展示空间账与保留持有。
4. 晚到的 gen1 ACK 在 t=1020 才送达（只作观测）；t=1034 宽限期到，
   gen4 退役段 {2,3,4} 被回收 —— 慢副本没有成为全局障碍。
5. slow 解除滞留：规划器给出「旧段增量链」（因 S4 已回收而不可行）与
   「压缩快照直取」两个候选，选择后者恢复到 gen4；随后第二轮合并 gen6，
   三副本全部及时确认 -> 引用归零提前回收 {1,5,6,7}，与宽限路径对照。
6. 独立根目录制造 gen3 索引只写一半 + 原子发布遗留 tmp，重启恢复选择
   gen2（上一完好代），隔离坏文件，从段重建后重发 gen3。

``run_demo`` 返回结构化 :class:`DemoResult`，可供 ``demo.py`` 与 unittest 共用。
"""

from __future__ import annotations

import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .framing import read_frame_value
from .index import IndexGeneration, index_filename, inject_torn_write
from .protocol import Clock, Cluster
from .segments import segment_filename
from .space import render_space_report
from .store import ObjectStore, recover_store


def V(tag: str, pad: int = 88) -> bytes:
    """带可读标签的定长值，便于在输出中辨认版本。"""
    base = f"{tag}|".encode("utf-8")
    if len(base) >= pad:
        return base
    return base + b"x" * (pad - len(base))


@dataclass
class Check:
    name: str
    ok: bool
    detail: str = ""


@dataclass
class DemoResult:
    workdir: Path
    checks: list[Check] = field(default_factory=list)
    lines: list[str] = field(default_factory=list)
    cluster: Cluster | None = None
    crash: dict[str, Any] | None = None

    @property
    def success(self) -> bool:
        return all(c.ok for c in self.checks)


class Reporter:
    def __init__(self, result: DemoResult, verbose: bool = True):
        self.result = result
        self.verbose = verbose

    def say(self, text: str = "") -> None:
        self.result.lines.append(text)
        if self.verbose:
            print(text)

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.result.checks.append(Check(name=name, ok=bool(ok), detail=detail))
        mark = "✅ PASS" if ok else "❌ FAIL"
        self.say(f"  [{mark}] {name}" + (f" —— {detail}" if detail else ""))
        return bool(ok)

    def section(self, title: str) -> None:
        self.say()
        self.say("=" * 78)
        self.say(title)
        self.say("=" * 78)

    def sub(self, title: str) -> None:
        self.say()
        self.say("-" * 78)
        self.say(title)
        self.say("-" * 78)


def trace_lines(rep, kinds: set[str] | None = None, limit: int = 12) -> list[str]:
    out = []
    for ev in rep.events:
        if kinds and ev["kind"] not in kinds:
            continue
        out.append(f"    t={ev['t']:>5.0f} [{ev['kind']}] {ev['detail']}")
    return out[-limit:]


def run_demo(workdir: str | Path | None = None, *, verbose: bool = True,
             grace: float = 30.0) -> DemoResult:
    if workdir is None:
        workdir = Path(__file__).resolve().parent.parent / ".demo-run"
    workdir = Path(workdir)
    if workdir.exists():
        shutil.rmtree(workdir)
    workdir.mkdir(parents=True, exist_ok=True)

    result = DemoResult(workdir=workdir)
    r = Reporter(result, verbose=verbose)
    say = r.say

    say("日志结构对象库：索引代际发布 + 引用确认协议 · 全场景演练")
    say(f"产物目录: {workdir}")
    say("角色: primary=主端对象库; fast=增量快副本; slow=落后慢副本(增量偏好); "
        "snap=新加入、直接取压缩段的副本")

    # ===================================================================
    # 第一幕：初始三段与 gen1
    # ===================================================================
    r.section("第一幕  初始写入：三个封闭段 S1/S2/S3，发布索引 gen1")
    clock = Clock(1000.0)
    cluster = Cluster(workdir / "cluster", clock=clock, grace=grace)
    result.cluster = cluster
    store, net, coord = cluster.store, cluster.net, cluster.coord

    fast = cluster.add_replica("fast", "incremental")
    slow = cluster.add_replica("slow", "incremental", hold_acks=True)  # gen1 ACK 扣留

    batches = [
        [("k01", V("k01@v1")), ("k02", V("k02@v1")),
         ("k03", V("k03@v1")), ("k04", V("k04@v1"))],
        [("k01", V("k01@v2")), ("k05", V("k05@v1")),
         ("k06", V("k06@v1")), ("k07", V("k07@v1"))],
        [("k02", V("k02@v2")), ("k03", V("k03@v2")),
         ("k08", V("k08@v1")), ("k09", V("k09@v1"))],
    ]
    metas = []
    for i, batch in enumerate(batches, start=1):
        for k, v in batch:
            store.put(k, v)
        meta = store.seal_active()
        metas.append(meta)
        say(f"  封段 #{meta.id} ({'data'})：{len(batch)} 条记录, "
            f"{meta.size} B, sha256={meta.sha256[:16]}…")
    g1 = store.publish_generation()
    say(f"  发布 gen{g1.gen}：{g1.key_count()} 个键，引用闭包 {sorted(g1.ref_ids)}")
    cluster.announce(g1)
    cluster.reconcile("fast")
    cluster.reconcile("slow")

    r.check("gen1 闭包恰为 {1,2,3}", g1.ref_ids == {1, 2, 3},
            f"refs={sorted(g1.ref_ids)}")
    r.check("fast/slow 均按门禁安装 gen1",
            fast.active_gen == 1 and slow.active_gen == 1)
    all_ok = all(slow.get(k) == store.get(k) for k in store.keys())
    r.check("两副本 gen1 读结果与主端一致", all_ok, f"{len(store.keys())} 键")
    r.check("slow 的 gen1 ACK 被网络扣留（控制面晚回报伏笔）",
            len(net.ack_queue) == 1 and net.ack_queue[0].replica == "slow"
            and coord.replicas["slow"].last_confirmed_gen == 0,
            f"ack_queue={len(net.ack_queue)}, slow 确认代="
            f"{coord.replicas['slow'].last_confirmed_gen}")
    say("  fast 安装轨迹：")
    for line in trace_lines(fast, {"plan", "installed"}, limit=4):
        say(line)

    # ===================================================================
    # 第二幕：复制落后 —— gen2/gen3，slow 滞留旧代
    # ===================================================================
    r.section("第二幕  复制落后：追加 S4/S5 并发 gen2/gen3，slow 被滞留")
    net.stall("slow")  # 此后 slow 的入站作业全部排队

    clock.advance(1)  # t=1001
    for k, v in [("k10", V("k10@v1")), ("k11", V("k11@v1")),
                 ("k01", V("k01@v3")), ("k12", V("k12@v1"))]:
        store.put(k, v)
    m4 = store.seal_active()
    g2 = store.publish_generation()
    cluster.announce(g2)
    cluster.reconcile("fast")
    cluster.reconcile("slow")
    say(f"  S4=#{m4.id} {m4.size}B；发布 gen{g2.gen} 闭包 {sorted(g2.ref_ids)}；"
        f"fast 已推进到 gen{fast.active_gen}，slow 仍在 gen{slow.active_gen}，"
        f"slow 排队作业 {net.pending_jobs('slow')} 个")

    clock.advance(1)  # t=1002
    for k, v in [("k13", V("k13@v1")), ("k14", V("k14@v1")),
                 ("k02", V("k02@v3")), ("k15", V("k15@v1"))]:
        store.put(k, v)
    m5 = store.seal_active()
    g3 = store.publish_generation()
    cluster.announce(g3)
    cluster.reconcile("fast")
    cluster.reconcile("slow")
    say(f"  S5=#{m5.id} {m5.size}B；发布 gen{g3.gen} 闭包 {sorted(g3.ref_ids)}；"
        f"fast 已推进到 gen{fast.active_gen}（仅补拉新段），slow 仍在 gen{slow.active_gen}")

    r.check("fast 经增量差异推进到 gen3", fast.active_gen == 3,
            f"fast.have={sorted(fast.have)}")
    r.check("slow 持续落后且未安装新代", slow.active_gen == 1
            and slow.desired_gen == 1,
            f"active={slow.active_gen}, desired={slow.desired_gen}, "
            f"queue={net.pending_jobs('slow')}")
    stale_slow = slow.get("k01")
    current_primary = store.get("k01")
    r.check("落后副本用旧代索引仍能读到一致的旧版本（不阻塞读）",
            stale_slow == V("k01@v2") and current_primary == V("k01@v3"),
            "slow 读 k01=v2(S2)，主端 k01=v3(S4)")
    fast_plan_events = [e for e in fast.events if e["kind"] == "plan"]
    if fast_plan_events:
        say("  fast 的增量追赶计划：")
        for e in fast_plan_events[-2:]:
            say(f"    t={e['t']:>5.0f} {e['detail']}")

    # ===================================================================
    # 第三幕：合并换代 gen4 + 引用闭包门禁 + 两种副本路径 + 空间账
    # ===================================================================
    r.section("第三幕  后台合并 S2/S3/S4 -> 压缩段 C6，换索引 gen4；引用确认门禁")
    clock.advance(1)  # t=1003
    g4, stats = cluster.compact([2, 3, 4])
    c6_meta = store.catalog.get(stats.compact_id)
    say(f"  合并输入段 {stats.input_segment_ids}：原始合计 {stats.input_bytes} B，"
        f"去重后压缩段 #{stats.compact_id}({c6_meta.kind}) 仅 {stats.output_bytes} B "
        f"（压缩率 {stats.ratio:.0%}，省 {stats.saved_bytes} B；"
        f"合并键 {stats.merged_keys}，重映射活条目 {stats.live_entries_remapped}）")
    say(f"  发布 gen{g4.gen}：{g4.key_count()} 键；引用闭包 {sorted(g4.ref_ids)} "
        f"（{[(r.id, r.kind) for r in g4.refs]}）；retired 映射 "
        f"{g4.retired_map}")
    r.check("gen4 闭包只含幸存者 S1/S5 与压缩段 C6",
            g4.ref_ids == {1, 5, 6}, f"refs={sorted(g4.ref_ids)}")
    r.check("被合并段登记 retired 并指向 C6",
            all(store.catalog.get(i).state == "retired"
                and store.catalog.get(i).superseded_by == 6 for i in (2, 3, 4)))

    # 3a) 朴素“索引先切”对照：此刻 fast 本地还没有 C6。
    g4_loaded = IndexGeneration.decode(store.index_wire(4))
    naive_err = None
    try:
        fast.naive_read_with_pending(g4_loaded, "k01")
    except (FileNotFoundError, KeyError, OSError) as exc:
        naive_err = f"{type(exc).__name__}: {exc}"
    say("  【故障对照】假设快副本拿到 gen4 索引就立即切换、不等段：")
    say(f"    k01 在 gen4 中定位到段 #6(C6) 偏移/帧；fast 本地无 "
        f"{segment_filename(6)} -> {naive_err}")
    r.check("朴素索引先行确实会找不到对象（协议要消除的故障）",
            naive_err is not None and "seg-000006" in naive_err, naive_err or "")

    # 3b) 新副本 snap 以 snapshot 策略加入；对 fast 的 C6 传输注入一次损坏。
    snap = cluster.add_replica("snap", "snapshot")
    net.corrupt_next_segment("fast", 6)
    cluster.announce(g4)
    cluster.reconcile("fast")
    cluster.reconcile("snap")

    bad_hash_events = [e for e in fast.events if e["kind"] == "segment_bad_hash"]
    r.check("fast 的 C6 首次传输哈希不符被拒并重试成功",
            len(bad_hash_events) >= 1 and fast.active_gen == 4
            and fast.get("k01") == V("k01@v3"),
            f"坏哈希事件 {len(bad_hash_events)} 次；fast gen{fast.active_gen}")
    r.check("门禁顺序：fast 先校验闭包后安装（事件轨迹含 segment_ready→installed）",
            any(e["kind"] == "segment_ready" and "#6" in e["detail"] for e in fast.events)
            and any(e["kind"] == "installed" and "gen4" in e["detail"] for e in fast.events))
    r.check("snap 直接取压缩段闭包并安装 gen4",
            snap.active_gen == 4 and snap.have == {1, 5, 6}
            and snap.get("k01") == V("k01@v3")
            and all(snap.get(k) == store.get(k) for k in store.keys()),
            f"snap.have={sorted(snap.have)}")
    r.check("ACK 确认：fast/snap 已到 gen4，slow 仍停在 gen1（其 gen1 ACK 未送达）",
            coord.replicas["fast"].last_confirmed_gen == 4
            and coord.replicas["snap"].last_confirmed_gen == 4
            and coord.replicas["slow"].last_confirmed_gen == 0)
    say("  fast 关键轨迹（含一次损坏重试）：")
    for line in trace_lines(fast, {"segment_bad_hash", "segment_ready", "installed", "plan"}, limit=8):
        say(line)
    say("  snap 计划与安装轨迹：")
    for line in trace_lines(snap, {"plan", "installed"}, limit=4):
        say(line)

    report_a = cluster.space_report()
    say(render_space_report(report_a, title="第三幕末 · 保留窗口内的各代空间账"))
    hold_expected = sum(store.catalog.get(i).size for i in (2, 3, 4))
    r.check("宽限未到且 slow 未确认：S2/S3/S4 作为保留持有仍在盘",
            report_a.hold_bytes == hold_expected and report_a.hold_bytes > 0,
            f"hold={report_a.hold_bytes} B, 期望 {hold_expected} B")

    # ===================================================================
    # 第四幕：晚回报 + 宽限期回收（慢副本不是全局障碍）
    # ===================================================================
    r.section("第四幕  晚回报与有界保留：迟到的 gen1 ACK；宽限到期回收旧段")
    clock.advance(17)  # t=1020，距 gen4 发布 17s，宽限 30s 未到
    delivered = net.flush_acks()
    late = coord.late_acks
    say(f"  t={clock():.0f}：网络送达扣留的 ACK {delivered} 条；"
        f"其中 slow 的 ACK 声明 gen1，而当前已发布 gen{store.current_gen}")
    for ev in coord.events:
        if ev.kind == "late_ack":
            say(f"    [协调器] t={ev.at:.0f} {ev.message}")
    r.check("晚到 ACK 被识别为 stale（gen1 < 当前 gen4）并记录",
            delivered == 1 and len(late) == 1 and late[0].gen == 1,
            f"late_acks={[(a.replica, a.gen) for a in late]}")
    r.check("晚 ACK 只把 slow 观测推进到 gen1，不触发回收、不重置宽限",
            coord.replicas["slow"].last_confirmed_gen == 1
            and coord.holds[4].closed is False)

    clock.advance(14)  # t=1034 > deadline 1033
    say(f"  t={clock():.0f}：推进保留评估（gen4 截止 t={coord.holds[4].deadline:.0f}）")
    reclaim_events = cluster.evaluate_retention()
    for ev in coord.events[-2:]:
        if ev.kind == "reclaim":
            say(f"    [协调器] t={ev.at:.0f} {ev.message}")
    r.check("宽限期到触发 grace_expired 回收 {2,3,4}",
            len(reclaim_events) == 1
            and reclaim_events[0].reason == "grace_expired"
            and set(reclaim_events[0].segment_ids) == {2, 3, 4},
            f"events={[(e.reason, e.segment_ids) for e in reclaim_events]}")
    r.check("回收后主端旧段文件已删除、catalog 标记 deleted",
            all(not (store.seg_dir / segment_filename(i)).exists()
                and store.catalog.get(i).state == "deleted" for i in (2, 3, 4)))
    r.check("回收释放字节等于三段实际大小",
            reclaim_events[0].bytes_freed == hold_expected,
            f"freed={reclaim_events[0].bytes_freed}")

    report_b = cluster.space_report()
    say(render_space_report(report_b, title="第四幕末 · 宽限回收后的各代空间账"))
    on_disk_ids = sorted(p.name for p in store.seg_dir.glob("seg-*.seg"))
    say(f"  主端 segments/ 目录现存文件: {on_disk_ids}")
    say("  → 编号 2/3/4 出现空缺：经 gen4 manifest 的 retired 映射可裁决为"
        "“已被 C6 取代并回收”，而非“尚未复制”。")
    r.check("主端段编号空缺可由 retired 映射解释",
            [Path(p).stem for p in map(Path, on_disk_ids)] ==
            [segment_filename(i).removesuffix(".seg") for i in (1, 5, 6)])

    # 一个“迟到的旧段拉取”：slow 在滞留前若已发出对旧增量段 #4 的请求，
    # 该作业此刻才随其队列一起投递；执行时主端已回收 #4，会得到 reclaimed 信号。
    net.request_segment("slow", 4)
    say("  已为 slow 排队一个对旧增量段 #4 的迟到拉取（将在下一幕投递时验证回收信号）。")

    # ===================================================================
    # 第五幕：慢副本恢复选择（增量链不可行 -> 压缩快照）+ 全确认提前回收
    # ===================================================================
    r.section("第五幕  慢副本恢复：旧段增量链 vs 压缩段直取；随后全确认驱动提前回收")
    clock.advance(6)  # t=1040
    net.release_acks("slow")
    net.unstall("slow")
    pumped = net.pump("slow")
    say(f"  解除 slow 滞留并投递积压作业 {pumped} 个"
        f"（gen2/gen3/gen4 公告 + 1 个迟到的段 #4 拉取）")

    say("  段号空缺裁决（slow 视角，目标 gen4）：")
    for row in cluster.gap_report("slow", 4):
        say(f"    #{row['seg_id']:>2} [{row['kind']:<13}] {row['verdict']}")

    say("  追赶规划候选：")
    # 先让规划器产出（reconcile 内部也会规划；这里直接展示候选）
    from .protocol import CatchupPlanner
    planner = CatchupPlanner(store)
    preview = planner.plan(slow, 4, "incremental")
    for alt in preview.alternatives:
        say(f"    {alt}")
    say(f"    => 选定路线: {preview.route}；原因: {preview.reason}")

    cluster.reconcile("slow")
    slow_plan = slow.plan  # reconcile 完成后 plan 已清空；从事件取
    plan_events = [e for e in slow.events if e["kind"] == "plan"]
    if plan_events:
        say(f"    副本实际决策: {plan_events[-1]['detail']}")
    for line in trace_lines(slow, {"fetch_error", "replan", "segment_ready",
                                   "installed", "caught_up"}, limit=10):
        say(line)

    r.check("slow 选择压缩快照直取 gen4（增量链因 S4 回收而不可行）",
            slow.active_gen == 4
            and plan_events[-1]["detail"].startswith("选择路线 snapshot")
            and "gen2" in (preview.chain_block_reason or ""),
            f"active={slow.active_gen}, blocked_at={preview.chain_blocked_at}")
    r.check("slow 复用本地 S1，仅补拉 S5 与压缩段 C6",
            slow.have == {1, 2, 3, 5, 6}, f"slow.have={sorted(slow.have)}")
    r.check("slow 恢复后全部 15 键读与主端一致",
            all(slow.get(k) == store.get(k) for k in store.keys()),
            f"{len(store.keys())} 键")
    r.check("slow 的 gen4 引用确认送达协调器",
            coord.replicas["slow"].last_confirmed_gen == 4)
    r.check("slow 本地旧段 S2/S3 仍在其自身磁盘（旧代痕迹，不影响切换）",
            (slow.seg_dir / segment_filename(2)).exists()
            and (slow.seg_dir / segment_filename(3)).exists())

    # 第二轮：新写入 S7 -> gen5；再把 {S1,S5,C6,S7} 全合并为 C8 -> gen6
    clock.advance(10)  # t=1050
    for k, v in [("k16", V("k16@v1")), ("k17", V("k17@v1")),
                 ("k04", V("k04@v2"))]:
        store.put(k, v)
    m7 = store.seal_active()
    g5 = store.publish_generation()
    cluster.announce(g5)
    cluster.reconcile_all()
    say(f"  t={clock():.0f}：新段 #{m7.id}，发布 gen{g5.gen}；三副本均推进到 "
        f"{ {rid: r.active_gen for rid, r in cluster.replicas.items()} }")
    r.check("三副本均追平 gen5",
            all(r.active_gen == 5 for r in cluster.replicas.values()))

    clock.advance(5)  # t=1055
    g6, stats6 = cluster.compact([1, 5, 6, m7.id])
    c8_id = stats6.compact_id
    cluster.announce(g6)
    cluster.reconcile_all()
    say(f"  t={clock():.0f}：第二轮合并 {stats6.input_segment_ids} -> 压缩段 "
        f"#{c8_id}（{stats6.input_bytes}B -> {stats6.output_bytes}B），发布 gen6，"
        f"闭包 {sorted(g6.ref_ids)}；三副本同步后状态="
        f"{ {rid: r.active_gen for rid, r in cluster.replicas.items()} }")

    r.check("三副本均安装 gen6 且 17 键读一致",
            all(r.active_gen == 6 for r in cluster.replicas.values())
            and all(all(r.get(k) == store.get(k) for k in store.keys())
                    for r in cluster.replicas.values()))
    gen6_events = [e for e in coord.reclaim_events if e.successor_gen == 6]
    r.check("gen6 退役段因全部副本确认而引用归零、提前回收（不等宽限）",
            len(gen6_events) == 1 and gen6_events[0].reason == "all_replicas_confirmed"
            and set(gen6_events[0].segment_ids) == {1, 5, 6, m7.id},
            f"{[(e.reason, e.segment_ids) for e in gen6_events]}")
    r.check("gen6 回收发生在宽限截止前（t=1055 < deadline 1085）",
            gen6_events[0].at == 1055.0
            and coord.holds[6].closed_reason == "all_replicas_confirmed")

    report_c = cluster.space_report()
    say(render_space_report(report_c, title="第五幕末 · 两轮回收后的各代空间账"))
    say("  回收事件时间线（各代保留空间的释放）：")
    for ev in coord.reclaim_events:
        say(f"    t={ev.at:>5.0f} gen{ev.successor_gen}: {ev.reason:<22} "
            f"段{ev.segment_ids} 释放 {ev.bytes_freed} B")
    r.check("累计回收覆盖第一轮 {2,3,4} 与第二轮 {1,5,6,7}",
            {s for ev in coord.reclaim_events for s in ev.segment_ids}
            == {1, 2, 3, 4, 5, 6, 7},
            f"已回收段={sorted(s for ev in coord.reclaim_events for s in ev.segment_ids)}")
    r.check("主端最终只剩当前代闭包段 C8 与全部索引代际文件",
            sorted(p.name for p in store.seg_dir.glob('seg-*.seg'))
            == [segment_filename(c8_id)])

    # 流量账：展示各副本实际拉取（增量 vs 快照）
    say("  各副本网络流量账（含索引字节；损坏重传会多计一次）：")
    for rid, rep in cluster.replicas.items():
        say(f"    {rid:<5} 策略={rep.strategy:<12} 最终 gen={rep.active_gen} "
            f"接收字节={net.bytes_delivered.get(rid, 0)} B, 传输次数={net.fetch_count.get(rid, 0)}")

    # ===================================================================
    # 第六幕：索引文件只写一半 -> 恢复选择
    # ===================================================================
    r.section("第六幕  索引文件只写一半：崩溃扫描与恢复选择（独立根目录）")
    crash_root = workdir / "crash"
    cclock = Clock(2000.0)
    cstore = ObjectStore(crash_root, clock=cclock)
    c_batches = [
        [("c01", V("c01@v1", 64)), ("c02", V("c02@v1", 64)),
         ("c03", V("c03@v1", 64)), ("c04", V("c04@v1", 64))],
        [("c01", V("c01@v2", 64)), ("c05", V("c05@v1", 64)),
         ("c06", V("c06@v1", 64)), ("c07", V("c07@v1", 64)),
         ("c08", V("c08@v1", 64))],
    ]
    for batch in c_batches:
        for k, v in batch:
            cstore.put(k, v)
        cstore.seal_active()
    cg1 = cstore.publish_generation()
    cg2, ccstats = cstore.compact([1, 2])
    for k, v in [("c09", V("c09@v1", 64)), ("c10", V("c10@v1", 64)),
                 ("c02", V("c02@v2", 64))]:
        cstore.put(k, v)
    cstore.seal_active()
    cg3 = cstore.publish_generation()
    say(f"  灾备库序列：gen{cg1.gen}(S1,S2) -> 合并为 C3 后 gen{cg2.gen} -> "
        f"新段 #{cstore.catalog.next_segment_id - 1} 后 gen{cg3.gen}（闭包 {sorted(cg3.ref_ids)}）")

    g3_path = crash_root / "index" / index_filename(3)
    inject_torn_write(g3_path, keep_fraction=0.4)
    tmp_leftover = crash_root / "index" / ".index-gen-000004.json.tmp.crash"
    tmp_leftover.write_bytes(b'{"format":"lobj-index-gen/1","gen":4,"entries":[{')
    say(f"  故障注入：把 {g3_path.name} 截断到 40%（模拟索引只写一半）；"
        f"并留下原子发布崩溃的临时文件 {tmp_leftover.name}")
    say(f"  半写文件大小 {g3_path.stat().st_size} B；尾部校验标记存在="
        f"{b'@lobj-sha256' in g3_path.read_bytes()}")

    recovered, report = recover_store(crash_root, clock=Clock(2001.0), quarantine=True)
    result.crash = {"report": report, "recovered": recovered}
    say("  崩溃恢复扫描结果：")
    say(f"    CURRENT 指针: gen{report.pointer.gen if report.pointer else None}")
    say(f"    有效代际: {sorted(report.valid.keys())}")
    for bad in report.corrupt:
        say(f"    损坏/拒绝: {Path(bad.path).name} -> {bad.error}")
    for t in report.orphan_temps:
        say(f"    遗留临时文件: {Path(t).name}")
    say(f"    ★ 恢复选择: gen{report.selected_gen} —— {report.selection_reason}")
    r.check("半写的 gen3 被校验拒绝",
            report.selected_gen == 2 and any("gen-000003" in c.path for c in report.corrupt),
            f"selected=gen{report.selected_gen}")
    r.check("坏索引与临时文件被隔离到 quarantine/",
            (crash_root / "quarantine" / index_filename(3)).exists()
            and (crash_root / "quarantine" / tmp_leftover.name).exists())
    r.check("恢复后的 gen2 可正确读出合并段数据（c01=v2）",
            recovered.get("c01") == V("c01@v2", 64)
            and recovered.current_gen == 2)
    r.check("回退到 gen2 后，gen3 才发布的 c09/c10 不可见（最后完好点 RPO）",
            recovered.get("c09") is None and recovered.get("c10") is None,
            "gen3 未成为有效发布，其新增键不进入恢复视图")

    # 重建 + 重发
    n_live = recovered.rebuild_index_from_segments()
    g3_repaired = recovered.publish_generation()
    say(f"  从全部段文件重建索引图：活键 {n_live} 个；重新原子发布 "
        f"{index_filename(g3_repaired.gen)}（gen{g3_repaired.gen}，"
        f"sha256={g3_repaired.digest[:16]}…，闭包 {sorted(g3_repaired.ref_ids)}）")
    recovered2, report2 = recover_store(crash_root, clock=Clock(2002.0), quarantine=False)
    say(f"  再次恢复扫描选择: gen{report2.selected_gen} —— {report2.selection_reason}")
    r.check("重建后重发 gen3 且再次恢复选择 gen3，10 键全部可读",
            g3_repaired.gen == 3 and report2.selected_gen == 3
            and all(recovered2.get(k) == V(f"{k}@v" + ("2" if k == "c01" or k == "c02" else "1"), 64)
                    for k in [f"c{i:02d}" for i in range(1, 11)])
            and recovered2.get("c02") == V("c02@v2", 64),
            f"keys={len(recovered2.index_map)}")

    # ===================================================================
    # 汇总
    # ===================================================================
    r.section("演练结论：协议如何对应三类故障")
    conclusions = [
        "复制落后：slow 停在 gen1 期间继续用旧索引+本地旧段提供一致读；fast 按代际"
        "闭包只拉差异段（gen2 仅 S4、gen3 仅 S5、gen4 仅 C6）。",
        "索引先行风险：新代索引只是 pending；副本拉齐 refs 全部段并校验 sha256 后才"
        "原子切换 CURRENT 并 ACK；损坏传输重试。朴素索引先行会 FileNotFoundError。",
        "晚回报：slow 扣留的 gen1 ACK 在 gen4 时代才送达，仅记 late_ack 与观测位，"
        "不重新钉段、不延长宽限、不回滚发布。",
        "慢副本非全局障碍：gen4 旧段在宽限 30s 到期后按 grace_expired 回收；"
        "slow 恢复时增量链因 S4 已删而不可行，规划器改选压缩快照直取 gen4。",
        "引用确认快路径：第二轮 gen6 三副本全部 ACK 后引用归零，旧段在宽限前按 "
        "all_replicas_confirmed 立即回收。",
        "半写索引：sha256 校验尾 + 扫描选择最新闭包完整的好代（gen2），隔离坏文件，"
        "从段重建后重发 gen3；原子发布的 CURRENT/temp+rename 保证正常路径无半文件。",
        f"空间账：两轮共回收段 {sorted(s for ev in coord.reclaim_events for s in ev.segment_ids)}；"
        f"主端最终仅保留当前代 C8（{store.catalog.get(c8_id).size} B）与 6 个索引代际文件。",
    ]
    for c in conclusions:
        say("  • " + c)

    r.section("断言汇总")
    passed = sum(1 for c in result.checks if c.ok)
    for c in result.checks:
        if not c.ok:
            say(f"  ❌ {c.name}: {c.detail}")
    say(f"  共 {len(result.checks)} 项断言，通过 {passed} 项，失败 {len(result.checks) - passed} 项。")
    return result
