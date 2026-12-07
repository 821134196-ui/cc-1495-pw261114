"""索引代际发布与引用确认协议（含确定性模拟网络与副本状态机）。

协议要点（与 README 的设计一一对应）
------------------------------------
1. **发布顺序**：主端先让数据/压缩段封段落盘并登记 sha256，再原子写索引代际
   文件，最后原子切换 CURRENT。CURRENT 是发布点。
2. **引用闭包门禁**：副本收到新一代索引只进入 ``pending``；它必须把
   ``gen.refs`` 中的每个段拉到本地、校验 sha256 后，才原子切换自己的
   CURRENT 并向主端回 ``Ack``。切换前读请求仍由旧代际索引服务，因此
   “快副本拿到下一代索引却找不到对象”不会变成可见故障。
3. **引用确认驱动的有界保留**：主端为每次合并退役建立 ``RetentionHold``。
   旧段在以下任一条件满足时回收：
   - 所有已登记副本都确认了后继代（引用计数归零，**正常快路径**）；
   - 距后继代发布超过 ``grace`` 宽限期（**有界兜底**，慢副本不能永远当障碍）。
   宽限期后慢副本只能走“当前代压缩段直取”的恢复路径；当前代闭包永远保留。
4. **晚回报**：迟到的旧代 Ack 只更新观测到的 ``last_confirmed_gen`` 并记为
   late，不会重新钉住已回收段、不会延长宽限、不会回滚当前代。
5. **段号空缺裁决**：``CatchupPlanner`` 结合副本本地已验证段、代际 manifest
   的 refs/retired 与主端 catalog 状态，区分“已被压缩取代/已回收”与
   “仍是闭包一员、尚未复制”，并在「逐代增量链」与「压缩快照直取」之间
   给出可行选择；执行中遇到 ``SegmentReclaimed`` 会自动降级重规划。

网络是进程内确定性模拟器：可按副本滞留（stall）入站作业、扣留 Ack、
对单次段传输注入字节损坏，所有传输按作业执行时刻读取主端当前状态
（因此保留回收后才到达的旧段请求会真实拿到 SegmentReclaimed）。
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from .errors import (
    GenerationUnavailable,
    LogObjError,
    SegmentReclaimed,
    TransferFailed,
)
from .framing import atomic_write_bytes, read_frame_value, sha256_bytes
from .index import (
    CurrentPointer,
    IndexGeneration,
    IndexEntry,
    index_filename,
    write_current_pointer,
)
from .segments import STATE_DELETED, segment_filename
from .space import ReclaimEvent, snapshot_space  # noqa: F401  (re-export 便利)
from .store import ObjectStore


class Clock:
    """可脚本化推进的逻辑时钟（演示与测试确定性使用）。"""

    def __init__(self, now: float = 0.0):
        self.now = float(now)

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += float(seconds)
        return self.now


class ReplicaNotReady(LogObjError):
    """副本尚未安装任何可用代际。"""


# ---------------------------------------------------------------------------
# 消息
# ---------------------------------------------------------------------------

@dataclass
class AnnounceMsg:
    gen: int


@dataclass
class IndexMsg:
    gen: int
    wire: bytes


@dataclass
class SegmentMsg:
    seg_id: int
    data: bytes


@dataclass
class ErrorMsg:
    kind: str           # "reclaimed" | "unavailable" | "transport"
    message: str
    seg_id: int | None = None


Msg = AnnounceMsg | IndexMsg | SegmentMsg | ErrorMsg


@dataclass
class Job:
    rid: str
    kind: str           # "announce" | "index" | "segment"
    gen: int | None = None
    seg_id: int | None = None


@dataclass
class Ack:
    replica: str
    gen: int
    segments: list[int]
    ts: float


@dataclass
class ProtocolEvent:
    at: float
    kind: str
    message: str
    replica: str | None = None


# ---------------------------------------------------------------------------
# 协调器（主端控制面）
# ---------------------------------------------------------------------------

@dataclass
class ReplicaState:
    id: str
    strategy: str
    registered_at: float
    last_confirmed_gen: int = 0
    last_ack_ts: float = 0.0
    confirmed_segments: set[int] = field(default_factory=set)


@dataclass
class RetentionHold:
    successor_gen: int
    segment_ids: list[int]
    published_at: float
    grace: float
    deadline: float
    closed: bool = False
    closed_reason: str | None = None
    closed_at: float | None = None


class Coordinator:
    def __init__(self, store: ObjectStore, clock: Clock, grace: float = 30.0):
        self.store = store
        self.clock = clock
        self.grace = grace
        self.replicas: dict[str, ReplicaState] = {}
        self.acks: list[Ack] = []
        self.late_acks: list[Ack] = []
        self.holds: dict[int, RetentionHold] = {}
        self.events: list[ProtocolEvent] = []
        self.reclaim_events: list[ReclaimEvent] = []

    def log(self, kind: str, message: str, replica: str | None = None) -> None:
        self.events.append(ProtocolEvent(self.clock(), kind, message, replica))

    def register_replica(self, rid: str, strategy: str) -> ReplicaState:
        st = ReplicaState(id=rid, strategy=strategy, registered_at=self.clock())
        self.replicas[rid] = st
        self.log("register", f"副本 {rid} 以策略 {strategy} 登记", rid)
        return st

    def note_retirement(self, successor_gen: int, segment_ids: list[int]) -> RetentionHold:
        """合并发布后登记一个保留缺口（这些旧段被新一代闭包取代）。"""
        hold = RetentionHold(
            successor_gen=successor_gen,
            segment_ids=list(segment_ids),
            published_at=self.clock(),
            grace=self.grace,
            deadline=self.clock() + self.grace,
        )
        self.holds[successor_gen] = hold
        self.log("retention_hold",
                 f"gen{successor_gen} 退役段 {segment_ids} 进入保留窗口 "
                 f"至 t={hold.deadline:.0f}（宽限 {self.grace:.0f}）")
        return hold

    def receive_ack(self, ack: Ack) -> list[ReclaimEvent]:
        """处理副本的引用确认；可能触发引用归零的提前回收。"""
        self.acks.append(ack)
        st = self.replicas.get(ack.replica)
        if st is None:
            st = self.register_replica(ack.replica, strategy="unknown")
        prev = st.last_confirmed_gen
        st.last_confirmed_gen = max(st.last_confirmed_gen, ack.gen)
        st.last_ack_ts = ack.ts
        st.confirmed_segments = set(ack.segments)

        if ack.gen < self.store.current_gen:
            self.late_acks.append(ack)
            self.log(
                "late_ack",
                f"收到 {ack.replica} 的迟到确认 ACK gen{ack.gen}"
                f"（当前已发布 gen{self.store.current_gen}；该确认只代表其曾安装旧代，"
                f"不重新钉住旧段、不延长保留窗口）",
                ack.replica,
            )
        else:
            self.log("ack", f"收到 {ack.replica} 确认 gen{ack.gen}（上次 {prev}）",
                     ack.replica)
        return self.evaluate(self.clock())

    def blockers_of(self, hold: RetentionHold) -> dict[str, int]:
        return {rid: st.last_confirmed_gen
                for rid, st in self.replicas.items()
                if st.last_confirmed_gen < hold.successor_gen}

    def evaluate(self, now: float) -> list[ReclaimEvent]:
        """按协议评估所有未关闭保留缺口，执行可回收的段删除。"""
        done: list[ReclaimEvent] = []
        for hold in self.holds.values():
            if hold.closed:
                continue
            blockers = self.blockers_of(hold)
            if not blockers:
                self._reclaim(hold, now, "all_replicas_confirmed", {})
                done.append(self.reclaim_events[-1])
            elif now >= hold.deadline:
                self._reclaim(hold, now, "grace_expired", blockers)
                done.append(self.reclaim_events[-1])
        return done

    def _reclaim(self, hold: RetentionHold, now: float, reason: str,
                 blockers: dict[str, int]) -> None:
        freed = 0
        deleted = []
        for sid in hold.segment_ids:
            meta = self.store.catalog.segments.get(sid)
            if meta is None or meta.state == STATE_DELETED:
                continue
            freed += self.store.reclaim_segment(sid, now=now, reason=reason)
            deleted.append(sid)
        ev = ReclaimEvent(
            at=now, successor_gen=hold.successor_gen, segment_ids=deleted,
            bytes_freed=freed, reason=reason, blockers=dict(blockers),
        )
        self.reclaim_events.append(ev)
        hold.closed = True
        hold.closed_reason = reason
        hold.closed_at = now
        if reason == "all_replicas_confirmed":
            msg = (f"gen{hold.successor_gen} 退役段 {deleted} 被所有副本确认越过，"
                   f"引用归零，提前回收 {freed} B")
        else:
            msg = (f"宽限期到（t={now:.0f} ≥ 截止 {hold.deadline:.0f}），"
                   f"慢副本 {blockers} 不再构成全局障碍，回收段 {deleted}，释放 {freed} B；"
                   f"落后副本将改走当前代压缩段路径")
        self.log("reclaim", msg)


# ---------------------------------------------------------------------------
# 追赶规划
# ---------------------------------------------------------------------------

@dataclass
class CatchupPlan:
    route: str                 # "chain" | "delta" | "snapshot"
    stages: list[int]          # 需要依次安装的代际
    target_gen: int
    reason: str
    reuse_segments: list[int] = field(default_factory=list)
    fetch_segments: list[int] = field(default_factory=list)
    chain_blocked_at: int | None = None
    chain_block_reason: str | None = None
    alternatives: list[str] = field(default_factory=list)


class CatchupPlanner:
    """为副本选择恢复路径，并给出段号空缺裁决。"""

    def __init__(self, store: ObjectStore):
        self.store = store

    def load_gen(self, gen: int) -> IndexGeneration | None:
        try:
            return IndexGeneration.decode(self.store.index_wire(gen))
        except Exception:
            return None

    def segment_available_on_primary(self, seg_id: int) -> bool:
        meta = self.store.catalog.segments.get(seg_id)
        if meta is None or meta.state == STATE_DELETED:
            return False
        return (self.store.seg_dir / meta.file).exists()

    def gap_analysis(self, replica: "Replica", target: IndexGeneration) -> list[dict[str, Any]]:
        """对照主端编号空间与目标代 manifest，解释副本本地的段号空缺。"""
        local = set(replica.have)
        rows = []
        all_ids = self.store.catalog.all_ids()
        lo, hi = (min(all_ids), max(all_ids)) if all_ids else (0, 0)
        for sid in range(lo, hi + 1):
            meta = self.store.catalog.segments.get(sid)
            if meta is None:
                continue
            if sid in local:
                continue
            if meta.state == STATE_DELETED:
                verdict = (f"编号空缺：段 #{sid} 已回收（曾被压缩段 "
                           f"#{meta.superseded_by} 取代），无需再复制")
                kind = "reclaimed"
            elif meta.state == "retired":
                verdict = (f"编号空缺：段 #{sid} 已被压缩段 #{meta.superseded_by} 取代，"
                           f"属旧代数据；目标 gen{target.gen} 闭包不引用它")
                kind = "retired"
            elif sid in target.ref_ids:
                verdict = f"编号空缺：段 #{sid} 是 gen{target.gen} 引用闭包成员，尚未复制"
                kind = "pending"
            else:
                verdict = f"编号空缺：段 #{sid} 状态 {meta.state} 且不在目标闭包，需向主端核实"
                kind = "unknown"
            rows.append({"seg_id": sid, "kind": kind, "verdict": verdict})
        # 副本本地有、但目标闭包不再引用的旧段（仍可服务旧代读）
        for sid in sorted(local - target.ref_ids):
            meta = self.store.catalog.segments.get(sid)
            rows.append({
                "seg_id": sid, "kind": "local_legacy",
                "verdict": f"本地旧段 #{sid}（主端状态="
                           f"{meta.state if meta else '?'}）：旧代索引仍可读取，"
                           f"切换 gen{target.gen} 后不再需要",
            })
        return rows

    def plan(self, replica: "Replica", target_gen: int, strategy: str,
             force_direct: bool = False) -> CatchupPlan:
        target = self.load_gen(target_gen)
        if target is None:
            raise GenerationUnavailable(target_gen)
        local = set(replica.have)
        active = replica.active_gen or 0
        alternatives: list[str] = []

        direct_reuse = sorted(r.id for r in target.refs if r.id in local)
        direct_fetch = sorted(r.id for r in target.refs if r.id not in local)
        direct_desc = (
            f"直取 gen{target_gen} 完整索引闭包：复用本地段 {direct_reuse or '无'}，"
            f"需拉取 {direct_fetch or '无'}（其中压缩段="
            f"{[r.id for r in target.refs if r.kind == 'compact' and r.id in direct_fetch]}）"
        )
        alternatives.append("候选B/快照直取：" + direct_desc)

        if strategy == "snapshot" or force_direct or target_gen <= active:
            route = "snapshot" if strategy == "snapshot" or force_direct else "delta"
            reason = ("副本策略为直接取压缩段" if strategy == "snapshot"
                      else "增量链执行失败后降级到当前代压缩快照路径")
            if target_gen <= active:
                route = "delta"
                reason = "目标代不新于当前代"
            return CatchupPlan(route=route, stages=[target_gen], target_gen=target_gen,
                               reason=reason, reuse_segments=direct_reuse,
                               fetch_segments=direct_fetch, alternatives=alternatives)

        # 评估逐代增量链 active+1 .. target
        chain_gens = list(range(active + 1, target_gen + 1))
        blocked_at: int | None = None
        blocked_reason: str | None = None
        chain_fetch: list[int] = []
        for g in chain_gens:
            gg = self.load_gen(g)
            if gg is None:
                blocked_at = g
                blocked_reason = f"主端已无 gen{g} 索引文件"
                break
            for ref in gg.refs:
                if ref.id in local:
                    continue
                chain_fetch.append(ref.id)
                if not self.segment_available_on_primary(ref.id):
                    blocked_at = g
                    blocked_reason = (f"gen{g} 闭包需要的段 #{ref.id} 已回收或缺失，"
                                      f"旧段增量链在此断开")
                    break
            if blocked_at is not None:
                break

        chain_desc = (f"候选A/旧段追增量：沿 gen{active}→"
                      f"{'→'.join(map(str, chain_gens))} 逐代推进，"
                      f"本地旧段继续使用，仅补拉差异段 {sorted(set(chain_fetch)) or '无'}")
        alternatives.insert(0, chain_desc)

        if blocked_at is not None:
            alternatives.append(f"  ✗ 增量链不可行：{blocked_reason}")
            return CatchupPlan(
                route="snapshot", stages=[target_gen], target_gen=target_gen,
                reason=f"旧段增量链在 gen{blocked_at} 断开（{blocked_reason}），"
                       f"恢复选择：直接取当前代 gen{target_gen} 的压缩段闭包",
                reuse_segments=direct_reuse, fetch_segments=direct_fetch,
                chain_blocked_at=blocked_at, chain_block_reason=blocked_reason,
                alternatives=alternatives,
            )

        route = "chain" if len(chain_gens) > 1 else "delta"
        return CatchupPlan(
            route=route, stages=chain_gens, target_gen=target_gen,
            reason=("沿用旧段逐代追增量（只拉新闭包差异）" if route == "chain"
                    else "已在最近代，仅按新闭包补拉差异段"),
            reuse_segments=sorted(local & {r.id for g in chain_gens
                                           for r in (self.load_gen(g).refs if self.load_gen(g) else [])}),
            fetch_segments=sorted(set(chain_fetch)),
            alternatives=alternatives,
        )


# ---------------------------------------------------------------------------
# 模拟网络
# ---------------------------------------------------------------------------

class SimNetwork:
    """确定性网络：作业队列 + 滞留开关 + ACK 扣留 + 单次损坏注入 + 流量计量。"""

    def __init__(self, cluster: "Cluster"):
        self.cluster = cluster
        self.jobs: dict[str, list[Job]] = {}
        self.ack_queue: list[Ack] = []
        self.stalled: set[str] = set()
        self.held_acks: set[str] = set()
        self.corrupt_once: set[tuple[str, int]] = set()
        self.transfer_log: list[dict[str, Any]] = []
        self.bytes_delivered: dict[str, int] = {}
        self.fetch_count: dict[str, int] = {}

    # ---- 配置 -----------------------------------------------------------
    def stall(self, rid: str) -> None:
        self.stalled.add(rid)

    def unstall(self, rid: str) -> None:
        self.stalled.discard(rid)

    def hold_acks(self, rid: str) -> None:
        self.held_acks.add(rid)

    def release_acks(self, rid: str | None = None) -> None:
        self.held_acks.discard(rid) if rid else self.held_acks.clear()

    def corrupt_next_segment(self, rid: str, seg_id: int) -> None:
        self.corrupt_once.add((rid, seg_id))

    # ---- 入站作业（公告 / 副本拉取） ------------------------------------
    def broadcast_announce(self, gen: int) -> None:
        for rid in self.cluster.replicas:
            self._submit(Job(rid=rid, kind="announce", gen=gen))

    def request_index(self, rid: str, gen: int) -> None:
        self._submit(Job(rid=rid, kind="index", gen=gen))

    def request_segment(self, rid: str, seg_id: int) -> None:
        self._submit(Job(rid=rid, kind="segment", seg_id=seg_id))

    def _submit(self, job: Job) -> None:
        self.transfer_log.append({"rid": job.rid, "kind": job.kind,
                                  "gen": job.gen, "seg": job.seg_id,
                                  "queued": job.rid in self.stalled})
        if job.rid in self.stalled:
            self.jobs.setdefault(job.rid, []).append(job)
        else:
            self._execute(job)

    def pump(self, rid: str | None = None) -> int:
        """投递队列中的作业（执行时刻才读主端，故能反映回收后的状态）。"""
        rids = [rid] if rid is not None else list(self.jobs.keys())
        done = 0
        for r in rids:
            queue = self.jobs.get(r, [])
            while queue:
                job = queue.pop(0)
                self._execute(job)
                done += 1
        return done

    def pending_jobs(self, rid: str) -> int:
        return len(self.jobs.get(rid, []))

    def _execute(self, job: Job) -> None:
        replica = self.cluster.replicas[job.rid]
        try:
            if job.kind == "announce":
                replica.inbox.append(AnnounceMsg(gen=job.gen or 0))
                return
            if job.kind == "index":
                wire = self.cluster.store.index_wire(job.gen or 0)
                self._count(job.rid, len(wire))
                replica.inbox.append(IndexMsg(gen=job.gen or 0, wire=wire))
                return
            if job.kind == "segment":
                sid = job.seg_id or 0
                data = self.cluster.store.segment_bytes(sid)
                if (job.rid, sid) in self.corrupt_once:
                    self.corrupt_once.discard((job.rid, sid))
                    bad = bytearray(data)
                    bad[-1] ^= 0xFF
                    data = bytes(bad)
                    self.transfer_log.append({"rid": job.rid, "kind": "corrupt_injected",
                                              "seg": sid})
                self._count(job.rid, len(data))
                replica.inbox.append(SegmentMsg(seg_id=sid, data=data))
                return
        except SegmentReclaimed as exc:
            replica.inbox.append(ErrorMsg(kind="reclaimed", message=str(exc),
                                          seg_id=job.seg_id))
        except GenerationUnavailable as exc:
            replica.inbox.append(ErrorMsg(kind="unavailable", message=str(exc),
                                          seg_id=job.gen))
        except Exception as exc:  # 传输面任何意外都变成可重试错误
            replica.inbox.append(ErrorMsg(kind="transport", message=f"{type(exc).__name__}: {exc}",
                                          seg_id=job.seg_id))

    def _count(self, rid: str, n: int) -> None:
        self.bytes_delivered[rid] = self.bytes_delivered.get(rid, 0) + n
        self.fetch_count[rid] = self.fetch_count.get(rid, 0) + 1

    # ---- 出站 ACK -------------------------------------------------------
    def post_ack(self, ack: Ack) -> None:
        self.transfer_log.append({"rid": ack.replica, "kind": "ack", "gen": ack.gen,
                                  "held": ack.replica in self.held_acks})
        if ack.replica in self.held_acks:
            self.ack_queue.append(ack)
        else:
            self.cluster.coord.receive_ack(ack)

    def flush_acks(self, rid: str | None = None) -> int:
        remaining: list[Ack] = []
        delivered = 0
        for ack in self.ack_queue:
            if rid is not None and ack.replica != rid:
                remaining.append(ack)
                continue
            self.cluster.coord.receive_ack(ack)
            delivered += 1
        self.ack_queue = remaining
        return delivered


# ---------------------------------------------------------------------------
# 副本状态机
# ---------------------------------------------------------------------------

class Replica:
    def __init__(self, rid: str, strategy: str, root: str | Path, clock: Clock):
        self.rid = rid
        if strategy not in ("incremental", "snapshot"):
            raise ValueError(strategy)
        self.strategy = strategy
        self.root = Path(root)
        self.seg_dir = self.root / "segments"
        self.idx_dir = self.root / "index"
        self.seg_dir.mkdir(parents=True, exist_ok=True)
        self.idx_dir.mkdir(parents=True, exist_ok=True)
        self.clock = clock

        self.inbox: list[Msg] = []
        self.active_gen: int | None = None
        self.active: IndexGeneration | None = None
        self.have: set[int] = set()
        self.desired_gen: int | None = None

        self.plan: CatchupPlan | None = None
        self.stage_index = 0
        self.pending_index: IndexGeneration | None = None
        self.requested: set[str] = set()
        self.verify_retries: dict[int, int] = {}
        self._force_direct = False
        self.events: list[dict[str, Any]] = []
        self.install_count = 0

        self._load_local_state()

    # ---- 持久化状态恢复（副本重启） ------------------------------------
    def _load_local_state(self) -> None:
        pointer_path = self.idx_dir / "CURRENT"
        if not pointer_path.exists():
            return
        try:
            from .index import read_current_pointer
            pointer = read_current_pointer(self.idx_dir)
            if pointer is None:
                return
            g = IndexGeneration.decode((self.idx_dir / pointer.file).read_bytes())
        except Exception:
            return
        # 仅当闭包段都在且哈希一致时才承认本地代际。
        ok = True
        for ref in g.refs:
            p = self.seg_dir / segment_filename(ref.id)
            if not p.exists() or sha256_file_safe(p) != ref.sha256:
                ok = False
                break
        if ok:
            self.active = g
            self.active_gen = g.gen
            self.have = {r.id for r in g.refs}
            self.desired_gen = g.gen
            self._event("restored", f"从本地 CURRENT 恢复已安装代 gen{g.gen}")

    def _event(self, kind: str, detail: str) -> None:
        self.events.append({"t": self.clock(), "kind": kind, "detail": detail})

    # ---- 读路径（永远服务当前已安装代） --------------------------------
    def get(self, key: bytes | str) -> bytes | None:
        if self.active is None:
            raise ReplicaNotReady(f"副本 {self.rid} 尚未安装任何索引代际")
        key_b = key if isinstance(key, bytes) else key.encode("utf-8")
        entry = self.active.entry_for(key_b)
        if entry is None:
            return None
        return read_frame_value(self.seg_dir / segment_filename(entry.segment),
                                entry.offset, entry.length)

    def naive_read_with_pending(self, gen: IndexGeneration, key: bytes | str) -> bytes:
        """故障对照用：假设“索引一到就切换”，直接按未确认代际读本地段。

        若引用段尚未复制，这里会抛 FileNotFoundError —— 正是协议要消除的故障。
        """
        key_b = key if isinstance(key, bytes) else key.encode("utf-8")
        entry: IndexEntry | None = gen.entry_for(key_b)
        if entry is None:
            raise KeyError(key_b)
        return read_frame_value(self.seg_dir / segment_filename(entry.segment),
                                entry.offset, entry.length)

    def status(self) -> dict[str, Any]:
        return {
            "replica": self.rid,
            "strategy": self.strategy,
            "active_gen": self.active_gen,
            "desired_gen": self.desired_gen,
            "have": sorted(self.have),
            "inbox": len(self.inbox),
            "waiting_jobs": sorted(self.requested),
            "plan": self.plan.route if self.plan else None,
        }

    # ---- 主驱动 ---------------------------------------------------------
    def reconcile(self, net: SimNetwork, *, max_iter: int = 300) -> dict[str, Any]:
        for _ in range(max_iter):
            drained = self._drain_inbox(net)
            if (self.plan is None and self.desired_gen is not None
                    and self.desired_gen > (self.active_gen or 0)):
                self._make_plan(net, force_direct=self._force_direct)
            acted = self._advance_plan(net) if self.plan is not None else False
            if not drained and not acted:
                break
        return self.status()

    def _make_plan(self, net: SimNetwork, force_direct: bool = False) -> None:
        planner = CatchupPlanner(net.cluster.store)
        self.plan = planner.plan(self, self.desired_gen or 0, self.strategy,
                                 force_direct=force_direct)
        self._force_direct = False
        self.stage_index = 0
        self.pending_index = None
        self.requested.clear()
        p = self.plan
        self._event("plan", f"选择路线 {p.route}：{p.reason}；"
                            f"stages={p.stages} fetch={p.fetch_segments} reuse={p.reuse_segments}")

    def _drain_inbox(self, net: SimNetwork) -> bool:
        progressed = False
        while self.inbox:
            msg = self.inbox.pop(0)
            progressed = True
            if isinstance(msg, AnnounceMsg):
                if msg.gen > (self.desired_gen or 0):
                    self.desired_gen = msg.gen
                    self._event("announce", f"收到代际公告 gen{msg.gen}（当前安装 gen{self.active_gen}）")
            elif isinstance(msg, IndexMsg):
                self._on_index(msg)
            elif isinstance(msg, SegmentMsg):
                self._on_segment(msg)
            elif isinstance(msg, ErrorMsg):
                self._on_error(msg, net)
        return progressed

    def _current_stage_gen(self) -> int | None:
        if self.plan is None:
            return None
        if self.stage_index >= len(self.plan.stages):
            return None
        return self.plan.stages[self.stage_index]

    def _on_index(self, msg: IndexMsg) -> None:
        try:
            g = IndexGeneration.decode(msg.wire, expected_gen=msg.gen)
        except Exception as exc:
            self._event("index_corrupt", f"gen{msg.gen} 索引校验失败：{exc}，将重新请求")
            self.requested.discard(f"idx:{msg.gen}")
            self.pending_index = None
            return
        atomic_write_bytes(self.idx_dir / index_filename(g.gen), msg.wire)
        self.requested.discard(f"idx:{g.gen}")
        stage = self._current_stage_gen()
        if stage == g.gen:
            self.pending_index = g
            self._event("index_ready",
                        f"gen{g.gen} 索引已校验落盘，闭包段 {sorted(g.ref_ids)}")
        else:
            self._event("index_stale", f"收到 gen{g.gen} 索引但当前阶段需要 gen{stage}，留存不安装")

    def _on_segment(self, msg: SegmentMsg) -> None:
        sid = msg.seg_id
        self.requested.discard(f"seg:{sid}")
        stage = self._current_stage_gen()
        ref = None
        if self.pending_index is not None and stage == self.pending_index.gen:
            ref = next((r for r in self.pending_index.refs if r.id == sid), None)
        if ref is None:
            self._event("segment_orphan", f"收到段 #{sid} 但无待应用代际引用，丢弃")
            return
        actual_sha = sha256_bytes(msg.data)
        if actual_sha != ref.sha256 or len(msg.data) != ref.size:
            self.verify_retries[sid] = self.verify_retries.get(sid, 0) + 1
            self._event("segment_bad_hash",
                        f"段 #{sid} 校验失败（期望 {ref.sha256[:12]}… 实际 {actual_sha[:12]}），"
                        f"第 {self.verify_retries[sid]} 次重试")
            return  # 不写盘；下一轮重新请求
        path = self.seg_dir / segment_filename(sid)
        atomic_write_bytes(path, msg.data)
        if sha256_file_safe(path) != ref.sha256:
            self._event("segment_bad_hash", f"段 #{sid} 落盘后哈希仍不符，重试")
            return
        self.have.add(sid)
        self._event("segment_ready",
                    f"段 #{sid}（{ref.kind}, {ref.size} B）校验通过并落盘")

    def _on_error(self, msg: ErrorMsg, net: SimNetwork) -> None:
        if msg.seg_id is not None:
            self.requested.discard(f"seg:{msg.seg_id}")
        self._event("fetch_error", f"{msg.kind}: {msg.message}")
        # 计划执行中遇到回收/不可用：放弃当前路线，强制重新规划到直取当前代。
        if self.plan is not None and self.plan.route != "snapshot":
            self._event("replan", "当前追赶路线失效，重新规划（降级为压缩快照直取）")
            self.plan = None
            self.pending_index = None
            self.stage_index = 0
            self.requested.clear()
            self._force_direct = True
        else:
            # 快照路线也失败（理论上当前代闭包应永远可用）：清状态等待外部重试。
            self.pending_index = None

    def _advance_plan(self, net: SimNetwork) -> bool:
        plan = self.plan
        if plan is None:
            return False
        stage_gen = self._current_stage_gen()
        if stage_gen is None:
            self.plan = None
            return True

        # 阶段已安装（链式推进中）-> 进入下一阶段
        if self.active_gen == stage_gen:
            self.stage_index += 1
            self.pending_index = None
            if self.stage_index >= len(plan.stages):
                self.plan = None
                self._event("caught_up",
                            f"已追平目标 gen{plan.target_gen}，路线 {plan.route} 完成")
            return True

        # 1) 取本阶段索引
        if self.pending_index is None or self.pending_index.gen != stage_gen:
            key = f"idx:{stage_gen}"
            if key not in self.requested:
                self.requested.add(key)
                net.request_index(self.rid, stage_gen)
                return True
            return False

        # 2) 拉齐闭包缺失段
        missing = [r.id for r in self.pending_index.refs if r.id not in self.have]
        if not missing:
            self._install_stage(stage_gen, self.pending_index, net)
            return True
        for sid in missing:
            key = f"seg:{sid}"
            if key not in self.requested:
                self.requested.add(key)
                net.request_segment(self.rid, sid)
                return True
        return False

    def _install_stage(self, gen: int, g: IndexGeneration, net: SimNetwork) -> None:
        # 安装前最后一道闭包校验。
        for ref in g.refs:
            if ref.id not in self.have:
                raise RuntimeError(f"拒绝安装 gen{gen}：闭包段 #{ref.id} 未就绪")
        if g.digest is None:
            g.encode()
        pointer = CurrentPointer(
            gen=g.gen, file=index_filename(g.gen), sha256=g.digest or "",
            updated_at=self.clock(),
        )
        write_current_pointer(self.idx_dir, pointer)  # 本地发布点原子切换
        self.active_gen = g.gen
        self.active = g
        self.pending_index = None
        self.install_count += 1
        ack = Ack(replica=self.rid, gen=g.gen, segments=sorted(self.have),
                  ts=self.clock())
        net.post_ack(ack)
        self._event("installed",
                    f"★ 原子切换本地 CURRENT -> gen{g.gen}（{g.key_count()} 键，"
                    f"闭包 {sorted(g.ref_ids)}），已发送引用确认 ACK")


def sha256_file_safe(path: Path) -> str:
    from .framing import sha256_file
    return sha256_file(path)


# ---------------------------------------------------------------------------
# 集群门面（剧本/测试使用）
# ---------------------------------------------------------------------------

class Cluster:
    def __init__(self, workdir: str | Path, clock: Clock | None = None,
                 grace: float = 30.0):
        self.root = Path(workdir)
        self.root.mkdir(parents=True, exist_ok=True)
        self.clock = clock or Clock(1000.0)
        self.store = ObjectStore(self.root / "primary", clock=self.clock)
        self.coord = Coordinator(self.store, self.clock, grace=grace)
        self.net = SimNetwork(self)
        self.replicas: dict[str, Replica] = {}

    def add_replica(self, rid: str, strategy: str, *, stalled: bool = False,
                    hold_acks: bool = False) -> Replica:
        rep = Replica(rid, strategy, self.root / "replicas" / rid, self.clock)
        self.replicas[rid] = rep
        self.coord.register_replica(rid, strategy)
        if stalled:
            self.net.stall(rid)
        if hold_acks:
            self.net.hold_acks(rid)
        return rep

    def announce(self, gen: IndexGeneration | int) -> None:
        gen_no = gen.gen if isinstance(gen, IndexGeneration) else gen
        self.net.broadcast_announce(gen_no)

    def compact(self, segment_ids: list[int]) -> tuple[IndexGeneration, Any]:
        gen, stats = self.store.compact(segment_ids)
        self.coord.note_retirement(gen.gen, stats.input_segment_ids)
        return gen, stats

    def reconcile(self, rid: str) -> dict[str, Any]:
        return self.replicas[rid].reconcile(self.net)

    def reconcile_all(self) -> dict[str, dict[str, Any]]:
        return {rid: r.reconcile(self.net) for rid, r in self.replicas.items()}

    def pump(self, rid: str | None = None) -> int:
        return self.net.pump(rid)

    def flush_acks(self, rid: str | None = None) -> int:
        return self.net.flush_acks(rid)

    def evaluate_retention(self, now: float | None = None) -> list[ReclaimEvent]:
        return self.coord.evaluate(self.clock() if now is None else now)

    def space_report(self):
        return snapshot_space(self.store, self.clock(), self.coord.reclaim_events)

    def gap_report(self, rid: str, gen_no: int) -> list[dict[str, Any]]:
        target = CatchupPlanner(self.store).load_gen(gen_no)
        return CatchupPlanner(self.store).gap_analysis(self.replicas[rid], target)
