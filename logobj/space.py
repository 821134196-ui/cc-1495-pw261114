"""按索引代际核算磁盘保留空间。

核心问题：合并换代后，旧段是“仍被慢副本的旧代际引用”还是“可以回收”？
本模块把每个段的字节归属到**首次把它引入引用闭包的代际**，并随生命周期
（active / retired / deleted）汇总，输出可打印的各代保留空间账。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

from .index import index_filename
from .segments import STATE_DELETED, STATE_RETIRED
from .store import ObjectStore  # 仅用于类型标注（store 不反向依赖 space）


def human_bytes(n: int) -> str:
    f = float(n)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if f < 1024 or unit == "GiB":
            if unit == "B":
                return f"{int(f)} B"
            return f"{f:.1f} {unit}"
        f /= 1024
    return f"{f:.1f} GiB"


@dataclass
class ReclaimEvent:
    """一次保留回收事件（协议层在回收执行时记录）。"""

    at: float
    successor_gen: int            # 触发回收的新一代际
    segment_ids: list[int]
    bytes_freed: int
    reason: str                   # "all_replicas_confirmed" | "grace_expired"
    blockers: dict[str, int] = field(default_factory=dict)  # 回收时仍落后的副本 -> 其确认代


@dataclass
class SegmentSpaceRow:
    seg_id: int
    kind: str
    introduced_gen: int | None
    bytes: int
    state: str
    superseded_by: int | None
    on_disk: bool


@dataclass
class GenSpaceRow:
    gen: int
    index_bytes: int
    segments: list[SegmentSpaceRow]

    @property
    def retained_bytes(self) -> int:
        """该代际引入的段中，当前仍在盘上的字节。"""
        return sum(s.bytes for s in self.segments if s.on_disk)

    @property
    def reclaimed_bytes(self) -> int:
        """该代际引入的段中，已回收的历史字节。"""
        return sum(s.bytes for s in self.segments if s.state == STATE_DELETED)

    @property
    def hold_bytes(self) -> int:
        """其中处于 retired（保留窗口内）且仍在盘的字节。"""
        return sum(s.bytes for s in self.segments
                   if s.on_disk and s.state == STATE_RETIRED)


@dataclass
class SpaceReport:
    now: float
    current_gen: int
    rows: list[GenSpaceRow]
    index_total: int
    current_working_set: int     # 当前代际索引 + 其闭包段（在盘）
    hold_bytes: int              # retired 且在盘（保留窗口中的旧段）
    reclaimed_total: int
    disk_bytes: int              # segments 目录实际占用 + 索引
    reclaim_events: list[ReclaimEvent]

    def row(self, gen: int) -> GenSpaceRow | None:
        return next((r for r in self.rows if r.gen == gen), None)


def snapshot_space(store: ObjectStore, now: float,
                   events: list[ReclaimEvent] | None = None) -> SpaceReport:
    """从主端存储的 catalog 与索引目录生成一份空间快照。"""
    idx_dir = Path(store.idx_dir)
    seg_dir = Path(store.seg_dir)

    index_sizes: dict[int, int] = {}
    index_total = 0
    for p in idx_dir.glob("index-gen-*.json"):
        try:
            gen = int(p.name[len("index-gen-"):-len(".json")])
        except ValueError:
            continue
        size = p.stat().st_size
        index_sizes[gen] = size
        index_total += size

    # 每个代际一行：先放索引文件覆盖到的代际，再把段按 introduced_gen 归组。
    gens = set(index_sizes.keys())
    for meta in store.catalog.segments.values():
        if meta.introduced_gen is not None:
            gens.add(meta.introduced_gen)
    gens.add(store.current_gen)

    rows: list[GenSpaceRow] = []
    for gen in sorted(gens):
        segs = []
        for meta in sorted(store.catalog.segments.values(), key=lambda m: m.id):
            if meta.introduced_gen != gen:
                continue
            on_disk = (seg_dir / meta.file).exists()
            segs.append(SegmentSpaceRow(
                seg_id=meta.id, kind=meta.kind, introduced_gen=meta.introduced_gen,
                bytes=meta.size, state=meta.state, superseded_by=meta.superseded_by,
                on_disk=on_disk,
            ))
        rows.append(GenSpaceRow(gen=gen, index_bytes=index_sizes.get(gen, 0), segments=segs))

    current_g = store.current_gen
    # 当前工作集直接由当前代际索引文件解码得到闭包（若可解码）。
    working = index_sizes.get(current_g, 0)
    idx_path = idx_dir / index_filename(current_g)
    if idx_path.exists():
        try:
            from .index import IndexGeneration
            g = IndexGeneration.decode(idx_path.read_bytes())
            for ref in g.refs:
                if (seg_dir / store.catalog.get(ref.id).file).exists():
                    working += ref.size
        except Exception:
            pass

    hold = sum(r.hold_bytes for r in rows)
    reclaimed = sum(r.reclaimed_bytes for r in rows)
    disk_seg = sum(p.stat().st_size for p in seg_dir.glob("seg-*.seg"))
    return SpaceReport(
        now=now, current_gen=current_g, rows=rows, index_total=index_total,
        current_working_set=working, hold_bytes=hold, reclaimed_total=reclaimed,
        disk_bytes=disk_seg + index_total, reclaim_events=list(events or []),
    )


def render_space_report(report: SpaceReport, *, title: str = "各代保留空间账") -> str:
    lines: list[str] = []
    lines.append(f"── {title}（逻辑时钟 t={report.now:.0f}，当前代 gen{report.current_gen}）" + "─" * 20)
    header = f"{'代':>4} | {'索引':>8} | {'引入段(号:类型/状态/字节)':<52} | {'在盘合计':>9} | {'其中保留':>9} | {'已回收':>9}"
    lines.append(header)
    lines.append("-" * len(header))
    for row in report.rows:
        if not row.segments and row.index_bytes == 0:
            continue
        seg_desc = ", ".join(
            f"#{s.seg_id}{'C' if s.kind == 'compact' else 'D'}:"
            f"{s.state[:3]}:{human_bytes(s.bytes)}"
            + (f"→{s.superseded_by}" if s.superseded_by else "")
            + ("" if s.on_disk else "(删)")
            for s in row.segments
        ) or "—"
        # 超长截断但保留信息
        if len(seg_desc) > 52:
            seg_desc = seg_desc[:49] + "..."
        lines.append(
            f"gen{row.gen:>2} | {human_bytes(row.index_bytes):>8} | {seg_desc:<52} | "
            f"{human_bytes(row.retained_bytes):>9} | {human_bytes(row.hold_bytes):>9} | "
            f"{human_bytes(row.reclaimed_bytes):>9}"
        )
    lines.append("-" * len(header))
    lines.append(
        f"磁盘总计 {human_bytes(report.disk_bytes)}；当前代工作集 {human_bytes(report.current_working_set)}；"
        f"保留窗口占用(旧段) {human_bytes(report.hold_bytes)}；累计回收 {human_bytes(report.reclaimed_total)}"
    )
    if report.reclaim_events:
        lines.append("回收事件：")
        for ev in report.reclaim_events:
            blockers = ", ".join(f"{r}@gen{g}" for r, g in sorted(ev.blockers.items())) or "无"
            lines.append(
                f"  t={ev.at:>5.0f} gen{ev.successor_gen} 触发回收段 {ev.segment_ids} "
                f"释放 {human_bytes(ev.bytes_freed)}；原因={ev.reason}；"
                f"当时落后副本=[{blockers}]"
            )
    return "\n".join(lines)
