"""单节点日志结构对象库。

职责：
* 写入路径：put/delete 追加到活动数据段（帧+CRC），维护内存当前索引图；
* 封段：``seal_active`` 把活动段变为不可变段并登记 catalog（sha256/大小/序号范围）；
* 合并：``compact`` 选取若干**已封段**（数据段或压缩段），按 key 取最大 seq
  去重合并为新的 compact 段，把索引图中落在旧段上的条目重映射到新段，
  旧段标记 ``retired``（文件在保留窗口内继续保留）；
* 发代：``publish_generation`` 用当前索引图生成完整代际索引（含引用闭包与
  retired 映射），原子写索引文件并切换 CURRENT；
* 恢复：``recover_store`` 扫描校验所有代际，选择“最新且闭包完整”的好代，
  必要时从段文件重建索引图后重新发代。
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from .errors import GenerationUnavailable, SegmentCorrupt, SegmentReclaimed
from .framing import (
    Record,
    read_frame_value,
    scan_segment,
    sha256_file,
)
from .index import (
    IndexGeneration,
    IndexEntry,
    RetiredRef,
    index_filename,
    publish_current,
    recover_generations,
)
from .segments import (
    STATE_DELETED,
    STATE_ACTIVE,
    STATE_RETIRED,
    SegmentCatalog,
    SegmentMeta,
    SegmentWriter,
)


@dataclass
class CompactStats:
    compact_id: int
    input_segment_ids: list[int]
    input_bytes: int
    output_bytes: int
    merged_keys: int
    live_entries_remapped: int

    @property
    def saved_bytes(self) -> int:
        return self.input_bytes - self.output_bytes

    @property
    def ratio(self) -> float:
        return (self.output_bytes / self.input_bytes) if self.input_bytes else 1.0


class ObjectStore:
    def __init__(self, root: str | Path, clock: Callable[[], float] | None = None,
                 max_segment_bytes: int = 64 * 1024 * 1024):
        self.root = Path(root)
        self.seg_dir = self.root / "segments"
        self.idx_dir = self.root / "index"
        self.quarantine_dir = self.root / "quarantine"
        self.seg_dir.mkdir(parents=True, exist_ok=True)
        self.idx_dir.mkdir(parents=True, exist_ok=True)
        self.quarantine_dir.mkdir(parents=True, exist_ok=True)
        self.clock = clock or time.time
        self.max_segment_bytes = max_segment_bytes

        self.catalog = SegmentCatalog.load(self.root)
        self.current_gen = self._detect_current_gen()
        self._seq = 0
        self.index_map: dict[bytes, IndexEntry] = {}
        self._active: SegmentWriter | None = None

    # ------------------------------------------------------------------
    # 基础辅助
    # ------------------------------------------------------------------
    def _detect_current_gen(self) -> int:
        from .index import read_current_pointer
        pointer = None
        try:
            pointer = read_current_pointer(self.idx_dir)
        except Exception:
            pointer = None
        if pointer is not None and (self.idx_dir / pointer.file).exists():
            return pointer.gen
        gens = [int(p.name[len("index-gen-"):-len(".json")])
                for p in self.idx_dir.glob("index-gen-*.json")
                if p.name.startswith("index-gen-")]
        return max(gens, default=0)

    @staticmethod
    def _key_bytes(key: bytes | str) -> bytes:
        return key if isinstance(key, bytes) else key.encode("utf-8")

    # ------------------------------------------------------------------
    # 写路径
    # ------------------------------------------------------------------
    def _ensure_active_writer(self) -> SegmentWriter:
        if self._active is None:
            seg_id = self.catalog.allocate_id()
            self._active = SegmentWriter(self.seg_dir, seg_id, kind="data")
        return self._active

    def put(self, key: bytes | str, value: bytes | str) -> IndexEntry:
        key_b = self._key_bytes(key)
        val_b = value if isinstance(value, bytes) else value.encode("utf-8")
        self._seq += 1
        writer = self._ensure_active_writer()
        offset, length = writer.append(self._seq, key_b, val_b, tombstone=False)
        entry = IndexEntry(key=key_b, seq=self._seq, segment=writer.seg_id,
                           offset=offset, length=length)
        self.index_map[key_b] = entry
        if writer.size >= self.max_segment_bytes:
            self.seal_active()
        return entry

    def delete(self, key: bytes | str) -> None:
        key_b = self._key_bytes(key)
        self._seq += 1
        writer = self._ensure_active_writer()
        writer.append(self._seq, key_b, b"", tombstone=True)
        self.index_map.pop(key_b, None)
        if writer.size >= self.max_segment_bytes:
            self.seal_active()

    def seal_active(self) -> SegmentMeta | None:
        """封掉活动段并登记。封段是持久化点（fsync）。"""
        if self._active is None:
            return None
        meta = self._active.seal(now=self.clock())
        self._active = None
        self.catalog.add(meta)
        self.catalog.save()
        return meta

    def get(self, key: bytes | str) -> bytes | None:
        key_b = self._key_bytes(key)
        entry = self.index_map.get(key_b)
        if entry is None:
            return None
        path = self.catalog.path_of(entry.segment)
        return read_frame_value(path, entry.offset, entry.length)

    def keys(self) -> list[bytes]:
        return sorted(self.index_map.keys())

    def close(self) -> None:
        """关闭仍打开的活动段文件句柄（测试/优雅停机用；不封段、不删数据）。"""
        if self._active is not None:
            try:
                self._active._fh.close()
            except OSError:
                pass
            self._active.closed = True
            self._active = None

    # ------------------------------------------------------------------
    # 索引代际发布
    # ------------------------------------------------------------------
    def publish_generation(self) -> IndexGeneration:
        """用当前内存索引图生成并发布下一代（调用前数据段必须已封段）。"""
        gen = self.current_gen + 1
        entries = sorted(self.index_map.values(), key=lambda e: e.key)

        ref_ids = sorted({e.segment for e in entries})
        refs = []
        for sid in ref_ids:
            meta = self.catalog.get(sid)
            self.catalog.mark_introduced(sid, gen)
            refs.append(meta.ref())

        retired = [
            RetiredRef(id=m.id, superseded_by=m.superseded_by or 0)
            for m in sorted(self.catalog.segments.values(), key=lambda m: m.id)
            if m.state == STATE_RETIRED and m.superseded_by is not None
        ]
        g = IndexGeneration(
            gen=gen,
            created_at=self.clock(),
            max_seq=self._seq,
            parent=self.current_gen if self.current_gen > 0 else None,
            entries=entries,
            refs=refs,
            retired=retired,
        )
        g.save_atomic(self.idx_dir)          # 先落索引文件（原子）
        publish_current(self.idx_dir, g)      # 再切发布指针
        self.current_gen = gen
        self.catalog.save()
        return g

    # ------------------------------------------------------------------
    # 合并压缩
    # ------------------------------------------------------------------
    def compact(self, segment_ids: list[int] | None = None
                ) -> tuple[IndexGeneration, CompactStats]:
        """合并若干已封段，产出 compact 段并重映射索引、发布新一代。"""
        self.seal_active()  # 合并只针对封闭段
        if segment_ids is None:
            segment_ids = [m.id for m in self.catalog.segments.values()
                           if m.state == STATE_ACTIVE]
        segment_ids = sorted(set(segment_ids))
        if not segment_ids:
            raise ValueError("compact 需要至少一个段")
        for sid in segment_ids:
            if not self.catalog.has(sid):
                raise KeyError(f"未知段 {sid}")
            meta = self.catalog.get(sid)
            if meta.state == STATE_DELETED:
                raise SegmentReclaimed(sid, "compaction 选中了已回收段")

        # 1) 扫描输入段，按 key 保留最大 seq（跨段更新去重）。
        best: dict[bytes, Record] = {}
        input_bytes = 0
        for sid in segment_ids:
            meta = self.catalog.get(sid)
            data = (self.seg_dir / meta.file).read_bytes()
            scan = scan_segment(data)
            if not scan.clean:
                raise SegmentCorrupt(f"输入段 {sid} 尾部损坏，拒绝合并")
            input_bytes += meta.size
            for rec in scan.records:
                old = best.get(rec.key)
                if old is None or rec.seq > old.seq:
                    best[rec.key] = rec

        # 2) 写合并段（按 key 排序，确定性输出；tombstone 也保留以便后续合并）。
        cmp_id = self.catalog.allocate_id()
        writer = SegmentWriter(self.seg_dir, cmp_id, kind="compact")
        remap: dict[tuple[bytes, int], tuple[int, int, int]] = {}
        for key in sorted(best.keys()):
            rec = best[key]
            offset, length = writer.append(rec.seq, rec.key, rec.value,
                                           tombstone=rec.tombstone)
            remap[(rec.key, rec.seq)] = (cmp_id, offset, length)
        cmp_meta = writer.seal(now=self.clock())
        self.catalog.add(cmp_meta)

        # 3) 重映射当前索引图中落在被合并段上的活条目。
        remapped = 0
        for key, entry in self.index_map.items():
            if entry.segment in segment_ids:
                loc = remap.get((key, entry.seq))
                if loc is None:
                    raise RuntimeError(
                        f"键 {key!r} 的条目 seq={entry.seq} 在合并结果中缺失，"
                        "合并选择与索引图不一致")
                entry.segment, entry.offset, entry.length = loc
                remapped += 1

        # 4) 旧段进入 retired（保留期由协议层 RetentionManager 管理）。
        self.catalog.mark_retired(segment_ids, superseded_by=cmp_id)
        self.catalog.save()

        # 5) 换索引代际。
        gen = self.publish_generation()
        stats = CompactStats(
            compact_id=cmp_id, input_segment_ids=segment_ids, input_bytes=input_bytes,
            output_bytes=cmp_meta.size, merged_keys=len(best),
            live_entries_remapped=remapped,
        )
        return gen, stats

    # ------------------------------------------------------------------
    # 对外传输面（模拟网络 / 真实 RPC 都从这里取字节）
    # ------------------------------------------------------------------
    def index_wire(self, gen: int) -> bytes:
        path = self.idx_dir / index_filename(gen)
        if not path.exists():
            raise GenerationUnavailable(gen, f"{path.name} 不存在")
        return path.read_bytes()

    def segment_bytes(self, seg_id: int) -> bytes:
        meta = self.catalog.segments.get(seg_id)
        if meta is None or meta.state == STATE_DELETED:
            raise SegmentReclaimed(seg_id, "catalog 标记已回收或段不存在")
        path = self.seg_dir / meta.file
        if not path.exists():
            raise SegmentReclaimed(seg_id, "段文件已从磁盘删除")
        return path.read_bytes()

    def reclaim_segment(self, seg_id: int, *, now: float, reason: str) -> int:
        """删除保留窗口到期的旧段文件并更新 catalog，返回释放字节数。"""
        meta = self.catalog.get(seg_id)
        freed = meta.size if meta.state != STATE_DELETED else 0
        path = self.seg_dir / meta.file
        if path.exists():
            path.unlink()
        self.catalog.mark_deleted(seg_id, now=now, reason=reason)
        self.catalog.save()
        return freed

    # ------------------------------------------------------------------
    # 恢复与重建
    # ------------------------------------------------------------------
    def closure_available(self, g: IndexGeneration) -> bool:
        """代际闭包是否在盘且哈希一致（恢复选择的硬条件）。"""
        for ref in g.refs:
            meta = self.catalog.segments.get(ref.id)
            if meta is None:
                return False
            path = self.seg_dir / meta.file
            if not path.exists() or path.stat().st_size != ref.size:
                return False
            if sha256_file(path) != ref.sha256:
                return False
        return True

    def rebuild_index_from_segments(self) -> int:
        """扫描全部在盘段，按 key 取最大 seq 重建当前索引图。

        用于索引代际全部不可用时的灾备重建；返回活键数量。
        """
        best: dict[bytes, tuple[Record, int]] = {}
        for path in sorted(self.seg_dir.glob("seg-*.seg")):
            try:
                seg_id = int(path.name[len("seg-"):-len(".seg")])
            except ValueError:
                continue
            scan = scan_segment(path.read_bytes())
            for rec in scan.records:
                old = best.get(rec.key)
                if old is None or rec.seq > old[0].seq:
                    best[rec.key] = (rec, seg_id)
        new_map: dict[bytes, IndexEntry] = {}
        max_seq = self._seq
        for key, (rec, seg_id) in best.items():
            max_seq = max(max_seq, rec.seq)
            if rec.tombstone:
                continue
            new_map[key] = IndexEntry(key=key, seq=rec.seq, segment=seg_id,
                                      offset=rec.offset, length=rec.length)
        self.index_map = new_map
        self._seq = max_seq
        return len(new_map)


def recover_store(root: str | Path, *, clock: Callable[[], float] | None = None,
                  quarantine: bool = True) -> tuple[ObjectStore, object]:
    """崩溃重启恢复：扫描代际 -> 选择好代 -> 回写 CURRENT -> 隔离坏文件。

    返回 ``(store, RecoveryReport)``；store 的索引图已载入所选代际。
    """
    from .index import CURRENT_NAME

    store = ObjectStore(root, clock=clock)
    report = recover_generations(store.idx_dir,
                                 closure_available=store.closure_available)
    if report.selected is not None:
        g = report.selected
        store.current_gen = g.gen
        store.index_map = {e.key: e for e in g.entries}
        store._seq = g.max_seq
        # 把恢复决策落盘：CURRENT 指向被选中的代际（可能是回退）。
        publish_current(store.idx_dir, g)

    if quarantine:
        store.quarantine_dir.mkdir(parents=True, exist_ok=True)
        for bad in report.corrupt:
            p = Path(bad.path)
            if p.name == CURRENT_NAME or not p.exists():
                continue
            dest = store.quarantine_dir / p.name
            os.replace(p, dest)
            (store.quarantine_dir / f"{p.name}.reason.txt").write_text(
                f"recovery rejected: {bad.error}\n", encoding="utf-8")
        for tmp in report.orphan_temps:
            p = Path(tmp)
            if p.exists():
                dest = store.quarantine_dir / p.name
                try:
                    os.replace(p, dest)
                except OSError:
                    pass
    return store, report
