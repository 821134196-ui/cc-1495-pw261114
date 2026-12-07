"""段（Segment）：只追加、封段后不可变的日志文件。

段编号在主端是**单一单调空间**，数据段与合并压缩段共用编号（文件名
``seg-000001.seg`` …）。编号出现空缺有两种含义，由 :class:`SegmentCatalog`
与索引代际里的 ``retired`` 映射共同裁决：

* 该编号段被合并压缩取代并在保留期后回收（目录里状态 ``deleted``）；
* 该编号段仍是当前代际引用闭包的一员，只是副本尚未复制到（副本本地缺号）。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Optional

from .framing import (
    Record,
    atomic_write_bytes,
    encode_record,
    scan_segment,
    sha256_file,
)

SEG_SUFFIX = ".seg"
CATALOG_NAME = "catalog.json"

STATE_ACTIVE = "active"        # 被某个当前/历史代际引用，文件在盘
STATE_RETIRED = "retired"      # 已被压缩段取代；保留窗口内文件仍在盘
STATE_DELETED = "deleted"      # 保留到期/全部确认后回收，文件已删除


def segment_filename(seg_id: int) -> str:
    return f"seg-{seg_id:06d}{SEG_SUFFIX}"


@dataclass
class SegmentMeta:
    id: int
    kind: str                      # "data"（写入段）| "compact"（合并段）
    file: str
    size: int = 0
    sha256: str = ""
    min_seq: int = 0
    max_seq: int = 0
    state: str = STATE_ACTIVE
    superseded_by: Optional[int] = None
    introduced_gen: Optional[int] = None  # 首次进入某代际引用闭包的代际号
    deleted_at: Optional[float] = None
    delete_reason: Optional[str] = None

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "SegmentMeta":
        return cls(**{k: d[k] for k in cls.__dataclass_fields__ if k in d})

    def ref(self):
        from .index import SegmentRef
        return SegmentRef(id=self.id, kind=self.kind, size=self.size, sha256=self.sha256)


class SegmentWriter:
    """向一个新段追加帧；:meth:`seal` 后段不可变并产出 :class:`SegmentMeta`。"""

    def __init__(self, segments_dir: str | Path, seg_id: int, kind: str = "data"):
        self.segments_dir = Path(segments_dir)
        self.segments_dir.mkdir(parents=True, exist_ok=True)
        self.seg_id = seg_id
        self.kind = kind
        self.path = self.segments_dir / segment_filename(seg_id)
        self._fh = open(self.path, "ab")
        self._size = 0
        self._min_seq: int | None = None
        self._max_seq = 0
        self.closed = False

    @property
    def size(self) -> int:
        return self._size

    def append(self, seq: int, key: bytes | str, value: bytes | str = b"",
               tombstone: bool = False) -> tuple[int, int]:
        """追加一条记录，返回 ``(offset, frame_length)``。"""
        if self.closed:
            raise RuntimeError(f"segment {self.seg_id} already sealed")
        frame = encode_record(seq, key, value, tombstone)
        offset = self._size
        self._fh.write(frame)
        self._fh.flush()  # 每条记录可见；fsync 推迟到 seal，保证封段持久性
        self._size += len(frame)
        self._min_seq = seq if self._min_seq is None else min(self._min_seq, seq)
        self._max_seq = max(self._max_seq, seq)
        return offset, len(frame)

    def seal(self, *, now: float | None = None) -> SegmentMeta:
        if self.closed:
            raise RuntimeError(f"segment {self.seg_id} already sealed")
        self._fh.flush()
        import os
        os.fsync(self._fh.fileno())
        self._fh.close()
        self.closed = True
        data = self.path.read_bytes()
        scan = scan_segment(data)
        if not scan.clean:
            # 封段时发现自身尾部损坏属于严重问题（写入应总是完整帧）。
            raise IOError(f"segment {self.seg_id} seal scan found torn tail at "
                          f"{scan.torn_offset}")
        min_seq = scan.records[0].seq if scan.records else (self._min_seq or 0)
        max_seq = scan.records[-1].seq if scan.records else self._max_seq
        return SegmentMeta(
            id=self.seg_id,
            kind=self.kind,
            file=self.path.name,
            size=len(data),
            sha256=sha256_file(self.path),
            min_seq=min_seq,
            max_seq=max_seq,
            state=STATE_ACTIVE,
        )


def read_segment_records(path: str | Path) -> SegmentScan:
    return scan_segment(Path(path).read_bytes())


class SegmentCatalog:
    """段编号 -> 元数据的持久目录（原子写 JSON）。"""

    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.segments_dir = self.root / "segments"
        self.catalog_path = self.root / CATALOG_NAME
        self.segments: dict[int, SegmentMeta] = {}
        self.next_segment_id = 1

    # ---- 持久化 ---------------------------------------------------------
    def save(self) -> None:
        doc = {
            "next_segment_id": self.next_segment_id,
            "segments": [m.to_dict() for m in sorted(self.segments.values(),
                                                    key=lambda m: m.id)],
        }
        atomic_write_bytes(self.catalog_path,
                           json.dumps(doc, ensure_ascii=False, sort_keys=True,
                                      indent=2).encode("utf-8"))

    @classmethod
    def load(cls, root: str | Path) -> "SegmentCatalog":
        cat = cls(root)
        if cat.catalog_path.exists():
            doc = json.loads(cat.catalog_path.read_bytes().decode("utf-8"))
            cat.next_segment_id = int(doc.get("next_segment_id", 1))
            for d in doc.get("segments", []):
                meta = SegmentMeta.from_dict(d)
                cat.segments[meta.id] = meta
            # 目录可能比磁盘新（删除/崩溃），以磁盘为准校正 on-disk 状态由调用方处理。
            return cat
        cat.scan_disk()
        cat.save()
        return cat

    def scan_disk(self) -> None:
        """从 segments 目录重建目录（首次启动 / catalog 丢失时）。"""
        self.segments_dir.mkdir(parents=True, exist_ok=True)
        for path in sorted(self.segments_dir.glob(f"seg-*{SEG_SUFFIX}")):
            try:
                seg_id = int(path.name[len("seg-"):-len(SEG_SUFFIX)])
            except ValueError:
                continue
            if seg_id in self.segments:
                continue
            scan = scan_segment(path.read_bytes())
            self.segments[seg_id] = SegmentMeta(
                id=seg_id,
                kind="data",  # 仅靠文件名无法区分 data/compact；catalog 存在时以 catalog 为准
                file=path.name,
                size=path.stat().st_size,
                sha256=sha256_file(path),
                min_seq=scan.records[0].seq if scan.records else 0,
                max_seq=scan.records[-1].seq if scan.records else 0,
                state=STATE_ACTIVE if path.exists() else STATE_DELETED,
            )
        self.next_segment_id = max(self.segments.keys(), default=0) + 1

    # ---- 操作 -----------------------------------------------------------
    def allocate_id(self) -> int:
        sid = self.next_segment_id
        self.next_segment_id += 1
        return sid

    def add(self, meta: SegmentMeta) -> None:
        self.segments[meta.id] = meta
        if meta.id >= self.next_segment_id:
            self.next_segment_id = meta.id + 1

    def get(self, seg_id: int) -> SegmentMeta:
        return self.segments[seg_id]

    def has(self, seg_id: int) -> bool:
        return seg_id in self.segments

    def path_of(self, seg_id: int) -> Path:
        meta = self.segments.get(seg_id)
        if meta is not None:
            return self.segments_dir / meta.file
        # 活动段已分配编号、文件已存在，但要等 seal 后才登记 catalog 元数据。
        return self.segments_dir / segment_filename(seg_id)

    def mark_introduced(self, seg_id: int, gen: int) -> None:
        meta = self.segments.get(seg_id)
        if meta is not None and meta.introduced_gen is None:
            meta.introduced_gen = gen

    def mark_retired(self, seg_ids: list[int], superseded_by: int) -> None:
        for sid in seg_ids:
            meta = self.segments[sid]
            meta.state = STATE_RETIRED
            meta.superseded_by = superseded_by

    def mark_deleted(self, seg_id: int, *, now: float, reason: str) -> SegmentMeta:
        meta = self.segments[seg_id]
        meta.state = STATE_DELETED
        meta.deleted_at = now
        meta.delete_reason = reason
        return meta

    def existing_ids(self) -> list[int]:
        return sorted(m.id for m in self.segments.values()
                      if (self.segments_dir / m.file).exists())

    def all_ids(self) -> list[int]:
        return sorted(self.segments.keys())
