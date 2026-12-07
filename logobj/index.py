"""索引代际（Index Generation）。

一个代际是一份**不可变**的完整对象索引：键 -> (段编号, 帧偏移, 帧长)，
并携带本代际读取所需的**引用闭包** ``refs``（所有被引用段的 id/大小/sha256）
以及被合并取代的段映射 ``retired``（用于解释段编号空缺）。

文件格式（wire）::

    <canonical JSON payload>
    \\n@lobj-sha256:<payload 的 sha256 hex>\\n

读取时必须同时通过 JSON 解析与 payload 校验和；只写了一半的索引文件
要么没有校验尾、要么校验和不符，一律判定 :class:`IndexCorrupt`。

发布顺序（崩溃安全）：
1. 数据段已封段、fsync、登记 catalog；
2. 索引文件经 ``atomic_write_bytes`` 落为 ``index-gen-XXXXXX.json``；
3. 原子改写 ``CURRENT`` 指针 —— 这一步才是“代际发布点”。

副本侧拿到索引字节只代表“元数据可见”，必须等 ``refs`` 闭包全部
拉齐并校验通过后才切换自己的 ``CURRENT``（见 :mod:`logobj.protocol`）。
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

from .errors import IndexCorrupt
from .framing import atomic_write_bytes, sha256_bytes

INDEX_FORMAT = "lobj-index-gen/1"
INDEX_PREFIX = "index-gen-"
INDEX_SUFFIX = ".json"
CURRENT_NAME = "CURRENT"
_TRAILER_MARK = b"\n@lobj-sha256:"


def index_filename(gen: int) -> str:
    return f"{INDEX_PREFIX}{gen:06d}{INDEX_SUFFIX}"


@dataclass
class IndexEntry:
    """键在某一代际索引中的位置。"""

    key: bytes
    seq: int
    segment: int
    offset: int
    length: int
    tombstone: bool = False

    def to_json(self) -> dict[str, Any]:
        return {
            "k": self.key.hex(),
            "seq": self.seq,
            "seg": self.segment,
            "off": self.offset,
            "len": self.length,
            "t": 1 if self.tombstone else 0,
        }

    @classmethod
    def from_json(cls, d: dict[str, Any]) -> "IndexEntry":
        return cls(
            key=bytes.fromhex(d["k"]),
            seq=int(d["seq"]),
            segment=int(d["seg"]),
            offset=int(d["off"]),
            length=int(d["len"]),
            tombstone=bool(d.get("t", 0)),
        )


@dataclass(frozen=True)
class SegmentRef:
    """代际引用闭包中的一个段（副本必须先拉齐这些段才能安装本代际）。"""

    id: int
    kind: str
    size: int
    sha256: str

    def to_json(self) -> dict[str, Any]:
        return {"id": self.id, "kind": self.kind, "size": self.size, "sha256": self.sha256}

    @classmethod
    def from_json(cls, d: dict[str, Any]) -> "SegmentRef":
        return cls(id=int(d["id"]), kind=str(d["kind"]), size=int(d["size"]),
                   sha256=str(d["sha256"]))


@dataclass(frozen=True)
class RetiredRef:
    """一个已被压缩段取代的旧段（段编号空缺的解释依据）。"""

    id: int
    superseded_by: int

    def to_json(self) -> dict[str, Any]:
        return {"id": self.id, "by": self.superseded_by}

    @classmethod
    def from_json(cls, d: dict[str, Any]) -> "RetiredRef":
        return cls(id=int(d["id"]), superseded_by=int(d["by"]))


@dataclass
class IndexGeneration:
    gen: int
    created_at: float
    max_seq: int
    entries: list[IndexEntry]
    refs: list[SegmentRef]
    retired: list[RetiredRef] = field(default_factory=list)
    parent: int | None = None
    digest: str | None = None
    path: str | None = None

    # ---- 派生视图 -------------------------------------------------------
    @property
    def ref_ids(self) -> set[int]:
        return {r.id for r in self.refs}

    @property
    def retired_map(self) -> dict[int, int]:
        return {r.id: r.superseded_by for r in self.retired}

    def entry_for(self, key: bytes) -> IndexEntry | None:
        # 代际条目数在演示规模下线性查找即可；库化时可在加载时建 dict。
        for e in self.entries:
            if e.key == key:
                return e
        return None

    def key_count(self) -> int:
        return len(self.entries)

    # ---- 序列化 ---------------------------------------------------------
    def _payload_doc(self) -> dict[str, Any]:
        return {
            "format": INDEX_FORMAT,
            "gen": self.gen,
            "created_at": self.created_at,
            "max_seq": self.max_seq,
            "parent": self.parent,
            "entries": [e.to_json() for e in sorted(self.entries, key=lambda e: e.key)],
            "refs": [r.to_json() for r in sorted(self.refs, key=lambda r: r.id)],
            "retired": [r.to_json() for r in sorted(self.retired, key=lambda r: r.id)],
        }

    def encode(self) -> bytes:
        """生成带校验尾的 wire 字节。"""
        payload = json.dumps(
            self._payload_doc(), ensure_ascii=False, sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        digest = sha256_bytes(payload)
        self.digest = digest
        return payload + _TRAILER_MARK + digest.encode("ascii") + b"\n"

    def save_atomic(self, index_dir: str | Path) -> Path:
        index_dir = Path(index_dir)
        index_dir.mkdir(parents=True, exist_ok=True)
        path = index_dir / index_filename(self.gen)
        atomic_write_bytes(path, self.encode())
        self.path = str(path)
        return path

    @classmethod
    def decode(cls, data: bytes, *, expected_gen: int | None = None) -> "IndexGeneration":
        """校验并解码；任何不一致都抛 :class:`IndexCorrupt`。"""
        idx = data.rfind(_TRAILER_MARK)
        if idx < 0:
            raise IndexCorrupt("缺少 sha256 校验尾（索引文件可能只写了一半）")
        payload = data[:idx]
        trailer = data[idx + len(_TRAILER_MARK):].strip()
        try:
            claimed = trailer.decode("ascii")
        except UnicodeDecodeError as exc:
            raise IndexCorrupt("校验尾不是 ASCII hex") from exc
        if len(claimed) != 64:
            raise IndexCorrupt(f"校验尾长度异常: {len(claimed)}")
        actual = sha256_bytes(payload)
        if not _constant_time_eq(claimed, actual):
            raise IndexCorrupt("payload sha256 不匹配（文件截断或损坏）")
        try:
            doc = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise IndexCorrupt(f"索引 JSON 无法解析: {exc}") from exc
        if doc.get("format") != INDEX_FORMAT:
            raise IndexCorrupt(f"未知索引格式: {doc.get('format')!r}")
        gen = int(doc["gen"])
        if expected_gen is not None and gen != expected_gen:
            raise IndexCorrupt(f"代际号不符: 文件内 {gen} != 期望 {expected_gen}")
        try:
            g = cls(
                gen=gen,
                created_at=float(doc["created_at"]),
                max_seq=int(doc["max_seq"]),
                parent=doc.get("parent"),
                entries=[IndexEntry.from_json(d) for d in doc.get("entries", [])],
                refs=[SegmentRef.from_json(d) for d in doc.get("refs", [])],
                retired=[RetiredRef.from_json(d) for d in doc.get("retired", [])],
                digest=actual,
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise IndexCorrupt(f"索引字段结构损坏: {exc}") from exc
        return g


def _constant_time_eq(a: str, b: str) -> bool:
    if len(a) != len(b):
        return False
    result = 0
    for x, y in zip(a.encode("ascii"), b.encode("ascii")):
        result |= x ^ y
    return result == 0


# ---------------------------------------------------------------------------
# CURRENT 发布指针
# ---------------------------------------------------------------------------

@dataclass
class CurrentPointer:
    gen: int
    file: str
    sha256: str
    updated_at: float

    def to_json(self) -> dict[str, Any]:
        return {"gen": self.gen, "file": self.file, "sha256": self.sha256,
                "updated_at": self.updated_at}

    @classmethod
    def from_json(cls, d: dict[str, Any]) -> "CurrentPointer":
        return cls(gen=int(d["gen"]), file=str(d["file"]), sha256=str(d["sha256"]),
                   updated_at=float(d.get("updated_at", 0.0)))


def write_current_pointer(index_dir: str | Path, pointer: CurrentPointer) -> Path:
    path = Path(index_dir) / CURRENT_NAME
    atomic_write_bytes(path, json.dumps(pointer.to_json(), sort_keys=True,
                                        separators=(",", ":")).encode("utf-8"))
    return path


def read_current_pointer(index_dir: str | Path) -> CurrentPointer | None:
    path = Path(index_dir) / CURRENT_NAME
    if not path.exists():
        return None
    try:
        doc = json.loads(path.read_bytes().decode("utf-8"))
        return CurrentPointer.from_json(doc)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, KeyError, ValueError) as exc:
        raise IndexCorrupt(f"CURRENT 指针损坏: {exc}") from exc


def publish_current(index_dir: str | Path, gen: IndexGeneration) -> CurrentPointer:
    """索引文件已就位后，原子切换 CURRENT —— 发布点。"""
    if gen.digest is None:
        gen.encode()
    pointer = CurrentPointer(
        gen=gen.gen,
        file=index_filename(gen.gen),
        sha256=gen.digest or "",
        updated_at=gen.created_at,
    )
    write_current_pointer(index_dir, pointer)
    return pointer


# ---------------------------------------------------------------------------
# 扫描与恢复选择
# ---------------------------------------------------------------------------

@dataclass
class CorruptIndex:
    path: str
    error: str


@dataclass
class RecoveryReport:
    index_dir: str
    pointer: CurrentPointer | None
    valid: dict[int, IndexGeneration]      # gen -> 已校验代际
    corrupt: list[CorruptIndex]
    orphan_temps: list[str]
    selected: IndexGeneration | None       # 恢复选择：最新且闭包完整的有效代际
    selection_reason: str

    @property
    def selected_gen(self) -> int | None:
        return self.selected.gen if self.selected else None


def iter_index_files(index_dir: str | Path) -> Iterable[Path]:
    d = Path(index_dir)
    if not d.exists():
        return []
    return sorted(d.glob(f"{INDEX_PREFIX}*{INDEX_SUFFIX}"))


def scan_generations(index_dir: str | Path) -> tuple[dict[int, IndexGeneration],
                                                     list[CorruptIndex], list[str]]:
    """扫描目录，校验所有代际文件。返回 (有效代际, 损坏列表, 遗留临时文件)。"""
    index_dir = Path(index_dir)
    valid: dict[int, IndexGeneration] = {}
    corrupt: list[CorruptIndex] = []
    for path in iter_index_files(index_dir):
        try:
            data = path.read_bytes()
            gen = IndexGeneration.decode(data)
            expected_name = index_filename(gen.gen)
            if path.name != expected_name:
                raise IndexCorrupt(f"文件名 {path.name} 与代际号 {gen.gen} 不一致")
            valid[gen.gen] = gen
        except (IndexCorrupt, OSError) as exc:
            corrupt.append(CorruptIndex(path=str(path), error=str(exc)))
    orphan_temps = [str(p) for p in index_dir.glob(f".{INDEX_PREFIX}*") if p.is_file()]
    orphan_temps += [str(p) for p in index_dir.glob(f"{INDEX_PREFIX}*.tmp*") if p.is_file()]
    return valid, corrupt, sorted(set(orphan_temps))


def recover_generations(
    index_dir: str | Path,
    *,
    closure_available=None,
) -> RecoveryReport:
    """崩溃恢复的“选择”逻辑。

    选择规则（按顺序）：
    1. 读 CURRENT 指针；若其指向的代际文件有效 **且** 引用闭包完整，选它；
    2. 否则在所有**校验通过**的代际中，选代际号最大且闭包完整者（回退到上一好代）；
    3. 一个都没有则 ``selected=None``（需要从段文件重建）。

    ``closure_available(gen) -> bool`` 由存储层提供（检查段文件存在且哈希一致）。
    """
    index_dir = Path(index_dir)
    pointer = None
    pointer_error: str | None = None
    try:
        pointer = read_current_pointer(index_dir)
    except IndexCorrupt as exc:
        pointer_error = str(exc)

    valid, corrupt, temps = scan_generations(index_dir)
    if pointer_error is not None:
        corrupt.append(CorruptIndex(path=str(index_dir / CURRENT_NAME), error=pointer_error))

    def closure_ok(g: IndexGeneration) -> bool:
        if closure_available is None:
            return True
        try:
            return bool(closure_available(g))
        except Exception:
            return False

    reason = ""
    selected: IndexGeneration | None = None

    if pointer is not None and pointer.gen in valid and closure_ok(valid[pointer.gen]):
        selected = valid[pointer.gen]
        reason = f"CURRENT 指向 gen{pointer.gen}，索引校验通过且引用闭包完整"
    else:
        candidates = [g for g in sorted(valid.values(), key=lambda g: g.gen, reverse=True)
                      if closure_ok(g)]
        if candidates:
            selected = candidates[0]
            if pointer is not None and pointer.gen in valid:
                reason = (f"CURRENT 指向 gen{pointer.gen} 但其闭包不完整"
                          f"（或缺段/哈希不符），回退到最新完好代 gen{selected.gen}")
            elif pointer is not None and pointer.gen not in valid:
                bad = next((c.error for c in corrupt
                             if Path(c.path).name == index_filename(pointer.gen)),
                            "索引文件损坏")
                reason = (f"CURRENT 指向 gen{pointer.gen} 但该索引不可用（{bad}）；"
                          f"恢复选择最新完好代 gen{selected.gen}")
            else:
                reason = f"无有效 CURRENT，选择最新完好代 gen{selected.gen}"
        else:
            reason = "没有任何校验通过且闭包完整的代际，需从段文件重建索引"

    return RecoveryReport(
        index_dir=str(index_dir), pointer=pointer, valid=valid, corrupt=corrupt,
        orphan_temps=temps, selected=selected, selection_reason=reason,
    )


def inject_torn_write(path: str | Path, keep_fraction: float = 0.4) -> None:
    """测试辅助：把一个已存在的索引文件**直接**截断重写为半文件（模拟半写崩溃）。

    注意：正常发布走 atomic_write，不会产生这种状态；这是用来验证恢复路径的
    故障注入（等价于非原子写/写中途掉电）。
    """
    path = Path(path)
    data = path.read_bytes()
    keep = max(1, int(len(data) * keep_fraction))
    with open(path, "wb") as fh:
        fh.write(data[:keep])
        fh.flush()
        os.fsync(fh.fileno())
