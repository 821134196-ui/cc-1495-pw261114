"""记录帧格式与原子文件工具。

段文件是一连串自校验帧的拼接，大端序：

    MAGIC(8) = b"LOBJSEG1"
    FLAGS(1)            bit0: 1 = tombstone(删除标记)
    SEQ(8, u64)         全局单调版本号
    KEYLEN(2, u16)
    VALLEN(4, u32)
    KEY(KEYLEN)
    VALUE(VALLEN)
    CRC32(4)            覆盖 FLAGS..VALUE（不含 MAGIC 与 CRC 自身）

任何一帧长度越界或 CRC 失败，读取器即在该位置停止并报告尾部损坏/截断，
已完整解析的帧仍然可用 —— 这让“段写到一半”也能被安全检测和部分恢复。
"""

from __future__ import annotations

import hashlib
import itertools
import os
import struct
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

MAGIC = b"LOBJSEG1"
FLAG_TOMBSTONE = 0x01

_HEADER_FIXED = struct.Struct(">B Q H I")  # flags, seq, keylen, vallen
_CRC = struct.Struct(">I")
_MAGIC_LEN = len(MAGIC)
# MAGIC + fixed header 中固定部分的长度（header 从 flags 开始）
_FIXED_LEN = _HEADER_FIXED.size  # 1+8+2+4 = 15


@dataclass(frozen=True)
class Record:
    """一条已解析的日志记录。"""

    seq: int
    key: bytes
    value: bytes
    tombstone: bool
    offset: int  # 该帧在段文件中的起始偏移（MAGIC 起点）
    length: int  # 整帧字节数（含 magic 与 crc）

    def payload_value(self) -> bytes:
        return self.value


def encode_record(seq: int, key: bytes | str, value: bytes | str = b"",
                  tombstone: bool = False) -> bytes:
    """把一条记录编码成完整帧。"""
    if isinstance(key, str):
        key = key.encode("utf-8")
    if isinstance(value, str):
        value = value.encode("utf-8")
    flags = FLAG_TOMBSTONE if tombstone else 0
    body = _HEADER_FIXED.pack(flags, seq, len(key), len(value)) + key + value
    crc = zlib.crc32(body) & 0xFFFFFFFF
    return MAGIC + body + _CRC.pack(crc)


def decode_frame_at(data: bytes, offset: int) -> Record | None:
    """解析 ``data[offset:]`` 处的一帧；不完整/损坏返回 None。"""
    start = offset
    if data[offset:offset + _MAGIC_LEN] != MAGIC:
        return None
    p = offset + _MAGIC_LEN
    if len(data) - p < _FIXED_LEN:
        return None
    flags, seq, keylen, vallen = _HEADER_FIXED.unpack_from(data, p)
    p += _FIXED_LEN
    total_body = keylen + vallen
    end = p + total_body + _CRC.size
    if end > len(data):
        return None  # 帧只写了一半
    key = data[p:p + keylen]
    p += keylen
    value = data[p:p + vallen]
    p += vallen
    (crc_expected,) = _CRC.unpack_from(data, p)
    body = data[offset + _MAGIC_LEN:p]
    if (zlib.crc32(body) & 0xFFFFFFFF) != crc_expected:
        return None
    return Record(
        seq=seq,
        key=key,
        value=value,
        tombstone=bool(flags & FLAG_TOMBSTONE),
        offset=start,
        length=end - start,
    )


@dataclass
class SegmentScan:
    records: list[Record]
    clean: bool          # 整个文件恰好由完整帧组成
    torn_offset: int | None  # 首个无法解析的位置（尾部半写/损坏）


def scan_segment(data: bytes) -> SegmentScan:
    """顺序扫描整段文件。"""
    records: list[Record] = []
    off = 0
    n = len(data)
    while off < n:
        rec = decode_frame_at(data, off)
        if rec is None:
            return SegmentScan(records=records, clean=False, torn_offset=off)
        records.append(rec)
        off += rec.length
    return SegmentScan(records=records, clean=True, torn_offset=None)


def read_frame_value(path: str | Path, offset: int, length: int) -> bytes:
    """按索引中的 (offset, length) 读出一帧并返回其 value（校验 CRC）。"""
    with open(path, "rb") as fh:
        fh.seek(offset)
        frame = fh.read(length)
    rec = decode_frame_at(frame, 0)
    if rec is None or rec.length != length:
        raise ValueError(f"frame at {path}:{offset} is corrupt or length mismatch")
    if rec.tombstone:
        raise KeyError("record is a tombstone")
    return rec.value


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: str | Path, buf_size: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            chunk = fh.read(buf_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def fsync_dir(path: str | Path) -> None:
    """fsync 目录，保证 rename 等目录项落盘（平台不支持时静默跳过）。"""
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def atomic_write_bytes(path: str | Path, data: bytes, *, fsync: bool = True) -> Path:
    """临时文件 + fsync + 原子 rename 的安全写。

    任何崩溃时刻，目标路径要么是旧内容、要么是完整新内容，不会出现半文件。
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.tmp.{os.getpid()}.{next(_TMP_COUNTER)}"
    try:
        with open(tmp, "wb") as fh:
            fh.write(data)
            fh.flush()
            if fsync:
                os.fsync(fh.fileno())
        os.replace(tmp, path)
        if fsync:
            fsync_dir(path.parent)
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise
    return path


_TMP_COUNTER = itertools.count()


def next_tmp_suffix() -> int:
    return next(_TMP_COUNTER)
