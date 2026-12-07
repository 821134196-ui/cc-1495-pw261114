"""统一异常类型。"""


class LogObjError(Exception):
    """logobj 所有错误的基类。"""


class SegmentCorrupt(LogObjError):
    """段文件帧损坏 / CRC 不通过 / 尾部截断。"""


class IndexCorrupt(LogObjError):
    """索引代际文件无法解析或校验和不匹配（典型：只写了一半）。"""


class SegmentReclaimed(LogObjError):
    """请求的段已被保留策略回收（主端文件已删除）。

    这不是传输故障，而是一个“恢复选择”信号：调用方应放弃旧段增量链，
    改走当前代际的压缩段快照路径。
    """

    def __init__(self, segment_id: int, reason: str = "segment reclaimed"):
        self.segment_id = segment_id
        self.reason = reason
        super().__init__(f"segment {segment_id} reclaimed: {reason}")


class TransferFailed(LogObjError):
    """段/索引传输校验失败（哈希不符、截断等），可重试。"""


class GenerationUnavailable(LogObjError):
    """请求的索引代际文件在主端不存在（可能已被清理或从未发布）。"""

    def __init__(self, gen: int, reason: str = "generation unavailable"):
        self.gen = gen
        self.reason = reason
        super().__init__(f"index generation {gen} unavailable: {reason}")
