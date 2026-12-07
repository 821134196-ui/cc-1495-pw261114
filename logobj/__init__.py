"""logobj —— 日志结构对象库 + 索引代际发布/引用确认协议。

模块划分
--------
- :mod:`logobj.framing`   分段日志的记录帧（魔数/长度/CRC）与原子文件写。
- :mod:`logobj.segments`  段元数据目录（段编号空间、状态机、哈希）。
- :mod:`logobj.index`     不可变索引代际（带 sha256 校验尾）、原子发布、扫描恢复。
- :mod:`logobj.store`     单节点对象库：put/get/delete、封段、合并压缩、发代际、灾备重建。
- :mod:`logobj.space`     按代际核算保留空间。
- :mod:`logobj.protocol`  复制协议：引用闭包门禁、ACK 确认、有界保留、追赶规划、
                          确定性模拟网络与副本状态机。
- :mod:`logobj.scenario`  覆盖题目三类故障的完整剧本（复制落后 / 晚回报 / 半写索引）。
"""

__version__ = "1.0.0"

from .errors import (
    IndexCorrupt,
    LogObjError,
    SegmentCorrupt,
    SegmentReclaimed,
    TransferFailed,
)

__all__ = [
    "__version__",
    "LogObjError",
    "SegmentCorrupt",
    "IndexCorrupt",
    "SegmentReclaimed",
    "TransferFailed",
]
