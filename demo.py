#!/usr/bin/env python3
"""logobj 全场景演示入口。

用法：
    python3 demo.py                 # 输出中文演练报告，产物在 ./.demo-run
    python3 demo.py /path/to/dir    # 指定产物目录
退出码 0 表示全部断言通过，非 0 表示有场景断言失败。
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from logobj.scenario import run_demo  # noqa: E402


def main() -> int:
    workdir = sys.argv[1] if len(sys.argv) > 1 else None
    result = run_demo(workdir, verbose=True)
    print()
    if result.success:
        print(f"🎉 演示完成：{len(result.checks)} 项断言全部通过。产物：{result.workdir}")
        return 0
    failed = [c for c in result.checks if not c.ok]
    print(f"💥 演示完成但有 {len(failed)} 项断言失败：")
    for c in failed:
        print(f"  - {c.name}: {c.detail}")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
