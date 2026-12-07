#!/usr/bin/env bash
# 一键自检：语法编译 -> 单元测试 -> 全场景演示。
# 仅依赖 Python 3.11 标准库，无需安装任何第三方包。
set -euo pipefail

cd "$(dirname "$0")"

echo "== [1/3] 语法编译 =="
python3 -m compileall -q logobj demo.py tests

echo "== [2/3] 单元测试 =="
python3 -m unittest discover -s tests -v

echo "== [3/3] 六幕全场景演示 =="
python3 demo.py .demo-run

echo
echo "全部检查通过。"
