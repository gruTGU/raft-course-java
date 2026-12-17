#!/usr/bin/env bash
# 跑测试。用法：
#   ./run-tests.sh lab raft PartA
#   ./run-tests.sh lab raft PartA -n 5 -p 4
#   VERBOSE=1 ./run-tests.sh lab raft PartA
#
# 说明：学生包只有 lab 一个目标（没有参考实现）。
#       也允许省略 "lab"：./run-tests.sh raft PartA 会自动按 lab 处理。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"

if [ $# -eq 0 ]; then
  echo "用法: ./run-tests.sh lab <suite> <group> [-n 次数] [-p 并发] [-t 超时] [-v]"
  exit 2
fi

case "$1" in
  lab)
    shift ;;
  raft|kvraft|shardctrler|shardkv)
    : ;;                       # 省略了目标 -> 按 lab 处理
  solution|all)
    echo "✗ 学生包不提供参考实现（没有 out/solution）"
    echo "  请执行: ./run-tests.sh lab $2 $3"
    exit 2 ;;
  *)
    echo "✗ 未知目标 '$1'：学生包只有 lab"
    echo "  用法: ./run-tests.sh lab <suite> <group> [选项]"
    exit 2 ;;
esac

OUT="$ROOT/out/lab"
if [ ! -d "$OUT" ]; then
  echo "还没有编译，先跑: ./build.sh lab"
  exit 2
fi

exec java -cp "$OUT" course.test.Runner "$@"
