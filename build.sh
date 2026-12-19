#!/usr/bin/env bash
# 编译。用法：
#   ./build.sh          编译"学生骨架 + 测试"（默认，等价 ./build.sh lab）
#   ./build.sh lab      同上
#
# 说明：学生包**不包含**参考实现源码，也没有 out/solution，
#       因此这里只提供 lab 一个目标。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
TARGET="${1:-lab}"
cd "$ROOT"

case "$TARGET" in
  lab) ;;
  solution|all)
    echo "✗ 学生包不提供参考实现（没有 solution/src，也没有 out/solution）"
    echo "  请执行: ./build.sh lab"
    exit 2 ;;
  *)
    echo "用法: ./build.sh [lab]"
    exit 2 ;;
esac

OUT="out/lab"
rm -rf "$OUT"; mkdir -p "$OUT"
LIST="out/.srcs-lab.txt"; : > "$LIST"
for d in common/src lab/src tests/src; do
  [ -d "$d" ] && find "$d" -name '*.java' >> "$LIST"
done

echo "==> javac (lab): $(wc -l < "$LIST" | tr -d ' ') 个文件"
javac --release 17 -encoding UTF-8 -Xlint:-serial -d "$OUT" @"$LIST"
echo "    -> $OUT"
