#!/usr/bin/env bash
# 端到端演示：需要服务已在 http://127.0.0.1:8000 运行
set -euo pipefail

BASE="${BASE:-http://127.0.0.1:8000}"
DATA_DIR="${DATA_DIR:-./run-data}"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

req() { # req <name>  -> 从 /samples 取出某组请求体存为文件
  local out="$TMP/$1.json"
  curl -sS "$BASE/api/v1/samples" | python3 -c "
import json,sys
data=json.load(sys.stdin)
open('$out','w',encoding='utf-8').write(json.dumps(data['requests']['$1'], ensure_ascii=False))
"
  echo "$out"
}

# corrupt <registry|node-x> <层序号> -> 把该层改写成同长度坏内容（文件名、长度不变）
corrupt() {
  local digest size path
  digest="$(curl -sS "$BASE/api/v1/samples" | python3 -c "import json,sys; print(json.load(sys.stdin)['layers'][$2]['digest'])")"
  size="$(curl -sS "$BASE/api/v1/samples" | python3 -c "import json,sys; print(json.load(sys.stdin)['layers'][$2]['size'])")"
  if [ "$1" = registry ]; then path="$DATA_DIR/registry/blobs/$digest"; else path="$DATA_DIR/nodes/$1/blobs/$digest"; fi
  python3 -c "
import sys
open('$path','wb').write(b'\xff' * $size)
"
  echo "$digest"
}

echo "== 0. 健康检查与样例层 =="
curl -sS "$BASE/health"; echo
curl -sS "$BASE/api/v1/samples" | python3 -m json.tool | head -30

echo
echo "== 1. 直达场景：5 层 registry -> node-0 =="
F="$(req 1_direct)"
curl -sS -X POST "$BASE/api/v1/rounds" -H 'Content-Type: application/json' --data-binary "@$F" \
  | python3 -m json.tool

echo
echo "== 重置节点 =="
curl -sS -X POST "$BASE/api/v1/admin/reset"; echo

echo
echo "== 2. 中转场景：registry -> node-1 -> node-0 =="
F="$(req 2_relay)"
curl -sS -X POST "$BASE/api/v1/rounds" -H 'Content-Type: application/json' --data-binary "@$F" \
  | python3 -m json.tool

echo
curl -sS -X POST "$BASE/api/v1/admin/reset" >/dev/null

echo
echo "== 3. 无解场景：额度不足，不传文件 =="
F="$(req 3_infeasible)"
curl -sS -X POST "$BASE/api/v1/rounds" -H 'Content-Type: application/json' --data-binary "@$F" \
  | python3 -m json.tool

echo
curl -sS -X POST "$BASE/api/v1/admin/reset" >/dev/null

echo
echo "== 4. 中断 + 重试：第一笔发 50 字节断流，再 retry 成功 =="
F="$(req 4_interrupt)"
echo "-- 4a. 首次提交（带中断）--"
curl -sS -X POST "$BASE/api/v1/rounds" -H 'Content-Type: application/json' --data-binary "@$F" \
  | python3 -m json.tool
echo "-- 4b. 重试（空体，按剩余额度重新规划）--"
curl -sS -X POST "$BASE/api/v1/rounds/retry" -H 'Content-Type: application/json' --data '{}' \
  | python3 -m json.tool

echo
echo "== 5. 最终状态查询 =="
curl -sS "$BASE/api/v1/status" | python3 -m json.tool

echo
echo "== 6. 目标坏层：篡改 node-0 第 1 层（文件名/长度不变），重新提交应检出坏层并只重传该层 =="
BAD="$(corrupt node-0 0)"
echo "已篡改 node-0 上的层 ${BAD:0:12}…"
F="$(req 1_direct)"
curl -sS -X POST "$BASE/api/v1/rounds" -H 'Content-Type: application/json' --data-binary "@$F" \
  | python3 -m json.tool

echo
echo "== 重置节点 =="
curl -sS -X POST "$BASE/api/v1/admin/reset" >/dev/null; echo ok

echo
echo "== 7. 仓库副本坏：registry 与 node-0 的第 1 层都坏，node-2 改从 node-1 的完好副本获取 =="
F="$(req 2_relay)"
curl -sS -X POST "$BASE/api/v1/rounds" -H 'Content-Type: application/json' --data-binary "@$F" >/dev/null
echo "中转完成（node-0、node-1 各持 5 层），现在篡改 registry 与 node-0 的第 1 层"
corrupt registry 0 >/dev/null
corrupt node-0 0 >/dev/null
curl -sS "$BASE/api/v1/samples" | python3 -c "
import json, sys
data = json.load(sys.stdin)
layers = data['layers']
total = sum(x['size'] for x in layers)
body = {
    'layers': layers,
    'target_node': 'node-2',
    'direction': 'both',
    'caps': {'registry': total, 'node-0': total, 'node-1': total, 'node-2': 0, 'node-3': 0},
}
open('$TMP/7_fallback.json', 'w', encoding='utf-8').write(json.dumps(body, ensure_ascii=False))
"
curl -sS -X POST "$BASE/api/v1/rounds" -H 'Content-Type: application/json' --data-binary "@$TMP/7_fallback.json" \
  | python3 -m json.tool

echo
echo "== 恢复仓库样例（场景 7 篡改了仓库层，重建以便脚本可重复运行）=="
curl -sS -X POST "$BASE/api/v1/admin/reset?wipe_registry=true"; echo

echo
echo "（复制后校验失败 → 记中断 → 重试改用完好副本的场景由 pytest 用例"
echo "  test_copy_verification_failure_marks_interrupted_then_retry 覆盖，需在请求内hook，shell 无法演示）"
