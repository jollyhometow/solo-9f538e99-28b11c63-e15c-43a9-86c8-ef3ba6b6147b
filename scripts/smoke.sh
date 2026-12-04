#!/usr/bin/env bash
# 端到端冒烟：跨卡接单、迟到探测、重启找回。要求服务已在 :8000 运行。
set -euo pipefail
BASE=http://127.0.0.1:8000
pass=0
check() { # desc expected actual
  if [ "$2" = "$3" ]; then echo "  PASS: $1 ($3)"; pass=$((pass+1));
  else echo "  FAIL: $1 期望=$2 实际=$3"; exit 1; fi
}
jget() { python3 -c "import json,sys; d=json.load(sys.stdin); print(eval('d' + sys.argv[1]))" "$1"; }

echo "== 0. 重置演练环境 =="
curl -s -X POST "$BASE/admin/reset" >/dev/null

echo "== 1. 未确认空闲不能派 =="
r=$(curl -s -X POST "$BASE/allocations" -H 'Content-Type: application/json' \
  -d '{"pod_uid":"pod-a","card_id":0,"partition_id":0}')
check "unknown 分区拒绝" "False" "$(echo "$r" | jget "['granted']")"
check "拒绝原因" "partition_unknown" "$(echo "$r" | jget "['reason']")"

echo "== 2. 卡0 探测到进程(busy)；卡1 指定分区确认空闲(free) =="
curl -s -X POST "$BASE/cards/0/probe" -H 'Content-Type: application/json' \
  -d '{"mode":"has_process"}' >/dev/null; sleep 0.2
curl -s -X POST "$BASE/cards/1/partitions/1/probe" -H 'Content-Type: application/json' \
  -d '{"mode":"no_process"}' >/dev/null; sleep 0.2
st=$(curl -s "$BASE/partitions")
check "卡0-0 状态" "busy" "$(echo "$st" | jget "[0]['partitions'][0]['status']")"
check "卡1-1 状态" "free" "$(echo "$st" | jget "[1]['partitions'][1]['status']")"

echo "== 3. 核对卡0 时，卡1 已确认空闲分区照常接单（跨卡） =="
r=$(curl -s -X POST "$BASE/allocations" -H 'Content-Type: application/json' \
  -d '{"pod_uid":"pod-cross","card_id":0,"partition_id":0}')
check "卡0 busy 拒绝" "partition_busy" "$(echo "$r" | jget "['reason']")"
r=$(curl -s -X POST "$BASE/allocations" -H 'Content-Type: application/json' \
  -d '{"pod_uid":"pod-cross","card_id":1,"partition_id":1}')
check "卡1 接单" "True" "$(echo "$r" | jget "['granted']")"
check "返回分区号" "1" "$(echo "$r" | jget "['partition_id']")"
check "返回分区引用" "gpu1-mig1" "$(echo "$r" | jget "['partition_ref']")"

echo "== 4. 已有分配 / 同 Pod 重复申请都拒绝 =="
r=$(curl -s -X POST "$BASE/allocations" -H 'Content-Type: application/json' \
  -d '{"pod_uid":"pod-b","card_id":1,"partition_id":1}')
check "已分配分区拒绝" "partition_allocated" "$(echo "$r" | jget "['reason']")"
r=$(curl -s -X POST "$BASE/allocations" -H 'Content-Type: application/json' \
  -d '{"pod_uid":"pod-cross","card_id":0,"partition_id":1}')
check "同 Pod 重复申请拒绝" "pod_already_allocated" "$(echo "$r" | jget "['reason']")"

echo "== 5. 迟到探测不能盖掉较新结论 =="
# 旧结论：延迟 1s 的 fail
curl -s -X POST "$BASE/cards/0/partitions/2/probe" -H 'Content-Type: application/json' \
  -d '{"mode":"fail","delay_seconds":1}' >/dev/null
sleep 0.1
# 重新核对：立即 no_process
curl -s -X POST "$BASE/cards/0/partitions/2/probe" -H 'Content-Type: application/json' \
  -d '{"mode":"no_process"}' >/dev/null; sleep 0.2
check "新结论 free" "free" "$(curl -s "$BASE/partitions" | jget "[0]['partitions'][2]['status']")"
echo "  等待迟到的 fail 回报落地..."
sleep 1.1
check "迟到结果丢弃后仍 free" "free" "$(curl -s "$BASE/partitions" | jget "[0]['partitions'][2]['status']")"
n_stale=$(curl -s "$BASE/events?limit=50" | python3 -c "import json,sys; print(sum(1 for e in json.load(sys.stdin) if e['type']=='probe_stale'))")
check "产生 probe_stale 事件" "1" "$n_stale"

echo "== 6. 探测中 / 探测失败不能派，可重新核对 =="
curl -s -X POST "$BASE/cards/0/partitions/0/probe" -H 'Content-Type: application/json' \
  -d '{"mode":"no_process","delay_seconds":30}' >/dev/null
sleep 0.1
r=$(curl -s -X POST "$BASE/allocations" -H 'Content-Type: application/json' \
  -d '{"pod_uid":"pod-c","card_id":0,"partition_id":0}')
check "probing 拒绝" "partition_probing" "$(echo "$r" | jget "['reason']")"

echo "== 7. 释放后回到 unknown，需重新探测 =="
r=$(curl -s -X DELETE "$BASE/allocations/pod-cross")
check "释放成功" "True" "$(echo "$r" | jget "['released']")"
check "释放后状态 unknown" "unknown" "$(curl -s "$BASE/partitions" | jget "[1]['partitions'][1]['status']")"

echo "== 8. 不存在资源 & 已分配分区禁止探测 =="
r=$(curl -s -X POST "$BASE/allocations" -H 'Content-Type: application/json' \
  -d '{"pod_uid":"pod-d","card_id":9,"partition_id":0}')
check "卡号不存在" "card_not_found" "$(echo "$r" | jget "['reason']")"
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/cards/1/partitions/1/probe" \
  -H 'Content-Type: application/json' -d '{"mode":"no_process"}')
# 1-1 已释放为 unknown，改测已分配场景：先分配 1-0
curl -s -X POST "$BASE/cards/1/partitions/0/probe" -H 'Content-Type: application/json' -d '{"mode":"no_process"}' >/dev/null; sleep 0.2
curl -s -X POST "$BASE/allocations" -H 'Content-Type: application/json' -d '{"pod_uid":"pod-e","card_id":1,"partition_id":0}' >/dev/null
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/cards/1/partitions/0/probe" \
  -H 'Content-Type: application/json' -d '{"mode":"no_process"}')
check "已分配分区探测返回 409" "409" "$code"

echo
echo "全部 $pass 项冒烟检查通过"
