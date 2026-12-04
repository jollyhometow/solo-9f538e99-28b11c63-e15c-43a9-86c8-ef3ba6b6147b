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
echo "== 9. GPU 故障告警：登记冻结名单 / 按号回查 / 重派 / 换卡拒绝 / 重置后回查 =="
# 每次运行用唯一告警号，避免重复执行时命中上次的同号登记
RUN_TAG="$(date +%s)-$$"
A1="ALM-SMOKE-${RUN_TAG}"
A2="ALM-SMOKE-${RUN_TAG}-B"

# 干净场景：重置后在卡 0 布置两条活跃分配（alert-pod-a 占 mig0，alert-pod-b 占 mig1）
curl -s -X POST "$BASE/admin/reset" >/dev/null
curl -s -X POST "$BASE/cards/0/partitions/0/probe" -H 'Content-Type: application/json' \
  -d '{"mode":"no_process"}' >/dev/null; sleep 0.2
curl -s -X POST "$BASE/allocations" -H 'Content-Type: application/json' \
  -d '{"pod_uid":"alert-pod-a","card_id":0,"partition_id":0}' >/dev/null
curl -s -X POST "$BASE/cards/0/partitions/1/probe" -H 'Content-Type: application/json' \
  -d '{"mode":"no_process"}' >/dev/null; sleep 0.2
curl -s -X POST "$BASE/allocations" -H 'Content-Type: application/json' \
  -d '{"pod_uid":"alert-pod-b","card_id":0,"partition_id":1}' >/dev/null

echo "-- 9.1 填告警号 + 卡号登记，固定该卡活跃分配名单 --"
r=$(curl -s -X POST "$BASE/alerts" -H 'Content-Type: application/json' \
  -d "{\"alert_no\":\"$A1\",\"card_id\":0}")
check "告警登记 created" "True" "$(echo "$r" | jget "['created']")"
check "名单条数=2" "2" "$(echo "$r" | jget "['roster_count']")"
check "名单首条 Pod" "alert-pod-a" "$(echo "$r" | jget "['roster'][0]['pod_uid']")"
check "名单首条 MIG 分区号" "0" "$(echo "$r" | jget "['roster'][0]['partition_id']")"
check "名单首条分区引用" "gpu0-mig0" "$(echo "$r" | jget "['roster'][0]['partition_ref']")"
check "名单次条 Pod" "alert-pod-b" "$(echo "$r" | jget "['roster'][1]['pod_uid']")"
check "登记时两条均 active" "2" "$(echo "$r" | python3 -c "import json,sys; d=json.load(sys.stdin); print(sum(1 for i in d['roster'] if i['status']=='active'))")"
snap1=$(echo "$r" | jget "['snapshot_id']")

echo "-- 9.2 按号回查 --"
r=$(curl -s "$BASE/alerts/$A1")
check "回查告警号" "$A1" "$(echo "$r" | jget "['alert_no']")"

echo "-- 9.3 原号同卡重报：沿用原名单（幂等，同快照） --"
r=$(curl -s -X POST "$BASE/alerts" -H 'Content-Type: application/json' \
  -d "{\"alert_no\":\"$A1\",\"card_id\":0}")
check "同号重报 replayed" "True" "$(echo "$r" | jget "['replayed']")"
check "同号重报沿用快照" "$snap1" "$(echo "$r" | jget "['snapshot_id']")"

echo "-- 9.4 原号换卡：拒绝 409，原登记不变 --"
code=$(curl -s -o /tmp/alert-mismatch.json -w '%{http_code}' -X POST "$BASE/alerts" \
  -H 'Content-Type: application/json' -d "{\"alert_no\":\"$A1\",\"card_id\":1}")
check "同号换卡返回 409" "409" "$code"
detail_has_no=$(python3 -c "import json; print('$A1' in json.load(open('/tmp/alert-mismatch.json'))['detail'])")
check "换卡错误详情含原告警号" "True" "$detail_has_no"

echo "-- 9.5 不同告警号、卡归属没变连报：只增告警记录，名单共享一份快照 --"
r=$(curl -s -X POST "$BASE/alerts" -H 'Content-Type: application/json' \
  -d "{\"alert_no\":\"$A2\",\"card_id\":0}")
check "连报 created" "True" "$(echo "$r" | jget "['created']")"
check "连报复用同一快照" "$snap1" "$(echo "$r" | jget "['snapshot_id']")"
check "连报 snapshot_reused" "True" "$(echo "$r" | jget "['snapshot_reused']")"
n_run_alerts=$(curl -s "$BASE/alerts" | RUN_TAG="$RUN_TAG" python3 -c "
import json, os, sys
tag = os.environ['RUN_TAG']
print(sum(1 for a in json.load(sys.stdin) if tag in a['alert_no']))")
check "本 run 两条告警记录" "2" "$n_run_alerts"

echo "-- 9.6 重派：释放 alert-pod-a 后同一 Pod 重新领到原分区 mig0 --"
curl -s -X DELETE "$BASE/allocations/alert-pod-a" >/dev/null
curl -s -X POST "$BASE/cards/0/partitions/0/probe" -H 'Content-Type: application/json' \
  -d '{"mode":"no_process"}' >/dev/null; sleep 0.2
r=$(curl -s -X POST "$BASE/allocations" -H 'Content-Type: application/json' \
  -d '{"pod_uid":"alert-pod-a","card_id":0,"partition_id":0}')
check "同 Pod 重领原分区成功" "True" "$(echo "$r" | jget "['granted']")"
r=$(curl -s "$BASE/alerts/$A1")
check "原 p0 分配标注 ended" "ended" "$(echo "$r" | jget "['roster'][0]['status']")"
check "同 Pod 重领算新分配标记" "True" "$(echo "$r" | jget "['roster'][0]['same_pod_reassigned']")"
check "新分配身份不同于冻结行" "True" "$(echo "$r" | python3 -c "
import json,sys
i=json.load(sys.stdin)['roster'][0]
print(i['current_allocation']['allocation_id'] != i['allocation_id'])")"
check "p1 原分配仍 active" "active" "$(echo "$r" | jget "['roster'][1]['status']")"
check "ended 计数=1" "1" "$(echo "$r" | jget "['ended_count']")"
check "active 计数=1" "1" "$(echo "$r" | jget "['active_count']")"
check "名单不被告警后历史扩写（仍 2 条）" "2" "$(echo "$r" | jget "['roster_count']")"

echo "-- 9.7 重置后回查：告警与名单仍可查，原分配全部标注 ended --"
curl -s -X POST "$BASE/admin/reset" >/dev/null
code=$(curl -s -o /tmp/alert-after-reset.json -w '%{http_code}' "$BASE/alerts/$A1")
check "重置后回查 HTTP 200" "200" "$code"
r=$(cat /tmp/alert-after-reset.json)
check "重置后名单仍 2 条" "2" "$(echo "$r" | jget "['roster_count']")"
check "重置后原分配全部 ended" "2" "$(echo "$r" | python3 -c "import json,sys; d=json.load(sys.stdin); print(sum(1 for i in d['roster'] if i['status']=='ended'))")"
n_after_reset=$(curl -s "$BASE/alerts" | RUN_TAG="$RUN_TAG" python3 -c "
import json, os, sys
tag = os.environ['RUN_TAG']
print(sum(1 for a in json.load(sys.stdin) if tag in a['alert_no']))")
check "重置后两条告警记录仍在" "2" "$n_after_reset"

echo
echo "全部 $pass 项冒烟检查通过"
