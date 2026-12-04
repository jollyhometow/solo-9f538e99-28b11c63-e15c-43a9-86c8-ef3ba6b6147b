# 双 GPU MIG 分区调度演练（FastAPI）

模拟 **GPU 设备插件重启**后，Kubernetes 节点把空闲 MIG 分区重新派给新 Pod 的完整流程。
两张 GPU 卡、每卡若干 MIG 分区，分配记录持久化在 SQLite，探测结论为内存态。

## 一、能力总览

| 需求 | 实现 |
| --- | --- |
| 重启后找回分配记录 | 活跃分配写 SQLite（WAL），启动时自动恢复；探测状态不入库，重启后未分配分区回到 `unknown` |
| 可指定分区探测 | 整卡 `POST /cards/{card_id}/probe`，单分区 `POST /cards/{card_id}/partitions/{partition_id}/probe`，也可在整卡接口传 `partition_ids` |
| 模拟无进程 / 有进程 / 探测失败 / 回报延迟 | 请求体 `mode=no_process|has_process|fail`，`delay_seconds` 控制回报延迟 |
| 不可派出的分区 | `allocated`（已有分配）、`busy`（仍有进程）、`probing`（未确认）、`failed`（探测失败）、`unknown`（未确认空闲）全部拒绝，并返回原因码 |
| 跨卡独立 | 卡与分区状态完全独立；核对一张卡不影响另一张卡已确认空闲分区接单 |
| 可重新核对 | 对同一分区可再次探测，`generation` 代号递增 |
| 迟到探测防护 | 延迟回报落地前比对代号：代号过期 → 丢弃；分区已成功分配 → 丢弃。绝不盖掉较新结论或已成功的分配，丢弃事件可在 `/events` 查到 |
| 按 Pod UID + 卡号申请 | `POST /allocations`，成功返回分区号与分区引用，失败返回 `reason` 拒绝原因码 |
| 各分区可分配状态可查 | `GET /partitions`，状态：`allocated/free/probing/busy/failed/unknown` |
| **GPU 故障告警登记** | `POST /alerts` 填 `alert_no`（告警号）+ `card_id`（卡号），在单个 SQLite 事务内冻结该卡**当时的活跃分配名单**，逐条列出 `pod_uid` 与 `partition_id`（MIG 分区号）及分区引用 |
| **整份名单同一已提交状态** | 登记在 `asyncio` 单锁内执行，事务以 `BEGIN IMMEDIATE` 取写锁后再读活跃分配；与分配 / 释放 / 重置严格串行，名单不会拼到两个时刻的状态 |
| **按号回查标结局** | `GET /alerts/{alert_no}`：每条冻结原分配按其冻结的台账行 id（`allocation_id`）标注 `status=active|ended`、`ended_at`、`end_reason`；仍占原分区的条目 `still_occupying=true` |
| **重派算新分配** | 同一 Pod 释放后重新领到同一分区会产生新的 `allocations` 行：旧告警条目永远 `ended`，回查以 `same_pod_reassigned=true` + `current_allocation` 标出这条新分配，不会把旧名单盖成活跃 |
| **重置 / 重启后仍可查** | 告警头、快照、条目独立成表，不被 `POST /admin/reset` 清空；与分配记录同在 SQLite 卷，容器重启 / 重建后按号回查仍在 |
| **原号同卡重报沿用原名单** | 同一 `alert_no` + 同一 `card_id` 重复登记幂等返回首次名单（`replayed=true`、同一 `snapshot_id`），不新增快照 |
| **同号换卡拒绝** | 同一告警号改挂另一张卡返回 `409`，原登记与名单不变 |
| **连报告警名单只存一份** | 不同告警号在卡归属（活跃分配台账行 id 集合）没变时，复用同一 `alert_snapshots`（`fingerprint` 去重，`snapshot_reused=true`），只新增 `gpu_alerts` 告警记录 |
| **写入失败不留半张单** | 告警头 + 快照 + 条目在同一事务提交，任一步失败 `ROLLBACK`，无残留（有故障注入测试覆盖） |
| **回查不扫描告警之后的历史** | 名单只来自冻结的 `alert_snapshot_items`；现状标注只按 `allocation_id` 与 `(card,partition)` 做点查，绝不把告警之后的新分配并入名单 |
| Docker Compose 启动 + /docs 演示 | 见下文 |

### 状态机

```
                probe 受理
 unknown ───────────────────────► probing
   ▲  ▲                            │
   │  │              no_process    ▼
   │  └────────────────────────  free ──分配成功──► allocated
   │ 释放/重启                   ▲  │                  │
   │                    has_process  fail              │ 释放
   └────────────────────────── busy  failed ◄──────────┘
```

- 只有 `free` 且无分配的分区可以派出。
- 释放分区后空闲结论作废（回到 `unknown`），需重新探测；同时代号前进，使释放在途的旧探测自动失效。

## 二、启动方式

### 方式 A：Docker Compose（推荐）

```bash
docker compose up --build
# 打开交互式文档
open http://localhost:8000/docs      # macOS
# 浏览器访问 http://localhost:8000/docs
```

SQLite 数据库保存在命名卷 `mig-data`（容器内 `/data/mig_scheduler.db`），
`docker compose restart` 或容器重建（卷保留）后分配记录与**故障告警名单**都不丢。
卡数 / 分区数通过环境变量调整：`MIG_CARDS`、`MIG_PARTITIONS_PER_CARD`（见 `docker-compose.yml`）。

### 方式 B：本地直接运行

```bash
pip install -r requirements.txt
export MIG_DB_PATH=./mig_scheduler.db
uvicorn app.main:app --reload --port 8000
```

## 三、/docs 演示剧本

打开 `http://localhost:8000/docs`，按顺序执行：

1. **查初始状态**：`GET /partitions`，6 个分区全是 `unknown`。
2. **未确认就申请 → 拒绝**：`POST /allocations`
   `{"pod_uid":"pod-1","card_id":0,"partition_id":0}` → `granted=false, reason=partition_unknown`。
3. **卡 0 探测到进程**：`POST /cards/0/probe`，body `{"mode":"has_process"}`
   → 卡 0 全部 `busy`；此时申请卡 0 任意分区 → `partition_busy`。
4. **卡 1 指定分区确认空闲并接单（跨卡）**：
   `POST /cards/1/partitions/1/probe`，body `{"mode":"no_process"}`；
   再 `POST /allocations`，body `{"pod_uid":"pod-2","card_id":1,"partition_id":1}`
   → `granted=true`，返回 `partition_id=1`、`partition_ref=gpu1-mig1`。
5. **模拟迟到探测**：
   - `POST /cards/0/partitions/2/probe`，body `{"mode":"fail","delay_seconds":2}`
   - 立刻重新核对：同接口 body `{"mode":"no_process"}` → 分区变 `free`
   - 等 2 秒后 `GET /partitions`：该分区仍是 `free`，迟到的 fail 被丢弃；
     `GET /events` 可见 `probe_stale` 事件。
6. **释放**：`DELETE /allocations/pod-2` → 分区回到 `unknown`，需重新探测。
7. **重启演练**：`docker compose restart`，再 `GET /partitions`
   → 已分配分区仍是 `allocated` 且 `allocated_to` 不变；其它分区回到 `unknown`。
8. **重置环境**：`POST /admin/reset` 清空分配历史、取消在途探测。

### 故障告警名单剧本（新增）

接上面第 4 步的状态（卡 1 的 `gpu1-mig1` 已分给 `pod-2`），或按下面最小流程布置：

1. **布置在跑的训练 Pod**（若已重置）：
   ```bash
   curl -X POST localhost:8000/cards/0/partitions/0/probe -H 'Content-Type: application/json' \
     -d '{"mode":"no_process"}'
   curl -X POST localhost:8000/allocations -H 'Content-Type: application/json' \
     -d '{"pod_uid":"train-pod-a","card_id":0,"partition_id":0}'
   curl -X POST localhost:8000/cards/0/partitions/1/probe -H 'Content-Type: application/json' \
     -d '{"mode":"no_process"}'
   curl -X POST localhost:8000/allocations -H 'Content-Type: application/json' \
     -d '{"pod_uid":"train-pod-b","card_id":0,"partition_id":1}'
   ```
2. **登记告警**（告警号 + 卡号）：
   ```bash
   curl -X POST localhost:8000/alerts -H 'Content-Type: application/json' \
     -d '{"alert_no":"ALM-20261204-001","card_id":0}'
   ```
   返回 `roster` 两条：`train-pod-a@gpu0-mig0`、`train-pod-b@gpu0-mig1`，
   每条带冻结的 `allocation_id`，`status="active"`。
3. **按号回查**：`GET /alerts/ALM-20261204-001`。
4. **原号同卡重报**：再发一次同样的 POST → `replayed=true`、`snapshot_id` 不变，名单仍是首次那份。
5. **同号换卡**：`POST /alerts` 改 `"card_id":1` → `409`。
6. **连报共享名单**：换新告警号 `ALM-20261204-002` 同卡登记 → `snapshot_reused=true`，
   `GET /alerts` 有两条告警记录，但 `snapshot_id` 相同（名单只存一份）。
7. **重派后回查**：`DELETE /allocations/train-pod-a` → 重新探测 mig0（`no_process`）
   → 同一 Pod 再申请 `{"pod_uid":"train-pod-a","card_id":0,"partition_id":0}`；
   再 `GET /alerts/ALM-20261204-001`：mig0 旧条目 `status="ended"`、
   `same_pod_reassigned=true`，`current_allocation` 是新的 allocation 行；mig1 仍 `active`。
8. **重置后回查**：`POST /admin/reset` 后再 `GET /alerts/ALM-20261204-001` → 仍 200，
   名单两条原样保留，原分配全部 `ended`（`end_reason=ledger_cleared`）。
9. **重启后回查**：`docker compose restart`（或重启进程，沿用 `mig-data` 卷）
   → `GET /alerts/ALM-20261204-001` 仍可查；若重置前有未释放分配，条目会恢复为 `active`。

一键端到端：`bash scripts/smoke.sh`（第 9 组检查覆盖上述告警流程，共 46 项断言）。

## 四、接口一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/partitions` | 各分区可分配状态 |
| POST | `/cards/{card_id}/probe` | 整卡 / 指定分区探测（202，延迟回报） |
| POST | `/cards/{card_id}/partitions/{partition_id}/probe` | 单分区探测 |
| POST | `/allocations` | 按 Pod UID + 卡号 + 分区号申请 |
| DELETE | `/allocations/{pod_uid}` | 按 Pod UID 释放 |
| GET | `/allocations?active_only=true` | 分配记录（true 仅活跃，false 含历史） |
| GET | `/allocations/{pod_uid}` | 查询某 Pod 的活跃分配 |
| POST | `/alerts` | **登记故障告警**：body `{"alert_no":"ALM-…","card_id":0}`，事务冻结该卡活跃分配名单 |
| GET | `/alerts` | 列出全部告警及其回查视图 |
| GET | `/alerts/{alert_no}` | **按告警号回查**：冻结名单 + 每条原分配 `active/ended` 标注与重派标记 |
| POST | `/cards/{card_id}/alerts` | 告警登记的卡号路径兼容入口（卡号取自路径） |
| GET/POST | `/gpu-alerts`、`GET /gpu-alerts/{alert_no}` | `/alerts` 的资源命名兼容别名 |
| GET | `/events?limit=100` | 事件流（受理/结论/丢弃/分配/释放/告警登记与重报） |
| POST | `/admin/reset` | 重置演练环境（清空分配历史、取消在途探测；**告警与名单保留**） |
| GET | `/healthz` | 健康检查 |

告警登记响应关键字段：

- `snapshot_id`：冻结名单快照 id；同归属连报 / 原号重报时相同。
- `created` / `replayed` / `snapshot_reused`：本次 POST 是新建告警、原号幂等重报、还是复用了同归属快照。
- `roster[]`（亦以 `items` / `allocations` 别名返回）：`pod_uid`、`card_id`、`partition_id`（MIG 分区号）、
  `partition_ref`、`allocation_id`（冻结的台账行身份）、`allocated_at`、
  `status`（`active`/`ended`）、`ended_at`、`end_reason`（`released`/`ledger_cleared`）、
  `still_occupying`、`same_pod_reassigned`、`current_allocation`。
- `roster_count` / `active_count` / `ended_count`：名单条数与结局汇总。
- 请求体告警号字段同时接受 `alert_no`（标准）与 `alert_id` / `alert_number` / `alarm_no` / `alarm_id` 别名；
  响应同时回 `alert_no` 与 `alert_id`。

拒绝原因码（分配）：`card_not_found` / `partition_not_found` / `partition_allocated` /
`partition_busy` / `partition_probing` / `partition_failed` /
`partition_unknown` / `pod_already_allocated`。

告警接口状态码：卡号不存在 `404`；告警号缺失 / 卡号缺失 `422`；
同一告警号换卡 `409`；回查未知告警号 `404`。

## 五、测试

```bash
pip install -r requirements-dev.txt
python -m pytest                      # 32 个用例（原调度/API 19 + 告警 13）
bash scripts/smoke.sh                 # 端到端冒烟 46 项检查（需先在 :8000 启动服务）
```

测试覆盖：五类拒绝原因、跨卡独立接单、重新核对、代号守卫两条丢弃分支、
释放失效、SQLite 重启恢复（调度器层 + HTTP 层各一组）、重置；
告警侧覆盖冻结名单内容与卡号范围、回查不扫后序历史、同 Pod 重领原分区算新分配、
原号同卡幂等重报、同号换卡 409、同归属连报共享快照（直接核对 SQLite 表行数）、
重置后回查、进程重启后回查与活跃恢复、参数/别名路由、注入写入失败验证事务回滚
不留半张单、登记与分配/释放并发交错一致性。

## 六、设计要点

- **持久化边界**：只把分配记录写 SQLite；探测结论是设备侧瞬态，重启后必须重新确认，
  与真实设备插件行为一致。
- **唯一约束兜底**：`allocations` 表上两个部分唯一索引
  （活跃分区唯一、活跃 Pod 唯一），并发下数据库层保证不重复派出。
- **单锁串行化**：所有状态变更在一把 `asyncio.Lock` 内完成，探测回调与分配请求无竞态；
  告警登记同样在锁内完成“读活跃名单 + 写告警/快照”。
- **generation 代号**：每次探测/释放代号 +1，迟到回报落地前校验代号与分配状态。
- **告警名单是不可变快照**：`gpu_alerts`（告警记录，`alert_no` 唯一）、
  `alert_snapshots`（名单快照，`fingerprint` 唯一）、`alert_snapshot_items`
  （冻结条目，含当时的 `allocations.id` 与 Pod/分区/时间）三张表。
  - 登记事务用 `BEGIN IMMEDIATE`：先取写锁、再读该卡活跃分配，整份名单来自同一已提交状态；
    告警头 + 快照 + 条目同事务提交，失败回滚。
  - 指纹 = 卡号 + 该卡活跃分配台账行 id 有序集合：释放、重派（同 Pod 同分区也产生新行）
    都会改变归属身份；归属没变的连报告警命中同一快照，名单只存一份。
  - 回查以冻结的 `allocation_id` 点查台账判定原分配结局：行在且未释放 = `active`；
    有 `released_at` = `ended(released)`；行被重置删除 = `ended(ledger_cleared)`。
    分区当前归属用 `(card_id, partition_id)` 部分唯一索引点查，仅用于标注重派，
    绝不把告警之后的调度结果并入冻结名单。
  - 告警三表不被 `/admin/reset` 清空，与分配台账共用同一 SQLite 文件与 Compose 命名卷，
    因此重置与容器重启后按号回查均可用。
