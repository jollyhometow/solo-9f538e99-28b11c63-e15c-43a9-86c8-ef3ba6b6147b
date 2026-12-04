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
`docker compose restart` 或容器重建（卷保留）后分配记录不丢。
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
| GET | `/events?limit=100` | 事件流（受理/结论/丢弃/分配/释放） |
| POST | `/admin/reset` | 重置演练环境 |
| GET | `/healthz` | 健康检查 |

拒绝原因码：`card_not_found` / `partition_not_found` / `partition_allocated` /
`partition_busy` / `partition_probing` / `partition_failed` /
`partition_unknown` / `pod_already_allocated`。

## 五、测试

```bash
pip install -r requirements-dev.txt
python -m pytest                      # 19 个用例
bash scripts/smoke.sh                 # 端到端冒烟（需先在 :8000 启动服务）
```

测试覆盖：五类拒绝原因、跨卡独立接单、重新核对、代号守卫两条丢弃分支、
释放失效、SQLite 重启恢复（调度器层 + HTTP 层各一组）、重置。

## 六、设计要点

- **持久化边界**：只把分配记录写 SQLite；探测结论是设备侧瞬态，重启后必须重新确认，
  与真实设备插件行为一致。
- **唯一约束兜底**：`allocations` 表上两个部分唯一索引
  （活跃分区唯一、活跃 Pod 唯一），并发下数据库层保证不重复派出。
- **单锁串行化**：所有状态变更在一把 `asyncio.Lock` 内完成，探测回调与分配请求无竞态。
- **generation 代号**：每次探测/释放代号 +1，迟到回报落地前校验代号与分配状态。
