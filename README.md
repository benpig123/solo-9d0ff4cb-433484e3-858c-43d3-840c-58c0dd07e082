# 巡检日志 · 旧月分区维护页（双 Gunicorn Worker）

Flask + PostgreSQL 16 的维护页：旧月（已封账）分区从在线分区表摘出，
数据留在原库，可按月查阅；当前月继续可查可写。

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

首次启动自动建表并灌入内置的新旧两个月数据（旧月 6 条、当前月 6 条；
月份以 `current_date` 所在月为“当前月”，上一个月为“旧月”）。
`web` 服务以 **两个 Gunicorn worker 进程** 运行（Dockerfile 中
`--workers 2`，可用环境变量 `GUNICORN_WORKERS` 调整）。

## 页面能力（原维护页，操作路径不变）

- 开启 / 结束一笔在线表的长读事务（`SELECT count(*) FROM patrol_log` 后不提交）。
- 发起摘除：`ALTER TABLE patrol_log DETACH PARTITION <旧月分区> CONCURRENTLY`。
- 断开摘除会话：`pg_terminate_backend` 结束当前 `ALTER TABLE` 会话。
- 重试摘除：被中断的分区处于待摘除状态时改用 `... FINALIZE`；普通重试仍用 `CONCURRENTLY`。
- 旧月查阅：`/archive?month=YYYY-MM` 直接从分区表读取，摘除等待 / 中断 / 完成后均可查。
- 完成判定：以 `pg_inherits` 为准（分区存在、已不挂接、行数等于期望），不依赖线程或进程内存。
- 页面新增“实际数据库会话”表，列出 `patrol_reader` 与 `patrol_detach_worker`
  两类真实后端（PID、状态、等待事件、阻塞链、语句），并显示本次请求由哪个
  Gunicorn worker PID 处理、长读/摘除分别由哪个 worker 持有句柄。

## 双 Worker 跨进程设计

两个 worker 是两个独立 OS 进程，进程内只保留“本进程恰好托管”的连接句柄
（长读 psycopg 连接、摘除后台线程所用连接），**所有唯一在途状态都放在
PostgreSQL 一侧**，因此任意 worker 都能查看会话、开启/结束长读、发起/断开摘除：

1. **真实会话即状态**：长读是 `application_name='patrol_reader'` 的后端
   （`idle in transaction` 持锁）；摘除去是 `application_name='patrol_detach_worker'`
   的后端。`/api/status` 每次都从 `pg_stat_activity` 取实际会话，
   并从 `pg_inherits` + 分区行数推导摘除状态。
2. **跨进程互斥**：`maintenance_state` 单例租约表（reader/detach 各一行，
   记录 phase、后端 PID、所属 Gunicorn worker PID/token/时间/消息）+ 两级咨询锁：
   - 发起请求先在短事务内取 `pg_advisory_xact_lock(claim key)`，把
     “检查实际状态 → 登记租约”做成跨进程临界区；
   - 真正的长读/摘除后端会话自身持有 `pg_try_advisory_lock(run key)`，
     锁的生命周期等于后端会话；worker 被 SIGKILL 时连接关闭、会话结束，锁自动释放。
   两个进程同时发起时，长读与摘除都各只有一笔成功，其余收到 409/页面错误提示。
3. **任一进程结束操作**：结束长读 / 断开摘除都是用控制连接对 `pg_stat_activity`
   中查到的 PID 执行 `pg_terminate_backend`，与请求落到哪个 worker 无关；
   持有句柄的 worker 下次读状态时会惰性回收失效连接。
4. **崩溃恢复与状态对账**：每次 `/api/status` 和每个动作前调用
   `db.reconcile_state()`：若租约标记 running/active 但对应后端已消失，
   就按目录实际状态把租约修复为 `interrupted`（pending）/ `succeeded`（已摘除）/
   `idle`（长读消失、锁已释放）。一个 worker 意外退出后，另一个 worker
   照常登记当月日志；页面按数据库实际值显示 **摘除等待中 / 可重试 / 已完成**。
5. **待摘除 + 长读未结束的重试规则**：`/detach/retry` 以数据库中的
   `patrol_reader` 会话为准判断长读是否在途。旧月 `inhdetachpending=true`
   且长读仍在时，**无论请求落到哪个 worker**，都返回“请先结束长读事务”的提示，
   不尝试会阻塞旧月直查的 `FINALIZE`。

> 备注：若摘除后端正处于锁等待、而托管它的 worker 被 SIGKILL，该后端可能因
> 阻塞在锁等待中而暂未察觉客户端断开，仍会出现在 `pg_stat_activity`（页面如实
> 显示“摘除等待中”）。此时在页面点“断开摘除会话”即可由存活 worker 终止它，
> 分区转为待摘除、页面变为“可重试”；或者结束长读后，在途的 CONCURRENTLY
> 摘除也可能自行完成。两种路径都在自测中验证过。

## 设计要点（PostgreSQL 行为）

- `DETACH ... CONCURRENTLY` 会短暂持有 `ShareUpdateExclusiveLock` 并在等待读事务时
  立刻置 `inhdetachpending = true`：在线表不再扫描旧月，但旧月分区本身仍可直查。
- 当前月的查询与写入只涉及当前月分区，不会被长读或挂起摘除阻塞。
- 摘除被中断后会留下 `inhdetachpending = true` 的分区；再执行 `CONCURRENTLY`
  会报 “already pending detach”，必须 `FINALIZE`。`FINALIZE` 需要旧月分区的
  `AccessExclusiveLock`，若长读仍持有该分区锁，直查旧月会被阻塞，页面因此要求先结束长读再重试。
- 旧月写入由 `BEFORE INSERT/UPDATE` 触发器拒绝（非当前月 `log_month` 报错），体现“已封账”。

## 接口

页面表单（与原维护页一致，POST 后 302 回首页并带 flash 提示）：

| 路径 | 说明 |
| --- | --- |
| `GET /` | 维护页（双 worker 状态、会话表、操作表单） |
| `POST /reader/start` / `POST /reader/end` | 开启 / 结束长读 |
| `POST /detach/start` | 发起 CONCURRENTLY 摘除 |
| `POST /detach/disconnect` | 断开摘除会话 |
| `POST /detach/retry` | 重试（pending 且无长读时 FINALIZE，否则 CONCURRENTLY；pending+长读拒绝） |
| `POST /log/insert` | 写一条当前月巡检记录（表单） |
| `GET /archive?month=YYYY-MM` | 按月原记录页 |

JSON 接口：

| 路径 | 说明 |
| --- | --- |
| `GET /api/status` | 月份状态、reader/detach 租约、实际会话、`detach_state`（waiting/retryable/completed/…）、本次处理的 worker PID |
| `GET /api/archive?month=YYYY-MM` | 按月原记录 JSON |
| `GET /api/current` | 当前月记录 JSON |
| `POST /api/reader/start`、`/api/reader/end` | 长读动作（JSON，冲突返回 409 `{ok:false,error,worker_pid}`） |
| `POST /api/detach/start`、`/api/detach/disconnect`、`/api/detach/retry` | 摘除动作 JSON |
| `POST /api/log/insert` | 当前月写入 JSON（`{duty,shift,note}`） |

## 自测

在装有 Docker 的机器上：

```bash
docker compose up --build -d
# 原页面表单全流程（长读→等待→断开→拒绝重试→结束长读→FINALIZE→完成）
BASE_URL=http://127.0.0.1:8000 python3 tests/e2e_scenarios.py
# 双 worker 跨进程：worker 分布、并发发起各只一笔、跨 worker 拒绝提示与恢复
BASE_URL=http://127.0.0.1:8000 python3 tests/cross_process_scenarios.py
# 进程退出恢复混沌：SIGKILL worker、存活进程写入、孤儿会话断开、对账、FINALIZE
tests/worker_recovery_check.sh
```

本沙箱无 Docker 命令，交付前在沙箱内用 **rootless PostgreSQL 16.2 + 与
Dockerfile 完全相同的 `gunicorn --workers 2` 启动方式**完成了等价实测
（真实 PostgreSQL、真实两个 worker 进程、真实 SIGKILL），结果与复现方法见
[`tests/RESULTS.md`](tests/RESULTS.md)。
