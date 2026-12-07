# 双 Worker 改造 · 实现与实测记录

任务：巡检维护页从“单进程持有长读连接与摘除任务”改为 **两个 Gunicorn worker**，
任一进程都能查看实际会话、开启/结束长读、发起/断开摘除；并发发起时长读与摘除
各只能有一笔在途；旧月待摘除且长读未结束时，任一进程收到重试都提示先结束长读；
worker 意外退出后另一个仍能登记当月日志，页面按数据库实际状态显示
**摘除等待中 / 已完成 / 可重试**；用 Docker Compose 启动、从原维护页操作。

日期：2026-12-07（数据库 `current_date=2026-12-07`，故当前月 `2026-12`、旧月 `2026-11`，
与原 `tests/e2e_scenarios.py` 硬编码的 `2026-11` 一致）。

---

## 1. 改动清单

| 文件 | 改动 |
| --- | --- |
| `app/db.py` | 新增 `maintenance_state` 单例租约表（reader/detach 各一行）；新增咨询锁键、`db.session()` 连接上下文、`claim_lock()`、`live_backend_pids()`、`activity_sessions()`、`get_state/update_state()`、`reconcile_state()`（按 `pg_stat_activity`+`pg_inherits` 对账陈旧租约）；`initialize()` 幂等建表并播种租约行。原有分区/播种/触发器/目录判定逻辑不变。 |
| `app/app.py` | 重写为“服务层 + 原表单路由 + JSON API”。进程内只保留本 worker 托管的 reader 连接句柄与 detach 线程句柄（`LOCAL_READER/LOCAL_DETACH`），不再作为跨进程状态源；新增 `svc_reader_start/end`、`svc_detach_start/disconnect/retry`、`svc_log_insert`，全部以数据库会话/租约/咨询锁做跨进程互斥；`_status_payload()` 输出 DB 真值与 `detach_state ∈ waiting/retryable/completed/error/not_started`，并带本次请求的 `worker_pid`；新增 `/api/*` 动作接口（冲突 409 JSON），原表单路径与 flash 文案保留。 |
| `app/templates/index.html` | 保留原布局与全部表单/按钮；长读卡显示 DB PID/归属 worker/时长；摘除卡徽章改为三态（摘除等待中/可重试·待摘除/已完成）并显示最近一次会话的 phase、后端 PID、发起 worker；新增“实际数据库会话”表（reader+detach 两类真实后端、等待事件、阻塞链、语句）与“本次请求由 worker PID 处理”的多进程信息行。 |
| `Dockerfile` | CMD 由 `--workers 1 --threads 8` 改为 **`--workers 2`**（sync），加 `GUNICORN_WORKERS=2`、访问/错误日志到 stdout/stderr。 |
| `docker-compose.yml` | web 环境显式 `GUNICORN_WORKERS:"2"`；新增 web 健康检查（stdolib urllib 打 `/api/status`）。db 配置与卷不变。 |
| `tests/cross_process_scenarios.py` | 新增（stdlib，可对任意 `BASE_URL` 跑）：双 worker 服务分布、6 轮长读起止、4 路并发冷启动长读只胜 1 笔、4 路并发摘除只胜 1 笔、等待/查阅/断开、pending+长读时 3 次 JSON 重试与原 HTML 表单 flash 均含“先结束长读”、结束长读后 FINALIZE 到完成、当前月写入计数。 |
| `tests/worker_recovery_check.sh` | 新增（可执行）：在 Docker Compose 上跑上述套件，再用容器内外部 `patrol_reader` 阻塞者 + `docker compose exec` 对 worker 发 SIGKILL，验证存活进程服务/写入、孤儿会话如实显示等待中、跨 worker 断开、租约对账为可重试、拒绝重试、结束阻塞后 FINALIZE 完成。 |
| `README.md` | 更新为双 worker 架构、跨进程协调说明、完整接口表与自测命令。 |
| `tests/RESULTS.md` | 本文件。 |

`app/templates/archive.html`、`app/requirements.txt`、`tests/e2e_scenarios.py`
未改（原页面查阅与原表单全流程脚本保持可用）。

## 2. 实现要点（如何满足每条要求）

- **两个进程、任一进程可操作**：Gunicorn `--workers 2`（实测启动日志
  `Booting worker with pid: 1347 / 1348`）。所有动作只依赖数据库：
  长读后端以 `application_name='patrol_reader'` 标记，摘除后端以
  `application_name='patrol_detach_worker'` 标记；结束/断开一律
  `pg_terminate_backend(pid)`，PID 来自 `pg_stat_activity`，与请求落在哪个 worker 无关。
- **并发各只一笔**：每层都有数据库保证——
  1. 发起临界区先取事务级 `pg_advisory_xact_lock(claim key)`，串行化
     “读目录/会话 → 检查 → 写租约”；
  2. 真正的长读/摘除后端会话再持有会话级 `pg_try_advisory_lock(run key)`，
     锁寿命等于后端会话，worker 被 kill 后自动释放；
  3. `maintenance_state` 单例行 + `token` 登记当前归属。
  实测 4 路同时发起长读：仅 1 个 200，其余 3 个 409 且报错都指向同一个胜出 PID；
  4 路同时发起摘除：仅 1 个 200（PID 1432），其余被拒，`pg_stat_activity` 始终只有 1 个摘除会话。
- **待摘除+长读未结束的重试提示**：`svc_detach_retry()` 先查
  `patrol_reader` 存活会话；`old.pending_detach=true` 且有 reader 时直接返回
  含“**先结束长读**”的错误（JSON 409 / 表单 flash），不启动 FINALIZE。
  该判定完全在 DB 侧，所以请求落到任一 worker 都一致（实测由不同 worker 重复返回同一提示）。
- **worker 退出恢复**：`reconcile_state()` 在每次状态读取/动作前把
  `maintenance_state` 与 `pg_stat_activity`、`pg_inherits` 对齐：
  后端消失且分区 pending → `interrupted`（页面“可重试”）；目录已 detached 且行数相符 → `succeeded`（“已完成”）；
  reader 后端消失 → `idle` 并说明锁已释放。Gunicorn master 会自动补一个 worker
  （实测 kill 后 worker 集合由 `[1198,1199]` 变为 `[1198,1216]`，再 kill `[1198]`
  后变为 `[1216,1255]`，始终恢复 2 个）。
- **页面三态**：`detach_state` 由真值推导——有摘除会话/lease running → `waiting`
  （摘除等待中）；completed 判定 → `completed`（已完成）；pending 且无在途会话 →
  `retryable`（可重试）。模板徽章与首页 grep 断言在测试中逐态命中。

## 3. 验证环境（本沙箱无 Docker）

- 沙箱内 `docker`/`docker compose` 不存在、无 daemon、无 root、user namespace 被禁
  （`unshare -Urm` → Operation not permitted），因此 **Docker Compose 未在本沙箱实际执行**
  （与基线 `tests/RESULTS.md` 记录的限制相同）。
- 为做真实自测，在 `/tmp/patrol-selftest` 下搭建了等价环境（产物不进入交付仓库）：
  - 从 PyPI 取 `pgserver 0.1.4` 的 cp311 manylinux wheel，解出**真实 PostgreSQL 16.2**
    二进制，以非 root（uid 1001，经一个仅用于测试的 `getpwuid` LD_PRELOAD 垫片
    解决 `/etc/passwd` 无 1001 条目）`initdb` 并监听 `127.0.0.1:55432`，建库 `patrol`；
  - 从 PyPI wheel 解出与 `app/requirements.txt` 同版本的
    Flask 3.1.3 / gunicorn 23.0.0 / psycopg[binary] 3.3.9 到 `PYTHONPATH`；
  - 用与 Dockerfile **完全一致的 gunicorn 参数**启动：
    `gunicorn --chdir /workspace/app --bind 127.0.0.1:8000 --workers 2
     --timeout 60 --graceful-timeout 20 --access-logfile - --error-logfile - app:app`，
    环境 `DATABASE_URL=postgresql://patrol:patrol_pw@127.0.0.1:55432/patrol`、
    `SECRET_KEY` 固定（与 compose 一样所有 worker 共享签名密钥，flash 跨 worker 可读）。
- 静态核对：`python3 -m py_compile` 四个 Python 文件通过；`bash -n
  tests/worker_recovery_check.sh` 通过；PyYAML 解析 `docker-compose.yml` 通过
  （services=db/web，`GUNICORN_WORKERS=2`，两个 healthcheck 正确）。

## 4. 实测结果

所有日志保存在自测机 `/tmp/patrol-selftest/logs/`（`e2e-final.log`、
`cross-final.log`、`chaos-run2.log`、`stale-run3.log` 等）。

### 4.1 原页面表单全流程 `tests/e2e_scenarios.py`（最终代码，退出码 0）

| 步骤 | 实测 |
| --- | --- |
| 初始 | old=online 6 行、current=online 6 行、completed=false；`/archive?month=2026-11` 200 且含“甲班” |
| 开启长读 | `reader=True`，PG 后端 PID 1288，`idle in transaction` |
| 长读中写入当前月 | `/log/insert` 200，current 6→7 |
| 发起 CONCURRENTLY 摘除 | 2s 后 old=`pending`、`inhdetachpending=True`；摘除会话 PID 1296 `active / wait_event=virtualxid`（等待长读） |
| 等待中查阅旧月 | `/archive` 200 含甲班；`/api/archive` count=6、state=pending、source=`detached-partition` |
| 等待中写入当前月 | 200，current 7→8 |
| 断开摘除 | 会话消失；租约/最近错误 `AdminShutdown: terminating connection due to administrator command`；目录仍 pending |
| 长读未结束重试 | 被拒，completed 仍 false（页面 flash 为“先结束长读”规则） |
| 结束长读后重试 | 自动 FINALIZE，约 1–3s 完成：old=`detached`、6 行、completed=true；archive 6 行 detached；首页含“已完成”；current=8 |

### 4.2 双 Worker 跨进程/并发套件 `tests/cross_process_scenarios.py`（最终一次：**37 passed, 0 failed, 1 soft warning**，退出码 0）

- 并行 10 次 `/api/status` 观察到两个服务 worker PID `[1347, 1348]`。
- 6 轮顺序长读 start/end 全部成功（顺序短连接在 gunicorn sync 共享 accept 下
  短时集中到同一 worker，故“轮次内跨 worker”为软警告；这是路由分布现象，不影响正确性——
  下面的并发与真实流程给出了跨 worker 实证）。
- **并发冷启动长读（4 路 barrier 同时 POST）**：
  ```
  client=0 http=409 worker=1347 err=已有一笔长读事务正在进行（后端 PID 1420）…
  client=1 http=409 worker=1348 err=… PID 1420
  client=2 http=409 worker=1347 err=… PID 1420
  client=3 http=200 worker=1348 pid=1420
  ```
  恰好 1 笔在途，两个 worker 都参与了裁决。
- 长读期间写入成功，current 6→7。
- **并发发起摘除（4 路）**：仅 client=1（worker 1348，PID 1432）200；
  其余 3 路 409（其中两路在临界区里已看到 `pending_detach=true`，提示走“重试摘除”）；
  `detach_sessions=[(1432,'active','virtualxid')]`，`detach_state=waiting`，首页含“摘除等待中”；
  旧月直查 6 行 pending。
- **跨 worker 断开（最终日志中的直接证据）**：摘除由 worker 1348 发起（PID 1432），
  `POST /api/detach/disconnect` 由 **worker 1347** 处理并返回
  `{'pids':[1432],'terminated':[1432],'worker_pid':1347}`；随后状态
  pending + `detach_state=retryable`，首页含“可重试”。
- 长读仍在时连续 3 次 `POST /api/detach/retry`：均 409 且错误含“先结束长读”
  （本次由 worker 1347 重复裁决，reader PID 1420）；
  原 HTML 表单 `POST /detach/retry` → 302 → 带会话 GET `/`，页面 flash 命中“先结束长读”；
  拒绝后 reader 仍 active、old 仍 pending、无摘除会话。
- **跨 worker 结束长读**：reader 1420 由 worker 1348 托管，`POST /api/reader/end`
  由 **worker 1347** 处理：`{'pid':1420,'terminated':True,'worker_pid':1347}`。
- 随后 `POST /api/detach/retry`（worker 1347）→ `mode=finalize`（PID 1452）→
  轮询到 `completed=true`：old=`detached`、6 行；`/api/archive` 6 行
  `detached/detached-partition`；首页含“已完成”；完成后再写入一条，current 终值 8。

### 4.3 Worker 退出恢复混沌 `chaos_check.py`（本地等价脚本，**21 passed / 0 failed**）

- CH1：全新库启动 reader（PG 1210，worker 1199）与 detach（PG 1213，同 worker 1199，
  等待 reader virtualxid）→ `SIGKILL worker 1199`。
  - 0.0s 后 `/api/status` 即由**存活 worker 1198** 应答（`worker_pid=1198≠1199`）；
  - 存活进程 `POST /api/log/insert` 成功，current 6→7；
  - 被杀 worker 同时托管 reader 与 detach：reader 后端随连接关闭回滚释放锁，
    在途 CONCURRENTLY 的等待解除并在服务端提交完成 → 状态收敛到
    `detach_state=completed`、old=detached 6 行、首页“已完成”、archive 6 行；
  - Gunicorn 补 worker：`[1198,1199] → [1198,1216]`，恰有 1 个原始 worker 存活，被杀 PID 消失。
- CH2：再开 reader（PG 1228，worker 1198），两个线程 barrier 并发 `reader/end`：
  worker 1198 的请求终止成功（`terminated=True`），刚复活的 worker 1216 的并发请求
  收到 409“当前没有进行中的长读事务”——重复结束被安全去重；两个 worker 都处理了请求，reader 最终不活跃。
- CH3：8 并发状态探测得到 worker `[1198,1216]`，`SIGKILL 空闲 worker 1198`：
  状态由 worker 1216 继续服务、日志写入成功；worker 集合恢复为 `[1216,1255]`。

### 4.4 确定性“孤儿会话 + 对账 + 跨进程恢复” `chaos_stale_lease.py`（**20 passed / 0 failed**）

为消除 CH1 中“同 worker 同时托管两者”的竞态，用独立进程跑一个
`application_name='patrol_reader'` 的外部长读阻塞者（OS PID 1149 / PG PID 1150，
持 `SELECT count(*) FROM patrol_log` 不提交），它不属于任何 Gunicorn worker：

1. 状态接口把外部阻塞者识别为唯一 reader（`owner_worker=null`）。
2. API 发起摘除：worker 1131 托管，摘除 PG PID 1155，
   `pg_stat_activity` 显示 `active / Lock / virtualxid / blocked_by=[1150]`，语句为
   `ALTER TABLE patrol_log DETACH PARTITION "patrol_log_2026_11" CONCURRENTLY`。
3. `SIGKILL 托管 detach 的 worker 1131`：存活 worker 1132 立即应答；
   锁等待中的孤儿后端 1155 因阻塞期间不感知客户端断开而**仍在** `pg_stat_activity`，
   页面如实保持 `detach_state=waiting / phase=running`，HTML 含“摘除等待中”。
   （这正对应任务要求的“按数据库实际状态显示”——不把进程死亡误报为已中断。）
4. 由存活 worker 1132 调 `/api/detach/disconnect` 终止孤儿 1155
   （`terminated:[1155]`，handler=1132≠1131）；CONCURRENTLY 被中断留下 pending；
   `reconcile_state()` 把被杀 worker 未及更新的 `running` 租约修复为
   `phase=interrupted`，`detach_state=retryable`，HTML 含“可重试”，
   租约消息为“摘除会话中断，旧月分区处于待摘除状态；可在结束长读之后重试 FINALIZE。”
5. 存活 worker 1132 写入当月日志成功（6→7）。
6. 阻塞者 reader 仍在时 `POST /api/detach/retry`（worker 1132）被拒，
   错误点名 reader PID 1150 并含“先结束长读”；分区仍 pending、无新会话。
7. 杀掉外部阻塞者 → reader 会话消失 → `POST /api/detach/retry` 走 FINALIZE
   （新摘除 PID 1170，worker 1132）→ `completed=true`、old=detached 6 行、
   `/api/archive` 6 行 detached、首页“已完成”。

> 测试过程中发现并确认的真实行为：worker 被 SIGKILL 后，**处于锁等待的摘除后端
> 可能成为孤儿继续存在**；系统通过“pg_stat_activity 真实会话 + 任意 worker 的
> 断开动作 + 租约对账”保证最终一致。`tests/worker_recovery_check.sh` 把这套流程
> 移植到了 Docker Compose（在 `web` 容器内用 `docker compose exec -d` 放阻塞者、
> 用 `docker compose exec web python -c os.kill(...)` 杀容器内 worker）。

## 5. 交付前核对

- 改动后四个 Python 文件均通过编译；Flask 路由/模板在真实 gunicorn 下渲染 200
  （首页、`/archive`、`/api/status`、`/api/archive`、`/api/current` 均实测）。
- 原 `tests/e2e_scenarios.py` 未改且在最终代码上退出码 0；新增两个测试脚本/一个
  混沌 shell 全部在真实双 worker + 真实 PostgreSQL 上通过（37 + 21 + 20 项断言，
  0 失败；跨进程套件另有 1 条关于“顺序请求路由是否跨 worker”的软警告，已由并发与
  真实流程中的跨 worker 动作覆盖）。
- `docker-compose.yml` 经 YAML 解析核对；Dockerfile CMD 为两个 worker；
  镜像内 `requirements.txt` 未变（Flask/gunicorn/psycopg 版本即本地实测版本）。
- 工作区未提交 git（按约定不主动 commit）；所有改动都在 `/workspace` 工作树中。

## 6. 余项 / 未验证

1. **`docker compose up --build` 未在本沙箱执行**（环境无 Docker CLI/daemon、
   无 root、user namespace 不可用；Docker Hub  registry 也不可达）。已用与
   Dockerfile 相同的 gunicorn 参数 + 同版本依赖 + 真实 PostgreSQL 16.2 完成等价
   实测；请在有 Docker 的机器上执行 `tests/worker_recovery_check.sh` 做最终
   容器化确认（该脚本会 `down -v` 重建并自动跑全套）。
2. gunicorn 默认 sync worker 下，**严格顺序的短 HTTP 请求有时会集中由同一个 worker
   accept**（实测 12 次顺序 `http.client` 可全部落在同一 PID；并行/并发请求必然
   分散到两个 worker）。这不影响“任一进程可操作 + 跨进程互斥”的正确性（状态全在
   DB），真实页面有 4s 自动刷新与多请求并发；如需更均衡可改用 `--workers 2 -k
   gthread --threads 4`，代码无需改动。
3. 锁等待中的摘除后端在其托管 worker 被 SIGKILL 后可能短暂成为孤儿（如上 4.4），
   需经页面“断开摘除会话”或结束长读使其收敛；页面始终展示 `pg_stat_activity`/
   `pg_inherits` 真值，不会误报。
4. 沿用基线余项：当前只内置新旧两个月；将来出现多个历史月时，可把 `/archive`
   入参扩展为通用月份/分区解析（协调层与状态页已与具体月份解耦）。
5. 本地自测用的 PostgreSQL 集群与 venv/wheel 解包位于 `/tmp/patrol-selftest`，
   不属于交付物；其中为让 uid 1001 能跑 initdb 用的 `getpwuid` 预加载垫片仅用于
   测试，应用与容器镜像均不依赖它（容器内进程为 root，Postgres 官方镜像无此问题）。
