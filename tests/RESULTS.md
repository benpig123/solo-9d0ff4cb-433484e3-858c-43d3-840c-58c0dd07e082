# 实测记录（本地复现）

环境：`/tmp` 下由 pip 安装的 PostgreSQL 16.2 + Flask 3.1.3 + psycopg 3.3.9，
gunicorn 23.0.0 以 `--workers 1 --threads 8` 启动，数据库为真实 PostgreSQL（非容器）。
本沙箱无 Docker，`docker compose` 未实际执行；compose/Dockerfile 仅做 YAML/文件核对。

## 结果

| 步骤 | 操作 | 实测 |
| --- | --- | --- |
| 初始 | `GET /api/status` | old=online, 6 行；current=online, 6 行；completed=false |
| 长读 | `POST /reader/start` | reader=true，后端 PID 持有事务；当前月 `/api/current` 正常查询 |
| 长读中写入 | `POST /log/insert` | 200，当前月 6→7 行 |
| 发起摘除 | `POST /detach/start` | `inhdetachpending=true`；摘除会话 `active / wait_event=virtualxid`（等待长读 virtualxid） |
| 等待中查阅旧月 | `GET /archive?month=2026-11`、`/api/archive` | 200，6 行，来源“独立分区”，甲班等原记录可见 |
| 等待中写入当前月 | `POST /log/insert` | 200，当前月 7→8 行 |
| 断开摘除会话 | `POST /detach/disconnect` | 会话消失，`pg_inherits` 仍 `inhdetachpending=true`，状态 pending |
| 中断后查阅旧月 | `/api/archive?month=2026-11` | 6 行，state=pending |
| 长读未结束时重试 | `POST /detach/retry` | 被拒（提示先结束长读），completed=false |
| 结束长读后重试 | `POST /reader/end` → `POST /detach/retry` | 自动走 FINALIZE，约 1 秒完成；old=detached, 6 行；completed=true |
| 正常路径（不中断） | reader → start detach（等待） → end reader | 摘除会话自行完成，old=detached，completed=true |
| 应用重启后重试 | kill -9 gunicorn（中断且 pending）→ 重启 → retry | 状态从目录恢复（pending），retry 走 FINALIZE 成功，completed=true |
| 重复发起 | 完成后再次 `POST /detach/start` | 被拒，提示已摘除 |

## 关键结论

1. `DETACH ... CONCURRENTLY` 一旦进入等待即置 `inhdetachpending=true`，在线表不再返回旧月行；
   旧月分区本身仍可直查，因此等待/中断/完成后 `/archive` 都能查到原记录。
2. 当前月查询和写入只触及当前月分区，长读与挂起摘除期间均正常（实测 6→8 行）。
3. 被 `pg_terminate_backend` 中断的 CONCURRENTLY 会留下 pending 分区，直接重试会报
   “already pending detach”；必须 `FINALIZE`。FINALIZE 需要旧月分区 AccessExclusiveLock，
   长读仍持锁时会阻塞旧月直查，故页面要求先结束长读再重试。
4. 完成判定取 `pg_inherits` + 实际行数，不依赖线程或内存标志，重启后依然正确。

## 余项 / 未验证

- `docker compose up --build` 未在本沙箱执行（无 Docker 命令），需在具备 Docker 的机器上复跑一次。
- 长读连接与摘除线程状态在进程内，故 gunicorn 固定单 worker；多副本部署需改为数据库侧
  会话记录（如 `pg_stat_activity` 查询 + `pg_terminate_backend`）。
- 旧月读取在 pending/detached 状态直接查分区；如果将来出现多个历史月，可把
  `/archive` 的月份入参扩展为通用分区名解析（当前只内置新旧两个月）。
