# 巡检日志 · 旧月分区维护页

Flask + PostgreSQL 16 的维护页：旧月（已封账）分区从在线分区表摘出，
数据留在原库，可按月查阅；当前月继续可查可写。

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

首次启动自动建表并灌入内置的新旧两个月数据（旧月 6 条、当前月 6 条；
月份以 `current_date` 所在月为“当前月”，上一个月为“旧月”）。

## 页面能力

- 开启 / 结束一笔在线表的长读事务（`SELECT count(*) FROM patrol_log` 后不提交）。
- 发起摘除：`ALTER TABLE patrol_log DETACH PARTITION <旧月分区> CONCURRENTLY`。
- 断开摘除会话：`pg_terminate_backend` 结束当前 `ALTER TABLE` 会话。
- 重试摘除：被中断的分区处于待摘除状态时改用 `... FINALIZE`；普通重试仍用 `CONCURRENTLY`。
- 旧月查阅：`/archive?month=YYYY-MM` 直接从分区表读取，摘除等待 / 中断 / 完成后均可查。
- 完成判定：以 `pg_inherits` 为准（分区存在、已不挂接、行数等于期望），不依赖线程退出。

## 为什么单 worker

长读事务的连接与摘除会话的线程句柄保存在进程内，因此 gunicorn 用
`--workers 1 --threads 8`；多 worker 会让两个不同进程各自看到不同的状态。

## 设计要点

- `DETACH ... CONCURRENTLY` 会短暂持有 `ShareUpdateExclusiveLock` 并在等待读事务时
  立刻置 `inhdetachpending = true`：在线表不再扫描旧月，但旧月分区本身仍可直查。
- 当前月的查询与写入只涉及当前月分区，不会被长读或挂起摘除阻塞。
- 摘除被中断后会留下 `inhdetachpending = true` 的分区；再执行 `CONCURRENTLY`
  会报 “already pending detach”，必须 `FINALIZE`。`FINALIZE` 需要旧月分区的
  `AccessExclusiveLock`，若长读仍持有该分区锁，直查旧月会被阻塞，页面因此要求先结束长读再重试。
- 旧月写入由 `BEFORE INSERT/UPDATE` 触发器拒绝（非当前月 `log_month` 报错），体现“已封账”。

## 接口

| 路径 | 说明 |
| --- | --- |
| `GET /api/status` | 月份状态、长读、摘除会话、完成判定 |
| `GET /api/archive?month=YYYY-MM` | 按月原记录 |
| `GET /api/current` | 当前月记录 |
