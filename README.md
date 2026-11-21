# 只读查询 API（带守护的 PostgreSQL 连接池）

数据库值班场景：多个应用共用有限的 PostgreSQL 连接。客户端等慢 SQL 超时后，
查询可能仍占着会话；未清理的事务也可能影响下一个请求。本服务用
FastAPI + 自研异步连接池解决这些问题：

- 每个请求可**分别设置**“等待连接的超时”（`acquire_timeout`）和
  “执行查询的超时”（`query_timeout`）；
- 排队中的请求被取消后**立即释放队列名额**（排队不占用连接）；
- 查询超时、客户端断开、SQL 报错后，连接标记为“脏”，**在确认会话
  状态已清理之前绝不再借出**：先做服务端取消（`pg_cancel_backend` 等价的
  CancelRequest）、回滚遗留事务、再用 `SELECT 1` 验证；无法确认的一律
  **关闭并更换新连接**；
- 连接数有硬上限：每条连接始终属于一个槽位，更换时先关旧再开新，
  取消与归还交错也不会越限；
- 会话级只读（`default_transaction_read_only=on`），本 API 只暴露
  固定的 SELECT 查询，不执行任意 SQL。

## 快速开始

```bash
docker compose up --build
```

- API 文档（Swagger UI）：http://localhost:8000/docs
- 连接池指标：http://localhost:8000/pool/stats
- PostgreSQL：`localhost:5432`，用户/密码/库均为 `app`/`app`/`demo`

连接池大小用环境变量 `POOL_SIZE` 控制（默认 4，见 `docker-compose.yml`）。

## 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/query/normal` | 普通查询（`SELECT ... FROM items LIMIT n`） |
| POST | `/query/slow` | 延时查询（`SELECT pg_sleep(n)`），模拟慢 SQL |
| POST | `/query/error` | 报错查询：`autocommit` 单语句报错；`transaction` 在 `BEGIN` 后报错，故意留下失败事务 |
| GET | `/pool/stats` | 连接池指标：`in_use`（在用数）、`waiting`（等待数）、`idle`、`cleaning`、`opened_connections` 及各类计数器 |
| POST | `/demo/burst` | 后台并发发起 n 个慢查询，便于在 `/pool/stats` 观察排队 |
| POST | `/items/vacuum` | 常规 `VACUUM (VERBOSE) items` 并等待完成：返回本次已移除 / 暂不能移除的行版本数；清理期间的重复请求返回 `202`“正在清理”；清理失败返回 `500` 及原因 |
| GET | `/items/vacuum` | 最近一次清理的状态与结果（`idle`/`running`/`done`/`failed`）；有版本暂不能移除时按本次回收边界列出仍能核实的本库候选会话 |

查询类接口的请求体都支持 `acquire_timeout` / `query_timeout`（秒，`null` 表示不限）。

响应码约定：`200` 成功；`503` 等连接超时；`504` 查询执行超时；
`400` SQL 错误；`502` 连接级故障（如后端被杀）；`499` 客户端中途断开。

## items 常规清理（VACUUM）

商品反复改价会产生大量旧行版本。`POST /items/vacuum` 用**独立维护连接**
执行 `VACUUM (VERBOSE) items`（不占用只读查询连接池，清理期间原有只读
查询照常可用），从 VERBOSE 汇总中解析并返回：

- `removed_row_versions` / `nonremovable_row_versions`：本次**已移除** /
  **暂不能移除**的行版本数（解析不到统计时 `stats_error` 给出原因）；
- `reclaim_boundary`：本次**回收边界**（VACUUM 实际使用的最老 xmin，
  即 VERBOSE 里的 removable cutoff）；
- `nonremovable_row_versions > 0` 时，`candidates` 按本次回收边界列出
  **仍能核实的本库候选会话**：`pid`、`xact_start`（事务开始时间）、
  `backend_xmin`、`pins_reclaim_boundary`（是否正是顶住边界的会话）等。
  候选在**每次查询时重新核实**：会话结束或换了事务的候选会被移出；
  一个都核实不到时 `candidates_note` 显示“原因待查”，并附
  `non_session_pinners`（复制槽 / 预备事务数量）作为排查线索。

同一时刻只跑一轮清理：清理期间重复 `POST` 返回 `202`“正在清理”，
`GET` 显示 `running`；`POST` 的客户端中途断开不会取消已开始的清理，
结果可随后用 `GET` 查询。常规清理默认带节流（`VACUUM_COST_DELAY_MS`，
compose 里设为 50ms，`VACUUM_COST_LIMIT` 默认 200），降低对在线查询的
IO 冲击；设为 `0` 即不节流。

注意：`db/init.sql` 对 items 关闭了 autovacuum（演示手工清理），
生产环境请勿照搬。

### 在 /docs 里演示“旧版本为什么还留着”

1. 反复改价制造旧行版本：
   `psql ... -c "UPDATE items SET price = price + 1"`（多执行几次）。
2. 打开一个持有旧快照的会话（模拟忘记提交的长事务）：
   `BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM items;`
   保持不关。
3. 再改几轮价，然后 `POST /items/vacuum`：`nonremovable_row_versions`
   大于 0，`candidates` 里能看到这个会话的 `pid` 和 `xact_start`，
   且 `pins_reclaim_boundary=true`——旧版本就是被它顶住的。
4. 在该会话里 `COMMIT` 并开新事务，再 `GET /items/vacuum`：旧候选
   被移出，显示“原因待查”。
5. 结束该会话后再 `POST /items/vacuum`：`nonremovable_row_versions`
   归零，旧版本被回收。

## 在 /docs 里演示

1. **排队**：先 `POST /demo/burst`（默认 8 个 3 秒慢查询，池只有 4 条
   连接），立刻反复 `GET /pool/stats`，可看到 `in_use=4, waiting=4`。
2. **等连接超时**：池被 burst 占满时，`POST /query/slow` 设
   `acquire_timeout=1`，约 1 秒后返回 `503`。
3. **查询超时**：`POST /query/slow` 设 `delay_seconds=10, query_timeout=1`，
   约 1 秒后返回 `504`；`/pool/stats` 里 `cleaning` 短暂为 1（服务端
   取消 + 验证会话），随后恢复，`counters.recycled` 或 `replaced` 加一。
4. **SQL 报错**：`POST /query/error`，`mode=transaction` 会留下失败
   事务；连接池回滚并验证后才复用（`counters.recycled` 加一）。
5. **客户端取消**：用 `curl` 发一个慢查询后按 `Ctrl-C` 中断，
   `/pool/stats` 的 `waiting`/`in_use` 会立刻回落，
   `counters.queue_cancelled` 或 `client_disconnects` 加一。

## 自测

```bash
pip install -r tests/requirements.txt
# 可选：提供 psql 连接串后，会额外做服务端核对
# （连接数不超过上限、无残留活跃查询、无失败事务）
export PSQL="postgresql://app:app@127.0.0.1:5432/demo"
python tests/selftest.py
```

覆盖：普通查询、排队与并发上限、等连接超时、排队取消释放名额、
查询超时后的连接清理/更换、两类 SQL 报错后的复用、客户端断开、
以及取消与归还交错的压力测试（全程校验
`idle + in_use + cleaning == size` 且 `opened_connections <= size`）。

items 常规清理的端到端自测（需要数据库连接，默认
`PGDSN=postgresql://app:app@127.0.0.1:5432/demo`）：

```bash
python tests/vacuum_selftest.py
```

覆盖：旧快照期间改价积累旧行版本 → 清理返回“已移除 / 暂不能移除”
计数与回收边界 → 候选会话（PID + 事务开始时间）顶住边界 → 换事务后
候选移出并显示“原因待查” → 清理失败（后端被终止）返回原因 →
释放快照后再清理，旧版本全部回收；同时验证清理期间重复请求返回
`202`“正在清理”、只读查询照常可用，以及 VERBOSE 统计解析的单元检查。

## 关键设计

- **槽位模型**：池大小固定，每条连接处于 `idle / in_use / cleaning`
  三态之一；更换连接时先关闭旧连接再创建新连接，因此打开的连接数
  永远不会超过上限。
- **排队不持名额**：`acquire()` 的等待者只挂在条件变量上，被取消
  （如客户端断开）时从队列移除即可，不会泄漏连接。
- **脏连接不出借**：归还时若连接可能仍在执行查询（超时/断开）或
  刚发生 SQL 错误，则转入后台清理：先发服务端取消并等待查询任务
  收尾，再回滚遗留事务，最后 `SELECT 1` 验证会话空闲；任何一步失败
  即关闭并新建连接顶替。清理期间该槽位不可借出。
- **借出前把关**：借出时先做本地状态检查；空闲超过
  `checkout_verify_after` 秒（默认 10）的连接额外做一次 `SELECT 1`
  活性验证，防止数据库重启后把已死的空闲连接借给请求。

## 已知限制

- 连接关闭失败（如对端无响应且超时）时，客户端按已关闭记账，服务端
  可能短暂残留连接，依赖 PostgreSQL 的 TCP keepalive 最终回收；
  `/pool/stats` 的 `opened_connections` 是客户端视角。
- 排队唤醒不保证严格 FIFO（`asyncio.Condition` 语义），极端情况下
  可能有请求等待偏久，但都会在自己的 `acquire_timeout` 内得到确定结果。
- 单进程单事件循环；多副本部署时每个进程各有自己的连接池，
  总连接数 = 副本数 × `POOL_SIZE`，需要值班员按此规划。
- 活性验证只在“借出时”进行；验证通过与实际执行之间的极短窗口内
  连接仍可能失效（此时该请求报错、连接被更换，属正常兜底路径）。
- 清理统计解析自 `VACUUM (VERBOSE)` 的英文 INFO 消息；若服务器
  `lc_messages` 本地化导致格式变化，会走“拿不到本次统计”分支并返回
  原因（`stats_error`），不会误报数字。
- 回收边界与候选会话按“本库”口径（`pg_stat_activity` 当前库 + 复制槽
  xmin + 本库预备事务）；xid 比较按 bigint 直比，未处理 32 位回卷
  （演示场景无影响）。候选会话只列本库会话；边界被复制槽或预备事务
  顶住时以 `non_session_pinners` 给出线索。
- 候选会话在清理开始前快照；清理期间新出现的会话不补入当次结果，
  下次清理会重新记录。
