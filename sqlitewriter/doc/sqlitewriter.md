# SqliteWriter 插件文档

## 1 快速介绍

SqliteWriter 插件实现了向 SQLite 本地数据库文件写入数据。通过 xerial sqlite-jdbc 驱动直接打开库文件，以 PreparedStatement 批量写入，复用 DataX RDBMS 写入框架，支持 preSql/postSql/session、insert/replace 两种写入模式。

典型场景：把数仓数据落地为边缘设备/桌面应用可用的本地库文件；构建本地中转库。

## 2 功能与限制

### 2.1 支持的功能

* **insert（默认）/ replace**：replace 使用 SQLite 原生 `REPLACE INTO`，按 PRIMARY KEY/UNIQUE 约束覆盖。
* **preSql/postSql**：写入前/后执行 SQL，支持 `@table` 占位符。preSql 在表结构校验之前执行（可用 preSql 建表）。
* **session**：连接建立后执行的会话级 SQL（如 `PRAGMA synchronous=NORMAL`）。
* **自动建库**：库文件不存在时自动创建。
* **日期互操作**：jdbcUrl 默认追加 `date_class=TEXT&date_string_format=yyyy-MM-dd HH:mm:ss`，DATE/TIMESTAMP 以文本落库，外部 sqlite3 工具可直接阅读（而不是 epoch 毫秒）。
* **并发写保护**：jdbcUrl 默认追加 `busy_timeout=60000`；等待超时仍锁冲突（SQLITE_BUSY/SQLITE_LOCKED）时整批指数退避重试（writeRetryTimes/writeRetryIntervalMs 可调），重试耗尽**抛异常终止作业**，不会把锁冲突记成脏数据。

### 2.2 限制

* **writeMode 不支持 update**：DataX 框架的 update 语义仅 MySQL 支持。需要 upsert 时用 replace（整行覆盖），或 preSql/postSql 自行处理。
* **replace 需要约束**：目标表必须有 PRIMARY KEY 或 UNIQUE 约束，否则 REPLACE 退化为纯 insert（SQLite 语义），文档使用者需自行确认。
* **写锁是文件级的**：同一库文件同一时刻只允许一个写事务。多 task 并发写靠 busy_timeout 排队 + 锁冲突重试保证正确性，但吞吐不随 channel 线性增长；建议 channel 1~4。
* **username/password 无意义**：可不配置。
* **WAL 模式**：`PRAGMA journal_mode=WAL` 不能在事务内执行；请放在 preSql（独立连接执行）而不是 session 之后依赖事务的场景。WAL 可提升读写并发，但会引入 -wal/-shm 伴生文件，拷贝库文件时需一并处理。

## 3 功能说明

### 3.1 配置样例

```json
{
    "job": {
        "setting": { "speed": { "channel": 1 } },
        "content": [
            {
                "reader": { "...": "..." },
                "writer": {
                    "name": "sqlitewriter",
                    "parameter": {
                        "writeMode": "insert",
                        "column": ["id", "name", "amount", "created_at"],
                        "batchSize": 2048,
                        "preSql": ["CREATE TABLE IF NOT EXISTS t_order(id INTEGER PRIMARY KEY, name TEXT, amount REAL, created_at TIMESTAMP)"],
                        "connection": [
                            {
                                "table": ["t_order"],
                                "jdbcUrl": "jdbc:sqlite:/data/out.db"
                            }
                        ]
                    }
                }
            }
        ]
    }
}
```

### 3.2 参数说明

| 参数 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| jdbcUrl | 是 | 无 | `jdbc:sqlite:/绝对路径/库文件.db`，文件不存在自动创建。用户已写的同名连接属性优先 |
| table | 是 | 无 | 目标表名 |
| column | 是 | 无 | 目标列数组，支持 `*`（表结构变动有风险） |
| writeMode | 否 | insert | insert / replace |
| batchSize | 否 | 2048 | 每批行数；事务内批量提交 |
| preSql | 否 | 无 | 写入前执行（表校验之前），支持 `@table` |
| postSql | 否 | 无 | 写入后执行，支持 `@table` |
| session | 否 | 无 | 连接级 SQL 数组（PRAGMA 等） |
| writeRetryTimes | 否 | 3 | 锁冲突/连接异常整批重试次数；0 关闭重试（锁冲突将直接失败） |
| writeRetryIntervalMs | 否 | 1000 | 重试基础间隔，指数退避 |
| emptyAsNull | 否 | true | 空字符串写数值列时转 NULL |
| username/password | 否 | 内部占位值 | 无需配置 |

### 3.3 类型转换

| DataX 内部类型 | SQLite 目标列类型 | 说明 |
|---|---|---|
| Long | INTEGER | |
| Double | REAL / NUMERIC / DECIMAL | SQLite 动态类型，数值以文本绑定后按列亲和转换 |
| String | TEXT / VARCHAR | |
| Bool | BOOLEAN | 以文本 true/false 绑定（SQLite 无原生布尔） |
| Bytes | BLOB | |
| Date | DATE / TIMESTAMP / DATETIME | 以 `yyyy-MM-dd HH:mm:ss` 文本落库 |

## 4 并发写语义（重要）

SQLite 同一时刻只允许一个写事务。DataX 的 reader/writer task 是 1:1 配对模型（无 shuffle），channel=N 时会有 N 个并发写连接。本插件的处理：

1. 每批写入在独立事务内提交，批间释放写锁；
2. `busy_timeout=60000` 让语句在锁被占用时等待而不是立刻失败；
3. 等待超时仍 SQLITE_BUSY/SQLITE_LOCKED 时，整批关闭连接重建 + 指数退避重试；
4. 重试耗尽抛异常终止作业（不产生脏数据、不静默丢行）。

因此**任意 channel 数都能正确写入**，但写吞吐受文件锁串行化限制，加大 channel 主要提升读取端并行度。

## 5 常见问题

**Q: 报 `[SQLITE_BUSY] The database file is locked`？**
A: 有其他进程长时间持有写事务。确认没有其他程序（如 GUI 工具未提交的事务）占用；或调大 jdbcUrl 的 busy_timeout 与 writeRetryTimes。

**Q: 写出的日期外部工具显示为长数字？**
A: 本插件默认以 TEXT 落库。若看到 epoch 毫秒，说明数据经由其他工具或其他版本驱动写入，或 jdbcUrl 显式配置了 `date_class=INTEGER`。

**Q: 如何幂等重跑？**
A: 目标表建 PRIMARY KEY/UNIQUE 后用 `writeMode: "replace"`；或 preSql 里 `DELETE FROM @table`（注意 preSql 在每次作业执行时都会运行）。