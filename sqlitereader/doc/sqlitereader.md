# SqliteReader 插件文档

## 1 快速介绍

SqliteReader 插件实现了从 SQLite 本地数据库文件读取数据。SQLite 是嵌入式文件数据库（无服务端进程），本插件通过 xerial sqlite-jdbc 驱动直接打开库文件执行 SELECT，复用 DataX RDBMS 读取框架，支持表模式（table/column/where/splitPk）与 querySql 模式。

典型场景：把边缘设备/桌面应用/移动应用产生的 SQLite 数据同步到数仓；或作为本地中转库向其他数据源分发。

## 2 功能与限制

### 2.1 支持的功能

* **表模式**：配置 `table` + `column`（支持 `*` 与常量列），可选 `where` 过滤。
* **querySql 模式**：直接配置 `connection.querySql`，优先级高于 table/column/where。
* **splitPk 切分**：整型主键范围切分，配合 channel 并发读取（含负数、空洞值，切分不重不漏）。
* **只读打开**：jdbcUrl 默认追加 `open_mode=1`（SQLITE_OPEN_READONLY）。库文件不存在时直接报错（SQLITE_CANTOPEN），**不会**默默新建空库；读取过程不会修改库文件。
* **日期互操作**：jdbcUrl 默认追加 `date_class=TEXT&date_string_format=yyyy-MM-dd HH:mm:ss`，与 sqlitewriter 写入口径一致，DATE/TIMESTAMP 以文本形式存取，外部 sqlite3 工具可直接阅读。

### 2.2 限制

* **fetchSize 被忽略**：sqlite-jdbc 不支持流式读取（setFetchSize 为空实现），结果集由驱动物化。配置 fetchSize 会收到 warn 日志。超大表建议用 splitPk 切分或 where 分批。
* **DATE/TIME 列按字符串传递**：SQLite 是动态类型，DATE/TIME 声明不约束存储形态，同一列可能混存文本日期与 epoch 毫秒（xerial 驱动的默认写入形态）。驱动的 getDate/getTime 对混存数据会解析失败，因此这两类列统一按字符串（StringColumn）读出，由下游按 DataX 时间格式解析。TIMESTAMP 列不受影响（驱动对两种形态都能解析）。
* **username/password 无意义**：SQLite 无鉴权，两项可不配置（内部补占位值）。文件访问权限由操作系统控制。
* **并发写场景**：读取只读连接不持写锁，但若其他进程正在写入且数据库处于回滚日志模式，读取可能被短暂阻塞；WAL 模式下读写互不阻塞（WAL 需由写入方预先设置）。

## 3 功能说明

### 3.1 配置样例

```json
{
    "job": {
        "setting": { "speed": { "channel": 2 } },
        "content": [
            {
                "reader": {
                    "name": "sqlitereader",
                    "parameter": {
                        "column": ["id", "name", "amount", "created_at"],
                        "splitPk": "id",
                        "where": "created_at >= '2026-01-01'",
                        "connection": [
                            {
                                "table": ["t_order"],
                                "jdbcUrl": ["jdbc:sqlite:/data/app.db"]
                            }
                        ]
                    }
                },
                "writer": { "...": "..." }
            }
        ]
    }
}
```

querySql 模式：

```json
{
    "name": "sqlitereader",
    "parameter": {
        "connection": [
            {
                "querySql": ["SELECT id, json_extract(payload, '$.name') AS name FROM t_event WHERE ts > 1767200000"],
                "jdbcUrl": ["jdbc:sqlite:/data/app.db"]
            }
        ]
    }
}
```

### 3.2 参数说明

| 参数 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| jdbcUrl | 是 | 无 | `jdbc:sqlite:/绝对路径/库文件.db`。只读语义要求文件已存在。可追加 xerial 连接属性（`?open_mode=1&...`），用户已写的同名属性优先 |
| table | 表模式必填 | 无 | 表名，支持多表（同库） |
| column | 表模式必填 | 无 | 列名数组，支持 `*`、常量、函数表达式 |
| where | 否 | 无 | 过滤条件（不带 where 关键字） |
| splitPk | 否 | 无 | 整型切分主键；不配置则单 task 读取 |
| querySql | 否 | 无 | 与 table/column/where 互斥，配置后优先生效 |
| username/password | 否 | 内部占位值 | SQLite 无鉴权，无需配置 |
| fetchSize | 否 | 忽略 | 驱动不支持流式读取，配置无效（warn 提示） |

### 3.3 类型转换

| SQLite 声明类型 | DataX 内部类型 | 说明 |
|---|---|---|
| INTEGER / INT / TINYINT / SMALLINT / BIGINT | Long | |
| REAL / FLOAT / DOUBLE | Double | |
| NUMERIC / DECIMAL | Double | 高精度小数建议以 TEXT 存储并用 querySql CAST |
| TEXT / VARCHAR / CHAR / CLOB / 无声明类型 | String | |
| BLOB | Bytes | |
| BOOLEAN | Bool | |
| DATE / TIME | String | 动态类型混存保护，见 2.2 |
| TIMESTAMP / DATETIME | Date | 文本与 epoch 毫秒两种形态均可解析 |

## 4 性能与并发建议

* SQLite 读性能受单文件 IO 限制，channel 2~4 通常足够；更大并发收益有限。
* 大表优先配置 splitPk（整型主键）；无整型主键时用 where 手工分批。
* 库文件在网络盘（NFS 等）上时锁语义不可靠，建议本地磁盘。

## 5 常见问题

**Q: 报 `[SQLITE_CANTOPEN] Unable to open the database file`？**
A: 库文件不存在或无读权限。reader 以只读方式打开，不会创建文件；请确认路径与权限。

**Q: 读出的日期是 1767283200000 这样的数字？**
A: 该列数据由 xerial 驱动默认形态（epoch 毫秒）写入。DATE/TIME 列按字符串原样传递，下游可按毫秒时间戳解析，或在 querySql 里 `datetime(d/1000, 'unixepoch')` 转换。

**Q: 想读正在被写入的库？**
A: 建议写入方开启 WAL（`PRAGMA journal_mode=WAL`，需在事务外执行），WAL 下读写互不阻塞。