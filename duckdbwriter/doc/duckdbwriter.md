# DuckdbWriter 插件文档

## 1 快速介绍

DuckdbWriter 插件实现了向 DuckDB 本地数据库文件写入数据。通过官方 duckdb_jdbc 驱动以 PreparedStatement 批量写入，复用 DataX RDBMS 写入框架，支持 preSql/postSql/session、insert/replace 写入模式，LIST/STRUCT/JSON 复合类型接受 JSON 字符串写入。

典型场景：把数仓数据落地为本地分析库；构建 DuckDB 格式的离线分发数据集。

## 2 功能与限制

### 2.1 支持的功能

* **insert（默认）/ replace**：replace 映射为 DuckDB 的 `INSERT OR REPLACE INTO`（DuckDB 不支持 `REPLACE INTO` 语法），要求目标表有 PRIMARY KEY/UNIQUE 约束，否则引擎报错。
* **preSql/postSql/session**：preSql 在表校验前执行（可建表）；session 支持 `SET`、`INSTALL`/`LOAD` 等。
* **自动建库**：库文件不存在时自动创建。
* **复合类型 JSON 写入**：LIST/STRUCT/JSON 列的占位符为 `CAST(? AS 目标类型)`，绑定 JSON 字符串：
  * STRUCT ← 标准 JSON 对象：`{"x":1,"y":"foo"}`
  * LIST ← JSON 数组：`[1,2,3]`
  * JSON ← JSON 文本
  * NULL 字符串绑定为 NULL。
* **HUGEINT 全精度**：128 位整数以字符串绑定，不丢精度。
* **进程内并发写**：DuckDB 文件锁是进程级的，DataX 单进程内多 task 并发写同一文件安全，无需限制 channel。

### 2.2 限制

* **跨进程独占**：同一库文件同一时刻只能被一个进程打开（读写都算）。**不要与另一个 DataX 作业或其他进程同时使用同一文件**；违反时 DuckDB 报 `IO Error: Could not set lock on file`。
* **MAP 类型不支持写入**：JSON 对象无法 CAST 为 DuckDB MAP（引擎限制），配置了 MAP 列会**明确报错终止作业**（不产生脏数据）。请不同步该字段，或用 preSql/自行构造 MAP 字面量。
* **writeMode 不支持 update**：需要 upsert 用 replace（整行覆盖，需 PK/UNIQUE）。
* **fetchSize/流式**：DuckDB JDBC executeBatch 可用；Appender 高速写入路径暂未实现。
* **username/password 无意义**：可不配置。
* **jdbcUrl 属性语法**：分号分隔（`jdbc:duckdb:/path/file.duckdb;threads=4`），`?k=v` 会被当成路径一部分而静默失效。

## 3 功能说明

### 3.1 配置样例

```json
{
    "job": {
        "setting": { "speed": { "channel": 2 } },
        "content": [
            {
                "reader": { "...": "..." },
                "writer": {
                    "name": "duckdbwriter",
                    "parameter": {
                        "writeMode": "insert",
                        "column": ["id", "tags", "profile", "payload"],
                        "batchSize": 2048,
                        "preSql": ["CREATE TABLE IF NOT EXISTS t_analysis(id BIGINT PRIMARY KEY, tags INTEGER[], profile STRUCT(x INT, y VARCHAR), payload JSON)"],
                        "connection": [
                            {
                                "table": ["t_analysis"],
                                "jdbcUrl": "jdbc:duckdb:/data/warehouse.duckdb"
                            }
                        ]
                    }
                }
            }
        ]
    }
}
```

上游对应列的值：`tags="[1,2,3]"`、`profile="{\"x\":1,\"y\":\"foo\"}"`、`payload="{\"k\":1}"`（与 duckdbreader 的 JSON 输出直接对接）。

### 3.2 参数说明

| 参数 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| jdbcUrl | 是 | 无 | `jdbc:duckdb:/绝对路径/库文件.duckdb`，不存在自动创建。属性分号分隔 |
| table | 是 | 无 | 目标表名 |
| column | 是 | 无 | 目标列数组，支持 `*` |
| writeMode | 否 | insert | insert / replace（INSERT OR REPLACE，需 PK/UNIQUE） |
| batchSize | 否 | 2048 | 每批行数 |
| preSql | 否 | 无 | 写入前执行，支持 `@table` |
| postSql | 否 | 无 | 写入后执行，支持 `@table` |
| session | 否 | 无 | 连接级 SQL（SET/INSTALL/LOAD） |
| writeRetryTimes | 否 | 3 | 连接异常整批重试次数 |
| writeRetryIntervalMs | 否 | 1000 | 重试基础间隔 |
| emptyAsNull | 否 | true | 空字符串写数值列转 NULL |
| username/password | 否 | 内部占位值 | 无需配置 |

### 3.3 类型转换

| DataX 内部类型 | DuckDB 目标列类型 | 说明 |
|---|---|---|
| Long | TINYINT/SMALLINT/INTEGER/BIGINT | |
| String | HUGEINT | 全精度字符串绑定 |
| Double | FLOAT/DOUBLE/DECIMAL | |
| String | VARCHAR/UUID/ENUM | |
| Bytes | BLOB | |
| Bool | BOOLEAN | |
| Date | DATE/TIME/TIMESTAMP | |
| String | TIMESTAMP WITH TIME ZONE | ISO 文本含偏移 |
| String(JSON) | LIST / STRUCT / JSON | CAST(? AS 类型)，见 2.1 |
| — | MAP | **不支持**，明确报错 |

## 4 常见问题

**Q: 报 `Binder Error: There are no UNIQUE/PRIMARY KEY constraints that refer to this table`？**
A: writeMode=replace 要求目标表有 PK/UNIQUE。建表时加约束，或改用 insert。

**Q: 报 `IO Error: Could not set lock on file`？**
A: 另一个进程正打开该库文件。DuckDB 不支持跨进程共享；确保同一时刻只有一个 DataX 作业/进程使用该文件。

**Q: STRUCT 写入报 Conversion Error？**
A: 值必须是标准 JSON 对象（双引号键值），且字段名/类型与目标 STRUCT 定义匹配。DuckDB 原生文本 `{'x': 1}` 不是合法 JSON。