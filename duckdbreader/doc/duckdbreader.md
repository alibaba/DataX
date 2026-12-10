# DuckdbReader 插件文档

## 1 快速介绍

DuckdbReader 插件实现了从 DuckDB 本地数据库文件读取数据。DuckDB 是嵌入式列存分析数据库（无服务端进程），本插件通过官方 duckdb_jdbc 驱动直接打开库文件执行 SELECT，复用 DataX RDBMS 读取框架，支持表模式与 querySql 模式、整型 splitPk 切分。

典型场景：把 DuckDB 分析结果/本地 Parquet 物化库同步到数仓；边缘侧分析数据回传。

## 2 功能与限制

### 2.1 支持的功能

* **表模式 / querySql 模式 / where / splitPk**：与其他 RDBMS reader 一致。
* **只读打开**：jdbcUrl 默认追加 `;duckdb.read_only=true`（注意 DuckDB URL 属性用**分号**分隔）。库文件不存在直接报错；只读连接不修改文件，且**允许多个只读进程并发打开同一文件**。
* **复合类型 JSON 化**：table 模式且显式列清单时，LIST/STRUCT/MAP/JSON/UNION 列自动改写为 `to_json(col)::VARCHAR` 投影，输出**标准 JSON 字符串**（StringColumn），可直接被下游 JSON 消费方解析。
* **扩展标量**：HUGEINT（128 位整数，全精度字符串）、UUID、ENUM、TIMESTAMPTZ（保留时区偏移）按字符串传递。

### 2.2 限制

* **进程级文件锁**：DuckDB 库文件同一时刻只能被一个进程以可写方式打开。DataX 单进程内多 task 共享安全；**不要与另一个 DataX 作业或其他进程同时写同一文件**。纯读场景（本插件默认只读）可多进程并发。
* **fetchSize 被忽略**：DuckDB 结果集全量物化，不支持流式读取。超大结果建议 where/splitPk 分批，注意 task 内存。
* **querySql / column=\* 模式的复合类型**：不改写用户 SQL，复合列按驱动原生文本传递——STRUCT 形如 `{'x': 1, 'y': foo}`、MAP 形如 `{a=1}`，**不是合法 JSON**。需要标准 JSON 时请在 SQL 里自行 `to_json(col)::VARCHAR`。
* **username/password 无意义**：可不配置。
* **jdbcUrl 属性语法**：DuckDB URL 属性用分号（`jdbc:duckdb:/path/file.duckdb;threads=2`），`?k=v` 写法会被当成路径的一部分而**静默失效**（驱动 2.0.1.0 行为）。

## 3 功能说明

### 3.1 配置样例

```json
{
    "job": {
        "setting": { "speed": { "channel": 2 } },
        "content": [
            {
                "reader": {
                    "name": "duckdbreader",
                    "parameter": {
                        "column": ["id", "tags", "profile", "payload"],
                        "splitPk": "id",
                        "connection": [
                            {
                                "table": ["t_analysis"],
                                "jdbcUrl": ["jdbc:duckdb:/data/warehouse.duckdb"]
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

上例中若 `tags` 为 `INTEGER[]`、`profile` 为 `STRUCT(x INT, y VARCHAR)`、`payload` 为 `JSON`，读出分别为 `[1,2,3]`、`{"x":1,"y":"foo"}`、`{"k":1}` 的 JSON 字符串。

querySql 模式（复合列自行 to_json）：

```json
{
    "name": "duckdbreader",
    "parameter": {
        "connection": [
            {
                "querySql": ["SELECT id, to_json(profile)::VARCHAR AS profile FROM t_analysis"],
                "jdbcUrl": ["jdbc:duckdb:/data/warehouse.duckdb"]
            }
        ]
    }
}
```

### 3.2 参数说明

| 参数 | 必填 | 默认值 | 说明 |
|---|---|---|---|
| jdbcUrl | 是 | 无 | `jdbc:duckdb:/绝对路径/库文件.duckdb`。属性用分号分隔；用户已写的同名属性优先 |
| table | 表模式必填 | 无 | 表名 |
| column | 表模式必填 | 无 | 列名数组；`*` 时复合列不做 JSON 投影（warn 提示） |
| where | 否 | 无 | 过滤条件 |
| splitPk | 否 | 无 | 整型切分主键 |
| querySql | 否 | 无 | 与 table/column/where 互斥 |
| username/password | 否 | 内部占位值 | 无需配置 |
| fetchSize | 否 | 忽略 | 驱动不支持流式读取 |

### 3.3 类型转换

| DuckDB 类型 | DataX 内部类型 | 说明 |
|---|---|---|
| TINYINT / SMALLINT / INTEGER / BIGINT | Long | |
| UTINYINT / USMALLINT / UINTEGER / UBIGINT | Long | 超出 Long 范围的值会按脏数据处理 |
| HUGEINT | String | 128 位整数全精度字符串 |
| FLOAT / DOUBLE | Double | |
| DECIMAL(p,s) | Double | 精度超过 Double 表示范围时建议 querySql CAST 为 VARCHAR |
| VARCHAR / TEXT | String | |
| BLOB | Bytes | |
| BOOLEAN | Bool | |
| DATE / TIME / TIMESTAMP | Date | |
| TIMESTAMP WITH TIME ZONE | String | ISO 文本保留时区偏移 |
| UUID / ENUM | String | |
| LIST / STRUCT / MAP / JSON / UNION | String | table 模式投影为标准 JSON；querySql/\* 模式为引擎原生文本（见 2.2） |

## 4 常见问题

**Q: 报 `IO Error: Could not set lock on file ... Conflicting lock is held ... PID xxx`？**
A: 另一个进程正持有该库文件。DuckDB 文件锁是进程级的；等待对方退出，或确认对方也是只读打开（只读进程之间不冲突）。

**Q: 报 `IO Error: Cannot open database ... in read-only mode: database does not exist`？**
A: 库文件路径不存在。reader 只读打开不会创建文件。

**Q: STRUCT 读出来是 `{'x': 1}` 而不是 `{"x":1}`？**
A: 使用了 querySql 或 column=\* 模式，复合列按引擎原生文本传递。请在 SQL 里 `to_json(col)::VARCHAR`，或改用 table 模式显式列清单。