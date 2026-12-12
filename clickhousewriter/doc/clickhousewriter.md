# DataX clickhousewriter 插件文档

> 该插件源码位于 `clickhousewriter/`，对应数据源类型 `clickhouse`。读取方向见 `clickhousereader/`。

## 1 快速介绍

clickhousewriter 通过 JDBC（驱动 `ru.yandex.clickhouse.ClickHouseDriver`）向 ClickHouse 写入数据。配置模型与其它 RDBMS writer 一致：在 `connection` 内声明 `jdbcUrl` 与 `table`，支持一写多表、`preSql` / `postSql` 与批量提交。

## 2 功能说明

### 2.1 配置样例

```json
{
  "job": {
    "setting": {
      "speed": { "channel": 4 },
      "errorLimit": { "record": 0 }
    },
    "content": [
      {
        "reader": {
          "name": "mysqlreader",
          "parameter": {
            "column": ["id", "name", "created_at"],
            "connection": [
              { "username": "root", "password": "******", "jdbcUrl": ["jdbc:mysql://127.0.0.1:3306/test"], "table": ["t_user"] }
            ]
          }
        },
        "writer": {
          "name": "clickhousewriter",
          "parameter": {
            "column": ["id", "name", "created_at"],
            "connection": [
              {
                "username": "default",
                "password": "******",
                "jdbcUrl": "jdbc:clickhouse://127.0.0.1:8123/default",
                "table": ["t_user"]
              }
            ],
            "batchSize": 65536,
            "batchByteSize": 134217728,
            "writeMode": "insert",
            "preSql": [],
            "postSql": []
          }
        }
      }
    ]
  }
}
```

### 2.2 参数说明

| 配置 | 说明 | 是否必须 | 默认值 |
|------|------|----------|--------|
| `connection[].username` | 用户名，配置在 connection 内，每个 connection 须与 password 成对配置（不同 connection 可用不同账号；历史外层写法继续可用，两种位置二选一） | 是 | - |
| `connection[].password` | 密码，配置在 connection 内，与 username 成对 | 是 | - |
| `column` | 目标列 | 是 | - |
| `connection[].jdbcUrl` | JDBC 连接串，形如 `jdbc:clickhouse://host:port/database` | 是 | - |
| `connection[].table` | 目标表，可配置多个 | 是 | - |
| `writeMode` | 写入模式，该插件仅支持 `insert` | 否 | `insert` |
| `preSql` | 写入前执行的 SQL 数组 | 否 | - |
| `postSql` | 写入后执行的 SQL 数组 | 否 | - |
| `batchSize` | 每批次提交的记录数 | 否 | `65536` |
| `batchByteSize` | 每批次提交的字节上限 | 否 | `134217728`（128 MB） |
| `writeRetryTimes` | 可恢复连接异常（断开/读超时）时关闭失效连接、重连并整批重试的次数；仅在未发起 commit 时重试，避免部分提交/重复写入；commit 阶段异常直接失败；数据类错误仍逐条回退；`0` 关闭回退旧行为 | 否 | `3` |
| `writeRetryIntervalMs` | 重连重试前的基础等待毫秒数，按次数指数递增（1×、2×、4×…），单次封顶 60000；`0` 不等待 | 否 | `1000` |
| `dryRun` | 试运行，只打印不写入 | 否 | `false` |

### 2.3 约束限制

- **只支持 `insert`**。`ReplacingMergeTree` 的去重发生在合并阶段，不在写入侧。
- `jdbcUrl` 是**字符串**，不要写成数组（与 `mysqlwriter` 的数组形式不同）。
- `Array(...)` 类型列需要源端提供数组或 JSON 数组字符串。
