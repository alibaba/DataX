# DataX oscarwriter 插件文档

> 该插件源码位于 `oscarwriter/`，对应数据源类型 `oscar`（神通数据库，驱动 `com.oscar.Driver`）。

## 1 快速介绍

oscarwriter 复用 RDBMS writer 的公共实现（`plugin-rdbms-util` 中的 `CommonRdbmsWriter`），把数据写入神通数据库。配置模型与 `mysqlwriter` 完全一致。

## 2 功能说明

### 2.1 配置样例

```json
{
  "job": {
    "setting": {
      "speed": { "channel": 3 },
      "errorLimit": { "record": 0 }
    },
    "content": [
      {
        "reader": {
          "name": "rdbmsreader",
          "parameter": {
            "column": ["*"],
            "connection": [
              { "username": "SYSDBA", "password": "******", "jdbcUrl": ["jdbc:oscar://127.0.0.1:2003/OSRDB"], "table": ["t_user"] }
            ]
          }
        },
        "writer": {
          "name": "oscarwriter",
          "parameter": {
            "column": ["id", "name"],
            "preSql": ["delete from t_user where id < 100"],
            "connection": [
              {
                "username": "SYSDBA",
                "password": "******",
                "jdbcUrl": "jdbc:oscar://127.0.0.1:2003/OSRDB",
                "table": ["t_user"]
              }
            ]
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
| `connection[].jdbcUrl` | JDBC 连接串，形如 `jdbc:oscar://host:port/database` | 是 | - |
| `connection[].table` | 目标表，可配置多个 | 是 | - |
| `preSql` | 写入前执行的 SQL 数组 | 否 | - |
| `postSql` | 写入后执行的 SQL 数组 | 否 | - |
| `writeMode` | 写入模式，`insert` 或 `replace` | 否 | `insert` |
| `batchSize` | 每批次提交的记录数 | 否 | `256` |
| `batchByteSize` | 每批次提交的字节上限 | 否 | `33554432`（32 MB） |
| `writeRetryTimes` | 可恢复连接异常（断开/读超时）时关闭失效连接、重连并整批重试的次数；仅在未发起 commit 时重试，避免部分提交/重复写入；commit 阶段异常直接失败；数据类错误仍逐条回退；`0` 关闭回退旧行为 | 否 | `3` |
| `writeRetryIntervalMs` | 重连重试前的基础等待毫秒数，按次数指数递增（1×、2×、4×…），单次封顶 60000；`0` 不等待 | 否 | `1000` |
| `emptyAsNull` | 空字符串是否按 `NULL` 写入 | 否 | `false` |

### 2.3 约束限制

- 神通数据库的 JDBC 驱动不是公开的 Maven 依赖，需要把 `com.oscar.Driver` 的 jar 自行放入 `plugin/writer/oscarwriter/libs`。
- `writeMode=update` 仅在 MySQL 系数据源生效，此插件请使用 `insert` 或 `replace`。
- 目前仓库中没有对应的 `oscarreader`，读取方向请用 `rdbmsreader` 或其它插件。
- 注意：`session` 参数只存在于 reader 侧，writer 不支持。
