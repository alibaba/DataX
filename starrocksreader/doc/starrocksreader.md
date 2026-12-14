# DataX starrocksreader 插件文档

> 该插件源码位于 `starrocksreader/`，对应数据源类型 `starrocks`。StarRocks 兼容 MySQL 协议，驱动为 `com.mysql.jdbc.Driver`。

## 1 快速介绍

starrocksreader 通过 JDBC 从 StarRocks 读取数据，配置模型与 `mysqlreader` 一致：支持 `table`（表名/列裁剪）与 `querySql`（自定义查询）两种模式，并可通过 `splitPk` 做数据分片。

## 2 功能说明

### 2.1 配置样例

**table 模式**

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
          "name": "starrocksreader",
          "parameter": {
            "column": ["id", "name", "created_at"],
            "splitPk": "id",
            "connection": [
              {
                "username": "root",
                "password": "******",
                "table": ["t_user"],
                "jdbcUrl": ["jdbc:mysql://127.0.0.1:9030/test"]
              }
            ]
          }
        },
        "writer": {
          "name": "streamwriter",
          "parameter": { "print": true }
        }
      }
    ]
  }
}
```

**querySql 模式**（配置了 `querySql` 时 `table`、`column` 会被忽略）

```json
{
  "reader": {
    "name": "starrocksreader",
    "parameter": {
      "connection": [
        {
          "username": "root",
          "password": "******",
          "querySql": ["select id, name from t_user where created_at >= '2026-01-01'"],
          "jdbcUrl": ["jdbc:mysql://127.0.0.1:9030/test"]
        }
      ]
    }
  }
}
```

### 2.2 参数说明

| 配置 | 说明 | 是否必须 | 默认值 |
|------|------|----------|--------|
| `connection[].username` | 用户名，配置在 connection 内，每个 connection 须与 password 成对配置（不同 connection 可用不同账号；历史外层写法继续可用，两种位置二选一） | 是 | - |
| `connection[].password` | 密码，配置在 connection 内，与 username 成对 | 是 | - |
| `connection[].jdbcUrl` | JDBC 连接串，形如 `jdbc:mysql://host:port/database`（StarRocks 默认 FE 查询端口 9030） | 是 | - |
| `connection[].table` | 表名数组，table 模式必填 | 否 | - |
| `connection[].querySql` | 自定义查询语句数组，配置后 `table`/`column` 失效 | 否 | - |
| `column` | 需要读取的列，`["*"]` 表示全列 | table 模式必填 | - |
| `splitPk` | 用于数据分片的主键列，建议为整型或可比较类型 | 否 | - |
| `splitFactor` | 切分放大倍数：单表期望切分份数 = ceil(channel数/表总数) × splitFactor，设为 1 不放大 | 否 | 5 |
| `fetchSize` | 每次从 ResultSet 拉取的记录数 | 否 | 由驱动决定 |
| `where` | 附加过滤条件（table 模式） | 否 | - |

### 2.3 约束限制

- `splitPk` 只支持能被 `>` / `<` 比较的列，字符串主键分片效果较差。
- `splitFactor` 仅 table 模式、配置 `splitPk`、单 connection 单表时生效，实际份数可能更少；多 connection 各单表时倍数累乘，分库分表建议设 1。
- `querySql` 模式下 DataX 无法拆分任务，并发度受 `speed.channel` 限制。
- 读取大表建议开启 `splitPk` 并把 `speed.channel` 提高到 5 以上。
