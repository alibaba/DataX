# DataX adbpgwriter 插件文档

> 该插件源码位于 `adbpgwriter/`，对应数据源类型 `adbpg`（AnalyticDB for PostgreSQL）。

## 1 快速介绍

adbpgwriter 实现了向阿里云 AnalyticDB for PostgreSQL 写入数据的能力。

与其它 RDBMS writer 的差异：**不使用 `jdbcUrl`**，而是把连接拆成 `host` / `port` / `database` / `schema` 四段分别配置；支持按 commit 批次提交，并可通过 `parallelNumber` 并发写入。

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
            "username": "root",
            "password": "******",
            "column": ["*"],
            "connection": [
              { "jdbcUrl": ["jdbc:mysql://127.0.0.1:3306/test"], "table": ["t_user"] }
            ]
          }
        },
        "writer": {
          "name": "adbpgwriter",
          "parameter": {
            "username": "adbpg_user",
            "password": "******",
            "host": "gp-xxxxxx.gpdb.rds.aliyuncs.com",
            "port": 3432,
            "database": "adbpg_db",
            "schema": "public",
            "table": "t_user",
            "column": ["*"],
            "insertIgnore": true,
            "commitSize": 1000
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
| `host` | ADB-PG 连接地址 | 是 | - |
| `port` | ADB-PG 端口 | 是 | - |
| `database` | 数据库名 | 是 | - |
| `schema` | schema 名 | 是 | - |
| `username` | 用户名 | 是 | - |
| `password` | 密码 | 是 | - |
| `table` | 目标表名 | 是 | - |
| `column` | 目标列，`["*"]` 表示按源顺序全列写入 | 是 | - |
| `insertIgnore` | 冲突时忽略 | 否 | `true` |
| `ignoreInsert` | 忽略写入（调试用） | 否 | `false` |
| `emptyAsNull` | 空字符串是否按 `NULL` 写入 | 否 | `false` |
| `preSql` | 写入前执行的 SQL 数组 | 否 | - |
| `postSql` | 写入后执行的 SQL 数组 | 否 | - |
| `retryTimes` | 连接重试次数 | 否 | `3` |
| `retryIntervalTime` | 重试间隔（毫秒） | 否 | `1000` |
| `commitSize` | 每批次提交的记录数 | 否 | - |
| `parallelNumber` | 并发写入线程数 | 否 | `4` |
| `shareDataSource` | 并发任务是否共享数据源（连接池） | 否 | `true` |

### 2.3 约束限制

- **不支持 `writeMode`**：该插件只做追加写入，冲突行为由 `insertIgnore` 决定。
- `column` 不使用 `*` 时，源与目标的列顺序必须一致。
- `schema` 必填，不会从 `database` 推断。
