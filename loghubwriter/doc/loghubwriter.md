# DataX loghubwriter 插件文档

> 该插件源码位于 `loghubwriter/`，对应数据源类型 `loghub`（阿里云日志服务 SLS / LogHub）。

## 1 快速介绍

loghubwriter 把 DataX 的记录逐条转换为 LogHub 日志并写入指定 LogStore，支持指定 topic、source 与按 key 哈希分布到 shard。

## 2 功能说明

### 2.1 配置样例

```json
{
  "job": {
    "setting": {
      "speed": { "channel": 2 },
      "errorLimit": { "record": 0 }
    },
    "content": [
      {
        "reader": {
          "name": "mysqlreader",
          "parameter": {
            "username": "root",
            "password": "******",
            "column": ["id", "level", "message", "log_time"],
            "connection": [
              { "jdbcUrl": ["jdbc:mysql://127.0.0.1:3306/test"], "table": ["t_log"] }
            ]
          }
        },
        "writer": {
          "name": "loghubwriter",
          "parameter": {
            "endpoint": "cn-hangzhou.log.aliyuncs.com",
            "accessId": "******",
            "accessKey": "******",
            "project": "my-project",
            "logstore": "my-logstore",
            "topic": "app-log",
            "time": "log_time",
            "column": ["id", "level", "message"]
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
| `endpoint` | SLS 服务地址 | 是 | - |
| `accessId` | AccessKey ID | 是 | - |
| `accessKey` | AccessKey Secret | 是 | - |
| `project` | Project 名 | 是 | - |
| `logstore` | LogStore 名 | 是 | - |
| `column` | 写入日志的字段列表 | 是 | - |
| `topic` | 写入时使用的 topic | 否 | 空 topic |
| `source` | 写入时使用的 source | 否 | 空 source |
| `time` | 指定哪一列作为日志时间，不配置则用写入时刻 | 否 | - |
| `timeformat` | 解析 `time` 列使用的时间格式 | 否 | - |
| `batchSize` | 单次批量提交的日志条数 | 否 | `1024` |
| `hashKey` | 按该列的值哈希决定写入哪个 shard，用于保证同 key 顺序 | 否 | - |

### 2.3 约束限制

- `column` 中列的顺序即日志字段顺序，与 source 端保持一致。
- 不配置 `hashKey` 时日志按轮询方式分布到各 shard，同一条业务数据可能乱序。
