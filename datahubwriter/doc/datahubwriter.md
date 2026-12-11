# DataX datahubwriter 插件文档

> 该插件源码位于 `datahubwriter/`，对应数据源类型 `datahub`（阿里云 DataHub）。

## 1 快速介绍

datahubwriter 把 DataX 的记录写入 DataHub Topic，支持按 shard 直写或按 key 哈希/顺序分布，带批量提交与失败重试。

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
            "column": ["id", "name", "amount"],
            "connection": [
              { "jdbcUrl": ["jdbc:mysql://127.0.0.1:3306/test"], "table": ["t_order"] }
            ]
          }
        },
        "writer": {
          "name": "datahubwriter",
          "parameter": {
            "endpoint": "dh-cn-hangzhou.aliyuncs.com",
            "accessId": "******",
            "accessKey": "******",
            "project": "my-project",
            "topic": "my-topic",
            "mode": "random",
            "maxCommitSize": 1000,
            "maxRetryCount": 3,
            "column": ["id", "name", "amount"]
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
| `endpoint` | DataHub 服务地址 | 是 | - |
| `accessId` | AccessKey ID | 是 | - |
| `accessKey` | AccessKey Secret | 是 | - |
| `project` | Project 名 | 是 | - |
| `topic` | Topic 名 | 是 | - |
| `column` | 写入的字段列表 | 是 | - |
| `mode` | 写入分布模式，`random`（轮询）或 `sequence`（按 shard 顺序） | 否 | `random` |
| `shardId` | 指定写入的 shard，配置后忽略 `mode` | 否 | - |
| `maxCommitSize` | 单次批量提交的记录数 | 否 | - |
| `maxRetryCount` | 写入失败重试次数 | 否 | - |
| `maxRetryTime` | 重试总时长上限（毫秒） | 否 | - |
| `retryInterval` | 重试间隔（毫秒） | 否 | - |

### 2.3 约束限制

- `sequence` 模式只在写入单个 shard 时保证顺序。
- `column` 的顺序必须与 DataHub Topic 的 schema 一致，否则写入会被拒绝。
