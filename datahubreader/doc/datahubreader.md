# DataX datahubreader 插件文档

> 该插件源码位于 `datahubreader/`，对应数据源类型 `datahub`（阿里云 DataHub）。

## 1 快速介绍

datahubreader 从 DataHub 的某个 Topic 按时间区间或 shard 拉取数据，每条记录转换为 DataX 的一行。适用于把 DataHub 当作流式缓冲层、再批量落地到离线存储的场景。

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
          "name": "datahubreader",
          "parameter": {
            "endpoint": "dh-cn-hangzhou.aliyuncs.com",
            "accessId": "******",
            "accessKey": "******",
            "project": "my-project",
            "topic": "my-topic",
            "beginDateTime": "2026-11-01 00:00:00",
            "endDateTime": "2026-11-02 00:00:00",
            "batchSize": 1000,
            "column": ["id", "name", "amount"]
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

### 2.2 参数说明

| 配置 | 说明 | 是否必须 | 默认值 |
|------|------|----------|--------|
| `endpoint` | DataHub 服务地址 | 是 | - |
| `accessId` | AccessKey ID | 是 | - |
| `accessKey` | AccessKey Secret | 是 | - |
| `project` | Project 名 | 是 | - |
| `topic` | Topic 名 | 是 | - |
| `column` | 需要读取的字段列表 | 是 | - |
| `beginDateTime` | 起始时间 | 否 | - |
| `endDateTime` | 结束时间 | 否 | - |
| `timeStampUnit` | 时间戳单位 | 否 | - |
| `batchSize` | 单次拉取的记录数 | 否 | - |
| `shardId` | 指定读取的 shard | 否 | 读全部分片 |

### 2.3 约束限制

- 必须配置时间区间，否则会从当前时间开始消费而读不到历史数据。
- 一个 job 只有一个 reader，无法同时按多个 shard 并行拉取，需要提高 `speed.channel` 或拆 job。
