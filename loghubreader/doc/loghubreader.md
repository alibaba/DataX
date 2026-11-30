# DataX loghubreader 插件文档

> 该插件源码位于 `loghubreader/`，对应数据源类型 `loghub`（阿里云日志服务 SLS / LogHub）。

## 1 快速介绍

loghubreader 通过 LogHub SDK 从一个 LogStore 中按时间范围或 shard 拉取日志，每条日志转换成 DataX 的一行记录。支持按 `shard` 指定消费分片，也支持按时间区间批量拉取。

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
          "name": "loghubreader",
          "parameter": {
            "endpoint": "cn-hangzhou.log.aliyuncs.com",
            "accessId": "******",
            "accessKey": "******",
            "project": "my-project",
            "logstore": "my-logstore",
            "batchSize": 1024,
            "column": ["__time__", "__source__", "__topic__", "level", "message"]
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
| `endpoint` | SLS 服务地址 | 是 | - |
| `accessId` | AccessKey ID | 是 | - |
| `accessKey` | AccessKey Secret | 是 | - |
| `project` | Project 名 | 是 | - |
| `logstore` | LogStore 名 | 是 | - |
| `column` | 需要读取的字段，支持 `__time__` / `__source__` / `__topic__` 等系统字段 | 是 | - |
| `batchSize` | 单次拉取的日志条数 | 否 | `1024` |
| `beginDateTime` | 起始时间，格式 `yyyyMMddHHmmss` 或 `yyyy-MM-dd HH:mm:ss` | 否 | - |
| `endDateTime` | 结束时间，格式同上 | 否 | - |
| `beginTimestampMillis` | 起始时间（毫秒时间戳），优先于 `beginDateTime` | 否 | - |
| `endTimestampMillis` | 结束时间（毫秒时间戳） | 否 | - |
| `timeformat` | 解析 `beginDateTime` / `endDateTime` 时使用的时间格式 | 否 | - |
| `topic` | 仅拉取指定 topic 的日志 | 否 | - |
| `source` | 仅拉取指定 source 的日志 | 否 | - |
| `shard` | 指定消费的 shard 编号 | 否 | - |

### 2.3 约束限制

- `beginTimestampMillis` 与 `beginDateTime` 同时配置时，时间戳优先。
- 不配置时间区间会尝试读取该 LogStore 全部可读数据，数据量大时请务必配置区间。
- 日志字段缺失时对应列为 `null`，按需用 `column` 精确裁剪。
