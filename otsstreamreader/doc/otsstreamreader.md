# DataX otsstreamreader 插件文档

> 该插件源码位于 `otsstreamreader/`，对应数据源类型 `otsstream`（表格存储 Tablestore 的 Stream 通道）。

## 1 快速介绍

otsstreamreader 消费 Tablestore 某张表的 Stream（增量变更日志），把变更记录转换为 DataX 的行。支持单版本与多版本两种语义，并通过一张状态表记录 checkpoint，实现断点续传。

## 2 功能说明

### 2.1 配置样例

```json
{
  "job": {
    "setting": {
      "speed": { "channel": 1 },
      "errorLimit": { "record": 0 }
    },
    "content": [
      {
        "reader": {
          "name": "otsstreamreader",
          "parameter": {
            "endpoint": "https://my-instance.cn-hangzhou.ots.aliyuncs.com",
            "accessId": "******",
            "accessKey": "******",
            "instanceName": "my-instance",
            "dataTable": "t_order",
            "statusTable": "datax_status",
            "mode": "MULTI_VERSION",
            "isTimeseriesTable": false,
            "startTimeString": "2026-11-01 00:00:00",
            "endTimeString": "2026-11-02 00:00:00",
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
| `endpoint` | Tablestore 实例地址 | 是 | - |
| `accessId` | AccessKey ID | 是 | - |
| `accessKey` | AccessKey Secret | 是 | - |
| `instanceName` | 实例名 | 是 | - |
| `dataTable` | 需要读取 Stream 的数据表 | 是 | - |
| `statusTable` | 记录消费 checkpoint 的状态表 | 是 | - |
| `column` | 读取的列（含主键列） | 是 | - |
| `mode` | `MULTI_VERSION` 或 `SINGLE_VERSION_AND_UPDATE_ONLY` | 否 | - |
| `isTimeseriesTable` | 数据表是否为时序表 | 否 | `false` |
| `isExportSequenceInfo` | 是否导出 sequenceInfo 列 | 否 | `false` |
| `startTimeString` / `startTimestampMillis` | 起始时间 | 否 | - |
| `endTimeString` / `endTimestampMillis` | 结束时间 | 否 | - |
| `threadNum` | 并发消费线程数 | 否 | - |
| `maxRetries` | 单次请求重试次数 | 否 | - |
| `confSimplifyEnable` | 是否简化配置（省略部分必填项） | 否 | `false` |
| `enableSeekIterator` | 是否允许通过 seek 定位迭代器起点 | 否 | - |
| `enableTableGroupSupport` | 是否支持 Table Group 形态的实例 | 否 | - |

### 2.3 约束限制

- **必须**在 Tablestore 控制台为该表开启 Stream，否则无法读取。
- `statusTable` 会被插件自动创建并读写，需要具备建表与写权限。
- checkpoint 存在状态表中，重置消费位点需要手动清理该表对应记录。
