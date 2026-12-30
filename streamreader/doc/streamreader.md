# DataX streamreader 插件文档

> 该插件源码位于 `streamreader/`，是框架自带的**测试用**数据生成器，不对接任何外部存储。

## 1 快速介绍

streamreader 按配置生成固定条数的假数据，每条记录由 `column` 中声明的常量组成。主要用于：

- 验证 DataX 安装与 job.json 是否正确
- 压测 writer 端的写入能力，而不受源库性能影响
- 编写集成测试

## 2 功能说明

### 2.1 配置样例

```json
{
  "job": {
    "setting": {
      "speed": { "record": 1000 }
    },
    "content": [
      {
        "reader": {
          "name": "streamreader",
          "parameter": {
            "sliceRecordCount": 1000,
            "column": [
              { "type": "long", "value": "1" },
              { "type": "string", "value": "hello" },
              { "type": "bool", "value": "true" }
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

### 2.2 参数说明

| 配置 | 说明 | 是否必须 | 默认值 |
|------|------|----------|--------|
| `sliceRecordCount` | **每个** task 生成的记录条数，必须 ≥ 1 | 是 | - |
| `column` | 列定义数组，每项含 `type` 与 `value` | 是 | - |
| `column[].type` | 列类型，可取 `long` / `string` / `bool` / `double` / `date` / `bytes` | 是 | - |
| `column[].value` | 该列的固定值（字面量） | 是 | - |

### 2.3 约束限制

- 生成的是**常量数据**，所有记录内容完全相同。
- 总记录数 = `sliceRecordCount` × task 数，task 数由 `speed.channel` 决定（缺省 1）；`speed.record`/`speed.byte` 是作业总限速（`>0` 即生效），不决定 task 数。不要按“总条数”理解 `sliceRecordCount`。
