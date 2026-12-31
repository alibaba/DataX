# HttpReader

HttpReader 通过 HTTP 或 HTTPS GET 读取 UTF-8 JSON。一次请求取一页，在内存中解析后按 `column` 顺序发送记录。适用于有稳定排序或游标的离线导出接口。一个接口只拆为一个 Task，增大 channel 数不会重复拉取。

## 页码示例

假设 `GET /orders?state=paid&page=1&limit=100` 返回以下内容，最后一页之后返回空数组。

```json
{"data":{"items":[{"id":42,"customer":{"name":"张三"},"paid":true}]}}
```

```json
{
  "name": "httpreader",
  "parameter": {
    "url": "https://api.example.com/orders?state=paid",
    "headerEnv": {"Authorization": "ORDERS_AUTH"},
    "recordsPath": "data.items",
    "column": [
      {"name": "id", "type": "long"},
      {"name": "customer.name"},
      {"name": "paid", "type": "bool"}
    ],
    "pagination": {
      "pageParam": "page",
      "startPage": 1,
      "sizeParam": "limit",
      "pageSize": 100
    }
  }
}
```

将执行节点环境变量 `ORDERS_AUTH` 设为完整的请求头值，例如 `Bearer <token>`。公开接口可以删除 `headerEnv`。请用 HTTPS 传输凭据，不要将令牌放进 URL 或作业配置。插件不刷新令牌，401 会让任务失败。

## 取数规则

* `url` 必填。可以保留固定查询参数，不支持 URL 内嵌用户信息、片段、跳转或 POST。分页参数名不可重复。
* `recordsPath` 省略时读取根数组。使用点号逐层选取对象中的数组，例如 `data.items`。数组成员必须是对象。路径缺失、类型错误或返回错误对象时任务失败。
* `column` 必填且非空。每项的 `name` 是相对单条记录的点分路径，不支持数组下标或键名中的点。缺失值和 JSON null 输出对应类型的空列。`type` 支持 string（默认，嵌套对象及数组保留为 JSON 文本）、long（十进制整数）、double、bool（true 或 false）。转换失败会终止任务。
* 不配置 `pagination` 时只读一次。页码模式按 `pageParam` 指定的参数名从 `startPage`（默认 1，可设 0）逐页加一，直到空数组。返回条数小于请求值时仍会继续，避免接口自行限制页大小造成漏读。
* 游标模式用下列配置替换示例的 `pagination`。首次请求不带游标，后续将响应根对象中 `meta.next` 的字符串或数字编码后作为查询参数。游标缺失、为 null 或空字符串时结束。空数组仍可携带下一页游标。游标重复则失败。
* 两种分页方式互斥。`sizeParam` 与正整数 `pageSize` 都是可选项，须成对配置。HTTP 204 表示结束。`maxPages` 默认 10000（含结束请求），超限时任务失败。读取过程中源数据变化可能造成页码偏移，请使用稳定快照。

```json
{
  "cursorParam": "after",
  "nextCursorPath": "meta.next",
  "maxPages": 500
}
```

## 请求边界

| 参数 | 默认值 | 含义 |
| --- | ---: | --- |
| connectTimeoutMs | 10000 | 连接超时，毫秒 |
| readTimeoutMs | 30000 | 单次读取超时，毫秒 |
| maxResponseBytes | 8388608 | 每页响应体的字节上限，超限失败 |
| retryTimes | 2 | 当前页额外重试次数，可设 0 至 5 |

只在超时或 HTTP 429、500、502、503、504 时重试。首次等待 250 毫秒，之后逐次翻倍。服务端给出以秒计的 Retry-After 时至少等待指定时间，超过 30 秒或格式不受支持时直接失败。重试发生在该页发送记录之前。解析或写入失败不会在插件内重放已发送的记录，重跑整个作业时请考虑写入端幂等性。
