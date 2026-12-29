# ElasticsearchReader

通过 Elasticsearch REST API 从一个索引或别名批量读取文档。每个 Task 用 `_doc` 排序发起搜索，再用最近一次响应的滚动 ID 取下一批，直到返回空数组。适用于离线全量导出，不提供实时订阅或断点续传。

## 示例

下面的配置读取 `orders` 中已支付的订单，依次输出文档 ID、索引名、客户 ID 和金额。

```json
{
  "name": "elasticsearchreader",
  "parameter": {
    "endpoint": "http://localhost:9200",
    "index": "orders",
    "query": {"term": {"paid": true}},
    "column": ["_id", "_index", "customer.id", "amount"],
    "batchSize": 500,
    "scroll": "2m",
    "slices": 1
  }
}
```

## 参数

| 参数 | 必填 | 含义 |
| --- | --- | --- |
| endpoint | 是 | HTTP 或 HTTPS 服务地址，可包含代理路径前缀，不带查询参数、用户信息或片段 |
| index | 是 | 一个具体索引或别名，例如 orders-2026。不支持通配符、逗号分隔的列表或自定义 URL 路径 |
| column | 是 | 按输出顺序给出的非空字段路径数组，要求启用 `_source` |
| query | 否 | Elasticsearch Query DSL 的 query 对象。省略时匹配全部文档。不要传整个 search 请求体 |
| username、password | 否 | 同时配置时使用 HTTP Basic 认证。建议使用 HTTPS，不要把凭据写到 endpoint |
| batchSize | 否 | 每个切片每次请求的文档数，默认 500，可设 1 至 10000，受集群限制 |
| slices | 否 | 默认 1，不切片。大于 1 时创建指定数量的切片任务，最大 1024 |
| scroll | 否 | 每批之间滚动上下文的保留时间，默认 2m，单位为 s、m 或 h |
| connectTimeoutMs | 否 | 连接超时，默认 10000 毫秒 |
| readTimeoutMs | 否 | 单次读取超时，默认 60000 毫秒 |
| maxResponseBytes | 否 | 每批响应体的字节上限，默认 67108864。超过时请降低 batchSize |

## 字段映射

`_id` 和 `_index` 取自命中结果的元数据，`_source` 输出整份文档的 JSON 文本。其他名称相对于 `_source`，例如 `customer.id` 读取 `{"customer":{"id":42}}` 中的 42。点号用作路径分隔符，不支持带点的字面键名或数组下标。

整数、浮点数、布尔值分别转成 DataX Long、Double 和 Bool 列。普通字符串保留原值，包括日期字符串。对象和数组序列化为 JSON 文本。缺失字段和 null 输出空列；中间路径遇到非对象时报错。

## 一致性与失败处理

- 同一个切片使用独立的搜索上下文。多切片并发度受作业 channel 数限制，跨切片无顺序保证。不同切片建立快照的时刻可能不同。需要稳定视图时请使用只读索引或保持单切片。
- 滚动时间要覆盖一批数据的传输和下游写入等待时间。读取超时、分片失败、缺少源文档或响应结构异常会使任务失败。丢失滚动响应时盲目重试可能跳过一页，插件不会自动重试。
- 结束或异常退出时尝试释放最后收到的滚动 ID。如果网络异常导致清理失败，服务端会在保留时间到期后回收上下文。作业重跑会重新开始搜索，请考虑目标端的幂等性。

## 验证

在 JDK 8 和可用的 Docker 环境运行 `./mvnw -pl elasticsearchreader -am test`。集成测试使用 Elasticsearch 8.11.0。未检测到 Docker 时只跳过容器测试。具体协议见 [Elasticsearch 分页和切片文档](https://www.elastic.co/guide/en/elasticsearch/reference/8.11/paginate-search-results.html)。
