# DataX IoTDB Reader

## 1 快速介绍

`iotdbreader` 使用 IoTDB Java Session 从 IoTDB 2.0.10 读取 Tree 模型或 Table 模型数据，运行环境支持 Java 8。

## 2 实现原理

插件通过 IoTDB 原生 Session 执行查询，将查询结果映射为 DataX Record。Tree 模型按 `device` + `column` 生成查询，Table 模型按 `table` + `column` 生成查询；两种模型都可以改用自定义只读 SQL（`querySql` / `querySqls`）。

## 3 功能说明

### 3.1 Tree 模型配置

不配置自定义 SQL 时，插件根据 `device` 和 `column` 生成 Tree 查询。时间列由 IoTDB 行时间戳提供，不作为测点查询。

```json
{
  "model": "tree",
  "host": "127.0.0.1",
  "port": 6667,
  "username": "root",
  "password": "root",
  "version": "V_1_0",
  "device": "root.cgn.device",
  "column": ["time", "A5STD", "L2RIS014MD"],
  "where": "time > 1700000000000",
  "fetchSize": 10000,
  "queryTimeoutMs": 60000
}
```

`column` 按 DataX Record 的输出顺序列出列名。包含 `time` 时，其位置决定时间戳在输出 Record 中的位置。未配置 `column` 时，插件兼容旧配置 `measurements`，时间戳位置由 `timeColumnPosition` 决定。`column` 可单独配置 `"*"` 读取全部测点。Reader 会将实际输出列名写入 Record metadata，供 IoTDB Writer 做名称匹配。

旧配置仍可使用 `device`、`measurements`、`where` 和 `timeColumnPosition`。配置 `querySql` 或 `querySqls` 后，**`column` 被忽略**，由查询投影决定输出字段和顺序。

Tree 查询返回的列名是完整路径（如 `root.cgn.device.A5STD`）。写入 Record metadata 前，插件会去掉 `device` 前缀；未配置 `device` 时，若所有列都属于同一设备，则去掉该公共设备路径，只保留测点名。跨设备查询或聚合表达式的列名保持原样。

#### 列重命名

IoTDB Writer 按列名匹配输入列，源端与目标端列名不同时（例如 Tree 测点迁到 Table 列），在 `column` 中用 `AS` 指定输出列名即可，Tree 和 Table 模型均适用：

```json
"column": ["time", "s2 as site", "s1 as temperature"]
```

输出 Record 的列名为 `time, site, temperature`，Writer 的 `column` 按这些名称配置。使用 `querySql` 时同样可以在 SQL 中写 `AS`。

### 3.2 Table 模型配置

推荐用 `table` + `column` 描述要读取的列，插件生成 `SELECT time,<column> FROM <table> [WHERE <where>]`。`column` 的含义与 Tree 模型一致：决定输出 Record 的列与顺序，`time` 的位置即时间戳在 Record 中的位置（未写 `time` 时使用 `timeColumnPosition`），也可单独配置 `"*"` 读取全部列。`database` 可选，用作 Table Session 的默认数据库；省略时可在 `table` 或 SQL 中使用限定数据库名。

```json
{
  "model": "table",
  "host": "127.0.0.1",
  "port": 6667,
  "username": "root",
  "password": "root",
  "database": "factory",
  "table": "readings",
  "column": ["time", "site", "temperature"],
  "where": "time >= 1700000000000",
  "fetchSize": 10000,
  "queryTimeoutMs": 60000
}
```

也可以直接提供只读 `querySql` 或 `querySqls`，此时 `table`、`column`、`where` 被忽略，由查询投影决定输出列：

```json
{
  "model": "table",
  "host": "127.0.0.1",
  "port": 6667,
  "username": "root",
  "password": "root",
  "database": "factory",
  "querySql": "SELECT time, site, temperature FROM readings",
  "timeColumnPosition": 0,
  "fetchSize": 10000,
  "queryTimeoutMs": 60000
}
```

### 3.3 Task 切分

- 使用自动生成的查询或单条 `querySql` 时，只产生 **1 个 Task**。
- 配置 `querySqls` 时，**每条语句对应 1 个 Task**，Task 数等于语句条数，与 `channel` 配置无关。若要求查询结果不重不漏，各语句应覆盖互不重叠的数据范围。例如：

```json
"querySqls": [
  "SELECT time, temperature FROM readings WHERE time < 1700000000000",
  "SELECT time, temperature FROM readings WHERE time >= 1700000000000"
]
```

### 3.4 完整 DataX 作业示例

下面示例从 IoTDB Tree 模型读取数据并写入文本文件：

```json
{
  "job": {
    "setting": {"speed": {"channel": 1}},
    "content": [
      {
        "reader": {
          "name": "iotdbreader",
          "parameter": {
            "model": "tree",
            "host": "127.0.0.1",
            "port": 6667,
            "username": "root",
            "password": "root",
            "version": "V_1_0",
            "device": "root.cgn.device",
            "column": ["time", "A5STD", "L2RIS014MD"],
            "where": "time > 1700000000000",
            "timeColumnPosition": 0,
            "fetchSize": 10000
          }
        },
        "writer": {
          "name": "txtfilewriter",
          "parameter": {
            "path": "/tmp/datax",
            "fileName": "iotdb-output",
            "writeMode": "truncate",
            "dateFormat": "yyyy-MM-dd HH:mm:ss"
          }
        }
      }
    ]
  }
}
```

### 3.5 参数说明

| 参数 | 描述 | 必选 | 默认值 |
| --- | --- | --- | --- |
| `model` | IoTDB 模型，可选 `tree` 或 `table`。 | 否 | `tree` |
| `host` | IoTDB RPC 主机地址。 | 是 | 无 |
| `port` | IoTDB RPC 端口。 | 是 | 无 |
| `username` | IoTDB 用户名。 | 是 | 无 |
| `password` | IoTDB 密码。 | 是 | 无 |
| `version` | Tree Session 协议版本。 | 否，仅 Tree 模型 | `V_1_0` |
| `database` | Table Session 默认数据库。 | 否，仅 Table 模型 | 无 |
| `table` | Table 自动查询的表名，可写成 `db.table`。 | 无自定义 SQL 时是，仅 Table 模型 | 无 |
| `column` | 自动查询的输出列名和顺序，可包含 `time`（其位置即时间戳位置），或单独使用 `*`。配置 `querySql`/`querySqls` 时被忽略。 | Table 无自定义 SQL 时是；Tree 与 `measurements` 二选一 | 无 |
| `device` | Tree 自动查询的设备路径。 | 无自定义 SQL 时是，仅 Tree 模型 | 无 |
| `measurements` | 旧 Tree 配置的测点列表，仅当未配置 `column` 时使用。 | 否，兼容旧配置 | 无 |
| `where` | 追加到自动生成查询的过滤条件（Tree 和 Table 均适用）。 | 否 | 无 |
| `querySql` | 单条自定义只读查询。配置后由 SQL 投影确定结果列，`column`、`device`、`table`、`where` 不参与 SQL 生成。 | 与 `querySqls` 二选一 | 无 |
| `querySqls` | 多条自定义只读查询，每条分配一个 Task，Task 数 = 语句条数。 | 与 `querySql` 二选一 | 无 |
| `timeColumnPosition` | 时间戳在 DataX Record 中的位置。自动查询的 `column` 含 `time` 时以 `column` 为准；未写 `time` 或使用自定义 SQL 时使用本参数。 | 否 | `0` |
| `fetchSize` | Session 拉取批次大小。 | 否 | `10000` |
| `queryTimeoutMs` | 查询超时毫秒数。 | 否 | `60000` |

### 3.6 类型转换

| IoTDB 数据类型 | DataX 内部类型 |
| --- | --- |
| BOOLEAN | Bool |
| INT32 | Long |
| INT64、TIMESTAMP | Long |
| FLOAT、DOUBLE | Double |
| STRING、TEXT | String |
| DATE | Date |
| BLOB | Bytes |

IoTDB 返回 null 且查询元数据无法确定字段类型时，该行会进入 DataX 脏数据收集器。

## 4 约束

- `querySql` 和 `querySqls` 应提供只读查询。
- 查询结果含 `time` 列时，时间戳放到 `timeColumnPosition`（或 `column` 中 `time`）指定的 Record 位置；不含 `time` 列的结果（如不带 `GROUP BY` 的聚合查询）不会额外输出时间列。
- `querySqls` 中每条语句对应一个并行 Task，数据范围应由用户自行划分。
- Reader 会把输出列名写入 Record metadata，IoTDB Writer 据此按列名映射。用 `AS` 改名后的列名需与 Writer `column` 中的名称一致。

## 5 测试

执行 `mvn -pl iotdbreader,iotdbwriter -am test` 会运行单元测试和真实 IoTDB 2.0.10 Testcontainers 集成测试。集成测试沿用仓库统一策略 `@Testcontainers(disabledWithoutDocker = true)`：Docker daemon 不可用时自动跳过。
