# DataX IoTDB Writer

## 1 快速介绍

`iotdbwriter` 使用 IoTDB Java Session 向 IoTDB 2.0.10 写入 Tree 模型或 Table 模型数据，运行环境支持 Java 8。插件可用于将 DataX Reader 读取的数据迁移到 IoTDB。

## 2 实现原理

Tree 模型通过 Session 批量写入单个设备的测点数据。Table 模型根据列定义构造 TsFile Tablet，并通过 Table Session 提交。

## 3 功能说明

### 3.1 Tree 模型

Tree 模型使用 `device` 指定设备路径。推荐配置 `column`，按输入 Record 的顺序声明测点名称和 IoTDB 类型。时间列可作为特殊 `time` 项出现在对应位置：

```json
{
  "model": "tree",
  "host": "127.0.0.1",
  "port": 6667,
  "username": "root",
  "password": "root",
  "version": "V_1_0",
  "device": "root.cgn.device",
  "column": [
    {"name": "time", "type": "TIMESTAMP"},
    {"name": "A5STD", "type": "DOUBLE"},
    {"name": "L2RIS014MD", "type": "DOUBLE"}
  ],
  "timeColumnPosition": 0,
  "batchSize": 1000,
  "preSql": []
}
```

未配置 `column` 时继续兼容旧 `measurements` 配置，并按输入 DataX Column 类型推导 IoTDB 类型。Tree `column` 配置的值会按声明类型转换。

### 3.2 Table 模型

Table 模型通过 `table` 指定目标表。目标数据库和表需要预先创建。`database` 可选，用于指定 Table Session 默认数据库。`column` 按输入 Record 的顺序描述表列，TAG、ATTRIBUTE、FIELD 可按任意顺序出现；特殊 `time` 项不配置 category。

```json
{
  "model": "table",
  "host": "127.0.0.1",
  "port": 6667,
  "username": "root",
  "password": "root",
  "database": "factory",
  "table": "readings",
  "column": [
    {"name": "time", "type": "TIMESTAMP"},
    {"name": "site", "type": "STRING", "category": "TAG"},
    {"name": "sensor", "type": "STRING", "category": "ATTRIBUTE"},
    {"name": "temperature", "type": "DOUBLE", "category": "FIELD"}
  ],
  "timeColumnPosition": 0,
  "batchSize": 1000,
  "queryTimeoutMs": 60000,
  "preSql": []
}
```

`column` 中的特殊项 `{"name":"time","type":"TIMESTAMP"}` 表示输入 Record 的时间列。它参与 DataX 列名映射，但不会作为 Tree 测点或 Tablet 普通列创建。未配置该项时，兼容使用 `timeColumnPosition` 指定时间列位置。两者同时出现时，`column` 中 `time` 的位置优先。IoTDB Reader 会传递输出列名，Writer 按列名映射，可自动处理列顺序不同；列名集合不匹配时任务会报错并列出缺失/多余的列；源端与目标端列名不同时，请在 IoTDB Reader 的 `column` 或 `querySql` 中用 `AS` 重命名。其他 Reader 未提供列名 metadata 时，Writer 仍按 Record 顺序处理。

每批输入构造成一个 Tablet 后提交。ATTRIBUTE 与 TAG 组合关联，同一 TAG 组合的记录应提供一致的 ATTRIBUTE 值。

### 3.3 完整 DataX 作业示例

下面示例从 MySQL 读取数据并写入 IoTDB Tree 模型：

```json
{
  "job": {
    "setting": {"speed": {"channel": 1}},
    "content": [
      {
        "reader": {
          "name": "mysqlreader",
          "parameter": {
            "username": "root",
            "password": "your-password",
            "column": ["time", "A5STD", "L2RIS014MD"],
            "connection": [
              {
                "table": ["source_table"],
                "jdbcUrl": ["jdbc:mysql://127.0.0.1:3306/source_db"]
              }
            ]
          }
        },
        "writer": {
          "name": "iotdbwriter",
          "parameter": {
            "model": "tree",
            "username": "root",
            "password": "root",
            "host": "127.0.0.1",
            "port": 6667,
            "version": "V_1_0",
            "device": "root.cgn.device",
            "column": [
              {"name": "time", "type": "TIMESTAMP"},
              {"name": "A5STD", "type": "DOUBLE"},
              {"name": "L2RIS014MD", "type": "DOUBLE"}
            ],
            "timeColumnPosition": 0,
            "batchSize": 1000,
            "preSql": []
          }
        }
      }
    ]
  }
}
```

### 3.4 参数说明

| 参数 | 描述 | 必选 | 默认值 |
| --- | --- | --- | --- |
| `model` | IoTDB 模型，可选 `tree` 或 `table`。 | 否 | `tree` |
| `host` | IoTDB RPC 主机地址。 | 是 | 无 |
| `port` | IoTDB RPC 端口。 | 是 | 无 |
| `username` | IoTDB 用户名。 | 是 | 无 |
| `password` | IoTDB 密码。 | 是 | 无 |
| `version` | Tree Session 协议版本。 | 否，仅 Tree 模型 | `V_1_0` |
| `device` | Tree 模型目标设备路径。 | 是，仅 Tree 模型 | 无 |
| `column` | Tree 每项配置 `name`、`type`。Table 普通列还需 `category`（TAG/ATTRIBUTE/FIELD，顺序不限）。时间列可配置特殊项 `{"name":"time","type":"TIMESTAMP"}`，不配置时使用 `timeColumnPosition`。 | Table 必选；Tree 与 `measurements` 二选一 | 无 |
| `measurements` | 旧 Tree 配置的测点列表，仅当未配置 `column` 时使用。 | 否，兼容旧配置 | 无 |
| `database` | Table Session 默认数据库。 | 否，仅 Table 模型 | 无 |
| `table` | Table 模型目标表名，表需预先创建。 | 是，仅 Table 模型 | 无 |
| `timeColumnPosition` | 输入 Record 中时间列的位置。配置了 `column` 的特殊 `time` 项时，以该项位置为准。 | 否 | `0` |
| `batchSize` | 每批提交记录数。 | 否 | `1000` |
| `queryTimeoutMs` | Session 超时毫秒数，实际仅用于 Table Session（Tree 模型会校验但不使用）。 | 否 | `60000` |
| `preSql` | 写入前执行的语句，在 Job 的 prepare 阶段**只执行一次**（不随 Task 并发重复执行），使用与 `model` 对应的 Session。 | 否 | 空列表 |

### 3.5 类型转换

旧 Tree `measurements` 配置按 DataX Column 类型推导类型。Tree `column` 和 Table `column` 按声明的 `type` 转换。

| DataX 内部类型 | IoTDB 数据类型 |
| --- | --- |
| LONG | INT64 |
| DOUBLE | DOUBLE |
| STRING | STRING |
| BOOL | BOOLEAN |
| DATE | DATE |
| BYTES | Table 模型 BLOB |

通过 `column` 声明类型时，Tree 模型支持 BOOLEAN、INT32、INT64、TIMESTAMP、FLOAT、DOUBLE、STRING、TEXT 和 DATE；Table 模型在此基础上还支持 BLOB。无法转换或 Record 列数不匹配的记录会进入 DataX 脏数据收集器。

## 4 约束

- Tree 模型写入单个 `device`，输入 Record 必须包含一列时间戳和与 `column` 或 `measurements` 数量一致的测点值。若 Reader 提供列名 metadata，Writer 会按名称映射并校验列集合。
- Table 模型目标表需要预先创建，列名、类型、类别需与表 schema 一致。
- Table 列类别 TAG、ATTRIBUTE、FIELD 的配置顺序不限。时间列为 IoTDB 隐式列，不属于 Tablet schema。
- IoTDB Reader 会在 Record metadata 中携带输出列名。Reader 与 Writer 之间若使用会改变 Record 列数量或顺序的 Transformer，列名 metadata 不会自动更新，应避免这类变换或单独验证最终映射。
- `preSql` 在 Job 阶段只执行一次，执行完成后各 Writer Task 才开始写入。

## 5 测试

执行 `mvn -pl iotdbreader,iotdbwriter -am test` 会运行单元测试和真实 IoTDB 2.0.10 Testcontainers 集成测试。集成测试沿用仓库统一策略 `@Testcontainers(disabledWithoutDocker = true)`：Docker daemon 不可用时自动跳过。
