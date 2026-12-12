# YashanDBReader 插件文档

## 1 快速介绍

YashanDBReader 插件实现了从崖山数据库（YashanDB）读取数据。在底层实现上，YashanDBReader 通过 JDBC 连接远程 YashanDB，并执行相应的 SQL 语句将数据从 YashanDB 中 SELECT 出来。

YashanDBReader 与 `oraclereader`、`kingbaseesreader` 保持一致的实现方式：仅作为 `CommonRdbmsReader` 的薄封装，不包含任何崖山定制逻辑，读写行为与二者通用 RDBMS 插件一致。

## 2 实现原理

YashanDBReader 通过 JDBC 连接远程 YashanDB，并根据用户配置生成查询 SELECT SQL 语句并发送到远端，将返回结果使用 DataX 自定义的数据类型拼装为抽象数据集，传递给下游 Writer。

- 使用 `table`、`column`、`where` 配置时，插件负责拼接 SELECT SQL。
- 使用 `querySql` 配置时，插件直接执行用户提供的 SQL。

## 3 功能说明

### 3.1 配置样例

配置一个从 YashanDB 同步抽取数据到本地的作业：

```json
{
  "job": {
    "setting": {
      "speed": {
        "channel": 3
      },
      "errorLimit": {
        "record": 0,
        "percentage": 0.02
      }
    },
    "content": [
      {
        "reader": {
          "name": "yashandbreader",
          "parameter": {
            "column": ["id", "name"],
            "splitPk": "id",
            "connection": [
              {
                "username": "username",
                "password": "password",
                "table": ["schema.table"],
                "jdbcUrl": ["jdbc:yasdb://127.0.0.1:1688/database"]
              }
            ]
          }
        },
        "writer": {
          "name": "streamwriter",
          "parameter": {
            "print": true
          }
        }
      }
    ]
  }
}
```

配置一个自定义 SQL 的同步任务：

```json
{
  "job": {
    "setting": {
      "speed": {
        "channel": 1
      }
    },
    "content": [
      {
        "reader": {
          "name": "yashandbreader",
          "parameter": {
            "connection": [
              {
                "username": "username",
                "password": "password",
                "querySql": ["select id, name from schema.table where id < 10"],
                "jdbcUrl": ["jdbc:yasdb://127.0.0.1:1688/database"]
              }
            ]
          }
        },
        "writer": {
          "name": "streamwriter",
          "parameter": {
            "print": true,
            "encoding": "UTF-8"
          }
        }
      }
    ]
  }
}
```

### 3.2 参数说明

- **jdbcUrl**
  - 描述：对端数据库的 JDBC 连接信息，使用 JSON 数组描述，支持一个库填写多个连接地址。DataX 会依次探测 IP 可用性，直到选择一个合法 IP。全部失败则报错。`jdbcUrl` 必须包含在 `connection` 配置单元中。
  - YashanDB JDBC URL 格式参考官方文档：`jdbc:yasdb://host:port/database_name`。
  - 必选：是
  - 默认值：无

- **username**
  - 描述：数据源的用户名。配置在 connection 配置单元内，每个 connection 必须成对配置 username 与 password（多个 connection 可使用不同账号）。历史版本支持在 parameter 外层配置一对账号供所有 connection 共用，该方式继续可用，但两种位置二选一、不可混用。
  - 必选：是
  - 默认值：无

- **password**
  - 描述：数据源指定用户名的密码。配置在 connection 配置单元内，与 username 成对配置。
  - 必选：是
  - 默认值：无

- **table**
  - 描述：需要同步的表，使用 JSON 数组描述，支持多张表同时抽取。配置多张表时，用户需保证这些表结构一致。`table` 必须包含在 `connection` 配置单元中。
  - 表名可以带 schema，例如 `SYS.TEST`。崖山数据库标识符规则与 Oracle 类似：不带双引号时大小写不敏感，带双引号时严格区分大小写。请配置的列名、表名与库内定义保持一致。
  - 必选：是（与 `querySql` 二选一）
  - 默认值：无

- **column**
  - 描述：需要同步的列集合，使用 JSON 数组描述。用户可以使用 `*` 表示全部列，例如 `["*"]`。当且仅当使用 `querySql` 模式时，此配置可省略。
  - 必选：是（`querySql` 模式除外）
  - 默认值：无

- **splitPk**
  - 描述：切分键。DataX 会根据该字段将任务切分为多个并发 Task。推荐使用表主键，因为主键通常是均匀分布的整数类型，切分时能避免数据倾斜。
  - 仅支持整型数据切分，不支持字符串、浮点、日期等类型。如果用户配置了其他类型，DataX 会报错。
  - `querySql` 模式下此配置无效。
  - 必选：否
  - 默认值：无

- **splitFactor**
  - 描述：切分放大倍数。单表期望切分份数 = ceil(channel 数 / 表总数) × splitFactor，设为 1 不放大。仅 table 模式、配置 `splitPk`、单 connection 单表时生效，实际份数可能更少；多 connection 各单表时倍数累乘，分库分表建议设 1。
  - 必选：否
  - 默认值：5

- **where**
  - 描述：筛选条件。`yashandbreader` 根据指定的 `column`、`table`、`where` 拼接 SQL。`querySql` 模式下此配置无效。
  - 必选：否
  - 默认值：无

- **querySql**
  - 描述：在部分业务场景中，`where` 不能满足筛选条件，此时可以使用自定义 SQL 完成数据抽取。配置后，`yashandbreader` 直接执行该 SQL，`table`、`column`、`where`、`splitPk` 等配置将被忽略。
  - `querySql` 必须包含在 `connection` 配置单元中。
  - 必选：是（与 `table` 二选一）
  - 默认值：无

- **fetchSize**
  - 描述：JDBC 每次从数据库读取的记录条数。该值可以显著影响读取性能，请根据数据库与网络情况合理设置。
  - 必选：否
  - 默认值：1024

## 4 类型转换

`yashandbreader` 支持大部分崖山数据库内置类型，包括但不限于：

- 数值型：`TINYINT`、`SMALLINT`、`INT/INTEGER`、`BIGINT`、`NUMBER`、`FLOAT`、`DOUBLE`、`BIT`
- 字符型：`CHAR`、`VARCHAR`、`VARCHAR2`、`NCHAR`、`NVARCHAR`
- 日期时间型：`DATE`、`TIME`、`TIMESTAMP`、`TIMESTAMP WITH TIME ZONE`、`TIMESTAMP WITH LOCAL TIME ZONE`、`INTERVAL YEAR TO MONTH`、`INTERVAL DAY TO SECOND`
- 大对象型：`CLOB`、`BLOB`、`NCLOB`
- 其他：`RAW`、`JSON`、`XMLTYPE`、`BOOLEAN`、`ROWID`、`UROWID` 等

DataX 内部类型与常见数据库类型的映射关系请参考 DataX 通用 RDBMS 插件文档。崖山数据库与 Oracle 的数据类型高度相似，相关类型说明请以崖山官方文档为准：

- [数据类型](https://doc.yashandb.com/yashandb/23.5/zh/All-Manuals/Development-Guide/SQL-Reference-Manual/Data-Types/00Data-Types.html)
- [标识符](https://doc.yashandb.com/yashandb/23.5/zh/All-Manuals/Development-Guide/SQL-Reference-Manual/Basic-SQL-Elements/Identifiers.html)

## 5 约束限制

- `splitPk` 仅支持整型字段。
- `querySql` 模式下使用自定义 SQL 自行保证查询正确性。
- 崖山数据库在无双引号时会把标识符按不区分大小写处理，建议列名、表名与建表语句保持一致，避免大小写不匹配。

## 6 FAQ

**Q: YashanDBReader 报 ORA 风格错误（YAS-xxxxx）如何处理？**

A: 崖山数据库错误码以 `YAS-` 开头。请根据具体错误码查询崖山官方文档，常见原因包括对象不存在、权限不足、SQL 语法不正确等。

**Q: 是否支持崖山数据库 MySQL 模式？**

A: `yashandbreader` 面向崖山数据库原生模式。崖山 MySQL 兼容模式请使用 DataX 的 MySQL 系列插件。

**Q: 可以配置 `session` 参数吗？**

A: 本插件保持与 `kingbaseesreader`、`oraclereader` 一致的通用实现，未提供额外的 `session` 参数。如需会话级设置，请通过 `querySql` 或崖山 JDBC URL 参数处理。
