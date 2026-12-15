# PolarDBOReader

PolarDBOReader 通过 PolarDB CDC JDBC 驱动读取 PolarDB PostgreSQL 版（兼容 Oracle）。可以指定表和列，由 DataX 生成 SELECT，也可以直接提供查询 SQL。插件随包提供 `com.aliyun:polardbo-for-cdc:42.7.15.1`。

## 实现原理

Reader 使用公共 RDBMS 读取流程。表模式下，配置 `splitPk` 后，DataX 按该列的取值范围拆分查询。每个任务通过 JDBC 执行查询，按结果集的列顺序构造 DataX 记录。日期时间数组按元素读取 JDBC 文本，保留时分秒、嵌套结构和 NULL 元素。

## 读取示例

以下作业把 `public.orders` 中符合条件的行输出到控制台。将连接信息、表名和列名替换为实际值。

```json
{
  "job": {
    "setting": {"speed": {"channel": 2}},
    "content": [{
      "reader": {
        "name": "polardboreader",
        "parameter": {
          "column": ["id", "amount", "created_at"],
          "where": "amount > 0",
          "splitPk": "id",
          "connection": [{
            "username": "datax_user",
            "password": "your_password",
            "jdbcUrl": ["jdbc:polardb://host:port/database"],
            "table": ["public.orders"]
          }]
        }
      },
      "writer": {"name": "streamwriter", "parameter": {"print": true}}
    }]
  }
}
```

## 参数

| 参数 | 必选 / 默认值 | 说明 |
| --- | --- | --- |
| `connection[].username`、`connection[].password` | 未配置共享账号时必选 | 每个 `connection` 内须成对配置用户名和密码，不同连接可使用不同账号。也可直接在 `parameter` 下与 `connection` 同级配置一对 `username` 和 `password`，供所有连接共用。两种方式二选一，不可混用。账号需要对源表有 SELECT 权限。 |
| `connection[].jdbcUrl` | 必选 | JDBC URL 字符串数组。同一组中的多个地址用于选择可用连接。 |
| `connection[].table` | 表模式必选 | 表名数组，可使用 `schema.table`。 |
| `column` | 表模式必选 | 按输出顺序列出列名或 SQL 表达式，`["*"]` 读取全部列。 |
| `where` | 可选 | 筛选条件，省略 WHERE 关键字。 |
| `splitPk` | 可选 | 表模式下按一个列的值域并行读取。可选择整数（含 `NUMBER(p,0)`）、ASCII 字符串、日期或时间戳列。单表省略此项时由一个任务读取。 |
| `connection[].querySql` | SQL 模式必选 | 查询语句数组，每条 SQL 独立执行。使用此模式时在 SQL 中指定列和筛选条件，省略 `table`、`column`、`where` 和 `splitPk`。 |
| `fetchSize` | 默认 1000 | 每次从 JDBC 结果集获取的行数，取正整数。读取宽表或大字段时，过大的值可能耗尽内存。 |
| `driverVersion` | 默认 `42.7.15.1` | 与 PostgreSQLReader 一样，从本插件的 `ext_libs/` 选择驱动。发布包随附此版本，JDBC URL 使用 `jdbc:polardb:` 前缀。 |

需要指定 schema 时，可使用 `schema.table` 或在 JDBC URL 中设置 `currentSchema`。与社区 PostgreSQLReader 一样，DataX 会忽略 `session` 配置。配置多个 JDBC URL 时，Reader 会从中选取可用连接。调度器使用的分片主机标记仅解析 MySQL 和 Oracle URL，因此 PolarDB-O 分片沿用默认调度。

例如，自定义 SQL 模式的连接配置可以写成

```json
{
  "connection": [{
    "username": "datax_user",
    "password": "your_password",
    "jdbcUrl": ["jdbc:polardb://host:port/database"],
    "querySql": ["SELECT id, amount FROM public.orders WHERE amount > 0"]
  }]
}
```

## 类型转换

| 数据库类型 | DataX 类型 |
| --- | --- |
| SMALLINT、INTEGER、BIGINT | Long |
| NUMBER、NUMERIC、REAL、DOUBLE PRECISION | Double，定点数以十进制文本传递 |
| CHAR、VARCHAR、VARCHAR2、NVARCHAR2、TEXT、CLOB | String |
| DATE、TIME、TIMESTAMP | Date，兼容 Oracle 的 DATE 保留时分秒 |
| BOOLEAN、BIT | Bool，按 JDBC `getBoolean()` 读取 |
| BYTEA、RAW、BLOB | Bytes |
| UUID、JSON、JSONB、XML、内置 range | String，数据库的文本表示 |
| 数组 | String，JSON 数组文本，保留嵌套、元素中的逗号及 NULL 元素 |
| geometry、geography（PostGIS） | String，含 SRID 的 EWKT（当源值带有 SRID 时） |

与 PostgreSQLReader 一样，直接读取 BOOLEAN 时 SQL NULL 会变为 false，读取多位 BIT(n) 时可能发生布尔转换错误。需要保留 NULL 或完整比特串时，可在 `column` 或 `querySql` 中使用 `enabled::text`、`bits::text` 等表达式按字符串读取。

CDC 驱动负责初始化日期格式。Oracle 兼容模式的 `DATE` 按 JDBC `TIMESTAMP` 读取，保留时分秒；`pg_catalog.date` 按 JDBC `DATE` 读取。`DATE[]` 中的日期时间输出为 JSON 字符串，例如 `["2025-01-02 13:45:06",null]`。

并行任务分别使用独立连接，如果源表在同步期间发生修改，各任务可能看到不同时间的数据。

## 如何使用其他驱动版本？

将兼容的 CDC 驱动放入 `plugin/reader/polardboreader/ext_libs/`，文件名使用 `polardbo-for-cdc-<版本号>.jar.candidate`。作业中指定完整的 `driverVersion`。未指定时使用 `plugin.json` 中的 `defaultDriverVersion`。
