# YashanDBWriter 插件文档

## 1 快速介绍

YashanDBWriter 插件实现了向崖山数据库（YashanDB）写入数据。在底层实现上，YashanDBWriter 通过 JDBC 连接远程 YashanDB，并执行相应的 SQL 语句写入数据。

YashanDBWriter 支持 `insert`（默认）和 `upsert`（基于崖山原生 `MERGE INTO`）两种写入模式，不包含其他崖山定制逻辑。

## 2 实现原理

YashanDBWriter 通过 JDBC 连接远程 YashanDB，将上游 Reader 传递的数据使用参数化 SQL 批量写入目标表：

- `writeMode=insert`（默认）：

```sql
INSERT INTO schema.table(column1, column2, ...) VALUES(?, ?, ...)
```

- `writeMode=upsert`：

```sql
MERGE INTO schema.table t
USING (SELECT ? AS v1, ? AS v2 FROM dual) s
ON (t.id = s.v1)
WHEN MATCHED THEN UPDATE SET t.name = s.v2
WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.v1, s.v2)
```

## 3 功能说明

### 3.1 配置样例

以 `insert` 模式写入数据到 YashanDB：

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
          "name": "streamreader",
          "parameter": {
            "column": [
              {"value": 1, "type": "long"},
              {"value": "hello", "type": "string"}
            ],
            "sliceRecordCount": 10
          }
        },
        "writer": {
          "name": "yashandbwriter",
          "parameter": {
            "column": ["id", "name"],
            "preSql": ["delete from schema.table"],
            "connection": [
              {
                "username": "username",
                "password": "password",
                "jdbcUrl": "jdbc:yasdb://127.0.0.1:1688/database",
                "table": ["schema.table"]
              }
            ]
          }
        }
      }
    ]
  }
}
```

以 `upsert` 模式写入：匹配列命中时更新，未命中时插入：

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
          "name": "streamreader",
          "parameter": {
            "column": [
              {"value": 1, "type": "long"},
              {"value": "world", "type": "string"}
            ],
            "sliceRecordCount": 10
          }
        },
        "writer": {
          "name": "yashandbwriter",
          "parameter": {
            "column": ["id", "name"],
            "writeMode": "upsert",
            "onConflictColumn": ["id"],
            "updateColumns": ["name"],
            "connection": [
              {
                "username": "username",
                "password": "password",
                "jdbcUrl": "jdbc:yasdb://127.0.0.1:1688/database",
                "table": ["schema.table"]
              }
            ]
          }
        }
      }
    ]
  }
}
```

### 3.2 参数说明

- **jdbcUrl**
  - 描述：目的数据库的 JDBC 连接信息，格式为崖山官方 JDBC URL `jdbc:yasdb://host:port/database_name`。`jdbcUrl` 必须包含在 `connection` 配置单元中。
  - 注意：与 Reader 不同，Writer 在一个数据库上只能配置一个值。
  - 必选：是
  - 默认值：无

- **username**
  - 描述：目的数据库的用户名。配置在 connection 配置单元内，每个 connection 必须成对配置 username 与 password（多个 connection 可使用不同账号）。历史版本支持在 parameter 外层配置一对账号供所有 connection 共用，该方式继续可用，但两种位置二选一、不可混用。
  - 必选：是
  - 默认值：无

- **password**
  - 描述：目的数据库的密码。配置在 connection 配置单元内，与 username 成对配置。
  - 必选：是
  - 默认值：无

- **table**
  - 描述：目的表的表名称，格式如 `schema.table`，支持写入一个或多个表。配置多张表时，必须确保所有表结构保持一致。
  - 崖山数据库标识符规则与 Oracle 类似：不带双引号不区分大小写，带双引号严格区分大小写。请配置的列名、表名与目标库内定义保持一致。
  - 必选：是
  - 默认值：无

- **column**
  - 描述：目的表需要写入数据的字段，字段之间用英文逗号分隔，例如 `["id", "name", "age"]`。写入全部列时可以使用 `["*"]`。配置 `column` 时，列名大小写请与数据库内保持一致。**此配置必须指定，不能留空。**
  - 注意：强烈不建议配置 `["*"]`，目的表字段个数、类型变化时，可能导致任务运行失败。
  - 必选：是
  - 默认值：无

- **writeMode**
  - 描述：写入模式。
    - `insert`：默认值，执行 `INSERT INTO ...`，与 Oracle/KingbaseES 等插件行为一致。
    - `upsert`：执行崖山原生 `MERGE INTO ... WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT ...`。冲突更新要求目标表存在主键或唯一约束，且必须同时配置 `onConflictColumn`。
  - 必选：否
  - 默认值：`insert`

- **onConflictColumn**
  - 描述：`writeMode` 为 `upsert` 时的匹配列，即 `MERGE INTO ... ON (t.col = s.col ...)` 中的列。必须是目标表上主键或唯一约束所包含的列，且必须出现在 `column` 配置中，否则匹配语义无法保证唯一：当源端数据中出现重复的匹配值时会按后写覆盖先写处理，结果不确定。
  - 必选：`writeMode` 为 `upsert` 时必填
  - 默认值：无

- **updateColumns**
  - 描述：`writeMode` 为 `upsert` 且匹配命中时更新的列，生成 `UPDATE SET t.col = s.col`。必须是 `column` 配置中的列。未配置时默认更新全部非匹配列（即 `column` 中除 `onConflictColumn` 以外的列）。
  - 必选：否
  - 默认值：更新全部非匹配列

- **preSql**
  - 描述：写入数据到目的表前执行的语句。如果 SQL 中需要操作目标表，可用 `@table` 表示，执行时会被替换为实际表名。
  - 必选：否
  - 默认值：无

- **postSql**
  - 描述：写入数据到目的表后执行的语句，原理同 `preSql`。
  - 必选：否
  - 默认值：无

- **batchSize**
  - 描述：一次性批量提交的记录数。该值可以极大减少 DataX 与 YashanDB 的网络交互次数，提升吞吐量，但设置过大可能造成运行进程 OOM。
  - 必选：否
  - 默认值：2048

- **batchByteSize**
  - 描述：批量写入的字节数上限，与 `batchSize` 协同控制每次提交的数据量。
  - 必选：否
  - 默认值：33554432

- **emptyAsNull**
  - 描述：是否将空字符串作为 `NULL` 写入数据库。
  - 必选：否
  - 默认值：false

## 4 类型转换

`yashandbwriter` 支持大部分崖山数据库内置类型，包括但不限于：

- 数值型：`TINYINT`、`SMALLINT`、`INT/INTEGER`、`BIGINT`、`NUMBER`、`FLOAT`、`DOUBLE`、`BIT`
- 字符型：`CHAR`、`VARCHAR`、`VARCHAR2`、`NCHAR`、`NVARCHAR`
- 日期时间型：`DATE`、`TIME`、`TIMESTAMP`、`TIMESTAMP WITH TIME ZONE`、`TIMESTAMP WITH LOCAL TIME ZONE`、`INTERVAL YEAR TO MONTH`、`INTERVAL DAY TO SECOND`
- 大对象型：`CLOB`、`BLOB`、`NCLOB`
- 其他：`RAW`、`JSON`、`XMLTYPE`、`BOOLEAN`、`ROWID`、`UROWID` 等

崖山数据库与 Oracle 的数据类型高度相似，相关类型说明请以崖山官方文档为准：

- [数据类型](https://doc.yashandb.com/yashandb/23.5/zh/All-Manuals/Development-Guide/SQL-Reference-Manual/Data-Types/00Data-Types.html)
- [标识符](https://doc.yashandb.com/yashandb/23.5/zh/All-Manuals/Development-Guide/SQL-Reference-Manual/Basic-SQL-Elements/Identifiers.html)

## 5 约束限制

- `writeMode` 仅支持 `insert`、`upsert` 两种取值；不支持 MySQL 风格的 `replace`、`ON DUPLICATE KEY UPDATE` 等模式。
- `upsert` 使用崖山原生 `MERGE INTO`，目标表必须存在主键或唯一约束，并需要用户通过 `onConflictColumn` 指定匹配列。
- 不支持通过 `writeMode` 使用崖山 bulk 直载等定制能力。如有相关需求，请使用独立的定制加载工具。

## 6 FAQ

**Q: YashanDBWriter 执行 postSql 报错，数据是否已经写入目标库？**

A: DataX 导入包含 pre、导入、post 三部分，其中任意一环报错作业都会失败。由于 DataX 无法保证这些操作在同一事务内完成，postSql 报错时数据可能已经落入目标端。

**Q: 如何避免部分脏数据影响目标库？**

A: 两种常用方式：一是配置 `preSql` 先清理当天数据再导入；二是先写入临时表，完成后再 `rename` 到正式表。

**Q: 使用 `upsert` 必须注意什么？**

A: 目标表必须有主键或唯一约束，且同一批写入数据中不能存在两条匹配列完全相同的记录；`onConflictColumn` 必须与目标表约束列对应，并包含在 `column` 中。

**Q: 目标表没有主键或唯一约束时，`upsert` 会报错吗？**

A: 不会。`yashandbwriter` 不查询也不校验目标表约束，崖山原生 `MERGE INTO` 语句本身不强制要求主键或唯一约束。此时 `onConflictColumn` 不能保证唯一，匹配语义不确定，建议为目标表创建主键或唯一约束，并让 `onConflictColumn` 与之对应。

**Q: `onConflictColumn` 匹配到目标表多行时会怎样？**

A: 每次写入是以单条源记录构造一条 `MERGE INTO`，`WHEN MATCHED THEN UPDATE` 会更新目标表中所有满足 `ON` 匹配条件的行；若同一匹配值对应多行，这多行会被同一条 MERGE 一起更新。因此 `onConflictColumn` 必须与主键或唯一约束列对应，确保每次至多命中一行。

**Q: 是否支持崖山数据库 MySQL 模式？**

A: `yashandbwriter` 当前仅支持崖山数据库原生模式，暂不支持 MySQL 兼容模式。
