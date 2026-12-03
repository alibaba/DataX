# KingbaseV9Writer 插件文档

---

## 1 快速介绍

KingbaseV9Writer 插件实现了写入数据到 KingbaseES V9 主库目的表的功能。在底层实现上，KingbaseV9Writer 通过 KingbaseES V9 JDBC 驱动（kingbase8-9.0.0）连接远程 KingbaseES 数据库，执行相应的 `insert into ...` SQL 语句将数据写入，内部会分批次提交入库。

与 kingbaseeswriter（基于 V8 驱动）不同，KingbaseV9Writer 面向 KingbaseES V9，**同时支持 pg 兼容模式和 oracle 兼容模式**初始化的数据库实例，通过 `compatMode` 参数选择。

## 2 实现原理

KingbaseV9Writer 通过 DataX 框架获取 Reader 生成的协议数据，根据配置生成相应的 SQL 插入语句：

* `insert into...`（当主键/唯一性索引冲突时会写不进去冲突的行，冲突行记录为脏数据）

注意：

1. 目的表所在数据库必须是主库才能写入数据；整个任务至少需具备 `insert into...` 的权限，是否需要其他权限取决于任务配置中 preSql 和 postSql 指定的语句；
2. KingbaseV9Writer 和 MysqlWriter 不同，不支持配置 writeMode 参数。

## 3 功能说明

### 3.1 配置样例

这里以从内存产生数据导入 KingbaseES V9（oracle 兼容模式）为例：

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
                            {
                                "value": "DataX",
                                "type": "string"
                            },
                            {
                                "value": 19880808,
                                "type": "long"
                            },
                            {
                                "value": "1988-08-08 08:08:08",
                                "type": "date"
                            }
                        ],
                        "sliceRecordCount": 1000
                    }
                },
                "writer": {
                    "name": "kingbasev9writer",
                    "parameter": {
                        "username": "xx",
                        "password": "xx",
                        "compatMode": "oracle",
                        "column": [
                            "id",
                            "name"
                        ],
                        "preSql": [
                            "delete from test"
                        ],
                        "connection": [
                            {
                                "jdbcUrl": "jdbc:kingbase8://127.0.0.1:54321/datax",
                                "table": [
                                    "test"
                                ]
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

* **jdbcUrl**
    * 描述：目的数据库的 JDBC 连接信息，必须包含在 connection 配置单元中。注意：在一个数据库上只能配置一个值。格式遵循 KingbaseES 官方规范：`jdbc:kingbase8://host:port/database`，并可附加连接属性。
    * 必选：是
    * 默认值：无

* **username**
    * 描述：目的数据库的用户名。
    * 必选：是
    * 默认值：无

* **password**
    * 描述：目的数据库的密码。
    * 必选：是
    * 默认值：无

* **compatMode**
    * 描述：目的数据库的兼容模式，必须与数据库初始化时的兼容模式一致（`initdb --db-compatibility` 指定，建库后不可切换）。取值：
        * `pg`：pg 兼容模式（默认）。insert 语句使用 `?::type` 显式类型转换占位符，行为与 kingbaseeswriter 一致；
        * `oracle`：oracle 兼容模式。insert 语句使用普通 `?` 占位符，由 KingbaseES V9 驱动按 Oracle 语义绑定参数。
    * 必选：否
    * 默认值：pg

* **table**
    * 描述：目的表的表名称。支持写入一个或者多个表。当配置为多张表时，必须确保所有表结构保持一致。注意：table 和 jdbcUrl 必须包含在 connection 配置单元中。
    * 必选：是
    * 默认值：无

* **column**
    * 描述：目的表需要写入数据的字段集合，使用 JSON 数组描述，例如 `"column": ["id","name","age"]`。如果要依次写入全部列，使用 `*` 表示。注意：1、强烈不推荐 `["*"]`，目的表结构变化时任务可能运行失败；2、column 不能配置任何常量值。
    * 必选：是
    * 默认值：无

* **preSql**
    * 描述：写入数据到目的表前，会先执行这里的标准语句。如果 SQL 中有需要操作到的表名称，请使用 `@table` 表示，实际执行时会按实际表名称替换。
    * 必选：否
    * 默认值：无

* **postSql**
    * 描述：写入数据到目的表后，会执行这里的标准语句（原理同 preSql）。
    * 必选：否
    * 默认值：无

* **batchSize**
    * 描述：一次性批量提交的记录数大小，可极大减少网络交互次数并提升吞吐量。该值设置过大可能会造成 DataX 运行进程 OOM。
    * 必选：否
    * 默认值：2048

### 3.3 类型转换

目前 KingbaseV9Writer 支持大部分 KingbaseES V9 类型，类型转换列表如下：

| DataX 内部类型 | KingbaseES 数据类型 |
| -------- | -----  |
| Long     | bigint, bigserial, integer, smallint, serial |
| Double   | double precision, money, numeric, real |
| String   | varchar, char, text, bit, clob |
| Date     | date, time, timestamp |
| Boolean  | bool |
| Bytes    | bytea, blob |

请注意：

* `除上述罗列字段类型外，其他类型均不支持`；
* oracle 兼容模式下，Oracle 风格的 NUMBER、VARCHAR2、CHAR、DATE、TIMESTAMP、CLOB、BLOB、RAW 等类型建议上线前做类型覆盖测试；
* oracle 兼容模式无 boolean 类型，源端布尔数据建议映射为 NUMBER(1) 或 char(1)；
* Oracle 语义下空字符串等价于 NULL，跨模式迁移时请注意与源端空串语义的比对口径。

## 4 兼容模式说明

KingbaseES V9 数据库有 pg 和 oracle 两种兼容模式，由初始化参数决定，建库后不可切换。`compatMode` 参数用于让插件生成与目的库兼容模式匹配的写入语句：

1. **pg 模式**（默认）：占位符形如 `INSERT INTO test (id, name) VALUES(?::int8, ?::varchar)`，与 kingbaseeswriter 行为一致；
2. **oracle 模式**：占位符形如 `INSERT INTO test (id, name) VALUES(?, ?)`，由 V9 驱动按 Oracle 语义绑定参数，规避 PG 风格 `::` cast 语法在 oracle 模式下的兼容风险。

配置 `compatMode` 前请确认目的库的实际兼容模式（可咨询 DBA 或查询数据库初始化参数），配置错误可能导致写入语句执行失败。

## 5 与 kingbaseeswriter 的关系

KingbaseV9Writer 与 kingbaseeswriter 相互独立：前者基于 KingbaseES V9 驱动（kingbase8-9.0.0）并支持 V9 双兼容模式，后者基于 V8 驱动（kingbase8-8.2.0）且仅按 PG 兼容模式语义构建。存量 V8 作业继续使用 kingbaseeswriter，V9 作业（尤其 oracle 兼容模式）建议使用 kingbasev9writer。

## FAQ

---

**Q: KingbaseV9Writer 执行 postSql 语句报错，那么数据导入到目标数据库了吗？**

A: DataX 导入过程存在三块逻辑：pre 操作、导入操作、post 操作，其中任意一环报错，DataX 作业报错。由于 DataX 不能保证在同一个事务完成上述几个操作，因此有可能数据已经落入到目标端。

**Q: 如果部分脏数据导入数据库影响到线上数据库怎么办？**

A: 目前有两种解法：第一种，配置 pre 语句清理上次导入数据，每次导入前清理干净并导入完整数据；第二种，向临时表导入数据，完成后再 rename 到线上表。

**Q: oracle 兼容模式下需要幂等/合并写入（类似 MERGE INTO）怎么办？**

A: 当前版本与 kingbaseeswriter 一致，仅支持 `insert into`，不支持 writeMode。oracle 兼容模式的增量合并场景可通过 preSql 清理 + 全量写入，或临时表 + rename 的方式规避；MERGE INTO 支持在后续版本规划中。
