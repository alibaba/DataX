# KingbaseV9Reader 插件文档

---

## 1 快速介绍

KingbaseV9Reader 插件实现了从 KingbaseES V9 数据库读取数据。在底层实现上，KingbaseV9Reader 通过 KingbaseES V9 JDBC 驱动（kingbase8-9.0.0）连接远程 KingbaseES 数据库，执行相应的 SELECT SQL 语句将数据读取出来。

与 kingbaseesreader（基于 V8 驱动）不同，KingbaseV9Reader 面向 KingbaseES V9，**同时支持 pg 兼容模式和 oracle 兼容模式**初始化的数据库实例（兼容模式由数据库初始化时 `initdb --db-compatibility` 参数决定，建库后不可切换）。

## 2 实现原理

KingbaseV9Reader 通过 JDBC 连接器连接到远程 KingbaseES V9 数据库，根据用户配置生成查询 SELECT SQL 语句并发送到数据库，将执行返回的结果使用 DataX 自定义的数据类型拼装为抽象数据集，传递给下游 Writer 处理。

对于用户配置的 Table、Column、Where 信息，KingbaseV9Reader 将其拼接为 SQL 语句发送执行；对于用户配置的 querySql 信息，直接发送执行。

## 3 功能说明

### 3.1 配置样例

配置一个从 KingbaseES V9 数据库同步抽取数据到本地的作业：

```json
{
    "job": {
        "setting": {
            "speed": {
                "byte": 1048576
            }
        },
        "content": [
            {
                "reader": {
                    "name": "kingbasev9reader",
                    "parameter": {
                        "username": "xx",
                        "password": "xx",
                        "column": [
                            "id",
                            "name"
                        ],
                        "splitPk": "id",
                        "connection": [
                            {
                                "table": [
                                    "table"
                                ],
                                "jdbcUrl": [
                                    "jdbc:kingbase8://host:port/database"
                                ]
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

### 3.2 参数说明

* **jdbcUrl**
    * 描述：对端数据库的 JDBC 连接信息，使用 JSON 数组描述，支持一个库填写多个连接地址（依次探测可连接性）。jdbcUrl 必须包含在 connection 配置单元中。格式遵循 KingbaseES 官方规范：`jdbc:kingbase8://host:port/database`，并可附加连接属性。
    * 必选：是
    * 默认值：无

* **username**
    * 描述：数据源的用户名。
    * 必选：是
    * 默认值：无

* **password**
    * 描述：数据源指定用户名的密码。
    * 必选：是
    * 默认值：无

* **table**
    * 描述：所选取的需要同步的表。使用 JSON 数组描述，支持多张表同时抽取（多表需保证同一 schema 结构，插件不检查）。table 必须包含在 connection 配置单元中。
    * 必选：是
    * 默认值：无

* **column**
    * 描述：所配置的表中需要同步的列名集合，使用 JSON 数组描述。支持 `*` 代表所有列、列裁剪、列换序、常量配置（按 KingbaseES 语法，如 `["id", "'hello'::varchar", "true", "2.5::real", "power(2,3)"]`；oracle 兼容模式下常量写法请遵循 Oracle 语法习惯）。**column 必须显式指定，不允许为空！**
    * 必选：是
    * 默认值：无

* **splitPk**
    * 描述：数据分片字段，指定后启动并发任务提升同步效能。推荐使用表主键。**仅支持整型数据切分**，不支持浮点、字符串、日期等其他类型。设置为空则单通道抽取。
    * 必选：否
    * 默认值：空

* **where**
    * 描述：筛选条件，根据指定的 column、table、where 条件拼接 SQL 进行数据抽取，可有效用于业务增量同步。不配置或为空视作全表同步。注意：不可以将 where 条件指定为 `limit 10`，limit 不是 SQL 的合法 where 子句。
    * 必选：否
    * 默认值：无

* **querySql**
    * 描述：自定义筛选 SQL（如多表 join 场景）。配置后插件忽略 table、column、where 配置项。
    * 必选：否
    * 默认值：无

* **fetchSize**
    * 描述：插件和数据库服务器端每次批量数据获取条数，决定网络交互次数，影响抽取性能。该值过大（>2048）可能造成 DataX 进程 OOM。
    * 必选：否
    * 默认值：1024

### 3.3 类型转换

目前 KingbaseV9Reader 支持大部分 KingbaseES V9 类型，类型转换列表如下：

| DataX 内部类型 | KingbaseES 数据类型 |
| -------- | -----  |
| Long     | bigint, bigserial, integer, smallint, serial |
| Double   | double precision, money, numeric, real |
| String   | varchar, char, text, bit, inet, clob |
| Date     | date, time, timestamp |
| Boolean  | bool |
| Bytes    | bytea, blob |

请注意：

* `除上述罗列字段类型外，其他类型均不支持`；money、inet、bit 需用户使用 `a_inet::varchar` 类似的语法转换；
* oracle 兼容模式下，Oracle 风格的 NUMBER、VARCHAR2、CHAR、DATE（含时分秒，映射为 timestamp）、TIMESTAMP、CLOB、BLOB、RAW 等类型按驱动返回的标准 JDBC 类型映射，建议上线前做类型覆盖测试。

## 4 兼容模式说明

KingbaseES V9 数据库有 pg 和 oracle 两种兼容模式，由初始化参数决定，建库后不可切换。KingbaseV9Reader 对两种模式均可读取，读侧行为由 JDBC 驱动返回的标准类型码驱动，与兼容模式无强绑定。若目标实例为 oracle 兼容模式，请注意：

1. Oracle 的 DATE 类型含时分秒，在 KingbaseES 中映射为 timestamp，数据比对时精度需到秒级；
2. oracle 模式无 boolean 类型，涉及布尔语义的列通常以 NUMBER(1) 或 char(1) 表达；
3. 会话级兼容参数（如 `nls_length_semantics`、`ora_style_nls_date_format`）建议在数据库级或用户级配置，插件暂不支持 session 参数注入。

## 5 与 kingbaseesreader 的关系

KingbaseV9Reader 与 kingbaseesreader 相互独立：前者基于 KingbaseES V9 驱动（kingbase8-9.0.0）并针对 V9 双兼容模式验证，后者基于 V8 驱动（kingbase8-8.2.0）。存量 V8 作业继续使用 kingbaseesreader，V9 作业（尤其 oracle 兼容模式）建议使用 kingbasev9reader。
