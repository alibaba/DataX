# DataX PostgresqlWriter


---


## 1 快速介绍

PostgresqlWriter插件实现了写入数据到 PostgreSQL主库目的表的功能。在底层实现上，PostgresqlWriter通过JDBC连接远程 PostgreSQL 数据库，并执行相应的 insert into ... sql 语句将数据写入 PostgreSQL，内部会分批次提交入库。

PostgresqlWriter面向ETL开发工程师，他们使用PostgresqlWriter从数仓导入数据到PostgreSQL。同时 PostgresqlWriter亦可以作为数据迁移工具为DBA等用户提供服务。


## 2 实现原理

PostgresqlWriter通过 DataX 框架获取 Reader 生成的协议数据，根据你配置生成相应的SQL插入语句


* `insert into...`(当主键/唯一性索引冲突时会写不进去冲突的行)
* `insert into ... on conflict ... do update/do nothing`(配置 `writeMode: upsert` 时，主键/唯一性索引冲突的行按配置更新或忽略，需要 PostgreSQL 9.5 及以上)

<br />

    注意：
    1. 目的表所在数据库必须是主库才能写入数据；整个任务至少需具备 insert into...的权限，是否需要其他权限，取决于你任务配置中在 preSql 和 postSql 中指定的语句。
    2. PostgresqlWriter和MysqlWriter不同，writeMode 仅支持 insert(默认) 与 upsert，不支持 replace/update。


## 3 功能说明

### 3.1 配置样例

* 这里使用一份从内存产生到 PostgresqlWriter导入的数据。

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
                        "column" : [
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
                            },
                            {
                                "value": true,
                                "type": "bool"
                            },
                            {
                                "value": "test",
                                "type": "bytes"
                            }
                        ],
                        "sliceRecordCount": 1000
                    }
                },
                "writer": {
                    "name": "postgresqlwriter",
                    "parameter": {
                        "column": [
                            "id",
                            "name"
                        ],
                        "preSql": [
                            "delete from test"
                        ],
                        "connection": [
                            {
                                "username": "xx",
                                "password": "xx",
                                "jdbcUrl": "jdbc:postgresql://127.0.0.1:3002/datax",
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

    * 描述：目的数据库的 JDBC 连接信息 ,jdbcUrl必须包含在connection配置单元中。

      注意：1、在一个数据库上只能配置一个值。
      2、jdbcUrl按照PostgreSQL官方规范，并可以填写连接附加参数信息。具体请参看PostgreSQL官方文档或者咨询对应 DBA。


  * 必选：是 <br />

  * 默认值：无 <br />

* **username**

  * 描述：目的数据库的用户名。配置在 connection 配置单元内，每个 connection 必须成对配置 username 与 password（多个 connection 可使用不同账号）。历史版本支持在 parameter 外层配置一对账号供所有 connection 共用，该方式继续可用，但两种位置二选一、不可混用。 <br />

  * 必选：是 <br />

  * 默认值：无 <br />

* **password**

  * 描述：目的数据库的密码。配置在 connection 配置单元内，与 username 成对配置。 <br />

  * 必选：是 <br />

  * 默认值：无 <br />

* **table**

  * 描述：目的表的表名称。支持写入一个或者多个表。当配置为多张表时，必须确保所有表结构保持一致。

               注意：table 和 jdbcUrl 必须包含在 connection 配置单元中

  * 必选：是 <br />

  * 默认值：无 <br />

* **column**

  * 描述：目的表需要写入数据的字段,字段之间用英文逗号分隔。例如: "column": ["id","name","age"]。如果要依次写入全部列，使用\*表示, 例如: "column": ["\*"]

               注意：1、我们强烈不推荐你这样配置，因为当你目的表字段个数、类型等有改动时，你的任务可能运行不正确或者失败
                    2、此处 column 不能配置任何常量值

  * 必选：是 <br />

  * 默认值：否 <br />

* **preSql**

  * 描述：写入数据到目的表前，会先执行这里的标准语句。如果 Sql 中有你需要操作到的表名称，请使用 `@table` 表示，这样在实际执行 Sql 语句时，会对变量按照实际表名称进行替换。比如你的任务是要写入到目的端的100个同构分表(表名称为:datax_00,datax01, ... datax_98,datax_99)，并且你希望导入数据前，先对表中数据进行删除操作，那么你可以这样配置：`"preSql":["delete from @table"]`，效果是：在执行到每个表写入数据前，会先执行对应的 delete from 对应表名称 <br />

  * 必选：否 <br />

  * 默认值：无 <br />

* **postSql**

  * 描述：写入数据到目的表后，会执行这里的标准语句。（原理同 preSql ） <br />

  * 必选：否 <br />

  * 默认值：无 <br />

* **batchSize**

	* 描述：一次性批量提交的记录数大小，该值可以极大减少DataX与PostgreSql的网络交互次数，并提升整体吞吐量。但是该值设置过大可能会造成DataX运行进程OOM情况。<br />

	* 必选：否 <br />

	* 默认值：2048 <br />

* **writeRetryTimes**

	* 描述：批量写入遇到**可恢复的连接异常**（如连接被断开、读超时）时，关闭失效连接、重新建连并对当前批次整批重试的次数。默认 `3`（开启）；设为 `0` 关闭，回退到旧版本行为（回滚后逐条写入）。仅在尚未发起 commit 时整批重试（事务未提交，关闭连接后由服务端回滚），不会造成部分提交或重复写入；commit 阶段异常、事务结局未知时为避免重复写入会直接失败。数据类错误（如唯一约束冲突）不触发重连，仍走原有逐条写入回退；重试耗尽仍失败时任务报错，不会静默丢数据。<br />

	* 必选：否 <br />

	* 默认值：3 <br />

* **writeRetryIntervalMs**

	* 描述：`writeRetryTimes` 开启后，每次重连重试前的基础等待间隔（毫秒），按重试次数指数递增（1×、2×、4×…），单次封顶 60000。设为 `0` 表示不等待。<br />

	* 必选：否 <br />

	* 默认值：1000 <br />

* **writeMode**

	* 描述：写入模式。可选值：
		* `insert`：默认值，执行 `insert into`，主键/唯一性索引冲突的行无法写入（作为脏数据处理），与历史版本行为一致。
		* `upsert`：执行 `insert into ... on conflict ...`，冲突行按 `conflictMode` 更新或忽略。需要 PostgreSQL 9.5 及以上版本，低于 9.5 时任务初始化阶段直接报错。必须同时配置 `uniqueIndexColumn`。

	  不支持 `replace`/`update` 等其它取值，配置后任务报错。

	* 必选：否 <br />

	* 默认值：insert <br />

* **uniqueIndexColumn**

	* 描述：`writeMode: upsert` 时的冲突目标列，即 `ON CONFLICT (col1, col2, ...)` 中的列。必须是目标表上主键或唯一约束所包含的列，且必须出现在 `column` 配置中，否则 PostgreSQL 会报 `there is no unique or exclusion constraint matching the ON CONFLICT specification`。配置多张目标表时，每张表都需要存在对应的约束。示例：`"uniqueIndexColumn": ["id"]` <br />

	* 必选：writeMode 为 upsert 时必选 <br />

	* 默认值：无 <br />

* **updateColumns**

	* 描述：`writeMode: upsert` 且冲突时更新（`conflictMode: replace`，默认）时，指定冲突行需要更新的列，生成 `DO UPDATE SET col=excluded.col`。必须是 `column` 配置中的列。示例：`"updateColumns": ["name", "age"]` <br />

	* 必选：否 <br />

	* 默认值：更新全部非冲突列（即 `column` 中除 `uniqueIndexColumn` 以外的列） <br />

* **conflictMode**

	* 描述：`writeMode: upsert` 时的冲突处理策略。可选值：
		* `replace`：默认值，冲突时更新，生成 `ON CONFLICT (uniqueIndexColumn) DO UPDATE SET ...`。
		* `ignore`：冲突时忽略，生成 `ON CONFLICT (uniqueIndexColumn) DO NOTHING`，冲突行保留目的表原值。

	* 必选：否 <br />

	* 默认值：replace <br />

* **driverVersion**

	* 描述：指定本次作业使用的 PostgreSQL 驱动版本。PostgresqlWriter 发布包在插件 `ext_libs/` 目录下携带多个驱动版本（文件名形如 `postgresql-<版本>.jar.candidate`），配置该项后由 DriverLoader 在运行时加载对应版本，无需手工替换 jar。例如 `42.3`、`42.7`。

	* 必选：否 <br />

	* 默认值：plugin.json 中的 `defaultDriverVersion`（当前为 `42.7` 系列） <br />

	> 驱动版本选择优先级：`driverVersion` > `defaultDriverVersion`。`driverVersion` 可只写主版本系列（如 `42.7`，省略第三位小版本号），DriverLoader 按文件名包含匹配自动选用该系列当前携带的小版本（如 `42.7.15`），小版本升级后无需修改作业配置；建议写到能区分候选的粒度（如 `42.7` 而非 `42`）。如需使用发布包未携带的驱动版本，可自行将驱动 jar 放入插件 `ext_libs/` 目录，文件名需包含版本号且以 `.candidate` 结尾（不以 `.jar` 结尾，避免被框架插件初始化时全量加载）。

### 3.3 upsert 配置样例

目的表存在主键/唯一约束时，可用 `writeMode: upsert` 实现"存在则更新、不存在则插入"：

```json
{
    "job": {
        "setting": { "speed": { "channel": 1 } },
        "content": [
            {
                "reader": {
                    "name": "streamreader",
                    "parameter": {
                        "column": [
                            { "value": 1, "type": "long" },
                            { "value": "postgreOk", "type": "string" },
                            { "value": 24, "type": "long" }
                        ],
                        "sliceRecordCount": 10
                    }
                },
                "writer": {
                    "name": "postgresqlwriter",
                    "parameter": {
                        "column": ["id", "name", "age"],
                        "writeMode": "upsert",
                        "uniqueIndexColumn": ["id"],
                        "connection": [
                            {
                                "username": "xx",
                                "password": "xx",
                                "jdbcUrl": "jdbc:postgresql://127.0.0.1:5432/datax",
                                "table": ["test_postgre"]
                            }
                        ]
                    }
                }
            }
        ]
    }
}
```

其中 `test_postgre` 的 `id` 列需为主键或唯一约束列。上述配置生成的写入语句形如（占位符的转型类型随目标表实际列类型变化，下例假设 id/age 为 bigint、name 为 varchar）：

```sql
INSERT INTO test_postgre (id,name,age) VALUES(?::int8,?::varchar,?::int8)
ON CONFLICT (id) DO UPDATE SET name=excluded.name,age=excluded.age
```

只更新部分列时配置 `"updateColumns": ["name"]`；冲突时保留原值（跳过冲突行）时配置 `"conflictMode": "ignore"`。

### 3.4 类型转换

目前 PostgresqlWriter支持大部分 PostgreSQL类型，但也存在部分没有支持的情况，请注意检查你的类型。

下面列出 PostgresqlWriter针对 PostgreSQL类型转换列表:

| DataX 内部类型| PostgreSQL 数据类型    |
| -------- | -----  |
| Long     |bigint, bigserial, integer, smallint, serial |
| Double   |double precision, money, numeric, real |
| String   |varchar, char, text, bit, uuid, json, jsonb, xml, 数组（text[]/int4[] 等）, geometry/geography（PostGIS）|
| Date     |date, time, timestamp |
| Boolean  |bool|
| Bytes    |bytea|

请注意:

* `uuid、json、jsonb 等按字符串原文写入同类型目标列（内部使用 ?::type 强转），NULL/空白值写入目标列 NULL`。
* `数组列需传入 JSON 数组文本（如 ["a,b",null,[1,2]]，与 PostgresqlReader 的数组输出格式一致），无损保留含逗号/引号的元素、NULL 元素与嵌套数组；非法 JSON 会明确报错`。
* `geometry/geography 需传入 EWKT 文本（如 SRID=4326;POINT(1 2)），保留 SRID；geography 内部使用 ST_GeomFromEWKT(?) 绑定，目标库需安装 PostGIS`。
* `range 类型（int4range/int8range/numrange/tsrange/tstzrange/daterange）暂不支持写入，任务会明确报错；请使用数据库函数转换或不同步该字段`。

## 4 性能报告

### 4.1 环境准备

#### 4.1.1 数据特征
建表语句：

 create table pref_test(
     id serial,
     a_bigint bigint,
     a_bit bit(10),
     a_boolean boolean,
     a_char character(5),
     a_date date,
     a_double double precision,
     a_integer integer,
     a_money money,
     a_num numeric(10,2),
     a_real real,
     a_smallint smallint,
     a_text text,
     a_time time,
     a_timestamp timestamp
)

#### 4.1.2 机器参数

* 执行DataX的机器参数为:
	1. cpu: 16核 Intel(R) Xeon(R) CPU E5620  @ 2.40GHz
	2. mem: MemTotal: 24676836kB    MemFree: 6365080kB
	3. net: 百兆双网卡

* PostgreSQL数据库机器参数为:
	D12 24逻辑核  192G内存 12*480G SSD 阵列


### 4.2 测试报告

#### 4.2.1 单表测试报告

| 通道数|  批量提交batchSize | DataX速度(Rec/s)| DataX流量(M/s) | DataX机器运行负载
|--------|--------| --------|--------|--------|--------|
|1| 128 | 9259 | 0.55 | 0.3
|1| 512 | 10869 | 0.653 | 0.3
|1| 2048 | 9803 | 0.589 | 0.8
|4| 128 | 30303 | 1.82 | 1
|4| 512 | 36363 | 2.18 | 1
|4| 2048 | 36363 | 2.18 | 1
|8| 128 | 57142 | 3.43 | 2
|8| 512 | 66666 | 4.01 | 1.5
|8| 2048 | 66666 | 4.01 | 1.1
|16| 128 | 88888 | 5.34 | 1.8
|16| 2048 | 94117 | 5.65 | 2.5
|32| 512 | 76190 | 4.58 | 3

#### 4.2.2 性能测试小结
1. `channel数对性能影响很大`
2. `通常不建议写入数据库时，通道个数 > 32`


## FAQ

***

**Q: PostgresqlWriter 执行 postSql 语句报错，那么数据导入到目标数据库了吗?**

A: DataX 导入过程存在三块逻辑，pre 操作、导入操作、post 操作，其中任意一环报错，DataX 作业报错。由于 DataX 不能保证在同一个事务完成上述几个操作，因此有可能数据已经落入到目标端。

***

**Q: 按照上述说法，那么有部分脏数据导入数据库，如果影响到线上数据库怎么办?**

A: 目前有两种解法，第一种配置 pre 语句，该 sql 可以清理当天导入数据， DataX 每次导入时候可以把上次清理干净并导入完整数据。
第二种，向临时表导入数据，完成后再 rename 到线上表。

***
