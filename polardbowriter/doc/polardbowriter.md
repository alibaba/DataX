# PolarDBOWriter

PolarDBOWriter 使用 `com.aliyun:polardbo-for-cdc:42.7.15.1` 向 PolarDB PostgreSQL 版（兼容 Oracle）的可写节点批量写入。Reader 输出列按位置写入目标列。与 PostgreSQLWriter 一样，支持普通插入及按唯一键更新或忽略冲突行。

## 实现原理

Writer 根据目标列的 JDBC 元数据生成带类型转换的占位符，使用预编译语句批量写入。普通 `insert` 使用公共 RDBMS 写入流程。`upsert` 使用 `INSERT ... ON CONFLICT`，通过 JDBC `getDatabaseProductVersion()` 检查服务端版本。版本低于 9.5 时拒绝 upsert，无法解析版本号时由服务端校验 SQL 语法。默认更新非冲突列，如果全部写入列都是冲突列且没有指定 `updateColumns`，则记录告警并按 `DO NOTHING` 处理。

## 写入示例

目标表可以用以下 SQL 创建

```sql
CREATE TABLE public.orders (id NUMBER(12,0) PRIMARY KEY, amount NUMBER(12,2), created_at DATE);
```

以下作业生成一行数据并写入该表。将连接信息替换为实际值。

```json
{
  "job": {
    "setting": {"speed": {"channel": 1}, "errorLimit": {"record": 0}},
    "content": [{
      "reader": {
        "name": "streamreader",
        "parameter": {
          "column": [{"type": "long", "value": 1}, {"type": "string", "value": "12.34"}],
          "sliceRecordCount": 1
        }
      },
      "writer": {
        "name": "polardbowriter",
        "parameter": {
          "column": ["id", "amount"],
          "connection": [{
            "username": "datax_user",
            "password": "your_password",
            "jdbcUrl": "jdbc:polardb://host:port/database",
            "table": ["public.orders"]
          }]
        }
      }
    }]
  }
}
```

## 参数

| 参数 | 必选 / 默认值 | 说明 |
| --- | --- | --- |
| `connection[].username`、`connection[].password` | 未配置共享账号时必选 | 每个 `connection` 内须成对配置用户名和密码，不同连接可使用不同账号。也可直接在 `parameter` 下与 `connection` 同级配置一对 `username` 和 `password`，供所有连接共用。两种方式二选一，不可混用。账号需要 SELECT 权限以探测目标列，以及 INSERT 权限以写入数据。 |
| `connection[].jdbcUrl` | 必选 | 可写节点的 JDBC URL，使用单个字符串。 |
| `connection[].table` | 必选 | 目标表名数组，可使用 `schema.table`。 |
| `column` | 必选 | 按 Reader 输出顺序列出目标列。使用 `["*"]` 时按表的列顺序写入。需要使用默认值或序列生成的列应从显式列清单中省略。 |
| `writeMode` | 默认 `insert` | 普通插入时，冲突行按脏数据处理。`upsert` 使用 INSERT ... ON CONFLICT，要求目标库支持该语法。 |
| `uniqueIndexColumn` | `upsert` 必选 | 主键或唯一索引列名数组，必须包含在写入列中。 |
| `conflictMode` | 默认 `replace` | `upsert` 遇到冲突时，`replace` 更新已有行（需 UPDATE 权限），`ignore` 跳过该行。 |
| `updateColumns` | 可选 | 冲突时要更新的列名数组，默认更新所有非冲突列。 |
| `driverVersion` | 默认 `42.7.15.1` | 从本插件的 `ext_libs/` 选择驱动。发布包随附此版本，JDBC URL 使用 `jdbc:polardb:` 前缀。 |
| `batchSize` | 默认 2048 | 单批最多写入的行数，取正整数。 |
| `batchByteSize` | 默认 33554432 | 单批数据量的字节阈值，达到行数或字节阈值即提交本批。 |
| `preSql`、`postSql` | 可选 | 写入前、后执行的 SQL 数组，`@table` 替换为目标表名。账号还需要有执行这些 SQL 的权限。 |
| `writeRetryTimes`、`writeRetryIntervalMs` | 默认 3 次、1000 毫秒 | 提交前发生可恢复的连接异常时，重试当前批次，等待时间按次数递增。 |

与社区 PostgreSQLWriter 一样，DataX 会忽略 `session` 配置。需要为每个连接设置 schema 时，可在 JDBC URL 中使用 `currentSchema`，也可以在 `table` 中使用限定表名。

CDC 驱动负责初始化日期格式。Oracle 兼容模式的 `DATE` 按 JDBC `TIMESTAMP` 绑定。写入 `sys.date[]` 时，提供 JSON 数组文本，例如 `["2025-01-02 13:45:06",null]`。Writer 通过 `createArrayOf("timestamp", ...)` 和 `setArray` 绑定，由数据库写入目标列并保留时分秒。支持多维数组，`[]` 表示空数组，整列的 SQL NULL 与数组中的 NULL 元素分别保留。原生 PostgreSQL 日期数组写入 `pg_catalog.date[]`。

例如，按订单主键同步并只更新金额，可在示例的 writer 参数中增加以下配置

```json
{"writeMode": "upsert", "uniqueIndexColumn": ["id"], "updateColumns": ["amount"]}
```

## 类型转换与约束

插件按目标列的 JDBC 类型绑定参数。整数和 NUMBER 使用十进制文本参与转换，DATE、TIMESTAMP 使用日期时间参数，BYTEA、RAW 和 BLOB 使用字节数组，CLOB 使用字符串。兼容 Oracle 的 DATE 可写入时分秒。BIT(n) 使用由 0 和 1 组成的字符串，以保留位数与前导零。

UUID、JSON、JSONB、XML 接受文本。数组接受 JSON 数组文本，如 `["a,b",null]`。geometry 和 geography 接受 EWKT，目标库需要安装 PostGIS。与 PostgreSQLWriter 一样，内置 range 类型仅支持读取，向 range 目标列写入会报错。详见 [PolarDBOReader 类型表](../../polardboreader/doc/polardboreader.md#类型转换)。

## 如何使用其他驱动版本？

将兼容的 CDC 驱动放入 `plugin/writer/polardbowriter/ext_libs/`，文件名使用 `polardbo-for-cdc-<版本号>.jar.candidate`。作业中指定完整的 `driverVersion`。未指定时使用 `plugin.json` 中的 `defaultDriverVersion`。

## 运行读写集成测试

从仓库根目录运行以下命令可验证驱动从 `ext_libs` 加载、字段转换和配置校验。在测试库配置 `POLARDBO_JDBC_URL`、`POLARDBO_USERNAME`、`POLARDBO_PASSWORD` 后，还会验证按 NUMBER 切分、DATE、LOB、NVARCHAR2、TIME 和 upsert 的实库往返。测试库已启用 PostGIS 时，还会核对 geometry 和 geography 的值及 SRID。实库测试使用随机表名，结束时删除测试表。

```bash
./mvnw -pl polardboreader,polardbowriter -am '-Dtest=PolarDBO*Test' -Dsurefire.failIfNoSpecifiedTests=false test
```
