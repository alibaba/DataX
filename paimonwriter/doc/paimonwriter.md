# PaimonWriter 插件文档

## 1 快速介绍

PaimonWriter 把 DataX 的数据写入 [Apache Paimon](https://paimon.apache.org/) 表。底层直接使用
Paimon 的 `TableWrite` 接口（`paimon-bundle`），数据文件和 Paimon 元数据（schema / snapshot / manifest）
都落在 `catalogPath` 指向的文件系统上，DataX 进程本身就是写入客户端。

## 2 实现原理

- **file catalog**：`catalogPath` 即 warehouse，库表就是 warehouse 下的目录，不需要任何元数据服务。
- **hive catalog**：`catalogPath` 仍是 warehouse，同时把表登记到 Hive Metastore（`metastoreUri` 或
  `hiveConfDir`）。插件固定使用外表（`table.type=external`），HMS 里只有指向 warehouse 的登记信息。

表在 warehouse 下的布局（由 Paimon 决定，插件只是写入方）：

```
<catalogPath>/
  <databaseName>.db/
    <tableName>/
      schema/                  # 表结构版本
      snapshot/                # 提交点
      manifest/                # manifest 列表与 avro
      <partitionField>=<value>/ # 有 partitionFields 时才有分区目录
        bucket-<n>/*.parquet    # 数据文件
```

**合并（compaction）在写任务内完成。** Paimon 的 `TableWrite` 会在写入进程里起一个
`<线程名>-compaction` 的后台线程（daemon），由 `prepareCommit` 决定是否等待它：

- `writeOption=batch_insert`：全部写完调用一次 `prepareCommit()`，**会等 compaction 结束**，
  合并结果随本次提交一起生效；
- `writeOption=stream_insert`：按 `batchSize` 多次提交，中间批次不等 compaction，
  最后一批用 `prepareCommit(true, ...)` 收尾，保证最后一次合并也有提交机会。

任务结束前一定会 `close()` writer 与 commit，不会把 compaction 线程留在后台。

## 3 功能说明

### 3.1 配置样例（file catalog）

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
          "name": "mysqlreader",
          "parameter": {
            "username": "root",
            "password": "******",
            "column": ["id", "name", "score", "active", "created_at"],
            "connection": [
              {
                "jdbcUrl": ["jdbc:mysql://127.0.0.1:3306/demo?useSSL=false"],
                "table": ["user_info"]
              }
            ]
          }
        },
        "writer": {
          "name": "paimonwriter",
          "parameter": {
            "catalogType": "file",
            "catalogPath": "file:///data/paimon_warehouse",
            "databaseName": "paimon",
            "tableName": "user_info",
            "writeOption": "batch_insert",
            "primaryKey": "id",
            "column": [
              {"name": "id", "type": "bigint"},
              {"name": "name", "type": "string"},
              {"name": "score", "type": "double"},
              {"name": "active", "type": "boolean"},
              {"name": "created_at", "type": "timestamp"}
            ],
            "paimonConfig": {
              "bucket": "2",
              "file.format": "parquet"
            }
          }
        }
      }
    ]
  }
}
```

### 3.2 配置样例（hive catalog + HDFS）

```json
{
  "writer": {
    "name": "paimonwriter",
    "parameter": {
      "catalogType": "hive",
      "catalogPath": "hdfs://nameservice1/paimon/warehouse",
      "databaseName": "paimon",
      "tableName": "user_info",
      "metastoreUri": "thrift://hive-metastore:9083",
      "hadoopConf": {
        "hdfsUser": "hdfs"
      },
      "writeOption": "stream_insert",
      "batchSize": 20000,
      "primaryKey": "dt,id",
      "partitionFields": "dt",
      "column": [
        {"name": "dt", "type": "string"},
        {"name": "id", "type": "bigint"},
        {"name": "name", "type": "string"}
      ]
    }
  }
}
```

### 3.3 参数说明

| 参数 | 必选 | 默认值 | 说明 |
|---|---|---|---|
| `catalogType` | 是 | 无 | `file` 或 `hive`，其它取值直接报错 |
| `catalogPath` | 是 | 无 | warehouse 路径。**必须带 scheme**：`file://`、`hdfs://`、`s3a://`；不带 scheme 会落到本地磁盘 |
| `databaseName` | 是 | 无 | 库名，不存在时插件自动创建（`createDatabase(..., ignoreIfExists=true)`） |
| `tableName` | 是 | 无 | 表名，不存在时按 `column` / `primaryKey` / `partitionFields` / `paimonConfig` 创建 |
| `column` | 是 | 无 | 列定义 `[{"name","type"}]`，用于建表；表已存在时以表结构为准 |
| `primaryKey` | 否 | 无 | 主键列，逗号分隔。有主键时写入是 upsert 语义 |
| `partitionFields` | 否 | 无 | 分区列，逗号分隔。有主键时必须为主键子集 |
| `writeOption` | 是 | 无 | `batch_insert`（一次提交，等 compaction）或 `stream_insert`（每 `batchSize` 行提交，适合大作业/需要增量可见） |
| `batchSize` | 否 | 1000 | 仅 `stream_insert` 生效，每次提交的行数 |
| `overwrite` | 否 | `false` | 仅 `batch_insert` 生效。`true` 为整表覆盖，因此要求 `channel=1` |
| `paimonConfig` | 否 | 无 | 建表参数，原样写入 Paimon 表属性，如 `bucket`、`file.format`、`compaction.*`、`snapshot.*`。**只对新建表生效** |
| `metastoreUri` | hive 必选* | 无 | `thrift://host:9083`，与 `hiveConfDir` 二选一 |
| `hiveConfDir` | hive 必选* | 无 | 含 `hive-site.xml` 的目录，与 `metastoreUri` 二选一 |
| `hadoopConfDir` | 否 | 无 | 含 `core-site.xml`、`hdfs-site.xml` 的目录 |
| `hadoopConf` | 否 | 无 | Hadoop 配置：`hdfsUser`、`coreSitePath`、`hdfsSitePath` 有专门语义，其余键原样进 `Configuration`（S3A 凭据走这里） |
| `haveKerberos` | 否 | `false` | 是否启用 Kerberos，需同时配置 `kerberosPrincipal`、`kerberosKeytabFilePath` |

`hadoopConf` 里的键会真正生效，例如 S3A：

```json
"hadoopConf": {
  "fs.s3a.endpoint": "s3.ap-southeast-1.amazonaws.com",
  "fs.s3a.access.key": "******",
  "fs.s3a.secret.key": "******",
  "fs.s3a.path.style.access": "false",
  "fs.s3a.connection.ssl.enabled": "true"
}
```

**S3A 需要自己补依赖**：插件默认不带 `hadoop-aws`（它会拖进 268MB 的 `aws-java-sdk-bundle`，
插件 libs 体积翻倍）。要用 `s3a://` 请把 `hadoop-aws` 及其传递依赖放进
`plugin/writer/paimonwriter/libs/`，例如：

```bash
mvn dependency:get -Dartifact=org.apache.hadoop:hadoop-aws:3.3.4
mvn dependency:copy-dependencies -DincludeArtifactIds=hadoop-aws,aws-java-sdk-bundle \
    -DoutputDirectory=plugin/writer/paimonwriter/libs
```

### 3.4 类型映射

写入时按 **Paimon 表结构**转换 DataX 内部类型，与作业里的 `column.type` 无关（`column.type` 只用于建表）：

| Paimon 类型 | 接收的 DataX 值 |
|---|---|
| `boolean` | BOOL |
| `tinyint` / `smallint` / `int` / `bigint` | LONG（截断到目标宽度） |
| `float` / `double` | DOUBLE |
| `decimal(p,s)` | DOUBLE / STRING 按 `BigDecimal` 解析，超出精度会**报错**（不会截断写成 NULL） |
| `char(n)` / `varchar(n)` / `string` | STRING |
| `binary` / `varbinary` | BYTES |
| `date` | DATE（写成 epoch day） |
| `time` | STRING，格式 `HH:mm:ss` |
| `timestamp(p)`（无时区） | DATE / DATETIME，按本地**墙钟**解释（不做时区换算） |
| `timestamp_ltz(p)`（带时区） | DATE / DATETIME，转成瞬时 epoch 毫秒写入 |

写入时还有以下校验：

- `tinyint` / `smallint` / `int`：越界**报错**（不再静默截断）；
- `varchar(n)` / `char(n)`：超长**报错**；
- `decimal(p,s)`：超出精度**报错**（不会变 NULL）；
- 列数与表结构不一致：报错；
- 列名与已存在表结构不一致：`Job` 初始化阶段报错。

不支持 `array`、`map`、`row`、`variant` 等复杂类型；`column.type` 里写了不支持的类型会在 Job 初始化阶段报错。

## 4 性能建议

- `channel` 与 `paimonConfig.bucket` 配合：`bucket` 决定表的桶数（必须是正整数），
  每个 channel 写入时由 Paimon 按主键 hash 算桶，**不是**一 writer 一桶的简单对应。
  桶数多些可以更好地摊平多 channel 写入。
  **`bucket=-1`（Paimon 的动态分桶）暂不支持**：当前写入按主键 hash 算桶，动态分桶需要
  另一种 `write(row, bucket)` 调用。若配置了 `bucket=-1`，Job 初始化阶段会直接报错。
- `stream_insert` + 较大的 `batchSize` 可以减小提交频率，但会拉长未提交数据的可见延迟。
- 目标端是 S3 时，`s3a` 的 `fs.s3a.fast.upload`、`fs.s3a.multipart.size` 对吞吐影响较大。

## 5 约束限制

1. **`catalogPath` 必须带 scheme 才安全**。没 scheme 时按当前 JVM 的 `fs.defaultFS` 决定存到哪
   —— 默认是本地磁盘；但环境变量/同 JVM 其它组件设置了 `fs.defaultFS=hdfs://...` 时会写到 HDFS。
   为避免歧义请务必显式写 `file://` / `hdfs://` / `s3a://` 前缀。
2. **`paimonConfig` 只在建表时生效**。表已存在时插件不会 `alter table`，只打一条 WARN；
   需要改表属性请在 Paimon/Spark/Flink 侧执行。
3. **`overwrite=true` 是整表覆盖**，且要求 `channel=1`：多个 channel 各提交一次整表覆盖，
   后提交的会把先提交的覆盖掉。批量导入建议保持默认 `false`（追加）。
4. **compaction 依赖写任务**。任务结束后不会再有 compaction 线程，长期只靠 DataX 写入的表
   建议另外配置 Paimon 的 compaction 作业（Flink/Spark action），或使用 `stream_insert`
   并靠 `paimonConfig` 的 `compaction.*` 调优。
5. **`overwrite=true` 只支持 `batch_insert`**。`stream_insert` 是多次提交，没有整表覆盖语义，
   两者同配会在 Job 初始化阶段报错。
6. **空源 + `overwrite=true` 会被拒绝**。源端失效（查询条件写错、过滤条件为空等）产生的 0 行写入
   不能拿来覆盖目标表，这种配置会直接报错而不是把表清空。
7. **Kerberos 与 `hdfsUser` 都是进程级设置**。
   - `UserGroupInformation.loginUserFromKeytab`（kerberos 分支）会覆盖整个 JVM 的身份。
   - `hadoopConfig.hdfsUser` 通过 `System.setProperty("HADOOP_USER_NAME", ...)` 生效，同样影响整个 JVM。
   需要不同身份时请拆成多个 DataX 进程运行，不要在一个 JVM 里混用。
8. **Hive catalog 需要 Hive 客户端依赖**。插件已带 `hive-metastore` + `hive-common`；若目标 HMS
   版本差异较大，可将匹配的 Hive jar 放进 `plugin/writer/paimonwriter/libs`。
9. **`.pom` / `-tests.jar` 不会被打进 libs**。assembly 已显式排除，避免把测试件带发生产。

## 6 FAQ

**Q：报 `databases not exist`？**
A：老版本插件要求库已存在。当前版本会用 `createDatabase(..., true)` 自动建库；若仍报错，
检查 `catalogPath` 是否写对、当前用户对 warehouse 是否有写权限。

**Q：写 S3 报 `ClassNotFound: S3AFileSystem` / 凭据无效？**
A：两个都要检查。
1. `ClassNotFound: S3AFileSystem` —— 插件默认**不带** `hadoop-aws`，需按 3.3 节把 jar 放进
   `plugin/writer/paimonwriter/libs/`；
2. 凭据无效 —— 确认 `catalogPath` 以 `s3a://` 开头，且 `hadoopConf` 里配了 `fs.s3a.*`（见 3.3 示例）。
   `fs.s3a.path.style.access=true` 用于 MinIO 这类兼容实现。

**Q：作业结束得很快，数据会丢吗？**
A：不会。提交过的数据都在 snapshot 里；compaction 是后台合并，未完成的合并不影响已提交数据的可读性，
其输出文件会成为孤儿文件，由 Paimon 的 orphan 清理回收。

**Q：为什么写完发现目录是 `bucket-2` 而不是按主键分散？**
A：当前版本按表结构（`paimonConfig.bucket` 指定的桶数）由主键 hash 计算桶编号，
每个 channel 都可能写多个桶，这是 Paimon 的设计。早期版本把 `tableBucket` 当成桶编号固定写入，
那种行为已经没有了。

## 7 测试

`paimonwriter` 的测试分两层：

**单元测试 `PaimonRowConverterTest`**（不需要容器）：覆盖类型转换边界——
TIMESTAMP 墙钟语义、DECIMAL 精度溢出报错、INT 越界报错、VARCHAR 长度校验、列错位拦截。

**集成测试 `PaimonWriterIntegrationTest`**（Testcontainers 拉起 MySQL 8.0）：

```bash
export JAVA_HOME=~/app/java/jdk8u442-b06
export PATH=$JAVA_HOME/bin:~/app/java/apache-maven-3.9.9/bin:$PATH
mvn -pl paimonwriter test -Dtest=PaimonWriterIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false
```

集成用例清单：

1. file catalog 批量写入（`batch_insert`）后读回校验；
2. 主键 upsert（`stream_insert` 写同一主键，表里仍是 3 行且值被更新）；
3. `overwrite=true`：先写 id 1~3，再替换源数据为 id 4~6 后再 overwrite，
   断言读回只有 4/5/6（换主键才能区分「覆盖」与「主键去重」）；
4. `overwrite=true` + `channel>1` 在 `split` 阶段直接报错；
5. `overwrite=true` + `stream_insert` 在 Job 初始化阶段直接报错；
6. `overwrite=true` + 空源：拒绝提交，目标表数据保持不变（不会清空）；
7. `paimonConfig.bucket=-1`（动态分桶）在 Job 初始化阶段直接报错。

对象存储（S3A）路径未被容器测试覆盖：本机镜像仓库拉不到 MinIO，仅做了配置项与代码路径校验。
`hadoop-aws` 也不在默认依赖里（见 3.3 节），因此 S3A 属于「自行补依赖后使用」的能力。