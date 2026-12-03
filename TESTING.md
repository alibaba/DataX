# DataX 测试体系说明

本文档描述 DataX 的自动化测试建设方案，对应两个阶段：

- **Stage 1：Mockito + JUnit 5 单元测试**（不依赖任何外部环境，PR 必跑）
- **Stage 2：Testcontainers 集成测试**（真实 MySQL / PostgreSQL 容器，CI 单独跑）

---

## 1. 快速开始

本地只需要 JDK 8 + Maven：

```bash
# 单元测试（common / transformer / core）
mvn -pl common,transformer,core -am test

# 只跑某个类
mvn -pl core test -Dtest=TaskGroupContainerTest

# 集成测试（需要本机有 Docker；没有 Docker 时测试会被自动跳过而不是失败）
mvn -pl mysqlreader,mysqlwriter,postgresqlreader,postgresqlwriter -am test \
    -Dtest='**/*IntegrationTest'
```

> Maven 需要能访问仓库依赖（默认使用 `pom.xml` 中配置的阿里云镜像）。

---

## 2. 目录与命名约定

| 约定 | 说明 |
| --- | --- |
| 单元测试 | `src/test/java` 下与被测类同包，类名 `XxxTest` |
| 集成测试 | 类名必须以 `IntegrationTest` 结尾 |
| CI 分流 | 单元测试任务用 `-Dtest='!**/*IntegrationTest'`，集成测试任务用 `-Dtest='**/*IntegrationTest'` |
| 断言 | JUnit 5 断言优先；`org.junit.jupiter.api.Assertions.*` |
| 中文说明 | 测试类/方法使用 `@DisplayName` 描述业务含义 |

仓库中已有的 JUnit 4 用例（如 `core` 的 `TransformerLengthTest`）无需改写：根
`pom.xml` 引入了 `junit-vintage-engine`，它们会在 JUnit Platform 上继续运行。

---

## 3. 依赖与版本策略

版本统一在根 `pom.xml` 的 `<properties>` / `<dependencyManagement>` 中管理：

| 组件 | 版本 | 说明 |
| --- | --- | --- |
| JUnit 5 | 5.10.2 | 通过 `junit-bom` 统一 api/params/engine/platform 版本 |
| junit-vintage-engine | 5.10.2 | 兼容存量 JUnit 4 用例 |
| Mockito | 4.11.0 | **4.x 是最后一个支持 JDK 8 的大版本**，5.x 要求 JDK 11+ |
| mockito-inline | 4.11.0 | 提供 `mockStatic`，用于隔离 `LoadUtil` 等静态工具类 |
| Testcontainers | 1.20.6 | 兼容 JDK 8；内置 docker-java 3.4.1 |
| Surefire | 3.2.5 | 3.x 才支持 JUnit Platform；`argLine` 固定 `-Dapi.version=1.44`（见下） |

所有子模块自动继承 `junit-jupiter` 与 `junit-vintage-engine`（`test` 作用域）；
Mockito / Testcontainers 由需要的模块显式声明，版本仍由根 pom 统一管理。

存量模块兼容性：部分老模块把 `junit:junit` 写死为 `4.11`，而 `junit-vintage-engine` 要求
`4.12+`（否则会报 `Unsupported version of junit:junit: 4.11` 导致测试无法发现）。
本仓库已将 `oceanbasev10reader/writer`、`obhbasereader/writer`、`milvuswriter` 的
`4.11` 声明去掉，改为继承根 pom 的 `${junit-version}`（4.13.1）。

> **Docker API 版本**：docker-java 默认发送 `api.version=1.32`，而较新的 Docker（GitHub 托管
> runner 上是 29.x）要求客户端 API ≥ 1.40，否则 Testcontainers 会判定"找不到 Docker 环境"，
> 集成测试全部被**静默跳过**。因此根 pom 的 surefire 统一加了 `-Dapi.version=1.44`。
> 同时 CI 有一个独立步骤校验 `skipped=0`，避免"全跳过但构建绿色"的假绿。

> 注意：`mockito-junit-jupiter:4.11.0` 会传递 `junit-jupiter-api:5.9.x`，
> 因此根 pom 使用 `junit-bom` 强制对齐到 5.10.x，否则会出现
> `NoClassDefFoundError: org/junit/jupiter/api/io/TempDirFactory` 的测试发现失败。

---

## 4. Stage 1：单元测试覆盖

### 4.1 `common` 模块（84 个用例）

| 测试类 | 覆盖点 |
| --- | --- |
| `ConfigurationTest` | JSON/Map/List 构造、path 寻址、默认值、类型转换、`set/remove`、`getKeys`、`merge`、深拷贝 `clone`、变量占位符替换 |
| `ConfigurationUtilTest` | 敏感字段（password/accessKey…）脱敏且不修改入参 |
| `RangeSplitUtilTest` | 区间切分边界、ASCII 字符串切分、List 切分不重不漏 |
| `StrUtilTest` | 容量格式化、变量替换、中间省略、MD5 |
| `ListUtilTest` | 列重复/子集校验（大小写开关） |
| `FilterUtilTest` | 通配符与正则筛选、去重 |
| `DESCipherTest` | DES 加解密、十六进制互转、非法入参 |
| `ColumnTest` | 六种 `Column` 的类型互转、null 语义、溢出与不支持转换的错误码 |
| `OverFlowUtilTest` | Long/Double 溢出边界 |
| `PerfTraceTest` | 单例、单位格式化、`PerfRecord` 生命周期与汇总 |
| `DataXExceptionTest` | 错误码拼接、异常包装与堆栈输出 |

### 4.2 `core` 模块（121 个用例，含 6 个存量 JUnit 4 用例）

| 测试类 | 覆盖点 |
| --- | --- |
| `JobContainerTest` | **JobContainer**：dryRun 预检查、插件生命周期调用、dryRun 参数注入、限速配置校验（缺 channel 限速、tps 限速等）、channel 数换算 |
| `TaskGroupContainerTest` | **TaskGroupContainer**：reader→channel→writer 数据流转、reader/writer 失败传播、writer failover 重试、空 taskGroup |
| `JobAssignUtilTest` | task 到 taskGroup 的公平分配、channel 均分、资源标识打散、非法入参 |
| `MemoryChannelTest` | push/pull/FIFO、批量读写、`TerminateRecord`、容量校验、阻塞读、统计计数 |
| `BufferedRecordExchangerTest` | 攒批与自动 flush、超大记录记脏数据、shutdown 语义、与真实 channel 联调（Mockito 校验 `Channel`/`TaskPluginCollector` 交互） |
| `DefaultRecordTest` | 列增删改、扩容、byte/memory 统计、`TerminateRecord` 哨兵 |
| `CommunicationTest` / `CommunicationToolTest` | 状态机与合并优先级、失败态保护、指标汇总与快照 |
| `SubstrTransformerTest` / `ReplaceTransformerTest` / `PadTransformerTest` / `DigestTransformerTest` / `FilterTransformerTest` | 各类 transformer 的转换逻辑、null 语义、参数校验、错误码 |
| `TransformerRegistryTest` | 内置 transformer 注册、`dx_` 命名规则、重复注册 |
| `TransformerUtilTest` | JSON transformer 配置解析、`finalParas` 组装、groovy 唯一性与参数校验 |
| `ErrorRecordCheckerTest` | 脏数据条数/百分比阈值及优先级 |
| `TransformerLengthTest`（存量 JUnit 4） | `dx_substr`/`dx_replace` 的长度溢出回归 |

> 关于 `transformer` 模块：该模块只包含 `Transformer` / `ComplexTransformer` 两个接口，
> 所有内置 transformer 的实现位于 `core` 的 `com.alibaba.datax.core.transport.transformer`
> 包中，因此相关单测放在 `core` 模块。

> 存量测试说明：仓库中原先存在一批**直连真实服务**的插件测试（HBase/Phoenix、TDengine、
> OpenTSDB、阿里云 TSDB、Sybase，以及 kuduwriter 里一个带 `main()` 的死代码类），
> 它们把 IP/密码写死在代码里，在没有对应服务的机器上会长时间重试直至失败，**已全部删除**（见 §5.1）。
> 仍有测试依赖 `datax.home` 装配产物（`datax-example-*` 的端到端用例），没有纳入 CI 的单元/集成 Job。

### 4.3 关键设计说明

- **TaskGroupContainer / JobContainer 怎么测**：两者都会通过 `LoadUtil` 加载真实插件 jar。
  单元测试用 Mockito 的 `mockStatic(LoadUtil.class)` 把插件加载替换为内存版假插件
  （见 `TaskGroupContainerTest.FakeReaderTask` / `FakeWriterTask`），从而在不安装插件、
  不依赖 `datax.home` 的情况下验证调度、数据流转、失败传播与 failover 重试。
- **`TaskContainer`**：当前版本（含本仓库）的 DataX 已不存在 `TaskContainer` 类，
  任务调度由 `JobContainer -> JobAssignUtil -> TaskGroupContainer.TaskExecutor` 完成，
  因此对应的测试落在 `JobAssignUtilTest` 与 `TaskGroupContainerTest`。
- 测试中发现的两个存量行为（**未被测试修改**，仅作为护栏记录）：
  - `PerfRecord.end(elapsedNanos)` 依赖先调用 `start()`，否则 `toString()` 会 NPE；
  - `PadTransformer` 的 `padString` 传空串会死循环（测试中未覆盖该用例，避免 CI hang）。

---

## 5. Stage 2：Testcontainers 集成测试

| 模块 | 测试类 | 覆盖点 |
| --- | --- | --- |
| `mysqlreader` | `MysqlReaderIntegrationTest` | 真实 MySQL 8.0.36：`CommonRdbmsReader.Job.init/split` + `Task.startRead`，全表读取与 `where` 过滤，字符串/数值/布尔/日期列映射 |
| `mysqlwriter` | `MysqlWriterIntegrationTest` | 真实 MySQL 8.0.36：`CommonRdbmsWriter.Job.init/prepare/split` + `Task.startWrite`，单条/批量写入、`preSql`，回查数据库校验值 |
| `postgresqlreader` | `PostgresqlReaderIntegrationTest` | 真实 PostgreSQL 14：读取路径同上 |
| `postgresqlwriter` | `PostgresqlWriterIntegrationTest` | 真实 PostgreSQL 14：写入路径同上（需 `stringtype=unspecified`，见下） |
| `tdenginereader` | `TdengineReaderIntegrationTest` | 真实 TDengine：`TDengineReader.Job.init/split` + `Task.startRead`，全表读取、`where`+时间窗过滤、多表读取与 10 种列类型映射 |
| `tdenginewriter` | `TdengineWriterIntegrationTest` | 真实 TDengine：普通表批量写入、超级表自动建子表 + tag、已有子表写入（严格脏数据收集器） |
| `mongodbreader` | `MongodbReaderIntegrationTest` | 真实 MongoDB：全类型读取、`query` 过滤、`split` 分片（collStats/splitVector）后读取并集不重不漏 |
| `mongodbwriter` | `MongodbWriterIntegrationTest` | 真实 MongoDB：全类型写入、`writeMode.isReplace` upsert、`preSql=drop` |
| `mongodbreader` | `MongodbReaderTlsIntegrationTest` | 真实 MongoDB + TLS（`--tlsMode requireTLS`）：`sslMode` 的 two-way / client-authentication / no-authentication 三种取值均能建连读取，TLS 下 `split` 分片不重不漏，缺少证书库与非法 `sslMode` 时报参数错误 |
| `mongodbwriter` | `MongodbWriterTlsIntegrationTest` | 真实 MongoDB + TLS：三种 `sslMode` 下 Job（切分）与 Task（写入）都能建连并正确落库，缺少证书库与非法 `sslMode` 时报参数错误 |
| `mongodbwriter` | `MongodbTlsRoundTripIntegrationTest` | 真实 MongoDB + TLS：同一个容器上先用 `mongodbreader` 读出源集合，再把 Record 交给 `mongodbwriter` 写入目标集合，回查内容一致（验证整条 TLS 链路，而不只是单侧插件） |
| `neo4jwriter` | `Neo4jWriterIntegrationTest` | 真实 Neo4j 5.x：全类型属性节点、关系、借助 apoc 的动态 Label（未加载 apoc 时自动跳过） |
| `dorisreader` | `DorisReaderIntegrationTest` | 真实 Doris 4.1（all-in-one 镜像）：全表读取、`where` 过滤、`splitPk` 切分后各分片并集不重不漏 |
| `iotdbreader` | `IoTDBReaderIntegrationTest` | 真实 IoTDB 1.3.3（`apache/iotdb:1.3.3-standalone`，原生 session/Thrift 6667）：全类型列映射（BOOLEAN/INT32/INT64/FLOAT/DOUBLE/TEXT + DATE）、`where` 过滤、`querySqls` 并行切分后并集不重不漏、不存在的 device 返回空集 |
| `iotdbwriter` | `IoTDBWriterIntegrationTest` | 真实 IoTDB 1.3.3：全类型下发、`batchSize` 分批提交、NULL 列、DATE 列（epoch millis → `LocalDate`）、`preSql` 在 `Task.prepare` 阶段生效（严格脏数据收集器） |
| `ftpreader` | `FtpReaderIntegrationTest` | 真实 vsftpd 与 OpenSSH sftp：`FtpReader.Job.init/prepare/split` + `Task.startRead`，csv/text 解析、目录递归、gzip 解压、空目录报错、`privateKey`/`connectPattern` 配置校验 |
| `ftpwriter` | `FtpWriterIntegrationTest` | 真实 vsftpd 与 OpenSSH sftp：`FtpWriter.Job.init/prepare/split` + `Task.startWrite`，text/csv 写出、csv 转义、gzip/bzip2 压缩、`truncate`/`nonConflict` 分支、`privateKey` 配置校验 |

要点：

- 全部使用 `@Testcontainers(disabledWithoutDocker = true)`，**没有 Docker 时自动跳过**，
  因此开发机 `mvn test` 不会因为缺少 Docker 而失败。
- 容器端口、账号密码全部随机/容器内自建，不依赖任何外部数据库。
- 测试直接驱动 `plugin-rdbms-util` 中的 `CommonRdbmsReader/Writer`，即 MySQL/PostgreSQL
  插件真正复用的代码路径；测试内实现了最小 `Record`/`RecordSender`，无需引入 `datax-core`。
- 写入类测试使用“严格脏数据收集器”（`NoDirtyRecordCollector`）：`CommonRdbmsWriter` 会把写入失败
  当作脏数据吞掉，若用 `mock(TaskPluginCollector.class)` 就会出现“实际没写进去、测试却通过”，
  现在任何脏数据都会直接让用例失败。
- PostgreSQL Writer 的 jdbcUrl 必须带 `stringtype=unspecified`：`CommonRdbmsWriter` 对数值/布尔列
  统一用 `PreparedStatement#setString`，而 pgjdbc 默认按 varchar 发送参数，PostgreSQL 不允许
  varchar 隐式赋给 `bigint`/`double precision`/`boolean`，会报
  `column "id" is of type bigint but expression is of type character varying`。
  这是真实作业配置同样需要满足的前提，测试容器通过 `withUrlParam("stringtype", "unspecified")` 对齐。
- 已知限制：`CommonRdbmsReader/Writer` 存在静态状态（`OriginalConfPretreatmentUtil.DATABASE_TYPE`、
  `INSERT_OR_REPLACE_TEMPLATE` 等），当前按模块串行执行；**如果未来开启 Surefire 并行执行需要额外隔离**。

### 5.1 已删除的“直连真实服务”用例

| 模块 | 删除内容 | 原因 |
| --- | --- | --- |
| `hbase20xsql`-类 | `HbaseSQLHelperTest`、`HbaseSQLReaderTaskTest` | 需真实 HBase/Phoenix 集群，且无稳定可用的轻量镜像 |
| `tdenginereader` / `tdenginewriter` | 13 个测试类 + 全部 `src/test/resources` | 硬编码 `192.168.x.x` 的 TDengine/Mongo/MySQL/OpenTSDB 地址；**已用 Testcontainers 重写** |
| `opentsdbreader` | `OpenTSDBConnectionTest`、`TSDBTest`、`HttpUtilsTest`、`Const` | 需真实 OpenTSDB（内含 HBase），镜像启动重、不稳定；保留纯单测 `TimeUtilsTest` |
| `tsdbreader` / `tsdbwriter` | `TSDBConnectionTest`、`TSDBTest`、`HttpUtilsTest`、`Const` | 需阿里云 TSDB 实例；保留 `tsdbreader` 的 `TimeUtilsTest` |
| `sybasereader` | `SybaseDatabaseUnitTest` | 硬编码 `192.172.172.80` + 密码；SAP ASE 镜像授权/来源不可控 |
| `kuduwriter` | `com/dai/test.java` | 没有 `@Test` 的 `main()` 调试类，不被 Surefire 执行 |

保留的改动：`tdenginereader`/`tdenginewriter` 两个 pom 里原本写死 `surefire 2.12.4`、
`includes=**/*Test.java`、`testFailureIgnore=true`（这也是旧用例在 CI 里“跑了却不算失败”的原因），已删除，改为继承根 pom 的 3.2.5。

### 5.2 各容器方案的已知限制

- **镜像一律固定补丁版本**（`mysql:8.0.36`、`postgres:14.15`、`mongo:4.4`、
  `tdengine:2.6.0.30`、`neo4j:5.9.0`）：浮动 tag 曾导致本地能过、CI 挂起
  （`mysql:8.0` 把默认认证插件切到 `caching_sha2_password`，5.1.x 驱动连不上；
  `postgres:14-alpine` 在 GitHub runner 上出现启动后无日志的挂起）。
- **TDengine**：插件原生 JNI 路径（`jdbc:TAOS://:6030`）需要宿主机安装 `libtaos.so`，容器里没有；
  测试改用 RESTful（`jdbc:TAOS-RS://:6041`）——仍是插件真实 JDBC 代码。
  镜像选 `tdengine/tdengine:2.6.0.30`：`taos-jdbcdriver 2.0.39` 的 REST 解析要求响应带 `status` 字段，
  3.0 已移除该字段会直接 NPE。另外 Reader 的 `buildRecord` 没有 `VARCHAR` 分支，建表列类型需落在
  SMALLINT/TINYINT/INTEGER/BIGINT/FLOAT/DOUBLE/BOOLEAN/TIMESTAMP/BINARY/NCHAR 内。
- **MongoDB**：插件主依赖是 `mongo-java-driver 3.2.2`（只支持到 wire version 4），因此镜像固定
  `mongo:4.4`；MongoDB 5.0+ 会在握手阶段拒绝。Writer 的库名键是 `dbName`（不是 `database`）。
- **MongoDB TLS**：`Mongodb*TlsIntegrationTest` 与 `MongodbTlsRoundTripIntegrationTest` 以
  `--tlsMode requireTLS` 启动容器，并额外加
  `--tlsAllowConnectionsWithoutCertificates`——否则 `no-authentication` /
  `client-authentication` 这两种"客户端不提交证书"的模式会被 mongod 在握手阶段直接拒绝。
  自签证书夹具在仓库根目录 `test-resources/mongo-tls/`（reader 与 writer 共用一份），由该目录下的
  `generate.sh` 生成；JDK8 的 `KeyManagerFactory.init` 不接受 `null` 口令，keyStore 口令必须与
  库口令一致。
- **Neo4j**：容器启动时 `NEO4J_PLUGINS=["apoc"]` 从镜像内 `labs/` 目录安装 apoc；
  若某个镜像没有内置 apoc，动态 Label 用例会通过 `Assumptions` 自动跳过而不是失败。
- **Doris**：用官方 `apache/doris:all-in-one-4.1.5`（FE + BE 合在单容器）。以下四点必须注意：
  1. **只有 BE 的端口需要固定，FE 的可以是随机**。all-in-one 镜像里 BE 把自己注册成
     `127.0.0.1`，Stream Load 时 FE 返回 307，`Location` 是 `127.0.0.1:<BE 的 webserver_port>`；
     测试 JVM 会跟随这个地址再发一次 PUT，所以**宿主端口必须等于 BE 上报的 webserver_port**。
     FE 不被任何重定向引用，随机映射即可，测试里用 `getMappedPort` 取回。
  2. **BE 端口按模块错开**：CI 用 `mvn -T 1C` 并行构建，`dorisreader` 与 `doriswriter` 会同时在跑。
     两者都要固定 BE 端口，因此 reader 用 8040、writer 用 8041，避免
     `Bind for 0.0.0.0:8040 failed: port is already allocated`。覆盖方式：
     `-Ddatax.doris.port.be.http.writer=8042`。
  3. **webserver_port 只能通过 `BE_CONFIG_EXTRA` 改**。BE 的 http 端口由 BE 自己心跳上报，
     `ALTER SYSTEM MODIFY BACKEND ... SET ("http_port"=...)` 是不支持的（Doris 4.1 实测报
     `unknown properties setting for key (http_port)`）。改 `webserver_port` 时必须同时传
     `BE_HTTP_PORT`，否则镜像的 `health_check.sh` 还在探旧端口。
  4. **Reader 的 `password` 必填**：`OriginalConfPretreatmentUtil` 会校验 username/password，
     root 空密码会直接抛 `REQUIRED_VALUE`，所以 Reader 用例建了一个带密码的测试用户
     （Writer 不走这条校验，用 root 空密码即可）。

  另外两处与运行环境相关的处理：
  - **等 BE 真正可用**（`awaitBackendReady`）：镜像 ready 日志只保证「BE 注册且进程活着」，
    建表还需要 BE 上报 `storage_root_path`。否则会看到
    `Failed to find enough backend ... hdd disks count={}`。
  - **放开 pids 上限**：BE 是 C++ 进程，线程数远超容器默认 cgroup `pids.max`（Podman/CI
    上常见 2048），不够时 BE 直接 abort，日志是
    `Check failed: st.ok() [RUNTIME_ERROR]Could not create thread. (error 11)`。
    因此容器设了 `--pids-limit 65536`。
  镜像约 2.3GB（压缩），首拉较慢。

### 5.3 用 Podman 代替 Docker 跑集成测试

Testcontainers 只依赖 Docker API 接口，因此可以直接指向 Podman 的 rootful socket：

```bash
# socket 属主为 root:docker，当前用户需在 docker 组（改完组需重新登录，或临时用 sg docker -c）
export DOCKER_HOST=unix:///run/podman/podman.sock
export TESTCONTAINERS_RYUK_DISABLED=true   # Podman compat API 下 Ryuk 容器常启动失败

mvn -pl mysqlreader,mysqlwriter,postgresqlreader,postgresqlwriter -am test \
    -Dtest='**/*IntegrationTest'
```

实测（Podman 4.3.1 / API 1.41）：**15 个模块共 74 个用例全部真实拉起容器并通过**
（MySQL/PG/TDengine/MongoDB/Neo4j/FTP/SFTP/Doris/IoTDB）。其中 MongoDB 19 个
（明文读写 6 + TLS 单侧 11 + TLS 读写端到端 2），Doris 6 个（`dorisreader` / `doriswriter`
各 3 个），IoTDB 12 个（`iotdbreader` 5 个 / `iotdbwriter` 7 个）。

Podman 4.3 有两点与 Docker 不同，Doris 用例已针对性处理：
- 不解析镜像里的 `HEALTHCHECK`（`inspect` 的 `Config.Healthcheck` 为 null），
  所以 `Wait.forHealthcheck()` 会一直等到超时，改用 entrypoint 的 `cluster is ready` 日志；
- `setPortBindings` 必须由 Testcontainers 自己下发。用
  `withCreateContainerCmdModifier` 手改 `HostConfig` 的 `PortBindings` 时，Testcontainers
  启动后那 5s 的端口映射轮询会超时。

#### 镜像拉取报 `unexpected EOF` 的原因与解决

本机 `docker.io` 被 DNS 解析到 `198.18.0.x`（fake-ip 透明代理段），大层（如 postgres 的 290MB 层）
下载会被代理截断，表现为 `unexpected EOF`；而 `mysql:8.0` 能成功只是碰巧未命中该问题。
镜像站（`docker.m.daocloud.io` 等）解析到真实 IP，不受影响。两种解决方式（均已验证）：

```bash
# 方式 A：用镜像站拉取后打上官方 tag（podman 环境）
CONTAINER_HOST=unix:///run/podman/podman.sock podman --remote pull docker.m.daocloud.io/library/postgres:14.15
CONTAINER_HOST=unix:///run/podman/podman.sock podman --remote tag \
    docker.m.daocloud.io/library/postgres:14.15 docker.io/library/postgres:14.15

# 方式 B（推荐）：让 Testcontainers 自己走镜像站，不改任何测试代码
export TESTCONTAINERS_HUB_IMAGE_NAME_PREFIX=docker.m.daocloud.io/
```

> `/etc/containers/registries.conf.d/999-china-mirrors.conf` 里虽然已配镜像，但 Podman 4.3 的
> compat API 拉取仍会先连 `docker.io`，因此本机需要上述 A/B 之一（CI 上的标准 Docker 不需要）。

注意事项：

- 本机 rootless Podman 不可用（`newuidmap: Operation not permitted`），必须用 rootful `podman.socket`；
- socket 重启瞬间可能出现 `Permission denied`（连接级错误），重试即可；
- Podman 下拉起的容器可以通过 `-Dtest=...` 单个类方式逐步验证，比整个 Job 更省时间。

### 5.4 MongoDB TLS 夹具的位置

`mongodbreader` / `mongodbwriter` 的 TLS 集成测试需要自签证书，夹具统一放在**仓库根目录**
`test-resources/mongo-tls/`（不在模块内，避免两个模块各存一份二进制证书）：

| 文件 | 用途 |
| --- | --- |
| `ca.jks` / `ca.crt` | 测试 CA；`ca.jks` 用作 `trustStorePath` |
| `client.jks` / `client.p12` | 客户端证书与私钥；用作 `keyStorePath` |
| `server.pem` | 服务端证书+私钥+CA 链，挂载给 mongod 的 `--tlsCertificateKeyFile` |
| `generate.sh` | 重新生成全部夹具（口令固定 `changeit`） |

证书仅用于测试，含私钥的文件不入库：`generate.sh` 与文档入库，其余（`ca.*`、`client.*`、
`server.*`）由 `.gitignore` 排除，首次跑测试时 `MongoTlsFixtures` 自动执行 `generate.sh` 生成。
测试通过 `user.dir` 向上查找仓库根目录定位夹具，因此必须以模块目录为工作目录运行
（Maven 默认如此）；打成 jar 后运行不支持。


---

## 6. GitHub Actions

工作流文件：`.github/workflows/test.yml`，触发条件为 `push` / `pull_request`（master、main）与手动触发。

| Job | 命令 | 典型耗时 | 作用 |
| --- | --- | --- | --- |
| `Tests`（唯一 job） | `mvn -B -T 1C clean test` | ~1–3 分钟 | 86 个模块全量编译 + 全部测试（单测与 Testcontainers 集成测试混跑） |

**为什么只有一个 job**：

- `mvn test` 不带 `-pl` 就覆盖全部 86 个模块，编译错误无处可藏；且 `test` 天然包含
  `compile` / `test-compile`，不需要单独的编译 job。
- `-T 1C` 按 CPU 核数并行构建模块依赖图；surefire 默认 `forkCount=1`，**每个模块一个独立 JVM**，
  因此 `CommonRdbmsWriter.BASIC_MESSAGE`、`OriginalConfPretreatmentUtil.DATABASE_TYPE`
  等静态字段在模块之间天然隔离，混跑不会串台。
  ⚠️ 不要用 surefire 的 `<parallel>classes</parallel>`：那是单 JVM 内多线程，会破坏该隔离。
- 单次运行只占 **1 个并发槽**（早期 11 个 job 要占 11 个），排队概率最低。
- job 名字固定为 `Tests`，分支保护只需这一个 required check，不会因矩阵改名而失效。

**关于 `IntegrationTest` 后缀**：现在只作为**可读性约定**（一眼区分集成测试），
不再承担 CI 分流职责。无 Docker 时靠 `@Testcontainers(disabledWithoutDocker = true)`
自动跳过；CI 侧另有守卫校验"集成测试不能全部被跳过"，防止假绿。

本机实测（12 核）：`mvn -B -T 1C clean test` → 88 模块、61 个测试类、**352 个用例全绿**，
Wall Clock **1 分 17 秒**；其中 13 个模块 62 个集成用例 `skipped=0`。

Job 在 `always()` 条件下上传 `**/target/surefire-reports/`，失败时还会上传 Testcontainers 日志。

### 让测试失败阻止 PR 合并

CI 只是"跑测试"，**真正阻止合并需要仓库分支保护规则**（属于 GitHub 仓库设置，不在代码里）：

1. Settings → Branches → Add branch protection rule（或修改 `master` 的规则）；
2. 勾选 **Require status checks to pass before merging**；
3. 把 **`Tests`** 选为必需检查（required status check）——只有这一个。

配置后，任一测试失败都会让 PR 显示红色叉号并无法合并。

---

## 7. 后续可扩展方向

1. 继续为剩余插件补集成测试：HBase/Phoenix、OpenTSDB、SAP ASE（Sybase）、HDFS/OSS、ClickHouse 等
   （前两者容器较重，需要先确认镜像可用性与启动耗时；HDFS 可用 `apache/hadoop` 镜像但配置成本较高）；
2. 在 `surefire` 中开启 `<parallel>` 并行执行，缩短 CI 时间（需先解决 rdbms 静态状态隔离）；
3. 引入 JaCoCo 覆盖率报告并设置最低门槛；
4. 把集成测试拆成独立 Maven Profile（如 `-Pintegration`），便于本地默认跳过。