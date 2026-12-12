# mysqlbinlogreader

本文为您介绍 mysqlbinlogreader 插件的功能、参数、输出格式与使用限制。

## 1. 功能定位

**增量批读取器**：每个 connection 伪装成 MySQL 从库（COM_BINLOG_DUMP），读取该实例 binlog
`[start, end)` 窗口内的行变更（INSERT / UPDATE_BEFORE / UPDATE_AFTER / DELETE），转成 DataX Record 交给任意 writer。

**无 checkpoint / 位点持久化**：运行中位点只存在于内存与任务日志，中断后不能断点续传——
重启只能从配置起点重放（可能重复）或从 latest 开始（丢启动前变更）。
任务结束与周期心跳日志会输出当前消费位点，格式为
`{"binlogFile":..., "binlogPosition":..., "gtidSet":..., "timestampMillis":...}`，可用于配置下次任务的起点。

支持 MySQL 5.7 / 8.0。多 connection 并行（实例间并行）；实例内 binlog 是单条全序流，一个 connection 恒为一个 Task。

不支持：DDL 输出、JSON 局部更新（`binlog_row_value_options=PARTIAL_JSON`）、MariaDB、RDS 远程 binlog 拉取、SSL 连接。

## 2. 配置示例

### 2.1 位点起点 + 时间终点

```json
{
  "job": {
    "setting": { "speed": { "channel": 1 } },
    "content": [{
      "reader": {
        "name": "mysqlbinlogreader",
        "parameter": {
          "connection": [{
            "jdbcUrl": ["jdbc:mysql://127.0.0.1:3306"],
            "username": "datax_binlog",
            "password": "${binlogPwd}",
            "database": ["shop"],
            "table": ["order", "order_item"],
            "startBinlogFile": "mysql-bin.000123",
            "startBinlogPosition": 456789,
            "endTimestampMillis": 1765382400000
          }],
          "column": ["__db__", "__table__", "__op__", "id", "user_id", "amount", "gmt_modified", "__event_time__"],
          "emitUpdateBefore": false,
          "stopWhenCatchUp": true,
          "serverId": 123456
        }
      },
      "writer": { "name": "streamwriter", "parameter": { "print": true } }
    }]
  }
}
```

`"password": "${binlogPwd}"` 配 `-p"-DbinlogPwd=..."` 传参（-D 仅替换占位符，不注入配置键）。
同一 connection 的多个 jdbcUrl 是同一实例的备选地址（依次探活选其一，共用该对账号）。

### 2.2 多实例 + 时间窗口 + 正则过滤

```json
"parameter": {
  "connection": [
    {
      "jdbcUrl": ["jdbc:mysql://10.0.0.1:3306"],
      "username": "datax_binlog_1", "password": "******",
      "database": ["shop_\\d+"],
      "table": ["order_\\d+", "order_item_\\d+"],
      "startTimestampMillis": 1765296000000,
      "endTimestampMillis": 1765382400000
    },
    {
      "jdbcUrl": ["jdbc:mysql://10.0.0.2:3306"],
      "username": "datax_binlog_2", "password": "******",
      "database": ["trade"],
      "table": ["payment"],
      "startTimestampMillis": 1765296000000,
      "endTimestampMillis": 1765382400000
    }
  ],
  "column": ["__db__", "__table__", "__op__", "id", "amount", "gmt_modified", "__event_time__", "__binlog_file__", "__binlog_pos__"]
}
```

两个 connection → 2 个 Task 并行。channel 建议配置为 connection 数。

## 3. 参数说明

### 3.1 连接组（全部在 connection 内）

| 参数 | 类型 | 必选 | 默认 | 说明 |
|---|---|---|---|---|
| connection | array | 是 | 无 | ≥1 个元素；一个 connection = 一个实例 = 一个 Task。(host, port, serverId) 三元组全局唯一，重复报配置错 |
| connection[].jdbcUrl | array\<string\> | 是 | 无 | `jdbc:mysql://host:port`，多地址依次探活；URL 中 database 段忽略 |
| connection[].username | string | 是 | 无 | 需 `REPLICATION SLAVE`、`REPLICATION CLIENT` 权限，预检需读 information_schema |
| connection[].password | string | 是 | 无 | 与 username 成对，不允许空白。**仅允许配置在 connection 内**，parameter 外层出现这两个键直接报错 |
| connection[].database | array\<string\> | 是 | 无 | 库名正则列表（Java 正则，整串匹配），任一命中即选中该库 |
| connection[].table | array\<string\> | 是 | 无 | 表名正则列表，任一命中即选中该表。行选中 = 库命中且表命中 |

正则注意事项：`*` 是正则量词不是通配符；匹配任意前缀用 `".*"`；`order_\d+` 在 JSON 里写 `"order_\\d+"`。

### 3.2 起点组（connection 级；三选一，可缺省）

| 参数 | 类型 | 必选 | 说明 |
|---|---|---|---|
| startTimestampMillis | number(ms) | 否 | 跳过提交时间戳 < 该值的事务。**dump 前先定位目标 binlog 文件**（见 seekMode），只从目标文件拉取，不从最早保留文件全量扫描 |
| seekMode | string | 否 | 时间戳起点的文件定位策略：`binary`（默认，对文件清单二分，探测 O(log N)）/ `reverse`（从最新向旧逐个探测，O(N)，单文件探测失败跳过继续，容忍硬删 binlog / index 与磁盘不一致）。仅在配置 startTimestampMillis 时允许配置 |
| startBinlogFile + startBinlogPosition | string + number | 成对 | 精确位点，position ≥ 4 且必须在事务边界（GTID/BEGIN 处）；文件必须仍在 SHOW BINARY LOGS 中，已 purge 报错并提示最早可用文件 |
| startGtidSet | string | 否 | GTID set（如 `uuid:1-1000`）；仅 gtid_mode=ON 实例可用；与 gtid_purged 有交集报错 |
| （都不配） | — | — | **latest**：取任务 init 时的当前位点，只读启动后的新变更；实际位点写入日志供重放 |

### 3.3 停止组（connection 级；可缺省 = 不设终点）

| 参数 | 类型 | 必选 | 说明 |
|---|---|---|---|
| endTimestampMillis | number(ms) | 否 | 遇到第一个提交时间戳 ≥ 该值的事务即停，该事务不输出 |
| endBinlogFile + endBinlogPosition | string + number | 成对 | 到达该位点即停，该位点事件不输出 |
| endGtidSet | string | 否 | 已执行 GTID 集合包含该集合后停 |

多种并存先到先停；start/end 允许异种混配；同种要求 start < end。
窗口左闭右开，按事务提交时间判定，事务原子输出（不切半个事务）。

### 3.4 输出组

| 参数 | 类型 | 必选 | 默认 | 说明 |
|---|---|---|---|---|
| column | array | 是 | 无 | 有序列投影（见 §4） |
| emitUpdateBefore | bool | 否 | true | true：UPDATE 输出 BEFORE+AFTER 两行（连续、同事务）；false：仅 AFTER |
| emitDelete | bool | 否 | true | false：不输出 DELETE 变更行 |

开关跳过的行仍正常消费并推进位点，不影响 end 判定。

### 3.5 运行组

| 参数 | 类型 | 必选 | 默认 | 说明 |
|---|---|---|---|---|
| serverId | number | 否 | 每 connection 随机（避开实例 server_id） | 伪装从库 server_id（1..4294967295）；可在 connection[].serverId 按实例覆盖 |
| stopWhenCatchUp | bool | 否 | false | true：消费过 init 位点且连续 connectTimeoutSeconds 秒无新事件 → 正常结束（零行也算成功） |
| connectTimeoutSeconds | number | 否 | 30 | 连接/握手超时；兼作 catch-up 静默窗口 |
| maxRetries | number | 否 | 3 | 断连重试次数，指数退避，重连后从已提交位点续读；耗尽任务失败 |
| transactionQueueCapacity | number | 否 | 256 | 已提交事务缓冲队列容量（事务个数，非行数）；队列满时读取侧阻塞形成背压。调大可提升吞吐，但增大队列内事务的内存占用 |

DATETIME 字面量解释与 date 列 format 渲染均使用 **JVM 默认时区**（可通过 JVM 参数 -Duser.timezone 调整）。

不支持 `where/splitPk/querySql/fetchSize` 等 SQL 语义键（配置了报未知键错误）；
解析失败任务即失败，不产生脏数据记录。

## 4. column 与输出格式

元素两种形态：
1. 业务列名：`"id"`。不支持 `"*"` 通配，请显式列出列名
2. 对象：`{"name":"gmt_create","type":"string","format":"yyyy-MM-dd HH:mm:ss"}`；
   type ∈ string/long/double/boolean/bytes/date（显式强转，失败即任务失败）；format 仅 date→string 输出时生效

正则命中多表且结构不同时：按列名逐表解析，某表缺投影列 → 该列输出 null（每表每列仅告警一次）；
**一行的业务投影列全为 null → 任务直接失败**（请检查列名拼写与表过滤正则）。
同名列在不同表类型不一致：init 一次性聚合告警（不失败），可用 column 对象显式指定 type 统一输出类型。

元数据保留列：

| 保留名 | 类型 | 含义 |
|---|---|---|
| `__db__` / `__table__` | string | 行所属库/表 |
| `__op__` | string | INSERT / UPDATE_BEFORE / UPDATE_AFTER / DELETE |
| `__event_time__` | long | 事务提交时间戳 ms |
| `__gtid__` | string | 事务 GTID（未开 gtid 为空串） |
| `__binlog_file__` / `__binlog_pos__` | string / long | event 结束位点；UPDATE 双行共享同一 (file,pos)，靠 `__op__` 区分 |
| `__server_id__` | long | 源实例 server_id |

行镜像：INSERT → after；DELETE → before；UPDATE → BEFORE+AFTER（受 emitUpdateBefore 控制）。

## 5. 类型映射

| MySQL 类型 | DataX 类型 | 说明 |
|---|---|---|
| TINYINT/SMALLINT/MEDIUMINT/INT/YEAR | long | TINYINT(1) 不当 boolean |
| BIGINT signed | long | |
| **BIGINT UNSIGNED** | **string** | 保精度（与 mysqlreader 的 double 行为不同） |
| **DECIMAL/NUMERIC** | **string** | 保精度 |
| FLOAT/DOUBLE | double | NaN/Infinity 任务失败 |
| BIT(1) | long | BIT(n>1) → bytes |
| CHAR/VARCHAR/TEXT 族 | string | 按列字符集解码（utf8mb4/gbk/latin1 等） |
| BINARY/VARBINARY/BLOB 族 | bytes | |
| ENUM/SET | string | 还原字面量 |
| JSON | string | JSON 文本 |
| DATE/DATETIME | date | DATETIME 按 JVM 默认时区解释；微秒截断到毫秒 |
| TIMESTAMP | date | UTC 语义；微秒截断到毫秒 |
| TIME | string | `HH:mm:ss[.ffffff]`，支持负值/超 24h |
| GEOMETRY | bytes | 输出 WKB 原始字节 |
| 零值日期 '0000-00-00' | null | |

## 6. 服务端要求与限制

- `log_bin=ON`、`binlog_format=ROW`（不满足 init 失败）
- `binlog_row_image=FULL`：非 FULL 且 emitUpdateBefore=true 时 **init 直接报错**（UPDATE_BEFORE 镜像不完整）；
  emitUpdateBefore=false 时告警继续（UPDATE 未变更列、DELETE 非主键列为 null）
- `binlog_row_value_options` 必须为空（PARTIAL_JSON 不支持，init 报错）
- 用 GTID 起点/终点时 `gtid_mode=ON`
- 事务原子输出：单事务全量缓冲后整体交下游，不切半个事务；大事务需保证任务进程有足够堆内存（-Xmx），
  并合理设置 transactionQueueCapacity
- 窗口中途 DDL：ADD 列不影响既有投影；DROP 投影列输出 null 并告警；无法跟踪的 DDL 触发重拉校验，
  列数不一致任务失败
- 时间戳窗口依赖 binlog 时间戳单调不减；服务器时钟回拨为已知限制
- 时间戳起点定位以「文件首事件时间」为粒度：定位到目标文件后从文件头拉取，文件内早于起点的事务被跳过（会多读一个文件的前缀，不会丢数据）
- (host,port,serverId) 按字面去重：`localhost` 与 `127.0.0.1` 指向同一实例时查不出，由配置方保证
- 未配置 end 的任务不会自行结束（除非 stopWhenCatchUp=true）；停止后重启不能断点续传
- 重跑同一窗口可能产生重复数据，本插件不承诺 exactly-once