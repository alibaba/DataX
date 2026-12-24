# DataX TxtFileWriter 说明


------------

## 1 快速介绍

TxtFileWriter提供了向本地文件写入类CSV格式的一个或者多个表文件。TxtFileWriter服务的用户主要在于DataX开发、测试同学。

**写入本地文件内容存放的是一张逻辑意义上的二维表，例如CSV格式的文本信息。**


## 2 功能与限制

TxtFileWriter实现了从DataX协议转为本地TXT文件功能，本地文件本身是无结构化数据存储，TxtFileWriter如下几个方面约定:

1. 支持写入 TXT / CSV / JSONL 格式文件，且要求 schema 为一张二维表。

2. 支持类CSV格式文件，自定义分隔符。

3. 支持文本压缩，现有压缩格式为gzip、bzip2。

4. 支持写出 JSONL（JSON Lines）文件：一行一个独立 JSON 对象，key 为 header 列名，值按 DataX 内部类型输出原生 JSON 类型（number/boolean/string），见 3.4 节。

6. 支持多线程写入，每个线程写入不同子文件。

7. 文件支持滚动，当文件大于某个size值或者行数值，文件需要切换。 [暂不支持]

我们不能做到：

1. 单个文件不能支持并发写入。


## 3 功能说明


### 3.1 配置样例

```json
{
    "setting": {},
    "job": {
        "setting": {
            "speed": {
                "channel": 2
            }
        },
        "content": [
            {
                "reader": {
                    "name": "txtfilereader",
                    "parameter": {
                        "path": ["/example/case00/data"],
                        "encoding": "UTF-8",
                        "column": [
                            {
                                "index": 0,
                                "type": "long"
                            },
                            {
                                "index": 1,
                                "type": "boolean"
                            },
                            {
                                "index": 2,
                                "type": "double"
                            },
                            {
                                "index": 3,
                                "type": "string"
                            },
                            {
                                "index": 4,
                                "type": "date",
                                "format": "yyyy.MM.dd"
                            }
                        ],
                        "fieldDelimiter": ","
                    }
                },
                "writer": {
                    "name": "txtfilewriter",
                    "parameter": {
                        "path": "/example/case00/result",
                        "fileName": "luohw",
                        "writeMode": "truncate",
                        "dateFormat": "yyyy-MM-dd"
                    }
                }
            }
        ]
    }
}
```

### 3.2 参数说明

* **path**

	* 描述：本地文件系统的路径信息，TxtFileWriter会写入Path目录下属多个文件。 <br />

	* 必选：是 <br />

	* 默认值：无 <br />

* **fileName**

	* 描述：TxtFileWriter写入的文件名。默认情况下，该文件名会添加随机的后缀作为每个线程写入实际文件名。随机后缀添加在扩展名之前，例如fileName配置为output.csv时，实际写出的文件名为output__随机后缀.csv；fileName未写扩展名时，按fileFormat自动补全扩展名（csv补.csv，text补.txt），例如fileName配置为output、fileFormat为csv时，实际写出的文件名为output__随机后缀.csv。fileName已有的扩展名始终原样保留，不被fileFormat覆盖。 <br />

	* 必选：是 <br />

	* 默认值：无 <br />

* **exactFileName**

    * 可选，默认 `false`。设置为 `true` 后，TxtFileWriter 按 `fileName` 原样写入，不追加随机串或扩展名。
    * 仅支持 `writeMode: nonConflict`；`path` 必须是已存在的目录，`fileName` 只能是该目录下的一个文件名。目标已存在或在写入前被占用都会报错，不覆盖，也不清理其他同前缀文件。
    * 要求 Reader 实际切分出一个任务；即使设置了 `speed.channel: 1`，多个切片也不能写到同一个文件。此选项仅适用于本地 TxtFileWriter。

    在包含 StreamReader 和 TxtFileWriter 的 DataX 安装目录下，可以在临时目录运行：

    ```sh
    out=$(mktemp -d)
    cat > "$out/job.json" <<EOF
    {"job":{"setting":{"speed":{"channel":1}},"content":[{
      "reader":{"name":"streamreader","parameter":{"sliceRecordCount":1,"column":[{"type":"string","value":"example"}]}},
      "writer":{"name":"txtfilewriter","parameter":{"path":"$out","fileName":"export","fileFormat":"csv","writeMode":"nonConflict","exactFileName":true}}
    }]}}
    EOF
    bin/datax.sh "$out/job.json"
    cat "$out/export"
    ```

* **writeMode**

 	* 描述：TxtFileWriter写入前数据清理处理模式： <br />

		* truncate，写入前清理目录下以fileName为前缀的所有文件，以及“fileName去扩展名__随机后缀.扩展名”形式的新命名文件（新旧两种命名均兼容）。
		* append，写入前不做任何处理，DataX TxtFileWriter直接使用filename写入，并保证文件名不冲突。
		* nonConflict，默认遇到以fileName为前缀的文件，或“fileName去扩展名__随机后缀.扩展名”形式的文件即报错。启用 exactFileName 后只检查完整的目标文件名，不将仅前缀相同的文件视为冲突。

	* 必选：是 <br />

	* 默认值：无 <br />

* **fieldDelimiter**

	* 描述：读取的字段分隔符 <br />

	* 必选：否 <br />

	* 默认值：, <br />

* **compress**

	* 描述：文本压缩类型，默认不填写意味着没有压缩。支持压缩类型为zip、lzo、lzop、tgz、bzip2。 <br />

	* 必选：否 <br />

	* 默认值：无压缩 <br />

* **encoding**

	* 描述：读取文件的编码配置。<br />

 	* 必选：否 <br />

 	* 默认值：utf-8 <br />


* **nullFormat**

	* 描述：文本文件中无法使用标准字符串定义null(空指针)，DataX提供nullFormat定义哪些字符串可以表示为null。<br />

		 例如如果用户配置: nullFormat="\\N"，那么如果源头数据是"\N"，DataX视作null字段。

 	* 必选：否 <br />

 	* 默认值：\N <br />

* **dateFormat**

	* 描述：日期类型的数据序列化到文件中时的格式，例如 "dateFormat": "yyyy-MM-dd"。<br />

 	* 必选：否 <br />

 	* 默认值：无 <br />

* **fileFormat**

	* 描述：文件写出的格式，可选 `csv`、`text`、`sql`、`jsonl`。csv是严格的csv格式，如果待写数据包括列分隔符，则会按照csv的转义语法转义，转义符号为双引号"；text格式是用列分隔符简单分割待写数据，对于待写数据包括列分隔符情况下不做转义；sql 写出 INSERT 语句文本（需配套 table/quoteChar/header）；jsonl 写出 JSON Lines，见 3.4 节。未启用exactFileName且fileName未写扩展名时，会按fileFormat自动补全扩展名（csv补.csv，text补.txt，sql补.sql，jsonl补.jsonl）。<br />

 	* 必选：否 <br />

 	* 默认值：text <br />

* **header**

	* 描述：txt写出时的表头，示例['id', 'name', 'age']。fileFormat 为 jsonl 时必填，作为每行 JSON 的 key 名（按数组顺序保序，不允许重复）。<br />

 	* 必选：fileFormat 为 jsonl 时是，其余否 <br />

 	* 默认值：无 <br />

### 3.3 类型转换


本地文件本身不提供数据类型，该类型是DataX TxtFileWriter定义：

| DataX 内部类型| 本地文件 数据类型    |
| -------- | -----  |
| Long     |Long |
| Double   |Double|
| String   |String|
| Boolean  |Boolean |
| Date     |Date |

其中：

* 本地文件 Long是指本地文件文本中使用整形的字符串表示形式，例如"19901219"。
* 本地文件 Double是指本地文件文本中使用Double的字符串表示形式，例如"3.1415"。
* 本地文件 Boolean是指本地文件文本中使用Boolean的字符串表示形式，例如"true"、"false"。不区分大小写。
* 本地文件 Date是指本地文件文本中使用Date的字符串表示形式，例如"2014-12-31"，Date可以指定format格式。

### 3.4 写出 JSONL 文件

`fileFormat` 配置为 `jsonl` 时，每行写出一个独立 JSON 对象（JSON Lines 格式）：key 为 `header` 列名（按数组顺序保序），值按 DataX 内部类型输出原生 JSON 类型。

配置样例：

```json
{
    "name": "txtfilewriter",
    "parameter": {
        "path": "/data/output/",
        "fileName": "orders",
        "writeMode": "truncate",
        "fileFormat": "jsonl",
        "header": ["id", "name", "price", "enabled", "created"],
        "column": [
            {}, {}, {}, {},
            {"dateFormat": "yyyy-MM-dd'T'HH:mm:ss"}
        ]
    }
}
```

写出示例（一行一 JSON，number/boolean 不带引号）：

```json
{"id":1,"name":"张三","price":95.5,"enabled":true,"created":"2024-01-15T00:00:00"}
{"id":2,"name":null,"price":87.25,"enabled":false,"created":"2024-02-20T00:00:00"}
```

类型映射：

| DataX 内部类型 | JSON 输出 | 说明 |
| -------- | ----- | ----- |
| Long | number | 超出 long 范围的整数无损输出（如 9007199254740993） |
| Double | number | 保精度保 scale（如 1.10 原样输出） |
| Boolean | boolean | true / false |
| String | string | 引号/反斜杠/换行等按 JSON 规则转义，不会破坏「一行一 JSON」 |
| Date | string | 默认按 DataX 日期口径（DATETIME `yyyy-MM-dd HH:mm:ss`、DATE `yyyy-MM-dd`、TIME `HH:mm:ss`，时区 GMT+8）；可用列级/插件级 dateFormat 覆盖 |
| Bytes | string | 默认 base64，可配 `byteEncoding: "hex"` |
| null | null | 默认写 JSON null（key 保留）；可用 nullFormat / writeNullKey 调整 |

jsonl 专属参数：

| 参数 | 说明 | 默认值 |
| ---- | ---- | ------ |
| `header` | 必填。每行 JSON 的 key 名，按数组顺序保序，不允许重复或空白 | 无 |
| `column` | 可选。列级配置数组，长度必须等于 header；元素 `{"name":"列名","dateFormat":"pattern"}`，name 可省（按位置对应），dateFormat 仅对 Date 列生效 | 无 |
| `nullFormat` | null 列写成的字面字符串；`""` 表示空串。**不配置时写 JSON null**（与 csv/text 的字面 "null" 兜底不同） | JSON null |
| `writeNullKey` | false 时 null 列的 key 不写（稀疏 JSON，每行 key 集合不固定）；true 时恒写 key | true |
| `escapeNoneAscii` | true 时所有非 ASCII 字符（含中文）转 Unicode 转义。仅当下游按 Unicode 行终止符（\u2028/\u2029）切行时才需要；代价是中文不可读、文件膨胀 | false |
| `byteEncoding` | Bytes 列编码：`base64` / `hex`，其他值报错 | base64 |
| `lineDelimiter` | 行分隔符 | `\n` |
| `dateFormat` | 插件级日期格式（既有参数），优先级低于列级 column[i].dateFormat | DataX 默认 |

注意：

* `fieldDelimiter` / `csvWriterConfig` / `quoteChar` 对 jsonl 无效，配置了会打 WARN 日志但不报错。
* 空记录写出 `{}`；记录列数与 header 不一致时该条计入脏数据，不中断任务。
* 值内换行（\n/\r）默认转义，不会断行；\u2028/\u2029 默认原样输出（合法 JSON，fastjson2/jackson 读回无损），下游若按 Unicode 行终止符切行请开 escapeNoneAscii。
* 读回闭环：txtfilereader / ftpreader / ossreader 自 3.0.5 支持 `fileFormat: "jsonl"` 读取（按 jsonPath 提取）；Bytes 列的 base64/hex 读回是字符串，解码需下游自行处理。

## 4 性能报告


## 5 约束限制

略

## 6 FAQ

略


