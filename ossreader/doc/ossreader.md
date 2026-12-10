# DataX OSSReader 说明


------------

## 1 快速介绍

OSSReader提供了读取OSS数据存储的能力。在底层实现上，OSSReader使用OSS官方Java SDK获取OSS数据，并转换为DataX传输协议传递给Writer。

* OSS 产品介绍, 参看[[阿里云OSS Portal](http://www.aliyun.com/product/oss)]
* OSS Java SDK, 参看[[阿里云OSS Java SDK](http://oss.aliyuncs.com/aliyun_portal_storage/help/oss/OSS_Java_SDK_Dev_Guide_20141113.pdf)]

## 2 功能与限制

OSSReader实现了从OSS读取数据并转为DataX协议的功能，OSS本身是无结构化数据存储，对于DataX而言，OSSReader实现上类比TxtFileReader，有诸多相似之处。目前OSSReader支持功能如下：

1. 支持且仅支持读取TXT的文件，且要求TXT中shema为一张二维表。

2. 支持类CSV格式文件，自定义分隔符。

3. 支持多种类型数据读取(使用String表示)，支持列裁剪，支持列常量

4. 支持递归读取、支持文件名过滤。

5. 支持文本压缩，现有压缩格式为zip、gzip、bzip2。注意，一个压缩包不允许多文件打包压缩。

6. 多个object可以支持并发读取。

7. 支持读取 parquet orc 文件

8. 支持读取 JSON / JSONL 文件（`fileFormat` 配置为 `json` 或 `jsonl`），按 JSONPath 逐列提取，支持嵌套对象与数组展开，见 3.5 节。

我们暂时不能做到：

1. 单个Object(File)支持多线程并发读取，这里涉及到单个Object内部切分算法。二期考虑支持。

2.  单个Object在压缩情况下，从技术上无法支持多线程并发读取。


## 3 功能说明


### 3.1 配置样例
读取 txt, csv 格式样例
```json
{
    "job": {
        "setting": {},
        "content": [
            {
                "reader": {
                    "name": "ossreader",
                    "parameter": {
                        "endpoint": "http://oss.aliyuncs.com",
                        "accessId": "",
                        "accessKey": "",
                        "bucket": "myBucket",
                        "object": [
                            "bazhen/*"
                        ],
                        "column": [
                            {
                                "type": "long",
                                "index": 0
                            },
                            {
                                "type": "string",
                                "value": "alibaba"
                            },
                            {
                                "type": "date",
                                "index": 1,
                                "format": "yyyy-MM-dd"
                            }
                        ],
                        "encoding": "UTF-8",
                        "fieldDelimiter": "\t",
                        "compress": "gzip"
                    }
                },
                "writer": {}
            }
        ]
    }
}
```
读取 orc 格式样例
```json
{
  "stepType": "oss",
  "parameter": {
	"endpoint": "http://oss.aliyuncs.com",
	"accessId": "",
	"accessKey": "",
	"bucket": "myBucket",
	"fileFormat": "orc",
	"path": "/tests/case61/orc__691b6815_9260_4037_9899_****",
	"column": [
	  {
		"index": 0,
		"type": "long"
	  },
	  {
		"index": "1",
		"type": "string"
	  },
	  {
		"index": "2",
		"type": "string"
	  }
	]
  }
}
```
读取 parquet 格式样例
```json
{
  "stepType": "oss",
  "parameter": {
	"endpoint": "http://oss.aliyuncs.com",
	"accessId": "",
	"accessKey": "",
	"bucket": "myBucket",
	"fileFormat": "parquet",
	"path": "/parquet",
	"parquetSchema":"message m { optional BINARY registration_dttm (UTF8); optional Int64 id; optional BINARY first_name (UTF8); optional BINARY last_name (UTF8); optional BINARY email (UTF8); optional BINARY gender (UTF8); optional BINARY ip_address (UTF8); optional BINARY cc (UTF8); optional BINARY country (UTF8); optional BINARY birthdate (UTF8); optional DOUBLE salary; optional BINARY title (UTF8); optional BINARY comments (UTF8); }", 
	"column": [
	  {
		"index": 0,
		"type": "long"
	  },
	  {
		"index": "1",
		"type": "string"
	  },
	  {
		"index": "2",
		"type": "string"
	  }
	]
  }
}
```

### 3.2 参数说明

* **endpoint**

	* 描述：OSS Server的EndPoint地址，例如http://oss.aliyuncs.com。

	* 必选：是 <br />

	* 默认值：无 <br />

* **accessId**

	* 描述：OSS的accessId <br />

	* 必选：是 <br />

	* 默认值：无 <br />

* **accessKey**

	* 描述：OSS的accessKey  <br />

	* 必选：是 <br />

	* 默认值：无 <br />

* **signerVersion**

	* 描述：请求签名版本。可选值：1、2、4（也兼容 V1/V2/V4 写法，不区分大小写）。不配置时默认为 1，即 V1 签名，与旧版本行为一致。当 bucket 要求 V4 签名时（旧版本 SDK 只支持 V1/V2，此时读取会报 SignatureDoesNotMatch），需要配置为 4，并同时配置 regionId。 <br />

	* 必选：否 <br />

	* 默认值：1 <br />

* **regionId**

	* 描述：bucket 所在地域，例如 cn-hangzhou。signerVersion 为 4 时必填：V4 签名的 credential scope 中包含地域信息，regionId 必须与 bucket 实际所在地域一致，否则仍会报 SignatureDoesNotMatch。地域取值见 OSS 控制台 bucket 概览页或各地域 Endpoint 对照表。 <br />

	* 必选：signerVersion 为 4 时必选，其余情况否 <br />

	* 默认值：无 <br />

* **bucket**

	* 描述：OSS的bucket  <br />

	* 必选：是 <br />

	* 默认值：无 <br />

* **object**

	* 描述：OSS的object信息，注意这里可以支持填写多个Object。 <br />

		 当指定单个OSS Object，OSSReader暂时只能使用单线程进行数据抽取。二期考虑在非压缩文件情况下针对单个Object可以进行多线程并发读取。

		当指定多个OSS Object，OSSReader支持使用多线程进行数据抽取。线程并发数通过通道数指定。

		当指定通配符，OSSReader尝试遍历出多个Object信息。例如: 指定/*代表读取bucket下游所有的Object，指定/bazhen/\*代表读取bazhen目录下游所有的Object。

		**特别需要注意的是，DataX会将一个作业下同步的所有Object视作同一张数据表。用户必须自己保证所有的Object能够适配同一套schema信息。**

	* 必选：是 <br />

	* 默认值：无 <br />

* **column**

	* 描述：读取字段列表，type指定源数据的类型，index指定当前列来自于文本第几列(以0开始)，value指定当前类型为常量，不从源头文件读取数据，而是根据value值自动生成对应的列。 <br />

		默认情况下，用户可以全部按照String类型读取数据，配置如下：

		```json
			"column": ["*"]
		```

		用户可以指定Column字段信息，配置如下：

		```json
		{
           "type": "long",
           "index": 0    //从OSS文本第一列获取int字段
        },
        {
           "type": "string",
           "value": "alibaba"  //从OSSReader内部生成alibaba的字符串字段作为当前字段
        }
		```

		对于用户指定Column信息，type必须填写，index/value必须选择其一。`fileFormat` 为 `json`/`jsonl` 时改用 `jsonPath`/`value`，见 3.5 节。

	* 必选：是 <br />

	* 默认值：全部按照string类型读取 <br />

* **fileFormat**

	* 描述：文件格式。可选 `csv`（默认）、`text`、`json`、`jsonl`、`parquet`、`orc`、`binary`。`json`/`jsonl` 按 JSONPath 提取字段，不需要 `fieldDelimiter`，见 3.5 节。<br />

	* 必选：否 <br />

	* 默认值：csv <br />

* **fieldDelimiter**

	* 描述：读取的字段分隔符。`fileFormat` 为 `json`/`jsonl` 时不参与解析，可不配置。<br />

	* 必选：`fileFormat` 为 `json`/`jsonl` 时否，其余是 <br />

	* 默认值：, <br />

* **compress**

	* 描述：文本压缩类型，默认不填写意味着没有压缩。支持压缩类型为zip、gzip、bzip2。 <br />

	* 必选：否 <br />

	* 默认值：不压缩 <br />

* **encoding**

	* 描述：读取文件的编码配置，目前只支持utf-8/gbk。<br />

 	* 必选：否 <br />

 	* 默认值：utf-8 <br />

* **nullFormat**

	* 描述：文本文件中无法使用标准字符串定义null(空指针)，DataX提供nullFormat定义哪些字符串可以表示为null。<br />

		 例如如果用户配置: nullFormat="\\N"，那么如果源头数据是"\N"，DataX视作null字段。

 	* 必选：否 <br />

 	* 默认值：\N <br />

* **skipHeader**

	* 描述：类CSV格式文件可能存在表头为标题情况，需要跳过。默认不跳过。<br />

 	* 必选：否 <br />

 	* 默认值：false <br />


* **csvReaderConfig**

	* 描述：读取CSV类型文件参数配置，Map类型。读取CSV类型文件使用的CsvReader进行读取，会有很多配置，不配置则使用默认值。<br />

 	* 必选：否 <br />
 
 	* 默认值：无 <br />

        
常见配置：

```json
"csvReaderConfig":{
        "safetySwitch": false,
        "skipEmptyRecords": false,
        "useTextQualifier": false
}
```

所有配置项及默认值如下（左侧为CsvReader的属性类型，右侧为默认值）。配置时 csvReaderConfig 的map中请**严格按照以下字段名字进行配置**：

```
boolean caseSensitive = true;
char    textQualifier = '"';
boolean trimWhitespace = true;
boolean useTextQualifier = true;//是否使用csv转义字符
char    delimiter = ',';//分隔符
char    recordDelimiter = '\0';//记录分隔符，'\0'表示按行读取
char    comment = '#';//注释符，需配合useComments=true才生效
boolean useComments = false;//是否跳过以注释符开头的行
int     escapeMode = 1;
boolean safetySwitch = true;//单列长度是否限制100000字符
boolean skipEmptyRecords = true;//是否跳过空行
boolean captureRawRecord = true;
```

**char 类型的项在 JSON 里要写字符本身，不能写 ASCII 码。** 上表是 CsvReader 的属性声明，
`char comment = '#'` 表示默认注释符是 `#`；若在 JSON 里写成 `"comment": 35`，
数值会先被转成字符串 `"35"` 再取首字符，注释符变成 `3`，配置静默失效。
`delimiter`、`textQualifier`、`recordDelimiter` 同理：

```json
"csvReaderConfig":{
        "useComments": true,
        "comment": "#",
        "delimiter": ",",
        "textQualifier": "\"",
        "safetySwitch": false
}
```

上例中 `useComments` + `comment` 会跳过文件头部与尾部以 `#` 开头的注释行（如账单导出文件的说明行）。
注意 `fieldDelimiter` 配置为多字符分隔符时走的是纯字符串切分，不经过 CsvReader，
`csvReaderConfig` 不参与解析。


### 3.3 V4 签名配置样例

bucket 要求 V4 签名时，在 reader parameter 中显式指定 signerVersion 与 regionId（其余配置项不变）：

```json
{
    "name": "ossreader",
    "parameter": {
        "endpoint": "http://oss-cn-hangzhou.aliyuncs.com",
        "accessId": "",
        "accessKey": "",
        "signerVersion": "4",
        "regionId": "cn-hangzhou",
        "bucket": "myBucket",
        "object": ["bazhen/*"],
        "column": ["*"],
        "encoding": "UTF-8",
        "fieldDelimiter": "\t"
    }
}
```

不配置 signerVersion 时保持原有 V1 签名，存量作业无需修改。

注意：signerVersion/regionId 作用于直接通过 OSS SDK 读取的格式（如 txt/csv）；parquet/orc 格式走 Hadoop 文件系统代理路径，暂不受这两个配置影响。

### 3.4 类型转换


OSS本身不提供数据类型，该类型是DataX OSSReader定义：

| DataX 内部类型| OSS 数据类型    |
| -------- | -----  |
| Long     |Long |
| Double   |Double|
| String   |String|
| Boolean  |Boolean |
| Date     |Date |

其中：

* OSS Long是指OSS文本中使用整形的字符串表示形式，例如"19901219"。
* OSS Double是指OSS文本中使用Double的字符串表示形式，例如"3.1415"。
* OSS Boolean是指OSS文本中使用Boolean的字符串表示形式，例如"true"、"false"。不区分大小写。
* OSS Date是指OSS文本中使用Date的字符串表示形式，例如"2014-12-31"，Date可以指定format格式。

### 3.5 读取 JSON / JSONL 文件

`fileFormat` 配置为 `json` 或 `jsonl` 时，OSSReader 按 JSONPath 逐列提取字段，不再按分隔符切分：

* **json**：整个 object 是一个 JSON 文档（单个对象，或根数组）。根数组用 `$[*].字段名` 把每个元素展开成一行。
* **jsonl**（JSON Lines）：每行一个独立 JSON，逐行提取；空行跳过。每行也可以是数组，同样用 `$[*]` 展开。

列配置（`column`）中每列用 `jsonPath` 指定取值路径，或用 `value` 指定常量列，二者至少配置其一；`type` 仍必填，类型转换规则同 3.4 节。`index` 在 json/jsonl 格式下不使用。`column: ["*"]` 时不做提取：json 把整个文件原文作为一列输出一条记录，jsonl 逐行原文输出。

列级可选参数：

| 参数 | 说明 | 默认值 |
| ---- | ---- | ------ |
| `jsonPath` | 取值路径，如 `$.id`、`$.user.name`、`$[*].price`、`$.items[*].qty` | 无 |
| `value` | 常量列，与 `jsonPath` 二选一 | 无 |
| `nullOrInvalidDataAction` | 路径未命中/值为 null 时的处理策略：`AS_NULL`（作为 null 传递）、`DEFAULT_VALUE`（用 `defaultValue` 填充）、`DIRTY_DATA`（该行计入脏数据） | `AS_NULL` |
| `defaultValue` | 仅 `nullOrInvalidDataAction=DEFAULT_VALUE` 时生效 | 无 |

插件级可选参数 `extractFromJsonLines`（仅 jsonl，默认 `true`）：设为 `false` 时不解析 JSON，每行原样作为一个字段输出（含空行）。

数组展开（`[*]`）语义：共享同一 `[*]` 前缀的多列按父数组下标对齐（缺失字段为 null）；不同前缀的 `[*]` 列在轴间做笛卡尔积；非数组列在展开的每一行重复。

配置样例（JSONL 逐行提取）：

```json
{
    "name": "ossreader",
    "parameter": {
        "endpoint": "http://oss.aliyuncs.com",
        "accessId": "",
        "accessKey": "",
        "bucket": "myBucket",
        "object": ["logs/users_*.jsonl"],
        "fileFormat": "jsonl",
        "column": [
            {"jsonPath": "$.userId", "type": "long"},
            {"jsonPath": "$.name", "type": "string"},
            {"jsonPath": "$.grade", "type": "string",
             "nullOrInvalidDataAction": "DEFAULT_VALUE", "defaultValue": "N/A"}
        ]
    }
}
```

注意：

* json 格式需要把整个文件读入内存后解析，不适合单文件过大的场景；大文件建议改用 jsonl 逐行流式读取。
* json/jsonl 同样支持 `compress`（zip、gzip、bzip2）与 `encoding`；不做文件内部切分，一个 object 一个读取单元，多 object 可并发。
* 同一作业下多个 object 需适配同一套列配置。

## 4 性能报告

|并发数|DataX 流量|Datax 记录数|
|--------|--------| --------|
|1|	971.40KB/s	|10047rec/s	|
|2| 1.81MB/s |	19181rec/s |
|4| 3.46MB/s|	36695rec/s |
|8| 6.57MB/s | 69289 records/s |
|16|7.92MB/s| 83920 records/s|
|32|7.87MB/s| 83350 records/s|

## 5 约束限制

略

## 6 FAQ

**Q：读取 OSS 报 SignatureDoesNotMatch，但 accessId/accessKey 确认无误？**

A：先核对 accessKey 是否抄错（多出空格、混淆了其他账号的 AK）。若 AK 无误，常见原因是 bucket 要求 V4 签名，而旧版本 OSSReader 依赖的 SDK 只支持 V1/V2 签名。升级到支持 V4 签名的版本后，配置 `"signerVersion": "4"` 与 `"regionId": "<bucket 所在地域>"`（如 cn-hangzhou）即可，见 3.3 节样例。注意 regionId 必须与 bucket 实际地域一致，配错地域同样会报 SignatureDoesNotMatch。

