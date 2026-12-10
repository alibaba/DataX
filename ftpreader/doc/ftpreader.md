# DataX FtpReader 说明


------------

## 1 快速介绍

FtpReader提供了读取远程FTP文件系统数据存储的能力。在底层实现上，FtpReader获取远程FTP文件数据，并转换为DataX传输协议传递给Writer。

**本地文件内容存放的是一张逻辑意义上的二维表，例如CSV格式的文本信息。**


## 2 功能与限制

FtpReader实现了从远程FTP文件读取数据并转为DataX协议的功能，远程FTP文件本身是无结构化数据存储，对于DataX而言，FtpReader实现上类比TxtFileReader，有诸多相似之处。目前FtpReader支持功能如下：

1. 支持且仅支持读取TXT的文件，且要求TXT中shema为一张二维表。

2. 支持类CSV格式文件，自定义分隔符。

3. 支持多种类型数据读取(使用String表示)，支持列裁剪，支持列常量

4. 支持递归读取、支持文件名过滤。

5. 支持文本压缩，现有压缩格式为gzip、bzip2。

6. 多个File可以支持并发读取。

7. 支持读取 JSON / JSONL 文件（`fileFormat` 配置为 `json` 或 `jsonl`），按 JSONPath 逐列提取，支持嵌套对象与数组展开，见 3.4 节。

我们暂时不能做到：

1. 单个File支持多线程并发读取，这里涉及到单个File内部切分算法。二期考虑支持。

2.  单个File在压缩情况下，从技术上无法支持多线程并发读取。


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
                    "name": "ftpreader",
                    "parameter": {
                        "protocol": "sftp",
                        "host": "127.0.0.1",
                        "port": 22,
                        "username": "xx",
                        "password": "xxx",
                        "privateKey": "/path/to/id_rsa",
                        "keyPassword": "xxx",
                        "path": [
                            "/example/ftpReaderTest/data"
                        ],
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
                        "encoding": "UTF-8",
                        "fieldDelimiter": ","
                    }
                },
                "writer": {
                    "name": "ftpwriter",
                    "parameter": {
                        "path": "/example/ftpReaderTest/result",
                        "fileName": "shihf",
                        "writeMode": "truncate",
                        "format": "yyyy-MM-dd"
                    }
                }
            }
        ]
    }
}
```

### 3.2 参数说明

* **protocol**

	* 描述：ftp服务器协议，目前支持传输协议有ftp和sftp。 <br />

	* 必选：是 <br />

	* 默认值：无 <br />

* **host**

	* 描述：ftp服务器地址。 <br />

	* 必选：是 <br />

	* 默认值：无 <br />

* **port**

	* 描述：ftp服务器端口。 <br />

	* 必选：否 <br />

	* 默认值：若传输协议是sftp协议，默认值是22；若传输协议是标准ftp协议，默认值是21 <br />

* **timeout**

	* 描述：连接ftp服务器连接超时时间，单位毫秒。 <br />

	* 必选：否 <br />

	* 默认值：60000（1分钟）<br />
* **connectPattern**

	* 描述：连接模式（主动模式或者被动模式）。该参数只在传输协议是标准ftp协议时使用，值只能为：PORT (主动)，PASV（被动）。两种模式主要的不同是数据连接建立的不同。对于Port模式，是客户端在本地打开一个端口等服务器去连接建立数据连接，而Pasv模式就是服务器打开一个端口等待客户端去建立一个数据连接。<br />

	* 必选：否 <br />

	* 默认值：PASV<br />

* **username**

	* 描述：ftp服务器访问用户名。 <br />

	* 必选：是 <br />

	* 默认值：无 <br />

* **password**

	* 描述：ftp服务器访问密码。与 privateKey 必须配置一项；配置了 privateKey 时可不填。 <br />

	* 必选：否 <br />

	* 默认值：无 <br />

* **privateKey**

	* 描述：私钥文件的**本地绝对路径**（不是私钥内容），用于免密登录，仅 sftp 协议支持。与 password 必须配置一项。 <br />

	* 必选：否 <br />

	* 默认值：无 <br />

	* 注意：私钥需为 PEM 格式（首行 `-----BEGIN RSA PRIVATE KEY-----`）。OpenSSH 7.8 之后 `ssh-keygen` 默认生成的 `-----BEGIN OPENSSH PRIVATE KEY-----` 格式 jsch 不支持，需用 `ssh-keygen -p -m PEM -f <私钥文件>` 转换。 <br />

* **keyPassword**

	* 描述：私钥的 passphrase，仅当私钥文件本身设置了密码时需要配置；配置了 keyPassword 就必须配置 privateKey。 <br />

	* 必选：否 <br />

	* 默认值：无 <br />

* **path**

	* 描述：远程FTP文件系统的路径信息，注意这里可以支持填写多个路径。 <br />

		 当指定单个远程FTP文件，FtpReader暂时只能使用单线程进行数据抽取。二期考虑在非压缩文件情况下针对单个File可以进行多线程并发读取。

		当指定多个远程FTP文件，FtpReader支持使用多线程进行数据抽取。线程并发数通过通道数指定。

		当指定通配符，FtpReader尝试遍历出多个文件信息。例如: 指定/*代表读取/目录下所有的文件，指定/bazhen/\*代表读取bazhen目录下游所有的文件。**FtpReader目前只支持\*作为文件通配符。**

		**特别需要注意的是，DataX会将一个作业下同步的所有Text File视作同一张数据表。用户必须自己保证所有的File能够适配同一套schema信息。读取文件用户必须保证为类CSV格式，并且提供给DataX权限可读。**

		**特别需要注意的是，如果Path指定的路径下没有符合匹配的文件抽取，DataX将报错。**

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
           "index": 0    //从远程FTP文件文本第一列获取int字段
        },
        {
           "type": "string",
           "value": "alibaba"  //从FtpReader内部生成alibaba的字符串字段作为当前字段
        }
		```

		对于用户指定Column信息，type必须填写，index/value必须选择其一。`fileFormat` 为 `json`/`jsonl` 时改用 `jsonPath`/`value`，见 3.4 节。

	* 必选：是 <br />

	* 默认值：全部按照string类型读取 <br />

* **fileFormat**

	* 描述：文件格式。可选 `csv`（默认）、`text`、`json`、`jsonl`。`json`/`jsonl` 按 JSONPath 提取字段，不需要 `fieldDelimiter`，见 3.4 节。<br />

	* 必选：否 <br />

	* 默认值：csv <br />

* **fieldDelimiter**

	* 描述：读取的字段分隔符。`fileFormat` 为 `json`/`jsonl` 时不参与解析，可不配置。<br />

	* 必选：`fileFormat` 为 `json`/`jsonl` 时否，其余是 <br />

	* 默认值：, <br />

* **compress**

	* 描述：文本压缩类型，默认不填写意味着没有压缩。支持压缩类型为gzip、bzip2。 <br />

	* 必选：否 <br />

	* 默认值：没有压缩 <br />

* **encoding**

	* 描述：读取文件的编码配置。<br />

 	* 必选：否 <br />

 	* 默认值：utf-8 <br />

* **skipHeader**

	* 描述：类CSV格式文件可能存在表头为标题情况，需要跳过。默认不跳过。<br />

 	* 必选：否 <br />

 	* 默认值：false <br />

* **nullFormat**

	* 描述：文本文件中无法使用标准字符串定义null(空指针)，DataX提供nullFormat定义哪些字符串可以表示为null。<br />

		 例如如果用户配置: nullFormat:"\\N"，那么如果源头数据是"\N"，DataX视作null字段。

 	* 必选：否 <br />

 	* 默认值：\N <br />

* **maxTraversalLevel**

	* 描述：允许遍历文件夹的最大层数。<br />

 	* 必选：否 <br />

 	* 默认值：100 <br />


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


* **driverVersion**

	* 描述：指定本次作业 SFTP 连接（protocol 为 sftp 时）使用的 jsch 版本。FtpReader 发布包在插件 `ext_libs/` 目录下携带多个版本（文件名形如 `jsch-<版本>.jar.candidate`），配置该项后由 DriverLoader 在运行时加载对应版本，无需手工替换 jar。内置版本：
		* `2.28.9`（默认，com.github.mwiede 维护分支）：支持 rsa-sha2、curve25519、ed25519、AES-GCM 等新算法，可连接 OpenSSH 8.8+ 等禁用了 ssh-rsa/SHA-1 的新服务器；发布包以版本目录 `ext_libs/2.28.9/` 随包内置 BouncyCastle（bcprov-jdk18on），Java 8 下上述新算法同样可用；
		* `0.1.54`、`0.1.55`（com.jcraft 原版）：适用于只支持 ssh-rsa、diffie-hellman-group1-sha1 等老算法的老 SSH 服务器。

	* 必选：否 <br />

	* 默认值：plugin.json 中的 `defaultDriverVersion`（当前为 `2.28.9`） <br />

	> 版本选择优先级：`driverVersion` > `defaultDriverVersion`。新版默认禁用了 SHA-1 系老算法，连老服务器若报 `Algorithm negotiation fail`，可配 `"driverVersion": "0.1.55"` 回退原版 jsch。如需使用发布包未携带的版本，可自行将 jar 放入插件 `ext_libs/` 目录，文件名需包含版本号且以 `.candidate` 结尾（不以 `.jar` 结尾，避免被框架插件初始化时全量加载）；也可以版本号为目录名放置该版本全部 jar（主依赖 + 间接依赖），目录内文件同样以 `.candidate` 结尾。

**jsch 版本与服务器兼容性实测**（条件：RSA 私钥认证；现代服务器为 OpenSSH 9.2，老服务器仅开启 `ssh-rsa` / `diffie-hellman-group14-sha1` / `aes128-cbc` / `hmac-sha1`）：

| driverVersion | 现代 SSH 服务器（OpenSSH 9.2） | 老算法 SSH 服务器 |
| --- | --- | --- |
| `2.28.9`（默认） | ✅ 连接并读取正常 | ❌ `Algorithm negotiation fail`（默认禁用老算法） |
| `0.1.54` | ❌ `Auth fail`（RSA 密钥 SHA-1 签名被拒） | ✅ 连接并读取正常 |
| `0.1.55` | ❌ `Auth fail`（同上） | ✅ 连接并读取正常 |

> 失败形态与认证方式、服务器主机密钥类型有关：密码认证且服务器提供 ECDSA 主机密钥时，原版 jsch 仍可能连上部分新服务器。总体选择依据：连新服务器用默认 `2.28.9`；连只支持老算法的服务器配 `0.1.54` / `0.1.55`。

### 3.3 类型转换

远程FTP文件本身不提供数据类型，该类型是DataX FtpReader定义：

| DataX 内部类型| 远程FTP文件 数据类型    |
| -------- | -----  |
| Long     |Long |
| Double   |Double|
| String   |String|
| Boolean  |Boolean |
| Date     |Date |

其中：

* 远程FTP文件 Long是指远程FTP文件文本中使用整形的字符串表示形式，例如"19901219"。
* 远程FTP文件 Double是指远程FTP文件文本中使用Double的字符串表示形式，例如"3.1415"。
* 远程FTP文件 Boolean是指远程FTP文件文本中使用Boolean的字符串表示形式，例如"true"、"false"。不区分大小写。
* 远程FTP文件 Date是指远程FTP文件文本中使用Date的字符串表示形式，例如"2014-12-31"，Date可以指定format格式。

### 3.4 读取 JSON / JSONL 文件

`fileFormat` 配置为 `json` 或 `jsonl` 时，FtpReader 按 JSONPath 逐列提取字段，不再按分隔符切分：

* **json**：整个文件是一个 JSON 文档（单个对象，或根数组）。根数组用 `$[*].字段名` 把每个元素展开成一行。
* **jsonl**（JSON Lines）：每行一个独立 JSON，逐行提取；空行跳过。每行也可以是数组，同样用 `$[*]` 展开。

列配置（`column`）中每列用 `jsonPath` 指定取值路径，或用 `value` 指定常量列，二者至少配置其一；`type` 仍必填，类型转换规则同 3.3 节。`index` 在 json/jsonl 格式下不使用。`column: ["*"]` 时不做提取：json 把整个文件原文作为一列输出一条记录，jsonl 逐行原文输出。

列级可选参数：

| 参数 | 说明 | 默认值 |
| ---- | ---- | ------ |
| `jsonPath` | 取值路径，如 `$.id`、`$.user.name`、`$[*].price`、`$.items[*].qty` | 无 |
| `value` | 常量列，与 `jsonPath` 二选一 | 无 |
| `nullOrInvalidDataAction` | 路径未命中/值为 null 时的处理策略：`AS_NULL`（作为 null 传递）、`DEFAULT_VALUE`（用 `defaultValue` 填充）、`DIRTY_DATA`（该行计入脏数据） | `AS_NULL` |
| `defaultValue` | 仅 `nullOrInvalidDataAction=DEFAULT_VALUE` 时生效 | 无 |

插件级可选参数 `extractFromJsonLines`（仅 jsonl，默认 `true`）：设为 `false` 时不解析 JSON，每行原样作为一个字段输出（含空行）。

数组展开（`[*]`）语义：共享同一 `[*]` 前缀的多列按父数组下标对齐（缺失字段为 null）；不同前缀的 `[*]` 列在轴间做笛卡尔积；非数组列在展开的每一行重复。

配置样例（JSON 根数组）：

```json
{
    "name": "ftpreader",
    "parameter": {
        "protocol": "sftp",
        "host": "127.0.0.1",
        "port": 22,
        "username": "datax",
        "password": "",
        "path": ["/data/orders.json"],
        "fileFormat": "json",
        "column": [
            {"jsonPath": "$[*].orderId", "type": "string"},
            {"jsonPath": "$[*].amount", "type": "double"}
        ]
    }
}
```

注意：

* json 格式需要把整个文件读入内存后解析，不适合单文件过大的场景；大文件建议改用 jsonl 逐行流式读取。
* json/jsonl 同样支持 `compress`（gzip、bzip2）与 `encoding`。
* 同一作业下多个文件需适配同一套列配置。


## 4 性能报告



## 5 约束限制

略

## 6 FAQ

略

