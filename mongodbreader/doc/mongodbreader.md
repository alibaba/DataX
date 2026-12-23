### Datax MongoDBReader
#### 1 快速介绍

MongoDBReader 插件利用 MongoDB 的java客户端MongoClient进行MongoDB的读操作。最新版本的Mongo已经将DB锁的粒度从DB级别降低到document级别，配合上MongoDB强大的索引功能，基本可以达到高性能的读取MongoDB的需求。

#### 2 实现原理

MongoDBReader通过Datax框架从MongoDB并行的读取数据，通过主控的JOB程序按照指定的规则对MongoDB中的数据进行分片，并行读取，然后将MongoDB支持的类型通过逐一判断转换成Datax支持的类型。

#### 3 功能说明
* 该示例从MongoDB读一份数据到ODPS。

	    {
	    "job": {
	        "setting": {
	            "speed": {
	                "channel": 2
	            }
	        },
	        "content": [
	            {
	                "reader": {
	                    "name": "mongodbreader",
	                    "parameter": {
	                        "address": ["127.0.0.1:27017"],
	                        "userName": "",
	                        "userPassword": "",
	                        "dbName": "tag_per_data",
	                        "collectionName": "tag_data12",
                            "authDb": "authDb",
                            "sslMode": "two-way",
                            "trustStorePath": "/path/to/trustStore",
                            "trustStorePwd": "",
                            "keyStorePath": "/path/to/keyStore",
                            "keyStorePwd": "",
	                        "column": [
	                            {
	                                "name": "unique_id",
	                                "type": "string"
	                            },
	                            {
	                                "name": "sid",
	                                "type": "string"
	                            },
	                            {
	                                "name": "user_id",
	                                "type": "string"
	                            },
	                            {
	                                "name": "auction_id",
	                                "type": "string"
	                            },
	                            {
	                                "name": "content_type",
	                                "type": "string"
	                            },
	                            {
	                                "name": "pool_type",
	                                "type": "string"
	                            },
	                            {
	                                "name": "frontcat_id",
	                                "type": "array",
	                                "splitter": ","
	                            },
	                            {
	                                "name": "categoryid",
	                                "type": "array",
	                                "splitter": ","
	                            },
	                            {
	                                "name": "gmt_create",
	                                "type": "string"
	                            },
	                            {
	                                "name": "taglist",
	                                "type": "array",
	                                "splitter": " "
	                            },
	                            {
	                                "name": "property",
	                                "type": "string"
	                            },
	                            {
	                                "name": "scorea",
	                                "type": "int"
	                            },
	                            {
	                                "name": "scoreb",
	                                "type": "int"
	                            },
	                            {
	                                "name": "scorec",
	                                "type": "int"
	                            }
	                        ]
	                    }
	                },
	                "writer": {
	                    "name": "odpswriter",
	                    "parameter": {
	                        "project": "tb_ai_recommendation",
	                        "table": "jianying_tag_datax_read_test01",
	                        "column": [
	                            "unique_id",
	                            "sid",
	                            "user_id",
	                            "auction_id",
	                            "content_type",
	                            "pool_type",
	                            "frontcat_id",
	                            "categoryid",
	                            "gmt_create",
	                            "taglist",
	                            "property",
	                            "scorea",
	                            "scoreb"
	                        ],
	                        "accessId": "**************",
	                        "accessKey": "********************",
	                        "truncate": true,
	                        "odpsServer": "xxx/api",
	                        "tunnelServer": "xxx"
	                    }
	                }
	            }
	        ]
	    }
        }
#### 4 参数说明

* address： MongoDB的数据地址信息，因为MonogDB可能是个集群，则ip端口信息需要以Json数组的形式给出。【未配置 uri 时必填；配置了 uri 时以 uri 中的主机为准】
* uri： MongoDB 连接串，例如 `mongodb://user:pass@host1:27017,host2:27017/admin?replicaSet=rs0`。配置后优先于 `address`/`userName`/`userPassword`/`authDb` 的拼接，主机、账号、鉴权库均以 uri 为准。【选填】
* option： 连接参数，map（JSON 对象）形式，合并进连接串的查询参数，同名参数以 option 为准（键忽略大小写）。支持 MongoDB 驱动识别的连接参数，如 `readPreference`、`readPreferenceTags`、`authSource`、`replicaSet`、`connectTimeoutMS`、`socketTimeoutMS`、`maxPoolSize` 等；值为数组时按重复键展开（如多组 `readPreferenceTags`）。【选填】
* userName：MongoDB的用户名。【选填】
* userPassword： MongoDB的密码。【选填】
* authDb: MongoDB认证数据库【选填】
* collectionName： MonogoDB的集合名。【必填】
* authDb: MongoDB 用户的鉴权数据库，默认为 dbName。【选填】
* sslMode: 是否启用 TLS 以及证书校验方式，不填则使用明文连接。【选填】
	* `two-way`：双向校验，需要同时提供 trustStore（校验服务端）与 keyStore（服务端校验客户端）。
	* `client-authentication`：服务端校验客户端证书，客户端直接信任服务端，只需 keyStore。
	* `no-authentication`：双向都不校验证书，只保证链路加密，仅建议在受信内网中使用。
	* 取值非法时会直接报参数错误，不会静默回退为明文连接。
* trustStorePath: 信任库文件路径，`two-way` 必填。支持 JKS 与 PKCS12（`.crt` 需先用 `openssl pkcs12` 转换）。【选填】
* trustStorePwd: 信任库密码，未设置时按空密码处理。【选填】
* keyStorePath: 客户端证书与私钥库路径，`two-way` 与 `client-authentication` 必填。支持 JKS 与 PKCS12。【选填】
* keyStorePwd: 密钥库密码。JKS 下需与生成密钥对时的口令一致，否则 JDK8 会抛 `UnrecoverableKeyException`。【选填】
* column：MongoDB的文档列名。【必填】
* name：Column的名字。【必填】
* type：Column的类型。【选填】。可选 `string`/`int`/`long`/`double`/`bool`/`bytes`/`date`/`array`/`document`/`document.array`。
  - `document`：嵌套文档整体作为一个字符串列读入，形态是扩展 JSON（例如 `{ "name" : "张", "age" : 25 }`），**是合法 JSON**，可以被 `mongodbwriter` 的 `json` 类型直接写回。
  - `document.array`：内嵌文档数组。与 `array` **行为完全相同**（两者都在 `KeyConstant.isArrayType` 里判定为数组），区别只在于语义：标记这列装的是子文档数组。
    - 元素全是标量时，按 `splitter` 拼成字符串（与本选项无关，与 `array` 一致）。
    - 元素含文档时，忽略 `splitter`，整列按扩展 JSON 数组下发（例如 `[ { "city" : "SH" }, { "city" : "BJ" } ]`），输出为合法 JSON。此时可以不配 `splitter`。
  - 若下游只需要某个叶子字段，用点号路径（如 `meta.city`）配 `document` 单独取一列，比取整个 `document` 再拆 JSON 更省事。
* splitter：因为MongoDB支持数组类型，但是Datax框架本身不支持数组类型，所以mongoDB读出来的数组类型要通过这个分隔符合并成字符串。列值为子文档数组（元素含文档）时不使用该参数。【`array` / `document.array` 且元素为标量时必填；其它类型忽略】
* query: MongoDB的额外查询条件。【选填】
* allowDiskUse：`splitVector` 不可用时，控制分片采样聚合（`$sample`）能否使用服务端临时磁盘空间。大集合带 `query` 采样触发排序内存限制（错误码 292）时，可在 reader 的 `parameter` 中配置 `"allowDiskUse": true`。设为 `false` 显式禁止，不设置则沿用服务端默认行为。不影响实际读取数据的 `find` 查询。【选填】

##### uri 与 option：配置 readPreferenceTags 等连接参数

address/userName/userPassword/authDb 只用于拼接基本连接信息，`readPreference=secondaryPreferred&readPreferenceTags=...`
这类连接参数可以通过 `option` 配置（或直接写在 `uri` 里）：

	    {
	        "address": ["127.0.0.1:27017", "127.0.0.1:27018"],
	        "userName": "user",
	        "userPassword": "pass",
	        "dbName": "mydb",
	        "authDb": "admin",
	        "collectionName": "mycol",
	        "option": {
	            "readPreference": "secondaryPreferred",
	            "readPreferenceTags": "role-cmgo:readonly-group",
	            "replicaSet": "rs0"
	        },
	        "column": [
	            {"name": "_id", "type": "string"}
	        ]
	    }

等价的 uri 写法：

	    "uri": "mongodb://user:pass@127.0.0.1:27017,127.0.0.1:27018/admin?replicaSet=rs0&readPreference=secondaryPreferred&readPreferenceTags=role-cmgo:readonly-group"

规则：

* 优先级：显式 `uri` > address/userName/userPassword/authDb 拼接；两种情况下 `option` 都会合并进查询参数，并覆盖同名参数（键忽略大小写，与驱动解析一致）。
* 按字段拼接时 userName/userPassword 会做 URL 编码，含特殊字符的密码可直接使用；authDb 作为默认鉴权库（authSource），可被 option 里的 `authSource` 覆盖。
* 多组 readPreferenceTags 用数组：`"readPreferenceTags": ["dc:ny,rack:1", "dc:la"]`。
* `readPreferenceTags` 需与支持标签的 `readPreference`（`secondary`/`secondaryPreferred`/`nearest`）同时配置；只配 tags 不配 readPreference 时标签不生效。
* uri/option 不能与 sslMode 同时配置（会报参数错误）；TLS 连接用 sslMode 相关参数配置。
* 参数取值非法（如 `readPreference=primary` 同时带标签）会在任务启动阶段报参数错误，而不是静默忽略。

#### 5 类型转换

| DataX 内部类型| MongoDB 数据类型    |
| -------- | -----  |
| Long     | int, Long |
| Double   | double |
| String   | string, array |
| Date     | date  |
| Boolean  | boolean |
| Bytes    | bytes |

嵌套文档（`document`）与子文档数组（`document.array`）同样落在 DataX 的 `String` 列上，内容为扩展 JSON 字符串。


#### 6 TLS 证书准备（sslMode 相关）

`trustStorePath` / `keyStorePath` 只接受 JKS 或 PKCS12 格式，直接拿 `.crt`/`.pem` 填进去会在任务启动阶段
报"无法按 PKCS12/JKS 解析"。以自签证书为例（手上有 CA 签发的证书时跳过第 1、2 步）：

```bash
# 1. 生成客户端私钥与证书请求
openssl req -newkey rsa:2048 -nodes -keyout client.key -out client.csr -subj "/CN=datax-client"
# 2. 由 CA 签发（若已有 CA，把 ca.crt/ca.key 换成自己的）
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out client.crt -days 3650
# 3. 转成 PKCS12，再导入 JKS —— keyStorePwd 必须与这里的口令一致
openssl pkcs12 -export -in client.crt -inkey client.key -certfile ca.crt \
    -name datax-client -out client.p12 -passout pass:changeit
keytool -importkeystore -noprompt -srckeystore client.p12 -srcstoretype PKCS12 \
    -srcstorepass changeit -destkeystore client.jks -deststoretype JKS -deststorepass changeit
# 4. 信任库（只放 CA）
keytool -importcert -noprompt -alias datax-ca -file ca.crt \
    -keystore ca.jks -storetype JKS -storepass changeit
```

然后按下面的方式填配置：

* `two-way` → `trustStorePath=ca.jks`、`keyStorePath=client.jks`
* `client-authentication` → 只需 `keyStorePath=client.jks`
* `no-authentication` → 不需要任何证书库

服务端对应的启动参数（MongoDB 4.4 示例）：

```bash
mongod --tlsMode requireTLS --tlsCertificateKeyFile server.pem \
       --tlsCAFile ca.crt --tlsAllowConnectionsWithoutCertificates
```

> `requireTLS` 要求客户端必须走 TLS；`--tlsAllowConnectionsWithoutCertificates` 是
> `no-authentication` 与 `client-authentication` 能连通的前提（这两种模式客户端不提交证书）。

#### 7 性能报告
#### 8 测试报告
