### Datax MongoDBWriter
#### 1 快速介绍

MongoDBWriter 插件利用 MongoDB 的java客户端MongoClient进行MongoDB的写操作。最新版本的Mongo已经将DB锁的粒度从DB级别降低到document级别，配合上MongoDB强大的索引功能，基本可以满足数据源向MongoDB写入数据的需求，针对数据更新的需求，通过配置业务主键的方式也可以实现。

#### 2 实现原理

MongoDBWriter通过Datax框架获取Reader生成的数据，然后将Datax支持的类型通过逐一判断转换成MongoDB支持的类型。其中一个值得指出的点就是Datax本身不支持数组类型，但是MongoDB支持数组类型，并且数组类型的索引还是蛮强大的。为了使用MongoDB的数组类型，则可以通过参数的特殊配置，将字符串可以转换成MongoDB中的数组。类型转换之后，就可以依托于Datax框架并行的写入MongoDB。

#### 3 功能说明
* 该示例从ODPS读一份数据到MongoDB。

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
                    "name": "odpsreader",
                    "parameter": {
                        "accessId": "********",
                        "accessKey": "*********",
                        "project": "tb_ai_recommendation",
                        "table": "jianying_tag_datax_test",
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
                        "splitMode": "record",
                        "odpsServer": "http://xxx/api"
                    }
                },
                "writer": {
                    "name": "mongodbwriter",
                    "parameter": {
                        "address": [
                            "127.0.0.1:27017"
                        ],
                        "userName": "",
                        "userPassword": "",
                        "dbName": "tag_per_data",
                        "collectionName": "tag_data",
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
                                "splitter": " "
                            },
                            {
                                "name": "categoryid",
                                "type": "array",
                                "splitter": " "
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
                        ],
                      "writeMode": {
                        "isReplace": "true",
                        "replaceKey": "unique_id"
                      }
                    }
                }
            }
        ]
		}
		}

#### 4 参数说明

* address： MongoDB的数据地址信息，因为MonogDB可能是个集群，则ip端口信息需要以Json数组的形式给出。【必填】
* userName：MongoDB的用户名。【选填】
* userPassword： MongoDB的密码。【选填】
* collectionName： MonogoDB的集合名。【必填】
* authDb: MongoDB 用户的鉴权数据库，默认为 dbName。【选填】
* sslMode: 是否启用 TLS 以及证书校验方式，不填则保持原有的明文连接。【选填】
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
* type：Column的类型。【必填】。可选 `string`/`int`/`long`/`double`/`bool`/`bytes`/`date`/`array`/`objectid`/`json`。
  - `long`：除 LongColumn 外，也接受能精确表示为有符号 64 位整数的 DoubleColumn（例如关系库的 `NUMERIC`、`DECIMAL`），按 BSON Int64 写入。含非零小数部分或超出范围的 DoubleColumn 会使整条记录作为脏数据跳过。
  - `json`：把该列的值按 JSON 解析后写入（要求源端给出的是**合法 JSON**）。`mongodbreader` 的 `document` / 含文档元素的 `document.array` 下发的都是扩展 JSON（`$oid` / `$date` 这类包袋会被还原成 ObjectId / Date），可以直接喂给 `json`。
  - `objectid`：按 ObjectId 写入
  - 其它类型按字符串写入，不会被解析成子文档
* splitter：特殊分隔符，当且仅当要处理的字符串要用分隔符分隔为字符数组时，才使用这个参数，通过这个参数指定的分隔符，将字符串分隔存储到MongoDB的数组中。【选填】
* writeMode：指定了传输数据时更新的信息。【选填】
* isReplace：当设置为true时，表示针对相同的replaceKey做更新操作。【选填】
* replaceKey：replaceKey指定了每行记录的业务主键。用来做更新时使用。【选填】

#### 5 类型转换

| DataX 内部类型| MongoDB 数据类型    |
| -------- | -----  |
| Long     | int, Long |
| Double   | double |
| String   | string, array |
| Date     | date  |
| Boolean  | boolean |
| Bytes    | bytes |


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
