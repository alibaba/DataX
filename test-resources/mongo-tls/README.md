# MongoDB TLS 测试夹具

这里存放 Testcontainers 集成测试用的自签名证书，用于验证 `mongodbreader` / `mongodbwriter`
的 `sslMode`（two-way / client-authentication / no-authentication）配置。

文件说明：

| 文件 | 用途 |
| --- | --- |
| `ca.crt` / `ca.jks` | 测试 CA 证书，`.jks` 供 `trustStorePath` 使用（口令 `changeit`） |
| `server.pem` | 服务端证书+私钥+CA 链，挂载给 mongod 的 `--tlsCertificateKeyFile` |
| `client.jks` / `client.p12` | 客户端证书+私钥，供 `keyStorePath` 使用（口令 `changeit`） |
| `generate.sh` | 重新生成上述文件的脚本 |

这些证书**只用于测试**，私钥随仓库提供没有任何安全影响；如需要重新生成：

```bash
cd mongodbreader/src/test/resources/mongo-tls
./generate.sh
```

注意：`mongodbwriter` 的集成测试复用同一份夹具（通过相对路径引用），
避免在两个模块里各存一份二进制证书。
