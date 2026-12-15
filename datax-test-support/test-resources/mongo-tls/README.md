# MongoDB TLS 测试夹具

这里存放 Testcontainers 集成测试用的自签名证书，用于验证 `mongodbreader` / `mongodbwriter`
的 `sslMode`（two-way / client-authentication / no-authentication）配置。
目录归属 `datax-test-support` 模块（`datax-test-support/test-resources/mongo-tls`），
放在 `src` 之外以免生成的私钥被当作资源打进 jar。

文件说明：

| 文件 | 用途 |
| --- | --- |
| `ca.crt` / `ca.jks` | 测试 CA 证书，`.jks` 供 `trustStorePath` 使用（口令 `changeit`） |
| `server.pem` | 服务端证书+私钥+CA 链，挂载给 mongod 的 `--tlsCertificateKeyFile` |
| `client.jks` / `client.p12` | 客户端证书+私钥，供 `keyStorePath` 使用（口令 `changeit`） |
| `generate.sh` | 重新生成上述文件的脚本 |

证书与私钥**不入库**（`.gitignore` 只放行本文件、`.gitignore` 与 `generate.sh`，含私钥的文件
提交会被 GitHub 私钥扫描拦截）。首次运行集成测试时由 `MongoTlsFixtures` 检测夹具缺失并自动执行
`generate.sh`，因此不需要额外准备步骤；也可以手动重新生成：

```bash
cd datax-test-support/test-resources/mongo-tls
./generate.sh
```

注意：`mongodbreader` 与 `mongodbwriter` 的集成测试复用同一份夹具（各自通过 `user.dir`
向上查找仓库根目录定位），避免在两个模块里各存一份二进制证书。

`generate.sh` 内部是"先删后建"（`rm -f` + 覆盖写），因此**不能并发执行**：两个进程同时跑会
各删掉对方刚写出的文件，最终两边都 exit 1 且目录里一个夹具都不剩。`MongoTlsFixtures` 因此用
文件锁（`java.io.tmpdir` 下的 `datax-mongo-tls-fixtures-*.lock`）串行化生成过程，并做双重检查，
所以 `./mvnw -T 1C` 并行构建两个模块、或两个模块的测试同时冷启动都是安全的。
