#!/usr/bin/env bash
#
# 重新生成 MongoDB TLS 集成测试用的自签证书夹具。
#
# 产物（本目录下）：
#   ca.crt / ca.key             测试 CA
#   ca.jks                      trustStore（口令 changeit）
#   server.crt / server.key     mongod 服务端证书
#   server.pem                  server.crt + server.key + ca.crt，供 --tlsCertificateKeyFile
#   client.crt / client.key     客户端证书
#   client.jks / client.p12     keyStore（口令 changeit）
#
# 证书只用于 Testcontainers 集成测试，有效期 10 年，CN 固定，勿用于任何真实环境。
#
# 用法：cd 到本目录后执行 ./generate.sh（需要 openssl + JDK8 keytool）
set -euo pipefail

cd "$(dirname "$0")"

PASSWORD=changeit
DAYS=3650

command -v openssl >/dev/null || { echo "需要 openssl" >&2; exit 1; }
command -v keytool >/dev/null || { echo "需要 keytool（JDK 8 及以上）" >&2; exit 1; }

# 1. 测试 CA
openssl req -x509 -newkey rsa:2048 -nodes -days "${DAYS}" \
    -keyout ca.key -out ca.crt \
    -subj "/CN=DataX Test CA" >/dev/null 2>&1

# 2. 服务端证书：SAN 带上 localhost 与 127.0.0.1，方便本地调试
openssl req -newkey rsa:2048 -nodes \
    -keyout server.key -out server.csr \
    -subj "/CN=localhost" >/dev/null 2>&1
printf "subjectAltName=DNS:localhost,IP:127.0.0.1\n" > server.ext
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
    -out server.crt -days "${DAYS}" -extfile server.ext >/dev/null 2>&1
cat server.crt server.key ca.crt > server.pem

# 3. 客户端证书
openssl req -newkey rsa:2048 -nodes \
    -keyout client.key -out client.csr \
    -subj "/CN=datax-client" >/dev/null 2>&1
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
    -out client.crt -days "${DAYS}" >/dev/null 2>&1

# 4. trustStore（只含 CA）
rm -f ca.jks
keytool -importcert -noprompt -alias datax-ca -file ca.crt \
    -keystore ca.jks -storetype JKS -storepass "${PASSWORD}" >/dev/null 2>&1

# 5. keyStore（客户端证书 + 私钥 + CA 链），同时产出 pkcs12 便于人工验证
rm -f client.p12 client.jks
openssl pkcs12 -export -in client.crt -inkey client.key -certfile ca.crt \
    -name datax-client -out client.p12 -passout pass:"${PASSWORD}" >/dev/null 2>&1
keytool -importkeystore -noprompt \
    -srckeystore client.p12 -srcstoretype PKCS12 -srcstorepass "${PASSWORD}" \
    -destkeystore client.jks -deststoretype JKS -deststorepass "${PASSWORD}" >/dev/null 2>&1

# 中间文件不保留
rm -f server.csr client.csr server.ext ca.srl

echo "已生成: ca.crt ca.jks server.pem client.p12 client.jks（口令 ${PASSWORD}）"