package com.alibaba.datax.plugin.writer.mongodbwriter.util;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.writer.mongodbwriter.KeyConstant;
import com.alibaba.datax.plugin.writer.mongodbwriter.MongoDBWriterErrorCode;
import com.google.common.base.Strings;
import com.mongodb.MongoClient;
import com.mongodb.MongoClientOptions;
import com.mongodb.MongoCredential;
import com.mongodb.ServerAddress;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.UnknownHostException;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class MongoUtil {

    /**
     * 双向验证：客户端校验服务端证书，服务端也校验客户端证书
     */
    public static final String SSL_MODE_TWO_WAY = "two-way";
    /**
     * 服务端校验客户端证书，客户端直接信任服务端证书
     */
    public static final String SSL_MODE_CLIENT_AUTHENTICATION = "client-authentication";
    /**
     * 双向都不校验证书（仅加密传输），不推荐用于生产环境
     */
    public static final String SSL_MODE_NO_AUTHENTICATION = "no-authentication";

    /**
     * 根据配置创建 MongoClient：配置了 sslMode 时走 TLS，否则保持原有行为。
     *
     * @param database 鉴权库；无鉴权信息时该参数不参与连接
     */
    public static MongoClient createMongoClient(Configuration conf, String userName, String password, String database) {
        String sslMode = conf.getString(KeyConstant.SSL_MODE);
        if (Strings.isNullOrEmpty(sslMode)) {
            return createPlainMongoClient(conf, userName, password, database);
        }
        return initSslMongoClient(conf, userName, password, database);
    }

    /**
     * 未配置 sslMode 时的原有逻辑：有用户名密码走鉴权，否则走匿名连接。
     */
    private static MongoClient createPlainMongoClient(Configuration conf, String userName, String password, String database) {
        if (!Strings.isNullOrEmpty(userName) && !Strings.isNullOrEmpty(password)) {
            return initCredentialMongoClient(conf, userName, password, database);
        }
        return initMongoClient(conf);
    }

    public static MongoClient initMongoClient(Configuration conf) {

        List<Object> addressList = conf.getList(KeyConstant.MONGO_ADDRESS);
        if(addressList == null || addressList.size() <= 0) {
            throw DataXException.asDataXException(MongoDBWriterErrorCode.ILLEGAL_VALUE,"不合法参数");
        }
        try {
            return new MongoClient(parseServerAddress(addressList));
        } catch (UnknownHostException e) {
           throw DataXException.asDataXException(MongoDBWriterErrorCode.ILLEGAL_ADDRESS,"不合法的地址");
        } catch (NumberFormatException e) {
           throw DataXException.asDataXException(MongoDBWriterErrorCode.ILLEGAL_VALUE,"不合法参数");
        } catch (Exception e) {
            throw DataXException.asDataXException(MongoDBWriterErrorCode.UNEXCEPT_EXCEPTION,"未知异常");
        }
    }

    public static MongoClient initCredentialMongoClient(Configuration conf,String userName,String password,String database) {

        List<Object> addressList = conf.getList(KeyConstant.MONGO_ADDRESS);
        if(!isHostPortPattern(addressList)) {
            throw DataXException.asDataXException(MongoDBWriterErrorCode.ILLEGAL_VALUE,"不合法参数");
        }
        try {
            MongoCredential credential = MongoCredential.createCredential(userName, database, password.toCharArray());
            return new MongoClient(parseServerAddress(addressList), Arrays.asList(credential));

        } catch (UnknownHostException e) {
            throw DataXException.asDataXException(MongoDBWriterErrorCode.ILLEGAL_ADDRESS,"不合法的地址");
        } catch (NumberFormatException e) {
            throw DataXException.asDataXException(MongoDBWriterErrorCode.ILLEGAL_VALUE,"不合法参数");
        } catch (Exception e) {
            throw DataXException.asDataXException(MongoDBWriterErrorCode.UNEXCEPT_EXCEPTION,"未知异常");
        }
    }

    /**
     * 按 sslMode 建立 TLS 连接。支持 two-way / client-authentication / no-authentication 三种取值，
     * 取值不受支持时抛出 ILLEGAL_VALUE（而不是静默回退成明文连接）。
     *
     * <p>注意：这里通过 SSLSocketFactory 注入信任/密钥库，不使用
     * System.setProperty("javax.net.ssl.trustStore")，避免同一 JVM 内多个任务互相覆盖。</p>
     */
    public static MongoClient initSslMongoClient(Configuration conf,String userName,String password,String database) {
        String sslMode = conf.getString(KeyConstant.SSL_MODE);
        if (Strings.isNullOrEmpty(sslMode)) {
            throw DataXException.asDataXException(MongoDBWriterErrorCode.ILLEGAL_VALUE,
                    "配置了 SSL 相关参数时必须同时指定 sslMode，可选值: two-way / client-authentication / no-authentication");
        }

        List<ServerAddress> addressList = parseServerAddress(conf);
        SSLContext sslContext;
        if (SSL_MODE_TWO_WAY.equals(sslMode)) {
            // 双向验证：客户端证书 + 服务端证书都要校验
            KeyStore keyStore = loadKeyStore(conf, KeyConstant.KEY_STORE_PATH, KeyConstant.KEY_STORE_PWD);
            sslContext = buildSslContext(keyStore, storePassword(conf, KeyConstant.KEY_STORE_PWD),
                    loadKeyStore(conf, KeyConstant.TRUST_STORE_PATH, KeyConstant.TRUST_STORE_PWD));
        } else if (SSL_MODE_CLIENT_AUTHENTICATION.equals(sslMode)) {
            // 服务端校验客户端身份，客户端直接信任服务端
            KeyStore keyStore = loadKeyStore(conf, KeyConstant.KEY_STORE_PATH, KeyConstant.KEY_STORE_PWD);
            sslContext = buildSslContext(keyStore, storePassword(conf, KeyConstant.KEY_STORE_PWD), null);
        } else if (SSL_MODE_NO_AUTHENTICATION.equals(sslMode)) {
            // 双向都不校验证书
            sslContext = buildSslContext(null, null, null);
        } else {
            throw DataXException.asDataXException(MongoDBWriterErrorCode.ILLEGAL_VALUE,
                    String.format("不支持的 sslMode: [%s]，可选值: two-way / client-authentication / no-authentication", sslMode));
        }
        return newSslMongoClient(addressList, userName, password, database, sslContext);
    }

    private static MongoClient newSslMongoClient(List<ServerAddress> addressList, String userName, String password,
                                                 String database, SSLContext sslContext) {
        MongoClientOptions options = MongoClientOptions.builder()
                .sslEnabled(true)
                .socketFactory(sslContext.getSocketFactory())
                // 测试/自建环境中的证书通常不带 DataX 机器的 host，允许 hostname 不匹配
                .sslInvalidHostNameAllowed(true)
                .build();
        List<MongoCredential> credentials = buildCredentials(userName, password, database);
        if (credentials.isEmpty()) {
            return new MongoClient(addressList, options);
        }
        return new MongoClient(addressList, credentials, options);
    }

    /**
     * 用户名密码都非空时才建立鉴权信息，避免 SSL 场景下未配置账号时出现 NPE。
     */
    private static List<MongoCredential> buildCredentials(String userName, String password, String database) {
        if (Strings.isNullOrEmpty(userName) || Strings.isNullOrEmpty(password)) {
            return Collections.emptyList();
        }
        return Collections.singletonList(MongoCredential.createCredential(userName, database, password.toCharArray()));
    }

    /**
     * 用密钥库（可为 null）和信任库（可为 null）构造 SSLContext。
     * 传 null 表示该方向不校验证书。
     *
     * @param keyStore      客户端证书库，null 表示不提供客户端证书
     * @param keyStorePwd   密钥库中私钥的口令；JKS 下必须与库口令一致（JDK8 传 null 会抛
     *                      UnrecoverableKeyException: Password must not be null）
     * @param trustStore    信任库，null 表示不校验服务端证书
     */
    private static SSLContext buildSslContext(KeyStore keyStore, char[] keyStorePwd, KeyStore trustStore) {
        try {
            KeyManagerFactory kmf = null;
            if (keyStore != null) {
                kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
                kmf.init(keyStore, keyStorePwd);
            }
            TrustManager[] trustManagers = null;
            if (trustStore != null) {
                TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                tmf.init(trustStore);
                trustManagers = tmf.getTrustManagers();
            } else {
                trustManagers = new TrustManager[]{new TrustAllManager()};
            }
            SSLContext sslContext = SSLContext.getInstance("TLS");
            sslContext.init(kmf == null ? null : kmf.getKeyManagers(), trustManagers, new SecureRandom());
            return sslContext;
        } catch (Exception e) {
            throw DataXException.asDataXException(MongoDBWriterErrorCode.UNEXCEPT_EXCEPTION,
                    "初始化 SSLContext 失败: " + e.getMessage(), e);
        }
    }

    /**
     * 加载密钥库/信任库。用户可能提供 jks 或 pkcs12（文档推荐把 .crt 转成 pkcs12），
     * 因此这里不再固定 KeyStore.getDefaultType()，而是依次尝试两种类型。
     */
    private static KeyStore loadKeyStore(Configuration conf, String pathKey, String passwordKey) {
        String path = conf.getString(pathKey);
        String password = conf.getString(passwordKey);
        if (Strings.isNullOrEmpty(path)) {
            throw DataXException.asDataXException(MongoDBWriterErrorCode.ILLEGAL_VALUE,
                    String.format("sslMode 需要 %s 配置，当前为空", pathKey));
        }
        File file = new File(path);
        if (!file.isFile()) {
            throw DataXException.asDataXException(MongoDBWriterErrorCode.ILLEGAL_VALUE,
                    String.format("%s 指向的文件不存在: %s", pathKey, path));
        }
        char[] storePassword = toPassword(password);
        byte[] content = readAllBytes(file);
        Exception lastError = null;
        for (String type : new String[]{"PKCS12", "JKS"}) {
            try {
                KeyStore keyStore = KeyStore.getInstance(type);
                keyStore.load(new ByteArrayInputStream(content), storePassword);
                return keyStore;
            } catch (Exception e) {
                lastError = e;
            }
        }
        throw DataXException.asDataXException(MongoDBWriterErrorCode.ILLEGAL_VALUE,
                String.format("%s 无法按 PKCS12/JKS 解析: %s", pathKey, path), lastError);
    }

    /**
     * 读取证书库口令：未配置时按空口令处理。
     */
    private static char[] storePassword(Configuration conf, String passwordKey) {
        return toPassword(conf.getString(passwordKey));
    }

    /**
     * JDK8 的 KeyManagerFactory.init 不接受 null 口令，统一转成 char[]。
     */
    private static char[] toPassword(String password) {
        return Strings.isNullOrEmpty(password) ? new char[0] : password.toCharArray();
    }

    private static byte[] readAllBytes(File file) {
        InputStream in = null;
        try {
            in = new FileInputStream(file);
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buffer = new byte[8192];
            int read;
            while ((read = in.read(buffer)) != -1) {
                out.write(buffer, 0, read);
            }
            return out.toByteArray();
        } catch (IOException e) {
            throw DataXException.asDataXException(MongoDBWriterErrorCode.ILLEGAL_VALUE,
                    "读取证书库文件失败: " + file.getPath(), e);
        } finally {
            if (in != null) {
                try {
                    in.close();
                } catch (IOException ignored) {
                    // 关闭失败不影响主流程
                }
            }
        }
    }

    /**
     * 服务端证书不做校验时使用的 TrustManager。
     */
    private static final class TrustAllManager implements X509TrustManager {
        @Override
        public void checkClientTrusted(X509Certificate[] x509Certificates, String s) throws CertificateException {
        }

        @Override
        public void checkServerTrusted(X509Certificate[] x509Certificates, String s) throws CertificateException {
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return new X509Certificate[0];
        }
    }

    /**
     * 判断地址类型是否符合要求
     * @param addressList
     * @return
     */
    private static boolean isHostPortPattern(List<Object> addressList) {
        if(addressList == null || addressList.size() <= 0) {
            return false;
        }
        for(Object address : addressList) {
            String regex = "(\\S+):([0-9]+)";
            if(!((String)address).matches(regex)) {
                return false;
            }
        }
        return true;
    }
    /**
     * 转换为mongo地址协议
     * @param rawAddressList
     * @return
     */
    private static List<ServerAddress> parseServerAddress(List<Object> rawAddressList) throws UnknownHostException{
        List<ServerAddress> addressList = new ArrayList<ServerAddress>();
        for(Object address : rawAddressList) {
            String[] tempAddress = ((String)address).split(":");
            try {
                ServerAddress sa = new ServerAddress(tempAddress[0],Integer.valueOf(tempAddress[1]));
                addressList.add(sa);
            } catch (Exception e) {
                throw new UnknownHostException();
            }
        }
        return addressList;
    }

    /**
     * SSL 连接复用同一套地址校验规则，校验失败时抛出带 key 的 ILLEGAL_VALUE。
     */
    private static List<ServerAddress> parseServerAddress(Configuration conf) {
        List<Object> addressList = conf.getList(KeyConstant.MONGO_ADDRESS);
        if(!isHostPortPattern(addressList)) {
            throw DataXException.asDataXException(MongoDBWriterErrorCode.ILLEGAL_VALUE,"不合法参数: address 需要 host:port 形式");
        }
        try {
            return parseServerAddress(addressList);
        } catch (UnknownHostException e) {
            throw DataXException.asDataXException(MongoDBWriterErrorCode.ILLEGAL_ADDRESS,"不合法的地址");
        }
    }

    public static void main(String[] args) {
        try {
            ArrayList hostAddress = new ArrayList();
            hostAddress.add("127.0.0.1:27017");
            System.out.println(MongoUtil.isHostPortPattern(hostAddress));
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}