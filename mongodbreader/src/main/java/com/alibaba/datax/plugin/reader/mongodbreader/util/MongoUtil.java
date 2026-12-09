package com.alibaba.datax.plugin.reader.mongodbreader.util;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UnsupportedEncodingException;
import java.net.URLEncoder;
import java.net.UnknownHostException;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.reader.mongodbreader.KeyConstant;
import com.alibaba.datax.plugin.reader.mongodbreader.MongoDBReaderErrorCode;

import com.google.common.base.Joiner;
import com.google.common.base.Strings;
import com.mongodb.MongoClient;
import com.mongodb.MongoClientOptions;
import com.mongodb.MongoClientURI;
import com.mongodb.MongoCredential;
import com.mongodb.ServerAddress;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Created by jianying.wcj on 2015/3/17 0017.
 * Modified by mingyan.zc on 2016/6/13.
 */
public class MongoUtil {

    private static final Logger LOG = LoggerFactory.getLogger(MongoUtil.class);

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
     * 根据配置创建 MongoClient：
     * <ul>
     *   <li>配置了 sslMode 时走 TLS（不允许同时配置 uri/option）；</li>
     *   <li>配置了 uri 或 option 时按 MongoClientURI 解析连接串；</li>
     *   <li>其余情况保持原有行为。</li>
     * </ul>
     *
     * @param database 鉴权库；无鉴权信息时该参数不参与连接
     */
    public static MongoClient createMongoClient(Configuration conf, String userName, String password, String database) {
        String sslMode = conf.getString(KeyConstant.SSL_MODE);
        boolean useUri = !Strings.isNullOrEmpty(conf.getString(KeyConstant.MONGO_URI));
        Map<String, Object> option = readOption(conf);
        boolean hasOption = option != null && !option.isEmpty();
        if (!Strings.isNullOrEmpty(sslMode)) {
            if (useUri || hasOption) {
                throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,
                        "uri/option 不能与 sslMode 同时配置，TLS 连接请继续使用 sslMode 相关参数");
            }
            return initSslMongoClient(conf, userName, password, database);
        }
        if (useUri || hasOption) {
            return initUriMongoClient(conf, userName, password, database);
        }
        return createPlainMongoClient(conf, userName, password, database);
    }

    /**
     * 读取 option 配置：要求是 map（JSON 对象），未配置时返回 null。
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> readOption(Configuration conf) {
        Object option = conf.get(KeyConstant.MONGO_OPTION);
        if (option == null) {
            return null;
        }
        if (!(option instanceof Map)) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,
                    "option 需要是 map（JSON 对象），例如 {\"readPreference\": \"secondaryPreferred\"}");
        }
        return (Map<String, Object>) option;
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

    /**
     * 配置了 uri 或 option 时的连接方式：统一交给 MongoClientURI 解析，
     * 使 readPreference/readPreferenceTags/authSource/replicaSet 等连接参数生效。
     */
    private static MongoClient initUriMongoClient(Configuration conf, String userName, String password, String database) {
        MongoClientURI uri = buildMongoClientURI(conf, userName, password, database);
        LOG.info("MongoDB reader connects with uri: {}", maskPassword(uri.getURI()));
        try {
            return new MongoClient(uri);
        } catch (Exception e) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.UNEXCEPT_EXCEPTION,
                    "创建 MongoClient 失败: " + e.getMessage(), e);
        }
    }

    /**
     * 构造连接串并解析为 MongoClientURI。优先级规则：
     * <ol>
     *   <li>显式配置了 uri 时直接使用，不再用 address/userName/password/database 拼接；</li>
     *   <li>否则用旧字段 address/userName/password/database 拼接；</li>
     *   <li>两种情况下 option（map）都会合并进查询参数，并覆盖同名参数（键忽略大小写）。</li>
     * </ol>
     *
     * @param database 鉴权库，作为拼接连接串的路径部分（即默认 authSource）
     */
    public static MongoClientURI buildMongoClientURI(Configuration conf, String userName, String password, String database) {
        String baseUri = conf.getString(KeyConstant.MONGO_URI);
        if (Strings.isNullOrEmpty(baseUri)) {
            baseUri = buildUriFromLegacyFields(conf, userName, password, database);
        } else {
            baseUri = baseUri.trim();
        }
        String mergedUri = mergeOptionIntoUri(baseUri, readOption(conf));
        try {
            return new MongoClientURI(mergedUri);
        } catch (IllegalArgumentException e) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,
                    "uri/option 解析失败: " + e.getMessage(), e);
        }
    }

    /**
     * 用旧字段拼接连接串。用户名/密码做 URL 编码，避免特殊字符破坏 URI 结构；
     * 鉴权库作为路径部分，与旧逻辑 MongoCredential.createCredential(userName, database, ...) 等价。
     */
    private static String buildUriFromLegacyFields(Configuration conf, String userName, String password, String database) {
        List<Object> addressList = conf.getList(KeyConstant.MONGO_ADDRESS);
        if (!isHostPortPattern(addressList)) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE, "不合法参数: address 需要 host:port 形式");
        }
        StringBuilder uri = new StringBuilder("mongodb://");
        if (!Strings.isNullOrEmpty(userName) && !Strings.isNullOrEmpty(password)) {
            uri.append(urlEncode(userName)).append(':').append(urlEncode(password)).append('@');
        }
        uri.append(Joiner.on(',').join(addressList));
        if (!Strings.isNullOrEmpty(database)) {
            uri.append('/').append(urlEncode(database));
        }
        return uri.toString();
    }

    /**
     * 把 option 合并进连接串的查询参数：同名参数以 option 为准（键按小写比较，
     * 与驱动忽略大小写的解析一致）；option 值为数组时按重复键展开（如多组 readPreferenceTags）。
     */
    private static String mergeOptionIntoUri(String baseUri, Map<String, Object> option) {
        if (option == null || option.isEmpty()) {
            return baseUri;
        }
        int queryStart = baseUri.indexOf('?');
        String prefix = queryStart < 0 ? baseUri : baseUri.substring(0, queryStart);
        String query = queryStart < 0 ? "" : baseUri.substring(queryStart + 1);
        // 驱动要求 '?' 前必须有 '/' 路径段：mongodb://host:port?key=value 是非法的
        if (prefix.startsWith("mongodb://") && prefix.indexOf('/', "mongodb://".length()) < 0) {
            prefix = prefix + "/";
        }

        Map<String, List<String>> merged = new LinkedHashMap<String, List<String>>();
        for (String piece : query.split("&")) {
            if (piece.isEmpty()) {
                continue;
            }
            int eq = piece.indexOf('=');
            String key = (eq < 0 ? piece : piece.substring(0, eq)).toLowerCase(Locale.ENGLISH);
            List<String> pieces = merged.get(key);
            if (pieces == null) {
                pieces = new ArrayList<String>();
                merged.put(key, pieces);
            }
            pieces.add(piece);
        }
        for (Map.Entry<String, Object> entry : option.entrySet()) {
            String key = entry.getKey();
            Object value = entry.getValue();
            if (Strings.isNullOrEmpty(key) || value == null) {
                continue;
            }
            List<String> pieces = new ArrayList<String>();
            if (value instanceof List) {
                for (Object element : (List<?>) value) {
                    if (element != null) {
                        pieces.add(urlEncode(key) + "=" + encodeOptionValue(key, element));
                    }
                }
            } else {
                pieces.add(urlEncode(key) + "=" + encodeOptionValue(key, value));
            }
            if (!pieces.isEmpty()) {
                merged.put(key.toLowerCase(Locale.ENGLISH), pieces);
            }
        }

        StringBuilder result = new StringBuilder(prefix);
        boolean first = true;
        for (List<String> pieces : merged.values()) {
            for (String piece : pieces) {
                result.append(first ? '?' : '&').append(piece);
                first = false;
            }
        }
        return result.toString();
    }

    /**
     * option 值只支持标量（字符串/数字/布尔）；嵌套对象/数组无法对应连接串参数，直接报参数错误。
     */
    private static String encodeOptionValue(String key, Object value) {
        if (value instanceof Map || value instanceof List) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,
                    "option." + key + " 只支持标量或标量数组值");
        }
        return urlEncode(String.valueOf(value));
    }

    /**
     * 连接串 userinfo/查询参数值的 URL 编码，驱动解析时会解码回原值。
     */
    private static String urlEncode(String value) {
        try {
            return URLEncoder.encode(value, "UTF-8");
        } catch (UnsupportedEncodingException e) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.UNEXCEPT_EXCEPTION, "UTF-8 编码不支持", e);
        }
    }

    /**
     * 日志里隐去连接串中的密码。
     */
    private static String maskPassword(String uri) {
        return uri.replaceAll("(mongodb://[^/@:]*:)[^/@]*(@)", "$1***$2");
    }

    public static MongoClient initMongoClient(Configuration conf) {

        List<Object> addressList = conf.getList(KeyConstant.MONGO_ADDRESS);
        if(addressList == null || addressList.size() <= 0) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,"不合法参数");
        }
        try {
            return new MongoClient(parseServerAddress(addressList));
        } catch (UnknownHostException e) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_ADDRESS,"不合法的地址");
        } catch (NumberFormatException e) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,"不合法参数");
        } catch (Exception e) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.UNEXCEPT_EXCEPTION,"未知异常");
        }
    }

    public static MongoClient initCredentialMongoClient(Configuration conf, String userName, String password, String database) {

        List<Object> addressList = conf.getList(KeyConstant.MONGO_ADDRESS);
        if(!isHostPortPattern(addressList)) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,"不合法参数");
        }
        try {
            MongoCredential credential = MongoCredential.createCredential(userName, database, password.toCharArray());
            return new MongoClient(parseServerAddress(addressList), Arrays.asList(credential));

        } catch (UnknownHostException e) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_ADDRESS,"不合法的地址");
        } catch (NumberFormatException e) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,"不合法参数");
        } catch (Exception e) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.UNEXCEPT_EXCEPTION,"未知异常");
        }
    }

    /**
     * 按 sslMode 建立 TLS 连接。支持 two-way / client-authentication / no-authentication 三种取值，
     * 取值不受支持时抛出 ILLEGAL_VALUE（而不是静默回退成明文连接）。
     *
     * <p>注意：这里通过 SSLSocketFactory 注入信任/密钥库，不使用
     * System.setProperty("javax.net.ssl.trustStore")，避免同一 JVM 内多个任务互相覆盖。</p>
     */
    public static MongoClient initSslMongoClient(Configuration conf, String userName, String password, String database) {
        String sslMode = conf.getString(KeyConstant.SSL_MODE);
        if (Strings.isNullOrEmpty(sslMode)) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,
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
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,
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
            throw DataXException.asDataXException(MongoDBReaderErrorCode.UNEXCEPT_EXCEPTION,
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
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,
                    String.format("sslMode 需要 %s 配置，当前为空", pathKey));
        }
        File file = new File(path);
        if (!file.isFile()) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,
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
        throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,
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
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,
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
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_VALUE,"不合法参数: address 需要 host:port 形式");
        }
        try {
            return parseServerAddress(addressList);
        } catch (UnknownHostException e) {
            throw DataXException.asDataXException(MongoDBReaderErrorCode.ILLEGAL_ADDRESS,"不合法的地址");
        }
    }
}