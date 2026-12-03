package com.alibaba.datax.plugin.writer.doriswriter;

import com.alibaba.datax.plugin.rdbms.util.DBUtil;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.plugin.rdbms.util.RdbmsException;
import com.alibaba.datax.plugin.rdbms.writer.Constant;
import com.alibaba.druid.sql.parser.ParserException;
import com.alibaba.fastjson2.JSON;
import com.google.common.base.Strings;
import org.apache.commons.codec.binary.Base64;
import org.apache.http.HttpEntity;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClientBuilder;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.*;

/**
 * jdbc util
 */
public class DorisUtil {
    private static final Logger LOG = LoggerFactory.getLogger(DorisUtil.class);

    /** FE 在 cloud 模式下把本地文件上传重定向到对象存储预签名地址时返回 307。 */
    private static final int HTTP_TEMPORARY_REDIRECT = 307;
    private static final int HTTP_MOVED_TEMPORARILY = 302;

    private DorisUtil() {}

    public static List<String> getDorisTableColumns( Connection conn, String databaseName, String tableName) {
        String currentSql = String.format("SELECT COLUMN_NAME FROM `information_schema`.`COLUMNS` WHERE `TABLE_SCHEMA` = '%s' AND `TABLE_NAME` = '%s' ORDER BY `ORDINAL_POSITION` ASC;", databaseName, tableName);
        List<String> columns = new ArrayList<> ();
        ResultSet rs = null;
        try {
            rs = DBUtil.query(conn, currentSql);
            while (DBUtil.asyncResultSetNext(rs)) {
                String colName = rs.getString("COLUMN_NAME");
                columns.add(colName);
            }
            return columns;
        } catch (Exception e) {
            throw RdbmsException.asQueryException(DataBaseType.MySql, e, currentSql, null, null);
        } finally {
            DBUtil.closeDBResources(rs, null, null);
        }
    }

    public static List<String> renderPreOrPostSqls(List<String> preOrPostSqls, String tableName) {
        if (null == preOrPostSqls) {
            return Collections.emptyList();
        }
        List<String> renderedSqls = new ArrayList<>();
        for (String sql : preOrPostSqls) {
            if (! Strings.isNullOrEmpty(sql)) {
                renderedSqls.add(sql.replace(Constant.TABLE_NAME_PLACEHOLDER, tableName));
            }
        }
        return renderedSqls;
    }

    public static void executeSqls(Connection conn, List<String> sqls) {
        Statement stmt = null;
        String currentSql = null;
        try {
            stmt = conn.createStatement();
            for (String sql : sqls) {
                currentSql = sql;
                DBUtil.executeSqlWithoutResultSet(stmt, sql);
            }
        } catch (Exception e) {
            throw RdbmsException.asQueryException(DataBaseType.MySql, e, currentSql, null, null);
        } finally {
            DBUtil.closeDBResources(null, stmt, null);
        }
    }

    public static void preCheckPrePareSQL( Keys options) {
        String table = options.getTable();
        List<String> preSqls = options.getPreSqlList();
        List<String> renderedPreSqls = DorisUtil.renderPreOrPostSqls(preSqls, table);
        if (null != renderedPreSqls && !renderedPreSqls.isEmpty()) {
            LOG.info("Begin to preCheck preSqls:[{}].", String.join(";", renderedPreSqls));
            for (String sql : renderedPreSqls) {
                try {
                    DBUtil.sqlValid(sql, DataBaseType.MySql);
                } catch ( ParserException e) {
                    throw RdbmsException.asPreSQLParserException(DataBaseType.MySql,e,sql);
                }
            }
        }
    }

    public static void preCheckPostSQL( Keys options) {
        String table = options.getTable();
        List<String> postSqls = options.getPostSqlList();
        List<String> renderedPostSqls = DorisUtil.renderPreOrPostSqls(postSqls, table);
        if (null != renderedPostSqls && !renderedPostSqls.isEmpty()) {
            LOG.info("Begin to preCheck postSqls:[{}].", String.join(";", renderedPostSqls));
            for(String sql : renderedPostSqls) {
                try {
                    DBUtil.sqlValid(sql, DataBaseType.MySql);
                } catch (ParserException e){
                    throw RdbmsException.asPostSQLParserException(DataBaseType.MySql,e,sql);
                }
            }
        }
    }

    public static <T> T checkNotNull(T reference) {
        if (reference == null) {
            throw new NullPointerException();
        } else {
            return reference;
        }
    }

    public static String getLoadHost(Keys options) throws IOException {
        List<String> hostList = options.getLoadUrlList();
        for (int i = 0; i < hostList.size(); i++) {
            String host = new StringBuilder("http://").append(hostList.get((i))).toString();
            if (checkConnection(host)) {
                return host;
            }
            continue;
        }
        throw new IOException ("load_url cannot be empty, or the host cannot connect.Please check your configuration.");
    }


    private static boolean checkConnection(String host) {
        try {
            URL url = new URL(host);
            HttpURLConnection co = (HttpURLConnection) url.openConnection();
            co.setConnectTimeout(5000);
            co.connect();
            co.disconnect();
            return true;
        } catch (Exception e1) {
            LOG.error("The connection failed, host is {}", host);
            return false;
        }
    }


    /**
     * 判断当前 Doris 该使用 Stream Load 还是 COPY INTO 写入。
     *
     * <p>COPY INTO 只存在于存算分离（cloud / 3.0+ compute-storage decoupled）部署：它依赖
     * 内部 stage（{@code @~}）把本地文件先传到对象存储，再由 FE 的 {@code CopyIntoAction}
     * 调度导入。存算一体的普通 Doris 没有内部 stage，FE 里的 {@code /copy/query} 与
     * {@code /copy/upload} 一旦被调用就会抛
     * {@code InternalCatalog cannot be cast to CloudInternalCatalog}。</p>
     *
     * <p>探测点是 {@code PUT /copy/upload}：cloud 模式下 FE 会返回 307 把请求重定向到
     * 对象存储的预签名地址；非 cloud 模式下 FE 统一返回 HTTP 200，body 里带
     * {@code code != 0} 的异常描述。因此「307 才是 cloud」比原来的
     * 「code == 401 才是非 cloud」可靠——后者用的是一个**不带认证**的 POST，
     * 401（Need auth information）只说明这个接口需要鉴权，与部署形态无关，
     * 于是任何 3.0+ 的普通 Doris 都会被误判成 copy into，写入必然失败。</p>
     *
     * <p>探测失败（网络异常、非预期响应）时返回 {@code true}，即回退到 Stream Load：
     * 它在所有 Doris 版本上都能用，失败面最小。</p>
     */
    public static boolean checkIsStreamLoad(Keys options) {
        final HttpClientBuilder httpClientBuilder = HttpClients
                .custom()
                .disableRedirectHandling();
        try (CloseableHttpClient httpclient = httpClientBuilder.build()) {
            String url = getLoadHost(options) + "/copy/upload";
            HttpPut httpPut = new HttpPut(url);
            httpPut.setHeader("fileName", "datax_probe_" + System.currentTimeMillis());
            httpPut.setHeader("Authorization", basicAuth(options.getUsername(), options.getPassword()));
            httpPut.setEntity(new StringEntity("", StandardCharsets.UTF_8));
            try (CloseableHttpResponse resp = httpclient.execute(httpPut)) {
                int status = resp.getStatusLine().getStatusCode();
                if (status == HTTP_TEMPORARY_REDIRECT || status == HTTP_MOVED_TEMPORARILY) {
                    // 能够拿到对象存储的预签名地址 => cloud 模式，走 COPY INTO
                    return false;
                }
                if (status == 200) {
                    HttpEntity entity = resp.getEntity();
                    if (entity != null) {
                        Map<String, Object> result = (Map<String, Object>) JSON.parse(
                                EntityUtils.toString(entity, StandardCharsets.UTF_8));
                        Object code = result == null ? null : result.get("code");
                        // 非 cloud：{"msg":"success","code":0,"data":{"code":"1","exception":...}}
                        // 认证失败等异常：code 为字符串 "1"；能判定的只有「copy 接口不可用」
                        if (code != null && !"0".equals(String.valueOf(code))) {
                            return true;
                        }
                    }
                }
            }
        } catch (Exception e) {
            LOG.warn("Failed to detect whether Doris runs in cloud mode, fall back to stream load.", e);
        }
        return true;
    }

    private static String basicAuth(String username, String password) {
        String auth = username + ":" + (password == null ? "" : password);
        return "Basic " + Base64.encodeBase64String(auth.getBytes(StandardCharsets.UTF_8));
    }


    public static byte[] addRows(Keys options, List<byte[]> rows, int totalBytes) {
        if (Keys.StreamLoadFormat.CSV.equals(options.getStreamLoadFormat())) {
            Map<String, Object> props = (options.getLoadProps() == null ? new HashMap<>() : options.getLoadProps());
            byte[] lineDelimiter = DelimiterParser.parse((String) props.get("line_delimiter"), "\n").getBytes(StandardCharsets.UTF_8);
            ByteBuffer bos = ByteBuffer.allocate(totalBytes + rows.size() * lineDelimiter.length);
            for (byte[] row : rows) {
                bos.put(row);
                bos.put(lineDelimiter);
            }
            return bos.array();
        }

        if (Keys.StreamLoadFormat.JSON.equals(options.getStreamLoadFormat())) {
            ByteBuffer bos = ByteBuffer.allocate(totalBytes + (rows.isEmpty() ? 2 : rows.size() + 1));
            bos.put("[".getBytes(StandardCharsets.UTF_8));
            byte[] jsonDelimiter = ",".getBytes(StandardCharsets.UTF_8);
            boolean isFirstElement = true;
            for (byte[] row : rows) {
                if (!isFirstElement) {
                    bos.put(jsonDelimiter);
                }
                bos.put(row);
                isFirstElement = false;
            }
            bos.put("]".getBytes(StandardCharsets.UTF_8));
            return bos.array();
        }
        throw new RuntimeException("Failed to join rows data, unsupported `format` from stream load properties:");
    }

    public static boolean isNullOrEmpty(Map<?, ?> map) {
        return map == null || map.isEmpty();
    }
}
