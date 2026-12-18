package com.alibaba.datax.plugin.writer.oceanbasev10writer.ext;

import static org.apache.commons.lang3.StringUtils.EMPTY;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.alibaba.datax.common.util.Configuration;
import org.apache.commons.lang3.StringUtils;

public class ServerConnectInfo {

    private static final String SERVICE_PREFIX = "@SERVICE:";

    public String clusterName;
    public String tenantName;
    // userName doesn't contain tenantName or clusterName
    public String userName;
    public String password;
    public String databaseName;
    public String ipPort;
    public String jdbcUrl;
    public String host;
    public String port;
    public boolean publicCloud;
    public int rpcPort;
    public Configuration config;

    private final String fullUserName;
    private String serviceName;

    public ServerConnectInfo(final String jdbcUrl, final String username, final String password, Configuration config) {
        this.jdbcUrl = jdbcUrl;
        this.password = password;
        this.config = config;
        parseJdbcUrl(jdbcUrl);
        parseFullUserName(username);
        this.fullUserName = buildFullUserName();
    }

    private void parseJdbcUrl(final String jdbcUrl) {
        Pattern pattern = Pattern.compile("//([\\w\\.\\-]+:\\d+)/([^\\\\?]*)");
        Matcher matcher = pattern.matcher(jdbcUrl);
        if (matcher.find()) {
            String ipPort = matcher.group(1);
            String dbName = matcher.group(2);
            this.ipPort = ipPort;
            this.host = ipPort.split(":")[0];
            this.port = ipPort.split(":")[1];
            this.databaseName = dbName;
            this.publicCloud = host.endsWith("aliyuncs.com");
        } else {
            throw new RuntimeException("Invalid JDBC URL format");
        }
    }

    protected void parseFullUserName(final String fullUserName) {
        int tenantIndex = fullUserName.indexOf("@");
        int clusterIndex = fullUserName.indexOf("#");
        if (tenantIndex >= 0 && fullUserName.startsWith(SERVICE_PREFIX, tenantIndex)) {
            this.serviceName = fullUserName.substring(tenantIndex + SERVICE_PREFIX.length());
            if (tenantIndex == 0 || serviceName.isEmpty() || clusterIndex >= 0) {
                throw new IllegalArgumentException(
                        "Invalid service name username; expected user@SERVICE:service_name without cluster routing");
            }
            this.userName = fullUserName.substring(0, tenantIndex);
            this.tenantName = EMPTY;
            this.clusterName = EMPTY;
            return;
        }
        // 适用于jdbcUrl以||_dsc_ob10_dsc_开头的场景
        if (fullUserName.contains(":") && tenantIndex < 0) {
            String[] names = fullUserName.split(":");
            if (names.length != 3) {
                throw new RuntimeException("Invalid username format; expected cluster:tenant:user");
            } else {
                this.clusterName = names[0];
                this.tenantName = names[1];
                this.userName = names[2];
            }
        } else if (tenantIndex < 0) {
            // 适用于short jdbcUrl，且username中不含租户名（主要是公有云场景）
            this.userName = fullUserName;
            this.clusterName = EMPTY;
            this.tenantName = EMPTY;
        } else {
            // 适用于short jdbcUrl，且username中含租户名
            this.userName = fullUserName.substring(0, tenantIndex);
            if (clusterIndex < 0) {
                this.clusterName = EMPTY;
                this.tenantName = fullUserName.substring(tenantIndex + 1);
            } else {
                this.clusterName = fullUserName.substring(clusterIndex + 1);
                this.tenantName = fullUserName.substring(tenantIndex + 1, clusterIndex);
            }
        }
    }

    public String getFullUserName() {
        return this.fullUserName;
    }

    private String buildFullUserName() {
        if (isServiceNameConnection()) {
            return userName + SERVICE_PREFIX + serviceName;
        }
        StringBuilder builder = new StringBuilder();
        builder.append(userName);
        if (!EMPTY.equals(tenantName)) {
            builder.append("@").append(tenantName);
        }

        if (!EMPTY.equals(clusterName)) {
            builder.append("#").append(clusterName);
        }
        if (EMPTY.equals(this.clusterName) && EMPTY.equals(this.tenantName)) {
            return this.userName;
        }
        return builder.toString();
    }

    public boolean isServiceNameConnection() {
        return serviceName != null;
    }

    public boolean needResolveTenantName() {
        return isServiceNameConnection() || StringUtils.isBlank(this.tenantName);
    }

    /**
     * 通过当前连接获取实际租户名，供分区计算和旁路导入使用。
     * 后续 JDBC 连接沿用原登录用户名。
     */
    public void resolveTenantName(final Connection conn, final boolean isOracleCompatibleMode) throws SQLException {
        if (!needResolveTenantName()) {
            return;
        }
        String sql;
        if (isOracleCompatibleMode) {
            sql = "SELECT SYS_CONTEXT('USERENV', 'DB_NAME') AS TENANT_NAME FROM DUAL";
        } else {
            sql = "SELECT TENANT_NAME FROM oceanbase.DBA_OB_TENANTS";
        }
        try (Statement stmt = conn.createStatement(); ResultSet rs = stmt.executeQuery(sql)) {
            if (!rs.next()) {
                throw new SQLException("No tenant returned for the database connection");
            }
            String tenantName = rs.getString(1);
            if (tenantName == null || tenantName.trim().isEmpty() || rs.next()) {
                throw new SQLException("Expected exactly one tenant for the database connection");
            }
            this.tenantName = tenantName;
        }
    }

    public void setRpcPort(int rpcPort) {
        this.rpcPort = rpcPort;
    }
}
