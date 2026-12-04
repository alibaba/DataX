package com.alibaba.datax.plugin.writer.paimonwriter;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.VarBinaryType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.alibaba.datax.plugin.writer.paimonwriter.Key.*;
import static com.alibaba.datax.plugin.writer.paimonwriter.PaimonWriterErrorCode.*;

/**
 * Paimon Catalog / Hadoop 配置 / 建表相关的公共逻辑，Job 与 Task 共用。
 */
final class PaimonCatalogUtils {

    private static final Logger LOG = LoggerFactory.getLogger(PaimonCatalogUtils.class);

    private static final Pattern TYPE_PATTERN =
            Pattern.compile("^\\s*([A-Za-z0-9_ ]+?)\\s*(?:\\(\\s*(\\d+)\\s*(?:,\\s*(\\d+)\\s*)?\\))?\\s*$");

    private PaimonCatalogUtils() {
    }

    static Catalog createCatalog(Configuration conf) {
        String catalogType = conf.getNecessaryValue(CATALOG_TYPE, PAIMON_PARAM_LOST);
        String warehouse = conf.getNecessaryValue(CATALOG_PATH, PAIMON_PARAM_LOST);

        org.apache.hadoop.conf.Configuration hadoopConf = buildHadoopConf(conf);
        Options options = new Options();
        options.set("warehouse", warehouse);

        try {
            if (CATALOG_TYPE_FILE.equalsIgnoreCase(catalogType)) {
                // file catalog 不注册 metastore，库表就是 warehouse 下的目录
                return CatalogFactory.createCatalog(CatalogContext.create(options, hadoopConf));
            }
            if (CATALOG_TYPE_HIVE.equalsIgnoreCase(catalogType)) {
                options.set("metastore", CATALOG_TYPE_HIVE);
                // 数据留在 warehouse 里，HMS 只登记外表位置
                options.set("table.type", "external");

                String metastoreUri = conf.getString(METASTORE_URI);
                String hiveConfDir = conf.getString(HIVE_CONF_DIR);
                if (StringUtils.isNotBlank(metastoreUri)) {
                    options.set("uri", metastoreUri);
                } else if (StringUtils.isNotBlank(hiveConfDir)) {
                    options.set("hive-conf-dir", hiveConfDir);
                } else {
                    throw DataXException.asDataXException(PAIMON_PARAM_LOST,
                            String.format("[%s] 和 [%s] 至少需要配置一个（catalogType=hive 时）。",
                                    METASTORE_URI, HIVE_CONF_DIR));
                }
                String hadoopConfDir = conf.getString(HADOOP_CONF_DIR);
                if (StringUtils.isNotBlank(hadoopConfDir)) {
                    options.set("hadoop-conf-dir", hadoopConfDir);
                }
                return CatalogFactory.createCatalog(CatalogContext.create(options, hadoopConf));
            }
        } catch (DataXException e) {
            throw e;
        } catch (Exception e) {
            throw DataXException.asDataXException(PAIMON_CATALOG_ERROR,
                    String.format("创建 Paimon Catalog 失败（catalogType=%s, catalogPath=%s）：%s",
                            catalogType, warehouse, e.getMessage()), e);
        }

        throw DataXException.asDataXException(PAIMON_PARAM_ERROR,
                String.format("不支持的 %s=[%s]，可选值：%s / %s。",
                        CATALOG_TYPE, catalogType, CATALOG_TYPE_FILE, CATALOG_TYPE_HIVE));
    }

    /**
     * 插件里的 hadoop 配置真正生效的地方：core-site.xml / hdfs-site.xml 会被加载，
     * 其余键原样进 Configuration（s3a 凭据就是靠这条路径进来的）。
     */
    static org.apache.hadoop.conf.Configuration buildHadoopConf(Configuration conf) {
        org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();

        String hadoopConfDir = conf.getString(HADOOP_CONF_DIR);
        if (StringUtils.isNotBlank(hadoopConfDir)) {
            addHadoopResource(hadoopConf, new org.apache.hadoop.fs.Path(hadoopConfDir, "core-site.xml"));
            addHadoopResource(hadoopConf, new org.apache.hadoop.fs.Path(hadoopConfDir, "hdfs-site.xml"));
        }

        Configuration hadoopConfig = conf.getConfiguration(HADOOP_CONFIG);
        if (hadoopConfig != null && !hadoopConfig.getKeys().isEmpty()) {
            JSONObject json = JSON.parseObject(conf.getString(HADOOP_CONFIG));
            Set<String> keys = hadoopConfig.getKeys();
            // core-site/hdfs-site 必须先加载，不能被 fs.defaultFS 等键的顺序影响
            for (String key : Arrays.asList(CORE_SITE_PATH, HDFS_SITE_PATH)) {
                if (keys.contains(key) && StringUtils.isNotBlank(json.getString(key))) {
                    addHadoopResource(hadoopConf, new org.apache.hadoop.fs.Path(json.getString(key)));
                }
            }
            for (String key : keys) {
                String value = json.getString(key);
                if (HDFS_USER.equals(key)) {
                    System.setProperty("HADOOP_USER_NAME", value);
                } else if (CORE_SITE_PATH.equals(key) || HDFS_SITE_PATH.equals(key)) {
                    // 上面已经处理过
                } else {
                    hadoopConf.set(key, value);
                }
            }
        }

        boolean haveKerberos = conf.getBool(HAVE_KERBEROS, false);
        if (haveKerberos) {
            String keytab = conf.getNecessaryValue(KERBEROS_KEYTAB_FILE_PATH, PAIMON_PARAM_LOST);
            String principal = conf.getNecessaryValue(KERBEROS_PRINCIPAL, PAIMON_PARAM_LOST);
            hadoopConf.set(HADOOP_SECURITY_AUTHENTICATION_KEY, "kerberos");
            try {
                UserGroupInformation.setConfiguration(hadoopConf);
                UserGroupInformation.loginUserFromKeytab(principal, keytab);
            } catch (Exception e) {
                throw DataXException.asDataXException(KERBEROS_LOGIN_ERROR,
                        String.format("kerberos 认证失败，请检查 %s[%s] 与 %s[%s] 是否正确：%s",
                                KERBEROS_PRINCIPAL, principal, KERBEROS_KEYTAB_FILE_PATH, keytab,
                                e.getMessage()), e);
            }
        }
        return hadoopConf;
    }

    /**
     * 这些 XML 一定是本机文件，不能用 Path.getFileSystem(conf) 判断存在性：
     * 该方法会沿 fs.defaultFS 走到 namenode 上去查，结果必然 false 或被异常吞掉。
     */
    private static void addHadoopResource(org.apache.hadoop.conf.Configuration hadoopConf,
                                          org.apache.hadoop.fs.Path resource) {
        java.io.File local = new java.io.File(resource.toUri().getPath());
        if (!local.exists() || !local.isFile()) {
            LOG.warn("Hadoop 配置文件 {} 不存在或不可读，已跳过。", resource);
            return;
        }
        hadoopConf.addResource(resource);
    }

    static void createDatabaseIfNeeded(Catalog catalog, String databaseName) {
        try {
            catalog.createDatabase(databaseName, true);
        } catch (Exception e) {
            throw DataXException.asDataXException(PAIMON_ERROR_DB,
                    String.format("创建/校验数据库 [%s] 失败：%s", databaseName, e.getMessage()), e);
        }
    }

    /**
     * @return true 表示本次新建了表，false 表示表已存在
     */
    static boolean createTableIfNeeded(Catalog catalog, Configuration conf,
                                       String databaseName, String tableName) {
        Identifier identifier = Identifier.create(databaseName, tableName);
        try {
            org.apache.paimon.table.Table existing = catalog.getTable(identifier);
            LOG.warn("Paimon 表 {}.{} 已存在，跳过建表；paimonConfig 中的参数不会作用于已存在的表。",
                    databaseName, tableName);
            // 只比列数不够：列错位/改名后类型可能对得上，结果静默写错列
            List<String> actual = existing.rowType().getFieldNames();
            List<String> configured = configuredColumnNames(conf);
            if (!actual.equals(configured)) {
                throw DataXException.asDataXException(PAIMON_ERROR_TABLE,
                        String.format("表 [%s.%s] 的列(%s)与作业 column 配置(%s)不一致，请改配置或先 alter 表。",
                                databaseName, tableName, actual, configured));
            }
            return false;
        } catch (Catalog.TableNotExistException e) {
            // 表不存在，继续建表
        } catch (Exception e) {
            throw DataXException.asDataXException(PAIMON_ERROR_TABLE,
                    String.format("检查表 [%s.%s] 是否存在失败：%s", databaseName, tableName, e.getMessage()), e);
        }

        Schema schema = buildSchema(conf);
        try {
            catalog.createTable(identifier, schema, true);
            LOG.info("Paimon 表 {}.{} 不存在，已按配置创建。", databaseName, tableName);
            return true;
        } catch (Exception e) {
            throw DataXException.asDataXException(PAIMON_ERROR_TABLE,
                    String.format("创建表 [%s.%s] 失败：%s", databaseName, tableName, e.getMessage()), e);
        }
    }

    static Schema buildSchema(Configuration conf) {
        List<Configuration> columns = conf.getListConfiguration(COLUMN);
        if (columns == null || columns.isEmpty()) {
            throw DataXException.asDataXException(PAIMON_PARAM_LOST,
                    String.format("[%s] 不能为空。", COLUMN));
        }

        Schema.Builder builder = Schema.newBuilder();
        for (Configuration column : columns) {
            String name = column.getNecessaryValue(COLUMN_NAME, PAIMON_PARAM_LOST);
            String type = column.getNecessaryValue(COLUMN_TYPE, PAIMON_PARAM_LOST);
            builder.column(name, parseDataType(type));
        }

        List<String> primaryKeys = splitFields(conf.getString(PRIMARY_KEY));
        List<String> partitionKeys = splitFields(conf.getString(PARTITION_FIELDS));

        if (!primaryKeys.isEmpty()) {
            builder.primaryKey(primaryKeys);
            if (!partitionKeys.isEmpty() && !primaryKeys.containsAll(partitionKeys)) {
                throw DataXException.asDataXException(PAIMON_PARAM_ERROR,
                        String.format("%s=%s 必须是 %s=%s 的子集。",
                                PARTITION_FIELDS, partitionKeys, PRIMARY_KEY, primaryKeys));
            }
        }
        if (!partitionKeys.isEmpty()) {
            builder.partitionKeys(partitionKeys);
        }

        Configuration paimonConfig = conf.getConfiguration(PAIMON_CONFIG);
        if (paimonConfig != null && !paimonConfig.getKeys().isEmpty()) {
            JSONObject json = JSON.parseObject(conf.getString(PAIMON_CONFIG));
            for (Map.Entry<String, Object> entry : json.entrySet()) {
                builder.option(entry.getKey(), String.valueOf(entry.getValue()));
            }
        }
        return builder.build();
    }

    static List<String> configuredColumnNames(Configuration conf) {
        List<Configuration> columns = conf.getListConfiguration(COLUMN);
        if (columns == null || columns.isEmpty()) {
            throw DataXException.asDataXException(PAIMON_PARAM_LOST, String.format("[%s] 不能为空。", COLUMN));
        }
        List<String> names = new ArrayList<>(columns.size());
        for (Configuration column : columns) {
            names.add(column.getNecessaryValue(COLUMN_NAME, PAIMON_PARAM_LOST));
        }
        return names;
    }

    static String bucketOption(Configuration conf) {
        Configuration paimonConfig = conf.getConfiguration(PAIMON_CONFIG);
        if (paimonConfig == null) {
            return null;
        }
        JSONObject json = JSON.parseObject(conf.getString(PAIMON_CONFIG));
        return json.getString("bucket");
    }

    static List<String> splitFields(String value) {
        List<String> result = new ArrayList<>();
        if (StringUtils.isBlank(value)) {
            return result;
        }
        for (String field : value.split(",")) {
            String trimmed = field.trim();
            if (!trimmed.isEmpty()) {
                result.add(trimmed);
            }
        }
        return result;
    }

    /**
     * 支持 int / bigint / decimal(10,2) / varchar(20) / timestamp(3) 这类写法。
     */
    static DataType parseDataType(String rawType) {
        if (StringUtils.isBlank(rawType)) {
            throw DataXException.asDataXException(PAIMON_TYPE_ERROR, "列类型不能为空。");
        }
        Matcher matcher = TYPE_PATTERN.matcher(rawType);
        if (!matcher.matches()) {
            throw DataXException.asDataXException(PAIMON_TYPE_ERROR,
                    String.format("无法解析列类型 [%s]。", rawType));
        }
        String base = matcher.group(1).trim().toUpperCase().replace(' ', '_');
        String first = matcher.group(2);
        String second = matcher.group(3);

        switch (base) {
            case "BOOLEAN":
            case "BOOL":
                return DataTypes.BOOLEAN();
            case "TINYINT":
                return DataTypes.TINYINT();
            case "SMALLINT":
                return DataTypes.SMALLINT();
            case "INT":
            case "INTEGER":
                return DataTypes.INT();
            case "BIGINT":
            case "LONG":
                return DataTypes.BIGINT();
            case "FLOAT":
                return DataTypes.FLOAT();
            case "DOUBLE":
                return DataTypes.DOUBLE();
            case "DECIMAL":
            case "DEC":
            case "NUMERIC":
                if (first == null) {
                    return new DecimalType();
                }
                if (second == null) {
                    return DataTypes.DECIMAL(Integer.parseInt(first), 0);
                }
                return DataTypes.DECIMAL(Integer.parseInt(first), Integer.parseInt(second));
            case "CHAR":
                return first == null ? new CharType() : DataTypes.CHAR(Integer.parseInt(first));
            case "VARCHAR":
                return first == null ? DataTypes.STRING() : DataTypes.VARCHAR(Integer.parseInt(first));
            case "STRING":
            case "TEXT":
                return DataTypes.STRING();
            case "BINARY":
                return first == null ? new VarBinaryType(VarBinaryType.MAX_LENGTH)
                        : DataTypes.BINARY(Integer.parseInt(first));
            case "VARBINARY":
            case "BYTES":
                return first == null ? new VarBinaryType(VarBinaryType.MAX_LENGTH)
                        : DataTypes.VARBINARY(Integer.parseInt(first));
            case "DATE":
                return DataTypes.DATE();
            case "TIME":
                return first == null ? DataTypes.TIME() : DataTypes.TIME(Integer.parseInt(first));
            case "TIMESTAMP":
            case "TIMESTAMP_WITHOUT_TIME_ZONE":
                return first == null ? DataTypes.TIMESTAMP() : DataTypes.TIMESTAMP(Integer.parseInt(first));
            case "TIMESTAMP_LTZ":
            case "TIMESTAMP_WITH_LOCAL_TIME_ZONE":
                return first == null ? DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE()
                        : DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(Integer.parseInt(first));
            default:
                throw DataXException.asDataXException(PAIMON_TYPE_ERROR,
                        String.format("不支持的列类型 [%s]，支持：boolean/tinyint/smallint/int/bigint/float/double/"
                                + "decimal(p,s)/char(n)/varchar(n)/string/binary/varbinary/date/time/timestamp(p)/timestamp_ltz。",
                                rawType));
        }
    }
}