package com.alibaba.datax.plugin.writer.paimonwriter;

public class Key {

    /**
     * catalog：file 走纯文件系统（无 metastore），hive 走 Hive Metastore
     */
    public static final String CATALOG_TYPE = "catalogType";
    public static final String CATALOG_TYPE_FILE = "file";
    public static final String CATALOG_TYPE_HIVE = "hive";

    /**
     * warehouse 路径，两种 catalog 都必填。
     * 带 scheme 才是远端文件系统：hdfs://、s3a://；不带 scheme 是本地磁盘。
     */
    public static final String CATALOG_PATH = "catalogPath";

    public static final String DATABASE_NAME = "databaseName";
    public static final String TABLE_NAME = "tableName";

    /**
     * [{"name":"id","type":"int"}]，建表时用；写入时按表的实际 schema 转换。
     */
    public static final String COLUMN = "column";
    public static final String COLUMN_NAME = "name";
    public static final String COLUMN_TYPE = "type";

    public static final String PRIMARY_KEY = "primaryKey";
    public static final String PARTITION_FIELDS = "partitionFields";

    /**
     * 建表时透传给 Paimon 的表属性，例如 bucket、file.format、compaction.*。
     * 表已存在时不会生效，只打警告。
     */
    public static final String PAIMON_CONFIG = "paimonConfig";

    /**
     * writeOption：
     * batch_insert —— 全部写完一次性提交，提交前会等 compaction 结束
     * stream_insert —— 每 batchSize 行提交一次
     */
    public static final String WRITE_OPTION = "writeOption";
    public static final String WRITE_OPTION_BATCH = "batch_insert";
    public static final String WRITE_OPTION_STREAM = "stream_insert";
    public static final String WRITE_OPTION_BATCH_ALIAS = "batch";
    public static final String WRITE_OPTION_STREAM_ALIAS = "stream";

    public static final String BATCH_SIZE = "batchSize";

    /**
     * batch_insert 下是否覆盖写入。默认 false（追加）。
     * 覆盖是整表覆盖，因此 channel > 1 时直接拒绝。
     */
    public static final String OVERWRITE = "overwrite";

    /**
     * Hadoop 配置。hdfsUser / coreSitePath / hdfsSitePath 有专门语义，
     * 其余键原样进 Configuration（例如 fs.s3a.endpoint、fs.s3a.access.key）。
     */
    public static final String HADOOP_CONFIG = "hadoopConfig";
    public static final String HDFS_USER = "hdfsUser";
    public static final String CORE_SITE_PATH = "coreSitePath";
    public static final String HDFS_SITE_PATH = "hdfsSitePath";

    public static final String HADOOP_CONF_DIR = "hadoopConfDir";
    public static final String HIVE_CONF_DIR = "hiveConfDir";

    /**
     * thrift://<hive-metastore-host-name>:<port>
     */
    public static final String METASTORE_URI = "metastoreUri";

    public static final String HAVE_KERBEROS = "haveKerberos";
    public static final String KERBEROS_KEYTAB_FILE_PATH = "kerberosKeytabFilePath";
    public static final String KERBEROS_PRINCIPAL = "kerberosPrincipal";

    public static final String HADOOP_SECURITY_AUTHENTICATION_KEY = "hadoop.security.authentication";
}