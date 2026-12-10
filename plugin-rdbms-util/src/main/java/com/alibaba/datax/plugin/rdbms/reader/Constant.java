package com.alibaba.datax.plugin.rdbms.reader;

public final class Constant {
    public static final String PK_TYPE = "pkType";

    public static final Object PK_TYPE_STRING = "pkTypeString";

    public static final Object PK_TYPE_LONG = "pkTypeLong";

    public static final Object PK_TYPE_TIMESTAMP = "pkTypeTimestamp";

    public static final Object PK_TYPE_MONTECARLO = "pkTypeMonteCarlo";
    
    public static final String SPLIT_MODE_RANDOMSAMPLE = "randomSampling";

    public static String CONN_MARK = "connection";

    public static String TABLE_NUMBER_MARK = "tableNumber";

    public static String IS_TABLE_MODE = "isTableMode";

    public final static String FETCH_SIZE = "fetchSize";

    // 不支持流式读取的本地库（sqlite/duckdb）的默认 fetchSize：驱动自行物化结果，该值仅为 JDBC 建议值
    public final static int DEFAULT_FETCH_SIZE = 1000;

    public static String QUERY_SQL_TEMPLATE_WITHOUT_WHERE = "select %s from %s ";

    public static String QUERY_SQL_TEMPLATE = "select %s from %s where (%s)";

    public static String TABLE_NAME_PLACEHOLDER = "@table";

    public static Integer SPLIT_FACTOR = 5;

}
