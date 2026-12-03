package com.alibaba.datax.plugin.writer.kingbasev9writer;

public class Constant {

    /**
     * 兼容模式配置项名称，对应 KingbaseES V9 数据库初始化时的两种兼容模式。
     */
    public static final String COMPAT_MODE = "compatMode";

    public static final String COMPAT_MODE_PG = "pg";

    public static final String COMPAT_MODE_ORACLE = "oracle";

    public static final String DEFAULT_COMPAT_MODE = COMPAT_MODE_PG;
}
