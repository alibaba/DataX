package com.alibaba.datax.plugin.reader.oceanbasev10reader.ext;

/**
 * @author johnrobbet
 */
public class ObReaderKey {

    public final static String READ_BY_PARTITION = "readByPartition";

    public final static String PARTITION_NAME = "partitionName";

    public final static String PARTITION_TYPE = "partitionType";

    public final static String OB_COMPATIBILITY_MODE = "obCompatibilityMode";

    // Internal slice metadata; values must never be interpolated into SQL.
    public final static String SPLIT_PK_PARAMETERS = "__obSplitPkParameters";

}
