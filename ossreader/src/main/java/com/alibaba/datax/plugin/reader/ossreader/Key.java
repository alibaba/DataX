package com.alibaba.datax.plugin.reader.ossreader;

/**
 * Created by mengxin.liumx on 2014/12/7.
 */
public class Key {
    public static final String ENDPOINT = "endpoint";

    public static final String ACCESSID = "accessId";

    public static final String ACCESSKEY = "accessKey";

    public static final String ENCODING = "encoding";

    public static final String BUCKET = "bucket";

    public static final String OBJECT = "object";
    
    public static final String CNAME = "cname";

    /*签名版本，可选 1/2/4（兼容 v1/v2/v4 写法），不配置时保持原有 V1 签名*/
    public static final String SIGNER_VERSION = "signerVersion";

    /*bucket 所在地域，如 cn-hangzhou；signerVersion=4 时必填*/
    public static final String REGION_ID = "regionId";

    public static final String SUCCESS_ON_NO_Object = "successOnNoObject";

    public static final String PROXY_HOST = "proxyHost";

    public static final String PROXY_PORT = "proxyPort";

    public static final String PROXY_USERNAME = "proxyUsername";

    public static final String PROXY_PASSWORD = "proxyPassword";

    public static final String PROXY_DOMAIN = "proxyDomain";

    public static final String PROXY_WORKSTATION = "proxyWorkstation";

    public static final String HDOOP_CONFIG = "hadoopConfig";

    public static final String FS_OSS_ACCESSID = "fs.oss.accessKeyId";

    public static final String FS_OSS_ACCESSKEY = "fs.oss.accessKeySecret";

    public static final String FS_OSS_ENDPOINT = "fs.oss.endpoint";

    /*判断分片是否均匀的标准，是否有分片长度超出平均值的百分比*/
    public static final String BALANCE_THRESHOLD = "balanceThreshold";

}
