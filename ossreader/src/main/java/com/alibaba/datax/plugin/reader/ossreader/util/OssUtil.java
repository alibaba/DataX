package com.alibaba.datax.plugin.reader.ossreader.util;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import org.apache.commons.lang3.StringUtils;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.reader.ossreader.Constant;
import com.alibaba.datax.plugin.reader.ossreader.Key;
import com.alibaba.datax.plugin.reader.ossreader.OssReaderErrorCode;
import com.aliyun.oss.ClientConfiguration;
import com.aliyun.oss.OSSClient;
import com.aliyun.oss.OSSClientBuilder;
import com.aliyun.oss.common.auth.DefaultCredentialProvider;
import com.aliyun.oss.common.comm.SignVersion;

/**
 * Created by mengxin.liumx on 2014/12/8.
 */
public class OssUtil {
    public static OSSClient initOssClient(Configuration conf) {
        String endpoint = conf.getString(Key.ENDPOINT);
        String accessId = conf.getString(Key.ACCESSID);
        String accessKey = conf.getString(Key.ACCESSKEY);
        ClientConfiguration ossConf = new ClientConfiguration();
        ossConf.setSocketTimeout(Constant.SOCKETTIMEOUT);
        
        // .aliyun.com, if you are .aliyun.ga you need config this
        String cname = conf.getString(Key.CNAME);
        if (StringUtils.isNotBlank(cname)) {
            List<String> cnameExcludeList = new ArrayList<String>();
            cnameExcludeList.add(cname);
            ossConf.setCnameExcludeList(cnameExcludeList);
        }

        // 不配置 signerVersion 时保持原有 V1 签名，行为与旧版本一致
        SignVersion signVersion = parseSignVersion(conf.getString(Key.SIGNER_VERSION));
        String regionId = StringUtils.trimToNull(conf.getString(Key.REGION_ID));
        if (signVersion == SignVersion.V4) {
            // V4 签名的 credential scope 包含地域，必须显式指定 regionId
            if (regionId == null) {
                throw DataXException.asDataXException(
                        OssReaderErrorCode.CONFIG_INVALID_EXCEPTION,
                        "signerVersion=4 requires a non-empty regionId, for example: cn-hangzhou");
            }
            ossConf.setSignatureVersion(SignVersion.V4);
        } else if (signVersion == SignVersion.V2) {
            ossConf.setSignatureVersion(SignVersion.V2);
        }

        OSSClient client = null;
        try {
            if (signVersion == SignVersion.V4) {
                client = (OSSClient) OSSClientBuilder.create()
                        .endpoint(endpoint)
                        .credentialsProvider(new DefaultCredentialProvider(accessId, accessKey))
                        .clientConfiguration(ossConf)
                        .region(regionId)
                        .build();
            } else {
                client = new OSSClient(endpoint, accessId, accessKey, ossConf);
            }

        } catch (IllegalArgumentException e) {
            throw DataXException.asDataXException(
                    OssReaderErrorCode.ILLEGAL_VALUE, e.getMessage());
        }

        return client;
    }

    /**
     * 解析签名版本配置。空值返回 V1（默认行为）；支持 1/2/4，
     * 兼容大小写与 v 前缀（如 V4）；非法值直接报配置错误，避免静默回退。
     */
    static SignVersion parseSignVersion(String signerVersion) {
        if (StringUtils.isBlank(signerVersion)) {
            return SignVersion.V1;
        }
        String normalized = signerVersion.trim().toLowerCase(Locale.ROOT);
        if (normalized.startsWith("v")) {
            normalized = normalized.substring(1);
        }
        if ("1".equals(normalized)) {
            return SignVersion.V1;
        }
        if ("2".equals(normalized)) {
            return SignVersion.V2;
        }
        if ("4".equals(normalized)) {
            return SignVersion.V4;
        }
        throw DataXException.asDataXException(
                OssReaderErrorCode.CONFIG_INVALID_EXCEPTION,
                String.format("invalid signerVersion [%s], supported values: 1, 2, 4", signerVersion));
    }
}
