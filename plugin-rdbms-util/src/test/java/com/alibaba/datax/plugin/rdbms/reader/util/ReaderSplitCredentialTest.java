package com.alibaba.datax.plugin.rdbms.reader.util;

import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.reader.Constant;
import com.alibaba.datax.plugin.rdbms.util.CredentialUtil;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;

/**
 * connection 级账号在 reader 切分链路的传递：
 * doSplit 扁平化（提取 jdbcUrl、移除 connection）时把物化账号提升到 slice 根，
 * Task.init / SingleTableSplitUtil 读根即拿到该 connection 的账号。
 *
 * <p>只覆盖不建连的分支（table 无 splitPk / querySql）；splitPk 分支需要真实库，见集成实测。
 */
public class ReaderSplitCredentialTest {

    private static final String CONN_JSON = "["
            + "{\"jdbcUrl\":\"jdbc:mysql://h1:3306/db1\",\"table\":[\"t1\"],\"username\":\"u1\",\"password\":\"p1\"},"
            + "{\"jdbcUrl\":\"jdbc:mysql://h2:3306/db2\",\"table\":[\"t2\"],\"username\":\"u2\",\"password\":\"p2\"}"
            + "]";

    private static Configuration tableModeConfig() {
        Configuration conf = Configuration.from("{\"column\":\"id\",\"connection\":" + CONN_JSON + "}");
        CredentialUtil.validateAndMaterialize(conf);
        conf.set(Constant.IS_TABLE_MODE, true);
        conf.set(Constant.TABLE_NUMBER_MARK, 2);
        return conf;
    }

    @Test
    public void tableModeSlicesCarryPerConnectionCredentials() {
        Configuration conf = tableModeConfig();
        List<Configuration> slices = ReaderSplitUtil.doSplit(conf, 2);
        assertEquals(2, slices.size());
        assertEquals("u1", slices.get(0).getString("username"));
        assertEquals("p1", slices.get(0).getString("password"));
        assertEquals("jdbc:mysql://h1:3306/db1", slices.get(0).getString("jdbcUrl"));
        assertEquals("u2", slices.get(1).getString("username"));
        assertEquals("p2", slices.get(1).getString("password"));
        assertEquals("jdbc:mysql://h2:3306/db2", slices.get(1).getString("jdbcUrl"));
    }

    @Test
    public void querySqlModeSlicesCarryPerConnectionCredentials() {
        Configuration conf = Configuration.from("{\"connection\":["
                + "{\"jdbcUrl\":\"jdbc:mysql://h1:3306/db1\",\"querySql\":[\"select id from t1\"],\"username\":\"u1\",\"password\":\"p1\"},"
                + "{\"jdbcUrl\":\"jdbc:mysql://h2:3306/db2\",\"querySql\":[\"select id from t2\"],\"username\":\"u2\",\"password\":\"p2\"}"
                + "]}");
        CredentialUtil.validateAndMaterialize(conf);
        conf.set(Constant.IS_TABLE_MODE, false);
        List<Configuration> slices = ReaderSplitUtil.doSplit(conf, 2);
        assertEquals(2, slices.size());
        assertEquals("u1", slices.get(0).getString("username"));
        assertEquals("p1", slices.get(0).getString("password"));
        assertEquals("u2", slices.get(1).getString("username"));
        assertEquals("p2", slices.get(1).getString("password"));
    }

    @Test
    public void rootFormSlicesCarryRootCredentials() {
        // 存量形态回归：外层一对，物化后每个 slice 都带外层账号
        Configuration conf = Configuration.from("{\"column\":\"id\",\"username\":\"root_u\",\"password\":\"root_p\",\"connection\":["
                + "{\"jdbcUrl\":\"jdbc:mysql://h1:3306/db1\",\"table\":[\"t1\"]},"
                + "{\"jdbcUrl\":\"jdbc:mysql://h2:3306/db2\",\"table\":[\"t2\"]}"
                + "]}");
        CredentialUtil.validateAndMaterialize(conf);
        conf.set(Constant.IS_TABLE_MODE, true);
        conf.set(Constant.TABLE_NUMBER_MARK, 2);
        List<Configuration> slices = ReaderSplitUtil.doSplit(conf, 2);
        assertEquals(2, slices.size());
        for (Configuration slice : slices) {
            assertEquals("root_u", slice.getString("username"));
            assertEquals("root_p", slice.getString("password"));
        }
    }
}