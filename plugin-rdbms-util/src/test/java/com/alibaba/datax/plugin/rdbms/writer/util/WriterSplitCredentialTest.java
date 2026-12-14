package com.alibaba.datax.plugin.rdbms.writer.util;

import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.util.CredentialUtil;
import com.alibaba.datax.plugin.rdbms.writer.Constant;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;

/**
 * connection 级账号在 writer 切分链路的传递：
 * 多表 doSplit 扁平化时把物化账号提升到 slice 根，Task.init 读根即拿到该 connection 的账号。
 *
 * <p>单表展平（Job.prepare）需要真实库执行 preSql，见集成实测；这里覆盖多表分支与存量回归。
 */
public class WriterSplitCredentialTest {

    @Test
    public void multiTableSlicesCarryPerConnectionCredentials() {
        Configuration conf = Configuration.from("{\"column\":[\"id\"],\"connection\":["
                + "{\"jdbcUrl\":\"jdbc:mysql://h1:3306/db1\",\"table\":[\"t1\"],\"username\":\"u1\",\"password\":\"p1\"},"
                + "{\"jdbcUrl\":\"jdbc:mysql://h2:3306/db2\",\"table\":[\"t2\"],\"username\":\"u2\",\"password\":\"p2\"}"
                + "]}");
        CredentialUtil.validateAndMaterialize(conf);
        conf.set(Constant.TABLE_NUMBER_MARK, 2);

        List<Configuration> slices = WriterUtil.doSplit(conf, 2);
        assertEquals(2, slices.size());
        assertEquals("u1", slices.get(0).getString("username"));
        assertEquals("p1", slices.get(0).getString("password"));
        assertEquals("t1", slices.get(0).getString("table"));
        assertEquals("u2", slices.get(1).getString("username"));
        assertEquals("p2", slices.get(1).getString("password"));
        assertEquals("t2", slices.get(1).getString("table"));
    }

    @Test
    public void rootFormSlicesCarryRootCredentials() {
        // 存量形态回归：外层一对，物化后每个 slice 都带外层账号
        Configuration conf = Configuration.from("{\"column\":[\"id\"],\"username\":\"root_u\",\"password\":\"root_p\",\"connection\":["
                + "{\"jdbcUrl\":\"jdbc:mysql://h1:3306/db1\",\"table\":[\"t1\"]},"
                + "{\"jdbcUrl\":\"jdbc:mysql://h2:3306/db2\",\"table\":[\"t2\"]}"
                + "]}");
        CredentialUtil.validateAndMaterialize(conf);
        conf.set(Constant.TABLE_NUMBER_MARK, 2);

        List<Configuration> slices = WriterUtil.doSplit(conf, 2);
        assertEquals(2, slices.size());
        for (Configuration slice : slices) {
            assertEquals("root_u", slice.getString("username"));
            assertEquals("root_p", slice.getString("password"));
        }
    }

    @Test
    public void singleTableSplitClonesPromotedRoot() {
        // 单表分支：Job.prepare 已把账号提升到根并移除 connection（这里模拟展平后的配置）
        Configuration conf = Configuration.from("{\"column\":[\"id\"],\"username\":\"u1\",\"password\":\"p1\","
                + "\"jdbcUrl\":\"jdbc:mysql://h1:3306/db1\",\"table\":\"t1\"}");
        conf.set(Constant.TABLE_NUMBER_MARK, 1);
        List<Configuration> slices = WriterUtil.doSplit(conf, 3);
        assertEquals(3, slices.size());
        for (Configuration slice : slices) {
            assertEquals("u1", slice.getString("username"));
            assertEquals("p1", slice.getString("password"));
        }
    }
}