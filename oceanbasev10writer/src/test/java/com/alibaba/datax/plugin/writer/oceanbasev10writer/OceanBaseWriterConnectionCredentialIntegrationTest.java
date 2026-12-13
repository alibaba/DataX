package com.alibaba.datax.plugin.writer.oceanbasev10writer;

import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.testdoubles.TestRecords;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.testsupport.containers.OceanBaseContainer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * connection 级 username/password 的真实 OceanBase 集成测试（社区版 CE 4.3.5 容器）。
 *
 * <p>覆盖本 PR 在 oceanbasev10writer 的改动：
 * ① Job.init 在 checkCompatibleMode（公共预处理之前建连）用物化账号；
 * ② DbUtils.fetchSingleValueWithRetry 未展平时取 connection[0] 物化账号；
 * ③ 单表展平（Job.prepare）把物化账号提升到根，ConcurrentTableWriterTask 用它建连写入；
 * ④ 二选一校验在 OB 链路同样生效。</p>
 *
 * <p>夹具：root@test 建 outdb 与受限用户 u1@test（仅 outdb），
 * connection 级账号写入——账号取错即 Access denied。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("OceanBase Writer connection 级账号集成测试")
public class OceanBaseWriterConnectionCredentialIntegrationTest {

    @Container
    private static final GenericContainer<?> OB = OceanBaseContainer.newContainer();

    private static final String U1 = "u1@test";
    private static final String P1 = "dx_ob_p1";
    private static final String TABLE = "dx_ob_sink";

    @BeforeAll
    public static void setUpFixture() throws Exception {
        OceanBaseContainer.awaitTenantReady(OB);
        try (Connection connection = OceanBaseContainer.openRootConnection(OB);
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE IF NOT EXISTS dx_ob_out");
            statement.execute("CREATE USER IF NOT EXISTS u1 IDENTIFIED BY '" + P1 + "'");
            statement.execute("GRANT ALL ON dx_ob_out.* TO u1");
            // memstore 水位查询走 oceanbase 库的 gv$ob_memstore（受限用户也放行，避免随机降级）
            statement.execute("GRANT SELECT ON oceanbase.* TO u1");
            statement.execute("CREATE TABLE IF NOT EXISTS dx_ob_out." + TABLE
                    + " (id INT PRIMARY KEY, name VARCHAR(32))");
            statement.execute("DELETE FROM dx_ob_out." + TABLE);
        }
    }

    @AfterAll
    public static void tearDownFixture() throws Exception {
        if (!OB.isRunning()) {
            return;
        }
        try (Connection connection = OceanBaseContainer.openRootConnection(OB);
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS dx_ob_out." + TABLE);
            statement.execute("DROP DATABASE IF EXISTS dx_ob_out");
            statement.execute("DROP USER IF EXISTS u1");
        }
    }

    @Test
    @DisplayName("connection 级账号单表写入：3 行落库，preSql/postSql 用同一物化账号执行")
    public void perConnectionCredentialWritesSingleTable() throws Exception {
        Configuration jobConf = singleConnConf(
                "\"preSql\":[\"DELETE FROM " + TABLE + " WHERE id = 7\"],"
                + "\"postSql\":[\"INSERT INTO " + TABLE + " VALUES (99,'post')\"],");
        OceanBaseV10Writer.Job job = new OceanBaseV10Writer.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        job.prepare();

        List<Configuration> slices = job.split(1);
        assertEquals(1, slices.size());
        Configuration slice = slices.get(0);
        // 单表展平后账号已提升到根（本 PR 的 promote 改动）
        assertEquals(U1, slice.getString("username"));

        OceanBaseV10Writer.Task task = new OceanBaseV10Writer.Task();
        task.setPluginJobConf(slice);
        task.setTaskPluginCollector(TestCollectors.noDirty());
        task.init();
        task.prepare();
        Record r1 = TestRecords.record();
        r1.addColumn(new LongColumn(7L));
        r1.addColumn(new StringColumn("w1"));
        Record r2 = TestRecords.record();
        r2.addColumn(new LongColumn(8L));
        r2.addColumn(new StringColumn("w2"));
        Record r3 = TestRecords.record();
        r3.addColumn(new LongColumn(7L));
        r3.addColumn(new StringColumn("w1-upd"));
        task.startWrite(TestRecords.receiver(Arrays.asList(r1, r2, r3)));
        task.post();
        task.destroy();
        job.post();
        job.destroy();

        try (Connection connection = OceanBaseContainer.openRootConnection(OB);
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(
                     "SELECT id, name FROM dx_ob_out." + TABLE + " ORDER BY id")) {
            assertTrue(rs.next());
            assertEquals(7L, rs.getLong(1));
            // obWriteMode 默认 update：同主键后写覆盖先写
            assertEquals("w1-upd", rs.getString(2));
            assertTrue(rs.next());
            assertEquals(8L, rs.getLong(1));
            assertTrue(rs.next());
            assertEquals(99L, rs.getLong(1));
            assertEquals("post", rs.getString(2));
            assertTrue(!rs.next(), "应恰好 3 行（7 覆盖为 1 行 + 8 + post 99）");
        }
    }

    @Test
    @DisplayName("混用（外层 + connection 内不同账号）：Job.init 即报错，定位 connection[0]")
    public void mixedRootAndConnectionIsRejectedAtInit() {
        Configuration jobConf = singleConnConf(null);
        jobConf.set("username", "root@" + OceanBaseContainer.TENANT);
        jobConf.set("password", OceanBaseContainer.ROOT_PASSWORD);
        OceanBaseV10Writer.Job job = new OceanBaseV10Writer.Job();
        job.setPluginJobConf(jobConf);
        DataXException e = assertThrows(DataXException.class, job::init);
        assertTrue(e.getMessage().contains("connection[0]"),
                "报错应定位到混用的 connection[0]: " + e.getMessage());
        assertTrue(e.getMessage().contains("二选一"), e.getMessage());
    }

    private static Configuration singleConnConf(String extra) {
        return Configuration.from("{\"column\":[\"id\",\"name\"],"
                + (extra == null ? "" : extra)
                + "\"connection\":[{\"jdbcUrl\":\""
                + OceanBaseContainer.jdbcUrl(OB, "dx_ob_out") + "\","
                + "\"table\":[\"" + TABLE + "\"],"
                + "\"username\":\"" + U1 + "\",\"password\":\"" + P1 + "\"}]}");
    }
}