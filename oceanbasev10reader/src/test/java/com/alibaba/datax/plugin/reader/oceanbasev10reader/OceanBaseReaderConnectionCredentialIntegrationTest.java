package com.alibaba.datax.plugin.reader.oceanbasev10reader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.statistics.PerfTrace;
import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.reader.oceanbasev10reader.ext.ReaderTask;
import com.alibaba.datax.plugin.reader.oceanbasev10reader.util.ObReaderUtils;
import com.alibaba.datax.testsupport.containers.OceanBaseContainer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.Statement;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * connection 级 username/password 的真实 OceanBase 集成测试（社区版 CE 4.3.5 容器）。
 *
 * <p>覆盖本 PR 在 oceanbasev10reader 的三处改动：
 * ① Job.init 在公共预处理之前用 connection[0] 物化账号探测兼容模式（setDatabaseType）；
 * ② ObReaderSplitUtil/PartitionSplitUtil 展平时把物化账号提升到 slice 根；
 * ③ 二选一/配套校验在 OB 链路同样生效（混用报错定位 connection[i]）。</p>
 *
 * <p>夹具：root@test 建 db1/db2 与受限用户 u1@test（仅 db1）/u2@test（仅 db2），
 * 两个 connection 各用各账号读各自库——账号串用即 Access denied。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("OceanBase Reader connection 级账号集成测试")
public class OceanBaseReaderConnectionCredentialIntegrationTest {

    @Container
    private static final GenericContainer<?> OB = OceanBaseContainer.newContainer();

    private static final String U1 = "u1@test";
    private static final String U2 = "u2@test";
    private static final String P1 = "dx_ob_p1";
    private static final String P2 = "dx_ob_p2";

    @BeforeAll
    public static void setUpFixture() throws Exception {
        OceanBaseContainer.awaitTenantReady(OB);
        PerfTrace.getInstance(false, 0, 0, false);
        ObReaderUtils.compatibleMode = ObReaderUtils.OB_COMPATIBLE_MODE_MYSQL;
        try (Connection connection = OceanBaseContainer.openRootConnection(OB);
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE IF NOT EXISTS dx_ob_db1");
            statement.execute("CREATE DATABASE IF NOT EXISTS dx_ob_db2");
            statement.execute("CREATE USER IF NOT EXISTS u1 IDENTIFIED BY '" + P1 + "'");
            statement.execute("CREATE USER IF NOT EXISTS u2 IDENTIFIED BY '" + P2 + "'");
            statement.execute("GRANT ALL ON dx_ob_db1.* TO u1");
            statement.execute("GRANT ALL ON dx_ob_db2.* TO u2");
            statement.execute("CREATE TABLE IF NOT EXISTS dx_ob_db1.t1 (id INT PRIMARY KEY, name VARCHAR(32))");
            statement.execute("CREATE TABLE IF NOT EXISTS dx_ob_db2.t1 (id INT PRIMARY KEY, name VARCHAR(32))");
            statement.execute("DELETE FROM dx_ob_db1.t1");
            statement.execute("DELETE FROM dx_ob_db2.t1");
            statement.execute("INSERT INTO dx_ob_db1.t1 VALUES (1,'a1'),(2,'a2'),(3,'a3')");
            statement.execute("INSERT INTO dx_ob_db2.t1 VALUES (10,'b10'),(20,'b20')");
        }
    }

    @AfterAll
    public static void tearDownFixture() throws Exception {
        if (!OB.isRunning()) {
            return;
        }
        try (Connection connection = OceanBaseContainer.openRootConnection(OB);
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS dx_ob_db1.t1");
            statement.execute("DROP TABLE IF EXISTS dx_ob_db2.t1");
            statement.execute("DROP DATABASE IF EXISTS dx_ob_db1");
            statement.execute("DROP DATABASE IF EXISTS dx_ob_db2");
            statement.execute("DROP USER IF EXISTS u1");
            statement.execute("DROP USER IF EXISTS u2");
        }
    }

    @Test
    @DisplayName("双 connection 双账号：各读各库，5 行不重不漏（账号串用即失败）")
    public void perConnectionCredentialsReadBothDatabases() {
        Configuration jobConf = twoConnConf();
        OceanBaseReader.Job job = new OceanBaseReader.Job();
        job.setPluginJobConf(jobConf);
        job.init();

        List<Configuration> slices = job.split(2);
        assertEquals(2, slices.size(), "两个 connection 各一张表，应切出 2 个 slice");

        Set<Long> ids = new HashSet<Long>();
        int taskId = 0;
        for (Configuration slice : slices) {
            // 展平后账号已提升到 slice 根（本 PR 的 promote 改动）
            String expectedUser = slice.getString("jdbcUrl").contains("dx_ob_db1") ? U1 : U2;
            assertEquals(expectedUser, slice.getString("username"),
                    "slice 根账号应是该 connection 的物化账号");
            ReaderTask task = new ReaderTask(0, taskId++);
            task.init(slice);
            CollectingRecordSender sender = new CollectingRecordSender();
            try {
                task.startRead(slice, sender, TestCollectors.noDirty(), 1000);
            } finally {
                task.post(slice);
                task.destroy(slice);
            }
            for (Record record : sender.getRecords()) {
                ids.add(record.getColumn(0).asLong());
            }
        }
        assertEquals(new HashSet<Long>(java.util.Arrays.asList(1L, 2L, 3L, 10L, 20L)), ids);
        job.post();
        job.destroy();
    }

    @Test
    @DisplayName("混用（外层 + connection 内不同账号）：Job.init 即报错，定位 connection[1]")
    public void mixedRootAndConnectionIsRejectedAtInit() {
        Configuration jobConf = twoConnConf();
        jobConf.set("username", U1);
        jobConf.set("password", P1);
        OceanBaseReader.Job job = new OceanBaseReader.Job();
        job.setPluginJobConf(jobConf);
        DataXException e = assertThrows(DataXException.class, job::init);
        // 两个 conn 都与外层不同，报错定位到首个冲突的 connection[0]
        assertTrue(e.getMessage().contains("connection[0]"),
                "报错应定位到混用的 connection[0]: " + e.getMessage());
        assertTrue(e.getMessage().contains("二选一"), e.getMessage());
    }

    @Test
    @DisplayName("connection 只配 username：配套校验报错，定位 connection[0]")
    public void unpairedConnectionCredentialIsRejectedAtInit() {
        Configuration jobConf = twoConnConf();
        jobConf.remove("connection[1].password");
        jobConf.remove("connection[0].password");
        OceanBaseReader.Job job = new OceanBaseReader.Job();
        job.setPluginJobConf(jobConf);
        DataXException e = assertThrows(DataXException.class, job::init);
        assertTrue(e.getMessage().contains("connection[0]"), e.getMessage());
        assertTrue(e.getMessage().contains("成对"), e.getMessage());
    }

    /** 两个 connection：db1 用 u1、db2 用 u2，外层不配账号。
     * weakRead=false：reader 默认弱一致性读，mini 单副本下刚写入的数据对 WEAK 读短暂不可见
     *（实测：INSERT 后立刻 WEAK 读 0 行、STRONG 读正常，数秒后恢复）；
     * 本用例验证账号路由而非一致性语义，用强读消除时序抖动。 */
    private static Configuration twoConnConf() {
        return Configuration.from("{\"column\":[\"id\",\"name\"],\"weakRead\":false,\"connection\":["
                + "{\"jdbcUrl\":[\"" + OceanBaseContainer.jdbcUrl(OB, "dx_ob_db1") + "\"],"
                + "\"table\":[\"t1\"],\"username\":\"" + U1 + "\",\"password\":\"" + P1 + "\"},"
                + "{\"jdbcUrl\":[\"" + OceanBaseContainer.jdbcUrl(OB, "dx_ob_db2") + "\"],"
                + "\"table\":[\"t1\"],\"username\":\"" + U2 + "\",\"password\":\"" + P2 + "\"}"
                + "]}");
    }
}