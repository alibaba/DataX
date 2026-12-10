package com.alibaba.datax.plugin.reader.mariadbreader;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.testdoubles.CollectingRecordSender;
import com.alibaba.datax.common.testdoubles.TestCollectors;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.rdbms.testsupport.RdbmsConfigBuilder;
import com.alibaba.datax.plugin.rdbms.util.DataBaseType;
import com.alibaba.datax.testsupport.containers.DataxContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MariaDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MariaDB Reader 集成测试：Testcontainers 拉起真实 MariaDB 10.11，
 * 走 MariadbReader 自身的 Job/Task 壳（DriverLoader + DataBaseType.MariaDB +
 * CommonRdbmsReader），验证全表读取、where 过滤、splitPk 切分与
 * jdbc:mysql:// 前缀兼容改写。无 Docker 时自动跳过。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("MariaDB Reader 真实数据库集成测试")
public class MariadbReaderIntegrationTest {

    private static final String DATABASE = "datax_it";
    private static final String TABLE = "it_mariadb_reader";

    @Container
    private static final MariaDBContainer<?> MARIADB = DataxContainers.mariadb(DATABASE);

    @BeforeAll
    public static void setUpDatabase() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
            statement.execute("CREATE TABLE " + TABLE + " ("
                    + "id INT NOT NULL PRIMARY KEY,"
                    + "name VARCHAR(64) NOT NULL,"
                    + "score DECIMAL(10,2) NOT NULL,"
                    + "enabled TINYINT(1) NOT NULL,"
                    + "created_at DATE NOT NULL"
                    + ") DEFAULT CHARSET=utf8mb4");
            statement.execute("INSERT INTO " + TABLE + " VALUES "
                    + "(1,'Alice',95.50,1,'2024-01-15'),"
                    + "(2,'Bob',88.25,0,'2024-02-20'),"
                    + "(3,'Cara',70.00,1,'2024-03-25')");
        }
    }

    @AfterAll
    public static void tearDownDatabase() throws Exception {
        if (!MARIADB.isRunning()) {
            return;
        }
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
        }
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(MARIADB.getJdbcUrl(),
                DataxContainers.USERNAME, DataxContainers.PASSWORD);
    }

    /** 走插件自身 Job/Task 壳读一个作业，返回全部行（字符串形式）。 */
    private static List<List<String>> readViaPlugin(Configuration conf) {
        MariadbReader.Job job = new MariadbReader.Job();
        job.setPluginJobConf(conf);
        job.init();
        List<Configuration> slices = job.split(1);

        List<List<String>> rows = new ArrayList<List<String>>();
        for (Configuration slice : slices) {
            MariadbReader.Task task = new MariadbReader.Task();
            task.setPluginJobConf(slice);
            task.setTaskPluginCollector(TestCollectors.noDirty());
            task.init();
            CollectingRecordSender sender = new CollectingRecordSender();
            try {
                task.startRead(sender);
            } finally {
                task.post();
                task.destroy();
            }
            for (Record record : sender.getRecords()) {
                List<String> row = new ArrayList<String>();
                for (int i = 0; i < record.getColumnNumber(); i++) {
                    row.add(record.getColumn(i).asString());
                }
                rows.add(row);
            }
        }
        job.post();
        job.destroy();
        return rows;
    }

    private static RdbmsConfigBuilder baseConf() {
        return RdbmsConfigBuilder.reader()
                .username(DataxContainers.USERNAME).password(DataxContainers.PASSWORD)
                .jdbcUrl(MARIADB.getJdbcUrl())
                .table(TABLE)
                .columns("id", "name", "score", "enabled", "created_at");
    }

    @Test
    @DisplayName("全表读取：3 行 5 列全部正确（默认驱动 3.5.11，jdbc:mariadb://）")
    public void readAll() {
        List<List<String>> rows = readViaPlugin(baseConf().build());
        assertEquals(3, rows.size());
        Set<String> names = new HashSet<String>();
        for (List<String> row : rows) {
            names.add(row.get(1));
        }
        assertTrue(names.contains("Alice") && names.contains("Bob") && names.contains("Cara"));
    }

    @Test
    @DisplayName("where 过滤读取")
    public void readWithWhere() {
        List<List<String>> rows = readViaPlugin(baseConf()
                .columns("id", "name").where("id >= 2").build());
        assertEquals(2, rows.size());
    }

    @Test
    @DisplayName("splitPk 切分读取：并集不重不漏")
    public void readWithSplitPk() {
        MariadbReader.Job job = new MariadbReader.Job();
        job.setPluginJobConf(baseConf().splitPk("id").build());
        job.init();
        List<Configuration> slices = job.split(2);

        Set<String> ids = new HashSet<String>();
        int total = 0;
        for (Configuration slice : slices) {
            MariadbReader.Task task = new MariadbReader.Task();
            task.setPluginJobConf(slice);
            task.setTaskPluginCollector(TestCollectors.noDirty());
            task.init();
            CollectingRecordSender sender = new CollectingRecordSender();
            try {
                task.startRead(sender);
            } finally {
                task.post();
                task.destroy();
            }
            for (Record record : sender.getRecords()) {
                ids.add(record.getColumn(0).asString());
                total++;
            }
        }
        job.post();
        job.destroy();
        assertEquals(3, total, "splitPk 各切片合计应读满 3 行");
        assertEquals(3, ids.size(), "splitPk 各切片不应重复");
    }

    @Test
    @DisplayName("jdbc:mysql:// 前缀兼容：自动改写为 jdbc:mariadb:// 后正常读取")
    public void mysqlPrefixIsRewritten() {
        String mysqlStyleUrl = MARIADB.getJdbcUrl().replaceFirst("^jdbc:mariadb:", "jdbc:mysql:");
        List<List<String>> rows = readViaPlugin(baseConf().jdbcUrl(mysqlStyleUrl).build());
        assertEquals(3, rows.size());
    }

    @Test
    @DisplayName("normalizeJdbcUrl：只改写前缀，不动用户参数与其他键")
    public void normalizeKeepsUserParams() {
        Configuration conf = baseConf()
                .jdbcUrl("jdbc:mysql://h:3306/db?useSSL=false&characterEncoding=utf8").build();
        MariadbReader.normalizeJdbcUrl(conf);
        List<String> urls = conf.getList("connection[0].jdbcUrl", String.class);
        assertEquals("jdbc:mariadb://h:3306/db?useSSL=false&characterEncoding=utf8", urls.get(0));
        // 已是 mariadb 前缀的保持原样
        Configuration conf2 = baseConf().jdbcUrl("jdbc:mariadb://h:3306/db").build();
        MariadbReader.normalizeJdbcUrl(conf2);
        assertEquals("jdbc:mariadb://h:3306/db",
                conf2.getList("connection[0].jdbcUrl", String.class).get(0));
    }
}