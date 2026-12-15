package com.alibaba.datax.plugin.writer.kingbaseeswriter;

import com.alibaba.datax.testsupport.containers.DataxContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * KingbaseES Writer V8R6 服务端回归（if010/kingbase:v008r006c008b0014 容器，pg 兼容模式）。
 * 无 Docker 时自动跳过。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("KingbaseES Writer V8R6 真实数据库回归测试（pg 兼容模式）")
public class KingbaseesWriterServerV8PgIntegrationTest extends AbstractKingbaseesWriterServerIntegrationTest {

    @Container
    private static final GenericContainer<?> KINGBASEES =
            DataxContainers.kingbaseES(DataxContainers.KINGBASEES_V8_IMAGE,
                    DataxContainers.KINGBASEES_DB_MODE_PG);

    @BeforeAll
    public static void setUp() throws Exception {
        setUpDataxHome();
        seed(KINGBASEES);
    }

    @AfterAll
    public static void tearDown() throws Exception {
        clearDataxHome();
        cleanup(KINGBASEES);
    }

    @Override
    protected GenericContainer<?> container() {
        return KINGBASEES;
    }

    @Override
    protected String expectedServerVersion() {
        return "V008R006C008B0014";
    }

    @Override
    protected String matchingDriverVersion() {
        return "8.6.1";
    }

    @Override
    protected String compatMode() {
        return DataxContainers.KINGBASEES_DB_MODE_PG;
    }
}
