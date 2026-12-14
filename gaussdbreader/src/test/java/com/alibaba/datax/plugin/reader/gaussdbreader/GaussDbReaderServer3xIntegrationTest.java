package com.alibaba.datax.plugin.reader.gaussdbreader;

import com.alibaba.datax.testsupport.containers.DataxContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * GaussDB Reader 3.x 服务端回归（openGauss 3.1.0 容器）。无 Docker 时自动跳过。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("GaussDB Reader 3.x 真实数据库回归测试")
public class GaussDbReaderServer3xIntegrationTest extends AbstractGaussDbReaderServerIntegrationTest {

    @Container
    private static final GenericContainer<?> OPENGAUSS =
            DataxContainers.openGauss(DataxContainers.OPENGAUSS_3X_IMAGE);

    @BeforeAll
    public static void setUp() throws Exception {
        setUpDataxHome();
        seed(OPENGAUSS);
    }

    @AfterAll
    public static void tearDown() throws Exception {
        clearDataxHome();
        cleanup(OPENGAUSS);
    }

    @Override
    protected GenericContainer<?> container() {
        return OPENGAUSS;
    }

    @Override
    protected String expectedServerVersion() {
        return "openGauss 3.1.0";
    }

    @Override
    protected String matchingDriverVersion() {
        return "3.1.1-og";
    }
}
