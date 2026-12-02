package com.alibaba.datax.plugin.writer;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.plugin.writer.mock.MockRecord;
import com.alibaba.datax.plugin.writer.mock.MockUtil;
import com.alibaba.datax.plugin.writer.neo4jwriter.Neo4jClient;
import com.alibaba.datax.plugin.writer.neo4jwriter.config.Neo4jProperty;
import com.alibaba.datax.plugin.writer.neo4jwriter.element.PropertyType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Config;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Result;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.io.File;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * neo4jwriter 的真实数据库集成测试：用 Testcontainers 拉起 Neo4j 5.x，直接驱动
 * {@link Neo4jClient} 完成节点、关系、动态 Label 的写入，并用 Cypher 回查校验。
 *
 * 本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("Neo4j Writer 真实数据库集成测试")
// 类级兜底超时：APOC 首次安装/驱动重试等步骤一旦卡住就立即失败并给出定位，
// 而不是让 job 一直挂到 GitHub Actions 的 30 分钟上限后被被动取消。
@Timeout(value = 6, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class Neo4jWriterIntegrationTest {

    private static final int MOCK_NUM = 20;
    private static final String CONTAINER_IMAGE = "neo4j:5.9.0";
    private static final String NEO4J_USERNAME = "neo4j";
    private static final String NEO4J_PASSWORD = "Test@12343";

    @Container
    private static final GenericContainer<?> NEO4J = new GenericContainer<>(DockerImageName.parse(CONTAINER_IMAGE))
            .withExposedPorts(7474, 7687)
            .withEnv("NEO4J_AUTH", NEO4J_USERNAME + "/" + NEO4J_PASSWORD)
            // 动态 Label / 关系类型依赖 apoc。neo4j 5.9.0 镜像自带 labs/apoc-5.9.0-core.jar，
            // 但 NEO4J_PLUGINS 会触发启动期的插件安装（copy + 改配置），在 CI 上这一步
            // 曾长时间无进展导致 job 被取消。改为启动后直接把 labs 里的 jar 放进 plugins 目录
            // （一个容器内 cp，毫秒级），完全不依赖插件安装流程与网络。
            .withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint(
                    "bash", "-c",
                    "cp /var/lib/neo4j/labs/apoc-*-core.jar /var/lib/neo4j/plugins/apoc.jar"
                            + " 2>/dev/null; exec /startup/docker-entrypoint.sh neo4j"));

    private Driver neo4jDriver;
    private Session neo4jSession;

    @BeforeEach
    public void initConnection() {
        URI uri = URI.create("neo4j://" + NEO4J.getHost() + ":" + NEO4J.getMappedPort(7687));
        neo4jDriver = GraphDatabase.driver(uri, AuthTokens.basic(NEO4J_USERNAME, NEO4J_PASSWORD),
                Config.builder()
                        .withConnectionTimeout(30, TimeUnit.SECONDS)
                        .withMaxTransactionRetryTime(30, TimeUnit.SECONDS)
                        .build());
        neo4jSession = neo4jDriver.session(SessionConfig.forDatabase("neo4j"));
        // 容器刚启动时 bolt 可能尚未就绪，这里做一次重试探测
        long deadline = System.currentTimeMillis() + 45_000L;
        RuntimeException last = null;
        while (System.currentTimeMillis() < deadline) {
            try {
                neo4jSession.run("RETURN 1").consume();
                return;
            } catch (RuntimeException e) {
                last = e;
                try {
                    Thread.sleep(500L);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
            }
        }
        throw new IllegalStateException("Neo4j bolt 端口在 45s 内未就绪", last);
    }

    @AfterEach
    public void destroy() {
        if (neo4jSession != null) {
            neo4jSession.close();
        }
        if (neo4jDriver != null) {
            neo4jDriver.close();
        }
    }

    @Test
    @DisplayName("写入全类型字段节点：数量与各字段类型均可回读")
    public void testCreateNodeAllTypeField() {
        neo4jSession.run("MATCH (p:Person) DETACH DELETE p").consume();

        Configuration configuration = loadConfig("allTypeFieldNode.json");
        Neo4jClient neo4jClient = Neo4jClient.build(configuration, null);
        neo4jClient.init();
        try {
            for (int i = 0; i < MOCK_NUM; i++) {
                neo4jClient.tryWrite(mockAllTypeFieldTestNode(neo4jClient.getNeo4jFields()));
            }
        } finally {
            neo4jClient.destroy();
        }

        Result result = neo4jSession.run("MATCH (p:Person) RETURN p");
        int count = 0;
        while (result.hasNext()) {
            org.neo4j.driver.Record record = result.next();
            record.get("p").get("pbool").asBoolean();
            record.get("p").get("pstring").asString();
            record.get("p").get("plong").asLong();
            record.get("p").get("pshort").asInt();
            record.get("p").get("pdouble").asDouble();
            assertNotNull(record.get("p").get("pstringarr").asObject());
            record.get("p").get("plocaldate").asLocalDate();
            count++;
        }
        assertEquals(MOCK_NUM, count);
    }

    @Test
    @DisplayName("写入关系：节点与关系类型都能被正确创建")
    public void testCreateRelation() {
        neo4jSession.run("MATCH (p:Person) DETACH DELETE p").consume();

        String createNodeCql = "create (p:Person) set p.id = '%s'";
        Configuration configuration = loadConfig("relationship.json");

        Neo4jClient neo4jClient = Neo4jClient.build(configuration, null);
        neo4jClient.init();
        try {
            for (int i = 0; i < MOCK_NUM; i++) {
                neo4jSession.run(String.format(createNodeCql, i + "start")).consume();
                neo4jSession.run(String.format(createNodeCql, i + "end")).consume();
                Record record = new MockRecord();
                record.addColumn(new StringColumn(i + "start"));
                record.addColumn(new StringColumn(i + "end"));
                neo4jClient.tryWrite(record);
            }
        } finally {
            neo4jClient.destroy();
        }

        Result result = neo4jSession.run("MATCH (start:Person)-[r:LINK]->(end:Person) RETURN r,start,end");
        int count = 0;
        while (result.hasNext()) {
            org.neo4j.driver.Record record = result.next();
            assertTrue(record.get("start").asNode().hasLabel("Person"));
            assertTrue(record.get("start").asNode().asMap().containsKey("id"));
            assertTrue(record.get("end").asNode().hasLabel("Person"));
            assertTrue(record.get("end").asNode().asMap().containsKey("id"));
            assertEquals("RELATIONSHIP", record.get("r").type().name());
            count++;
        }
        assertEquals(MOCK_NUM, count);
    }

    /**
     * neo4j 中 Label / 关系类型需要动态写入时依赖 apoc 函数；
     * 若容器内 apoc 未加载（例如离线环境下载失败），跳过而不是失败。
     */
    @Test
    @DisplayName("借助 apoc 动态写入 Label：每个 Label 都能查到对应节点")
    public void testUseApocCreateDynamicLabel() {
        Assumptions.assumeTrue(apocAvailable(), "容器内未加载 apoc，跳过动态 Label 用例");

        List<String> dynamicLabels = new ArrayList<String>();
        for (int i = 0; i < MOCK_NUM; i++) {
            dynamicLabels.add("Label" + i);
        }
        for (String label : dynamicLabels) {
            neo4jSession.run(String.format("match (p:%s) delete p", label)).consume();
        }

        Configuration configuration = loadConfig("dynamicLabel.json");
        Neo4jClient neo4jClient = Neo4jClient.build(configuration, null);
        neo4jClient.init();
        try {
            for (int i = 0; i < dynamicLabels.size(); i++) {
                Record record = new MockRecord();
                record.addColumn(new StringColumn(dynamicLabels.get(i)));
                record.addColumn(new StringColumn(String.valueOf(i)));
                neo4jClient.tryWrite(record);
            }
        } finally {
            neo4jClient.destroy();
        }

        int count = 0;
        for (int i = 0; i < dynamicLabels.size(); i++) {
            String label = dynamicLabels.get(i);
            Result result = neo4jSession.run(String.format("match (p:%s) return p", label));
            while (result.hasNext()) {
                org.neo4j.driver.Record record = result.next();
                assertTrue(record.get("p").asNode().hasLabel(label));
                assertEquals(String.valueOf(i), record.get("p").asNode().asMap().get("id"));
                count++;
            }
        }
        assertEquals(MOCK_NUM, count);
    }

    /**
     * 读取测试用作业配置，并把 uri 替换为容器映射地址（镜像资源里写的是 localhost:7687）。
     * 保留原始 scheme，以便同时覆盖 neo4j:// 与 bolt:// 两种驱动入口。
     */
    private Configuration loadConfig(String resourceName) {
        Configuration configuration = Configuration.from(new File("src/test/resources/" + resourceName));
        String originalUri = configuration.getString("uri");
        String scheme = originalUri != null && originalUri.startsWith("bolt://") ? "bolt" : "neo4j";
        configuration.set("uri", scheme + "://" + NEO4J.getHost() + ":" + NEO4J.getMappedPort(7687));
        return configuration;
    }

    private boolean apocAvailable() {
        try {
            neo4jSession.run("RETURN apoc.version() AS version").consume();
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private Record mockAllTypeFieldTestNode(List<Neo4jProperty> neo4jProperties) {
        Record mock = new MockRecord();
        for (Neo4jProperty field : neo4jProperties) {
            mock.addColumn(MockUtil.mockColumnByType(PropertyType.fromStrIgnoreCase(field.getType())));
        }
        return mock;
    }
}