package com.alibaba.datax.plugin.reader.mongodbreader;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.common.util.Configuration;
import com.mongodb.MongoClient;
import com.mongodb.MongoClientURI;
import com.mongodb.MongoCredential;
import com.mongodb.MongoTimeoutException;
import com.mongodb.ServerAddress;
import com.mongodb.WriteConcern;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * uri/option 连接参数的 Stage-2 集成测试：通过 Testcontainers 拉起真实 MongoDB，
 * 驱动 MongoDBReader 的 Job(init/split) + Task(init/startRead) 全链路，
 * 验证 issue #2241 修复后 readPreference/readPreferenceTags/authSource/replicaSet 真实生效。
 *
 * <p>副本集用两个 host 网络模式的 mongod（固定端口 27117/27118）：副本集成员互相发现时
 * 使用 rs.initiate 里宣告的地址，host 网络下宣告 127.0.0.1:固定端口 既能被两个容器互相访问，
 * 也能被宿主机上的测试驱动访问。secondary 带标签 role:readonly，用于验证标签路由：</p>
 * <ul>
 *   <li>readPreference=secondary + 匹配的标签 → 读取成功；</li>
 *   <li>readPreference=secondary + 不匹配的标签 → 服务端选择超时（负对照：
 *       若标签被静默忽略，secondary 仍可读，用例就会错误地通过）。</li>
 * </ul>
 *
 * <p>鉴权用例用独立的 --auth 单节点：用户建在 admin，数据在业务库，
 * 只有 option/uri 里的 authSource 正确生效时才能读到数据。</p>
 *
 * <p>容器固定 mongo:4.4：插件依赖的 mongo-java-driver 3.2.2 只支持到 wire version 4，
 * MongoDB 5.0+ 无法握手。本机没有 Docker（或未暴露 DOCKER_HOST）时由
 * {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。</p>
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("MongoDB Reader uri/option 真实数据库集成测试")
public class MongodbReaderUriOptionIntegrationTest {

    private static final String MONGO_IMAGE = "mongo:4.4";

    private static final int RS_PORT_1 = 27117;
    private static final int RS_PORT_2 = 27118;
    private static final String RS_REPLICA_SET = "rs0";
    private static final String RS_DATABASE = "datax_it_uri";
    private static final String RS_COLLECTION = "it_uri_option";

    private static final String AUTH_DATABASE = "datax_it_auth";
    private static final String AUTH_COLLECTION = "it_auth_option";
    private static final String AUTH_USER = "itroot";
    private static final String AUTH_PASSWORD = "itpass";
    /** 含 URI 保留字符的密码，验证旧字段拼接的 URL 编码在真实 SCRAM 鉴权下可用。 */
    private static final String SPECIAL_USER = "ituser2";
    private static final String SPECIAL_PASSWORD = "p@ss:w/rd+ x";

    private static final String COLUMNS = "[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"seq\",\"type\":\"int\"}]";

    /**
     * 副本集节点 1（priority 2，预期成为 PRIMARY）。host 网络 + 固定端口，
     * 不配置 MONGO_INITDB_* 环境变量，镜像入口不会启动占用 27017 的临时 mongod。
     */
    @Container
    private static final GenericContainer<?> RS_NODE_1 =
            new GenericContainer<>(DockerImageName.parse(MONGO_IMAGE))
                    .withNetworkMode("host")
                    .withCommand("--replSet", RS_REPLICA_SET,
                            "--port", String.valueOf(RS_PORT_1), "--bind_ip_all")
                    .waitingFor(Wait.forLogMessage(".*Waiting for connections.*", 1));

    /** 副本集节点 2（priority 1，SECONDARY，带标签 role:readonly）。 */
    @Container
    private static final GenericContainer<?> RS_NODE_2 =
            new GenericContainer<>(DockerImageName.parse(MONGO_IMAGE))
                    .withNetworkMode("host")
                    .withCommand("--replSet", RS_REPLICA_SET,
                            "--port", String.valueOf(RS_PORT_2), "--bind_ip_all")
                    .waitingFor(Wait.forLogMessage(".*Waiting for connections.*", 1));

    /**
     * 开启鉴权的单节点，用于 authSource 用例。根用户由镜像 initdb 创建：
     * 端口映射后客户端源地址不是容器内 loopback，localhost 例外不可用。
     * initdb 的临时 mongod 只绑容器内 127.0.0.1，映射端口要等正式 mongod
     * （bind_ip_all）启动才可达，因此用 listeningPort 等待而不是日志等待。
     */
    @Container
    private static final GenericContainer<?> AUTH_MONGO =
            new GenericContainer<>(DockerImageName.parse(MONGO_IMAGE))
                    .withExposedPorts(27017)
                    .withEnv("MONGO_INITDB_ROOT_USERNAME", AUTH_USER)
                    .withEnv("MONGO_INITDB_ROOT_PASSWORD", AUTH_PASSWORD)
                    .waitingFor(Wait.forListeningPort());

    /** 测试侧驱动：直连两个节点做副本集初始化与状态轮询。 */
    private static MongoClient directNode1;
    private static MongoClient directNode2;
    /** 测试侧驱动：走副本集拓扑准备数据（MAJORITY 写关注，确保 secondary 已有数据）。 */
    private static MongoClient rsClient;
    /** 测试侧驱动：鉴权单节点上准备数据。 */
    private static MongoClient authClient;

    @BeforeAll
    public static void setUp() throws Exception {
        setUpReplicaSet();
        setUpAuthStandalone();
    }

    @AfterAll
    public static void tearDown() {
        closeQuietly(rsClient);
        closeQuietly(directNode1);
        closeQuietly(directNode2);
        closeQuietly(authClient);
    }

    // ------------------------------------------------------------------
    // 副本集：readPreference / readPreferenceTags / replicaSet / uri
    // ------------------------------------------------------------------

    @Test
    @DisplayName("option 配置 secondary + 匹配标签：读取路由到带标签的 secondary 并读回全部数据")
    public void testOptionReadPreferenceTagsRoutesToTaggedSecondary() {
        String parameter = rsParameter(",\"option\":{"
                + "\"replicaSet\":\"" + RS_REPLICA_SET + "\","
                + "\"readPreference\":\"secondary\","
                + "\"readPreferenceTags\":\"role:readonly\"}");

        List<Record> records = read(parameter);

        assertEquals(3, records.size(), "匹配标签的 secondary 应能读回全部文档");
        assertEquals(seqSet(records), new HashSet<Long>(Arrays.asList(1L, 2L, 3L)));
    }

    @Test
    @DisplayName("负对照：secondary + 不匹配的标签应服务端选择超时，证明标签真实参与路由而非被忽略")
    public void testNonMatchingTagsFailServerSelection() {
        String parameter = rsParameter(",\"option\":{"
                + "\"replicaSet\":\"" + RS_REPLICA_SET + "\","
                + "\"readPreference\":\"secondary\","
                + "\"readPreferenceTags\":\"role:no-such-tag\","
                + "\"serverSelectionTimeoutMS\":3000}");

        MongoTimeoutException error = assertThrows(MongoTimeoutException.class, () -> read(parameter));
        assertTrue(error.getMessage().contains("Timed out"),
                "应是服务端选择超时，实际: " + error.getMessage());
    }

    @Test
    @DisplayName("issue #2241 原始场景：secondaryPreferred + readPreferenceTags 可正常读取")
    public void testIssueScenarioSecondaryPreferredWithTags() {
        String parameter = rsParameter(",\"option\":{"
                + "\"replicaSet\":\"" + RS_REPLICA_SET + "\","
                + "\"readPreference\":\"secondaryPreferred\","
                + "\"readPreferenceTags\":\"role:readonly\"}");

        List<Record> records = read(parameter);

        assertEquals(3, records.size());
    }

    @Test
    @DisplayName("显式 uri（replicaSet + readPreference）不依赖 address 即可读取")
    public void testExplicitUriWithReplicaSet() {
        String parameter = "{\"uri\":\"mongodb://127.0.0.1:" + RS_PORT_1 + ",127.0.0.1:" + RS_PORT_2
                + "/" + RS_DATABASE + "?replicaSet=" + RS_REPLICA_SET + "&readPreference=secondaryPreferred\","
                + "\"database\":\"" + RS_DATABASE + "\",\"collectionName\":\"" + RS_COLLECTION + "\","
                + "\"column\":" + COLUMNS + "}";

        List<Record> records = read(parameter);

        assertEquals(3, records.size());
    }

    @Test
    @DisplayName("option 覆盖 uri 中的同名标签：uri 带不匹配标签，option 改成匹配标签后可读")
    public void testOptionOverridesUriTags() {
        // uri 里的标签不匹配任何 secondary：若 option 未覆盖，服务端选择会超时
        String parameter = "{\"uri\":\"mongodb://127.0.0.1:" + RS_PORT_1 + ",127.0.0.1:" + RS_PORT_2
                + "/" + RS_DATABASE + "?replicaSet=" + RS_REPLICA_SET
                + "&readPreference=secondary&readPreferenceTags=role:no-such-tag&serverSelectionTimeoutMS=3000\","
                + "\"database\":\"" + RS_DATABASE + "\",\"collectionName\":\"" + RS_COLLECTION + "\","
                + "\"column\":" + COLUMNS + ","
                + "\"option\":{\"readPreferenceTags\":\"role:readonly\"}}";

        List<Record> records = read(parameter);

        assertEquals(3, records.size(), "option 应覆盖 uri 中的 readPreferenceTags");
    }

    // ------------------------------------------------------------------
    // 鉴权单节点：authSource / uri 账号 / 特殊字符密码
    // ------------------------------------------------------------------

    @Test
    @DisplayName("option 配置 authSource：用户建在 admin、数据在业务库时可正常读取")
    public void testOptionAuthSource() {
        String parameter = authParameter(",\"option\":{\"authSource\":\"admin\"}");

        List<Record> records = read(parameter);

        assertEquals(3, records.size(), "authSource=admin 应使 admin 中的用户通过鉴权");
    }

    @Test
    @DisplayName("负对照：不配 authSource 时默认用业务库鉴权，admin 用户鉴权失败")
    public void testWithoutAuthSourceFails() {
        // 只缩短服务端选择超时，不配 authSource：鉴权失败使节点不可用，最终选择超时
        String parameter = authParameter(",\"option\":{\"serverSelectionTimeoutMS\":3000}");

        Exception error = assertThrows(Exception.class, () -> read(parameter));
        String message = String.valueOf(error.getMessage()).toLowerCase();
        assertTrue(message.contains("timed out") || message.contains("authenticat") || message.contains("security"),
                "应体现鉴权失败/节点不可用，实际: " + error.getMessage());
    }

    @Test
    @DisplayName("显式 uri 携带账号与 authSource 可正常读取")
    public void testUriWithCredentialsAndAuthSource() {
        String parameter = "{\"uri\":\"mongodb://" + AUTH_USER + ":" + AUTH_PASSWORD
                + "@" + AUTH_MONGO.getHost() + ":" + AUTH_MONGO.getMappedPort(27017)
                + "/" + AUTH_DATABASE + "?authSource=admin\","
                + "\"database\":\"" + AUTH_DATABASE + "\",\"collectionName\":\"" + AUTH_COLLECTION + "\","
                + "\"column\":" + COLUMNS + "}";

        List<Record> records = read(parameter);

        assertEquals(3, records.size());
    }

    @Test
    @DisplayName("旧字段拼接 + option：含 URI 保留字符的密码经编码后真实 SCRAM 鉴权可用")
    public void testSpecialCharPasswordViaLegacyFieldsAndOption() {
        String parameter = "{\"address\":[\"" + AUTH_MONGO.getHost() + ":" + AUTH_MONGO.getMappedPort(27017) + "\"],"
                + "\"userName\":\"" + SPECIAL_USER + "\","
                + "\"userPassword\":\"" + SPECIAL_PASSWORD + "\","
                + "\"database\":\"" + AUTH_DATABASE + "\",\"collectionName\":\"" + AUTH_COLLECTION + "\","
                + "\"column\":" + COLUMNS + ","
                + "\"option\":{\"authSource\":\"admin\"}}";

        List<Record> records = read(parameter);

        assertEquals(3, records.size(), "特殊字符密码应被正确编码并通过鉴权");
    }

    // ------------------------------------------------------------------
    // 环境准备
    // ------------------------------------------------------------------

    private static void setUpReplicaSet() throws Exception {
        directNode1 = new MongoClient(new ServerAddress("127.0.0.1", RS_PORT_1));
        directNode2 = new MongoClient(new ServerAddress("127.0.0.1", RS_PORT_2));

        Document member1 = new Document("_id", 0)
                .append("host", "127.0.0.1:" + RS_PORT_1).append("priority", 2);
        Document member2 = new Document("_id", 1)
                .append("host", "127.0.0.1:" + RS_PORT_2).append("priority", 1)
                .append("tags", new Document("role", "readonly"));
        Document config = new Document("_id", RS_REPLICA_SET)
                .append("members", Arrays.asList(member1, member2));
        directNode1.getDatabase("admin").runCommand(new Document("replSetInitiate", config));

        MongoClient primary = waitForPrimary();
        waitForSecondary(primary);

        rsClient = new MongoClient(new MongoClientURI(
                "mongodb://127.0.0.1:" + RS_PORT_1 + ",127.0.0.1:" + RS_PORT_2
                        + "/?replicaSet=" + RS_REPLICA_SET));
        // MAJORITY 写关注：确保 secondary 已复制数据，secondary 读不会读到空集合
        rsClient.getDatabase(RS_DATABASE).getCollection(RS_COLLECTION)
                .withWriteConcern(WriteConcern.MAJORITY)
                .insertMany(testDocuments());
    }

    /** 轮询两个直连节点的 isMaster，返回成为 PRIMARY 的那个连接。 */
    private static MongoClient waitForPrimary() throws InterruptedException {
        long deadline = System.currentTimeMillis() + 60000;
        while (System.currentTimeMillis() < deadline) {
            for (MongoClient direct : Arrays.asList(directNode1, directNode2)) {
                try {
                    Document isMaster = direct.getDatabase("admin").runCommand(new Document("isMaster", 1));
                    if (Boolean.TRUE.equals(isMaster.getBoolean("ismaster"))) {
                        return direct;
                    }
                } catch (Exception ignored) {
                    // 节点尚未就绪，继续轮询
                }
            }
            Thread.sleep(500);
        }
        throw new IllegalStateException("60s 内副本集未选出 PRIMARY");
    }

    /** 在 PRIMARY 上轮询 replSetGetStatus，直到带标签的节点成为 SECONDARY。 */
    private static void waitForSecondary(MongoClient primary) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 60000;
        while (System.currentTimeMillis() < deadline) {
            try {
                Document status = primary.getDatabase("admin").runCommand(new Document("replSetGetStatus", 1));
                List<?> members = (List<?>) status.get("members");
                if (members != null) {
                    for (Object member : members) {
                        if ("SECONDARY".equals(((Document) member).getString("stateStr"))) {
                            return;
                        }
                    }
                }
            } catch (Exception ignored) {
                // 状态命令可能暂时失败，继续轮询
            }
            Thread.sleep(500);
        }
        throw new IllegalStateException("60s 内副本集未出现 SECONDARY");
    }

    private static void setUpAuthStandalone() {
        String host = AUTH_MONGO.getHost();
        int port = AUTH_MONGO.getMappedPort(27017);

        // 根用户已由镜像 initdb 建在 admin；用它再建特殊字符密码用户与准备数据
        authClient = new MongoClient(new ServerAddress(host, port),
                Collections.singletonList(MongoCredential.createCredential(AUTH_USER, "admin", AUTH_PASSWORD.toCharArray())));
        createUser(authClient, SPECIAL_USER, SPECIAL_PASSWORD);
        authClient.getDatabase(AUTH_DATABASE).getCollection(AUTH_COLLECTION).insertMany(testDocuments());
    }

    private static void createUser(MongoClient client, String user, String pwd) {
        client.getDatabase("admin").runCommand(new Document("createUser", user)
                .append("pwd", pwd)
                .append("roles", Collections.singletonList(new Document("role", "root").append("db", "admin"))));
    }

    private static List<Document> testDocuments() {
        List<Document> documents = new ArrayList<Document>();
        for (int i = 1; i <= 3; i++) {
            documents.add(new Document("_id", new ObjectId()).append("name", "doc-" + i).append("seq", i));
        }
        return documents;
    }

    private static void closeQuietly(MongoClient client) {
        if (client != null) {
            try {
                client.close();
            } catch (Exception ignored) {
                // 清理失败不影响测试结果
            }
        }
    }

    // ------------------------------------------------------------------
    // 插件驱动（与 MongodbReaderIntegrationTest 相同的全链路方式）
    // ------------------------------------------------------------------

    private static String rsParameter(String extraJson) {
        return "{\"address\":[\"127.0.0.1:" + RS_PORT_1 + "\",\"127.0.0.1:" + RS_PORT_2 + "\"],"
                + "\"database\":\"" + RS_DATABASE + "\",\"collectionName\":\"" + RS_COLLECTION + "\","
                + "\"column\":" + COLUMNS + extraJson + "}";
    }

    private static String authParameter(String extraJson) {
        return "{\"address\":[\"" + AUTH_MONGO.getHost() + ":" + AUTH_MONGO.getMappedPort(27017) + "\"],"
                + "\"userName\":\"" + AUTH_USER + "\",\"userPassword\":\"" + AUTH_PASSWORD + "\","
                + "\"database\":\"" + AUTH_DATABASE + "\",\"collectionName\":\"" + AUTH_COLLECTION + "\","
                + "\"column\":" + COLUMNS + extraJson + "}";
    }

    /** 走完整的 Job(init/split) + Task(init/startRead) 路径读取数据。 */
    private static List<Record> read(String parameterJson) {
        Configuration jobConf = Configuration.from(parameterJson);

        MongoDBReader.Job job = new MongoDBReader.Job();
        job.setPluginJobConf(jobConf);
        job.init();
        List<Configuration> slices = job.split(1);
        job.destroy();

        List<Record> records = new ArrayList<Record>();
        for (Configuration slice : slices) {
            MongoDBReader.Task task = new MongoDBReader.Task();
            task.setPluginJobConf(slice);
            task.setTaskPluginCollector(new NoDirtyRecordCollector());
            task.init();

            CollectingRecordSender sender = new CollectingRecordSender();
            task.startRead(sender);
            records.addAll(sender.getRecords());

            task.destroy();
        }
        return records;
    }

    private static Set<Long> seqSet(List<Record> records) {
        Set<Long> seqs = new HashSet<Long>();
        for (Record record : records) {
            seqs.add(record.getColumn(1).asLong());
        }
        return seqs;
    }

    /** 严格收集器：任何一条记录被判为脏数据都立即失败，避免"读取失败但测试通过"。 */
    private static final class NoDirtyRecordCollector extends TaskPluginCollector {
        @Override
        public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage) {
            throw new AssertionError("读取出现脏数据: " + dirtyRecord + " | " + errorMessage, t);
        }

        @Override
        public void collectMessage(String key, String value) {
            // 集成测试不关心自定义消息
        }
    }

    /** 仅用于在测试内收集 Reader 产出的 Record，不依赖 datax-core 的默认实现。 */
    private static final class CollectingRecordSender implements RecordSender {

        private final List<Record> records = new ArrayList<Record>();

        @Override
        public Record createRecord() {
            return new TestRecord();
        }

        @Override
        public void sendToWriter(Record record) {
            records.add(record);
        }

        @Override
        public void flush() {
            // 测试中无需缓冲
        }

        @Override
        public void terminate() {
            // 测试中无需终止通知
        }

        @Override
        public void shutdown() {
            // 测试中无需关闭资源
        }

        private List<Record> getRecords() {
            return records;
        }
    }

    /** 最小化的 Record 实现，避免为集成测试引入 datax-core 依赖。 */
    private static final class TestRecord implements Record {

        private final List<Column> columns = new ArrayList<Column>();
        private Map<String, String> meta;

        @Override
        public void addColumn(Column column) {
            columns.add(column);
        }

        @Override
        public void setColumn(int i, Column column) {
            while (columns.size() <= i) {
                columns.add(null);
            }
            columns.set(i, column);
        }

        @Override
        public Column getColumn(int i) {
            if (i < 0 || i >= columns.size()) {
                return null;
            }
            return columns.get(i);
        }

        @Override
        public String toString() {
            return columns.toString();
        }

        @Override
        public int getColumnNumber() {
            return columns.size();
        }

        @Override
        public int getByteSize() {
            int byteSize = 0;
            for (Column column : columns) {
                if (column != null) {
                    byteSize += column.getByteSize();
                }
            }
            return byteSize;
        }

        @Override
        public int getMemorySize() {
            return getByteSize();
        }

        @Override
        public void setMeta(Map<String, String> meta) {
            this.meta = meta;
        }

        @Override
        public Map<String, String> getMeta() {
            return meta;
        }
    }
}