package com.alibaba.datax.core.launcher;

import com.alibaba.datax.plugin.rdbms.reader.Key;
import com.alibaba.datax.testsupport.containers.DataxContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * 启动脚本 bin/datax.py 的端到端集成测试。
 *
 * <p>复现 issue #1851：{@code -p} 传入的 SQL 里带单引号时，脚本把整条 java 命令拼成字符串
 * 再交给 shell 执行，shell 会把 SQL 里的单引号当成引号吃掉，SQL 到不了数据库。
 *
 * <p>这里拉起真实 MySQL 容器，并临时拼一个最小可用的 DataX 运行目录（bin/conf/lib/plugin），
 * 用真实的 {@code bin/datax.py} 跑一个 mysqlreader -&gt; streamwriter 的作业：
 * 命令行里传入 {@code -Dsql=select 'asd' as p from <table>}，
 * 断言作业成功结束，并且真正送到数据库的 SQL 仍然带着单引号。
 *
 * <p>本机没有 Docker 时由 {@link Testcontainers#disabledWithoutDocker()} 自动跳过，而不是失败。
 */
@Testcontainers(disabledWithoutDocker = true)
@DisplayName("DataX 启动脚本端到端集成测试")
class DataXLauncherIntegrationTest {

    private static final String DATABASE = "datax_launcher_it";
    private static final String USERNAME = "datax";
    private static final String PASSWORD = "datax_pwd";
    private static final String TABLE = "launcher_probe";

    @Container
    private static final MySQLContainer<?> MYSQL = DataxContainers.mysql(DATABASE, USERNAME, PASSWORD);

    @BeforeAll
    static void prepareDatabase() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
            statement.execute("CREATE TABLE " + TABLE + " ("
                    + "id INT NOT NULL PRIMARY KEY,"
                    + "name VARCHAR(64) NOT NULL"
                    + ") DEFAULT CHARSET=utf8mb4");
            statement.execute("INSERT INTO " + TABLE + " VALUES (1,'alice'),(2,'bob')");
        }
    }

    @AfterAll
    static void dropTable() throws Exception {
        try (Connection connection = openConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS " + TABLE);
        }
    }

    @Test
    @DisplayName("-p 传入的 SQL 保留单引号，不会被启动脚本转交给 shell 时吃掉")
    void sqlFromCommandLineKeepsSingleQuotes() throws Exception {
        assumeTrue(pythonCommand() != null, "本机没有 python3，跳过启动脚本集成测试");

        Path home = Files.createTempDirectory("datax-launcher-it");
        try {
            assembleDataXHome(home);
            Path jobFile = writeJobJson(home);

            String sql = "select 'asd' as p from " + TABLE;
            LauncherResult result = runLauncher(home, jobFile, "-Dsql=" + sql);

            assertEquals(0, result.exitCode,
                    "带单引号的 SQL 应该能正常跑完作业，实际输出:\n" + result.output);
            assertTrue(result.output.contains(sql),
                    "送到数据库的 SQL 应当保留单引号，实际输出:\n" + result.output);
        } finally {
            deleteRecursively(home);
        }
    }

    @Test
    @DisplayName("datax.sh 与 datax.py 同行为：-p 的 SQL 单引号与空格原样送到数据库")
    void shellLauncherKeepsSingleQuotesToo() throws Exception {
        assumeTrue(!System.getProperty("os.name", "").toLowerCase().contains("win"),
                "bash 入口用例，Windows 由 datax.bat 的冒烟覆盖");

        Path home = Files.createTempDirectory("datax-launcher-sh-it");
        try {
            assembleDataXHome(home);
            Path jobFile = writeJobJson(home);

            String sql = "select 'asd' as p from " + TABLE;
            LauncherResult result = runLauncher(home, jobFile, "-Dsql=" + sql, "datax.sh");

            assertEquals(0, result.exitCode,
                    "datax.sh 应能跑完带单引号的 SQL，实际输出:\n" + result.output);
            assertTrue(result.output.contains(sql),
                    "datax.sh 送到数据库的 SQL 应当保留单引号，实际输出:\n" + result.output);
        } finally {
            deleteRecursively(home);
        }
    }

    /**
     * 拼一个最小可用的 DataX 运行目录：bin/conf/lib/plugin 齐全，够 Engine 启动。
     */
    private static void assembleDataXHome(Path home) throws Exception {
        Path bin = Files.createDirectories(home.resolve("bin"));
        Files.copy(Paths.get("src/main/bin/datax.py"), bin.resolve("datax.py"),
                StandardCopyOption.REPLACE_EXISTING);
        Files.copy(Paths.get("src/main/bin/datax.sh"), bin.resolve("datax.sh"),
                StandardCopyOption.REPLACE_EXISTING);
        bin.resolve("datax.sh").toFile().setExecutable(true);

        Path conf = Files.createDirectories(home.resolve("conf"));
        Files.copy(Paths.get("src/main/conf/core.json"), conf.resolve("core.json"),
                StandardCopyOption.REPLACE_EXISTING);
        Files.copy(Paths.get("src/main/conf/logback.xml"), conf.resolve("logback.xml"),
                StandardCopyOption.REPLACE_EXISTING);

        // lib 下放测试运行时 classpath 里的全部 jar；class 目录（各模块的 target/classes）
        // 打成 jar，DataX 的 classpath 只认 lib 下的 jar。
        Path lib = Files.createDirectories(home.resolve("lib"));
        for (String entry : System.getProperty("java.class.path").split(File.pathSeparator)) {
            Path source = Paths.get(entry);
            if (!Files.exists(source)) {
                continue;
            }
            if (Files.isDirectory(source)) {
                if ("test-classes".equals(source.getFileName().toString())) {
                    continue;
                }
                // core 的 classes 要打成发行包里的名字：bin/datax.sh 按
                // lib/datax-core-*.jar 找引导 classpath，叫 core-classes.jar 它找不到。
                String module = moduleName(source);
                String jarName = "core".equals(module)
                        ? "datax-core-0.0.1-SNAPSHOT.jar"
                        : module + "-classes.jar";
                createJar(source, lib.resolve(jarName));
            } else if (entry.endsWith(".jar")) {
                Files.copy(source, lib.resolve(source.getFileName().toString()),
                        StandardCopyOption.REPLACE_EXISTING);
            }
        }

        installPlugin(home, "reader", "com.alibaba.datax.plugin.reader.mysqlreader.MysqlReader",
                "mysqlreader");
        installPlugin(home, "writer", "com.alibaba.datax.plugin.writer.streamwriter.StreamWriter",
                "streamwriter");
        provisionMysqlDriverExtLibs(home);
    }

    /**
     * mysqlreader 驱动现以 .candidate 后缀放 ext_libs，由 DriverLoader 运行时加载。
     * 这里把 lib 下的 mysql 驱动 jar 复制一份到插件 ext_libs（加 .candidate 后缀），
     * 以复刻发行包布局。
     */
    private static void provisionMysqlDriverExtLibs(Path home) throws IOException {
        Path lib = home.resolve("lib");
        Path extLibs = Files.createDirectories(
                home.resolve("plugin").resolve("reader").resolve("mysqlreader").resolve("ext_libs"));
        try (Stream<Path> jars = Files.list(lib)) {
            for (Path jar : (Iterable<Path>) jars
                    .filter(p -> p.getFileName().toString().startsWith("mysql-connector-java-"))
                    .filter(p -> p.getFileName().toString().endsWith(".jar"))::iterator) {
                Files.copy(jar, extLibs.resolve(jar.getFileName().toString() + ".candidate"),
                        StandardCopyOption.REPLACE_EXISTING);
            }
        }
    }

    /**
     * 把插件的 classes 目录装到运行目录的 plugin 下：插件 jar + plugin.json 等资源。
     */
    private static void installPlugin(Path home, String type, String className, String pluginName)
            throws Exception {
        Path classesDir = locateClassesDir(className);
        Path pluginDir = Files.createDirectories(
                home.resolve("plugin").resolve(type).resolve(pluginName));
        createJar(classesDir, pluginDir.resolve(pluginName + ".jar"));

        // plugin.json 等资源放在模块的 src/main/resources 下，根 pom 的 resources 配置
        // 只处理 src/main/java，所以这里从源码目录取（发行包里也是这么收集的）。
        Path moduleDir = classesDir.getParent().getParent();
        Path resources = moduleDir.resolve("src").resolve("main").resolve("resources");
        if (Files.isDirectory(resources)) {
            try (Stream<Path> files = Files.list(resources)) {
                for (Path file : (Iterable<Path>) files.filter(Files::isRegularFile)::iterator) {
                    Files.copy(file, pluginDir.resolve(file.getFileName().toString()),
                            StandardCopyOption.REPLACE_EXISTING);
                }
            }
        } else {
            Path pluginJson = classesDir.resolve("plugin.json");
            if (Files.exists(pluginJson)) {
                Files.copy(pluginJson, pluginDir.resolve("plugin.json"),
                        StandardCopyOption.REPLACE_EXISTING);
            }
        }
    }

    private static Path locateClassesDir(String className) throws Exception {
        URL url = DataXLauncherIntegrationTest.class.getClassLoader()
                .getResource(className.replace('.', '/') + ".class");
        assertNotNull(url, "在测试 classpath 上找不到插件类: " + className);
        Path classFile = Paths.get(url.toURI());
        Path dir = classFile;
        Path relative = Paths.get(className.replace('.', '/') + ".class");
        for (int i = 0; i < relative.getNameCount(); i++) {
            dir = dir.getParent();
        }
        return dir;
    }

    /**
     * target/classes -&gt; 所属模块名，用来给 jar 起一个不重名的文件名。
     */
    private static String moduleName(Path classesDir) {
        Path target = classesDir.getParent();
        if (target != null && target.getParent() != null) {
            return target.getParent().getFileName().toString();
        }
        return classesDir.getFileName().toString();
    }

    private static void createJar(Path classesDir, Path jarFile) throws IOException {
        try (JarOutputStream out = new JarOutputStream(Files.newOutputStream(jarFile));
             Stream<Path> files = Files.walk(classesDir)) {
            for (Path file : (Iterable<Path>) files.filter(Files::isRegularFile)::iterator) {
                String entryName = classesDir.relativize(file).toString()
                        .replace(File.separatorChar, '/');
                out.putNextEntry(new JarEntry(entryName));
                Files.copy(file, out);
                out.closeEntry();
            }
        }
    }

    /**
     * 作业配置里的 SQL 用 ${sql} 占位，由命令行 -Dsql=... 注入。
     */
    private static Path writeJobJson(Path home) throws IOException {
        String json = "{\"job\":{"
                + "\"setting\":{\"speed\":{\"channel\":1},\"errorLimit\":{\"record\":0,\"percentage\":0.0}},"
                + "\"content\":[{"
                + "\"reader\":{\"name\":\"mysqlreader\",\"parameter\":{"
                + "\"username\":\"" + USERNAME + "\","
                + "\"password\":\"" + PASSWORD + "\","
                + "\"connection\":[{"
                + "\"jdbcUrl\":[\"" + MYSQL.getJdbcUrl() + "\"],"
                + "\"" + Key.QUERY_SQL + "\":[\"${sql}\"]"
                + "}]}},"
                + "\"writer\":{\"name\":\"streamwriter\",\"parameter\":{\"print\":true,\"encoding\":\"UTF-8\"}}"
                + "}]}}";
        Path jobFile = home.resolve("job.json");
        Files.write(jobFile, json.getBytes(StandardCharsets.UTF_8));
        return jobFile;
    }

    private static LauncherResult runLauncher(Path home, Path jobFile, String params)
            throws Exception {
        return runLauncher(home, jobFile, params, "datax.py");
    }

    private static LauncherResult runLauncher(Path home, Path jobFile, String params,
                                              String launcher) throws Exception {
        List<String> command = new ArrayList<>();
        if (launcher.endsWith(".py")) {
            command.add(pythonCommand());
            command.add(home.resolve("bin").resolve(launcher).toString());
        } else {
            command.add("bash");
            command.add(home.resolve("bin").resolve(launcher).toString());
        }
        command.add(jobFile.toString());
        if (params != null) {
            command.add("-p");
            command.add(params);
        }

        ProcessBuilder builder = new ProcessBuilder(command);
        builder.directory(home.toFile());
        builder.redirectErrorStream(true);
        // 启动脚本用的是 PATH 里的 java，这里保证能找到当前 JDK
        String javaBin = Paths.get(System.getProperty("java.home"), "bin").toString();
        builder.environment().put("PATH",
                javaBin + File.pathSeparator + builder.environment().getOrDefault("PATH", ""));

        Process process = builder.start();
        String output;
        try (InputStream in = process.getInputStream()) {
            output = readAll(in);
        }
        assertTrue(process.waitFor(5, TimeUnit.MINUTES), "启动脚本执行超时");
        return new LauncherResult(process.exitValue(), output);
    }

    private static String readAll(InputStream in) throws IOException {
        java.io.ByteArrayOutputStream buffer = new java.io.ByteArrayOutputStream();
        byte[] chunk = new byte[8192];
        int read;
        while ((read = in.read(chunk)) != -1) {
            buffer.write(chunk, 0, read);
        }
        return new String(buffer.toByteArray(), StandardCharsets.UTF_8);
    }

    /**
     * 找可用的 python 解释器，找不到返回 null（由调用方跳过用例）。
     */
    private static String pythonCommand() {
        for (String candidate : new String[]{"python3", "python"}) {
            try {
                Process process = new ProcessBuilder(candidate, "--version")
                        .redirectErrorStream(true).start();
                if (process.waitFor(30, TimeUnit.SECONDS) && process.exitValue() == 0) {
                    return candidate;
                }
            } catch (IOException | InterruptedException ignored) {
                // 继续尝试下一个候选
            }
        }
        return null;
    }

    private static void deleteRecursively(Path path) throws IOException {
        if (!Files.exists(path)) {
            return;
        }
        Files.walkFileTree(path, new java.nio.file.SimpleFileVisitor<Path>() {
            @Override
            public java.nio.file.FileVisitResult visitFile(Path file,
                    java.nio.file.attribute.BasicFileAttributes attrs) throws IOException {
                Files.deleteIfExists(file);
                return java.nio.file.FileVisitResult.CONTINUE;
            }

            @Override
            public java.nio.file.FileVisitResult postVisitDirectory(Path dir, IOException exc)
                    throws IOException {
                Files.deleteIfExists(dir);
                return java.nio.file.FileVisitResult.CONTINUE;
            }
        });
    }

    private static Connection openConnection() throws Exception {
        return DriverManager.getConnection(MYSQL.getJdbcUrl(), USERNAME, PASSWORD);
    }

    private static final class LauncherResult {
        private final int exitCode;
        private final String output;

        LauncherResult(int exitCode, String output) {
            this.exitCode = exitCode;
            this.output = output;
        }
    }
}
