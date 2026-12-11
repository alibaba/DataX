package com.alibaba.datax.core.transport.transformer;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.element.StringColumn;
import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.transport.record.DefaultRecord;
import com.alibaba.datax.core.util.TransformerUtil;
import com.alibaba.datax.core.util.container.CoreConstant;
import com.alibaba.datax.transformer.ComplexTransformer;
import com.alibaba.datax.transformer.Transformer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaCompiler;
import javax.tools.JavaFileObject;
import javax.tools.SimpleJavaFileObject;
import javax.tools.StandardJavaFileManager;
import javax.tools.ToolProvider;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 回归 #1964：splitPk 切出多个 task 时，每个 task 初始化都会调用
 * TransformerUtil.buildTransformerInfo -> TransformerRegistry.loadTransformerFromLocalStorage，
 * 自定义 transformer 被重复反射实例化，第二次注册抛 TRANSFORMER_DUPLICATE_ERROR 后被 catch 吞掉，
 * 只留下误导性的 "skip transformer" ERROR 日志。
 *
 * 这里用真实编译出的插件 jar 走完整加载链路，验证：
 * 1. 连续/并发多次 buildTransformerInfo 只实例化一次，且复用同一个 TransformerInfo；
 * 2. 已注册（含手工注册）的名字直接跳过，不再触碰插件类；
 * 3. 真实的加载失败（类不存在、构造函数抛异常）仍然以 ERROR 日志 + TRANSFORMER_NOTFOUND_ERROR 暴露，
 *    且失败不会被幂等逻辑缓存，修复后重试仍能加载。
 */
public class TransformerRegistryIdempotencyTest {

    private static final String NAME_PREFIX = "idem_";

    @TempDir
    File tempDir;

    private String originalStorageHome;
    private ListAppender<ILoggingEvent> logAppender;
    private Logger registryLogger;

    /**
     * 插件 jar 里的类继承这两个基类。JarLoader 是 parent-first 委派，
     * 基类始终由测试类路径加载，因此静态计数器能跨多次 JarLoader 实例统计真实实例化次数。
     */
    public static class CountingTransformerBase extends Transformer {
        public static final AtomicInteger INSTANTIATIONS = new AtomicInteger();

        public CountingTransformerBase() {
            INSTANTIATIONS.incrementAndGet();
        }

        @Override
        public Record evaluate(Record record, Object... paras) {
            return record;
        }
    }

    public static class CountingComplexTransformerBase extends ComplexTransformer {
        public static final AtomicInteger INSTANTIATIONS = new AtomicInteger();

        public CountingComplexTransformerBase() {
            INSTANTIATIONS.incrementAndGet();
        }

        @Override
        public Record evaluate(Record record, Map<String, Object> tContext, Object... paras) {
            return record;
        }
    }

    @BeforeEach
    public void setUp() {
        originalStorageHome = CoreConstant.DATAX_STORAGE_TRANSFORMER_HOME;
        CoreConstant.DATAX_STORAGE_TRANSFORMER_HOME = new File(tempDir, "transformer").getAbsolutePath();

        CountingTransformerBase.INSTANTIATIONS.set(0);
        CountingComplexTransformerBase.INSTANTIATIONS.set(0);

        registryLogger = (Logger) LoggerFactory.getLogger(TransformerRegistry.class);
        logAppender = new ListAppender<ILoggingEvent>();
        logAppender.start();
        registryLogger.addAppender(logAppender);
    }

    @AfterEach
    public void tearDown() throws Exception {
        registryLogger.detachAppender(logAppender);
        CoreConstant.DATAX_STORAGE_TRANSFORMER_HOME = originalStorageHome;
        registeredTransformerMap().keySet().removeIf(name -> name.startsWith(NAME_PREFIX));
    }

    @Test
    @DisplayName("连续两次 buildTransformerInfo：自定义 transformer 只实例化一次并复用同一 TransformerInfo")
    public void testRepeatedBuildTransformerInfoLoadsCustomTransformerOnce() throws Exception {
        String name = NAME_PREFIX + "seq";
        installJarTransformer(name, "JarSeqTransformer",
                "public class JarSeqTransformer extends " + CountingTransformerBase.class.getName().replace('$', '.') + " {}");

        Configuration taskConfig = taskConfig(name);

        List<TransformerExecution> first = TransformerUtil.buildTransformerInfo(taskConfig);
        List<TransformerExecution> second = TransformerUtil.buildTransformerInfo(taskConfig);

        assertNotNull(first);
        assertNotNull(second);
        assertEquals(1, first.size());
        assertEquals(1, second.size());
        assertEquals(1, CountingTransformerBase.INSTANTIATIONS.get(),
                "第二个 task 不应再次实例化插件类");
        assertSame(first.get(0).getTransformer(), second.get(0).getTransformer(),
                "两次构建应复用同一个已注册实例");
        assertFalse(TransformerRegistry.getTransformer(name).isNative());
        assertNotNull(TransformerRegistry.getTransformer(name).getClassLoader());

        // 复用实例仍可正常执行
        Record record = new DefaultRecord();
        record.addColumn(new StringColumn("hello"));
        TransformerExecution execution = second.get(0);
        Record out = execution.getTransformer().evaluate(record, execution.gettContext(), execution.getFinalParas());
        assertSame(record, out);

        assertNoErrorLog();
    }

    @Test
    @DisplayName("连续两次 buildTransformerInfo：ComplexTransformer 分支同样只实例化一次")
    public void testRepeatedBuildTransformerInfoLoadsComplexTransformerOnce() throws Exception {
        String name = NAME_PREFIX + "complex";
        installJarTransformer(name, "JarComplexTransformer",
                "public class JarComplexTransformer extends " + CountingComplexTransformerBase.class.getName().replace('$', '.') + " {}");

        Configuration taskConfig = taskConfig(name);

        List<TransformerExecution> first = TransformerUtil.buildTransformerInfo(taskConfig);
        List<TransformerExecution> second = TransformerUtil.buildTransformerInfo(taskConfig);

        assertNotNull(first);
        assertNotNull(second);
        assertEquals(1, CountingComplexTransformerBase.INSTANTIATIONS.get());
        assertSame(first.get(0).getTransformer(), second.get(0).getTransformer());
        assertTrue(TransformerRegistry.getTransformer(name).getTransformer() instanceof CountingComplexTransformerBase,
                "ComplexTransformer 不应被 ComplexTransformerProxy 代理");
        assertNoErrorLog();
    }

    @Test
    @DisplayName("已注册的名字直接跳过：不再实例化插件类，保留原注册实例")
    public void testLoadTransformerSkipsAlreadyRegistered() throws Exception {
        String name = NAME_PREFIX + "mock";
        Transformer registered = mock(Transformer.class);
        when(registered.getTransformerName()).thenReturn(name);
        TransformerRegistry.registTransformer(registered, null, false);
        TransformerInfo before = TransformerRegistry.getTransformer(name);
        assertNotNull(before);

        // 本地目录里放一个同名但不同实现的插件 jar，若未跳过则计数器会 +1
        installJarTransformer(name, "JarMockShadowTransformer",
                "public class JarMockShadowTransformer extends " + CountingTransformerBase.class.getName().replace('$', '.') + " {}");

        TransformerRegistry.loadTransformerFromLocalStorage(Collections.singletonList(name));

        assertSame(before, TransformerRegistry.getTransformer(name), "应保留原注册信息");
        assertSame(registered, ((ComplexTransformerProxy) before.getTransformer()).getRealTransformer());
        assertEquals(0, CountingTransformerBase.INSTANTIATIONS.get(), "已注册的名字不应再触碰插件类");
        assertNoErrorLog();
    }

    @Test
    @DisplayName("多 taskGroup 并发 buildTransformerInfo：只实例化一次，无重复注册错误")
    public void testConcurrentBuildTransformerInfoLoadsOnce() throws Exception {
        String name = NAME_PREFIX + "concurrent";
        installJarTransformer(name, "JarConcurrentTransformer",
                "public class JarConcurrentTransformer extends " + CountingTransformerBase.class.getName().replace('$', '.') + " {}");

        int threads = 8;
        Configuration taskConfig = taskConfig(name);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<List<TransformerExecution>>> futures = new ArrayList<Future<List<TransformerExecution>>>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    return TransformerUtil.buildTransformerInfo(taskConfig);
                }));
            }
            start.countDown();

            TransformerInfo shared = null;
            for (Future<List<TransformerExecution>> future : futures) {
                List<TransformerExecution> executions = future.get(30, TimeUnit.SECONDS);
                assertNotNull(executions);
                assertEquals(1, executions.size());
                TransformerInfo info = TransformerRegistry.getTransformer(name);
                assertNotNull(info);
                if (shared == null) {
                    shared = info;
                }
                assertSame(shared, info);
                assertSame(shared.getTransformer(), executions.get(0).getTransformer());
            }
            assertEquals(1, CountingTransformerBase.INSTANTIATIONS.get(),
                    "并发加载只允许一次实例化");
            assertNoErrorLog();
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    @DisplayName("类不存在：真实加载错误不被吞掉，报 NOTFOUND 且修复配置后可重试")
    public void testRealLoadErrorSurfacesAndRetryWorks() throws Exception {
        String name = NAME_PREFIX + "badclass";
        File dir = transformerDir(name);
        // 先放一个可用的 jar，但 transformer.json 指向不存在的类
        writeJar(dir, "JarRetryTransformer",
                "public class JarRetryTransformer extends " + CountingTransformerBase.class.getName().replace('$', '.') + " {}");
        writeTransformerJson(dir, name, "no.such.TransformerClass");

        DataXException e = assertThrows(DataXException.class,
                () -> TransformerUtil.buildTransformerInfo(taskConfig(name)));
        assertEquals(TransformerErrorCode.TRANSFORMER_NOTFOUND_ERROR, e.getErrorCode());
        assertFalse(TransformerRegistry.getAllSuportTransformer().contains(name),
                "加载失败不应留下注册记录");
        assertTrue(hasErrorLogContaining("skip transformer(" + name + ")"),
                "真实加载错误必须留下 ERROR 日志");

        // 修正配置后重试：失败没有被幂等逻辑缓存，仍能正常加载
        writeTransformerJson(dir, name, "JarRetryTransformer");
        List<TransformerExecution> executions = TransformerUtil.buildTransformerInfo(taskConfig(name));
        assertNotNull(executions);
        assertEquals(1, executions.size());
        assertEquals(1, CountingTransformerBase.INSTANTIATIONS.get());
    }

    @Test
    @DisplayName("构造函数抛异常：真实加载错误不被吞掉，报 NOTFOUND")
    public void testConstructorFailureIsNotSwallowed() throws Exception {
        String name = NAME_PREFIX + "badctor";
        installJarTransformer(name, "JarBrokenTransformer",
                "public class JarBrokenTransformer extends " + CountingTransformerBase.class.getName().replace('$', '.') + " {"
                        + " public JarBrokenTransformer() { throw new IllegalStateException(\"boom\"); } }");

        DataXException e = assertThrows(DataXException.class,
                () -> TransformerUtil.buildTransformerInfo(taskConfig(name)));
        assertEquals(TransformerErrorCode.TRANSFORMER_NOTFOUND_ERROR, e.getErrorCode());
        assertFalse(TransformerRegistry.getAllSuportTransformer().contains(name));
        assertTrue(hasErrorLogContaining("skip transformer(" + name + ")"));
        // 基类构造函数已执行过（计数 +1），但注册没有发生
        assertEquals(1, CountingTransformerBase.INSTANTIATIONS.get());
    }

    // ------------------------------------------------------------------
    //  helpers
    // ------------------------------------------------------------------

    private static Configuration taskConfig(String name) {
        return Configuration.from("{\"transformer\": [{\"name\": \"" + name
                + "\", \"parameter\": {\"columnIndex\": 0, \"paras\": [\"p1\"]}}]}");
    }

    private File transformerDir(String name) throws IOException {
        File dir = new File(CoreConstant.DATAX_STORAGE_TRANSFORMER_HOME, name);
        if (!dir.isDirectory() && !dir.mkdirs()) {
            throw new IOException("cannot create " + dir);
        }
        return dir;
    }

    private void installJarTransformer(String name, String className, String source) throws Exception {
        File dir = transformerDir(name);
        writeJar(dir, className, source);
        writeTransformerJson(dir, name, className);
    }

    private static void writeTransformerJson(File dir, String name, String className) throws IOException {
        Files.write(new File(dir, "transformer.json").toPath(),
                ("{\"name\": \"" + name + "\", \"class\": \"" + className + "\"}").getBytes("UTF-8"));
    }

    /**
     * 用 JDK 自带 JavaCompiler 现场编译插件类并打成 jar，走与真实插件一致的 JarLoader 加载链路。
     */
    private static void writeJar(File dir, String className, String source) throws Exception {
        JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
        assertNotNull(compiler, "需要 JDK（含 JavaCompiler）运行本测试");

        File classesDir = Files.createTempDirectory("transformer-classes").toFile();
        try {
            DiagnosticCollector<JavaFileObject> diagnostics = new DiagnosticCollector<JavaFileObject>();
            try (StandardJavaFileManager fileManager = compiler.getStandardFileManager(diagnostics, null, null)) {
                JavaFileObject compilationUnit = new SimpleJavaFileObject(
                        URI.create("string:///" + className + ".java"), JavaFileObject.Kind.SOURCE) {
                    @Override
                    public CharSequence getCharContent(boolean ignoreEncodingErrors) {
                        return source;
                    }
                };
                List<String> options = Arrays.asList(
                        "-classpath", compileClasspath(),
                        "-d", classesDir.getAbsolutePath());
                Boolean ok = compiler.getTask(null, fileManager, diagnostics, options, null,
                        Collections.singletonList(compilationUnit)).call();
                if (!Boolean.TRUE.equals(ok)) {
                    StringBuilder sb = new StringBuilder("compile failed: ");
                    for (Diagnostic<? extends JavaFileObject> d : diagnostics.getDiagnostics()) {
                        sb.append(d.getMessage(null)).append(';');
                    }
                    throw new IllegalStateException(sb.toString());
                }
            }

            File jarFile = new File(dir, className + ".jar");
            try (JarOutputStream jos = new JarOutputStream(new FileOutputStream(jarFile));
                 Stream<Path> walk = Files.walk(classesDir.toPath())) {
                List<Path> classFiles = walk.filter(p -> p.toString().endsWith(".class"))
                        .collect(Collectors.toList());
                for (Path classFile : classFiles) {
                    String entryName = classesDir.toPath().relativize(classFile).toString()
                            .replace(File.separatorChar, '/');
                    jos.putNextEntry(new JarEntry(entryName));
                    Files.copy(classFile, jos);
                    jos.closeEntry();
                }
            }
        } finally {
            deleteRecursively(classesDir);
        }
    }

    /**
     * 编译插件类所需的 classpath：transformer/common 的类位置 + 本测试类（计数基类）位置。
     * 用 ProtectionDomain 取真实 code source，兼容 surefire 的类加载器布局。
     */
    private static String compileClasspath() throws Exception {
        Class<?>[] needed = {
                Transformer.class, ComplexTransformer.class, Record.class,
                TransformerRegistryIdempotencyTest.class
        };
        List<String> entries = new ArrayList<String>();
        for (Class<?> clazz : needed) {
            File location = new File(clazz.getProtectionDomain().getCodeSource().getLocation().toURI());
            entries.add(location.getAbsolutePath());
        }
        return String.join(File.pathSeparator, entries);
    }

    private static void deleteRecursively(File file) throws IOException {
        if (file.isDirectory()) {
            File[] children = file.listFiles();
            if (children != null) {
                for (File child : children) {
                    deleteRecursively(child);
                }
            }
        }
        if (!file.delete() && file.exists()) {
            throw new IOException("cannot delete " + file);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, TransformerInfo> registeredTransformerMap() throws Exception {
        Field field = TransformerRegistry.class.getDeclaredField("registedTransformer");
        field.setAccessible(true);
        return (Map<String, TransformerInfo>) field.get(null);
    }

    private boolean hasErrorLogContaining(String fragment) {
        for (ILoggingEvent event : logAppender.list) {
            if (event.getLevel() == Level.ERROR && event.getFormattedMessage().contains(fragment)) {
                return true;
            }
        }
        return false;
    }

    private void assertNoErrorLog() {
        List<String> errors = new ArrayList<String>();
        for (ILoggingEvent event : logAppender.list) {
            if (event.getLevel() == Level.ERROR) {
                errors.add(event.getFormattedMessage());
            }
        }
        assertTrue(errors.isEmpty(), "不应出现 ERROR 日志: " + errors);
    }
}
