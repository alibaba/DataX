package com.alibaba.datax.plugin.writer.hdfswriter;

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.Method;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 临时目录「生成 → 校验 → 删除」一致性的回归用例（issue #2473）。
 *
 * <p>背景：{@code HdfsWriter.buildTmpFilePath} 曾用 {@code replace('-', '_')} 生成
 * 36 位、含 '_' 的后缀，而 {@code HdfsHelper.isTmpDirName} 只接受 32 位小写 hex，
 * 两侧规则不一致导致真实生成的临时目录 100% 被拒绝删除、不断残留。
 *
 * <p>已有的 {@link TmpDirGuardTest} 用手写的 32 位 hex 校验规则本身，覆盖不到
 * 「真实生成器产出的名字」。这里用 Mockito 隔离 HDFS（{@code isPathexists} /
 * {@code FileSystem}），直接驱动真实的 {@code buildTmpFilePath} 与 {@code deleteDir}，
 * 断言生成侧产物一定能通过防误删校验并被删除；同时确认用户目录、旧版 36 位形态仍被拒绝。
 */
public class TmpDirCleanupTest {

    private static boolean isTmpDirName(String name) throws Exception {
        Method m = HdfsHelper.class.getDeclaredMethod("isTmpDirName", String.class);
        m.setAccessible(true);
        return (Boolean) m.invoke(null, name);
    }

    private static String buildTmpFilePath(HdfsWriter.Job job, String userPath) throws Exception {
        Method m = HdfsWriter.Job.class.getDeclaredMethod("buildTmpFilePath", String.class);
        m.setAccessible(true);
        return (String) m.invoke(job, userPath);
    }

    private static void injectHelper(HdfsWriter.Job job, HdfsHelper helper) throws Exception {
        Field f = HdfsWriter.Job.class.getDeclaredField("hdfsHelper");
        f.setAccessible(true);
        f.set(job, helper);
    }

    /** 构造一个只替换了 FileSystem 的真实 HdfsHelper，deleteDir 走真实逻辑。 */
    private static HdfsHelper helperWithMockFs(FileSystem fs) {
        HdfsHelper helper = new HdfsHelper();
        helper.fileSystem = fs;
        return helper;
    }

    /** 用真实生成器产出的临时目录名，必须能通过真实校验规则。 */
    @Test
    public void generatedTmpDirNamePassesGuard() throws Exception {
        HdfsHelper existence = mock(HdfsHelper.class);
        when(existence.isPathexists(anyString())).thenReturn(false);
        HdfsWriter.Job job = new HdfsWriter.Job();
        injectHelper(job, existence);

        String[] userPaths = {
                "/user/hive/warehouse/ods.db/test_maozl",
                "/user/hive/warehouse/ods.db/test_maozl/",
                "/"
        };
        for (String userPath : userPaths) {
            String tmpFilePath = buildTmpFilePath(job, userPath);
            String name = new Path(tmpFilePath).getName();
            Assert.assertTrue("生成器产物必须通过防误删校验: " + name, isTmpDirName(name));

            String suffix = name.substring(name.lastIndexOf("__") + 2);
            Assert.assertEquals("后缀必须是 32 位: " + name, 32, suffix.length());
            Assert.assertTrue("后缀必须是纯小写 hex（不含 '_'）: " + name,
                    suffix.matches("[0-9a-f]{32}"));
        }
    }

    /** 生成器产物交给真实 deleteDir（mock FileSystem）应当被真正删除。 */
    @Test
    public void generatedTmpDirIsActuallyDeleted() throws Exception {
        HdfsHelper existence = mock(HdfsHelper.class);
        when(existence.isPathexists(anyString())).thenReturn(false);
        HdfsWriter.Job job = new HdfsWriter.Job();
        injectHelper(job, existence);

        String tmpFilePath = buildTmpFilePath(job, "/user/hive/warehouse/ods.db/test_maozl");
        Path tmpDir = new Path(tmpFilePath);

        FileSystem fs = mock(FileSystem.class);
        when(fs.exists(any(Path.class))).thenReturn(true);
        when(fs.delete(any(Path.class), eq(true))).thenReturn(true);
        HdfsHelper helper = helperWithMockFs(fs);

        Assert.assertTrue(helper.deleteDir(tmpDir));
        verify(fs, times(1)).delete(tmpDir, true);
    }

    /** 合法临时目录名：递归删除被调用，返回 true。 */
    @Test
    public void deleteDirRemovesLegalTmpDir() throws Exception {
        FileSystem fs = mock(FileSystem.class);
        when(fs.exists(any(Path.class))).thenReturn(true);
        when(fs.delete(any(Path.class), eq(true))).thenReturn(true);
        HdfsHelper helper = helperWithMockFs(fs);

        Path tmp = new Path("/user/hive/warehouse/ods.db/test__504dcedac54949c5b914cf6483664813");
        Assert.assertTrue(helper.deleteDir(tmp));
        verify(fs, times(1)).delete(tmp, true);
    }

    /** 用户目录名：拒绝删除，且根本不触碰 FileSystem。 */
    @Test
    public void deleteDirRefusesUserDir() throws Exception {
        FileSystem fs = mock(FileSystem.class);
        HdfsHelper helper = helperWithMockFs(fs);

        for (String name : new String[]{"ods.db", "test_maozl", "user"}) {
            Assert.assertFalse("用户目录绝不能被删: " + name,
                    helper.deleteDir(new Path("/user/hive/warehouse/" + name)));
        }
        verify(fs, never()).delete(any(Path.class), Mockito.anyBoolean());
        verify(fs, never()).exists(any(Path.class));
    }

    /**
     * 旧版 replace('-', '_') 生成的 36 位含 '_' 形态仍被拒绝：
     * 校验保持严格，历史残留目录不会被新代码自动删除（需一次性人工清理）。
     */
    @Test
    public void deleteDirRefusesLegacyUnderscoreUuidForm() throws Exception {
        FileSystem fs = mock(FileSystem.class);
        HdfsHelper helper = helperWithMockFs(fs);

        Path legacy = new Path(
                "/user/hive/warehouse/ods.db/test__7700ceba_11e8_4041_9c44_e26e9bca560e");
        Assert.assertFalse(helper.deleteDir(legacy));
        verify(fs, never()).delete(any(Path.class), Mockito.anyBoolean());
    }

    /** null 路径安全返回 false，不触碰 FileSystem。 */
    @Test
    public void deleteDirRefusesNull() throws Exception {
        FileSystem fs = mock(FileSystem.class);
        HdfsHelper helper = helperWithMockFs(fs);

        Assert.assertFalse(helper.deleteDir(null));
        verify(fs, never()).delete(any(Path.class), Mockito.anyBoolean());
    }
}
