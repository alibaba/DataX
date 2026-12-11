package com.alibaba.datax.plugin.writer.hdfswriter;

import org.apache.hadoop.fs.Path;
import org.junit.Assert;
import org.junit.Test;

/**
 * 临时目录判定规则的回归用例。
 *
 * <p>背景（issue #458）：HdfsHelper#deleteDir 是**递归删除**，调用方传入的是
 * {@code new Path(fileName).getParent()}。Hadoop 的 {@link Path} 只把 '/'
 * 当目录分隔符，一旦 fileName 里混入 '\'（Windows 上由本地路径拼接时会发生），
 * getParent() 会跳过真正的临时目录一层，直接落到用户目录上，随后被整棵删除。
 *
 * <p>因为 {@code isTmpDirName} 是私有的，这里通过反射断言规则本身：只有形如
 * {@code <用户path>__<32位小写hex>} 的目录名才允许删除。
 */
public class TmpDirGuardTest {

    private static boolean isTmpDirName(String name) throws Exception {
        java.lang.reflect.Method m = HdfsHelper.class
                .getDeclaredMethod("isTmpDirName", String.class);
        m.setAccessible(true);
        return (Boolean) m.invoke(null, name);
    }

    /** buildTmpFilePath 生成的真实形态：uuid 去掉 '-' 后是 32 位小写 hex。 */
    @Test
    public void acceptsRealTmpDirName() throws Exception {
        String uuid = "504dcedac54949c5b914cf6483664813";
        Assert.assertTrue(isTmpDirName("test_maozl__" + uuid));
        Assert.assertTrue(isTmpDirName("test__" + uuid));
    }

    /**
     * issue #458 的核心：用户目标目录绝不是临时目录，必须拒绝删除。
     * 这三个名字正是 getParent() 越级后会返回的东西。
     */
    @Test
    public void rejectsUserDirNames() throws Exception {
        Assert.assertFalse(isTmpDirName("ods.db"));
        Assert.assertFalse(isTmpDirName("test_maozl"));
        Assert.assertFalse(isTmpDirName("user"));
        Assert.assertFalse(isTmpDirName(""));
        Assert.assertFalse(isTmpDirName(null));
    }

    /** 名字里含 "__" 但没有 uuid 后缀的目录仍然要拒绝。 */
    @Test
    public void rejectsPartialMatches() throws Exception {
        Assert.assertFalse(isTmpDirName("foo__bar"));
        // 31 位 / 33 位都不算
        Assert.assertFalse(isTmpDirName("foo__504dcedac54949c5b914cf648366481"));
        Assert.assertFalse(isTmpDirName("foo__504dcedac54949c5b914cf64836648131"));
        // 含非 hex 字符
        Assert.assertFalse(isTmpDirName("foo__504dcedac54949c5b914cf64836648zz"));
        // 大写 hex 不符合 uuid 生成结果
        Assert.assertFalse(isTmpDirName("foo__504DCEDAC54949C5B914CF6483664813"));
    }

    /**
     * 直接复现 issue #458 的路径形态，确认 getParent() 确实会越级一层。
     * 这条用例断言的是**上游行为**（Hadoop Path 的语义），
     * 说明为什么必须在上层加名字校验，而不是只依赖 getParent()。
     */
    @Test
    public void hadoopPathGetParentSkipsLevelWithBackslash() {
        String withBackslash = "hdfs://ns/user/hive/warehouse/ods.db"
                + "/test_maozl__504dcedac54949c5b914cf6483664813"
                + "\\file__b1d2c12d4bf2494c8e1e6f4be4fd8b37";
        String normalized = withBackslash.replace('\\', '/');

        Path buggy = new Path(withBackslash).getParent();
        Path fixed = new Path(normalized).getParent();

        // 含 '\' 时越级到用户库目录
        Assert.assertEquals("hdfs://ns/user/hive/warehouse/ods.db", buggy.toString());
        // 规范化后停在真正的临时目录
        Assert.assertEquals(
                "hdfs://ns/user/hive/warehouse/ods.db"
                        + "/test_maozl__504dcedac54949c5b914cf6483664813",
                fixed.toString());

        // 关键：越级得到的目录名不匹配临时目录规则，deleteDir 会拒绝删除
        try {
            Assert.assertFalse(isTmpDirName(buggy.getName()));
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }
}