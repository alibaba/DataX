package com.alibaba.datax.plugin.rdbms.util;

import com.alibaba.datax.common.exception.DataXException;
import com.alibaba.datax.common.util.Configuration;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * connection 级 username/password 的语义测试：二选一、两键配套、无回退、物化幂等。
 *
 * <p>合法形态只有两种：外层一对（connection 内不得再配）；或外层不配、每个 connection 各一对。
 */
public class CredentialUtilTest {

    // ── 配置拼装 ────────────────────────────────────────────────────

    private static Map<String, Object> conn(String jdbcUrl, String username, String password) {
        Map<String, Object> c = new LinkedHashMap<String, Object>();
        c.put("jdbcUrl", Arrays.asList(jdbcUrl));
        c.put("table", Arrays.asList("t1"));
        if (username != null) {
            c.put("username", username);
        }
        if (password != null) {
            c.put("password", password);
        }
        return c;
    }

    private static Configuration config(String rootUsername, String rootPassword,
                                        Map<String, Object>... conns) {
        Map<String, Object> root = new LinkedHashMap<String, Object>();
        if (rootUsername != null) {
            root.put("username", rootUsername);
        }
        if (rootPassword != null) {
            root.put("password", rootPassword);
        }
        root.put("connection", new ArrayList<Map<String, Object>>(Arrays.asList(conns)));
        return Configuration.from(root);
    }

    private static String connUsername(Configuration conf, int i) {
        return conf.getString(String.format("connection[%d].username", i));
    }

    private static String connPassword(Configuration conf, int i) {
        return conf.getString(String.format("connection[%d].password", i));
    }

    private static DataXException expectFail(Configuration conf) {
        try {
            CredentialUtil.validateAndMaterialize(conf);
            fail("应当抛出 DataXException");
            return null;
        } catch (DataXException e) {
            return e;
        }
    }

    // ── 合法形态一：外层一对（存量配置），物化进每个 connection ──────────

    @Test
    public void rootPairMaterializesIntoEveryConnection() {
        Configuration conf = config("root_u", "root_p",
                conn("jdbc:mysql://h1:3306/db1", null, null),
                conn("jdbc:mysql://h2:3306/db2", null, null));
        CredentialUtil.validateAndMaterialize(conf);
        assertEquals("root_u", connUsername(conf, 0));
        assertEquals("root_p", connPassword(conf, 0));
        assertEquals("root_u", connUsername(conf, 1));
        assertEquals("root_p", connPassword(conf, 1));
    }

    @Test
    public void materializeIsIdempotentForRootForm() {
        Configuration conf = config("root_u", "root_p",
                conn("jdbc:mysql://h1:3306/db1", null, null));
        CredentialUtil.validateAndMaterialize(conf);
        String afterFirst = conf.toJSON();
        // 物化回写了 connection[i]，重入不得误判为混用
        CredentialUtil.validateAndMaterialize(conf);
        assertEquals(afterFirst, conf.toJSON());
    }

    // ── 合法形态二：外层不配，每个 connection 各一对 ────────────────────

    @Test
    public void perConnectionPairsAreKept() {
        Configuration conf = config(null, null,
                conn("jdbc:mysql://h1:3306/db1", "u1", "p1"),
                conn("jdbc:mysql://h2:3306/db2", "u2", "p2"));
        CredentialUtil.validateAndMaterialize(conf);
        assertEquals("u1", connUsername(conf, 0));
        assertEquals("p1", connPassword(conf, 0));
        assertEquals("u2", connUsername(conf, 1));
        assertEquals("p2", connPassword(conf, 1));
        // 根节点保持不配
        assertNull(conf.getString("username"));
        assertNull(conf.getString("password"));
    }

    @Test
    public void materializeIsIdempotentForConnectionForm() {
        Configuration conf = config(null, null,
                conn("jdbc:mysql://h1:3306/db1", "u1", "p1"));
        CredentialUtil.validateAndMaterialize(conf);
        String afterFirst = conf.toJSON();
        CredentialUtil.validateAndMaterialize(conf);
        assertEquals(afterFirst, conf.toJSON());
    }

    // ── 非法：混用（外层 + connection 值不同） ──────────────────────────

    @Test
    public void mixedRootAndConnectionIsRejected() {
        Configuration conf = config("root_u", "root_p",
                conn("jdbc:mysql://h1:3306/db1", null, null),
                conn("jdbc:mysql://h2:3306/db2", "u2", "p2"));
        DataXException e = expectFail(conf);
        assertTrue(e.getMessage().contains("connection[1]"));
        assertTrue(e.getMessage().contains("二选一"));
    }

    @Test
    public void rootPlusSameValueInConnectionIsTreatedAsMaterialized() {
        // 与物化结果同形（外层与所有 conn 值一致）：幂等放行，不算混用
        Configuration conf = config("root_u", "root_p",
                conn("jdbc:mysql://h1:3306/db1", "root_u", "root_p"));
        CredentialUtil.validateAndMaterialize(conf);
        assertEquals("root_u", connUsername(conf, 0));
    }

    // ── 非法：配套 ────────────────────────────────────────────────────

    @Test
    public void connectionUsernameOnlyIsRejected() {
        Configuration conf = config(null, null,
                conn("jdbc:mysql://h1:3306/db1", "u1", null));
        DataXException e = expectFail(conf);
        assertTrue(e.getMessage().contains("connection[0]"));
        assertTrue(e.getMessage().contains("成对"));
    }

    @Test
    public void connectionPasswordOnlyIsRejected() {
        Configuration conf = config(null, null,
                conn("jdbc:mysql://h1:3306/db1", null, "p1"));
        DataXException e = expectFail(conf);
        assertTrue(e.getMessage().contains("connection[0]"));
    }

    @Test
    public void rootUsernameOnlyIsRejected() {
        Configuration conf = config("root_u", null,
                conn("jdbc:mysql://h1:3306/db1", null, null));
        DataXException e = expectFail(conf);
        assertTrue(e.getMessage().contains("成对"));
    }

    @Test
    public void partialConnectionCoverageIsRejectedWithoutFallback() {
        // 第一个 connection 配了、第二个没配：不回退（外层本来就没有），报错定位到 [1]
        Configuration conf = config(null, null,
                conn("jdbc:mysql://h1:3306/db1", "u1", "p1"),
                conn("jdbc:mysql://h2:3306/db2", null, null));
        DataXException e = expectFail(conf);
        assertTrue(e.getMessage().contains("connection[1]"));
    }

    // ── 非法：空白与全缺 ──────────────────────────────────────────────

    @Test
    public void blankConnectionCredentialIsRejected() {
        Configuration conf = config(null, null,
                conn("jdbc:mysql://h1:3306/db1", "u1", " "));
        DataXException e = expectFail(conf);
        assertTrue(e.getMessage().contains("connection[0]"));
        assertTrue(e.getMessage().contains("留白"));
    }

    @Test
    public void blankRootCredentialIsRejected() {
        Configuration conf = config("", "root_p",
                conn("jdbc:mysql://h1:3306/db1", null, null));
        expectFail(conf);
    }

    @Test
    public void missingEverywhereIsRejected() {
        Configuration conf = config(null, null,
                conn("jdbc:mysql://h1:3306/db1", null, null));
        DataXException e = expectFail(conf);
        assertTrue(e.getMessage().contains("connection[0]"));
    }

    @Test
    public void errorMessageNeverLeaksPassword() {
        // 非法形态：只配 password（缺 username），报错不得把密码值带出去
        Configuration conf = config(null, null,
                conn("jdbc:mysql://h1:3306/db1", null, "s3cret-pwd"));
        DataXException e = expectFail(conf);
        assertFalse(e.getMessage().contains("s3cret-pwd"));
    }

    // ── validate（不物化）与 promote ─────────────────────────────────

    @Test
    public void validateDoesNotMutate() {
        Configuration conf = config("root_u", "root_p",
                conn("jdbc:mysql://h1:3306/db1", null, null));
        String before = conf.toJSON();
        CredentialUtil.validate(conf);
        assertEquals(before, conf.toJSON());
    }

    @Test
    public void validateStillRejectsIllegalForms() {
        expectFail(config(null, null, conn("jdbc:mysql://h1:3306/db1", "u1", null)));
    }

    @Test
    public void validatePassesWhenNothingConfiguredForAnonymousPlugins() {
        // sqlite/duckdb：两处都没配 → validate 放行，由插件补占位（实测回归 2026-12-12）
        Configuration conf = config(null, null,
                conn("jdbc:sqlite:/tmp/x.db", null, null));
        CredentialUtil.validate(conf);
        assertNull(conf.getString("username"));
    }

    @Test
    public void validateRejectsConnOnlyUsernameEvenWithoutRoot() {
        Configuration conf = config(null, null,
                conn("jdbc:sqlite:/tmp/x.db", "x", null));
        try {
            CredentialUtil.validate(conf);
            fail("应当抛出 DataXException");
        } catch (DataXException e) {
            assertTrue(e.getMessage().contains("成对"));
        }
    }

    @Test
    public void promoteCopiesMaterializedCredentialsToSliceRoot() {
        Configuration conf = config(null, null,
                conn("jdbc:mysql://h1:3306/db1", "u1", "p1"));
        CredentialUtil.validateAndMaterialize(conf);
        Configuration connConf = Configuration.from(
                conf.getList("connection", Object.class).get(0).toString());
        Configuration slice = conf.clone();
        CredentialUtil.promote(slice, connConf);
        assertEquals("u1", slice.getString("username"));
        assertEquals("p1", slice.getString("password"));
    }

    @Test
    public void promoteSkipsAbsentKeys() {
        Configuration slice = Configuration.from("{}");
        CredentialUtil.promote(slice, Configuration.from("{\"jdbcUrl\":\"jdbc:mysql://h/db\"}"));
        assertNull(slice.getString("username"));
        assertNull(slice.getString("password"));
    }
}