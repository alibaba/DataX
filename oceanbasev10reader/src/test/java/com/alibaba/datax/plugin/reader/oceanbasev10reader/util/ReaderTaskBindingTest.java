package com.alibaba.datax.plugin.reader.oceanbasev10reader.util;

import com.alibaba.datax.common.element.Column;
import com.alibaba.datax.common.element.LongColumn;
import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.RecordSender;
import com.alibaba.datax.common.plugin.TaskPluginCollector;
import com.alibaba.datax.plugin.reader.oceanbasev10reader.ext.ReaderTask;
import org.junit.Test;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.*;

public class ReaderTaskBindingTest {
    @Test
    public void rebindsRangeBeforeCompositeCheckpointAfterReadFailure() throws Exception {
        JdbcCapture jdbc = new JdbcCapture();
        ReaderTask task = reusableTask();
        TaskContext context = context();
        List<String> bounds = new ArrayList<String>(Arrays.asList("tail\\", "{E\u0001\u0015"));
        context.setSplitPkParameters(bounds);
        bounds.clear(); // Context owns a stable copy for every query and reconnect.
        context.setQuerySql(ObReaderUtils.buildFirstQuerySql(context));
        context.setConn(jdbc.connection());
        read(task, context);
        assertEquals(Arrays.<Object>asList("tail\\", "{E\u0001\u0015"), jdbc.lastValues());
        assertTrue(jdbc.sql.get(0).contains("rownum <= 10000"));

        context.setSavePoint(checkpoint(101, 7));
        context.setQuerySql(ObReaderUtils.buildAppendQuerySql(null, context));
        read(task, context);
        List<Object> expected = Arrays.<Object>asList("tail\\", "{E\u0001\u0015", 101L, 101L, 7L);
        assertEquals(expected, jdbc.lastValues());

        jdbc.failNextQuery = true;
        try {
            read(task, context);
            fail("Expected a failed query");
        } catch (InvocationTargetException expectedFailure) {
            assertNull(context.getConn());
        }
        context.setConn(jdbc.connection());
        read(task, context);
        assertEquals(expected, jdbc.lastValues());
        assertTrue(jdbc.sql.get(3).contains("(? <= loan_acct_no AND loan_acct_no < ?)"));
    }

    @Test
    public void checkpointWithoutRangeStillStartsAtOne() throws Exception {
        JdbcCapture jdbc = new JdbcCapture();
        TaskContext context = context();
        context.setQuerySql("select id,part_id from fixture where id > ? OR (id = ? AND part_id > ?)");
        context.setSavePoint(checkpoint(101, 7));
        context.setConn(jdbc.connection());
        read(reusableTask(), context);
        assertEquals(Arrays.<Object>asList(101L, 101L, 7L), jdbc.lastValues());
    }

    private static TaskContext context() {
        TaskContext context = new TaskContext("fixture", Arrays.asList("id", "part_id"),
                "enabled = 1 AND (? <= loan_acct_no AND loan_acct_no < ?)", 10);
        context.setCompatibleMode("oracle");
        context.setReadBatchSize(10000);
        context.setPkColumns(new String[]{"id", "part_id"});
        context.setPkIndexs(new int[]{0, 1});
        return context;
    }

    private static Record checkpoint(long first, long second) {
        final List<Column> values = Arrays.<Column>asList(new LongColumn(first), new LongColumn(second));
        return (Record) Proxy.newProxyInstance(Record.class.getClassLoader(), new Class<?>[]{Record.class},
                (proxy, method, args) -> "getColumn".equals(method.getName()) ? values.get((Integer) args[0]) : null);
    }

    private static ReaderTask reusableTask() throws Exception {
        ReaderTask task = new ReaderTask(0, 0);
        Field reuse = ReaderTask.class.getDeclaredField("reuseConn");
        reuse.setAccessible(true);
        reuse.set(task, true);
        return task;
    }

    private static void read(ReaderTask task, TaskContext context) throws Exception {
        Method read = ReaderTask.class.getDeclaredMethod("doRead", RecordSender.class,
                TaskPluginCollector.class, TaskContext.class);
        read.setAccessible(true);
        read.invoke(task, null, null, context);
    }

    private static Object defaultValue(Class<?> type) {
        if (type == boolean.class) return false;
        if (type == int.class) return 0;
        return null;
    }

    private static class JdbcCapture {
        private final List<String> sql = new ArrayList<String>();
        private final List<Map<Integer, Object>> bindings = new ArrayList<Map<Integer, Object>>();
        private boolean failNextQuery;

        private List<Object> lastValues() {
            return new ArrayList<Object>(bindings.get(bindings.size() - 1).values());
        }

        private Connection connection() {
            return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        if ("createStatement".equals(method.getName())) {
                            return Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Statement.class},
                                    (stmt, operation, values) -> "executeQuery".equals(operation.getName())
                                            ? resultSet(true) : defaultValue(operation.getReturnType()));
                        }
                        if ("prepareStatement".equals(method.getName())) {
                            sql.add((String) args[0]);
                            final Map<Integer, Object> values = new LinkedHashMap<Integer, Object>();
                            bindings.add(values);
                            return Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{PreparedStatement.class},
                                    (stmt, operation, params) -> {
                                        if (operation.getName().startsWith("set") && params.length == 2) {
                                            values.put((Integer) params[0], params[1]);
                                        }
                                        if ("executeQuery".equals(operation.getName())) {
                                            if (failNextQuery) {
                                                failNextQuery = false;
                                                throw new SQLException("Simulated interrupted read");
                                            }
                                            return resultSet(false);
                                        }
                                        return defaultValue(operation.getReturnType());
                                    });
                        }
                        return defaultValue(method.getReturnType());
                    });
        }

        private ResultSet resultSet(final boolean alive) {
            return (ResultSet) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{ResultSet.class},
                    (proxy, method, args) -> {
                        if ("next".equals(method.getName())) return alive;
                        if ("getMetaData".equals(method.getName())) {
                            return Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{ResultSetMetaData.class},
                                    (metadata, property, index) -> defaultValue(property.getReturnType()));
                        }
                        return defaultValue(method.getReturnType());
                    });
        }
    }
}
