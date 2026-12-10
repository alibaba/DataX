package com.alibaba.datax.common.testdoubles;

import com.alibaba.datax.common.element.Record;
import com.alibaba.datax.common.plugin.TaskPluginCollector;

import java.util.ArrayList;
import java.util.List;

/**
 * 集成测试统一的脏数据收集器工厂（随 datax-common 的 test-jar 发布）。
 *
 * <p>提供三种语义：</p>
 * <ul>
 *   <li>{@link #noDirty()}：严格模式，出现任何脏数据立即 AssertionError，
 *       避免「数据没写进去但测试仍然通过」的假绿；</li>
 *   <li>{@link #counting()}：宽容模式，只计数与留痕，用于验证
 *       「某条记录脏了、其它记录仍能正常写入」；</li>
 *   <li>{@link #recording()}：记录每条脏数据的 record/异常/消息，供精细断言。</li>
 * </ul>
 */
public final class TestCollectors {

    private TestCollectors() {
    }

    /** 严格收集器：任何一条记录被判为脏数据都立即失败。 */
    public static TaskPluginCollector noDirty() {
        return new TaskPluginCollector() {
            @Override
            public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage) {
                throw new AssertionError("出现脏数据: " + dirtyRecord + " | " + errorMessage, t);
            }

            @Override
            public void collectMessage(String key, String value) {
                // 集成测试不关心自定义消息
            }
        };
    }

    /** 宽容收集器：计数 + 记录最后一条脏数据的错误信息。 */
    public static Counting counting() {
        return new Counting();
    }

    /** 全量留痕收集器：记录每条脏数据，便于逐条断言。 */
    public static Recording recording() {
        return new Recording();
    }

    /**
     * 计数收集器：{@link #getDirtyCount()} 为脏数据条数，
     * {@link #getLastErrorMessage()} 优先取异常 message，无异常时取 errorMessage。
     */
    public static final class Counting extends TaskPluginCollector {

        private int dirtyCount;
        private String lastErrorMessage;

        @Override
        public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage) {
            dirtyCount++;
            lastErrorMessage = t != null && t.getMessage() != null ? t.getMessage() : errorMessage;
        }

        @Override
        public void collectMessage(String key, String value) {
            // 集成测试不关心自定义消息
        }

        public int getDirtyCount() {
            return dirtyCount;
        }

        public String getLastErrorMessage() {
            return lastErrorMessage;
        }
    }

    /** 全量留痕收集器。 */
    public static final class Recording extends TaskPluginCollector {

        private final List<Dirty> dirtyRecords = new ArrayList<Dirty>();

        @Override
        public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage) {
            dirtyRecords.add(new Dirty(dirtyRecord, t, errorMessage));
        }

        @Override
        public void collectMessage(String key, String value) {
            // 集成测试不关心自定义消息
        }

        public List<Dirty> getDirtyRecords() {
            return dirtyRecords;
        }

        /** 所有脏数据的 errorMessage 列表。 */
        public List<String> getDirtyMessages() {
            List<String> messages = new ArrayList<String>(dirtyRecords.size());
            for (Dirty dirty : dirtyRecords) {
                messages.add(dirty.errorMessage);
            }
            return messages;
        }
    }

    /** 一条脏数据的完整留痕。 */
    public static final class Dirty {
        public final Record record;
        public final Throwable throwable;
        public final String errorMessage;

        private Dirty(Record record, Throwable throwable, String errorMessage) {
            this.record = record;
            this.throwable = throwable;
            this.errorMessage = errorMessage;
        }
    }
}