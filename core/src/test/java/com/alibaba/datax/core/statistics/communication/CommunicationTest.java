package com.alibaba.datax.core.statistics.communication;

import com.alibaba.datax.dataxservice.face.domain.enums.State;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Communication 是 job/taskGroup/task 之间汇报状态与统计信息的载体，
 * 状态合并优先级和"失败状态不可被覆盖"的规则决定了任务是否会重复执行或丢失失败原因。
 */
public class CommunicationTest {

    @Test
    @DisplayName("新建的 Communication 处于 RUNNING 且带时间戳")
    public void testInitialState() {
        Communication communication = new Communication();
        assertEquals(State.RUNNING, communication.getState());
        assertFalse(communication.isFinished());
        assertTrue(communication.getTimestamp() > 0);
        assertNull(communication.getThrowable());
        assertEquals("", communication.getThrowableMessage());
        assertTrue(communication.getCounter().isEmpty());
    }

    @Test
    @DisplayName("counter 默认值为 0，支持累加与 double 计数")
    public void testCounter() {
        Communication communication = new Communication();
        assertEquals(Long.valueOf(0L), communication.getLongCounter("records"));
        assertEquals(Double.valueOf(0.0d), communication.getDoubleCounter("speed"));

        communication.increaseCounter("records", 3L);
        communication.increaseCounter("records", 4L);
        assertEquals(Long.valueOf(7L), communication.getLongCounter("records"));

        communication.setDoubleCounter("speed", 1.5d);
        assertEquals(Double.valueOf(1.5d), communication.getDoubleCounter("speed"));

        assertThrows(IllegalArgumentException.class, () -> communication.increaseCounter("", 1L));
        assertThrows(IllegalArgumentException.class, () -> communication.setLongCounter(null, 1L));
    }

    @Test
    @DisplayName("FAILED 状态不会被非强制 setState 覆盖，强制覆盖可以生效")
    public void testFailedStateProtection() {
        Communication communication = new Communication();
        communication.setState(State.FAILED);
        communication.setState(State.SUCCEEDED);
        assertEquals(State.FAILED, communication.getState());

        communication.setState(State.SUCCEEDED, true);
        assertEquals(State.SUCCEEDED, communication.getState());
    }

    @Test
    @DisplayName("异常信息只保留第一次出现的 throwable")
    public void testThrowableKeepsFirst() {
        Communication communication = new Communication();
        RuntimeException first = new RuntimeException("first");
        RuntimeException second = new RuntimeException("second");

        communication.setThrowable(first);
        communication.setThrowable(second);
        assertSame(first, communication.getThrowable());

        communication.setThrowable(second, true);
        assertSame(second, communication.getThrowable());
    }

    @Test
    @DisplayName("message 按 key 累加")
    public void testMessage() {
        Communication communication = new Communication();
        communication.addMessage("dirty", "record-1");
        communication.addMessage("dirty", "record-2");

        assertEquals(Arrays.asList("record-1", "record-2"), communication.getMessage("dirty"));
        assertNull(communication.getMessage("not-exists"));
        assertThrows(IllegalArgumentException.class, () -> communication.addMessage(" ", "x"));
    }

    @Test
    @DisplayName("isFinished 只认 KILLED/FAILED/SUCCEEDED")
    public void testIsFinished() {
        Communication communication = new Communication();
        for (State state : State.values()) {
            communication.setState(state, true);
            assertEquals(state.isFinished(), communication.isFinished(), state.name());
        }
    }

    @Test
    @DisplayName("clone 是独立副本")
    public void testClone() {
        Communication origin = new Communication();
        origin.setLongCounter("records", 10L);
        origin.addMessage("m", "v");
        origin.setState(State.FAILED);
        origin.setThrowable(new RuntimeException("boom"));

        Communication copy = origin.clone();
        assertEquals(origin.getLongCounter("records"), copy.getLongCounter("records"));
        assertEquals(origin.getMessage("m"), copy.getMessage("m"));
        assertEquals(State.FAILED, copy.getState());

        copy.increaseCounter("records", 5L);
        copy.addMessage("m", "v2");
        assertEquals(Long.valueOf(10L), origin.getLongCounter("records"));
        assertEquals(1, origin.getMessage("m").size());
    }

    @Test
    @DisplayName("mergeFrom 累加计数、合并状态并按优先级给出结果")
    public void testMergeFrom() {
        Communication target = new Communication();
        target.setLongCounter("records", 1L);
        target.addMessage("m", "a");

        Communication other = new Communication();
        other.setLongCounter("records", 2L);
        other.addMessage("m", "b");
        other.setState(State.SUCCEEDED);
        target.setState(State.RUNNING);

        target.mergeFrom(other);
        assertEquals(Long.valueOf(3L), target.getLongCounter("records"));
        assertEquals(Arrays.asList("a", "b"), target.getMessage("m"));
        assertEquals(State.RUNNING, target.getState());

        other.setState(State.FAILED, true);
        target.mergeFrom(other);
        assertEquals(State.FAILED, target.getState());

        target.mergeFrom(null);
        assertEquals(State.FAILED, target.getState());
    }

    @Test
    @DisplayName("mergeStateFrom：任一失败即失败，否则保留运行态")
    public void testMergeStateFrom() {
        Communication running = new Communication();
        running.setState(State.RUNNING);
        Communication succeeded = new Communication();
        succeeded.setState(State.SUCCEEDED);
        Communication failed = new Communication();
        failed.setState(State.FAILED);

        assertEquals(State.RUNNING, running.mergeStateFrom(succeeded));
        assertEquals(State.FAILED, running.mergeStateFrom(failed));

        Communication succeeded2 = new Communication();
        succeeded2.setState(State.SUCCEEDED);
        Communication succeeded3 = new Communication();
        succeeded3.setState(State.SUCCEEDED);
        assertEquals(State.SUCCEEDED, succeeded2.mergeStateFrom(succeeded3));
    }
}