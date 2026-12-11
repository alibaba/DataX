package com.alibaba.datax.core.statistics.communication;

import com.alibaba.datax.dataxservice.face.domain.enums.State;
import org.junit.Assert;
import org.junit.Test;

/**
 * 同一个 JVM 内跑多个 job 时，统计必须按 runScope 隔离。
 * 对应 issue #2095 / #2114 / #2033 / #2124。
 */
public class LocalTGCommunicationManagerTest {

    private Communication communicationOf(long records) {
        Communication c = new Communication();
        c.setState(State.SUCCEEDED);
        c.setLongCounter(CommunicationTool.READ_SUCCEED_RECORDS, records);
        return c;
    }

    /**
     * 两个 job 都用 taskGroupId=0（真实场景：jobId 缺省全是 0，taskGroupId 也从 0 起），
     * 各自的统计不能互相覆盖。
     */
    @Test
    public void testConcurrentJobsDoNotOverwriteEachOther() {
        String jobA = "scope-A";
        String jobB = "scope-B";
        try {
            LocalTGCommunicationManager.registerTaskGroupCommunication(jobA, 0, new Communication());
            LocalTGCommunicationManager.registerTaskGroupCommunication(jobB, 0, new Communication());

            LocalTGCommunicationManager.updateTaskGroupCommunication(jobA, 0, communicationOf(5000000L));
            LocalTGCommunicationManager.updateTaskGroupCommunication(jobB, 0, communicationOf(100000L));

            Assert.assertEquals(5000000L, LocalTGCommunicationManager.getJobCommunication(jobA)
                    .getLongCounter(CommunicationTool.READ_SUCCEED_RECORDS).longValue());
            Assert.assertEquals(100000L, LocalTGCommunicationManager.getJobCommunication(jobB)
                    .getLongCounter(CommunicationTool.READ_SUCCEED_RECORDS).longValue());
        } finally {
            LocalTGCommunicationManager.clear(jobA);
            LocalTGCommunicationManager.clear(jobB);
        }
    }

    /**
     * 一个 job 有多个 taskGroup 时，仍然要合并成 job 级统计。
     */
    @Test
    public void testTaskGroupsOfSameJobAreMerged() {
        String scope = "scope-merge";
        try {
            LocalTGCommunicationManager.registerTaskGroupCommunication(scope, 0, new Communication());
            LocalTGCommunicationManager.registerTaskGroupCommunication(scope, 1, new Communication());
            LocalTGCommunicationManager.updateTaskGroupCommunication(scope, 0, communicationOf(30L));
            LocalTGCommunicationManager.updateTaskGroupCommunication(scope, 1, communicationOf(70L));

            Assert.assertEquals(100L, LocalTGCommunicationManager.getJobCommunication(scope)
                    .getLongCounter(CommunicationTool.READ_SUCCEED_RECORDS).longValue());
            Assert.assertEquals(2, LocalTGCommunicationManager.getTaskGroupIdSet(scope).size());
        } finally {
            LocalTGCommunicationManager.clear(scope);
        }
    }

    /**
     * 串行跑两个 job：前一个结束后必须清理，否则后一个会把残留累加进来。
     * 这是 #2033「第二个必须重启项目才成功」的场景。
     */
    @Test
    public void testClearReleasesOnlyItsOwnJob() {
        String first = "scope-first";
        String second = "scope-second";
        try {
            LocalTGCommunicationManager.registerTaskGroupCommunication(first, 0, new Communication());
            LocalTGCommunicationManager.updateTaskGroupCommunication(first, 0, communicationOf(999L));
            LocalTGCommunicationManager.clear(first);

            LocalTGCommunicationManager.registerTaskGroupCommunication(second, 0, new Communication());
            LocalTGCommunicationManager.updateTaskGroupCommunication(second, 0, communicationOf(1L));

            Assert.assertEquals(1L, LocalTGCommunicationManager.getJobCommunication(second)
                    .getLongCounter(CommunicationTool.READ_SUCCEED_RECORDS).longValue());
            Assert.assertTrue(LocalTGCommunicationManager.getTaskGroupIdSet(first).isEmpty());
        } finally {
            LocalTGCommunicationManager.clear(first);
            LocalTGCommunicationManager.clear(second);
        }
    }

    /**
     * 未注册的 taskGroupId 不允许更新，保持原有校验行为。
     */
    @Test(expected = IllegalArgumentException.class)
    public void testUpdateUnregisteredTaskGroupStillFails() {
        String scope = "scope-unregistered";
        try {
            LocalTGCommunicationManager.updateTaskGroupCommunication(scope, 7, communicationOf(1L));
        } finally {
            LocalTGCommunicationManager.clear(scope);
        }
    }
}