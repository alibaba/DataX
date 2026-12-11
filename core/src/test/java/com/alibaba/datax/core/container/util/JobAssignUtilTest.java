package com.alibaba.datax.core.container.util;

import com.alibaba.datax.common.util.Configuration;
import com.alibaba.datax.core.util.container.CoreConstant;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JobAssignUtil 负责把切分后的 task 公平地分配到 taskGroup（同时兼顾资源负载标识），
 * 是 JobContainer 调度前的最后一步，任务丢/重复都会直接导致数据丢失。
 */
public class JobAssignUtilTest {

    /**
     * 构造 n 个 task 的 job 配置；taskId 必须与 content 下标一致（框架约定 content.get(taskId)）。
     */
    private static Configuration jobConfig(int taskCount, String... resourceMarks) {
        StringBuilder content = new StringBuilder();
        for (int i = 0; i < taskCount; i++) {
            String mark = resourceMarks.length == 0 ? "" : resourceMarks[i % resourceMarks.length];
            content.append(i == 0 ? "" : ",").append("{\"taskId\": ").append(i)
                    .append(", \"reader\": {\"name\": \"streamreader\", \"parameter\": {");
            if (!mark.isEmpty()) {
                content.append("\"loadBalanceResourceMark\": \"").append(mark).append("\"");
            }
            content.append("}}, \"writer\": {\"name\": \"streamwriter\", \"parameter\": {}}}");
        }
        return Configuration.from("{\"job\": {\"content\": [" + content + "]}, " +
                "\"core\": {\"container\": {\"job\": {\"id\": 1}}}}");
    }

    private static List<Integer> allTaskIds(List<Configuration> taskGroups) {
        List<Integer> taskIds = new ArrayList<Integer>();
        for (Configuration taskGroup : taskGroups) {
            for (Configuration task : taskGroup.getListConfiguration(CoreConstant.DATAX_JOB_CONTENT)) {
                taskIds.add(task.getInt(CoreConstant.TASK_ID));
            }
        }
        return taskIds;
    }

    @Test
    @DisplayName("按 ceiling(channel/channelsPerTaskGroup) 划分 taskGroup")
    public void testTaskGroupNumber() {
        List<Configuration> groups = JobAssignUtil.assignFairly(jobConfig(6), 6, 3);
        assertEquals(2, groups.size());

        List<Configuration> groups2 = JobAssignUtil.assignFairly(jobConfig(4), 5, 2);
        assertEquals(3, groups2.size());
    }

    @Test
    @DisplayName("所有 task 被分配且只分配一次")
    public void testAllTasksAssignedExactlyOnce() {
        List<Configuration> groups = JobAssignUtil.assignFairly(jobConfig(7), 7, 3);
        List<Integer> taskIds = allTaskIds(groups);
        assertEquals(7, taskIds.size());
        Set<Integer> unique = new HashSet<Integer>(taskIds);
        assertEquals(7, unique.size());
        for (int i = 0; i < 7; i++) {
            assertTrue(unique.contains(i), "task " + i + " lost");
        }
    }

    @Test
    @DisplayName("channel 总数保持不变且各组尽量平均")
    public void testChannelDistribution() {
        List<Configuration> groups = JobAssignUtil.assignFairly(jobConfig(5), 5, 2);
        assertEquals(3, groups.size());

        int total = 0;
        int min = Integer.MAX_VALUE;
        int max = Integer.MIN_VALUE;
        for (Configuration group : groups) {
            int channel = group.getInt(CoreConstant.DATAX_CORE_CONTAINER_TASKGROUP_CHANNEL);
            total += channel;
            min = Math.min(min, channel);
            max = Math.max(max, channel);
        }
        assertEquals(5, total);
        assertTrue(max - min <= 1, "channel distribution should be balanced, min=" + min + ", max=" + max);
    }

    @Test
    @DisplayName("每个 taskGroup 都带有自增的 taskGroupId 与继承的全局配置")
    public void testTaskGroupConfig() {
        List<Configuration> groups = JobAssignUtil.assignFairly(jobConfig(4), 4, 2);
        for (int i = 0; i < groups.size(); i++) {
            Configuration group = groups.get(i);
            assertEquals(Integer.valueOf(i), group.getInt(CoreConstant.DATAX_CORE_CONTAINER_TASKGROUP_ID));
            // 继承 job 级别的配置
            assertEquals(Long.valueOf(1L), group.getLong("core.container.job.id"));
            assertNotNull(group.getListConfiguration(CoreConstant.DATAX_JOB_CONTENT));
            assertTrue(group.getListConfiguration(CoreConstant.DATAX_JOB_CONTENT).size() > 0);
        }
    }

    @Test
    @DisplayName("没有资源标识时任务仍被完整分配")
    public void testFakeResourceMarkWhenAbsent() {
        Configuration configuration = jobConfig(4);
        List<Configuration> groups = JobAssignUtil.assignFairly(configuration, 4, 2);

        assertEquals(2, groups.size());
        assertEquals(4, allTaskIds(groups).size());
        for (Configuration group : groups) {
            assertTrue(group.getListConfiguration(CoreConstant.DATAX_JOB_CONTENT).size() > 0);
        }
    }

    @Test
    @DisplayName("资源标识相同时仍按顺序轮转分配")
    public void testResourceMarkRoundRobin() {
        List<Configuration> groups = JobAssignUtil.assignFairly(jobConfig(6, "db1", "db2", "db3"), 6, 3);
        assertEquals(2, groups.size());
        assertEquals(6, allTaskIds(groups).size());
        // 每个 taskGroup 都能分到任务
        for (Configuration group : groups) {
            assertTrue(group.getListConfiguration(CoreConstant.DATAX_JOB_CONTENT).size() > 0);
        }
    }

    @Test
    @DisplayName("非法入参直接失败")
    public void testIllegalArguments() {
        assertThrows(IllegalArgumentException.class,
                () -> JobAssignUtil.assignFairly(null, 1, 1));
        assertThrows(IllegalArgumentException.class,
                () -> JobAssignUtil.assignFairly(Configuration.from("{\"job\": {\"content\": []}}"), 1, 1));
        assertThrows(IllegalArgumentException.class,
                () -> JobAssignUtil.assignFairly(jobConfig(1), 0, 1));
        assertThrows(IllegalArgumentException.class,
                () -> JobAssignUtil.assignFairly(jobConfig(1), 1, 0));
    }
}