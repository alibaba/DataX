package com.alibaba.datax.core.statistics.communication;

import com.alibaba.datax.dataxservice.face.domain.enums.State;
import org.apache.commons.lang3.Validate;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 进程内的 taskGroup 统计注册表。
 *
 * 按 runScope（每次 job 运行唯一）分桶，再按 taskGroupId 存放。
 * 同一个 JVM 内并发或串行跑多个 job 时，各 job 的统计互不干扰；
 * job 结束后调用 {@link #clear(String)} 释放自己那一桶，避免残留被后续 job 累加。
 */
public final class LocalTGCommunicationManager {
    private static final Map<String, Map<Integer, Communication>> jobCommunicationMap =
            new ConcurrentHashMap<String, Map<Integer, Communication>>();

    private static Map<Integer, Communication> bucket(String runScope) {
        Validate.notNull(runScope, "runScope不能为null");
        Map<Integer, Communication> bucket = jobCommunicationMap.get(runScope);
        if (bucket == null) {
            bucket = new ConcurrentHashMap<Integer, Communication>();
            Map<Integer, Communication> exist = jobCommunicationMap.putIfAbsent(runScope, bucket);
            if (exist != null) {
                bucket = exist;
            }
        }
        return bucket;
    }

    public static void registerTaskGroupCommunication(
            String runScope, int taskGroupId, Communication communication) {
        bucket(runScope).put(taskGroupId, communication);
    }

    public static Communication getJobCommunication(String runScope) {
        Communication communication = new Communication();
        communication.setState(State.SUCCEEDED);

        for (Communication taskGroupCommunication : bucket(runScope).values()) {
            communication.mergeFrom(taskGroupCommunication);
        }

        return communication;
    }

    /**
     * 采用获取taskGroupId后再获取对应communication的方式，
     * 防止map遍历时修改，同时也防止对map key-value对的修改
     *
     * @return
     */
    public static Set<Integer> getTaskGroupIdSet(String runScope) {
        return Collections.unmodifiableSet(bucket(runScope).keySet());
    }

    public static Communication getTaskGroupCommunication(String runScope, int taskGroupId) {
        Validate.isTrue(taskGroupId >= 0, "taskGroupId不能小于0");

        return bucket(runScope).get(taskGroupId);
    }

    public static void updateTaskGroupCommunication(String runScope, final int taskGroupId,
                                                    final Communication communication) {
        Map<Integer, Communication> bucket = bucket(runScope);
        Validate.isTrue(bucket.containsKey(taskGroupId),
                String.format("taskGroupCommunicationMap中没有注册taskGroupId[%d]的Communication，" +
                        "无法更新该taskGroup的信息", taskGroupId));
        bucket.put(taskGroupId, communication);
    }

    /**
     * 释放指定 job 的统计。job 结束（成功或失败）后调用，
     * 否则同一个 JVM 内后续 job 会把上一次残留的统计累加进来。
     */
    public static void clear(String runScope) {
        if (runScope != null) {
            jobCommunicationMap.remove(runScope);
        }
    }

    public static Map<Integer, Communication> getTaskGroupCommunicationMap(String runScope) {
        return bucket(runScope);
    }
}