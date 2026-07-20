package com.orbitmq.consumer;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class ConsumerOffsetTracker {

    // key = groupId + "|" + topic + "|" + partition
    private final Map<String, Long> offsets = new ConcurrentHashMap<>();

    private String key(String groupId, String topic, int partition) {
        return groupId + "|" + topic + "|" + partition;
    }

    public long getOffset(String groupId, String topic, int partition) {
        return offsets.getOrDefault(key(groupId, topic, partition), 0L);
    }

    public void commitOffset(String groupId, String topic, int partition, long offset) {
        offsets.put(key(groupId, topic, partition), offset);
    }
}