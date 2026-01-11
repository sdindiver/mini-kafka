package org.example;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Manages consumer group offsets
 */
public class ConsumerGroup {
    private final String groupId;
    private final Map<String, Map<Integer, Long>> topicPartitionOffsets; // topic -> (partition -> offset)
    private final ReadWriteLock lock;

    public ConsumerGroup(String groupId) {
        this.groupId = groupId;
        this.topicPartitionOffsets = new ConcurrentHashMap<>();
        this.lock = new ReentrantReadWriteLock();
    }

    /**
     * Commit offset for a topic-partition
     */
    public void commitOffset(String topic, int partition, long offset) {
        lock.writeLock().lock();
        try {
            topicPartitionOffsets.computeIfAbsent(topic, k -> new HashMap<>())
                                 .put(partition, offset);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Get committed offset for a topic-partition
     */
    public long getCommittedOffset(String topic, int partition) {
        lock.readLock().lock();
        try {
            Map<Integer, Long> partitionOffsets = topicPartitionOffsets.get(topic);
            if (partitionOffsets == null) {
                return 0; // Start from beginning if no offset committed
            }
            Long offset = partitionOffsets.get(partition);
            return offset != null ? offset : 0;
        } finally {
            lock.readLock().unlock();
        }
    }

    public String getGroupId() {
        return groupId;
    }
}

