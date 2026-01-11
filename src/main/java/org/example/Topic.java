package org.example;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Represents a topic with multiple partitions and replication support
 */
public class Topic {
    private final String name;
    private final int numPartitions;
    private final int replicationFactor;
    private final Map<Integer, PartitionReplicas> partitionReplicas;
    private final ReadWriteLock lock;
    private final String dataDir;
    private final int brokerId;

    public Topic(String name, int numPartitions, int replicationFactor, String dataDir, int brokerId) throws IOException {
        this.name = name;
        this.numPartitions = numPartitions;
        this.replicationFactor = replicationFactor;
        this.dataDir = dataDir;
        this.brokerId = brokerId;
        this.lock = new ReentrantReadWriteLock();
        this.partitionReplicas = new HashMap<>();
        
        // Create partitions with replication
        for (int i = 0; i < numPartitions; i++) {
            PartitionReplicas replicas = new PartitionReplicas(name, i, replicationFactor, dataDir, brokerId);
            partitionReplicas.put(i, replicas);
        }
    }

    // Legacy constructor for backward compatibility
    public Topic(String name, int numPartitions, String dataDir) throws IOException {
        this(name, numPartitions, 1, dataDir, 0); // Default: replication factor 1, broker 0
    }

    /**
     * Produce a message to the topic
     */
    public long produce(String key, String value) throws IOException {
        lock.readLock().lock();
        try {
            // Simple partition selection: use key hash or round-robin
            int partitionId = selectPartition(key);
            PartitionReplicas replicas = partitionReplicas.get(partitionId);
            if (replicas == null) {
                throw new IllegalArgumentException("Partition " + partitionId + " does not exist");
            }
            Message message = new Message(key, value, 0); // offset will be set by partition
            return replicas.produce(message);
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Consume messages from a specific partition starting at offset
     */
    public List<Message> consume(int partitionId, long offset, int maxMessages) throws IOException {
        lock.readLock().lock();
        try {
            PartitionReplicas replicas = partitionReplicas.get(partitionId);
            if (replicas == null) {
                throw new IllegalArgumentException("Partition " + partitionId + " does not exist");
            }
            return replicas.consume(offset, maxMessages);
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Select partition based on key hash
     */
    private int selectPartition(String key) {
        if (key == null || key.isEmpty()) {
            // Round-robin for null keys
            return (int) (System.currentTimeMillis() % numPartitions);
        }
        return Math.abs(key.hashCode()) % numPartitions;
    }

    public String getName() {
        return name;
    }

    public int getNumPartitions() {
        return numPartitions;
    }

    public List<Integer> getPartitionIds() {
        lock.readLock().lock();
        try {
            return new ArrayList<>(partitionReplicas.keySet());
        } finally {
            lock.readLock().unlock();
        }
    }

    public long getNextOffset(int partitionId) {
        lock.readLock().lock();
        try {
            PartitionReplicas replicas = partitionReplicas.get(partitionId);
            return replicas != null ? replicas.getNextOffset() : 0;
        } finally {
            lock.readLock().unlock();
        }
    }

    public int getReplicationFactor() {
        return replicationFactor;
    }

    /**
     * Get replica status for a partition
     */
    public Map<String, Object> getPartitionReplicaStatus(int partitionId) {
        lock.readLock().lock();
        try {
            PartitionReplicas replicas = partitionReplicas.get(partitionId);
            return replicas != null ? replicas.getReplicaStatus() : null;
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Get all partition replica statuses
     */
    public Map<Integer, Map<String, Object>> getAllPartitionReplicaStatuses() {
        lock.readLock().lock();
        try {
            Map<Integer, Map<String, Object>> statuses = new HashMap<>();
            for (int partitionId : partitionReplicas.keySet()) {
                statuses.put(partitionId, partitionReplicas.get(partitionId).getReplicaStatus());
            }
            return statuses;
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Shutdown all partition replicas
     */
    public void shutdown() {
        lock.writeLock().lock();
        try {
            for (PartitionReplicas replicas : partitionReplicas.values()) {
                replicas.shutdown();
            }
        } finally {
            lock.writeLock().unlock();
        }
    }
}

