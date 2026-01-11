package org.example;

import java.io.IOException;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Represents a replica of a partition (can be leader or follower)
 */
public class Replica {
    private final Partition partition;
    private final int replicaId;
    private ReplicaRole role;
    private long highWatermark; // Last committed offset
    private long lastFetchTime;
    private final ReadWriteLock lock;

    public enum ReplicaRole {
        LEADER,
        FOLLOWER
    }

    public Replica(Partition partition, int replicaId, ReplicaRole role) {
        this.partition = partition;
        this.replicaId = replicaId;
        this.role = role;
        this.highWatermark = 0;
        this.lastFetchTime = System.currentTimeMillis();
        this.lock = new ReentrantReadWriteLock();
    }

    /**
     * Append message (only for leader)
     */
    public long append(Message message) throws IOException {
        if (role != ReplicaRole.LEADER) {
            throw new IllegalStateException("Only leader can append messages");
        }
        return partition.append(message);
    }

    /**
     * Read messages (both leader and followers can read, but typically only leader serves reads)
     */
    public java.util.List<Message> read(long offset, int maxMessages) throws IOException {
        return partition.read(offset, maxMessages);
    }

    /**
     * Fetch messages from this replica (for followers to sync)
     */
    public ReplicaFetchResult fetch(long fetchOffset, int maxBytes) throws IOException {
        lock.readLock().lock();
        try {
            long nextOffset = partition.getNextOffset();
            
            if (fetchOffset >= nextOffset) {
                // No new messages
                return new ReplicaFetchResult(fetchOffset, nextOffset, java.util.Collections.emptyList());
            }

            // Fetch messages from the offset
            int maxMessages = Math.max(1, maxBytes / 1024); // Rough estimate
            java.util.List<Message> messages = partition.read(fetchOffset, maxMessages);
            
            long newOffset = fetchOffset;
            if (!messages.isEmpty()) {
                newOffset = messages.get(messages.size() - 1).getOffset() + 1;
            } else {
                newOffset = nextOffset;
            }

            return new ReplicaFetchResult(fetchOffset, newOffset, messages);
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Update high watermark (for leader, based on follower acknowledgments)
     */
    public void updateHighWatermark(long offset) {
        lock.writeLock().lock();
        try {
            this.highWatermark = Math.max(this.highWatermark, offset);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Synchronize follower with leader's data
     */
    public void syncFrom(Replica leader, long fromOffset) throws IOException {
        if (role != ReplicaRole.FOLLOWER) {
            throw new IllegalStateException("Only followers can sync from leader");
        }

        lock.writeLock().lock();
        try {
            // Fetch messages from leader
            ReplicaFetchResult result = leader.fetch(fromOffset, 64 * 1024); // 64KB fetch
            
            // Apply messages to this follower's partition with same offsets as leader
            for (Message msg : result.getMessages()) {
                partition.appendWithOffset(msg, msg.getOffset());
            }

            // Update high watermark
            this.highWatermark = result.getNewOffset();
            this.lastFetchTime = System.currentTimeMillis();
        } finally {
            lock.writeLock().unlock();
        }
    }

    public void promoteToLeader() {
        lock.writeLock().lock();
        try {
            this.role = ReplicaRole.LEADER;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public void demoteToFollower() {
        lock.writeLock().lock();
        try {
            this.role = ReplicaRole.FOLLOWER;
        } finally {
            lock.writeLock().unlock();
        }
    }

    public ReplicaRole getRole() {
        lock.readLock().lock();
        try {
            return role;
        } finally {
            lock.readLock().unlock();
        }
    }

    public long getHighWatermark() {
        lock.readLock().lock();
        try {
            return highWatermark;
        } finally {
            lock.readLock().unlock();
        }
    }

    public long getLastFetchTime() {
        lock.readLock().lock();
        try {
            return lastFetchTime;
        } finally {
            lock.readLock().unlock();
        }
    }

    public long getNextOffset() {
        return partition.getNextOffset();
    }

    public Partition getPartition() {
        return partition;
    }

    public int getReplicaId() {
        return replicaId;
    }

    /**
     * Result of a fetch operation
     */
    public static class ReplicaFetchResult {
        private final long fetchOffset;
        private final long newOffset;
        private final java.util.List<Message> messages;

        public ReplicaFetchResult(long fetchOffset, long newOffset, java.util.List<Message> messages) {
            this.fetchOffset = fetchOffset;
            this.newOffset = newOffset;
            this.messages = messages;
        }

        public long getFetchOffset() {
            return fetchOffset;
        }

        public long getNewOffset() {
            return newOffset;
        }

        public java.util.List<Message> getMessages() {
            return messages;
        }
    }
}

