package org.example;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Manages replicas for a partition (leader and followers)
 */
public class PartitionReplicas {
    private final String topicName;
    private final int partitionId;
    private final int replicationFactor;
    private final Map<Integer, Replica> replicas; // replicaId -> Replica
    private final ReadWriteLock lock;
    private final ScheduledExecutorService scheduler;
    private Replica currentLeader;
    private static final long REPLICATION_SYNC_INTERVAL_MS = 1000; // 1 second

    public PartitionReplicas(String topicName, int partitionId, int replicationFactor, String dataDir, int brokerId) throws IOException {
        this.topicName = topicName;
        this.partitionId = partitionId;
        this.replicationFactor = replicationFactor;
        this.replicas = new ConcurrentHashMap<>();
        this.lock = new ReentrantReadWriteLock();
        this.scheduler = Executors.newScheduledThreadPool(1);

        // Create replicas (all on same broker for simplicity, but structured for multi-broker)
        // In a real system, replicas would be on different brokers
        try {
            for (int i = 0; i < replicationFactor; i++) {
                String replicaDataDir = dataDir + "-replica-" + i;
                Partition partition = new Partition(topicName, partitionId, replicaDataDir);
                Replica.ReplicaRole role = (i == 0) ? Replica.ReplicaRole.LEADER : Replica.ReplicaRole.FOLLOWER;
                Replica replica = new Replica(partition, i, role);
                replicas.put(i, replica);

                if (role == Replica.ReplicaRole.LEADER) {
                    this.currentLeader = replica;
                }
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to create partition replicas", e);
        }

        // Start replication sync task
        startReplicationSync();
    }

    /**
     * Start background task to sync followers with leader
     */
    private void startReplicationSync() {
        scheduler.scheduleAtFixedRate(() -> {
            try {
                syncFollowers();
            } catch (Exception e) {
                System.err.println("Error syncing followers for " + topicName + "-" + partitionId + ": " + e.getMessage());
            }
        }, REPLICATION_SYNC_INTERVAL_MS, REPLICATION_SYNC_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    /**
     * Sync all followers with the leader
     */
    private void syncFollowers() throws IOException {
        lock.readLock().lock();
        try {
            if (currentLeader == null) {
                return;
            }

            // Get leader's current offset
            long leaderOffset = currentLeader.getNextOffset();

            // Sync each follower
            for (Replica follower : replicas.values()) {
                if (follower.getRole() == Replica.ReplicaRole.FOLLOWER) {
                    try {
                        long followerOffset = follower.getNextOffset();
                        if (followerOffset < leaderOffset) {
                            // Follower is behind, sync it
                            follower.syncFrom(currentLeader, followerOffset);
                            
                            // Update high watermark on leader based on follower progress
                            currentLeader.updateHighWatermark(follower.getHighWatermark());
                        }
                    } catch (Exception e) {
                        System.err.println("Error syncing follower " + follower.getReplicaId() + ": " + e.getMessage());
                    }
                }
            }

            // Check if leader is down and needs replacement
            checkLeaderHealth();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Check leader health and elect new leader if needed
     */
    private void checkLeaderHealth() {
        if (currentLeader == null) {
            electNewLeader();
            return;
        }

        // Simple health check: if leader hasn't updated in 5 seconds, consider it down
        // In a real system, this would use heartbeats and network checks
        long timeSinceLastUpdate = System.currentTimeMillis() - currentLeader.getLastFetchTime();
        if (timeSinceLastUpdate > 5000 && currentLeader.getRole() == Replica.ReplicaRole.LEADER) {
            // Leader might be down, but in our simple implementation, this is less likely
            // For now, we'll assume leader is healthy if we can access it
        }
    }

    /**
     * Elect a new leader from available followers
     */
    public void electNewLeader() {
        lock.writeLock().lock();
        try {
            if (currentLeader != null && currentLeader.getRole() == Replica.ReplicaRole.LEADER) {
                return; // Leader is still active
            }

            // Find the follower with the highest offset (most up-to-date)
            Replica newLeader = null;
            long maxOffset = -1;

            for (Replica replica : replicas.values()) {
                if (replica.getNextOffset() > maxOffset) {
                    maxOffset = replica.getNextOffset();
                    newLeader = replica;
                }
            }

            if (newLeader != null) {
                // Demote old leader if exists
                if (currentLeader != null) {
                    currentLeader.demoteToFollower();
                }

                // Promote new leader
                newLeader.promoteToLeader();
                currentLeader = newLeader;
                System.out.println("New leader elected for " + topicName + "-" + partitionId + ": replica-" + newLeader.getReplicaId());
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Produce message to partition (via leader)
     */
    public long produce(Message message) throws IOException {
        lock.readLock().lock();
        try {
            if (currentLeader == null || currentLeader.getRole() != Replica.ReplicaRole.LEADER) {
                electNewLeader();
                if (currentLeader == null) {
                    throw new IllegalStateException("No leader available for partition");
                }
            }

            // Write to leader
            long offset = currentLeader.append(message);

            // Wait for at least one follower to acknowledge (simplified - in real Kafka this is configurable)
            // For now, we just append to leader and followers sync asynchronously
            return offset;
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Consume messages from partition (typically from leader)
     */
    public List<Message> consume(long offset, int maxMessages) throws IOException {
        lock.readLock().lock();
        try {
            if (currentLeader == null) {
                electNewLeader();
            }

            if (currentLeader == null) {
                return Collections.emptyList();
            }

            return currentLeader.read(offset, maxMessages);
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Get leader replica
     */
    public Replica getLeader() {
        lock.readLock().lock();
        try {
            return currentLeader;
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Get all replicas
     */
    public List<Replica> getReplicas() {
        lock.readLock().lock();
        try {
            return new ArrayList<>(replicas.values());
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Get replica status information
     */
    public Map<String, Object> getReplicaStatus() {
        lock.readLock().lock();
        try {
            Map<String, Object> status = new HashMap<>();
            status.put("topic", topicName);
            status.put("partition", partitionId);
            status.put("replicationFactor", replicationFactor);
            
            if (currentLeader != null) {
                status.put("leader", currentLeader.getReplicaId());
                status.put("leaderOffset", currentLeader.getNextOffset());
                status.put("highWatermark", currentLeader.getHighWatermark());
            }

            List<Map<String, Object>> replicaInfo = new ArrayList<>();
            for (Replica replica : replicas.values()) {
                Map<String, Object> info = new HashMap<>();
                info.put("replicaId", replica.getReplicaId());
                info.put("role", replica.getRole().toString());
                info.put("offset", replica.getNextOffset());
                info.put("highWatermark", replica.getHighWatermark());
                replicaInfo.add(info);
            }
            status.put("replicas", replicaInfo);

            return status;
        } finally {
            lock.readLock().unlock();
        }
    }

    public long getNextOffset() {
        lock.readLock().lock();
        try {
            return currentLeader != null ? currentLeader.getNextOffset() : 0;
        } finally {
            lock.readLock().unlock();
        }
    }

    public void shutdown() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}

