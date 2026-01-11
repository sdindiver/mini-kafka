package org.example;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Main broker that manages topics, partitions, and consumer groups
 */
public class Broker {
    private final Map<String, Topic> topics;
    private final Map<String, ConsumerGroup> consumerGroups;
    private final ReadWriteLock lock;
    private final String dataDir;
    private final int defaultNumPartitions;
    private final int defaultReplicationFactor;
    private final int brokerId;

    public Broker(String dataDir, int defaultNumPartitions) {
        this(dataDir, defaultNumPartitions, 1, 0); // Default: replication factor 1, broker ID 0
    }

    public Broker(String dataDir, int defaultNumPartitions, int defaultReplicationFactor, int brokerId) {
        this.topics = new ConcurrentHashMap<>();
        this.consumerGroups = new ConcurrentHashMap<>();
        this.lock = new ReentrantReadWriteLock();
        this.dataDir = dataDir;
        this.defaultNumPartitions = defaultNumPartitions;
        this.defaultReplicationFactor = defaultReplicationFactor;
        this.brokerId = brokerId;

        // Create data directory
        try {
            Files.createDirectories(Paths.get(dataDir));
        } catch (IOException e) {
            throw new RuntimeException("Failed to create data directory: " + dataDir, e);
        }

        // Load existing topics
        loadExistingTopics();
    }

    private void loadExistingTopics() {
        try {
            java.nio.file.Path dataPath = Paths.get(dataDir);
            if (Files.exists(dataPath)) {
                Files.list(dataPath)
                    .filter(Files::isDirectory)
                    .forEach(topicDir -> {
                        String topicName = topicDir.getFileName().toString();
                        if (!topicName.startsWith("_")) { // Ignore internal topics
                            try {
                                int partitionCount = (int) Files.list(topicDir)
                                    .filter(Files::isDirectory)
                                    .count();
                                if (partitionCount > 0) {
                                    // For existing topics, assume replication factor 1 for backward compatibility
                                    Topic topic = new Topic(topicName, partitionCount, 1, dataDir, brokerId);
                                    topics.put(topicName, topic);
                                    System.out.println("Loaded existing topic: " + topicName + " with " + partitionCount + " partitions");
                                }
                            } catch (IOException e) {
                                System.err.println("Error loading topic " + topicName + ": " + e.getMessage());
                            }
                        }
                    });
            }
        } catch (IOException e) {
            System.err.println("Error loading existing topics: " + e.getMessage());
        }
    }

    /**
     * Create a new topic
     */
    public void createTopic(String name, int numPartitions) throws IOException {
        createTopic(name, numPartitions, defaultReplicationFactor);
    }

    /**
     * Create a new topic with replication factor
     */
    public void createTopic(String name, int numPartitions, int replicationFactor) throws IOException {
        lock.writeLock().lock();
        try {
            if (topics.containsKey(name)) {
                throw new IllegalArgumentException("Topic " + name + " already exists");
            }
            Topic topic = new Topic(name, numPartitions, replicationFactor, dataDir, brokerId);
            topics.put(name, topic);
            System.out.println("Created topic: " + name + " with " + numPartitions + " partitions and replication factor " + replicationFactor);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Get or create a topic
     */
    public Topic getOrCreateTopic(String name) throws IOException {
        lock.readLock().lock();
        try {
            Topic topic = topics.get(name);
            if (topic != null) {
                return topic;
            }
        } finally {
            lock.readLock().unlock();
        }

        // Topic doesn't exist, create it
        lock.writeLock().lock();
        try {
            Topic topic = topics.get(name);
            if (topic == null) {
                topic = new Topic(name, defaultNumPartitions, defaultReplicationFactor, dataDir, brokerId);
                topics.put(name, topic);
                System.out.println("Auto-created topic: " + name + " with " + defaultNumPartitions + " partitions and replication factor " + defaultReplicationFactor);
            }
            return topic;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Produce a message to a topic
     */
    public long produce(String topicName, String key, String value) throws IOException {
        Topic topic = getOrCreateTopic(topicName);
        return topic.produce(key, value);
    }

    /**
     * Consume messages from a topic
     */
    public List<Message> consume(String topicName, String groupId, int partitionId, long offset, int maxMessages) throws IOException {
        lock.readLock().lock();
        try {
            Topic topic = topics.get(topicName);
            if (topic == null) {
                throw new IllegalArgumentException("Topic " + topicName + " does not exist");
            }

            // Use committed offset if offset is -1 (latest) or get from group
            long actualOffset = offset;
            if (offset == -1) {
                ConsumerGroup group = getOrCreateConsumerGroup(groupId);
                actualOffset = group.getCommittedOffset(topicName, partitionId);
            }

            return topic.consume(partitionId, actualOffset, maxMessages);
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Commit offset for a consumer group
     */
    public void commitOffset(String groupId, String topic, int partition, long offset) {
        ConsumerGroup group = getOrCreateConsumerGroup(groupId);
        group.commitOffset(topic, partition, offset);
    }

    /**
     * Get or create a consumer group
     */
    public ConsumerGroup getOrCreateConsumerGroup(String groupId) {
        return consumerGroups.computeIfAbsent(groupId, ConsumerGroup::new);
    }

    /**
     * List all topics
     */
    public List<String> listTopics() {
        lock.readLock().lock();
        try {
            return new ArrayList<>(topics.keySet());
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Get topic metadata
     */
    public Map<String, Object> getTopicMetadata(String topicName) {
        lock.readLock().lock();
        try {
            Topic topic = topics.get(topicName);
            if (topic == null) {
                return null;
            }

            Map<String, Object> metadata = new HashMap<>();
            metadata.put("name", topic.getName());
            metadata.put("partitions", topic.getNumPartitions());
            metadata.put("replicationFactor", topic.getReplicationFactor());
            
            Map<Integer, Long> partitionOffsets = new HashMap<>();
            for (int partitionId : topic.getPartitionIds()) {
                partitionOffsets.put(partitionId, topic.getNextOffset(partitionId));
            }
            metadata.put("partitionOffsets", partitionOffsets);
            
            // Add replica status information
            metadata.put("replicaStatus", topic.getAllPartitionReplicaStatuses());
            
            return metadata;
        } finally {
            lock.readLock().unlock();
        }
    }

    public String getDataDir() {
        return dataDir;
    }
}

