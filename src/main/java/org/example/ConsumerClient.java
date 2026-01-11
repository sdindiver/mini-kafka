package org.example;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

/**
 * Minimal real-time Consumer API for mini-kafka, inspired by Kafka's consumer.
 * Supports subscribe to topics, poll loop, commit, and auto-offset-reset.
 */
public class ConsumerClient {
    public enum AutoOffsetReset { earliest, latest }

    private final Broker broker;
    private final String groupId;
    private final AutoOffsetReset autoOffsetReset;
    private final long pollIntervalMillis;
    private final int maxMessagesPerPoll;

    private final List<String> topics = new CopyOnWriteArrayList<>();

    // Track per (topic,partition) next offset
    private final Map<String, Map<Integer, Long>> nextOffsets = new HashMap<>();

    public ConsumerClient(Broker broker,
                          String groupId,
                          AutoOffsetReset autoOffsetReset,
                          long pollIntervalMillis,
                          int maxMessagesPerPoll) {
        this.broker = Objects.requireNonNull(broker);
        this.groupId = Objects.requireNonNull(groupId);
        this.autoOffsetReset = Objects.requireNonNull(autoOffsetReset);
        this.pollIntervalMillis = Math.max(10, pollIntervalMillis);
        this.maxMessagesPerPoll = Math.max(1, maxMessagesPerPoll);
    }

    public void subscribe(String topic) {
        topics.add(Objects.requireNonNull(topic));
    }

    /**
     * Poll messages across subscribed topics and all their partitions.
     * Returns a list of messages fetched in this cycle.
     */
    public List<Message> poll() {
        List<Message> batch = new ArrayList<>();
        for (String topic : topics) {
            Map<String, Object> meta = broker.getTopicMetadata(topic);
            if (meta == null) continue;
            int partitions = (int) meta.getOrDefault("partitions", 0);

            for (int partitionId = 0; partitionId < partitions; partitionId++) {
                long startOffset = resolveNextOffset(topic, partitionId, meta);
                try {
                    List<Message> messages = broker.consume(topic, groupId, partitionId, startOffset, maxMessagesPerPoll);
                    if (messages.isEmpty()) continue;
                    for (Message msg : messages) {
                        long committedOffset = msg.getOffset() + 1;
                        broker.commitOffset(groupId, topic, partitionId, committedOffset);
                        setNextOffset(topic, partitionId, committedOffset);
                        batch.add(msg);
                    }
                } catch (IOException e) {
                    sleep(Math.min(1000L, pollIntervalMillis));
                }
            }
        }
        if (batch.isEmpty()) {
            sleep(pollIntervalMillis);
        }
        return batch;
    }

    private long resolveNextOffset(String topic, int partitionId, Map<String, Object> meta) {
        Map<Integer, Long> partMap = nextOffsets.computeIfAbsent(topic, k -> new HashMap<>());
        Long current = partMap.get(partitionId);
        if (current != null) return current;

        long committed = broker.getOrCreateConsumerGroup(groupId).getCommittedOffset(topic, partitionId);
        if (committed >= 0) {
            partMap.put(partitionId, committed);
            return committed;
        }
        if (autoOffsetReset == AutoOffsetReset.earliest) {
            partMap.put(partitionId, 0L);
            return 0L;
        } else {
            // latest: start from end (next offset after last message)
            @SuppressWarnings("unchecked") Map<Integer, Long> partitionOffsets = (Map<Integer, Long>) meta.get("partitionOffsets");
            long end = partitionOffsets != null && partitionOffsets.containsKey(partitionId)
                    ? partitionOffsets.get(partitionId)
                    : 0L;
            partMap.put(partitionId, end);
            return end;
        }
    }

    private void setNextOffset(String topic, int partitionId, long next) {
        nextOffsets.computeIfAbsent(topic, k -> new HashMap<>()).put(partitionId, next);
    }

    private void sleep(long ms) {
        try { TimeUnit.MILLISECONDS.sleep(ms); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); }
    }
}
