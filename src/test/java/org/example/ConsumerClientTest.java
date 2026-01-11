package org.example;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Integration-style test: minimal consumer client that connects to Broker and consumes messages.
 */
public class ConsumerClientTest {

    private Path tempDataDir;
    private Broker broker;

    @BeforeEach
    void setUp() throws Exception {
        tempDataDir = Files.createTempDirectory("mini-kafka-test-");
        broker = new Broker(tempDataDir.toString(), 3, 1, 0);
    }

    @AfterEach
    void tearDown() throws Exception {
        // Clean up test data dir
        try {
            Files.walk(tempDataDir)
                    .sorted((a, b) -> b.compareTo(a)) // delete children first
                    .forEach(p -> {
                        try { Files.deleteIfExists(p); } catch (IOException ignored) {}
                    });
        } catch (Exception ignored) {}
    }

    /**
     * Minimal consumer client used within tests.
     */
    static class TestConsumerClient implements Runnable {
        private final Broker broker;
        private final String topic;
        private final String groupId;
        private final int partitionId;
        private final int maxMessagesPerPoll;
        private final long pollIntervalMillis;
        private final AtomicBoolean running = new AtomicBoolean(false);
        private long nextOffset;
        private final List<Message> consumed = new ArrayList<>();
        private final CountDownLatch consumedLatch;

        TestConsumerClient(Broker broker,
                           String topic,
                           String groupId,
                           int partitionId,
                           long startOffset,
                           int maxMessagesPerPoll,
                           long pollIntervalMillis,
                           int expectedMessages) {
            this.broker = broker;
            this.topic = topic;
            this.groupId = groupId;
            this.partitionId = partitionId;
            this.nextOffset = startOffset;
            this.maxMessagesPerPoll = Math.max(1, maxMessagesPerPoll);
            this.pollIntervalMillis = Math.max(10L, pollIntervalMillis);
            this.consumedLatch = new CountDownLatch(expectedMessages);
        }

        public void start() {
            if (running.compareAndSet(false, true)) {
                Thread t = new Thread(this, "TestConsumerClient-" + topic + "-" + partitionId);
                t.setDaemon(true);
                t.start();
            }
        }

        public void stop() { running.set(false); }
        public List<Message> getConsumed() { return consumed; }
        public boolean awaitConsumed(long timeout, TimeUnit unit) throws InterruptedException {
            return consumedLatch.await(timeout, unit);
        }

        @Override
        public void run() {
            while (running.get()) {
                try {
                    List<Message> messages = broker.consume(topic, groupId, partitionId, nextOffset, maxMessagesPerPoll);
                    if (messages.isEmpty()) {
                        Thread.sleep(pollIntervalMillis);
                        continue;
                    }
                    for (Message msg : messages) {
                        consumed.add(msg);
                        long committedOffset = msg.getOffset() + 1;
                        broker.commitOffset(groupId, topic, partitionId, committedOffset);
                        nextOffset = committedOffset;
                        consumedLatch.countDown();
                    }
                } catch (IOException e) {
                    try { Thread.sleep(Math.min(1000L, pollIntervalMillis)); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); }
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    @Test
    void consumesProducedMessagesAndCommitsOffsets() throws Exception {
        String topic = "events";
        String groupId = "test-group";
        int partitionId = 0;

        // Ensure topic exists
        broker.createTopic(topic, 3);

        // Produce a few messages
        long off0 = broker.produce(topic, "k1", "v1");
        long off1 = broker.produce(topic, "k2", "v2");
        long off2 = broker.produce(topic, "k3", "v3");

        // Start consumer from committed offset (-1)
        TestConsumerClient consumer = new TestConsumerClient(
                broker, topic, groupId, partitionId,
                -1, 10, 50,
                3 // expect 3 messages
        );
        consumer.start();

        // Wait for messages
        boolean receivedAll = consumer.awaitConsumed(2, TimeUnit.SECONDS);
        consumer.stop();

        Assertions.assertTrue(receivedAll, "Consumer did not receive all messages in time");
        List<Message> consumed = consumer.getConsumed();
        Assertions.assertEquals(3, consumed.size());

        // Validate order and offsets
        Assertions.assertEquals(off0, consumed.get(0).getOffset());
        Assertions.assertEquals(off1, consumed.get(1).getOffset());
        Assertions.assertEquals(off2, consumed.get(2).getOffset());

        // Validate keys/values
        Assertions.assertEquals("k1", consumed.get(0).getKey());
        Assertions.assertEquals("v1", consumed.get(0).getValue());
        Assertions.assertEquals("k2", consumed.get(1).getKey());
        Assertions.assertEquals("v2", consumed.get(1).getValue());
        Assertions.assertEquals("k3", consumed.get(2).getKey());
        Assertions.assertEquals("v3", consumed.get(2).getValue());

        // Check committed offset advanced to last+1
        long committed = broker.getOrCreateConsumerGroup(groupId).getCommittedOffset(topic, partitionId);
        Assertions.assertEquals(off2 + 1, committed);
    }
}

