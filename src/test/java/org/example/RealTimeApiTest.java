package org.example;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

public class RealTimeApiTest {
    @Test
    void produceAndConsumeWithAutoOffsetResetLatest() throws Exception {
        Path dir = Files.createTempDirectory("mini-kafka-rt-");
        Broker broker = new Broker(dir.toString(), 3, 1, 0);
        String topic = "events";
        String group = "rt-group";
        broker.createTopic(topic, 3);

        ProducerClient producer = new ProducerClient(broker, topic);
        // Produce a few
        producer.send("a", "1").join();
        producer.send("b", "2").join();
        producer.send("c", "3").join();

        // Consumer starting at latest should not read existing messages
        ConsumerClient consumer = new ConsumerClient(broker, group, ConsumerClient.AutoOffsetReset.latest, 50, 50);
        consumer.subscribe(topic);
        List<Message> batch = consumer.poll();
        Assertions.assertTrue(batch.isEmpty(), "Latest should start after existing records");

        // Produce more and then poll
        producer.send("d", "4").join();
        producer.send("e", "5").join();
        batch = consumer.poll();
        Assertions.assertEquals(2, batch.size());
        Assertions.assertEquals("d", batch.get(0).getKey());
        Assertions.assertEquals("4", batch.get(0).getValue());
        Assertions.assertEquals("e", batch.get(1).getKey());
        Assertions.assertEquals("5", batch.get(1).getValue());
    }

    @Test
    void produceAndConsumeWithAutoOffsetResetEarliest() throws Exception {
        Path dir = Files.createTempDirectory("mini-kafka-rt-");
        Broker broker = new Broker(dir.toString(), 3, 1, 0);
        String topic = "events2";
        String group = "rt-group2";
        broker.createTopic(topic, 3);

        ProducerClient producer = new ProducerClient(broker, topic);
        long off0 = producer.send("x", "10").join();
        long off1 = producer.send("y", "20").join();

        ConsumerClient consumer = new ConsumerClient(broker, group, ConsumerClient.AutoOffsetReset.earliest, 50, 50);
        consumer.subscribe(topic);
        List<Message> batch = consumer.poll();
        Assertions.assertEquals(2, batch.size());
        Assertions.assertEquals(off0, batch.get(0).getOffset());
        Assertions.assertEquals(off1, batch.get(1).getOffset());

        // Offsets should be committed to off1+1
        long committed = broker.getOrCreateConsumerGroup(group).getCommittedOffset(topic, 0);
        Assertions.assertEquals(off1 + 1, committed);
    }
}

