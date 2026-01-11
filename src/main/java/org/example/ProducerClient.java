package org.example;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * Minimal Producer API for mini-kafka.
 * Usage:
 *   ProducerClient producer = new ProducerClient(broker, "events");
 *   producer.send("key", "value").join();
 */
public class ProducerClient {
    private final Broker broker;
    private final String topic;

    public ProducerClient(Broker broker, String topic) {
        this.broker = Objects.requireNonNull(broker);
        this.topic = Objects.requireNonNull(topic);
    }

    /**
     * Send a record to the topic. Returns a future completed with the offset.
     */
    public CompletableFuture<Long> send(String key, String value) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return broker.produce(topic, key, value);
            } catch (java.io.IOException e) {
                throw new RuntimeException(e);
            }
        });
    }
}
