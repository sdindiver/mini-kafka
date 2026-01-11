package org.example;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

/**
 * Represents a message in the Kafka system
 */
public class Message {
    private final String key;
    private final String value;
    private final long timestamp;
    private final long offset;

    public Message(String key, String value, long offset) {
        this.key = key;
        this.value = value;
        this.timestamp = Instant.now().toEpochMilli();
        this.offset = offset;
    }

    public Message(String key, String value, long timestamp, long offset) {
        this.key = key;
        this.value = value;
        this.timestamp = timestamp;
        this.offset = offset;
    }

    public String getKey() {
        return key;
    }

    public String getValue() {
        return value;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public long getOffset() {
        return offset;
    }

    public byte[] serialize() {
        String serialized = String.format("%d|%d|%s|%s", offset, timestamp, 
            key != null ? key : "", value != null ? value : "");
        return serialized.getBytes(StandardCharsets.UTF_8);
    }

    public static Message deserialize(byte[] data, long offset) {
        String content = new String(data, StandardCharsets.UTF_8);
        String[] parts = content.split("\\|", 4);
        if (parts.length >= 4) {
            long timestamp = Long.parseLong(parts[1]);
            String key = parts[2].isEmpty() ? null : parts[2];
            String value = parts[3].isEmpty() ? null : parts[3];
            return new Message(key, value, timestamp, offset);
        }
        throw new IllegalArgumentException("Invalid message format");
    }

    @Override
    public String toString() {
        return String.format("Message{offset=%d, key='%s', value='%s', timestamp=%d}", 
            offset, key, value, timestamp);
    }
}

