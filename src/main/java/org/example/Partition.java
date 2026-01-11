package org.example;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Represents a partition of a topic
 */
public class Partition {
    private final String topicName;
    private final int partitionId;
    private final Path logDirectory;
    private long nextOffset;
    private final ReadWriteLock lock;
    private final List<LogSegment> segments;
    private static final int MAX_SEGMENT_SIZE = 1024 * 1024; // 1MB per segment

    public Partition(String topicName, int partitionId, String dataDir) throws IOException {
        this.topicName = topicName;
        this.partitionId = partitionId;
        this.lock = new ReentrantReadWriteLock();
        this.segments = new ArrayList<>();
        
        // Create partition directory
        this.logDirectory = Paths.get(dataDir, topicName, String.valueOf(partitionId));
        Files.createDirectories(logDirectory);
        
        // Load existing segments and determine next offset
        loadSegments();
    }

    private void loadSegments() throws IOException {
        if (!Files.exists(logDirectory)) {
            this.nextOffset = 0;
            return;
        }

        List<Path> segmentFiles = new ArrayList<>();
        try (var stream = Files.list(logDirectory)) {
            stream.filter(path -> path.getFileName().toString().endsWith(".log"))
                  .sorted()
                  .forEach(segmentFiles::add);
        }

        long maxOffset = 0;
        for (Path segmentPath : segmentFiles) {
            try {
                long baseOffset = extractBaseOffset(segmentPath);
                LogSegment segment = new LogSegment(segmentPath, baseOffset);
                segments.add(segment);
                maxOffset = Math.max(maxOffset, segment.getMaxOffset());
            } catch (IOException e) {
                System.err.println("Error loading segment: " + segmentPath + ", " + e.getMessage());
            }
        }

        this.nextOffset = maxOffset + 1;
        if (segments.isEmpty()) {
            // Create initial segment
            createNewSegment(0);
        }
    }

    private long extractBaseOffset(Path segmentPath) {
        String filename = segmentPath.getFileName().toString();
        String baseOffsetStr = filename.replace(".log", "");
        return Long.parseLong(baseOffsetStr);
    }

    private LogSegment createNewSegment(long baseOffset) throws IOException {
        Path segmentPath = logDirectory.resolve(baseOffset + ".log");
        LogSegment segment = new LogSegment(segmentPath, baseOffset);
        segments.add(segment);
        return segment;
    }

    /**
     * Append a message to this partition
     */
    public long append(Message message) throws IOException {
        lock.writeLock().lock();
        try {
            LogSegment currentSegment = getCurrentSegment();
            
            // Create new segment if current one is too large
            if (currentSegment.getSize() >= MAX_SEGMENT_SIZE) {
                currentSegment = createNewSegment(nextOffset);
            }

            long offset = nextOffset++;
            Message messageWithOffset = new Message(message.getKey(), message.getValue(), 
                message.getTimestamp(), offset);
            currentSegment.append(messageWithOffset);
            return offset;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Append a message with a specific offset (for replication from leader)
     */
    public void appendWithOffset(Message message, long offset) throws IOException {
        lock.writeLock().lock();
        try {
            // Update nextOffset to be after the provided offset
            if (offset >= nextOffset) {
                nextOffset = offset + 1;
            }

            LogSegment currentSegment = getCurrentSegment();
            
            // Create new segment if current one is too large or if offset doesn't fit
            if (currentSegment.getSize() >= MAX_SEGMENT_SIZE || 
                !currentSegment.containsOffset(offset) && offset >= currentSegment.getBaseOffset()) {
                currentSegment = createNewSegment(offset);
            }

            Message messageWithOffset = new Message(message.getKey(), message.getValue(), 
                message.getTimestamp(), offset);
            currentSegment.append(messageWithOffset);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Read messages starting from the given offset
     */
    public List<Message> read(long offset, int maxMessages) throws IOException {
        lock.readLock().lock();
        try {
            List<Message> messages = new ArrayList<>();
            
            for (LogSegment segment : segments) {
                if (segment.containsOffset(offset)) {
                    List<Message> segmentMessages = segment.read(offset, maxMessages - messages.size());
                    messages.addAll(segmentMessages);
                    if (messages.size() >= maxMessages) {
                        break;
                    }
                }
            }
            
            return messages;
        } finally {
            lock.readLock().unlock();
        }
    }

    private LogSegment getCurrentSegment() {
        return segments.get(segments.size() - 1);
    }

    public long getNextOffset() {
        lock.readLock().lock();
        try {
            return nextOffset;
        } finally {
            lock.readLock().unlock();
        }
    }

    public String getTopicName() {
        return topicName;
    }

    public int getPartitionId() {
        return partitionId;
    }
}

