package org.example;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Represents a log segment file for a partition
 */
public class LogSegment {
    private final Path segmentPath;
    private final long baseOffset;
    private long maxOffset;
    private long size;

    public LogSegment(Path segmentPath, long baseOffset) throws IOException {
        this.segmentPath = segmentPath;
        this.baseOffset = baseOffset;
        
        if (Files.exists(segmentPath)) {
            loadMetadata();
        } else {
            this.maxOffset = baseOffset - 1;
            this.size = 0;
        }
    }

    private void loadMetadata() throws IOException {
        long currentMaxOffset = baseOffset - 1;
        long currentSize = 0;
        
        if (Files.exists(segmentPath) && Files.size(segmentPath) > 0) {
            try (BufferedReader reader = Files.newBufferedReader(segmentPath)) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (!line.isEmpty()) {
                        String[] parts = line.split("\\|", 4);
                        if (parts.length >= 1) {
                            currentMaxOffset = Long.parseLong(parts[0]);
                        }
                        currentSize += line.getBytes().length + 1; // +1 for newline
                    }
                }
            }
        }
        
        this.maxOffset = currentMaxOffset;
        this.size = currentSize;
    }

    public synchronized void append(Message message) throws IOException {
        try (BufferedWriter writer = Files.newBufferedWriter(segmentPath, 
                java.nio.file.StandardOpenOption.CREATE, 
                java.nio.file.StandardOpenOption.APPEND)) {
            
            byte[] data = message.serialize();
            writer.write(new String(data, java.nio.charset.StandardCharsets.UTF_8));
            writer.newLine();
            writer.flush();
            
            this.maxOffset = message.getOffset();
            this.size += data.length + 1; // +1 for newline
        }
    }

    public synchronized List<Message> read(long fromOffset, int maxMessages) throws IOException {
        List<Message> messages = new ArrayList<>();
        
        if (!Files.exists(segmentPath) || fromOffset > maxOffset) {
            return messages;
        }

        try (BufferedReader reader = Files.newBufferedReader(segmentPath)) {
            String line;
            while ((line = reader.readLine()) != null && messages.size() < maxMessages) {
                if (line.isEmpty()) continue;
                
                try {
                    String[] parts = line.split("\\|", 4);
                    if (parts.length >= 1) {
                        long offset = Long.parseLong(parts[0]);
                        if (offset >= fromOffset) {
                            Message message = Message.deserialize(line.getBytes(java.nio.charset.StandardCharsets.UTF_8), offset);
                            messages.add(message);
                        }
                    }
                } catch (Exception e) {
                    System.err.println("Error parsing message: " + e.getMessage());
                }
            }
        }
        
        return messages;
    }

    public boolean containsOffset(long offset) {
        return offset >= baseOffset && offset <= maxOffset;
    }

    public long getBaseOffset() {
        return baseOffset;
    }

    public long getMaxOffset() {
        return maxOffset;
    }

    public long getSize() {
        return size;
    }

    public Path getPath() {
        return segmentPath;
    }
}

