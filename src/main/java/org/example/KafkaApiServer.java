package org.example;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.io.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.stream.Collectors;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpExchange;

/**
 * HTTP REST API server for Mini Kafka
 */
public class KafkaApiServer {
    private final Broker broker;
    private final HttpServer server;
    private final Gson gson;
    private final int port;

    public KafkaApiServer(Broker broker, int port) throws IOException {
        this.broker = broker;
        this.port = port;
        this.gson = new Gson();
        this.server = HttpServer.create(new InetSocketAddress(port), 0);
        
        setupRoutes();
    }

    private void setupRoutes() {
        // Health check
        server.createContext("/health", this::handleHealth);
        
        // Admin API
        server.createContext("/admin/topics", this::handleTopics);
        server.createContext("/admin/topics/", this::handleTopicDetails);
        
        // Producer API
        server.createContext("/produce", this::handleProduce);
        server.createContext("/produce/", this::handleProduceWithTopic);
        
        // Consumer API
        server.createContext("/consume", this::handleConsume);
        
        // Offset management
        server.createContext("/offset", this::handleOffset);
        
        // Replica status API
        server.createContext("/replicas", this::handleReplicaStatus);
        server.createContext("/replicas/", this::handlePartitionReplicaStatus);
        
        server.setExecutor(null);
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        Map<String, Object> health = new HashMap<>();
        health.put("status", "healthy");
        health.put("topics", broker.listTopics().size());
        sendResponse(exchange, ApiResponse.success(health), 200);
    }

    private void handleTopics(HttpExchange exchange) throws IOException {
        if ("GET".equals(exchange.getRequestMethod())) {
            List<String> topics = broker.listTopics();
            sendResponse(exchange, ApiResponse.success(topics), 200);
        } else if ("POST".equals(exchange.getRequestMethod())) {
            handleCreateTopic(exchange);
        } else {
            sendResponse(exchange, ApiResponse.error("Method not allowed", 405), 405);
        }
    }

    private void handleCreateTopic(HttpExchange exchange) throws IOException {
        try {
            String body = getRequestBody(exchange);
            JsonObject json = JsonParser.parseString(body).getAsJsonObject();
            String name = json.get("name").getAsString();
            int partitions = json.has("partitions") ? json.get("partitions").getAsInt() : 3;
            int replicationFactor = json.has("replicationFactor") ? json.get("replicationFactor").getAsInt() : 1;
            
            broker.createTopic(name, partitions, replicationFactor);
            Map<String, Object> result = new HashMap<>();
            result.put("topic", name);
            result.put("partitions", partitions);
            result.put("replicationFactor", replicationFactor);
            sendResponse(exchange, ApiResponse.success("Topic created", result), 201);
        } catch (Exception e) {
            sendResponse(exchange, ApiResponse.error(e.getMessage(), 400), 400);
        }
    }

    private void handleTopicDetails(HttpExchange exchange) throws IOException {
        if (!"GET".equals(exchange.getRequestMethod())) {
            sendResponse(exchange, ApiResponse.error("Method not allowed", 405), 405);
            return;
        }

        String path = exchange.getRequestURI().getPath();
        String topicName = path.substring("/admin/topics/".length());
        
        Map<String, Object> metadata = broker.getTopicMetadata(topicName);
        if (metadata == null) {
            sendResponse(exchange, ApiResponse.error("Topic not found", 404), 404);
        } else {
            sendResponse(exchange, ApiResponse.success(metadata), 200);
        }
    }

    private void handleProduce(HttpExchange exchange) throws IOException {
        if (!"POST".equals(exchange.getRequestMethod())) {
            sendResponse(exchange, ApiResponse.error("Method not allowed", 405), 405);
            return;
        }

        try {
            String body = getRequestBody(exchange);
            JsonObject json = JsonParser.parseString(body).getAsJsonObject();
            String topic = json.get("topic").getAsString();
            String key = json.has("key") ? json.get("key").getAsString() : null;
            String value = json.get("value").getAsString();
            
            long offset = broker.produce(topic, key, value);
            
            Map<String, Object> result = new HashMap<>();
            result.put("topic", topic);
            result.put("offset", offset);
            result.put("partition", Math.abs((key != null ? key.hashCode() : 0) % 3)); // Simplified
            
            sendResponse(exchange, ApiResponse.success("Message produced", result), 200);
        } catch (Exception e) {
            sendResponse(exchange, ApiResponse.error(e.getMessage(), 400), 400);
        }
    }

    private void handleProduceWithTopic(HttpExchange exchange) throws IOException {
        if (!"POST".equals(exchange.getRequestMethod())) {
            sendResponse(exchange, ApiResponse.error("Method not allowed", 405), 405);
            return;
        }

        try {
            String path = exchange.getRequestURI().getPath();
            String topic = path.substring("/produce/".length());
            
            String body = getRequestBody(exchange);
            JsonObject json = JsonParser.parseString(body).getAsJsonObject();
            String key = json.has("key") ? json.get("key").getAsString() : null;
            String value = json.get("value").getAsString();
            
            long offset = broker.produce(topic, key, value);
            
            Map<String, Object> result = new HashMap<>();
            result.put("topic", topic);
            result.put("offset", offset);
            result.put("partition", Math.abs((key != null ? key.hashCode() : 0) % 3));
            
            sendResponse(exchange, ApiResponse.success("Message produced", result), 200);
        } catch (Exception e) {
            sendResponse(exchange, ApiResponse.error(e.getMessage(), 400), 400);
        }
    }

    private void handleConsume(HttpExchange exchange) throws IOException {
        if (!"GET".equals(exchange.getRequestMethod())) {
            sendResponse(exchange, ApiResponse.error("Method not allowed", 405), 405);
            return;
        }

        try {
            Map<String, String> params = parseQueryParams(exchange.getRequestURI().getQuery());
            String topic = params.get("topic");
            String groupId = params.getOrDefault("group", "default-group");
            int partition = params.containsKey("partition") ? Integer.parseInt(params.get("partition")) : 0;
            long offset = params.containsKey("offset") ? Long.parseLong(params.get("offset")) : -1; // -1 means use committed offset
            int maxMessages = params.containsKey("maxMessages") ? Integer.parseInt(params.get("maxMessages")) : 10;

            if (topic == null) {
                sendResponse(exchange, ApiResponse.error("Topic parameter required", 400), 400);
                return;
            }

            List<Message> messages = broker.consume(topic, groupId, partition, offset, maxMessages);
            
            List<Map<String, Object>> messageData = messages.stream().map(msg -> {
                Map<String, Object> m = new HashMap<>();
                m.put("offset", msg.getOffset());
                m.put("key", msg.getKey());
                m.put("value", msg.getValue());
                m.put("timestamp", msg.getTimestamp());
                return m;
            }).collect(Collectors.toList());
            
            Map<String, Object> result = new HashMap<>();
            result.put("messages", messageData);
            result.put("count", messages.size());
            
            // Auto-commit offset if messages were consumed
            if (!messages.isEmpty()) {
                Message lastMessage = messages.get(messages.size() - 1);
                broker.commitOffset(groupId, topic, partition, lastMessage.getOffset() + 1);
                result.put("nextOffset", lastMessage.getOffset() + 1);
            }

            sendResponse(exchange, ApiResponse.success(result), 200);
        } catch (Exception e) {
            sendResponse(exchange, ApiResponse.error(e.getMessage(), 400), 400);
        }
    }

    private void handleOffset(HttpExchange exchange) throws IOException {
        if ("POST".equals(exchange.getRequestMethod())) {
            // Commit offset
            try {
                String body = getRequestBody(exchange);
                JsonObject json = JsonParser.parseString(body).getAsJsonObject();
                String groupId = json.get("group").getAsString();
                String topic = json.get("topic").getAsString();
                int partition = json.get("partition").getAsInt();
                long offset = json.get("offset").getAsLong();
                
                broker.commitOffset(groupId, topic, partition, offset);
                sendResponse(exchange, ApiResponse.success("Offset committed"), 200);
            } catch (Exception e) {
                sendResponse(exchange, ApiResponse.error(e.getMessage(), 400), 400);
            }
        } else if ("GET".equals(exchange.getRequestMethod())) {
            // Get committed offset
            try {
                Map<String, String> params = parseQueryParams(exchange.getRequestURI().getQuery());
                String groupId = params.get("group");
                String topic = params.get("topic");
                int partition = params.containsKey("partition") ? Integer.parseInt(params.get("partition")) : 0;
                
                if (groupId == null || topic == null) {
                    sendResponse(exchange, ApiResponse.error("Group and topic parameters required", 400), 400);
                    return;
                }
                
                ConsumerGroup group = broker.getOrCreateConsumerGroup(groupId);
                long offset = group.getCommittedOffset(topic, partition);
                
                Map<String, Object> result = new HashMap<>();
                result.put("group", groupId);
                result.put("topic", topic);
                result.put("partition", partition);
                result.put("offset", offset);
                
                sendResponse(exchange, ApiResponse.success(result), 200);
            } catch (Exception e) {
                sendResponse(exchange, ApiResponse.error(e.getMessage(), 400), 400);
            }
        } else {
            sendResponse(exchange, ApiResponse.error("Method not allowed", 405), 405);
        }
    }

    private void handleReplicaStatus(HttpExchange exchange) throws IOException {
        if (!"GET".equals(exchange.getRequestMethod())) {
            sendResponse(exchange, ApiResponse.error("Method not allowed", 405), 405);
            return;
        }

        try {
            Map<String, String> params = parseQueryParams(exchange.getRequestURI().getQuery());
            String topicName = params.get("topic");

            if (topicName == null) {
                // Return replica status for all topics
                Map<String, Object> allStatuses = new HashMap<>();
                for (String topic : broker.listTopics()) {
                    Map<String, Object> metadata = broker.getTopicMetadata(topic);
                    if (metadata != null && metadata.containsKey("replicaStatus")) {
                        allStatuses.put(topic, metadata.get("replicaStatus"));
                    }
                }
                sendResponse(exchange, ApiResponse.success(allStatuses), 200);
            } else {
                // Return replica status for specific topic
                Map<String, Object> metadata = broker.getTopicMetadata(topicName);
                if (metadata == null) {
                    sendResponse(exchange, ApiResponse.error("Topic not found", 404), 404);
                } else {
                    Map<String, Object> result = new HashMap<>();
                    result.put("topic", topicName);
                    result.put("replicaStatus", metadata.get("replicaStatus"));
                    sendResponse(exchange, ApiResponse.success(result), 200);
                }
            }
        } catch (Exception e) {
            sendResponse(exchange, ApiResponse.error(e.getMessage(), 400), 400);
        }
    }

    private void handlePartitionReplicaStatus(HttpExchange exchange) throws IOException {
        if (!"GET".equals(exchange.getRequestMethod())) {
            sendResponse(exchange, ApiResponse.error("Method not allowed", 405), 405);
            return;
        }

        try {
            String path = exchange.getRequestURI().getPath();
            // Path format: /replicas/topicName/partitionId
            String[] parts = path.substring("/replicas/".length()).split("/");
            
            if (parts.length < 2) {
                sendResponse(exchange, ApiResponse.error("Invalid path. Expected: /replicas/{topic}/{partition}", 400), 400);
                return;
            }

            String topicName = parts[0];
            int partitionId = Integer.parseInt(parts[1]);

            Map<String, Object> metadata = broker.getTopicMetadata(topicName);
            if (metadata == null) {
                sendResponse(exchange, ApiResponse.error("Topic not found", 404), 404);
                return;
            }

            @SuppressWarnings("unchecked")
            Map<Integer, Map<String, Object>> replicaStatuses = (Map<Integer, Map<String, Object>>) metadata.get("replicaStatus");
            if (replicaStatuses == null || !replicaStatuses.containsKey(partitionId)) {
                sendResponse(exchange, ApiResponse.error("Partition " + partitionId + " not found", 404), 404);
                return;
            }

            Map<String, Object> result = new HashMap<>();
            result.put("topic", topicName);
            result.put("partition", partitionId);
            result.put("replicaStatus", replicaStatuses.get(partitionId));
            
            sendResponse(exchange, ApiResponse.success(result), 200);
        } catch (Exception e) {
            sendResponse(exchange, ApiResponse.error(e.getMessage(), 400), 400);
        }
    }

    private Map<String, String> parseQueryParams(String query) {
        Map<String, String> params = new HashMap<>();
        if (query != null && !query.isEmpty()) {
            String[] pairs = query.split("&");
            for (String pair : pairs) {
                String[] keyValue = pair.split("=", 2);
                if (keyValue.length == 2) {
                    params.put(keyValue[0], keyValue[1]);
                }
            }
        }
        return params;
    }

    private String getRequestBody(HttpExchange exchange) throws IOException {
        try (InputStream is = exchange.getRequestBody();
             BufferedReader reader = new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8))) {
            return reader.lines().collect(Collectors.joining("\n"));
        }
    }

    private void sendResponse(HttpExchange exchange, ApiResponse response, int statusCode) throws IOException {
        String jsonResponse = gson.toJson(response);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(statusCode, jsonResponse.getBytes(StandardCharsets.UTF_8).length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(jsonResponse.getBytes(StandardCharsets.UTF_8));
        }
    }

    public void start() {
        server.start();
        System.out.println("Mini Kafka API Server started on port " + port);
        System.out.println("Health check: http://localhost:" + port + "/health");
        System.out.println("Topics API: http://localhost:" + port + "/admin/topics");
        System.out.println("Produce API: http://localhost:" + port + "/produce");
        System.out.println("Consume API: http://localhost:" + port + "/consume");
        System.out.println("Replica Status API: http://localhost:" + port + "/replicas");
    }

    public void stop() {
        server.stop(0);
        System.out.println("Mini Kafka API Server stopped");
    }
}

