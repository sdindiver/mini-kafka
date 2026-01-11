package org.example;

import java.io.IOException;

/**
 * Main entry point for Mini Kafka
 */
public class Main {
    private static final String DEFAULT_DATA_DIR = "kafka-data";
    private static final int DEFAULT_PORT = 8080;
    private static final int DEFAULT_PARTITIONS = 3;
    private static final int DEFAULT_REPLICATION_FACTOR = 1;
    private static final int DEFAULT_BROKER_ID = 0;

    public static void main(String[] args) {
        // Parse command line arguments
        String dataDir = DEFAULT_DATA_DIR;
        int port = DEFAULT_PORT;
        int partitions = DEFAULT_PARTITIONS;
        int replicationFactor = DEFAULT_REPLICATION_FACTOR;
        int brokerId = DEFAULT_BROKER_ID;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--data-dir":
                    if (i + 1 < args.length) {
                        dataDir = args[++i];
                    }
                    break;
                case "--port":
                    if (i + 1 < args.length) {
                        port = Integer.parseInt(args[++i]);
                    }
                    break;
                case "--partitions":
                    if (i + 1 < args.length) {
                        partitions = Integer.parseInt(args[++i]);
                    }
                    break;
                case "--replication-factor":
                    if (i + 1 < args.length) {
                        replicationFactor = Integer.parseInt(args[++i]);
                    }
                    break;
                case "--broker-id":
                    if (i + 1 < args.length) {
                        brokerId = Integer.parseInt(args[++i]);
                    }
                    break;
                case "--help":
                    printUsage();
                    return;
                default:
                    System.err.println("Unknown option: " + args[i]);
                    printUsage();
                    return;
            }
        }

        try {
            System.out.println("Starting Mini Kafka...");
            System.out.println("Data directory: " + dataDir);
            System.out.println("Port: " + port);
            System.out.println("Default partitions: " + partitions);
            System.out.println("Default replication factor: " + replicationFactor);
            System.out.println("Broker ID: " + brokerId);

            // Create broker
            Broker broker = new Broker(dataDir, partitions, replicationFactor, brokerId);

            // Create and start API server
            KafkaApiServer apiServer = new KafkaApiServer(broker, port);
            apiServer.start();

            // Add shutdown hook
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                System.out.println("\nShutting down Mini Kafka...");
                apiServer.stop();
                System.out.println("Mini Kafka stopped.");
            }));

            // Keep the main thread alive
            System.out.println("Mini Kafka is running. Press Ctrl+C to stop.");
            Thread.currentThread().join();

        } catch (IOException e) {
            System.err.println("Failed to start Mini Kafka: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        } catch (InterruptedException e) {
            System.out.println("Mini Kafka interrupted.");
            Thread.currentThread().interrupt();
        }
    }

    private static void printUsage() {
        System.out.println("Usage: java -jar mini-kafka.jar [options]");
        System.out.println("Options:");
        System.out.println("  --data-dir <dir>            Data directory (default: kafka-data)");
        System.out.println("  --port <port>               Server port (default: 8080)");
        System.out.println("  --partitions <num>          Default number of partitions (default: 3)");
        System.out.println("  --replication-factor <num>  Default replication factor (default: 1)");
        System.out.println("  --broker-id <id>            Broker ID (default: 0)");
        System.out.println("  --help                      Show this help message");
    }
}
