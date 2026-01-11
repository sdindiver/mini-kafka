# Mini Kafka

A simplified implementation of Apache Kafka with core features including leader-follower replication support.

## Features

### Core Features
- ✅ **Topics and Partitions**: Create topics with configurable number of partitions
- ✅ **Producer API**: Send messages to topics with optional keys
- ✅ **Consumer API**: Read messages from topics with offset tracking
- ✅ **Consumer Groups**: Manage offsets for consumer groups
- ✅ **Persistent Storage**: Messages are persisted to disk using log segments
- ✅ **HTTP REST API**: Full REST API for all operations

### Replication Features
- ✅ **Leader-Follower Replication**: Each partition has one leader and N-1 followers
- ✅ **Replication Factor**: Configurable replication factor for topics (default: 1)
- ✅ **Automatic Replication**: Followers automatically sync from leader every 1 second
- ✅ **Leader Election**: Automatic leader election when leader fails
- ✅ **High Watermark**: Track committed offsets across replicas
- ✅ **Replica Status API**: Monitor replica health and status

## Building

```bash
./gradlew build
```

Or on Windows:
```bash
gradlew.bat build
```

## Running

```bash
java -jar build/libs/mini-kafka-1.0-SNAPSHOT.jar [options]
```

### Options

- `--data-dir <dir>`: Data directory (default: kafka-data)
- `--port <port>`: Server port (default: 8080)
- `--partitions <num>`: Default number of partitions (default: 3)
- `--replication-factor <num>`: Default replication factor (default: 1)
- `--broker-id <id>`: Broker ID (default: 0)
- `--help`: Show help message

### Example

```bash
java -jar mini-kafka.jar --port 8080 --replication-factor 3
```

## API Endpoints

### Health Check
```
GET /health
```

### Topic Management

**List Topics**
```
GET /admin/topics
```

**Create Topic**
```
POST /admin/topics
Content-Type: application/json

{
  "name": "my-topic",
  "partitions": 3,
  "replicationFactor": 2
}
```

**Get Topic Details**
```
GET /admin/topics/{topicName}
```

### Producer API

**Produce Message**
```
POST /produce
Content-Type: application/json

{
  "topic": "my-topic",
  "key": "my-key",
  "value": "my message"
}

# Or produce to specific topic
POST /produce/{topicName}
Content-Type: application/json

{
  "key": "my-key",
  "value": "my message"
}
```

### Consumer API

**Consume Messages**
```
GET /consume?topic=my-topic&group=my-group&partition=0&offset=-1&maxMessages=10

# Query Parameters:
# - topic: Topic name (required)
# - group: Consumer group ID (default: default-group)
# - partition: Partition ID (default: 0)
# - offset: Starting offset (-1 = use committed offset, default: -1)
# - maxMessages: Maximum messages to return (default: 10)
```

### Offset Management

**Commit Offset**
```
POST /offset
Content-Type: application/json

{
  "group": "my-group",
  "topic": "my-topic",
  "partition": 0,
  "offset": 100
}
```

**Get Committed Offset**
```
GET /offset?group=my-group&topic=my-topic&partition=0
```

### Replica Status

**Get All Replica Statuses**
```
GET /replicas

# Or for specific topic
GET /replicas?topic=my-topic
```

**Get Partition Replica Status**
```
GET /replicas/{topicName}/{partitionId}
```

Response includes:
- Leader replica ID
- Leader offset
- High watermark
- All replica statuses (role, offset, high watermark)

## Replication Details

### How Replication Works

1. **Leader**: One replica is elected as leader for each partition
   - Leaders handle all writes (produces)
   - Leaders handle all reads (consumes)
   - Leaders coordinate with followers

2. **Followers**: Other replicas are followers
   - Followers fetch messages from leader
   - Followers sync automatically every 1 second
   - Followers maintain their own copy of the log

3. **Replication Sync**:
   - Background task runs every 1 second
   - Each follower fetches messages from leader starting at its current offset
   - Messages are replicated with the same offsets as leader
   - High watermark is updated based on follower progress

4. **Leader Election**:
   - If leader becomes unavailable, a new leader is elected
   - New leader is chosen based on highest offset (most up-to-date replica)
   - Old leader is demoted to follower

5. **High Watermark**:
   - Represents the last committed offset
   - Updated based on follower acknowledgments
   - Used to determine what data is safely replicated

### Replication Factor

- Replication factor determines how many copies of each partition exist
- Example: Replication factor of 3 means 1 leader + 2 followers
- Minimum: 1 (no replication, just leader)
- Recommended: 3+ for production (tolerates 1-2 failures)

## Architecture

### Components

- **Broker**: Main server managing topics, partitions, and consumer groups
- **Topic**: Container for partitions with replication support
- **PartitionReplicas**: Manages leader and followers for a partition
- **Replica**: Represents a single replica (leader or follower) with its own Partition
- **Partition**: Storage for messages in log segments
- **LogSegment**: Disk-backed log file segment
- **ConsumerGroup**: Manages offsets for consumer groups
- **KafkaApiServer**: HTTP REST API server

### Data Storage

- Data is stored in `{dataDir}/{topicName}/{partitionId}/` directories
- Each replica has its own data directory: `{dataDir}-replica-{id}/{topicName}/{partitionId}/`
- Log segments are stored as `{offset}.log` files
- Maximum segment size: 1MB (configurable)

## Example Usage

### 1. Start the server
```bash
java -jar mini-kafka.jar --port 8080 --replication-factor 3
```

### 2. Create a topic with replication
```bash
curl -X POST http://localhost:8080/admin/topics \
  -H "Content-Type: application/json" \
  -d '{"name": "test-topic", "partitions": 3, "replicationFactor": 2}'
```

### 3. Produce messages
```bash
curl -X POST http://localhost:8080/produce \
  -H "Content-Type: application/json" \
  -d '{"topic": "test-topic", "key": "key1", "value": "Hello Kafka"}'
```

### 4. Consume messages
```bash
curl "http://localhost:8080/consume?topic=test-topic&group=my-group&partition=0&maxMessages=10"
```

### 5. Check replica status
```bash
curl "http://localhost:8080/replicas?topic=test-topic"
```

## Limitations

This is a simplified implementation and does not include:

- Multi-broker cluster (all replicas are on the same broker)
- Network replication (replicas are local only)
- Zookeeper/KRaft for coordination (leader election is simplified)
- Advanced producer/consumer features (acks, batch processing, etc.)
- Compression
- Encryption
- Authentication/Authorization
- Schema registry
- Connect API
- Streams API

## Future Enhancements

- Multi-broker support with network replication
- Configurable replication sync intervals
- ISR (In-Sync Replicas) tracking
- Configurable acks for producers
- Batch processing
- Compression support

## Producer Flow (Real-time)

```mermaid
sequenceDiagram
    participant App as Application
    participant Producer as ProducerClient
    participant Broker as Broker
    participant Topic as Topic
    participant Part as Partition (Leader)
    participant Segment as LogSegment (Disk)

    App->>Producer: send(key, value)
    Producer->>Broker: produce(topic, key, value)
    Broker->>Topic: select partition by key
    Topic->>Part: append(Message)
    Part->>Segment: write record at nextOffset
    Segment-->>Part: ack write
    Part-->>Topic: return offset
    Topic-->>Broker: offset
    Broker-->>Producer: offset
    Producer-->>App: CompletableFuture<offset>
```

- Partition maintains `nextOffset` and appends to the active LogSegment.
- When the current segment reaches max size, a new segment file is created.

## Consumer Flow (Real-time)

```mermaid
sequenceDiagram
    participant App as Application
    participant Consumer as ConsumerClient
    participant Broker as Broker
    participant Group as ConsumerGroup
    participant Topic as Topic
    participant Part as Partition (Leader)
    participant Segment as LogSegment (Disk)

    App->>Consumer: subscribe(topic)
    loop poll()
        Consumer->>Broker: getTopicMetadata(topic)
        Broker-->>Consumer: partitions + partitionOffsets
        Consumer->>Group: get committed offset (topic, partition)
        alt committed exists
            Consumer->>Broker: consume(topic, group, partition, committed, max)
        else auto-offset-reset
            opt earliest
                Consumer->>Broker: consume(..., offset=0, max)
            end
            opt latest
                Consumer->>Broker: consume(..., offset=endOffset, max)
            end
        end
        Broker->>Topic: route to partition leader
        Topic->>Part: read(offset, max)
        Part->>Segment: read records from offset
        Segment-->>Part: messages
        Part-->>Topic: messages
        Topic-->>Broker: messages
        Broker-->>Consumer: messages
        Consumer->>Group: commit(msg.offset + 1)
        Consumer-->>App: batch of messages
    end
```

- Reads are served by the leader partition, which scans the relevant LogSegment(s) starting at the requested offset.
- Offsets are monotonically increasing across segments; the partition tracks `nextOffset` and segment boundaries.

## AutoOffsetReset: earliest vs latest

AutoOffsetReset controls where a consumer starts reading when there is no previously committed offset for its group on a given topic partition.

- earliest: Start at offset 0 (the beginning of the log). The consumer will read all existing records.
- latest: Start at the end (the next offset after the last message). The consumer will only read new records produced after it starts.

Decision flow per partition during the first poll:
- If the consumer group has a committed offset: start at that committed offset.
- Else if AutoOffsetReset = earliest: start at 0.
- Else if AutoOffsetReset = latest: start at the partition’s end offset (from `Broker.getTopicMetadata(topic).partitionOffsets`).

### When do you need to specify AutoOffsetReset?

- You specify AutoOffsetReset on the `ConsumerClient` constructor to define the fallback starting point only when there is no committed offset for your consumer group.
- If a committed offset exists, it always takes precedence and AutoOffsetReset is not used for that partition.
- If you pass an explicit starting offset (e.g., via a custom API), that explicit value overrides both the committed offset and AutoOffsetReset.

### Is it automatic?

- Committed offset usage is automatic: if your group has a committed offset, the consumer starts there.
- The fallback policy (earliest vs latest) is configurable, not automatic: you pick one via `AutoOffsetReset` in `ConsumerClient`.
- REST API note: using `offset=-1` means "use the committed offset". If no committed offset exists, the REST endpoint does not apply AutoOffsetReset; you should pass a concrete offset (0 for earliest or `endOffset` for latest), or prefer using `ConsumerClient` which applies AutoOffsetReset automatically when no commit exists.

### Example usage

```java
Broker broker = new Broker("data", 3, 1, 0);
String topic = "events";
String group = "analytics";

// Producer
ProducerClient producer = new ProducerClient(broker, topic);
producer.send("k1", "v1").join();
producer.send("k2", "v2").join();

// Consumer: start from latest (skip existing, read only new)
ConsumerClient latestConsumer = new ConsumerClient(
    broker, group, ConsumerClient.AutoOffsetReset.latest, 50, 50
);
latestConsumer.subscribe(topic);
latestConsumer.poll(); // returns empty because it starts after existing records
producer.send("k3", "v3").join();
List<Message> latestBatch = latestConsumer.poll(); // reads k3/v3

// Consumer: start from earliest (read all existing)
ConsumerClient earliestConsumer = new ConsumerClient(
    broker, group + "-earliest", ConsumerClient.AutoOffsetReset.earliest, 50, 50
);
earliestConsumer.subscribe(topic);
List<Message> allBatch = earliestConsumer.poll(); // reads k1/v1, k2/v2, k3/v3
```

## Real-world use cases for AutoOffsetReset

Choose earliest when:
- You’re deploying a new consumer to backfill historical data (analytics, ETL) and want to process all existing events.
- A consumer group was deleted or lost its offsets and you need to replay the entire topic from the beginning.
- You’re testing/debugging and want to re-read everything deterministically.

Choose latest when:
- You’re deploying a real-time service that only cares about new events (notifications, streaming processors) and shouldn’t reprocess old data.
- You’re rolling out a new consumer and don’t want a historical backlog spike; start clean from new events.
- Offsets were accidentally lost but replaying the past would cause duplicate side effects—start from now.

Operational patterns:
- Staging/Backfill consumers typically run with earliest, then switch to latest once caught up.
- For idempotent processors, earliest is safer to ensure no gaps; for non-idempotent sinks (emails, payments), latest avoids duplicates after offset loss.
- If you have a DLQ or compaction and only want currently relevant state, latest can be paired with compacted topics.

