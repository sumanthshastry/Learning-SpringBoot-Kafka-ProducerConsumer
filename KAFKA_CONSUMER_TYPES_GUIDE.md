# Kafka Consumer Types and Consumption Patterns Guide

This guide demonstrates different ways to consume Kafka messages with various types and patterns in Spring Boot.

## Table of Contents
1. [Message Type Consumption](#message-type-consumption)
2. [Consumption Patterns](#consumption-patterns)
3. [Configuration Examples](#configuration-examples)
4. [Use Cases and Best Practices](#use-cases-and-best-practices)

---

## 1. Message Type Consumption

### 1.1 String Messages
**Use Case**: Simple text messages, logs, simple events

```java
@KafkaListener(topics = "string-topic", groupId = "string-consumer")
public void consumeString(String message) {
    log.info("Received: {}", message);
}
```

**Configuration**:
```yaml
spring:
  kafka:
    consumer:
      value-deserializer: org.apache.kafka.common.serialization.StringDeserializer
```

---

### 1.2 JSON Objects (Typed)
**Use Case**: Structured data with known schema (User, Order, etc.)

```java
@KafkaListener(topics = "user-events", groupId = "user-consumer")
public void consumeUser(User user) {
    log.info("Received user: {}", user.getId());
}
```

**Configuration**:
```yaml
spring:
  kafka:
    consumer:
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.value.default.type: com.example.models.User
        spring.json.trusted.packages: com.example.models
```

---

### 1.3 Generic JSON (as String)
**Use Case**: Dynamic JSON structure, multiple schemas, manual parsing

```java
@KafkaListener(topics = "json-topic", groupId = "json-consumer")
public void consumeJsonString(String jsonMessage) {
    ObjectMapper mapper = new ObjectMapper();
    JsonNode node = mapper.readTree(jsonMessage);
    // Parse as needed
}
```

---

### 1.4 Binary Data (Byte Array)
**Use Case**: Images, files, Avro, Protobuf, custom binary formats

```java
@KafkaListener(topics = "binary-topic", groupId = "binary-consumer")
public void consumeByteArray(byte[] data) {
    log.info("Received {} bytes", data.length);
    // Deserialize based on format
}
```

**Configuration**:
```yaml
spring:
  kafka:
    consumer:
      value-deserializer: org.apache.kafka.common.serialization.ByteArrayDeserializer
```

---

### 1.5 Avro Messages
**Use Case**: Schema evolution, efficient binary serialization

```java
@KafkaListener(topics = "avro-topic", groupId = "avro-consumer")
public void consumeAvro(SpecificRecordBase avroRecord) {
    log.info("Received Avro record: {}", avroRecord);
}
```

**Configuration**:
```yaml
spring:
  kafka:
    consumer:
      value-deserializer: io.confluent.kafka.serializers.KafkaAvroDeserializer
      properties:
        schema.registry.url: http://localhost:8081
```

---

### 1.6 Generic Event with Polymorphic Payload
**Use Case**: Event-driven architecture with different payload types

```java
@KafkaListener(topics = "events", groupId = "event-consumer")
public void consumeEvent(Event<Object> event) {
    switch (event.getEventType()) {
        case "USER_CREATED":
            User user = mapper.convertValue(event.getPayload(), User.class);
            break;
        case "ORDER_PLACED":
            Order order = mapper.convertValue(event.getPayload(), Order.class);
            break;
    }
}
```

---

## 2. Consumption Patterns

### 2.1 Basic Single Message Consumption
**Use Case**: Standard message processing

```java
@KafkaListener(topics = "topic-name", groupId = "consumer-group")
public void consume(User user) {
    processUser(user);
}
```

---

### 2.2 Consumption with Metadata
**Use Case**: Need partition, offset, timestamp, headers

```java
@KafkaListener(topics = "topic-name", groupId = "consumer-group")
public void consumeWithMetadata(ConsumerRecord<String, User> record) {
    log.info("Partition: {}, Offset: {}, Timestamp: {}", 
        record.partition(), record.offset(), record.timestamp());
    User user = record.value();
}
```

---

### 2.3 Batch Consumption
**Use Case**: High throughput, bulk processing, batch DB inserts

```java
@KafkaListener(topics = "topic-name", groupId = "batch-consumer")
public void consumeBatch(List<User> users) {
    log.info("Processing batch of {} users", users.size());
    userRepository.saveAll(users);
}
```

**Configuration**:
```yaml
spring:
  kafka:
    listener:
      type: batch
    consumer:
      max-poll-records: 500
```

---

### 2.4 Manual Acknowledgment
**Use Case**: Precise commit control, critical processing

```java
@KafkaListener(
    topics = "topic-name", 
    groupId = "manual-consumer",
    containerFactory = "manualAckKafkaListenerContainerFactory"
)
public void consumeWithManualAck(
        User user, 
        Acknowledgment acknowledgment) {
    try {
        processUser(user);
        acknowledgment.acknowledge(); // Commit offset
    } catch (Exception e) {
        // Don't acknowledge - will be reprocessed
    }
}
```

**Configuration**:
```yaml
spring:
  kafka:
    consumer:
      enable-auto-commit: false
    listener:
      ack-mode: manual
```

---

### 2.5 Concurrent Consumption
**Use Case**: High-volume topics, parallel processing

```java
@KafkaListener(
    topics = "topic-name", 
    groupId = "concurrent-consumer",
    concurrency = "3"
)
public void consumeConcurrently(User user) {
    log.info("Processing on thread: {}", Thread.currentThread().getName());
    processUser(user);
}
```

**Configuration**:
```yaml
spring:
  kafka:
    listener:
      concurrency: 3
```

---

### 2.6 Multiple Topics
**Use Case**: Aggregating related events

```java
@KafkaListener(
    topics = {"user-created", "user-updated", "user-deleted"},
    groupId = "multi-topic-consumer"
)
public void consumeMultipleTopics(
        User user,
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
    switch (topic) {
        case "user-created": handleCreate(user); break;
        case "user-updated": handleUpdate(user); break;
        case "user-deleted": handleDelete(user); break;
    }
}
```

---

### 2.7 Topic Pattern Matching
**Use Case**: Dynamic topics, multi-tenant applications

```java
@KafkaListener(
    topicPattern = "user-.*",
    groupId = "pattern-consumer"
)
public void consumePattern(
        User user,
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
    log.info("Received from topic: {}", topic);
}
```

---

### 2.8 Partition-Specific Consumption
**Use Case**: Ordered processing, partition-specific logic

```java
@KafkaListener(
    groupId = "partition-consumer",
    topicPartitions = @TopicPartition(
        topic = "topic-name",
        partitions = {"0", "1"}
    )
)
public void consumeFromPartitions(User user) {
    processUser(user);
}
```

---

### 2.9 Consumption with Custom Headers
**Use Case**: Correlation IDs, tracing, metadata

```java
@KafkaListener(topics = "topic-name", groupId = "header-consumer")
public void consumeWithHeaders(
        User user,
        @Header("correlation-id") String correlationId,
        @Header("source-system") String source,
        @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long timestamp) {
    
    log.info("Processing user {} from {} with correlation {}",
        user.getId(), source, correlationId);
}
```

---

### 2.10 Error Handling and Retry
**Use Case**: Transient failures, automatic retry

```java
@KafkaListener(topics = "topic-name", groupId = "retry-consumer")
public void consumeWithRetry(User user) {
    try {
        processUser(user);
    } catch (Exception e) {
        log.error("Processing failed, will retry", e);
        throw e; // Triggers retry mechanism
    }
}
```

**Configuration**:
```java
@Bean
public DefaultErrorHandler errorHandler() {
    BackOff fixedBackOff = new FixedBackOff(5000L, 3L); // 5s interval, 3 retries
    return new DefaultErrorHandler(fixedBackOff);
}
```

---

## 3. Configuration Examples

### 3.1 Multiple Container Factories

```java
@Configuration
public class KafkaConfig {
    
    // String consumer factory
    @Bean
    public ConsumerFactory<String, String> stringConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return new DefaultKafkaConsumerFactory<>(props);
    }
    
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> 
            stringKafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory = 
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(stringConsumerFactory());
        return factory;
    }
    
    // JSON consumer factory
    @Bean
    public ConsumerFactory<String, User> userConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, User.class);
        return new DefaultKafkaConsumerFactory<>(props);
    }
    
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, User> 
            userKafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, User> factory = 
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(userConsumerFactory());
        return factory;
    }
}
```

### 3.2 Using Specific Container Factory

```java
@KafkaListener(
    topics = "string-topic",
    groupId = "string-consumer",
    containerFactory = "stringKafkaListenerContainerFactory"
)
public void consumeString(String message) {
    log.info("Received: {}", message);
}

@KafkaListener(
    topics = "user-topic",
    groupId = "user-consumer",
    containerFactory = "userKafkaListenerContainerFactory"
)
public void consumeUser(User user) {
    log.info("Received: {}", user);
}
```

---

## 4. Use Cases and Best Practices

### When to Use Each Pattern

| Pattern | Use Case | Pros | Cons |
|---------|----------|------|------|
| **String** | Logs, simple events | Simple, flexible | Manual parsing needed |
| **JSON (Typed)** | Structured data | Type safety, automatic deserialization | Schema coupling |
| **Avro** | Schema evolution | Backward compatibility, compact | Schema registry needed |
| **Batch** | High throughput | Better performance | Delayed processing |
| **Manual Ack** | Critical processing | Precise control | More complex |
| **Concurrent** | High volume | Better throughput | No ordering guarantee |
| **Pattern Matching** | Dynamic topics | Flexible | Can match unintended topics |

### Best Practices

1. **Choose the Right Deserializer**
   - String: Simple messages, manual parsing
   - JSON: Structured data, known schema
   - Avro: Schema evolution requirements
   - Byte Array: Binary data, custom formats

2. **Error Handling**
   - Always implement proper error handling
   - Use Dead Letter Queue (DLQ) for failed messages
   - Configure retry policies appropriately

3. **Performance Optimization**
   - Use batch consumption for high throughput
   - Enable concurrent processing for parallel execution
   - Tune `max.poll.records` and `fetch.min.bytes`

4. **Monitoring**
   - Track consumer lag
   - Monitor processing time
   - Log partition and offset information

5. **Idempotency**
   - Design consumers to handle duplicate messages
   - Use message IDs for deduplication
   - Implement idempotent processing logic

---

## Quick Reference: Listener Annotations

```java
// Basic
@KafkaListener(topics = "topic", groupId = "group")

// Multiple topics
@KafkaListener(topics = {"topic1", "topic2"}, groupId = "group")

// Pattern
@KafkaListener(topicPattern = "topic-.*", groupId = "group")

// Specific partitions
@KafkaListener(
    topicPartitions = @TopicPartition(topic = "topic", partitions = {"0", "1"}),
    groupId = "group"
)

// With container factory
@KafkaListener(
    topics = "topic",
    groupId = "group",
    containerFactory = "customFactory"
)

// Concurrent
@KafkaListener(
    topics = "topic",
    groupId = "group",
    concurrency = "3"
)
```

---

## Testing Your Consumers

### Unit Testing
```java
@SpringBootTest
class ConsumerTest {
    
    @Autowired
    private KafkaTemplate<String, User> kafkaTemplate;
    
    @Test
    void testConsumer() throws Exception {
        User user = new User("1", "Test", "test@example.com", System.currentTimeMillis());
        kafkaTemplate.send("test-topic", user).get();
        
        // Verify consumer processed the message
        Thread.sleep(1000);
        // Assert expected behavior
    }
}
```

### Integration Testing with Embedded Kafka
```java
@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"test-topic"})
class IntegrationTest {
    
    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;
    
    @Test
    void testKafkaConsumer() {
        // Test your consumer
    }
}
```

---

## References

- [Spring Kafka Documentation](https://docs.spring.io/spring-kafka/reference/html/)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- Code examples in: `AdvancedKafkaConsumerExamples.java`
- Configuration examples in: `MultiTypeKafkaConfig.java`

