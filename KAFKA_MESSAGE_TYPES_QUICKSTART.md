# Kafka Message Types - Quick Start Guide

This is a quick reference for consuming different types of Kafka messages in your Spring Boot application.

## 📋 Table of Contents

- [Quick Setup](#quick-setup)
- [Message Types at a Glance](#message-types-at-a-glance)
- [Common Patterns](#common-patterns)
- [Testing Your Consumers](#testing-your-consumers)
- [Configuration Checklist](#configuration-checklist)

---

## 🚀 Quick Setup

### 1. Add Dependencies (build.gradle)

```gradle
dependencies {
    implementation 'org.springframework.boot:spring-boot-starter-web'
    implementation 'org.springframework.kafka:spring-kafka'
    implementation 'org.springframework.boot:spring-boot-starter-validation'
    
    // For JSON support
    implementation 'com.fasterxml.jackson.core:jackson-databind'
    
    // For Avro (optional)
    // implementation 'io.confluent:kafka-avro-serializer:7.4.0'
}
```

### 2. Basic Configuration (application.yaml)

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    
    consumer:
      group-id: my-consumer-group
      auto-offset-reset: earliest
      enable-auto-commit: true
      
    producer:
      acks: all
      retries: 3
```

---

## 📦 Message Types at a Glance

### 1. String Messages

**When to use**: Logs, simple text messages, JSON strings

```java
@KafkaListener(topics = "string-topic", groupId = "string-group")
public void consumeString(String message) {
    System.out.println("Received: " + message);
}
```

**Test Command**:
```bash
curl -X POST http://localhost:8080/api/test/string \
  -H "Content-Type: text/plain" \
  -d "Hello Kafka"
```

---

### 2. JSON Objects (User)

**When to use**: Structured data with known schema

```java
@KafkaListener(topics = "user-events", groupId = "user-group")
public void consumeUser(User user) {
    System.out.println("User: " + user.getId() + " - " + user.getName());
}
```

**Test Command**:
```bash
curl -X POST http://localhost:8080/api/test/user \
  -H "Content-Type: application/json" \
  -d '{
    "name": "John Doe",
    "email": "john@example.com"
  }'
```

**Or generate sample**:
```bash
curl -X POST http://localhost:8080/api/test/generate/user
```

---

### 3. Complex Objects (Order)

**When to use**: Complex business entities with nested data

```java
@KafkaListener(topics = "order-events", groupId = "order-group")
public void consumeOrder(Order order) {
    System.out.println("Order: " + order.getOrderId() + 
                       " Total: " + order.getTotalAmount());
}
```

**Test Command**:
```bash
curl -X POST http://localhost:8080/api/test/generate/order
```

---

### 4. Generic Events

**When to use**: Event-driven architecture with various payloads

```java
@KafkaListener(topics = "events", groupId = "event-group")
public void consumeEvent(Event<?> event) {
    System.out.println("Event Type: " + event.getEventType());
    // Process based on event type
}
```

**Test Command**:
```bash
curl -X POST http://localhost:8080/api/test/generate/event?eventType=USER_CREATED
```

---

### 5. Binary Data

**When to use**: Images, files, Avro, Protobuf

```java
@KafkaListener(topics = "binary-topic", groupId = "binary-group")
public void consumeBinary(byte[] data) {
    System.out.println("Received " + data.length + " bytes");
}
```

---

## 🔄 Common Patterns

### Pattern 1: With Metadata (Partition, Offset, Timestamp)

```java
@KafkaListener(topics = "topic-name", groupId = "metadata-group")
public void consume(
    @Payload User user,
    @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
    @Header(KafkaHeaders.OFFSET) long offset,
    @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long timestamp) {
    
    System.out.printf("User from partition %d, offset %d at %d%n", 
                      partition, offset, timestamp);
}
```

---

### Pattern 2: Batch Processing

**Configuration**:
```yaml
spring:
  kafka:
    listener:
      type: batch
    consumer:
      max-poll-records: 100
```

**Consumer**:
```java
@KafkaListener(topics = "topic-name", groupId = "batch-group")
public void consumeBatch(List<User> users) {
    System.out.println("Processing " + users.size() + " users");
    // Bulk insert to database
}
```

---

### Pattern 3: Manual Acknowledgment

**Configuration**:
```yaml
spring:
  kafka:
    consumer:
      enable-auto-commit: false
    listener:
      ack-mode: manual
```

**Consumer**:
```java
@KafkaListener(topics = "topic-name", groupId = "manual-group")
public void consume(User user, Acknowledgment ack) {
    try {
        processUser(user);
        ack.acknowledge(); // Commit offset only on success
    } catch (Exception e) {
        // Don't acknowledge - will be reprocessed
        log.error("Processing failed", e);
    }
}
```

---

### Pattern 4: Multiple Topics

```java
@KafkaListener(
    topics = {"user-created", "user-updated", "user-deleted"},
    groupId = "multi-topic-group"
)
public void consume(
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

### Pattern 5: Topic Pattern Matching

```java
@KafkaListener(
    topicPattern = "user-.*",
    groupId = "pattern-group"
)
public void consume(User user,
    @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
    
    System.out.println("From topic: " + topic);
    processUser(user);
}
```

---

### Pattern 6: Concurrent Processing

**Configuration**:
```yaml
spring:
  kafka:
    listener:
      concurrency: 3
```

**Consumer**:
```java
@KafkaListener(
    topics = "topic-name",
    groupId = "concurrent-group",
    concurrency = "3"
)
public void consume(User user) {
    System.out.println("Thread: " + Thread.currentThread().getName());
    processUser(user);
}
```

---

## 🧪 Testing Your Consumers

### Quick Test Endpoints

The project includes a test controller at `/api/test` with these endpoints:

1. **Generate Sample User**:
   ```bash
   curl -X POST http://localhost:8080/api/test/generate/user
   ```

2. **Generate Sample Order**:
   ```bash
   curl -X POST http://localhost:8080/api/test/generate/order
   ```

3. **Generate Sample Event**:
   ```bash
   curl -X POST http://localhost:8080/api/test/generate/event
   ```

4. **Bulk Generate (100 users)**:
   ```bash
   curl -X POST http://localhost:8080/api/test/bulk/users?count=100
   ```

5. **Send Custom User**:
   ```bash
   curl -X POST http://localhost:8080/api/test/user \
     -H "Content-Type: application/json" \
     -d '{
       "name": "John Doe",
       "email": "john@example.com"
     }'
   ```

---

## ✅ Configuration Checklist

### For String Messages

- [ ] Consumer deserializer: `StringDeserializer`
- [ ] Producer serializer: `StringSerializer`

### For JSON Objects

- [ ] Consumer deserializer: `JsonDeserializer`
- [ ] Producer serializer: `JsonSerializer`
- [ ] Set trusted packages:
  ```yaml
  spring.json.trusted.packages: com.shastry.learning.kafka.ProducerConsumer.models
  ```
- [ ] Set default type (optional):
  ```yaml
  spring.json.value.default.type: com.example.models.User
  ```

### For Batch Processing

- [ ] Set listener type to batch:
  ```yaml
  spring.kafka.listener.type: batch
  ```
- [ ] Configure max poll records:
  ```yaml
  spring.kafka.consumer.max-poll-records: 100
  ```

### For Manual Acknowledgment

- [ ] Disable auto-commit:
  ```yaml
  spring.kafka.consumer.enable-auto-commit: false
  ```
- [ ] Set ack mode to manual:
  ```yaml
  spring.kafka.listener.ack-mode: manual
  ```

### For Concurrent Processing

- [ ] Set concurrency level:
  ```yaml
  spring.kafka.listener.concurrency: 3
  ```
- [ ] Ensure enough partitions (concurrency ≤ partitions)

---

## 🎯 Quick Decision Tree

```
What type of message?
├─ Simple text/logs
│  └─ Use String consumer
├─ Structured data (known schema)
│  └─ Use JSON consumer (typed)
├─ Variable schema
│  └─ Use String consumer + manual JSON parsing
├─ Binary data (images, files)
│  └─ Use byte[] consumer
└─ Schema evolution required
   └─ Use Avro consumer

How to process?
├─ One-by-one
│  └─ Use single message consumer
├─ In batches
│  └─ Use batch consumer
├─ High volume (parallel)
│  └─ Use concurrent consumer
└─ Critical (need control)
   └─ Use manual acknowledgment
```

---

## 📚 File Reference

| File | Purpose |
|------|---------|
| `AdvancedKafkaConsumerExamples.java` | 14 different consumption patterns with examples |
| `TypedConsumerExamples.java` | Ready-to-use consumers for different types |
| `MultiTypeKafkaConfig.java` | Configuration for multiple message types |
| `MultiTypeKafkaProducerService.java` | Producers for different message types |
| `TestController.java` | REST API to test different message types |
| `KAFKA_CONSUMER_TYPES_GUIDE.md` | Comprehensive guide with details |

---

## 🚦 Quick Start Steps

1. **Choose your message type** (String, JSON, etc.)
2. **Pick a consumption pattern** (single, batch, concurrent, etc.)
3. **Configure** appropriate deserializer and settings
4. **Implement** consumer method with `@KafkaListener`
5. **Test** using provided endpoints or manual produce

---

## 💡 Pro Tips

1. **Start Simple**: Begin with String consumers, move to JSON as needed
2. **Error Handling**: Always wrap processing in try-catch
3. **Idempotency**: Design consumers to handle duplicates
4. **Monitoring**: Log partition, offset, and processing time
5. **Testing**: Use embedded Kafka for integration tests

---

## 📖 Need More Details?

See `KAFKA_CONSUMER_TYPES_GUIDE.md` for:
- Detailed explanations
- Use cases and best practices
- Configuration examples
- Error handling strategies
- Testing approaches

---

## 🎓 Example Usage

**To activate a consumer from the examples:**

1. Open `TypedConsumerExamples.java` or `AdvancedKafkaConsumerExamples.java`
2. Uncomment the `@KafkaListener` annotation on the method you want to use
3. Configure the topic and group-id as needed
4. Ensure your `application.yaml` has the right deserializer settings
5. Run the application
6. Test using the provided endpoints

**Example**:
```java
// In TypedConsumerExamples.java, uncomment this:
@KafkaListener(
    topics = "user-events",
    groupId = "user-consumer-group",
    containerFactory = "userKafkaListenerContainerFactory"
)
public void consumeUser(@Payload User user) {
    log.info("👤 Received user: {}", user.getName());
    processUser(user);
}
```

Then test:
```bash
curl -X POST http://localhost:8080/api/test/generate/user
```

Check your logs to see the consumer in action! 🎉

