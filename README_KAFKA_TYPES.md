# Different Ways to Consume Kafka Messages with Different Types

## 🎉 Overview

This project now demonstrates **14+ different ways** to consume Kafka messages with **multiple message types** in Spring Boot.

## 📚 What You'll Find Here

### 1. Message Types Covered

| Type | Description | Use Case |
|------|-------------|----------|
| **String** | Plain text messages | Logs, simple events, text processing |
| **JSON Objects** | Typed Java objects (User, Order) | Structured business data |
| **Generic Events** | Polymorphic event wrappers | Event-driven architecture |
| **Byte Arrays** | Binary data | Images, files, Avro, Protobuf |
| **ConsumerRecord** | Full Kafka record with metadata | Need partition, offset, headers |
| **Batches** | Multiple messages at once | High throughput processing |

### 2. Consumption Patterns Covered

1. ✅ **Single Message** - Standard processing
2. ✅ **With Metadata** - Access partition, offset, timestamp
3. ✅ **Batch Processing** - Process multiple messages
4. ✅ **Manual Acknowledgment** - Control offset commits
5. ✅ **Concurrent Processing** - Parallel consumption
6. ✅ **Multiple Topics** - Subscribe to several topics
7. ✅ **Topic Pattern Matching** - Regex-based subscription
8. ✅ **Partition-Specific** - Consume from specific partitions
9. ✅ **With Custom Headers** - Access message headers
10. ✅ **Error Handling** - Automatic retry
11. ✅ **Message Filtering** - Filter at consumer level
12. ✅ **Generic/Polymorphic** - Handle various types
13. ✅ **Binary Data** - Non-text formats
14. ✅ **Batch + Manual Ack** - Combined approach

## 🚀 Quick Start (5 Minutes)

### Step 1: Start Kafka

```bash
# If using Kubernetes
kubectl apply -f k8s/

# If using Docker Compose (create docker-compose.yml)
docker-compose up -d
```

### Step 2: Run the Application

```bash
./gradlew bootRun
```

### Step 3: Activate a Consumer

Open `src/main/java/com/shastry/learning/kafka/ProducerConsumer/service/TypedConsumerExamples.java`

Uncomment any consumer, for example:

```java
@KafkaListener(topics = "user-events", groupId = "user-consumer")
public void consumeUser(User user) {
    log.info("👤 Received user: {}", user.getName());
    processUser(user);
}
```

### Step 4: Test It

```bash
# Generate a sample user
curl -X POST http://localhost:8080/api/test/generate/user

# Or send custom data
curl -X POST http://localhost:8080/api/test/user \
  -H "Content-Type: application/json" \
  -d '{"name": "Jane Doe", "email": "jane@example.com"}'
```

### Step 5: See It Work

Check your application logs - you should see:

```
👤 Received user: Jane Doe
Processing user: id=..., name=Jane Doe
```

**That's it!** You're consuming Kafka messages! 🎊

## 📖 Documentation Structure

We've created comprehensive documentation for you:

### For Quick Start
📘 **`KAFKA_MESSAGE_TYPES_QUICKSTART.md`**
- Quick setup (5 minutes)
- Message types at a glance
- Common patterns
- Quick test commands
- Decision tree

### For Deep Dive
📗 **`KAFKA_CONSUMER_TYPES_GUIDE.md`**
- Detailed explanations
- Complete configuration examples
- Use cases and best practices
- Performance tuning
- Testing strategies

### For Overview
📙 **`KAFKA_TYPES_SUMMARY.md`**
- What's included
- Navigation guide
- Common scenarios
- Code templates

### For API Testing
📕 **`API_EXAMPLES.md`** (updated)
- All test endpoints
- Load testing examples
- Extended test scripts

## 🗂️ Project Structure

```
src/main/java/.../
├── models/
│   ├── User.java              # User model (existing)
│   ├── Order.java             # NEW: Order model with nested items
│   └── Event.java             # NEW: Generic event wrapper
│
├── service/
│   ├── KafkaConsumerService.java          # Your original consumer
│   ├── KafkaProducerService.java          # Your original producer
│   ├── AdvancedKafkaConsumerExamples.java # NEW: 14 patterns
│   ├── TypedConsumerExamples.java         # NEW: Ready-to-use
│   └── MultiTypeKafkaProducerService.java # NEW: Multi-type producer
│
├── config/
│   └── MultiTypeKafkaConfig.java          # NEW: Complete config
│
└── controller/
    ├── UserController.java    # Your original controller
    └── TestController.java    # NEW: Test endpoints

Documentation/
├── KAFKA_MESSAGE_TYPES_QUICKSTART.md    # Quick start guide
├── KAFKA_CONSUMER_TYPES_GUIDE.md        # Comprehensive guide
├── KAFKA_TYPES_SUMMARY.md               # Overview
├── API_EXAMPLES.md                      # Updated with new endpoints
└── README_KAFKA_TYPES.md                # This file
```

## 🎯 Common Use Cases

### Use Case 1: Simple Event Processing

**Need**: Process user events one by one

**Solution**:
```java
@KafkaListener(topics = "user-events", groupId = "user-group")
public void consume(User user) {
    processUser(user);
}
```

**Test**:
```bash
curl -X POST http://localhost:8080/api/test/generate/user
```

---

### Use Case 2: High Throughput Processing

**Need**: Process thousands of messages per second

**Solution**:
```java
@KafkaListener(topics = "user-events", groupId = "batch-group")
public void consumeBatch(List<User> users) {
    userRepository.saveAll(users);
}
```

**Config**:
```yaml
spring.kafka.listener.type: batch
spring.kafka.consumer.max-poll-records: 500
```

**Test**:
```bash
curl -X POST http://localhost:8080/api/test/bulk/users?count=1000
```

---

### Use Case 3: Critical Transaction Processing

**Need**: Ensure message is processed before committing

**Solution**:
```java
@KafkaListener(topics = "orders", groupId = "order-group")
public void consume(Order order, Acknowledgment ack) {
    try {
        processOrder(order);
        ack.acknowledge(); // Commit only on success
    } catch (Exception e) {
        // Will be reprocessed
    }
}
```

**Config**:
```yaml
spring.kafka.consumer.enable-auto-commit: false
spring.kafka.listener.ack-mode: manual
```

---

### Use Case 4: Multi-Tenant Application

**Need**: Process messages from multiple customer topics

**Solution**:
```java
@KafkaListener(topicPattern = "customer-.*", groupId = "multi-tenant")
public void consume(User user, 
    @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
    
    String customerId = extractCustomerId(topic);
    processForCustomer(customerId, user);
}
```

**Test**:
```bash
curl -X POST "http://localhost:8080/api/test/user?topic=customer-123"
curl -X POST "http://localhost:8080/api/test/user?topic=customer-456"
```

---

### Use Case 5: Event-Driven Architecture

**Need**: Handle different event types

**Solution**:
```java
@KafkaListener(
    topics = {"user-created", "user-updated", "user-deleted"},
    groupId = "lifecycle-group"
)
public void consume(User user,
    @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
    
    switch (topic) {
        case "user-created": onCreate(user); break;
        case "user-updated": onUpdate(user); break;
        case "user-deleted": onDelete(user); break;
    }
}
```

**Test**:
```bash
curl -X POST "http://localhost:8080/api/test/user?topic=user-created"
curl -X POST "http://localhost:8080/api/test/user?topic=user-updated"
```

## 🧪 Testing Examples

### Example 1: Test String Messages

```bash
for i in {1..10}; do
  curl -X POST http://localhost:8080/api/test/string \
    -H "Content-Type: text/plain" \
    -d "Message $i"
done
```

### Example 2: Test User Objects

```bash
curl -X POST http://localhost:8080/api/test/generate/user
```

### Example 3: Test Orders

```bash
curl -X POST http://localhost:8080/api/test/generate/order
```

### Example 4: Bulk Load Test

```bash
# Generate 1000 users
curl -X POST "http://localhost:8080/api/test/bulk/users?count=1000"
```

### Example 5: Mixed Types

```bash
# Run the comprehensive test script
chmod +x test-multi-type-api.sh
./test-multi-type-api.sh
```

## 🛠️ Configuration Examples

### Basic Configuration (application.yaml)

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    
    consumer:
      group-id: my-consumer-group
      auto-offset-reset: earliest
      enable-auto-commit: true
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: com.shastry.learning.kafka.ProducerConsumer.models
    
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      acks: all
      retries: 3

app:
  kafka:
    topic:
      name: user-events
```

### Advanced Configuration (See MultiTypeKafkaConfig.java)

The project includes a complete configuration class with:
- Multiple KafkaTemplate beans for different types
- Multiple ConsumerFactory configurations
- Batch processing setup
- Manual acknowledgment setup
- Concurrent processing setup
- Error handling configuration

## 📊 Performance Considerations

| Pattern | Throughput | Latency | Reliability | Complexity |
|---------|-----------|---------|-------------|-----------|
| Single Message | Low | Low | Medium | Low |
| Batch | High | Medium | Medium | Medium |
| Concurrent | High | Low | Medium | Medium |
| Manual Ack | Medium | Low | High | High |
| Batch + Concurrent | Very High | Medium | Medium | High |

## 🔍 Monitoring

Add these log statements to monitor your consumers:

```java
@KafkaListener(topics = "my-topic", groupId = "my-group")
public void consume(
    User user,
    @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
    @Header(KafkaHeaders.OFFSET) long offset,
    @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long timestamp) {
    
    long startTime = System.currentTimeMillis();
    
    log.info("Processing message from partition {} offset {} at {}",
        partition, offset, timestamp);
    
    processUser(user);
    
    long duration = System.currentTimeMillis() - startTime;
    log.info("Processed in {} ms", duration);
}
```

## 🎓 Learning Resources

1. **Start Here**: `KAFKA_MESSAGE_TYPES_QUICKSTART.md`
2. **Understand Patterns**: `KAFKA_CONSUMER_TYPES_GUIDE.md`
3. **See Code**: `AdvancedKafkaConsumerExamples.java`
4. **Try Examples**: `TypedConsumerExamples.java`
5. **Test It**: Use endpoints in `TestController.java`

## ✅ Checklist

Before using in production:

- [ ] Choose appropriate message type (String, JSON, etc.)
- [ ] Select consumption pattern (single, batch, etc.)
- [ ] Configure serializers/deserializers
- [ ] Implement error handling
- [ ] Add monitoring and logging
- [ ] Test with load
- [ ] Configure retry policies
- [ ] Set up Dead Letter Queue (DLQ)
- [ ] Ensure idempotent processing
- [ ] Monitor consumer lag
- [ ] Set appropriate concurrency
- [ ] Tune batch size if applicable

## 🚀 Next Steps

1. **Explore**: Try different consumer patterns
2. **Customize**: Adapt to your specific needs
3. **Optimize**: Tune based on your workload
4. **Monitor**: Add metrics and alerting
5. **Scale**: Adjust partitions and consumers
6. **Production**: Add error handling and DLQ

## 📞 Additional Resources

- [Spring Kafka Documentation](https://docs.spring.io/spring-kafka/reference/html/)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spring Boot Kafka Tutorial](https://spring.io/guides/gs/messaging-kafka/)

## 🎉 Summary

You now have:

✅ 14+ consumption patterns  
✅ 4+ message types  
✅ Complete configuration examples  
✅ Ready-to-use implementations  
✅ Test endpoints  
✅ Comprehensive documentation  
✅ Quick start guides  
✅ Code templates  
✅ Real-world examples  

**Everything you need to consume Kafka messages in any way possible!** 🚀

---

**Happy Kafka Consuming!** 🎊

For questions or issues, refer to the detailed guides in:
- `KAFKA_MESSAGE_TYPES_QUICKSTART.md`
- `KAFKA_CONSUMER_TYPES_GUIDE.md`

