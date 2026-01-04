package com.shastry.learning.kafka.ProducerConsumer.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.shastry.learning.kafka.ProducerConsumer.models.Event;
import com.shastry.learning.kafka.ProducerConsumer.models.Order;
import com.shastry.learning.kafka.ProducerConsumer.models.User;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * Ready-to-use consumer examples for different message types
 * 
 * Uncomment the @KafkaListener annotations to activate specific consumers
 */
@Service
public class TypedConsumerExamples {

    private static final Logger log = LoggerFactory.getLogger(TypedConsumerExamples.class);
    private final ObjectMapper objectMapper = new ObjectMapper();

    // ====================================================================
    // STRING MESSAGE CONSUMERS
    // ====================================================================

    /**
     * Simple string message consumer
     * Uncomment to use: Listens to "string-topic"
     */
    // @KafkaListener(
    //     topics = "string-topic",
    //     groupId = "string-consumer-group",
    //     containerFactory = "stringKafkaListenerContainerFactory"
    // )
    public void consumeStringMessage(String message) {
        log.info("📨 Received string message: {}", message);
        
        // Process the message
        processStringMessage(message);
    }

    /**
     * String message consumer with metadata
     */
    // @KafkaListener(
    //     topics = "string-topic",
    //     groupId = "string-metadata-consumer",
    //     containerFactory = "stringKafkaListenerContainerFactory"
    // )
    public void consumeStringWithMetadata(ConsumerRecord<String, String> record) {
        log.info("📨 Received string message from partition {} offset {}: {}", 
            record.partition(), record.offset(), record.value());
        
        processStringMessage(record.value());
    }

    // ====================================================================
    // USER OBJECT CONSUMERS
    // ====================================================================

    /**
     * User object consumer
     * Uncomment to use: Listens to "user-events"
     */
    // @KafkaListener(
    //     topics = "user-events",
    //     groupId = "user-consumer-group",
    //     containerFactory = "userKafkaListenerContainerFactory"
    // )
    public void consumeUser(@Payload User user) {
        log.info("👤 Received user: id={}, name={}, email={}", 
            user.getId(), user.getName(), user.getEmail());
        
        // Process the user
        processUser(user);
    }

    /**
     * User consumer with full metadata
     */
    // @KafkaListener(
    //     topics = "user-events",
    //     groupId = "user-metadata-consumer",
    //     containerFactory = "userKafkaListenerContainerFactory"
    // )
    public void consumeUserWithMetadata(
            @Payload User user,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long timestamp) {
        
        log.info("👤 Received user from topic {} partition {} offset {} at {}: user={}", 
            topic, partition, offset, timestamp, user.getId());
        
        processUser(user);
    }

    /**
     * User batch consumer
     */
    // @KafkaListener(
    //     topics = "user-events",
    //     groupId = "user-batch-consumer",
    //     containerFactory = "batchUserKafkaListenerContainerFactory"
    // )
    public void consumeUserBatch(List<User> users) {
        log.info("👥 Received batch of {} users", users.size());
        
        // Process all users in batch
        users.forEach(this::processUser);
        
        // Or bulk insert to database
        // userRepository.saveAll(users);
    }

    /**
     * User consumer with concurrent processing
     */
    // @KafkaListener(
    //     topics = "user-events",
    //     groupId = "user-concurrent-consumer",
    //     containerFactory = "concurrentUserKafkaListenerContainerFactory",
    //     concurrency = "3"
    // )
    public void consumeUserConcurrently(User user) {
        log.info("👤 Processing user {} on thread {}", 
            user.getId(), Thread.currentThread().getName());
        
        processUser(user);
    }

    // ====================================================================
    // ORDER OBJECT CONSUMERS
    // ====================================================================

    /**
     * Order object consumer
     * Uncomment to use: Listens to "order-events"
     */
    // @KafkaListener(
    //     topics = "order-events",
    //     groupId = "order-consumer-group",
    //     containerFactory = "orderKafkaListenerContainerFactory"
    // )
    public void consumeOrder(@Payload Order order) {
        log.info("🛒 Received order: id={}, userId={}, total={}, status={}", 
            order.getOrderId(), order.getUserId(), order.getTotalAmount(), order.getStatus());
        
        // Process the order
        processOrder(order);
    }

    /**
     * Order consumer with metadata
     */
    // @KafkaListener(
    //     topics = "order-events",
    //     groupId = "order-metadata-consumer",
    //     containerFactory = "orderKafkaListenerContainerFactory"
    // )
    public void consumeOrderWithMetadata(ConsumerRecord<String, Order> record) {
        Order order = record.value();
        
        log.info("🛒 Received order from partition {} offset {}: orderId={}", 
            record.partition(), record.offset(), order.getOrderId());
        
        processOrder(order);
    }

    // ====================================================================
    // MULTIPLE TOPICS - USER LIFECYCLE EVENTS
    // ====================================================================

    /**
     * Consumer for multiple user-related topics
     */
    // @KafkaListener(
    //     topics = {"user-created", "user-updated", "user-deleted"},
    //     groupId = "user-lifecycle-consumer",
    //     containerFactory = "userKafkaListenerContainerFactory"
    // )
    public void consumeUserLifecycleEvents(
            @Payload User user,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        
        log.info("🔄 Received user event from topic: {}", topic);
        
        switch (topic) {
            case "user-created":
                handleUserCreated(user);
                break;
            case "user-updated":
                handleUserUpdated(user);
                break;
            case "user-deleted":
                handleUserDeleted(user);
                break;
            default:
                log.warn("Unknown topic: {}", topic);
        }
    }

    // ====================================================================
    // PATTERN MATCHING CONSUMER
    // ====================================================================

    /**
     * Consumer that listens to all topics matching a pattern
     */
    // @KafkaListener(
    //     topicPattern = "user-.*",
    //     groupId = "user-pattern-consumer",
    //     containerFactory = "userKafkaListenerContainerFactory"
    // )
    public void consumeUserPattern(
            @Payload User user,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        
        log.info("🎯 Received user from topic matching pattern: {}", topic);
        processUser(user);
    }

    // ====================================================================
    // GENERIC EVENT CONSUMERS
    // ====================================================================

    /**
     * Generic event consumer
     * Note: Requires proper configuration for generic type handling
     */
    // @KafkaListener(
    //     topics = "events",
    //     groupId = "event-consumer-group"
    // )
    public void consumeEvent(String eventJson) {
        try {
            log.info("📧 Received event: {}", eventJson);
            
            // Parse JSON to determine event type
            Event<?> event = objectMapper.readValue(eventJson, Event.class);
            
            log.info("Event Type: {}, Source: {}, ID: {}", 
                event.getEventType(), event.getSource(), event.getEventId());
            
            // Process based on event type
            processEvent(event);
            
        } catch (Exception e) {
            log.error("Failed to process event", e);
        }
    }

    // ====================================================================
    // BINARY DATA CONSUMER
    // ====================================================================

    /**
     * Consumer for binary data (images, files, etc.)
     */
    // @KafkaListener(
    //     topics = "binary-topic",
    //     groupId = "binary-consumer",
    //     containerFactory = "byteArrayKafkaListenerContainerFactory"
    // )
    public void consumeBinaryData(byte[] data) {
        log.info("📦 Received binary data: {} bytes", data.length);
        
        // Process binary data
        processBinaryData(data);
    }

    // ====================================================================
    // ERROR HANDLING EXAMPLE
    // ====================================================================

    /**
     * Consumer with error handling
     */
    // @KafkaListener(
    //     topics = "user-events",
    //     groupId = "error-handling-consumer",
    //     containerFactory = "userKafkaListenerContainerFactory"
    // )
    public void consumeUserWithErrorHandling(@Payload User user) {
        try {
            log.info("⚡ Processing user: {}", user.getId());
            
            // Simulate processing that might fail
            processUser(user);
            
            log.info("✅ Successfully processed user: {}", user.getId());
            
        } catch (Exception e) {
            log.error("❌ Failed to process user {}: {}", user.getId(), e.getMessage(), e);
            
            // Send to Dead Letter Queue (DLQ)
            // sendToDLQ(user, e);
            
            // Or re-throw to trigger retry mechanism
            throw e;
        }
    }

    // ====================================================================
    // HELPER METHODS
    // ====================================================================

    private void processStringMessage(String message) {
        log.debug("Processing string message: {}", message);
        // Your business logic here
    }

    private void processUser(User user) {
        log.debug("Processing user: id={}, name={}", user.getId(), user.getName());
        
        // Validate user
        if (user.getName() == null || user.getName().isEmpty()) {
            throw new IllegalArgumentException("User name cannot be empty");
        }
        
        // Save to database
        // userRepository.save(user);
        
        // Send notification
        // notificationService.sendUserCreatedNotification(user);
        
        // Update cache
        // cacheService.updateUser(user);
    }

    private void processOrder(Order order) {
        log.debug("Processing order: id={}, status={}", order.getOrderId(), order.getStatus());
        
        // Validate order
        if (order.getItems() == null || order.getItems().isEmpty()) {
            throw new IllegalArgumentException("Order must have at least one item");
        }
        
        // Save to database
        // orderRepository.save(order);
        
        // Update inventory
        // inventoryService.updateInventory(order);
        
        // Send confirmation email
        // emailService.sendOrderConfirmation(order);
    }

    private void processEvent(Event<?> event) {
        log.debug("Processing event: type={}, id={}", event.getEventType(), event.getEventId());
        
        // Route based on event type
        // eventRouter.route(event);
        
        // Store event
        // eventStore.save(event);
        
        // Trigger workflows
        // workflowEngine.trigger(event);
    }

    private void processBinaryData(byte[] data) {
        log.debug("Processing binary data of {} bytes", data.length);
        
        // Save file
        // fileService.save(data);
        
        // Process image
        // imageService.process(data);
        
        // Deserialize Avro/Protobuf
        // AvroSchema.deserialize(data);
    }

    private void handleUserCreated(User user) {
        log.info("✨ Handling user created: {}", user.getId());
        // Welcome email, initialize user profile, etc.
    }

    private void handleUserUpdated(User user) {
        log.info("📝 Handling user updated: {}", user.getId());
        // Update cache, sync to other systems, etc.
    }

    private void handleUserDeleted(User user) {
        log.info("🗑️ Handling user deleted: {}", user.getId());
        // Cleanup, archive data, etc.
    }
}

