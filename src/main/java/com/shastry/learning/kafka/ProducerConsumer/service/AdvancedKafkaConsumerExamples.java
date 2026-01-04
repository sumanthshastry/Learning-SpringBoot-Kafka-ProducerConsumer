package com.shastry.learning.kafka.ProducerConsumer.service;

import com.shastry.learning.kafka.ProducerConsumer.models.User;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * Advanced Kafka Consumer Examples demonstrating different consumption patterns
 * 
 * NOTE: These are example methods. To use them, uncomment the desired method
 * and ensure proper configuration in application.yaml
 */
@Service
public class AdvancedKafkaConsumerExamples {

    private static final Logger log = LoggerFactory.getLogger(AdvancedKafkaConsumerExamples.class);

    // ====================================================================
    // 1. BASIC STRING MESSAGE CONSUMPTION
    // ====================================================================
    
    /**
     * Consume simple String messages
     * Use case: Logging, simple events, text processing
     */
    // @KafkaListener(topics = "string-topic", groupId = "string-consumer-group")
    public void consumeString(String message) {
        log.info("Received string message: {}", message);
    }

    // ====================================================================
    // 2. CONSUME WITH FULL METADATA (ConsumerRecord)
    // ====================================================================
    
    /**
     * Consume with full ConsumerRecord for complete metadata access
     * Use case: When you need partition, offset, timestamp, headers
     */
    // @KafkaListener(topics = "user-events", groupId = "metadata-consumer")
    public void consumeWithMetadata(ConsumerRecord<String, User> record) {
        log.info("Received message - Topic: {}, Partition: {}, Offset: {}, Timestamp: {}, Key: {}",
            record.topic(),
            record.partition(),
            record.offset(),
            record.timestamp(),
            record.key());
        
        User user = record.value();
        log.info("User data: {}", user);
        
        // Access headers if needed
        record.headers().forEach(header -> 
            log.debug("Header - Key: {}, Value: {}", header.key(), new String(header.value()))
        );
    }

    // ====================================================================
    // 3. BATCH CONSUMPTION
    // ====================================================================
    
    /**
     * Consume messages in batches for better throughput
     * Use case: Bulk inserts to DB, batch processing
     * Configuration: spring.kafka.listener.type=batch
     */
    // @KafkaListener(topics = "user-events", groupId = "batch-consumer")
    public void consumeBatch(List<User> users) {
        log.info("Received batch of {} users", users.size());
        
        // Process all users in batch
        users.forEach(user -> log.debug("Processing user: {}", user.getId()));
        
        // Bulk database insert
        // userRepository.saveAll(users);
    }
    
    /**
     * Batch consumption with full metadata
     */
    // @KafkaListener(topics = "user-events", groupId = "batch-metadata-consumer")
    public void consumeBatchWithMetadata(List<ConsumerRecord<String, User>> records) {
        log.info("Received batch of {} records", records.size());
        
        records.forEach(record -> {
            log.info("Processing record from partition {} offset {}", 
                record.partition(), record.offset());
            processUser(record.value());
        });
    }

    // ====================================================================
    // 4. MANUAL ACKNOWLEDGMENT
    // ====================================================================
    
    /**
     * Manual commit control for precise offset management
     * Use case: Critical processing where you need to control when offsets are committed
     * Configuration: spring.kafka.consumer.enable-auto-commit=false
     *                spring.kafka.listener.ack-mode=MANUAL
     */
    // @KafkaListener(topics = "user-events", groupId = "manual-ack-consumer")
    public void consumeWithManualAck(
            @Payload User user,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {
        
        try {
            log.info("Processing user {} from partition {} offset {}", 
                user.getId(), partition, offset);
            
            // Process the message
            processUser(user);
            
            // Only acknowledge after successful processing
            acknowledgment.acknowledge();
            log.info("Successfully acknowledged offset {}", offset);
            
        } catch (Exception e) {
            log.error("Failed to process user {}, will retry", user.getId(), e);
            // Don't acknowledge - message will be reprocessed
        }
    }

    // ====================================================================
    // 5. CONSUMING JSON AS STRING (Generic JSON)
    // ====================================================================
    
    /**
     * Consume JSON as String for flexible processing
     * Use case: When message structure varies or needs custom parsing
     */
    // @KafkaListener(topics = "json-topic", groupId = "json-string-consumer")
    public void consumeJsonString(String jsonMessage) {
        log.info("Received JSON string: {}", jsonMessage);
        
        // Parse manually using Jackson or other JSON library
        // ObjectMapper mapper = new ObjectMapper();
        // JsonNode node = mapper.readTree(jsonMessage);
    }

    // ====================================================================
    // 6. MULTIPLE TOPICS IN SINGLE LISTENER
    // ====================================================================
    
    /**
     * Consume from multiple topics with same message type
     * Use case: Aggregating related events from different topics
     */
    // @KafkaListener(
    //     topics = {"user-created", "user-updated", "user-deleted"},
    //     groupId = "multi-topic-consumer"
    // )
    public void consumeFromMultipleTopics(
            @Payload User user,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        
        log.info("Received user from topic: {}", topic);
        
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
        }
    }

    // ====================================================================
    // 7. TOPIC PATTERN MATCHING
    // ====================================================================
    
    /**
     * Consume from topics matching a pattern
     * Use case: Dynamic topic subscription, multi-tenant applications
     */
    // @KafkaListener(
    //     topicPattern = "user-.*",
    //     groupId = "pattern-consumer"
    // )
    public void consumeFromPattern(
            @Payload User user,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        
        log.info("Received user from topic matching pattern: {}", topic);
        processUser(user);
    }

    // ====================================================================
    // 8. CONCURRENT CONSUMPTION
    // ====================================================================
    
    /**
     * Concurrent message processing for better throughput
     * Use case: High-volume topics requiring parallel processing
     * Configuration: spring.kafka.listener.concurrency=3
     */
    // @KafkaListener(
    //     topics = "user-events",
    //     groupId = "concurrent-consumer",
    //     concurrency = "3"
    // )
    public void consumeConcurrently(User user) {
        log.info("Processing user {} on thread {}", 
            user.getId(), Thread.currentThread().getName());
        processUser(user);
    }

    // ====================================================================
    // 9. FILTERING MESSAGES
    // ====================================================================
    
    /**
     * Filter messages at consumer level
     * Use case: Selective processing based on message content
     * Note: Requires RecordFilterStrategy bean configuration
     */
    // @KafkaListener(
    //     topics = "user-events",
    //     groupId = "filtering-consumer",
    //     filter = "userFilter"
    // )
    public void consumeFiltered(User user) {
        log.info("Processing filtered user: {}", user.getId());
        processUser(user);
    }

    // ====================================================================
    // 10. ERROR HANDLING WITH RETRY
    // ====================================================================
    
    /**
     * Consumer with automatic retry configuration
     * Use case: Transient failures that might succeed on retry
     * Configuration: spring.kafka.listener.type=record
     *                with CommonErrorHandler bean
     */
    // @KafkaListener(topics = "user-events", groupId = "retry-consumer")
    public void consumeWithRetry(User user) {
        try {
            log.info("Processing user: {}", user.getId());
            processUser(user);
            
        } catch (Exception e) {
            log.error("Error processing user {}, will be retried", user.getId(), e);
            throw e; // Let error handler manage retry
        }
    }

    // ====================================================================
    // 11. CONSUMING BYTE ARRAY (Binary Data)
    // ====================================================================
    
    /**
     * Consume binary data (images, files, Avro, Protobuf)
     * Use case: Binary formats, custom serialization
     */
    // @KafkaListener(topics = "binary-topic", groupId = "binary-consumer")
    public void consumeByteArray(byte[] data) {
        log.info("Received binary data of size: {} bytes", data.length);
        
        // Deserialize based on your format
        // For Avro: use SpecificDatumReader
        // For Protobuf: use parseFrom()
        // For images: write to file or process
    }

    // ====================================================================
    // 12. CONSUMING WITH CUSTOM HEADERS
    // ====================================================================
    
    /**
     * Access custom headers sent with messages
     * Use case: Metadata, correlation IDs, tracing
     */
    // @KafkaListener(topics = "user-events", groupId = "header-consumer")
    public void consumeWithHeaders(
            @Payload User user,
            @Header(value = "correlation-id", required = false) String correlationId,
            @Header(value = "source-system", required = false) String sourceSystem,
            @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long timestamp) {
        
        log.info("Processing user {} with correlation-id: {} from system: {} at timestamp: {}",
            user.getId(), correlationId, sourceSystem, timestamp);
        
        processUser(user);
    }

    // ====================================================================
    // 13. PARTITION-SPECIFIC CONSUMPTION
    // ====================================================================
    
    /**
     * Consume from specific partitions
     * Use case: Partition-specific processing, ordered processing
     */
    // @KafkaListener(
    //     groupId = "partition-consumer",
    //     topicPartitions = @TopicPartition(
    //         topic = "user-events",
    //         partitions = {"0", "1"}
    //     )
    // )
    public void consumeFromSpecificPartitions(
            @Payload User user,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) {
        
        log.info("Processing user {} from partition {}", user.getId(), partition);
        processUser(user);
    }

    // ====================================================================
    // 14. BATCH WITH MANUAL ACKNOWLEDGMENT
    // ====================================================================
    
    /**
     * Batch consumption with manual commit control
     * Use case: Bulk processing with precise commit control
     */
    // @KafkaListener(topics = "user-events", groupId = "batch-manual-consumer")
    public void consumeBatchManualAck(
            List<User> users,
            Acknowledgment acknowledgment) {
        
        try {
            log.info("Processing batch of {} users", users.size());
            
            // Process all users
            users.forEach(this::processUser);
            
            // Commit only after all succeed
            acknowledgment.acknowledge();
            log.info("Batch processed and committed successfully");
            
        } catch (Exception e) {
            log.error("Batch processing failed", e);
            // Don't acknowledge - entire batch will be reprocessed
        }
    }

    // ====================================================================
    // Helper Methods
    // ====================================================================
    
    private void processUser(User user) {
        log.debug("Processing user: {}", user);
        // Your business logic here
    }
    
    private void handleUserCreated(User user) {
        log.info("Handling user created: {}", user.getId());
    }
    
    private void handleUserUpdated(User user) {
        log.info("Handling user updated: {}", user.getId());
    }
    
    private void handleUserDeleted(User user) {
        log.info("Handling user deleted: {}", user.getId());
    }
}

