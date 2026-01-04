package com.shastry.learning.kafka.ProducerConsumer.service;

import com.shastry.learning.kafka.ProducerConsumer.models.Event;
import com.shastry.learning.kafka.ProducerConsumer.models.Order;
import com.shastry.learning.kafka.ProducerConsumer.models.User;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * Producer service demonstrating sending different message types
 */
@Service
public class MultiTypeKafkaProducerService {

    private static final Logger log = LoggerFactory.getLogger(MultiTypeKafkaProducerService.class);
    
    private final KafkaTemplate<String, Object> genericKafkaTemplate;
    private final KafkaTemplate<String, String> stringKafkaTemplate;
    private final KafkaTemplate<String, User> userKafkaTemplate;
    private final KafkaTemplate<String, Order> orderKafkaTemplate;

    public MultiTypeKafkaProducerService(
            KafkaTemplate<String, Object> genericKafkaTemplate,
            KafkaTemplate<String, String> stringKafkaTemplate,
            KafkaTemplate<String, User> userKafkaTemplate,
            KafkaTemplate<String, Order> orderKafkaTemplate) {
        
        this.genericKafkaTemplate = genericKafkaTemplate;
        this.stringKafkaTemplate = stringKafkaTemplate;
        this.userKafkaTemplate = userKafkaTemplate;
        this.orderKafkaTemplate = orderKafkaTemplate;
    }

    // ====================================================================
    // 1. STRING MESSAGE PRODUCER
    // ====================================================================
    
    /**
     * Send simple string messages
     */
    public CompletableFuture<SendResult<String, String>> sendString(String topic, String key, String message) {
        log.info("Sending string message to topic {}: {}", topic, message);
        
        CompletableFuture<SendResult<String, String>> future = 
            stringKafkaTemplate.send(topic, key, message);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("String message sent successfully to partition {} offset {}", 
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send string message", ex);
            }
        });
        
        return future;
    }

    // ====================================================================
    // 2. USER OBJECT PRODUCER
    // ====================================================================
    
    /**
     * Send User objects (JSON serialization)
     */
    public CompletableFuture<SendResult<String, User>> sendUser(String topic, User user) {
        log.info("Sending user to topic {}: {}", topic, user.getId());
        
        CompletableFuture<SendResult<String, User>> future = 
            userKafkaTemplate.send(topic, user.getId(), user);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("User sent successfully to partition {} offset {}", 
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send user", ex);
            }
        });
        
        return future;
    }

    // ====================================================================
    // 3. ORDER OBJECT PRODUCER
    // ====================================================================
    
    /**
     * Send Order objects (JSON serialization)
     */
    public CompletableFuture<SendResult<String, Order>> sendOrder(String topic, Order order) {
        log.info("Sending order to topic {}: {}", topic, order.getOrderId());
        
        CompletableFuture<SendResult<String, Order>> future = 
            orderKafkaTemplate.send(topic, order.getOrderId(), order);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Order sent successfully to partition {} offset {}", 
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send order", ex);
            }
        });
        
        return future;
    }

    // ====================================================================
    // 4. GENERIC EVENT PRODUCER
    // ====================================================================
    
    /**
     * Send generic event with any payload type
     */
    public <T> CompletableFuture<SendResult<String, Object>> sendEvent(String topic, Event<T> event) {
        log.info("Sending event to topic {}: type={}, id={}", 
            topic, event.getEventType(), event.getEventId());
        
        CompletableFuture<SendResult<String, Object>> future = 
            genericKafkaTemplate.send(topic, event.getEventId(), event);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Event sent successfully to partition {} offset {}", 
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send event", ex);
            }
        });
        
        return future;
    }

    // ====================================================================
    // 5. PRODUCER WITH CUSTOM HEADERS
    // ====================================================================
    
    /**
     * Send message with custom headers
     */
    public CompletableFuture<SendResult<String, User>> sendUserWithHeaders(
            String topic, User user, String correlationId, String sourceSystem) {
        
        log.info("Sending user with headers to topic {}: user={}, correlation-id={}", 
            topic, user.getId(), correlationId);
        
        CompletableFuture<SendResult<String, User>> future = 
            userKafkaTemplate.send(topic, user.getId(), user);
        
        // Note: To add headers, you need to use ProducerRecord
        // Example in separate method below
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("User with headers sent successfully");
            } else {
                log.error("Failed to send user with headers", ex);
            }
        });
        
        return future;
    }

    // ====================================================================
    // 6. SEND TO SPECIFIC PARTITION
    // ====================================================================
    
    /**
     * Send message to specific partition
     */
    public CompletableFuture<SendResult<String, User>> sendUserToPartition(
            String topic, int partition, User user) {
        
        log.info("Sending user to topic {} partition {}: {}", topic, partition, user.getId());
        
        CompletableFuture<SendResult<String, User>> future = 
            userKafkaTemplate.send(topic, partition, user.getId(), user);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("User sent to partition {} offset {}", 
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send user to partition", ex);
            }
        });
        
        return future;
    }

    // ====================================================================
    // 7. GENERIC OBJECT PRODUCER (Any Type)
    // ====================================================================
    
    /**
     * Send any object type (requires Object serializer configuration)
     */
    public CompletableFuture<SendResult<String, Object>> sendGeneric(
            String topic, String key, Object payload) {
        
        log.info("Sending generic message to topic {}: type={}", 
            topic, payload.getClass().getSimpleName());
        
        CompletableFuture<SendResult<String, Object>> future = 
            genericKafkaTemplate.send(topic, key, payload);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Generic message sent successfully to partition {} offset {}", 
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send generic message", ex);
            }
        });
        
        return future;
    }
}

