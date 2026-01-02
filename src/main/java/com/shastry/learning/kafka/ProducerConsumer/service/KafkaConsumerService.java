package com.shastry.learning.kafka.ProducerConsumer.service;

import com.shastry.learning.kafka.ProducerConsumer.models.User;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Service
public class KafkaConsumerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerService.class);

    @KafkaListener(
        topics = "${app.kafka.topic.name}", 
        groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consumeMessage(
            @Payload User user,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {
        
        try {
            log.info("Consumed user from partition {} offset {}: id={}, name={}, email={}", 
                partition, offset, user.getId(), user.getName(), user.getEmail());
            
            // Process user...
            processUser(user);
            
            log.debug("Successfully processed user: {}", user.getId());
            
        } catch (Exception e) {
            log.error("Failed to process user {} from partition {} offset {}: {}", 
                user.getId(), partition, offset, e.getMessage(), e);
            // In production: send to DLQ or retry queue
            throw e; // Re-throw to trigger Spring Kafka error handler
        }
    }
    
    private void processUser(User user) {
        // Your business logic here
        // Validate, save to DB, call other services, etc.
        log.debug("Processing user: {}", user);
    }

    @PostConstruct
    public void postConstruct() {
        log.info("KafkaConsumerService initialized");
    }
}
