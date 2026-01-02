package com.shastry.learning.kafka.ProducerConsumer.service;

import com.shastry.learning.kafka.ProducerConsumer.models.User;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class KafkaProducerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaProducerService.class);
    
    private final KafkaTemplate<String, User> kafkaTemplate;

    @Value("${app.kafka.topic.name}")
    private String topicName;

    public KafkaProducerService(KafkaTemplate<String, User> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public CompletableFuture<SendResult<String, User>> sendUser(User user) {
        log.info("Producing user to topic '{}': id={}, name={}", 
            topicName, user.getId(), user.getName());
        
        CompletableFuture<SendResult<String, User>> future = 
            kafkaTemplate.send(topicName, user.getId(), user);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Successfully sent user {} to topic {} [partition={}, offset={}]",
                    user.getId(), 
                    topicName, 
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send user {} to topic {}: {}", 
                    user.getId(), topicName, ex.getMessage(), ex);
            }
        });
        
        return future;
    }

    @PostConstruct
    public void postConstruct() {
        log.info("KafkaProducerService initialized - Topic: {}", topicName);
    }
}

