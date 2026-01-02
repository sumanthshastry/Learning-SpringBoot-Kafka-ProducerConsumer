package com.shastry.learning.kafka.ProducerConsumer.controller;

import com.shastry.learning.kafka.ProducerConsumer.dto.ApiResponse;
import com.shastry.learning.kafka.ProducerConsumer.exception.KafkaException;
import com.shastry.learning.kafka.ProducerConsumer.models.User;
import com.shastry.learning.kafka.ProducerConsumer.service.KafkaProducerService;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping("/api/users")
public class UserController {

    private static final Logger log = LoggerFactory.getLogger(UserController.class);

    @Autowired
    private KafkaProducerService producerService;

    @PostMapping()
    public ResponseEntity<ApiResponse<User>> produceUser(@Valid @RequestBody User user) {
        // Auto-generate ID if not provided
        if (user.getId() == null || user.getId().isEmpty()) {
            user.setId(UUID.randomUUID().toString());
        }
        if (user.getTimestamp() == null) {
            user.setTimestamp(System.currentTimeMillis());
        }
        
        try {
            producerService.sendUser(user).get();
            log.info("User sent to Kafka successfully: {}", user.getId());
            
            return ResponseEntity.ok(
                ApiResponse.success("User sent to Kafka successfully", user)
            );
            
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkaException("Failed to send user to Kafka", e);
        } catch (Exception e) {
            throw new KafkaException("Failed to send user to Kafka", e);
        }
    }
}

