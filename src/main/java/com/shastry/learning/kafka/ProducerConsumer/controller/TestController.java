package com.shastry.learning.kafka.ProducerConsumer.controller;

import com.shastry.learning.kafka.ProducerConsumer.dto.ApiResponse;
import com.shastry.learning.kafka.ProducerConsumer.models.Event;
import com.shastry.learning.kafka.ProducerConsumer.models.Order;
import com.shastry.learning.kafka.ProducerConsumer.models.User;
import com.shastry.learning.kafka.ProducerConsumer.service.MultiTypeKafkaProducerService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.*;

/**
 * Test controller for demonstrating different message types
 */
@RestController
@RequestMapping("/api/test")
public class TestController {

    private static final Logger log = LoggerFactory.getLogger(TestController.class);
    
    private final MultiTypeKafkaProducerService producerService;

    public TestController(MultiTypeKafkaProducerService producerService) {
        this.producerService = producerService;
    }

    /**
     * Send a string message
     * 
     * Example:
     * POST /api/test/string
     * Body: "Hello Kafka"
     */
    @PostMapping("/string")
    public ResponseEntity<ApiResponse<String>> sendString(
            @RequestParam(defaultValue = "string-topic") String topic,
            @RequestBody String message) {
        
        log.info("Sending string message to topic: {}", topic);
        
        try {
            String key = UUID.randomUUID().toString();
            producerService.sendString(topic, key, message);
            
            return ResponseEntity.ok(
                ApiResponse.success("String message sent successfully", message)
            );
        } catch (Exception e) {
            log.error("Failed to send string message", e);
            return ResponseEntity.internalServerError().body(
                ApiResponse.error("Failed to send string message: " + e.getMessage(), null)
            );
        }
    }

    /**
     * Send a User object
     * 
     * Example:
     * POST /api/test/user
     * Body: {
     *   "name": "John Doe",
     *   "email": "john@example.com"
     * }
     */
    @PostMapping("/user")
    public ResponseEntity<ApiResponse<User>> sendUser(
            @RequestParam(defaultValue = "user-events") String topic,
            @RequestBody User user) {
        
        log.info("Sending user to topic: {}", topic);
        
        try {
            // Set ID and timestamp if not provided
            if (user.getId() == null) {
                user.setId(UUID.randomUUID().toString());
            }
            if (user.getTimestamp() == null) {
                user.setTimestamp(System.currentTimeMillis());
            }
            
            producerService.sendUser(topic, user);
            
            return ResponseEntity.ok(
                ApiResponse.success("User sent successfully", user)
            );
        } catch (Exception e) {
            log.error("Failed to send user", e);
            return ResponseEntity.internalServerError().body(
                ApiResponse.error("Failed to send user: " + e.getMessage(), null)
            );
        }
    }

    /**
     * Send an Order object
     * 
     * Example:
     * POST /api/test/order
     * Body: {
     *   "userId": "user-123",
     *   "items": [
     *     {
     *       "productId": "prod-1",
     *       "productName": "Laptop",
     *       "quantity": 1,
     *       "price": 999.99
     *     }
     *   ],
     *   "totalAmount": 999.99,
     *   "status": "PENDING"
     * }
     */
    @PostMapping("/order")
    public ResponseEntity<ApiResponse<Order>> sendOrder(
            @RequestParam(defaultValue = "order-events") String topic,
            @RequestBody Order order) {
        
        log.info("Sending order to topic: {}", topic);
        
        try {
            // Set ID and timestamp if not provided
            if (order.getOrderId() == null) {
                order.setOrderId(UUID.randomUUID().toString());
            }
            if (order.getCreatedAt() == null) {
                order.setCreatedAt(System.currentTimeMillis());
            }
            
            producerService.sendOrder(topic, order);
            
            return ResponseEntity.ok(
                ApiResponse.success("Order sent successfully", order)
            );
        } catch (Exception e) {
            log.error("Failed to send order", e);
            return ResponseEntity.internalServerError().body(
                ApiResponse.error("Failed to send order: " + e.getMessage(), null)
            );
        }
    }

    /**
     * Send a generic event
     * 
     * Example:
     * POST /api/test/event
     * Body: {
     *   "eventType": "USER_CREATED",
     *   "source": "user-service",
     *   "payload": {
     *     "name": "John Doe",
     *     "email": "john@example.com"
     *   }
     * }
     */
    @PostMapping("/event")
    public ResponseEntity<ApiResponse<Event<?>>> sendEvent(
            @RequestParam(defaultValue = "events") String topic,
            @RequestBody Event<?> event) {
        
        log.info("Sending event to topic: {}", topic);
        
        try {
            // Set ID and timestamp if not provided
            if (event.getEventId() == null) {
                event.setEventId(UUID.randomUUID().toString());
            }
            if (event.getTimestamp() == null) {
                event.setTimestamp(System.currentTimeMillis());
            }
            
            producerService.sendEvent(topic, event);
            
            return ResponseEntity.ok(
                ApiResponse.success("Event sent successfully", event)
            );
        } catch (Exception e) {
            log.error("Failed to send event", e);
            return ResponseEntity.internalServerError().body(
                ApiResponse.error("Failed to send event: " + e.getMessage(), null)
            );
        }
    }

    /**
     * Generate sample User
     * 
     * Example:
     * POST /api/test/generate/user
     */
    @PostMapping("/generate/user")
    public ResponseEntity<ApiResponse<User>> generateUser(
            @RequestParam(defaultValue = "user-events") String topic) {
        
        User user = new User(
            UUID.randomUUID().toString(),
            "Test User " + System.currentTimeMillis(),
            "test" + System.currentTimeMillis() + "@example.com",
            System.currentTimeMillis()
        );
        
        try {
            producerService.sendUser(topic, user);
            return ResponseEntity.ok(
                ApiResponse.success("Sample user generated and sent", user)
            );
        } catch (Exception e) {
            log.error("Failed to generate user", e);
            return ResponseEntity.internalServerError().body(
                ApiResponse.error("Failed to generate user: " + e.getMessage(), null)
            );
        }
    }

    /**
     * Generate sample Order
     * 
     * Example:
     * POST /api/test/generate/order
     */
    @PostMapping("/generate/order")
    public ResponseEntity<ApiResponse<Order>> generateOrder(
            @RequestParam(defaultValue = "order-events") String topic) {
        
        List<Order.OrderItem> items = Arrays.asList(
            new Order.OrderItem("prod-1", "Laptop", 1, new BigDecimal("999.99")),
            new Order.OrderItem("prod-2", "Mouse", 2, new BigDecimal("25.50"))
        );
        
        Order order = new Order(
            UUID.randomUUID().toString(),
            "user-" + UUID.randomUUID().toString(),
            items,
            new BigDecimal("1050.99"),
            Order.OrderStatus.PENDING,
            System.currentTimeMillis()
        );
        
        try {
            producerService.sendOrder(topic, order);
            return ResponseEntity.ok(
                ApiResponse.success("Sample order generated and sent", order)
            );
        } catch (Exception e) {
            log.error("Failed to generate order", e);
            return ResponseEntity.internalServerError().body(
                ApiResponse.error("Failed to generate order: " + e.getMessage(), null)
            );
        }
    }

    /**
     * Generate sample Event with User payload
     * 
     * Example:
     * POST /api/test/generate/event
     */
    @PostMapping("/generate/event")
    public ResponseEntity<ApiResponse<Event<User>>> generateEvent(
            @RequestParam(defaultValue = "events") String topic,
            @RequestParam(defaultValue = "USER_CREATED") String eventType) {
        
        User user = new User(
            UUID.randomUUID().toString(),
            "Event User " + System.currentTimeMillis(),
            "event" + System.currentTimeMillis() + "@example.com",
            System.currentTimeMillis()
        );
        
        Map<String, Object> metadata = new HashMap<>();
        metadata.put("source", "test-controller");
        metadata.put("version", "1.0");
        
        Event<User> event = new Event<>(
            UUID.randomUUID().toString(),
            eventType,
            System.currentTimeMillis(),
            "test-service",
            user,
            metadata
        );
        
        try {
            producerService.sendEvent(topic, event);
            return ResponseEntity.ok(
                ApiResponse.success("Sample event generated and sent", event)
            );
        } catch (Exception e) {
            log.error("Failed to generate event", e);
            return ResponseEntity.internalServerError().body(
                ApiResponse.error("Failed to generate event: " + e.getMessage(), null)
            );
        }
    }

    /**
     * Bulk generate users for testing
     * 
     * Example:
     * POST /api/test/bulk/users?count=100
     */
    @PostMapping("/bulk/users")
    public ResponseEntity<ApiResponse<Map<String, Object>>> bulkGenerateUsers(
            @RequestParam(defaultValue = "user-events") String topic,
            @RequestParam(defaultValue = "10") int count) {
        
        log.info("Bulk generating {} users to topic: {}", count, topic);
        
        try {
            int successCount = 0;
            int failCount = 0;
            
            for (int i = 0; i < count; i++) {
                User user = new User(
                    UUID.randomUUID().toString(),
                    "Bulk User " + i,
                    "bulk" + i + "@example.com",
                    System.currentTimeMillis()
                );
                
                try {
                    producerService.sendUser(topic, user);
                    successCount++;
                } catch (Exception e) {
                    log.error("Failed to send user {}", i, e);
                    failCount++;
                }
            }
            
            Map<String, Object> result = new HashMap<>();
            result.put("requested", count);
            result.put("success", successCount);
            result.put("failed", failCount);
            
            return ResponseEntity.ok(
                ApiResponse.success("Bulk user generation completed", result)
            );
        } catch (Exception e) {
            log.error("Bulk generation failed", e);
            return ResponseEntity.internalServerError().body(
                ApiResponse.error("Bulk generation failed: " + e.getMessage(), null)
            );
        }
    }
}

