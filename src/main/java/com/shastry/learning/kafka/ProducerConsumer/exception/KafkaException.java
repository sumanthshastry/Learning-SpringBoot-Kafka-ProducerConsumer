package com.shastry.learning.kafka.ProducerConsumer.exception;

/**
 * Custom exception for Kafka-related failures
 */
public class KafkaException extends RuntimeException {
    
    public KafkaException(String message) {
        super(message);
    }
    
    public KafkaException(String message, Throwable cause) {
        super(message, cause);
    }
}

