package com.shastry.learning.kafka.ProducerConsumer.exception;

/**
 * Custom exception for business validation failures
 */
public class BusinessValidationException extends RuntimeException {
    
    public BusinessValidationException(String message) {
        super(message);
    }
    
    public BusinessValidationException(String message, Throwable cause) {
        super(message, cause);
    }
}

