package com.shastry.learning.kafka.ProducerConsumer.models;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;

import java.util.Map;

/**
 * Generic event model for demonstrating polymorphic message consumption
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class Event<T> {

    @JsonProperty("eventId")
    private String eventId;
    
    @JsonProperty("eventType")
    private String eventType;
    
    @JsonProperty("timestamp")
    private Long timestamp;
    
    @JsonProperty("source")
    private String source;
    
    @JsonProperty("payload")
    private T payload;
    
    @JsonProperty("metadata")
    private Map<String, Object> metadata;
}

