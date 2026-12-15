package com.example.payments;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.stereotype.Component;

@Component
class TransactionCircuitStatus {

    private final CircuitBreaker breaker;
    private final KafkaListenerEndpointRegistry listeners;

    TransactionCircuitStatus(CircuitBreakerRegistry breakers, KafkaListenerEndpointRegistry listeners) {
        this.breaker = breakers.circuitBreaker(GuardedProcessing.BREAKER);
        this.listeners = listeners;
    }

    CircuitBreaker breaker() {
        return breaker;
    }

    Status status() {
        var state = breaker.getState();
        var listener = listeners.getListenerContainer(TransactionMessaging.LISTENER_ID);
        String listenerStatus;
        if (state == CircuitBreaker.State.OPEN) {
            listenerStatus = "CIRCUIT_OPEN";
        } else if (listener == null || !listener.isRunning()) {
            listenerStatus = "STOPPED";
        } else if (listener.getAssignedPartitions() == null || listener.getAssignedPartitions().isEmpty()) {
            listenerStatus = "AWAITING_PARTITIONS";
        } else {
            listenerStatus = "LISTENING";
        }
        return new Status(state, listenerStatus);
    }

    record Status(CircuitBreaker.State state, String listenerStatus) {}
}
