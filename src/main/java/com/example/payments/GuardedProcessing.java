package com.example.payments;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import org.springframework.stereotype.Service;

@Service
public class GuardedProcessing {

    static final String BREAKER = "transactions";
    private final TransferService transfers;

    GuardedProcessing(TransferService transfers) {
        this.transfers = transfers;
    }

    @CircuitBreaker(name = BREAKER)
    public boolean process(TransferEvent event) throws TransferRejectedException {
        return transfers.transfer(event);
    }
}
