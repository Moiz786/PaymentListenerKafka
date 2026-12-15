package com.example.payments;

import java.util.concurrent.CompletableFuture;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

@Service
public class TransactionMessaging {

    static final String LISTENER_ID = "transactionListener";
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;
    private final GuardedProcessing processing;
    private final TransactionInsightWorker insights;
    private final String topic;
    private final Counter produced;
    private final Counter consumed;
    private final Counter failed;
    private final Counter blocked;

    TransactionMessaging(KafkaTemplate<String, String> kafka, ObjectMapper json,
                         GuardedProcessing processing, TransactionInsightWorker insights, MeterRegistry meters,
                         @Value("${app.kafka.topic}") String topic) {
        this.kafka = kafka;
        this.json = json;
        this.processing = processing;
        this.insights = insights;
        this.topic = topic;
        produced = meters.counter("payments.kafka.produced");
        consumed = meters.counter("payments.kafka.consumed");
        failed = meters.counter("payments.processing.failed");
        blocked = meters.counter("payments.processing.blocked");
    }

    CompletableFuture<String> publish(TransferEvent event) {
        try {
            return kafka.send(topic, event.txId(), json.writeValueAsString(event))
                    .thenApply(result -> {
                        produced.increment();
                        return event.txId();
                    });
        } catch (JsonProcessingException | RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    @KafkaListener(id = LISTENER_ID, idIsGroup = false, topics = "${app.kafka.topic}")
    public void listen(String payload, @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key)
            throws Exception {
        consumed.increment();
        TransferEvent event = null;
        boolean committed;
        try {
            event = json.readValue(payload, TransferEvent.class);
            if (event == null) {
                throw new TransferRejectedException("Expected a transaction event");
            }
            committed = processing.process(event);
        } catch (CallNotPermittedException ex) {
            blocked.increment();
            insights.observe(event, key, TransactionObservations.Outcome.BLOCKED,
                    "The transaction circuit was open. No transfer was attempted.");
            throw ex;
        } catch (Exception ex) {
            failed.increment();
            insights.observe(event, key, TransactionObservations.Outcome.FAILED, failureReason(ex));
            throw ex;
        }
        if (committed) {
            insights.observe(event, key, TransactionObservations.Outcome.COMMITTED, "Transfer committed.");
        }
    }

    private String failureReason(Exception failure) {
        return switch (failure) {
            case TransferRejectedException rejected -> rejected.getMessage();
            case JsonProcessingException ignored -> "Kafka payload could not be parsed as a transaction event.";
            default -> "Transaction processing failed before confirming a commit.";
        };
    }

    Counts counts() {
        return new Counts((long) produced.count(), (long) consumed.count(),
                (long) failed.count(), (long) blocked.count());
    }

    record Counts(long produced, long consumed, long failed, long blocked) {}
}
