package com.example.payments;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api")
class DashboardController {

    private final ReportingService reporting;
    private final TransactionMessaging messaging;
    private final TransactionCircuitStatus circuit;
    private final CircuitBreaker breaker;

    DashboardController(ReportingService reporting, TransactionMessaging messaging,
                        TransactionCircuitStatus circuit) {
        this.reporting = reporting;
        this.messaging = messaging;
        this.circuit = circuit;
        breaker = circuit.breaker();
    }

    @GetMapping("/dashboard")
    Dashboard dashboard() {
        return new Dashboard(messaging.counts(), circuit.status(), reporting.report());
    }

    @GetMapping("/samples")
    List<SampleTransaction> samples() {
        return reporting.samples();
    }

    @PostMapping("/samples/publish")
    CompletableFuture<List<PublishResult>> publishSamples(@RequestBody(required = false) Selection selection) {
        var catalog = samples();
        var selected = selection == null ? catalog : catalog.stream()
                .filter(sample -> selection.ids() != null && selection.ids().contains(sample.getTxId()))
                .toList();
        if (selected.isEmpty() || (selection != null
                && selected.size() != selection.ids().stream().distinct().count())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Select valid CSV row IDs");
        }
        var sends = selected.stream().map(sample -> {
            String id = sample.getTxId() + "-" + UUID.randomUUID();
            return messaging.publish(sample.asEvent(id))
                    .handle((sent, ex) -> new PublishResult(sample.getTxId(), id, ex == null));
        }).toList();
        return CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new))
                .thenApply(ignored -> sends.stream().map(CompletableFuture::join).toList());
    }

    @PostMapping("/transactions")
    @ResponseStatus(HttpStatus.ACCEPTED)
    CompletableFuture<PublishResult> publishCustom(@Valid @RequestBody TransferRequest transfer) {
        String id = UUID.randomUUID().toString();
        return messaging.publish(new TransferEvent(id, transfer)).handle((sent, failure) -> {
            if (failure != null) {
                throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Kafka publish failed", failure);
            }
            return new PublishResult(null, sent, true);
        });
    }

    @PostMapping("/circuit/{action}")
    TransactionCircuitStatus.Status changeCircuit(@PathVariable String action) {
        switch (action) {
            case "open" -> breaker.transitionToOpenState();
            case "reset" -> breaker.reset();
            case "probe" -> {
                if (breaker.getState() == CircuitBreaker.State.OPEN) {
                    breaker.transitionToHalfOpenState();
                }
            }
            default -> throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown circuit action");
        }
        return circuit.status();
    }

    record Dashboard(TransactionMessaging.Counts counts, TransactionCircuitStatus.Status circuit,
                     ReportingService.Report report) {}
    record Selection(List<String> ids) {}
    record PublishResult(String sampleId, String txId, boolean published) {}
}
