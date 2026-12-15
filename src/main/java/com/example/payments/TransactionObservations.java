package com.example.payments;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;

import org.springframework.stereotype.Component;

@Component
class TransactionObservations {

    private final LinkedHashMap<Long, Observation> events = new LinkedHashMap<>();
    private long sequence;

    synchronized Observation record(String txId, TransferRequest transfer, Outcome outcome, String reason) {
        var observation = new Observation(++sequence, txId, Instant.now(), outcome, reason,
                transfer == null ? null : transfer.amount(),
                transfer == null || transfer.currency() == null || !transfer.currency().matches("[A-Z]{3}")
                        ? null : transfer.currency(),
                transfer == null ? null : transfer.txType(), null);
        events.put(sequence, observation);
        if (events.size() > 100) {
            events.pollFirstEntry();
        }
        return observation;
    }

    synchronized void enrich(long id, TransactionInsight insight) {
        events.computeIfPresent(id, (key, event) -> new Observation(
                event.id(), event.txId(), event.time(), event.outcome(), event.reason(),
                event.amount(), event.currency(), event.type(), insight));
    }

    synchronized List<Observation> recent(String reference, boolean failuresOnly) {
        String filter = reference == null ? "" : reference.strip().toUpperCase(Locale.ROOT);
        return events.sequencedValues().reversed().stream()
                .filter(event -> !failuresOnly || event.outcome() != Outcome.COMMITTED)
                .filter(event -> filter.isEmpty() || matches(event.txId(), filter))
                .limit(12)
                .toList();
    }

    private boolean matches(String txId, String filter) {
        if (txId == null) {
            return false;
        }
        String id = txId.toUpperCase(Locale.ROOT);
        return id.equals(filter) || (filter.matches("CTT-\\d{3}") && id.startsWith(filter + "-"));
    }

    enum Outcome { COMMITTED, FAILED, BLOCKED }

    record Observation(long id, String txId, Instant time, Outcome outcome, String reason,
                       BigDecimal amount, String currency, TransferRequest.Type type, TransactionInsight insight) {}
}
