package com.example.payments;

import java.util.List;

import org.springframework.ai.tool.annotation.Tool;
import org.springframework.ai.tool.annotation.ToolParam;
import org.springframework.stereotype.Component;

@Component
public class TransactionTools {

    private final TransactionMessaging messaging;
    private final ReportingService reporting;
    private final TransactionCircuitStatus circuit;
    private final TransactionObservations observations;

    TransactionTools(TransactionMessaging messaging, ReportingService reporting, TransactionCircuitStatus circuit,
                     TransactionObservations observations) {
        this.messaging = messaging;
        this.reporting = reporting;
        this.circuit = circuit;
        this.observations = observations;
    }

    @Tool(description = "Get current produced, consumed, committed, failed and blocked counts and transaction circuit state")
    public Snapshot transactionMetrics() {
        return new Snapshot(messaging.counts(), reporting.committedCount(), circuit.status());
    }

    @Tool(description = """
            Find up to 12 recent failed or circuit-blocked Kafka deliveries with recorded causes.
            Use the full transaction ID or the CTT sample reference to filter a specific event.
            """)
    public List<TransactionObservations.Observation> recentTransactionFailures(
            @ToolParam(description = "Exact transaction ID, CTT sample ID such as CTT-004, or empty for all",
                    required = false) String reference) {
        return observations.recent(reference, true);
    }

    record Snapshot(TransactionMessaging.Counts counts, long committed, TransactionCircuitStatus.Status circuit) {}
}
