package com.example.payments;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.task.TaskRejectedException;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.stereotype.Component;

@Component
class TransactionInsightWorker {

    private final TransactionObservations observations;
    private final TransactionAiService ai;
    private final ThreadPoolTaskExecutor executor;

    TransactionInsightWorker(TransactionObservations observations, TransactionAiService ai,
                             @Qualifier("transactionInsightExecutor") ThreadPoolTaskExecutor executor) {
        this.observations = observations;
        this.ai = ai;
        this.executor = executor;
    }

    void observe(TransferEvent event, String key, TransactionObservations.Outcome outcome, String reason) {
        String txId = event == null || event.txId() == null ? key : event.txId();
        // Keep only bounded transaction identifiers and omit descriptions and account IDs from AI input.
        if (txId != null && !txId.matches("[A-Za-z0-9_-]{1,80}")) {
            txId = null;
        }
        var observation = observations.record(txId, event == null ? null : event.transfer(), outcome, reason);
        if (!ai.enabled() || outcome == TransactionObservations.Outcome.BLOCKED) {
            return;
        }
        try {
            executor.execute(() -> observations.enrich(observation.id(), ai.analyze(observation)));
        } catch (TaskRejectedException ex) {
            observations.enrich(observation.id(), ai.recordedInsight(observation));
        }
    }
}
