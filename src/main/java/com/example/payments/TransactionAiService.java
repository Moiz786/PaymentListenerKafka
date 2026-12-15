package com.example.payments;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.ai.chat.client.ChatClientRequest;
import org.springframework.ai.chat.client.advisor.ToolCallAdvisor;
import org.springframework.ai.chat.client.advisor.api.CallAdvisorChain;
import org.springframework.ai.model.tool.ToolCallingManager;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;

@Service
public class TransactionAiService {

    static final String BREAKER = "transactionAi";
    private final ChatClient chat;

    TransactionAiService(ObjectProvider<ChatClient> chat) {
        this.chat = chat.getIfAvailable();
    }

    boolean enabled() {
        return chat != null;
    }

    @CircuitBreaker(name = BREAKER, fallbackMethod = "analyzeFallback")
    public TransactionInsight analyze(TransactionObservations.Observation event) {
        if (!enabled()) {
            return recordedInsight(event);
        }
        var insight = chat.prompt()
                .user("""
                        Assess this transaction from the recorded outcome. Use UNKNOWN for unsupported risk judgments.
                        Set failureReasonSummary to the observed cause, or state that the transaction committed.
                        Keep the summary under 600 characters.
                        Recorded event: id=%s, outcome=%s, reason=%s, type=%s, amount=%s, currency=%s
                        """.formatted(event.txId(), event.outcome(), event.reason(),
                        event.type(), event.amount(), event.currency()))
                .call()
                .entity(TransactionInsight.class);
        if (insight == null) {
            throw new IllegalStateException("Provider returned no transaction insight");
        }
        return insight;
    }

    private TransactionInsight analyzeFallback(TransactionObservations.Observation event, Exception failure) {
        return recordedInsight(event);
    }

    TransactionInsight recordedInsight(TransactionObservations.Observation event) {
        return new TransactionInsight(TransactionInsight.RiskCategory.UNKNOWN, event.reason(),
                event.outcome() == TransactionObservations.Outcome.FAILED);
    }

    @CircuitBreaker(name = BREAKER, fallbackMethod = "triageFallback")
    public Summary triage(String question, String reference, TransactionTools tools) {
        if (!enabled()) {
            return new Summary("AI is disabled. The recorded operational evidence is shown below.", Source.DISABLED);
        }

        var answer = chat.prompt()
                .user("""
                        Answer the operations question using the live tools. Fetch recent outcomes before answering
                        about failures and use the provided reference, if any, to filter by transaction or CTT ID.
                        Reference: %s
                        Question: %s
                        """.formatted(reference == null ? "" : reference, question))
                .tools(tools)
                .advisors(new TriageToolAdvisor())
                .call()
                .content();
        if (answer == null || answer.isBlank()) {
            throw new IllegalStateException("Provider returned no triage answer");
        }
        return new Summary(answer, Source.AI);
    }

    private Summary triageFallback(String question, String reference, TransactionTools tools, Exception failure) {
        return new Summary("AI is unavailable. The recorded operational evidence is shown below.", Source.FALLBACK);
    }

    enum Source { AI, DISABLED, FALLBACK }

    record Summary(String answer, Source source) {}

    private static class TriageToolAdvisor extends ToolCallAdvisor {
        private int providerCalls;

        TriageToolAdvisor() {
            super(ToolCallingManager.builder().build(), 0);
        }

        @Override
        protected ChatClientRequest doBeforeCall(ChatClientRequest request, CallAdvisorChain chain) {
            if (++providerCalls > 3) {
                throw new IllegalStateException("Triage exceeded its model call budget");
            }
            return super.doBeforeCall(request, chain);
        }
    }
}
