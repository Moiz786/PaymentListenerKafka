package com.example.payments;

import java.util.List;
import java.util.regex.Pattern;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/ai")
class AiTriageController {
    private static final Pattern REFERENCE = Pattern.compile(
            "(?i)\\b(?:CTT-\\d{3}(?:-[0-9a-f-]{36})?|[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})\\b");

    private final TransactionAiService ai;
    private final TransactionTools tools;
    private final TransactionObservations observations;
    private final CircuitBreaker breaker;

    AiTriageController(TransactionAiService ai, TransactionTools tools, TransactionObservations observations,
                       CircuitBreakerRegistry breakers) {
        this.ai = ai;
        this.tools = tools;
        this.observations = observations;
        this.breaker = breakers.circuitBreaker(TransactionAiService.BREAKER);
    }

    @PostMapping("/triage")
    TriageResponse triage(@Valid @RequestBody Question question) {
        var match = REFERENCE.matcher(question.question());
        String reference = question.reference() == null && match.find() ? match.group() : question.reference();
        var summary = ai.triage(question.question(), reference, tools);
        return new TriageResponse(summary.answer(), summary.source(), breaker.getState(),
                tools.transactionMetrics(), tools.recentTransactionFailures(reference));
    }

    @GetMapping("/insights")
    List<TransactionObservations.Observation> insights(@RequestParam(required = false) String reference) {
        return observations.recent(reference, false);
    }

    record Question(@NotBlank @Size(max = 500) String question,
                    @jakarta.validation.constraints.Pattern(regexp = "[A-Za-z0-9_-]{1,80}") String reference) {}

    record TriageResponse(String answer, TransactionAiService.Source source, CircuitBreaker.State aiCircuit,
                          TransactionTools.Snapshot metrics, List<TransactionObservations.Observation> evidence) {}
}
