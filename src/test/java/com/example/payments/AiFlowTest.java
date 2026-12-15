package com.example.payments;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        useMainMethod = SpringBootTest.UseMainMethod.ALWAYS,
        properties = {
                "app.ai.enabled=true",
                "app.kafka.embedded=true",
                "spring.ai.openai.api-key=local-test",
                "spring.datasource.url=jdbc:h2:mem:txdb-ai-test;DB_CLOSE_DELAY=-1",
                "spring.http.client.read-timeout=5s",
                "logging.level.state.change.logger=WARN"
        })
class AiFlowTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(15);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final CountDownLatch ENRICHMENT_STARTED = new CountDownLatch(1);
    private static final CountDownLatch RELEASE_ENRICHMENT = new CountDownLatch(1);
    private static final AtomicBoolean STALL_NEXT_REQUEST = new AtomicBoolean();
    private static final AtomicBoolean OUTAGE = new AtomicBoolean();
    private static final AtomicBoolean TOOLS_RAN = new AtomicBoolean();
    private static HttpServer provider;

    @Autowired private TestRestTemplate http;
    @Autowired private TransactionMessaging messaging;
    @Autowired private ReportingService reporting;
    @Autowired private TransactionObservations observations;
    @Autowired private TransactionCircuitStatus transactionCircuit;

    @DynamicPropertySource
    static void modelEndpoint(DynamicPropertyRegistry registry) throws IOException {
        provider = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        provider.createContext("/v1/chat/completions", AiFlowTest::complete);
        provider.start();
        registry.add("spring.ai.openai.base-url", () -> "http://127.0.0.1:" + provider.getAddress().getPort());
    }

    @AfterAll
    static void stopProvider() {
        if (provider != null) {
            provider.stop(0);
        }
    }

    @Test
    void enrichesAsynchronouslyUsesLiveToolsAndFallsBackWhenProviderIsDown() throws Exception {
        // Give the endpoint time to return its fallback after its own provider deadline.
        var requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setReadTimeout(Duration.ofSeconds(15));
        http.getRestTemplate().setRequestFactory(requestFactory);

        var failed = http.postForEntity("/api/samples/publish", Map.of("ids", List.of("CTT-004")),
                DashboardController.PublishResult[].class);
        assertThat(failed.getBody()).hasSize(1);
        assertThat(ENRICHMENT_STARTED.await(10, TimeUnit.SECONDS)).isTrue();
        String id = failed.getBody()[0].txId();
        try {
            publishValid();
            await().atMost(Duration.ofSeconds(4)).until(() -> reporting.committedCount() == 1);
        } finally {
            RELEASE_ENRICHMENT.countDown();
        }

        await().atMost(TIMEOUT).untilAsserted(() -> {
            var event = observations.recent(id, true).getFirst();
            assertThat(event.reason()).contains("Simulated failure");
            assertThat(event.insight()).isNotNull();
            assertThat(event.insight().riskCategory()).isEqualTo(TransactionInsight.RiskCategory.LOW);
        });

        var response = ask();
        assertThat(response.source()).isEqualTo(TransactionAiService.Source.AI);
        assertThat(response.answer()).contains("CTT-004");
        assertThat(response.evidence()).extracting(TransactionObservations.Observation::txId).containsExactly(id);
        assertThat(TOOLS_RAN.get()).isTrue();

        STALL_NEXT_REQUEST.set(true);
        assertThat(ask().source()).isEqualTo(TransactionAiService.Source.FALLBACK);
        OUTAGE.set(true);
        var degraded = ask();
        assertThat(degraded.source()).isEqualTo(TransactionAiService.Source.FALLBACK);
        assertThat(degraded.aiCircuit()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(degraded.evidence()).extracting(TransactionObservations.Observation::txId).containsExactly(id);

        publishValid();
        await().atMost(TIMEOUT).until(() -> reporting.committedCount() == 2);
        assertThat(transactionCircuit.status().state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    private AiTriageController.TriageResponse ask() {
        var result = http.postForEntity("/api/ai/triage", Map.of("question", "Why did CTT-004 fail?"),
                AiTriageController.TriageResponse.class);
        assertThat(result.getStatusCode().is2xxSuccessful()).isTrue();
        assertThat(result.getBody()).isNotNull();
        return result.getBody();
    }

    private void publishValid() throws Exception {
        messaging.publish(new TransferEvent(UUID.randomUUID().toString(),
                new TransferRequest("OPERATING", "VENDORS", new BigDecimal("25"), "USD",
                        TransferRequest.Type.TRANSFER, false, "AI isolation check")))
                .get(10, TimeUnit.SECONDS);
    }

    private static void complete(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (STALL_NEXT_REQUEST.compareAndSet(true, false)) {
                try {
                    Thread.sleep(Duration.ofSeconds(6));
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
                completion(exchange, "stop", Map.of("role", "assistant", "content", "Late model response"));
                return;
            }
            if (OUTAGE.get()) {
                write(exchange, 503, Map.of("error", Map.of("message", "Test outage")));
                return;
            }
            JsonNode request = JSON.readTree(exchange.getRequestBody());
            JsonNode messages = request.path("messages");
            if (request.path("tools").isEmpty()) {
                String prompt = messages.get(messages.size() - 1).path("content").asText();
                if (prompt.contains("CTT-004")) {
                    ENRICHMENT_STARTED.countDown();
                    try {
                        RELEASE_ENRICHMENT.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                    }
                }
                String insight = JSON.writeValueAsString(Map.of(
                        "riskCategory", "LOW", "failureReasonSummary", "Recorded processing outcome",
                        "flagForReview", false));
                completion(exchange, "stop", Map.of("role", "assistant", "content", insight));
                return;
            }

            String toolMessages = messages.findValuesAsText("content").stream()
                    .filter(text -> text.startsWith("{") || text.startsWith("["))
                    .reduce("", String::concat);
            if (toolMessages.contains("Simulated failure") && toolMessages.contains("\"committed\":1")) {
                TOOLS_RAN.set(true);
                completion(exchange, "stop", Map.of("role", "assistant",
                        "content", "CTT-004 rolled back after a simulated failure."));
                return;
            }
            completion(exchange, "tool_calls", Map.of("role", "assistant", "tool_calls", List.of(
                    tool("call_failures", "recentTransactionFailures", "{\"reference\":\"CTT-004\"}"),
                    tool("call_metrics", "transactionMetrics", "{}"))));
        }
    }

    private static Map<String, Object> tool(String id, String name, String arguments) {
        return Map.of("id", id, "type", "function", "function", Map.of("name", name, "arguments", arguments));
    }

    private static void completion(HttpExchange exchange, String finish, Map<String, Object> message)
            throws IOException {
        write(exchange, 200, Map.of("id", "chatcmpl-test", "object", "chat.completion", "created", 1,
                "model", "mock-model", "choices", List.of(Map.of("index", 0, "message", message, "finish_reason", finish)),
                "usage", Map.of("prompt_tokens", 10, "completion_tokens", 10, "total_tokens", 20)));
    }

    private static void write(HttpExchange exchange, int status, Map<String, Object> json) throws IOException {
        byte[] body = JSON.writeValueAsBytes(json);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, body.length);
        exchange.getResponseBody().write(body);
    }
}
