package com.example.payments;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        useMainMethod = SpringBootTest.UseMainMethod.ALWAYS,
        properties = {
                "app.kafka.embedded=true",
                "app.ai.enabled=false",
                "logging.level.state.change.logger=WARN"
        })
class PaymentFlowTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(15);
    private static final String SOURCE = "OPERATING";
    private static final String DESTINATION = "VENDORS";

    @Autowired private TestRestTemplate http;
    @Autowired private ReportingService reporting;
    @Autowired private TransactionMessaging messaging;
    @Autowired private EmbeddedKafkaBroker broker;
    @Autowired private CircuitBreakerRegistry breakers;
    @Value("${app.kafka.dlq}") private String dlq;

    private CircuitBreaker breaker;

    @BeforeEach
    void resetCircuit() {
        breaker = breakers.circuitBreaker(GuardedProcessing.BREAKER);
        breaker.reset();
    }

    @Test
    void importsCttSamplesAndPostsSelectedTransferThroughTheApi() {
        var samples = http.getForEntity("/api/samples", SampleRow[].class);
        assertThat(samples.getStatusCode().is2xxSuccessful()).isTrue();
        assertThat(samples.getBody()).hasSize(12)
                .allSatisfy(row -> assertThat(row.txId()).matches("CTT-\\d{3}"));

        BigDecimal operating = balance(SOURCE);
        BigDecimal payroll = balance("PAYROLL");
        var published = http.postForEntity("/api/samples/publish", Map.of("ids", List.of("CTT-001")),
                DashboardController.PublishResult[].class);
        assertThat(published.getStatusCode().is2xxSuccessful()).isTrue();
        assertThat(published.getBody()).hasSize(1);
        var result = published.getBody()[0];
        assertThat(result.published()).isTrue();
        assertThat(result.txId()).startsWith("CTT-001-");

        await().atMost(TIMEOUT).untilAsserted(() -> {
            assertThat(reporting.report().ledger()).extracting(LedgerEntry::getTxId).contains(result.txId());
            assertThat(balance(SOURCE)).isEqualByComparingTo(operating.subtract(new BigDecimal("2400.00")));
            assertThat(balance("PAYROLL")).isEqualByComparingTo(payroll.add(new BigDecimal("2400.00")));
        });
    }

    @Test
    void rollsBackFlushedChangesButKeepsAuditAndSendsPayloadToDlq() throws Exception {
        var sourceBefore = balance(SOURCE);
        var destinationBefore = balance(DESTINATION);
        long committedBefore = reporting.report().committed();
        try (var deadLetters = deadLetterConsumer()) {
            var event = publish(true);
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(deadLetters.poll(Duration.ofMillis(250)))
                        .anySatisfy(record -> {
                            assertThat(record.key()).isEqualTo(event.txId());
                            assertThat(record.value()).contains(event.txId());
                        });
            });
            var report = reporting.report();
            assertThat(report.committed()).isEqualTo(committedBefore);
            assertThat(report.ledger()).extracting(LedgerEntry::getTxId).doesNotContain(event.txId());
            assertThat(report.audits()).extracting(AuditEntry::getTxId).contains(event.txId());
            assertThat(balance(SOURCE)).isEqualByComparingTo(sourceBefore);
            assertThat(balance(DESTINATION)).isEqualByComparingTo(destinationBefore);
            var triage = http.postForEntity("/api/ai/triage", Map.of(
                    "question", "Why did this transfer fail?", "reference", event.txId()),
                    AiTriageController.TriageResponse.class);
            assertThat(triage.getBody().source()).isEqualTo(TransactionAiService.Source.DISABLED);
            assertThat(triage.getBody().evidence()).extracting(TransactionObservations.Observation::txId)
                    .containsExactly(event.txId());
        }
    }

    @Test
    void tripsAfterRepeatedFailuresBlocksProcessingAndClosesAfterSuccessfulProbe() throws Exception {
        long committedBefore = reporting.report().committed();
        long blockedBefore = messaging.counts().blocked();
        for (int i = 0; i < 4; i++) {
            publish(true);
        }
        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.OPEN));

        var blocked = publish(false);
        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(messaging.counts().blocked()).isEqualTo(blockedBefore + 1));
        assertThat(reporting.report().committed()).isEqualTo(committedBefore);
        assertThat(reporting.report().audits()).extracting(AuditEntry::getTxId).doesNotContain(blocked.txId());

        var probe = http.postForEntity("/api/circuit/probe", null, TransactionCircuitStatus.Status.class);
        assertThat(probe.getStatusCode().is2xxSuccessful()).isTrue();
        assertThat(probe.getBody().state()).isEqualTo(CircuitBreaker.State.HALF_OPEN);
        var recovery = publish(false);
        await().atMost(TIMEOUT).untilAsserted(() -> {
            assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.CLOSED);
            assertThat(reporting.report().ledger()).extracting(LedgerEntry::getTxId).contains(recovery.txId());
        });
    }

    private TransferEvent publish(boolean fail) throws Exception {
        var request = new TransferRequest(SOURCE, DESTINATION, new BigDecimal("25.00"), "USD",
                TransferRequest.Type.TRANSFER, fail, "Integration test");
        var event = new TransferEvent(UUID.randomUUID().toString(), request);
        messaging.publish(event).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        return event;
    }

    private KafkaConsumer<String, String> deadLetterConsumer() {
        var consumer = new KafkaConsumer<>(
                Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString()),
                new StringDeserializer(), new StringDeserializer());
        var partitions = List.of(new TopicPartition(dlq, 0));
        consumer.assign(partitions);
        consumer.seekToBeginning(partitions);
        return consumer;
    }

    private BigDecimal balance(String accountId) {
        return reporting.report().accounts().stream()
                .filter(account -> account.getId().equals(accountId))
                .findFirst().orElseThrow().getBalance();
    }

    record SampleRow(String txId) {}
}
