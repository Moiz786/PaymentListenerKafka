package com.example.payments;

import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import org.apache.commons.csv.CSVFormat;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.transaction.support.TransactionTemplate;

@Configuration
class StartupData {

    @Bean
    ApplicationRunner seedData(AccountRepository accounts, SampleRepository samples,
                               TransactionTemplate transaction, KafkaListenerEndpointRegistry listeners) {
        return args -> {
            List<SampleTransaction> catalog = new ArrayList<>();
            var format = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).get();
            try (var reader = new InputStreamReader(
                    new ClassPathResource("data/sample_transactions.csv").getInputStream(), StandardCharsets.UTF_8);
                 var csv = format.parse(reader)) {
                for (var row : csv) {
                    var transfer = new TransferRequest(row.get("accountFrom"), row.get("accountTo"),
                            new BigDecimal(row.get("amount")), row.get("currency"),
                            TransferRequest.Type.valueOf(row.get("txType")),
                            Boolean.parseBoolean(row.get("shouldFail")), row.get("description"));
                    catalog.add(new SampleTransaction(row.get("txId"), transfer));
                }
            }
            transaction.executeWithoutResult(status -> {
                accounts.saveAll(List.of(new Account("OPERATING", "USD", "15000.00"),
                        new Account("PAYROLL", "USD", "2500.00"),
                        new Account("RESERVE", "USD", "30000.00"),
                        new Account("VENDORS", "USD", "1200.00")));
                samples.saveAll(catalog);
            });
            Objects.requireNonNull(listeners.getListenerContainer(TransactionMessaging.LISTENER_ID)).start();
        };
    }
}
