package com.example.payments;

import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
class KafkaConfiguration {

    @Bean
    KafkaAdmin.NewTopics transactionTopics(@Value("${app.kafka.topic}") String topic,
                                          @Value("${app.kafka.dlq}") String dlq) {
        return new KafkaAdmin.NewTopics(
                TopicBuilder.name(topic).partitions(1).replicas(1).build(),
                TopicBuilder.name(dlq).partitions(1).replicas(1).build());
    }

    @Bean
    DefaultErrorHandler transactionErrorHandler(KafkaTemplate<String, String> kafka,
                                                @Value("${app.kafka.dlq}") String dlq) {
        var recoverer = new DeadLetterPublishingRecoverer(kafka,
                (record, exception) -> new TopicPartition(dlq, -1));
        recoverer.setFailIfSendResultIsError(true);
        return new DefaultErrorHandler(recoverer, new FixedBackOff(1000, 0));
    }
}
