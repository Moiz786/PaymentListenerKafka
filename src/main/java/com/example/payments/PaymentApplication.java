package com.example.payments;

import java.util.Map;

import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

@SpringBootApplication
public class PaymentApplication {

    public static void main(String[] args) {
        SpringApplication application = new SpringApplication(PaymentApplication.class);
        application.addInitializers(PaymentApplication::startBroker);
        application.run(args);
    }

    private static void startBroker(ConfigurableApplicationContext context) {
        if (!context.getEnvironment().getProperty("app.kafka.embedded", Boolean.class, true)) {
            return;
        }

        var broker = new EmbeddedKafkaKraftBroker(1, 1)
                .brokerListProperty("app.kafka.embedded-address")
                .brokerProperties(Map.of("auto.create.topics.enable", "false"));
        broker.afterPropertiesSet();
        LoggerFactory.getLogger(PaymentApplication.class).info("Embedded Kafka listening at {}",
                broker.getBrokersAsString());

        var factory = (DefaultListableBeanFactory) context.getBeanFactory();
        factory.registerSingleton("embeddedKafkaBroker", broker);
        factory.registerDisposableBean("embeddedKafkaBroker", broker);
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource(
                "embeddedKafka", Map.of("spring.kafka.bootstrap-servers", broker.getBrokersAsString())));
    }
}
