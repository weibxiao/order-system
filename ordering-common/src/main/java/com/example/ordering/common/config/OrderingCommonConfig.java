package com.example.ordering.common.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.orm.jpa.HibernatePropertiesCustomizer;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.apache.kafka.clients.admin.NewTopic;
import com.example.ordering.common.messaging.Topics;
import com.example.ordering.common.messaging.KafkaRetryMetrics;
import java.util.ArrayList;
import java.util.List;

@Configuration
@EnableScheduling
public class OrderingCommonConfig {

    /** Hibernate still updates each row's individual result, but sends compatible UPDATEs through JDBC batches. */
    @Bean
    HibernatePropertiesCustomizer outboxJdbcBatching(
            @Value("${outbox.relay.jdbc-batch-size:50}") int jdbcBatchSize) {
        return properties -> {
            properties.put("hibernate.jdbc.batch_size", jdbcBatchSize);
            properties.put("hibernate.order_updates", true);
        };
    }

    /** Declares every topic plus its dead-letter topic (same partition count, required by the DLT recoverer). */
    @Bean
    KafkaAdmin.NewTopics orderingTopics() {
        List<NewTopic> topics = new ArrayList<>();
        for (String name : Topics.ALL) {
            topics.add(TopicBuilder.name(name).partitions(3).build());
            topics.add(TopicBuilder.name(name + ".DLT").partitions(3).build());
        }
        return new KafkaAdmin.NewTopics(topics.toArray(NewTopic[]::new));
    }

    /**
     * Consumer-side retry: 5 retries with exponential back-off (1s, 2s, 4s, 8s, 15s), then the record is published to
     * "<topic>.DLT" and the partition moves on. Poison messages (bad JSON / unknown type) skip the retries.
     * Spring Boot applies this bean to all @KafkaListener containers.
     */
    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template, KafkaRetryMetrics retryMetrics) {
        var backOff = new ExponentialBackOffWithMaxRetries(5);
        backOff.setInitialInterval(1_000L);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(15_000L);
        var handler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(template), backOff);
        handler.addNotRetryableExceptions(IllegalArgumentException.class, JsonProcessingException.class);
        handler.setRetryListeners(retryMetrics);
        return handler;
    }
}
