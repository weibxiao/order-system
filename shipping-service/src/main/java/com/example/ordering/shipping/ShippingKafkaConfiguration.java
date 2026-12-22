package com.example.ordering.shipping;

import com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import com.example.ordering.common.messaging.KafkaRetryMetrics;

@Configuration
public class ShippingKafkaConfiguration {

    private static final Logger log = LoggerFactory.getLogger(ShippingKafkaConfiguration.class);

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, String> shippingKafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            KafkaTemplate<String, String> kafkaTemplate,
            KafkaRetryMetrics retryMetrics,
            @Value("${shipping.kafka.dlt-topic:shipping.commands.DLT}") String dltTopic,
            @Value("${shipping.kafka.retry.max-retries:5}") int maxRetries,
            @Value("${shipping.kafka.retry.initial-interval-ms:1000}") long initialIntervalMs,
            @Value("${shipping.kafka.retry.multiplier:2.0}") double multiplier,
            @Value("${shipping.kafka.retry.max-interval-ms:15000}") long maxIntervalMs) {
        var backOff = new ExponentialBackOffWithMaxRetries(maxRetries);
        backOff.setInitialInterval(initialIntervalMs);
        backOff.setMultiplier(multiplier);
        backOff.setMaxInterval(maxIntervalMs);

        var recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, exception) -> new TopicPartition(dltTopic, record.partition()));
        var errorHandler = new DefaultErrorHandler(recoverer, backOff);
        errorHandler.addNotRetryableExceptions(IllegalArgumentException.class, JsonProcessingException.class);
        errorHandler.setRetryListeners(retryMetrics);
        errorHandler.setRetryListeners(new RetryListener() {
            @Override
            public void failedDelivery(org.apache.kafka.clients.consumer.ConsumerRecord<?, ?> record,
                                       Exception exception, int deliveryAttempt) {
                log.warn("Shipping command processing failed: topic={}, partition={}, offset={}, key={}, deliveryAttempt={}",
                        record.topic(), record.partition(), record.offset(), record.key(), deliveryAttempt, exception);
            }

            @Override
            public void recovered(org.apache.kafka.clients.consumer.ConsumerRecord<?, ?> record, Exception exception) {
                log.warn("Shipping command recovered to DLT {}: topic={}, partition={}, offset={}, key={}", dltTopic,
                        record.topic(), record.partition(), record.offset(), record.key(), exception);
            }
        });

        var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }
}
