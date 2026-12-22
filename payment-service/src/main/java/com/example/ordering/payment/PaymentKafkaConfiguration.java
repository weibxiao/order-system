package com.example.ordering.payment;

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
public class PaymentKafkaConfiguration {

    private static final Logger log = LoggerFactory.getLogger(PaymentKafkaConfiguration.class);

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, String> paymentKafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory,
            KafkaTemplate<String, String> kafkaTemplate,
            KafkaRetryMetrics retryMetrics,
            @Value("${payment.kafka.dlt-topic:payment.commands.DLT}") String dltTopic,
            @Value("${payment.kafka.retry.max-retries:5}") int maxRetries,
            @Value("${payment.kafka.retry.initial-interval-ms:1000}") long initialIntervalMs,
            @Value("${payment.kafka.retry.multiplier:2.0}") double multiplier,
            @Value("${payment.kafka.retry.max-interval-ms:15000}") long maxIntervalMs) {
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
                log.warn("Payment command processing failed: topic={}, partition={}, offset={}, key={}, deliveryAttempt={}",
                        record.topic(), record.partition(), record.offset(), record.key(), deliveryAttempt, exception);
            }

            @Override
            public void recovered(org.apache.kafka.clients.consumer.ConsumerRecord<?, ?> record, Exception exception) {
                log.warn("Payment command recovered to DLT {}: topic={}, partition={}, offset={}, key={}", dltTopic,
                        record.topic(), record.partition(), record.offset(), record.key(), exception);
            }
        });

        var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }
}
