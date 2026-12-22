package com.example.ordering.common.messaging;

import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.stereotype.Component;

/** Exposes retry and DLT recovery counts, tagged by source topic, for alerting. */
@Component
public class KafkaRetryMetrics implements RetryListener {

    private final MeterRegistry meters;

    public KafkaRetryMetrics(MeterRegistry meters) {
        this.meters = meters;
    }

    @Override
    public void failedDelivery(ConsumerRecord<?, ?> record, Exception exception, int deliveryAttempt) {
        meters.counter("kafka.consumer.retry.failures", "topic", record.topic())
                .increment();
    }

    @Override
    public void recovered(ConsumerRecord<?, ?> record, Exception exception) {
        meters.counter("kafka.consumer.dlt.records", "topic", record.topic() + ".DLT")
                .increment();
    }
}
