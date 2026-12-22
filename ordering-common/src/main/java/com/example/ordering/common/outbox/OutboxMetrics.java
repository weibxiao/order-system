package com.example.ordering.common.outbox;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/** Actuator metric exposing the current number of parked outbox events. */
@Component
public class OutboxMetrics {

    public OutboxMetrics(OutboxRepository repository, MeterRegistry meterRegistry) {
        Gauge.builder("outbox.events.failed", repository,
                        repo -> repo.countByStatus(OutboxEvent.Status.FAILED))
                .description("Number of outbox events parked after exhausting publish attempts")
                .register(meterRegistry);
        Gauge.builder("outbox.events.pending", repository,
                        repo -> repo.countByStatus(OutboxEvent.Status.NEW))
                .description("Number of outbox events awaiting publication or retry")
                .register(meterRegistry);
    }
}
