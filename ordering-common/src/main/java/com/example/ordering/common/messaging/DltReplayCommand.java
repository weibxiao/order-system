package com.example.ordering.common.messaging;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/** One-shot operator command to republish one DLT record while preserving its key, value, and headers. */
@Component
@ConditionalOnProperty(name = "kafka.dlt.replay.source-topic")
public class DltReplayCommand implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(DltReplayCommand.class);

    private final ConsumerFactory<String, String> consumers;
    private final KafkaTemplate<String, String> kafka;
    private final String sourceTopic;
    private final int sourcePartition;
    private final long sourceOffset;
    private final String targetTopic;
    private final int targetPartition;
    private final String requestedBy;

    public DltReplayCommand(ConsumerFactory<String, String> consumers, KafkaTemplate<String, String> kafka,
                            @Value("${kafka.dlt.replay.source-topic}") String sourceTopic,
                            @Value("${kafka.dlt.replay.source-partition}") int sourcePartition,
                            @Value("${kafka.dlt.replay.source-offset}") long sourceOffset,
                            @Value("${kafka.dlt.replay.target-topic}") String targetTopic,
                            @Value("${kafka.dlt.replay.target-partition:${kafka.dlt.replay.source-partition}}") int targetPartition,
                            @Value("${kafka.dlt.replay.requested-by}") String requestedBy) {
        this.consumers = consumers;
        this.kafka = kafka;
        this.sourceTopic = sourceTopic;
        this.sourcePartition = sourcePartition;
        this.sourceOffset = sourceOffset;
        this.targetTopic = targetTopic;
        this.targetPartition = targetPartition;
        this.requestedBy = requestedBy;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        if (requestedBy == null || requestedBy.isBlank()) {
            throw new IllegalArgumentException("kafka.dlt.replay.requested-by must identify the operator");
        }
        var source = new TopicPartition(sourceTopic, sourcePartition);
        ConsumerRecord<String, String> record = readExactRecord(source);
        var replay = new ProducerRecord<String, String>(targetTopic, targetPartition,
                record.key(), record.value(), record.headers());
        var result = kafka.send(replay).get(30, TimeUnit.SECONDS);
        log.warn("Operator {} replayed DLT record {}-{}@{} as {}-{}@{} with key {} and preserved headers",
                requestedBy, sourceTopic, sourcePartition, sourceOffset,
                result.getRecordMetadata().topic(), result.getRecordMetadata().partition(),
                result.getRecordMetadata().offset(), record.key());
    }

    private ConsumerRecord<String, String> readExactRecord(TopicPartition source) {
        String clientId = "dlt-replay-" + UUID.randomUUID();
        try (Consumer<String, String> consumer = consumers.createConsumer(clientId, "", "")) {
            consumer.assign(java.util.List.of(source));
            consumer.seek(source, sourceOffset);
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofSeconds(1))) {
                    if (record.offset() == sourceOffset) return record;
                }
            }
        }
        throw new IllegalArgumentException("DLT record not found at " + sourceTopic + "-"
                + sourcePartition + " offset " + sourceOffset);
    }
}
