package com.example.ordering.order.saga;

import com.example.ordering.common.messaging.MessageCodec;
import com.example.ordering.common.messaging.Reply;
import com.example.ordering.common.messaging.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class SagaReplyListener {

    private final MessageCodec codec;
    private final OrderSagaOrchestrator orchestrator;

    public SagaReplyListener(MessageCodec codec, OrderSagaOrchestrator orchestrator) {
        this.codec = codec;
        this.orchestrator = orchestrator;
    }

    @KafkaListener(topics = Topics.SAGA_REPLIES, groupId = "${spring.application.name}")
    public void onReply(ConsumerRecord<String, String> record) {
        var envelope = codec.decode(record);
        if (envelope.message() instanceof Reply reply) {
            orchestrator.handle(envelope.messageId(), reply);
        } else {
            throw new IllegalArgumentException("Unexpected message on " + record.topic() + ": " + envelope.message());
        }
    }
}
