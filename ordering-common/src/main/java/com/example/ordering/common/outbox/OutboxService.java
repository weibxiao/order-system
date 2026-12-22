package com.example.ordering.common.outbox;

import com.example.ordering.common.messaging.Message;
import com.example.ordering.common.messaging.MessageCodec;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Transactional outbox: business code calls {@link #enqueue} instead of talking to Kafka. The row is committed
 * atomically with the business state change; {@link OutboxRelay} publishes it afterwards.
 */
@Service
public class OutboxService {

    private final OutboxRepository repository;
    private final MessageCodec codec;

    public OutboxService(OutboxRepository repository, MessageCodec codec) {
        this.repository = repository;
        this.codec = codec;
    }

    /** MANDATORY: fails fast if someone calls it outside a business transaction (which would defeat the pattern). */
    @Transactional(propagation = Propagation.MANDATORY)
    public void enqueue(String topic, Message message) {
        repository.save(new OutboxEvent(topic, message.orderId().toString(), codec.typeOf(message), codec.toJson(message)));
    }
}
