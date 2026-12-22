package com.example.ordering.payment;

import com.example.ordering.common.messaging.MessageCodec;
import com.example.ordering.common.messaging.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentCommandListener {

    private final MessageCodec codec;
    private final PaymentService service;

    public PaymentCommandListener(MessageCodec codec, PaymentService service) {
        this.codec = codec;
        this.service = service;
    }

    @KafkaListener(topics = Topics.PAYMENT_COMMANDS, groupId = "${spring.application.name}",
            containerFactory = "paymentKafkaListenerContainerFactory")
    public void onCommand(ConsumerRecord<String, String> record) {
        var envelope = codec.decode(record);
        service.handle(envelope.messageId(), envelope.message());
    }
}
