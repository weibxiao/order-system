package com.example.ordering.shipping;

import com.example.ordering.common.messaging.MessageCodec;
import com.example.ordering.common.messaging.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class ShippingCommandListener {

    private final MessageCodec codec;
    private final ShippingService service;

    public ShippingCommandListener(MessageCodec codec, ShippingService service) {
        this.codec = codec;
        this.service = service;
    }

    @KafkaListener(topics = Topics.SHIPPING_COMMANDS, groupId = "${spring.application.name}",
            containerFactory = "shippingKafkaListenerContainerFactory")
    public void onCommand(ConsumerRecord<String, String> record) {
        var envelope = codec.decode(record);
        service.handle(envelope.messageId(), envelope.message());
    }
}
