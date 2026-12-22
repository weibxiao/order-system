package com.example.ordering.inventory;

import com.example.ordering.common.messaging.MessageCodec;
import com.example.ordering.common.messaging.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class InventoryCommandListener {

    private final MessageCodec codec;
    private final InventoryService service;

    public InventoryCommandListener(MessageCodec codec, InventoryService service) {
        this.codec = codec;
        this.service = service;
    }

    @KafkaListener(topics = Topics.INVENTORY_COMMANDS, groupId = "${spring.application.name}",
            containerFactory = "inventoryKafkaListenerContainerFactory")
    public void onCommand(ConsumerRecord<String, String> record) {
        var envelope = codec.decode(record);
        service.handle(envelope.messageId(), envelope.message());
    }
}
