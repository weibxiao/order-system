package com.example.ordering.notification;

import com.example.ordering.common.messaging.MessageCodec;
import com.example.ordering.common.messaging.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class NotificationCommandListener {

    private final MessageCodec codec;
    private final NotificationService service;

    public NotificationCommandListener(MessageCodec codec, NotificationService service) {
        this.codec = codec;
        this.service = service;
    }

    @KafkaListener(topics = Topics.NOTIFICATION_COMMANDS, groupId = "${spring.application.name}",
            containerFactory = "notificationKafkaListenerContainerFactory")
    public void onCommand(ConsumerRecord<String, String> record) {
        var envelope = codec.decode(record);
        service.handle(envelope.messageId(), envelope.message());
    }
}
