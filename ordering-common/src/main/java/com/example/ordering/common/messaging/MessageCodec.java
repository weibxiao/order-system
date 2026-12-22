package com.example.ordering.common.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.stereotype.Component;

/**
 * JSON (de)serialisation of messages. The concrete type travels in the "messageType" header and the
 * unique id (used for consumer-side de-duplication) in the "messageId" header.
 * Malformed input throws IllegalArgumentException, which the Kafka error handler treats as
 * non-retryable and sends straight to the dead-letter topic.
 */
@Component
public class MessageCodec {

    public static final String HEADER_MESSAGE_ID = "messageId";
    public static final String HEADER_MESSAGE_TYPE = "messageType";

    private static final List<Class<? extends Message>> KNOWN_TYPES = List.of(
            Commands.ReserveInventory.class, Commands.ReleaseInventory.class,
            Commands.ProcessPayment.class, Commands.RefundPayment.class,
            Commands.CreateShipment.class, Commands.SendNotification.class,
            Replies.InventoryReserved.class, Replies.InventoryRejected.class,
            Replies.PaymentCompleted.class, Replies.PaymentFailed.class,
            Replies.ShipmentCreated.class, Replies.ShipmentFailed.class);

    private static final Map<String, Class<? extends Message>> REGISTRY = KNOWN_TYPES.stream()
            .collect(Collectors.toUnmodifiableMap(Class::getSimpleName, Function.identity()));

    private final ObjectMapper objectMapper;

    public MessageCodec(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public String typeOf(Message message) {
        return message.getClass().getSimpleName();
    }

    public String toJson(Message message) {
        try {
            return objectMapper.writeValueAsString(message);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Cannot serialise " + typeOf(message), e);
        }
    }

    public Message fromJson(String type, String json) {
        Class<? extends Message> clazz = REGISTRY.get(type);
        if (clazz == null) {
            throw new IllegalArgumentException("Unknown message type: " + type);
        }
        try {
            return objectMapper.readValue(json, clazz);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Cannot deserialise " + type, e);
        }
    }

    public Envelope decode(ConsumerRecord<String, String> record) {
        String type = header(record, HEADER_MESSAGE_TYPE);
        String id = header(record, HEADER_MESSAGE_ID);
        return new Envelope(id, fromJson(type, record.value()));
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header h = record.headers().lastHeader(name);
        if (h == null) {
            throw new IllegalArgumentException("Missing header '" + name + "' on " + record.topic());
        }
        return new String(h.value(), StandardCharsets.UTF_8);
    }

    public record Envelope(String messageId, Message message) {}
}
