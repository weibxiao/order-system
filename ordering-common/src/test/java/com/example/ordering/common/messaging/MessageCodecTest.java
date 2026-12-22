package com.example.ordering.common.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class MessageCodecTest {

    private final MessageCodec codec = new MessageCodec(new ObjectMapper());

    @Test
    void roundTripsACommand() {
        var original = new Commands.ReserveInventory(UUID.randomUUID(),
                List.of(new Commands.OrderLine("SKU-1", 2, new BigDecimal("9.99"))));

        Message copy = codec.fromJson(codec.typeOf(original), codec.toJson(original));

        assertEquals(original, copy);
    }

    @Test
    void unknownTypeIsRejectedAsIllegalArgument() {
        assertThrows(IllegalArgumentException.class, () -> codec.fromJson("Nope", "{}"));
    }
}
