package com.example.ordering.inventory;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.example.ordering.common.messaging.Message;
import com.example.ordering.common.messaging.MessageCodec;
import java.util.List;
import java.util.UUID;
import com.example.ordering.common.messaging.Commands.ReserveInventory;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class InventoryCommandListenerTest {

    @Mock MessageCodec codec;
    @Mock InventoryService service;
    @InjectMocks InventoryCommandListener listener;

    @Test
    void forwardsDecodedCommand() {
        var record = new ConsumerRecord<String, String>("inventory.commands", 0, 17L, "order-1", "payload");
        Message command = new ReserveInventory(UUID.randomUUID(), List.of());
        when(codec.decode(record)).thenReturn(new MessageCodec.Envelope("message-1", command));

        listener.onCommand(record);

        verify(service).handle("message-1", command);
    }

    @Test
    void propagatesProcessingFailureSoKafkaRetriesAndEventuallyDeadLettersRecord() {
        var record = new ConsumerRecord<String, String>("inventory.commands", 2, 17L, "order-1", "payload");
        Message command = new ReserveInventory(UUID.randomUUID(), List.of());
        when(codec.decode(record)).thenReturn(new MessageCodec.Envelope("message-1", command));
        doThrow(new IllegalStateException("database unavailable"))
                .when(service).handle("message-1", command);

        assertThrows(IllegalStateException.class, () -> listener.onCommand(record));
        verify(service).handle("message-1", command);
    }
}
