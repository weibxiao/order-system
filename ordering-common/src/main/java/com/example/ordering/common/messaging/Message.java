package com.example.ordering.common.messaging;

import java.util.UUID;

/** Base type of everything that travels over Kafka. The order id is the saga id and the Kafka key. */
public interface Message {
    UUID orderId();
}
