package com.example.saga.event;

import java.util.UUID;

public record InventoryEvent(
    UUID eventId,
    UUID orderId,
    String productId,
    int quantity,
    String correlationId,
    EventType type,
    boolean success,
    String reason
) {}
