package com.example.saga.event;

import java.math.BigDecimal;
import java.util.UUID;

public record OrderEvent(
    UUID eventId,
    UUID orderId,
    String customerId,
    String productId,
    int quantity,
    BigDecimal amount,
    String correlationId,
    EventType type,
    String reason
) {}
