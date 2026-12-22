package com.example.saga.event;

import java.math.BigDecimal;
import java.util.UUID;

public record PaymentEvent(
    UUID eventId,
    UUID orderId,
    String customerId,
    BigDecimal amount,
    String correlationId,
    EventType type,
    boolean success,
    String reason
) {}
