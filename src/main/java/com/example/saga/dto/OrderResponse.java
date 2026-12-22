package com.example.saga.dto;

import com.example.saga.domain.Order;
import com.example.saga.domain.OrderStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record OrderResponse(
    UUID id,
    String customerId,
    String productId,
    int quantity,
    BigDecimal amount,
    OrderStatus status,
    String correlationId,
    boolean paymentPrepared,
    boolean inventoryPrepared,
    Instant createdAt,
    Instant updatedAt
) {
    public static OrderResponse from(Order order) {
        return new OrderResponse(
            order.getId(),
            order.getCustomerId(),
            order.getProductId(),
            order.getQuantity(),
            order.getAmount(),
            order.getStatus(),
            order.getCorrelationId(),
            order.isPaymentPrepared(),
            order.isInventoryPrepared(),
            order.getCreatedAt(),
            order.getUpdatedAt()
        );
    }
}
