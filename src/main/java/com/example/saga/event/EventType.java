package com.example.saga.event;

public enum EventType {
    ORDER_PREPARE,
    ORDER_COMMIT,
    ORDER_CANCEL,
    PAYMENT_PREPARED,
    PAYMENT_FAILED,
    INVENTORY_PREPARED,
    INVENTORY_FAILED
}
