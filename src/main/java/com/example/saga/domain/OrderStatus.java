package com.example.saga.domain;

public enum OrderStatus {
    PENDING,
    PREPARING,
    COMMITTED,
    CANCELLED,
    FAILED
}
