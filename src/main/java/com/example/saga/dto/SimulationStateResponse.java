package com.example.saga.dto;

import com.example.saga.domain.CustomerBalance;
import com.example.saga.domain.InventoryItem;

import java.util.List;
import java.util.Map;

public record SimulationStateResponse(
    List<CustomerBalance> customerBalances,
    List<InventoryItem> inventoryItems,
    Map<String, Object> chaosSettings,
    Map<String, String> circuitBreakerStates
) {}
