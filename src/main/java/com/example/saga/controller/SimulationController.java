package com.example.saga.controller;

import com.example.saga.chaos.ChaosService;
import com.example.saga.config.ResilienceConfig;
import com.example.saga.domain.CustomerBalance;
import com.example.saga.domain.InventoryItem;
import com.example.saga.dto.SimulationStateResponse;
import com.example.saga.repository.CustomerBalanceRepository;
import com.example.saga.repository.InventoryItemRepository;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/simulation")
@Tag(name = "Chaos & Resilience Simulation", description = "Control fault injection, observe balances, stock, and circuit breaker states")
public class SimulationController {

    private final CustomerBalanceRepository balanceRepository;
    private final InventoryItemRepository inventoryRepository;
    private final ChaosService chaosService;
    private final CircuitBreakerRegistry circuitBreakerRegistry;
    private final com.example.saga.metrics.JvmGcLogger gcLogger;

    public SimulationController(CustomerBalanceRepository balanceRepository,
                                InventoryItemRepository inventoryRepository,
                                ChaosService chaosService,
                                CircuitBreakerRegistry circuitBreakerRegistry,
                                com.example.saga.metrics.JvmGcLogger gcLogger) {
        this.balanceRepository = balanceRepository;
        this.inventoryRepository = inventoryRepository;
        this.chaosService = chaosService;
        this.circuitBreakerRegistry = circuitBreakerRegistry;
        this.gcLogger = gcLogger;
    }

    @GetMapping("/state")
    @Operation(summary = "Get complete system simulation state, balances, stocks, and circuit breaker status")
    public ResponseEntity<SimulationStateResponse> getState() {
        List<CustomerBalance> balances = balanceRepository.findAll();
        List<InventoryItem> items = inventoryRepository.findAll();

        CircuitBreaker paymentCb = circuitBreakerRegistry.circuitBreaker(ResilienceConfig.PAYMENT_CB);
        CircuitBreaker inventoryCb = circuitBreakerRegistry.circuitBreaker(ResilienceConfig.INVENTORY_CB);

        Map<String, String> cbStates = Map.of(
                ResilienceConfig.PAYMENT_CB, paymentCb.getState().name(),
                ResilienceConfig.INVENTORY_CB, inventoryCb.getState().name()
        );

        return ResponseEntity.ok(new SimulationStateResponse(
                balances,
                items,
                chaosService.getSettings(),
                cbStates
        ));
    }

    @PostMapping("/chaos/latency")
    @Operation(summary = "Inject artificial latency into a participant service (tests Saga Watchdog Timeout)")
    public ResponseEntity<Map<String, Object>> injectLatency(
            @RequestParam String service,
            @RequestParam long delayMs) {
        chaosService.setLatency(service, delayMs);
        return ResponseEntity.ok(Map.of("message", "Injected " + delayMs + " ms latency into " + service));
    }

    @PostMapping("/chaos/exception")
    @Operation(summary = "Force a participant service to throw runtime exceptions (trips Circuit Breakers & DLQ)")
    public ResponseEntity<Map<String, Object>> injectException(
            @RequestParam String service,
            @RequestParam boolean enabled) {
        chaosService.setException(service, enabled);
        return ResponseEntity.ok(Map.of("message", "Exception injection for " + service + " set to " + enabled));
    }

    @PostMapping("/chaos/reset")
    @Operation(summary = "Reset all chaos injections and reset circuit breakers")
    public ResponseEntity<Map<String, Object>> resetChaos() {
        chaosService.reset();
        circuitBreakerRegistry.circuitBreaker(ResilienceConfig.PAYMENT_CB).reset();
        circuitBreakerRegistry.circuitBreaker(ResilienceConfig.INVENTORY_CB).reset();
        return ResponseEntity.ok(Map.of("message", "All chaos faults cleared and circuit breakers reset."));
    }

    @PostMapping("/seed")
    @Operation(summary = "Reset and seed default customer balances and inventory stock")
    public ResponseEntity<Map<String, Object>> seedData() {
        balanceRepository.save(new CustomerBalance("CUST_100", BigDecimal.valueOf(500.00)));
        inventoryRepository.save(new InventoryItem("PROD_100", 50));
        return ResponseEntity.ok(Map.of("message", "Seeded CUST_100 with $500.00 balance and PROD_100 with 50 units."));
    }

    @PostMapping("/gc")
    @Operation(summary = "Trigger JVM Garbage Collection to observe GC log events in Loki")
    public ResponseEntity<Map<String, String>> triggerGc() {
        System.gc();
        return ResponseEntity.ok(Map.of("message", "Triggered System.gc()"));
    }

    @GetMapping("/gc/stats")
    @Operation(summary = "Get historical JVM GC pause statistics and recent stop-the-world events")
    public ResponseEntity<Map<String, Object>> getGcStats() {
        return ResponseEntity.ok(gcLogger.getGcStats());
    }
}
