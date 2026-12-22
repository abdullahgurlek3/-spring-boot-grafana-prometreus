package com.example.saga.controller;

import com.example.saga.config.ResilienceConfig;
import com.example.saga.correlation.CorrelationUtils;
import com.example.saga.domain.Order;
import com.example.saga.dto.CreateOrderRequest;
import com.example.saga.dto.OrderResponse;
import com.example.saga.repository.OrderRepository;
import com.example.saga.saga.OrderSagaOrchestrator;
import io.github.resilience4j.ratelimiter.annotation.RateLimiter;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
@Tag(name = "Orders & Saga Transactions", description = "Endpoints to initiate and monitor distributed 2PC Saga transactions")
public class OrderController {

    private final OrderSagaOrchestrator sagaOrchestrator;
    private final OrderRepository orderRepository;

    public OrderController(OrderSagaOrchestrator sagaOrchestrator, OrderRepository orderRepository) {
        this.sagaOrchestrator = sagaOrchestrator;
        this.orderRepository = orderRepository;
    }

    @PostMapping
    @RateLimiter(name = ResilienceConfig.ORDER_RATE_LIMITER)
    @Operation(summary = "Initiate a distributed Saga 2PC Order transaction")
    public ResponseEntity<OrderResponse> createOrder(
            @Valid @RequestBody CreateOrderRequest request,
            @Parameter(description = "Optional custom Correlation ID for end-to-end tracing")
            @RequestHeader(value = CorrelationUtils.CORRELATION_ID_HEADER, required = false) String correlationIdHeader) {

        String correlationId = CorrelationUtils.getOrGenerate(correlationIdHeader);
        CorrelationUtils.setCorrelationId(correlationId);

        Order order = sagaOrchestrator.initiateOrder(request, correlationId);
        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .header(CorrelationUtils.CORRELATION_ID_HEADER, correlationId)
                .body(OrderResponse.from(order));
    }

    @GetMapping("/{id}")
    @Operation(summary = "Get order details and current Saga status")
    public ResponseEntity<OrderResponse> getOrderById(@PathVariable UUID id) {
        return orderRepository.findById(id)
                .map(OrderResponse::from)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @GetMapping
    @Operation(summary = "List all orders")
    public ResponseEntity<List<OrderResponse>> listOrders() {
        List<OrderResponse> orders = orderRepository.findAll().stream()
                .map(OrderResponse::from)
                .toList();
        return ResponseEntity.ok(orders);
    }
}
