package com.example.saga.participant;

import com.example.saga.chaos.ChaosService;
import com.example.saga.config.KafkaConfig;
import com.example.saga.config.ResilienceConfig;
import com.example.saga.correlation.CorrelationUtils;
import com.example.saga.correlation.KafkaCorrelationHeaderInterceptor;
import com.example.saga.domain.InventoryItem;
import com.example.saga.domain.OutboxMessage;
import com.example.saga.event.EventType;
import com.example.saga.event.InventoryEvent;
import com.example.saga.event.OrderEvent;
import com.example.saga.idempotency.IdempotencyService;
import com.example.saga.metrics.SagaMetricsService;
import com.example.saga.repository.InventoryItemRepository;
import com.example.saga.repository.OutboxRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
public class InventoryParticipantService {

    private static final Logger log = LoggerFactory.getLogger(InventoryParticipantService.class);

    private final InventoryItemRepository inventoryRepository;
    private final OutboxRepository outboxRepository;
    private final IdempotencyService idempotencyService;
    private final SagaMetricsService metricsService;
    private final ChaosService chaosService;
    private final CircuitBreaker circuitBreaker;
    private final ObjectMapper objectMapper;

    public InventoryParticipantService(InventoryItemRepository inventoryRepository,
                                     OutboxRepository outboxRepository,
                                     IdempotencyService idempotencyService,
                                     SagaMetricsService metricsService,
                                     ChaosService chaosService,
                                     CircuitBreakerRegistry circuitBreakerRegistry,
                                     ObjectMapper objectMapper) {
        this.inventoryRepository = inventoryRepository;
        this.outboxRepository = outboxRepository;
        this.idempotencyService = idempotencyService;
        this.metricsService = metricsService;
        this.chaosService = chaosService;
        this.circuitBreaker = circuitBreakerRegistry.circuitBreaker(ResilienceConfig.INVENTORY_CB);
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaConfig.ORDER_EVENTS_TOPIC, groupId = "inventory-participant-group")
    @Transactional
    public void onOrderEvent(ConsumerRecord<String, String> record) {
        String correlationId = KafkaCorrelationHeaderInterceptor.extractCorrelationId(record.headers());
        CorrelationUtils.setCorrelationId(correlationId);

        try {
            OrderEvent event = objectMapper.readValue(record.value(), OrderEvent.class);
            metricsService.recordKafkaMessageProcessed(record.topic(), "inventory-participant");

            String lockKey = event.eventId().toString() + "_inventory_" + event.type();
            if (!idempotencyService.acquireProcessingLock(lockKey, "inventory-participant")) {
                return;
            }

            switch (event.type()) {
                case ORDER_PREPARE -> handlePrepare(event, correlationId);
                case ORDER_COMMIT -> handleCommit(event, correlationId);
                case ORDER_CANCEL -> handleCancel(event, correlationId);
                default -> log.debug("InventoryParticipant: Ignored event type {}", event.type());
            }
        } catch (Exception e) {
            log.error("InventoryParticipant error processing record: {}", e.getMessage(), e);
            throw new RuntimeException(e);
        } finally {
            CorrelationUtils.clear();
        }
    }

    private void handlePrepare(OrderEvent event, String correlationId) {
        log.info("Phase 1 Inventory Prepare: Verifying and reserving {} units for product [{}]",
                event.quantity(), event.productId());

        try {
            circuitBreaker.executeRunnable(() -> {
                chaosService.maybeInject("inventory");
            });
        } catch (Exception e) {
            log.error("Inventory CircuitBreaker or Chaos fault tripped: {}", e.getMessage());
            emitInventoryResult(event, correlationId, false, "Inventory Service Degraded: " + e.getMessage());
            return;
        }

        InventoryItem item = inventoryRepository.findById(event.productId())
                .orElseGet(() -> new InventoryItem(event.productId(), 50));

        if (item.getAvailableStock() >= event.quantity()) {
            // Reserve stock
            item.setAvailableStock(item.getAvailableStock() - event.quantity());
            item.setReservedStock(item.getReservedStock() + event.quantity());
            inventoryRepository.save(item);

            log.info("Phase 1 Inventory SUCCESS: Reserved {} units for product [{}]. Stock remaining: {}",
                    event.quantity(), event.productId(), item.getAvailableStock());
            emitInventoryResult(event, correlationId, true, "Stock successfully reserved");
        } else {
            log.warn("Phase 1 Inventory FAILED: Insufficient stock for product [{}]. Required={}, Available={}",
                    event.productId(), event.quantity(), item.getAvailableStock());
            emitInventoryResult(event, correlationId, false, "Insufficient product stock");
        }
    }

    private void handleCommit(OrderEvent event, String correlationId) {
        log.info("Phase 2 Inventory COMMIT: Permanently deducting {} units for product [{}]",
                event.quantity(), event.productId());

        inventoryRepository.findById(event.productId()).ifPresent(item -> {
            if (item.getReservedStock() >= event.quantity()) {
                item.setReservedStock(item.getReservedStock() - event.quantity());
                inventoryRepository.save(item);
                log.info("Inventory finalized. Product [{}] reserved stock cleared.", event.productId());
            }
        });
    }

    private void handleCancel(OrderEvent event, String correlationId) {
        log.info("Phase 2 Inventory ROLLBACK/COMPENSATE: Releasing reserved {} units back to product [{}]",
                event.quantity(), event.productId());

        inventoryRepository.findById(event.productId()).ifPresent(item -> {
            int releaseQty = Math.min(item.getReservedStock(), event.quantity());
            item.setReservedStock(item.getReservedStock() - releaseQty);
            item.setAvailableStock(item.getAvailableStock() + releaseQty);
            inventoryRepository.save(item);
            log.info("Inventory compensation complete. Product [{}] stock restored to {}",
                    event.productId(), item.getAvailableStock());
        });
    }

    private void emitInventoryResult(OrderEvent orderEvent, String correlationId, boolean success, String reason) {
        InventoryEvent event = new InventoryEvent(
                UUID.randomUUID(),
                orderEvent.orderId(),
                orderEvent.productId(),
                orderEvent.quantity(),
                correlationId,
                success ? EventType.INVENTORY_PREPARED : EventType.INVENTORY_FAILED,
                success,
                reason
        );

        try {
            String payload = objectMapper.writeValueAsString(event);
            OutboxMessage outbox = new OutboxMessage(
                    UUID.randomUUID(),
                    "Inventory",
                    orderEvent.orderId().toString(),
                    event.type().name(),
                    KafkaConfig.INVENTORY_EVENTS_TOPIC,
                    payload,
                    correlationId
            );
            outboxRepository.save(outbox);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize InventoryEvent outbox message: {}", e.getMessage(), e);
            throw new RuntimeException(e);
        }
    }
}
