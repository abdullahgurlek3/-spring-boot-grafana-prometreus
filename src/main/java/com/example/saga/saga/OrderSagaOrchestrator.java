package com.example.saga.saga;

import com.example.saga.config.KafkaConfig;
import com.example.saga.correlation.CorrelationUtils;
import com.example.saga.correlation.KafkaCorrelationHeaderInterceptor;
import com.example.saga.domain.Order;
import com.example.saga.domain.OrderStatus;
import com.example.saga.domain.OutboxMessage;
import com.example.saga.dto.CreateOrderRequest;
import com.example.saga.event.EventType;
import com.example.saga.event.InventoryEvent;
import com.example.saga.event.OrderEvent;
import com.example.saga.event.PaymentEvent;
import com.example.saga.idempotency.IdempotencyService;
import com.example.saga.metrics.SagaMetricsService;
import com.example.saga.repository.OrderRepository;
import com.example.saga.repository.OutboxRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
public class OrderSagaOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(OrderSagaOrchestrator.class);

    private final OrderRepository orderRepository;
    private final OutboxRepository outboxRepository;
    private final IdempotencyService idempotencyService;
    private final SagaMetricsService metricsService;
    private final ObjectMapper objectMapper;

    public OrderSagaOrchestrator(OrderRepository orderRepository,
                                 OutboxRepository outboxRepository,
                                 IdempotencyService idempotencyService,
                                 SagaMetricsService metricsService,
                                 ObjectMapper objectMapper) {
        this.orderRepository = orderRepository;
        this.outboxRepository = outboxRepository;
        this.idempotencyService = idempotencyService;
        this.metricsService = metricsService;
        this.objectMapper = objectMapper;
    }

    /**
     * Phase 1: Initiate Order and Dispatch Prepare Event via Transactional Outbox
     */
    @Transactional
    public Order initiateOrder(CreateOrderRequest request, String correlationId) {
        UUID orderId = UUID.randomUUID();
        Order order = new Order(
                orderId,
                request.customerId(),
                request.productId(),
                request.quantity(),
                request.amount(),
                correlationId
        );
        orderRepository.save(order);

        OrderEvent prepareEvent = new OrderEvent(
                UUID.randomUUID(),
                orderId,
                order.getCustomerId(),
                order.getProductId(),
                order.getQuantity(),
                order.getAmount(),
                correlationId,
                EventType.ORDER_PREPARE,
                "Initial prepare request"
        );

        saveOutboxEvent(orderId.toString(), EventType.ORDER_PREPARE.name(),
                KafkaConfig.ORDER_EVENTS_TOPIC, prepareEvent, correlationId);

        metricsService.recordSagaTransaction("initiated");
        log.info("Saga Orchestrator: Initiated order [id={}, correlationId={}] in status PREPARING",
                orderId, correlationId);

        return order;
    }

    /**
     * Phase 2 Coordinator: Listen for Payment Preparation Responses
     */
    @KafkaListener(topics = KafkaConfig.PAYMENT_EVENTS_TOPIC, groupId = "saga-orchestrator-group")
    @Transactional
    public void onPaymentEvent(ConsumerRecord<String, String> record) {
        String correlationId = KafkaCorrelationHeaderInterceptor.extractCorrelationId(record.headers());
        CorrelationUtils.setCorrelationId(correlationId);

        try {
            PaymentEvent event = objectMapper.readValue(record.value(), PaymentEvent.class);
            metricsService.recordKafkaMessageProcessed(record.topic(), "received");

            if (!idempotencyService.acquireProcessingLock(event.eventId().toString(), "saga-orchestrator-payment")) {
                return;
            }

            Order order = orderRepository.findByIdWithLock(event.orderId()).orElse(null);
            if (order == null || order.getStatus() != OrderStatus.PREPARING) {
                log.warn("Ignored payment event for order [id={}] - state is not PREPARING", event.orderId());
                return;
            }

            if (event.success()) {
                order.setPaymentPrepared(true);
                log.info("Payment confirmed PREPARED for order [id={}, correlationId={}]",
                        order.getId(), correlationId);
                checkAndCompletePhase2(order, correlationId);
            } else {
                log.warn("Payment FAILED for order [id={}]: {}. Triggering global rollback.",
                        order.getId(), event.reason());
                triggerGlobalRollback(order, correlationId, "Payment failure: " + event.reason());
            }

            orderRepository.save(order);
        } catch (Exception e) {
            log.error("Failed to process payment event from Kafka: {}", e.getMessage(), e);
            throw new RuntimeException(e);
        } finally {
            CorrelationUtils.clear();
        }
    }

    /**
     * Phase 2 Coordinator: Listen for Inventory Preparation Responses
     */
    @KafkaListener(topics = KafkaConfig.INVENTORY_EVENTS_TOPIC, groupId = "saga-orchestrator-group")
    @Transactional
    public void onInventoryEvent(ConsumerRecord<String, String> record) {
        String correlationId = KafkaCorrelationHeaderInterceptor.extractCorrelationId(record.headers());
        CorrelationUtils.setCorrelationId(correlationId);

        try {
            InventoryEvent event = objectMapper.readValue(record.value(), InventoryEvent.class);
            metricsService.recordKafkaMessageProcessed(record.topic(), "received");

            if (!idempotencyService.acquireProcessingLock(event.eventId().toString(), "saga-orchestrator-inventory")) {
                return;
            }

            Order order = orderRepository.findByIdWithLock(event.orderId()).orElse(null);
            if (order == null || order.getStatus() != OrderStatus.PREPARING) {
                log.warn("Ignored inventory event for order [id={}] - state is not PREPARING", event.orderId());
                return;
            }

            if (event.success()) {
                order.setInventoryPrepared(true);
                log.info("Inventory confirmed PREPARED for order [id={}, correlationId={}]",
                        order.getId(), correlationId);
                checkAndCompletePhase2(order, correlationId);
            } else {
                log.warn("Inventory FAILED for order [id={}]: {}. Triggering global rollback.",
                        order.getId(), event.reason());
                triggerGlobalRollback(order, correlationId, "Inventory failure: " + event.reason());
            }

            orderRepository.save(order);
        } catch (Exception e) {
            log.error("Failed to process inventory event from Kafka: {}", e.getMessage(), e);
            throw new RuntimeException(e);
        } finally {
            CorrelationUtils.clear();
        }
    }

    private void checkAndCompletePhase2(Order order, String correlationId) {
        if (order.isPaymentPrepared() && order.isInventoryPrepared()) {
            order.setStatus(OrderStatus.COMMITTED);
            log.info("GLOBAL COMMIT: Both participants successfully prepared. Order [id={}, correlationId={}] is COMMITTED.",
                    order.getId(), correlationId);

            OrderEvent commitEvent = new OrderEvent(
                    UUID.randomUUID(),
                    order.getId(),
                    order.getCustomerId(),
                    order.getProductId(),
                    order.getQuantity(),
                    order.getAmount(),
                    correlationId,
                    EventType.ORDER_COMMIT,
                    "Both payment and inventory prepared successfully"
            );

            saveOutboxEvent(order.getId().toString(), EventType.ORDER_COMMIT.name(),
                    KafkaConfig.ORDER_EVENTS_TOPIC, commitEvent, correlationId);

            metricsService.recordSagaTransaction("committed");
        }
    }

    public void triggerGlobalRollback(Order order, String correlationId, String reason) {
        if (order.getStatus() == OrderStatus.CANCELLED) {
            return;
        }

        order.setStatus(OrderStatus.CANCELLED);
        log.warn("GLOBAL ROLLBACK: Order [id={}, correlationId={}] CANCELLED. Reason: {}",
                order.getId(), correlationId, reason);

        OrderEvent cancelEvent = new OrderEvent(
                UUID.randomUUID(),
                order.getId(),
                order.getCustomerId(),
                order.getProductId(),
                order.getQuantity(),
                order.getAmount(),
                correlationId,
                EventType.ORDER_CANCEL,
                reason
        );

        saveOutboxEvent(order.getId().toString(), EventType.ORDER_CANCEL.name(),
                KafkaConfig.ORDER_EVENTS_TOPIC, cancelEvent, correlationId);

        metricsService.recordSagaTransaction("cancelled");
    }

    private void saveOutboxEvent(String aggregateId, String eventType, String topic, Object payload, String correlationId) {
        try {
            String jsonPayload = objectMapper.writeValueAsString(payload);
            OutboxMessage outbox = new OutboxMessage(
                    UUID.randomUUID(),
                    "Order",
                    aggregateId,
                    eventType,
                    topic,
                    jsonPayload,
                    correlationId
            );
            outboxRepository.save(outbox);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize outbox payload: {}", e.getMessage(), e);
            throw new RuntimeException(e);
        }
    }
}
