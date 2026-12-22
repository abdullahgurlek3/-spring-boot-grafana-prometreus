package com.example.saga.participant;

import com.example.saga.chaos.ChaosService;
import com.example.saga.config.KafkaConfig;
import com.example.saga.config.ResilienceConfig;
import com.example.saga.correlation.CorrelationUtils;
import com.example.saga.correlation.KafkaCorrelationHeaderInterceptor;
import com.example.saga.domain.CustomerBalance;
import com.example.saga.domain.OutboxMessage;
import com.example.saga.event.EventType;
import com.example.saga.event.OrderEvent;
import com.example.saga.event.PaymentEvent;
import com.example.saga.idempotency.IdempotencyService;
import com.example.saga.metrics.SagaMetricsService;
import com.example.saga.repository.CustomerBalanceRepository;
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

import java.math.BigDecimal;
import java.util.UUID;

@Service
public class PaymentParticipantService {

    private static final Logger log = LoggerFactory.getLogger(PaymentParticipantService.class);

    private final CustomerBalanceRepository balanceRepository;
    private final OutboxRepository outboxRepository;
    private final IdempotencyService idempotencyService;
    private final SagaMetricsService metricsService;
    private final ChaosService chaosService;
    private final CircuitBreaker circuitBreaker;
    private final ObjectMapper objectMapper;

    public PaymentParticipantService(CustomerBalanceRepository balanceRepository,
                                     OutboxRepository outboxRepository,
                                     IdempotencyService idempotencyService,
                                     SagaMetricsService metricsService,
                                     ChaosService chaosService,
                                     CircuitBreakerRegistry circuitBreakerRegistry,
                                     ObjectMapper objectMapper) {
        this.balanceRepository = balanceRepository;
        this.outboxRepository = outboxRepository;
        this.idempotencyService = idempotencyService;
        this.metricsService = metricsService;
        this.chaosService = chaosService;
        this.circuitBreaker = circuitBreakerRegistry.circuitBreaker(ResilienceConfig.PAYMENT_CB);
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = KafkaConfig.ORDER_EVENTS_TOPIC, groupId = "payment-participant-group")
    @Transactional
    public void onOrderEvent(ConsumerRecord<String, String> record) {
        String correlationId = KafkaCorrelationHeaderInterceptor.extractCorrelationId(record.headers());
        CorrelationUtils.setCorrelationId(correlationId);

        try {
            OrderEvent event = objectMapper.readValue(record.value(), OrderEvent.class);
            metricsService.recordKafkaMessageProcessed(record.topic(), "payment-participant");

            String lockKey = event.eventId().toString() + "_payment_" + event.type();
            if (!idempotencyService.acquireProcessingLock(lockKey, "payment-participant")) {
                return;
            }

            switch (event.type()) {
                case ORDER_PREPARE -> handlePrepare(event, correlationId);
                case ORDER_COMMIT -> handleCommit(event, correlationId);
                case ORDER_CANCEL -> handleCancel(event, correlationId);
                default -> log.debug("PaymentParticipant: Ignored event type {}", event.type());
            }
        } catch (Exception e) {
            log.error("PaymentParticipant error processing record: {}", e.getMessage(), e);
            throw new RuntimeException(e);
        } finally {
            CorrelationUtils.clear();
        }
    }

    private void handlePrepare(OrderEvent event, String correlationId) {
        log.info("Phase 1 Payment Prepare: Verifying and reserving {} for customer [{}]",
                event.amount(), event.customerId());

        try {
            circuitBreaker.executeRunnable(() -> {
                chaosService.maybeInject("payment");
            });
        } catch (Exception e) {
            log.error("Payment CircuitBreaker or Chaos fault tripped: {}", e.getMessage());
            emitPaymentResult(event, correlationId, false, "Payment Service Degraded: " + e.getMessage());
            return;
        }

        CustomerBalance balance = balanceRepository.findById(event.customerId())
                .orElseGet(() -> new CustomerBalance(event.customerId(), BigDecimal.valueOf(500.00)));

        if (balance.getAvailableBalance().compareTo(event.amount()) >= 0) {
            // Reserve funds
            balance.setAvailableBalance(balance.getAvailableBalance().subtract(event.amount()));
            balance.setReservedBalance(balance.getReservedBalance().add(event.amount()));
            balanceRepository.save(balance);

            log.info("Phase 1 Payment SUCCESS: Reserved {} for customer [{}]. Available remaining: {}",
                    event.amount(), event.customerId(), balance.getAvailableBalance());
            emitPaymentResult(event, correlationId, true, "Funds successfully reserved");
        } else {
            log.warn("Phase 1 Payment FAILED: Insufficient balance for customer [{}]. Required={}, Available={}",
                    event.customerId(), event.amount(), balance.getAvailableBalance());
            emitPaymentResult(event, correlationId, false, "Insufficient customer balance");
        }
    }

    private void handleCommit(OrderEvent event, String correlationId) {
        log.info("Phase 2 Payment COMMIT: Capturing reserved funds {} for customer [{}]",
                event.amount(), event.customerId());

        balanceRepository.findById(event.customerId()).ifPresent(balance -> {
            if (balance.getReservedBalance().compareTo(event.amount()) >= 0) {
                balance.setReservedBalance(balance.getReservedBalance().subtract(event.amount()));
                balanceRepository.save(balance);
                log.info("Payment finalized. Customer [{}] reserved funds cleared.", event.customerId());
            }
        });
    }

    private void handleCancel(OrderEvent event, String correlationId) {
        log.info("Phase 2 Payment ROLLBACK/COMPENSATE: Releasing reserved {} back to customer [{}]",
                event.amount(), event.customerId());

        balanceRepository.findById(event.customerId()).ifPresent(balance -> {
            BigDecimal releaseAmount = balance.getReservedBalance().min(event.amount());
            balance.setReservedBalance(balance.getReservedBalance().subtract(releaseAmount));
            balance.setAvailableBalance(balance.getAvailableBalance().add(releaseAmount));
            balanceRepository.save(balance);
            log.info("Payment compensation complete. Customer [{}] balance restored to {}",
                    event.customerId(), balance.getAvailableBalance());
        });
    }

    private void emitPaymentResult(OrderEvent orderEvent, String correlationId, boolean success, String reason) {
        PaymentEvent event = new PaymentEvent(
                UUID.randomUUID(),
                orderEvent.orderId(),
                orderEvent.customerId(),
                orderEvent.amount(),
                correlationId,
                success ? EventType.PAYMENT_PREPARED : EventType.PAYMENT_FAILED,
                success,
                reason
        );

        try {
            String payload = objectMapper.writeValueAsString(event);
            OutboxMessage outbox = new OutboxMessage(
                    UUID.randomUUID(),
                    "Payment",
                    orderEvent.orderId().toString(),
                    event.type().name(),
                    KafkaConfig.PAYMENT_EVENTS_TOPIC,
                    payload,
                    correlationId
            );
            outboxRepository.save(outbox);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize PaymentEvent outbox message: {}", e.getMessage(), e);
            throw new RuntimeException(e);
        }
    }
}
