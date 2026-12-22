package com.example.saga.saga;

import com.example.saga.correlation.CorrelationUtils;
import com.example.saga.domain.Order;
import com.example.saga.domain.OrderStatus;
import com.example.saga.repository.OrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;

@Component
public class SagaWatchdogScheduler {

    private static final Logger log = LoggerFactory.getLogger(SagaWatchdogScheduler.class);

    private final OrderRepository orderRepository;
    private final OrderSagaOrchestrator sagaOrchestrator;

    @Value("${saga.timeout-seconds:15}")
    private long timeoutSeconds;

    public SagaWatchdogScheduler(OrderRepository orderRepository,
                                 OrderSagaOrchestrator sagaOrchestrator) {
        this.orderRepository = orderRepository;
        this.sagaOrchestrator = sagaOrchestrator;
    }

    @Scheduled(fixedDelay = 5000)
    @Transactional
    public void checkStaleTransactions() {
        Instant cutoff = Instant.now().minus(timeoutSeconds, ChronoUnit.SECONDS);
        List<Order> staleOrders = orderRepository.findByStatusAndCreatedAtBefore(OrderStatus.PREPARING, cutoff);

        if (staleOrders.isEmpty()) {
            return;
        }

        log.warn("SAGA WATCHDOG: Found {} stuck PREPARING transactions exceeding {}s timeout window.",
                staleOrders.size(), timeoutSeconds);

        for (Order order : staleOrders) {
            CorrelationUtils.setCorrelationId(order.getCorrelationId());
            try {
                log.error("SAGA WATCHDOG TIMEOUT: Cancelling stale order [id={}, correlationId={}]. Triggering compensation.",
                        order.getId(), order.getCorrelationId());
                sagaOrchestrator.triggerGlobalRollback(
                        order,
                        order.getCorrelationId(),
                        "Transaction timed out after " + timeoutSeconds + " seconds in PREPARING state"
                );
                orderRepository.save(order);
            } finally {
                CorrelationUtils.clear();
            }
        }
    }
}
