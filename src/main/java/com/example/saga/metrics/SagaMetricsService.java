package com.example.saga.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Service;

import java.util.concurrent.TimeUnit;

@Service
public class SagaMetricsService {

    private final MeterRegistry meterRegistry;

    public SagaMetricsService(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }

    public void recordSagaTransaction(String status) {
        Counter.builder("saga_transactions_total")
                .description("Total number of Saga transactions processed")
                .tag("status", status)
                .register(meterRegistry)
                .increment();
    }

    public void recordKafkaMessageProcessed(String topic, String status) {
        Counter.builder("kafka_messages_processed_total")
                .description("Total number of Kafka messages processed by consumers")
                .tag("topic", topic)
                .tag("status", status)
                .register(meterRegistry)
                .increment();
    }

    public void recordSagaPhaseDuration(String phase, long durationMs) {
        Timer.builder("saga_phase_duration_seconds")
                .description("Latency distribution of Saga phases")
                .tag("phase", phase)
                .register(meterRegistry)
                .record(durationMs, TimeUnit.MILLISECONDS);
    }
}
