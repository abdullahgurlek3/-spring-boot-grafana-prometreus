package com.example.saga.outbox;

import com.example.saga.correlation.KafkaCorrelationHeaderInterceptor;
import com.example.saga.domain.OutboxMessage;
import com.example.saga.domain.OutboxStatus;
import com.example.saga.repository.OutboxRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

@Component
public class OutboxEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxEventPublisher.class);

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public OutboxEventPublisher(OutboxRepository outboxRepository,
                                KafkaTemplate<String, String> kafkaTemplate) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Scheduled(fixedDelay = 100)
    @Transactional
    public void publishPendingMessages() {
        List<OutboxMessage> messages = outboxRepository.findByStatusOrderByCreatedAtAsc(
                OutboxStatus.NEW, PageRequest.of(0, 500));

        if (messages.isEmpty()) {
            return;
        }

        for (OutboxMessage msg : messages) {
            try {
                ProducerRecord<String, String> record = new ProducerRecord<>(
                        msg.getTopic(),
                        msg.getAggregateId(),
                        msg.getPayload()
                );
                KafkaCorrelationHeaderInterceptor.enrichRecord(record, msg.getCorrelationId());

                kafkaTemplate.send(record).whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish outbox message [id={}, topic={}]: {}",
                                msg.getId(), msg.getTopic(), ex.getMessage());
                    } else {
                        log.debug("Successfully published outbox message [id={}, topic={}, offset={}]",
                                msg.getId(), msg.getTopic(), result.getRecordMetadata().offset());
                    }
                });

                msg.setStatus(OutboxStatus.PUBLISHED);
                msg.setProcessedAt(Instant.now());
            } catch (Exception e) {
                log.error("Error dispatching outbox message [id={}]: {}", msg.getId(), e.getMessage());
                msg.setStatus(OutboxStatus.FAILED);
            }
        }

        outboxRepository.saveAll(messages);
    }
}
