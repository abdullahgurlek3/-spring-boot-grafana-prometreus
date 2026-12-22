package com.example.saga.idempotency;

import com.example.saga.domain.ProcessedMessage;
import com.example.saga.repository.ProcessedMessageRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class IdempotencyService {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyService.class);
    private final ProcessedMessageRepository processedMessageRepository;

    public IdempotencyService(ProcessedMessageRepository processedMessageRepository) {
        this.processedMessageRepository = processedMessageRepository;
    }

    /**
     * Atomically participates in the caller's transaction (Propagation.REQUIRED).
     * If the business transaction fails and rolls back, the idempotency lock also rolls back,
     * ensuring Kafka retries / DLQ can safely reprocess the message without false skipping.
     */
    @Transactional(propagation = Propagation.REQUIRED)
    public boolean acquireProcessingLock(String messageId, String consumerName) {
        if (messageId == null || consumerName == null) {
            return true;
        }

        if (processedMessageRepository.existsByMessageIdAndConsumerName(messageId, consumerName)) {
            log.warn("Duplicate message detected [messageId={}, consumer={}]. Skipping processing.", messageId, consumerName);
            return false;
        }

        try {
            processedMessageRepository.saveAndFlush(new ProcessedMessage(messageId, consumerName));
            return true;
        } catch (DataIntegrityViolationException e) {
            log.warn("Concurrent duplicate message detected [messageId={}, consumer={}]. Skipping.", messageId, consumerName);
            return false;
        }
    }
}
