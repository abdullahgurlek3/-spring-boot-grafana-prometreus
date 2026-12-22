package com.example.saga.domain;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "processed_messages")
public class ProcessedMessage {

    @Id
    @Column(nullable = false, length = 128)
    private String messageId;

    @Column(nullable = false, length = 64)
    private String consumerName;

    @Column(nullable = false)
    private Instant processedAt;

    public ProcessedMessage() {}

    public ProcessedMessage(String messageId, String consumerName) {
        this.messageId = messageId;
        this.consumerName = consumerName;
        this.processedAt = Instant.now();
    }

    public String getMessageId() { return messageId; }
    public void setMessageId(String messageId) { this.messageId = messageId; }

    public String getConsumerName() { return consumerName; }
    public void setConsumerName(String consumerName) { this.consumerName = consumerName; }

    public Instant getProcessedAt() { return processedAt; }
    public void setProcessedAt(Instant processedAt) { this.processedAt = processedAt; }
}
