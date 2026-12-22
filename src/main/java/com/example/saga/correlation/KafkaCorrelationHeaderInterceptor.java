package com.example.saga.correlation;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;

import java.nio.charset.StandardCharsets;

public final class KafkaCorrelationHeaderInterceptor {

    private KafkaCorrelationHeaderInterceptor() {}

    public static <K, V> void enrichRecord(ProducerRecord<K, V> record, String correlationId) {
        if (record == null) return;
        String id = (correlationId != null) ? correlationId : CorrelationUtils.currentCorrelationId();
        record.headers().remove(CorrelationUtils.CORRELATION_ID_HEADER);
        record.headers().add(new RecordHeader(CorrelationUtils.CORRELATION_ID_HEADER, id.getBytes(StandardCharsets.UTF_8)));
    }

    public static String extractCorrelationId(Headers headers) {
        if (headers == null) return null;
        Header header = headers.lastHeader(CorrelationUtils.CORRELATION_ID_HEADER);
        if (header != null && header.value() != null) {
            return new String(header.value(), StandardCharsets.UTF_8);
        }
        return null;
    }
}
