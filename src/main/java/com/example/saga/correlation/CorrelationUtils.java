package com.example.saga.correlation;

import org.slf4j.MDC;
import java.util.UUID;

public final class CorrelationUtils {

    public static final String CORRELATION_ID_HEADER = "X-Correlation-Id";
    public static final String MDC_CORRELATION_ID_KEY = "correlationId";

    private CorrelationUtils() {}

    public static String getOrGenerate(String incomingId) {
        if (incomingId != null && !incomingId.trim().isEmpty()) {
            return incomingId.trim();
        }
        return UUID.randomUUID().toString();
    }

    public static String currentCorrelationId() {
        String id = MDC.get(MDC_CORRELATION_ID_KEY);
        return (id != null && !id.trim().isEmpty()) ? id : UUID.randomUUID().toString();
    }

    public static void setCorrelationId(String correlationId) {
        if (correlationId != null) {
            MDC.put(MDC_CORRELATION_ID_KEY, correlationId);
        }
    }

    public static void clear() {
        MDC.remove(MDC_CORRELATION_ID_KEY);
    }
}
