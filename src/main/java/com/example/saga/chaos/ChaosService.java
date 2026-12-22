package com.example.saga.chaos;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class ChaosService {

    private static final Logger log = LoggerFactory.getLogger(ChaosService.class);

    private final Map<String, Long> latencyDelays = new ConcurrentHashMap<>();
    private final Map<String, Boolean> exceptionFlags = new ConcurrentHashMap<>();

    public void setLatency(String service, long delayMs) {
        if (delayMs > 0) {
            latencyDelays.put(service.toLowerCase(), delayMs);
            log.warn("CHAOS ACTIVATED: Injected {} ms latency into service '{}'", delayMs, service);
        } else {
            latencyDelays.remove(service.toLowerCase());
            log.info("CHAOS CLEARED: Removed latency injection for service '{}'", service);
        }
    }

    public void setException(String service, boolean enabled) {
        if (enabled) {
            exceptionFlags.put(service.toLowerCase(), true);
            log.warn("CHAOS ACTIVATED: Injected forced runtime exceptions into service '{}'", service);
        } else {
            exceptionFlags.remove(service.toLowerCase());
            log.info("CHAOS CLEARED: Removed exception injection for service '{}'", service);
        }
    }

    public void reset() {
        latencyDelays.clear();
        exceptionFlags.clear();
        log.info("CHAOS RESET: All injected faults cleared.");
    }

    public void maybeInject(String service) {
        String key = service.toLowerCase();

        // 1. Exception Check
        if (Boolean.TRUE.equals(exceptionFlags.get(key))) {
            log.error("CHAOS TRIGGERED: Throwing intentional exception in service '{}'", service);
            throw new RuntimeException("CHAOS SIMULATION: Simulated hardware/network fault in " + service);
        }

        // 2. Latency Check
        Long delay = latencyDelays.get(key);
        if (delay != null && delay > 0) {
            log.warn("CHAOS TRIGGERED: Sleeping for {} ms in service '{}'", delay, service);
            try {
                Thread.sleep(delay);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Interrupted during chaos sleep", e);
            }
        }
    }

    public Map<String, Object> getSettings() {
        return Map.of(
            "latencyDelaysMs", latencyDelays,
            "exceptionInjected", exceptionFlags
        );
    }
}
