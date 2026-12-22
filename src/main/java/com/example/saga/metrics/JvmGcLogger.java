package com.example.saga.metrics;

import com.sun.management.GarbageCollectionNotificationInfo;
import com.sun.management.GcInfo;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import javax.management.NotificationEmitter;
import javax.management.NotificationListener;
import javax.management.openmbean.CompositeData;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryUsage;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class JvmGcLogger {

    private static final Logger log = LoggerFactory.getLogger(JvmGcLogger.class);
    private static final long SLOW_GC_PAUSE_THRESHOLD_MS = 50;

    private final AtomicLong totalPauseCount = new AtomicLong(0);
    private final AtomicLong totalPauseTimeMs = new AtomicLong(0);
    private final AtomicLong maxPauseTimeMs = new AtomicLong(0);
    private final Deque<Map<String, Object>> recentPauses = new ConcurrentLinkedDeque<>();

    @PostConstruct
    public void registerGcNotificationListener() {
        List<GarbageCollectorMXBean> gcBeans = ManagementFactory.getGarbageCollectorMXBeans();

        for (GarbageCollectorMXBean gcBean : gcBeans) {
            log.info("[GC-MONITOR] Registered collector monitor: [name='{}', pools={}]",
                    gcBean.getName(), String.join(", ", gcBean.getMemoryPoolNames()));

            if (gcBean instanceof NotificationEmitter emitter) {
                NotificationListener listener = (notification, handback) -> {
                    if (notification.getType().equals(GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION)) {
                        GarbageCollectionNotificationInfo info = GarbageCollectionNotificationInfo.from((CompositeData) notification.getUserData());
                        GcInfo gcInfo = info.getGcInfo();

                        long durationMs = gcInfo.getDuration();
                        long beforeMb = sumMemory(gcInfo.getMemoryUsageBeforeGc()) / (1024 * 1024);
                        long afterMb = sumMemory(gcInfo.getMemoryUsageAfterGc()) / (1024 * 1024);
                        long freedMb = Math.max(0, beforeMb - afterMb);

                        totalPauseCount.incrementAndGet();
                        totalPauseTimeMs.addAndGet(durationMs);
                        maxPauseTimeMs.accumulateAndGet(durationMs, Math::max);

                        Map<String, Object> record = new LinkedHashMap<>();
                        record.put("timestamp", Instant.now().toString());
                        record.put("collector", info.getGcName());
                        record.put("action", info.getGcAction());
                        record.put("cause", info.getGcCause());
                        record.put("pauseDurationMs", durationMs);
                        record.put("memoryFreedMb", freedMb);
                        record.put("heapBeforeMb", beforeMb);
                        record.put("heapAfterMb", afterMb);

                        recentPauses.addFirst(record);
                        while (recentPauses.size() > 50) {
                            recentPauses.removeLast();
                        }

                        if (durationMs >= SLOW_GC_PAUSE_THRESHOLD_MS) {
                            log.warn("[GC-PAUSE-SLOW] Alert: Pause exceeded {}ms! collector='{}', action='{}', cause='{}', pause={}ms, freed={}MB [before={}MB -> after={}MB]",
                                    SLOW_GC_PAUSE_THRESHOLD_MS, info.getGcName(), info.getGcAction(), info.getGcCause(), durationMs, freedMb, beforeMb, afterMb);
                        } else {
                            log.info("[GC-PAUSE] collector='{}', action='{}', cause='{}', pause={}ms, freed={}MB [before={}MB -> after={}MB]",
                                    info.getGcName(), info.getGcAction(), info.getGcCause(), durationMs, freedMb, beforeMb, afterMb);
                        }
                    }
                };
                emitter.addNotificationListener(listener, null, null);
            }
        }
    }

    private long sumMemory(Map<String, MemoryUsage> memoryUsageMap) {
        if (memoryUsageMap == null) return 0;
        return memoryUsageMap.values().stream()
                .mapToLong(MemoryUsage::getUsed)
                .sum();
    }

    public Map<String, Object> getGcStats() {
        return Map.of(
                "totalPauseCount", totalPauseCount.get(),
                "totalPauseTimeMs", totalPauseTimeMs.get(),
                "maxPauseTimeMs", maxPauseTimeMs.get(),
                "averagePauseTimeMs", totalPauseCount.get() > 0 ? (double) totalPauseTimeMs.get() / totalPauseCount.get() : 0.0,
                "recentPauses", new ArrayList<>(recentPauses)
        );
    }
}
