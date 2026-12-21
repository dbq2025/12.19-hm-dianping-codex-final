package com.hmdp.observation;

import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

@Slf4j
@Component
public class SeckillObservation {
    private final String instance = UUID.randomUUID().toString();
    private final Map<String, LongAdder> counts = new ConcurrentHashMap<>();

    public void count(String entry, String result) {
        counts.computeIfAbsent(entry + "." + result, ignored -> new LongAdder()).increment();
    }

    public void order(String event, String result, long voucher, long order, long acceptedAt, long durationMs) {
        count(event, result);
        log.info("T13_EVENT instance={} event={} result={} voucher={} order={} acceptedAt={} durationMs={}",
                instance, event, result, voucher, order, acceptedAt, durationMs);
    }

    public static long elapsed(long acceptedAt) {
        long millis = System.currentTimeMillis() - acceptedAt;
        return millis >= 0 ? millis : -1;
    }

    public Map<String, Long> snapshot() {
        Map<String, Long> result = new TreeMap<>();
        counts.forEach((key, count) -> result.put(key, count.sum()));
        return result;
    }

    @javax.annotation.PreDestroy
    public void close() { report(); }

    @Scheduled(fixedDelayString = "${hmdp.observation.interval-ms:10000}")
    public void report() {
        log.info("T13_COUNTS instance={} counts={}", instance, snapshot());
    }
}
