package com.cdn.metrics;

import java.util.concurrent.atomic.LongAdder;

public class MetricsCollector {

    private final LongAdder cacheHits = new LongAdder();
    private final LongAdder cacheMisses = new LongAdder();
    private final LongAdder coalescedHits = new LongAdder();
    private final LongAdder originErrors = new LongAdder();

    public void recordCacheHit() {
        cacheHits.increment();
    }

    public void recordCacheMiss() {
        cacheMisses.increment();
    }

    public void recordCoalescedHit() {
        coalescedHits.increment();
    }

    public void recordOriginError() {
        originErrors.increment();
    }

    public String toJson(long cacheSize) {
        long hits = cacheHits.sum();
        long misses = cacheMisses.sum();
        long coalesced = coalescedHits.sum();
        long errors = originErrors.sum();

        long totalRequests = hits + misses + coalesced;
        double hitRatio = totalRequests == 0 ? 0.0 : ((double) (hits + coalesced) / totalRequests) * 100.0;

        return String.format(
                "{\"cacheHits\":%d,\"cacheMisses\":%d,\"coalescedHits\":%d,\"originErrors\":%d,\"totalRequests\":%d,\"cacheHitRatioPercent\":%.2f,\"cacheSize\":%d}",
                hits, misses, coalesced, errors, totalRequests, hitRatio, cacheSize
        );
    }
}