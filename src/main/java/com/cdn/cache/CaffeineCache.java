package com.cdn.cache;

import com.cdn.config.CdnConfig;
import com.cdn.model.CachedResponse;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.RemovalListener;

import java.util.concurrent.TimeUnit;

public class CaffeineCache implements CacheService {

    private final Cache<String, CachedResponse> cache;

    public CaffeineCache(CdnConfig config) {
        this.cache = Caffeine.newBuilder()
                // Maximum number of entries in the edge cache
                .maximumSize(config.getMaxCacheEntries()) 
                // Time-To-Live (TTL) eviction after last write
                .expireAfterWrite(config.getCacheTtlSeconds(), TimeUnit.SECONDS) 
                // CRITICAL: Off-Heap Memory Cleanup on Eviction
                .removalListener(new RemovalListener<String, CachedResponse>() {
                    @Override
                    public void onRemoval(String key, CachedResponse value, RemovalCause cause) {
                        if (value != null) {
                            // Free the off-heap ByteBuf when Caffeine evicts an entry (LRU/TTL/Explicit)
                            value.cleanup(); 
                        }
                    }
                })
                .build();
    }

    @Override
    public CachedResponse get(String uri) {
        final CachedResponse[] result = new CachedResponse[1];
        
        cache.asMap().computeIfPresent(uri, (key, value) -> {
            // Executed atomically under the bin lock: eviction cannot run right now
            if (value.getBodyData().refCnt() > 0) {
                result[0] = new CachedResponse(value.getBodyData(), value.getContentType());
            }
            return value; // keep the entry in the cache
        });
        
        return result[0]; // Caller now owns a fresh retainedDuplicate() and MUST release it via Netty write
    }

    @Override
    public void put(String uri, CachedResponse response) {
        cache.put(uri, response);
    }

    @Override
    public void invalidate(String uri) {
        cache.invalidate(uri);
    }

    @Override
    public long size() {
        return cache.estimatedSize();
    }
}