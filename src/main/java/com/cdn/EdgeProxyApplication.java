package com.cdn;

import com.cdn.metrics.MetricsCollector;
import com.cdn.cache.CacheService;
import com.cdn.cache.CaffeineCache;
import com.cdn.config.CdnConfig;
import com.cdn.server.CdnServer;

public class EdgeProxyApplication {

    public static void main(String[] args) {
        try {
            // 1. Load application configurations
            CdnConfig config = new CdnConfig();

            // 2. Initialize in-memory Caffeine Cache engine
            CacheService cacheService = new CaffeineCache(config);
            
            MetricsCollector metrics = new MetricsCollector();

            // 3. Initialize and start Netty Server
            CdnServer server = new CdnServer(config, cacheService, metrics);
            server.start();

        } catch (Exception e) {
            System.err.println("Fatal error starting EdgeProxy application: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        }
    }
}