package com.cdn.server;

import com.cdn.cache.CacheService;
import com.cdn.config.CdnConfig;
import com.cdn.handlers.CdnCacheHandler;
import com.cdn.model.PendingClient;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

public class CdnInitializer extends ChannelInitializer<SocketChannel> {

    private final CacheService cacheService;
    private final CdnConfig config;
    private final ConcurrentHashMap<String, List<PendingClient>> inFlightRequests;

    public CdnInitializer(CacheService cacheService,
                          CdnConfig config,
                          ConcurrentHashMap<String, List<PendingClient>> inFlightRequests) {
        this.cacheService = cacheService;
        this.config = config;
        this.inFlightRequests = inFlightRequests;
    }

    @Override
    protected void initChannel(SocketChannel ch) {
        ChannelPipeline pipeline = ch.pipeline();
        pipeline.addLast("httpCodec", new HttpServerCodec());
        pipeline.addLast("aggregator", new HttpObjectAggregator(5 * 1024 * 1024));
        pipeline.addLast("cdnHandler", new CdnCacheHandler(cacheService, config, inFlightRequests));
    }
}