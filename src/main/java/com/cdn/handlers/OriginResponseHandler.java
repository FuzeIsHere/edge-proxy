package com.cdn.handlers;

import com.cdn.cache.CacheService;
import com.cdn.metrics.MetricsCollector;
import com.cdn.model.CachedResponse;
import com.cdn.model.PendingClient;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.*;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

public class OriginResponseHandler extends SimpleChannelInboundHandler<FullHttpResponse> {

    private final String cacheKey;
    private final CacheService cacheService;
    private final ConcurrentHashMap<String, List<PendingClient>> inFlightRequests;
    private final MetricsCollector metrics;

    public OriginResponseHandler(String cacheKey,
                                 CacheService cacheService,
                                 ConcurrentHashMap<String, List<PendingClient>> inFlightRequests,
                                 MetricsCollector metrics) {
        this.cacheKey = cacheKey;
        this.cacheService = cacheService;
        this.inFlightRequests = inFlightRequests;
        this.metrics = metrics;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext originCtx, FullHttpResponse originResponse) {
        List<PendingClient> waiters;

        if (originResponse.status().equals(HttpResponseStatus.OK)) {
            String contentType = originResponse.headers().get(HttpHeaderNames.CONTENT_TYPE, "application/octet-stream");
            ByteBuf body = originResponse.content();

            // 1. Populate the cache FIRST
            CachedResponse cachedEntry = new CachedResponse(body, contentType);
            cacheService.put(cacheKey, cachedEntry);

            // 2. Atomically remove AND capture the final list (no concurrent adds possible after this)
            waiters = inFlightRequests.remove(cacheKey);

            // 3. Fan-out to every waiting client
            if (waiters != null) {
                for (int i = 0; i < waiters.size(); i++) {
                    PendingClient waiter = waiters.get(i);
                    if (!waiter.ctx().channel().isActive()) {
                        continue;
                    }
                    
                    ByteBuf clientBody = body.retainedDuplicate();
                    FullHttpResponse clientResponse = new DefaultFullHttpResponse(
                            HttpVersion.HTTP_1_1,
                            HttpResponseStatus.OK,
                            clientBody
                    );

                    clientResponse.headers().set(HttpHeaderNames.CONTENT_TYPE, contentType);
                    clientResponse.headers().set(HttpHeaderNames.CONTENT_LENGTH, clientBody.readableBytes());
                    clientResponse.headers().set("X-Cache-Status", i == 0 ? "MISS-FETCHED" : "HIT-COALESCED");
                    
                    if (waiter.isKeepAlive()) {
                        clientResponse.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
                        waiter.ctx().writeAndFlush(clientResponse);
                    } else {
                        waiter.ctx().writeAndFlush(clientResponse).addListener(ChannelFutureListener.CLOSE);
                    }

                    if (i == 0) {
                        metrics.recordCacheMiss();
                    } else {
                        metrics.recordCoalescedHit();
                    }
                }
            }
        } else {
            // Atomically remove for non-200 too
            waiters = inFlightRequests.remove(cacheKey);
            if (waiters != null) {
                for (PendingClient waiter : waiters) {
                    if (!waiter.ctx().channel().isActive()) {
                        continue;
                    }
                    FullHttpResponse passThrough = originResponse.retainedDuplicate();
                    if (!passThrough.headers().contains(HttpHeaderNames.CONTENT_LENGTH)) {
                        passThrough.headers().set(HttpHeaderNames.CONTENT_LENGTH, passThrough.content().readableBytes());
                    }
                    waiter.ctx().writeAndFlush(passThrough).addListener(ChannelFutureListener.CLOSE);
                }
            }
        }

        originCtx.close();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext originCtx, Throwable cause) {
        cause.printStackTrace();
        originCtx.close();
        metrics.recordOriginError();

        List<PendingClient> waiters = inFlightRequests.remove(cacheKey);
        if (waiters != null) {
            for (PendingClient waiter : waiters) {
                if (!waiter.ctx().channel().isActive()) {
                    continue;
                }
                FullHttpResponse errorResponse = new DefaultFullHttpResponse(
                        HttpVersion.HTTP_1_1,
                        HttpResponseStatus.BAD_GATEWAY
                );
                errorResponse.headers().set(HttpHeaderNames.CONTENT_LENGTH, 0);
                waiter.ctx().writeAndFlush(errorResponse).addListener(ChannelFutureListener.CLOSE);
            }
        }
    }
}