package com.cdn.handlers;

import java.util.concurrent.ConcurrentHashMap;
import java.util.List;

import com.cdn.cache.CacheService;
import com.cdn.config.CdnConfig;
import com.cdn.metrics.MetricsCollector;
import com.cdn.model.CachedResponse;
import com.cdn.model.PendingClient;

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.*;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.*;

public class CdnCacheHandler extends SimpleChannelInboundHandler<FullHttpRequest> {

    private final CacheService cacheService;
    private final CdnConfig config;
    private final ConcurrentHashMap<String, List<PendingClient>> inFlightRequests;
    private final MetricsCollector metrics;
    public CdnCacheHandler(CacheService cacheService,
                        CdnConfig config,
                        ConcurrentHashMap<String, List<PendingClient>> inFlightRequests,
                        MetricsCollector metrics) {
        this.cacheService = cacheService;
        this.config = config;
        this.inFlightRequests = inFlightRequests;
        this.metrics = metrics;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest request) {
        if (!request.decoderResult().isSuccess()) {
            sendError(ctx, HttpResponseStatus.BAD_REQUEST);
            return;
        }

        if (request.method() != HttpMethod.GET) {
            sendError(ctx, HttpResponseStatus.METHOD_NOT_ALLOWED);
            return;
        }

        String uri = request.uri();
        boolean isKeepAlive = HttpUtil.isKeepAlive(request);

        // Serve live metrics endpoint before checking cache
        if ("/__metrics".equals(uri)) {
            sendMetrics(ctx, isKeepAlive);
            return;
        }

        CachedResponse cachedItem = cacheService.get(uri);

        if (cachedItem != null) {
            // ==========================================
            // CASE 1: CACHE HIT
            // ==========================================
            metrics.recordCacheHit();
            // Do NOT call retainedDuplicate() again; CaffeineCache.get() already retained it for this response
            ByteBuf body = cachedItem.getBodyData();
            FullHttpResponse response = new DefaultFullHttpResponse(
                    HttpVersion.HTTP_1_1,
                    HttpResponseStatus.OK,
                    body
            );

            response.headers().set(HttpHeaderNames.CONTENT_TYPE, cachedItem.getContentType());
            response.headers().set(HttpHeaderNames.CONTENT_LENGTH, body.readableBytes());
            response.headers().set("X-Cache-Status", "HIT");

            if (isKeepAlive) {
                response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
                ctx.writeAndFlush(response);
            } else {
                ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
            }
        } else {
            // ==========================================
            // CASE 2: CACHE MISS (Asynchronous Origin Fetch)
            // ==========================================
            fetchFromOrigin(ctx, request, uri, isKeepAlive);
        }
    }

    private void sendMetrics(ChannelHandlerContext ctx, boolean isKeepAlive) {
        byte[] jsonBytes = metrics.toJson(cacheService.size()).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        ByteBuf body = io.netty.buffer.Unpooled.wrappedBuffer(jsonBytes);

        FullHttpResponse response = new DefaultFullHttpResponse(
                HttpVersion.HTTP_1_1,
                HttpResponseStatus.OK,
                body
        );
        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
        response.headers().set(HttpHeaderNames.CONTENT_LENGTH, body.readableBytes());
        response.headers().set("Access-Control-Allow-Origin", "*"); // lets a local HTML dashboard poll it

        if (isKeepAlive) {
            response.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.KEEP_ALIVE);
            ctx.writeAndFlush(response);
        } else {
            ctx.writeAndFlush(response).addListener(ChannelFutureListener.CLOSE);
        }
    }

    private void sendError(ChannelHandlerContext ctx, HttpResponseStatus status) {
        if (!ctx.channel().isActive()) {
            return;
        }
        FullHttpResponse error = new DefaultFullHttpResponse(
                HttpVersion.HTTP_1_1,
                status
        );
        error.headers().set(HttpHeaderNames.CONTENT_LENGTH, 0);
        ctx.writeAndFlush(error).addListener(ChannelFutureListener.CLOSE);
    }

    private void fetchFromOrigin(ChannelHandlerContext clientCtx, FullHttpRequest originalRequest, String uri, boolean isKeepAlive) {
        final boolean[] isLeader = {false};
        PendingClient pending = new PendingClient(clientCtx, isKeepAlive);

        inFlightRequests.compute(uri, (key, waiters) -> {
            if (waiters == null) {
                // First request for this URI -> become the leader
                isLeader[0] = true;
                List<PendingClient> list = new java.util.ArrayList<>();
                list.add(pending);
                return list;
            }
            // Another request is already fetching this URI -> coalesce!
            waiters.add(pending);
            return waiters;
        });

        if (!isLeader[0]) {
            // Nothing else to do; the leader's OriginResponseHandler will flush our response
            return;
        }

        // Only the leader reaches here and hits the origin
        Bootstrap b = new Bootstrap();
        b.group(clientCtx.channel().eventLoop())
        .channel(NioSocketChannel.class)
        .handler(new ChannelInitializer<SocketChannel>() {
            @Override
            protected void initChannel(SocketChannel ch) {
                ChannelPipeline p = ch.pipeline();
                p.addLast(new HttpClientCodec());
                p.addLast(new HttpObjectAggregator(10 * 1024 * 1024));
                p.addLast(new OriginResponseHandler(uri, cacheService, inFlightRequests, metrics));
            }
        });

        ChannelFuture future = b.connect(config.getOriginHost(), config.getOriginPort());

        future.addListener((ChannelFutureListener) f -> {
            if (f.isSuccess()) {
                HttpRequest originReq = new DefaultFullHttpRequest(
                        HttpVersion.HTTP_1_1,
                        HttpMethod.GET,
                        uri
                );
                originReq.headers().set(HttpHeaderNames.HOST, config.getOriginHost());
                originReq.headers().set(HttpHeaderNames.CONNECTION, HttpHeaderValues.CLOSE);
                f.channel().writeAndFlush(originReq);
            } else {
                // Origin connection failed: remove from map and notify ALL waiting clients
                List<PendingClient> waiters = inFlightRequests.remove(uri);
                if (waiters != null) {
                    for (PendingClient waiter : waiters) {
                        sendError(waiter.ctx(), HttpResponseStatus.GATEWAY_TIMEOUT);
                    }
                }
                metrics.recordOriginError();
            }
        });
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        cause.printStackTrace();
        ctx.close();
    }
}