package com.cdn.model;

import io.netty.channel.ChannelHandlerContext;

public record PendingClient(ChannelHandlerContext ctx, boolean isKeepAlive) {
    
}