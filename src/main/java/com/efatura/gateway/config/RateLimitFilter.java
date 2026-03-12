package com.efatura.gateway.config;

import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class RateLimitFilter implements GlobalFilter, Ordered {

    private final Map<String, AtomicInteger> requestCounts = new ConcurrentHashMap<>();
    private final Map<String, Long> timestamps = new ConcurrentHashMap<>();
    private static final long WINDOW_MS = 60_000;

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        String path = exchange.getRequest().getPath().toString();

        final String clientIp;
        if (exchange.getRequest().getRemoteAddress() != null && exchange.getRequest().getRemoteAddress().getAddress() != null) {
            clientIp = exchange.getRequest().getRemoteAddress().getAddress().getHostAddress();
        } else {
            clientIp = "unknown";
        }

        String group;
        int maxRequests;
        if (path.startsWith("/api/auth")) {
            group = "auth";
            maxRequests = 10;
        } else if (path.startsWith("/api/invoices")) {
            group = "invoices";
            maxRequests = 100;
        } else {
            group = "other";
            maxRequests = 50;
        }

        String key = clientIp + ":" + group;
        long now = System.currentTimeMillis();

        timestamps.compute(key, (k, lastReset) -> {
            if (lastReset == null || now - lastReset > WINDOW_MS) {
                requestCounts.put(key, new AtomicInteger(0));
                return now;
            }
            return lastReset;
        });

        int count = requestCounts.computeIfAbsent(key, k -> new AtomicInteger(0)).incrementAndGet();

        if (count > maxRequests) {
            exchange.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
            exchange.getResponse().getHeaders().add("X-Rate-Limit-Retry-After", "60");
            return exchange.getResponse().setComplete();
        }

        exchange.getResponse().getHeaders().add("X-Rate-Limit-Remaining", String.valueOf(maxRequests - count));
        return chain.filter(exchange);
    }

    @Override
    public int getOrder() {
        return -1;
    }
}