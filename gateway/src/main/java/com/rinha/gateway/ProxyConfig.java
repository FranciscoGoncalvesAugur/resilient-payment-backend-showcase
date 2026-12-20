package com.rinha.gateway;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.server.HandlerFunction;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;

import reactor.core.publisher.Mono;

@Configuration
public class ProxyConfig {

    @Bean
    WebClient webClient() {
        return WebClient.builder().build();
    }

    @Bean
    RouterFunction<ServerResponse> routes(WebClient webClient,
            @Value("${router.base-urls}") String routerUrlsRaw,
            @Value("${summary.base-url}") String summaryBase) {
        List<String> routerUrls = Arrays.asList(routerUrlsRaw.split(","));
        AtomicInteger counter = new AtomicInteger(0);
        return RouterFunctions.route()
                .GET("/payments", req -> exchange(webClient, req, pickRouter(routerUrls, counter) + "/payments"))
                .POST("/payments", req -> exchange(webClient, req, pickRouter(routerUrls, counter) + "/payments"))
                .GET("/admin/**", req -> exchange(webClient, req, pickRouter(routerUrls, counter) + req.path()))
                .POST("/admin/**", req -> exchange(webClient, req, pickRouter(routerUrls, counter) + req.path()))
                .GET("/payments-summary", proxy(webClient, summaryBase + "/payments-summary"))
                .GET("/admin/summary/**", prefixProxy(webClient, summaryBase))
                .GET("/health/router", req -> exchange(webClient, req, routerUrls.get(0) + "/actuator/health"))
                .build();
    }

    private static String pickRouter(List<String> urls, AtomicInteger counter) {
        return urls.get(counter.getAndIncrement() % urls.size());
    }

    private static HandlerFunction<ServerResponse> proxy(WebClient client, String target) {
        return req -> exchange(client, req, target);
    }

    private static HandlerFunction<ServerResponse> prefixProxy(WebClient client, String base) {
        return req -> exchange(client, req, base + req.path());
    }

    private static Mono<ServerResponse> exchange(WebClient client, ServerRequest req, String uri) {
        java.net.URI base = java.net.URI.create(uri);
        return client
                .method(req.method())
                .uri(b -> {
                    b.scheme(base.getScheme())
                            .host(base.getHost())
                            .port(base.getPort())
                            .path(base.getPath());
                    String qs = req.uri().getQuery();
                    if (qs != null && !qs.isEmpty()) {
                        Arrays.stream(qs.split("&"))
                                .forEach(pair -> {
                                    String[] kv = pair.split("=", 2);
                                    b.queryParam(kv[0], kv.length > 1 ? kv[1] : "");
                                });
                    }
                    return b.build();
                })
                .headers(h -> h.addAll(req.headers().asHttpHeaders()))
                .body(req.bodyToMono(String.class), String.class)
                .exchangeToMono(down ->
                    down.bodyToMono(String.class)
                        .flatMap(body -> ServerResponse.status(down.statusCode())
                                .headers(h -> h.addAll(down.headers().asHttpHeaders()))
                                .bodyValue(body)));
    }
}
