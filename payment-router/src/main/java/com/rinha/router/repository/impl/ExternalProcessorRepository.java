package com.rinha.router.repository.impl;

import com.rinha.router.config.ResilienceProperties;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics;
import io.github.resilience4j.micrometer.tagged.TaggedRateLimiterMetrics;
import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import io.github.resilience4j.ratelimiter.RequestNotPermitted;
import io.github.resilience4j.reactor.bulkhead.operator.BulkheadOperator;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import io.github.resilience4j.reactor.ratelimiter.operator.RateLimiterOperator;
import io.github.resilience4j.reactor.retry.RetryOperator;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Repository;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Repository
public class ExternalProcessorRepository {

    private static final Logger log = LoggerFactory.getLogger(ExternalProcessorRepository.class);

    private final WebClient defaultClient;
    private final WebClient fallbackClient;
    private final CircuitBreaker defaultCircuitBreaker;
    private final CircuitBreaker fallbackCircuitBreaker;
    private final Bulkhead defaultBulkhead;
    private final Bulkhead fallbackBulkhead;
    private final RateLimiter defaultRateLimiter;
    private final RateLimiter fallbackRateLimiter;
    private final Retry defaultRetry;
    private final Retry fallbackRetry;
    private final Duration defaultTimeout;
    private final Duration fallbackTimeout;
    private final ResilienceProperties resilience;
    private final String token;

    private final Map<String, Integer> processorDelays = new ConcurrentHashMap<>();
    private final Map<String, Boolean> processorFailures = new ConcurrentHashMap<>();

    public ExternalProcessorRepository(
            @Value("${processors.default.url}") String defaultUrl,
            @Value("${processors.fallback.url}") String fallbackUrl,
            @Value("${processors.default.timeout:2s}") Duration defaultTimeout,
            @Value("${processors.fallback.timeout:5s}") Duration fallbackTimeout,
            @Value("${processors.default.rate-limit:400}") int defaultRateLimit,
            @Value("${processors.fallback.rate-limit:200}") int fallbackRateLimit,
            @Value("${processors.token}") String token,
            MeterRegistry meterRegistry,
            ResilienceProperties resilience) {

        this.defaultClient = WebClient.builder().baseUrl(defaultUrl).build();
        this.fallbackClient = WebClient.builder().baseUrl(fallbackUrl).build();
        this.defaultTimeout = defaultTimeout;
        this.fallbackTimeout = fallbackTimeout;
        this.token = token;
        this.resilience = resilience;

        CircuitBreakerConfig baseCb = CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(200)
                .minimumNumberOfCalls(10)
                .failureRateThreshold(50)
                .slowCallRateThreshold(70)
                .slowCallDurationThreshold(Duration.ofSeconds(2))
                .waitDurationInOpenState(Duration.ofSeconds(5))
                .permittedNumberOfCallsInHalfOpenState(5)
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                .build();

        io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry cbRegistry =
                io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry.of(baseCb);
        this.defaultCircuitBreaker = cbRegistry.circuitBreaker("defaultProcessor");
        this.fallbackCircuitBreaker = cbRegistry.circuitBreaker("fallbackProcessor");

        BulkheadConfig defaultBh = BulkheadConfig.custom()
                .maxConcurrentCalls(200).maxWaitDuration(Duration.ofMillis(5)).build();
        BulkheadConfig fallbackBh = BulkheadConfig.custom()
                .maxConcurrentCalls(100).maxWaitDuration(Duration.ofMillis(5)).build();

        this.defaultBulkhead = Bulkhead.of("defaultProcessor", defaultBh);
        this.fallbackBulkhead = Bulkhead.of("fallbackProcessor", fallbackBh);

        RateLimiterConfig defaultRl = RateLimiterConfig.custom()
                .limitForPeriod(defaultRateLimit)
                .limitRefreshPeriod(Duration.ofSeconds(1))
                .timeoutDuration(Duration.ofMillis(10))
                .build();
        RateLimiterConfig fallbackRl = RateLimiterConfig.custom()
                .limitForPeriod(fallbackRateLimit)
                .limitRefreshPeriod(Duration.ofSeconds(1))
                .timeoutDuration(Duration.ofMillis(10))
                .build();

        io.github.resilience4j.ratelimiter.RateLimiterRegistry rlRegistry =
                io.github.resilience4j.ratelimiter.RateLimiterRegistry.of(defaultRl);
        this.defaultRateLimiter = rlRegistry.rateLimiter("defaultProcessor", defaultRl);
        this.fallbackRateLimiter = rlRegistry.rateLimiter("fallbackProcessor", fallbackRl);

        RetryConfig retryCfg = RetryConfig.custom()
                .maxAttempts(3)
                .waitDuration(Duration.ofMillis(500))
                .retryOnException(t -> !(t instanceof RequestNotPermitted)
                        && !(t instanceof CallNotPermittedException))
                .build();
        io.github.resilience4j.retry.RetryRegistry retryRegistry =
                io.github.resilience4j.retry.RetryRegistry.of(retryCfg);
        this.defaultRetry = retryRegistry.retry("defaultProcessor");
        this.fallbackRetry = retryRegistry.retry("fallbackProcessor");

        TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(cbRegistry).bindTo(meterRegistry);
        TaggedRateLimiterMetrics.ofRateLimiterRegistry(rlRegistry).bindTo(meterRegistry);
    }

    @PostConstruct
    void init() {
        defaultCircuitBreaker.getEventPublisher()
                .onStateTransition(e -> log.info("Default CB: {} -> {}", e.getStateTransition().getFromState(), e.getStateTransition().getToState()));
        fallbackCircuitBreaker.getEventPublisher()
                .onStateTransition(e -> log.info("Fallback CB: {} -> {}", e.getStateTransition().getFromState(), e.getStateTransition().getToState()));
    }

    public Mono<Map> save(String correlationId, double amount, String requestedAt) {
        return callWithProtection(defaultClient, defaultCircuitBreaker, defaultBulkhead, defaultRateLimiter,
                defaultRetry, defaultTimeout, "default", correlationId, amount, requestedAt)
                .onErrorResume(t -> fallbackSave(correlationId, amount, requestedAt, t));
    }

    public Mono<Map> saveToProcessor(String processorId, String correlationId, double amount, String requestedAt) {
        boolean isFallback = "fallback".equalsIgnoreCase(processorId);
        WebClient client = isFallback ? fallbackClient : defaultClient;
        CircuitBreaker cb = isFallback ? fallbackCircuitBreaker : defaultCircuitBreaker;
        Bulkhead bh = isFallback ? fallbackBulkhead : defaultBulkhead;
        RateLimiter rl = isFallback ? fallbackRateLimiter : defaultRateLimiter;
        Retry retry = isFallback ? fallbackRetry : defaultRetry;
        Duration timeout = isFallback ? fallbackTimeout : defaultTimeout;
        return callWithProtection(client, cb, bh, rl, retry, timeout, processorId, correlationId, amount, requestedAt);
    }

    private Mono<Map> callWithProtection(WebClient client, CircuitBreaker cb, Bulkhead bh, RateLimiter rl, Retry retry,
                                          Duration timeout, String processorId, String correlationId,
                                          double amount, String requestedAt) {
        if (processorFailures.getOrDefault(processorId, false)) {
            return Mono.error(new RuntimeException("Simulated failure for processor: " + processorId));
        }
        Mono<Map> s0 = client.post()
                .uri("/payments")
                .header("X-Rinha-Token", token)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("correlationId", correlationId, "amount", amount, "requestedAt", requestedAt))
                .retrieve()
                .bodyToMono(Map.class);
        Mono<Map> s1 = resilience.isRateLimiterEnabled()
                ? s0.transformDeferred(RateLimiterOperator.of(rl)) : s0;
        Mono<Map> s2 = resilience.isTimeoutEnabled() ? s1.timeout(timeout) : s1;
        Mono<Map> s3 = resilience.isBulkheadEnabled()
                ? s2.transformDeferred(BulkheadOperator.of(bh)) : s2;
        Mono<Map> s4 = resilience.isCircuitBreakerEnabled()
                ? s3.transformDeferred(CircuitBreakerOperator.of(cb)) : s3;
        Mono<Map> s5 = resilience.isRetryEnabled()
                ? s4.transformDeferred(RetryOperator.of(retry)) : s4;
        int delayMs = processorDelays.getOrDefault(processorId, 0);
        return delayMs > 0
                ? Mono.delay(Duration.ofMillis(delayMs)).flatMap(ignored -> s5)
                : s5;
    }

    private Mono<Map> fallbackSave(String correlationId, double amount, String requestedAt, Throwable t) {
        log.warn("Fallback to secondary processor for {}: {}", correlationId, t.getMessage());
        return callWithProtection(fallbackClient, fallbackCircuitBreaker, fallbackBulkhead, fallbackRateLimiter,
                fallbackRetry, fallbackTimeout, "fallback", correlationId, amount, requestedAt);
    }

    public Mono<Void> purge() {
        return purgeProcessor(defaultClient).then(purgeProcessor(fallbackClient))
                .then(Mono.fromRunnable(() -> {
                    processorDelays.clear();
                    processorFailures.clear();
                }));
    }

    private Mono<Void> purgeProcessor(WebClient client) {
        return client.post().uri("/admin/purge-payments")
                .header("X-Rinha-Token", token)
                .retrieve().bodyToMono(Void.class)
                .onErrorResume(e -> {
                    log.warn("Purge failed for processor: {}", e.getMessage());
                    return Mono.empty();
                });
    }

    public Mono<Void> updateProcessorDelay(String processor, int delayMs) {
        processorDelays.put(processor, delayMs);
        log.info("Local delay set for {}: {}ms", processor, delayMs);
        return Mono.empty();
    }

    public Mono<Void> updateProcessorFailure(String processor, boolean failureMode) {
        processorFailures.put(processor, failureMode);
        log.info("Local failure set for {}: {}", processor, failureMode);
        return Mono.empty();
    }
}
