package com.rinha.router.service;

import com.rinha.router.config.PaymentMetrics;
import com.rinha.router.model.PaymentEvent;
import com.rinha.router.model.PaymentProjection;
import com.rinha.router.repository.PaymentEventRepository;
import com.rinha.router.repository.PaymentProjectionRepository;
import com.rinha.router.repository.impl.ExternalProcessorRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import jakarta.annotation.PostConstruct;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final Sinks.Many<PaymentData> paymentSink = Sinks.many()
            .replay()
            .all(10000);

    private static final int WINDOW_SIZE = 500;
    private static final Duration WINDOW_DURATION = Duration.ofSeconds(1);
    private static final int CONCURRENCY_LIMIT = 75;

    private final Counter sinkEmitted;
    private final Counter sinkDropped;
    private final AtomicLong sinkBacklog;

    private final ExternalProcessorRepository externalProcessor;
    private final PaymentEventRepository eventRepository;
    private final PaymentProjectionRepository projectionRepository;
    private final PaymentMetrics metrics;
    private final double initialFallbackProbability;

    public PaymentService(ExternalProcessorRepository externalProcessor,
                          PaymentEventRepository eventRepository,
                          PaymentProjectionRepository projectionRepository,
                          PaymentMetrics metrics,
                          MeterRegistry meterRegistry,
                          @org.springframework.beans.factory.annotation.Value("${processors.routing.initial-fallback-probability:0.0}") double initialFallbackProbability) {
        this.externalProcessor = externalProcessor;
        this.eventRepository = eventRepository;
        this.projectionRepository = projectionRepository;
        this.metrics = metrics;
        this.initialFallbackProbability = initialFallbackProbability;
        this.sinkEmitted = Counter.builder("payments.sink.emitted")
                .description("Items emitted to processing pipeline")
                .register(meterRegistry);
        this.sinkDropped = Counter.builder("payments.sink.dropped")
                .description("Items dropped by processing pipeline")
                .register(meterRegistry);
        this.sinkBacklog = new AtomicLong(0);
        meterRegistry.gauge("payments.sink.backlog", sinkBacklog, AtomicLong::doubleValue);
        startProcessingPipeline();
    }

    @PostConstruct
    void warmup() {
        log.info("=== WARMUP START ===");

        int warmCount = 120;
        int httpWarm = 40;

        // Step 1 – force R2DBC pool up to max connections
        try {
            long count = projectionRepository.countAllRows()
                    .block(Duration.ofSeconds(5));
            log.info("Warmup: R2DBC pool warmed (count={})", count);
        } catch (Exception e) {
            log.warn("Warmup: R2DBC count query failed: {}", e.getMessage());
        }

        // Step 2 – warm HTTP + WebClient pool + processor JIT
        Flux.range(0, httpWarm)
                .flatMap(i -> externalProcessor.save("warmup-http-" + i, 1.0, OffsetDateTime.now().toString())
                        .onErrorResume(e -> {
                            log.warn("Warmup: HTTP request {} failed: {}", i, e.getMessage());
                            return Mono.just(Map.of());
                        }), 20)
                .blockLast(Duration.ofSeconds(15));
        log.info("Warmup: HTTP path warmed ({} requests)", httpWarm);

        // Step 3 – warm pipeline: sink → window → flatMap → CB/RL/BH chain
        try {
            Flux.range(0, warmCount)
                    .flatMap(i -> {
                        String id = UUID.randomUUID().toString().substring(0, 20);
                        double amt = 1.0;
                        PaymentData data = new PaymentData(id, amt, OffsetDateTime.now().toString());
                        return eventRepository.save(new PaymentEvent(id, "PAYMENT_REQUESTED", amt, null))
                                .then(projectionRepository.save(new PaymentProjection(id, amt, "REQUESTED")))
                                .then(Mono.fromRunnable(() ->
                                        paymentSink.emitNext(data, Sinks.EmitFailureHandler.busyLooping(Duration.ofSeconds(5)))));
                    }, 30)
                    .blockLast(Duration.ofSeconds(30));
            log.info("Warmup: pipeline fed ({} items)", warmCount);
        } catch (Exception e) {
            log.warn("Warmup: pipeline feed failed (continuing): {}", e.getMessage());
        }

        // Step 4 – wait for pipeline to drain, run summary queries
        try { Thread.sleep(6000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

        for (int i = 0; i < 5; i++) {
            try {
                getSummary("", "").block(Duration.ofSeconds(3));
            } catch (Exception e) {
                log.warn("Warmup: summary query {} failed: {}", i, e.getMessage());
            }
        }
        log.info("Warmup: summary query plan warmed");

        // Step 5 – purge warmup data
        try {
            fullPurge().block(Duration.ofSeconds(15));
            log.info("Warmup: data purged");
        } catch (Exception e) {
            log.warn("Warmup: purge failed: {}", e.getMessage());
        }

        log.info("=== WARMUP DONE ===");
    }

    public Mono<Void> processPayment(String correlationId, double amount) {
        PaymentData data = new PaymentData(correlationId, amount, OffsetDateTime.now().toString());

        metrics.markRequested();
        return eventRepository.save(new PaymentEvent(correlationId, "PAYMENT_REQUESTED", amount, null))
                .then(projectionRepository.save(new PaymentProjection(correlationId, amount, "REQUESTED")))
                .then(Mono.fromRunnable(() -> {
                    paymentSink.emitNext(data, Sinks.EmitFailureHandler.busyLooping(Duration.ofSeconds(30)));
                    sinkEmitted.increment();
                    sinkBacklog.incrementAndGet();
                    metrics.setPendingQueueSize(paymentSink.currentSubscriberCount());
                }))
                .then();
    }

    private void startProcessingPipeline() {
        paymentSink.asFlux()
                .windowTimeout(WINDOW_SIZE, WINDOW_DURATION)
                .flatMap(this::processPaymentWindow, CONCURRENCY_LIMIT)
                .doOnError(error -> log.error("Pipeline error: {}", error.getMessage()))
                .retry()
                .subscribeOn(Schedulers.boundedElastic())
                .subscribe();
    }

    private Mono<Void> processPaymentWindow(Flux<PaymentData> window) {
        return window.flatMap(data -> {
            if (data == null) return Mono.empty();

            boolean routeToFallback = initialFallbackProbability > 0
                    && ThreadLocalRandom.current().nextDouble() < initialFallbackProbability;

            return routeToFallback ? tryFallbackFirst(data) : tryDefaultFirst(data);
        }, CONCURRENCY_LIMIT).then();
    }

    private static boolean isSuccess(Map response) {
        if (response == null) return true;
        String status = (String) response.get("status");
        return status == null || "SUCCESS".equals(status);
    }

    private Mono<Void> tryDefaultFirst(PaymentData data) {
        return externalProcessor.save(data.id(), data.amount(), data.requestedAt())
                .flatMap(response -> isSuccess(response)
                        ? onProcessorSuccess(data, "default")
                        : onProcessorFailed(data, "default", new RuntimeException("Non-SUCCESS status: " + response.get("status"))))
                .onErrorResume(throwable ->
                        onProcessorFailed(data, "default", throwable)
                                .then(retryAsFallback(data))
                );
    }

    private Mono<Void> tryFallbackFirst(PaymentData data) {
        return externalProcessor.saveToProcessor("fallback", data.id(), data.amount(), data.requestedAt())
                .flatMap(response -> isSuccess(response)
                        ? onProcessorSuccess(data, "fallback")
                        : onProcessorFailed(data, "fallback", new RuntimeException("Non-SUCCESS: " + response.get("status")))
                                .then(retryWithCb(data)))
                .onErrorResume(throwable -> {
                    log.warn("Fallback-first failed for {}: {}; retrying via CB path", data.id(), throwable.getMessage());
                    return onProcessorFailed(data, "fallback", throwable)
                            .then(retryWithCb(data));
                });
    }

    private Mono<Void> retryWithCb(PaymentData data) {
        return externalProcessor.save(data.id(), data.amount(), data.requestedAt())
                .flatMap(response -> isSuccess(response)
                        ? onProcessorSuccess(data, "default")
                        : onProcessorFailed(data, "default", new RuntimeException("Non-SUCCESS status: " + response.get("status"))))
                .onErrorResume(throwable -> {
                    log.warn("CB-protected retry also failed for {}: {}", data.id(), throwable.getMessage());
                    return onProcessorFailed(data, "default", throwable);
                });
    }

    private Mono<Void> onProcessorSuccess(PaymentData data, String processor) {
        return eventRepository.save(new PaymentEvent(data.id(), "PAYMENT_PROCESSED", data.amount(), processor))
                .then(projectionRepository.findByCorrelationId(data.id()))
                .flatMap(proj -> {
                    proj.setStatus("PROCESSED");
                    proj.setProcessor(processor);
                    proj.setProcessedAt(OffsetDateTime.now());
                    proj.setUpdatedAt(OffsetDateTime.now());
                    return projectionRepository.save(proj);
                })
                .switchIfEmpty(Mono.defer(() -> {
                    PaymentProjection proj = new PaymentProjection(data.id(), data.amount(), "PROCESSED");
                    proj.setProcessor(processor);
                    proj.setProcessedAt(OffsetDateTime.now());
                    return projectionRepository.save(proj);
                }))
                .then(Mono.<Void>fromRunnable(() -> {
                    sinkBacklog.decrementAndGet();
                    metrics.markProcessed(processor);
                }))
                .onErrorResume(e -> {
                    log.error("onProcessorSuccess DB write failed for {}: {}", data.id(), e.getMessage());
                    sinkBacklog.decrementAndGet();
                    return Mono.error(e);
                });
    }

    private Mono<Void> onProcessorFailed(PaymentData data, String processor, Throwable error) {
        log.warn("Processor {} failed for {}: {}", processor, data.id(), error.getMessage());
        return eventRepository.save(new PaymentEvent(data.id(), "PAYMENT_FAILED", data.amount(), processor))
                .then(projectionRepository.findByCorrelationId(data.id()))
                .flatMap(proj -> {
                    proj.setStatus("FAILED_" + processor);
                    proj.setUpdatedAt(OffsetDateTime.now());
                    return projectionRepository.save(proj);
                })
                .then(Mono.<Void>fromRunnable(() -> {
                    sinkBacklog.decrementAndGet();
                    metrics.markFailed(processor);
                }))
                .onErrorResume(e -> {
                    log.error("onProcessorFailed DB write failed for {}: {}", data.id(), e.getMessage());
                    sinkBacklog.decrementAndGet();
                    return Mono.error(e);
                });
    }

    private Mono<Void> retryAsFallback(PaymentData data) {
        return externalProcessor.saveToProcessor("fallback", data.id(), data.amount(), data.requestedAt())
                .flatMap(response -> isSuccess(response)
                        ? onProcessorSuccess(data, "fallback")
                        : onProcessorFailed(data, "fallback", new RuntimeException("Non-SUCCESS: " + response.get("status"))))
                .onErrorResume(throwable -> {
                    log.error("Fallback processor also failed for {}: {}", data.id(), throwable.getMessage());
                    return onProcessorFailed(data, "fallback", throwable);
                });
    }

    public Mono<Map<String, Object>> getSummary(String from, String to) {
        metrics.markSummaryRequested();
        OffsetDateTime fromDt = from != null && !from.isEmpty()
                ? OffsetDateTime.parse(from) : OffsetDateTime.MIN;
        OffsetDateTime toDt = to != null && !to.isEmpty()
                ? OffsetDateTime.parse(to) : OffsetDateTime.now();

        return projectionRepository.findByDateRange(fromDt, toDt)
                .collectList()
                .map(projections -> {
                    long total = projections.size();
                    double totalAmount = projections.stream()
                            .filter(p -> "PROCESSED".equals(p.getStatus()))
                            .mapToDouble(PaymentProjection::getAmount)
                            .sum();
                    long processed = projections.stream()
                            .filter(p -> "PROCESSED".equals(p.getStatus()))
                            .count();
                    long failed = projections.stream()
                            .filter(p -> p.getStatus() != null && p.getStatus().startsWith("FAILED"))
                            .count();
                    long requested = projections.stream()
                            .filter(p -> "REQUESTED".equals(p.getStatus()))
                            .count();

                    return Map.of(
                            "total", total,
                            "totalAmount", totalAmount,
                            "processed", processed,
                            "failed", failed,
                            "requested", requested,
                            "from", from != null ? from : "",
                            "to", to != null ? to : ""
                    );
                });
    }

    public Mono<Void> fullPurge() {
        return eventRepository.deleteAll()
                .then(projectionRepository.deleteAll())
                .then(externalProcessor.purge())
                .then(Mono.fromRunnable(metrics::markPurge));
    }

    public Mono<Void> delay(String processor, int delayMs) {
        return externalProcessor.updateProcessorDelay(processor, delayMs);
    }

    public Mono<Void> failure(String processor, boolean failureMode) {
        return externalProcessor.updateProcessorFailure(processor, failureMode);
    }
}
