package com.rinha.router.config;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class PaymentMetrics {

    private static final Logger log = LoggerFactory.getLogger(PaymentMetrics.class);

    private final MeterRegistry registry;
    private final Counter requestedCounter;
    private final Counter summaryRequestedCounter;
    private final Map<String, Counter> processedCounters = new ConcurrentHashMap<>();
    private final Map<String, Counter> failedCounters = new ConcurrentHashMap<>();
    private final Counter purgeCounter;
    private final AtomicLong pendingQueueSize = new AtomicLong(0);

    public PaymentMetrics(MeterRegistry registry) {
        this.registry = registry;

        this.requestedCounter = Counter.builder("payments.requested.total")
                .description("Total payments requested")
                .register(registry);

        this.summaryRequestedCounter = Counter.builder("payments.summary.requests.total")
                .description("Total summary queries")
                .register(registry);

        this.purgeCounter = Counter.builder("payments.purge.total")
                .description("Total purge operations")
                .register(registry);

        Counter.builder("payments.processed.total")
                .description("Total payments processed (all processors)")
                .tag("processor", "default")
                .register(registry);
        Counter.builder("payments.processed.total")
                .description("Total payments processed (all processors)")
                .tag("processor", "fallback")
                .register(registry);
        Counter.builder("payments.failed.total")
                .description("Total payments failed (all processors)")
                .tag("processor", "default")
                .register(registry);
        Counter.builder("payments.failed.total")
                .description("Total payments failed (all processors)")
                .tag("processor", "fallback")
                .register(registry);

        registry.gauge("payments.pipeline.queue.size", pendingQueueSize,
                AtomicLong::doubleValue);
    }

    public void markRequested() {
        requestedCounter.increment();
    }

    public void markSummaryRequested() {
        summaryRequestedCounter.increment();
    }

    public void markProcessed(String processor) {
        counter(processedCounters, "payments.processed.total", processor).increment();
    }

    public void markFailed(String processor) {
        counter(failedCounters, "payments.failed.total", processor).increment();
    }

    public void markPurge() {
        purgeCounter.increment();
    }

    public void setPendingQueueSize(long size) {
        pendingQueueSize.set(size);
    }

    private Counter counter(Map<String, Counter> cache, String name, String processor) {
        return cache.computeIfAbsent(processor, p ->
                Counter.builder(name)
                        .description("Total payments by processor")
                        .tag("processor", p)
                        .register(registry)
        );
    }
}
