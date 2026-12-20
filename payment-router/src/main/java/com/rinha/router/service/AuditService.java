package com.rinha.router.service;

import com.rinha.router.repository.PaymentEventRepository;
import com.rinha.router.repository.PaymentProjectionRepository;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.util.concurrent.atomic.AtomicLong;

@Service
public class AuditService {

    private static final Logger log = LoggerFactory.getLogger(AuditService.class);

    private final PaymentEventRepository eventRepo;
    private final PaymentProjectionRepository projectionRepo;

    private final AtomicLong eventRequested = new AtomicLong();
    private final AtomicLong eventProcessed = new AtomicLong();
    private final AtomicLong eventFailed = new AtomicLong();
    private final AtomicLong projProcessed = new AtomicLong();
    private final AtomicLong projFailed = new AtomicLong();
    private final AtomicLong projRequested = new AtomicLong();
    private final AtomicLong duplicateProcessedEvents = new AtomicLong();
    private final AtomicLong duplicateProjectionCorrelationIds = new AtomicLong();

    public AuditService(PaymentEventRepository eventRepo,
                        PaymentProjectionRepository projectionRepo,
                        MeterRegistry registry) {
        this.eventRepo = eventRepo;
        this.projectionRepo = projectionRepo;

        registry.gauge("payments.audit.events.requested", eventRequested);
        registry.gauge("payments.audit.events.processed", eventProcessed);
        registry.gauge("payments.audit.events.failed", eventFailed);
        registry.gauge("payments.audit.projections.processed", projProcessed);
        registry.gauge("payments.audit.projections.failed", projFailed);
        registry.gauge("payments.audit.projections.requested", projRequested);
        registry.gauge("payments.audit.duplicates.processed.events", duplicateProcessedEvents);
        registry.gauge("payments.audit.duplicates.projections.correlation.ids", duplicateProjectionCorrelationIds);
    }

    @Scheduled(fixedRateString = "${audit.interval:30000}")
    public void runAudit() {
        log.debug("Running audit...");
        Mono.zip(
                eventRepo.countRequestedEvents(),
                eventRepo.countProcessedEvents(),
                eventRepo.countFailedEvents(),
                eventRepo.countDuplicateProcessedEventCorrelationIds()
        ).flatMap(eventCounts -> {
            eventRequested.set(orZero(eventCounts.getT1()));
            eventProcessed.set(orZero(eventCounts.getT2()));
            eventFailed.set(orZero(eventCounts.getT3()));
            duplicateProcessedEvents.set(orZero(eventCounts.getT4()));

            return Mono.zip(
                    projectionRepo.countProcessed(),
                    projectionRepo.countFailed(),
                    projectionRepo.countRequested(),
                    projectionRepo.countDuplicateProjectionCorrelationIds()
            );
        }).subscribe(projCounts -> {
            projProcessed.set(orZero(projCounts.getT1()));
            projFailed.set(orZero(projCounts.getT2()));
            projRequested.set(orZero(projCounts.getT3()));
            duplicateProjectionCorrelationIds.set(orZero(projCounts.getT4()));

            long eReq = eventRequested.get();
            long eProc = eventProcessed.get();
            long eFail = eventFailed.get();
            long pProcV = projProcessed.get();
            long pFailV = projFailed.get();

            if (eReq != (eProc + eFail)) {
                log.warn("AUDIT DIV: events REQUESTED({}) != PROCESSED({}) + FAILED({}) = {} (diff={})",
                        eReq, eProc, eFail, eProc + eFail, eReq - (eProc + eFail));
            }
            if (pProcV != eProc) {
                log.warn("AUDIT DIV: projections PROCESSED({}) != events PROCESSED({}) (diff={})",
                        pProcV, eProc, pProcV - eProc);
            }
            if (pFailV != eFail) {
                log.warn("AUDIT DIV: projections FAILED({}) != events FAILED({}) (diff={})",
                        pFailV, eFail, pFailV - eFail);
            }
            if (duplicateProcessedEvents.get() > 0) {
                log.warn("AUDIT: {} correlationId(s) with duplicate PROCESSED events",
                        duplicateProcessedEvents.get());
            }
            if (duplicateProjectionCorrelationIds.get() > 0) {
                log.warn("AUDIT: {} correlationId(s) with duplicate projections",
                        duplicateProjectionCorrelationIds.get());
            }
        }, e -> log.error("Audit chain error: {}", e.getMessage()));
    }

    private static long orZero(Long v) {
        return v != null ? v : 0;
    }
}
