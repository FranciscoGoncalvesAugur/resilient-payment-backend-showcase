package com.rinha.summary.service;

import com.rinha.summary.repository.PaymentProjectionRepository;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.OffsetDateTime;
import java.util.Map;

@Service
public class SummaryService {

    private final PaymentProjectionRepository projectionRepository;

    public SummaryService(PaymentProjectionRepository projectionRepository) {
        this.projectionRepository = projectionRepository;
    }

    public Mono<Map<String, Object>> getSummary(String from, String to) {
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
                            .mapToDouble(p -> p.getAmount())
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

    public Mono<Map<String, Object>> getFullStats() {
        return Mono.zip(
                projectionRepository.countAll(),
                projectionRepository.sumProcessedAmount(),
                projectionRepository.countProcessed(),
                projectionRepository.countFailed(),
                projectionRepository.countRequested()
        ).map(tuple -> Map.of(
                "total", tuple.getT1(),
                "totalAmount", tuple.getT2(),
                "processed", tuple.getT3(),
                "failed", tuple.getT4(),
                "requested", tuple.getT5()
        ));
    }
}
