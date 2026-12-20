package com.rinha.router.repository;

import com.rinha.router.model.PaymentProjection;
import org.springframework.data.r2dbc.repository.Query;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.OffsetDateTime;

@Repository
public interface PaymentProjectionRepository extends ReactiveCrudRepository<PaymentProjection, String> {

    Mono<PaymentProjection> findByCorrelationId(String correlationId);

    @Query("SELECT * FROM payment_projections WHERE updated_at >= $1 AND updated_at <= $2")
    Flux<PaymentProjection> findByDateRange(OffsetDateTime from, OffsetDateTime to);

    @Query("SELECT * FROM payment_projections WHERE status = $1 AND updated_at >= $2 AND updated_at <= $3")
    Flux<PaymentProjection> findByStatusAndDateRange(String status, OffsetDateTime from, OffsetDateTime to);

    @Query("SELECT COALESCE(SUM(amount), 0) FROM payment_projections WHERE status = 'PROCESSED'")
    Mono<Double> sumProcessedAmount();

    @Query("SELECT COUNT(*) FROM payment_projections WHERE status = 'PROCESSED'")
    Mono<Long> countProcessed();

    @Query("SELECT COUNT(*) FROM payment_projections WHERE status LIKE 'FAILED%'")
    Mono<Long> countFailed();

    @Query("SELECT COUNT(*) FROM payment_projections WHERE status = 'REQUESTED'")
    Mono<Long> countRequested();

    @Query("SELECT COALESCE(COUNT(*), 0) FROM payment_projections")
    Mono<Long> countAllRows();

    @Query("SELECT COUNT(*) FROM (SELECT correlation_id FROM payment_projections GROUP BY correlation_id HAVING COUNT(*) > 1) dupes")
    Mono<Long> countDuplicateProjectionCorrelationIds();
}
