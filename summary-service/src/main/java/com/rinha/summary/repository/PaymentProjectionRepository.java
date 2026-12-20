package com.rinha.summary.repository;

import com.rinha.summary.model.PaymentProjection;
import org.springframework.data.r2dbc.repository.Query;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.OffsetDateTime;

@Repository
public interface PaymentProjectionRepository extends ReactiveCrudRepository<PaymentProjection, String> {

    @Query("SELECT * FROM payment_projections WHERE updated_at >= $1 AND updated_at <= $2")
    Flux<PaymentProjection> findByDateRange(OffsetDateTime from, OffsetDateTime to);

    @Query("SELECT COALESCE(COUNT(*), 0) FROM payment_projections")
    Mono<Long> countAll();

    @Query("SELECT COALESCE(SUM(amount), 0) FROM payment_projections WHERE status = 'PROCESSED'")
    Mono<Double> sumProcessedAmount();

    @Query("SELECT COALESCE(COUNT(*), 0) FROM payment_projections WHERE status = 'PROCESSED'")
    Mono<Long> countProcessed();

    @Query("SELECT COALESCE(COUNT(*), 0) FROM payment_projections WHERE status LIKE 'FAILED%'")
    Mono<Long> countFailed();

    @Query("SELECT COALESCE(COUNT(*), 0) FROM payment_projections WHERE status = 'REQUESTED'")
    Mono<Long> countRequested();
}
