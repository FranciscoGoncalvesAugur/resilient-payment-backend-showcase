package com.rinha.router.repository;

import com.rinha.router.model.PaymentEvent;
import org.springframework.data.r2dbc.repository.Query;
import org.springframework.data.repository.reactive.ReactiveCrudRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.OffsetDateTime;
import java.util.UUID;

@Repository
public interface PaymentEventRepository extends ReactiveCrudRepository<PaymentEvent, UUID> {

    Flux<PaymentEvent> findByCorrelationIdOrderByCreatedAt(String correlationId);

    @Query("SELECT * FROM payment_events WHERE created_at >= $1 AND created_at <= $2 ORDER BY created_at")
    Flux<PaymentEvent> findByDateRange(OffsetDateTime from, OffsetDateTime to);

    @Query("SELECT * FROM payment_events WHERE event_type = $1 AND created_at >= $2 AND created_at <= $3")
    Flux<PaymentEvent> findByEventTypeAndDateRange(String eventType, OffsetDateTime from, OffsetDateTime to);

    @Query("SELECT COUNT(*) FROM payment_events WHERE event_type = 'PAYMENT_REQUESTED'")
    Mono<Long> countRequestedEvents();

    @Query("SELECT COUNT(*) FROM payment_events WHERE event_type = 'PAYMENT_PROCESSED'")
    Mono<Long> countProcessedEvents();

    @Query("SELECT COUNT(*) FROM payment_events WHERE event_type = 'PAYMENT_FAILED'")
    Mono<Long> countFailedEvents();

    @Query("SELECT COUNT(*) FROM (SELECT correlation_id FROM payment_events WHERE event_type = 'PAYMENT_PROCESSED' GROUP BY correlation_id HAVING COUNT(*) > 1) dupes")
    Mono<Long> countDuplicateProcessedEventCorrelationIds();
}
