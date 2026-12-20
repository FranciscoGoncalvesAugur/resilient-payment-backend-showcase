package com.rinha.router.model;

import org.springframework.data.annotation.Id;
import org.springframework.data.annotation.Transient;
import org.springframework.data.domain.Persistable;
import org.springframework.data.relational.core.mapping.Table;

import java.time.OffsetDateTime;
import java.util.UUID;

@Table("payment_events")
public class PaymentEvent implements Persistable<UUID> {

    @Id
    private UUID id;
    private String correlationId;
    private String eventType;
    private double amount;
    private String processor;
    private OffsetDateTime createdAt;
    @Transient
    private boolean isNew;

    public PaymentEvent() {}

    public PaymentEvent(String correlationId, String eventType, double amount, String processor) {
        this.id = UUID.randomUUID();
        this.correlationId = correlationId;
        this.eventType = eventType;
        this.amount = amount;
        this.processor = processor;
        this.createdAt = OffsetDateTime.now();
        this.isNew = true;
    }

    @Override
    public boolean isNew() { return isNew; }

    public UUID getId() { return id; }
    public void setId(UUID id) { this.id = id; }
    public String getCorrelationId() { return correlationId; }
    public void setCorrelationId(String correlationId) { this.correlationId = correlationId; }
    public String getEventType() { return eventType; }
    public void setEventType(String eventType) { this.eventType = eventType; }
    public double getAmount() { return amount; }
    public void setAmount(double amount) { this.amount = amount; }
    public String getProcessor() { return processor; }
    public void setProcessor(String processor) { this.processor = processor; }
    public OffsetDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(OffsetDateTime createdAt) { this.createdAt = createdAt; }
}
