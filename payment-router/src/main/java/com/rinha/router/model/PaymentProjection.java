package com.rinha.router.model;

import org.springframework.data.annotation.Id;
import org.springframework.data.annotation.Transient;
import org.springframework.data.domain.Persistable;
import org.springframework.data.relational.core.mapping.Table;

import java.time.OffsetDateTime;

@Table("payment_projections")
public class PaymentProjection implements Persistable<String> {

    @Id
    private String correlationId;
    private double amount;
    private String status;
    private String processor;
    private OffsetDateTime requestedAt;
    private OffsetDateTime processedAt;
    private OffsetDateTime updatedAt;
    @Transient
    private boolean isNew;

    public PaymentProjection() {}

    public PaymentProjection(String correlationId, double amount, String status) {
        this.correlationId = correlationId;
        this.amount = amount;
        this.status = status;
        this.requestedAt = OffsetDateTime.now();
        this.updatedAt = OffsetDateTime.now();
        this.isNew = true;
    }

    @Override
    public boolean isNew() { return isNew; }

    public String getId() { return correlationId; }
    public String getCorrelationId() { return correlationId; }
    public void setCorrelationId(String correlationId) { this.correlationId = correlationId; }
    public double getAmount() { return amount; }
    public void setAmount(double amount) { this.amount = amount; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    public String getProcessor() { return processor; }
    public void setProcessor(String processor) { this.processor = processor; }
    public OffsetDateTime getRequestedAt() { return requestedAt; }
    public void setRequestedAt(OffsetDateTime requestedAt) { this.requestedAt = requestedAt; }
    public OffsetDateTime getProcessedAt() { return processedAt; }
    public void setProcessedAt(OffsetDateTime processedAt) { this.processedAt = processedAt; }
    public OffsetDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(OffsetDateTime updatedAt) { this.updatedAt = updatedAt; }
}
