package com.rinha.router.controller.request;

public class PaymentRequest {
    private String correlationId;
    private double amount;

    public String getCorrelationId() { return correlationId; }
    public void setCorrelationId(String correlationId) { this.correlationId = correlationId; }
    public double getAmount() { return amount; }
    public void setAmount(double amount) { this.amount = amount; }
}
