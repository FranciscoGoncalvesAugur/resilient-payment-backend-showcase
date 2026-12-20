package com.rinha.router.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "resilience")
public class ResilienceProperties {

    private boolean circuitBreakerEnabled = true;
    private boolean bulkheadEnabled = true;
    private boolean timeoutEnabled = true;
    private boolean rateLimiterEnabled = true;
    private boolean retryEnabled = true;

    public boolean isCircuitBreakerEnabled() { return circuitBreakerEnabled; }
    public void setCircuitBreakerEnabled(boolean v) { circuitBreakerEnabled = v; }

    public boolean isBulkheadEnabled() { return bulkheadEnabled; }
    public void setBulkheadEnabled(boolean v) { bulkheadEnabled = v; }

    public boolean isTimeoutEnabled() { return timeoutEnabled; }
    public void setTimeoutEnabled(boolean v) { timeoutEnabled = v; }

    public boolean isRateLimiterEnabled() { return rateLimiterEnabled; }
    public void setRateLimiterEnabled(boolean v) { rateLimiterEnabled = v; }

    public boolean isRetryEnabled() { return retryEnabled; }
    public void setRetryEnabled(boolean v) { retryEnabled = v; }
}
