package com.rinha.gateway.config;

import io.github.bucket4j.Bandwidth;
import io.github.bucket4j.Bucket;
import io.github.bucket4j.Refill;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

@Configuration
public class RateLimitConfig {

    @Bean
    public Bucket gatewayRateLimitBucket() {
        Bandwidth limit = Bandwidth.classic(650, Refill.greedy(600, Duration.ofSeconds(1)));
        return Bucket.builder().addLimit(limit).build();
    }
}
