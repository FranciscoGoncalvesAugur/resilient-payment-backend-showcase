package com.rinha.router.controller;

import com.rinha.router.controller.request.PaymentRequest;
import com.rinha.router.service.PaymentService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

import java.util.Map;

@RestController
public class PaymentController {

    private static final Logger log = LoggerFactory.getLogger(PaymentController.class);

    private final PaymentService paymentService;

    public PaymentController(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @PostMapping(value = "/payments", consumes = MediaType.APPLICATION_JSON_VALUE)
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Mono<Map<String, String>> createPayment(@RequestBody PaymentRequest request) {
        log.debug("Received payment: {} amount={}", request.getCorrelationId(), request.getAmount());
        return paymentService.processPayment(request.getCorrelationId(), request.getAmount())
                .thenReturn(Map.of("status", "accepted", "correlationId", request.getCorrelationId()));
    }

    @GetMapping("/payments-summary")
    public Mono<Map<String, Object>> getSummary(
            @RequestParam(value = "from", required = false) String from,
            @RequestParam(value = "to", required = false) String to) {
        return paymentService.getSummary(from, to);
    }

    @PostMapping("/admin/purge-payments")
    public Mono<Map<String, String>> purgePayments() {
        return paymentService.fullPurge()
                .thenReturn(Map.of("status", "purged"));
    }

    @PostMapping("/admin/delay")
    public Mono<Map<String, String>> setDelay(@RequestBody Map<String, Object> body) {
        String processor = body.get("processor") instanceof String ? (String) body.get("processor") : "default";
        int delayMs = body.get("delay") instanceof Number ? ((Number) body.get("delay")).intValue() : 0;
        return paymentService.delay(processor, delayMs)
                .thenReturn(Map.of("delay", String.valueOf(delayMs), "processor", processor));
    }

    @PostMapping("/admin/failure")
    public Mono<Map<String, String>> setFailure(@RequestBody Map<String, Object> body) {
        String processor = body.get("processor") instanceof String ? (String) body.get("processor") : "default";
        boolean failure = body.get("failure") instanceof Boolean ? (Boolean) body.get("failure") : false;
        return paymentService.failure(processor, failure)
                .thenReturn(Map.of("failure", String.valueOf(failure), "processor", processor));
    }
}
