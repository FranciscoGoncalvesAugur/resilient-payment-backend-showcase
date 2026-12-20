package com.rinha.summary.controller;

import com.rinha.summary.service.SummaryService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.Map;

@RestController
public class SummaryController {

    private final SummaryService summaryService;

    public SummaryController(SummaryService summaryService) {
        this.summaryService = summaryService;
    }

    @GetMapping("/payments-summary")
    public Mono<Map<String, Object>> getSummary(
            @RequestParam(value = "from", required = false) String from,
            @RequestParam(value = "to", required = false) String to) {
        return summaryService.getSummary(from, to);
    }

    @GetMapping("/admin/summary/stats")
    public Mono<Map<String, Object>> getStats() {
        return summaryService.getFullStats();
    }
}
