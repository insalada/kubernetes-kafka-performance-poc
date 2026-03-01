package com.ipbsoft.kafka_consumer_k8s;


import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class StatsController {

    private final MessageConsumer messageConsumer;

    @Value("${POD_NAME:unknown}")
    private String podName;

    @GetMapping("/stats")
    public Map<String, String> getStats() {
        Map<String, String> stats = new HashMap<>();
        stats.put("pod", podName);
        stats.put("stats", messageConsumer.getStats());
        return stats;
    }

    @GetMapping("/health")
    public Map<String, String> health() {
        Map<String, String> health = new HashMap<>();
        health.put("status", "UP");
        health.put("pod", podName);
        return health;
    }
}