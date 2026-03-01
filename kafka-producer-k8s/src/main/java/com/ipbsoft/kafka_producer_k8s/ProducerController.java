package com.ipbsoft.kafka_producer_k8s;

import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/producer")
@RequiredArgsConstructor
public class ProducerController {

    private final MessageProducerService producerService;

    @PostMapping("/send")
    public Map<String, String> sendMessage(@RequestBody Message message) {
        producerService.sendMessage(message);
        return Map.of("status", "Message sent", "id", String.valueOf(message.getId()));
    }

    @PostMapping("/generate")
    public Map<String, String> generateMessages(
            @RequestParam(defaultValue = "1000") int count
    ) {
        producerService.generateTestMessages(count);
        return Map.of(
                "status", "Messages generated",
                "count", String.valueOf(count)
        );
    }
}