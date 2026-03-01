package com.ipbsoft.kafka_producer_k8s;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class Message {
    private Long id;
    private String data;
    private Long timestamp;
    private String additionalInfo;
}