package com.ipbsoft.kafka_producer_k8s;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
@RequiredArgsConstructor
public class MessageProducerService {

    private final KafkaTemplate<String, Message> kafkaTemplate;

    @Value("${kafka.topic.name:test-topic}")
    private String topicName;

    /**
     * Envía un mensaje a Kafka de forma asíncrona
     */
    public void sendMessage(Message message) {
        CompletableFuture<SendResult<String, Message>> future =
                kafkaTemplate.send(topicName, String.valueOf(message.getId()), message);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Mensaje enviado exitosamente - ID: {}, Partition: {}, Offset: {}",
                        message.getId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            } else {
                log.error("Error enviando mensaje - ID: {}", message.getId(), ex);
            }
        });
    }

    /**
     * Genera y envía múltiples mensajes para pruebas
     */
    public void generateTestMessages(int count) {
        log.info("Generando {} mensajes de prueba...", count);

        for (int i = 0; i < count; i++) {
            Message message = new Message(
                    (long) i,
                    "test_data_" + i,
                    System.currentTimeMillis(),
                    "Mensaje de prueba número " + i
            );

            sendMessage(message);

            if (i % 100 == 0) {
                log.info("Enviados {} mensajes...", i);
            }
        }

        log.info("✅ Generación de {} mensajes completada", count);
    }
}