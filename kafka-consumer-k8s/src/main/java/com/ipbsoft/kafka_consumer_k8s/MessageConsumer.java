package com.ipbsoft.kafka_consumer_k8s;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
@Component
public class MessageConsumer implements ConsumerSeekAware {
    
    @Value("${POD_NAME:unknown-pod}")
    private String podName;

    @Value("${PROCESSING_TIME_MS:5000}") // Tiempo de procesamiento simulado
    private long processingTimeMs;

    @Value("${spring.kafka.consumer.properties.max.poll.interval.ms:20000}")
    private long maxPollIntervalMs;

    private final AtomicLong totalProcessed = new AtomicLong(0);
    private final AtomicLong totalErrors = new AtomicLong(0);
    private final AtomicLong totalRebalances = new AtomicLong(0);
    
    /**
     * Listener principal de Kafka
     * - Commit manual (ackMode = "MANUAL")
     * - Procesa mensajes uno a uno
     * - Monitoriza tiempos de procesamiento
     */
    @KafkaListener(
        topics = "${KAFKA_TOPIC_NAME:test-topic}",
        groupId = "${spring.kafka.consumer.group-id}",
        containerFactory = "kafkaListenerContainerFactory"
    )

    public void consume(
            ConsumerRecord<String, Message> record,
            Acknowledgment acknowledgment,
            Consumer<?, ?> consumer) {

        Instant startTime = Instant.now();

        log.info("▶ [{}] INICIO - Partition:{} Offset:{} MsgId:{} | Procesando durante {}ms...",
                podName,
                record.partition(),
                record.offset(),
                record.value().getId(),
                processingTimeMs);

        // Tiempo máximo antes del timeout: maxPollIntervalMs
        long margenSeguridad = maxPollIntervalMs - 2000; // 2 segundos de margen
        if (processingTimeMs >= margenSeguridad) {

            log.warn("⚠️ [{}] Simulando fallo CATASTRÓFICO...", podName);

            // ¡Esto SÍ bloquea el consumer!
            consumer.pause(Set.of(new TopicPartition(record.topic(), record.partition())));


            log.warn("⚠️  [{}] PELIGRO: processingTimeMs={}ms está cerca o supera " +
                            "max.poll.interval.ms={}ms → probable REBALANCEO",
                    podName, processingTimeMs, maxPollIntervalMs);
        }

        try {
            // Simular procesamiento lento
            Thread.sleep(processingTimeMs);

            long elapsed = Instant.now().toEpochMilli() - startTime.toEpochMilli();

            log.info("          ✅ [{}] FIN - Partition:{} Offset:{} MsgId:{} | Tardó:{}ms",
                    podName,
                    record.partition(),
                    record.offset(),
                    record.value().getId(),
                    elapsed);

            acknowledgment.acknowledge();
            totalProcessed.incrementAndGet();

            log.info("          📊 [{}] Stats → Procesados:{} Rebalanceos:{}",
                    podName, totalProcessed.get(), totalRebalances.get());

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("❌ [{}] Procesamiento interrumpido en Partition:{} Offset:{}",
                    podName, record.partition(), record.offset());
        } catch (Exception e) {
            totalErrors.incrementAndGet();
            log.error("❌ [{}] Error en Partition:{} Offset:{} → {}",
                    podName, record.partition(), record.offset(), e.getMessage());
            // No hacemos acknowledge → el mensaje se reprocesará
        }
    }


    // ─── Métodos de ConsumerSeekAware para detectar rebalanceos ──────────────
    @Override
    public void onPartitionsAssigned(
            Map<TopicPartition, Long> assignments,
            ConsumerSeekCallback callback) {

        totalRebalances.incrementAndGet();
        log.warn(" ");
        log.warn("🔄 [{}] REBALANCEO #{} → Particiones ASIGNADAS: {}",
                podName,
                totalRebalances.get(),
                assignments.keySet());
        log.warn(" ");
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        log.warn(" ");
        log.warn("🔄 [{}] REBALANCEO → Particiones REVOCADAS: {}", podName, partitions);
        log.warn(" ");
    }

    @Override
    public void onIdleContainer(
            Map<TopicPartition, Long> assignments,
            ConsumerSeekCallback callback
    ) {
        log.info("💤 [{}] Consumer idle - Sin mensajes en particiones: {}",
                podName, assignments.keySet());
    }

    /**
     * Endpoint para ver estadísticas
     */
    public String getStats() {
        return String.format("Pod: %s, Procesados: %d, Errores: %d",
                podName, totalProcessed, totalErrors);
    }
}