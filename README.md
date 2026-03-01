# 1. Aplicar los cambios
kubectl apply -f kafka-consumer-configmap.yaml
kubectl rollout restart deployment/kafka-consumer -n kafka-test

# 2. Observar los 3 consumers en tiempo real
stern kafka-consumer -n kafka-test

# 3. En otra terminal, enviar mensajes
kubectl port-forward -n kafka-test service/kafka-producer 8081:8081
curl -X POST "http://localhost:8081/api/producer/generate?count=30"

### Qué verás en los logs
```
# Consumer A recibe mensajes de partition 0:
▶ [kafka-consumer-xxx-aaa] INICIO - Partition:0 Offset:0 MsgId:1 | Procesando 25000ms...
⚠️  [kafka-consumer-xxx-aaa] PELIGRO: processingTimeMs=25000ms supera max.poll.interval.ms=20000ms

# A los 20 segundos, Kafka dispara el rebalanceo:
🔄 [kafka-consumer-xxx-bbb] REBALANCEO #2 → Particiones ASIGNADAS: [test-topic-0]
🔄 [kafka-consumer-xxx-aaa] REBALANCEO → Particiones REVOCADAS: [test-topic-0]

# Consumer A termina de procesar pero ya no es dueño de la partición:
❌ [kafka-consumer-xxx-aaa] Error en Partition:0 Offset:0 → Commit cannot be completed...
```

---

## Prueba 2: Corregir los parámetros

Una vez que has visto el rebalanceo, tienes dos palancas:
```
Opción A: Reducir el procesamiento
          PROCESSING_TIME_MS: "5000"   → procesas en 5s < 20s de timeout ✅

Opción B: Aumentar el timeout
          KAFKA_MAX_POLL_INTERVAL_MS: "60000"  → 60s > 25s de procesamiento ✅

Opción C: Reducir mensajes por poll (el más fino)
          KAFKA_MAX_POLL_RECORDS: "2"
          → Menos mensajes = menos tiempo total por batch → más margen
```

La opción correcta en producción es la C combinada con la B: ajustar `max.poll.records` para que el tiempo total de procesar un batch sea siempre menor que `max.poll.interval.ms`.
```
Fórmula:
max.poll.interval.ms > max.poll.records × tiempo_máximo_por_mensaje

Ejemplo:
5 mensajes × 3s por mensaje = 15s de procesamiento máximo
max.poll.interval.ms = 30000  → 30s > 15s ✅ con margen

