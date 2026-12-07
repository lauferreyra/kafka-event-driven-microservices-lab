# Kafka Enterprise v3 - Workers + Metrics

Versión enterprise con:
- worker_name visible en cada evento
- métricas por worker y por tipo de evento
- dashboard de Grafana para distribución real por worker
- métricas de CPU, memoria y event loop vía `collectDefaultMetrics`
- tracking visual por pedido
- retry visible en timeline
- DLQ visible
- webhooks visibles
- SSE en tiempo real

## Cómo levantar

```bash
cp .env.example .env
docker compose down -v
docker compose up --build   --scale stock-service=3   --scale payment-service=3   --scale shipping-service=2   --scale notification-service=2   --scale retry-relay=2
```

## Qué significa el scale

Cada réplica levantada es un consumidor dentro del mismo consumer group del servicio.

Ejemplo:
- `--scale stock-service=3` → 3 consumers de `stock-service-group`
- `--scale payment-service=3` → 3 consumers de `payment-service-group`

## Dónde ver la distribución

### Kafka UI
- http://localhost:8080
- Consumer Groups
- Members
- Partitions asignadas

### Grafana
- http://localhost:3002
- usuario: `admin`
- password: `admin`

Dashboard incluido:
- **Kafka Enterprise - Workers**

Ahí vas a ver:
- mensajes procesados por worker
- errores por worker
- retries por worker
- CPU por worker
- memoria RSS por worker
- heap usado por worker
- duración promedio de procesamiento

## URLs

- Frontend: http://localhost:3001
- API: http://localhost:3000
- Kafka UI: http://localhost:8080
- Webhook receiver: http://localhost:4000/received
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3002
