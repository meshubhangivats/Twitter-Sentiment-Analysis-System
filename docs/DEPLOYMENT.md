# Deployment Guide

This guide covers deploying the Twitter Sentiment Analysis Pipeline in various environments, from local development to production.

## Table of Contents

- [Local Deployment (Docker Compose)](#local-deployment-docker-compose)
- [Production Deployment](#production-deployment)
- [Kubernetes Deployment](#kubernetes-deployment)
- [Cloud Provider Deployment](#cloud-provider-deployment)
- [Environment Configuration](#environment-configuration)
- [SSL/TLS Configuration](#ssltls-configuration)
- [Backup and Recovery](#backup-and-recovery)

---

## Local Deployment (Docker Compose)

### Prerequisites

- Docker Engine 20.10+
- Docker Compose v2.0+
- 4GB RAM minimum (Kafka + Zookeeper require ~2GB)
- Ports available: 2181 (Zookeeper), 9092 (Kafka), 8501 (Dashboard)

### Steps

```bash
# Clone the repository
git clone https://github.com/your-org/twitter-sentiment-analysis.git
cd twitter-sentiment-analysis

# Start the full stack
make up

# Verify all services are healthy
make ps

# View logs
make logs
```

### Verification

1. Check service health: `make ps` — all services should show "Up (healthy)"
2. Open dashboard: http://localhost:8501
3. Verify data flow: tweets should appear within 10-15 seconds of startup
4. Check producer logs: `make logs-producer` — confirm tweets are being sent
5. Check consumer logs: `make logs-consumer` — confirm tweets are being processed

---

## Production Deployment

### Production Docker Compose

Use `docker-compose.prod.yml` for production deployments with:
- Resource limits and reservations
- Restart policies
- Log rotation
- Health check tuning
- Security hardening

```bash
# Build production images
docker compose -f docker-compose.prod.yml build

# Deploy with production config
docker compose -f docker-compose.prod.yml up -d

# Verify deployment
docker compose -f docker-compose.prod.yml ps
```

### Production Checklist

- [ ] Set explicit resource limits (CPU/memory) for all services
- [ ] Configure log rotation to prevent disk exhaustion
- [ ] Enable Kafka authentication (SASL/SSL)
- [ ] Set up monitoring and alerting
- [ ] Configure backups for the SQLite database
- [ ] Use a reverse proxy (nginx/traefik) for the dashboard
- [ ] Set `PRODUCER_RATE` appropriately for your use case
- [ ] Review and adjust Kafka topic partition count
- [ ] Set up health check endpoints for load balancer
- [ ] Configure firewall rules to restrict port access

### Resource Requirements (Production)

| Service | CPU | Memory | Storage |
|---------|-----|--------|---------|
| Zookeeper | 0.5 cores | 512MB | 1GB |
| Kafka | 1-2 cores | 1-2GB | 10GB+ (depends on retention) |
| Producer | 0.25 cores | 256MB | Minimal |
| Consumer | 0.5 cores | 512MB | Minimal |
| Dashboard | 0.5 cores | 512MB | Minimal |
| SQLite Volume | — | — | 5GB+ (depends on retention) |

---

## Kubernetes Deployment

For production Kubernetes deployment, convert services to K8s manifests:

### Namespace Setup

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: sentiment-analysis
```

### Kafka (Using Strimzi Operator)

```yaml
apiVersion: kafka.strimzi.io/v1beta2
kind: Kafka
metadata:
  name: sentiment-kafka
  namespace: sentiment-analysis
spec:
  kafka:
    replicas: 3
    listeners:
      - name: plain
        port: 9092
        type: internal
    storage:
      type: persistent-claim
      size: 10Gi
    config:
      offsets.topic.replication.factor: 3
      transaction.state.log.replication.factor: 3
      transaction.state.log.min.isr: 2
  zookeeper:
    replicas: 3
    storage:
      type: persistent-claim
      size: 5Gi
```

### Consumer Deployment (with HPA)

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: sentiment-consumer
  namespace: sentiment-analysis
spec:
  replicas: 3
  selector:
    matchLabels:
      app: sentiment-consumer
  template:
    metadata:
      labels:
        app: sentiment-consumer
    spec:
      containers:
        - name: consumer
          image: your-registry/sentiment-consumer:latest
          command: ["python", "consumer/sentiment_consumer.py"]
          env:
            - name: KAFKA_BOOTSTRAP_SERVERS
              value: "sentiment-kafka-kafka-bootstrap:9092"
            - name: SQLITE_DB_PATH
              value: "/data/tweets.db"
          resources:
            requests:
              cpu: "250m"
              memory: "256Mi"
            limits:
              cpu: "500m"
              memory: "512Mi"
          volumeMounts:
            - name: data
              mountPath: /data
      volumes:
        - name: data
          persistentVolumeClaim:
            claimName: tweet-data-pvc
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: consumer-hpa
  namespace: sentiment-analysis
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: sentiment-consumer
  minReplicas: 1
  maxReplicas: 3
  metrics:
    - type: External
      external:
        metric:
          name: kafka_consumer_lag
        target:
          type: AverageValue
          averageValue: "1000"
```

---

## Cloud Provider Deployment

### AWS

| Component | AWS Service | Notes |
|-----------|-------------|-------|
| Kafka | Amazon MSK | Managed Kafka, auto-scaling |
| Database | RDS PostgreSQL | Replace SQLite for production |
| Compute | ECS Fargate / EKS | Serverless containers or K8s |
| Dashboard | ALB + ECS | Load-balanced Streamlit |
| Monitoring | CloudWatch | Metrics and alarms |

### GCP

| Component | GCP Service | Notes |
|-----------|-------------|-------|
| Kafka | Confluent Cloud on GCP | Or self-managed on GKE |
| Database | Cloud SQL PostgreSQL | Replace SQLite for production |
| Compute | GKE / Cloud Run | K8s or serverless |
| Dashboard | Cloud Run + LB | Auto-scaling Streamlit |
| Monitoring | Cloud Monitoring | Metrics and alerting |

### Azure

| Component | Azure Service | Notes |
|-----------|---------------|-------|
| Kafka | Azure Event Hubs (Kafka API) | Kafka-compatible |
| Database | Azure Database for PostgreSQL | Replace SQLite |
| Compute | AKS / Container Apps | K8s or serverless |
| Dashboard | Container Apps + Front Door | Global load balancing |
| Monitoring | Azure Monitor | Metrics and alerts |

---

## Environment Configuration

### Required Environment Variables

```bash
# Core Kafka settings
KAFKA_BOOTSTRAP_SERVERS=kafka:29092    # Comma-separated broker list
KAFKA_RAW_TOPIC=raw-tweets             # Input topic name
KAFKA_ANALYZED_TOPIC=analyzed-tweets   # Output topic name
KAFKA_CONSUMER_GROUP=sentiment-analyzers

# Producer tuning
PRODUCER_RATE=10                       # Tweets per second

# Sentiment thresholds
SENTIMENT_POSITIVE_THRESHOLD=0.05
SENTIMENT_NEGATIVE_THRESHOLD=-0.05
VADER_WEIGHT=0.7
TEXTBLOB_WEIGHT=0.3

# Storage
SQLITE_DB_PATH=/app/data/tweets.db

# Dashboard
DASHBOARD_REFRESH_INTERVAL=2           # Seconds between refreshes
DASHBOARD_DEFAULT_WINDOW=30            # Default time window (minutes)
```

### Environment-Specific Overrides

Create `.env.production`, `.env.staging`, etc.:

```bash
# .env.production
KAFKA_BOOTSTRAP_SERVERS=kafka-1:9092,kafka-2:9092,kafka-3:9092
PRODUCER_RATE=100
KAFKA_NUM_PARTITIONS=12
KAFKA_REPLICATION_FACTOR=3
DASHBOARD_REFRESH_INTERVAL=5
```

---

## SSL/TLS Configuration

### Kafka SSL

For production Kafka with SSL:

```bash
# Additional environment variables
KAFKA_SECURITY_PROTOCOL=SSL
KAFKA_SSL_CAFILE=/certs/ca.pem
KAFKA_SSL_CERTFILE=/certs/client-cert.pem
KAFKA_SSL_KEYFILE=/certs/client-key.pem
```

### Dashboard HTTPS

Use a reverse proxy (nginx) for TLS termination:

```nginx
server {
    listen 443 ssl;
    server_name sentiment.example.com;

    ssl_certificate /etc/ssl/certs/fullchain.pem;
    ssl_certificate_key /etc/ssl/private/key.pem;

    location / {
        proxy_pass http://dashboard:8501;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
    }
}
```

---

## Backup and Recovery

### SQLite Backup

```bash
# Hot backup (safe with WAL mode)
sqlite3 /app/data/tweets.db ".backup /backups/tweets-$(date +%Y%m%d-%H%M%S).db"

# Automated backup script
#!/bin/bash
BACKUP_DIR="/backups"
DB_PATH="/app/data/tweets.db"
RETENTION_DAYS=7

sqlite3 "$DB_PATH" ".backup $BACKUP_DIR/tweets-$(date +%Y%m%d-%H%M%S).db"
find "$BACKUP_DIR" -name "tweets-*.db" -mtime +$RETENTION_DAYS -delete
```

### Kafka Offset Recovery

If consumer needs to reprocess data:

```bash
# Reset consumer group to earliest offset
kafka-consumer-groups --bootstrap-server kafka:9092 \
  --group sentiment-analyzers \
  --topic raw-tweets \
  --reset-offsets --to-earliest --execute

# Reset to specific timestamp
kafka-consumer-groups --bootstrap-server kafka:9092 \
  --group sentiment-analyzers \
  --topic raw-tweets \
  --reset-offsets --to-datetime 2026-06-21T00:00:00.000 --execute
```

### Disaster Recovery

1. **Kafka data loss:** Increase replication factor to 3 and set `min.insync.replicas=2`
2. **SQLite corruption:** Restore from latest backup, reset consumer offsets to backup timestamp
3. **Full system recovery:** Deploy fresh stack, restore SQLite backup, let Kafka replay from retained messages
