# Spring Boot Distributed Saga & 2PC Microservices Platform

A production-ready distributed transaction ecosystem combining **Spring Boot 3 (Java 21)**, **Apache Kafka (KRaft mode)**, **PostgreSQL 16**, **Saga Pattern with Two-Phase Commit (TCC) semantics**, **Transactional Outbox**, **Consumer Idempotency**, **Dead Letter Queues**, **Resilience4j Circuit Breakers & Rate Limiters**, **Chaos Simulation Engine**, **Central Log Tracing (Grafana Loki)**, **Distributed Tracing (Grafana Tempo)**, **Prometheus Metrics**, **Grafana Dashboards**, and **Kafka UI**.

Supports zero-configuration deployment via both **Docker Compose** and **Kubernetes**.

---

## 🚀 Quick Start (Docker Compose)

### 1. Start the Complete Stack
```bash
make up
# or
docker compose up -d --build
```

### 2. Service Access Endpoints

| Service | URL | Credentials / Notes |
| :--- | :--- | :--- |
| **Spring Boot API** | [http://localhost:8080](http://localhost:8080) | Saga Orchestrator & Participants |
| **Swagger UI** | [http://localhost:8080/swagger-ui.html](http://localhost:8080/swagger-ui.html) | Interactive API & Chaos Testing |
| **Grafana** | [http://localhost:3000](http://localhost:3000) | `admin` / `admin` (Pre-configured Dashboards) |
| **Kafka UI** | [http://localhost:8085](http://localhost:8085) | Topics, Consumer Groups, Header Inspector |
| **Prometheus** | [http://localhost:9090](http://localhost:9090) | `/actuator/prometheus` Scraper |
| **Grafana Loki** | [http://localhost:3100](http://localhost:3100) | Centralized Log Ingestion API |
| **Grafana Tempo** | [http://localhost:3200](http://localhost:3200) | Distributed Tracing UI / Zipkin (`:9411`) |
| **PostgreSQL** | `localhost:5432` | `postgres` / `postgres`, DB: `sagadb` |

---

## 🧪 Testing Scenarios

### Scenario 1: Happy Path (Global 2PC Commit)
Customer `CUST_100` ($500 balance) purchases 2 units of `PROD_100` (50 units in stock) for $50:
```bash
make test-happy-path
```
*Flow*:
1. `ORDER_PREPARE` published via Transactional Outbox.
2. Payment soft-reserves $50.00 &rarr; `PAYMENT_PREPARED`.
3. Inventory soft-reserves 2 units &rarr; `INVENTORY_PREPARED`.
4. Orchestrator detects mutual readiness &rarr; Global Commit &rarr; Status: `COMMITTED`.

---

### Scenario 2: Insufficient Balance (Compensation Rollback)
Customer requests purchase exceeding available balance ($99,999.00):
```bash
make test-low-balance
```
*Flow*:
1. Payment fails &rarr; `PAYMENT_FAILED`.
2. Orchestrator cancels order &rarr; `ORDER_CANCEL`.
3. Inventory releases any reserved hold &rarr; Status: `CANCELLED`.

---

### Scenario 3: Out of Stock (Compensation Rollback)
Customer requests 9,999 units (only 50 in stock):
```bash
make test-out-of-stock
```
*Flow*:
1. Inventory fails &rarr; `INVENTORY_FAILED`.
2. Orchestrator cancels order &rarr; `ORDER_CANCEL`.
3. Payment releases hold and restores customer balance &rarr; Status: `CANCELLED`.

---

### Scenario 4: Chaos Injection (Network Latency & Saga Watchdog Timeout)
```bash
make test-chaos-timeout
```
*Flow*:
1. Injects 20,000ms delay into the Payment service.
2. Order is created in `PREPARING` status.
3. The background **Saga Watchdog** detects order has exceeded the 15-second timeout window.
4. Watchdog automatically triggers `ORDER_CANCEL` compensation and marks the order `CANCELLED`.

---

### Scenario 5: Chaos Injection (Exception & Resilience4j Circuit Breaker)
```bash
make test-chaos-circuit
```
*Flow*:
1. Forces Inventory service to throw runtime exceptions.
2. After 5 consecutive failures, the `inventoryCircuitBreaker` trips to `OPEN`.
3. Subsequent requests fail fast without blocking threads, and poisoned messages route to `order-events.DLT`.

To reset all chaos faults back to normal:
```bash
make reset-chaos
```

---

## 🔍 Correlation ID & Observability Triad (M.E.L.T.)

Every request generates or receives an `X-Correlation-Id` header:
- Injected into SLF4J `MDC`.
- Enriched into Kafka record headers across producers and consumer threads.
- Returned in HTTP response headers.
- Automatically included in Grafana Loki logs:
  ```logql
  {application="spring-boot-saga"} |= "correlationId=test-happy-1710000000"
  ```
- Correlated with **Tempo** traces via W3C TraceContext (`traceId` and `spanId`).

---

## ☸️ Kubernetes Deployment

Deploy into any Kubernetes cluster (Minikube, Kind, EKS, GKE, AKS):
```bash
make k8s-apply
```

This provisions:
- Dedicated namespace: `saga-system`
- PostgreSQL StatefulSet with PersistentVolumeClaim
- Apache Kafka KRaft StatefulSet
- Prometheus, Loki, Tempo, and Grafana
- Kafka UI
- Spring Boot App Deployment with 2 replicas, HPA (2-10 pods), and readiness/liveness probes (`/actuator/health/*`).
