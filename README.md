# Ordering System (Kafka · Transactional Outbox · Saga · Resilience4j)

Java 21 / Spring Boot 3.3 microservices: **order**, **inventory**, **payment**, **shipping**, **notification (email)**.
Kafka is the message broker; each service owns its own PostgreSQL database.

## Architecture

```
 POST /api/orders
       │
┌──────▼───────┐  inventory.commands   ┌───────────────────┐
│ order-service│──────────────────────▶│ inventory-service │
│ (saga        │  payment.commands     ├───────────────────┤
│  orchestrator│──────────────────────▶│ payment-service   │
│  + REST API) │  shipping.commands    ├───────────────────┤
│              │──────────────────────▶│ shipping-service  │
│              │  notification.commands├───────────────────┤
│              │──────────────────────▶│ notification-svc  │
└──────▲───────┘                       └───────────────────┘
       │            order.saga.replies  (inventory / payment / shipping reply here)
       └───────────────────────────────────────────────────
```

### Saga (orchestration, in `order-service`)

| Step | Command | Success reply | Failure → compensation |
|------|---------|---------------|------------------------|
| 1 | `ReserveInventory` | `InventoryReserved` | `InventoryRejected` → cancel |
| 2 | `ProcessPayment` | `PaymentCompleted` | `PaymentFailed` → `ReleaseInventory`, cancel |
| 3 | `CreateShipment` | `ShipmentCreated` → **COMPLETED** | `ShipmentFailed` → `RefundPayment` + `ReleaseInventory`, cancel |

Customer e-mails (received / shipped / cancelled) are sent through `notification.commands`; they are not part of the
transactional chain, so an e-mail problem never rolls an order back.

### Reliability building blocks (all in `ordering-common`)

* **Transactional outbox** – `OutboxService.enqueue(...)` inserts into `outbox_event` inside the *same DB transaction* as the
  business change (it is `Propagation.MANDATORY`, so it cannot be used outside one). `OutboxRelay` polls with
  `SELECT … FOR UPDATE SKIP LOCKED`, publishes to Kafka, marks rows `SENT`, backs off exponentially per row and parks a row as
  `FAILED` after `outbox.relay.max-attempts`. The Kafka send is wrapped in a **circuit breaker** (`outboxKafka`).
* **Idempotent consumers (inbox)** – every message carries a `messageId` header (= outbox row id). `IdempotencyService`
  records it in `processed_message` in the same transaction as the handler's work, so redeliveries are ignored.
* **Retries (consumer side)** – `DefaultErrorHandler`: 5 retries with exponential back-off, then the record goes to
  `<topic>.DLT`. Bad JSON / unknown type (`IllegalArgumentException`) skips retries.
  Retry failures and DLT recoveries are counted as `kafka.consumer.retry.failures` and
  `kafka.consumer.dlt.records` metrics, tagged by topic.
* **Retries + circuit breakers (outbound calls)** – `PaymentGateway`, `CarrierClient`, `EmailDispatcher` use
  `@Retry(@CircuitBreaker(call))` with a fallback. Business outcomes (card declined, bad address) are *return values*, not
  exceptions, so they are never retried and never trip the breaker.
* **Concurrency/ordering** – state transitions are guarded (`expect(order, status)`), orders use optimistic locking
  (`@Version`), stock rows are locked in SKU order, the order id is the Kafka key (per-order ordering).

## Run it

Requirements: JDK 21 and Maven 3.9+. Direct local development continues to use each module's existing
`application.yml`. To override connection settings without editing those files, use Spring Boot environment variables
such as `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD`, and
`SPRING_KAFKA_BOOTSTRAP_SERVERS`.

```bash
mvn clean package                                     # builds everything and runs the unit tests

# one terminal per service
mvn -pl order-service        spring-boot:run
mvn -pl inventory-service    spring-boot:run
mvn -pl payment-service      spring-boot:run
mvn -pl shipping-service     spring-boot:run
mvn -pl notification-service spring-boot:run
```

`infra/docker-compose.yml` is an optional local Kafka/PostgreSQL stack. The Kubernetes local stack below overrides
datasource and Kafka settings through pod environment variables, independently of the module-level development files.

For local development, the services default to the Kafka and PostgreSQL ports exposed by this Compose file. Override
`DB_URL`, `DB_USER`, `DB_PASSWORD`, and `KAFKA_BOOTSTRAP` when connecting to different local instances.

To replay a permanently failed outbox event, start the service that owns its outbox database with the event id and
operator identity. The command writes an `outbox_replay_audit` row and re-queues the event without changing its id or
payload; the normal relay then publishes it.

```bash
mvn -pl inventory-service spring-boot:run -Dspring-boot.run.arguments="--outbox.replay.event-id=<event-uuid> --outbox.replay.requested-by=<operator>"
```

Replace `inventory-service` with the owning service module. The command rejects missing events and events that are not
in `FAILED` status. Check the application log for the successful replay audit message.

Parked outbox events are counted by the `outbox.events.failed` Actuator metric. Check
`/actuator/metrics/outbox.events.failed` on each service and configure the deployment's monitoring system to alert when
its `COUNT` measurement is greater than zero. When an event reaches `FAILED`, the service also emits an error log with
the event id, topic, attempt count, and exception for log-based alerting and diagnosis.
`outbox.events.pending` counts queued/retrying events. Alert on increases in the consumer retry/DLT metrics and monitor
DLT topic storage/record counts in Kafka; these counters are cumulative since process start, while broker topic records
are the durable backlog.

### Failed message operations

For a `FAILED` outbox event, use the event UUID from the error log and replay it through the audited command above after
addressing the cause. The replay keeps the original event id and payload, so inbox idempotency remains effective.

For a consumer DLT, first inspect the original topic, partition, offset, key, message id/type headers, and exception
headers. Records remain in Kafka for investigation; the consumer's offset advances only after DLT publication succeeds.
Use the matching service's `.DLT` topic and inspect records with your Kafka operations tooling. After fixing the cause,
run the one-shot replay command from the service module. It republishes the selected DLT record to the specified original
topic and partition, preserving its key, value, and headers, and leaves the DLT copy in place for audit. It logs the
operator and source/target offsets. A replay is safe to repeat from the business-effect perspective because the
consumer inbox deduplicates by `messageId`, though each replay attempt appends another Kafka record.

```bash
mvn -pl inventory-service spring-boot:run -Dspring-boot.run.arguments="--spring.main.web-application-type=none --spring.kafka.listener.auto-startup=false --outbox.relay.enabled=false --saga.recovery.enabled=false --kafka.dlt.replay.source-topic=inventory.commands.DLT --kafka.dlt.replay.source-partition=0 --kafka.dlt.replay.source-offset=123 --kafka.dlt.replay.target-topic=inventory.commands --kafka.dlt.replay.requested-by=weibing"
```

Replace the source topic, partition, offset, target topic, and operator. `target-partition` defaults to the source
partition. Run only after verifying the message and correcting the underlying issue; bad payloads will return to the DLT.

Ports: order 8081, inventory 8082, payment 8083, shipping 8084, notification 8085.

### Try it

```bash
# happy path
curl -s -X POST localhost:8081/api/orders -H 'Content-Type: application/json' -d '{
  "customerId":"c-1","customerEmail":"jane@example.com","shippingAddress":"1 Main St, Raleigh NC",
  "items":[{"sku":"SKU-1001","quantity":2,"unitPrice":19.99}]}'
curl -s localhost:8081/api/orders/<id>        # CREATED → INVENTORY_RESERVED → PAID → COMPLETED
```

| Scenario | How to trigger | Expected |
|---|---|---|
| Out of stock | sku `SKU-OUT` (or quantity > 5 of `SKU-1003`) | `CANCELLED` ("Inventory unavailable…") |
| Payment declined | total above 10 000 | `CANCELLED`, inventory released |
| Shipping fails | address containing `INVALID` | `CANCELLED`, payment refunded, inventory released |
| Flaky gateway | set `payment.gateway.failure-rate: 0.5` in payment-service | retries, then breaker opens (`/actuator/circuitbreakers`) |
| Kafka down | stop the kafka container, create an order | order is accepted (202); events wait in `outbox_event`, are delivered after Kafka returns |
| Poison message | publish junk to a `*.commands` topic | goes to `<topic>.DLT` immediately |

Emails are logged by default. For real SMTP set `notification.email.mode: smtp` and `spring.mail.host/port`
(e.g. Mailpit on 1025).

## Kubernetes

Manifests live in `k8s/` (Kustomize, namespace `ordering`); one Dockerfile builds any module. `k8s/` deploys the
development stack with its own Kafka and PostgreSQL. `k8s/overlays/minikube` deploys only the services and points them
at the existing Kafka Service `my-cluster-kafka-bootstrap` in namespace `kafka` and MySQL Service `mysql` in namespace `default`.
The Minikube overlay limits each service to one replica and 512 MiB so it fits a smaller local node.

```bash
# 1. Build images (add a registry prefix to push them: scripts/build-images.sh ghcr.io/acme 1.0.0)
scripts/build-images.sh

# 2. Load the images into Minikube
minikube image load ordering/order-service:1.0.0
minikube image load ordering/inventory-service:1.0.0
minikube image load ordering/payment-service:1.0.0
minikube image load ordering/shipping-service:1.0.0
minikube image load ordering/notification-service:1.0.0

# 3. Create the namespace and its MySQL credentials (use your actual credentials)
kubectl create namespace ordering --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic ordering-db-credentials -n ordering \
  --from-literal=username='<mysql-user>' --from-literal=password='<mysql-password>' \
  --dry-run=client -o yaml | kubectl apply -f -

# 4. Deploy against your existing Kafka and MySQL
kubectl apply -k k8s/overlays/minikube
kubectl -n ordering get pods -w

# 5. Try it
kubectl -n ordering port-forward svc/order-service 8081:8081
```

The Minikube overlay points each service at the existing `order_system` MySQL database. If your schema or Kubernetes
Service names differ, update `k8s/overlays/minikube/patches/*.yaml` and `ordering-config.yaml`. Kafka must advertise an
address reachable from the `ordering` namespace. Check the service addresses with `kubectl get svc -n default` and
`kubectl get svc -n kafka`.

What is included

| File | Contents |
|---|---|
| `k8s/base/01-config.yaml` | Local-stack ConfigMap and development DB Secret |
| `k8s/base/10-postgres.yaml` | Local-stack PostgreSQL StatefulSet + PVC, creates the 5 databases |
| `k8s/base/11-kafka.yaml` | Local-stack single-node Kafka (KRaft) StatefulSet + PVC |
| `k8s/base/apps/*.yaml` | Service Deployments, Services, HPAs and PDBs |
| `k8s/overlays/minikube/` | Minikube config and patches to reuse Kafka and MySQL already running in the cluster |

Design notes
* Scaling is capped at 3 replicas per service because every topic has 3 partitions. Running several replicas is safe:
  the outbox relay uses `SKIP LOCKED` and consumers de-duplicate by message id.
* Probes use Spring Boot's `/actuator/health/liveness|readiness`. Circuit-breaker state is deliberately **not** part of
  readiness, so a tripped breaker does not take pods out of rotation.
* Graceful shutdown: `preStop` sleep + `SERVER_SHUTDOWN=graceful` + 60 s termination grace period.
* Simulation/behaviour switches are plain env vars (e.g. `PAYMENT_GATEWAY_FAILURE_RATE`, `NOTIFICATION_EMAIL_MODE`,
  `SPRING_MAIL_HOST`) because Spring maps them onto the `application.yml` properties.
* The in-cluster Postgres and Kafka are single-instance and meant for dev/test. For production use managed services or
  operators (CloudNativePG, Strimzi) with replication, and provide the Secret through your secret manager.
* Not included: NetworkPolicies, TLS on the Ingress, metrics scraping (the Actuator `metrics` endpoint is enabled;
  add `micrometer-registry-prometheus` if you use Prometheus).

## Layout

```
ordering-common/        message contracts, codec, outbox, inbox, Kafka error handling/DLT, topic declarations
order-service/          REST API, Order aggregate, saga orchestrator, reply listener
inventory-service/      stock + reservations (reserve / release)
payment-service/        payments + gateway client (charge / refund)
shipping-service/       shipments + carrier client
notification-service/   e-mail sender (log / SMTP) with retry + circuit breaker
infra/                  docker-compose (Kafka + Postgres), DB init script
k8s/                    Kubernetes manifests (Kustomize)
Dockerfile              multi-stage build for any module (--build-arg MODULE=...)
scripts/build-images.sh builds all five images
```

## Known simplifications (worth revisiting before production)

* Schemas are created by Hibernate (`ddl-auto: update`); use Flyway/Liquibase and add an index on
  `outbox_event(status, next_attempt_at)`.
* Outbox rows in `FAILED` state and `*.DLT` messages need an operational process (alert + replay).
* Saga recovery now scans `CREATED`, `INVENTORY_RESERVED`, and `PAID` orders that have not advanced within
  `saga.recovery.timeout` (default `PT10M`). It locks stale rows with `SKIP LOCKED`, schedules safe inventory release
  and, when payment may have happened, refund commands through the transactional outbox, then cancels the order and
  notifies the customer. `saga.orders.timed.out` counts recoveries by prior state.
* Compensations are fire-and-forget (no ack back to the orchestrator); a refund that cannot be done ends up in the DLT.
* Payment/shipping/e-mail calls happen inside the handler's DB transaction for simplicity. Long external calls hold a
  connection; for high load, split into "record intent → call → record result".
* Messages are JSON strings with a type header; add a schema registry (Avro/Protobuf) if contracts must evolve across teams.
* No authentication on the REST API.
