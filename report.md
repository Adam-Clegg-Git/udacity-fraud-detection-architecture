# Real-Time Fraud Detection Platform: Solution Architecture

Solution architecture report · Version 1.0 · 9 December 2026

Scope: replacing the batch fraud detection system with a real-time, event-driven platform.

## Contents

1. Executive summary
2. Problem and requirements
3. Solution overview
4. Functional decomposition: the microservices
5. Event-driven design
6. End-to-end transaction flow
7. Capture and replay for compliance
8. Frontend architecture: the analyst console
9. How the service mesh, BFF, caching and event-driven patterns contribute
10. Observability
11. Technology stack
12. Scalability
13. Resilience: failure modes, single points of failure and data loss
14. Security and compliance
15. Deploying it in reality
16. Staying operable during audits and year-end peaks
17. Critical evaluation and trade-offs
18. Reflection
19. Appendix: rubric map

Sections 1 to 3 give the solution at a glance. Sections 4 to 16 give guidance on
each concern, at the level of patterns rather than implementation detail.
Section 17 evaluates the trade-offs, section 18 reflects on the design, and
section 19 maps each rubric line to the section that answers it.

---

## 1. Executive summary

The bank's fraud detection is the last batch system in an otherwise cloud-native
estate. It scores transactions hours after they happen, cannot replay what it saw,
and cannot meet the coming requirement for real-time detection.

This report proposes an **event-driven microservices platform** built around a
durable, partitioned event log (Apache Kafka). Every transaction the bank processes
is written once to the log. A chain of small, single-purpose services then enriches
it with behavioural features, scores it with a machine learning model, applies the
bank's decision policy, and raises an alert when fraud is likely with high
confidence. Alerts reach fraud analysts in a browser console within about two
seconds, pushed over WebSockets through a Backend-for-Frontend (BFF).

Because the log is the system of record, every transaction and every decision is
**captured and replayable**: from the log for recent data, and from an immutable
(write-once) archive in object storage for the full retention period. Services
are stateless or checkpoint their state, run on Kubernetes, and **scale on demand**
from the backlog of unprocessed events, so the platform runs at a small baseline
most of the day and grows only for peaks. It is sized for 1,000 transactions per
second (TPS) with 3x headroom. Observability is built in from the start through
OpenTelemetry, with SLOs on decision latency, alert delivery and completeness.

---

## 2. Problem and requirements

### 2.1 From business problems to technical objectives

| # | Business requirement | Core technical problem | Technical objective | Where it is solved |
|---|---|---|---|---|
| R1 | Real-time analysis of transactions | Batch scoring runs hours after the event | Score each transaction as a stream event; p99 time from ingestion to decision under 500 ms | §4, §6, SLO-3 |
| R2 | Transactions captured and replayable for compliance | No durable, ordered record of inputs and decisions | Append-only event log plus a write-once archive; each decision stores the model version and features used, so it can be reproduced | §5, §7 |
| R3 | Peak of 1,000 TPS | Throughput and ordering at peak | Partitioned topics keyed by account; horizontally scalable consumers; designed and load-tested to 3,000 TPS | §12 |
| R4 | Elastic scaling without peak cost all the time | Static capacity sized for peak | Autoscale on consumer lag and CPU; scale-to-baseline off peak; spot or serverless capacity for analytics | §12 |
| R5 | Real-time alerting to fraud analysts via a frontend | Analysts learn of fraud from next-day reports | Push alerts to a browser console; p99 alert delivery under 2 s | §8 |
| R6 | Observability and alerting to operationalise | Batch jobs are opaque | Correlated logs, metrics and traces; SLOs with burn-rate alerting | §10 |

### 2.2 Assumptions and sizing

- **Volume.** Peak is 1,000 TPS, and the daily average is assumed to be around 250 TPS.
  The design target is **3,000 TPS** sustained, to absorb bursts, replays and
  growth without re-architecture.
- **Event size.** About 2 KB per transaction event (tokenised, no raw card numbers).
  At 3,000 TPS that is about 6 MB/s per topic, which is modest for Kafka.
- **Detection, not authorisation.** The platform analyses transactions as they are
  processed and alerts on fraud. It is **not placed in the synchronous card
  authorisation path**. Blocking a card or contacting a customer is done by the
  bank's existing systems, which subscribe to the platform's decisions. Section 17
  discusses this choice and how an inline mode could be added later.
- **Model.** The data science team supplies the ML model (for example gradient-boosted
  trees exported to ONNX). This design covers how the model is served, versioned
  and fed, not how it is trained.
- **Retention.** Retention follows the bank's policy (typically 5 to 7 years for
  transaction records). This design assumes 7 years.

---

## 3. Solution overview

### 3.1 Solution architecture diagram

Every service reads and writes events through Kafka; the events themselves are drawn in §5.2.
Three paths are left off the diagram to keep it readable: analyst actions and replay
commands go from the BFF to the Case and Alert and Archive and Replay services over
REST (§5.5), and new models reach Scoring as `model.published` events.

<!-- landscape -->
```mermaid
flowchart TB
    subgraph SOURCES["Bank transaction sources"]
        PS["Payment switch"]
        CB["Core banking"]
        DC["Digital channels"]
    end
    GW["API gateway: mTLS, OAuth2, rate limiting"]
    ING["Transaction Ingestion"]
    KAFKA[("Kafka event backbone + Schema Registry")]
    subgraph K8S["Event-driven services on Kubernetes, mTLS through the service mesh"]
        FE["Feature and Enrichment<br/>Flink"]
        SC["Fraud Scoring"]
        DS["Decision"]
        CA["Case and Alert"]
        BFF["Analyst BFF"]
        RP["Archive and Replay"]
    end
    REDIS[("Redis<br/>feature store")]
    MS["Model Server<br/>KServe + Triton"]
    BANK["Bank downstream systems<br/>card blocking, customer contact"]
    PG[("PostgreSQL<br/>cases and audit")]
    UI["Analyst console<br/>React SPA via CDN"]
    ARCH[("Write-once<br/>archive")]
    LAKE[("Iceberg<br/>lakehouse")]
    ML["Analytics, training<br/>and model registry"]
    OBS["Observability: OTel, Prometheus, Loki, Tempo, Grafana, Alertmanager"]

    PS --> GW
    CB --> GW
    DC --> GW
    GW --> ING
    ING -->|"publish"| KAFKA
    KAFKA <--> FE
    KAFKA <--> SC
    KAFKA <--> DS
    KAFKA <--> CA
    KAFKA <--> BFF
    KAFKA <--> RP
    FE <--> REDIS
    SC -->|"gRPC"| MS
    DS -.->|"decisions via Kafka"| BANK
    CA <--> PG
    BFF <-->|"REST + WebSocket"| UI
    RP --> ARCH
    RP --> LAKE
    LAKE --> ML
    K8S -.->|"telemetry"| OBS
```

### 3.2 What each component achieves

| Component | What it achieves | Requirement |
|---|---|---|
| API gateway | One secured, rate-limited entry point for transaction sources | R3, security |
| Transaction Ingestion Service | Validates, de-duplicates and durably records each transaction, then acknowledges | R1, R2 |
| Kafka event backbone | Decouples every stage; the ordered, durable, replayable record of the system | R2, R3, R4 |
| Feature and Enrichment Service | Adds customer, device and merchant context, and computes real-time behavioural features (velocity, spend deviation) | R1 |
| Fraud Scoring Service + Model Server | Runs the ML model on each enriched transaction and returns a fraud probability with reason codes | R1 |
| Decision Service | Applies the bank's policy (thresholds, rules, allow and deny lists) to turn a score into a decision | R1, R5 |
| Case and Alert Service | Turns alerts into cases, de-duplicates them and tracks analyst work | R5 |
| Analyst BFF + console | Pushes alerts to analysts in real time; a fast, focused UI for triage | R5 |
| Archive and Replay Service | Writes every event to the write-once compliance archive and to the analytics lakehouse; replays any time range on demand | R2 |
| Analytics and model lifecycle | Reporting, model monitoring and retraining from analyst-confirmed labels, kept off the real-time path | Reporting, R1 quality |
| Observability stack | Correlated telemetry, SLOs and on-call alerting | R6 |

---

## 4. Functional decomposition: the microservices

The requirements break into **seven functions**. Each one is owned by one service
with its own data and scales independently. The split follows the pipeline's
natural seams: places where the rate of change, the scaling profile or the owning
team differs.

| Seam | Why it is a boundary |
|---|---|
| Ingestion vs processing | Ingestion must be always available and fast to acknowledge. Processing can briefly lag behind without loss. |
| Features vs scoring | Features are stateful stream computations. Scoring is stateless inference. They scale and fail differently. |
| Scoring vs decision | Data scientists own the model; fraud operations own the policy thresholds. Each changes without redeploying the other, which also separates model risk from business-rule risk. |
| Decision vs case management | Decisions are high-volume and stateless. Cases are low-volume, transactional and human-driven. |
| Live path vs archive and analytics | Heavy, unpredictable queries (audits, reports) must never slow live detection. |

### 4.1 Service catalogue: function, trigger, inputs and outputs

| Service | Primary responsibility | Trigger | Inputs | Outputs | Owns (state) |
|---|---|---|---|---|---|
| **1. Transaction Ingestion** | Accept transactions from bank sources, validate the schema (rejecting malformed ones with `400`), assign a platform ID, de-duplicate by idempotency key, publish | HTTPS/gRPC request from a source system (via the gateway) | Transaction payload with tokenised card or account references and an idempotency key | `transaction.received` event; `202 Accepted` with the platform `transaction_id` | Recent idempotency keys (Redis, 24 h TTL). The `transaction_id` is **derived from the source system and idempotency key** (a name-based UUID), so a retried transaction always gets the same ID, even if this cache is lost. |
| **2. Feature and Enrichment** | Join reference data (customer profile, device, merchant risk); compute windowed behavioural features per account, card and device | `transaction.received` event | Transaction event; reference data; its own windowed state | `transaction.enriched` event with a feature vector; updated online features in Redis | Window state (Flink, checkpointed); online features (Redis) |
| **3. Fraud Scoring** | Run the current model on the feature vector; attach score, model version and top reason codes | `transaction.enriched` event | Enriched event; model from the registry | `transaction.scored` event | None (stateless); model loaded in the Model Server |
| **4. Decision** | Apply the decision policy: score bands (for example CLEAR below 0.60, REVIEW from 0.60, and ALERT at 0.90 and above, which is the "fraudulent with a high level of confidence" case), deterministic rules (for example sanctioned merchants), allow and deny lists | `transaction.scored` event; policy changes via `decision.policy.updated` | Scored event; versioned policy | `fraud.decision.made` (every transaction); `fraud.alert.raised` (REVIEW and ALERT bands only) | Policy versions (config store) |
| **5. Case and Alert** | Create and de-duplicate cases, assign them to queues, record analyst actions, emit the case lifecycle | `fraud.alert.raised` event; analyst command from the BFF | Alert events; analyst actions | `alert.lifecycle.changed` (created, assigned, resolved) | Cases and audit trail (PostgreSQL) |
| **6. Analyst BFF** | Shape data for the console; push live alerts; proxy analyst actions; enforce role-based access and PII masking | `alert.lifecycle.changed` and `replay.job.changed` events (push); HTTP request from the console | Case lifecycle and replay events; case and transaction queries; analyst and policy-admin actions | WebSocket messages; REST responses; commands to the Case service; replay commands; `decision.policy.updated` events | Short-lived view cache (Redis) |
| **7. Archive and Replay** | Sink every event into the write-once archive and the lakehouse; reconcile counts; replay a time range on request | Every event on the archived topics; a replay request from an authorised compliance user | All business events | Raw event files in the write-once archive; Iceberg tables in the lakehouse; `replay.job.changed` events; replayed events on `replay.*` topics | Archive; lakehouse; replay job state |

**Supporting capability (not on the real-time path): Analytics and Model Lifecycle.**
Its triggers are a schedule (nightly training and reports), `transaction.scored`
and `fraud.decision.made` events for live model monitoring (score drift, share of
traffic per band), and `alert.lifecycle.changed` events with a resolved outcome,
which provide labelled training data. Its inputs are those events and the
lakehouse tables. Its outputs are the results reporting the bank asked
for (daily fraud summaries, alert volumes and outcomes, losses prevented, and
fraud operations dashboards), model quality metrics, and `model.published` when
a validated model is promoted.

### 4.2 Inter-service communication and coupling

```mermaid
flowchart LR
    subgraph ASYNC["Asynchronous: events through Kafka"]
        direction TB
        ING2["Ingestion"] -->|"transaction.received"| FE2["Enrichment"]
        FE2 -->|"transaction.enriched"| SC2["Scoring"]
        SC2 -->|"transaction.scored"| DS2["Decision"]
        DS2 -->|"fraud.alert.raised"| CA2["Case and Alert"]
        CA2 -->|"alert.lifecycle.changed"| BFF2["BFF"]
    end
    subgraph SYNC["Synchronous: request and response"]
        direction TB
        SRC["Source systems"] -->|"HTTPS / gRPC"| ING1["Ingestion"]
        SC1["Scoring"] -->|"gRPC"| MS1["Model Server"]
        FE1["Enrichment"] -->|"Redis reads"| R1[("Feature store")]
        UI1["Console"] -->|"REST"| BFF1["BFF"]
        BFF1 -->|"REST command"| CA1["Case and Alert"]
    end
    ASYNC ~~~ SYNC
```

The coupling choices are:

- **Services talk through events, not through each other.** A service knows the
  topics and event schemas it reads and writes, never the address or availability
  of another service. If Scoring is down, Ingestion keeps accepting transactions,
  and Scoring catches up from the log when it recovers (temporal decoupling).
- **The contract is the schema.** Events are versioned in a Schema Registry with
  backward-compatible evolution enforced at publish time. This is the main
  remaining coupling, so it is governed: additive changes only within a major
  version, and a new topic version (`.v2`) for breaking changes, run side by side
  until consumers migrate.
- **No shared databases.** Each service owns its store. Others get its data through
  its events or its API, so no service can be broken by another's schema migration.
- **Synchronous calls are few, short and local** (§5.5). Each has a timeout, a retry
  budget and a circuit breaker in the service mesh, plus a defined fallback.
- **Ordering coupling is explicit.** All transaction topics are keyed by
  `account_id`, so per-account order is preserved end to end. Velocity features
  depend on that order.

---

## 5. Event-driven design

### 5.1 Event catalogue: what, when, why, publisher and consumers

| Event (topic) | What it represents | When it is published | Why it exists | Publisher | Consumers |
|---|---|---|---|---|---|
| `transaction.received.v1` | A transaction accepted by the platform | After validation and de-duplication, before the source gets its `202` | The single durable record of the input; it starts the pipeline and is the basis for replay | Ingestion | Enrichment; Archive |
| `transaction.enriched.v1` | The transaction plus context and its feature vector | After features are computed | Lets scoring stay stateless; records exactly which features a decision used | Enrichment | Scoring; Archive |
| `transaction.scored.v1` | Model output: score, model version, reason codes | After inference | Separates the model's opinion from the policy decision; supports model monitoring | Scoring | Decision; Archive; Analytics |
| `fraud.decision.made.v1` | The decision for every transaction: CLEAR, REVIEW or ALERT, with the policy version | After the policy is applied | The auditable outcome for every transaction; downstream bank systems act on it | Decision | Archive; Analytics; bank downstream systems |
| `fraud.alert.raised.v1` | A transaction that needs human attention (REVIEW or ALERT band) | Only when the band is REVIEW or ALERT, about 0.1 to 1% of traffic | A small, focused stream for the case workflow, so the Case service does not filter 100% of decisions | Decision | Case and Alert; Archive |
| `alert.lifecycle.changed.v1` | A case was created, assigned, escalated or resolved (confirmed fraud or false positive) | On every case state change | Drives the live console; resolved outcomes become training labels | Case and Alert | BFF; Analytics and model lifecycle; Archive |
| `model.published.v1` | A validated model version was promoted, with its rollout mode (shadow, canary or full) | When the model registry promotes a model | Lets scoring pick up models without a redeploy; records which model was live when | Model lifecycle | Scoring; Archive |
| `decision.policy.updated.v1` | Fraud operations changed thresholds or rules | On an approved policy change | Policy changes are auditable and take effect without a deployment | Policy admin (via BFF) | Decision; Archive |
| `replay.job.changed.v1` | A replay job started, progressed, completed or failed | On replay job state changes | Gives compliance an auditable record of who replayed what and why | Archive and Replay | BFF; Archive |
| `*.dlq` (dead-letter) | An event a consumer could not process after its retries | After the retry budget is exhausted | Keeps poison messages from blocking a partition, without losing them | Any consumer | DLQ handler and on-call; re-driven after a fix |

### 5.2 Event flow diagram

Each event type, its publisher and its consumers. To keep the diagram readable,
one consumer is not drawn: Archive and Replay consumes every event type (§7).

```mermaid
flowchart TB
    ING["Ingestion"] --> E1(["transaction.received"])
    E1 --> FE["Enrichment"]
    FE --> E2(["transaction.enriched"])
    E2 --> SC["Scoring"]
    SC --> E3(["transaction.scored"])
    E3 --> DS["Decision"]
    E3 --> AN["Analytics and<br/>model lifecycle"]
    ADM["Policy admin via BFF"] --> E8(["decision.policy.updated"])
    E8 --> DS
    DS --> E4(["fraud.decision.made"])
    DS --> E5(["fraud.alert.raised"])
    E4 --> BANK["Bank downstream systems"]
    E4 --> AN
    E5 --> CA["Case and Alert"]
    CA --> E6(["alert.lifecycle.changed"])
    E6 --> BFF["Analyst BFF"]
    E6 --> AN
    AN --> E7(["model.published"])
    E7 --> SC
    RP["Archive and Replay"] --> E9(["replay.job.changed"])
    E9 --> BFF
    ANY["Any consumer, after its retries"] --> DLQ(["*.dlq"])
    DLQ --> OPS["DLQ handler and on-call"]
```

### 5.3 Proposed event schemas

The schemas below are **illustrative guidance**. Teams own the exact fields, but
every event follows the same envelope, so tooling (tracing, archive, replay,
dashboards) works the same way for all of them. The envelope follows the
CloudEvents specification. Payloads are Avro registered in the Schema Registry.

**Common envelope**

```json
{
  "specversion": "1.0",
  "id": "9f2c6a1e-6c1b-4b7e-9a51-1d0c8f5e2a10",
  "type": "transaction.scored.v1",
  "source": "fraud-scoring-service",
  "time": "2026-12-09T14:03:21.418Z",
  "subject": "txn_01JF3Q8Z2M",
  "datacontenttype": "application/avro",
  "dataschema": "schema-registry://transaction.scored/v1",
  "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
  "correlationid": "txn_01JF3Q8Z2M",
  "partitionkey": "acct_7731902",
  "replay": false,
  "data": { }
}
```

The event `id` is derived from the `transaction_id` and the event type, so an event
sent again after a retry keeps the same `id` and can be recognised as a duplicate.
`correlationid` is always the platform `transaction_id`, and `traceparent` carries
the W3C trace context (§10.3). `replay` marks events re-emitted by a replay job,
so consumers can keep them out of live side effects.

How the event payloads relate to each other, using short names for the events
above: one transaction produces one event at each stage, at most one alert, and
one or more case changes. Each payload travels in the envelope's data field.

```mermaid
classDiagram
    direction LR
    class Received {
        transaction_id
        account_id
        amount
    }
    class Enriched {
        features
    }
    class Scored {
        score
        model_version
    }
    class Decision {
        decision
        policy_version
    }
    class Alert {
        severity
    }
    class CaseChange {
        case_id
        state
    }
    Received --> Enriched
    Enriched --> Scored
    Scored --> Decision
    Decision --> Alert: 0 or 1
    Alert --> CaseChange: 1 or more
```

**`transaction.received.v1` (data)**

```json
{
  "transaction_id": "txn_01JF3Q8Z2M",
  "idempotency_key": "PSW-20261209-000918273",
  "source_system": "payment-switch",
  "account_id": "acct_7731902",
  "card_token": "tok_4f9a2c",
  "amount": { "value": "249.99", "currency": "GBP" },
  "merchant": { "id": "m_55120", "mcc": "5732", "country": "GB" },
  "channel": "CARD_NOT_PRESENT",
  "device_id": "dev_a81c",
  "occurred_at": "2026-12-09T14:03:21.102Z",
  "received_at": "2026-12-09T14:03:21.131Z"
}
```

**`transaction.enriched.v1` (data):** the received fields plus:

```json
{
  "features": {
    "txn_count_1m": 3, "txn_count_1h": 7, "amount_sum_24h": "1310.40",
    "amount_zscore_30d": 4.2, "new_device": true, "merchant_risk": 0.31,
    "distance_from_last_txn_km": 812.5
  },
  "feature_set_version": "fs-2026.11.3",
  "enrichment_degraded": false
}
```

**`transaction.scored.v1` (data)**

```json
{
  "transaction_id": "txn_01JF3Q8Z2M",
  "score": 0.962,
  "model_version": "gbt-fraud-2026.11.28-r2",
  "reason_codes": ["NEW_DEVICE", "VELOCITY_1M", "AMOUNT_OUTLIER"],
  "scoring_mode": "MODEL",
  "scored_at": "2026-12-09T14:03:21.205Z"
}
```

**`fraud.decision.made.v1` and `fraud.alert.raised.v1` (data)**

```json
{
  "transaction_id": "txn_01JF3Q8Z2M",
  "decision": "ALERT",
  "severity": "HIGH",
  "score": 0.962,
  "model_version": "gbt-fraud-2026.11.28-r2",
  "policy_version": "pol-42",
  "rules_fired": ["SCORE_GE_0_90"],
  "decided_at": "2026-12-09T14:03:21.219Z",
  "ingested_at": "2026-12-09T14:03:21.131Z"
}
```

**`alert.lifecycle.changed.v1` (data)**

```json
{
  "case_id": "case_88213",
  "transaction_id": "txn_01JF3Q8Z2M",
  "state": "RESOLVED",
  "previous_state": "IN_REVIEW",
  "outcome": "CONFIRMED_FRAUD",
  "actor": "analyst:u1042",
  "sequence": 5,
  "changed_at": "2026-12-09T14:09:02.511Z"
}
```

Case states follow a simple lifecycle, each change emitting `alert.lifecycle.changed`:

```mermaid
stateDiagram-v2
    direction LR
    [*] --> New: raised
    New --> Assigned: routed
    Assigned --> InReview: opened
    InReview --> Escalated: senior review
    Escalated --> InReview: returned
    InReview --> ResolvedFraud: confirmed
    InReview --> ResolvedFalsePositive: not fraud
    ResolvedFraud --> [*]
    ResolvedFalsePositive --> [*]
```

### 5.4 Delivery guarantees, ordering and failure handling

- **Producers** use `acks=all`, idempotent producers and `min.insync.replicas=2`
  with replication factor 3, so an acknowledged event survives the loss of a broker.
- **Delivery is at-least-once, and duplicates are harmless by design.** A retry can
  publish the same event twice, but it keeps the same event `id` (§5.3). Stateless
  stages (Scoring, Decision) simply process a duplicate again and produce the same
  result. **Every consumer with a side effect de-duplicates**: the Case service has a
  unique constraint per `transaction_id`, the lakehouse and the reconciliation job
  de-duplicate on event `id`, and downstream bank systems are given the same rule as
  part of the event contract. The write-once archive keeps the stream exactly as
  published, duplicates included, because it is a record and must not be edited. This is simpler and faster than end-to-end exactly-once.
- **The Flink job keeps exactly-once *state* but at-least-once *output*.** Its
  checkpoints restore window state and Kafka offsets together, so velocity counts
  are never double-counted after a restart. Its Kafka output is deliberately **not**
  transactional: with a transactional sink, downstream consumers would only see
  events when each checkpoint commits (every 10 s), which would break the 500 ms
  latency objective. Events re-emitted after a restart are handled as duplicates
  above.
- **Ordering** is per partition, and the partition key is `account_id`. Velocity
  features need ordered events per account. Cross-account order is not needed.
- **Retries and poison messages.** A consumer retries transient failures with
  backoff a few times. After that it writes the event to the topic's `.dlq` with
  the error, and moves on, so one bad message cannot stall the partition. A DLQ
  rate above zero alerts on-call (§10.6). Events are re-driven from the DLQ after a fix.

### 5.5 Where the design deviates from event-driven, and why

| Deviation | Why it is synchronous | Guard rails |
|---|---|---|
| **Ingestion API** (source to Ingestion) | Source systems need a definite answer: "you have it" or "retry". The response is sent **only after Kafka confirms the write**, so the acknowledgement means the transaction is durable. | Idempotency key, so retries are safe; 503 with retry-after if Kafka is unavailable, never a silent drop |
| **Model inference** (Scoring to Model Server via gRPC) | Inference is a pure function with a strict latency budget (about 30 ms). Putting it behind a topic would add queueing delay and buy nothing. | Timeout 50 ms; circuit breaker; fallback to the rules-only score (§13.2) |
| **Feature lookups** (Enrichment to Redis) | A key-value read in under 1 ms. An event round trip would add latency and complexity. | Local cache for reference data; missing features mark the event `enrichment_degraded` |
| **Console queries** (console to BFF) | People browsing cases expect request and response. Live updates are still pushed from events. | BFF caching; cursor pagination |
| **Analyst commands** (BFF to Case service) | The analyst needs to know at once that "resolve" succeeded or was rejected (for example, someone else already resolved the case). | The Case service **then publishes** `alert.lifecycle.changed`, so everything downstream stays event-driven |
| **Replay requests** | A replay is a privileged, audited command, not a fact about the world. | Authorisation, a recorded reason, and `replay.job.changed` events for the audit trail |

### 5.6 Trigger for every microservice

| Service | Trigger |
|---|---|
| Transaction Ingestion | An inbound HTTPS/gRPC request from a bank source system |
| Feature and Enrichment | `transaction.received` event |
| Fraud Scoring | `transaction.enriched` event (and `model.published` to switch models) |
| Decision | `transaction.scored` event (and `decision.policy.updated` to switch policy) |
| Case and Alert | `fraud.alert.raised` event; analyst command via the BFF |
| Analyst BFF | `alert.lifecycle.changed` and `replay.job.changed` events (push); console HTTP requests |
| Archive and Replay | Every event on the archived topics (continuous sink); an authorised replay request |
| Analytics and model lifecycle | Nightly schedule; `transaction.scored` and `fraud.decision.made` events (live model monitoring); `alert.lifecycle.changed` events with a resolved outcome (labels) |

---

## 6. End-to-end transaction flow

The target p99 latency of each step in a transaction's journey:

| Step | Budget (p99) |
|---|---|
| Gateway + validation + durable Kafka write + `202` | 50 ms |
| Kafka hop to Enrichment, feature lookups and window update | 60 ms |
| Kafka hop to Scoring, model inference | 60 ms |
| Kafka hop to Decision, policy evaluation, publish | 30 ms |
| **Ingestion to decision (design target)** | **about 200 ms** (SLO 500 ms, leaving headroom) |
| Case creation and push to the console | about 300 ms (SLO 2 s) |

For a low-risk transaction (most traffic) the flow stops at
`fraud.decision.made` with `CLEAR`, which is archived and available to analytics.

The diagram that follows shows the full journey of one high-risk card-not-present
transaction, from the payment switch to the analyst.

<!-- landscape -->
```mermaid
%%{init: {"sequence": {"mirrorActors": false, "width": 115, "actorMargin": 45, "messageMargin": 19, "noteMargin": 6, "boxMargin": 4, "diagramMarginY": 5, "bottomMarginAdj": 15}}}%%
sequenceDiagram
    autonumber
    participant SRC as Payment switch
    participant ING as Ingestion via gateway
    participant K as Kafka
    participant FE as Enrichment
    participant SC as Scoring
    participant DS as Decision
    participant CA as Case and Alert
    participant BFF as Analyst BFF
    participant UI as Analyst console

    SRC->>ING: POST transaction
    ING->>K: transaction.received
    K-->>ING: durable on replicas
    ING-->>SRC: 202 Accepted
    K->>FE: transaction.received
    Note over FE: read and update features in Redis
    FE->>K: transaction.enriched
    K->>SC: transaction.enriched
    Note over SC: gRPC to Model Server, score 0.962
    SC->>K: transaction.scored
    K->>DS: transaction.scored
    Note over DS: 0.90 or above gives ALERT
    DS->>K: fraud.decision.made
    DS->>K: fraud.alert.raised
    K->>CA: fraud.alert.raised
    Note over CA: create case, route to queue
    CA->>K: alert.lifecycle.changed
    K->>BFF: alert.lifecycle.changed
    BFF->>UI: WebSocket push
```

---

## 7. Capture and replay for compliance

**Capture.** Every business event is kept in two places:

1. **Kafka**, with 7 days on broker disks plus tiered storage for 90 days. This gives
   fast, offset-addressable replay of recent history.
2. **The compliance archive**: a continuous Kafka Connect sink writes every event,
   exactly as published, to object storage as compressed files partitioned by topic,
   date and hour. The bucket uses **write-once object lock in compliance mode** for
   the retention period, so nobody can alter or delete records, including
   administrators. It is replicated to a second region.

A second sink writes the same events to the **lakehouse**: Apache Iceberg tables
in a separate bucket, used for reporting, audit queries and model training. The
two are kept apart on purpose. Iceberg has to rewrite and delete files to compact
tables and expire old snapshots, which a write-once bucket forbids. The archive
is the untouchable record, and the lakehouse is a convenient copy that can always
be rebuilt from it.

Because each `fraud.decision.made` records the `model_version`, the `policy_version`
and (through `transaction.enriched`) the exact features used, any decision can be
**explained and reproduced** later.

**Completeness check.** An hourly reconciliation job compares, per source system
and hour, the distinct `transaction_id`s in `transaction.received`, in
`fraud.decision.made` and in the archive, and, where a source system provides them,
that system's own totals of transactions sent. Any gap pages on-call. This turns "nothing was lost"
from an assumption into a measured fact (SLO-5).

**Replay** serves three purposes: an auditor asks "show what the system decided on
these days and why"; a new model is back-tested against real traffic; or lost
downstream state is rebuilt after an incident.

```mermaid
%%{init: {"sequence": {"mirrorActors": false, "width": 135, "messageMargin": 18, "noteMargin": 6, "boxMargin": 4, "diagramMarginY": 5}}}%%
sequenceDiagram
    participant CO as Compliance officer
    participant BFF as Analyst BFF
    participant RP as Archive and Replay
    participant ARC as Write-once archive
    participant K as Kafka replay topics
    participant P as Isolated replay pipeline

    CO->>BFF: request replay, with reason
    BFF->>RP: authorised replay command
    RP->>K: replay.job.changed STARTED
    RP->>ARC: read archived events
    RP->>K: publish to replay topics, replay flag true
    K->>P: replay pipeline in replay mode
    Note over P: reproduce or back-test
    P->>K: replayed decisions
    RP->>RP: compare with originals
    RP->>K: replay.job.changed COMPLETED, diff report
    K->>BFF: replay.job.changed
    BFF-->>CO: report ready
```

There are two replay modes, because they start from different events:

- **Reproduce** (audit, "why did the system decide this?"): the archived
  `transaction.enriched` events, which hold the exact features used, go through
  Scoring and Decision with the original model and policy versions loaded from the
  registry. The result must match the archived decisions exactly.
- **Back-test or rebuild** (a new model or feature set, or lost downstream state):
  the archived `transaction.received` events go through the whole pipeline. The
  replay starts early enough (for example 30 days before the range) for the
  windowed features to warm up. Only decisions inside the requested range are kept.

Replays run on **separate `replay.*` topics and separate consumer deployments with
their own quotas**. They never compete with live traffic, never raise live alerts
and never trigger customer actions (§16).

---

## 8. Frontend architecture: the analyst console

### 8.1 Shape

- **A single-page app** (React and TypeScript) served as static files from a CDN.
  It talks only to its own **Backend-for-Frontend**.
- **The BFF** is built for this one UI. It aggregates the case, transaction, score
  and reason codes, and recent account history into **one response per screen**,
  so the browser makes one call, not five. It enforces role-based access, and it
  **masks PII on the server** so unmasked data never reaches a browser without a
  permission. It also holds the WebSocket connections.

### 8.2 Fetching data while staying responsive

```mermaid
%%{init: {"sequence": {"mirrorActors": false, "width": 145, "messageMargin": 11, "noteMargin": 4, "boxMargin": 5, "diagramMarginY": 5}}}%%
sequenceDiagram
    participant UI as Analyst console
    participant CDN as CDN
    participant BFF as Analyst BFF
    participant C as BFF cache
    participant CA as Case and Alert
    participant K as Kafka

    UI->>CDN: load app shell
    UI->>BFF: GET open alerts, first page, cursor based
    BFF->>C: read queue view
    alt cache hit
        C-->>BFF: queue page
    else cache miss
        BFF->>CA: query open cases
        CA-->>BFF: cases
        BFF->>C: store with a short TTL
    end
    BFF-->>UI: page plus last sequence number
    UI->>BFF: WebSocket from last sequence
    K->>BFF: alert.lifecycle.changed
    BFF->>UI: push delta, batched every 250 ms
    Note over UI,BFF: On reconnect the client resends its last sequence number and the BFF sends only what it missed
    UI->>BFF: GET case detail, on demand
    BFF-->>UI: aggregated detail view
```

### 8.3 Performance techniques

| Technique | Effect |
|---|---|
| **Push, not poll**: WebSocket, with server-sent events as a fallback | Alerts appear within seconds with no polling load. A few hundred analysts need only a few hundred connections. |
| **Snapshot then deltas** with a sequence number | The first paint is fast. After a dropped connection the client resumes without reloading, and no alert is missed. |
| **Batched pushes** (250 ms) and back-pressure | An alert storm cannot flood the browser. Updates arrive in small frames. |
| **List virtualisation** | Queues of thousands of alerts render only the visible rows. |
| **Cursor pagination** and server-side filtering | Response size and latency stay constant as queues grow. |
| **Client query cache** (for example TanStack Query) with stale-while-revalidate | Moving between screens is instant. Cached data is refreshed in the background. |
| **Desktop notifications and a sound** for new HIGH-severity alerts (browser Notifications API) | Analysts are alerted even when the console is in a background tab. |
| **Optimistic updates** for assign and resolve | The UI reacts at once. A rejected command (for example, a case already taken) rolls back with a message. |
| **Code splitting and lazy-loaded detail panels**; assets on the CDN with long cache lifetimes | A small initial bundle and fast start-up. |
| **Aggregation in the BFF** | One round trip per screen, which matters on slow corporate networks. |

---

## 9. How the service mesh, BFF, caching and event-driven patterns contribute

| Pattern | Scalability | Resilience | Security | Observability |
|---|---|---|---|---|
| **Event-driven (Kafka)** | Consumers scale out per partition. Producers and consumers scale independently. Bursts are absorbed by the log. | Temporal decoupling: a failed service catches up from its offset. Durable log, replay, DLQs. | One governed integration point, with schema validation and topic ACLs per service. | Consumer lag is a precise health signal. Trace context travels in event headers. |
| **Service mesh** (Istio, or Linkerd) | Load balancing per request, including gRPC to the Model Server. Traffic splitting for canary models. | Timeouts, retries with budgets, circuit breaking and outlier ejection, with no code in each service. | **Mutual TLS between all services** by default, plus identity-based authorisation policies. This supports PCI DSS and zero-trust requirements. | Uniform request metrics (rate, errors, duration) and spans for every call, with no instrumentation effort. |
| **BFF** | The UI's load is isolated from core services. Caching and aggregation cut backend calls. | Degrades gracefully: it serves cached views if the Case service is slow. | Role-based access, PII masking and token handling in one place. The browser never calls internal services. | One place to measure the user's real experience (SLO-6). |
| **Caching** | Redis feature store and BFF cache take read load off source systems. A CDN serves the frontend. | Local reference-data caches keep scoring running if a reference service blips. | Cached data is tokenised and expires by TTL. No raw PII in caches. | Cache hit ratio and staleness are tracked as metrics. |

---

## 10. Observability

### 10.1 Approach

Observability is a platform feature, not a per-team effort. Every service uses
the **OpenTelemetry (OTel) SDK** with the same semantic conventions, and all
telemetry flows through **OTel Collectors** into one backend set, viewed in
**Grafana**. Teams get dashboards, tracing and log correlation by default. That
keeps the system maintainable as services and teams are added.

```mermaid
flowchart TB
    subgraph PODS["On each Kubernetes node"]
        SVC["Service<br/>OTel SDK"]
        SIDE["Mesh proxy<br/>ztunnel or Envoy"]
        AG["OTel Collector agent<br/>DaemonSet"]
        SVC -->|"traces, metrics, JSON logs"| AG
        SIDE -->|"request metrics, spans"| AG
    end
    INFRA["Kafka, Flink, Redis,<br/>PostgreSQL exporters"] --> GWC
    AG --> GWC["OTel Collector gateway<br/>tail sampling, PII scrubbing"]
    GWC -->|"metrics"| PROM[("Prometheus-compatible<br/>store")]
    GWC -->|"logs"| LOKI[("Loki")]
    GWC -->|"traces"| TEMPO[("Tempo")]
    PROM --> GRAF["Grafana<br/>dashboards and SLOs"]
    LOKI --> GRAF
    TEMPO --> GRAF
    PROM --> AM["Alertmanager"]
    AM --> PD["On-call paging and chat"]
```

### 10.2 How logs, metrics and traces are collected

- **Metrics.** Services expose OTel metrics (RED: rate, errors, duration, plus
  business counters) over OTLP to the node's Collector agent. Infrastructure
  metrics come from exporters (Kafka and consumer-lag exporter, Flink metrics
  reporter, Redis and PostgreSQL exporters) and from the kubelet. The Collector
  gateway sends everything to a Prometheus-compatible long-term store. 13 months
  of retention supports year-on-year capacity planning.
- **Logs.** Services write **structured JSON to stdout**. The Collector agent tails
  container logs, adds Kubernetes metadata (namespace, pod, version) and ships them
  to Loki. The gateway **scrubs PII patterns** as a second line of defence (services
  log only tokens in the first place). Operational logs are kept 30 days hot and
  1 year cold. The *compliance* record is the event archive (§7), not the logs.
- **Traces.** The OTel SDK creates spans for HTTP and gRPC calls, Kafka produce and
  consume, and Redis and database calls. The Collector gateway applies **tail-based
  sampling** (agents route spans to the gateway by trace ID, so each trace is
  judged as a whole): it keeps 100% of traces with an error, any trace over 500 ms, and every
  trace whose decision was REVIEW or ALERT, and 5% of the rest. At 1,000 TPS and about
  10 spans per transaction, this keeps trace storage affordable while the
  interesting cases are always complete.

### 10.3 How logs, metrics and spans are correlated

```mermaid
flowchart TB
    TP["W3C traceparent<br/>in HTTP and Kafka headers"] --> SP["Spans<br/>trace_id, span_id"]
    TP --> LG["Log lines<br/>trace_id, span_id"]
    TX["Business key<br/>transaction_id"] --> SP
    TX --> LG
    TX --> EV["Events and archive<br/>correlationid"]
    SP <-->|"exemplars"| MT["Metrics"]
    SP <-->|"same trace_id"| LG
```

1. **Trace context crosses async hops.** The producer writes the W3C `traceparent`
   into Kafka record headers (and the event envelope). Each consumer continues the
   trace, as a child span or, when it processes a batch, a span link to each
   message, following the OTel messaging conventions, so one trace shows a transaction
   from the gateway to the analyst console across every service on its path.
2. **Logs carry `trace_id` and `span_id`**, injected automatically by the OTel log
   bridge. In Grafana, a span links to its logs and a log line to its trace.
3. **Metrics link to traces through exemplars.** A latency histogram bucket stores
   sample `trace_id`s, so a spike on the decision-latency panel opens a real slow
   trace in one click.
4. **`transaction_id` is the business correlation ID.** It is a span attribute, a
   log field and the event `correlationid`. An engineer, an analyst or an auditor can
   start from a transaction and see its events, logs and trace together. (It is
   deliberately **not** a metric label: one label value per transaction would
   overwhelm the metrics store.)
5. **Shared resource attributes** (`service.name`, `service.version`,
   `deployment.environment`, `k8s.pod.name`) are attached to all three signals.
   Any view can then be filtered the same way, for example "only the canary version".

### 10.4 Key metrics

The **three key metrics** that most directly show whether the platform meets its
legal and business purpose:

| # | Key metric | Instrument | Why it matters |
|---|---|---|---|
| **1** | **End-to-end decision latency**: `decided_at` minus `ingested_at` | Histogram `fraud_decision_latency_seconds` (labels: `decision`, `scoring_mode`), recorded by the Decision service | Real-time detection is the legal requirement. This is the direct measure of it (SLO-3). |
| **2** | **Consumer lag in seconds**, per consumer group and topic | Gauge `kafka_consumergroup_lag_seconds` from the lag exporter | The leading indicator: lag grows before latency SLOs break. It is also the **autoscaling signal** (§12.1). |
| **3** | **Pipeline throughput and conservation**: transactions in, decisions out, failures | Counters `transactions_received_total`, `decisions_total{decision}`, `ingest_requests_total{code}`, `dlq_events_total{topic}` | Shows load against capacity (1,000 TPS), error rate, and **silent loss**: received minus decided must return to zero. |

Supporting metrics:

| Area | Metrics |
|---|---|
| Alerting to analysts | `alert_delivery_latency_seconds` (decision to WebSocket push), open WebSocket connections, alert queue depth by severity |
| Model health | Score distribution drift (population stability index, against the training baseline), share of traffic per band, `scoring_mode="RULES_FALLBACK"` rate, analyst-confirmed precision |
| Dependencies | Model Server inference latency, Redis latency and hit ratio, Kafka under-replicated partitions, Flink checkpoint duration and failures |
| Saturation and cost | Pod CPU and memory against requests, HPA replica counts, broker disk, cost per million transactions |
| Compliance | Archive lag (event time to archived), hourly reconciliation gap count |

### 10.5 Service level objectives

Each SLO is measured over a rolling 28-day window, unless noted.

| SLO | Objective | SLI (how it is measured) |
|---|---|---|
| **SLO-1** Ingestion latency | 99.9% of transaction submissions to the Ingestion API return a response in **under 100 ms**, measured at the API gateway | Gateway request-duration histogram, route `POST /transactions` |
| **SLO-2** Ingestion availability | 99.95% of well-formed transaction submissions receive a **non-5xx** response | `ingest_requests_total` by status code (4xx caused by the client excluded) |
| **SLO-3** Decision latency | **99% of accepted transactions** have a `fraud.decision.made` published **within 500 ms** of ingestion, and **99.9% within 2 s** | `fraud_decision_latency_seconds` (key metric 1) |
| **SLO-4** Alert delivery | 99% of HIGH-severity alerts are **pushed to connected analyst consoles within 2 s** of the decision | `alert_delivery_latency_seconds`, recorded by the BFF on push |
| **SLO-5** Completeness | **100% of accepted transactions** have a decision and an archive record within **15 minutes**, checked by hourly reconciliation. Any non-zero gap is a breach. | Reconciliation job output `reconciliation_missing_total` |
| **SLO-6** Analyst console API | 99% of `GET` calls to the Analyst BFF complete in **under 300 ms** | BFF server-duration histogram, GET routes |
| **SLO-7** Freshness under load | Consumer lag stays **under 5 s** for 99.5% of minutes, for each real-time consumer group | `kafka_consumergroup_lag_seconds` (key metric 2) |

SLO-5 has no error budget on purpose: losing a transaction is a compliance breach,
not a reliability trade-off.

### 10.6 Alerting

Alerts are based on **SLO burn rate**, so they page on user impact rather than on
noisy causes. A few cause-based alerts are added where waiting for impact would
cost too much.

| Alert | Condition | Severity |
|---|---|---|
| Decision latency fast burn | SLO-3 error budget burning at 14x over 1 h and over 5 min | Page |
| Decision latency slow burn | 6x over 6 h and over 30 min | Ticket |
| Ingestion availability burn | SLO-2 burn of 14x over 1 h | Page |
| Lag growing | Lag over 30 s for 5 min on any real-time consumer group | Page |
| Possible data loss | `reconciliation_missing_total > 0`, or under-replicated partitions for over 5 min | Page |
| Poison messages | `dlq_events_total` increases | Ticket (page if over 10 per minute) |
| Degraded scoring | Rules-fallback mode used for over 1% of traffic for 5 min | Page |
| Model drift | Population stability index over 0.25 against the baseline for 1 h | Ticket to the data science on-call |
| Observability itself | Always-firing "watchdog" alert stops arriving | Page (dead man's switch) |

Every alert links to a runbook and a pre-filtered Grafana dashboard.

### 10.7 Keeping telemetry extensible as the system grows

- **A shared instrumentation library** per language wraps the OTel SDK with the
  platform's conventions: envelope propagation, standard RED metrics, log format.
  A new service is observable on its first deploy.
- **Semantic conventions** for attribute names (`transaction_id`, `decision`,
  `model_version`) are documented once and checked in code review.
- **Dashboards and alerts as code** (Grafana and Prometheus rules in Git, deployed
  by GitOps), with a standard dashboard template per service.
- **Vendor-neutral pipeline.** Because everything goes through OTel Collectors, the
  backends can change (for example to a managed vendor) without touching any service.

---

## 11. Technology stack

The choices favour **managed services where they exist**, because the bank's goal
is detection capability, not running infrastructure. Open standards (Kafka
protocol, OTel, Kubernetes, Iceberg) limit lock-in.

| Layer | Choice | Justification | Alternatives considered |
|---|---|---|---|
| Compute | **Kubernetes** (managed, for example EKS) with a node autoscaler (Karpenter) | The bank is already cloud native on containers. It gives per-service autoscaling, the service mesh and GitOps deployment. | Serverless functions: cold starts and per-invocation cost at a steady 1,000 TPS, and hard to keep Kafka partition affinity |
| Event backbone | **Apache Kafka** (managed, for example Amazon MSK) + **Schema Registry** | A durable, ordered, partitioned log with replay by offset, which directly serves R2. Tiered storage keeps long retention cheap. 3,000 TPS is a small load for it. | RabbitMQ: no durable replayable log. Kinesis: workable, but per-shard throughput limits and tied to one cloud. Pulsar: capable, but smaller ecosystem and skills pool. |
| Stream processing | **Apache Flink** (managed) for Enrichment | Stateful windowed aggregation with exactly-once state checkpoints, event-time handling and late-event support. That is exactly what velocity features need. Its output to Kafka is at-least-once to keep latency low (§5.4). | Kafka Streams: fine for simpler cases, but state rebuilds and scaling are harder at this state size |
| Online feature store | **Redis** (managed, cluster mode, Multi-AZ) | Sub-millisecond reads on the hot path. Feature data is derived, so it can be rebuilt (§13). | DynamoDB: single-digit millisecond reads, against sub-millisecond for Redis |
| Model serving | **KServe with NVIDIA Triton** (ONNX or XGBoost backends) on the same cluster | Independent scaling from Scoring, multiple model versions loaded together for shadow and canary, gRPC, and CPU inference fast enough for tree models | In-process model in Scoring: faster by a hop, but couples model rollouts to service deployments. Managed endpoints (SageMaker): viable, but extra network hop and cost. |
| Microservices | **Java (current LTS) or Kotlin with Spring Boot or Quarkus** for event services; **TypeScript (Node.js)** for the BFF | A mature Kafka client ecosystem and the bank's existing skills. TypeScript lets the UI team own UI and BFF together. | Go: a good fit for Ingestion if the team prefers it. The architecture does not depend on the language. |
| Case store | **PostgreSQL** (managed and Multi-AZ, for example Amazon RDS for PostgreSQL or Aurora) | ACID transactions for case state and the audit trail; relational queries for queue views | A document database: weaker transactional guarantees for case workflows |
| Archive | **Object storage with Object Lock in compliance mode** (for example S3), written by **Kafka Connect** | Cheap, highly durable, regulator-friendly write-once storage of the raw events | A data warehouse only: costly for 7 years of raw events, and not write-once |
| Lakehouse | **Apache Iceberg** tables on object storage, in a separate bucket, written by a second Kafka Connect sink | SQL, schema evolution and time travel for reports, audits and training; compaction keeps queries fast | Querying the archive directly: possible, but slow and unable to compact |
| Analytics and ML | **Trino / Athena** for ad-hoc and audit queries; **Spark** on ephemeral or spot clusters for training and back-tests; **MLflow** model registry | Serverless or ephemeral compute that scales with the job and costs nothing when idle | A permanent analytics cluster: pays peak cost all the time |
| Service mesh | **Istio** (ambient mode where available) | Mutual TLS, retries and circuit breakers, traffic splitting and telemetry with no code changes. Ambient mode avoids per-pod sidecar cost. | Linkerd: simpler and lighter; a reasonable choice if traffic-splitting needs stay basic |
| Edge | **API gateway** with mTLS for source systems, OAuth2 client credentials, rate limits and request size limits | One controlled, monitored entry point | — |
| Frontend | **React + TypeScript** SPA on a **CDN**; WebSockets through the BFF | A widely known stack; static hosting scales without effort | — |
| Observability | **OpenTelemetry**, **Prometheus**-compatible store, **Loki**, **Tempo**, **Grafana**, **Alertmanager** with paging | Open standards, correlated signals in one UI, managed versions available | Commercial APM: excellent, but cost grows with 1,000 TPS of traces and it raises data-residency questions |
| Delivery and security | Terraform, Argo CD (GitOps), HashiCorp Vault or a cloud KMS, OPA/Gatekeeper policies | Reproducible, auditable changes, which regulators expect | — |

How the technologies stack up, from the analyst's browser down to the platform:

```mermaid
%%{init: {"flowchart": {"wrappingWidth": 480}}}%%
flowchart TB
    L1["Presentation: React SPA on a CDN"]
    L2["Edge and API: API gateway, TypeScript BFF"]
    L3["Services: Java or Kotlin, Flink, KServe + Triton"]
    L4["Messaging: Kafka, Schema Registry, Kafka Connect"]
    L5["Data: Redis, PostgreSQL, write-once archive, Iceberg"]
    L6["Platform under every layer: Kubernetes, Istio, KEDA, Karpenter,<br/>OpenTelemetry stack, Terraform, Argo CD"]
    L1 --> L2 --> L3 --> L4 --> L5
    L5 -.- L6
```

---

## 12. Scalability

### 12.1 Individual microservices

```mermaid
flowchart TB
    K[("Kafka topic<br/>24 partitions")] -->|"lag per consumer group"| KEDA["KEDA autoscaler"]
    KEDA -->|"scale replicas"| DEP["Consumer deployment<br/>min 2, max 24 replicas"]
    DEP -->|"more pods need more nodes"| KARP["Karpenter<br/>node autoscaler"]
    KARP -->|"add or remove nodes"| NODES["Worker nodes<br/>on-demand base + spot burst"]
    HPA["HPA on CPU and requests"] -->|"scale replicas"| STATELESS["Ingestion, Model Server, BFF"]
    STATELESS --> KARP
```

- **Stateless services** (Ingestion, Scoring, Decision, BFF, Model Server) scale
  horizontally. Kafka consumers scale with **KEDA on consumer lag**: the number of
  pods follows the backlog, not just CPU. Request-driven services (Ingestion, Model
  Server, BFF) scale with the **Horizontal Pod Autoscaler** on CPU and requests per pod.
- **Elastic cost (R4).** Each service runs a **minimum of 2 replicas across
  availability zones** off peak and scales up to the partition count at peak. The
  node autoscaler adds nodes only when pods need them, and removes them when load
  falls. Baseline capacity runs on on-demand nodes; burst capacity can use spot
  nodes, because consumers are safe to interrupt (offsets are committed and work
  is idempotent).
- **What is not elastic.** The stateful stores (Kafka brokers, Redis, PostgreSQL)
  are sized for the design peak, because resizing them under load is slow and
  risky. At this volume they are a small, fixed share of the cost. The savings
  come from compute, which is where most of the cost is.
- **The partition count caps consumer parallelism**, and partitions are awkward to
  add later (adding them changes key-to-partition mapping). Real-time topics
  therefore start at **24 partitions**. That is enough for 24 consumers each
  handling about 125 TPS at the 3,000 TPS design target, well within a single
  consumer's capacity.
- **Flink (Enrichment)** scales by parallelism, matched to partitions, using the
  Flink autoscaler. It rescales from a savepoint, so state is kept.
- **Case and Alert** volume is small (about 0.1 to 1% of traffic). It scales on
  lag and is backed by PostgreSQL with read replicas for queue views.

### 12.2 Analytic workloads

**The real-time analysis workload** (feature computation and model inference) is
the heaviest compute on the live path, and it scales on its own signals:

- **Inference.** The Model Server scales horizontally with the HPA on in-flight
  requests per pod. Triton's dynamic batching groups concurrent requests into one
  model call, raising throughput per pod at a cost of a few milliseconds. Tree
  models run well on CPU, so no GPU capacity is held idle. A heavier future model
  could move to a GPU node pool without changing the Scoring service.
- **Feature computation.** Flink parallelism follows partition lag (§12.1). State
  stays in local RocksDB per task, so adding tasks adds both CPU and state capacity.

**Offline analytics** are **separated from the real-time path** (a CQRS-style split). Reports,
audits, back-tests and training read the **lakehouse**, never the real-time
services or the Case database. Live model monitoring reads Kafka through its own
consumer group, so it never slows the live consumers.

- **Ad-hoc and audit queries** run on Trino or Athena, which scales per query and
  costs nothing when idle.
- **Training and back-tests** run on **ephemeral Spark clusters** (spot instances
  where possible), created for the job and destroyed after.
- **Iceberg** partitioning by date and event type means queries read only the data
  they need. Compaction jobs keep file counts healthy as data grows.
- **Large replays** run on separate replay topics and deployments (§7), scaled
  independently and throttled by quotas.

### 12.3 Event messaging

- **Throughput.** 3,000 TPS at 2 KB is about 6 MB/s per topic, about 30 MB/s across
  the main topics before replication. A 3-broker cluster (one per AZ) handles this
  comfortably. More brokers can be added, and partitions rebalanced (Cruise Control),
  without downtime.
- **Retention without disk growth.** Tiered storage moves older segments to object
  storage, so long retention does not mean larger brokers.
- **Brokers are sized for peak, not autoscaled.** Adding brokers is a planned
  operation (§15). At 3,000 TPS three modest brokers are enough, so this fixed cost
  is small.
- **Client quotas** stop one producer or a replay from starving live traffic.
- **Topics are separated by purpose.** Live, replay and DLQ topics are distinct, so
  each can be sized and throttled on its own.
- **Beyond one cluster.** If volumes grew by an order of magnitude, topics can be
  split across clusters by domain, or the managed serverless tier used, without
  changing service contracts.

---

## 13. Resilience: failure modes, single points of failure and data loss

### 13.1 Single points of failure and mitigations

Within a region there is **no component with only one instance**. Every
service runs at least 2 replicas in different availability zones, and every data
store is replicated across zones (Kafka across all 3, the databases to a standby
in a second zone). What remains are **logical single points of
failure**, which are listed with their mitigations:

| Component | Failure mode | Mitigation | Data loss? How it is restored |
|---|---|---|---|
| **Kafka cluster** (the backbone everything depends on) | Broker or AZ loss; cluster-wide misconfiguration | 3 AZs, replication factor 3, `min.insync.replicas=2`, `acks=all`; managed service patching; mirrored to the DR region (MirrorMaker 2 or cluster linking) | None for acknowledged events when a broker or AZ fails. On region loss, events acknowledged but not yet mirrored (seconds of lag) are still on the primary's brokers and are recovered when it returns. If it does not return, reconciliation against source-system totals identifies the gap and the sources re-send it, which is safe because IDs are derived from idempotency keys. |
| **API gateway** (the only way in for sources) | Gateway instance or AZ failure; misconfiguration | Managed, multi-AZ gateway; configuration changes through GitOps with staged rollout; a DR-region gateway behind health-checked DNS failover | None: a source that gets no `202` keeps the transaction and retries. |
| **Ingestion** | Pod crash; Kafka unavailable; idempotency cache lost | Stateless, multiple replicas behind the gateway. If Kafka cannot confirm a write it returns **503**, never `202`, so the source keeps the transaction and retries. | None by design: a transaction is acknowledged only once durable. Because the `transaction_id` is derived from the idempotency key, a retry after the cache is lost still gets the same ID and is de-duplicated downstream. |
| **Feature and Enrichment (Flink)** | Job or TaskManager failure | Checkpoints to object storage every 10 s; automatic restart; job HA | None: it restarts from the last checkpoint and re-reads Kafka from the checkpointed offsets. Events it re-emits are duplicates with the same `id` and are ignored downstream. Window state can be rebuilt fully by replaying the log. |
| **Redis feature store** | Primary node failure | Multi-AZ replicas with automatic failover | Features are **derived data**. Lost entries are rewritten from Flink's own state, or rebuilt by replaying the log. While they are missing, events are marked `enrichment_degraded` and scored on what is available. |
| **Model Server** | Pods down; bad model version | Multiple replicas; canary and shadow rollouts with automatic rollback on error or drift; circuit breaker | No data loss. Scoring falls back to a **deterministic rules score** (§13.2) and marks `scoring_mode=RULES_FALLBACK`. Affected transactions can be re-scored by replay once the model is back. |
| **Decision and Scoring services** | Pod crash mid-batch | Offsets are committed only **after** output is published | None: uncommitted events are re-delivered, and duplicates are ignored by idempotency. |
| **Case database (PostgreSQL)** | Primary failure; corruption | Multi-AZ with automatic failover; point-in-time recovery; cross-region replica | Cases are a **projection of events**. Anything lost after the last backup is rebuilt by replaying `fraud.alert.raised` and the analyst actions recorded in `alert.lifecycle.changed`. |
| **Bank identity provider** (analyst sign-in) | Analysts cannot sign in | The bank's SSO is itself highly available; sessions already open stay valid for their token lifetime; a documented break-glass account for the fraud operations lead | None: alerts keep flowing and queue in the Case service until analysts are back. |
| **BFF / WebSockets** | Pod restart drops connections | Multiple replicas; clients reconnect automatically and resume from their last sequence number | None: the console resynchronises missed updates. |
| **Schema Registry** | Unavailable | Replicated; clients cache schemas | New schema versions cannot be registered for a while; running traffic is unaffected. |
| **Archive and lakehouse sinks (Kafka Connect)** | Connector failure | Distributed workers; restarts from committed offsets; alert on archive lag | None while Kafka retention (7 days hot, 90 days tiered) is longer than the outage. The reconciliation job proves completeness. The lakehouse can be rebuilt from the archive. |
| **The region itself** | Regional outage | **Warm standby** in a second region: Kafka mirrored, archive replicated, database replica, Kubernetes manifests deployed by GitOps at small scale | RPO under 1 minute, RTO under 30 minutes (targets). Sources fail over to the DR gateway. Events not yet mirrored are recovered as described for the Kafka cluster above. |
| **Observability stack** | Monitoring goes blind | Managed services; always-firing watchdog alert (dead man's switch) | Telemetry gaps only; no business data is held there. |

### 13.2 Degraded modes: fail safe, not fail silent

The platform prefers **reduced-quality detection to no detection**, and always
labels the reduced mode:

| Situation | Behaviour | Marker |
|---|---|---|
| Model Server unavailable | Deterministic rules (velocity, amount outliers, high-risk merchants) produce a conservative score | `scoring_mode=RULES_FALLBACK` |
| Some features missing | Score with the available features; the policy applies stricter thresholds | `enrichment_degraded=true` |
| Pipeline lag above SLO | Autoscale; if at maximum, alert humans. Events are queued in Kafka, never dropped. | Lag alerts |

Every degraded decision is recorded, so it can be **re-scored by replay** when the
system is healthy, and any fraud missed in degraded mode is then raised late but not lost.

### 13.3 Deployment topology for resilience

```mermaid
flowchart TB
    subgraph PRIMARY["Primary region"]
        subgraph AZ1["Availability zone 1"]
            B1["Kafka broker"]
            P1["Service pods"]
            D1[("DB primary")]
            R1[("Redis primary")]
        end
        subgraph AZ2["Availability zone 2"]
            B2["Kafka broker"]
            P2["Service pods"]
            D2[("DB standby")]
        end
        subgraph AZ3["Availability zone 3"]
            B3["Kafka broker"]
            P3["Service pods"]
            R3[("Redis replica")]
        end
        OBJ1[("Object storage archive<br/>write-once")]
    end
    subgraph DR["DR region: warm standby"]
        KDR["Kafka cluster<br/>mirrored topics"]
        PDR["Service pods<br/>minimal replicas"]
        DDR[("DB cross-region replica")]
        OBJ2[("Archive replica")]
    end
    B1 -.-|"replication"| B2
    B2 -.-|"replication"| B3
    D1 -->|"synchronous standby"| D2
    R1 -->|"replication"| R3
    B3 -->|"MirrorMaker 2"| KDR
    D1 -->|"async replication"| DDR
    OBJ1 -->|"cross-region replication"| OBJ2
```

### 13.4 Restoring lost data: procedure

1. **Detect.** The reconciliation job or a lag or under-replication alert flags a gap,
   with the source system and time range affected.
2. **Find the source of truth.** Within Kafka retention, use the topic. Beyond it,
   use the write-once archive. For anything never received, the source system
   re-sends (idempotency makes this safe).
3. **Replay** the affected range through the replay pipeline (§7): in reproduce
   mode to restore the original decisions, or in back-test mode with the current
   model if re-scoring is the goal.
4. **Rebuild projections** (Case database, Redis features, lakehouse tables) from
   the replayed events.
5. **Verify** with reconciliation, and record the incident and replay in the audit
   trail through `replay.job.changed` events.

---

## 14. Security and compliance

```mermaid
flowchart TB
    SRC["Source systems, tokenise card numbers<br/>zone: bank network"]
    AN["Analysts' browsers<br/>zone: bank network"]
    IDP["Bank SSO, OIDC<br/>zone: bank network"]
    GW["API gateway, mTLS + OAuth2<br/>zone: edge"]
    CDN["CDN + web firewall<br/>zone: edge"]
    SVC["Microservices, mesh mTLS, per-service identity<br/>zone: platform"]
    BFF["Analyst BFF, RBAC, PII masking<br/>zone: platform"]
    K[("Kafka, ACL per service<br/>zone: data, KMS encrypted")]
    D[("Redis, PostgreSQL<br/>zone: data, KMS encrypted")]
    A[("Write-once archive, per-customer keys<br/>zone: data, KMS encrypted")]
    SRC -->|"tokens only"| GW
    AN -->|"sign in"| IDP
    AN -->|"static app"| CDN
    AN -->|"API calls with token"| BFF
    GW --> SVC
    BFF --> SVC
    SVC --> K
    SVC --> D
    K --> A
```

- **PCI DSS scope reduction.** Card numbers are tokenised before they reach the
  platform. Only tokens flow through events, logs and caches.
- **Encryption** in transit (mutual TLS everywhere, TLS at the edge) and at rest
  (KMS-managed keys for Kafka, databases, object storage and Redis).
- **Least privilege.** Kafka ACLs per service identity (each service may only
  produce and consume its own topics); workload identities instead of static
  credentials; secrets in Vault or the KMS.
- **Analyst access.** Bank SSO (OIDC), role-based access in the BFF, PII masked by
  default, and every view of an unmasked record written to the audit log.
- **Model risk management.** Every decision records the model and policy versions.
  Models are promoted only through the registry after validation, shadow running
  and sign-off, with reason codes for explainability. This is evidence that
  regulators' model-governance expectations require.
- **Retention against erasure.** Write-once storage conflicts with the right to
  erasure under data-protection law. Personal attributes in the archive are
  encrypted with per-customer keys (crypto-shredding), so deleting a key makes the
  personal data unreadable once the legal retention period allows. Data
  protection and legal teams must agree this approach.
- **Operational resilience regulations** (for example the EU's DORA) expect
  tested recovery. The DR failover and replay procedures in §13 are run as
  scheduled exercises, not only documented.

---

## 15. Deploying it in reality

A realistic first deployment is on **AWS**, assumed here to be the bank's existing
cloud. Azure and Google Cloud equivalents follow.

| Logical component | AWS | Azure | Google Cloud |
|---|---|---|---|
| Kubernetes | EKS + Karpenter | AKS | GKE |
| Kafka | Amazon MSK (provisioned, tiered storage) | Confluent Cloud, or Event Hubs through its Kafka-compatible endpoint (check feature parity first) | Managed Service for Apache Kafka, or Confluent Cloud |
| Flink | Managed Service for Apache Flink | Flink on AKS, or Confluent Cloud for Apache Flink | Flink on GKE (Dataflow is an option only with a rewrite to Apache Beam) |
| Redis | ElastiCache (cluster mode) | Azure Cache for Redis | Memorystore |
| PostgreSQL | RDS for PostgreSQL (Multi-AZ) or Aurora | Azure Database for PostgreSQL | Cloud SQL / AlloyDB |
| Archive and lakehouse | S3 with Object Lock (archive); S3 + Iceberg with the Glue catalog (lakehouse) | Immutable Blob Storage (archive); ADLS + Iceberg (lakehouse) | Cloud Storage bucket lock (archive); BigLake Iceberg tables (lakehouse) |
| Observability | Amazon Managed Prometheus, Managed Grafana; Loki and Tempo self-hosted on EKS, storing to S3 | Azure Monitor managed Prometheus, Azure Managed Grafana; Loki and Tempo on AKS, storing to Blob Storage | Managed Service for Prometheus; Grafana, Loki and Tempo on GKE, storing to Cloud Storage |

**Adapting to the platform's specifics (AWS):**

- **Cross-AZ data transfer is billed.** Use rack-aware consumers (`client.rack`,
  fetch from the nearest replica) and zone-aware routing in the mesh, so most
  traffic stays inside one zone.
- **On standard MSK brokers, partitions are not moved when brokers are added.**
  Run Cruise Control, or plan broker additions together with partition moves.
- **Managed Flink scales in Kinesis Processing Units** with its own limits and
  restart behaviour. Test autoscaling and savepoint restores before go-live.
- **Compliance-mode Object Lock cannot be shortened or removed**, even by the
  account's root user, once an object is written. Agree the retention period with
  compliance before the first event is archived. This is also why the lakehouse
  lives in a separate bucket (§7).
- **ElastiCache cluster mode** spreads keys by hash slot. Feature keys use hash
  tags (`{acct_7731902}:features`) so one account's features live together.
- **Connectivity to on-premises sources** (if the payment switch is still on
  premises) uses Direct Connect or PrivateLink, never the public internet.
- **Data residency.** Choose regions inside the bank's regulatory jurisdiction for
  both primary and DR, including for observability data, which can contain
  identifiers.
- **Service quotas** (pods per node via the VPC CNI, MSK partitions per broker,
  ENIs) are raised ahead of the load tests in §16.

---

## 16. Staying operable during audits and year-end peaks

Usage rarely matches the expected profile. Compliance audits bring large
replays and heavy queries. Year-end and seasonal events (Black Friday, tax deadlines,
salary days) bring transaction spikes. Proactive measures:

1. **Separate the workloads so they cannot hurt each other.** Audit queries hit the
   lakehouse, not live systems. Replays run on separate topics and deployments with
   Kafka quotas. Analytics compute is ephemeral and separate from the real-time cluster.
2. **Scale ahead of known events.** A calendar of known peaks (financial year end,
   audit windows, retail events) drives **scheduled pre-scaling** (KEDA cron
   triggers, raised replica minimums, reserved node capacity) so the platform is
   already large when the peak arrives, instead of reacting to lag.
3. **Load test above peak, regularly.** Quarterly tests at **3x peak (3,000 TPS)**
   plus a replay running at the same time, in a production-like environment, with
   the SLOs as pass criteria. Results update the capacity model.
4. **Chaos and game days.** Regularly kill brokers, pods and a zone, and fail the
   Model Server, under load, to prove the degraded modes in §13.2 work.
5. **Prioritise live traffic.** Kubernetes priority classes and per-client Kafka
   quotas let live detection pre-empt replays and back-tests when capacity is tight.
6. **Freeze risky changes.** A change freeze for platform and model releases around
   year end, with any urgent model changes going through shadow mode first.
7. **Plan for the audit itself.** Pre-build common audit queries and materialised
   Iceberg views, give auditors a self-service read-only query workspace with its own
   compute, and run large replays in off-peak hours.
8. **Watch cost as well as health.** Dashboards of cost per million transactions,
   and budget alerts, show when peak capacity was not scaled back down.

---

## 17. Critical evaluation and trade-offs

| Decision | Benefit | Cost and risk | Why it is worthwhile |
|---|---|---|---|
| **Asynchronous detection, outside the authorisation path** | Decoupled from the bank's payment SLAs: a platform incident can never block customer payments. Simpler scaling. | A fraudulent payment may be authorised before the alert. Mitigated by downstream card blocking within seconds, and an **optional synchronous scoring API** for the highest-risk channels later, which reuses the same model and features. | The requirement is real-time detection and alerting. Taking on inline blocking risk (false positives that decline genuine customers, payments that depend on this platform) should be a separate, deliberate decision. |
| **Microservices and event-driven, rather than a modular monolith** | Independent scaling of very different workloads; fault isolation; full replay; separate ownership of model and policy | More moving parts, eventual consistency, schema governance, and a need for strong observability and platform skills | The scaling profiles (stateful streams, stateless inference, human workflow) and the replay requirement map naturally onto separate services and a log. The service count is kept to seven deliberately; it can be merged further if teams are small. |
| **Kafka as the system of record** | Replay, audit and decoupling from one mechanism | Kafka is the most critical dependency, and it is operationally complex | It is the one component whose properties (durable, ordered, replayable log) are the requirement. It is mitigated by a managed service, multi-AZ, DR mirroring and the archive as a second copy. |
| **At-least-once with idempotent consumers** (exactly-once state only in Flink) | Simple, fast and robust | Every consumer must be written idempotently, and that discipline must be reviewed | Duplicates are harmless if consumers are idempotent. Losing events is not acceptable. End-to-end exactly-once would add latency and complexity across every service. |
| **Separate Scoring and Decision services** | Model changes and policy changes are governed separately, which matches how banks manage model risk and business rules | An extra hop (about 10 ms) | Clear accountability: "the model said 0.96, policy 42 turned that into an alert" is exactly what an auditor asks. |
| **Model Server separate from Scoring** | Canary and shadow models, independent scaling | Network hop; one more component | Safe model rollout matters more than 5 ms. A bad model in production is a financial and regulatory incident. |
| **Service mesh** | Mutual TLS and resilience policies everywhere with no code | Latency (about 1 to 3 ms per hop with sidecars), resource use and operational complexity | Uniform encryption and identity are strong compliance evidence. Ambient mode reduces the overhead. |
| **Caching features in Redis** | Sub-millisecond lookups make the latency budget achievable | **Stale features could mis-score a transaction**, and Redis is another store to run | Features are updated from the same ordered stream and expire by TTL. Staleness is bounded to seconds, and degraded lookups are marked and re-scorable. |
| **Fail-safe degraded scoring** rather than stopping | Detection continues during partial outages | Rules-based scoring has more false positives, so analysts get more alerts | Some detection with a visible marker is better than none, and degraded decisions are re-scored by replay. |
| **Managed cloud services** | Less operational work; vendor's SLAs and patching | Cost premium; some lock-in; less control over upgrades | Open protocols (Kafka, OTel, Kubernetes, Iceberg) keep an exit path. Engineering time goes to detection, not to infrastructure. |
| **Separate archive and lakehouse** | The archive stays untouchable, while the lakehouse can be compacted and rebuilt | Two copies of the data to store and keep reconciled | Compliance evidence and fast analytics have opposite needs. Storage is cheap compared with either failing. |
| **Long immutable retention** | Meets the replay and compliance requirement; tamper evidence | Storage cost; conflict with the right to erasure | Tiered Kafka storage and compressed archive files (moved to archive storage classes as they age) keep the cost low. Crypto-shredding addresses erasure. |

**Main risks to manage, and the challenges in a financial services context:**

- **False positives** cost customer trust and analyst time. Thresholds are a
  policy decision, tracked by analyst-confirmed precision, and adjusted through
  audited `decision.policy.updated` events.
- **Model drift** as fraud patterns change. Drift monitoring, regular retraining
  from analyst labels, and shadow testing before promotion.
- **Schema evolution** across many teams. The Schema Registry's compatibility rules
  are enforced in CI, not left to convention.
- **Skills and operating cost.** Kafka, Flink and Kubernetes need platform
  engineering skills. Managed services and a shared platform team reduce this,
  but it is a real cost of the design.
- **Migration from the batch system.** Run the new platform **in shadow** beside the
  batch system first, with decisions compared but not acted on, then cut over channel
  by channel. Replay makes this comparison cheap: past traffic can be run through
  the new pipeline and compared with the batch system's results.

---

## 18. Reflection

- For event-driven communication i used Kafka so services publish and consume events instead of calling each other, which improves the design because if Scoring goes down Ingestion keeps accepting transactions and Scoring catches up from its offset, and nothing sits in the card authorisation path. Checking against the 500 ms decision SLO caught a real problem where a transactional Kafka sink on the Flink job would only release events after each 10 second checkpoint, so the job now keeps exactly once state but writes at least once, the trade off being every consumer with a side effect has to de-duplicate on the event "id".
- For the frontend i used an Analyst BFF (backend for frontend) so the React console makes one call per screen and gets alerts pushed over a WebSocket, which improves the design because role checks and PII masking happen on the server and the browser never calls internal services. The trade off is the BFF holds every WebSocket connection, so a restart drops them and each client has to resume from its last sequence number.
- For caching i used Redis as the feature store so Enrichment reads velocity features in under a millisecond, which improves the design because it keeps ingestion to decision around 200 ms. The trade off is missing features could mis-score a transaction, so those events are marked "enrichment_degraded" and can be re-scored by replay.
- For the service mesh i used Istio so every service call gets mTLS, timeouts and circuit breakers without code in each service, which improves the design because when the gRPC call from Scoring to the Model Server fails, Scoring falls back to the rules score and marks "RULES_FALLBACK". The trade off is about 1 to 3 ms per hop with sidecars and one more platform component to run.

---

## 19. Appendix: rubric map

| Rubric requirement | Where it is addressed |
|---|---|
| Functional decomposition: at least 3 functions as microservices | §4, §4.1 (seven services) |
| Microservice function, inputs and outputs | §4.1 service catalogue |
| Inter-service communication and coupling | §4.2 (diagram and discussion) |
| Key events: what, when and why | §5.1 event catalogue |
| Alerts for transactions fraudulent with high confidence | §4.1 Decision bands (ALERT at 0.90 and above), §8 |
| Publishers and consumers | §5.1, §5.2 event flow diagram |
| Deviations from event-driven, explained | §5.5 |
| A trigger for each microservice | §5.6 (and the Trigger column in §4.1) |
| 3 key metrics | §10.4 (key metrics 1 to 3) |
| Observability section | §10 |
| How logs and metrics are collected | §10.2 |
| How logs, metrics and spans are correlated | §10.3 |
| Specific, measurable SLOs | §10.5 |
| Single points of failure and mitigations | §13.1 |
| Data loss handling and restoration | §13.1 (last column), §13.4 |
| Scaling individual microservices | §12.1 |
| Scaling analytic workloads | §12.2 (real-time inference and feature computation, and offline analytics) |
| Scaling event messaging | §12.3 |
| Core problems from business to technical objectives | §2.1 |
| Component-level outline: what each component achieves | §3.2 |
| Rationale, patterns and their cost-benefit | §9, §11, §17 |
| High-level guidance, not prescriptive | §5.3 (schemas marked illustrative), throughout |
| Diagram for every relationship described | 14 diagrams: §3.1, §4.2, §5.2, §5.3 (two), §6, §7, §8.2, §10.1, §10.3, §11, §12.1, §13.3, §14 |
| Solution architecture diagram | §3.1 |
| Event flow diagram showing each event type | §5.2 |
| End-to-end transaction flow diagram | §6 |
| Frontend design, data fetching and performance | §8 |
| Service mesh, BFF, caching and event-driven contributions | §9 |
| Technology stack with justifications | §11 |
| Stand out: deployment in reality, provider idiosyncrasies | §15 |
| Stand out: operability during audits and year-end peaks | §16 |
