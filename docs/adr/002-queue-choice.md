# ADR 002: Kafka for the Async Order Pipeline

**Status**: Accepted  
**Date**: 2026-11-29  
**Deciders**: Platform Engineering

---

## Context

The reservation-to-order path must be durable, replayable, and fan-out capable. The PSP call and DB write must not block the user-facing response. We need an event queue to decouple the reservation confirmation from the downstream order persistence and notification steps.

We already operate Kafka in the production stack.

## Decision

Use **Kafka** for the async order pipeline. Topic: `order.created`, partitioned by `user_id` (64 partitions). Downstream consumers: Order Worker (Postgres persistence), Notification Service (email/SMS), ClickHouse Sink (analytics).

## Alternatives Considered

| Option | Why rejected |
|---|---|
| RabbitMQ | Already operated, but lacks replay (messages are deleted on consume); can't re-process historical events for reconciliation or analytics backfill |
| AWS SQS | Fully managed, low ops burden; but no replay, no ordering guarantees within a queue, and is a new dependency we'd need to operate |
| AWS SQS + SNS (fan-out) | More complex topology; still no replay |
| Redis Streams | Simpler to operate alongside existing Redis; replay available; but less battle-tested at high throughput; weaker consumer group semantics vs. Kafka |
| In-process queue (channel-based) | Zero overhead; but ephemeral (lost on pod restart); no fan-out; not durable |
| PostgreSQL (LISTEN/NOTIFY or outbox pattern) | Transactional outbox is appealing; but adds more DB load on the already-hot Postgres; LISTEN/NOTIFY doesn't scale to many consumers |

## Rationale for Kafka

- **Already operated**: Kafka is in the existing stack. Zero marginal ops complexity; existing tooling for schema registry, monitoring, MirrorMaker for cross-region replication.
- **Replay**: Events are retained for 7 days. Reconciliation jobs can re-consume from any offset. If the Order Worker has a bug and writes corrupt records, the topic can be replayed from the beginning of the drop after the fix.
- **Fan-out**: Multiple independent consumer groups (Order Worker, Notification, Analytics) consume the same topic without coupling. Adding a new consumer (e.g., a fraud detection service) requires no changes to the producer.
- **Ordering within a partition**: By partitioning on `user_id`, all events for a given user are processed in order. This is the minimum ordering guarantee needed for idempotency.
- **Throughput**: 64 partitions at 1MB/s each = 64MB/s. 50K orders/drop at ~1KB/event = 50MB/drop, well within capacity.

## Partitioning Key Decision

Partition by `user_id`, not `item_id`. Rationale:
- `item_id` for a popular drop is a single value → all events on one partition → hot partition
- `user_id` is high cardinality → events distributed evenly across 64 partitions
- Ordering requirement is per-user (all events for one reservation in order), not per-item

## Consequences

**Positive:**
- Durable, replayable, fan-out capable
- Existing ops model; no new vendor
- Autoscaling signal: Kafka consumer lag is a leading indicator of backpressure (used by KEDA to scale the Order Workers and Notification Service, and as a brake on waiting-room admission)

**Negative / Mitigations:**
- Kafka adds latency between payment confirmation and order DB write (~100ms–1s depending on consumer lag). Mitigation: acceptable; user has already received "confirmed" before the DB write; reconciliation handles failure.
- Exactly-once semantics require careful consumer design (idempotency keys + `ON CONFLICT DO NOTHING` in Postgres). Mitigation: documented in ADR 004.
- MirrorMaker 2 for cross-region replication adds operational complexity. Mitigation: phase 2 concern; phase 1 is single-region.
