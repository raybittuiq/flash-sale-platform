# Spike-Resilient Flash Sale & Ticketing Platform

> **SDE-3 Architecture Assignment** — Technical strategy & architecture proposal for redesigning a global checkout platform to handle 250x traffic spikes without data anomalies, overselling, or double-charges.

---

## Table of Contents

- [Problem Summary](#problem-summary)
- [Assumptions](#assumptions)
- [Key Decisions](#key-decisions)
- [Repository Structure](#repository-structure)
- [Architecture Overview](#architecture-overview)
- [How to Read This Proposal](#how-to-read-this-proposal)
- [Running the Prototype](#running-the-prototype)
- [Running Load Tests](#running-load-tests)

---

## Problem Summary

The existing platform handles ~2,000 req/sec at steady state but experiences catastrophic failure modes when traffic spikes to 500,000+ req/sec during limited-inventory drops:

| Symptom | Root Cause |
|---|---|
| p99 latency jumped from 300 ms → 25 s | Synchronous DB on the hot path; no queue |
| Database hit connection limits | No connection pooling strategy; no request coalescing |
| Same seat sold twice | No atomic inventory decrement; race condition on `SELECT + UPDATE` |
| Users charged without receiving an order | Payment succeeded before order write; no idempotency |

The redesign addresses all four failure modes while targeting:
- **p99 < 500 ms** on the reservation path under peak load
- **Zero overselling** — strict inventory guarantee
- **Zero double-charges** — idempotency on every payment call
- **99.95% availability** (< 4.4 hours downtime/year)
- **10M concurrent users** in a virtual waiting room
- **50K inventory units** per drop, with TTL-based reservation holds

---

## Assumptions

Scale assumptions from the brief:
- 10M concurrent users in waiting room; 50K inventory units per hot item
- Peak read:write ratio ~50:1 (browse/availability vs. reservation/payment)
- Spikes partially predictable (scheduled drops), partially unpredictable (viral/bot-driven)
- Third-party PSP with rate limits and occasional timeouts
- Multi-region users

Additional assumptions made:
- Reservation hold TTL: **10 minutes** — long enough for payment, short enough to recycle inventory
- Max reservation attempts per user per drop: **3** (abuse prevention)
- PSP rate limit assumed: ~5,000 charge requests/sec globally
- Target regions: 3 (us-east-1, eu-west-1, ap-south-1)
- Each region is independently deployable; failover is active-active for reads, active-passive for writes
- DNS-level routing via latency-based records (Route 53 / equivalent)
- Event queue is Kafka (we already run it; avoids build-vs-buy overhead)
- Redis Cluster for inventory counters and session state
- PostgreSQL (RDS Multi-AZ) for orders/payment records as source of truth
- ClickHouse for analytics (already in stack)

---

## Key Decisions

| Decision | Choice | Rationale |
|---|---|---|
| Inventory counter store | Redis `DECR` with Lua script | Atomic, sub-millisecond; avoids DB hot row |
| Queue technology | Kafka | Already operated; supports replay, ordered partitions |
| Waiting room | Virtual queue backed by Redis sorted set (score = arrival time) | O(log N) enqueue, fair FIFO, no DB involved |
| Payment idempotency | UUID idempotency key per reservation, stored in Redis + sent to PSP | Prevents double-charge on retry |
| Consistency model | Strong for inventory decrement; eventual for read counts | Covers the strict guarantees; allows cache reads for browse |
| Multi-region write strategy | Single write-leader per drop (item-level routing); replicas read-only | Avoids split-brain on inventory; acceptable for 99.95% SLO |
| Autoscale signal | Queue depth + age (not CPU) | CPU lags by minutes; queue depth reflects backpressure in seconds |

Full rationale for each in [docs/adr/](docs/adr/).

---

## Repository Structure

```
flash-sale-platform/
├── README.md                        ← You are here
├── docs/
│   ├── PROPOSAL.md                  ← Full technical strategy (sections 1–6)
│   ├── adr/
│   │   ├── 001-inventory-store.md
│   │   ├── 002-queue-choice.md
│   │   ├── 003-waiting-room-design.md
│   │   ├── 004-idempotency-strategy.md
│   │   ├── 005-consistency-model.md
│   │   └── 006-multi-region-strategy.md
│   └── RUNBOOK.md                   ← Incident runbook for a live drop
├── diagrams/
│   ├── hld.mermaid                  ← High-level design source
│   ├── hld.md                       ← Diagram walkthrough
│   └── reservation-flow.mermaid    ← Reservation state machine
├── internal/
│   ├── reservation/
│   │   ├── service.go               ← Reservation service (prototype)
│   │   └── service_test.go
│   ├── inventory/
│   │   ├── counter.go               ← Redis atomic decrement with Lua
│   │   └── counter_test.go
│   ├── order/
│   │   └── publisher.go             ← Kafka order event publisher
│   └── middleware/
│       └── idempotency.go           ← Idempotency key middleware
├── cmd/
│   └── reservation-service/
│       └── main.go
├── scripts/
│   ├── load_test.js                 ← k6 load test script (spike profile)
│   └── release.lua                  ← Idempotent manual release (runbook)
├── iac/
│   └── terraform/
│       ├── main.tf                  ← Placeholder IaC structure
│       └── variables.tf
├── .env.example                     ← Env var template (no secrets)
├── go.mod
└── go.sum
```

---

## Architecture Overview

```
Users → CDN (Edge Cache) → Virtual Waiting Room → API Gateway
      → Reservation Service → Redis (inventory DECR)
      → Kafka (order events) → Order Worker → PSP → DB (orders)
```

Full diagram: [diagrams/hld.mermaid](diagrams/hld.mermaid) | Walkthrough: [diagrams/hld.md](diagrams/hld.md)

---

## How to Read This Proposal

1. **Start with [docs/PROPOSAL.md](docs/PROPOSAL.md)** for the complete technical strategy covering all 6 sections of the assignment.
2. **Read [diagrams/hld.md](diagrams/hld.md)** for a walkthrough of the architecture diagram.
3. **Browse [docs/adr/](docs/adr/)** for the trade-off reasoning behind each major decision.
4. **Check [docs/RUNBOOK.md](docs/RUNBOOK.md)** for the live-incident procedure.
5. **See [internal/](internal/)** for prototype Go code illustrating key design patterns.
6. **See [scripts/load_test.js](scripts/load_test.js)** for the k6 spike test profile.

---

## Running the Prototype

```bash
# Prerequisites: Go 1.22+, Redis running locally
cp .env.example .env
# Edit .env with your local Redis/Kafka addresses

go mod tidy
# Inventory and reservation tests need Redis on localhost:6379 (they skip if it is down)
go test ./internal/...

# Run the reservation service
go run ./cmd/reservation-service/
```

Not wired in the prototype: the expiry-index sweeper (call `inventory.Counter.Reap` on a short interval per active item) and the reconciliation job. Both are specified in `docs/PROPOSAL.md`.

To export the HLD diagram to an image: `npx @mermaid-js/mermaid-cli -i diagrams/hld.mermaid -o diagrams/hld.png`.

The prototype demonstrates:
- Atomic inventory decrement via Redis Lua script (no race condition)
- Idempotency key generation and validation
- Kafka event publish for order pipeline
- TTL-based reservation hold with release via an expiry-index reaper (`Reap`), `Confirm` after payment and `Pin` when the PSP outcome is unknown

---

## Running Load Tests

```bash
# Prerequisites: k6 installed (https://k6.io/docs/get-started/installation/)
k6 run scripts/load_test.js

# Spike profile: ramps from 100 → 50,000 VUs in 30s, holds 5 min, ramps down
# Outputs: p50, p95, p99 latency; reservation success rate; error rate
```

---

## Security Notes

- No secrets are committed. Use `.env.example` as a template.
- All API keys, DB credentials, PSP tokens must be supplied via environment variables or a secrets manager (AWS Secrets Manager / Vault).
- See `.env.example` for the complete list of required variables.
