# Spike-Resilient Flash Sale & Ticketing Platform

> Technical strategy & architecture proposal for redesigning a global checkout platform to handle 250x traffic spikes without data anomalies, overselling, or double-charges.

---

## The Design in 60 Seconds

![High-level design](diagrams/hld.png)

1. **Shape the traffic first.** A CDN absorbs reads and a virtual waiting room queues users, admitting them at the rate the backend and the payment provider can sustain.
2. **Inventory is an atomic counter in Redis, not a database row.** Reserving a unit is one atomic decrement plus a TTL hold: no race, no hot row, no overselling.
3. **Pay with the hold pinned.** The unit cannot be resold mid-payment. Success confirms it, failure releases it, and an abandoned hold expires and returns.
4. **Idempotency everywhere.** Purchases, payment calls and order inserts are all safe to retry, so there are no double charges.
5. **Persist asynchronously.** Kafka feeds idempotent order workers that write to Postgres, the source of truth, and a reconciliation job repairs any drift.
6. **Protect every dependency.** Timeouts, circuit breakers, bulkheads, jittered retries and load shedding, with autoscaling and pre-warmed capacity.
7. **Consistency where it matters.** One write region per drop, Multi-AZ everywhere, and a failover that is pause, reconcile, re-seed.

The binding constraint is the payment provider, not our own stack (capacity check in the proposal, section 3.9).

---

## Table of Contents

- [Problem Summary](#problem-summary)
- [Assumptions](#assumptions)
- [Key Decisions](#key-decisions)
- [Repository Structure](#repository-structure)
- [Architecture Overview](#architecture-overview)
- [How to Read This Proposal](#how-to-read-this-proposal)
- [Running Load Tests](#running-load-tests)
- [Security Notes](#security-notes)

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
- **p99 < 500 ms** on the reservation (hold) step under peak load; payment confirmation is tracked separately (p99 < 3 s, dominated by the PSP)
- **Zero overselling** — strict inventory guarantee
- **Zero double-charges** — idempotency on every payment call
- **99.95% availability** (< 4.4 hours downtime/year)
- **10M concurrent users** in a virtual waiting room
- **50K inventory units** per drop, with TTL-based reservation holds

---

## Assumptions

Scale assumptions:
- 10M concurrent users in waiting room; 50K inventory units per hot item
- Peak read:write ratio ~50:1 (browse/availability vs. reservation/payment)
- Spikes partially predictable (scheduled drops), partially unpredictable (viral/bot-driven)
- Third-party PSP with rate limits and occasional timeouts
- Multi-region users

Additional assumptions made:
- Reservation hold TTL: **10 minutes** — long enough for payment, short enough to recycle inventory
- Max reservation attempts per user per drop: **3** (abuse prevention)
- PSP rate limit assumed: ~5,000 API requests/sec globally; a charge costs two (create, confirm), so charges are capped at ~2,250/sec and ~10% of the limit is left for retrieves, cancels and refunds
- 500K req/sec peak at a 50:1 read:write ratio is roughly 490K reads and 10K reservation/payment writes per second
- "Reservation path" p99 < 500 ms covers entry-token validation, idempotency claim and inventory hold; the PSP call is the separate payment-confirmation step
- Target regions: 3 (us-east-1, eu-west-1, ap-south-1)
- Each region is independently deployable; failover is active-active for reads, active-passive for writes
- DNS-level routing via latency-based records (Route 53 / equivalent)
- Event queue is Kafka (we already run it; avoids build-vs-buy overhead)
- Redis Cluster for inventory counters, holds, idempotency keys and rate limits; a separate Redis Cluster for the waiting room
- PostgreSQL (RDS Multi-AZ) for orders/payment records as source of truth
- ClickHouse for analytics (already in stack)

---

## Key Decisions

| Decision | Choice | Rationale |
|---|---|---|
| Inventory counter store | Redis `DECR` with Lua script | Atomic, sub-millisecond; avoids DB hot row |
| Queue technology | Kafka | Already operated; supports replay, ordered partitions |
| Waiting room | Virtual queue backed by sharded Redis sorted sets (score = arrival time + jitter) | O(log N) enqueue; 24 primaries (≈0.8M joins/s after shard imbalance, ~1.6x headroom) cover the 500K/s peak, approximate FIFO, no DB involved; position polls are CDN-cached |
| Hold release | Expiry-index sorted set swept by a reaper; the hold is pinned before the PSP call and confirmed after it | Durable and idempotent; keyspace expiry events are lossy and arrive after the key is gone |
| Payment idempotency | UUID idempotency key per reservation, stored in Redis + sent to PSP | Prevents double-charge on retry |
| Consistency model | Strong for inventory decrement; eventual for read counts | Covers the strict guarantees; allows cache reads for browse |
| Multi-region write strategy | Single write-leader per drop (item-level routing); replicas read-only | Avoids split-brain on inventory; acceptable for 99.95% SLO |
| Autoscale signal | Request tiers: in-flight requests + p95 latency. Kafka consumers: consumer lag. Not CPU | CPU lags by minutes; these reflect backlog within seconds |

Full rationale for each in [docs/adr/](docs/adr/).

---

## Repository Structure

```
flash-sale-platform/
├── README.md                        ← You are here
├── docs/
│   ├── PROPOSAL.md                  ← Full technical strategy (sections 1–6), starting with a one-page summary
│   ├── APPENDIX-protocol-details.md ← Implementation-level detail behind sections 2.2, 2.3, 3.6, 3.7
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
│   ├── hld.png / hld.pdf            ← Exported HLD diagram
│   ├── hld.md                       ← Diagram walkthrough
│   ├── reservation-sequence.mermaid ← One purchase, end to end
│   ├── reservation-sequence.png / .pdf
│   ├── reservation-flow.mermaid     ← Every state a reserved unit can be in
│   └── reservation-flow.png / .pdf  ← Exported state machine
├── pdf/                             ← PDF copies of the README, proposal, runbook, walkthrough and ADRs
├── verification/
│   ├── reservation_model.py         ← Exhaustive model check of the hold / payment / failover protocol
│   ├── order_pipeline_model.py      ← Exhaustive model check of the Kafka → Order Worker → Postgres path
│   ├── waiting_room_model.py        ← Exhaustive model check of the waiting-room join / watermark / enter logic
│   ├── unit_cap_model.py            ← Exhaustive model check of the one-unit-per-user rule and the active marker
│   ├── redis_scripts_test.py        ← Runs the real Lua scripts against throwaway Redis servers (standalone and cluster mode)
│   └── README.md                    ← What it checks and the results
├── scripts/
│   ├── redis/                       ← The Redis Lua scripts: reserve, pin, confirm, release, set_psp_id
│   ├── load_test.js                 ← k6 load test script (spike / soak / stress)
│   └── cache_warmer.sh              ← CDN pre-warm step from the runbook
├── iac/
│   └── terraform/
│       ├── main.tf                  ← Placeholder IaC structure
│       └── variables.tf
└── .env.example                     ← Env var template (no secrets)
```

---

## Architecture Overview

```
Users → CDN (edge cache, bot protection) → Virtual Waiting Room → API Gateway
      → Reservation Service → Redis (idempotency claim, atomic inventory hold)
      → PSP (charge with idempotency key) → Kafka (order.created)
      → Order Worker → PostgreSQL (orders, source of truth)
```

Full diagram: source [diagrams/hld.mermaid](diagrams/hld.mermaid), exports [PNG](diagrams/hld.png) / [PDF](diagrams/hld.pdf) | Walkthrough: [diagrams/hld.md](diagrams/hld.md)

---

## How to Read This Proposal

1. **Start with the one-page summary at the top of [docs/PROPOSAL.md](docs/PROPOSAL.md)**, then read it for the complete technical strategy: problem and goals, architecture, scalability and fault tolerance, load testing and observability, trade-offs, and the execution plan.
2. **Read [diagrams/hld.md](diagrams/hld.md)** for a walkthrough of the architecture diagram (exported as `hld.png` / `hld.pdf`), plus the reservation sequence and state machine.
3. **Browse [docs/adr/](docs/adr/)** for the trade-off reasoning behind each major decision.
4. **Check [docs/RUNBOOK.md](docs/RUNBOOK.md)** for the live-incident procedure.
5. **See [scripts/load_test.js](scripts/load_test.js)** for the k6 spike test profile.
6. **Optional depth:** the [appendix](docs/APPENDIX-protocol-details.md) holds the protocol-level detail, and [verification/](verification/) holds the Lua scripts' tests and the exhaustive model checks of the reservation, order and waiting-room protocols, with what they found.
7. **PDF copies** of every document are in [pdf/](pdf/).

---

## Running Load Tests

This repository contains the design and its supporting scripts; there is no running service to point them at. The k6 script targets any service that exposes `GET /items/{id}/count`, `POST /reserve` (inventory hold) and `POST /checkout` (payment confirmation). Give each instance a distinct `INSTANCE_ID` so simulated user IDs do not collide.

```bash
# Prerequisites: k6 installed (https://k6.io/docs/get-started/installation/)
BASE_URL=https://staging.example.com TARGET_RPS=5000 k6 run scripts/load_test.js   # spike (default)
BASE_URL=https://staging.example.com k6 run -e PROFILE=soak scripts/load_test.js  # soak
BASE_URL=https://staging.example.com k6 run -e PROFILE=stress scripts/load_test.js

# Request-rate model (req/sec, not VUs), split 50:1 reads to writes. TARGET_RPS is per k6 instance (default 5000);
# the 500K/sec peak needs ~100 instances (k6 operator). Spike: ramp in 30s, hold 5 min, ramp down.
# Outputs: p50, p95, p99 latency; reservation success rate; error rate
```

Pre-warm the CDN before a drop with `BASE_URL=https://shop.example.com scripts/cache_warmer.sh <drop_id>`.

---

## Security Notes

- No secrets are committed. Use `.env.example` as a template.
- All API keys, DB credentials, PSP tokens must be supplied via environment variables or a secrets manager (AWS Secrets Manager / Vault).
- See `.env.example` for the complete list of required variables.
