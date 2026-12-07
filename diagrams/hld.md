# High-Level Design: Walkthrough

![High-level design](hld.png)

Source: [hld.mermaid](hld.mermaid) · exports: [hld.png](hld.png), [hld.pdf](hld.pdf). Render the source at [mermaid.live](https://mermaid.live) or any Mermaid viewer (GitHub renders it natively).

Two companion diagrams show the same system from other angles:
- [Reservation sequence](reservation-sequence.mermaid) ([png](reservation-sequence.png), [pdf](reservation-sequence.pdf)): one purchase, end to end.
- [Unit state machine](reservation-flow.mermaid) ([png](reservation-flow.png), [pdf](reservation-flow.pdf)): every state a reserved unit can be in.

## The idea in one paragraph

A flash sale is a short, violent spike against a small, strictly limited resource. So the design does three things. It **keeps the spike away from the core** (a CDN and a virtual waiting room absorb and meter 10M users). It **makes the scarce resource cheap and safe to claim** (inventory is one atomic counter in Redis, with TTL holds, not a database row). And it **keeps every slow or fragile step off the hot path** (payment is idempotent and bounded, order persistence is asynchronous through Kafka, and a reconciliation job repairs anything that drifts).

## Layer by layer

**1. Edge: absorb and shape traffic.** Users only ever talk to the CDN. It serves cached catalog pages, inventory counts and the waiting-room status object, applies the bot challenge and rate limits, and passes only join and reserve traffic on. Behind it the virtual waiting room queues users in a sharded Redis structure and admits them at a controlled rate: the lower of what the reservation service can take and what the payment provider allows, slowed when downstream lag or errors rise. 10M users waiting cost the origin almost nothing because their position is computed in the browser from a cached status object.

**2. API gateway.** Checks the short-lived entry token, applies per-user rate limits and terminates TLS. Only admitted users get this far.

**3. Reservation path (stateless, autoscaled).** The reservation service takes a unit with one atomic Redis operation, charges the customer through the payment provider with an idempotency key, and confirms the sale. While a payment is in flight the hold is pinned so the unit cannot be resold. The hold reaper returns holds that expire unpaid.

**4. Async order pipeline.** A confirmed sale publishes `order.created` to Kafka. Order workers write the order to Postgres idempotently, a notification service emails or texts the user, and the stream also feeds analytics. A slow database never slows a customer, because Kafka absorbs the backlog.

**5. Data.** Redis holds the fast, small, contended state (inventory counter and holds, the waiting-room queue). PostgreSQL is the durable source of truth for orders. ClickHouse takes analytics. Reconciliation runs every 5 minutes and compares Redis, the payment provider and Postgres, repairing drift and raising alerts.

## How a purchase flows

1. The user joins the queue and gets a ticket. 2. When admitted, the user exchanges it for an entry token. 3. `reserve` takes a unit atomically and returns a hold. 4. `checkout` pins the hold and charges the card. 5. On success the hold is confirmed and `order.created` is published. 6. A worker persists the order and a notification goes out. If the payment fails the unit is released; if the provider times out the hold stays pinned until reconciliation settles it. The sequence diagram shows this step by step.

## Failure boundaries and protection

| Boundary | What protects it |
|---|---|
| Users to edge | CDN caching, WAF rate limits, bot challenge, waiting room |
| Gateway to reservation service | Timeouts, per-user limits, load shedding, autoscaling on in-flight requests and latency |
| Reservation service to Redis | Short timeouts, circuit breaker, Multi-AZ replicas, automatic pause and re-seed on failover |
| Reservation service to payment provider | Bulkhead, circuit breaker, global rate cap, idempotent calls, hold pinned during the call |
| Kafka to order workers to Postgres | At-least-once delivery with idempotent writes, dead-letter topic, reconciliation |
| Region | One write region per drop (consistency over availability for inventory), Multi-AZ for every store |

## Invariants the design protects

1. **No oversell.** A unit leaves the counter atomically and returns only through release or expiry, never after a confirmed sale.
2. **No double charge.** Every payment call is idempotent, and a retried purchase returns the original result.
3. **A paid user always ends with a unit or a refund.** A pinned hold keeps the unit reserved until the payment outcome is known.

Protocol-level detail, the Lua scripts and the models and tests that check these invariants are in the [appendix](../docs/APPENDIX-protocol-details.md) and [verification/](../verification/).
