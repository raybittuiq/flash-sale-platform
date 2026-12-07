/**
 * k6 Load Test Script — Flash Sale Spike Profile
 *
 * Each virtual user does the two steps of a purchase, measured against separate targets:
 *   POST /reserve   inventory hold          p99 < 500 ms
 *   POST /checkout  payment confirmation    p99 < 3 s (dominated by the PSP)
 *
 * Load is an ARRIVAL RATE (iterations per second), not a VU count: a VU is not a request
 * rate, so VUs cannot represent a 500K req/sec peak. TARGET_RPS is per k6 instance; one
 * instance sustains roughly 5-10K/sec, so the full 500K/sec peak runs distributed
 * (about 100 instances, e.g. the k6 operator), each started with the same settings.
 *
 * Tests three scenarios:
 *   1. Spike:  30-second ramp to TARGET_RPS, hold 5 min (mimics a drop opening)
 *   2. Soak:   constant 2,000/sec for 4 hours (steady state; catches leaks)
 *   3. Stress: ramp to 2x TARGET_RPS (find the breaking point)
 *
 * Usage:
 *   k6 run scripts/load_test.js                    # spike (default)
 *   k6 run -e PROFILE=soak scripts/load_test.js    # soak
 *   k6 run -e PROFILE=stress scripts/load_test.js  # stress
 *   k6 run -e TARGET_RPS=8000 scripts/load_test.js # per-instance rate (default 5000)
 *
 * Prerequisites:
 *   - k6 installed: https://k6.io/docs/get-started/installation/
 *   - Target service running and reachable at BASE_URL
 *   - Set BASE_URL env var (defaults to http://localhost:8080)
 *
 * Key assertions:
 *   - p99 latency < 500ms on /reserve (hold step) and < 3s on /checkout (payment confirmation)
 *   - Reservation success rate >= 99% (excluding expected 410 Sold Out responses)
 *   - Error rate (5xx) < 0.1%
 */

import http from "k6/http";
import { check } from "k6";
import { Counter, Rate, Trend } from "k6/metrics";
import { uuidv4 } from "https://jslib.k6.io/k6-utils/1.4.0/index.js";

// ─── Custom metrics ───
const reservationSuccessRate = new Rate("reservation_success_rate");
const soldOutRate = new Rate("sold_out_rate");
const serverErrorRate = new Rate("server_error_rate");
const reservationLatency = new Trend("reservation_latency_ms", true);
const checkoutLatency = new Trend("checkout_latency_ms", true);
const totalReservations = new Counter("total_reservation_attempts");

// ─── Configuration ───
const BASE_URL = __ENV.BASE_URL || "http://localhost:8080";
const PROFILE = __ENV.PROFILE || "spike";
const TARGET_RPS = Number(__ENV.TARGET_RPS || 5000); // iterations/sec for THIS k6 instance

// ─── Load profiles ───
const PROFILES = {
  spike: {
    // Ramp from ~2% to TARGET_RPS in 30 seconds (the thundering herd moment)
    // Hold for 5 minutes (the drop window), then ramp down over 2 minutes
    scenarios: {
      spike: {
        executor: "ramping-arrival-rate",
        startRate: Math.max(1, Math.round(TARGET_RPS / 50)),
        timeUnit: "1s",
        preAllocatedVUs: Math.round(TARGET_RPS / 2),
        maxVUs: TARGET_RPS * 3,
        stages: [
          { duration: "30s", target: TARGET_RPS },
          { duration: "5m", target: TARGET_RPS },
          { duration: "2m", target: 0 },
        ],
      },
    },
    thresholds: {
      "reservation_latency_ms{type:reservation}": ["p(99)<500"],
      "checkout_latency_ms{type:checkout}": ["p(99)<3000"],
      reservation_success_rate: ["rate>0.99"],
      server_error_rate: ["rate<0.001"],
      http_req_duration: ["p(95)<1000"],
    },
  },

  soak: {
    // Sustained normal load for 4 hours — catches memory leaks, goroutine leaks,
    // Redis key expiry issues, Kafka consumer lag drift.
    scenarios: {
      soak: {
        executor: "constant-arrival-rate",
        rate: 2000,
        timeUnit: "1s",
        duration: "4h",
        preAllocatedVUs: 1000,
        maxVUs: 6000,
      },
    },
    thresholds: {
      "reservation_latency_ms{type:reservation}": ["p(99)<300"],
      reservation_success_rate: ["rate>0.995"],
      server_error_rate: ["rate<0.0001"],
    },
  },

  stress: {
    // Find the breaking point. Expected: graceful degradation (503/429) not crashes (5xx).
    // Waiting room should activate and hold users, not return uncontrolled errors.
    scenarios: {
      stress: {
        executor: "ramping-arrival-rate",
        startRate: Math.max(1, Math.round(TARGET_RPS / 10)),
        timeUnit: "1s",
        preAllocatedVUs: TARGET_RPS,
        maxVUs: TARGET_RPS * 6,
        stages: [
          { duration: "2m", target: Math.round(TARGET_RPS * 0.5) },
          { duration: "2m", target: TARGET_RPS },
          { duration: "2m", target: Math.round(TARGET_RPS * 1.5) },
          { duration: "2m", target: TARGET_RPS * 2 },
          { duration: "5m", target: TARGET_RPS * 2 },
          { duration: "2m", target: 0 },
        ],
      },
    },
    thresholds: {
      // At stress levels we don't assert p99 — we're looking for failure modes.
      server_error_rate: ["rate<0.05"], // Up to 5% 5xx acceptable at breaking point
    },
  },
};

export const options = PROFILES[PROFILE];

// ─── Shared drop context (set before the test run) ───
// In a real test: set these to values matching the test environment's seeded data.
const DROP_ID = __ENV.DROP_ID || "drop_loadtest_001";
const ITEM_ID = __ENV.ITEM_ID || "item_001";

// ─── Main scenario: virtual user flow ───
export default function () {
  const userId = `loadtest_user_${__VU}_${__ITER}`;
  const idempotencyKey = uuidv4();
  const paymentToken = `tok_loadtest_${__VU}`; // Use a PSP test-mode token, never a real card

  // ── Step 1: Check the waiting room ──
  // In a real test, this would join the waiting room queue and poll for a slot token.
  // For simplicity, we simulate already having a slot token.
  // A more complete test would implement the full waiting room flow.
  const waitingRoomRes = http.get(`${BASE_URL}/healthz`, {
    tags: { type: "healthcheck" },
  });
  check(waitingRoomRes, {
    "healthcheck 200": (r) => r.status === 200,
  });

  // ── Step 2: Attempt a reservation ──
  const reservePayload = JSON.stringify({
    user_id: userId,
    drop_id: DROP_ID,
    item_id: ITEM_ID,
    idempotency_key: idempotencyKey,
  });

  const reserveRes = http.post(`${BASE_URL}/reserve`, reservePayload, {
    headers: {
      "Content-Type": "application/json",
      "X-Idempotency-Key": idempotencyKey,
      // In production: "Authorization": "Bearer <entry_token>"
    },
    timeout: "5s",
    tags: { type: "reservation" },
  });

  totalReservations.add(1);
  reservationLatency.add(reserveRes.timings.duration, { type: "reservation" });

  const isSuccess = reserveRes.status === 201;
  const isSoldOut = reserveRes.status === 410;
  const isAccepted = reserveRes.status === 202; // payment pending
  const isRateLimited = reserveRes.status === 429;
  const isServerError = reserveRes.status >= 500;

  // Success = confirmed reservation OR sold out (both are correct outcomes).
  // Rate-limited and pending are also acceptable (not counted as errors).
  reservationSuccessRate.add(isSuccess || isSoldOut || isRateLimited || isAccepted);
  soldOutRate.add(isSoldOut);
  serverErrorRate.add(isServerError);

  check(reserveRes, {
    "not a server error": (r) => r.status < 500,
    "response time < 500ms": (r) => r.timings.duration < 500,
  });

  // Log unexpected responses for debugging.
  if (isServerError) {
    console.error(
      `VU ${__VU} iter ${__ITER}: unexpected ${reserveRes.status}: ${reserveRes.body?.slice(0, 200)}`
    );
  }

  // ── Step 3: Confirm payment for the held reservation (separate p99 < 3s target) ──
  if (isSuccess) {
    let reservationId = null;
    try {
      reservationId = reserveRes.json("reservation_id");
    } catch (e) {
      // Non-JSON body: the check below records it as a failure.
    }
    const checkoutRes = http.post(
      `${BASE_URL}/checkout`,
      JSON.stringify({
        reservation_id: reservationId,
        idempotency_key: idempotencyKey,
        payment_token: paymentToken,
        amount_cents: 7500,
        currency: "USD",
      }),
      {
        headers: { "Content-Type": "application/json", "X-Idempotency-Key": idempotencyKey },
        timeout: "10s",
        tags: { type: "checkout" },
      }
    );
    checkoutLatency.add(checkoutRes.timings.duration, { type: "checkout" });
    serverErrorRate.add(checkoutRes.status >= 500);
    check(checkoutRes, {
      "checkout not a server error": (r) => r.status < 500,
      "reservation_id present": () => reservationId !== null,
    });
  }
}

// ─── Setup: seed inventory before the test ───
export function setup() {
  console.log(`Starting ${PROFILE} load test against ${BASE_URL}`);
  console.log(`Drop: ${DROP_ID}, Item: ${ITEM_ID}`);
  console.log(`
NOTE: Before running this test, ensure:
  1. Redis inventory counter is seeded:
     redis-cli SET "inventory:{${DROP_ID}}:${ITEM_ID}" 50000
  2. The reservation service is running and healthy
  3. Kafka is accessible from the service
  4. For spike/stress tests: the waiting room is bypassed
     (or the test is extended to include the waiting room flow)
`);
}

// ─── Teardown: print summary ───
export function teardown(data) {
  console.log("Load test completed.");
}

