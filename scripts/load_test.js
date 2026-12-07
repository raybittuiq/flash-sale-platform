/**
 * k6 load test: flash-sale spike, soak and stress profiles.
 *
 * LOAD IS A REQUEST RATE, NOT A VU COUNT. TARGET_RPS is the total HTTP request rate for THIS k6
 * instance, split between two scenarios in the brief's 50:1 read:write proportion:
 *
 *   browse    GET /items/{id}/count              50/51 (~98%) of requests: reads, CDN-cacheable
 *   purchase  POST /reserve then POST /checkout  1/51 (~2%) of requests: two writes per purchase,
 *             so purchases start at ~1% of the request rate
 *
 * One k6 instance sustains roughly 5-10K req/sec, so the 500K req/sec peak runs distributed
 * (about 100 instances, e.g. the k6 operator), each started with the same settings except a distinct
 * INSTANCE_ID.
 *
 * Latency targets are separate: the hold step (/reserve) p99 < 500 ms, payment confirmation
 * (/checkout) p99 < 3 s (dominated by the PSP).
 *
 * Outcomes:
 *   - 201 / 202 / 409 (LIMIT or VOIDED) / 410 (sold out) / 429 (rate limited) are correct outcomes.
 *   - 503 with Retry-After is deliberate load shedding, tracked separately, not an error.
 *   - 500 / 502 / 504 are errors.
 *
 * Usage:
 *   k6 run scripts/load_test.js                      # spike (default)
 *   k6 run -e PROFILE=soak INSTANCES=1 scripts/load_test.js
 *   k6 run -e PROFILE=stress scripts/load_test.js
 *   k6 run -e TARGET_RPS=8000 -e INSTANCE_ID=3 -e BASE_URL=https://staging.example.com scripts/load_test.js
 *
 * Notes:
 *   - Run against staging with PSP test-mode tokens only.
 *   - At the design rate (~5K purchases/sec, ~10K write requests/sec) the 50K units sell out in seconds and nearly all
 *     purchases then get 410; that is the expected shape of a drop. For the waiting-room flow,
 *     point BASE_URL at an environment where the waiting room is enabled and supply ENTRY_TOKEN.
 */

import http from "k6/http";
import { check } from "k6";
import { Counter, Rate, Trend } from "k6/metrics";
import { uuidv4 } from "https://jslib.k6.io/k6-utils/1.4.0/index.js";

// ─── Custom metrics ───
const reservationSuccessRate = new Rate("reservation_success_rate"); // the SLI: excludes sold-out / rate-limited
const soldOutRate = new Rate("sold_out_rate");
const serverErrorRate = new Rate("server_error_rate"); // 500 / 502 / 504 only
const shedRate = new Rate("load_shed_rate"); // 503 with Retry-After
const reservationLatency = new Trend("reservation_latency_ms", true);
const checkoutLatency = new Trend("checkout_latency_ms", true);
const totalPurchases = new Counter("total_purchase_attempts");

// ─── Configuration ───
const BASE_URL = __ENV.BASE_URL || "http://localhost:8080";
const PROFILE = __ENV.PROFILE || "spike";
const TARGET_RPS = Number(__ENV.TARGET_RPS || 5000); // total requests/sec for THIS instance
const INSTANCES = Number(__ENV.INSTANCES || 1); // used by the soak profile to split a fixed total
const DROP_ID = __ENV.DROP_ID || "drop_loadtest_001";
const ITEM_ID = __ENV.ITEM_ID || "item_001";
const ENTRY_TOKEN = __ENV.ENTRY_TOKEN || ""; // one token = one user: for single-user smoke runs only
const INSTANCE_ID = __ENV.INSTANCE_ID || "0"; // distinct per k6 instance so user IDs never collide across instances

// 50:1 read:write by request count. A purchase is two write requests (reserve, checkout), so
// writes are total/51 of all requests and purchases start at half that rate.
const READ_WRITE_RATIO = 50;
const WRITES_PER_PURCHASE = 2;

function rates(totalRps) {
  const writesPerSec = totalRps / (READ_WRITE_RATIO + 1);
  return {
    purchase: writesPerSec / WRITES_PER_PURCHASE, // purchases per second, can be well below 1 per instance
    browse: totalRps - writesPerSec,
  };
}

// Rates are expressed per `unitSeconds` so a fractional purchases-per-second rate (for example the soak
// profile split over 100 instances) keeps its exact value instead of rounding up to 1 per second.
function ramping(exec, perSec, stages, vusPerRate, unitSeconds) {
  const rate = perSec * unitSeconds;
  return {
    executor: "ramping-arrival-rate",
    exec,
    startRate: Math.max(1, Math.round(rate / 50)),
    timeUnit: `${unitSeconds}s`,
    preAllocatedVUs: Math.max(10, Math.round(perSec * vusPerRate * 0.3)),
    maxVUs: Math.max(50, Math.round(perSec * vusPerRate)),
    stages: stages.map((st) => ({ duration: st.duration, target: Math.round(rate * st.factor) })),
  };
}

function constant(exec, perSec, duration, vusPerRate, unitSeconds) {
  return {
    executor: "constant-arrival-rate",
    exec,
    rate: Math.max(1, Math.round(perSec * unitSeconds)),
    timeUnit: `${unitSeconds}s`,
    duration,
    preAllocatedVUs: Math.max(10, Math.round(perSec * vusPerRate * 0.3)),
    maxVUs: Math.max(50, Math.round(perSec * vusPerRate)),
  };
}

function profile(totalRps, mk, thresholds) {
  const r = rates(totalRps);
  return {
    scenarios: {
      browse: mk("browse", r.browse, 2, 1),
      purchase: mk("purchase", r.purchase, 8, 10),
    },
    thresholds,
  };
}

const SPIKE_STAGES = [
  { duration: "30s", factor: 1 }, // the thundering-herd ramp
  { duration: "5m", factor: 1 }, // the drop window
  { duration: "2m", factor: 0 },
];
const STRESS_STAGES = [
  { duration: "2m", factor: 0.5 },
  { duration: "2m", factor: 1 },
  { duration: "2m", factor: 1.5 },
  { duration: "2m", factor: 2 },
  { duration: "5m", factor: 2 },
  { duration: "2m", factor: 0 },
];

const PROFILES = {
  spike: profile(TARGET_RPS, (e, r, v, u) => ramping(e, r, SPIKE_STAGES, v, u), {
    "reservation_latency_ms{type:reservation}": ["p(99)<500"],
    "checkout_latency_ms{type:checkout}": ["p(99)<3000"],
    reservation_success_rate: ["rate>0.99"],
    server_error_rate: ["rate<0.001"],
  }),
  soak: profile(2000 / INSTANCES, (e, r, v, u) => constant(e, r, "4h", v, u), {
    "reservation_latency_ms{type:reservation}": ["p(99)<300"],
    reservation_success_rate: ["rate>0.995"],
    server_error_rate: ["rate<0.0001"],
  }),
  stress: profile(TARGET_RPS, (e, r, v, u) => ramping(e, r, STRESS_STAGES, v, u), {
    // At stress levels we look for failure modes, not p99. Shedding (503 + Retry-After) and 429 are
    // graceful; only hard errors count against the budget.
    server_error_rate: ["rate<0.05"],
  }),
};

export const options = PROFILES[PROFILE];

function authHeaders(idempotencyKey, userId) {
  const h = { "Content-Type": "application/json", "X-Idempotency-Key": idempotencyKey };
  // The service derives the user from the authenticated session. In a test environment with the waiting
  // room bypassed it honours X-Test-User instead; never enable that header in production.
  if (userId) h["X-Test-User"] = userId;
  if (ENTRY_TOKEN) h["Authorization"] = `Bearer ${ENTRY_TOKEN}`;
  return h;
}

function classify(res) {
  const isShed = res.status === 503 && res.headers["Retry-After"] !== undefined;
  const isError = res.status >= 500 && !isShed;
  serverErrorRate.add(isError);
  shedRate.add(isShed);
  return { isShed, isError };
}

// ─── Read traffic: the 50 in 50:1 ───
export function browse() {
  const res = http.get(`${BASE_URL}/items/${ITEM_ID}/count`, { tags: { type: "browse" } });
  classify(res);
  check(res, { "browse not a hard error": (r) => r.status < 500 || r.status === 503 });
}

// ─── Write traffic: hold, then pay ───
export function purchase() {
  const userId = `loadtest_user_${INSTANCE_ID}_${__VU}_${__ITER}`;
  const idempotencyKey = uuidv4();
  const paymentToken = `tok_loadtest_${__VU}`; // use a PSP test-mode token, never a real card

  const reserveRes = http.post(
    `${BASE_URL}/reserve`,
    JSON.stringify({ drop_id: DROP_ID, item_id: ITEM_ID, idempotency_key: idempotencyKey }),
    { headers: authHeaders(idempotencyKey, userId), timeout: "5s", tags: { type: "reservation" } }
  );
  totalPurchases.add(1);
  // Record latency only for real holds: after sell-out the fast 410s would otherwise dominate the p99.
  if (reserveRes.status === 201 || reserveRes.status === 202) {
    reservationLatency.add(reserveRes.timings.duration, { type: "reservation" });
  }

  const held = reserveRes.status === 201;
  const soldOut = reserveRes.status === 410;
  const refused = reserveRes.status === 409; // LIMIT or VOIDED: a correct rejection, not a failure
  const expected = held || soldOut || refused || reserveRes.status === 202 || reserveRes.status === 429;
  const { isShed, isError } = classify(reserveRes);
  // The SLI excludes correct rejections (sold out, rate limited) and deliberate shedding.
  if (!(soldOut || refused || reserveRes.status === 429 || isShed)) {
    reservationSuccessRate.add(held || reserveRes.status === 202);
  }
  soldOutRate.add(soldOut);
  check(reserveRes, { "hold step not a hard error": () => !isError, "expected outcome": () => expected || isShed });

  if (isError) {
    console.error(`VU ${__VU} iter ${__ITER}: unexpected ${reserveRes.status}: ${reserveRes.body ? reserveRes.body.slice(0, 200) : ""}`);
  }

  if (held) {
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
      { headers: authHeaders(idempotencyKey, userId), timeout: "10s", tags: { type: "checkout" } }
    );
    checkoutLatency.add(checkoutRes.timings.duration, { type: "checkout" });
    const c = classify(checkoutRes);
    check(checkoutRes, {
      "checkout not a hard error": () => !c.isError,
      "reservation_id present": () => reservationId !== null,
    });
  }
}

// ─── Setup ───
export function setup() {
  console.log(`Starting ${PROFILE} at ${TARGET_RPS} req/s (this instance) against ${BASE_URL}`);
  console.log(`Drop: ${DROP_ID}, Item: ${ITEM_ID}`);
  console.log(`
Before running: seed inventory (redis-cli SET "inventory:{${DROP_ID}}:${ITEM_ID}" 50000), confirm the
reservation service and Kafka are healthy, and use PSP test-mode credentials. If the waiting room is
enabled, pass ENTRY_TOKEN; otherwise run against an environment where it is bypassed.
`);
}

export function teardown() {
  console.log("Load test completed.");
}
