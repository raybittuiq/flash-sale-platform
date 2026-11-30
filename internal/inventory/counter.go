// Package inventory provides an atomic inventory counter backed by Redis.
// The key design guarantee: inventory can never go below zero, and the
// decrement + hold creation are executed as a single atomic Lua script.
package inventory

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// ErrSoldOut is returned when inventory is at zero.
var ErrSoldOut = errors.New("sold out: no inventory remaining")

// ErrNegativeInventory is returned if the counter would go below zero (should never happen).
var ErrNegativeInventory = errors.New("inventory counter would go negative: data integrity error")

// HoldTTL is how long a reservation hold stays active before auto-release.
const HoldTTL = 10 * time.Minute

// reserveScript atomically decrements the counter, creates the hold and indexes
// the hold by expiry. All keys share the {dropID} hash tag so they live in one
// Redis Cluster slot.
//
// Keys: KEYS[1] counter, KEYS[2] hold, KEYS[3] expiry index (ZSET, score = unix expiry).
// Args: ARGV[1] hold TTL seconds, ARGV[2] userID, ARGV[3] reservationID, ARGV[4] expiry unix seconds.
// Returns {1, "OK"} on success, {0, "SOLD_OUT"} when the counter is zero.
var reserveScript = redis.NewScript(`
local count = tonumber(redis.call('GET', KEYS[1]))
if count == nil or count <= 0 then
    return {0, "SOLD_OUT"}
end

redis.call('DECR', KEYS[1])
redis.call('SETEX', KEYS[2], tonumber(ARGV[1]), ARGV[2])
redis.call('ZADD', KEYS[3], tonumber(ARGV[4]), ARGV[3])
return {1, "OK"}
`)

// releaseScript returns one unit to inventory if the hold is still outstanding
// (in the expiry index, or pinned). It is idempotent: a second call finds
// nothing to remove and does not touch the counter.
//
// Keys: KEYS[1] hold, KEYS[2] counter, KEYS[3] expiry index. Args: ARGV[1] reservationID.
// Returns 1 if a unit was returned, 0 if the hold was already settled.
var releaseScript = redis.NewScript(`
local indexed = redis.call('ZREM', KEYS[3], ARGV[1])
local held    = redis.call('DEL', KEYS[1])
if indexed + held == 0 then
    return 0
end
redis.call('INCR', KEYS[2])
return 1
`)

// settleScript takes a hold out of the expiry index so the reaper can no longer
// return its unit. With ARGV[2] = "confirm" the hold key is deleted (sale is
// final); with "pin" it is kept without a TTL so reconciliation can still
// Release it once the payment outcome is known.
//
// Keys: KEYS[1] hold, KEYS[2] expiry index. Args: ARGV[1] reservationID, ARGV[2] mode.
// Returns 1 if the hold was still indexed, 0 otherwise (already reaped or settled).
var settleScript = redis.NewScript(`
local indexed = redis.call('ZREM', KEYS[2], ARGV[1])
if indexed == 0 then
    return 0
end
if ARGV[2] == 'confirm' then
    redis.call('DEL', KEYS[1])
else
    redis.call('PERSIST', KEYS[1])
end
return 1
`)

// reapScript returns up to ARGV[2] expired, unsettled holds to inventory.
//
// Keys: KEYS[1] expiry index, KEYS[2] counter. Args: ARGV[1] now (unix), ARGV[2] batch limit,
// ARGV[3] hold key prefix ("hold:{dropID}:"). Returns the number of units released.
var reapScript = redis.NewScript(`
local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
for _, rid in ipairs(expired) do
    redis.call('ZREM', KEYS[1], rid)
    redis.call('DEL', ARGV[3] .. rid)
    redis.call('INCR', KEYS[2])
end
return #expired
`)

// ReapBatchSize bounds how many expired holds one Reap call releases.
const ReapBatchSize = 1000

// Counter manages inventory for a single item within a drop using Redis.
type Counter struct {
	rdb    redis.UniversalClient
	dropID string
	itemID string
}

// New creates a Counter for the given drop and item.
func New(rdb redis.UniversalClient, dropID, itemID string) *Counter {
	return &Counter{rdb: rdb, dropID: dropID, itemID: itemID}
}

// counterKey returns the Redis key for the inventory counter.
func (c *Counter) counterKey() string {
	return fmt.Sprintf("inventory:{%s}:%s", c.dropID, c.itemID)
}

// holdKey returns the Redis key for a reservation hold. It shares the {dropID}
// hash tag with the counter key so both land in the same Redis Cluster slot,
// which the Lua scripts require.
func (c *Counter) holdKey(reservationID string) string {
	return fmt.Sprintf("hold:{%s}:%s", c.dropID, reservationID)
}

// indexKey returns the Redis key of the expiry index for this item's holds.
func (c *Counter) indexKey() string {
	return fmt.Sprintf("holds:{%s}:%s", c.dropID, c.itemID)
}

// Reserve atomically decrements the inventory counter and creates a TTL-based hold.
// Returns ErrSoldOut if no inventory remains. The hold will auto-expire after HoldTTL.
func (c *Counter) Reserve(ctx context.Context, reservationID, userID string) error {
	keys := []string{c.counterKey(), c.holdKey(reservationID), c.indexKey()}
	args := []any{int(HoldTTL.Seconds()), userID, reservationID, time.Now().Add(HoldTTL).Unix()}

	result, err := reserveScript.Run(ctx, c.rdb, keys, args...).Slice()
	if err != nil {
		return fmt.Errorf("inventory reserve script: %w", err)
	}

	if len(result) < 1 {
		return fmt.Errorf("unexpected script result length: %d", len(result))
	}

	// The script returns {status, label}; only the integer status is authoritative.
	if status, ok := result[0].(int64); !ok || status == 0 {
		if !ok {
			return fmt.Errorf("unexpected script status type: %T", result[0])
		}
		return ErrSoldOut
	}
	return nil
}

// Release returns a hold's unit to inventory. Safe to call repeatedly; only the
// first call after Reserve changes the counter.
func (c *Counter) Release(ctx context.Context, reservationID string) error {
	keys := []string{c.holdKey(reservationID), c.counterKey(), c.indexKey()}
	if err := releaseScript.Run(ctx, c.rdb, keys, reservationID).Err(); err != nil {
		return fmt.Errorf("inventory release script: %w", err)
	}
	return nil
}

// Confirm marks a hold as a completed sale so Reap never returns its unit.
func (c *Counter) Confirm(ctx context.Context, reservationID string) error {
	return c.settle(ctx, reservationID, "confirm")
}

// Pin keeps a unit consumed while the payment outcome is unknown; reconciliation
// later calls Confirm or Release.
func (c *Counter) Pin(ctx context.Context, reservationID string) error {
	return c.settle(ctx, reservationID, "pin")
}

func (c *Counter) settle(ctx context.Context, reservationID, mode string) error {
	keys := []string{c.holdKey(reservationID), c.indexKey()}
	if err := settleScript.Run(ctx, c.rdb, keys, reservationID, mode).Err(); err != nil {
		return fmt.Errorf("inventory settle script: %w", err)
	}
	return nil
}

// Reap returns up to ReapBatchSize expired, unsettled holds to inventory and
// reports how many it released. Run it on a short interval from a sweeper.
func (c *Counter) Reap(ctx context.Context) (int64, error) {
	prefix := fmt.Sprintf("hold:{%s}:", c.dropID)
	n, err := reapScript.Run(ctx, c.rdb, []string{c.indexKey(), c.counterKey()},
		time.Now().Unix(), ReapBatchSize, prefix).Int64()
	if err != nil {
		return 0, fmt.Errorf("inventory reap script: %w", err)
	}
	return n, nil
}

// Remaining returns the current available inventory count.
// This is a point-in-time read from the Redis leader; callers should not
// rely on this for correctness — only for display purposes.
func (c *Counter) Remaining(ctx context.Context) (int64, error) {
	val, err := c.rdb.Get(ctx, c.counterKey()).Int64()
	if errors.Is(err, redis.Nil) {
		// Key doesn't exist — either drop hasn't opened or all units are sold.
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("get inventory counter: %w", err)
	}
	if val < 0 {
		return 0, ErrNegativeInventory
	}
	return val, nil
}

// Seed initialises the inventory counter for a drop.
// Should be called during drop setup, not during the sale.
// If the key already exists and overwrite is false, Seed is a no-op.
func (c *Counter) Seed(ctx context.Context, units int64, overwrite bool) error {
	if units < 0 {
		return fmt.Errorf("units must be non-negative, got %d", units)
	}
	key := c.counterKey()
	if overwrite {
		return c.rdb.Set(ctx, key, units, 0).Err()
	}
	// SET NX — only set if not already present.
	if err := c.rdb.SetNX(ctx, key, units, 0).Err(); err != nil {
		return fmt.Errorf("seed inventory counter: %w", err)
	}
	return nil
}
