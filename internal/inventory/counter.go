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

// reserveScript atomically:
//  1. Reads the current inventory counter for the item.
//  2. If counter > 0: decrements it and sets a TTL-based hold for the reservation.
//  3. If counter <= 0: returns 0 (sold out).
//
// Keys:
//
//	KEYS[1] = inventory counter key, e.g. "inventory:{dropID}:{itemID}"
//	KEYS[2] = hold key, e.g. "hold:{reservationID}"
//
// Args:
//
//	ARGV[1] = hold TTL in seconds
//	ARGV[2] = userID (stored as the hold value for audit)
//
// Returns:
//
//	{1, "OK"} on success
//	{0, "SOLD_OUT"} when count is zero
var reserveScript = redis.NewScript(`
local counter_key = KEYS[1]
local hold_key    = KEYS[2]
local ttl         = tonumber(ARGV[1])
local user_id     = ARGV[2]

local count = tonumber(redis.call('GET', counter_key))
if count == nil or count <= 0 then
    return {0, "SOLD_OUT"}
end

redis.call('DECR', counter_key)
redis.call('SETEX', hold_key, ttl, user_id)
return {1, "OK"}
`)

// releaseScript atomically releases a hold and increments the inventory counter.
// It first checks whether the hold key still exists to avoid double-incrementing
// (e.g., if the TTL already fired and a keyspace notification handler already released it).
//
// Keys:
//
//	KEYS[1] = hold key, e.g. "hold:{reservationID}"
//	KEYS[2] = inventory counter key, e.g. "inventory:{dropID}:{itemID}"
//
// Returns:
//
//	1 if hold was found and released (counter incremented)
//	0 if hold was already gone (no-op; counter not touched)
var releaseScript = redis.NewScript(`
local hold_key    = KEYS[1]
local counter_key = KEYS[2]

local exists = redis.call('EXISTS', hold_key)
if exists == 0 then
    return 0
end

redis.call('DEL', hold_key)
redis.call('INCR', counter_key)
return 1
`)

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

// holdKey returns the Redis key for a reservation hold.
func holdKey(reservationID string) string {
	return fmt.Sprintf("hold:%s", reservationID)
}

// Reserve atomically decrements the inventory counter and creates a TTL-based hold.
// Returns ErrSoldOut if no inventory remains. The hold will auto-expire after HoldTTL.
func (c *Counter) Reserve(ctx context.Context, reservationID, userID string) error {
	keys := []string{c.counterKey(), holdKey(reservationID)}
	args := []any{int(HoldTTL.Seconds()), userID}

	result, err := reserveScript.Run(ctx, c.rdb, keys, args...).Int64Slice()
	if err != nil {
		return fmt.Errorf("inventory reserve script: %w", err)
	}

	if len(result) < 1 {
		return fmt.Errorf("unexpected script result length: %d", len(result))
	}

	if result[0] == 0 {
		return ErrSoldOut
	}
	return nil
}

// Release releases a hold and returns the unit to the available inventory.
// It is safe to call multiple times; subsequent calls are no-ops (hold already gone).
func (c *Counter) Release(ctx context.Context, reservationID string) error {
	keys := []string{holdKey(reservationID), c.counterKey()}

	released, err := releaseScript.Run(ctx, c.rdb, keys).Int64()
	if err != nil {
		return fmt.Errorf("inventory release script: %w", err)
	}

	if released == 0 {
		// Hold was already gone (TTL fired or concurrent release). This is expected;
		// the keyspace notification handler may have already released it.
		return nil
	}
	return nil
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
	ok, err := c.rdb.SetNX(ctx, key, units, 0).Result()
	if err != nil {
		return fmt.Errorf("seed inventory counter: %w", err)
	}
	if !ok {
		// Key already existed; this is fine.
		return nil
	}
	return nil
}
