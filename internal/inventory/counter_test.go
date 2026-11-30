package inventory_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/bitturay/flash-sale-platform/internal/inventory"
	"github.com/redis/go-redis/v9"
)

// newTestRedis returns a Redis client pointed at a local test instance.
// Tests are skipped if Redis is not available.
func newTestRedis(t *testing.T) redis.UniversalClient {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("Redis not available at localhost:6379: %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

// cleanupKeys removes all keys created during a test.
func cleanupKeys(t *testing.T, rdb redis.UniversalClient, pattern string) {
	t.Helper()
	ctx := context.Background()
	keys, err := rdb.Keys(ctx, pattern).Result()
	if err != nil || len(keys) == 0 {
		return
	}
	rdb.Del(ctx, keys...)
}

// TestReserveSingleUnit verifies that a single successful reserve decrements the counter.
func TestReserveSingleUnit(t *testing.T) {
	rdb := newTestRedis(t)
	ctx := context.Background()

	dropID := "drop_test_1"
	itemID := "item_1"
	t.Cleanup(func() { cleanupKeys(t, rdb, fmt.Sprintf("*%s*", dropID)) })

	c := inventory.New(rdb, dropID, itemID)
	if err := c.Seed(ctx, 10, true); err != nil {
		t.Fatalf("Seed: %v", err)
	}

	if err := c.Reserve(ctx, "res_001", "user_A"); err != nil {
		t.Fatalf("Reserve: unexpected error: %v", err)
	}

	remaining, err := c.Remaining(ctx)
	if err != nil {
		t.Fatalf("Remaining: %v", err)
	}
	if remaining != 9 {
		t.Errorf("expected 9 remaining, got %d", remaining)
	}
}

// TestSoldOutReturnsError verifies that Reserve returns ErrSoldOut when inventory is 0.
func TestSoldOutReturnsError(t *testing.T) {
	rdb := newTestRedis(t)
	ctx := context.Background()

	dropID := "drop_test_2"
	itemID := "item_2"
	t.Cleanup(func() { cleanupKeys(t, rdb, fmt.Sprintf("*%s*", dropID)) })

	c := inventory.New(rdb, dropID, itemID)
	if err := c.Seed(ctx, 1, true); err != nil {
		t.Fatalf("Seed: %v", err)
	}

	// First reserve succeeds.
	if err := c.Reserve(ctx, "res_first", "user_A"); err != nil {
		t.Fatalf("first Reserve: %v", err)
	}

	// Second reserve should fail with ErrSoldOut.
	err := c.Reserve(ctx, "res_second", "user_B")
	if err == nil {
		t.Fatal("expected ErrSoldOut, got nil")
	}
	if err != inventory.ErrSoldOut {
		t.Errorf("expected ErrSoldOut, got: %v", err)
	}
}

// TestNoOversellUnderConcurrency is the core correctness test.
// It fires N goroutines simultaneously, all trying to reserve from a pool of M units.
// Exactly M reservations should succeed; the rest should return ErrSoldOut.
// The counter must never go negative.
func TestNoOversellUnderConcurrency(t *testing.T) {
	rdb := newTestRedis(t)
	ctx := context.Background()

	const inventory_units = 50
	const concurrent_users = 500

	dropID := "drop_test_concurrency"
	itemID := "item_conc"
	t.Cleanup(func() { cleanupKeys(t, rdb, fmt.Sprintf("*%s*", dropID)) })

	c := inventory.New(rdb, dropID, itemID)
	if err := c.Seed(ctx, inventory_units, true); err != nil {
		t.Fatalf("Seed: %v", err)
	}

	var (
		mu        sync.Mutex
		successes int
		soldOuts  int
		errors    []error
		wg        sync.WaitGroup
	)

	for i := 0; i < concurrent_users; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			resID := fmt.Sprintf("res_%04d", i)
			userID := fmt.Sprintf("user_%04d", i)
			err := c.Reserve(ctx, resID, userID)

			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				successes++
			case err == inventory.ErrSoldOut:
				soldOuts++
			default:
				errors = append(errors, err)
			}
		}(i)
	}
	wg.Wait()

	if len(errors) > 0 {
		t.Errorf("unexpected errors: %v", errors)
	}
	if successes != inventory_units {
		t.Errorf("expected exactly %d successful reservations, got %d", inventory_units, successes)
	}
	if successes+soldOuts != concurrent_users {
		t.Errorf("successes (%d) + sold outs (%d) should equal total attempts (%d)", successes, soldOuts, concurrent_users)
	}

	// The counter must be exactly 0, never negative.
	remaining, err := c.Remaining(ctx)
	if err != nil {
		t.Fatalf("Remaining after concurrency test: %v", err)
	}
	if remaining != 0 {
		t.Errorf("expected counter to be 0 after all units sold, got %d", remaining)
	}
}

// TestReleaseRestoresInventory verifies that releasing a hold puts the unit back.
func TestReleaseRestoresInventory(t *testing.T) {
	rdb := newTestRedis(t)
	ctx := context.Background()

	dropID := "drop_test_release"
	itemID := "item_rel"
	t.Cleanup(func() { cleanupKeys(t, rdb, fmt.Sprintf("*%s*", dropID)) })

	c := inventory.New(rdb, dropID, itemID)
	if err := c.Seed(ctx, 1, true); err != nil {
		t.Fatalf("Seed: %v", err)
	}

	// Reserve the only unit.
	if err := c.Reserve(ctx, "res_to_release", "user_A"); err != nil {
		t.Fatalf("Reserve: %v", err)
	}

	// Now sold out.
	if err := c.Reserve(ctx, "res_should_fail", "user_B"); err != inventory.ErrSoldOut {
		t.Fatalf("expected ErrSoldOut after sole unit reserved, got: %v", err)
	}

	// Release the hold.
	if err := c.Release(ctx, "res_to_release"); err != nil {
		t.Fatalf("Release: %v", err)
	}

	// Now available again.
	remaining, err := c.Remaining(ctx)
	if err != nil {
		t.Fatalf("Remaining: %v", err)
	}
	if remaining != 1 {
		t.Errorf("expected 1 unit after release, got %d", remaining)
	}
}

// TestReleaseIsIdempotent verifies that releasing an already-released hold is a no-op.
func TestReleaseIsIdempotent(t *testing.T) {
	rdb := newTestRedis(t)
	ctx := context.Background()

	dropID := "drop_test_idempotent"
	itemID := "item_idem"
	t.Cleanup(func() { cleanupKeys(t, rdb, fmt.Sprintf("*%s*", dropID)) })

	c := inventory.New(rdb, dropID, itemID)
	if err := c.Seed(ctx, 5, true); err != nil {
		t.Fatalf("Seed: %v", err)
	}

	if err := c.Reserve(ctx, "res_idem", "user_A"); err != nil {
		t.Fatalf("Reserve: %v", err)
	}

	// Release once.
	if err := c.Release(ctx, "res_idem"); err != nil {
		t.Fatalf("first Release: %v", err)
	}

	// Release again — should not error or double-increment.
	if err := c.Release(ctx, "res_idem"); err != nil {
		t.Fatalf("second Release (idempotent): %v", err)
	}

	remaining, err := c.Remaining(ctx)
	if err != nil {
		t.Fatalf("Remaining: %v", err)
	}
	// Should be 5 (original) — released once, not twice.
	if remaining != 5 {
		t.Errorf("expected 5 after idempotent double-release, got %d", remaining)
	}
}

// expireHold backdates a hold in the expiry index so Reap treats it as expired.
func expireHold(t *testing.T, rdb redis.UniversalClient, dropID, itemID, reservationID string) {
	t.Helper()
	idx := fmt.Sprintf("holds:{%s}:%s", dropID, itemID)
	if err := rdb.ZAdd(context.Background(), idx, redis.Z{Score: 1, Member: reservationID}).Err(); err != nil {
		t.Fatalf("backdate hold: %v", err)
	}
}

// TestReapReturnsExpiredHolds verifies that an expired, unsettled hold is returned exactly once.
func TestReapReturnsExpiredHolds(t *testing.T) {
	rdb := newTestRedis(t)
	ctx := context.Background()
	dropID, itemID := "drop_test_reap", "item_1"
	t.Cleanup(func() { cleanupKeys(t, rdb, fmt.Sprintf("*%s*", dropID)) })

	c := inventory.New(rdb, dropID, itemID)
	if err := c.Seed(ctx, 5, true); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	if err := c.Reserve(ctx, "res_exp", "user_A"); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	expireHold(t, rdb, dropID, itemID, "res_exp")

	for i := 0; i < 2; i++ {
		if _, err := c.Reap(ctx); err != nil {
			t.Fatalf("Reap: %v", err)
		}
	}
	if remaining, _ := c.Remaining(ctx); remaining != 5 {
		t.Errorf("expected 5 remaining after reap, got %d", remaining)
	}
}

// TestSettledHoldsAreNeverReaped verifies Confirm and Pin keep the unit consumed.
func TestSettledHoldsAreNeverReaped(t *testing.T) {
	rdb := newTestRedis(t)
	ctx := context.Background()
	dropID, itemID := "drop_test_settle", "item_1"
	t.Cleanup(func() { cleanupKeys(t, rdb, fmt.Sprintf("*%s*", dropID)) })

	c := inventory.New(rdb, dropID, itemID)
	if err := c.Seed(ctx, 5, true); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	for _, id := range []string{"res_paid", "res_unknown"} {
		if err := c.Reserve(ctx, id, "user_A"); err != nil {
			t.Fatalf("Reserve: %v", err)
		}
	}
	if err := c.Confirm(ctx, "res_paid"); err != nil {
		t.Fatalf("Confirm: %v", err)
	}
	if err := c.Pin(ctx, "res_unknown"); err != nil {
		t.Fatalf("Pin: %v", err)
	}
	expireHold(t, rdb, dropID, itemID, "res_paid")
	expireHold(t, rdb, dropID, itemID, "res_unknown")
	// Backdating re-indexes them, so settle again to model the real ordering.
	_ = c.Confirm(ctx, "res_paid")
	_ = c.Pin(ctx, "res_unknown")

	if _, err := c.Reap(ctx); err != nil {
		t.Fatalf("Reap: %v", err)
	}
	if remaining, _ := c.Remaining(ctx); remaining != 3 {
		t.Errorf("expected 3 remaining, got %d", remaining)
	}

	// Reconciliation finds no charge for the pinned hold and releases it.
	if err := c.Release(ctx, "res_unknown"); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if remaining, _ := c.Remaining(ctx); remaining != 4 {
		t.Errorf("expected 4 remaining after releasing pinned hold, got %d", remaining)
	}
}
