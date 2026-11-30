package reservation_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bitturay/flash-sale-platform/internal/inventory"
	"github.com/bitturay/flash-sale-platform/internal/order"
	"github.com/bitturay/flash-sale-platform/internal/reservation"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

// ─── Mock PSP ───

type mockPSP struct {
	chargeErr    error
	chargeResult reservation.ChargeResult
}

func (m *mockPSP) Charge(_ context.Context, _ reservation.ChargeRequest) (reservation.ChargeResult, error) {
	return m.chargeResult, m.chargeErr
}

// ─── Test helpers ───

func newTestRedis(t *testing.T) redis.UniversalClient {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Skipf("Redis not available: %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func newTestPublisher(t *testing.T) *order.Publisher {
	t.Helper()
	// Use a writer that connects to a local Kafka; if unavailable, skip.
	conn, err := kafka.DialLeader(context.Background(), "tcp", "localhost:9092", order.TopicOrderCreated, 0)
	if err != nil {
		t.Skip("Kafka not available at localhost:9092")
	}
	_ = conn.Close()
	return order.NewPublisher([]string{"localhost:9092"})
}

func newReservationRequest() reservation.ReservationRequest {
	return reservation.ReservationRequest{
		UserID:         "user_" + uuid.New().String(),
		DropID:         "drop_test",
		ItemID:         "item_test",
		IdempotencyKey: uuid.New().String(),
		PaymentToken:   "tok_" + uuid.New().String(),
		AmountCents:    7500,
		Currency:       "USD",
	}
}

// ─── Tests ───

func TestReserveSuccess(t *testing.T) {
	rdb := newTestRedis(t)
	pub := newTestPublisher(t)
	ctx := context.Background()

	dropID := "drop_svc_test_1"
	itemID := "item_svc_1"
	t.Cleanup(func() {
		rdb.Del(ctx, "inventory:{"+dropID+"}:"+itemID)
	})

	inv := inventory.New(rdb, dropID, itemID)
	_ = inv.Seed(ctx, 10, true)

	psp := &mockPSP{
		chargeResult: reservation.ChargeResult{
			ChargeID:  "ch_" + uuid.New().String(),
			Status:    "succeeded",
			CreatedAt: time.Now(),
		},
	}

	req := newReservationRequest()
	req.DropID = dropID
	req.ItemID = itemID

	svc := reservation.New(inv, psp, pub)
	result, err := svc.Reserve(ctx, req)
	if err != nil {
		t.Fatalf("Reserve: unexpected error: %v", err)
	}
	if result.ReservationID == "" {
		t.Error("expected non-empty ReservationID")
	}
	if result.PSPChargeID == "" {
		t.Error("expected non-empty PSPChargeID")
	}
	if result.Status != "confirmed" {
		t.Errorf("expected status 'confirmed', got '%s'", result.Status)
	}

	remaining, _ := inv.Remaining(ctx)
	if remaining != 9 {
		t.Errorf("expected 9 remaining after one reservation, got %d", remaining)
	}
}

func TestReserveSoldOut(t *testing.T) {
	rdb := newTestRedis(t)
	pub := newTestPublisher(t)
	ctx := context.Background()

	dropID := "drop_svc_soldout"
	itemID := "item_svc_so"
	t.Cleanup(func() {
		rdb.Del(ctx, "inventory:{"+dropID+"}:"+itemID)
	})

	inv := inventory.New(rdb, dropID, itemID)
	_ = inv.Seed(ctx, 0, true) // Seed with 0 — already sold out.

	psp := &mockPSP{}
	svc := reservation.New(inv, psp, pub)

	req := newReservationRequest()
	req.DropID = dropID
	req.ItemID = itemID

	_, err := svc.Reserve(ctx, req)
	if !errors.Is(err, reservation.ErrSoldOut) {
		t.Errorf("expected ErrSoldOut, got: %v", err)
	}
}

func TestReserveReleasesHoldOnPaymentFailure(t *testing.T) {
	rdb := newTestRedis(t)
	pub := newTestPublisher(t)
	ctx := context.Background()

	dropID := "drop_svc_payfail"
	itemID := "item_svc_pf"
	t.Cleanup(func() {
		rdb.Del(ctx, "inventory:{"+dropID+"}:"+itemID)
	})

	inv := inventory.New(rdb, dropID, itemID)
	_ = inv.Seed(ctx, 5, true)

	psp := &mockPSP{
		chargeErr: errors.New("card declined"),
	}
	svc := reservation.New(inv, psp, pub)

	req := newReservationRequest()
	req.DropID = dropID
	req.ItemID = itemID

	_, err := svc.Reserve(ctx, req)
	if !errors.Is(err, reservation.ErrPaymentFailed) {
		t.Errorf("expected ErrPaymentFailed, got: %v", err)
	}

	// Inventory must be restored — hold should have been released on payment failure.
	// Allow a brief moment for the deferred release to execute.
	remaining, _ := inv.Remaining(ctx)
	if remaining != 5 {
		t.Errorf("expected inventory restored to 5 after payment failure, got %d", remaining)
	}
}

func TestReserveValidationErrors(t *testing.T) {
	rdb := newTestRedis(t)
	pub := newTestPublisher(t)
	ctx := context.Background()

	inv := inventory.New(rdb, "drop_x", "item_x")
	psp := &mockPSP{}
	svc := reservation.New(inv, psp, pub)

	tests := []struct {
		name    string
		mutate  func(r *reservation.ReservationRequest)
	}{
		{"missing user_id", func(r *reservation.ReservationRequest) { r.UserID = "" }},
		{"missing drop_id", func(r *reservation.ReservationRequest) { r.DropID = "" }},
		{"missing item_id", func(r *reservation.ReservationRequest) { r.ItemID = "" }},
		{"missing idempotency_key", func(r *reservation.ReservationRequest) { r.IdempotencyKey = "" }},
		{"missing payment_token", func(r *reservation.ReservationRequest) { r.PaymentToken = "" }},
		{"zero amount", func(r *reservation.ReservationRequest) { r.AmountCents = 0 }},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := newReservationRequest()
			tc.mutate(&req)
			_, err := svc.Reserve(ctx, req)
			if !errors.Is(err, reservation.ErrInvalidRequest) {
				t.Errorf("expected ErrInvalidRequest, got: %v", err)
			}
		})
	}
}
