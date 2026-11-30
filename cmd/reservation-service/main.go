// Package main is the entrypoint for the Reservation Service.
// This service sits behind the API gateway and is the hot path for reservations:
//   - Validates the entry token from the virtual waiting room
//   - Checks idempotency (returns cached result for duplicate requests)
//   - Calls the inventory counter (Redis Lua DECR)
//   - Charges via PSP
//   - Publishes the order.created event to Kafka
//
// It does NOT write to PostgreSQL — that is the Order Worker's responsibility.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/bitturay/flash-sale-platform/internal/inventory"
	"github.com/bitturay/flash-sale-platform/internal/middleware"
	"github.com/bitturay/flash-sale-platform/internal/order"
	"github.com/bitturay/flash-sale-platform/internal/reservation"
	"github.com/redis/go-redis/v9"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := loadConfig()
	if err != nil {
		slog.Error("failed to load config", "error", err)
		os.Exit(1)
	}

	// ─── Redis ───
	rdb := redis.NewUniversalClient(&redis.UniversalOptions{
		Addrs:        cfg.RedisAddrs,
		PoolSize:     cfg.RedisPoolSize,
		MinIdleConns: cfg.RedisPoolSize / 4,
		DialTimeout:  500 * time.Millisecond,
		ReadTimeout:  100 * time.Millisecond,
		WriteTimeout: 100 * time.Millisecond,
	})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		slog.Error("redis ping failed", "error", err)
		os.Exit(1)
	}
	defer rdb.Close()

	// ─── Kafka Publisher ───
	pub := order.NewPublisher(cfg.KafkaBrokers)
	defer pub.Close()

	// ─── Idempotency Store ───
	idempStore := middleware.NewIdempotencyStore(rdb)

	// ─── HTTP Server ───
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", healthzHandler)
	mux.HandleFunc("POST /reserve", makeReserveHandler(rdb, pub, cfg))

	// Apply idempotency middleware to all POST routes.
	handler := middleware.IdempotencyMiddleware(idempStore)(mux)

	srv := &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      handler,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// ─── Graceful Shutdown ───
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		slog.Info("reservation service starting", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("server error", "error", err)
			os.Exit(1)
		}
	}()

	<-quit
	slog.Info("shutting down gracefully...")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		slog.Error("server shutdown error", "error", err)
	}
}

// makeReserveHandler wires together the inventory, PSP, and Kafka publisher
// into the /reserve endpoint handler.
func makeReserveHandler(rdb redis.UniversalClient, pub *order.Publisher, cfg *config) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		start := time.Now()

		var req struct {
			UserID         string `json:"user_id"`
			DropID         string `json:"drop_id"`
			ItemID         string `json:"item_id"`
			IdempotencyKey string `json:"idempotency_key"`
			PaymentToken   string `json:"payment_token"`
			AmountCents    int64  `json:"amount_cents"`
			Currency       string `json:"currency"`
		}

		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request body"})
			return
		}

		// Build inventory counter for this drop + item.
		inv := inventory.New(rdb, req.DropID, req.ItemID)

		// In production, PSPClient would be a real Stripe/Braintree/Adyen SDK wrapper.
		// Here we use a stub — replace with the real implementation.
		psp := &stubPSP{}

		svc := reservation.New(inv, psp, pub)

		result, err := svc.Reserve(ctx, reservation.ReservationRequest{
			UserID:         req.UserID,
			DropID:         req.DropID,
			ItemID:         req.ItemID,
			IdempotencyKey: req.IdempotencyKey,
			PaymentToken:   req.PaymentToken,
			AmountCents:    req.AmountCents,
			Currency:       req.Currency,
		})

		latencyMs := time.Since(start).Milliseconds()

		if err != nil {
			slog.Error("reservation failed",
				"user_id", req.UserID,
				"drop_id", req.DropID,
				"error", err.Error(),
				"latency_ms", latencyMs,
			)

			switch {
			case errors.Is(err, reservation.ErrSoldOut):
				writeJSON(w, http.StatusGone, map[string]string{"error": "sold_out"})
			case errors.Is(err, reservation.ErrInvalidRequest):
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			case errors.Is(err, reservation.ErrPaymentFailed):
				writeJSON(w, http.StatusPaymentRequired, map[string]string{"error": "payment_failed"})
			case errors.Is(err, reservation.ErrPaymentUnknown):
				// Payment outcome unknown (PSP timeout). Reservation is in a pending state.
				// User is told their reservation is processing; reconciliation will resolve.
				writeJSON(w, http.StatusAccepted, map[string]string{
					"status":  "payment_pending",
					"message": "Your reservation is being processed. You will receive confirmation shortly.",
				})
			default:
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal_error"})
			}
			return
		}

		slog.Info("reservation confirmed",
			"user_id", req.UserID,
			"drop_id", req.DropID,
			"reservation_id", result.ReservationID,
			"psp_charge_id", result.PSPChargeID,
			"latency_ms", latencyMs,
		)

		writeJSON(w, http.StatusCreated, map[string]any{
			"reservation_id": result.ReservationID,
			"psp_charge_id":  result.PSPChargeID,
			"status":         result.Status,
			"confirmed_at":   result.ConfirmedAt,
		})
	}
}

func healthzHandler(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// ─── Configuration ───

type config struct {
	Port          string
	RedisAddrs    []string
	RedisPoolSize int
	KafkaBrokers  []string
}

func loadConfig() (*config, error) {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		return nil, fmt.Errorf("REDIS_ADDR is required")
	}

	kafkaBrokers := os.Getenv("KAFKA_BROKERS")
	if kafkaBrokers == "" {
		return nil, fmt.Errorf("KAFKA_BROKERS is required")
	}

	return &config{
		Port:          port,
		RedisAddrs:    []string{redisAddr},
		RedisPoolSize: 100,
		KafkaBrokers:  []string{kafkaBrokers},
	}, nil
}

// ─── Stub PSP (replace with real SDK in production) ───

type stubPSP struct{}

func (s *stubPSP) Charge(_ context.Context, req reservation.ChargeRequest) (reservation.ChargeResult, error) {
	// In production: call Stripe/Braintree/Adyen SDK here.
	// The idempotency key must be passed to the PSP SDK.
	return reservation.ChargeResult{
		ChargeID:  "ch_stub_" + req.IdempotencyKey[:8],
		Status:    "succeeded",
		CreatedAt: time.Now().UTC(),
	}, nil
}
