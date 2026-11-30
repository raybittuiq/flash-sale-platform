// Package middleware provides HTTP middleware for the reservation service.
package middleware

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// IdempotencyKeyHeader is the HTTP header name for the idempotency key.
	IdempotencyKeyHeader = "X-Idempotency-Key"

	// idempotencyKeyPrefix is the Redis key prefix for idempotency records.
	idempotencyKeyPrefix = "idempotency:"

	// idempotencyTTL is how long idempotency records are retained.
	idempotencyTTL = 24 * time.Hour

	// idempotencyLockTTL is the duration of the in-flight processing lock.
	idempotencyLockTTL = 30 * time.Second
)

// idempotencyStatus tracks the state of an idempotency key.
type idempotencyStatus string

const (
	statusProcessing idempotencyStatus = "processing"
	statusCompleted  idempotencyStatus = "completed"
)

// idempotencyRecord is stored in Redis for each seen idempotency key.
type idempotencyRecord struct {
	Status         idempotencyStatus `json:"status"`
	HTTPStatusCode int               `json:"http_status_code,omitempty"`
	Body           json.RawMessage   `json:"body,omitempty"`
	CreatedAt      time.Time         `json:"created_at"`
}

// IdempotencyStore manages idempotency keys in Redis.
type IdempotencyStore struct {
	rdb redis.UniversalClient
}

// NewIdempotencyStore creates a new IdempotencyStore.
func NewIdempotencyStore(rdb redis.UniversalClient) *IdempotencyStore {
	return &IdempotencyStore{rdb: rdb}
}

var (
	// ErrKeyInFlight is returned when another request with the same key is being processed.
	ErrKeyInFlight = errors.New("idempotency key in flight: another request is being processed")

	// ErrInvalidKey is returned when the idempotency key is missing or malformed.
	ErrInvalidKey = errors.New("missing or invalid X-Idempotency-Key header")
)

// redisKey returns the Redis key for an idempotency key string.
func (s *IdempotencyStore) redisKey(key string) string {
	return idempotencyKeyPrefix + key
}

// AcquireLock attempts to claim an idempotency key for processing.
// Returns the existing cached response if the key was already processed,
// ErrKeyInFlight if another request is currently processing it,
// or nil if this caller successfully acquired the lock (proceed with processing).
func (s *IdempotencyStore) AcquireLock(ctx context.Context, key string) (*idempotencyRecord, error) {
	rkey := s.redisKey(key)

	// Try to get existing record first.
	existing, err := s.rdb.Get(ctx, rkey).Bytes()
	if err == nil {
		// Key exists — deserialise and return.
		var rec idempotencyRecord
		if err := json.Unmarshal(existing, &rec); err != nil {
			return nil, fmt.Errorf("deserialise idempotency record: %w", err)
		}
		return &rec, nil
	}
	if !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("redis GET idempotency: %w", err)
	}

	// Key does not exist. Attempt to acquire the lock with SET NX.
	lock := &idempotencyRecord{
		Status:    statusProcessing,
		CreatedAt: time.Now().UTC(),
	}
	lockBytes, _ := json.Marshal(lock)

	ok, err := s.rdb.SetNX(ctx, rkey, lockBytes, idempotencyLockTTL).Result()
	if err != nil {
		return nil, fmt.Errorf("redis SETNX idempotency lock: %w", err)
	}
	if !ok {
		// Another goroutine/pod won the race. Return in-flight error.
		return nil, ErrKeyInFlight
	}

	// Lock acquired — caller should process and then call Complete or Fail.
	return nil, nil
}

// Complete stores the successful response for an idempotency key.
func (s *IdempotencyStore) Complete(ctx context.Context, key string, statusCode int, body json.RawMessage) error {
	rec := &idempotencyRecord{
		Status:         statusCompleted,
		HTTPStatusCode: statusCode,
		Body:           body,
		CreatedAt:      time.Now().UTC(),
	}
	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal idempotency record: %w", err)
	}
	return s.rdb.Set(ctx, s.redisKey(key), data, idempotencyTTL).Err()
}

// Fail removes the idempotency lock so the key can be retried.
// Called when processing fails and the caller should be allowed to retry.
func (s *IdempotencyStore) Fail(ctx context.Context, key string) error {
	return s.rdb.Del(ctx, s.redisKey(key)).Err()
}

// captureResponseWriter is a ResponseWriter that captures the status and body.
type captureResponseWriter struct {
	http.ResponseWriter
	statusCode int
	body       []byte
}

func (c *captureResponseWriter) WriteHeader(statusCode int) {
	c.statusCode = statusCode
	c.ResponseWriter.WriteHeader(statusCode)
}

func (c *captureResponseWriter) Write(b []byte) (int, error) {
	c.body = append(c.body, b...)
	return c.ResponseWriter.Write(b)
}

// IdempotencyMiddleware returns an HTTP middleware that enforces idempotency
// on POST requests that include an X-Idempotency-Key header.
//
// Behaviour:
//   - If the key has been processed: return the cached response immediately.
//   - If the key is in-flight: return 409 Conflict (client should retry after 1s).
//   - If the key is new: process and cache the response for future retries.
func IdempotencyMiddleware(store *IdempotencyStore) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost {
				next.ServeHTTP(w, r)
				return
			}

			key := r.Header.Get(IdempotencyKeyHeader)
			if key == "" {
				http.Error(w, ErrInvalidKey.Error(), http.StatusBadRequest)
				return
			}

			ctx := r.Context()

			rec, err := store.AcquireLock(ctx, key)
			if err != nil {
				if errors.Is(err, ErrKeyInFlight) {
					w.Header().Set("Retry-After", "1")
					http.Error(w, "request in progress, retry after 1s", http.StatusConflict)
					return
				}
				http.Error(w, "internal error", http.StatusInternalServerError)
				return
			}

			// Cached response found — replay it.
			if rec != nil {
				if rec.Status == statusProcessing {
					// Stale lock (processing pod crashed). Allow retry.
					_ = store.Fail(ctx, key)
				} else {
					w.Header().Set("X-Idempotent-Replayed", "true")
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(rec.HTTPStatusCode)
					_, _ = w.Write(rec.Body)
					return
				}
			}

			// No cached response — process and capture.
			capture := &captureResponseWriter{ResponseWriter: w, statusCode: http.StatusOK}
			next.ServeHTTP(capture, r)

			// Store the result if the request succeeded.
			if capture.statusCode < 500 {
				_ = store.Complete(ctx, key, capture.statusCode, json.RawMessage(capture.body))
			} else {
				// Server error — allow the client to retry with the same key.
				_ = store.Fail(ctx, key)
			}
		})
	}
}
