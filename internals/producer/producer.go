// Package producer implements the producer side of the pipeline.
// It's structured as a Run(ctx, opts) function so the top-level
// command dispatcher can call it like any other library.
package producer

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strconv"
	"time"

	"github.com/AbhishekBadgujar/kafka-poc-payment-system/internals/config"

	"github.com/AbhishekBadgujar/kafka-poc-payment-system/internals/payment"

	"github.com/segmentio/kafka-go"
)

// Options controls producer behavior at runtime.
type Options struct {
	Rate  int // events per second
	Users int // distinct user IDs to cycle through
}

// Run produces synthetic payment events until ctx is cancelled.
//
// Demonstrates:
//   - Key-based hash partitioning so events for the same user
//     always land on the same partition (preserving per-user order).
//   - acks=all durability (RequireAll).
//   - Batching for throughput (BatchSize + BatchTimeout).
func Run(ctx context.Context, opts Options) error {
	logger := log.New(os.Stdout, "[producer] ", log.LstdFlags)

	w := &kafka.Writer{
		Addr:  kafka.TCP(config.Broker),
		Topic: config.Topic,

		// Hash balancer: hash(key) % partition_count. Without a key
		// this would round-robin instead. The hash is what gives us
		// "same user → same partition → ordered for that user."
		Balancer: &kafka.Hash{},

		// acks=all — leader waits for all in-sync replicas before
		// acknowledging. Strongest durability setting.
		RequiredAcks: kafka.RequireAll,

		// Batch tuning. The writer buffers messages and flushes when
		// either BatchSize messages are queued or BatchTimeout elapses.
		// These are the throughput knobs (batch.size + linger.ms in
		// the Java client).
		BatchSize:    100,
		BatchTimeout: 10 * time.Millisecond,

		// Retry transient errors before giving up.
		MaxAttempts: 5,

		Logger: log.New(os.Stdout, "[producer-kafka] ", log.LstdFlags),
	}
	defer func() {
		logger.Println("closing writer, flushing buffered batches...")
		if err := w.Close(); err != nil {
			logger.Printf("close error: %v", err)
		}
	}()

	interval := time.Second / time.Duration(opts.Rate)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	var seq int64

	logger.Printf("started · %d events/sec across %d users", opts.Rate, opts.Users)

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			seq++
			userID := "user_" + strconv.Itoa(rng.Intn(opts.Users))
			ev := payment.Event{
				PaymentID: fmt.Sprintf("pay_%d_%d", time.Now().UnixNano(), seq),
				UserID:    userID,
				Amount:    int64(100 + rng.Intn(9900)),
				Currency:  "USD",
				CreatedAt: time.Now().UTC(),
			}
			payload, err := ev.Marshal()
			if err != nil {
				logger.Printf("marshal error: %v", err)
				continue
			}

			// KEY drives partitioning. VALUE is the actual data.
			// Kafka treats VALUE as opaque bytes — it doesn't parse JSON.
			msg := kafka.Message{
				Key:   []byte(userID),
				Value: payload,
			}

			if err := w.WriteMessages(ctx, msg); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				logger.Printf("write error: %v", err)
				continue
			}
			logger.Printf("sent  payment=%s user=%s amount=%d",
				ev.PaymentID, ev.UserID, ev.Amount)
		}
	}
}
