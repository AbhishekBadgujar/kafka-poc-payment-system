// Package consumer implements the consumer side of the pipeline.
// Like producer, it's exposed as Run(ctx, opts) so the top-level
// CLI can invoke it as a library.
package consumer

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/AbhishekBadgujar/kafka-poc-payment-system/internals/config"
	"github.com/AbhishekBadgujar/kafka-poc-payment-system/internals/payment"
	"github.com/segmentio/kafka-go"
)

// Options controls consumer behavior at runtime.
type Options struct {
	ID      string        // shown in logs; lets you tell instances apart
	Group   string        // consumer group ID (override the default if needed)
	Latency time.Duration // simulated processing latency per message
}

// Run joins the consumer group and processes messages until ctx is cancelled.
//
// Demonstrates:
//   - Consumer group membership (multiple instances share partitions).
//   - MANUAL offset commits AFTER successful processing (at-least-once).
//   - Idempotent processing via ProcessedStore.
//   - Partition awareness — logs show which partition each msg came from.
//   - Graceful shutdown that commits offsets before exiting (via Reader.Close).
func Run(ctx context.Context, opts Options) error {
	logger := log.New(os.Stdout, "["+opts.ID+"] ", log.LstdFlags)

	groupID := opts.Group
	if groupID == "" {
		groupID = config.ConsumerGroup
	}

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{config.Broker},
		GroupID: groupID,
		Topic:   config.Topic,

		// CommitInterval=0 disables auto-commit. We commit manually
		// after each successful process. This is the path that gives
		// us at-least-once: duplicates possible, loss impossible.
		CommitInterval: 0,

		// Only used the first time this group runs (no committed
		// offset yet). FirstOffset = start from the beginning.
		StartOffset: kafka.FirstOffset,

		// Fetch tuning.
		MinBytes: 1,
		MaxBytes: 10 * 1024 * 1024,
		MaxWait:  500 * time.Millisecond,

		// Failure detection. SessionTimeout is how long the coordinator
		// waits before declaring this consumer dead. Lower = faster
		// rebalance on crash, but more rebalance churn on hiccups.
		SessionTimeout:    10 * time.Second,
		RebalanceTimeout:  10 * time.Second,
		HeartbeatInterval: 3 * time.Second,

		Logger:      log.New(os.Stdout, "["+opts.ID+"-kafka] ", log.LstdFlags),
		ErrorLogger: log.New(os.Stderr, "["+opts.ID+"-err] ", log.LstdFlags),
	})
	defer func() {
		logger.Println("closing reader (final offsets get committed here)")
		if err := r.Close(); err != nil {
			logger.Printf("close error: %v", err)
		}
	}()

	processed := NewProcessedStore()
	var processedCount, duplicateCount int

	logger.Printf("started · group=%s · processing latency=%v",
		groupID, opts.Latency)

	for {
		// FetchMessage gives us a message WITHOUT committing.
		// Compare to ReadMessage which auto-commits — we don't want that.
		msg, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				logger.Printf("stats: processed=%d duplicates=%d",
					processedCount, duplicateCount)
				return nil
			}
			logger.Printf("fetch error: %v", err)
			continue
		}

		ev, err := payment.Unmarshal(msg.Value)
		if err != nil {
			logger.Printf("decode error partition=%d offset=%d: %v",
				msg.Partition, msg.Offset, err)
			// Commit anyway so we don't loop forever on a poison message.
			// Production: route to a dead-letter topic instead.
			_ = r.CommitMessages(ctx, msg)
			continue
		}

		// Idempotency check protects us from duplicates that arrive
		// after a crash + restart cycle.
		if !processed.MarkIfNew(ev.PaymentID) {
			duplicateCount++
			logger.Printf("DUPLICATE  partition=%d offset=%d payment=%s",
				msg.Partition, msg.Offset, ev.PaymentID)
		} else {
			// Simulate real work — DB write, API call, etc.
			time.Sleep(opts.Latency)
			processedCount++
			logger.Printf("processed  partition=%d offset=%d payment=%s user=%s amount=%d",
				msg.Partition, msg.Offset, ev.PaymentID, ev.UserID, ev.Amount)
		}

		// COMMIT AFTER PROCESSING. If we crash before this line,
		// the next consumer to own this partition reprocesses
		// the message — that's the at-least-once guarantee.
		if err := r.CommitMessages(ctx, msg); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			logger.Printf("commit error: %v", err)
		}
	}
}
