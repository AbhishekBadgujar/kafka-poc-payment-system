// Package monitor periodically reports consumer-group lag.
//
// Lag = (high water mark of partition) - (committed offset for group).
// It's the single most important operational signal: low lag means
// consumers are keeping up, growing lag means they aren't.
package monitor

import (
	"context"
	"fmt"
	"log"
	"sort"
	"time"

	"github.com/AbhishekBadgujar/kafka-poc-payment-system/internals/config"

	"github.com/segmentio/kafka-go"
)

// Options controls how often the monitor refreshes.
type Options struct {
	Group    string
	Interval time.Duration
}

// Run prints a per-partition lag table every opts.Interval until ctx is cancelled.
func Run(ctx context.Context, opts Options) error {
	group := opts.Group
	if group == "" {
		group = config.ConsumerGroup
	}

	conn, err := kafka.Dial("tcp", config.Broker)
	if err != nil {
		return fmt.Errorf("dial broker: %w", err)
	}
	defer conn.Close()

	ticker := time.NewTicker(opts.Interval)
	defer ticker.Stop()

	fmt.Printf("Monitoring group=%s topic=%s (refresh %v)\n",
		group, config.Topic, opts.Interval)
	fmt.Println("Ctrl-C to exit.")

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := printLag(ctx, group); err != nil {
				log.Printf("lag query error: %v", err)
			}
		}
	}
}

func printLag(ctx context.Context, group string) error {
	// Fetch partition metadata so we know how many partitions exist.
	conn, err := kafka.Dial("tcp", config.Broker)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	partitions, err := conn.ReadPartitions(config.Topic)
	if err != nil {
		return fmt.Errorf("read partitions: %w", err)
	}
	sort.Slice(partitions, func(i, j int) bool {
		return partitions[i].ID < partitions[j].ID
	})

	fmt.Printf("\n=== %s ===\n", time.Now().Format("15:04:05"))
	fmt.Printf("%-9s %-15s %-15s %-8s\n", "Partition", "Committed", "HighWaterMark", "Lag")
	fmt.Println("---------------------------------------------------")

	var totalLag int64
	for _, p := range partitions {
		hwm, err := highWaterMark(ctx, p.ID)
		if err != nil {
			fmt.Printf("%-9d <hwm error: %v>\n", p.ID, err)
			continue
		}
		committed, err := committedOffset(ctx, group, p.ID)
		if err != nil {
			fmt.Printf("%-9d <commit error: %v>\n", p.ID, err)
			continue
		}
		if committed < 0 {
			fmt.Printf("%-9d %-15s %-15d %-8s\n", p.ID, "<none>", hwm, "—")
		} else {
			lag := hwm - committed
			totalLag += lag
			fmt.Printf("%-9d %-15d %-15d %-8d\n", p.ID, committed, hwm, lag)
		}
	}
	fmt.Printf("---------------------------------------------------\nTOTAL LAG: %d\n", totalLag)
	return nil
}

// highWaterMark returns the next offset that will be written to the partition.
func highWaterMark(ctx context.Context, partition int) (int64, error) {
	conn, err := kafka.DialLeader(ctx, "tcp", config.Broker, config.Topic, partition)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	_, hwm, err := conn.ReadOffsets()
	return hwm, err
}

// committedOffset returns the latest committed offset for the group on this partition.
// Returns -1 if no commit has happened yet.
func committedOffset(ctx context.Context, group string, partition int) (int64, error) {
	client := &kafka.Client{Addr: kafka.TCP(config.Broker), Timeout: 5 * time.Second}
	resp, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
		GroupID: group,
		Topics:  map[string][]int{config.Topic: {partition}},
	})
	if err != nil {
		return 0, err
	}
	topicResp, ok := resp.Topics[config.Topic]
	if !ok || len(topicResp) == 0 {
		return -1, nil
	}
	for _, p := range topicResp {
		if p.Partition == partition {
			if p.Error != nil {
				return 0, p.Error
			}
			return p.CommittedOffset, nil
		}
	}
	return -1, nil
}
