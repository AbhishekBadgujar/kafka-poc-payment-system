// kafka-poc — a single binary exposing three subcommands.
//
// Usage:
//
//	kafka-poc produce [-rate N] [-users N]
//	kafka-poc consume [-id NAME] [-group ID] [-latency MS]
//	kafka-poc lag     [-group ID] [-interval DURATION]
//
// One binary keeps the project navigable. Each subcommand calls into
// a package under internal/ that holds the actual logic.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/AbhishekBadgujar/kafka-poc-payment-system/internals/monitor"
	"github.com/AbhishekBadgujar/kafka-poc-payment-system/internals/producer"

	"github.com/AbhishekBadgujar/kafka-poc-payment-system/internals/consumer"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	// Context that cancels on Ctrl-C. We pass it into every subcommand
	// so they all shut down cleanly on the same signal — important
	// for consumers, which must commit their final offsets on exit.
	ctx, cancel := context.WithCancel(context.Background())
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Fprintln(os.Stderr, "\nshutdown signal received")
		cancel()
	}()

	cmd := os.Args[1]
	args := os.Args[2:]

	var err error
	switch cmd {
	case "produce":
		err = runProduce(ctx, args)
	case "consume":
		err = runConsume(ctx, args)
	case "lag":
		err = runLag(ctx, args)
	case "-h", "--help", "help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n\n", cmd)
		usage()
		os.Exit(2)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func runProduce(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("produce", flag.ExitOnError)
	rate := fs.Int("rate", 5, "events per second")
	users := fs.Int("users", 10, "number of distinct user IDs")
	_ = fs.Parse(args)

	return producer.Run(ctx, producer.Options{
		Rate:  *rate,
		Users: *users,
	})
}

func runConsume(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("consume", flag.ExitOnError)
	id := fs.String("id", "c1", "consumer instance ID for logs")
	group := fs.String("group", "", "consumer group ID (defaults to payment-processors)")
	latency := fs.Int("latency", 200, "simulated processing latency per message (ms)")
	_ = fs.Parse(args)

	return consumer.Run(ctx, consumer.Options{
		ID:      *id,
		Group:   *group,
		Latency: time.Duration(*latency) * time.Millisecond,
	})
}

func runLag(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("lag", flag.ExitOnError)
	group := fs.String("group", "", "consumer group ID (defaults to payment-processors)")
	interval := fs.Duration("interval", 2*time.Second, "refresh interval")
	_ = fs.Parse(args)

	return monitor.Run(ctx, monitor.Options{
		Group:    *group,
		Interval: *interval,
	})
}

func usage() {
	fmt.Fprint(os.Stderr, `kafka-poc — single-binary Kafka demonstration

Usage:
  kafka-poc produce [flags]    emit synthetic payment events
  kafka-poc consume [flags]    join consumer group, process events
  kafka-poc lag     [flags]    show per-partition consumer lag

Run with -h after the subcommand to see its flags, e.g.:
  kafka-poc consume -h
`)
}
