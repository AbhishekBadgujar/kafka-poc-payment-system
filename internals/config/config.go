// Package config holds the constants every other package depends on.
// Centralizing these prevents "broker address" or "topic name" drift
// across producer, consumer, and monitor code.
package config

const (
	// Broker is the bootstrap server every client connects to.
	// Override at deploy time if Kafka lives elsewhere.
	Broker = "localhost:9092"

	// Topic is the single topic this POC uses end-to-end.
	Topic = "payments"

	// ConsumerGroup is the group ID all consumer instances share.
	// Same group ID = they cooperate and split partitions between them.
	ConsumerGroup = "payment-processors"
)
