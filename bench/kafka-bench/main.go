// kafka-bench: Kafka-compatible benchmark client using franz-go.
//
// Same binary targets Lattice, Kafka, and Redpanda — just change --bootstrap-servers.
//
// Usage:
//
//	kafka-bench produce --bootstrap-servers localhost:9092 --topic bench --partitions 6 \
//	  --record-size 256 --num-records 1000000 --batch-size 16384 --acks 1 --producers 4
//
//	kafka-bench consume --bootstrap-servers localhost:9092 --topic bench --partitions 6 \
//	  --duration 30s
package main

import (
	"flag"
	"fmt"
	"os"
	"time"
)

type ProduceConfig struct {
	Brokers    string
	Topic      string
	Partitions int
	RecordSize int
	NumRecords int
	BatchSize  int
	LingerMs   int
	Acks       int
	Producers  int
}

type ConsumeConfig struct {
	Brokers    string
	Topic      string
	Partitions int
	Duration   time.Duration
	NumRecords int
	Consumers  int
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "Usage: kafka-bench <produce|consume> [flags]\n")
		os.Exit(1)
	}

	mode := os.Args[1]
	os.Args = append(os.Args[:1], os.Args[2:]...)

	switch mode {
	case "produce":
		cfg := ProduceConfig{}
		fs := flag.NewFlagSet("produce", flag.ExitOnError)
		fs.StringVar(&cfg.Brokers, "bootstrap-servers", "localhost:9092", "Kafka bootstrap servers")
		fs.StringVar(&cfg.Topic, "topic", "bench", "Topic name")
		fs.IntVar(&cfg.Partitions, "partitions", 6, "Number of partitions")
		fs.IntVar(&cfg.RecordSize, "record-size", 256, "Record value size in bytes")
		fs.IntVar(&cfg.NumRecords, "num-records", 1000000, "Total records to produce")
		fs.IntVar(&cfg.BatchSize, "batch-size", 16384, "Producer batch size in bytes")
		fs.IntVar(&cfg.LingerMs, "linger-ms", 0, "Producer linger time in ms")
		fs.IntVar(&cfg.Acks, "acks", 1, "Required acks (-1=all, 0=none, 1=leader)")
		fs.IntVar(&cfg.Producers, "producers", 1, "Number of parallel producers")
		fs.Parse(os.Args[1:])

		runProduce(cfg)

	case "consume":
		cfg := ConsumeConfig{}
		fs := flag.NewFlagSet("consume", flag.ExitOnError)
		var durationStr string
		fs.StringVar(&cfg.Brokers, "bootstrap-servers", "localhost:9092", "Kafka bootstrap servers")
		fs.StringVar(&cfg.Topic, "topic", "bench", "Topic name")
		fs.IntVar(&cfg.Partitions, "partitions", 6, "Number of partitions")
		fs.StringVar(&durationStr, "duration", "30s", "Consume duration")
		fs.IntVar(&cfg.NumRecords, "num-records", 0, "Stop after consuming this many records (0 = unlimited)")
		fs.IntVar(&cfg.Consumers, "consumers", 1, "Number of parallel consumers")
		fs.Parse(os.Args[1:])

		var err error
		cfg.Duration, err = time.ParseDuration(durationStr)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Invalid duration: %v\n", err)
			os.Exit(1)
		}

		runConsume(cfg)

	default:
		fmt.Fprintf(os.Stderr, "Unknown mode: %s (use 'produce' or 'consume')\n", mode)
		os.Exit(1)
	}
}
