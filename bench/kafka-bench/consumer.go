package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func runConsume(cfg ConsumeConfig) {
	brokers := strings.Split(cfg.Brokers, ",")

	// Build partition assignments for assign-mode consumption (no consumer groups)
	partitions := make(map[string]map[int32]kgo.Offset)
	topicPartitions := make(map[int32]kgo.Offset)
	for i := 0; i < cfg.Partitions; i++ {
		topicPartitions[int32(i)] = kgo.NewOffset().AtStart()
	}
	partitions[cfg.Topic] = topicPartitions

	opts := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.ConsumePartitions(partitions),
		kgo.FetchMaxBytes(1 << 20),           // 1MB overall
		kgo.FetchMaxPartitionBytes(1 << 20),  // 1MB per partition
		kgo.FetchMaxWait(500 * time.Millisecond),
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		fmt.Printf("Consumer: failed to create client: %v\n", err)
		return
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), cfg.Duration)
	defer cancel()

	var totalRecords int64
	var totalBytes int64
	start := time.Now()

	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			break
		}

		fetches.EachRecord(func(r *kgo.Record) {
			totalRecords++
			totalBytes += int64(len(r.Value))
		})

		errs := fetches.Errors()
		for _, e := range errs {
			fmt.Printf("Consumer: fetch error topic=%s partition=%d: %v\n",
				e.Topic, e.Partition, e.Err)
		}
	}

	elapsed := time.Since(start)

	result := ConsumeResult{
		Mode:          "consume",
		Target:        cfg.Brokers,
		Records:       totalRecords,
		DurationSec:   elapsed.Seconds(),
		RecordsPerSec: float64(totalRecords) / elapsed.Seconds(),
		MBPerSec:      float64(totalBytes) / elapsed.Seconds() / 1048576,
	}

	printConsumeResult(result)
}
