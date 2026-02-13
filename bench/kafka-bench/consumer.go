package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func runConsume(cfg ConsumeConfig) {
	brokers := strings.Split(cfg.Brokers, ",")

	if cfg.Consumers < 1 {
		cfg.Consumers = 1
	}

	var wg sync.WaitGroup
	var totalRecords atomic.Int64
	var totalBytes atomic.Int64

	ctx, cancel := context.WithTimeout(context.Background(), cfg.Duration)
	defer cancel()

	start := time.Now()

	for i := 0; i < cfg.Consumers; i++ {
		// Round-robin partition assignment: consumer i gets partitions [i, i+C, i+2C, ...]
		myPartitions := make(map[string]map[int32]kgo.Offset)
		topicPartitions := make(map[int32]kgo.Offset)
		for p := i; p < cfg.Partitions; p += cfg.Consumers {
			topicPartitions[int32(p)] = kgo.NewOffset().AtStart()
		}
		if len(topicPartitions) == 0 {
			continue // more consumers than partitions
		}
		myPartitions[cfg.Topic] = topicPartitions

		wg.Add(1)
		go func(consumerID int, partitions map[string]map[int32]kgo.Offset) {
			defer wg.Done()

			opts := []kgo.Opt{
				kgo.SeedBrokers(brokers...),
				kgo.ConsumePartitions(partitions),
				kgo.FetchMaxBytes(1 << 20),          // 1MB overall
				kgo.FetchMaxPartitionBytes(1 << 20), // 1MB per partition
				kgo.FetchMaxWait(500 * time.Millisecond),
			}

			client, err := kgo.NewClient(opts...)
			if err != nil {
				fmt.Printf("Consumer %d: failed to create client: %v\n", consumerID, err)
				return
			}
			defer client.Close()

			for {
				fetches := client.PollFetches(ctx)
				if ctx.Err() != nil {
					break
				}

				fetches.EachRecord(func(r *kgo.Record) {
					totalRecords.Add(1)
					totalBytes.Add(int64(len(r.Value)))
				})

				errs := fetches.Errors()
				for _, e := range errs {
					fmt.Printf("Consumer %d: fetch error topic=%s partition=%d: %v\n",
						consumerID, e.Topic, e.Partition, e.Err)
				}

				// Check num-records limit
				if cfg.NumRecords > 0 && totalRecords.Load() >= int64(cfg.NumRecords) {
					cancel()
					break
				}
			}
		}(i, myPartitions)
	}

	wg.Wait()
	elapsed := time.Since(start)

	records := totalRecords.Load()
	bytes := totalBytes.Load()

	result := ConsumeResult{
		Mode:          "consume",
		Target:        cfg.Brokers,
		Records:       records,
		DurationSec:   elapsed.Seconds(),
		RecordsPerSec: float64(records) / elapsed.Seconds(),
		MBPerSec:      float64(bytes) / elapsed.Seconds() / 1048576,
	}

	printConsumeResult(result)
}
